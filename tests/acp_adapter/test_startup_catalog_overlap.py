"""Picker preloading preserves live models, current route, and profile isolation."""

import threading
from concurrent.futures import Future
from contextvars import ContextVar
from types import SimpleNamespace

import pytest
from acp.schema import ModelInfo, SessionModelState
from acp_adapter import model_catalog, server
from acp_adapter.session import SessionState


def test_picker_preload_runs_off_thread_with_profile_scope(monkeypatch):
    scope = ContextVar("startup_catalog_profile", default="wrong-profile")
    token = scope.set("owning-profile")
    started, release = threading.Event(), threading.Event()
    picker = SessionModelState(
        current_model_id="openrouter:chosen",
        available_models=[ModelInfo(model_id="openrouter:chosen", name="Chosen"),
                          ModelInfo(model_id="custom:relay:live-only", name="Live only")],
    )

    def build(*route):
        assert scope.get() == "owning-profile"
        assert route == ("chosen", "openrouter", "https://endpoint.invalid")
        started.set()
        assert release.wait(timeout=2)
        return picker

    monkeypatch.setattr(model_catalog, "build_model_state", build)
    try:
        route, result = model_catalog.preload_model_state("chosen", "openrouter", "https://endpoint.invalid")
        assert started.wait(timeout=2)
        assert not result.done()
    finally:
        release.set()
        scope.reset(token)
    assert result.result(timeout=2) is picker
    agent = SimpleNamespace(model="chosen", provider="openrouter", base_url="https://endpoint.invalid",
                            _acp_model_state_preload=(route, result))
    monkeypatch.setattr(server, "build_model_state", lambda *args: pytest.fail("picker fetched twice"))
    actual = server.HermesACPAgent(session_manager=SimpleNamespace())._build_model_state(SessionState("one", agent, model="chosen"))
    assert actual is picker
    assert len(actual.available_models) == 2
    assert agent._acp_model_state_preload is None


def test_changed_agent_route_ignores_preload_without_waiting(monkeypatch):
    pending = Future()
    agent = SimpleNamespace(model="new", provider="openrouter", base_url="https://new.invalid",
                            _acp_model_state_preload=(("old", "openrouter", "https://old.invalid"), pending))
    seen = []

    def build(*route):
        seen.append(route)
        return SessionModelState(current_model_id="openrouter:new", available_models=[])

    monkeypatch.setattr(server, "build_model_state", build)
    picker = server.HermesACPAgent(session_manager=SimpleNamespace())._build_model_state(SessionState("one", agent, model="new"))
    assert picker.current_model_id == "openrouter:new"
    assert seen == [("new", "openrouter", "https://new.invalid")]
    assert not pending.done()


def test_failed_preload_keeps_existing_current_model_fallback(monkeypatch):
    def broken(*args):
        raise RuntimeError("catalog unavailable")

    monkeypatch.setattr(model_catalog, "build_model_state", broken)
    route, result = model_catalog.preload_model_state("chosen", "openrouter", "")
    with pytest.raises(RuntimeError, match="catalog unavailable"):
        result.result(timeout=2)
    agent = SimpleNamespace(model="chosen", provider="openrouter", base_url="", _acp_model_state_preload=(route, result))
    picker = server.HermesACPAgent(session_manager=SimpleNamespace())._build_model_state(SessionState("one", agent, model="chosen"))
    assert picker.current_model_id == "openrouter:chosen"
    assert [row.model_id for row in picker.available_models] == ["openrouter:chosen"]
