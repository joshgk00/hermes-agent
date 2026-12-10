"""A session must await its agent and host tools, without serializing their startup."""
import asyncio
from contextvars import ContextVar
from types import SimpleNamespace
import threading
from unittest.mock import AsyncMock, Mock

import pytest
from acp.schema import McpServerStdio

from acp_adapter.server import HermesACPAgent


def server_for(create, monkeypatch, register):
    server = HermesACPAgent(session_manager=SimpleNamespace(create_session=create))
    server._session_response_fields = AsyncMock(return_value={})
    server._schedule_mcp_late_refresh = Mock()
    monkeypatch.setattr("tools.mcp_tool_discovery.register_mcp_servers", register)
    return server


def bridge():
    return [McpServerStdio(name="host", command="fixture", args=[], env=[])]


@pytest.mark.asyncio
async def test_bridge_overlaps_agent_and_inherits_profile_and_translated_cwd(monkeypatch):
    profile = ContextVar("owning-profile", default="wrong")
    profile.set("chief-of-staff")
    building, connecting = threading.Event(), threading.Event()
    finished = set()
    observed = {}
    state = SimpleNamespace(session_id="same-agent-session", cwd="/translated")

    def create(**kwargs):
        building.set()
        assert connecting.wait(2), "bridge was serialized behind the agent"
        finished.add("agent")
        return state

    def register(config):
        from agent.runtime_cwd import scoped_session_cwd
        connecting.set()
        assert building.wait(2)
        observed.update(profile=profile.get(), cwd=scoped_session_cwd(), config=config)
        finished.add("bridge")

    server = server_for(create, monkeypatch, register)
    monkeypatch.setattr("acp_adapter.server._translate_acp_cwd", lambda cwd: "/translated")

    def refresh(actual_state, servers):
        assert finished == {"agent", "bridge"}
        assert actual_state is state
    server._refresh_session_mcp_tools = Mock(side_effect=refresh)
    response = await server.new_session("original-cwd", bridge())
    assert response.session_id == state.session_id
    assert observed["profile"] == "chief-of-staff"
    assert observed["cwd"] == "/translated"
    assert observed["config"]["host"]["command"] == "fixture"
    server._refresh_session_mcp_tools.assert_called_once()


@pytest.mark.asyncio
async def test_session_is_not_published_before_bridge_finishes(monkeypatch):
    connecting, release = threading.Event(), threading.Event()
    state = SimpleNamespace(session_id="s", cwd="/tmp")

    def register(config):
        connecting.set()
        assert release.wait(3)

    server = server_for(lambda **kwargs: state, monkeypatch, register)
    server._refresh_session_mcp_tools = Mock()
    task = asyncio.create_task(server.new_session("/tmp", bridge()))
    try:
        assert await asyncio.to_thread(connecting.wait, 2)
        assert not task.done()
        server._session_response_fields.assert_not_called()
    finally:
        release.set()
        response = await task
    assert response.session_id == "s"


@pytest.mark.asyncio
async def test_failed_bridge_keeps_agent_and_does_not_publish_phantom_tools(monkeypatch):
    state = SimpleNamespace(session_id="s", cwd="/tmp")
    def register(config):
        raise RuntimeError("unavailable host bridge")
    server = server_for(lambda **kwargs: state, monkeypatch, register)
    server._refresh_session_mcp_tools = Mock()
    response = await server.new_session("/tmp", bridge())
    assert response.session_id == "s"
    server._refresh_session_mcp_tools.assert_not_called()


@pytest.mark.asyncio
async def test_failed_agent_is_not_published_and_original_error_survives(monkeypatch):
    registered = threading.Event()
    def create(**kwargs):
        raise ValueError("model unavailable")
    def register(config):
        registered.set()
    server = server_for(create, monkeypatch, register)
    server._refresh_session_mcp_tools = Mock()
    with pytest.raises(ValueError, match="model unavailable"):
        await server.new_session("/tmp", bridge())
    assert registered.is_set()
    server._refresh_session_mcp_tools.assert_not_called()
    server._session_response_fields.assert_not_called()
