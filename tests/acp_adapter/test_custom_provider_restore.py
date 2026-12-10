"""Regressions for ACP named-custom-provider persistence/restore/switch and no-key-required auth omission."""

from __future__ import annotations

import json
import threading
from types import SimpleNamespace

import pytest
import hermes_yaml as yaml

from acp_adapter.server import HermesACPAgent
from acp_adapter.session import SessionManager
from hermes_cli.model_switch import ModelSwitchResult
from persistence_assembly import open_persistence, profile_scope
from tests.fixtures.storage_read import session_row
from tests.fixtures.storage_seed import seed_session, seed_usage


def _store(tmp_path):
    return open_persistence(profile_scope(home=tmp_path))


def _write_maple_config(tmp_path, *, default_provider="openai-codex", default_model="gpt-6.1-terra"):
    (tmp_path / "config.yaml").write_text(
        yaml.safe_dump({
            "model": {
                "default": default_model,
                "provider": default_provider,
                "base_url": "https://chatgpt.com/backend-api/codex" if default_provider == "openai-codex" else "http://192.168.1.87:8080/v1",
            },
            "providers": {
                "maple": {
                    "name": "maple",
                    "api": "http://192.168.1.87:8080/v1",
                    "api_key": "maple-test-key",
                    "transport": "chat_completions",
                    "discover_models": False,
                    "default_model": "deepseek-v4-1-flash",
                    "models": {
                        "deepseek-v4-1-flash": {"context_length": 1048576},
                        "glm-5-3": {"context_length": 262144},
                    },
                }
            },
        }),
        encoding="utf-8",
    )


def test_persist_writes_durable_named_custom_provider_identity(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    _write_maple_config(tmp_path)
    db = _store(tmp_path)

    agent_with_req = SimpleNamespace(
        model="deepseek-v4-1-flash",
        provider="custom",
        requested_provider="custom:maple",
        base_url="http://192.168.1.87:8080/v1",
        api_mode="chat_completions",
    )
    sm1 = SessionManager(agent_factory=lambda: agent_with_req, db=db)
    s1 = sm1.create_session(cwd="/work")
    s1.history.append({"role": "user", "content": "hi"})
    sm1.save_session(s1.session_id)
    mc1 = json.loads(session_row(db, s1.session_id)["model_config"])
    assert mc1["provider"] == "custom:maple"

    agent_without_req = SimpleNamespace(
        model="deepseek-v4-1-flash",
        provider="custom",
        base_url="http://192.168.1.87:8080/v1",
        api_mode="chat_completions",
    )
    sm2 = SessionManager(agent_factory=lambda: agent_without_req, db=db)
    s2 = sm2.create_session(cwd="/work")
    s2.history.append({"role": "user", "content": "hi"})
    sm2.save_session(s2.session_id)
    mc2 = json.loads(session_row(db, s2.session_id)["model_config"])
    assert mc2["provider"] == "custom:maple"
    db.close()


def test_restore_heals_poisoned_bare_custom_and_codex_base_url(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    _write_maple_config(tmp_path)

    class CapturingAgent:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.model = kwargs.get("model")
            self.provider = kwargs.get("provider")
            self.requested_provider = kwargs.get("requested_provider")
            self.base_url = kwargs.get("base_url")
            self.api_mode = kwargs.get("api_mode")

    monkeypatch.setattr("run_agent.AIAgent", CapturingAgent)
    monkeypatch.setattr("acp_adapter.session._register_task_cwd", lambda *_a: None)
    monkeypatch.setattr("hermes_cli.mcp_startup.ensure_mcp_discovery_before_agent_build", lambda **_kw: None)

    db = _store(tmp_path)
    seed_session(db, "poisoned-maple", "acp", model="deepseek-v4-1-flash",
                 model_config={
                     "cwd": str(tmp_path),
                     "provider": "custom",
                     "base_url": "https://chatgpt.com/backend-api/codex/",
                     "api_mode": "chat_completions",
                 },
                 cwd=str(tmp_path))
    seed_usage(db, "poisoned-maple", model="deepseek-v4-1-flash",
               billing_provider="custom", billing_base_url="http://192.168.1.87:8080/v1",
               input_tokens=1)

    restored = SessionManager(db=db).get_session("poisoned-maple")
    assert restored is not None
    assert restored.agent.kwargs["requested_provider"] == "custom:maple"
    assert restored.agent.kwargs["provider"] == "custom"
    assert restored.agent.kwargs["base_url"] == "http://192.168.1.87:8080/v1"
    assert restored.agent.kwargs["api_key"] == "maple-test-key"


def test_switch_model_does_not_leak_foreign_or_empty_provider_endpoint(monkeypatch):
    made: dict = {}

    class _SM:
        def _make_agent(self, **kw):
            made.update(kw)
            return SimpleNamespace(provider="custom", requested_provider=kw.get("requested_provider"), model=kw.get("model"))

        def save_session(self, sid):
            pass

    monkeypatch.setattr(
        "hermes_cli.model_switch.switch_model",
        lambda **kw: ModelSwitchResult(success=True, new_model=kw["raw_input"], target_provider="custom:maple"),
    )
    acp = HermesACPAgent(session_manager=_SM())

    # Empty provider on a fallback/broken agent must not leak Codex base_url into custom:maple
    state_empty = SimpleNamespace(
        session_id="s1", cwd=".", model="deepseek-v4-1-flash",
        is_running=False, command_op=False, queued_prompts=[], runtime_lock=threading.Lock(),
        agent=SimpleNamespace(provider="", base_url="https://chatgpt.com/backend-api/codex/", api_mode="codex_responses"),
    )
    acp._switch_model(state_empty, "custom:maple:deepseek-v4-1-flash", keep_endpoint=True)
    assert made["requested_provider"] == "custom:maple"
    assert "base_url" not in made
    assert "api_mode" not in made

    # Same custom:* provider must also resolve from config rather than forwarding a stale base_url
    made.clear()
    state_same = SimpleNamespace(
        session_id="s2", cwd=".", model="deepseek-v4-1-flash",
        is_running=False, command_op=False, queued_prompts=[], runtime_lock=threading.Lock(),
        agent=SimpleNamespace(provider="custom:maple", base_url="https://chatgpt.com/backend-api/codex/", api_mode="codex_responses"),
    )
    acp._switch_model(state_same, "custom:maple:glm-5-3", keep_endpoint=True)
    assert made["requested_provider"] == "custom:maple"
    assert "base_url" not in made


def test_build_model_state_resolves_bare_custom_to_named_provider(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    _write_maple_config(tmp_path)

    seen: list[tuple[str, str, str]] = []

    def _capture_build(model, provider, base_url):
        seen.append((model, provider, base_url))

    monkeypatch.setattr("acp_adapter.server.build_model_state", _capture_build)
    agent = SimpleNamespace(
        model="deepseek-v4-1-flash",
        provider="custom",
        requested_provider="custom:maple",
        base_url="http://192.168.1.87:8080/v1",
    )
    state = SimpleNamespace(session_id="s1", cwd=".", model="deepseek-v4-1-flash", agent=agent)
    picker = HermesACPAgent(session_manager=SimpleNamespace())._build_model_state(state)

    assert seen == [("deepseek-v4-1-flash", "custom:maple", "http://192.168.1.87:8080/v1")]
    assert picker is not None
    assert picker.current_model_id == "custom:maple:deepseek-v4-1-flash"


def test_no_key_required_omits_authorization_header(monkeypatch):
    from openai import Omit
    from openai._models import FinalRequestOptions
    from agent import auxiliary_client
    from agent.command_token_source import materialize_probe_api_key
    from hermes_cli import models as models_mod

    assert materialize_probe_api_key("no-key-required") == ""
    assert materialize_probe_api_key("  no-key-required  ") == ""

    captured_headers: list[dict] = []

    def _fake_get_json(url, timeout=5.0, headers=None, **_kwargs):
        captured_headers.append(dict(headers or {}))
        return {"data": [{"id": "deepseek-v4-1-flash"}]}

    monkeypatch.setattr(models_mod, "_get_json", _fake_get_json)
    res = models_mod.probe_api_models("no-key-required", "http://127.0.0.1:8080/v1")
    assert res["models"] == ["deepseek-v4-1-flash"]
    assert captured_headers
    assert not any(k.lower() == "authorization" for k in captured_headers[0])

    sync_client = auxiliary_client.OpenAI(api_key="no-key-required", base_url="http://127.0.0.1:8080/v1")
    assert isinstance(sync_client._custom_headers.get("Authorization"), Omit)
    sync_req = sync_client._build_request(FinalRequestOptions.construct(method="post", url="/chat/completions"))
    assert "authorization" not in {k.lower() for k in sync_req.headers}

    async_client, _ = auxiliary_client._to_async_client(sync_client, "deepseek-v4-1-flash")
    assert isinstance(async_client._custom_headers.get("Authorization"), Omit)
    async_req = async_client._build_request(FinalRequestOptions.construct(method="post", url="/chat/completions"))
    assert "authorization" not in {k.lower() for k in async_req.headers}
