"""Cached schemas must not skip explicit eager readiness or race the first call."""

import threading
from types import SimpleNamespace

import pytest

from tools.mcp import manager as discovery
from tools.mcp import handlers as registration
from tools.mcp import schema as cache
from tools.mcp.models import _server_key, get_runtime_store

_store = get_runtime_store()


@pytest.fixture(autouse=True)
def isolated_registry(monkeypatch):
    for name in ("servers", "lazy_configs", "lazy_tool_names", "connect_errors",
                 "connect_failures", "connect_retry_after", "scope_keys"):
        monkeypatch.setattr(_store, name, {})
    monkeypatch.setattr(_store, "connecting", set())
    monkeypatch.setattr(_store, "parallel_safe", set())
    monkeypatch.setattr(discovery, "_cached_connect_events", {})
    monkeypatch.setattr(registration, "register_connected_into_current_scope", lambda servers: 0)
    monkeypatch.setattr(registration, "_existing_tool_names", lambda: ["cached"])
    monkeypatch.setattr(discovery._loop, "_ensure_mcp_loop", lambda: None)


@pytest.mark.parametrize("policy,hit,expected_early", [(None, True, True), (False, True, False),
                                                    (None, False, False)])
def test_ready_only_for_valid_cache_and_implicit_eager(monkeypatch, policy, hit, expected_early):
    config = {"command": "fixture-server"}
    if policy is not None:
        config["lazy"] = policy
    order = []
    monkeypatch.setattr(cache, "get_cached_entry", lambda *args: {"tools": [{}]} if hit else None)

    def register(name, cfg, entry):
        key = _server_key(name)
        assert key in _store.connecting  # no duplicate-discovery window
        _store.lazy_configs[key] = cfg
        _store.lazy_tool_names[key] = ["cached"]
        return ["cached"]

    monkeypatch.setattr(registration, "_register_from_cache_sync", register)
    monkeypatch.setattr(discovery, "_run_discovery_pass", lambda servers: order.append("connect"))
    monkeypatch.setattr(discovery, "_log_summary", lambda *args, **kwargs: None)
    discovery._register_mcp_servers({"example": config}, on_schemas_ready=lambda: order.append("ready"))
    assert order == (["ready", "connect"] if expected_early else ["connect"])
    assert not discovery._cached_connect_events


@pytest.mark.parametrize("succeed", [True, False])
def test_first_call_waits_for_own_eager_attempt_without_duplicate_spawn(monkeypatch, succeed):
    key = _server_key("example")
    entered, release, finished = threading.Event(), threading.Event(), threading.Event()
    original_wait = release.wait

    class ConnectionEvent:
        def wait(self, timeout):
            entered.set()
            return original_wait(timeout)

        def set(self):
            release.set()

    discovery._cached_connect_events[key] = ConnectionEvent()
    _store.connecting.add(key)
    _store.lazy_configs[key] = {"connect_timeout": 1}
    _store.lazy_tool_names[key] = ["kept", "removed"]
    removed = []
    monkeypatch.setattr(registration, "_deregister_mcp_tool_all_scopes", lambda key, name: removed.append(name))
    monkeypatch.setattr(discovery._loop, "_run_on_mcp_loop", lambda *a, **kw: pytest.fail("duplicate connect"))
    result = []

    def call():
        result.append(discovery._get_connected_server_for_call("example"))
        finished.set()

    worker = threading.Thread(target=call)
    worker.start()
    try:
        assert entered.wait(timeout=2)
        assert not finished.is_set()
        if succeed:
            server = SimpleNamespace(session=object(), _registered_tool_names=["kept"])
            _store.servers[key] = server
            discovery._note_connect_success("example")
        else:
            discovery._note_connect_failure("example", RuntimeError("fixture auth rejection"))
        assert finished.wait(timeout=2)
    finally:
        release.set()
        worker.join(timeout=2)
    assert bool(result[0]) is succeed
    assert removed == (["removed"] if succeed else [])
    assert not discovery._cached_connect_events
    assert key not in _store.connecting
    assert (key in _store.lazy_configs) is not succeed


def test_completion_cannot_release_another_profiles_same_named_connection(tmp_path, monkeypatch):
    from hermes_constants import set_hermes_home_override, reset_hermes_home_override

    monkeypatch.setattr("agent.secret_scope.is_multiplex_active", lambda: True)
    events = {}
    for name in ("a", "b"):
        token = set_hermes_home_override(tmp_path / name)
        try:
            key = _server_key("example")
            events[name] = threading.Event()
            discovery._cached_connect_events[key] = events[name]
        finally:
            reset_hermes_home_override(token)
    token = set_hermes_home_override(tmp_path / "a")
    try:
        discovery._release_cached_waiters("example")
    finally:
        reset_hermes_home_override(token)
    assert events["a"].is_set()
    assert not events["b"].is_set()
