"""Network startup follows hydration but can overlap pure protocol imports."""
from types import SimpleNamespace
from unittest.mock import Mock

import acp
import pytest

from acp_adapter import entry


def check_discovery_order(monkeypatch, expected):
    calls = []
    worker = SimpleNamespace(join=lambda: calls.append("protocol-joined"))
    def hydrate():
        calls.append("credentials-ready")
        return worker
    async def serve(*args, **kwargs):
        calls.append("serve")
    fake = SimpleNamespace(session_manager=SimpleNamespace(
        preload_default_model_state=lambda: None, end_all_sessions=lambda: None))
    monkeypatch.setattr(entry, "_setup_logging", lambda: None)
    monkeypatch.setattr(entry, "_load_env", hydrate)
    monkeypatch.setattr("agent.ssl_verify.install_truststore", lambda: calls.append("tls"))
    monkeypatch.setattr(entry, "_start_configured_mcp_discovery", lambda logger: calls.append("discovery"))
    monkeypatch.setattr(entry, "_warm_memory_provider_import", lambda logger: calls.append("memory"))
    monkeypatch.setattr("acp_adapter.server.HermesACPAgent", lambda: fake)
    monkeypatch.setattr(acp, "run_agent", serve)
    entry.main([])
    assert calls == expected


@pytest.mark.platforms("posix")
def test_discovery_order_preserves_credentials_on_posix(monkeypatch):
    check_discovery_order(monkeypatch, ["credentials-ready", "tls", "discovery", "protocol-joined", "serve"])


@pytest.mark.platforms("windows")
def test_windows_discovery_waits_for_main_thread_memory_warmup(monkeypatch):
    check_discovery_order(monkeypatch, ["credentials-ready", "tls", "protocol-joined", "memory", "discovery", "serve"])


def test_failed_hydration_never_starts_discovery(monkeypatch):
    def hydrate():
        raise RuntimeError("credentials unavailable")
    discover = Mock()
    monkeypatch.setattr(entry, "_setup_logging", lambda: None)
    monkeypatch.setattr(entry, "_load_env", hydrate)
    monkeypatch.setattr(entry, "_start_configured_mcp_discovery", discover)
    with pytest.raises(RuntimeError, match="credentials unavailable"):
        entry.main([])
    discover.assert_not_called()


def test_skip_flag_still_prevents_discovery(monkeypatch):
    discover = Mock()
    monkeypatch.setenv("HERMES_ACP_SKIP_CONFIGURED_MCP", "1")
    monkeypatch.setattr("hermes_cli.mcp_startup.start_background_mcp_discovery", discover)
    entry._start_configured_mcp_discovery(Mock())
    discover.assert_not_called()
