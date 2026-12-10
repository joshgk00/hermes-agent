"""Schema readiness and live connection completion are separate, profile-local gates."""

import logging
import threading

from hermes_cli import mcp_startup as startup
from hermes_constants import hermes_home_key


def test_cached_ready_releases_build_but_live_join_still_waits(monkeypatch):
    monkeypatch.setattr(startup, "_mcp_discovery_started", set())
    monkeypatch.setattr(startup, "_mcp_discovery_thread", {})
    monkeypatch.setattr(startup, "_mcp_schema_ready", {})
    monkeypatch.setattr(startup, "_has_configured_mcp_servers", lambda: True)
    monkeypatch.setattr(startup, "_any_mcp_connected", lambda: True)
    connect_started, finish_connection, build_ready = threading.Event(), threading.Event(), threading.Event()

    def discover(*, on_schemas_ready):
        on_schemas_ready()
        connect_started.set()
        assert finish_connection.wait(timeout=5)

    monkeypatch.setattr(startup, "_discover_mcp_tools_without_interactive_oauth", discover)
    startup.start_background_mcp_discovery(logger=logging.getLogger(__name__), thread_name="cached-test", cache_first=True)
    thread = startup._mcp_discovery_thread[hermes_home_key()]

    def build():
        startup.wait_for_mcp_discovery(timeout=2)
        build_ready.set()

    worker = threading.Thread(target=build)
    worker.start()
    try:
        assert connect_started.wait(timeout=2)
        assert build_ready.wait(timeout=2)
        assert startup.mcp_discovery_in_flight()
        assert not startup.join_mcp_discovery(timeout=0)
    finally:
        finish_connection.set()
        worker.join(timeout=2)
        thread.join(timeout=2)
    assert startup.join_mcp_discovery(timeout=2)
