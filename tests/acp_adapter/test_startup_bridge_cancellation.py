"""A cancelled host connection must never count as successful session setup."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from acp.schema import McpServerStdio

from acp_adapter.server import HermesACPAgent


@pytest.mark.asyncio
@pytest.mark.parametrize("agent_fails", [False, True])
async def test_cancelled_host_never_publishes_tools_or_masks_agent_failure(monkeypatch, agent_fails):
    failure = ValueError("original agent failure")
    state = SimpleNamespace(session_id="existing-session", cwd="/tmp")

    def create(**kwargs):
        if agent_fails:
            raise failure
        return state

    def register(config):
        raise asyncio.CancelledError()

    server = HermesACPAgent(session_manager=SimpleNamespace(create_session=create))
    server._refresh_session_mcp_tools = Mock()
    server._schedule_mcp_late_refresh = Mock()
    server._session_response_fields = AsyncMock(return_value={})
    monkeypatch.setattr("tools.mcp_tool_discovery.register_mcp_servers", register)
    bridge = [McpServerStdio(name="host", command="fixture", args=[], env=[])]
    with pytest.raises(ValueError if agent_fails else asyncio.CancelledError) as caught:
        await server.new_session("/tmp", bridge)
    if agent_fails:
        assert caught.value is failure
    server._refresh_session_mcp_tools.assert_not_called()
    server._session_response_fields.assert_not_called()
    server._schedule_mcp_late_refresh.assert_not_called()
