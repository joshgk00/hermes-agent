"""The transport optimization cannot change host scope or custom server behavior."""
from copy import deepcopy

import pytest
from acp.schema import EnvVariable, McpServerStdio

from acp_adapter.server import _mcp_server_config
from acp_adapter.t3_mcp import direct_t3_mcp_config


def fixture():
    env = {"ELECTRON_RUN_AS_NODE": "1", "T3_ACP_MCP_ENDPOINT": "http://127.0.0.1:3773/mcp/thread",
           "T3_ACP_MCP_AUTHORIZATION": "Bearer fixture-only"}
    inherited = {**env, "T3_ACP_MCP_NODE": "/opt/t3", "HERMES_ACP_T3_HTTP": "1"}
    return dict(name="t3-code", command="/opt/t3", args=["acp-mcp-bridge"], env=env, inherited=inherited)


@pytest.mark.parametrize("exposure", ["", "deferred", "deferred-proxy", "other"])
def test_http_preserves_endpoint_authorization_and_exact_exposure(exposure):
    values = fixture()
    values["env"]["T3_ACP_MCP_TOOL_EXPOSURE"] = exposure
    before = deepcopy(values)
    result = direct_t3_mcp_config(**values)
    headers = {"Authorization": "Bearer fixture-only"}
    if exposure in {"deferred", "deferred-proxy"}:
        headers["t3-tool-exposure"] = exposure
    assert result == {"url": values["env"]["T3_ACP_MCP_ENDPOINT"], "headers": headers,
                      "strict_redirect_headers": True}
    assert values == before


@pytest.mark.parametrize("changes", [
    {"name": "custom-server"},
    {"command": "/opt/other-t3"},
    {"command": "t3", "inherited": {"T3_ACP_MCP_NODE": "t3"}},
    {"args": ["acp-mcp-bridge", "--custom"]},
    {"inherited": {"T3_ACP_MCP_ENTRYPOINT": "/opt/app.mjs"}},
    {"env": {"T3_ACP_MCP_AUTHORIZATION": "Bearer other-thread"}},
    {"env": {"T3_ACP_MCP_ENDPOINT": "http://127.0.0.1:3773/mcp/other-thread"}},
    {"env": {"CUSTOM_SETTING": "1"}},
    {"env": {"ELECTRON_RUN_AS_NODE": "0"}},
    {"inherited": {"HERMES_ACP_T3_HTTP": "0"}},
])
def test_nonidentical_invocation_keeps_original_stdio(changes):
    values = fixture()
    for key, value in changes.items():
        if key in {"env", "inherited"}:
            values[key].update(value)
        else:
            values[key] = value
    assert direct_t3_mcp_config(**values) is None


@pytest.mark.parametrize("endpoint", ["http://example.com/mcp", "file:///tmp/mcp", "http://u:p@localhost/mcp",
                                      "http://localhost/mcp#fragment", "http://[malformed/mcp"])
def test_nonlocal_or_ambiguous_url_keeps_stdio(endpoint):
    values = fixture()
    values["env"]["T3_ACP_MCP_ENDPOINT"] = values["inherited"]["T3_ACP_MCP_ENDPOINT"] = endpoint
    assert direct_t3_mcp_config(**values) is None


def test_node_entrypoint_and_ipv6_loopback_are_supported():
    values = fixture()
    values["inherited"]["T3_ACP_MCP_ENTRYPOINT"] = "/opt/app.mjs"
    values["args"].insert(0, "/opt/app.mjs")
    endpoint = "http://[::1]:3773/mcp/thread"
    values["env"]["T3_ACP_MCP_ENDPOINT"] = values["inherited"]["T3_ACP_MCP_ENDPOINT"] = endpoint
    assert direct_t3_mcp_config(**values)["url"] == endpoint


def test_transport_is_opt_in_until_profile_launcher_enables_it():
    values = fixture()
    values["inherited"].pop("HERMES_ACP_T3_HTTP")
    assert direct_t3_mcp_config(**values) is None


def test_duplicate_environment_entries_never_optimize(monkeypatch):
    values = fixture()
    for key, value in values["inherited"].items(): monkeypatch.setenv(key, value)
    entries = [EnvVariable(name=k, value=v) for k, v in values["env"].items()]
    entries.append(EnvVariable(name="T3_ACP_MCP_AUTHORIZATION", value="Bearer fixture-only"))
    server = McpServerStdio(name="t3-code", command="/opt/t3", args=values["args"], env=entries)
    assert _mcp_server_config(server) == {"command": "/opt/t3", "args": values["args"], "env": values["env"]}
