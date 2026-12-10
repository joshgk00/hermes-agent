"""Use the host's HTTP MCP endpoint for an exactly recognized T3 stdio relay."""
from __future__ import annotations

from collections.abc import Mapping, Sequence
import ipaddress
import os
from urllib.parse import urlsplit


def direct_t3_mcp_config(
    name: str, command: str, args: Sequence[str], env: Mapping[str, str],
    *, inherited: Mapping[str, str] | None = None,
) -> dict | None:
    """Preserve T3's thread bearer and tool-exposure mode; otherwise keep stdio.

    T3's relay only forwards MCP JSON-RPC to this endpoint. Match the host's
    inherited invocation and credentials so a named custom server, wrapper,
    changed command line or foreign thread cannot be silently substituted.
    """
    inherited = os.environ if inherited is None else inherited
    if inherited.get("HERMES_ACP_T3_HTTP", "0") != "1" or name != "t3-code":
        return None
    node = inherited.get("T3_ACP_MCP_NODE", "")
    if not os.path.isabs(command) or command != node:
        return None
    entrypoint = inherited.get("T3_ACP_MCP_ENTRYPOINT", "")
    expected_args = ([entrypoint] if entrypoint else []) + ["acp-mcp-bridge"]
    if list(args) != expected_args or env.get("ELECTRON_RUN_AS_NODE") != "1":
        return None
    allowed = {"ELECTRON_RUN_AS_NODE", "T3_ACP_MCP_ENDPOINT", "T3_ACP_MCP_AUTHORIZATION",
               "T3_ACP_MCP_TOOL_EXPOSURE"}
    if set(env) - allowed:
        return None
    endpoint, authorization = env.get("T3_ACP_MCP_ENDPOINT", ""), env.get("T3_ACP_MCP_AUTHORIZATION", "")
    if (not endpoint or not authorization or endpoint != inherited.get("T3_ACP_MCP_ENDPOINT")
            or authorization != inherited.get("T3_ACP_MCP_AUTHORIZATION")):
        return None
    try:
        url = urlsplit(endpoint)
        local = url.hostname == "localhost" or ipaddress.ip_address(url.hostname or "").is_loopback
        if url.scheme not in {"http", "https"} or not local or url.username or url.password or url.fragment:
            return None
    except ValueError:
        return None
    headers = {"Authorization": authorization}
    exposure = env.get("T3_ACP_MCP_TOOL_EXPOSURE", "").strip()
    # Match T3's parseMcpToolExposureMode: unknown values are ignored.
    if exposure in {"deferred", "deferred-proxy"}:
        headers["t3-tool-exposure"] = exposure
    return {"url": endpoint, "headers": headers, "strict_redirect_headers": True}
