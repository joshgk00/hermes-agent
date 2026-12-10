"""SDK defaults are not cache instructions sent by an older server."""

import asyncio

from mcp.types import ListToolsResult

from tools.mcp import schema as mcp_schema_cache
from tools.mcp.connection import _paginate_full_list


def test_absent_wire_hints_do_not_turn_a_legacy_manifest_immediately_stale(tmp_path, monkeypatch):
    monkeypatch.setattr(mcp_schema_cache, "_cache_path", lambda: tmp_path / "cache.json")
    response = ListToolsResult.model_validate({"tools": []})

    async def list_tools():
        return response

    hints = {}
    asyncio.run(_paginate_full_list(list_tools, "tools", "fixture", cache_meta_out=hints))
    mcp_schema_cache.write_cache_entry("fixture", "fp", tools=[], **hints)
    assert hints == {}
    assert mcp_schema_cache.get_cached_entry("fixture", "fp") is not None


def test_explicit_zero_ttl_still_prevents_cache_use(tmp_path, monkeypatch):
    monkeypatch.setattr(mcp_schema_cache, "_cache_path", lambda: tmp_path / "cache.json")
    response = ListToolsResult.model_validate({"tools": [], "ttlMs": 0, "cacheScope": "private"})

    async def list_tools():
        return response

    hints = {}
    asyncio.run(_paginate_full_list(list_tools, "tools", "fixture", cache_meta_out=hints))
    assert hints == {"ttl_ms": 0, "cache_scope": "private"}
    mcp_schema_cache.write_cache_entry("fixture", "fp", tools=[], **hints)
    assert mcp_schema_cache.get_cached_entry("fixture", "fp") is None
