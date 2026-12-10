"""Native MCP startup must retain portable MCP while avoiding unrelated plugin joins."""
from types import SimpleNamespace

import pytest

from tools.mcp import transport


@pytest.mark.parametrize('state', ['none', 'enabled', 'already-loaded', 'probe-failed'])
def test_portable_manifest_gate_preserves_required_discovery(monkeypatch, state):
    from hermes_cli import plugins
    from hermes_cli import config as _config
    from hermes_cli import mcp_config

    portable = {'portable-worker': {'command': 'portable-command'}}
    loaded = dict(portable) if state == 'already-loaded' else {}
    discovered = []
    manager = SimpleNamespace(get_portable_mcp_servers=lambda: dict(loaded))

    def discover():
        discovered.append(True)
        if state != 'none':
            loaded.update(portable)

    def probe(config):
        if state == 'probe-failed':
            raise OSError('fixture read failure')
        return state == 'enabled'

    monkeypatch.setattr(plugins, 'get_plugin_manager', lambda: manager)
    monkeypatch.setattr(plugins, 'discover_plugins', discover)
    monkeypatch.setattr(plugins, 'has_enabled_agent_plugin_mcp', probe)
    monkeypatch.setattr(_config, 'load_config', lambda: {'plugins': {'enabled': ['plugin']}})
    monkeypatch.setattr(mcp_config, 'apply_portable_server_overrides', lambda name, cfg, user_cfg: cfg)
    native = {'native': {'command': 'native-command'}}
    transport._portable_mcp_servers(native)
    assert native['native'] == {'command': 'native-command'}
    assert discovered == ([] if state == 'none' else [True])
    assert ('portable-worker' in native) is (state != 'none')
