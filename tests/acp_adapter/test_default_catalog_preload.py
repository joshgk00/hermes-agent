"""An early picker is single-use and valid only for the same route, home and config."""

from concurrent.futures import Future
import sys
from types import SimpleNamespace

import pytest

from acp_adapter import model_catalog
from acp_adapter.session import SessionManager


@pytest.mark.parametrize('change', ['none','model','provider','base_url','config','home','expired'])
def test_default_catalog_reuse_is_scoped_fresh_and_consumed(monkeypatch, change):
    config = {'model':{'default':'chosen','provider':'openrouter'}, 'plugins':{'enabled':['fixture']}}
    monkeypatch.setattr('hermes_cli.config.load_config', lambda:config)
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider',
                        lambda **kwargs:{'provider':'openrouter','base_url':'https://route.invalid'})
    clock = [10.0]
    home = ['profile-a']
    monkeypatch.setattr('acp_adapter.session.time.monotonic', lambda:clock[0])
    monkeypatch.setattr('hermes_constants.hermes_home_key', lambda:home[0])
    future = Future()
    preload = (('chosen','openrouter','https://route.invalid'),future)
    monkeypatch.setattr(model_catalog,'preload_model_state',lambda *args:preload)
    manager = SessionManager()
    manager.preload_default_model_state()
    route = list(preload[0])
    if change in ['model','provider','base_url']:
        route[['model','provider','base_url'].index(change)] = 'different'
    if change == 'config':
        config = {**config,'plugins':{'enabled':['new-provider']}}
    if change == 'home':
        home[0] = 'profile-b'
    if change == 'expired':
        clock[0] = 16.0
    result = manager._take_startup_model_preload(*route,config)
    assert (result is preload) is (change == 'none')
    assert manager._take_startup_model_preload(*route,config) is None
    assert not future.done()  # checking a mismatch must not wait for the network


def test_agent_build_consumes_early_catalog_instead_of_starting_a_second_one(monkeypatch):
    config = {'model':{'default':'chosen','provider':'openrouter'}}
    monkeypatch.setattr('hermes_cli.config.load_config', lambda:config)
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider',
                        lambda **kwargs:{'provider':'openrouter','base_url':'https://route.invalid'})
    monkeypatch.setattr('hermes_cli.mcp_startup.ensure_mcp_discovery_before_agent_build',lambda **kwargs:None)
    monkeypatch.setattr('acp_adapter.session._register_task_cwd',lambda *args:None)
    monkeypatch.setitem(sys.modules,'run_agent',SimpleNamespace(AIAgent=lambda **kwargs:SimpleNamespace(**kwargs)))
    future, calls = Future(), []

    def preload(*route):
        calls.append(route)
        return tuple(route),future

    monkeypatch.setattr(model_catalog,'preload_model_state',preload)
    manager = SessionManager()
    monkeypatch.setattr(manager,'_get_db',lambda:None)
    manager.preload_default_model_state()
    agent = manager._make_agent(session_id='fixture',cwd='.',enabled_toolsets=['terminal'])
    assert len(calls) == 1
    assert agent._acp_model_state_preload == (('chosen','openrouter','https://route.invalid'),future)
