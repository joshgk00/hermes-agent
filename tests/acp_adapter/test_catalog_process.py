"""Prepared picker scopes, private IPC, complete fallbacks, and owned process cleanup."""
from concurrent.futures import Future
from contextlib import contextmanager
from contextvars import ContextVar
import io
import json
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace

import pytest
from acp.schema import ModelInfo, SessionModelState

from acp_adapter import catalog_process, entry, model_catalog
from acp_adapter.session import SessionManager
from hermes_constants import hermes_home_key, reset_hermes_home_override, set_hermes_home_override
from agent.secret_scope import reset_secret_scope, set_secret_scope


class ReplyProcess:
    returncode = 0

    def __init__(self, reply):
        self.stdin, self.stdout = io.StringIO(), io.StringIO()
        self.reply = reply
        self.request = None

    def communicate(self, request, timeout):
        self.request = json.loads(request)
        return json.dumps(self.reply(self.request)), None

    def poll(self):
        return self.returncode


def _picker():
    return SessionModelState(current_model_id='fixture:chosen', available_models=[
        ModelInfo(model_id='fixture:chosen', name='Chosen'),
        ModelInfo(model_id='custom:second:live', name='Live alternative')])


def test_snapshot_is_private_detached_and_claimed_only_once(monkeypatch):
    cfg = {'model': {'default': 'chosen'}, 'fixture': {'values': ['original']}}
    monkeypatch.setattr('hermes_cli.config.load_config_readonly', lambda: cfg)
    monkeypatch.setenv('CATALOG_TEST_PRIVATE_KEY', 'private-fixture-only')
    process = ReplyProcess(lambda r: {'home': r['home'], 'config_matches': True,
                                     'route': ['chosen', 'fixture', ''], 'models': _picker().model_dump()})
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    try:
        assert prepared.hydrate()
        response = prepared.future.result(timeout=3)
        assert process.request['environment']['CATALOG_TEST_PRIVATE_KEY'] == 'private-fixture-only'
        assert 'private-fixture-only' not in json.dumps(response)
        cfg['fixture']['values'].append('changed')
        assert prepared.claim(cfg) is None
        cfg['fixture']['values'].pop()
        assert prepared.claim(cfg) is prepared.future
        assert prepared.claim(cfg) is None
    finally:
        prepared.close()
    assert process.stdin.closed and process.stdout.closed


@pytest.mark.parametrize('scope', ['secret', 'home'])
def test_scoped_parent_uses_existing_in_process_path(monkeypatch, tmp_path, scope):
    token = (set_secret_scope({'KEY': 'fixture'}, profile_home=str(tmp_path)) if scope == 'secret'
             else set_hermes_home_override(tmp_path))
    monkeypatch.setattr(catalog_process.subprocess, 'Popen', lambda *a, **k: pytest.fail('scope escaped into a process'))
    try:
        assert catalog_process._plain_profile_home() is None
        with catalog_process.prepare_catalog_process(enabled=True) as prepared:
            assert prepared is None
    finally:
        (reset_secret_scope if scope == 'secret' else reset_hermes_home_override)(token)


def test_scope_change_before_hydration_closes_unused_worker():
    process = ReplyProcess(lambda r: pytest.fail('credentials must not be sent after scope changed'))
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    token = set_secret_scope({'KEY': 'other-profile'})
    try:
        assert not prepared.hydrate()
        assert prepared.future.cancelled()
        assert process.request is None
    finally:
        reset_secret_scope(token)
        prepared.close()


def test_credentials_changed_during_plugin_discovery_invalidate_early_picker(monkeypatch):
    config = {'model': {'default': 'chosen', 'provider': 'fixture'}}
    monkeypatch.setattr('hermes_cli.config.load_config', lambda: config)
    monkeypatch.setattr('hermes_cli.config.load_config_readonly', lambda: config)
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider',
                        lambda **kwargs: {'provider': 'fixture', 'base_url': ''})
    future = Future()
    route = ('chosen', 'fixture', '')
    monkeypatch.setattr(model_catalog, 'preload_model_state', lambda *args, **kwargs: (route, future))
    process = ReplyProcess(lambda r: {'home': r['home'], 'config_matches': True})
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    try:
        assert prepared.hydrate()
        prepared.future.result(timeout=3)
        manager = SessionManager()
        manager._startup_catalog_process = prepared
        manager.preload_default_model_state()
        monkeypatch.setenv('CATALOG_PLUGIN_PRIVATE_KEY', 'newly-hydrated-fixture')
        assert manager._take_startup_model_preload(*route, config) is None
        assert not future.done()
    finally:
        prepared.close()


@pytest.mark.parametrize('response', [None, {'home': 'different', 'config_matches': True},
                                    {'error': 'fixture-private-error'}, {'config_matches': False}])
def test_invalid_worker_snapshot_becomes_failure_without_disclosing_input(monkeypatch, response):
    monkeypatch.setattr('hermes_cli.config.load_config_readonly', dict)
    process = ReplyProcess(lambda r: response)
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    assert prepared.hydrate()
    with pytest.raises(RuntimeError) as failure:
        prepared.future.result(timeout=3)
    prepared.close()
    assert 'fixture-private-error' not in str(failure.value)


@pytest.mark.platforms('posix')
def test_cleanup_stops_owned_waiting_process_and_closes_pipes():
    process = subprocess.Popen([sys.executable, '-u', '-c',
        "import threading; print('ready',flush=True); threading.Event().wait(30)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        text=True, start_new_session=True)
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    try:
        assert process.stdout.readline() == 'ready\n'
        assert process.poll() is None
    finally:
        prepared.close()
    assert process.poll() is not None
    assert prepared.future.cancelled()
    assert process.stdin.closed and process.stdout.closed


@pytest.mark.platforms('posix')
def test_worker_timeout_reaps_process_before_publishing_failure(monkeypatch):
    monkeypatch.setattr(catalog_process, 'RESPONSE_TIMEOUT', 2.0)
    monkeypatch.setattr('hermes_cli.config.load_config_readonly', dict)
    process = subprocess.Popen([sys.executable, '-u', '-c',
        "import sys,threading; sys.stdin.read(); threading.Event().wait(30)"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        text=True, start_new_session=True)
    prepared = catalog_process.CatalogProcess(process, hermes_home_key())
    try:
        assert prepared.hydrate()
        with pytest.raises(RuntimeError, match='TimeoutExpired'):
            prepared.future.result(timeout=5)
        assert process.poll() is not None
    finally:
        prepared.close()
    assert process.stdin.closed and process.stdout.closed


@pytest.mark.platforms('posix')
def test_enabled_spawn_uses_source_launcher_and_always_reaps_on_failure(monkeypatch):
    process = ReplyProcess(lambda r: {})
    calls = []
    monkeypatch.setattr(catalog_process.os, 'access', lambda *args: True)
    monkeypatch.setattr(catalog_process.subprocess, 'Popen', lambda command, **kwargs:
                        calls.append((command, kwargs)) or process)
    with pytest.raises(RuntimeError, match='fixture failure'):
        with catalog_process.prepare_catalog_process(enabled=True) as prepared:
            assert prepared is not None
            raise RuntimeError('fixture failure')
    command, kwargs = calls[0]
    assert Path(command[0]).name == 'hermes-acp'
    assert command[1:] == ['--run-module', 'acp_adapter.catalog_worker']
    assert kwargs['start_new_session'] is True
    assert process.stdin.closed and process.stdout.closed


@pytest.mark.parametrize('failure', ['none', 'route', 'missing', 'invalid', 'exception', 'cancelled'])
def test_prepared_catalog_keeps_all_models_or_rebuilds_complete_catalog(monkeypatch, failure):
    expected = _picker()
    future = Future()
    scope = ContextVar('catalog-fixture-scope', default='wrong')
    token = scope.set('owner')
    payload = {'route': ['chosen', 'fixture', ''], 'models': expected.model_dump()}
    if failure == 'route':
        payload['route'] = ['another', 'fixture', '']
    if failure == 'missing':
        payload.pop('models')
    if failure == 'invalid':
        payload['models'] = {'not-a-model-state': True}
    if failure == 'exception':
        future.set_exception(RuntimeError('fixture error'))
    elif failure == 'cancelled':
        future.cancel()
    else:
        future.set_result(payload)
    calls = []
    def build(*route):
        assert scope.get() == 'owner'
        calls.append(route)
        return expected
    monkeypatch.setattr(model_catalog, 'build_model_state', build)
    try:
        _, result = model_catalog.preload_model_state('chosen', 'fixture', '', prepared=future)
        assert result.result(timeout=3).model_dump() == expected.model_dump()
    finally:
        scope.reset(token)
    assert calls == ([] if failure == 'none' else [('chosen', 'fixture', '')])


def test_entry_hydrates_before_dispatch_and_closes_on_credential_failure(monkeypatch):
    calls = []
    worker = SimpleNamespace(hydrate=lambda: calls.append('dispatch'))
    @contextmanager
    def prepare(**kwargs):
        assert kwargs == {'enabled': True}
        calls.append('started')
        try:
            yield worker
        finally:
            calls.append('closed')
    def hydrate():
        calls.append('hydrate-failed')
        raise RuntimeError('credential source failed')
    monkeypatch.setattr(catalog_process, 'prepare_catalog_process', prepare)
    monkeypatch.setattr(entry, '_setup_logging', lambda: None)
    monkeypatch.setattr(entry, '_load_env', hydrate)
    with pytest.raises(RuntimeError, match='credential source failed'):
        entry.main(['--catalog-process'])
    assert calls == ['started', 'hydrate-failed', 'closed']


def test_metadata_check_does_not_start_catalog_process(monkeypatch):
    monkeypatch.setattr(catalog_process, 'prepare_catalog_process',
                        lambda **kwargs: pytest.fail('metadata check spawned a process'))
    monkeypatch.setattr(entry, '_run_check', lambda: None)
    entry.main(['--check', '--catalog-process'])
