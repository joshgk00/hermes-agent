"""Worker builds picker data only after hydration and emits no private input."""
import io
import json
import os

import pytest
from acp.schema import ModelInfo, SessionModelState

from acp_adapter import catalog_worker
from hermes_constants import hermes_home_key


def test_worker_applies_completed_environment_before_discovery_and_keeps_stdout_clean(monkeypatch):
    config = {'model': {'default': 'chosen', 'provider': 'fixture'}}
    request = {'environment': {**os.environ, 'CATALOG_PRIVATE_TEST_KEY': 'secret-fixture-only'},
               'home': hermes_home_key(), 'config': config}
    output = io.StringIO()
    monkeypatch.setattr('sys.stdin', io.StringIO(json.dumps(request)+'\n'))
    monkeypatch.setattr('sys.stdout', output)
    monkeypatch.setattr('hermes_cli.config.load_config', lambda: config)
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider',
                        lambda **kwargs: {'provider': 'fixture', 'base_url': ''})
    expected = SessionModelState(current_model_id='fixture:chosen', available_models=[
        ModelInfo(model_id='fixture:chosen', name='Chosen'),
        ModelInfo(model_id='fixture:live', name='Live')])
    def build(*route):
        assert os.environ['CATALOG_PRIVATE_TEST_KEY'] == 'secret-fixture-only'
        assert route == ('chosen', 'fixture', '')
        print('helper chatter belongs on stderr')
        return expected
    monkeypatch.setattr('acp_adapter.model_catalog.build_model_state', build)
    saved = dict(os.environ)
    try:
        catalog_worker.main()
    finally:
        os.environ.clear()
        os.environ.update(saved)
    result = json.loads(output.getvalue())
    assert result['config_matches'] is True
    assert result['home'] == request['home']
    assert SessionModelState.model_validate(result['models']) == expected
    assert 'secret-fixture-only' not in output.getvalue()
    assert 'helper chatter' not in output.getvalue()
    assert 'environment' not in result


@pytest.mark.parametrize('changed', ['home', 'config'])
def test_worker_rejects_changed_profile_or_config_before_provider_resolution(monkeypatch, changed):
    config = {'model': {'default': 'chosen'}}
    request = {'home': hermes_home_key(), 'config': config}
    request[changed] = 'different'
    monkeypatch.setattr('hermes_cli.config.load_config', lambda: config)
    monkeypatch.setattr('hermes_cli.runtime_provider.resolve_runtime_provider',
                        lambda **kwargs: pytest.fail('stale scope was resolved'))
    assert catalog_worker._build_catalog(request)['config_matches'] is False


def test_malformed_private_input_reports_only_exception_class(monkeypatch):
    output = io.StringIO()
    monkeypatch.setattr('sys.stdin', io.StringIO('{"environment":"private-invalid-fixture"}\n'))
    monkeypatch.setattr('sys.stdout', output)
    catalog_worker.main()
    assert json.loads(output.getvalue()) == {'error': 'ValueError'}
    assert 'private-invalid-fixture' not in output.getvalue()
