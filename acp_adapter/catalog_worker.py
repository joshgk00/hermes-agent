"""Private catalog IPC worker; constructs no AIAgent and owns no conversation."""
from __future__ import annotations

import contextlib
import json
import os
import sys


def _build_catalog(request: dict) -> dict:
    from hermes_cli.config import load_config
    from hermes_cli.runtime_provider import resolve_runtime_provider
    from hermes_constants import hermes_home_key
    from acp_adapter.model_catalog import build_model_state

    home = hermes_home_key()
    config = load_config()
    if home != request['home'] or config != request['config']:
        return {'home': home, 'config_matches': False}
    model_config = config.get('model')
    if isinstance(model_config, dict):
        model, provider = str(model_config.get('default') or ''), model_config.get('provider')
    else:
        model, provider = str(model_config or '').strip(), None
    runtime = resolve_runtime_provider(requested=provider, target_model=model or None)
    route = tuple(str(value or '').strip() for value in (model, runtime['provider'], runtime.get('base_url')))
    state = build_model_state(*route)
    return {'home': home, 'config_matches': True, 'route': route,
            'models': state.model_dump(mode='json', by_alias=True) if state is not None else None}


def main() -> None:
    wire = sys.stdout
    with contextlib.redirect_stdout(sys.stderr):
        from agent.ssl_verify import install_truststore

        install_truststore()
        # These imports are client-free; provider discovery waits for the hydrated snapshot.
        import acp
        import requests

        line = sys.stdin.readline()
        if not line:
            return
        try:
            request = json.loads(line)
            environment = request['environment']
            if not isinstance(environment, dict) or not all(
                    isinstance(key, str) and isinstance(value, str) for key, value in environment.items()):
                raise ValueError('invalid catalog environment')
            os.environ.clear()
            os.environ.update(environment)
            result = _build_catalog(request)
        except (KeyError, TypeError, ValueError) as exc:
            # Validation errors can contain private input: send only the exception class.
            result = {'error': type(exc).__name__}
    wire.write(json.dumps(result) + '\n')
    wire.flush()


if __name__ == '__main__':
    main()
