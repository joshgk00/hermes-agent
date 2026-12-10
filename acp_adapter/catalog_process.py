"""Single-use picker preparation in an owned, short-lived canonical runtime."""
from __future__ import annotations

from concurrent.futures import Future, InvalidStateError
from contextlib import contextmanager
from contextvars import copy_context
from copy import deepcopy
import json
import logging
import os
from pathlib import Path
import subprocess
import threading

logger = logging.getLogger(__name__)
RESPONSE_TIMEOUT = 10.0


def _plain_profile_home() -> str | None:
    from agent.secret_scope import current_secret_scope, is_multiplex_active, serves_routed_profile
    from hermes_constants import get_hermes_home_override, hermes_home_key

    if (current_secret_scope() is not None or is_multiplex_active() or serves_routed_profile()
            or get_hermes_home_override() is not None):
        return None
    return hermes_home_key()


class CatalogProcess:
    """Own a Popen handle, its private pipes, and one scoped catalog snapshot."""

    def __init__(self, process: subprocess.Popen, home: str):
        self.process = process
        self.home = home
        self.future = Future()
        self._config = None
        self._environment = None
        self._claimed = False
        self._lock = threading.Lock()
        self._close_lock = threading.Lock()
        self._pipes_lock = threading.Lock()
        self._reader = None

    def hydrate(self) -> bool:
        """Send the completed environment only after the parent's external sources finish."""
        if _plain_profile_home() != self.home:
            self.close()
            return False
        from hermes_cli.config import load_config_readonly

        try:
            self._config = deepcopy(load_config_readonly())
            self._environment = dict(os.environ)
            request = json.dumps({'environment': self._environment, 'home': self.home,
                                  'config': self._config}) + '\n'
        except (OSError, RuntimeError, TypeError, ValueError, AttributeError):
            self.close()
            return False
        self._reader = threading.Thread(target=copy_context().run, args=(self._exchange, request),
                                        name='acp-catalog-process', daemon=True)
        self._reader.start()
        return True

    def _exchange(self, request: str) -> None:
        try:
            output, _ = self.process.communicate(request, timeout=RESPONSE_TIMEOUT)
            if self.process.returncode:
                raise RuntimeError('catalog worker exited unsuccessfully')
            response = json.loads(output)
            if not isinstance(response, dict) or response.get('home') != self.home:
                raise ValueError('catalog worker returned another profile')
            if response.get('config_matches') is not True:
                raise ValueError('catalog configuration changed during preparation')
            if not self.future.done():
                self.future.set_result(response)
        except (OSError, ValueError, TypeError, RuntimeError, subprocess.SubprocessError, InvalidStateError) as exc:
            # Neither exceptions nor requests may disclose the private environment.
            self._stop_process()
            if not self.future.done():
                self.future.set_exception(RuntimeError(type(exc).__name__))
        finally:
            self._close_pipes()

    def claim(self, config: dict) -> Future | None:
        """Never reuse an early snapshot across profiles, config changes, or sessions."""
        with self._lock:
            if self._claimed or self._config != config or not self.environment_current():
                return None
            self._claimed = True
            return self.future

    def environment_current(self) -> bool:
        """Plugin discovery may hydrate more credentials before the agent is constructed."""
        return _plain_profile_home() == self.home and self._environment == dict(os.environ)

    def _stop_process(self) -> None:
        """The unreaped Popen handle establishes ownership; no argv/PID search is involved."""
        with self._close_lock:
            if self.process.poll() is None:
                from hermes_cli._subprocess_compat import kill_process_tree

                kill_process_tree(self.process)
                try:
                    self.process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    self.process.kill()
                    self.process.wait()

    def _close_pipes(self) -> None:
        with self._pipes_lock:
            for stream in (self.process.stdin, self.process.stdout):
                if stream is not None and not stream.closed:
                    stream.close()

    def close(self) -> None:
        """Stop the owned worker before joining its reader; never close a live reader's FD."""
        self._stop_process()
        reader = self._reader
        if reader is not None and reader is not threading.current_thread():
            reader.join(timeout=2)
        if reader is None or not reader.is_alive() or reader is threading.current_thread():
            self._close_pipes()
        if not self.future.done():
            self.future.cancel()


@contextmanager
def prepare_catalog_process(*, enabled: bool):
    """Unsupported scopes and unavailable source launchers retain the normal thread path."""
    prepared = None
    if enabled:
        from hermes_platform.host.facts import os_family

        home = _plain_profile_home()
        launcher = Path(__file__).resolve().parent.parent / '.hermes' / 'bin' / 'hermes-acp'
        if os_family() != 'win32' and home is not None and os.access(launcher, os.X_OK):
            try:
                process = subprocess.Popen(
                    [str(launcher), '--run-module', 'acp_adapter.catalog_worker'],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                    text=True, encoding='utf-8',
                    start_new_session=True,  # detached-spawn: ok — dedicated ACP catalog worker process group, explicitly closed by CatalogProcess.close()
                )
                prepared = CatalogProcess(process, home)
            except OSError:
                logger.debug('ACP catalog process unavailable; using the normal picker')
    try:
        yield prepared
    finally:
        if prepared is not None:
            prepared.close()
