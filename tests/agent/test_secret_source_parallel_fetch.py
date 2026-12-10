"""Independent fetches overlap; application keeps ordered, protected provenance."""

import threading
from contextvars import ContextVar

from agent.secret_sources import registry
from agent.secret_sources.base import SecretSource, FetchResult, ErrorKind, source_child_env


class FixtureSource(SecretSource):
    def __init__(self, name, shape, fetch):
        self.name, self.shape, self._fetch = name, shape, fetch

    def fetch(self, cfg, home_path):
        return self._fetch()

    def override_existing(self, cfg):
        return True

    def protected_env_vars(self, cfg):
        return {'BOOTSTRAP_KEY'}


def test_fetches_overlap_without_changing_merge_or_profile_context(tmp_path, monkeypatch):
    owner = ContextVar('parallel_secret_owner', default='unbound')
    token = owner.set('profile-a')
    first_started, second_started = threading.Event(), threading.Event()
    seen = []
    initial = {'HERMES_HOME':str(tmp_path), 'KEEP_KEY':'shell', 'BOOTSTRAP_KEY':'bootstrap'}

    def mapped_fetch():
        first_started.set()
        assert second_started.wait(timeout=5), 'second source did not start while first was fetching'
        seen.append((owner.get(), dict(source_child_env())))
        return FetchResult(secrets={'SHARED_KEY':'mapped', 'KEEP_KEY':'mapped', 'BOOTSTRAP_KEY':'forbidden'})

    def bulk_fetch():
        assert first_started.wait(timeout=5)
        seen.append((owner.get(), dict(source_child_env())))
        second_started.set()
        return FetchResult(secrets={'SHARED_KEY':'bulk', 'BULK_KEY':'bulk'})

    mapped = FixtureSource('mapped', 'mapped', mapped_fetch)
    bulk = FixtureSource('bulk', 'bulk', bulk_fetch)
    monkeypatch.setattr(registry, '_ordered_enabled_sources', lambda *a,**kw:[bulk,mapped])
    env = dict(initial)
    try:
        result = registry.apply_all({'preserve_existing':['KEEP_KEY']}, tmp_path, env)
    finally:
        second_started.set()
        owner.reset(token)
    assert all(source.result.ok for source in result.sources)
    assert env == {**initial, 'SHARED_KEY':'mapped', 'BULK_KEY':'bulk'}
    assert result.provenance['SHARED_KEY'].source == 'mapped'
    assert [source.name for source in result.sources] == ['mapped','bulk']
    assert result.sources[0].skipped_existing == ['KEEP_KEY']
    assert result.sources[0].skipped_protected == ['BOOTSTRAP_KEY']
    assert len(seen) == 2
    assert all(scope == 'profile-a' for scope, snapshot in seen)
    assert all('SHARED_KEY' not in snapshot for scope, snapshot in seen)


def test_timeout_does_not_discard_successful_sibling(tmp_path, monkeypatch):
    release, stopped = threading.Event(), threading.Event()

    def slow_fetch():
        try:
            assert release.wait(timeout=5)
        finally:
            stopped.set()
        return FetchResult(secrets={'LATE_KEY':'must-not-apply'})

    slow = FixtureSource('slow', 'mapped', slow_fetch)
    fast = FixtureSource('fast', 'bulk', lambda:FetchResult(secrets={'FAST_KEY':'available'}))
    monkeypatch.setattr(slow, 'fetch_timeout_seconds', lambda cfg:0.05)
    monkeypatch.setattr(registry, '_ordered_enabled_sources', lambda *a,**kw:[slow,fast])
    env = {'HERMES_HOME':str(tmp_path)}
    try:
        result = registry.apply_all({}, tmp_path, env)
    finally:
        release.set()
    assert stopped.wait(timeout=2)
    assert result.sources[0].result.error_kind == ErrorKind.TIMEOUT
    assert env['FAST_KEY'] == 'available'
    assert 'LATE_KEY' not in env
