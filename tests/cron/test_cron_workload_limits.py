from copy import deepcopy
import pytest
from cron.scheduler import _apply_cron_workload_limits
from hermes_cli.fallback_config import get_fallback_chain


def test_cron_limits_do_not_change_chat_or_legacy_fallback():
    cfg = {"agent": {"max_turns": 90}, "fallback_providers": [{"provider": "paid", "model": "a"}],
           "fallback_model": {"provider": "legacy", "model": "b"},
           "cron": {"max_turns": 24, "job_max_turns": {"small": 8}, "fallback_providers": []}}
    original = deepcopy(cfg)
    result = _apply_cron_workload_limits(cfg, {"id": "small"})
    assert result["agent"]["max_turns"] == 8
    assert get_fallback_chain(result) == []
    assert cfg == original
    assert len(get_fallback_chain(cfg)) == 2
    assert _apply_cron_workload_limits(cfg, {"id": "other"})["agent"]["max_turns"] == 24


def test_absent_limits_preserve_behavior_and_smaller_global_cap():
    cfg = {"agent": {"max_turns": 5}}
    assert _apply_cron_workload_limits(cfg, {}) == cfg
    cfg["cron"] = {"max_turns": 24}
    assert _apply_cron_workload_limits(cfg, {})["agent"]["max_turns"] == 5


@pytest.mark.parametrize("limit", [0, -1, True, "unlimited", "24"])
def test_invalid_budget_rejected(limit):
    with pytest.raises(ValueError):
        _apply_cron_workload_limits({"cron": {"max_turns": limit}}, {})


def test_run_job_passes_private_limits_to_agent(tmp_path, monkeypatch):
    import json
    from cron import scheduler
    cfg = {"model": {"default": "test-model", "provider": "test-provider"},
           "agent": {"max_turns": 90},
           "fallback_providers": [{"provider": "paid", "model": "fallback"}],
           "cron": {"max_turns": 8, "fallback_providers": [], "preflight": False}}
    (tmp_path / "config.yaml").write_text(json.dumps(cfg))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_MODEL", "test-model")
    monkeypatch.setattr(scheduler, "_get_hermes_home", lambda: tmp_path)
    monkeypatch.setattr(scheduler, "_guard_job_credential_exfil", lambda job: None)
    monkeypatch.setattr("hermes_cli.runtime_provider.resolve_runtime_provider",
        lambda **kw: {"api_key": "test", "provider": "test-provider", "base_url": None})

    captured = {}

    class _Stop(Exception):
        pass

    def fake_setup(job, job_id, job_name, jc):
        captured.update(jc.cfg)
        raise _Stop

    monkeypatch.setattr(scheduler, "_resolve_cron_agent_setup", fake_setup)
    # cron jobs fire through the gateway owner; bind an in-process execution context so the
    # in-process branch runs instead of the RPC transport.
    import types
    authority = types.SimpleNamespace(persistence=types.SimpleNamespace(sessions=None))
    monkeypatch.setattr("gateway.session_cron.current_execution",
                        lambda: (authority, "cron-session", "budget-integration", None))
    # v1.0.0 catches agent-setup failures and records them in the run outcome instead of
    # propagating; the limits must still be visible to the setup path.
    scheduler.run_job({"id": "budget-integration", "name": "budget", "prompt": "check",
                       "model": "test-model", "provider": "test-provider"})
    assert captured["agent"]["max_turns"] == 8
    assert captured["fallback_providers"] == []
    assert "fallback_model" not in captured
    # the ambient config on disk is untouched
    assert json.loads((tmp_path / "config.yaml").read_text()) == cfg
