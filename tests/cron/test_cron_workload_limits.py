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
    from hermes_state import SessionDB
    observed = {}
    cfg = {"model": {"default": "test-model", "provider": "test-provider"},
           "agent": {"max_turns": 90},
           "fallback_providers": [{"provider": "paid", "model": "fallback"}],
           "cron": {"max_turns": 8, "fallback_providers": [], "preflight": False}}
    (tmp_path / "config.yaml").write_text(json.dumps(cfg))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setenv("HERMES_MODEL", "test-model")
    monkeypatch.setattr(scheduler, "_get_hermes_home", lambda: tmp_path)
    monkeypatch.setattr(scheduler, "_guard_job_credential_exfil", lambda job: None)
    monkeypatch.setattr("tools.mcp_tool_discovery.discover_mcp_tools", list)
    monkeypatch.setattr("hermes_cli.runtime_provider.resolve_runtime_provider",
        lambda **kw: {"api_key": "test", "provider": "test-provider", "base_url": None})
    class Agent:
        def __init__(self, **kw):
            observed.update(kw)
        def run_conversation(self, prompt, **kw):
            return {"completed": True, "failed": False, "final_response": "verified", "turn_exit_reason": ""}
        def close(self):
            pass
    monkeypatch.setattr("run_agent.AIAgent", Agent)
    success, _, final, error = scheduler.run_job({"id": "budget-integration", "name": "budget", "prompt": "check", "model": "test-model", "provider": "test-provider"})
    assert success, error
    assert final == "verified"
    assert observed["max_iterations"] == 8
    assert not observed["fallback_model"]
    assert json.loads((tmp_path / "config.yaml").read_text()) == cfg
