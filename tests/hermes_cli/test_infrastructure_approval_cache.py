"""Cached approval is not a new human decision or an infrastructure retry grant."""
import hashlib

from tests import infrastructure_fixtures as fixtures
from tests.infrastructure_fixtures import (
    _events, _make_task, _prepare, _run, _run_required_probes,
    approval_mod, ir, kb_connect, pytest,
)

fx = fixtures.fx
approvals = fixtures.approvals


def _cache(scope, session, pattern):
    if scope == "session":
        approval_mod.approve_session(session, pattern)
    else:
        approval_mod.approve_permanent(pattern)
    assert approval_mod.is_approved(session, pattern)


@pytest.mark.parametrize("scope", ["session", "always"])
def test_cached_tool_approval_has_no_fresh_response_provenance(fx, approvals, scope):
    sink = approvals()
    pattern = "plugin_rule:ordinary-fixture-rule"
    _cache(scope, sink.session_key, pattern)
    decision = approval_mod.request_tool_approval(
        "terminal", "ordinary fixture approval", rule_key="ordinary-fixture-rule"
    )
    assert decision["approved"] is True  # ordinary cached behavior stays supported
    assert sink.cards == []
    assert not decision.get("user_approved")
    assert not decision.get("decision_id")


@pytest.mark.parametrize("scope", ["session", "always"])
def test_consumed_action_and_absent_readback_need_new_decisions(fx, approvals, scope):
    fx.write_config(max_attempts=4)
    task_id = _make_task()
    plan = _prepare(task_id)
    _run_required_probes(fx, task_id)
    initial = approvals()
    assert _run(fx, task_id, fx.mutate)["exit_code"] == 0
    assert initial.cards and fx.applies() == 1
    command_digest = hashlib.sha256(fx.mutate.encode()).hexdigest()
    exact_key = hashlib.sha256(
        f"{task_id}:{plan['plan_digest']}:{command_digest}".encode()
    ).hexdigest()
    pattern = f"plugin_rule:infrastructure:{exact_key}"
    assert initial.cards[-1]["pattern_key"] == pattern
    first_id = _events(task_id, ir.EVENT_APPROVED)[0]["payload"]["decision_id"]
    _cache(scope, initial.session_key, pattern)

    # Reconcile each consumed attempt as absent. Cached scope must not mint
    # another grant, including a third attempt with a budget larger than two.
    for consumed in (1, 2):
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        denied = approvals(answer="deny")
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked", blocked
        assert len(denied.cards) == 1, "cached scope bypassed the real human surface"
        assert denied.cards[0]["allow_session"] is False
        assert denied.cards[0]["allow_permanent"] is False
        assert fx.applies() == consumed
        assert len(_events(task_id, ir.EVENT_APPROVED)) == consumed
        assert len(_events(task_id, ir.EVENT_STARTED)) == consumed
        fresh = approvals()
        assert _run(fx, task_id, fx.mutate)["exit_code"] == 0
        assert len(fresh.cards) == 1
        assert fx.applies() == consumed + 1
    grants = _events(task_id, ir.EVENT_APPROVED)
    ids = [row["payload"]["decision_id"] for row in grants]
    assert ids[0] == first_id and len(set(ids)) == 3
    assert all(row["payload"]["choice"] == "once" for row in grants)


@pytest.mark.parametrize("answer", ["session", "always"])
def test_broader_inline_answer_is_refused_and_never_persisted(fx, approvals, answer):
    task_id = _make_task()
    _prepare(task_id)
    _run_required_probes(fx, task_id)
    sink = approvals(answer=answer)
    blocked = _run(fx, task_id, fx.mutate)
    assert blocked["status"] == "blocked", blocked
    assert len(sink.cards) == 1
    pattern = sink.cards[0]["pattern_key"]
    assert not approval_mod.is_approved(sink.session_key, pattern)
    assert not approval_mod._is_permanently_approved(pattern)
    assert fx.applies() == 0
    assert not _events(task_id, ir.EVENT_APPROVED)
    once = approvals()
    assert _run(fx, task_id, fx.mutate)["exit_code"] == 0
    assert len(once.cards) == 1
    assert fx.applies() == 1


@pytest.mark.parametrize("choice", ["session", "always", "", "unexpected"])
def test_ledger_refuses_non_once_human_scope(fx, choice):
    task_id = _make_task()
    _prepare(task_id)
    with kb_connect.connect_closing() as conn:
        with pytest.raises(ir.InfrastructureReliabilityError, match="one-action"):
            ir.bind_approval(conn, task_id, fx.mutate, decision={
                "user_approved": True, "decision_id": "real-but-broader", "choice": choice,
            })
    assert not _events(task_id, ir.EVENT_APPROVED)


@pytest.mark.parametrize("scope", ["session", "always"])
def test_broad_dangerous_pattern_response_needs_exact_action_prompt(fx, approvals, monkeypatch, scope):
    task_id = _make_task()
    _prepare(task_id)
    _run_required_probes(fx, task_id)
    detect = approval_mod.detect_dangerous_command
    dangerous_pattern = f"fixture-dangerous-pattern:{scope}"
    monkeypatch.setattr(approval_mod, "detect_dangerous_command", lambda command:
        (True, dangerous_pattern, "fixture dangerous command")
        if command == fx.mutate else detect(command))
    broad = approvals(answer=scope)
    blocked = _run(fx, task_id, fx.mutate)
    assert blocked["status"] == "blocked", blocked
    assert len(broad.cards) == 2
    assert broad.cards[0]["pattern_key"] == dangerous_pattern
    assert broad.cards[1]["pattern_key"].startswith("plugin_rule:infrastructure:")
    assert broad.cards[1]["allow_session"] is False
    assert not _events(task_id, ir.EVENT_APPROVED)
    assert fx.applies() == 0
    # The generic cache still works, but cannot replace the exact action prompt.
    once = approvals()
    assert _run(fx, task_id, fx.mutate)["exit_code"] == 0
    assert len(once.cards) == 1
    assert once.cards[0]["pattern_key"] == broad.cards[1]["pattern_key"]
    assert fx.applies() == 1


@pytest.mark.parametrize("answer", ["once", "session", "always", "unexpected"])
def test_cli_one_action_surface_preserves_actual_response(fx, monkeypatch, answer):
    monkeypatch.setattr(approval_mod, "_is_interactive_cli", lambda: True)
    monkeypatch.setattr(approval_mod, "_is_gateway_approval_context", lambda: False)
    monkeypatch.setattr(approval_mod, "_is_single_query_approval_context", lambda: False)
    monkeypatch.setattr(approval_mod, "_is_cron_approval_context", lambda: False)
    monkeypatch.delenv("HERMES_EXEC_ASK", raising=False)
    calls = []

    def callback(command, description, **kwargs):
        calls.append(kwargs)
        return answer

    pattern = "plugin_rule:infrastructure:cli-fixture"
    session = approval_mod.get_current_session_key()
    decision = approval_mod.request_tool_approval(
        "terminal", "CLI fixture", rule_key="infrastructure:cli-fixture",
        approval_callback=callback,
    )
    assert len(calls) == 1
    assert calls[0]["allow_permanent"] is False
    assert calls[0]["allow_session"] is False
    assert decision["approved"] is (answer == "once")
    assert bool(decision.get("user_approved")) is (answer == "once")
    assert bool(decision.get("decision_id")) is (answer == "once")
    assert not approval_mod.is_approved(session, pattern)
