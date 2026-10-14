"""Delegated maintenance uses the real terminal, ledger and local fixture route."""
import json
import shutil
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest
import hermes_yaml as yaml

sys.path.insert(0, str(Path.cwd()))
sys.path.insert(1, str(Path.cwd() / "tests"))
from tests import infrastructure_fixtures as fixture_module
from tests.infrastructure_fixtures import (
    _make_task, _prepare, _run, _run_required_probes, OPERATION, OTHER_OPERATION,
)

fx = fixture_module.fx
approvals = fixture_module.approvals
from hermes_cli import kanban_db as kb, kanban_db_connect as kbc
from hermes_cli import infrastructure_reliability as ir
from hermes_cli import infrastructure_reliability_evidence


def configure(fx):
    fx.write_config(delegation={
        "enabled": True, "issuer_profiles": ["chief-of-staff"],
        "routes": ["fixture-guest"], "ttl_seconds": 3600,
        "mandate_reference": "fixture:user-delegated-maintenance",
    })


@contextmanager
def chief(fx, monkeypatch):
    home = fx.home / "profiles" / "chief-of-staff"
    home.mkdir(exist_ok=True)
    shutil.copy2(fx.home / "config.yaml", home / "config.yaml")
    with monkeypatch.context() as m:
        m.setenv("HERMES_HOME", str(home))
        m.delenv("HERMES_KANBAN_TASK", raising=False)
        yield


def grant(fx, conn, tid, command=None):
    from hermes_cli.infrastructure_delegation import authorize
    return authorize(conn, tid, command or fx.mutate,
        expected_plan_digest=ir.latest_plan(conn, tid)["plan_digest"],
        source_reference="fixture:authenticated-user-message",
        request_quote="Update this fixture to the selected stable version.",
        rationale="Exact target and version match the requested maintenance.",
        recovery_evidence="Local fixture backup and recovery contract verified.")


def test_worker_requests_owner_then_executes_once_without_human_prompt(fx, approvals, monkeypatch):
    configure(fx)
    tid = _make_task()
    _prepare(tid)
    _run_required_probes(fx, tid)
    sink = approvals()
    result = _run(fx, tid, fx.mutate)
    assert result.get("decision_owner") == "chief-of-staff", result
    assert fx.applies() == 0
    assert not sink.cards
    with kbc.connect_closing() as conn:
        assert kb.get_task(conn, tid).status == "blocked"
        assert not ir.pending_approval_requests(conn, tid)
        with pytest.raises(PermissionError):
            grant(fx, conn, tid)
        with chief(fx, monkeypatch):
            decision = grant(fx, conn, tid)
            assert decision["user_approved"] is False
            assert grant(fx, conn, tid)["decision_id"] == decision["decision_id"]
        kb.unblock_task(conn, tid)
        kb.claim_task(conn, tid)
    applied = _run(fx, tid, fx.mutate)
    assert applied.get("exit_code") == 0, applied
    assert fx.applies() == 1
    assert not sink.cards
    assert _run(fx, tid, fx.readback).get("exit_code") == 0
    _run(fx, tid, fx.mutate)
    assert fx.applies() == 1
    with kbc.connect_closing() as conn:
        assert ir.validate_handoff(conn, tid)[0]
        with chief(fx, monkeypatch), pytest.raises(PermissionError):
            grant(fx, conn, tid)


@pytest.mark.parametrize("change", [
    "task", "plan", "policy", "revocation", "human_denial", "pending_human",
    "expiry", "command", "assignee",
])
def test_changed_or_revoked_authorization_cannot_execute(fx, approvals, monkeypatch, change):
    from hermes_cli import infrastructure_delegation as delegation
    configure(fx)
    tid = _make_task()
    _prepare(tid)
    _run_required_probes(fx, tid)
    with kbc.connect_closing() as conn:
        with chief(fx, monkeypatch):
            grant(fx, conn, tid)
        def change_task():
            with kb.write_txn(conn):
                conn.execute("UPDATE tasks SET body='Expanded scope' WHERE id=?", (tid,))

        def change_plan():
            _prepare(tid, candidate="changed-target-version")

        def change_policy():
            fx.write_config(delegation={"enabled": False})

        def change_revocation():
            with chief(fx, monkeypatch):
                delegation.revoke(conn, tid, "User cancelled execution")

        def change_human_denial():
            with kb.write_txn(conn):
                kb._append_event(conn, tid, ir.EVENT_APPROVAL_DECIDED, {"approved": False})

        def change_pending_human():
            with kb.write_txn(conn):
                kb._append_event(conn, tid, ir.EVENT_APPROVAL_REQUESTED, {
                    "request_id": "fixture-pending", "expires_at": 9999999999,
                })

        def change_assignee():
            with kb.write_txn(conn):
                conn.execute("UPDATE tasks SET assignee='personal-assistant' WHERE id=?", (tid,))

        def change_expiry():
            with kb.write_txn(conn):
                row = ir._event_rows(conn, tid, (ir.EVENT_APPROVED,))[-1]
                payload = row["payload"];payload["expires_at"] = 1
                conn.execute("UPDATE task_events SET payload=? WHERE id=?",
                             (json.dumps(payload), row["id"]))

        changes = {
            "task": change_task,
            "plan": change_plan,
            "policy": change_policy,
            "revocation": change_revocation,
            "human_denial": change_human_denial,
            "pending_human": change_pending_human,
            "assignee": change_assignee,
            "expiry": change_expiry,
            "command": lambda: None,
        }
        changes[change]()
        command = fx.mutate + " extra" if change == "command" else fx.mutate
        assert ir.find_live_approval(conn, tid, command) is None
    # A genuine explicit human decision may still authorize a changed scope;
    # this test supplies no such approval.
    approvals(answer="deny")
    _run(fx, tid, command)
    assert fx.applies() == 0


def test_opted_in_distinct_phases_need_readback_and_cannot_replay(fx, approvals, monkeypatch):
    fx.write_config(delegation={
        "enabled": True, "issuer_profiles": ["chief-of-staff"],
        "routes": ["fixture-operation"], "multi_phase_routes": ["fixture-operation"],
        "mandate_reference": "fixture:user-delegated-maintenance",
    })
    tid = _make_task()
    _prepare(tid, route="fixture-operation", operation=OPERATION)
    assert _run(fx, tid, fx.context_probe)["exit_code"] == 0
    approvals()
    first = fx.run_approved(OPERATION)
    second = fx.run_approved(OTHER_OPERATION)
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        grant(fx, conn, tid, first)
    assert _run(fx, tid, first)["exit_code"] == 0
    assert fx.applies() == 1
    _prepare(tid, route="fixture-operation", operation=OTHER_OPERATION,
             intent="second verified cutover phase")
    assert _run(fx, tid, fx.context_probe)["exit_code"] == 0
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="primary readback"):
            grant(fx, conn, tid, second)
    # Re-prepare the previous action only for its missing live readback.
    _prepare(tid, route="fixture-operation", operation=OPERATION)
    assert _run(fx, tid, fx.verify_completed(OPERATION))["infrastructure_evidence"]["readback"] == "applied"
    with kbc.connect_closing() as conn:
        infrastructure_reliability_evidence.record_terminal_result(conn, tid, command=fx.verify_completed(OPERATION),
                                  backend="local", exit_code=1, output="later readback failed")
    _prepare(tid, route="fixture-operation", operation=OTHER_OPERATION,
             intent="second verified cutover phase")
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="primary readback"):
            grant(fx, conn, tid, second)
    _prepare(tid, route="fixture-operation", operation=OPERATION)
    assert _run(fx, tid, fx.verify_completed(OPERATION))["infrastructure_evidence"]["readback"] == "applied"
    # Model a delayed completion receipt: the earlier probe cannot speak for it.
    with kbc.connect_closing() as conn, kb.write_txn(conn):
        start = ir._event_rows(conn, tid, (ir.EVENT_STARTED,))[-1]["payload"]
        kb._append_event(conn, tid, ir.EVENT_FINISHED, {
            "plan_digest": start["plan_digest"], "attempt_id": start["attempt_id"],
            "command_digest": start["command_digest"], "status": "failed", "exit_code": 1,
        })
    _prepare(tid, route="fixture-operation", operation=OTHER_OPERATION,
             intent="second verified cutover phase")
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="primary readback"):
            grant(fx, conn, tid, second)
    _prepare(tid, route="fixture-operation", operation=OPERATION)
    assert _run(fx, tid, fx.verify_completed(OPERATION))["infrastructure_evidence"]["readback"] == "applied"
    _prepare(tid, route="fixture-operation", operation=OTHER_OPERATION,
             intent="second verified cutover phase")
    assert _run(fx, tid, fx.context_probe)["exit_code"] == 0
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        grant(fx, conn, tid, second)
    assert _run(fx, tid, second + " extra")["status"] == "blocked"
    assert fx.applies() == 1
    assert _run(fx, tid, second)["exit_code"] == 0
    assert _run(fx, tid, fx.verify_completed(OTHER_OPERATION))["infrastructure_evidence"]["readback"] == "applied"
    assert fx.applies() == 2
    _prepare(tid, route="fixture-operation", operation=OTHER_OPERATION,
             intent="changed words do not reset phase authority")
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="replayed"):
            grant(fx, conn, tid, second)


def test_distinct_phase_routes_keep_their_own_desired_state_probes(fx, approvals, monkeypatch):
    current = yaml.safe_load((fx.home / "config.yaml").read_text())
    routes = current["kanban"]["infrastructure_reliability"]["routes"]
    fx.write_config(routes=routes, delegation={
        "enabled": True, "issuer_profiles": ["chief-of-staff"],
        "routes": ["fixture-operation", "fixture-guest"],
        "multi_phase_routes": ["fixture-operation", "fixture-guest"],
        "mandate_reference": "fixture:user-delegated-maintenance",
    })
    tid = _make_task()
    _prepare(tid, route="fixture-operation", operation=OPERATION)
    assert _run(fx, tid, fx.context_probe)["exit_code"] == 0
    approvals()
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        grant(fx, conn, tid, fx.run_approved(OPERATION))
    assert _run(fx, tid, fx.run_approved(OPERATION))["exit_code"] == 0
    assert _run(fx, tid, fx.verify_completed(OPERATION))["infrastructure_evidence"]["readback"] == "applied"
    _prepare(tid, route="fixture-guest", operation=OTHER_OPERATION,
             intent="a separately asserted phase")
    _run_required_probes(fx, tid)
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        grant(fx, conn, tid)
    assert _run(fx, tid, fx.mutate)["exit_code"] == 0
    assert _run(fx, tid, fx.readback)["infrastructure_evidence"]["readback"] == "applied"
    assert fx.applies() == 2
    _prepare(tid, route="fixture-operation", operation="new-target-phase",
             target="unrelated-guest", intent="another target is not this cutover")
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="another target"):
            grant(fx, conn, tid, fx.run_approved("new-target-phase"))


def test_malformed_delegation_route_names_fail_closed(fx):
    from hermes_cli.infrastructure_delegation import policy
    fx.write_config(delegation={
        "enabled": True, "routes": "fixture-guest", "multi_phase_routes": ["guest"],
    })
    with pytest.raises(ir.InfrastructureReliabilityError, match="routes must be a list"):
        policy()


def test_exact_compose_pause_passes_real_unattended_terminal_guard(fx, approvals, monkeypatch):
    """The production-shaped stop goes through terminal_tool, not a mocked guard."""
    remote = ("exec 105 -- /usr/bin/docker compose -f /root/immich/docker-compose.yml "
              "--project-directory /root/immich stop immich-server immich-machine-learning")
    # Local SSH recorder: only the exact remote command changes the fixture.
    fx.ssh.write_text(f"""#!{sys.executable}
import json, os, sys
args = sys.argv[1:]
assert args[:3] == ['-F', {str(fx.ssh_config)!r}, 'fixture-alias']
remote = ' '.join(args[3:])
if remote == {remote!r}:
    with open({str(fx.apply_log)!r}, 'a') as handle:
        handle.write('pause\\n')
    with open({str(fx.state)!r}, 'w') as handle:
        json.dump({{'container': 'fixture-guest-154', 'current_version': '6.0.0'}}, handle)
    print(json.dumps({{'stopped': True}}))
    sys.exit(0)
if remote in ('fixture-context-v1', 'fixture-readback-v1'):
    os.execv(sys.executable, [sys.executable, {str(fx.broker)!r}, remote])
sys.exit(126)
""")
    current = yaml.safe_load((fx.home / "config.yaml").read_text())
    route = current["kanban"]["infrastructure_reliability"]["routes"]["fixture-guest"]
    route["mutation_commands"] = [{
        "argv": [str(fx.ssh), "-F", str(fx.ssh_config), "fixture-alias"],
        "remote": {"exact": remote},
    }]
    fx.write_config(routes={"fixture-guest": route}, delegation={
        "enabled": True, "issuer_profiles": ["chief-of-staff"],
        "routes": ["fixture-guest"], "multi_phase_routes": ["fixture-guest"],
        "mandate_reference": "fixture:user-approved-pause",
    })
    # Mirror the worker's effective named-profile config and pinned shared board.
    worker_home = fx.home / "profiles" / "infrastructure-ops"
    shutil.copy2(fx.home / "config.yaml", worker_home / "config.yaml")
    monkeypatch.setenv("HERMES_KANBAN_DB", str(kb.kanban_db_path()))
    monkeypatch.setenv("HERMES_HOME", str(worker_home))
    monkeypatch.setenv("HERMES_SINGLE_QUERY_SESSION", "1")
    tid = _make_task()
    _prepare(tid, operation=OPERATION)
    _run_required_probes(fx, tid)
    approvals()
    command = fx.remote(f"'{remote}'")
    assert _run(fx, tid, command)["status"] == "blocked"
    assert fx.applies() == 0
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        grant(fx, conn, tid, command)
    assert _run(fx, tid, command + " extra")["status"] == "blocked"
    assert fx.applies() == 0
    assert _run(fx, tid, command)["exit_code"] == 0
    assert fx.applies() == 1
    assert _run(fx, tid, fx.readback)["infrastructure_evidence"]["readback"] == "applied"
    assert _run(fx, tid, command)["status"] == "blocked"
    assert fx.applies() == 1
    _prepare(tid, operation=OTHER_OPERATION, intent="renaming cannot repeat a pause")
    alternate = fx.remote(remote)  # Same remote argv, different shell quoting.
    with kbc.connect_closing() as conn, chief(fx, monkeypatch):
        with pytest.raises(PermissionError, match="canonical command"):
            grant(fx, conn, tid, alternate)
