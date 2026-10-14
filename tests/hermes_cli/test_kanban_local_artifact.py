"""Local artifacts complete without inventing live observations; deployments still require them."""
import argparse
import hashlib
import json

import pytest
from hermes_cli import kanban as cli
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import infrastructure_reliability as ir
from hermes_cli.kanban_local_artifact import accept_local_artifact, validate_local_acceptance


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    monkeypatch.delenv("HERMES_DELEGATED_CHILD_CONTEXT", raising=False)
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    conn = kbc.connect(tmp_path / "board.db")
    tid = kb.create_task(conn, title="Build local candidate", body="Local package only; no production access.",
                         initial_status="blocked", goal_mode=True, completion_contract="local-only")
    artifact = tmp_path / "candidate.tar"
    artifact.write_bytes(b"reviewed candidate")
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    aid = kb.add_attachment(conn, tid, filename=artifact.name, stored_path=str(artifact),
                            size=artifact.stat().st_size)
    rid = kb.add_comment(conn, tid, "reviewer", "APPROVED exact artifact " + digest)
    with kb.write_txn(conn):
        kb._append_event(conn, tid, ir.EVENT_ENROLLED, {"version": 2})
    args = dict(attachment_id=aid, sha256=digest, review_comment_id=rid,
                reason="Accept only reviewed local files; parent owns deployment.", actor="chief-of-staff")
    yield conn, tid, artifact, args
    conn.close()


def test_real_cli_completes_local_artifact_and_keeps_parent_gated(fixture, monkeypatch):
    conn, tid, _artifact, args = fixture
    parent = kb.create_task(conn, title="Deploy application", parents=[tid],
                           initial_status="blocked", completion_contract="local-only")
    with kb.write_txn(conn):
        kb._append_event(conn, parent, ir.EVENT_ENROLLED, {"version": 2})
    parser = argparse.ArgumentParser()
    cli.build_parser(parser.add_subparsers(dest="command"))
    parsed = parser.parse_args(["kanban", "accept-local-artifact", tid,
        "--attachment-id", str(args["attachment_id"]), "--sha256", args["sha256"],
        "--review-comment-id", str(args["review_comment_id"]), "--reason", args["reason"]])
    assert cli.kanban_command(parsed) == 0
    assert kb.get_task(conn, tid).status == "done"
    assert kb.get_task(conn, parent).status != "done"
    assert validate_local_acceptance(conn, tid) == (True, "")
    assert ir.validate_handoff(conn, parent)[0] is False
    receipt = json.loads(conn.execute("SELECT payload FROM task_events WHERE task_id=? AND kind='local_artifact_accepted'", (tid,)).fetchone()[0])
    assert receipt["production_verified"] is False


@pytest.mark.parametrize("phase", ["completion", "request_review"])
def test_fail_closed_block_without_action_history_is_local(fixture, phase):
    conn, tid, _artifact, args = fixture
    with kb.write_txn(conn):
        kb._append_event(conn, tid, ir.EVENT_BLOCKED, {"phase": phase})

    accept_local_artifact(conn, tid, **args)

    assert kb.get_task(conn, tid).status == "done"
    assert validate_local_acceptance(conn, tid) == (True, "")


@pytest.mark.parametrize(
    "kind",
    [kind for kind in ir._ALL_EVENT_KINDS if kind not in {ir.EVENT_ENROLLED, ir.EVENT_BLOCKED}],
)
def test_action_history_cannot_be_reclassified(fixture, kind):
    conn, tid, _artifact, args = fixture
    with kb.write_txn(conn):
        kb._append_event(conn, tid, kind, {})
    with pytest.raises(ValueError, match="history"):
        accept_local_artifact(conn, tid, **args)
    assert kb.get_task(conn, tid).status == "blocked"


@pytest.mark.parametrize(
    "phase",
    ["admission", "prepare", "probe", "approval", "mutation", "execution", "readback"],
)
def test_infrastructure_admission_blocks_cannot_be_reclassified(fixture, phase):
    conn, tid, _artifact, args = fixture
    with kb.write_txn(conn):
        kb._append_event(conn, tid, ir.EVENT_BLOCKED, {"phase": phase})
    with pytest.raises(ValueError, match="history"):
        accept_local_artifact(conn, tid, **args)
    assert kb.get_task(conn, tid).status == "blocked"


def test_changed_bytes_rejected(fixture):
    conn, tid, artifact, args = fixture
    artifact.write_bytes(b"unreviewed candidate")
    with pytest.raises(ValueError, match="bytes"):
        accept_local_artifact(conn, tid, **args)


def test_missing_or_cross_task_review_rejected(fixture):
    conn, tid, _artifact, args = fixture
    other = kb.create_task(conn, title="Other", initial_status="blocked")
    args["review_comment_id"] = kb.add_comment(conn, other, "reviewer", "APPROVED " + args["sha256"])
    with pytest.raises(ValueError, match="same-task"):
        accept_local_artifact(conn, tid, **args)


@pytest.mark.parametrize("env", ["HERMES_KANBAN_TASK", "HERMES_DELEGATED_CHILD_CONTEXT"])
def test_workers_cannot_accept(fixture, monkeypatch, env):
    conn, tid, _artifact, args = fixture
    monkeypatch.setenv(env, tid if env == "HERMES_KANBAN_TASK" else "1")
    with pytest.raises(PermissionError):
        accept_local_artifact(conn, tid, **args)


def test_rejected_review_does_not_count(fixture):
    conn, tid, _artifact, args = fixture
    args["review_comment_id"] = kb.add_comment(conn, tid, "reviewer", "NOT APPROVED " + args["sha256"])
    with pytest.raises(ValueError, match="does not approve"):
        accept_local_artifact(conn, tid, **args)


def test_scope_edit_invalidates_receipt(fixture):
    conn, tid, _artifact, args = fixture
    accept_local_artifact(conn, tid, **args)
    conn.execute("UPDATE tasks SET body='Now deploy production' WHERE id=?", (tid,))
    assert ir.validate_handoff(conn, tid)[0] is False


def test_production_activity_after_acceptance_invalidates_receipt(fixture):
    conn, tid, _artifact, args = fixture
    accept_local_artifact(conn, tid, **args)
    with kb.write_txn(conn):
        kb._append_event(conn, tid, ir.EVENT_STARTED, {})
    assert ir.validate_handoff(conn, tid)[0] is False
