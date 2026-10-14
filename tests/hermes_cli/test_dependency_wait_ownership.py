"""Dependency waits must name real unfinished prerequisites."""
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc


def test_unlinked_dependency_wait_does_not_redispatch(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="Consumed execution awaiting recovery")
        kb.claim_task(conn, tid)
        assert kb.block_task(conn, tid, kind="dependency", reason="Recovery owns next action")
        for _ in range(3):
            kb.recompute_ready(conn)
        task = kb.get_task(conn, tid)
        assert task is not None
        assert (task.status, task.block_kind) == ("blocked", "needs_input")
        blocked = [event for event in kb.list_events(conn, tid) if event.kind == "blocked"][-1]
        assert blocked.payload is not None
        assert blocked.payload["requested_kind"] == "dependency"
        assert blocked.payload["rekind_reason"] == "no_open_parent"


def test_linked_recovery_resumes_only_after_completion(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="Execution")
        claimed = kb.claim_task(conn, tid)
        assert claimed is not None and claimed.current_run_id is not None
        recovery = kb.create_task(conn, title="Recovery")
        kb.link_tasks(
            conn,
            parent_id=recovery,
            child_id=tid,
            expected_child_run_id=claimed.current_run_id,
        )
        assert kb.block_task(conn, tid, kind="dependency", reason="Recovery owns next action")
        kb.recompute_ready(conn)
        assert kb.get_task(conn, tid).status == "todo"
        kb.claim_task(conn, recovery)
        assert kb.complete_task(conn, recovery, summary="Reconciled")
        assert kb.get_task(conn, tid).status == "ready"
