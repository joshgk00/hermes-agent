"""Recovery and approval waits must not become new task graphs."""
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb, kanban_db_connect as kbc
from hermes_cli import kanban_decompose as decomp, kanban_specify as spec
from hermes_cli.kanban_db_graph import decompose_triage_task


@pytest.fixture
def board(tmp_path, monkeypatch):
    home = tmp_path / "hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()


@pytest.mark.parametrize("kind", ["needs_input", "capability", "transient", None])
def test_repeated_block_preserves_existing_work(board, kind):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="Existing deployment", body="Keep approved bytes", assignee="worker")
        for _ in range(3):
            assert kb.claim_task(conn, tid, claimer="worker")
            assert kb.block_task(conn, tid, reason="same unresolved blocker", kind=kind)
            task = kb.get_task(conn, tid)
            assert task.status == "blocked"
            assert task.body == "Keep approved bytes"
            assert task.assignee == "worker"
            if task.block_recurrences < 3:
                assert kb.unblock_task(conn, tid)
        assert any(e.kind == "block_loop_detected" for e in kb.list_events(conn, tid))
        assert conn.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1
    assert tid not in decomp.list_triage_ids()


@pytest.mark.parametrize("history", ["run", "block", "decomposed", "specified"])
def test_legacy_recovery_skips_llm_and_atomic_writers(board, monkeypatch, history):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="Retain objective", body="Retain receipt", triage=True)
        fresh = kb.create_task(conn, title="New request", triage=True)
        with kb.write_txn(conn):
            if history == "run":
                conn.execute("INSERT INTO task_runs(task_id,status,started_at) VALUES (?, 'blocked', 1)", (tid,))
            elif history == "block":
                conn.execute("UPDATE tasks SET block_kind='needs_input', block_recurrences=2 WHERE id=?", (tid,))
            else:
                conn.execute("INSERT INTO task_events(task_id,kind,created_at) VALUES (?,?,1)", (tid, history))
    def forbidden(*args, **kwargs):
        pytest.fail("Recovery must not spend an LLM call")
    monkeypatch.setattr(decomp, "_call_aux", forbidden)
    monkeypatch.setattr(spec, "_call_aux", forbidden)
    assert tid not in decomp.list_triage_ids()
    assert tid not in spec.list_triage_ids()
    assert fresh in decomp.list_triage_ids()
    assert not decomp.decompose_task(tid).ok
    assert not spec.specify_task(tid).ok
    with kbc.connect_closing() as conn:
        assert decompose_triage_task(conn, tid, root_assignee="default", children=[{"title": "duplicate"}]) is None
        assert not kb.specify_triage_task(conn, tid, body="replacement")
        assert kb.get_task(conn, tid).body == "Retain receipt"
        assert conn.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2
        assert decompose_triage_task(conn, fresh, root_assignee="default", children=[{"title": "legitimate"}], auto_promote=False)


def test_history_appearing_during_planning_prevents_rewrite(board, monkeypatch):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="Original", body="Preserved", triage=True)
    def reply(*args, **kwargs):
        with kbc.connect_closing() as conn, kb.write_txn(conn):
            conn.execute("INSERT INTO task_runs(task_id,status,started_at) VALUES (?, 'blocked', 1)", (tid,))
        return '{"title":"Replacement","body":"Wrong"}', ""
    monkeypatch.setattr(spec, "_call_aux", reply)
    assert not spec.specify_task(tid).ok
    with kbc.connect_closing() as conn:
        assert kb.get_task(conn, tid).body == "Preserved"
