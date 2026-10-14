"""Live worker ownership survives handoff; stale finalizers cannot fail successors."""
import logging
import subprocess
import sys
from pathlib import Path

import pytest
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_dispatch as kbd


@pytest.fixture
def conn(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    for profile in ("worker", "reviewer"):
        profile_dir = home / "profiles" / profile
        profile_dir.mkdir(parents=True)
        (profile_dir / "profile.yaml").write_text(f"name: {profile}\n")
    kb.init_db()
    with kbc.connect() as c:
        yield c


def test_handoff_keeps_task_and_workspace_exclusive_until_worker_exits(conn, tmp_path):
    workspace = tmp_path / "work"
    workspace.mkdir()
    alias = tmp_path / "alias"
    alias.symlink_to(workspace, target_is_directory=True)
    first = kb.create_task(conn, title="implementation", assignee="worker",
                           workspace_kind="dir", workspace_path=str(workspace))
    other = kb.create_task(conn, title="recovery", assignee="worker",
                           workspace_kind="dir", workspace_path=str(alias))
    kb.claim_task(conn, first)
    proc = subprocess.Popen([sys.executable, "-c", "import sys; sys.stdin.read()"],
                            stdin=subprocess.PIPE)
    try:
        kbd._set_worker_pid(conn, first, proc.pid)
        assert kb.request_review(conn, first, summary="candidate ready", reviewer="reviewer",
                                 expected_run_id=kb.get_task(conn, first).current_run_id)
        assert kb.claim_review_task(conn, first) is None
        assert kb.claim_task(conn, other) is None
    finally:
        proc.stdin.close()
        proc.wait(timeout=5)
    assert kb.claim_review_task(conn, first) is not None
    assert kb.claim_task(conn, other) is None  # review claim reserves workspace before spawn


def test_old_budget_finalizer_cannot_close_new_review(conn, monkeypatch):
    from agent.turn_finalizer import _record_kanban_budget_exhausted

    tid = kb.create_task(conn, title="candidate", assignee="worker")
    old = kb.claim_task(conn, tid).current_run_id
    assert kb.request_review(conn, tid, summary="ready", reviewer="reviewer", expected_run_id=old)
    new = kb.claim_review_task(conn, tid).current_run_id
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(old))
    _record_kanban_budget_exhausted(tid, 90, 90, logging.getLogger(__name__))
    task = kb.get_task(conn, tid)
    assert task.current_run_id == new
    assert task.status == "running"
    assert task.consecutive_failures == 0
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(new))
    _record_kanban_budget_exhausted(tid, 90, 90, logging.getLogger(__name__))
    assert kb.get_task(conn, tid).consecutive_failures == 1
    _record_kanban_budget_exhausted(tid, 90, 90, logging.getLogger(__name__))
    assert kb.get_task(conn, tid).consecutive_failures == 1
