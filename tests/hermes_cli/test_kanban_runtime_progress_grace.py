"""Execute progress-aware max-runtime behavior with a hermetic board."""

import os
import time
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kb_connect
from hermes_cli import kanban_db_dispatch as kb_dispatch


@pytest.fixture
def board(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "kanban.db"))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()


def _running(conn, *, elapsed: int, heartbeat_age: int, limit: int = 2700) -> str:
    tid = kb.create_task(conn, title="supervised operation", assignee="worker",
                         max_runtime_seconds=limit)
    assert kb.claim_task(conn, tid) is not None
    kb_dispatch._set_worker_pid(conn, tid, os.getpid())
    now = int(time.time())
    with kb.write_txn(conn):
        conn.execute("UPDATE tasks SET started_at=?, last_heartbeat_at=? WHERE id=?",
                     (now - elapsed, now - heartbeat_age, tid))
        conn.execute(
            "UPDATE task_runs SET started_at=?, last_heartbeat_at=? "
            "WHERE id=(SELECT current_run_id FROM tasks WHERE id=?)",
            (now - elapsed, now - heartbeat_age, tid),
        )
    return tid


def _timeout(conn, tid, monkeypatch, **kwargs):
    signals = []
    monkeypatch.setattr(kb_dispatch, "_pid_alive", lambda _pid: False)
    result = kb_dispatch.enforce_max_runtime(
        conn, signal_fn=lambda pid, sig: signals.append((pid, sig)), **kwargs,
    )
    return result, signals


def test_default_semantics_ignore_fresh_progress_and_keep_hard_wall(board, monkeypatch):
    with kb_connect.connect_closing() as conn:
        tid = _running(conn, elapsed=2733, heartbeat_age=10)
        timed_out, signals = _timeout(conn, tid, monkeypatch)
        assert tid in timed_out
        assert signals


def test_dispatch_opt_in_extends_fresh_progress_past_2700(board):
    with kb_connect.connect_closing() as conn:
        tid = _running(conn, elapsed=2733, heartbeat_age=899)
        result = kb_dispatch.dispatch_once(
            conn,
            spawn_fn=lambda *_args, **_kwargs: None,
            runtime_progress_grace_seconds=900,
            runtime_hard_ceiling_multiplier=2.0,
        )
        assert tid not in result.timed_out
        assert kb.get_task(conn, tid).status == "running"


def test_opt_in_stale_heartbeat_still_times_out(board, monkeypatch):
    with kb_connect.connect_closing() as conn:
        tid = _running(conn, elapsed=2733, heartbeat_age=901)
        timed_out, _ = _timeout(
            conn, tid, monkeypatch,
            progress_grace_seconds=900,
            hard_ceiling_multiplier=2.0,
        )
        assert tid in timed_out


def test_hard_ceiling_times_out_despite_fresh_heartbeat(board, monkeypatch):
    with kb_connect.connect_closing() as conn:
        tid = _running(conn, elapsed=5401, heartbeat_age=1)
        timed_out, _ = _timeout(
            conn, tid, monkeypatch,
            progress_grace_seconds=900,
            hard_ceiling_multiplier=2.0,
        )
        assert tid in timed_out
