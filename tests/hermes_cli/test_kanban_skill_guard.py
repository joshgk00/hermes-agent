"""Assignee-scoped skill pins must fail before a Kanban run is consumed."""

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_db_connect import connect
from hermes_cli.kanban_db_dispatch import dispatch_once
from hermes_cli import profiles


def _write_skill(home: Path, name: str) -> None:
    skill = home / "skills" / name
    skill.mkdir(parents=True, exist_ok=True)
    (skill / "SKILL.md").write_text(
        f"---\nname: {name}\ndescription: test\n---\n\n# {name}\n", encoding="utf-8"
    )


@pytest.fixture
def guarded_board(tmp_path, monkeypatch):
    root = tmp_path / "hermes"
    profiles_root = root / "profiles"
    root.mkdir()
    (root / "skills").mkdir()
    (root / "config.yaml").write_text("{}\n", encoding="utf-8")
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.delenv("HERMES_KANBAN_DB", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOARD", raising=False)
    monkeypatch.setattr(profiles, "_get_default_hermes_home", lambda: root)
    monkeypatch.setattr(profiles, "_get_profiles_root", lambda: profiles_root)
    for name in ("alice", "bob"):
        home = profiles_root / name
        (home / "skills").mkdir(parents=True)
        (home / "config.yaml").write_text("{}\n", encoding="utf-8")
    _write_skill(profiles_root / "alice", "alpha")
    _write_skill(profiles_root / "bob", "beta")
    kb.init_db()
    with connect() as conn:
        yield conn, profiles_root


def test_create_accepts_only_assignee_effective_catalog(guarded_board):
    conn, _ = guarded_board
    tid = kb.create_task(conn, title="ok", assignee="alice", skills=["alpha"])
    assert kb.get_task(conn, tid).skills == ["alpha"]
    with pytest.raises(ValueError, match=r"Unknown skill\(s\) for assignee 'alice': beta"):
        kb.create_task(conn, title="isolated", assignee="alice", skills=["beta"])


def test_create_rejects_unavailable_profile_without_default_fallback(guarded_board):
    conn, _ = guarded_board
    with pytest.raises(ValueError, match=r"Assignee profile 'missing' is unavailable"):
        kb.create_task(conn, title="no fallback", assignee="missing", skills=["alpha"])


def test_claim_revalidates_catalog_and_consumes_no_run(guarded_board):
    conn, profiles_root = guarded_board
    tid = kb.create_task(conn, title="race", assignee="alice", skills=["alpha"])
    (profiles_root / "alice" / "skills" / "alpha" / "SKILL.md").unlink()
    with pytest.raises(ValueError, match=r"Unknown skill\(s\) for assignee 'alice': alpha"):
        kb.claim_task(conn, tid, claimer="host:test")
    assert kb.get_task(conn, tid).status == "ready"
    assert kb.get_task(conn, tid).current_run_id is None


def test_dispatch_catalog_change_blocks_without_spawn_or_retry(guarded_board):
    conn, profiles_root = guarded_board
    tid = kb.create_task(conn, title="dispatch race", assignee="alice", skills=["alpha"])
    (profiles_root / "alice" / "skills" / "alpha" / "SKILL.md").unlink()
    spawned = []
    result = dispatch_once(conn, spawn_fn=lambda *args, **kwargs: spawned.append(args))
    task = kb.get_task(conn, tid)
    assert spawned == []
    assert result.auto_blocked == [tid]
    assert task.status == "blocked"
    assert task.current_run_id is None
    assert task.consecutive_failures == 0


def test_claim_fails_closed_on_malformed_stored_skills_json(guarded_board):
    conn, _ = guarded_board
    tid = kb.create_task(conn, title="corrupt pins", assignee="alice")
    conn.execute("UPDATE tasks SET skills='{' WHERE id=?", (tid,))
    with pytest.raises(ValueError, match="Malformed stored skills JSON"):
        kb.claim_task(conn, tid)
    assert kb.get_task(conn, tid).status == "ready"
