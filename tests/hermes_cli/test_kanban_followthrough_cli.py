"""The gateway's follow-through instructions must be executable by the owner."""
import json
import time

from hermes_cli import kanban as cli
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_followthrough as ft


def test_owner_cli_closes_exact_event_and_schedules_followup(tmp_path, monkeypatch):
    chief = tmp_path / "profiles" / "chief-of-staff"
    other = tmp_path / "profiles" / "infrastructure-ops"
    for home in (chief, other):
        home.mkdir(parents=True)
        (home / "config.yaml").write_text("kanban:\n  follow_through:\n    enabled: true\n    profiles: [chief-of-staff]\n    cutoff_at: 0\n")
    monkeypatch.setenv("HERMES_HOME", str(chief))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    kb.init_db()
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="maintenance", assignee="infrastructure-ops")
        ft.enroll_existing_task(conn, tid, origin={"platform": "mattermost", "chat_id": "fixture", "notifier_profile": "chief-of-staff"})
        kb.block_task(conn, tid, reason="operator prerequisite")
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
    listed = json.loads(cli.run_slash(f"followthrough-list {tid} --json"))
    assert any(row["event_id"] == eid for row in listed)
    cmd = (f"followthrough-ack {tid} --event {eid} --evidence 'receipt inspected' "
           "--next-action-owner chief-of-staff --next-action 'repair prerequisite' "
           f"--next-check-at {int(time.time()) + 600} --json")
    monkeypatch.setenv("HERMES_KANBAN_TASK", tid)
    assert "not a worker" in cli.run_slash(cmd)
    monkeypatch.delenv("HERMES_KANBAN_TASK")
    # A different profile cannot impersonate Chief by setting an author hint.
    monkeypatch.setenv("HERMES_HOME", str(other))
    monkeypatch.setenv("HERMES_PROFILE", "chief-of-staff")
    assert "does not match" in cli.run_slash(cmd)
    monkeypatch.setenv("HERMES_HOME", str(chief))
    assert "unfinished" in cli.run_slash(f"followthrough-ack {tid} --event {eid} --evidence checked --complete")
    result = json.loads(cli.run_slash(cmd))
    assert result["event_id"] == eid
    assert result["owner_profile"] == "chief-of-staff"
    with kbc.connect_closing() as conn:
        remaining = ft.open_obligations(conn, tid, now=int(time.time()) + 601)
        assert remaining and all(row["event_id"] != eid for row in remaining)
        assert kb.get_task(conn, tid).status == "blocked"
    assert "no open follow-through obligation" in cli.run_slash(cmd)


def test_ack_cli_rejects_conflicting_dispositions(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    result = cli.run_slash("followthrough-ack t_missing --event 1 --evidence checked --complete --escalate decision")
    assert "cannot combine" in result
