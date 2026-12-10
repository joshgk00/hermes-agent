"""Operations route handoff: subscriptions alone do not transfer durable ownership."""
import asyncio
import json
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

from gateway.config import Platform
from gateway.run import GatewayRunner
from hermes_cli import kanban as cli, kanban_db as kb, kanban_db_connect as kbc
from hermes_cli import kanban_db_notify as kbn, kanban_followthrough as ft
from hermes_constants import get_hermes_home
from persistence_assembly import open_persistence, profile_scope
from tests.fixtures.storage_seed import seed_session

CHIEF = "chief-of-staff"
PM = "project-manager"
SESSION = "chat9cf5b70157ba10e92d73a0565cafe1c2"


@pytest.fixture
def handoff(tmp_path, monkeypatch):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    root = tmp_path / ".hermes"
    for name in (CHIEF, PM):
        home = root / "profiles" / name
        home.mkdir(parents=True)
        (home / "config.yaml").write_text(
            "kanban:\n  follow_through:\n    enabled: true\n"
            "    profiles: [chief-of-staff, project-manager]\n    cutoff_at: 0\n"
        )
    monkeypatch.setenv("HERMES_HOME", str(root / "profiles" / CHIEF))
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    monkeypatch.delenv("HERMES_KANBAN_TASK", raising=False)
    db = open_persistence(profile_scope(home=root / "profiles" / PM))
    seed_session(db, SESSION, "api_server", profile_name=PM)
    db.close()
    kb.init_db()
    with kbc.connect_closing() as conn:
        tid = kb.create_task(conn, title="operations follow-through", assignee="infrastructure-ops")
        ft.enroll_existing_task(conn, tid, origin={
            "platform": "mattermost", "chat_id": "cx7kyi3q5irmd8hju556mbitga",
            "notifier_profile": CHIEF, "chat_type": "group",
        })
        kb.block_task(conn, tid, reason="external prerequisite")
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
        kbn.add_notify_sub(conn, task_id=tid, platform="api_server", chat_id=SESSION,
                           notifier_profile=PM, delivery_mode="wake")
        origin_id = conn.execute(
            "SELECT id FROM task_events WHERE task_id=? AND kind='followthrough_origin_bound'",
            (tid,),
        ).fetchone()[0]
    return tid, eid, origin_id, root


def transfer(tid, route_id, *, chat=SESSION):
    return cli.run_slash(
        f"followthrough-transfer {tid} --expected-route-event {route_id} "
        f"--to-profile {PM} --platform api_server --chat-id {chat} "
        "--evidence 'approved routine PM coordination; no execution grant' --json"
    )


def test_subscription_only_reproduces_wrong_wake_and_rejects_pm_ack(handoff):
    tid, eid, _, _ = handoff
    with kbc.connect_closing() as conn:
        kbn.remove_notify_sub(conn, task_id=tid, platform="mattermost",
                              chat_id="cx7kyi3q5irmd8hju556mbitga")
        assert {s["notifier_profile"] for s in kbn.list_notify_subs(conn, tid)} == {PM}
        assert ft.due_across_board(conn, ft.load_policy())[0]["origin"]["notifier_profile"] == CHIEF
        with pytest.raises(ft.FollowThroughAckError, match="does not match"):
            ft.acknowledge(conn, tid, eid, owner_profile=PM, evidence="checked",
                           disposition="next_action", next_action_owner=PM, next_action="coordinate")


class ApiRecorder:
    supports_async_delivery = False

    def __init__(self):
        self.turns = []

    async def run_internal_session_turn(self, **kwargs):
        self.turns.append({**kwargs, "ambient_home": get_hermes_home()})


@pytest.mark.asyncio
async def test_transfer_preserves_history_delivers_pm_and_pm_owns_successor(handoff, monkeypatch):
    tid, eid, route_id, root = handoff
    with kbc.connect_closing() as conn:
        history = [tuple(r) for r in conn.execute("SELECT * FROM task_events WHERE task_id=?", (tid,))]
        task_before = dict(conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone())
        subs_before = kbn.list_notify_subs(conn, tid)
        pending = ft.open_obligations(conn, tid)
        original = ft._origin_event(conn, tid)
    result = json.loads(transfer(tid, route_id))
    assert result["notifier_profile"] == PM
    with kbc.connect_closing() as conn:
        assert [tuple(r) for r in conn.execute("SELECT * FROM task_events WHERE task_id=? AND id<=?", (tid, route_id + 1))] == history
        assert dict(conn.execute("SELECT * FROM tasks WHERE id=?", (tid,)).fetchone()) == task_before
        assert kbn.list_notify_subs(conn, tid) == subs_before
        assert ft.open_obligations(conn, tid) == pending
        assert ft._origin_event(conn, tid)["floor_event_id"] == original["floor_event_id"]
        assert not ft.claim_lease(conn, tid, eid, owner="stale-collector", expected_origin=original)
        assert tid not in ft._task_ids_bound_to_profiles(conn, frozenset({CHIEF}))
        assert tid in ft._task_ids_bound_to_profiles(conn, frozenset({PM}))
        with pytest.raises(ft.FollowThroughAckError, match="does not match"):
            ft.acknowledge(conn, tid, eid, owner_profile=CHIEF, evidence="checked",
                           disposition="next_action", next_action_owner=CHIEF, next_action="poll")
    recorder = ApiRecorder()
    runner = GatewayRunner.__new__(GatewayRunner)
    runner.adapters = {Platform.API_SERVER: recorder}
    runner._primary_profile_name = CHIEF
    runner.config = SimpleNamespace(multiplex_profiles=True, profile_routes=[])
    runner._active_profile_name = lambda: CHIEF
    runner._profile_adapters = {PM: {}}
    assert await runner._kanban_followthrough_tick() == 1
    await asyncio.gather(*runner._followthrough_inflight.values())
    assert len(recorder.turns) == 1
    assert recorder.turns[0]["session_id"] == SESSION
    assert recorder.turns[0]["profile"] == PM
    assert recorder.turns[0]["ambient_home"] == root / "profiles" / PM
    assert get_hermes_home() == root / "profiles" / CHIEF
    from gateway.kanban_watchers_notifier import _Collector
    runner._kanban_dispatcher_lock_handle = None
    collector = _Collector(runner, kb, notifier_profile=CHIEF, gc_due=False, gc_retention_days=30)
    with kbc.connect_closing() as conn:
        chief_sub = next(s for s in kbn.list_notify_subs(conn, tid) if s["notifier_profile"] == CHIEF)
        assert collector._claim_for_sub(conn, "operations", chief_sub) is None
        assert kbn.list_notify_subs(conn, tid) == subs_before
    monkeypatch.setenv("HERMES_HOME", str(root / "profiles" / PM))
    ack = json.loads(cli.run_slash(
        f"followthrough-ack {tid} --event {eid} --evidence inspected "
        f"--next-action-owner {PM} --next-action coordinate --next-check-at {int(time.time()) + 600} --json"
    ))
    assert ack["owner_profile"] == PM
    with kbc.connect_closing() as conn:
        successor = ft.open_obligations(conn, tid)[0]
        assert successor["trigger_payload"]["owner_profile"] == PM
        due = ft.due_across_board(conn, ft.load_policy(), now=int(time.time()) + 601)
        assert due[0]["origin"]["notifier_profile"] == PM


def test_transfer_is_cas_authorized_and_rejects_unverified_destination(handoff, monkeypatch):
    tid, _, route_id, root = handoff
    assert "existing active subscription" in transfer(tid, route_id, chat="made-up-session")
    assert "stale route" in transfer(tid, route_id + 100)
    monkeypatch.setenv("HERMES_HOME", str(root / "profiles" / PM))
    monkeypatch.setenv("HERMES_PROFILE", CHIEF)
    assert "bound coordinator" in transfer(tid, route_id)
    monkeypatch.setenv("HERMES_HOME", str(root / "profiles" / CHIEF))
    monkeypatch.setenv("HERMES_KANBAN_TASK", tid)
    assert "not a worker" in transfer(tid, route_id)
    monkeypatch.delenv("HERMES_KANBAN_TASK")
    with kbc.connect_closing() as conn:
        assert len(list(conn.execute("SELECT id FROM task_events WHERE task_id=?", (tid,)))) == 3
        assert ft._origin_event(conn, tid)["notifier_profile"] == CHIEF


def test_transfer_rejects_inflight_and_wrong_session_stamp_without_mutation(handoff):
    tid, eid, route_id, root = handoff
    with kbc.connect_closing() as conn:
        assert ft.claim_lease(conn, tid, eid, owner="real-wake")
    assert "wake in flight" in transfer(tid, route_id)
    with kbc.connect_closing() as conn:
        assert ft.release_lease(conn, tid, eid, owner="real-wake")
    db = SessionDB(root / "profiles" / PM / "state.db")
    db.create_session(session_id="other-profile-session", source="api_server", profile_name=CHIEF)
    db.close()
    with kbc.connect_closing() as conn:
        kbn.add_notify_sub(conn, task_id=tid, platform="api_server", chat_id="other-profile-session",
                           notifier_profile=PM, delivery_mode="wake")
    assert "ownership could not be verified" in transfer(tid, route_id, chat="other-profile-session")
    with kbc.connect_closing() as conn:
        assert ft._origin_event(conn, tid)["notifier_profile"] == CHIEF
        assert ft.open_obligations(conn, tid)[0]["event_id"] == eid


def test_audited_rollback_preserves_consumed_ack_and_pending_retry_budget(handoff, monkeypatch):
    from hermes_cli.kanban_followthrough_transfer import routine_subscription_retired

    tid, eid, route_id, root = handoff
    with kbc.connect_closing() as conn:
        ft.acknowledge(conn, tid, eid, owner_profile=CHIEF, evidence="existing decision retained",
                       disposition="next_action", next_action_owner=CHIEF, next_action="coordinate")
        next_id = ft.open_obligations(conn, tid)[0]["event_id"]
        ft.record_wake_attempt(conn, tid, next_id, ok=False, error="existing failure", max_attempts=1)
        before = ft.open_obligations(conn, tid)
    json.loads(transfer(tid, route_id))
    assert "stale route" in transfer(tid, route_id)
    state = json.loads(cli.run_slash(f"followthrough-route {tid}"))
    assert state["original"]["notifier_profile"] == CHIEF
    assert state["effective"]["notifier_profile"] == PM
    monkeypatch.setenv("HERMES_HOME", str(root / "profiles" / PM))
    result = json.loads(cli.run_slash(
        f"followthrough-transfer {tid} --expected-route-event {state['route_event_id']} "
        f"--to-profile {CHIEF} --platform mattermost --chat-id cx7kyi3q5irmd8hju556mbitga "
        "--evidence 'explicit routing rollback; preserve all consumed actions' --json"
    ))
    assert result["notifier_profile"] == CHIEF
    with kbc.connect_closing() as conn:
        assert ft.open_obligations(conn, tid) == before
        assert before[0]["exhausted"] and before[0]["attempts"] == 1
        subs = kbn.list_notify_subs(conn, tid)
        assert not routine_subscription_retired(conn, next(s for s in subs if s["notifier_profile"] == CHIEF))
        assert routine_subscription_retired(conn, next(s for s in subs if s["notifier_profile"] == PM))
