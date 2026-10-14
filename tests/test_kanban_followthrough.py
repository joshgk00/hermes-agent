"""Behavior tests for the ``kanban.follow_through`` policy.

Real Kanban DB (temp board via ``HERMES_KANBAN_DB``), real
``hermes_cli.kanban_followthrough`` module, real CLI dispatch
(``hermes_cli.kanban.run_slash`` — the same argparse tree
``hermes kanban ...`` and the gateway's ``/kanban`` slash command both
drive) for the intake scenarios. Gateway-tick delivery (actual wake
through the notifier) is covered separately in
``tests/gateway/test_kanban_followthrough_tick.py`` with a local recorder
adapter — nothing in either file ever opens a socket or sends a live
message.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
import hermes_yaml as yaml

from hermes_cli import kanban as kc
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kbc
from hermes_cli import kanban_db_notify as kbn
from hermes_cli import kanban_followthrough as ft

CHIEF = "chief-of-staff"
OTHER = "some-worker"


def _register_profile(name):
    """Create a live profile directory so ``profiles.profile_exists(name)``
    is True — the hermetic-environment fixture isolates HERMES_HOME to an
    empty tempdir, so ``kanban_db.request_review`` (which refuses an
    unknown reviewer profile) needs this before it can run for real."""
    home = Path(os.environ["HERMES_HOME"])
    profile_dir = home / "profiles" / name
    profile_dir.mkdir(parents=True, exist_ok=True)
    (profile_dir / "profile.yaml").write_text(f"name: {name}\n")


def _write_policy(*, enabled=True, cutoff_at=0, profiles=(CHIEF,), enrolled=(), **settings):
    home = Path(os.environ["HERMES_HOME"])
    (home / "config.yaml").write_text(
        yaml.safe_dump({
            "kanban": {
                "follow_through": {
                    "enabled": enabled,
                    "cutoff_at": cutoff_at,
                    "profiles": list(profiles),
                    "enrolled_task_ids": list(enrolled),
                    **settings,
                }
            }
        })
    )


@pytest.fixture(autouse=True)
def _board(monkeypatch, tmp_path):
    """Fresh temp board for every test; HERMES_HOME is already isolated by
    the repo-wide ``_hermetic_environment`` autouse fixture."""
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    kb.init_db()
    monkeypatch.setenv("HERMES_PROFILE", CHIEF)
    for var in (
        "HERMES_SESSION_PLATFORM", "HERMES_SESSION_CHAT_ID",
        "HERMES_SESSION_THREAD_ID", "HERMES_SESSION_CHAT_TYPE",
        "HERMES_SESSION_USER_ID", "HERMES_SESSION_KEY",
        "HERMES_SESSION_PROFILE",
    ):
        monkeypatch.delenv(var, raising=False)


def _make_task(assignee=CHIEF, created_at=None, parents=()):
    with kbc.connect_closing() as conn:
        tid = kb.create_task(
            conn, title="t", assignee=assignee, parents=tuple(parents),
        )
        if created_at is not None:
            conn.execute(
                "UPDATE tasks SET created_at = ? WHERE id = ?", (created_at, tid)
            )
    return tid


# ---------------------------------------------------------------------------
# 1. Policy default-off preserves existing behavior
# ---------------------------------------------------------------------------


def test_policy_disabled_by_default_is_a_pure_noop():
    # No config.yaml written at all — load_policy() must fail safe to off.
    policy = ft.load_policy()
    assert policy.enabled is False
    task_id = _make_task()
    with kbc.connect_closing() as conn:
        task = kb.get_task(conn, task_id)
        # bind_or_raise must never touch an unmanaged/disabled-policy task.
        assert ft.bind_or_raise(conn, task) is False
        assert kbn.list_notify_subs(conn, task_id) == []


def test_disabled_profile_is_unaffected_even_when_policy_enabled_for_others():
    _write_policy(enabled=True, profiles=(CHIEF,))
    task_id = _make_task(assignee=OTHER)
    with kbc.connect_closing() as conn:
        task = kb.get_task(conn, task_id)
        assert ft.governs_task(ft.load_policy(), task) is False
        assert ft.bind_or_raise(conn, task) is False
        assert kbn.list_notify_subs(conn, task_id) == []


# ---------------------------------------------------------------------------
# 2. Reproduce the baseline defect: governed task, no session context ->
#    today's _maybe_auto_subscribe-equivalent would silently no-op.
# ---------------------------------------------------------------------------


def test_baseline_defect_repro_no_origin_available_raises_actionable_error():
    _write_policy(enabled=True)
    task_id = _make_task()
    with kbc.connect_closing() as conn:
        task = kb.get_task(conn, task_id)
        with pytest.raises(ft.FollowThroughUnavailable, match="follow-through-unavailable"):
            ft.bind_or_raise(conn, task)
        # No subscription and no origin-bound event were left behind.
        assert kbn.list_notify_subs(conn, task_id) == []
        assert ft._origin_event(conn, task_id) is None


# ---------------------------------------------------------------------------
# 3. CLI/tool intake: missing origin rolls the task back; valid origin binds.
# ---------------------------------------------------------------------------


def test_cli_create_with_no_origin_rolls_back_and_leaves_no_task(monkeypatch):
    _write_policy(enabled=True)
    out = kc.run_slash(f"create 'unmanaged-looking task' --assignee {CHIEF}")
    assert "follow-through-unavailable" in out
    with kbc.connect_closing() as conn:
        rows = conn.execute(
            "SELECT id FROM tasks WHERE assignee = ?", (CHIEF,)
        ).fetchall()
    assert rows == []  # nothing left behind that LOOKS managed


def test_cli_create_inherits_verified_session_origin(monkeypatch):
    _write_policy(enabled=True)
    monkeypatch.setenv("HERMES_SESSION_PLATFORM", "mattermost")
    monkeypatch.setenv("HERMES_SESSION_CHAT_ID", "chat-42")
    monkeypatch.setenv("HERMES_SESSION_CHAT_TYPE", "thread")
    out = kc.run_slash(f"create 'billing webhook repair' --assignee {CHIEF} --json")
    assert "Error" not in out and "unavailable" not in out
    import json as _json
    task_id = _json.loads(out)["id"]
    with kbc.connect_closing() as conn:
        subs = kbn.list_notify_subs(conn, task_id)
        origin = ft._origin_event(conn, task_id)
    assert subs and subs[0]["platform"] == "mattermost" and subs[0]["chat_id"] == "chat-42"
    assert subs[0]["delivery_mode"] == "notify+wake"
    assert origin["platform"] == "mattermost" and origin["notifier_profile"] == CHIEF


def test_tool_create_inherits_bound_parent_origin_no_session_context():
    """Child created via a parent link, itself with no session context —
    origin must come from the ALREADY-BOUND parent, never a guess."""
    _write_policy(enabled=True)
    import os as _os
    _os.environ["HERMES_SESSION_PLATFORM"] = "mattermost"
    _os.environ["HERMES_SESSION_CHAT_ID"] = "chat-parent"
    try:
        parent_id = _make_task()
        with kbc.connect_closing() as conn:
            parent = kb.get_task(conn, parent_id)
            assert ft.bind_or_raise(conn, parent) is True
    finally:
        _os.environ.pop("HERMES_SESSION_PLATFORM", None)
        _os.environ.pop("HERMES_SESSION_CHAT_ID", None)

    # Child created with no session context of its own, but linked to the
    # already-bound parent.
    child_id = _make_task(parents=(parent_id,))
    with kbc.connect_closing() as conn:
        child = kb.get_task(conn, child_id)
        assert ft.bind_or_raise(conn, child, parents=(parent_id,)) is True
        subs = kbn.list_notify_subs(conn, child_id)
    assert subs and subs[0]["chat_id"] == "chat-parent"


def test_unrelated_task_origin_is_never_borrowed_across_boards_or_profiles():
    """A same-named task from an unrelated lineage must not lend its
    origin — only tasks actually listed in ``parents`` are consulted."""
    _write_policy(enabled=True)
    import os as _os
    _os.environ["HERMES_SESSION_PLATFORM"] = "mattermost"
    _os.environ["HERMES_SESSION_CHAT_ID"] = "chat-unrelated"
    try:
        unrelated_id = _make_task()
        with kbc.connect_closing() as conn:
            unrelated = kb.get_task(conn, unrelated_id)
            ft.bind_or_raise(conn, unrelated)
    finally:
        _os.environ.pop("HERMES_SESSION_PLATFORM", None)
        _os.environ.pop("HERMES_SESSION_CHAT_ID", None)

    orphan_id = _make_task()  # no parents at all
    with kbc.connect_closing() as conn:
        orphan = kb.get_task(conn, orphan_id)
        with pytest.raises(ft.FollowThroughUnavailable):
            ft.bind_or_raise(conn, orphan, parents=())


# ---------------------------------------------------------------------------
# 4. Enrollment: explicit cutoff, explicit pending-task enrollment.
# ---------------------------------------------------------------------------


def test_task_created_before_cutoff_is_not_auto_enrolled():
    future_cutoff = int(time.time()) + 3600
    _write_policy(enabled=True, cutoff_at=future_cutoff)
    task_id = _make_task()
    with kbc.connect_closing() as conn:
        task = kb.get_task(conn, task_id)
        assert ft.is_enrolled(ft.load_policy(), task) is False
        assert ft.bind_or_raise(conn, task) is False  # no-op, not an error


def test_explicit_enrollment_requires_a_real_verified_origin():
    past_cutoff = int(time.time()) + 3600  # tasks created "now" are pre-cutoff
    task_id = _make_task(created_at=int(time.time()) - 10)
    with kbc.connect_closing() as conn:
        with pytest.raises(ft.FollowThroughUnavailable):
            ft.enroll_existing_task(conn, task_id, origin={"platform": "mattermost"})
        assert kbn.list_notify_subs(conn, task_id) == []

        assert ft.enroll_existing_task(
            conn, task_id,
            origin={
                "platform": "mattermost", "chat_id": "backlog-chat",
                "notifier_profile": CHIEF,
            },
        ) is True

    _write_policy(enabled=True, cutoff_at=past_cutoff, enrolled=(task_id,))
    with kbc.connect_closing() as conn:
        task = kb.get_task(conn, task_id)
        assert ft.is_enrolled(ft.load_policy(), task) is True


# ---------------------------------------------------------------------------
# 5. Obligation lifecycle: open -> attempt -> ack; stale/newer-event guard.
# ---------------------------------------------------------------------------


def _bind_and_complete(task_id):
    import os as _os
    _os.environ["HERMES_SESSION_PLATFORM"] = "mattermost"
    _os.environ["HERMES_SESSION_CHAT_ID"] = "chat-ack"
    try:
        with kbc.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
            ft.bind_or_raise(conn, task)
    finally:
        _os.environ.pop("HERMES_SESSION_PLATFORM", None)
        _os.environ.pop("HERMES_SESSION_CHAT_ID", None)
    with kbc.connect_closing() as conn:
        kb.complete_task(conn, task_id, summary="done")


def test_completed_event_opens_an_obligation_and_ack_closes_it():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        open_now = ft.open_obligations(conn, task_id)
        assert len(open_now) == 1 and open_now[0]["kind"] == "completed"
        event_id = open_now[0]["event_id"]

        ft.acknowledge(
            conn, task_id, event_id,
            owner_profile=CHIEF, evidence="checked receipt",
            disposition="completion",
        )
        assert ft.open_obligations(conn, task_id) == []


def test_blocked_case_stays_open_until_acked_with_next_action():
    _write_policy(enabled=True)
    task_id = _make_task()
    import os as _os
    _os.environ["HERMES_SESSION_PLATFORM"] = "mattermost"
    _os.environ["HERMES_SESSION_CHAT_ID"] = "chat-blocked"
    try:
        with kbc.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
            ft.bind_or_raise(conn, task)
    finally:
        _os.environ.pop("HERMES_SESSION_PLATFORM", None)
        _os.environ.pop("HERMES_SESSION_CHAT_ID", None)
    with kbc.connect_closing() as conn:
        kb.block_task(conn, task_id, reason="waiting on credential rotation")
        open_now = ft.open_obligations(conn, task_id)
        assert len(open_now) == 1 and open_now[0]["kind"] == "blocked"
        event_id = open_now[0]["event_id"]
        with pytest.raises(ft.FollowThroughAckError, match="required"):
            ft.acknowledge(
                conn, task_id, event_id,
                owner_profile=CHIEF, evidence="looked at it",
                disposition="next_action",
            )
        ft.acknowledge(
            conn, task_id, event_id,
            owner_profile=CHIEF, evidence="root cause: expired token",
            disposition="next_action",
            next_action_owner="infrastructure-ops",
            next_action="rotate the credential and re-run",
        )
        # A next_action ack does NOT silently end chief's ownership of the
        # task: it replaces the acked event with a bounded, due-later
        # "next_check" obligation so someone looks again — that is what
        # keeps a delegated fix from disappearing off the board forever.
        still_open = ft.open_obligations(conn, task_id)
        assert len(still_open) == 1
        follow_up = still_open[0]
        assert follow_up["kind"] == "next_check"
        assert follow_up["event_id"] != event_id
        assert follow_up["due"] is False  # not due immediately
        assert follow_up["next_retry_at"] > int(time.time())
        assert follow_up["next_retry_at"] <= int(time.time()) + ft.MAX_NEXT_CHECK_SECONDS


def test_next_action_ack_honors_explicit_bounded_next_check_at():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete_via_block(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        now = int(time.time())
        with pytest.raises(ft.FollowThroughAckError, match="future"):
            ft.acknowledge(
                conn, task_id, event_id,
                owner_profile=CHIEF, evidence="x",
                disposition="next_action",
                next_action_owner="infra", next_action="rotate it",
                next_check_at=now - 10,
            )
        with pytest.raises(ft.FollowThroughAckError, match="too far"):
            ft.acknowledge(
                conn, task_id, event_id,
                owner_profile=CHIEF, evidence="x",
                disposition="next_action",
                next_action_owner="infra", next_action="rotate it",
                next_check_at=now + ft.MAX_NEXT_CHECK_SECONDS + 1000,
            )
        explicit_at = now + 3600
        ft.acknowledge(
            conn, task_id, event_id,
            owner_profile=CHIEF, evidence="x",
            disposition="next_action",
            next_action_owner="infra", next_action="rotate it",
            next_check_at=explicit_at,
        )
        follow_up = ft.open_obligations(conn, task_id)[0]
        assert follow_up["next_retry_at"] == explicit_at


def _bind_and_complete_via_block(task_id, reason="waiting on credential rotation"):
    import os as _os
    _os.environ["HERMES_SESSION_PLATFORM"] = "mattermost"
    _os.environ["HERMES_SESSION_CHAT_ID"] = "chat-blocked"
    try:
        with kbc.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
            ft.bind_or_raise(conn, task)
    finally:
        _os.environ.pop("HERMES_SESSION_PLATFORM", None)
        _os.environ.pop("HERMES_SESSION_CHAT_ID", None)
    with kbc.connect_closing() as conn:
        kb.block_task(conn, task_id, reason=reason)


def test_ack_of_stale_event_is_rejected_when_a_newer_one_is_open_block_reblock():
    """Two open obligations from block -> unblock -> re-block: the older
    one is rejected while the newer stays open, and the storm guard keeps
    only the newer one 'due'."""
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete_via_block(task_id, reason="waiting on approval")
    with kbc.connect_closing() as conn:
        first = ft.open_obligations(conn, task_id)[0]["event_id"]
        kb.unblock_task(conn, task_id)
        kb.block_task(conn, task_id, reason="waiting on something else")
    with kbc.connect_closing() as conn:
        opens = {o["event_id"]: o for o in ft.open_obligations(conn, task_id)}
        assert len(opens) == 2
        assert opens[first]["due"] is False, "older obligation must not storm"
        newest = max(opens)
        assert opens[newest]["due"] is True
        with pytest.raises(ft.FollowThroughAckError, match="newer"):
            ft.acknowledge(
                conn, task_id, first,
                owner_profile=CHIEF, evidence="stale ack attempt",
                disposition="completion",
            )
        ft.acknowledge(
            conn, task_id, newest,
            owner_profile=CHIEF, evidence="diagnosed the newer blocker and sent update",
            disposition="escalation", next_action_owner="Josh", next_action="decide access",
        )
        still_open = ft.open_obligations(conn, task_id)
        assert len(still_open) == 1 and still_open[0]["kind"] == "next_check"
        assert still_open[0]["due"] is False


def test_ack_of_stale_event_is_rejected_with_a_real_reviewer_backed_request_review():
    """Same stale/newer contract, but the newer obligation is a REAL
    ``review_requested`` event from ``kanban_db.request_review`` — the
    reviewer profile is registered in the hermetic environment rather than
    substituted with a second block/reblock cycle."""
    _register_profile(CHIEF)
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete_via_block(task_id, reason="waiting on approval")
    with kbc.connect_closing() as conn:
        first = ft.open_obligations(conn, task_id)[0]["event_id"]
        kb.unblock_task(conn, task_id)
        ok = kb.request_review(
            conn, task_id, summary="ready for review", reviewer=CHIEF,
        )
        assert ok, "request_review must succeed once the reviewer profile exists"
    with kbc.connect_closing() as conn:
        opens = {o["event_id"]: o for o in ft.open_obligations(conn, task_id)}
        assert len(opens) == 2
        newest = max(opens)
        assert opens[newest]["kind"] == "review_requested"
        with pytest.raises(ft.FollowThroughAckError, match="newer"):
            ft.acknowledge(
                conn, task_id, first,
                owner_profile=CHIEF, evidence="stale ack attempt",
                disposition="completion",
            )
        ft.acknowledge(
            conn, task_id, newest,
            owner_profile=CHIEF, evidence="review assigned and update delivered",
            disposition="next_action", next_action_owner=CHIEF, next_action="finish review",
        )


def test_ack_rejects_arbitrary_worker_not_bound_to_the_subscription():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        with pytest.raises(ft.FollowThroughAckError, match="does not match"):
            ft.acknowledge(
                conn, task_id, event_id,
                owner_profile="some-random-worker", evidence="not my task",
                disposition="completion",
            )
        # Never granted by simply asserting authority in the call —
        # obligation must still be open.
        assert len(ft.open_obligations(conn, task_id)) == 1


def test_invalid_disposition_is_rejected():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        with pytest.raises(ft.FollowThroughAckError, match="invalid disposition"):
            ft.acknowledge(
                conn, task_id, event_id,
                owner_profile=CHIEF, evidence="x", disposition="bogus",
            )


# ---------------------------------------------------------------------------
# 6. Backoff, leases, restart survival — no delivery, purely the ledger.
# ---------------------------------------------------------------------------


def test_failed_attempt_schedules_backoff_and_survives_a_fresh_connection():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        before = int(time.time())
        ft.record_wake_attempt(conn, task_id, event_id, ok=False, error="transport down")

    # Simulate a process restart: fresh connection, fresh read.
    with kbc.connect_closing() as conn:
        ob = ft.open_obligations(conn, task_id, now=before)[0]
        assert ob["attempts"] == 1
        assert ob["next_retry_at"] > before  # backed off, not immediately due
        assert ob["due"] is False
        assert ob["exhausted"] is False

        later = ob["next_retry_at"] + 1
        ob_due = ft.open_obligations(conn, task_id, now=later)[0]
        assert ob_due["due"] is True


def test_wake_exhaustion_after_max_attempts_is_durable_and_visible():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        for _ in range(ft.MAX_WAKE_ATTEMPTS):
            ft.record_wake_attempt(
                conn, task_id, event_id, ok=False, error="still down",
                max_attempts=ft.MAX_WAKE_ATTEMPTS,
            )
        ob = ft.open_obligations(conn, task_id, now=2**31)[0]
        assert ob["exhausted"] is True
        assert ob["due"] is False  # stops retrying
        # ...but stays open (not silently dropped) until an explicit ack.
        ft.acknowledge(
            conn, task_id, event_id,
            owner_profile=CHIEF, evidence="found it manually on the board",
            disposition="completion",
        )
        assert ft.open_obligations(conn, task_id) == []


def test_lease_prevents_duplicate_simultaneous_claims_until_expiry():
    _write_policy(enabled=True)
    task_id = _make_task()
    _bind_and_complete(task_id)
    with kbc.connect_closing() as conn:
        event_id = ft.open_obligations(conn, task_id)[0]["event_id"]
        now = int(time.time())
        assert ft.claim_lease(conn, task_id, event_id, owner="tick-a", now=now) is True
        # A second claimant within the lease window is refused.
        assert ft.claim_lease(conn, task_id, event_id, owner="tick-b", now=now + 1) is False
        # After the lease window elapses, a new claimant can take over.
        assert ft.claim_lease(
            conn, task_id, event_id, owner="tick-b", now=now + ft.LEASE_SECONDS + 1
        ) is True
        assert ft.release_lease(conn, task_id, event_id, owner="tick-a") is False
        assert ft.release_lease(conn, task_id, event_id, owner="tick-b") is True
        assert ft.claim_lease(conn, task_id, event_id, owner="tick-a", now=now + 1) is True


def test_atomic_cli_intake_and_infrastructure_owner(monkeypatch):
    import sqlite3
    _write_policy(enabled=True)
    monkeypatch.setenv("HERMES_SESSION_PLATFORM", "mattermost")
    monkeypatch.setenv("HERMES_SESSION_CHAT_ID", "original-chat")
    original = ft.bind_or_raise
    observed = []
    def binding(conn, task, **kwargs):
        with sqlite3.connect("file:" + os.environ["HERMES_KANBAN_DB"] + "?mode=ro", uri=True) as other:
            observed.append(other.execute("SELECT id FROM tasks WHERE id=?", (task.id,)).fetchone())
        return original(conn, task, **kwargs)
    monkeypatch.setattr(ft, "bind_or_raise", binding)
    out = kc.run_slash("create 'atomic work' --assignee infrastructure-ops --json")
    import json
    tid = json.loads(out)["id"]
    assert observed == [None]
    with kbc.connect_closing() as conn:
        assert ft._origin_event(conn, tid)["notifier_profile"] == CHIEF
        kb.block_task(conn, tid, reason="capability needed")
        assert ft.due_across_board(conn, ft.load_policy())[0]["task_id"] == tid


def test_registered_review_event_supersedes_old_and_ack_preserves_future(monkeypatch, tmp_path):
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    _register_profile("reviewer")
    _write_policy(enabled=True)
    monkeypatch.setenv("HERMES_SESSION_PLATFORM", "mattermost")
    monkeypatch.setenv("HERMES_SESSION_CHAT_ID", "review-chat")
    with kbc.connect_closing() as conn:
        tid = ft.create_task(conn, title="review", assignee=CHIEF)
        kb.block_task(conn, tid, reason="first obstacle")
        first = ft.open_obligations(conn, tid)[0]["event_id"]
        kb.unblock_task(conn, tid)
        ok, reason = kb.request_review(conn, tid, reviewer="reviewer", with_reason=True)
        assert ok, reason
        events = ft.open_obligations(conn, tid)
        assert len(events) == 2 and events[-1]["kind"] == "review_requested"
        assert events[0]["due"] is False
        with pytest.raises(ft.FollowThroughAckError, match="newer"):
            ft.acknowledge(conn, tid, first, owner_profile=CHIEF,
                           evidence="stale", disposition="completion")
        due = int(time.time()) + 120
        ft.acknowledge(conn, tid, events[-1]["event_id"], owner_profile=CHIEF,
                       evidence="review routed and update delivered", disposition="next_action",
                       next_action_owner="reviewer", next_action="review the result", next_check_at=due)
    with kbc.connect_closing() as conn:
        pending = ft.open_obligations(conn, tid, now=due-1)
        assert len(pending) == 1 and pending[0]["kind"] == "next_check" and not pending[0]["due"]
        assert ft.open_obligations(conn, tid, now=due)[0]["due"]
        kb.complete_task(conn, tid, summary="review passed")
        newest = ft.open_obligations(conn, tid)[-1]
        ft.acknowledge(conn, tid, newest["event_id"], owner_profile=CHIEF,
                       evidence="verified primary result and sent update", disposition="completion")
        assert ft.open_obligations(conn, tid, now=due+1) == []


def test_accepted_unhandled_wakes_have_a_finite_budget():
    _write_policy(enabled=True)
    tid = _make_task()
    _bind_and_complete(tid)
    with kbc.connect_closing() as conn:
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
        for _ in range(ft.MAX_WAKE_ATTEMPTS):
            ft.record_wake_attempt(conn, tid, eid, ok=True)
        assert ft.open_obligations(conn, tid, now=2**31)[0]["exhausted"]


def test_enrollment_repeat_keeps_pending_and_unfinished_ack_cannot_close():
    _write_policy(enabled=True)
    tid = _make_task()
    origin = {"platform": "mattermost", "chat_id": "known-chat", "notifier_profile": CHIEF}
    with kbc.connect_closing() as conn:
        ft.enroll_existing_task(conn, tid, origin=origin)
        kb.block_task(conn, tid, reason="still requires a decision")
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
        ft.enroll_existing_task(conn, tid, origin=origin)
        assert ft.open_obligations(conn, tid)[0]["event_id"] == eid
        with pytest.raises(ft.FollowThroughAckError, match="unfinished"):
            ft.acknowledge(conn, tid, eid, owner_profile=CHIEF,
                           evidence="a blocker is not a finished job", disposition="completion")


def test_missing_origin_tool_intake_is_atomic():
    from tools.kanban_tools import _handle_create
    _write_policy(enabled=True)
    out = _handle_create({"title": "no silent handoff", "assignee": CHIEF})
    assert "follow-through-unavailable" in out
    with kbc.connect_closing() as conn:
        assert conn.execute("SELECT COUNT(*) FROM tasks").fetchone()[0] == 0


def test_concurrent_acknowledgements_have_one_winner():
    from concurrent.futures import ThreadPoolExecutor
    _write_policy(enabled=True)
    tid = _make_task()
    _bind_and_complete(tid)
    with kbc.connect_closing() as conn:
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
    def ack():
        with kbc.connect_closing() as conn:
            try:
                ft.acknowledge(conn, tid, eid, owner_profile=CHIEF,
                               evidence="verified completion", disposition="completion")
                return True
            except ft.FollowThroughAckError:
                return False
    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(lambda _: ack(), range(2))) == [False, True]
    with kbc.connect_closing() as conn:
        assert conn.execute("SELECT COUNT(*) FROM task_events WHERE task_id=? AND kind=?",
                            (tid, ft.EVENT_ACK)).fetchone()[0] == 1


def test_canonical_binding_repairs_only_same_owner_conflicting_active_wakes():
    _write_policy(enabled=True)
    tid = _make_task()
    origin = {
        "platform": "mattermost", "chat_id": "town-square", "thread_id": "thread-7",
        "notifier_profile": CHIEF, "delivery_mode": "notify+wake",
    }
    with kbc.connect_closing() as conn:
        ft.enroll_existing_task(conn, tid, origin=origin)
        kbn.add_notify_sub(conn, task_id=tid, platform="mattermost", chat_id="town-square",
                          notifier_profile=CHIEF, delivery_mode="notify+wake")
        kbn.add_notify_sub(conn, task_id=tid, platform="mattermost", chat_id="passive-room",
                          notifier_profile=CHIEF, delivery_mode="notify")
        kbn.add_notify_sub(conn, task_id=tid, platform="mattermost", chat_id="other-owner",
                          notifier_profile="finance", delivery_mode="notify+wake")
        assert ft.enroll_existing_task(conn, tid, origin=origin)
        rows = kbn.list_notify_subs(conn, tid)
    coordinates = {(r["chat_id"], r["thread_id"], r["notifier_profile"], r["delivery_mode"])
                   for r in rows}
    assert ("town-square", "thread-7", CHIEF, "notify+wake") in coordinates
    assert ("passive-room", "", CHIEF, "notify") in coordinates
    assert ("other-owner", "", "finance", "notify+wake") in coordinates


def test_successful_acceptance_uses_clamped_quiet_grace_failed_send_stays_short():
    _write_policy(enabled=True, accepted_wake_quiet_grace_seconds=1)
    policy = ft.load_policy()
    assert policy.accepted_wake_quiet_grace_seconds == 600
    tid = _make_task()
    _bind_and_complete(tid)
    with kbc.connect_closing() as conn:
        eid = ft.open_obligations(conn, tid)[0]["event_id"]
        start = int(time.time())
        failed = ft.record_wake_attempt(conn, tid, eid, ok=False,
                                        accepted_quiet_grace_seconds=policy.accepted_wake_quiet_grace_seconds)
        assert failed["next_retry_at"] == start + 30
        accepted = ft.record_wake_attempt(conn, tid, eid, ok=True,
                                          accepted_quiet_grace_seconds=policy.accepted_wake_quiet_grace_seconds)
        assert accepted["next_retry_at"] >= start + 600


def test_material_prerequisite_evidence_prevents_automatic_deferral():
    """The SAB shape: outcome <- blocked install <- local review."""
    _write_policy(enabled=True)
    review = _make_task(assignee=OTHER)
    install = _make_task(assignee=OTHER, parents=(review,))
    outcome = _make_task()
    _bind_and_complete_via_block(outcome)
    with kbc.connect_closing() as conn:
        kb.link_tasks(conn, install, outcome)
        event = ft.open_obligations(conn, outcome)[0]
        now = int(time.time())
        ft.acknowledge(
            conn, outcome, event["event_id"], owner_profile=CHIEF,
            evidence="review pending", disposition="next_action",
            next_action_owner=OTHER, next_action="finish review",
            next_check_at=now + 60,
        )
        obligation = ft.open_obligations(conn, outcome)[0]
        baseline = ft.material_state_signature(conn, outcome)
        # The canonical task never changes status in these cases.
        kb.add_comment(conn, review, author=OTHER, body="REJECTED: SSH traversal fails")
        assert ft.material_state_signature(conn, outcome) != baseline
        assert not ft._defer_unchanged_next_check(
            conn, outcome, obligation, ft.load_policy(), now + 61,
        )
        baseline = ft.material_state_signature(conn, outcome)
        kb.complete_task(conn, review, result="local review finished")
        assert ft.material_state_signature(conn, outcome) != baseline
        baseline = ft.material_state_signature(conn, outcome)
        kb.add_comment(conn, outcome, author=CHIEF, body="New capability evidence")
        assert ft.material_state_signature(conn, outcome) != baseline
        assert kb.get_task(conn, outcome).status == "blocked"


def test_transport_noise_can_defer_but_incomplete_graph_cannot(monkeypatch):
    _write_policy(enabled=True)
    prerequisite = _make_task(assignee=OTHER)
    task_id = _make_task()
    _bind_and_complete_via_block(task_id)
    with kbc.connect_closing() as conn:
        kb.link_tasks(conn, prerequisite, task_id)
        event = ft.open_obligations(conn, task_id)[0]
        now = int(time.time())
        ft.acknowledge(
            conn, task_id, event["event_id"], owner_profile=CHIEF,
            evidence="same prerequisite", disposition="next_action",
            next_action_owner=OTHER, next_action="finish prerequisite",
            next_check_at=now + 60,
        )
        obligation = ft.open_obligations(conn, task_id)[0]
        baseline = ft.material_state_signature(conn, task_id)
        with kb.write_txn(conn):
            kb._append_event(conn, prerequisite, "heartbeat")
            kb._append_event(conn, prerequisite, ft.EVENT_WAKE_ATTEMPT, {"attempt": 1})
            kb._append_event(conn, task_id, ft.EVENT_ACK, {"automatic": True})
        assert ft.material_state_signature(conn, task_id) == baseline
        assert ft._defer_unchanged_next_check(
            conn, task_id, obligation, ft.load_policy(), now + 61,
        )
        from hermes_cli import kanban_followthrough_state as state
        monkeypatch.setattr(state, "MAX_MATERIAL_TASKS", 1)
        assert ft.material_state_signature(conn, task_id) == ""
        next_check = ft.open_obligations(conn, task_id)[0]
        assert not ft._defer_unchanged_next_check(
            conn, task_id, next_check, ft.load_policy(), now + 120,
        )
