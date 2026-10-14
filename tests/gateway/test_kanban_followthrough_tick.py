"""Exercise the real notifier and durable DB with local recording adapters."""
import asyncio
import json
import os
import time
from pathlib import Path

import pytest
import hermes_yaml as yaml
from gateway.config import Platform
from gateway.run import GatewayRunner
from gateway.session import SessionSource, build_session_key
from hermes_cli import kanban_db as kb, kanban_followthrough as ft
from hermes_cli import kanban_db_connect as kbc

CHIEF = "chief-of-staff"
REAL_SLEEP = asyncio.sleep


class Adapter:
    def __init__(self):
        self.sent = []
        self.handled = []
        self.fail = False
        self.gate = None
        self.started = asyncio.Event()

    async def send(self, chat_id, text, metadata=None):
        self.sent.append((chat_id, text))

    async def handle_message(self, event):
        self.handled.append(event)
        self.started.set()
        if self.fail:
            raise RuntimeError("local transport failure")
        event._gateway_accepted = True
        if self.gate is not None:
            await self.gate.wait()


def runner(adapter, profile=CHIEF):
    obj = GatewayRunner.__new__(GatewayRunner)
    obj._running = True
    obj.adapters = {Platform.TELEGRAM: adapter}
    obj._kanban_sub_fail_counts = {}
    obj._kanban_dispatcher_lock_handle = object()
    obj._active_profile_name = lambda: profile
    return obj


@pytest.fixture
def board(tmp_path, monkeypatch):
    monkeypatch.setenv("HERMES_KANBAN_DB", str(tmp_path / "board.db"))
    monkeypatch.setenv("HERMES_PROFILE", CHIEF)
    monkeypatch.setenv("HERMES_SESSION_PLATFORM", "telegram")
    monkeypatch.setenv("HERMES_SESSION_CHAT_ID", "original-chat")
    monkeypatch.setenv("HERMES_SESSION_CHAT_TYPE", "dm")
    monkeypatch.setenv("HERMES_SESSION_USER_ID", "owner-user")
    Path(os.environ["HERMES_HOME"], "config.yaml").write_text(yaml.safe_dump(
        {"kanban": {"follow_through": {"enabled": True, "profiles": [CHIEF], "cutoff_at": 0}}}))
    kb.init_db()
    with kbc.connect_closing() as conn:
        tid = ft.create_task(conn, title="delivery canary", assignee="infrastructure-ops")
        kb.block_task(conn, tid, reason="missing bounded capability")
    return tid


async def one_tick(monkeypatch, obj):
    async def sleep(delay):
        if delay == 5:
            return
        obj._running = False
        await REAL_SLEEP(0)
    monkeypatch.setattr(asyncio, "sleep", sleep)
    await obj._kanban_notifier_watcher(interval=1)
    await asyncio.gather(*getattr(obj, "_followthrough_inflight", {}).values())


@pytest.mark.asyncio
async def test_passive_success_wake_failure_restart_retry_and_ack(board, monkeypatch):
    adapter = Adapter()
    adapter.fail = True
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.sent) == 1 and len(adapter.handled) == 1
    event = adapter.handled[0]
    assert event.internal and event.metadata["wake_kind"] == "kanban"
    assert event.source.chat_id == "original-chat" and event.source.chat_type == "dm"
    assert event.source.user_id == "owner-user" and event.source.profile == CHIEF
    assert event.source.session_partition is None
    wake_key = build_session_key(event.source, profile=event.source.profile)
    user_key = build_session_key(
        SessionSource(platform=event.source.platform, chat_id="original-chat",
                      chat_type="dm", user_id="owner-user", profile=CHIEF),
        profile=CHIEF,
    )
    assert ":internal:" not in wake_key
    assert wake_key == user_key
    with kbc.connect_closing() as conn:
        pending = ft.open_obligations(conn, board)[0]
        assert pending["attempts"] == 1
        later = pending["next_retry_at"] + 1
    monkeypatch.setattr(time, "time", lambda: later)
    adapter.fail = False
    await one_tick(monkeypatch, runner(adapter))  # fresh process-shaped runner
    assert len(adapter.sent) == 1 and len(adapter.handled) == 2
    with kbc.connect_closing() as conn:
        pending = ft.open_obligations(conn, board)[0]
        assert pending["attempts"] == 2  # accepting a wake is not handling it
        accepted_retry_at = pending["next_retry_at"]
        assert accepted_retry_at >= later + 600
    for short_delay in (30, 120):
        monkeypatch.setattr(time, "time", lambda d=short_delay: later + d)
        await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 2
    monkeypatch.setattr(time, "time", lambda: accepted_retry_at + 1)
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 3
    with kbc.connect_closing() as conn:
        pending = ft.open_obligations(conn, board)[0]
        ft.acknowledge(conn, board, pending["event_id"], owner_profile=CHIEF,
                       evidence="capability gap diagnosed; update delivered", disposition="escalation",
                       next_action_owner="Josh", next_action="decide bounded capability",
                       next_check_at=accepted_retry_at + 1200)
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 3 and len(adapter.sent) == 1


@pytest.mark.asyncio
async def test_missing_subscription_does_not_hide_bound_obligation(board, monkeypatch):
    with kbc.connect_closing() as conn:
        conn.execute("DELETE FROM kanban_notify_subs WHERE task_id=?", (board,))
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert adapter.sent == [] and len(adapter.handled) == 1


@pytest.mark.asyncio
async def test_slow_turn_renews_lease_without_blocking_tick_or_second_delivery(board, monkeypatch):
    adapter = Adapter()
    adapter.gate = asyncio.Event()
    obj = runner(adapter)
    clock = [int(time.time())]
    monkeypatch.setattr(time, "time", lambda: clock[0])
    monkeypatch.setattr(ft, "LEASE_RENEW_SECONDS", 0.01)
    renewed = asyncio.Event()
    real_renew = ft.renew_lease
    loop = asyncio.get_running_loop()
    def renew(*args, **kwargs):
        result = real_renew(*args, **kwargs)
        loop.call_soon_threadsafe(renewed.set)
        return result
    monkeypatch.setattr(ft, "renew_lease", renew)
    assert await obj._kanban_followthrough_tick() == 1
    await asyncio.wait_for(adapter.started.wait(), 5)
    clock[0] += ft.LEASE_SECONDS + 1
    await asyncio.wait_for(renewed.wait(), 5)
    assert not next(iter(obj._followthrough_inflight.values())).done()
    assert await runner(adapter)._kanban_followthrough_tick() == 0
    adapter.gate.set()
    await asyncio.gather(*obj._followthrough_inflight.values())
    assert len(adapter.handled) == 1


@pytest.mark.asyncio
async def test_foreign_profile_does_not_spend_owner_budget(board):
    adapter = Adapter()
    assert await runner(adapter, "personal-finance")._kanban_followthrough_tick() == 0
    with kbc.connect_closing() as conn:
        assert ft.open_obligations(conn, board)[0]["attempts"] == 0


@pytest.mark.asyncio
async def test_disabled_policy_keeps_legacy_notification_and_wake(board, monkeypatch):
    Path(os.environ["HERMES_HOME"], "config.yaml").write_text("kanban: {}\n")
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.sent) == 1 and len(adapter.handled) == 1
    with kbc.connect_closing() as conn:
        assert ft.open_obligations(conn, board)[0]["attempts"] == 0


@pytest.mark.asyncio
async def test_unchanged_due_check_rolls_forward_without_adapter_call(board, monkeypatch):
    now = int(time.time())
    with kbc.connect_closing() as conn:
        event = ft.open_obligations(conn, board)[0]
        ft.acknowledge(conn, board, event["event_id"], owner_profile=CHIEF,
                       evidence="blocker already surfaced", disposition="escalation",
                       next_action_owner="Josh", next_action="provide access",
                       next_check_at=now + 1)
    monkeypatch.setattr(time, "time", lambda: now + 1)
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert adapter.handled == []
    with kbc.connect_closing() as conn:
        current = ft.open_obligations(conn, board, now=now + 1)
        assert len(current) == 1
        assert current[0]["kind"] == "next_check"
        assert current[0]["trigger_payload"]["automatic_deferrals"] == 1
        assert not current[0]["due"]
        ack = conn.execute(
            "SELECT payload FROM task_events WHERE task_id=? AND kind=? "
            "ORDER BY id DESC LIMIT 1", (board, ft.EVENT_ACK),
        ).fetchone()
        assert json.loads(ack["payload"])["evidence"] == (
            "material state unchanged; next check deferred"
        )


@pytest.mark.asyncio
async def test_due_chief_action_wakes_even_when_task_state_is_unchanged(board, monkeypatch):
    now = int(time.time())
    with kbc.connect_closing() as conn:
        event = ft.open_obligations(conn, board)[0]
        ft.acknowledge(conn, board, event["event_id"], owner_profile=CHIEF,
                       evidence="read-only route reconciliation required",
                       disposition="next_action", next_action_owner=CHIEF,
                       next_action="reconcile live route ownership",
                       next_check_at=now + 1)
    monkeypatch.setattr(time, "time", lambda: now + 1)
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 1
    with kbc.connect_closing() as conn:
        current = ft.open_obligations(conn, board, now=now + 1)
        assert len(current) == 1
        assert current[0]["attempts"] == 1
        assert not any(
            json.loads(row["payload"] or "{}").get("automatic")
            for row in conn.execute(
                "SELECT payload FROM task_events WHERE task_id=? AND kind=?",
                (board, ft.EVENT_ACK),
            )
        )


@pytest.mark.asyncio
async def test_material_event_supersedes_silent_check_and_wakes(board, monkeypatch):
    now = int(time.time())
    with kbc.connect_closing() as conn:
        event = ft.open_obligations(conn, board)[0]
        ft.acknowledge(conn, board, event["event_id"], owner_profile=CHIEF,
                       evidence="initial blocker surfaced", disposition="escalation",
                       next_action_owner="Josh", next_action="decide", next_check_at=now + 1)
        with kb.write_txn(conn):
            kb._append_event(conn, board, "changes_requested", {"reason": "review changed"})
    monkeypatch.setattr(time, "time", lambda: now + 1)
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 1


@pytest.mark.asyncio
async def test_stale_heartbeat_prevents_silent_deferral(board, monkeypatch):
    now = int(time.time())
    with kbc.connect_closing() as conn:
        event = ft.open_obligations(conn, board)[0]
        ft.acknowledge(conn, board, event["event_id"], owner_profile=CHIEF,
                       evidence="initial blocker surfaced", disposition="escalation",
                       next_action_owner=CHIEF, next_action="supervise", next_check_at=now + 1)
        next_event = ft.open_obligations(conn, board)[0]
        with kb.write_txn(conn):
            conn.execute("UPDATE tasks SET status='running', last_heartbeat_at=? WHERE id=?",
                         (now - 1000, board))
            payload = next_event["trigger_payload"]
            payload["material_state_signature"] = ft.material_state_signature(conn, board)
            conn.execute("UPDATE task_events SET payload=? WHERE id=?",
                         (json.dumps(payload), next_event["event_id"]))
    monkeypatch.setattr(time, "time", lambda: now + 1)
    adapter = Adapter()
    await one_tick(monkeypatch, runner(adapter))
    assert len(adapter.handled) == 1


def test_duplicate_and_superseded_contract_requires_exact_silent_response():
    from gateway.kanban_watchers import render_followthrough_wake
    prompt = render_followthrough_wake(
        task_id="t_contract", kind="completed", event_id=42, attempt=2,
    )
    assert "duplicate/superseded" in prompt
    assert "require exactly [SILENT]" in prompt
    assert "sole public message" in prompt
