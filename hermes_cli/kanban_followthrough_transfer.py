"""Audited coordinator-route transfer; never replace request provenance or grants."""
from __future__ import annotations

import json
import time

EVENT_TRANSFERRED = "followthrough_route_transferred"
ROUTE_KINDS = ("followthrough_origin_bound", EVENT_TRANSFERRED)
_ROUTE_FIELDS = (
    "platform", "chat_id", "thread_id", "user_id", "user_id_alt", "chat_type",
    "notifier_profile", "delivery_mode",
)


def route_state(conn, task_id):
    rows = conn.execute(
        "SELECT id, kind, payload FROM task_events WHERE task_id=? AND kind IN (?,?) ORDER BY id",
        (task_id, *ROUTE_KINDS),
    ).fetchall()
    if not rows:
        raise ValueError("task has no bound coordinator route")
    return {
        "route_event_id": rows[-1]["id"],
        "original_event_id": rows[0]["id"],
        "original": json.loads(rows[0]["payload"]),
        "effective": json.loads(rows[-1]["payload"]),
    }


def routine_subscription_retired(conn, sub):
    """Leave approval subscriptions/cursors intact but suppress former coordinators."""
    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
        (sub["task_id"], EVENT_TRANSFERRED),
    ).fetchone()
    if row is None:
        return False
    route = json.loads(row["payload"])
    owner = sub.get("notifier_profile")
    return owner != route["notifier_profile"] and owner in route["retired_profiles"]


def transfer_route(conn, task_id, *, actor, expected_route_event, to_profile,
                   platform, chat_id, thread_id=None, evidence):
    """CAS one existing route to an existing subscription under its current owner."""
    from hermes_cli import kanban_db as kb, kanban_db_notify as kbn
    from hermes_cli import kanban_followthrough as ft
    from hermes_cli.kanban_followthrough_transport import approvals_only, valid_api_origin
    from gateway.config import Platform

    Platform(platform)  # An arbitrary subscription string is not a transport.
    if not evidence or not evidence.strip() or len(evidence) > 2000:
        raise ValueError("transfer evidence required (at most 2000 characters)")
    with kb.write_txn(conn):
        state = route_state(conn, task_id)
        prior = state["effective"]
        if state["route_event_id"] != expected_route_event:
            raise ValueError("stale route: inspect followthrough-route before transfer")
        if actor != prior.get("notifier_profile"):
            raise PermissionError("transfer requires the bound coordinator")
        policy = ft.load_policy()
        if not ft.manages_task(conn, task_id, policy) or to_profile not in policy.profiles:
            raise ValueError("both coordinators must already be enabled by follow-through policy")
        if conn.execute(
            "SELECT 1 FROM kanban_followthrough_leases WHERE task_id=? AND lease_expires>=?",
            (task_id, int(time.time())),
        ).fetchone():
            raise ValueError("follow-through wake in flight; drain before transfer")
        target = next((s for s in kbn.list_notify_subs(conn, task_id)
                       if s["notifier_profile"] == to_profile and s["platform"] == platform
                       and s["chat_id"] == chat_id and s["thread_id"] == (thread_id or "")
                       and s["delivery_mode"] in {"wake", "notify+wake"}
                       and not approvals_only(s)), None)
        if target is None:
            raise ValueError("destination requires an existing active subscription")
        if platform == "tui" or (platform == "api_server" and not valid_api_origin(target)):
            raise ValueError("destination session ownership could not be verified")
        if to_profile == actor:
            raise ValueError("transfer must change coordinator")
        # Inherit the original enrollment floor, never the current event high-water.
        payload = {k: target.get(k) for k in _ROUTE_FIELDS}
        payload.update(
            floor_event_id=prior.get("floor_event_id", 0),
            original_event_id=state["original_event_id"],
            previous_route_event_id=state["route_event_id"],
            retired_profiles=sorted({*prior.get("retired_profiles", []), actor} - {to_profile}),
            actor=actor, evidence=evidence, source="coordinator_transfer",
        )
        kb._append_event(conn, task_id, EVENT_TRANSFERRED, payload)
        return payload


def coordinator_actor():
    from agent.delegation_context import (
        is_delegated_child_context, is_delegated_child_process_context, owned_kanban_task,
    )
    from hermes_constants import get_hermes_home, profile_name_for_home

    if is_delegated_child_context() or is_delegated_child_process_context() or owned_kanban_task():
        raise PermissionError("Follow-through belongs to the coordinator, not a worker")
    actor = profile_name_for_home(get_hermes_home())
    if not actor:
        raise PermissionError("Cannot establish the calling profile")
    return actor


def route_command(args):
    from hermes_cli import kanban_db_connect as kbc

    with kbc.connect_closing() as conn:
        print(json.dumps(route_state(conn, args.task_id), indent=2))
    return 0


def transfer_command(args):
    from hermes_cli import kanban_db_connect as kbc

    actor = coordinator_actor()
    with kbc.connect_closing() as conn:
        result = transfer_route(
            conn, args.task_id, actor=actor, expected_route_event=args.expected_route_event,
            to_profile=args.to_profile, platform=args.platform, chat_id=args.chat_id,
            thread_id=args.thread_id, evidence=args.evidence,
        )
    print(json.dumps(result, indent=2) if args.json else f"Transferred {args.task_id} to {args.to_profile}")
    return 0
