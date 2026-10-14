from __future__ import annotations
import hashlib
import json
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional


def _subscription_identity(sub: Mapping[str, Any]) -> dict[str, Any]:
    """Reduce a notify subscription to the fields ownership is checked on."""
    from hermes_cli import infrastructure_reliability as ir
    return {
        "platform": str(sub.get("platform") or "").strip().casefold(),
        "chat_id": str(sub.get("chat_id") or ""),
        "thread_id": str(sub.get("thread_id") or ""),
        "user_id": str(sub.get("user_id") or ""),
        "user_id_alt": str(sub.get("user_id_alt") or ""),
        "notifier_profile": str(sub.get("notifier_profile") or ""),
        "chat_type": str(sub.get("chat_type") or ""),
    }


def _requests(conn, task_id: str) -> list[dict[str, Any]]:
    from hermes_cli import infrastructure_reliability as ir
    return ir._event_rows(conn, task_id, (ir.EVENT_APPROVAL_REQUESTED,))


def _decisions(conn, task_id: str) -> dict[str, dict[str, Any]]:
    """Return the first recorded decision per request id.

    First, not last: a decision is once-only, so a replayed or contradictory
    second write can never reinterpret an answer that was already given.
    """
    from hermes_cli import infrastructure_reliability as ir
    out: dict[str, dict[str, Any]] = {}
    for row in ir._event_rows(conn, task_id, (ir.EVENT_APPROVAL_DECIDED,)):
        rid = str(row["payload"].get("request_id") or "")
        if rid and rid not in out:
            out[rid] = dict(row["payload"], recorded_at=row["created_at"])
    return out


def _delivery_state(conn, task_id: str) -> dict[str, dict[str, Any]]:
    """Fold the delivery attempt log into one state per request id."""
    from hermes_cli import infrastructure_reliability as ir
    state: dict[str, dict[str, Any]] = {}
    kinds = (ir.EVENT_APPROVAL_DELIVERED, ir.EVENT_APPROVAL_DELIVERY_FAILED)
    for row in ir._event_rows(conn, task_id, kinds):
        rid = str(row["payload"].get("request_id") or "")
        if not rid:
            continue
        entry = state.setdefault(
            rid,
            {
                "attempts": 0,
                "delivered_at": None,
                "last_attempt_at": 0,
                "last_error": None,
                "destination": None,
            },
        )
        entry["attempts"] += 1
        entry["last_attempt_at"] = int(row["created_at"])
        entry["destination"] = row["payload"].get("destination") or entry["destination"]
        if row["kind"] == ir.EVENT_APPROVAL_DELIVERED:
            entry["delivered_at"] = int(row["created_at"])
            entry["last_error"] = None
        else:
            entry["last_error"] = row["payload"].get("error")
    return state


def _matching_subscription(
    conn, task_id: str, request: Mapping[str, Any]
) -> Optional[dict[str, Any]]:
    """Return the live subscription this request was addressed to."""
    from hermes_cli import infrastructure_reliability as ir
    wanted = dict(request.get("subscription") or {})
    for sub in ir.owning_subscriptions(conn, task_id):
        identity = _subscription_identity(sub)
        if (
            identity["platform"] == wanted.get("platform")
            and identity["chat_id"] == wanted.get("chat_id")
            and identity["thread_id"] == wanted.get("thread_id")
            and identity["notifier_profile"] == wanted.get("notifier_profile")
            and identity["user_id"] == (wanted.get("user_id") or "")
            and identity["user_id_alt"] == (wanted.get("user_id_alt") or "")
        ):
            return sub
    return None


def _latest_block_event(conn, task_id: str) -> Optional[dict[str, Any]]:
    from hermes_cli import infrastructure_reliability as ir
    rows = ir._event_rows(
        conn,
        task_id,
        ("blocked", "block_loop_detected", "unblocked", "dependency_wait"),
    )
    return rows[-1] if rows else None
