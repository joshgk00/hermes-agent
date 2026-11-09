"""Opt-in ``kanban.follow_through`` policy for chief-owned work.

Problem this closes (see intake evidence, chief-followthrough-20260910):
most newly-created operations tasks carry no notification subscription at
all, so a blocked/completed/review-requested task can sit silent forever
unless a human happens to poll the board. The existing agent-tool
``kanban_create`` path (``tools/kanban_tools.py::_maybe_auto_subscribe``) is
best-effort and silently no-ops for CLI/cron callers; the plain CLI
(``hermes kanban create``) never registers a subscription at all. And even
when a subscription DOES exist with ``delivery_mode="notify+wake"``, the
gateway notifier (``gateway/kanban_watchers.py::_kanban_notifier_watcher``)
advances its passive-notify cursor before the best-effort wake — a failed
wake is lost, and a *successful* wake is wrongly treated as proof the chief
acted (``deliver_wake`` can legitimately queue/defer the turn).

This module is the policy layer that closes those three gaps, entirely
opt-in (``kanban.follow_through.enabled``, default ``False`` — every other
profile's behavior, and the finance/default profiles' behavior in
particular, is byte-for-byte unchanged when this stays off):

1. **Verified origin binding at intake** (``bind_or_raise``): a governed
   task must have a real destination — the creating session's own chat
   context, or a parent task's already-bound origin — before task creation
   is allowed to report success. Never a guess at "the latest chat."
2. **A chief-handling obligation, persisted independently of the passive
   notify cursor** (``record_wake_attempt`` / ``due_obligations`` /
   ``acknowledge``). The obligation for a triggering task_event is simply
   "no ``followthrough_ack`` event bound to this exact event id yet" — it
   is derived from the SAME ``task_events`` table the rest of Kanban
   already uses (no shadow board, no new database), just read
   independently of ``kanban_notify_subs.last_event_id``.
3. **A deterministic gateway-tick leg** (called from
   ``GatewayKanbanWatchersMixin._kanban_notifier_watcher``, see
   ``gateway/kanban_watchers.py``) that retries a failed wake with bounded
   backoff and a lease guard, and marks — but never deletes — an
   obligation that exhausts its retry budget.

Everything here is pure Python + SQLite against the existing Kanban DB;
nothing here starts a process, a service, a cron job, or a second board.
"""

from __future__ import annotations

import json
import logging
import hashlib
import os
import sqlite3
import time
from dataclasses import dataclass
from typing import Any, Iterable, Optional

from hermes_cli.config import cfg_get, load_config

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Event kinds. All persisted in the existing ``task_events`` table via
# ``kanban_db._append_event`` — this policy adds no new event-log table.
# ---------------------------------------------------------------------------

EVENT_ORIGIN_BOUND = "followthrough_origin_bound"
EVENT_WAKE_ATTEMPT = "followthrough_wake_attempt"
EVENT_WAKE_EXHAUSTED = "followthrough_wake_exhausted"
EVENT_ACK = "followthrough_ack"
# A deterministic future re-check, appended by ``acknowledge`` whenever the
# disposition is NOT ``completion``. Closing the triggering obligation on a
# next_action/escalation ack must not silently end chief's ownership of the
# task -- something still has to look again later to see whether the
# delegated next action actually happened. This event IS itself a trigger
# (see ``open_obligations``), so it goes through the exact same due/backoff/
# ack machinery as any other obligation; acknowledging it can itself chain
# another one via the same ``next_check_at`` mechanism.
EVENT_NEXT_CHECK = "followthrough_next_check"
NEXT_CHECK_KIND = "next_check"

_ALL_EVENT_KINDS = (
    EVENT_ORIGIN_BOUND,
    EVENT_WAKE_ATTEMPT,
    EVENT_WAKE_EXHAUSTED,
    EVENT_ACK,
    EVENT_NEXT_CHECK,
)

# The task_event kinds that create a chief-handling obligation once a task
# is governed. Mirrors ``_WAKE_KINDS`` in gateway/kanban_watchers.py (the
# set that already wakes a push adapter) plus nothing else — this policy
# rides the same trigger set, it does not invent new ones. Coordinator
# follow-up is included regardless of whether the task that just finished
# was itself a downstream verification step (requirement: a blocked
# implementation must not wait on its own verification task to be able to
# raise a follow-up).
OBLIGATION_KINDS = (
    "completed",
    "blocked",
    "gave_up",
    "crashed",
    "timed_out",
    "review_requested",
    "changes_requested",
    "block_loop_detected",
)

# Bounded backoff for repeated wake attempts on the SAME obligation event.
# A brand-new obligation (no attempts yet) is due immediately — see
# ``open_obligations``' ``next_retry_at = trig["created_at"]`` fallback,
# which does not consult this schedule at all. Index 0 here is the delay
# imposed AFTER attempt 1 fails, before attempt 2 may run; the obligation
# is marked exhausted (not deleted) once attempts exceed the schedule.
_BACKOFF_SECONDS = (30, 120, 300, 900, 1800)
MAX_WAKE_ATTEMPTS = len(_BACKOFF_SECONDS)

# Delivery may include a complete agent turn. Renew its lease while it runs;
# never cancel ordinary chief work merely to fit a notification timeout.
LEASE_SECONDS = 900
LEASE_RENEW_SECONDS = 30
MAX_INFLIGHT_WAKES = 4

DISPOSITION_KINDS = ("next_action", "completion", "escalation")

# Bounds for the explicit ``next_check_at`` a chief acknowledgement can set
# when the disposition is not ``completion``. Bounded so a deferred
# follow-up can never turn into "never" (silently ending ownership) or
# into an immediate re-wake storm.
DEFAULT_NEXT_CHECK_SECONDS = 24 * 3600
MAX_NEXT_CHECK_SECONDS = 30 * 24 * 3600


class FollowThroughError(RuntimeError):
    """Base error for the follow-through policy."""


class FollowThroughUnavailable(FollowThroughError):
    """Raised when a governed task cannot get a verified origin destination.

    Callers MUST treat this as a hard stop: roll back the task they just
    created (``kanban_db.delete_task``) rather than report success on an
    apparently-managed task nobody will ever be notified about.
    """


class FollowThroughAckError(FollowThroughError):
    """Raised when an acknowledgement is rejected."""


# ---------------------------------------------------------------------------
# Policy
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Policy:
    enabled: bool
    cutoff_at: int
    profiles: frozenset
    enrolled_task_ids: frozenset
    max_wake_attempts: int
    accepted_wake_quiet_grace_seconds: int
    unchanged_check_interval_seconds: int
    max_unchanged_deferrals: int
    max_unchanged_silence_seconds: int
    stale_heartbeat_seconds: int


def load_policy() -> Policy:
    """Read ``kanban.follow_through`` from config.yaml. Safe on any error.

    Absent or malformed config is treated as ``enabled: False`` — the same
    fail-safe-to-off contract ``_maybe_auto_subscribe`` uses for
    ``kanban.auto_subscribe_on_create``, just inverted (that gate defaults
    True; this one defaults False, since it changes the meaning of
    "successful task creation" for the profiles it governs).
    """
    try:
        cfg = load_config()
    except Exception:
        logger.exception("Could not load follow-through policy")
        cfg = {}
    section = cfg_get(cfg, "kanban", "follow_through", default={}) or {}
    if not isinstance(section, dict):
        section = {}

    profiles_raw = section.get("profiles") or []
    if isinstance(profiles_raw, str):
        profiles_raw = [profiles_raw]
    enrolled_raw = section.get("enrolled_task_ids") or []
    if isinstance(enrolled_raw, str):
        enrolled_raw = [enrolled_raw]

    try:
        cutoff_at = int(section.get("cutoff_at", 0) or 0)
    except (TypeError, ValueError):
        cutoff_at = 0
    try:
        max_attempts = int(section.get("max_wake_attempts", MAX_WAKE_ATTEMPTS))
    except (TypeError, ValueError):
        max_attempts = MAX_WAKE_ATTEMPTS
    max_attempts = max(1, min(max_attempts, MAX_WAKE_ATTEMPTS))

    def bounded_int(name: str, default: int, low: int, high: int) -> int:
        try:
            value = int(section.get(name, default))
        except (TypeError, ValueError):
            value = default
        return max(low, min(value, high))

    return Policy(
        enabled=bool(section.get("enabled", False)),
        cutoff_at=cutoff_at,
        profiles=frozenset(
            str(p).strip() for p in profiles_raw if str(p).strip()
        ),
        enrolled_task_ids=frozenset(
            str(t).strip() for t in enrolled_raw if str(t).strip()
        ),
        max_wake_attempts=max_attempts,
        accepted_wake_quiet_grace_seconds=bounded_int(
            "accepted_wake_quiet_grace_seconds", 600, 600, 86400,
        ),
        unchanged_check_interval_seconds=bounded_int(
            "unchanged_check_interval_seconds", 900, 60, 86400,
        ),
        max_unchanged_deferrals=bounded_int(
            "max_unchanged_deferrals", 8, 0, 100,
        ),
        max_unchanged_silence_seconds=bounded_int(
            "max_unchanged_silence_seconds", 21600, 600, 30 * 86400,
        ),
        stale_heartbeat_seconds=bounded_int(
            "stale_heartbeat_seconds", 900, 60, 86400,
        ),
    )


def governs_task(policy: Policy, task: Any) -> bool:
    """True when the policy applies to ``task`` at all (before enrollment).

    Preserves ordinary CLI/tool usage: with the policy disabled, or for any
    assignee not explicitly opted in, this is always False and nothing
    downstream of it runs.
    """
    if not policy.enabled or task is None or not policy.profiles:
        return False
    return str(getattr(task, "assignee", "") or "") in policy.profiles


def is_enrolled(policy: Policy, task: Any) -> bool:
    """True when a governed task is actually subject to follow-through.

    Two ways in, deliberately explicit so activation never wakes a
    backlog's entire history:

    - the task was CREATED at/after ``cutoff_at`` (new work, post-
      activation) — the ordinary case for intake binding, or
    - the task's id was explicitly listed via ``enrolled_task_ids``, the
      one-time opt-in procedure for pre-existing backlog tasks
      (``enroll_existing_task`` below), which itself refuses to enroll a
      task with no verified origin.
    """
    if not governs_task(policy, task):
        return False
    created_at = int(getattr(task, "created_at", 0) or 0)
    # cutoff_at defaults to 0 ("no cutoff configured"), and every real task
    # has created_at > 0 — so an unset cutoff means every governed task
    # qualifies by creation date, not none of them. Guarding this on
    # ``policy.cutoff_at`` being truthy would silently treat 0 as "nothing
    # is new work", which is backwards: the cutoff exists to exclude PRE-
    # activation history once an operator sets a real one, not to require
    # one before creation-date enrollment works at all.
    if created_at >= policy.cutoff_at:
        return True
    return str(getattr(task, "id", "")) in policy.enrolled_task_ids


# ---------------------------------------------------------------------------
# Origin resolution + atomic binding
# ---------------------------------------------------------------------------


def _session_origin() -> Optional[dict]:
    """Origin from the CURRENT session's own bound chat context.

    Same ContextVar/env resolution ``_maybe_auto_subscribe`` uses
    (tools/kanban_tools.py) so CLI/tool child paths inherit identically —
    this is intentionally not a second implementation of that lookup.
    """
    from gateway.session_context import get_session_env

    platform = get_session_env("HERMES_SESSION_PLATFORM", "")
    chat_id = get_session_env("HERMES_SESSION_CHAT_ID", "")
    if not platform or not chat_id:
        session_key = (
            get_session_env("HERMES_SESSION_KEY", "")
            or os.environ.get("HERMES_SESSION_KEY", "")
        )
        if not session_key:
            return None  # bare CLI / cron / test — no persistent channel
        platform = "tui"
        chat_id = session_key

    chat_type = get_session_env("HERMES_SESSION_CHAT_TYPE", "") or None
    notifier_profile = (
        get_session_env("HERMES_SESSION_PROFILE", "")
        or os.environ.get("HERMES_PROFILE")
    )
    if not notifier_profile:
        try:
            from hermes_cli.profiles import get_active_profile_name

            notifier_profile = get_active_profile_name() or "default"
        except Exception:
            logger.exception("Could not resolve notifier profile")
            notifier_profile = "default"

    return {
        "platform": platform,
        "chat_id": chat_id,
        "thread_id": get_session_env("HERMES_SESSION_THREAD_ID", "") or None,
        "user_id": get_session_env("HERMES_SESSION_USER_ID", "") or None,
        "user_id_alt": get_session_env("HERMES_SESSION_USER_ID_ALT", "") or None,
        "chat_type": chat_type or ("dm" if platform == "tui" else None),
        "notifier_profile": notifier_profile,
        "delivery_mode": "notify+wake" if platform != "tui" else None,
        "source": "session",
    }


def _parent_origin(conn, parents: Iterable[str]) -> Optional[dict]:
    origins = []
    for pid in dict.fromkeys(parents):
        origin = _origin_event(conn, pid)
        if origin:
            origins.append(origin)
    if not origins:
        return None
    keys = ("platform", "chat_id", "thread_id", "notifier_profile", "user_id", "chat_type")
    if len({tuple(o.get(k) or "" for k in keys) for o in origins}) != 1:
        raise FollowThroughUnavailable("follow-through-unavailable: parent destinations conflict")
    return {**origins[0], "source": "parent"}


def create_task(conn, **kwargs) -> str:
    """Publish the task and its origin together; failure rolls both back."""
    from hermes_cli import kanban_db as kb
    with kb.write_txn(conn, allow_nested=True):
        tid = kb.create_task(conn, **kwargs)
        bind_or_raise(conn, kb.get_task(conn, tid), parents=kwargs.get("parents", ()))
        return tid


def resolve_origin(conn, *, parents: Iterable[str] = ()) -> Optional[dict]:
    """Current-session origin first, then a bound parent's origin. No other path."""
    # An established job keeps its original destination across worker profiles.
    return _parent_origin(conn, parents) or _session_origin()


def bind_or_raise(conn, task: Any, *, parents: Iterable[str] = ()) -> bool:
    """Bind a verified origin for a governed+enrolled task, or raise.

    Returns ``False`` (no-op) for a task the policy doesn't govern —
    preserving ordinary CLI/tool usage byte-for-byte when the policy is
    off or the assignee isn't opted in. Returns ``True`` when a
    subscription + audit event were written. Raises
    ``FollowThroughUnavailable`` when governed but no destination can be
    proven; the caller (CLI/tool handler) MUST roll the just-created task
    back in that case — this function never deletes anything itself, it
    only ever adds a subscription row + one event.

    The subscription write (``kanban_notify_subs``) and the audit event
    (``followthrough_origin_bound``) happen inside one ``write_txn`` — a
    crash between them is impossible, not merely unlikely.
    """
    existing_origin = _origin_event(conn, task.id)
    if existing_origin:
        repair_canonical_subscription(conn, task.id, existing_origin)
        return True  # An idempotent create must not replace origin or its floor.
    policy = load_policy()
    inherited = _parent_origin(conn, parents)
    origin = inherited or _session_origin()
    session_owned = bool(origin and origin.get("notifier_profile") in policy.profiles)
    new_enough = task.created_at >= policy.cutoff_at or task.id in policy.enrolled_task_ids
    if not inherited and not (policy.enabled and new_enough and
                              (governs_task(policy, task) or session_owned)):
        return False
    if origin is None:
        raise FollowThroughUnavailable(
            "follow-through-unavailable: kanban.follow_through is enabled "
            f"for assignee '{task.assignee}' but no verified origin "
            "subscription or coordinator could be established — this "
            "session has no bound chat context and no --parent task with "
            "an already-bound origin was given. Refusing to create an "
            "apparently-managed task that nothing would ever follow up "
            "on. Either create this from a session with a bound chat, "
            "link it to a parent whose origin is already bound (--parent "
            "<id>), or set kanban.follow_through.enabled: false to fall "
            "back to ordinary unmanaged task creation."
        )

    if origin["platform"] == "tui":
        raise FollowThroughUnavailable("follow-through-unavailable: requires a push conversation")
    if origin["platform"] == "api_server":
        from hermes_cli.kanban_followthrough_transport import valid_api_origin
        if not valid_api_origin(origin):
            raise FollowThroughUnavailable("follow-through-unavailable: API session ownership could not be verified")
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_notify as kbn

    with kb.write_txn(conn, allow_nested=True):
        kbn.add_notify_sub(
            conn,
            task_id=task.id,
            platform=origin["platform"],
            chat_id=origin["chat_id"],
            thread_id=origin.get("thread_id"),
            user_id=origin.get("user_id"),
            user_id_alt=origin.get("user_id_alt"),
            chat_type=origin.get("chat_type"),
            notifier_profile=origin.get("notifier_profile"),
            delivery_mode=origin.get("delivery_mode") or "notify+wake",
            allow_nested=True,
        )
        repair_canonical_subscription(conn, task.id, origin, allow_nested=True)
        kb._append_event(
            conn,
            task.id,
            EVENT_ORIGIN_BOUND,
            {
                "platform": origin["platform"],
                "chat_id": origin["chat_id"],
                "thread_id": origin.get("thread_id"),
                "user_id": origin.get("user_id"),
                "user_id_alt": origin.get("user_id_alt"),
                "chat_type": origin.get("chat_type"),
                "notifier_profile": origin.get("notifier_profile"),
                "delivery_mode": origin.get("delivery_mode") or "notify+wake",
                "source": origin.get("source"),
            },
        )
    return True


def enroll_existing_task(conn, task_id: str, *, origin: dict) -> bool:
    """One-time, explicit opt-in for a task that predates policy activation.

    Unlike ``bind_or_raise`` this never guesses at "current session" — the
    caller (an operator, via ``hermes kanban followthrough-enroll``) must
    supply the exact, already-real destination. Refuses silently-guessed
    origins by requiring every field explicitly; this is an admin action,
    not intake.

    Only the events from THIS point forward become obligations — enrolling
    a task with years of history must not wake the chief for its entire
    past. Callers should also add ``task_id`` to
    ``kanban.follow_through.enrolled_task_ids`` in config.yaml so future
    restarts keep recognizing the task as enrolled.
    """
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_notify as kbn

    required = ("platform", "chat_id", "notifier_profile")
    missing = [f for f in required if not origin.get(f)]
    if missing:
        raise FollowThroughUnavailable(
            f"enroll_existing_task: origin missing required field(s): {missing}"
        )
    if origin["platform"] == "tui":
        raise FollowThroughUnavailable("follow-through-unavailable: requires a push conversation")
    if origin["platform"] == "api_server":
        from hermes_cli.kanban_followthrough_transport import valid_api_origin
        if not valid_api_origin(origin):
            raise FollowThroughUnavailable("follow-through-unavailable: API session ownership could not be verified")
    with kb.write_txn(conn):
        prior = _origin_event(conn, task_id)
        if prior:
            keys = ("platform", "chat_id", "thread_id", "notifier_profile", "user_id", "chat_type")
            if any((prior.get(k) or "") != (origin.get(k) or "") for k in keys):
                raise FollowThroughUnavailable("task already has a different bound origin")
            repair_canonical_subscription(
                conn, task_id, prior, allow_nested=True,
            )
            return True  # Never move the enrollment floor over pending work.
        kbn.add_notify_sub(
            conn,
            task_id=task_id,
            platform=origin["platform"],
            chat_id=origin["chat_id"],
            thread_id=origin.get("thread_id"),
            user_id=origin.get("user_id"),
            user_id_alt=origin.get("user_id_alt"),
            chat_type=origin.get("chat_type"),
            notifier_profile=origin.get("notifier_profile"),
            delivery_mode=origin.get("delivery_mode") or "notify+wake",
            allow_nested=True,
        )
        repair_canonical_subscription(conn, task_id, origin, allow_nested=True)
        floor = conn.execute(
            "SELECT COALESCE(MAX(id), 0) AS floor FROM task_events WHERE task_id = ?",
            (task_id,),
        ).fetchone()["floor"]
        kb._append_event(
            conn,
            task_id,
            EVENT_ORIGIN_BOUND,
            {
                "platform": origin["platform"],
                "chat_id": origin["chat_id"],
                "thread_id": origin.get("thread_id"),
                "user_id": origin.get("user_id"),
                "user_id_alt": origin.get("user_id_alt"),
                "chat_type": origin.get("chat_type"),
                "notifier_profile": origin.get("notifier_profile"),
                "delivery_mode": origin.get("delivery_mode") or "notify+wake",
                "source": "operator_enrollment",
                # Obligations only ever consider events strictly after this
                # id — pre-enrollment history never wakes anyone.
                "floor_event_id": int(floor),
            },
        )
    return True


def repair_canonical_subscription(
    conn, task_id: str, origin: dict, *, allow_nested: bool = False,
) -> int:
    """Remove only conflicting active-wake rows owned by the bound notifier.

    The durable origin event is authoritative.  Passive rows and rows owned by
    another profile remain untouched; this intentionally repairs only the
    duplicate root/thread class for one governed task and notifier.
    """
    owner = str(origin.get("notifier_profile") or "")
    if not owner:
        return 0
    canonical = (
        str(origin.get("platform") or ""),
        str(origin.get("chat_id") or ""),
        str(origin.get("thread_id") or ""),
    )
    from hermes_cli import kanban_db as kb
    with kb.write_txn(conn, allow_nested=allow_nested):
        cur = conn.execute(
            "DELETE FROM kanban_notify_subs "
            "WHERE task_id = ? AND notifier_profile = ? "
            "AND delivery_mode = 'notify+wake' "
            "AND NOT (platform = ? AND chat_id = ? AND thread_id = ?)",
            (task_id, owner, *canonical),
        )
    return int(cur.rowcount or 0)


# ---------------------------------------------------------------------------
# Obligation state, derived from task_events
# ---------------------------------------------------------------------------


def _origin_event(conn, task_id: str) -> Optional[dict]:
    # Request provenance stays immutable; a distinct transfer changes routing.
    from hermes_cli.kanban_followthrough_transfer import ROUTE_KINDS

    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id = ? AND kind IN (?, ?) "
        "ORDER BY id DESC LIMIT 1",
        (task_id, *ROUTE_KINDS),
    ).fetchone()
    if row is None:
        return None
    try:
        return json.loads(row["payload"] or "{}")
    except (TypeError, ValueError):
        return None


def material_state_signature(conn, task_id: str) -> str:
    """Digest the outcome and prerequisite evidence, excluding transport noise."""
    from hermes_cli.kanban_followthrough_state import material_state_signature as signature

    return signature(conn, task_id)


def open_obligations(conn, task_id: str, *, now: Optional[int] = None) -> list[dict]:
    """Every OBLIGATION_KINDS event (plus any due next-check) on ``task_id``
    with no matching ack yet.

    Each entry: ``event_id``, ``kind``, ``created_at``, ``attempts``,
    ``next_retry_at``, ``exhausted`` (bool), ``last_error``, ``due``. Purely
    a derived view over ``task_events`` — there is no separate obligation
    table, so a crash anywhere never loses or duplicates one; re-reading
    the log always reproduces the same state.

    A ``followthrough_next_check`` event (appended by ``acknowledge`` for a
    non-completion disposition) is itself a trigger, surfaced with
    ``kind="next_check"`` and due at its own recorded ``next_check_at``
    rather than immediately — this is what keeps a next_action/escalation
    ack from silently ending ownership of the task.

    Only the NEWEST open trigger on a task is ever reported ``due``. Older
    triggers stay open (visible, ack-able) but are held back from repeated
    wake attempts once a newer event exists — the newer one already
    supersedes them, so waking on both would just be noise, and
    ``acknowledge`` already requires the newest to be dispositioned first.
    """
    now = int(now if now is not None else time.time())
    origin = _origin_event(conn, task_id)
    if origin is None:
        return []
    floor_event_id = int((origin or {}).get("floor_event_id") or 0)

    trigger_kinds = OBLIGATION_KINDS + (EVENT_NEXT_CHECK,)
    placeholders = ",".join("?" for _ in trigger_kinds)
    triggers = conn.execute(
        "SELECT id, kind, created_at, payload FROM task_events "
        f"WHERE task_id = ? AND id > ? AND kind IN ({placeholders}) "
        "ORDER BY id ASC",
        (task_id, floor_event_id, *trigger_kinds),
    ).fetchall()
    if not triggers:
        return []

    acked_ids: set[int] = set()
    attempts_by_event: dict[int, list[dict]] = {}
    exhausted_ids: set[int] = set()
    for row in conn.execute(
        "SELECT kind, payload FROM task_events WHERE task_id = ? AND kind IN (?, ?, ?)",
        (task_id, EVENT_ACK, EVENT_WAKE_ATTEMPT, EVENT_WAKE_EXHAUSTED),
    ).fetchall():
        try:
            payload = json.loads(row["payload"] or "{}")
        except (TypeError, ValueError):
            continue
        eid = payload.get("event_id")
        if eid is None:
            continue
        eid = int(eid)
        if row["kind"] == EVENT_ACK:
            acked_ids.add(eid)
        elif row["kind"] == EVENT_WAKE_EXHAUSTED:
            exhausted_ids.add(eid)
        else:
            attempts_by_event.setdefault(eid, []).append(payload)

    out: list[dict] = []
    for trig in triggers:
        eid = int(trig["id"])
        if acked_ids and eid <= max(acked_ids):
            continue
        attempts = attempts_by_event.get(eid, [])
        n = len(attempts)
        last = attempts[-1] if attempts else None
        if trig["kind"] == EVENT_NEXT_CHECK:
            kind = NEXT_CHECK_KIND
            try:
                trig_payload = json.loads(trig["payload"] or "{}")
            except (TypeError, ValueError):
                trig_payload = {}
            default_due_at = int(trig_payload.get("next_check_at") or trig["created_at"])
        else:
            kind = trig["kind"]
            default_due_at = int(trig["created_at"])
        next_retry_at = int(last["next_retry_at"]) if last else default_due_at
        out.append({
            "event_id": eid,
            "kind": kind,
            "created_at": int(trig["created_at"]),
            "attempts": n,
            "next_retry_at": next_retry_at,
            "exhausted": eid in exhausted_ids,
            "last_error": (last or {}).get("error", ""),
            "due": eid not in exhausted_ids and next_retry_at <= now,
            "trigger_payload": trig_payload if trig["kind"] == EVENT_NEXT_CHECK else {},
        })

    # Storm guard: once more than one obligation is open on the same task,
    # only the newest is ever due. Older ones stay open and visible (and
    # keep their real ``exhausted``/``attempts`` bookkeeping) but stop
    # being handed to the gateway tick for repeated wakes — the newer
    # event already supersedes them, and ``acknowledge`` refuses a stale
    # id while a newer one is open anyway, so waking on both is pure
    # noise, not extra coverage.
    if len(out) > 1:
        newest_eid = max(o["event_id"] for o in out)
        for o in out:
            if o["event_id"] != newest_eid:
                o["due"] = False
    return out


def record_wake_attempt(
    conn, task_id: str, event_id: int, *, ok: bool, error: str = "",
    max_attempts: int = MAX_WAKE_ATTEMPTS,
    accepted_quiet_grace_seconds: int = 600,
) -> dict:
    """Durably record one wake attempt's outcome for ``event_id``.

    Recorded AFTER the send is attempted (mirrors
    ``infrastructure_reliability.record_delivery_attempt`` — an ack lost to
    a crash right after a successful send costs one repeated wake, not a
    lost obligation). A *successful* attempt does NOT close the
    obligation: per the contract that motivated this module, a wake that
    was accepted/queued is not proof the chief acted — only
    ``acknowledge`` closes it.

    Returns the recorded attempt dict; when the attempt count reaches
    ``max_attempts`` this also appends ``followthrough_wake_exhausted`` so
    the obligation stops retrying but stays durably visible.
    """
    from hermes_cli import kanban_db as kb

    existing = [
        a for a in open_obligations(conn, task_id, now=0)
        if a["event_id"] == event_id
    ]
    prior_attempts = existing[0]["attempts"] if existing else 0
    attempt_no = prior_attempts + 1
    try:
        accepted_grace = max(600, min(int(accepted_quiet_grace_seconds), 86400))
    except (TypeError, ValueError):
        accepted_grace = 600
    backoff = (
        accepted_grace
        if ok else _BACKOFF_SECONDS[min(attempt_no - 1, len(_BACKOFF_SECONDS) - 1)]
    )
    next_retry_at = int(time.time()) + backoff
    payload = {
        "event_id": int(event_id),
        "attempt": attempt_no,
        "ok": bool(ok),
        "error": str(error or "")[:300],
        "next_retry_at": next_retry_at,
    }
    with kb.write_txn(conn):
        kb._append_event(conn, task_id, EVENT_WAKE_ATTEMPT, payload)
        if attempt_no >= max_attempts:
            kb._append_event(
                conn,
                task_id,
                EVENT_WAKE_EXHAUSTED,
                {
                    "event_id": int(event_id),
                    "attempts": attempt_no,
                    "reason": (
                        f"gave up after {attempt_no} wake attempts; "
                        f"last error: {payload['error'] or 'unknown'}"
                    ),
                },
            )
    return payload


def _notify_sub_owner(conn, task_id: str, owner_profile: str) -> Optional[str]:
    """Fallback authority source when a task has no ``EVENT_ORIGIN_BOUND``.

    Chief-owned infrastructure-assigned tasks (assignee is the infra role,
    not chief) get their notifier binding from an ordinary
    ``kanban_notify_subs`` row — created outside ``bind_or_raise`` entirely,
    e.g. via the plain ``notify-subscribe`` CLI or ``enroll_existing_task``
    — never from a guess. Only ever confirms a row that ALREADY names
    exactly ``owner_profile`` as the ``notify+wake`` notifier; it cannot be
    used to grant authority to a profile the DB doesn't already record.
    """
    row = conn.execute(
        "SELECT notifier_profile FROM kanban_notify_subs WHERE task_id = ? "
        "AND notifier_profile = ? AND delivery_mode = 'notify+wake' LIMIT 1",
        (task_id, owner_profile),
    ).fetchone()
    if row is None or not row["notifier_profile"]:
        return None
    return str(row["notifier_profile"])


def acknowledge(
    conn,
    task_id: str,
    event_id: int,
    *,
    owner_profile: str,
    evidence: str,
    disposition: str,
    next_action_owner: Optional[str] = None,
    next_action: Optional[str] = None,
    next_check_at: Optional[int] = None,
) -> dict:
    """Chief acknowledgement: the ONLY thing that closes an obligation.

    Validation, in order:

    - ``disposition`` must be one of ``DISPOSITION_KINDS``; ``next_action``
      (and its owner) is required unless the disposition is
      ``completion``.
    - ``owner_profile`` (read from the CALLING PROCESS's own profile
      context — never from a client-supplied payload field) must match
      the notifier bound to this task (``EVENT_ORIGIN_BOUND``, or an
      existing ``notify+wake`` subscription for infrastructure-assigned
      work — see ``_notify_sub_owner``). This is the only authority check:
      it binds the ack to the subscription that owns the task, so an
      arbitrary worker profile cannot ack someone else's obligation, and
      no field in the event payload itself can grant authority it wasn't
      already given by the bound origin.
    - ``event_id`` must be an EXACT, currently-open obligation for this
      task — not "the latest" (a stale ack for an old event id when a
      newer one is already open is rejected, so an ack can never silently
      cover an event the chief hasn't actually seen), and not a future
      event id that doesn't exist yet either.

    The authority check, the staleness check, and the ``EVENT_ACK`` append
    all happen inside ONE ``write_txn`` (``BEGIN IMMEDIATE``) — two
    concurrent acks can never both pass validation against the
    pre-append state and then both append; the second one re-reads under
    the same writer lock and sees the first's ack already recorded.

    For a non-``completion`` disposition this also schedules a bounded
    future ``followthrough_next_check`` obligation (``next_check_at``,
    explicit or a default 24h out, capped at ``MAX_NEXT_CHECK_SECONDS``)
    in the SAME transaction — closing this event must not silently end
    chief's ownership of the task; something has to look again later.
    """
    if disposition not in DISPOSITION_KINDS:
        raise FollowThroughAckError(
            f"invalid disposition {disposition!r}; must be one of {DISPOSITION_KINDS}"
        )
    if disposition != "completion" and not (next_action_owner and next_action):
        raise FollowThroughAckError(
            "next_action_owner and next_action are required unless "
            "disposition='completion'"
        )
    if not evidence or not evidence.strip():
        raise FollowThroughAckError("evidence is required to acknowledge")

    effective_next_check_at: Optional[int] = None
    if disposition != "completion":
        now = int(time.time())
        if next_check_at is not None:
            effective_next_check_at = int(next_check_at)
            if effective_next_check_at <= now:
                raise FollowThroughAckError("next_check_at must be in the future")
            if effective_next_check_at > now + MAX_NEXT_CHECK_SECONDS:
                raise FollowThroughAckError(
                    "next_check_at is too far out "
                    f"(max {MAX_NEXT_CHECK_SECONDS}s from now)"
                )
        else:
            effective_next_check_at = now + DEFAULT_NEXT_CHECK_SECONDS

    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        task = kb.get_task(conn, task_id)
        if disposition == "completion" and (task is None or task.status not in {"done", "archived"}):
            # Staleness is checked below first, so the error identifies the exact event.
            completion_invalid = True
        else:
            completion_invalid = False
        origin = _origin_event(conn, task_id)
        bound_owner = str((origin or {}).get("notifier_profile") or "")
        if not bound_owner:
            bound_owner = _notify_sub_owner(conn, task_id, owner_profile) or ""
        if not bound_owner:
            raise FollowThroughAckError(
                f"task {task_id} has no bound follow-through origin to ack against"
            )
        if bound_owner != str(owner_profile or ""):
            raise FollowThroughAckError(
                f"ack rejected: caller profile {owner_profile!r} does not match "
                f"the subscription that owns task {task_id}'s follow-through "
                f"({bound_owner!r})"
            )

        open_now = {o["event_id"]: o for o in open_obligations(conn, task_id)}
        if event_id not in open_now:
            raise FollowThroughAckError(
                f"event {event_id} has no open follow-through obligation on "
                f"task {task_id} (already acknowledged, exhausted-but-unopened, "
                "or does not exist)"
            )
        # A newer obligation on the SAME task is still open — reject the
        # stale id even though it is itself still technically open, so an
        # ack can never silently cover an event the chief hasn't actually
        # seen. The caller must disposition the newest event first.
        newer = [eid for eid in open_now if eid > event_id]
        if newer:
            raise FollowThroughAckError(
                f"event {event_id} is not the open obligation for task "
                f"{task_id} — event(s) {sorted(newer)} are newer and still "
                "unacknowledged; ack the exact event you are dispositioning, "
                "not an older one"
            )

        if completion_invalid:
            raise FollowThroughAckError("unfinished task requires next_action or escalation with a next check")
        payload = {
            "event_id": int(event_id),
            "owner_profile": owner_profile,
            "evidence": evidence[:2000],
            "disposition": disposition,
            "next_action_owner": next_action_owner,
            "next_action": (next_action or "")[:2000] or None,
            "acked_at": int(time.time()),
        }
        kb._append_event(conn, task_id, EVENT_ACK, payload)
        if effective_next_check_at is not None:
            signature = material_state_signature(conn, task_id)
            kb._append_event(
                conn,
                task_id,
                EVENT_NEXT_CHECK,
                {
                    "origin_event_id": int(event_id),
                    "next_check_at": effective_next_check_at,
                    "owner_profile": next_action_owner or owner_profile,
                    "disposition": disposition,
                    "material_state_signature": signature,
                    "first_scheduled_at": int(time.time()),
                    "automatic_deferrals": 0,
                },
            )
    return payload


# ---------------------------------------------------------------------------
# Concurrency guard (lease)
# ---------------------------------------------------------------------------


def claim_lease(conn, task_id: str, event_id: int, *, owner: str, now: Optional[int] = None,
                expected_origin: Optional[dict] = None) -> bool:
    """Atomically claim the right to attempt a wake for (task_id, event_id).

    True on success. False when another owner already holds a live lease.
    An expired lease is reclaimed via a CAS ``UPDATE`` guarded by the old
    expiry, so two concurrent claimants can't both believe they won. Both
    branches run inside ``write_txn`` (``BEGIN IMMEDIATE``) so the
    insert-or-CAS decision is made under the same writer lock multiple
    gateway processes already serialize on for the notify cursor.
    """
    from hermes_cli import kanban_db as kb

    now = int(now if now is not None else time.time())
    expires = now + LEASE_SECONDS
    with kb.write_txn(conn):
        if expected_origin is not None and _origin_event(conn, task_id) != expected_origin:
            return False  # A pre-transfer collector cannot wake the former owner.
        current = next((o for o in open_obligations(conn, task_id, now=now)
                        if o["event_id"] == event_id), None)
        if not current or not current["due"]:
            return False
        if conn.execute("SELECT 1 FROM kanban_followthrough_leases "
                        "WHERE task_id=? AND lease_expires>=? LIMIT 1",
                        (task_id, now)).fetchone():
            return False
        conn.execute("DELETE FROM kanban_followthrough_leases WHERE task_id=? AND lease_expires<?",
                     (task_id, now))
        conn.execute("INSERT INTO kanban_followthrough_leases VALUES (?,?,?,?)",
                     (task_id, event_id, owner, expires))
        return True


def renew_lease(conn, task_id: str, event_id: int, *, owner: str) -> bool:
    from hermes_cli import kanban_db as kb
    with kb.write_txn(conn):
        return conn.execute(
            "UPDATE kanban_followthrough_leases SET lease_expires=? "
            "WHERE task_id=? AND event_id=? AND lease_owner=?",
            (int(time.time()) + LEASE_SECONDS, task_id, event_id, owner),
        ).rowcount == 1


def release_lease(conn, task_id: str, event_id: int, *, owner: str) -> bool:
    """Release the wake-attempt lease — ONLY if ``owner`` still holds it.

    Owner-conditional so a claimant whose lease has already expired and
    been reclaimed by someone else (a slow attempt that ran past
    ``LEASE_SECONDS``) can't delete the NEW claimant's row out from under
    it on its way out; that would open the exact duplicate-wake window the
    lease exists to close. Returns ``True`` iff this call actually
    released the lease.
    """
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        cur = conn.execute(
            "DELETE FROM kanban_followthrough_leases "
            "WHERE task_id = ? AND event_id = ? AND lease_owner = ?",
            (task_id, event_id, owner),
        )
        return cur.rowcount > 0


# ---------------------------------------------------------------------------
# Board-wide scan for the gateway tick
# ---------------------------------------------------------------------------


def _task_ids_bound_to_profiles(conn, profiles: frozenset) -> dict[str, int]:
    """Task ids whose LATEST ``EVENT_ORIGIN_BOUND`` names a notifier in
    ``profiles`` — chief-owned infrastructure-assigned work, where the
    task's own ``assignee`` is the infra role, not chief. The bound
    origin (recorded in ``task_events``, never the ``kanban_notify_subs``
    row alone) is the durable source of truth for who owns follow-through
    on a task; a subscription row can be edited or removed without that
    changing who is actually on the hook.
    """
    if not profiles:
        return {}
    from hermes_cli.kanban_followthrough_transfer import ROUTE_KINDS

    rows = conn.execute(
        "SELECT task_id, payload FROM task_events WHERE kind IN (?, ?) AND id IN "
        "(SELECT MAX(id) FROM task_events WHERE kind IN (?, ?) GROUP BY task_id)",
        (*ROUTE_KINDS, *ROUTE_KINDS),
    ).fetchall()
    out: dict[str, int] = {}
    for row in rows:
        try:
            payload = json.loads(row["payload"] or "{}")
        except (TypeError, ValueError):
            continue
        if str(payload.get("notifier_profile") or "") not in profiles:
            continue
        trow = conn.execute(
            "SELECT created_at FROM tasks WHERE id = ?", (row["task_id"],)
        ).fetchone()
        if trow is None:
            continue
        out[row["task_id"]] = int(trow["created_at"] or 0)
    return out


def governed_task_ids(conn, policy: Policy) -> dict[str, int]:
    """Every task id -> ``created_at`` this policy's profiles own.

    Ownership is either the ordinary case (task ``assignee`` is one of
    ``policy.profiles``) or a chief-owned infrastructure-assigned task —
    assigned to a different role, but a notifier in ``policy.profiles`` is
    who ``bind_or_raise``/``enroll_existing_task`` bound as the follow-
    through owner (see ``_task_ids_bound_to_profiles``). Scanning by
    bound notifier ownership instead of ``assignee`` alone is what lets
    this see infra-assigned tasks at all.
    """
    if not policy.profiles:
        return {}
    placeholders = ",".join("?" for _ in policy.profiles)
    out: dict[str, int] = {
        r["id"]: int(r["created_at"] or 0)
        for r in conn.execute(
            f"SELECT id, created_at FROM tasks WHERE assignee IN ({placeholders})",
            tuple(policy.profiles),
        ).fetchall()
    }
    out.update(_task_ids_bound_to_profiles(conn, policy.profiles))
    return out


def due_across_board(conn, policy: Policy, *, now: Optional[int] = None) -> list[dict]:
    """Every due, governed+enrolled obligation on this board's connection.

    Cheap and deterministic: one query for the policy's owned task ids
    (see ``governed_task_ids``), then one ``open_obligations`` read per
    matching task. No model call anywhere in this path — a healthy,
    unchanged task costs one indexed lookup and nothing else.

    Each returned dict merges the obligation fields from
    ``open_obligations`` with ``task_id`` and the task's bound
    ``origin`` (the destination to wake), so the gateway tick never has to
    re-resolve either.
    """
    if not policy.enabled or not policy.profiles:
        return []
    now = int(now if now is not None else time.time())

    due: list[dict] = []
    for task_id, created_at in governed_task_ids(conn, policy).items():
        if not (
            (created_at >= policy.cutoff_at)
            or task_id in policy.enrolled_task_ids
        ):
            continue
        origin = _origin_event(conn, task_id)
        if not manages_task(conn, task_id, policy):
            # Enrolled/governed but never got a bound origin (e.g. created
            # before this policy shipped, and not yet explicitly
            # enrolled). Nothing provable to wake — skip, don't guess.
            continue
        repair_canonical_subscription(conn, task_id, origin)
        for obligation in open_obligations(conn, task_id, now=now):
            if not obligation["due"]:
                continue
            if obligation["kind"] == NEXT_CHECK_KIND and _defer_unchanged_next_check(
                conn, task_id, obligation, policy, now,
            ):
                continue
            due.append({**obligation, "task_id": task_id, "origin": origin})
    return due


def _defer_unchanged_next_check(
    conn, task_id: str, obligation: dict, policy: Policy, now: int,
) -> bool:
    """Roll an unchanged external-owner check forward without an agent turn."""
    payload = obligation.get("trigger_payload") or {}
    # A due action owned by a notifier may be read-only and leave the task
    # signature unchanged. Wake that owner to act; only external waits defer.
    if payload.get("owner_profile") in policy.profiles:
        return False
    expected = str(payload.get("material_state_signature") or "")
    if not expected or material_state_signature(conn, task_id) != expected:
        return False
    try:
        deferrals = max(0, int(payload.get("automatic_deferrals") or 0))
    except (TypeError, ValueError):
        return False
    try:
        first = int(payload.get("first_scheduled_at") or obligation["created_at"])
    except (TypeError, ValueError):
        return False
    if deferrals >= policy.max_unchanged_deferrals:
        return False
    if now - first >= policy.max_unchanged_silence_seconds:
        return False
    task = conn.execute(
        "SELECT status, last_heartbeat_at FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if task is None:
        return False
    if task["status"] == "running":
        heartbeat = task["last_heartbeat_at"]
        if heartbeat is None or now - int(heartbeat) > policy.stale_heartbeat_seconds:
            return False

    from hermes_cli import kanban_db as kb
    with kb.write_txn(conn):
        current = {o["event_id"]: o for o in open_obligations(conn, task_id, now=now)}
        if obligation["event_id"] not in current:
            return False
        if any(eid > obligation["event_id"] for eid in current):
            return False
        if material_state_signature(conn, task_id) != expected:
            return False
        kb._append_event(conn, task_id, EVENT_ACK, {
            "event_id": int(obligation["event_id"]),
            "owner_profile": "followthrough-scheduler",
            "evidence": "material state unchanged; next check deferred",
            "disposition": "next_action",
            "acked_at": now,
            "automatic": True,
        })
        kb._append_event(conn, task_id, EVENT_NEXT_CHECK, {
            "origin_event_id": int(obligation["event_id"]),
            "next_check_at": now + policy.unchanged_check_interval_seconds,
            "owner_profile": payload.get("owner_profile"),
            "disposition": payload.get("disposition") or "next_action",
            "material_state_signature": expected,
            "first_scheduled_at": first,
            "automatic_deferrals": deferrals + 1,
        })
    return True


def manages_task(conn, task_id: str, policy: Optional[Policy] = None) -> bool:
    policy = policy or load_policy()
    if not policy.enabled:
        return False
    origin = _origin_event(conn, task_id)
    if not origin or origin.get("notifier_profile") not in policy.profiles:
        return False
    row = conn.execute("SELECT created_at, status FROM tasks WHERE id=?", (task_id,)).fetchone()
    return bool(row and row["status"] != "archived" and
                (row["created_at"] >= policy.cutoff_at or task_id in policy.enrolled_task_ids))
