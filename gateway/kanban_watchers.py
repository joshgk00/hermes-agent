"""Kanban board watcher methods for GatewayRunner.

Background loops that subscribe to kanban boards, deliver notifications and
artifacts, and drive the multi-agent dispatcher. They use only ``self`` state,
so they live on a mixin ``GatewayRunner`` inherits. Per-tick work lives in
``kanban_watchers_notifier`` / ``kanban_watchers_dispatcher``; shared plumbing
in ``kanban_watchers_common``.
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from pathlib import Path
from typing import Any, Optional

from gateway.kanban_watchers_common import (
    _acquire_singleton_lock,
    _kanban_dispatch_allowed,
    _release_singleton_lock,
    _resolve_auto_decompose_settings,
    _gc_retention_days,
    _to_thread_process_service,
)
from gateway.kanban_watchers_notifier import (
    _KanbanNotification,
    _notifier_collect,
    _wake_scope_id,
)
from gateway.kanban_watchers_dispatcher import (
    _KanbanDispatcher,
    _log_spawn_results,
    _resolve_dispatcher_settings,
)
from hermes_cli import kanban_db_connect as kbc

logger = logging.getLogger(__name__)

_IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".gif", ".webp"}
_VIDEO_EXTS = {".mp4", ".mov", ".avi", ".mkv", ".webm", ".3gp"}
_GC_INTERVAL_SECONDS = 3600.0
_HEALTH_WINDOW = 6


def render_infra_approval_card(
    request: dict, *, board: Optional[str], task: Any
) -> str:
    """Render one exact, single-action infrastructure approval request."""
    title = (getattr(task, "title", None) or request.get("owner_task_id") or "")[:120]
    board_tag = f"[{board}] " if board else ""
    remaining = max(0, int(request.get("expires_at") or 0) - int(time.time()))
    lines = [
        f"🔐 {board_tag}Kanban {request.get('owner_task_id')} needs your approval — {title}",
        f"route: {request.get('route')} → {request.get('target')} ({request.get('target_context')})",
        f"intent: {request.get('intent')}",
    ]
    if request.get("operation"):
        lines.append(f"operation: {request['operation']}")
    lines.extend([
        f"candidate: {request.get('candidate')}",
        f"command: {request.get('command_display')}",
        f"attempt {request.get('attempt_number')} of {request.get('max_attempts')}"
        f" · scope: once · expires in {remaining // 60}m",
        "",
        f"Approve: /approve once {request.get('request_id')}",
        f"Deny:    /deny {request.get('request_id')}",
    ])
    return "\n".join(lines)


def render_followthrough_wake(
    *, task_id: str, kind: str, event_id: int, attempt: int
) -> str:
    """Render one ``kanban.follow_through`` wake as a chat message.

    Carries the exact command to close the obligation out — this wake is
    the whole delivery, so the reply text has to be self-sufficient the
    same way ``render_infra_approval_card`` is for an approval request.
    """
    return (
        f"🧭 Internal Kanban follow-through for {task_id}: {kind} "
        f"event {event_id} (delivery attempt {attempt}). Inspect its latest "
        "receipt, act or reassign within your current authority, then "
        "close this out:\n"
        f"  hermes kanban followthrough-ack {task_id} --event {event_id} "
        "--evidence <what you checked> "
        "[--next-action-owner <who> --next-action <what> | --complete | "
        "--escalate <note>]\n"
        "Response contract: duplicate/superseded events, unchanged healthy "
        "checks, and internal acknowledgement/bookkeeping require exactly "
        "[SILENT]. For a material phase change, human decision, blocker, SLA "
        "violation, or completion, return one concise final update as the sole "
        "public message; do not separately send/post to this destination."
    )


class GatewayKanbanWatchersMixin:
    """Kanban watcher / notifier / dispatcher loops for GatewayRunner."""

    def _infra_collect_approval_cards(
        self, notifier_profiles: set, include_unowned: bool, active_platforms: set,
    ) -> list[dict]:
        from hermes_cli import infrastructure_reliability as ir
        from hermes_cli import kanban_db as kb
        from hermes_cli import kanban_db_connect, kanban_db_notify

        due = []
        seen = set()
        for meta in kb.list_boards(include_archived=False):
            board = meta.get("slug") or kb.DEFAULT_BOARD
            path = str(kb.kanban_db_path(board).resolve())
            if path in seen:
                continue
            seen.add(path)
            if kanban_db_notify.count_notify_subs(
                board=board,
                notifier_profiles=notifier_profiles,
                include_unowned=include_unowned,
            ) == 0:
                continue
            with kanban_db_connect.connect_closing(board=board) as conn:
                for sub in kanban_db_notify.list_notify_subs(
                    conn,
                    notifier_profiles=notifier_profiles,
                    include_unowned=include_unowned,
                ):
                    platform = (sub.get("platform") or "").lower()
                    if platform not in active_platforms:
                        continue
                    if conn.execute(
                        "SELECT 1 FROM task_events WHERE task_id=? AND kind=? LIMIT 1",
                        (sub["task_id"], ir.EVENT_APPROVAL_REQUESTED),
                    ).fetchone() is None:
                        continue
                    for request in ir.pending_approval_requests(conn, sub["task_id"]):
                        wanted = request.get("subscription") or {}
                        if (
                            wanted.get("platform") != platform
                            or wanted.get("chat_id") != str(sub.get("chat_id") or "")
                            or (wanted.get("thread_id") or "") != str(sub.get("thread_id") or "")
                            or (wanted.get("notifier_profile") or "")
                            != str(sub.get("notifier_profile") or "")
                            or not ir.delivery_is_due(request)
                        ):
                            continue
                        due.append({
                            "board": board,
                            "sub": dict(sub),
                            "request": request,
                            "task": kb.get_task(conn, sub["task_id"]),
                        })
        return due

    def _infra_record_delivery(
        self, board, task_id: str, request_id: str, ok: bool,
        destination: str = "", error: str = "",
    ) -> None:
        from hermes_cli import infrastructure_reliability as ir
        from hermes_cli import kanban_db_connect

        with kanban_db_connect.connect_closing(board=board) as conn:
            ir.record_delivery_attempt(
                conn, task_id, request_id, ok=ok,
                destination=destination, error=error,
            )

    def _infra_reconcile_approval_state(self) -> int:
        from hermes_cli import infrastructure_reliability as ir
        from hermes_cli import kanban_db as kb
        from hermes_cli import kanban_db_connect, kanban_db_notify

        changed = 0
        seen = set()
        for meta in kb.list_boards(include_archived=False):
            board = meta.get("slug") or kb.DEFAULT_BOARD
            path = str(kb.kanban_db_path(board).resolve())
            if path in seen:
                continue
            seen.add(path)
            if kanban_db_notify.count_notify_subs(board=board) == 0:
                continue
            with kanban_db_connect.connect_closing(board=board) as conn:
                rows = conn.execute(
                    "SELECT DISTINCT task_id FROM task_events WHERE kind=?",
                    (ir.EVENT_APPROVAL_REQUESTED,),
                ).fetchall()
                for row in rows:
                    task_id = str(row["task_id"])
                    for request in ir.approval_requests(conn, task_id):
                        resume = request.get("resume") or {}
                        if resume.get("kind") == ir.EVENT_APPROVAL_RESUMED:
                            continue
                        if (request.get("decision") or {}).get("approved"):
                            resumed, _ = ir.resume_after_decision(conn, task_id, request["request_id"])
                            changed += int(resumed)
                        elif request.get("expired") and not request.get("decision"):
                            released, _ = ir.resume_after_expiry(conn, task_id, request["request_id"])
                            changed += int(released)
        return changed

    async def _kanban_approval_delivery_tick(self) -> int:
        from gateway.config import Platform

        await _to_thread_process_service(self._infra_reconcile_approval_state)
        profile = getattr(self, "_kanban_notifier_profile", None) or self._active_profile_name()
        profiles = {profile, *getattr(self, "_profile_adapters", {}).keys()}
        platforms = {
            getattr(p, "value", str(p)).lower() for p in self.adapters
        }
        for mapping in getattr(self, "_profile_adapters", {}).values():
            platforms.update(getattr(p, "value", str(p)).lower() for p in mapping)
        due = await _to_thread_process_service(
            self._infra_collect_approval_cards,
            profiles,
            self._owns_kanban_dispatcher_lock(),
            platforms,
        )
        sent = 0
        for item in due:
            sub, request = item["sub"], item["request"]
            destination = f"{sub.get('platform')}/{sub.get('chat_id')}"
            adapter = self._authorization_adapter(
                Platform((sub.get("platform") or "").lower()),
                sub.get("notifier_profile") or None,
            )
            metadata = dict(sub.get("delivery_metadata") or {})
            if sub.get("thread_id"):
                metadata.setdefault("thread_id", sub["thread_id"])
            metadata.update(
                infrastructure_approval_request=True,
                approval_request_id=request["request_id"],
            )
            ok, error = False, ""
            try:
                if adapter is None:
                    raise RuntimeError("no connected adapter owns this subscription's destination")
                result = await adapter.send(
                    sub["chat_id"],
                    render_infra_approval_card(request, board=item["board"], task=item["task"]),
                    metadata=metadata,
                )
                if getattr(result, "success", True) is False:
                    raise RuntimeError(getattr(result, "error", None) or "adapter send failed")
                ok, sent = True, sent + 1
            except Exception as exc:
                logger.exception("infra approval delivery failed")
                error = str(exc)
            await _to_thread_process_service(
                self._infra_record_delivery,
                item["board"], sub["task_id"], request["request_id"],
                ok, destination, error,
            )
        return sent

    def _owns_kanban_dispatcher_lock(self) -> bool:
        return getattr(self, "_kanban_dispatcher_lock_handle", None) is not None

    def _release_kanban_dispatcher_lock(self) -> None:
        """Clear notifier-visible ownership before releasing the OS lock."""
        handle = getattr(self, "_kanban_dispatcher_lock_handle", None)
        self._kanban_dispatcher_lock_handle = None
        _release_singleton_lock(handle)

    async def _sleep_between_ticks(self, interval: float) -> None:
        """Sleep *interval* (floored to 1s) in 1s slices so stop() never waits a full interval."""
        interval = max(interval, 1.0)
        slept = 0.0
        while slept < interval and self._running:
            await asyncio.sleep(min(1.0, interval - slept))
            slept += 1.0

    async def _kanban_notifier_watcher(self, interval: float = 5.0) -> None:
        """Poll ``kanban_notify_subs`` and deliver terminal events to users.

        Per subscription, claims ``task_events`` newer than the stored cursor
        (kinds in TERMINAL_KINDS), sends one message per event, then advances
        the cursor. The subscription is removed only when the task is
        ``archived``: ``done`` is reversible, so the cursor — not unsubscribing
        — is the dedup mechanism (unsub-on-terminal dropped users when the
        dispatcher respawned a crashed task). All SQLite work runs in a thread;
        one tick's failure never stops the next.
        """
        try:
            from hermes_cli.config import load_config as _load_config

            cfg = _load_config()
            kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        except Exception as exc:
            logger.warning("kanban notifier: cannot load config (%s); continuing enabled", exc)
            kanban_cfg = {}
        if not kanban_cfg.get("notify_in_gateway", True):
            logger.info("kanban notifier: disabled via config kanban.notify_in_gateway=false")
            return

        from gateway.config import Platform as _Platform
        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban notifier: kanban_db not importable; notifier disabled")
            return

        sub_fail_counts: dict[tuple, int] = getattr(self, "_kanban_sub_fail_counts", {})
        self._kanban_sub_fail_counts = sub_fail_counts
        notifier_profile = getattr(self, "_kanban_notifier_profile", None) or self._active_profile_name()
        self._kanban_notifier_profile = notifier_profile

        # Initial delay so the gateway can finish wiring adapters.
        await asyncio.sleep(5)

        # Stale done-sub GC: subs survive ``done``, so boards that never
        # archive would accumulate rows scanned every tick. One DELETE per
        # board, at startup (0 → first tick) and at most hourly.
        _gc_next_at = 0.0

        while self._running:
            try:
                _gc_due = time.monotonic() >= _gc_next_at
                _retention = 30
                if _gc_due:
                    _gc_next_at = time.monotonic() + _GC_INTERVAL_SECONDS
                    _retention = _gc_retention_days()

                deliveries = await asyncio.to_thread(
                    _notifier_collect, self, _kb,
                    notifier_profile=notifier_profile, gc_due=_gc_due, gc_retention_days=_retention,
                )
                for d in deliveries:
                    await _KanbanNotification(
                        self, d, platform_cls=_Platform, sub_fail_counts=sub_fail_counts,
                    ).deliver()
                try:
                    await self._kanban_approval_delivery_tick()
                except Exception as _infra_exc:
                    logger.exception("infra approval delivery tick failed: %s", _infra_exc)
                try:
                    await self._kanban_followthrough_tick()
                except Exception as _ft_exc:
                    logger.exception("kanban follow-through tick failed: %s", _ft_exc)
            except Exception as exc:
                logger.warning("kanban notifier tick failed: %s", exc)
            await self._sleep_between_ticks(interval)

    def _kanban_sub_op(self, board: Optional[str], op: str, sub: dict, **extra: Any) -> None:
        """Sync helper (runs in to_thread): call ``kanban_db_notify.<op>`` for one subscription on its board."""
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_db_connect as _kbc
        from hermes_cli import kanban_db_notify as _kbn
        # Cursor writes are machine flow: the sub's board slug must resolve
        # through the env pin on a dispatcher-pinned box (same as the notifier
        # tick), or advance/rewind land on a per-slug DB the notifier never
        # reads and cursors silently reset.
        with _kb.pin_first_board_resolution():
            conn = _kbc.connect(board=board)
            try:
                getattr(_kbn, op)(
                    conn, task_id=sub["task_id"], platform=sub["platform"], chat_id=sub["chat_id"],
                    thread_id=sub.get("thread_id") or "", **extra,
                )
            finally:
                conn.close()

    # ------------------------------------------------------------------
    # kanban.follow_through: chief-owned wake obligations.
    #
    # Same shape as the infra-approval leg above — durable state re-derived
    # from the board on every tick, independent of the passive-notify
    # cursor — but for a plainer problem: a governed task's terminal event
    # must wake the chief, that wake must retry with backoff if it fails,
    # and a wake that DID succeed must not be mistaken for the chief having
    # acted (only an explicit ``followthrough-ack`` closes the obligation).
    # Entirely opt-in: ``kanban.follow_through.enabled`` defaults False, and
    # ``_followthrough_collect_due`` is a no-op whenever it is.
    # ------------------------------------------------------------------

    def _followthrough_collect_due(self, policy: Any) -> list[dict]:
        """Sync helper: every due obligation across every board."""
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_followthrough as _ft

        due: list[dict] = []
        try:
            boards = _kb.list_boards(include_archived=False)
        except Exception:
            logger.exception("follow-through board enumeration failed")
            boards = [_kb.read_board_metadata(_kb.DEFAULT_BOARD)]
        seen_db_paths: set[str] = set()
        for board_meta in boards:
            slug = board_meta.get("slug") or _kb.DEFAULT_BOARD
            try:
                with _kb.pin_first_board_resolution():
                    resolved = str(_kb.kanban_db_path(slug).resolve())
            except Exception:
                logger.exception("follow-through board resolution failed")
                resolved = f"slug:{slug}"
            if resolved in seen_db_paths:
                continue
            seen_db_paths.add(resolved)
            try:
                with _kb.pin_first_board_resolution():
                    conn = kbc.connect(board=slug)
            except Exception as exc:
                logger.debug(
                    "kanban follow-through: cannot open board %s: %s", slug, exc, exc_info=True
                )
                continue
            try:
                for item in _ft.due_across_board(conn, policy):
                    item["board"] = slug
                    due.append(item)
            finally:
                conn.close()
        return due

    def _followthrough_claim(
        self, board: Optional[str], task_id: str, event_id: int, owner: str,
        expected_origin: Optional[dict] = None,
    ) -> bool:
        """Sync helper: atomically claim the wake-attempt lease."""
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_followthrough as _ft

        with _kb.pin_first_board_resolution():
            conn = kbc.connect(board=board)
        try:
            return _ft.claim_lease(conn, task_id, event_id, owner=owner, expected_origin=expected_origin)
        finally:
            conn.close()

    def _followthrough_release(
        self, board: Optional[str], task_id: str, event_id: int, owner: str
    ) -> None:
        """Sync helper: release the wake-attempt lease after one attempt.

        Owner-conditional (see ``kanban_followthrough.release_lease``): if
        this attempt ran long enough that another process already reclaimed
        an expired lease, this call must not delete THAT claim.
        """
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_followthrough as _ft

        with _kb.pin_first_board_resolution():
            conn = kbc.connect(board=board)
        try:
            _ft.release_lease(conn, task_id, event_id, owner=owner)
        finally:
            conn.close()

    def _followthrough_record_attempt(
        self,
        board: Optional[str],
        task_id: str,
        event_id: int,
        ok: bool,
        error: str,
        max_attempts: int,
        accepted_quiet_grace_seconds: int,
    ) -> None:
        """Sync helper: durably record one wake attempt's outcome.

        Recorded regardless of outcome — a successful attempt does NOT
        close the obligation (a wake accepted/queued is not proof the
        chief acted); only ``followthrough-ack`` does that.
        """
        from hermes_cli import kanban_db as _kb
        from hermes_cli import kanban_followthrough as _ft

        with _kb.pin_first_board_resolution():
            conn = kbc.connect(board=board)
        try:
            _ft.record_wake_attempt(
                conn, task_id, event_id, ok=ok, error=error,
                max_attempts=max_attempts,
                accepted_quiet_grace_seconds=accepted_quiet_grace_seconds,
            )
        finally:
            conn.close()

    def _followthrough_renew(self, board, task_id, event_id, owner):
        from hermes_cli import kanban_db as kb, kanban_followthrough as ft
        with kb.pin_first_board_resolution(), kbc.connect_closing(board=board) as conn:
            return ft.renew_lease(conn, task_id, event_id, owner=owner)

    async def _run_followthrough_wake(self, item, policy, adapter, owner):
        from gateway.config import Platform
        from gateway.session import SessionSource
        from gateway.wake import deliver_wake
        from hermes_cli.kanban_followthrough_transport import valid_api_origin
        from hermes_cli import kanban_followthrough as ft
        board, tid, eid = item["board"], item["task_id"], item["event_id"]
        origin = item["origin"]
        stop = asyncio.Event()

        async def renew():
            while not stop.is_set():
                try:
                    await asyncio.wait_for(stop.wait(), timeout=ft.LEASE_RENEW_SECONDS)
                except TimeoutError:
                    try:
                        kept = await _to_thread_process_service(
                            self._followthrough_renew, board, tid, eid, owner)
                        if not kept:
                            logger.error("follow-through lease lost for %s event %s", tid, eid)
                            return
                    except Exception:
                        logger.exception("follow-through lease renewal failed for %s", tid)

        heartbeat = asyncio.create_task(renew())
        cancelled = False
        ok, error = False, ""
        try:
            text = render_followthrough_wake(task_id=tid, kind=item["kind"],
                                            event_id=eid, attempt=item["attempts"] + 1)
            text += (f"\nBoard: {board}. Use --board {board} on Kanban commands. "
                     "Check followthrough-list first; if this event was already handled or "
                     "superseded, take no duplicate action and return exactly [SILENT]. "
                     "For unfinished work "
                     "record --next-action-owner and --next-check-at (Unix seconds).")
            quiet_prompt = (
                "This is an internal Kanban follow-through wake. Return exactly [SILENT] "
                "for duplicate/superseded events or routine internal bookkeeping. "
                "For a substantive blocker, decision request, or completion, return "
                "one concise final update as the sole public message; do not separately "
                "send/post to this destination."
            )
            if not getattr(adapter, "supports_async_delivery", True):
                text += "\n\n" + quiet_prompt
            if origin.get("platform") == "api_server":
                if not valid_api_origin(origin):
                    raise RuntimeError("API follow-through session ownership check failed")
                from gateway.run import _async_profile_runtime_scope
                source = SessionSource(platform=Platform.API_SERVER, chat_id=origin["chat_id"],
                                       profile=origin["notifier_profile"])
                async with _async_profile_runtime_scope(self._resolve_profile_home_for_source(source)):
                    await deliver_wake(adapter, text=text, session_id=origin["chat_id"],
                                       profile=origin["notifier_profile"], wake_kind="kanban")
            else:
                source = SessionSource(
                    platform=Platform(origin["platform"]), chat_id=origin["chat_id"],
                    chat_type=origin.get("chat_type") or "dm",
                    thread_id=origin.get("thread_id") or None,
                    user_id=origin.get("user_id"), user_id_alt=origin.get("user_id_alt"),
                    profile=origin["notifier_profile"], scope_id=_wake_scope_id(adapter, origin),
                )
                await deliver_wake(adapter, text=text, source=source, wake_kind="kanban")
            ok = True
        except asyncio.CancelledError:
            # Shutdown does not prove the turn stopped. Retain the lease until expiry.
            cancelled = True
            raise
        except Exception as exc:
            error = str(exc)[:300]
            logger.exception("follow-through delivery failed for %s: %s", tid, error)
        finally:
            stop.set()
            await heartbeat
            if not cancelled:
                try:
                    await _to_thread_process_service(self._followthrough_record_attempt,
                        board, tid, eid, ok, error, policy.max_wake_attempts,
                        getattr(policy, "accepted_wake_quiet_grace_seconds", 600))
                finally:
                    await _to_thread_process_service(self._followthrough_release,
                        board, tid, eid, owner)

    async def _kanban_followthrough_tick(self) -> int:
        """Start bounded concurrent wakes without blocking passive notifications.

        Transport is at-least-once. A lease avoids normal overlapping attempts;
        receipts and existing consumed-once operation approvals govern actual work.
        """
        from gateway.config import Platform
        from gateway.wake import adapter_supports_push
        from hermes_cli import kanban_followthrough as ft
        from uuid import uuid4
        policy = ft.load_policy()
        if not policy.enabled:
            return 0
        inflight = getattr(self, "_followthrough_inflight", None)
        if inflight is None:
            inflight = self._followthrough_inflight = {}
        for key, job in list(inflight.items()):
            if job.done():
                if not job.cancelled() and job.exception():
                    logger.error("follow-through background delivery failed: %s", job.exception())
                del inflight[key]
        due = await asyncio.to_thread(self._followthrough_collect_due, policy)
        started = 0
        for item in due:
            key = (item["board"], item["task_id"])
            if key in inflight or len(inflight) >= ft.MAX_INFLIGHT_WAKES:
                continue
            origin = item["origin"]
            profile = origin.get("notifier_profile")
            current = getattr(self, "_kanban_notifier_profile", None) or self._active_profile_name()
            if profile != current and profile not in getattr(self, "_profile_adapters", {}):
                continue  # Another profile must not consume this owner's retry budget.
            from gateway.kanban_watchers_notifier import _adapter_for_subscription
            adapter = _adapter_for_subscription(self, Platform(origin["platform"]), origin, profile)
            if adapter is None:
                continue
            if origin.get("platform") == "api_server":
                from hermes_cli.kanban_followthrough_transport import valid_api_origin
                if not valid_api_origin(origin):
                    continue
            elif not adapter_supports_push(adapter):
                continue
            owner = f"{current}:{os.getpid()}:{uuid4().hex}"
            if not await _to_thread_process_service(self._followthrough_claim,
                    item["board"], item["task_id"], item["event_id"], owner, origin):
                continue
            inflight[key] = asyncio.create_task(self._run_followthrough_wake(item, policy, adapter, owner))
            started += 1
        return started

    def _kanban_advance(self, sub: dict, cursor: int, board: Optional[str] = None) -> None:
        self._kanban_sub_op(board, "advance_notify_cursor", sub, new_cursor=cursor)

    def _kanban_unsub(self, sub: dict, board: Optional[str] = None) -> None:
        self._kanban_sub_op(board, "remove_notify_sub", sub)

    def _kanban_rewind(self, sub: dict, claimed_cursor: int, old_cursor: int, board: Optional[str] = None) -> None:
        """Undo a claimed notification cursor after send failure."""
        self._kanban_sub_op(board, "rewind_notify_cursor", sub, claimed_cursor=claimed_cursor, old_cursor=old_cursor)

    async def _deliver_kanban_artifacts(self, *, adapter, chat_id: str, metadata: dict, event_payload: Optional[dict], task) -> None:
        """Upload artifact files referenced by a completed kanban task.

        Sources, in priority order: ``event_payload['artifacts']``,
        ``event_payload['summary']``, then ``task.result`` (legacy). Paths are
        deduplicated, missing files are skipped (may be mentioned for
        reference only), and upload errors are logged, never raised.
        """
        raw_paths: list[str] = []
        prose_paths: list[str] = []
        if isinstance(event_payload, dict):
            raw = event_payload.get("artifacts")
            if isinstance(raw, (list, tuple)):
                raw_paths += [item for item in raw if isinstance(item, str)]
            summary = event_payload.get("summary")
            if isinstance(summary, str) and summary:
                prose_paths += adapter.extract_local_files(summary)[0]
        if task is not None and getattr(task, "result", None):
            prose_paths += adapter.extract_local_files(str(task.result))[0]
        # A staged copy and the scratch original it was copied from are the
        # same deliverable; on a review handoff the original still exists, so
        # prose mentions of it must not upload the file a second time.
        staged_names = {os.path.basename(p) for p in raw_paths}
        raw_paths += [p for p in prose_paths if os.path.basename(p) not in staged_names]
        candidates: list[str] = []
        for path in raw_paths:
            expanded = os.path.expanduser(path) if path else ""
            if expanded and expanded not in candidates and os.path.isfile(expanded):
                candidates.append(expanded)
        if not candidates:
            return

        from gateway.platforms.base import BasePlatformAdapter
        candidates = BasePlatformAdapter.filter_local_delivery_paths(candidates)
        if not candidates:
            return

        from urllib.parse import quote as _quote

        # Images ride one send_multiple_images call (batch uploads on Signal/Slack).
        image_paths = [p for p in candidates if Path(p).suffix.lower() in _IMAGE_EXTS]
        other_paths = [p for p in candidates if Path(p).suffix.lower() not in _IMAGE_EXTS]
        if image_paths:
            try:
                batch = [(f"file://{_quote(p)}", "") for p in image_paths]
                await adapter.send_multiple_images(chat_id=chat_id, images=batch, metadata=metadata)
            except Exception as exc:
                logger.warning("kanban notifier: image batch upload failed: %s", exc)
        for path in other_paths:
            try:
                if Path(path).suffix.lower() in _VIDEO_EXTS:
                    await adapter.send_video(chat_id=chat_id, video_path=path, metadata=metadata)
                else:
                    await adapter.send_document(chat_id=chat_id, file_path=path, metadata=metadata)
            except Exception as exc:
                logger.warning("kanban notifier: artifact upload (%s) failed: %s", path, exc)

    def _kanban_dispatcher_boot(self) -> Optional[tuple]:
        """Resolve config, kanban_db and the singleton lock; None when the dispatcher must not run.

        Config is read once at boot (restart to apply), except the auto-decompose
        toggle and the concurrency caps, which are re-read every tick. The env var is an escape hatch to
        disable without editing YAML.
        """
        try:
            from hermes_cli.config import load_config as _load_config
        except Exception:
            logger.warning("kanban dispatcher: config loader unavailable; disabled")
            return None
        env_override = os.environ.get("HERMES_KANBAN_DISPATCH_IN_GATEWAY", "").strip().lower()
        if env_override in {"0", "false", "no", "off"}:
            logger.info("kanban dispatcher: disabled via HERMES_KANBAN_DISPATCH_IN_GATEWAY env")
            return None
        try:
            cfg = _load_config()
        except Exception as exc:
            logger.warning("kanban dispatcher: cannot load config (%s); disabled", exc)
            return None
        kanban_cfg = cfg.get("kanban", {}) if isinstance(cfg, dict) else {}
        if not kanban_cfg.get("dispatch_in_gateway", True):
            logger.info("kanban dispatcher: disabled via config kanban.dispatch_in_gateway=false")
            return None
        try:
            from hermes_cli import kanban_db as _kb
        except Exception:
            logger.warning("kanban dispatcher: kanban_db not importable; dispatcher disabled")
            return None

        # Single-dispatcher backstop (see _acquire_singleton_lock). The lock
        # lives at the machine-global kanban root, so it serialises ALL gateways.
        self._kanban_dispatcher_lock_handle = None
        _lock_path = _kb.kanban_home() / "kanban" / ".dispatcher.lock"
        _lock_handle, _lock_state = _acquire_singleton_lock(_lock_path)
        if _lock_state == "contended":
            logger.info("kanban dispatcher: another gateway already holds the dispatcher "
                        "lock (%s); this gateway will NOT dispatch.", _lock_path)
            return None
        if _lock_state == "held":
            self._kanban_dispatcher_lock_handle = _lock_handle  # hold for process lifetime
            logger.info("kanban dispatcher: holding singleton dispatcher lock (%s)", _lock_path)
        else:
            logger.warning("kanban dispatcher: advisory lock unavailable at %s; proceeding "
                           "on config control alone.", _lock_path)
        return _load_config, _kb, kanban_cfg

    async def _kanban_dispatcher_watcher(self) -> None:
        """Embedded kanban dispatcher — one tick every `dispatch_interval_seconds`.

        Gated by `kanban.dispatch_in_gateway` (default True); when false the
        loop exits and an external `hermes kanban daemon` is expected. Each
        tick runs :func:`kanban_db_dispatch.dispatch_once` in a thread; one tick's
        failure never stops the next. Shutdown: ``self._running`` is checked
        between ticks and the in-flight ``to_thread`` returns on its own.
        """
        boot = self._kanban_dispatcher_boot()
        if boot is None:
            return
        _load_config, _kb, kanban_cfg = boot
        settings = _resolve_dispatcher_settings(kanban_cfg, _kb)
        interval = settings.interval

        # Initial delay so adapters are wired before workers spawn (matches the notifier).
        await asyncio.sleep(5)

        # Health telemetry (mirrors `_cmd_daemon`): warn when the ready queue
        # is non-empty but spawns are 0 for N consecutive ticks — usually a
        # broken PATH, missing venv, or credential loss.
        bad_ticks = 0
        last_warn_at = 0
        results: Optional[list] = None
        dispatcher = _KanbanDispatcher(_kb, settings)

        logger.info("kanban dispatcher: embedded in gateway (interval=%.1fs)", interval)
        while self._running:
            try:
                # Reap zombies before per-board work so a board DB failure
                # cannot block cleanup of unrelated workers.
                from hermes_cli import kanban_db_dispatch as _kbd
                pids = await _to_thread_process_service(_kbd.reap_worker_zombies)
                if pids:
                    logger.info("kanban dispatcher: reaped %d zombie worker(s), pids=%s", len(pids), pids)
            except Exception:
                logger.exception("kanban dispatcher: zombie reaper failed")

            try:
                # Emergency stop (`hermes pause`): no auto-decompose or
                # dispatch while paused; running workers finish naturally.
                if not _kanban_dispatch_allowed():
                    bad_ticks = 0
                else:
                    # Re-read the auto-decompose toggle live so disabling it
                    # takes effect on the next tick, not on restart.
                    _ad_enabled, _ad_per_tick = _resolve_auto_decompose_settings(_load_config)
                    # Same agreement for the concurrency caps — an edit to
                    # kanban.max_in_progress must apply without a restart, which
                    # is what strands in-flight workers.
                    await _to_thread_process_service(dispatcher.refresh_caps, _load_config)
                    # See #49638.
                    if _ad_enabled:
                        await _to_thread_process_service(dispatcher.auto_decompose_tick, _ad_per_tick)
                    results = await _to_thread_process_service(dispatcher.tick_once)
                    any_spawned = _log_spawn_results(results)
                    ready_pending = await _to_thread_process_service(dispatcher.ready_nonempty)
                    bad_ticks = bad_ticks + 1 if ready_pending and not any_spawned else 0
                now = int(time.time())
                if bad_ticks >= _HEALTH_WINDOW and now - last_warn_at >= 300:
                    held = _kbd.describe_suppression(res for _slug, res in (results or []))
                    logger.warning(
                        "kanban dispatcher stuck: ready queue non-empty for "
                        "%d consecutive ticks but 0 workers spawned.%s Check "
                        "profile health (venv, PATH, credentials) and "
                        "`hermes kanban list --status ready`.",
                        bad_ticks, f" Last tick held back: {held}." if held else "",
                    )
                    last_warn_at = now
            except asyncio.CancelledError:
                logger.debug("kanban dispatcher: cancelled")
                self._release_kanban_dispatcher_lock()
                raise
            except Exception:
                logger.exception("kanban dispatcher: unexpected watcher error")

            await self._sleep_between_ticks(interval)

        self._release_kanban_dispatcher_lock()
