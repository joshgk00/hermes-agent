"""Retained topic implementations; facade seams stay late-bound."""
from __future__ import annotations
from typing import Any, Iterable, Optional
import sqlite3

def request_review(
    conn: sqlite3.Connection, task_id: str, *, summary: Optional[str] = None,
    metadata: Optional[dict] = None, reviewer: Optional[str] = None,
    expected_run_id: Optional[int] = None, force: bool = False, with_reason: bool = False,
):
    """``running``/``ready`` -> ``review``; never touches block recurrence accounting.

    Implementer and reviewer are recorded on the event so requested changes
    route back to the right profile; ``reviewer`` reassigns the task, and on
    re-review defaults to the latest ``changes_requested`` provenance. A live
    claim is only cleared with proof of ownership (``expected_run_id``) or
    ``force=True``. Returns ``bool``, or ``(ok, reason)`` with ``with_reason``.

    ``metadata["artifacts"]`` names the handoff's deliverable
    files; a review handoff is the last implementer transition, and the
    *reviewer's* completion is what cleans the managed scratch workspace up, so
    the files are staged into the task's durable attachments dir here and the
    staged paths ride the ``review_requested`` payload for the notifier to
    upload. A declared artifact that cannot be preserved raises
    :class:`ArtifactPreservationError`, rolling the whole transition back: the
    task stays ``running`` and retryable, with no attachments and no event.
    """
    import hermes_cli.kanban_db as _retained_facade

    def _ret(ok: bool, reason: _retained_facade.Optional[str] = None):
        return (ok, reason) if with_reason else ok

    from hermes_cli.infrastructure_reliability import (
        record_blocked,
        validate_handoff as _validate_infra_handoff,
    )

    evidence_ok, evidence_reason = _validate_infra_handoff(conn, task_id)
    if not evidence_ok:
        record_blocked(conn, task_id, "request_review", evidence_reason)
        return _ret(False, evidence_reason)

    summary = _retained_facade.redact_review_value(summary)
    metadata = _retained_facade.redact_review_value(metadata)
    # Declared (metadata["artifacts"]) and prose-referenced files
    # must be durable BEFORE anything can clean the scratch workspace up: for a
    # review-bound card the reviewer's completion is the cleanup trigger.
    metadata = _retained_facade._merge_completion_prose_artifacts(conn, task_id, metadata, summary=summary, result=None)
    now = int(_retained_facade.time.time())
    # Staged copies live outside the txn: a rollback after staging must not
    # leave orphans that make the retry stage ``name_1.ext`` beside them.
    staged_copies: list[_retained_facade.Path] = []
    try:
        with _retained_facade.write_txn(conn):
            if not _retained_facade._parents_satisfied(conn, task_id):
                return _ret(False, "parent dependencies are not satisfied")
            evidence_ok, evidence_reason = _validate_infra_handoff(conn, task_id)
            if not evidence_ok:
                return _ret(False, evidence_reason)
            trow = conn.execute(
                "SELECT assignee, status, claim_lock, current_run_id, worker_pid, "
                "worker_started_at FROM tasks WHERE id = ?", (task_id,),
            ).fetchone()
            if trow is None:
                return _ret(False, "task not found")
            # Refuse to clear a live worker's claim without proof of ownership
            # (expected_run_id) or an explicit human override (force=True);
            # the same fence as complete_task (_claim_is_live).
            if expected_run_id is None and not force and _retained_facade._claim_is_live(trow):
                return _ret(
                    False, "task is running under a live claim; pass expected_run_id "
                    "(worker ownership) or force=True (explicit operator "
                    "override) instead of clearing the live run's claim",
                )
            reviewer, implementer, review_route, route_error = _review_participants(
                conn, task_id, trow, reviewer)
            if route_error:
                return _ret(False, route_error)
            assignee_sql = ", assignee = ?" if reviewer is not None else ""
            run_guard = "" if expected_run_id is None else " AND current_run_id = ?"
            params: tuple[_retained_facade.Any, ...] = (
                *(() if reviewer is None else (reviewer,)),
                task_id,
                *(() if expected_run_id is None else (int(expected_run_id),)),
            )
            cur = conn.execute(
                """
                UPDATE tasks
                   SET status        = 'review',
                       claim_lock    = NULL,
                       claim_expires = NULL,
                       worker_pid    = NULL
                """ + assignee_sql + """
                 WHERE id = ?
                   AND status IN ('running', 'ready')
                """ + run_guard,
                params,
            )
            if cur.rowcount != 1:
                return _ret(
                    False, "task is not in running/ready (or expected_run_id did not match the current run)",
                )
            if isinstance(metadata, dict):
                staged_copies = _retained_facade._stage_completion_artifacts(
                    conn, task_id, metadata, now, uploaded_by="kanban_request_review",
                )
            run_id = _retained_facade._end_or_synthesize_run(
                conn, task_id, outcome="review_requested", status="review",
                summary=summary, metadata=metadata, synthesize=bool(summary or metadata),
                profile=implementer,
            )
            payload: dict = {
                "summary": _retained_facade._first_line(summary, 400) or None,
                "implementer": implementer,
                "reviewer": reviewer,
                "review_route": review_route,
                "same_profile_fallback": review_route == "same_profile_fallback",
            }
            staged = _retained_facade._cleaned_artifact_paths(metadata)
            if staged:
                payload["artifacts"] = staged
            _retained_facade._append_event(conn, task_id, "review_requested", payload, run_id=run_id)
    except Exception:
        if staged_copies:
            _retained_facade._discard_staged_copies(staged_copies, staged_copies[0].parent)
        raise
    return _ret(True)


def request_changes(
    conn: sqlite3.Connection, task_id: str, *, reason: str, expected_run_id: Optional[int] = None,
) -> tuple[bool, Optional[str]]:
    """Close an active reviewer run (claimed from ``review``) and hand the task
    back to the implementer from the latest ``review_requested`` event, parent
    gating reapplied. Returns ``(ok, implementer | reason)``."""
    import hermes_cli.kanban_db as _retained_facade
    reason = str(_retained_facade.redact_review_value(reason or "")).strip()
    if not reason:
        return False, "reason is required"

    with _retained_facade.write_txn(conn):
        task_row = conn.execute(
            "SELECT status, assignee, current_run_id FROM tasks WHERE id = ?", (task_id,),
        ).fetchone()
        if task_row is None:
            return False, "task not found"
        current_run_id = task_row["current_run_id"]
        if task_row["status"] != "running" or current_run_id is None:
            return False, "task is not in an active review run"
        if expected_run_id is not None and int(current_run_id) != int(expected_run_id):
            return False, "run_id mismatch"

        claimed_event = _retained_facade._latest_event(conn, task_id, "claimed", current_run_id)
        claimed_payload = _retained_facade._json_dict(_retained_facade._row_get(claimed_event, "payload"))
        if claimed_payload.get("source_status") != "review":
            return False, "active run was not claimed from review"

        requested_event = _retained_facade._latest_event(conn, task_id, "review_requested")
        if requested_event is None:
            return False, "no prior review_requested event"
        implementer = _retained_facade._nonblank_str(_retained_facade._json_dict(requested_event["payload"]).get("implementer"))
        if implementer is None:
            return False, "review handoff has no valid implementer provenance"
        reviewer = _retained_facade._canonical_assignee(_retained_facade._nonblank_str(task_row["assignee"]))

        new_status = _retained_facade._landing_status_after_parents(conn, task_id)
        # consecutive_failures deliberately PRESERVED: a review transition is
        # not evidence the pathology cleared; only complete_task resets it.
        cur = conn.execute(
            """
            UPDATE tasks
               SET status = ?,
                   assignee = COALESCE(?, assignee),
                   claim_lock = NULL,
                   claim_expires = NULL,
                   worker_pid = NULL, worker_started_at = NULL
             WHERE id = ? AND status = 'running' AND current_run_id = ?
            """,
            (new_status, implementer, task_id, int(current_run_id)),
        )
        if cur.rowcount != 1:
            return False, "task changed during review handoff"
        run_id = _retained_facade._end_run(
            conn, task_id, outcome="changes_requested", status=new_status, summary=reason,
        )
        _retained_facade._append_event(
            conn,
            task_id,
            "changes_requested",
            {
                "reason": reason,
                "implementer": implementer,
                "reviewer": reviewer,
                "status": new_status,
            },
            run_id=run_id,
        )
    return True, implementer


def _review_participants(conn, task_id, trow, reviewer):
    import hermes_cli.kanban_db as _retained_facade
    from hermes_cli.profiles import _iter_named_profile_dirs, profile_exists

    def _ret(ok, reason):
        return None, None, None, reason

    has_named_profiles = bool(_iter_named_profile_dirs())
    profile_ok = profile_exists if has_named_profiles else (lambda name: bool(name))

    explicit_reviewer = reviewer is not None
    review_route = "explicit"
    if reviewer is None:
        reviewer = _retained_facade._prior_reviewer(conn, task_id)
        if isinstance(reviewer, str) and reviewer.strip():
            review_route = "prior_reviewer"
        elif reviewer is False:
            reviewer = None
    try:
        reviewer = _retained_facade._canonical_assignee(reviewer)
    except (TypeError, ValueError) as exc:
        return _ret(False, f"invalid reviewer profile: {exc}")
    # The actor is the run that did the work. ``assignee`` is the actor
    # only while a worker holds the card; on a never-claimed card it is
    # whoever the operator assigned -- possibly the reviewer itself,
    # which is what ``kanban create --assignee <reviewer>`` followed by
    # ``request-review`` produces. Recording the reviewer as its own
    # implementer is worse than recording nothing: request_changes()
    # routes on this field, and it already refuses a handoff that
    # carries no implementer provenance.
    implementer = None
    if trow["current_run_id"] is not None:
        arow = conn.execute(
            "SELECT profile FROM task_runs WHERE id = ?",
            (trow["current_run_id"],),
        ).fetchone()
        implementer = arow["profile"] if arow else None
    if implementer is None and trow["assignee"] != reviewer:
        implementer = trow["assignee"]
    if explicit_reviewer and (not reviewer or not profile_ok(reviewer)):
        return _ret(False, f"reviewer profile '{reviewer}' does not exist")
    if not explicit_reviewer and (not reviewer or not profile_ok(reviewer)):
        try:
            reviewer = _retained_facade._canonical_assignee(implementer)
        except (TypeError, ValueError) as exc:
            return _ret(False, f"current implementer is not a valid profile: {exc}")
        if reviewer is None and not has_named_profiles and implementer is None:
            return None, None, "same_profile_fallback", None
        if not profile_ok(reviewer):
            return _ret(False, f"current implementer profile '{reviewer}' does not exist")
        review_route = "same_profile_fallback"
    return reviewer, implementer, review_route, None
