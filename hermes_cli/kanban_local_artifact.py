"""Audited orchestrator acceptance of reviewed local artifacts, never deployment claims."""
from __future__ import annotations

import hashlib
import json
import os
import re
import stat
from pathlib import Path

EVENT = "local_artifact_accepted"
MAX_BYTES = 64 * 1024 * 1024
_LOCAL_ONLY_BLOCK_PHASES = frozenset({"completion", "request_review"})


def _fingerprint(row):
    fields = {k: row[k] for k in ("id", "title", "body", "completion_contract")}
    return hashlib.sha256(json.dumps(fields, sort_keys=True).encode()).hexdigest()


def _check(conn, task_id, receipt):
    from hermes_cli import infrastructure_reliability as ir

    task = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
    if task is None or _fingerprint(task) != receipt["task_fingerprint"]:
        raise ValueError("local artifact task scope changed")
    if task["worker_pid"] or task["current_run_id"]:
        raise ValueError("local artifact task still has an active worker")
    # Publication's local-only default is NOT evidence of no infrastructure effect.
    # Require an explicit orchestrator decision, and reject all action history.
    for event in ir._event_rows(conn, task_id, ir._ALL_EVENT_KINDS):
        kind = event["kind"]
        if kind not in {ir.EVENT_ENROLLED, ir.EVENT_BLOCKED}:
            raise ValueError("task has infrastructure action history; use live verification")
        if (
            kind == ir.EVENT_BLOCKED
            and event["payload"].get("phase") not in _LOCAL_ONLY_BLOCK_PHASES
        ):
            raise ValueError("task has infrastructure admission/review history")
    attachment = conn.execute(
        "SELECT * FROM task_attachments WHERE id=? AND task_id=?",
        (receipt["attachment_id"], task_id),
    ).fetchone()
    review = conn.execute(
        "SELECT * FROM task_comments WHERE id=? AND task_id=?",
        (receipt["review_comment_id"], task_id),
    ).fetchone()
    if attachment is None or review is None:
        raise ValueError("artifact and review must belong to this task")
    digest = receipt["sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("invalid artifact SHA-256")
    body = review["body"] or ""
    if digest not in body or not re.search(r"\bapproved\b", body, re.IGNORECASE):
        raise ValueError("review must explicitly approve this artifact hash")
    if re.search(r"\b(?:not approved|unapproved|rejected)\b", body, re.IGNORECASE):
        raise ValueError("review does not approve the artifact")
    if review["author"] != receipt["reviewer"]:
        raise ValueError("reviewer identity changed")
    # Validate bytes without unpacking or executing the candidate.
    path = Path(attachment["stored_path"])
    with path.open("rb") as handle:
        info = os.fstat(handle.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_BYTES:
            raise ValueError("artifact is not a bounded regular file")
        data = handle.read(MAX_BYTES + 1)
    if len(data) != attachment["size"] or hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("attached artifact bytes differ from the reviewed hash")
    return str(path)


def validate_local_acceptance(conn, task_id):
    row = conn.execute(
        "SELECT payload FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
        (task_id, EVENT),
    ).fetchone()
    if row is None:
        return None
    try:
        _check(conn, task_id, json.loads(row["payload"]))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return False, str(exc)
    return True, ""


def accept_local_artifact(conn, task_id, *, attachment_id, sha256,
                          review_comment_id, reason, actor):
    from agent.delegation_context import is_delegated_child_process_context
    from hermes_cli import kanban_db as kb

    if os.environ.get("HERMES_KANBAN_TASK") or is_delegated_child_process_context():
        raise PermissionError("local artifact acceptance is orchestrator-only")
    if not reason.strip() or not actor.strip():
        raise ValueError("explicit local-only scope decision and actor required")
    with kb.write_txn(conn):
        task = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        if task is None or task["status"] not in {"blocked", "review", "ready", "done"}:
            raise ValueError("accept only an inactive blocked/review/ready/done artifact task")
        if task["completion_contract"] not in (None, "local-only"):
            raise ValueError("publication task must satisfy its publication contract")
        review = conn.execute(
            "SELECT author FROM task_comments WHERE id=? AND task_id=?",
            (review_comment_id, task_id),
        ).fetchone()
        if review is None:
            raise ValueError("missing same-task review")
        receipt = dict(
            task_fingerprint=_fingerprint(task), attachment_id=attachment_id,
            sha256=sha256, review_comment_id=review_comment_id,
            reviewer=review["author"], actor=actor, reason=reason,
            scope="reviewed-local-artifact", production_verified=False,
        )
        if task["status"] == "done":
            prior = conn.execute(
                "SELECT payload FROM task_events WHERE task_id=? AND kind=? ORDER BY id DESC LIMIT 1",
                (task_id, EVENT),
            ).fetchone()
            if prior is not None:
                original = json.loads(prior["payload"])
                # Never refresh an old fingerprint or approval to hide changed scope/bytes.
                _check(conn, task_id, original)
                if any(original[key] != receipt[key] for key in (
                    "task_fingerprint", "attachment_id", "sha256", "review_comment_id", "reviewer",
                )):
                    raise ValueError("completed task already accepted a different artifact or review")
                return original
        path = _check(conn, task_id, receipt)
        kb._append_event(conn, task_id, EVENT, receipt)
        if task["status"] == "done":
            # Review completion owns its result/run/history. Acceptance adds only an audit.
            return receipt
    # The explicit orchestrator acceptance settles local deliverable adequacy;
    # do not ask a text-only goal judge to rediscover facts verified above.
    summary = (
        f"Reviewed local artifact accepted by {actor}: {path}; SHA-256 {sha256}; "
        f"review comment {review_comment_id}. {reason} "
        "This completes only the local deliverable. Installation and production "
        "verification remain separate obligations of the authorized parent."
    )
    if not kb.complete_task(conn, task_id, result=summary, summary=summary,
                            metadata={"local_artifact_acceptance": receipt}):
        raise ValueError("local acceptance recorded but lifecycle completion was refused")
    return receipt


def command(args):
    from hermes_cli import kanban_db_connect as kbc
    from hermes_cli.kanban import _profile_author

    with kbc.connect_closing() as conn:
        receipt = accept_local_artifact(
            conn, args.task_id, attachment_id=args.attachment_id, sha256=args.sha256,
            review_comment_id=args.review_comment_id, reason=args.reason,
            actor=_profile_author(),
        )
    print(json.dumps(receipt, sort_keys=True))
    return 0
