"""Bounded prerequisite evidence for follow-through suppression.

A blocked outcome can progress through its prerequisites without changing its
own status. Compare that execution graph, not transport acknowledgements.
"""
from __future__ import annotations

import hashlib
import json

MAX_MATERIAL_TASKS = 256


def material_state_signature(conn, task_id: str) -> str:
    """Hash outcome/prerequisite evidence; empty means too large to suppress."""
    ids = [row[0] for row in conn.execute(
        "WITH RECURSIVE needed(id) AS ("
        " SELECT ? UNION SELECT l.parent_id FROM task_links l"
        " JOIN needed n ON l.child_id = n.id LIMIT ?"
        ") SELECT id FROM needed ORDER BY id",
        (task_id, MAX_MATERIAL_TASKS + 1),
    )]
    if len(ids) > MAX_MATERIAL_TASKS:
        # Do not label a partially inspected graph unchanged/healthy.
        return ""
    state = []
    for tid in ids:
        task = conn.execute(
            "SELECT id, status, assignee, body, current_run_id, result, "
            "consecutive_failures, last_failure_error, block_kind, "
            "current_step_key FROM tasks WHERE id = ?", (tid,),
        ).fetchone()
        if task is None:
            state.append({"id": tid, "missing": True})
            continue
        item = dict(task)
        for field in ("body", "result", "last_failure_error"):
            item[field] = hashlib.sha256(str(item[field] or "").encode()).hexdigest()
        item["parents"] = [row[0] for row in conn.execute(
            "SELECT parent_id FROM task_links WHERE child_id = ? ORDER BY parent_id",
            (tid,),
        )]
        # current_run_id is cleared on completion/block. The last run still
        # carries material evidence that the coordinator must inspect.
        run = conn.execute(
            "SELECT id, status, outcome, error, summary FROM task_runs "
            "WHERE task_id = ? ORDER BY id DESC LIMIT 1", (tid,),
        ).fetchone()
        if run is not None:
            item["last_run"] = dict(run)
            for field in ("error", "summary"):
                item["last_run"][field] = hashlib.sha256(
                    str(item["last_run"][field] or "").encode()
                ).hexdigest()
        item["evidence"] = tuple(conn.execute(
            "SELECT "
            "(SELECT COALESCE(MAX(id),0) FROM task_comments WHERE task_id = ?),"
            "(SELECT COALESCE(MAX(id),0) FROM task_attachments WHERE task_id = ?),"
            "(SELECT COALESCE(MAX(id),0) FROM task_events WHERE task_id = ? "
            "AND kind != 'heartbeat' AND kind NOT LIKE 'followthrough_%' "
            "AND kind NOT LIKE 'notify_%')", (tid, tid, tid),
        ).fetchone())
        state.append(item)
    raw = json.dumps(state, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()
