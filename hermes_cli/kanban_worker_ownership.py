"""Claim admission follows worker lifetime, not only the card's lane."""
from pathlib import Path

import psutil


def worker_conflict(conn, task_id):
    """Called inside the claim transaction, before closing a dangling run."""
    from hermes_cli import kanban_db as kb

    target = conn.execute("SELECT workspace_path FROM tasks WHERE id=?", (task_id,)).fetchone()
    workspace = Path(target["workspace_path"]).resolve() if target and target["workspace_path"] else None
    rows = conn.execute(
        "SELECT t.id, t.workspace_path, t.status, t.claim_lock AS task_lock, "
        "COALESCE(r.worker_pid, (SELECT json_extract(payload, '$.pid') FROM task_events "
        "WHERE run_id=r.id AND kind='spawned' ORDER BY id DESC LIMIT 1)) AS worker_pid, "
        "COALESCE(r.claim_lock, (SELECT json_extract(payload, '$.lock') FROM task_events "
        "WHERE run_id=r.id AND kind='claimed' ORDER BY id DESC LIMIT 1)) AS claim_lock, "
        "r.started_at, r.ended_at "
        "FROM tasks t LEFT JOIN task_runs r ON r.id = "
        "(SELECT MAX(id) FROM task_runs WHERE task_id=t.id) "
        "WHERE t.id=? OR t.workspace_path IS NOT NULL", (task_id,)
    ).fetchall()
    for row in rows:
        same_task = row["id"] == task_id
        same_workspace = workspace is not None and row["workspace_path"] and (
            Path(row["workspace_path"]).resolve() == workspace
        )
        if not (same_task or same_workspace):
            continue
        # A claimed successor reserves its workspace even before Popen returns.
        if not same_task and row["status"] == "running" and row["task_lock"]:
            return "workspace_claimed"
        pid = row["worker_pid"]
        if not pid or not (row["claim_lock"] or "").startswith(kb._host_prefix()):
            continue
        if not kb._pid_alive(pid):
            continue
        try:
            process = psutil.Process(pid)
            if process.status() == psutil.STATUS_ZOMBIE:
                continue
            # A recycled PID born after this run finished is not its worker.
            if row["ended_at"] is not None and process.create_time() >= row["ended_at"] + 1:
                continue
        except psutil.NoSuchProcess:
            continue
        except psutil.AccessDenied:
            # Cannot establish exit; leave ownership with the existing worker.
            pass
        return "task_worker_alive" if same_task else "workspace_worker_alive"
    return None
