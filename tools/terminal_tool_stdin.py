"""Internal protected-input transport, never part of the terminal model schema."""
import json
import shlex
from pathlib import Path


def resolve_protected_stdin(provider, state, *, env, env_type, background, pty, promoted):
    """Resolve only after security and exact authorization, before attempt consumption."""
    from terminal_backends.local import LocalEnvironment
    from tools import kanban_tools as kt
    from hermes_cli import infrastructure_reliability as ir
    from hermes_cli import kanban_db_connect
    from hermes_cli import kanban_db as kb

    if (state.get("kind") != "mutation" or env_type != "local"
            or not isinstance(env, LocalEnvironment) or env._stdin_mode != "pipe"
            or background or pty or promoted is not None):
        raise ValueError("Protected input requires an enrolled local pipe foreground mutation")
    tid, run = state["task_id"], state["run_id"]
    with kanban_db_connect.connect_closing() as conn:
        task = kb.get_task(conn, tid)
        plan = ir.latest_plan(conn, tid)
        if (not kt._is_dispatcher_owned_worker() or kt._worker_run_id(tid) != run
                or run is None or ir.current_run_id(conn, tid) != run
                or task is None or task.status != "running" or plan is None
                or plan["plan_digest"] != (state.get("plan") or {}).get("plan_digest")):
            raise ValueError("Protected input requires the current dispatcher-owned run")
        if ir.find_live_approval(conn, tid, state["command"]) is None:
            raise ValueError("Protected input requires exact authorization")
    # The backend's sudo-password rewrite shares stdin; never combine the channels.
    if any(Path(arg).name == "sudo" for arg in shlex.split(state["command"])):
        raise ValueError("Protected input cannot share sudo password stdin")
    data = provider(state)
    if not isinstance(data, str) or not data or len(data.encode("utf-8")) > 1_048_576:
        raise ValueError("Protected input must be non-empty UTF-8 within the input bound")
    return data


def run_protected_foreground(command, env, plan, *, stdin_data, cwd, approval_note):
    """One launch, no retry/yield, and no raw receiver output or exception egress."""
    try:
        result = env.execute(command, timeout=plan.effective_timeout, cwd=cwd,
                             stdin_data=stdin_data, protected_output=True,
                             rewrite_compound_background=False, bounded_capture=True)
    except Exception:  # health: allow BLE001 -- protected receiver errors may expose stdin; return only an unknown-outcome marker
        return json.dumps({"output": "", "exit_code": -1,
                           "error": "Protected command execution failed; reconcile by primary readback",
                           "outcome_unknown": True})
    # Discarded output is not an unknown outcome: the exit code is the outcome signal.
    unknown = bool(result.get("stdin_error")
                   or result.get("returncode") in (None, 124, 130))
    return json.dumps({"output": "", "exit_code": result.get("returncode", -1),
                       "error": "Protected command output withheld; reconcile by primary readback" if unknown else None,
                       "outcome_unknown": unknown, "approval": approval_note})
