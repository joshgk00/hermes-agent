"""Task-scoped workflow controls over Hermes' existing audited primitives."""
import json
import os

from tools import kanban_tools as kt
from hermes_cli import infrastructure_reliability as ir
from tools.registry import tool_error

SCHEMA = {
    "name": "kanban_workflow",
    "description": (
        "Prepare a task's configured infrastructure route, inspect reliability status, "
        "or execute a mapped command with automatic receipts and existing approvals. "
        "For a local artifact review, submit its verdict for Chief acceptance; do not "
        "invent a live observation. Chief alone can accept the reviewed artifact. "
        "For opted-in maintenance, Chief may authorize one prepared command within "
        "an existing user request, citing its source, scope and recovery evidence. "
        "Revoke authorization to require a human decision for expanded scope."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": [
                "status", "prepare", "execute", "submit_local_review", "accept_local_artifact",
                "authorize", "revoke_authorization"]},
            "task_id": {"type": "string"},
            "board": {"type": "string"},
            "route": {"type": "string"},
            "target": {"type": "string"},
            "candidate": {"type": "string"},
            "intent": {"type": "string"},
            "target_context": {"type": "string"},
            "mode": {"type": "string", "enum": ["observe", "mutate"]},
            "operation": {"type": "string"},
            "command": {"type": "string", "description": (
                "Required for execute: the explicit full mapped terminal command. "
                "prepare and expected_plan_digest do not supply or execute a command.")},
            "stdin_ref": {"type": "string", "description": (
                "Declared protected input reference for this route, profile and exact command. "
                "Never supply raw input or credentials. Local foreground mutations only.")},
            "source_reference": {"type": "string"},
            "request_quote": {"type": "string"},
            "rationale": {"type": "string"},
            "recovery_evidence": {"type": "string"},
            "expected_plan_digest": {"type": "string"},
            "attachment_id": {"type": "integer"},
            "sha256": {"type": "string"},
            "review_comment_id": {"type": "integer"},
            "reason": {"type": "string"},
            "verdict": {"type": "string", "enum": ["APPROVED", "REJECTED"]},
        },
        "required": ["action"],
        "additionalProperties": False,
    },
}


def _status(conn, tid, args, kw):
    return ir.status_snapshot(conn, tid)


def _prepare(conn, tid, args, kw):
    fields = {key: args.get(key, "") for key in (
        "route", "target", "candidate", "intent", "target_context", "operation")}
    return ir.prepare_action(conn, tid, **fields, mode=args.get("mode", "observe"),
                             expected_run_id=kt._worker_run_id(tid))


def _resolve_stdin(ref, state):
    from hermes_constants import get_hermes_home, hermes_home_key
    from agent.secret_scope import current_secret_scope, build_profile_secret_scope
    plan = state["plan"]
    route = ir._raw_config()["routes"][state["route"]]
    declaration = route.get("protected_stdin", {}).get(ref)
    if (not isinstance(declaration, dict)
            or set(declaration) not in ({"profile_home", "operation", "command", "secret"},
                                       {"profile_home", "operation", "command", "json_fields"})
            or hermes_home_key(declaration["profile_home"]) != hermes_home_key(get_hermes_home())
            or declaration["operation"] != plan.get("operation")
            or declaration["command"] != state["command"]):
        raise ValueError("Protected reference does not match the route, profile and command")
    # No ambient environ fallback. Detached workers use their already-loaded external
    # secret snapshot; multiplex calls use the bound owning profile scope.
    scope = current_secret_scope()
    if scope is None:
        scope = build_profile_secret_scope(get_hermes_home())
    if "secret" in declaration:
        return scope.get(declaration["secret"])
    fields = declaration["json_fields"]
    if not isinstance(fields, dict) or not fields:
        raise ValueError("Protected JSON fields must name existing profile secrets")
    document = {}
    for field, name in fields.items():
        value = scope.get(name) if isinstance(name, str) else None
        if not isinstance(field, str) or not field or not isinstance(value, str) or not value:
            raise ValueError("Protected JSON field is unavailable")
        document[field] = value
    return json.dumps(document, ensure_ascii=False)


def _execute(conn, tid, args, kw):
    # No temporary env identity or caller-provided result can manufacture evidence.
    if os.environ.get("HERMES_KANBAN_TASK") != tid:
        raise ValueError("Execute from this task's dispatcher-owned worker context")
    command = args.get("command", "")
    if not isinstance(command, str) or not command.strip():
        raise ValueError(
            "Execute requires a non-empty command: supply the full mapped terminal "
            "command. A plan digest or operation label does not supply a command; "
            "prepare does not execute it. No command was run."
        )
    plan = ir.latest_plan(conn, tid)
    if not plan:
        raise ValueError("Prepare this task's route before execution")
    classified = ir.classify_command(conn, tid, command)
    if classified.kind not in {"probe", "mutation"} or classified.route != plan["route"]:
        raise ValueError("Command must match this prepared route's configured command")
    ref = args.get("stdin_ref")
    if ref is not None and classified.kind != "mutation":
        raise ValueError("Protected input is only supported for mapped mutations")
    declarations = ir._raw_config()["routes"][plan["route"]].get("protected_stdin", {})
    protected = ref is not None or any(
        isinstance(item, dict) and item.get("command") == command
        for item in declarations.values())
    provider = (lambda state: _resolve_stdin(ref, state)) if protected else None
    from tools.terminal_tool import terminal_tool
    # The normal terminal owns approvals, begin/finish, actual stdout and readback.
    return json.loads(terminal_tool(command=command, background=False,
                                   task_id=kw.get("task_id"), session_id=kw.get("session_id"),
                                   _protected_stdin_provider=provider))


def _submit(conn, tid, args, kw):
    if os.environ.get("HERMES_KANBAN_TASK") != tid:
        raise ValueError("Only the assigned review worker submits its verdict; Chief accepts it")
    from hermes_cli import kanban_db as kb
    task = kb.get_task(conn, tid)
    if task.status not in {"running", "ready"}:
        raise ValueError("Submit once from an active local review task")
    if task.completion_contract not in (None, "local-only"):
        raise ValueError("This task has a publication contract")
    for event in ir._event_rows(conn, tid, ir._ALL_EVENT_KINDS):
        if event["kind"] not in {ir.EVENT_ENROLLED, ir.EVENT_BLOCKED}:
            raise ValueError("Infrastructure action history requires live verification")
        if event["kind"] == ir.EVENT_BLOCKED and event["payload"].get("phase") != "completion":
            raise ValueError("Infrastructure admission history requires reconciliation")
    attachment_id = int(args["attachment_id"])
    artifact = conn.execute("SELECT id FROM task_attachments WHERE id=? AND task_id=?",
                            (attachment_id, tid)).fetchone()
    if not artifact:
        raise ValueError("Attach the exact reviewed bytes to this task first")
    verdict = args["verdict"]
    if verdict not in {"APPROVED", "REJECTED"}:
        raise ValueError("Explicit review verdict required")
    import re
    digest = args["sha256"]
    if not re.fullmatch(r"[0-9a-f]{64}", digest):
        raise ValueError("Exact artifact SHA-256 required")
    reason = args["reason"].strip()
    if not reason:
        raise ValueError("Review evidence required")
    author = os.environ.get("HERMES_PROFILE") or "worker"
    # This is a reported verdict, not acceptance. Chief rehashes and validates scope.
    review_id = kb.add_comment(conn, tid, author,
        f"{verdict} exact local artifact {digest}. {reason}")
    if not kb.block_task(conn, tid, kind="capability",
                reason=f"Chief owns local artifact disposition: {verdict}; attachment "
                       f"{attachment_id}, SHA-256 {digest}, review comment {review_id}. "
                       "Use kanban_workflow accept_local_artifact for an approved local "
                       "deliverable; rejected bytes require one consolidated correction. "
                       "No live observation or repeat review is required for this handoff.",
                expected_run_id=kt._worker_run_id(tid)):
        raise ValueError("Stale review run; verdict comment retained, no acceptance recorded")
    return {"review_comment_id": review_id, "attachment_id": attachment_id,
            "verdict": verdict, "next_owner": "chief-of-staff", "production_verified": False}


def _accept(conn, tid, args, kw):
    kt._require_orchestrator_tool("kanban_workflow accept_local_artifact")
    from hermes_cli.kanban_local_artifact import accept_local_artifact
    return accept_local_artifact(conn, tid,
        attachment_id=int(args["attachment_id"]), sha256=args["sha256"],
        review_comment_id=int(args["review_comment_id"]), reason=args["reason"],
        actor=os.environ.get("HERMES_PROFILE") or "orchestrator")


def _authorize(conn, tid, args, kw):
    from hermes_cli.infrastructure_delegation import authorize
    return authorize(conn, tid, args["command"], **{key: args[key] for key in (
        "source_reference", "request_quote", "rationale", "recovery_evidence", "expected_plan_digest")})


def _revoke_authorization(conn, tid, args, kw):
    from hermes_cli.infrastructure_delegation import revoke
    return revoke(conn, tid, args["reason"])


_ACTIONS = {"status": _status, "prepare": _prepare, "execute": _execute,
            "authorize": _authorize, "revoke_authorization": _revoke_authorization,
            "submit_local_review": _submit, "accept_local_artifact": _accept}


@kt._kanban_handler("kanban_workflow")
def handle(args, **kw):
    if not kt._check_kanban_mode():
        return tool_error("Workflow controls require a Kanban worker or enabled orchestrator")
    tid = kt._worker_guard("kanban_workflow", args)
    if os.environ.get("HERMES_KANBAN_TASK") and args.get("board"):
        raise ValueError("Workers use their dispatcher-owned board; omit board")
    action = args.get("action")
    if action not in _ACTIONS:
        raise ValueError("Unknown workflow action")
    with kt._board(args.get("board")) as (kb, conn):
        task = kt._existing_task(kb, conn, tid)
        if os.environ.get("HERMES_KANBAN_TASK") and action != "status":
            run_id = kt._worker_run_id(tid)
            if run_id is None or run_id != ir.current_run_id(conn, tid) or task.status != "running":
                raise ValueError("Stale or missing dispatcher run identity")
        result = _ACTIONS[action](conn, tid, args, kw)
    return json.dumps(result)


def register(ctx):
    ctx.register_tool(name="kanban_workflow", toolset="kanban", schema=SCHEMA,
                      handler=handle, check_fn=kt._check_kanban_mode)
