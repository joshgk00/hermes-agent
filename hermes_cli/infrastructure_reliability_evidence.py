from __future__ import annotations
import hashlib
import json
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

from hermes_cli import infrastructure_reliability_policy

def _json_path(document: Any, path: str) -> tuple[bool, Any]:
    from hermes_cli import infrastructure_reliability as ir
    current = document
    for part in path.split("."):
        if isinstance(current, Mapping):
            if part not in current:
                return False, None
            current = current[part]
        elif isinstance(current, (list, tuple)):
            try:
                current = current[int(part)]
            except (ValueError, IndexError):
                return False, None
        else:
            return False, None
    return True, current


def _check_assertions(
    probe: Mapping[str, Any], plan: Mapping[str, Any], output: str
) -> tuple[bool, int]:
    """Evaluate the probe's assertions against real command output.

    Only the verdict and the number of assertions are ever persisted; the
    output itself is reduced to a digest.
    """
    from hermes_cli import infrastructure_reliability as ir
    checks = 0
    text = (output or "").strip()
    expected_line = probe.get("assert_line_equals")
    if expected_line is not None:
        checks += 1
        if text != expected_line:
            return False, checks
    assertions = probe.get("assert_json") or []
    if assertions:
        document: Any = None
        parsed = False
        for candidate_text in (text, text.splitlines()[-1] if text else ""):
            if not candidate_text:
                continue
            try:
                document = json.loads(candidate_text)
                parsed = True
                break
            except ValueError:
                continue
        if not parsed:
            return False, checks + len(assertions)
        for assertion in assertions:
            checks += 1
            found, value = _json_path(document, assertion["path"])
            if not found:
                return False, checks
            if "equals" in assertion:
                if value != assertion["equals"]:
                    return False, checks
            else:
                if str(value) != str(plan.get(assertion["equals_prepared"]) or ""):
                    return False, checks
    return True, checks


def _write_receipt(
    conn, task_id: str, payload: Mapping[str, Any]
) -> tuple[int, str, str]:
    """Write the durable evidence receipt into the existing attachment store."""
    from hermes_cli import infrastructure_reliability as ir
    from hermes_cli import kanban_db as kb

    directory = kb.task_attachments_dir(task_id)
    directory.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    ).encode("utf-8")
    stem = f"{ir.RECEIPT_PREFIX}{payload['plan_digest'][:12]}-{int(time.time())}"
    suffix = 0
    while True:
        candidate = directory / (
            f"{stem}.json" if suffix == 0 else f"{stem}-{suffix}.json"
        )
        try:
            handle = os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            break
        except FileExistsError:
            suffix += 1
    try:
        with os.fdopen(handle, "wb") as stream:
            stream.write(encoded)
            stream.flush()
            os.fsync(stream.fileno())
    except Exception:
        candidate.unlink(missing_ok=True)
        raise
    cursor = conn.execute(
        "INSERT INTO task_attachments "
        "(task_id, filename, stored_path, content_type, size, uploaded_by, created_at) "
        "VALUES (?, ?, ?, 'application/json', ?, 'infrastructure_reliability', ?)",
        (
            task_id,
            candidate.name,
            str(candidate.resolve()),
            len(encoded),
            int(time.time()),
        ),
    )
    kb._append_event(
        conn,
        task_id,
        "attached",
        {
            "filename": candidate.name,
            "size": len(encoded),
            "by": "infrastructure_reliability",
        },
    )
    return (
        int(cursor.lastrowid),
        str(candidate.resolve()),
        hashlib.sha256(encoded).hexdigest(),
    )


def _required_probes_fresh(
    conn, task_id: str, plan: Mapping[str, Any]
) -> tuple[bool, str]:
    from hermes_cli import infrastructure_reliability as ir
    snapshot = dict(plan.get("policy") or {})
    max_age = int(
        snapshot.get("evidence_max_age_seconds") or ir.DEFAULT_EVIDENCE_MAX_AGE_SECONDS
    )
    now = int(time.time())
    latest: dict[str, dict] = {}
    for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,)):
        payload = row["payload"]
        if payload.get("plan_digest") == plan["plan_digest"]:
            latest[str(payload.get("probe"))] = row
    # A probe that actually ran and failed is the more useful blocker to
    # report, so rank real failures ahead of staleness and staleness ahead of
    # a probe that was never run. Every listed probe is still required.
    problems: list[tuple[int, str]] = []
    for name in snapshot.get("required_probes") or []:
        row = latest.get(str(name))
        if row is None:
            problems.append((2, f"required {name!r} probe has not run for this action"))
            continue
        payload = row["payload"]
        if payload.get("status") != "passed":
            problems.append((0, f"the latest {name!r} probe did not pass"))
            continue
        if payload.get("role") == "context" and not payload.get("assertions_passed"):
            problems.append((
                0,
                (
                    f"the {name!r} probe did not assert the prepared target context "
                    "from the actual remote response"
                ),
            ))
            continue
        if now - int(row["created_at"]) > max_age:
            problems.append((1, f"the {name!r} probe result is stale; run it again"))
    if problems:
        problems.sort(key=lambda item: item[0])
        return False, problems[0][1]
    return True, ""


def record_terminal_result(
    conn,
    task_id: str,
    *,
    command: str,
    backend: str,
    exit_code: int,
    output: str = "",
    expected_run_id: Optional[int] = None,
) -> Optional[dict[str, Any]]:
    """Record a probe result, or close a previously opened mutation attempt.

    Nothing the model writes is consulted. Only the executed exit status,
    assertion verdicts computed here, digests, and timestamps are persisted.
    """
    from hermes_cli import infrastructure_reliability as ir
    if not ir.applies_to_task(conn, task_id):
        return None
    classification = ir.classify_command(conn, task_id, command)
    if classification.plan is None or classification.kind not in {"probe", "mutation"}:
        return None
    plan = classification.plan
    infrastructure_reliability_policy._assert_plan_access(
        plan, infrastructure_reliability_policy.load_policy()["routes"], backend=backend)
    run_id = ir._current_run(conn, task_id)
    if expected_run_id is not None and run_id != int(expected_run_id):
        raise ir.InfrastructureReliabilityError(
            "the task run changed while this command executed; the outcome is unknown "
            "and must be reconciled by the current owner's primary readback"
        )
    from hermes_cli import kanban_db as kb

    command_digest = ir._sha(command)
    if classification.kind == "mutation":
        with kb.write_txn(conn):
            pending = ir.unresolved_mutation(conn, task_id, plan["plan_digest"])
            if pending is None or pending.get("command_digest") != command_digest:
                raise ir.InfrastructureReliabilityError(
                    "no open attempt matches this mutation result"
                )
            payload = {
                "attempt_id": pending["attempt_id"],
                "plan_digest": plan["plan_digest"],
                "command_digest": command_digest,
                "exit_code": int(exit_code),
                "status": "executed" if int(exit_code) == 0 else "failed",
                "backend": backend,
                "output_digest": ir._sha(output or ""),
                "finished_at": int(time.time()),
                "run_id": run_id,
            }
            kb._append_event(conn, task_id, ir.EVENT_FINISHED, payload, run_id=run_id)
        return payload

    route_snapshot = dict(plan.get("policy") or {})
    probe = _probe_spec(plan, classification.probe)
    if probe is None:
        return None
    passed_exit = int(exit_code) in [int(x) for x in probe["success_exit_codes"]]
    assertions_ok, assertion_count = _check_assertions(probe, plan, output)
    status = "passed" if (passed_exit and assertions_ok) else "failed"
    payload: dict[str, Any] = {
        "plan_digest": plan["plan_digest"],
        "probe": classification.probe,
        "role": probe["role"],
        "command_digest": command_digest,
        "exit_code": int(exit_code),
        "status": status,
        "backend": backend,
        "route": plan.get("route"),
        "target": plan.get("target"),
        "target_context": plan.get("target_context"),
        "candidate": plan.get("candidate"),
        "operation": plan.get("operation") or "",
        "credentials": list(route_snapshot.get("credentials") or []),
        "loader": route_snapshot.get("loader"),
        "assertions_checked": assertion_count,
        "assertions_passed": bool(assertions_ok),
        "output_digest": ir._sha(output or ""),
        "observed_at": int(time.time()),
        "primary": bool(probe["primary"]),
        "owner_task_id": task_id,
        "run_id": run_id,
    }
    if probe["role"] == "readback":
        if int(exit_code) in [int(x) for x in probe["applied_exit_codes"]]:
            payload["readback"] = (
                "applied" if (passed_exit and assertions_ok) else "unknown"
            )
        elif int(exit_code) in [int(x) for x in probe["absent_exit_codes"]]:
            payload["readback"] = "absent"
        else:
            payload["readback"] = "unknown"

    with kb.write_txn(conn):
        pending = ir.unresolved_mutation(conn, task_id, plan["plan_digest"])
        if (
            payload.get("primary")
            and payload["status"] == "passed"
            and payload.get("readback") == "applied"
        ):
            receipt = {
                "schema_version": 2,
                "task_id": task_id,
                "run_id": run_id,
                "plan_digest": plan["plan_digest"],
                "route": plan.get("route"),
                "target": plan.get("target"),
                "candidate": plan.get("candidate"),
                "intent": plan.get("intent"),
                "target_context": plan.get("target_context"),
                "operation": plan.get("operation") or "",
                "mode": str(plan.get("mode") or "mutate"),
                "probe": classification.probe,
                "backend": backend,
                "exit_code": int(exit_code),
                "assertions_checked": assertion_count,
                "output_digest": payload["output_digest"],
                "observed_at": payload["observed_at"],
                "settled_attempt_id": (pending or {}).get("attempt_id"),
                "attempts": ir.attempt_count(conn, task_id, plan["plan_digest"]),
            }
            attachment_id, attachment_path, attachment_sha = _write_receipt(
                conn, task_id, receipt
            )
            payload.update({
                "attachment_id": attachment_id,
                "attachment_path": attachment_path,
                "attachment_sha256": attachment_sha,
            })
        kb._append_event(conn, task_id, ir.EVENT_PROBE, payload, run_id=run_id)
        # A passed, assertion-verified primary readback records the live
        # desired state for this action. It settles an attempt whose outcome
        # was unknown, and it equally records the state after an attempt that
        # already reported exit zero — an operation can report success and
        # still leave the desired state absent, and a later reading is what
        # tells the difference. A failed or wrong-context probe never resolves
        # uncertainty.
        if (
            payload.get("primary")
            and payload["status"] in {"passed", "failed"}
            and payload.get("readback") in {"applied", "absent"}
        ):
            settle = payload.get("readback")
            if settle == "applied" and payload["status"] != "passed":
                settle = None
            if (
                settle == "absent"
                and not passed_exit
                and not probe["absent_exit_codes"]
            ):
                settle = None
            if settle is not None:
                kb._append_event(
                    conn,
                    task_id,
                    ir.EVENT_RECONCILED,
                    {
                        "plan_digest": plan["plan_digest"],
                        "attempt_id": (pending or {}).get("attempt_id"),
                        "state": settle,
                        "probe": classification.probe,
                        "evidence_digest": ir._sha(
                            json.dumps(payload, sort_keys=True, default=str)
                        ),
                        "run_id": run_id,
                    },
                    run_id=run_id,
                )
    return payload


def _probe_spec(
    plan: Mapping[str, Any], probe_name: Optional[str]
) -> Optional[dict[str, Any]]:
    """Resolve the probe spec from live config, checked against the plan."""
    from hermes_cli import infrastructure_reliability as ir
    if not probe_name:
        return None
    policy = infrastructure_reliability_policy.load_policy()
    route = (policy.get("routes") or {}).get(str(plan.get("route")))
    if route is None:
        return None
    return route["probes"].get(str(probe_name))


def worker_context(conn, task_id: str) -> str:
    from hermes_cli import infrastructure_reliability as ir
    try:
        if not ir.applies_to_task(conn, task_id):
            return ""
    except ir.InfrastructureReliabilityError as exc:
        return (
            "## Infrastructure reliability protocol\n"
            f"Protocol configuration could not be read ({exc}). Do not mutate, and "
            "do not complete: review and done are both refused while the policy is "
            "unknown. Block this task with that exact reason."
        )
    lines = [
        "## Infrastructure reliability protocol",
        "This task is enrolled. Ordinary read-only diagnostics run normally.",
    ]
    plan = ir.latest_plan(conn, task_id)
    if plan is None:
        lines.extend([
            "Before any mapped route mutation, use an available in-process preparation "
            "tool (kanban_workflow action=prepare when installed). Otherwise hand "
            "preparation to the orchestrator using `hermes kanban prepare <task> "
            "--route ... --target ... --candidate ... --intent ... --target-context ...`. "
            "Worker subprocesses cannot mutate Kanban; do not retry that CLI from terminal. "
            "Skipping preparation blocks the mutation and blocks completion.",
            "If this task only needs a diagnosis, or you conclude no change is "
            "needed, prepare it with `--mode observe` and run the route's primary "
            "readback. That closes the task with no mutation and no mutation "
            "approval. Live-system completion with no observation is refused. "
            "A strictly local artifact with no infrastructure action history uses "
            "the orchestrator accept-local-artifact handoff instead; never invent "
            "a production observation to close a local review.",
        ])
        return "\n".join(lines)
    digest = plan["plan_digest"]
    mode = str(plan.get("mode") or "mutate")
    lines.extend([
        f"Prepared action ({mode}): route={plan.get('route')} target={plan.get('target')} "
        f"candidate={plan.get('candidate')} target_context={plan.get('target_context')}"
        + (f" operation={plan.get('operation')}" if plan.get("operation") else ""),
        f"Attempts used: {ir.attempt_count(conn, task_id, digest)} of "
        f"{(plan.get('policy') or {}).get('max_attempts')}",
    ])
    if mode == "observe":
        lines.append(
            "This action is observation-only. Run the required probes and the "
            "primary readback. Do not run a mapped mutation; re-prepare with "
            "`--mode mutate` if the target actually has to change."
        )
    else:
        lines.append(
            "Order: run the required probes, obtain an exact execution decision "
            "(configured delegation owner for opted-in routes; otherwise the human "
            "approval prompt), run the mutation once in the foreground, then "
            "run the primary readback. Review and done both require that readback."
        )
    if ir.unresolved_mutation(conn, task_id, digest) is not None:
        lines.append(
            "An attempt has no known outcome. Do NOT repeat it. Run the primary "
            "readback first: 'applied' means the work is done, 'absent' means one new "
            "attempt is allowed under a new human approval."
        )
    state = ir.reconciled_state(conn, task_id, digest)
    if state == "applied":
        lines.append(
            "The primary readback already reports this action applied. Do not repeat it."
        )
    granted = None
    for request in ir.approval_requests(conn, task_id):
        if request.get("plan_digest") != digest:
            continue
        decision = request.get("decision")
        if request["pending"]:
            lines.append(
                f"Approval request {request['request_id']} is waiting for a human "
                "answer. Do not re-ask and do not work around it: run the mutation "
                "again only after the decision arrives."
            )
        elif decision is not None and decision.get("approved"):
            granted = request
        elif decision is not None:
            lines.append(
                f"Approval request {request['request_id']} was denied"
                + (f": {decision.get('reason')}" if decision.get("reason") else "")
                + ". Do not run this mutation. Block the task with that reason."
            )
        elif request["expired"]:
            lines.append(
                f"Approval request {request['request_id']} expired unanswered. "
                "Re-run the required probes before asking again."
            )
    if granted is not None:
        lines.append(
            f"A human granted approval request {granted['request_id']} for this exact "
            "command, once. Follow the readback rules above, then run it a single time."
        )
    checkpoints = [
        row
        for row in ir._event_rows(conn, task_id, (ir.EVENT_CHECKPOINT,))
        if row["payload"].get("plan_digest") == digest
    ]
    if checkpoints:
        lines.append(f"Latest checkpoint: {checkpoints[-1]['payload'].get('note')}")
    return "\n".join(lines)



def validate_primary_receipt(conn, task_id, plan, digest, floor_event, mode):
    from hermes_cli import infrastructure_reliability as ir
    primaries = [
        row
        for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
        if row["payload"].get("plan_digest") == digest and row["payload"].get("primary")
    ]
    if not primaries:
        return False, "no primary desired-state readback has run for this action"
    proof = primaries[-1]
    payload = proof["payload"]
    if payload.get("status") != "passed":
        return (
            False,
            "the latest primary readback failed; the desired state is not verified",
        )
    if payload.get("readback") != "applied":
        return False, (
            "the latest primary readback does not report the prepared desired state "
            "as applied"
        )
    if not payload.get("assertions_passed"):
        return (
            False,
            "the latest primary readback did not assert the prepared desired state",
        )
    if payload.get("owner_task_id") != task_id:
        return False, "the primary readback evidence belongs to a different task"
    if (
        str(payload.get("route")) != str(plan.get("route"))
        or str(payload.get("target")) != str(plan.get("target"))
        or str(payload.get("target_context")) != str(plan.get("target_context"))
    ):
        return (
            False,
            "the primary readback evidence is bound to a different route/target/context",
        )
    if str(payload.get("operation") or "") != str(plan.get("operation") or ""):
        return False, (
            "the primary readback evidence is bound to a different far-side operation"
        )

    if proof["id"] <= floor_event:
        predates = (
            "the latest mutation event"
            if mode == "mutate"
            else "this task's prepared observation"
        )
        return False, (
            f"the primary readback evidence predates {predates}; "
            "read the live state again now"
        )
    max_age = int(
        (plan.get("policy") or {}).get("evidence_max_age_seconds")
        or ir.DEFAULT_EVIDENCE_MAX_AGE_SECONDS
    )
    if int(time.time()) - proof["created_at"] > max_age:
        return (
            False,
            "the primary readback evidence is stale; read the live state again",
        )

    row = ir._task_row(conn, task_id)
    proof_run = payload.get("run_id")
    if proof_run is not None and row is not None and row["current_run_id"] is not None:
        if int(proof_run) != int(row["current_run_id"]):
            return False, (
                "the primary readback was produced by a run that no longer owns this "
                "task; the current owner must read the live state again"
            )

    attachment_id = payload.get("attachment_id")
    attachment_row = (
        conn.execute(
            "SELECT stored_path, size FROM task_attachments WHERE id = ? AND task_id = ?",
            (attachment_id, task_id),
        ).fetchone()
        if attachment_id is not None
        else None
    )
    if attachment_row is None:
        return (
            False,
            "the durable evidence receipt is missing from the task attachment store",
        )
    try:
        data = Path(attachment_row["stored_path"]).read_bytes()
    except OSError:
        return False, "the durable evidence receipt is unreadable"
    if len(data) != int(attachment_row["size"] or -1):
        return False, "the durable evidence receipt size does not match its record"
    if hashlib.sha256(data).hexdigest() != payload.get("attachment_sha256"):
        return False, "the durable evidence receipt failed integrity verification"
    try:
        receipt = json.loads(data.decode("utf-8"))
    except ValueError:
        return False, "the durable evidence receipt is not readable JSON"
    if receipt.get("task_id") != task_id or receipt.get("plan_digest") != digest:
        return (
            False,
            "the durable evidence receipt is bound to a different task or action",
        )
    return True, ""
