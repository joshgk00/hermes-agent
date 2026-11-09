"""Opt-in orchestration decisions for already-authorized maintenance outcomes.

This is a distinct delegated authority, never a synthetic human approval.
Chief attests the source request and scope; the ledger enforces exact bindings.
"""
from hermes_cli import infrastructure_reliability_commands
from hermes_cli import infrastructure_reliability_policy
import json
import os
import time
import uuid

from hermes_cli import infrastructure_reliability as ir

AUTHORITY = "delegated_task_authorization"
REQUESTED = "infra_delegation_requested"
REVOKED = "infra_delegation_revoked"


def policy():
    value = ir._raw_config().get("delegation") or {}
    if not isinstance(value, dict):
        raise ir.InfrastructureReliabilityError("delegation policy must be a mapping")
    for name in ("routes", "multi_phase_routes", "attested_phase_routes", "issuer_profiles"):
        entries = value.get(name, [])
        if not isinstance(entries, list) or any(not isinstance(item, str) or not item.strip()
                                                 for item in entries):
            raise ir.InfrastructureReliabilityError(f"delegation {name} must be a list of names")
    if not set(value.get("multi_phase_routes", [])).issubset(value.get("routes", [])):
        raise ir.InfrastructureReliabilityError("multi-phase routes must also be delegated routes")
    if not set(value.get("attested_phase_routes", [])).issubset(value.get("routes", [])):
        raise ir.InfrastructureReliabilityError("attested phase routes must also be delegated routes")
    return value


def policy_digest(value):
    return ir._sha(json.dumps(value, sort_keys=True, separators=(",", ":")))


def scope_digest(conn, task_id):
    row = conn.execute(
        "SELECT title, body, completion_contract FROM tasks WHERE id=?", (task_id,)
    ).fetchone()
    if row is None:
        raise ValueError("Task does not exist")
    return ir._sha(json.dumps(list(row), ensure_ascii=False))


def enabled_for(plan):
    cfg = policy()
    return (cfg.get("enabled") is True and bool(cfg.get("mandate_reference"))
            and plan.get("route") in cfg.get("routes", []))


def _issuer():
    from agent.delegation_context import is_delegated_child_context, is_delegated_child_process_context
    from hermes_constants import get_hermes_home, profile_name_for_home
    if os.environ.get("HERMES_KANBAN_TASK") or is_delegated_child_context() or is_delegated_child_process_context():
        raise PermissionError("Workers and delegated children cannot issue authorization")
    name = profile_name_for_home(get_hermes_home())
    if name not in policy().get("issuer_profiles", []):
        raise PermissionError("This profile is not a configured authorization owner")
    return name


def _human_denied(conn, task_id):
    return any(row["payload"].get("approved") is False for row in
               ir._event_rows(conn, task_id, (ir.EVENT_APPROVAL_DECIDED,)))


def _command_key(plan, command):
    """Canonical SSH argv for replay checks; quote style is not an operation."""
    argvs, features = infrastructure_reliability_commands._all_argvs(command)
    if len(argvs) != 1 or features:
        return ""
    argv = argvs[0]
    route = infrastructure_reliability_policy.load_policy()["routes"][plan["route"]]
    for spec in route["mutation_commands"]:
        base = spec["argv"]
        if infrastructure_reliability_commands._spec_verb_matches(argv, spec):
            return ir._sha(json.dumps(argv[:len(base)] + [" ".join(argv[len(base):])]))
    return ""


def _prior_phase_block(conn, task_id, plan, command_digest, command_key):
    """A multi-phase grant needs a different operation and verified preceding phases.

    Routes are single-use per task by default. The opt-in does not reset an
    earlier operation's attempt budget by re-preparing a new plan.
    """
    cfg = policy()
    if plan["route"] in cfg.get("attested_phase_routes", []):
        from hermes_cli.infrastructure_phase_attestation import block_reason
        return block_reason(conn, task_id, plan, command_digest, command_key)
    multi_phase = plan["route"] in cfg.get("multi_phase_routes", [])
    if multi_phase and not plan.get("operation"):
        return "multi-phase delegation requires a named prepared operation"
    starts = ir._event_rows(conn, task_id, (ir.EVENT_STARTED,))
    if not starts:
        return ""
    if not multi_phase:
        return "a delegated attempt already started on this task"
    prepared = {
        row["payload"]["plan_digest"]: row["payload"]
        for row in ir._event_rows(conn, task_id, (ir.EVENT_PREPARED,))
    }
    probes = ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
    finishes = ir._event_rows(conn, task_id, (ir.EVENT_FINISHED,))
    grants = {
        row["payload"].get("approval_id"): row["payload"]
        for row in ir._event_rows(conn, task_id, (ir.EVENT_APPROVED,))
    }
    for started in starts:
        previous = prepared.get(started["payload"].get("plan_digest"), {})
        if (previous.get("route") not in cfg.get("multi_phase_routes", [])
                or previous.get("target") != plan["target"]
                or previous.get("target_context") != plan["target_context"]):
            return "a prior delegated attempt belongs to a non-phase route or another target"
        if (not previous.get("operation") or previous["operation"] == plan["operation"]
                or started["payload"].get("command_digest") == command_digest):
            return "a prior delegated operation or command cannot be replayed"
        prior_key = grants.get(started["payload"].get("approval_id"), {}).get("command_key")
        if not prior_key or not command_key or prior_key == command_key:
            return "a prior phase lacks a distinct canonical command binding"
        floor = max(
            [started["id"]] + [
                row["id"] for row in finishes
                if row["payload"].get("plan_digest") == previous["plan_digest"]
            ]
        )
        primaries = [
            row for row in probes
            if row["payload"].get("plan_digest") == previous["plan_digest"]
            and row["payload"].get("primary") is True
        ]
        proof = primaries[-1] if primaries else None
        evidence = proof["payload"] if proof else {}
        if (proof is None or proof["id"] <= floor
                or evidence.get("status") != "passed"
                or evidence.get("readback") != "applied"
                or evidence.get("assertions_passed") is not True
                or evidence.get("owner_task_id") != task_id
                or evidence.get("route") != previous["route"]
                or evidence.get("target") != previous["target"]
                or evidence.get("target_context") != previous["target_context"]
                or evidence.get("operation") != previous["operation"]):
            return "a prior phase lacks a successful, asserted primary readback"
    return ""


def valid(conn, task_id, payload):
    plan = ir.latest_plan(conn, task_id)
    if not plan or not enabled_for(plan):
        return False
    if payload.get("issuer_profile") not in policy().get("issuer_profiles", []):
        return False
    if payload.get("policy_digest") != policy_digest(policy()):
        return False
    if payload.get("scope_digest") != scope_digest(conn, task_id):
        return False
    if plan["route"] in policy().get("attested_phase_routes", []):
        from hermes_cli.infrastructure_phase_attestation import context, route_digest
        reviewed = context(conn, task_id)
        if (payload.get("attestation_scope_digest") != reviewed["scope_digest"]
                or payload.get("history_digest") != reviewed["history_digest"]
                or payload.get("route_policy_digest") != route_digest(plan)):
            return False
    from hermes_cli import kanban_db as kb
    task = kb.get_task(conn, task_id)
    if task is None or (payload.get("assignee_profile")
                        and payload["assignee_profile"] != task.assignee):
        return False
    if payload.get("plan_digest") != plan.get("plan_digest") or _human_denied(conn, task_id):
        return False
    if _prior_phase_block(conn, task_id, plan, payload.get("command_digest"),
                          payload.get("command_key")):
        return False
    if ir.pending_approval_requests(conn, task_id):
        return False
    return not ir._event_rows(conn, task_id, (REVOKED,))


def authorize(conn, task_id, command, *, source_reference, request_quote,
              rationale, recovery_evidence, expected_plan_digest,
              expected_scope_digest=None, expected_history_digest=None):
    from hermes_cli import kanban_db as kb
    issuer = _issuer()
    for name, value in {"source_reference": source_reference, "request_quote": request_quote,
                        "rationale": rationale, "recovery_evidence": recovery_evidence}.items():
        if not isinstance(value, str) or not value.strip() or len(value) > 6000:
            raise ValueError(name + " must contain bounded source/evidence text")
    with kb.write_txn(conn):
        seen = ir.classify_command(conn, task_id, command)
        plan = seen.plan
        if seen.kind != "mutation" or not plan or not enabled_for(plan):
            raise ValueError("Command is not an opted-in prepared maintenance mutation")
        if plan["plan_digest"] != expected_plan_digest:
            raise ValueError("Prepared plan changed; reassess the current plan")
        attested = plan["route"] in policy().get("attested_phase_routes", [])
        history = {}
        if attested:
            from hermes_cli.infrastructure_phase_attestation import context, route_digest
            history = context(conn, task_id)
            history["route_policy_digest"] = route_digest(plan)
            if (expected_scope_digest != history["scope_digest"]
                    or expected_history_digest != history["history_digest"]):
                raise ValueError("Task scope or phase history changed; reassess before attesting")
        task = kb.get_task(conn, task_id)
        if task.status not in {"ready", "blocked", "triage", "running"}:
            raise ValueError("Task is not eligible for execution")
        if _human_denied(conn, task_id) or ir._event_rows(conn, task_id, (REVOKED,)):
            raise PermissionError("Human denial or revocation requires a new human decision")
        phase_block = _prior_phase_block(conn, task_id, plan, ir._sha(command),
                                         _command_key(plan, command))
        if phase_block:
            raise PermissionError(phase_block)
        if ir.pending_approval_requests(conn, task_id):
            raise PermissionError("A pending human decision cannot be superseded by delegation")
        if ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "applied":
            raise ValueError("Action is already applied; verify rather than authorize a repeat")
        existing = ir.find_live_approval(conn, task_id, command)
        if existing:
            return existing
        now = int(time.time())
        ttl = max(60, min(int(policy().get("ttl_seconds", 3600)), 86400))
        decision_id = "delegated:" + uuid.uuid4().hex
        payload = {
            "approval_id": ir._sha(task_id + ":" + decision_id),
            "decision_id": decision_id, "authority": AUTHORITY,
            "user_approved": False, "issuer_profile": issuer,
            "mandate_reference": policy()["mandate_reference"],
            "source_reference": source_reference.strip(), "request_quote": request_quote.strip(),
            "rationale": rationale.strip(), "recovery_evidence": recovery_evidence.strip(),
            "scope_digest": scope_digest(conn, task_id),
            "policy_digest": policy_digest(policy()), "plan_digest": plan["plan_digest"],
            "command_digest": ir._sha(command), "route": plan["route"],
            "command_key": _command_key(plan, command),
            "assignee_profile": task.assignee,
            "target": plan["target"], "candidate": plan["candidate"],
            "operation": plan.get("operation"), "choice": "once", "scope": "one_action",
            **({"history_digest": history["history_digest"],
                "attestation_scope_digest": history["scope_digest"],
                "route_policy_digest": history["route_policy_digest"]} if attested else {}),
            "granted_at": now, "expires_at": now + ttl,
        }
        kb._append_event(conn, task_id, ir.EVENT_APPROVED, payload,
                         run_id=ir.current_run_id(conn, task_id))
    return payload


def revoke(conn, task_id, reason):
    from hermes_cli import kanban_db as kb
    issuer = _issuer()
    if not reason.strip():
        raise ValueError("Revocation reason required")
    with kb.write_txn(conn):
        kb._append_event(conn, task_id, REVOKED, {"issuer_profile": issuer, "reason": reason})
    return {"revoked": True, "task_id": task_id}


def request_owner_decision(conn, task_id, command, expected_run_id):
    """Return None for human-only routes; otherwise park for the configured owner."""
    from hermes_cli import kanban_db as kb
    plan = ir.latest_plan(conn, task_id)
    if not plan or not enabled_for(plan):
        return None
    if _human_denied(conn, task_id):
        raise ir.InfrastructureReliabilityError("Human denied authorization; no automatic retry")
    if ir._event_rows(conn, task_id, (REVOKED,)):
        return None  # Delegation removed: the existing human gate owns any further decision.
    phase_block = _prior_phase_block(conn, task_id, plan, ir._sha(command),
                                     _command_key(plan, command))
    if phase_block:
        raise ir.InfrastructureReliabilityError(phase_block)
    cfg = policy()
    owners = cfg.get("issuer_profiles", [])
    if not owners:
        raise ir.InfrastructureReliabilityError("Delegated route has no configured decision owner")
    request_id = ir._sha(task_id + plan["plan_digest"] + ir._sha(command) + scope_digest(conn, task_id))
    payload = {"request_id": request_id, "plan_digest": plan["plan_digest"],
               "command_digest": ir._sha(command), "owner_profile": owners[0],
               "route": plan["route"], "target": plan["target"]}
    with kb.write_txn(conn):
        if ir.current_run_id(conn, task_id) != expected_run_id:
            raise ir.InfrastructureReliabilityError("Stale worker cannot request a decision")
        if not any(r["payload"].get("request_id") == request_id
                   for r in ir._event_rows(conn, task_id, (REQUESTED,))):
            kb._append_event(conn, task_id, REQUESTED, payload, run_id=expected_run_id)
    reason = (
        f"{owners[0]} owns execution authorization for prepared plan {plan['plan_digest']}. "
        "Use kanban_workflow authorize with the original user request reference/quote, "
        "scope rationale and recovery evidence, then unblock this task. "
        "Do not ask the user again when this is within their existing authorization. "
        "If scope/risk exceeds it, obtain a new human decision; never invent authorization."
    )
    parked = kb.block_task(conn, task_id, kind="capability", reason=reason,
                           expected_run_id=expected_run_id)
    return {"status": "blocked", "exit_code": 1, "output": "", "task_parked": bool(parked),
            "decision_owner": owners[0], "delegation_request_id": request_id, "error": reason}
