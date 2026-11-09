"""Explicit owner review of fixed phases with retained, mixed-authority history.

This path never upgrades an old decision into a new human approval. The owner
attests the current source mandate, task scope and exact prior execution history.
"""
import json

from hermes_cli import infrastructure_reliability as ir
from hermes_cli import infrastructure_reliability_policy as route_policy


def _history(conn, task_id):
    starts = ir._event_rows(conn, task_id, (ir.EVENT_STARTED,))
    digests = {row["payload"].get("plan_digest") for row in starts}
    approval_ids = {row["payload"].get("approval_id") for row in starts}
    kinds = (ir.EVENT_PREPARED, ir.EVENT_APPROVED, ir.EVENT_FINISHED, ir.EVENT_PROBE)
    rows = []
    for row in ir._event_rows(conn, task_id, kinds):
        payload = row["payload"]
        if row["kind"] == ir.EVENT_APPROVED:
            relevant = payload.get("approval_id") in approval_ids
        else:
            relevant = payload.get("plan_digest") in digests
        if relevant and (row["kind"] != ir.EVENT_PROBE or payload.get("primary") is True):
            rows.append(row)
    return sorted(starts + rows, key=lambda row: row["id"])


def context(conn, task_id):
    from hermes_cli.infrastructure_delegation import scope_digest
    assignee = conn.execute("SELECT assignee FROM tasks WHERE id=?", (task_id,)).fetchone()[0]
    plan = ir.latest_plan(conn, task_id) or {}
    config = ir._raw_config()
    reviewed_policy = [config.get("delegation"),
                       (config.get("routes") or {}).get(plan.get("route"))]
    scope = ir._sha(json.dumps([scope_digest(conn, task_id), assignee, reviewed_policy], sort_keys=True))
    return {"scope_digest": scope,
            "history_digest": ir._sha(json.dumps(_history(conn, task_id), sort_keys=True))}


def route_digest(plan):
    route = route_policy.load_policy()["routes"][plan["route"]]
    return ir._sha(json.dumps(route, sort_keys=True))


def _prior_command_key(conn, task_id, plan, grant, start):
    from hermes_cli.infrastructure_delegation import _command_key
    if grant.get("command_key"):
        return grant["command_key"]
    # A legacy human decision has no canonical key. Its redacted display is
    # usable ONLY if the full bytes still match the consumed command digest.
    for request in ir._event_rows(conn, task_id, (ir.EVENT_APPROVAL_REQUESTED,)):
        payload = request["payload"]
        command = payload.get("command_display", "")
        if (payload.get("request_id") == grant.get("decision_id")
                and payload.get("plan_digest") == plan.get("plan_digest")
                and ir._sha(command) == start.get("command_digest")):
            routes = route_policy.load_policy()["routes"]
            if plan.get("route") in routes:
                return _command_key(plan, command)
    return ""


def _verified_primary(rows, plan, started, task_id):
    digest = plan.get("plan_digest")
    finishes = [row["id"] for row in rows if row["kind"] == ir.EVENT_FINISHED
                and row["payload"].get("plan_digest") == digest]
    probes = [row for row in rows if row["kind"] == ir.EVENT_PROBE
              and row["payload"].get("plan_digest") == digest]
    proof = probes[-1] if probes else None
    if proof is None or proof["id"] <= max([started["id"]] + finishes):
        return False
    evidence = proof["payload"]
    return (evidence.get("status") == "passed" and evidence.get("readback") == "applied"
            and evidence.get("assertions_passed") is True
            and evidence.get("assertions_checked", 0) > 0
            and evidence.get("owner_task_id") == task_id
            and all(evidence.get(key) == plan.get(key)
                    for key in ("route", "target", "target_context", "operation")))


def block_reason(conn, task_id, plan, command_digest, command_key):
    """A configured fixed phase may follow verified legacy phases, never replay one."""
    specs = route_policy.load_policy()["routes"][plan["route"]]["mutation_commands"]
    if len(specs) != 1:
        return "owner-attested phase requires one fixed mutation command"
    spec = specs[0]
    remote = spec.get("remote")
    if not command_key or (remote is not None and remote.get("exact") is None
                           or remote is None and not spec.get("exact")):
        return "owner-attested phase requires an exact fixed command binding"
    rows = _history(conn, task_id)
    prepared = {row["payload"]["plan_digest"]: row["payload"] for row in rows
                if row["kind"] == ir.EVENT_PREPARED}
    grants = {row["payload"].get("approval_id"): row["payload"] for row in rows
              if row["kind"] == ir.EVENT_APPROVED}
    for started in (row for row in rows if row["kind"] == ir.EVENT_STARTED):
        start = started["payload"]
        previous = prepared.get(start.get("plan_digest"), {})
        if not previous or previous.get("target") != plan["target"]:
            return "a prior phase belongs to another target or lacks a prepared plan"
        if (previous.get("route") == plan["route"]
                or plan.get("operation") and previous.get("operation") == plan["operation"]
                or start.get("command_digest") == command_digest):
            return "a prior phase operation or command cannot be replayed"
        grant = grants.get(start.get("approval_id"), {})
        prior_key = _prior_command_key(conn, task_id, previous, grant, start)
        if not prior_key or prior_key == command_key:
            return "a prior phase lacks a distinct canonical command binding"
        if not _verified_primary(rows, previous, started, task_id):
            return "a prior phase lacks a successful, asserted primary readback"
    return ""
