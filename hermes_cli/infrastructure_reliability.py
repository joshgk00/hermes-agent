"""Fail-closed coordination protocol for enrolled infrastructure Kanban tasks.

Scope, stated honestly: this module is *coordination* enforcement inside
Hermes, not an operating-system sandbox.  It does not grant, revoke, or
contain OS permissions.  What it does is make the shared seams — command
admission in ``terminal``, approval consumption, mutation accounting, and the
review/done transition in the Kanban database — refuse to advance without
evidence that was actually produced by the configured route on the configured
target.  A worker with shell access can still act outside a mapped route; what
it cannot do is turn that into a *completed* task.

Everything durable lives in the existing Kanban tables (``task_events`` and
``task_attachments``).  There is no new controller, daemon, board, approval
store, or model tool.  Approvals are not minted here: an approval event is a
*binding* of a decision the existing approval authority already made, keyed on
that authority's own decision id.

Configuration lives in ``config.yaml`` under
``kanban.infrastructure_reliability`` and is disabled by default.  Credential
*names*, loader paths, and SSH identity *file* paths are recorded; credential
values are never read, stored, or logged by this module.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional
from hermes_cli import infrastructure_reliability_policy
from hermes_cli import infrastructure_reliability_commands
from hermes_cli import infrastructure_reliability_evidence
from hermes_cli import infrastructure_reliability_approval_helpers

logger = logging.getLogger(__name__)

EVENT_ENROLLED = "infra_reliability_enrolled"
EVENT_PREPARED = "infra_action_prepared"
EVENT_PROBE = "infra_probe_result"
EVENT_APPROVED = "infra_approval_bound"
EVENT_STARTED = "infra_mutation_started"
EVENT_FINISHED = "infra_mutation_finished"
EVENT_RECONCILED = "infra_mutation_reconciled"
EVENT_CHECKPOINT = "infra_checkpoint"
EVENT_BLOCKED = "infra_reliability_blocked"

# Cross-process approval handoff. A background worker has no human on its
# stdin and no gateway callback in its memory, so the request it cannot answer
# itself becomes a durable row in the same task_events table. Chief's existing
# notifier loop delivers it; chief's existing authenticated /approve records
# the answer. Nothing here sends a message or mints a decision.
EVENT_APPROVAL_REQUESTED = "infra_approval_requested"
EVENT_APPROVAL_DELIVERED = "infra_approval_delivered"
EVENT_APPROVAL_DELIVERY_FAILED = "infra_approval_delivery_failed"
EVENT_APPROVAL_DECIDED = "infra_approval_decided"
EVENT_APPROVAL_RESUMED = "infra_approval_resumed"
EVENT_APPROVAL_RESUME_FAILED = "infra_approval_resume_failed"

_ALL_EVENT_KINDS = (
    EVENT_ENROLLED,
    EVENT_PREPARED,
    EVENT_PROBE,
    EVENT_APPROVED,
    EVENT_STARTED,
    EVENT_FINISHED,
    EVENT_RECONCILED,
    EVENT_CHECKPOINT,
    EVENT_BLOCKED,
    EVENT_APPROVAL_REQUESTED,
    EVENT_APPROVAL_DELIVERED,
    EVENT_APPROVAL_DELIVERY_FAILED,
    EVENT_APPROVAL_DECIDED,
    EVENT_APPROVAL_RESUMED,
    EVENT_APPROVAL_RESUME_FAILED,
)

# The prepared-action fields a route may bind an assertion or a command
# argument to. Binding is what stops another operation's receipt, or another
# container's health, from certifying this task.
_PREPARED_FIELDS = frozenset({
    "route",
    "target",
    "candidate",
    "target_context",
    "operation",
})

RECEIPT_PREFIX = "infrastructure-evidence-"
DEFAULT_EVIDENCE_MAX_AGE_SECONDS = 900
DEFAULT_MAX_ATTEMPTS = 2
# How long a durable request stays answerable. Longer than the decision TTL
# because a human has to read a chat message; the decision itself still ages
# out on ``approval_ttl_seconds`` once it is given.
DEFAULT_APPROVAL_REQUEST_TTL_SECONDS = 3600
# Bounded retry schedule for chief's delivery of one request, in seconds after
# the previous attempt. The last entry repeats until the attempt cap.
_DELIVERY_BACKOFF_SECONDS = (0, 30, 120, 300, 900)
MAX_DELIVERY_ATTEMPTS = 8
# How many times one action may be re-asked after an unanswered expiry.
_MAX_APPROVAL_GENERATIONS = 5
_MAX_NOTE_CHARS = 300
_MAX_NEST_DEPTH = 2

# Interpreters that take a script string on the command line. A mapped
# mutation hidden inside `bash -c "..."` is still a mapped mutation.
_INTERPRETERS = frozenset({
    "sh",
    "bash",
    "zsh",
    "dash",
    "ksh",
    "ash",
    "fish",
    "python",
    "python2",
    "python3",
    "perl",
    "ruby",
    "node",
})
_SCRIPT_FLAGS = frozenset({"-c", "-e", "--command", "--eval"})

# ``shlex`` keeps a redirection operator and its destination as ordinary argv
# tokens, so `<mapped mutation> > /dev/null` would fail an exact remote-command
# match and pass as unclassified while the shell still ran the mutation.
_SHELL_OPERATOR_TOKENS = frozenset({
    "&",
    "|",
    ";",
    "&&",
    "||",
    "1>",
    "2>",
    "2>>",
    "2>&1",
    "&>",
    ">&",
})


class InfrastructureReliabilityError(RuntimeError):
    """A fail-closed infrastructure protocol rejection."""


class InfrastructureEvidenceError(InfrastructureReliabilityError):
    """A review/done transition was refused for missing or invalid evidence."""


# ---------------------------------------------------------------------------
# small helpers
# ---------------------------------------------------------------------------


def _sha(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()


def _redact(value: Any) -> str:
    try:
        from agent.redact import redact_sensitive_text

        return redact_sensitive_text(str(value), force=True)[:_MAX_NOTE_CHARS]
    except Exception:  # health: allow BLE001 -- redaction failures may contain the secret; fail closed without logging
        return "<redacted>"


def _event_rows(
    conn, task_id: str, kinds: Optional[tuple[str, ...]] = None
) -> list[dict]:
    sql = "SELECT id, run_id, kind, payload, created_at FROM task_events WHERE task_id = ?"
    params: list[Any] = [task_id]
    if kinds:
        sql += " AND kind IN (" + ",".join("?" for _ in kinds) + ")"
        params.extend(kinds)
    sql += " ORDER BY id ASC"
    out: list[dict] = []
    for row in conn.execute(sql, tuple(params)).fetchall():
        try:
            payload = json.loads(row["payload"]) if row["payload"] else {}
        except (TypeError, ValueError):
            payload = {}
        if not isinstance(payload, dict):
            payload = {}
        out.append({
            "id": int(row["id"]),
            "run_id": row["run_id"],
            "kind": row["kind"],
            "payload": payload,
            "created_at": int(row["created_at"]),
        })
    return out


def _current_run(conn, task_id: str) -> Optional[int]:
    row = conn.execute(
        "SELECT current_run_id FROM tasks WHERE id = ?", (task_id,)
    ).fetchone()
    if not row or row["current_run_id"] is None:
        return None
    return int(row["current_run_id"])


def current_run_id(conn, task_id: str) -> Optional[int]:
    """Public accessor for the run a caller must prove it still owns."""
    return _current_run(conn, task_id)


def _task_row(conn, task_id: str):
    return conn.execute(
        "SELECT id, assignee, status, created_at, current_run_id FROM tasks WHERE id = ?",
        (task_id,),
    ).fetchone()


# ---------------------------------------------------------------------------
# configuration
# ---------------------------------------------------------------------------


def _assert_profile_config_parses() -> None:
    """Raise when the current profile's config file exists but does not parse.

    ``load_config_readonly`` deliberately swallows a YAML parse failure: a
    fresh process falls back to ``DEFAULT_CONFIG`` and a long-running one
    falls back to its last-known-good copy.  Either fallback silently replaces
    the deployed policy with one that enrolls nothing, so catching a raised
    exception is not enough to prove the policy was read.  The protocol reads
    the profile config file itself and treats an unparseable one as an unknown
    policy.

    Only the *current profile's* file is inspected — ``get_config_path`` is
    ``get_hermes_home() / "config.yaml"`` and does not inherit the root
    ``~/.hermes/config.yaml``.  A file that is absent means the protocol was
    never deployed into this profile, which is a readable answer, not an error.
    """
    from hermes_cli.config import get_config_path, read_raw_config
    from utils import fast_safe_load

    path = get_config_path()
    if read_raw_config():
        return
    try:
        exists = path.is_file()
    except OSError:  # pragma: no cover - stat failure on the profile home
        exists = False
    if not exists:
        return
    try:
        with open(path, encoding="utf-8-sig") as handle:
            fast_safe_load(handle)
    except Exception as exc:
        raise InfrastructureReliabilityError(
            f"the profile configuration at {path} could not be parsed ({exc}), "
            "so the infrastructure reliability policy is unknown"
        ) from exc


def _raw_config() -> dict[str, Any]:
    """Return the protocol config section.

    A genuinely unreadable configuration raises instead of silently
    disabling the protocol: a config error must never be the way an
    enrolled mutation task loses its gate.
    """
    _assert_profile_config_parses()
    try:
        from hermes_cli.config import load_config_readonly

        cfg = load_config_readonly() or {}
    except Exception as exc:  # pragma: no cover - config layer failure
        raise InfrastructureReliabilityError(
            f"infrastructure reliability configuration could not be read: {exc}"
        ) from exc
    section = (cfg.get("kanban") or {}).get("infrastructure_reliability") or {}
    if not isinstance(section, Mapping):
        raise InfrastructureReliabilityError(
            "kanban.infrastructure_reliability must be a mapping"
        )
    return dict(section)


# ---------------------------------------------------------------------------
# enrollment and applicability
# ---------------------------------------------------------------------------


def is_enrolled(conn, task_id: str) -> bool:
    return bool(_event_rows(conn, task_id, (EVENT_ENROLLED,)))


def applies_to_task(conn, task_id: str) -> bool:
    """True when this task must satisfy the protocol.

    Persisted enrollment wins and is durable: once a task is enrolled, a later
    config edit cannot silently drop its gate mid-operation.  A task that is
    merely *applicable* by config is also covered, so a manual
    ``hermes kanban complete`` on a never-claimed task is gated too.
    """
    if is_enrolled(conn, task_id):
        return True
    return infrastructure_reliability_policy._config_applies(infrastructure_reliability_policy.load_policy(), _task_row(conn, task_id))


def maybe_enroll_task(conn, task_id: str) -> bool:
    """Persist enrollment for a claimed task. Idempotent; never reopens done."""
    if is_enrolled(conn, task_id):
        return True
    policy = infrastructure_reliability_policy.load_policy()
    row = _task_row(conn, task_id)
    if row is None or row["status"] in {"done", "archived"}:
        return False
    if not infrastructure_reliability_policy._config_applies(policy, row):
        return False
    from hermes_cli import kanban_db as kb

    # ``allow_nested`` so the claim transaction can enroll atomically: if
    # enrollment cannot be decided, the whole claim rolls back and the task
    # stays ready rather than running unguarded.
    with kb.write_txn(conn, allow_nested=True):
        if not _event_rows(conn, task_id, (EVENT_ENROLLED,)):
            kb._append_event(
                conn,
                task_id,
                EVENT_ENROLLED,
                {
                    "version": 2,
                    "profiles": list(policy["profiles"]),
                    "adoption_cutoff": policy.get("adoption_cutoff_raw"),
                    "assignee": row["assignee"],
                },
                run_id=_current_run(conn, task_id),
            )
    return True


# ---------------------------------------------------------------------------
# command classification
# ---------------------------------------------------------------------------


class Classification:
    """Result of admitting one command for an enrolled task."""

    __slots__ = ("kind", "plan", "probe", "reason", "route")

    def __init__(self, kind: str, *, route=None, probe=None, plan=None, reason=""):
        self.kind = kind
        self.route = route
        self.probe = probe
        self.plan = plan
        self.reason = reason

    def __repr__(self) -> str:  # pragma: no cover - debugging aid
        return (
            f"Classification({self.kind!r}, route={self.route!r}, probe={self.probe!r})"
        )


def classify_command(
    conn, task_id: str, command: str, *, policy=None, backend: Optional[str] = None
) -> Classification:
    """Classify *command* for an enrolled task.

    Read-only diagnostics that match no configured mutation stay
    ``unclassified`` and run exactly as they do today — including piped and
    compound shell forms.  A mapped mutation is only admitted as its own
    simple argv, for the route the task actually prepared.
    """
    plan = latest_plan(conn, task_id)
    policy = policy if policy is not None else infrastructure_reliability_policy.load_policy()
    routes = dict(policy.get("routes") or {})
    if plan is not None:
        try:
            infrastructure_reliability_policy._assert_plan_access(plan, routes)
        except InfrastructureReliabilityError as exc:
            return Classification("reject", plan=plan, reason=str(exc))
    argvs, features = infrastructure_reliability_commands._all_argvs(command)

    if "unbalanced_quote" in features or "unparsable" in features:
        # Fail closed only when the unparseable text could carry a mapped
        # mutation; otherwise leave ordinary quoting quirks alone.
        if any(infrastructure_reliability_commands._route_mutation_text_hint(command, route) for route in routes.values()):
            return Classification(
                "reject",
                plan=plan,
                reason=(
                    "command could not be parsed into argv, so a mapped "
                    "infrastructure mutation cannot be ruled out"
                ),
            )
        return Classification("unclassified", plan=plan)

    # A redirection leaves its operator and destination in the same argv, so
    # also test each argv truncated at its first shell operator. Without this
    # the appended tokens defeat the exact remote-command match and a real
    # mutation would run unrecorded.
    candidates = list(argvs)
    for argv in argvs:
        stripped = infrastructure_reliability_commands._strip_shell_tail(argv)
        if stripped is not None:
            candidates.append(stripped)

    try:
        infrastructure_reliability_policy._assert_local_command_access(routes, candidates, backend=backend)
    except InfrastructureReliabilityError as exc:
        return Classification("reject", plan=plan, reason=str(exc))

    # Structural matching only: a mapped mutation whose bound argument is
    # wrong is still a mapped mutation, and has to be refused rather than
    # falling through as unclassified and running unrecorded.
    matched: list[tuple[str, list[str], Mapping[str, Any]]] = []
    for name, route in routes.items():
        for argv in candidates:
            for spec in route["mutation_commands"]:
                if infrastructure_reliability_commands._spec_verb_matches(argv, spec):
                    matched.append((name, argv, spec))
    if matched:
        return infrastructure_reliability_commands.classify_mapped_mutation(
            plan, argvs, candidates, features, matched)

    if plan is None:
        return Classification("unclassified", plan=None)

    route = routes.get(str(plan.get("route")))
    if route is None:
        return Classification(
            "reject",
            plan=plan,
            reason=(
                f"prepared route {plan.get('route')!r} is no longer configured; "
                "re-prepare the action against a configured route"
            ),
        )
    single = (
        argvs[0]
        if len(argvs) == 1 and not (features & {"compound", "nested"})
        else None
    )
    if single is not None:
        # A probe or read-only command whose bound argument names a different
        # operation is deliberately left unclassified: it still runs, and it
        # records nothing, so no other operation's reading can become this
        # task's evidence.
        for probe_name, probe in route["probes"].items():
            if infrastructure_reliability_commands._first_match(single, probe["commands"], plan):
                return Classification(
                    "probe", route=plan["route"], probe=probe_name, plan=plan
                )
        if infrastructure_reliability_commands._first_match(single, route["read_only_commands"], plan):
            return Classification("read_only", route=plan["route"], plan=plan)
    return Classification("unclassified", plan=plan)


def script_carries_mutation(text: str) -> bool:
    """True when *text* contains a configured route mutation.

    Used by ``execute_code`` to keep a mapped operation on the terminal seam.
    It is a containment check on script text, not a parser: it can only be
    over-inclusive, never under-inclusive for the literal forms it knows.
    """
    if not text:
        return False
    try:
        routes = (infrastructure_reliability_policy.load_policy().get("routes") or {}).values()
    except InfrastructureReliabilityError:
        return True
    return any(infrastructure_reliability_commands._route_mutation_text_hint(text, route) for route in routes)


# ---------------------------------------------------------------------------
# action preparation
# ---------------------------------------------------------------------------


def _latest_plan_row(conn, task_id: str) -> Optional[dict[str, Any]]:
    rows = _event_rows(conn, task_id, (EVENT_PREPARED,))
    return rows[-1] if rows else None


def latest_plan(conn, task_id: str) -> Optional[dict[str, Any]]:
    row = _latest_plan_row(conn, task_id)
    return dict(row["payload"]) if row else None


def prepare_action(
    conn,
    task_id: str,
    *,
    route: str,
    target: str,
    candidate: str,
    intent: str,
    target_context: str,
    mode: str = "mutate",
    operation: str = "",
    expected_run_id: Optional[int] = None,
) -> dict[str, Any]:
    """Bind this task to exactly one route/target/candidate/context action.

    ``mode`` is ``mutate`` for an action that changes the target, or
    ``observe`` for a diagnostic or no-change task. An ``observe`` plan needs
    no mutation approval and no mutation, but it still has to produce the
    route's primary desired-state readback before the task can close.

    ``operation`` names the far side's own operation id when the route's
    commands take one. A route that binds an argument to it requires it; a
    route that does not is unaffected.
    """
    if not applies_to_task(conn, task_id):
        raise InfrastructureReliabilityError(
            "task is not enrolled in the infrastructure reliability protocol"
        )
    maybe_enroll_task(conn, task_id)
    row = _task_row(conn, task_id)
    if row is None:
        raise InfrastructureReliabilityError(f"unknown task {task_id}")
    if row["status"] in {"done", "archived"}:
        raise InfrastructureReliabilityError(
            "cannot prepare an action on a finished task"
        )
    run_id = _current_run(conn, task_id)
    if expected_run_id is not None and run_id != int(expected_run_id):
        raise InfrastructureReliabilityError(
            "stale worker run cannot prepare this task; re-read the task first"
        )
    prior = latest_plan(conn, task_id)
    if prior is not None and unresolved_mutation(conn, task_id, prior["plan_digest"]):
        raise InfrastructureReliabilityError(
            "a prior mutation outcome is unknown; run that action's primary readback "
            "before changing route, target, candidate, intent, or target context"
        )
    policy = infrastructure_reliability_policy.load_policy()
    if route not in (policy.get("routes") or {}):
        raise InfrastructureReliabilityError(f"unknown infrastructure route {route!r}")
    route_policy = policy["routes"][route]
    action_mode = str(mode or "mutate").strip().casefold()
    if action_mode not in {"mutate", "observe"}:
        raise InfrastructureReliabilityError(
            "mode must be 'mutate' (this action changes the target) or 'observe' "
            "(this action only reads the live state)"
        )
    fields = {
        "route": route.strip(),
        "target": target.strip(),
        "candidate": candidate.strip(),
        "intent": intent.strip(),
        "target_context": target_context.strip(),
        "mode": action_mode,
    }
    missing = [name for name, value in fields.items() if not value]
    if missing:
        raise InfrastructureReliabilityError(
            "route, target, candidate, intent, and target context are all required "
            f"(missing: {', '.join(sorted(missing))})"
        )
    # Every prepared action — mutating or observation-only — has to be able to
    # prove the live desired state, or it can never close.
    if not route_policy["primary_probe"]:
        raise InfrastructureReliabilityError(
            f"route {route!r} declares no primary desired-state readback probe, so "
            "no action on it can be verified; configure one before preparing"
        )
    if action_mode == "mutate" and not route_policy["mutation_commands"]:
        raise InfrastructureReliabilityError(
            f"route {route!r} maps no mutation command; prepare it with "
            "mode 'observe', or map the real command before claiming it works"
        )
    if (action_mode == "mutate" and route_policy["mutation_commands"]
            and route_policy["access_mode"] != "local"):
        has_secret_access = bool(route_policy["credentials"] and route_policy["loader"])
        has_key_access = bool(
            route_policy["ssh_config"] and route_policy["identity_files"]
        )
        if not has_secret_access and not has_key_access:
            raise InfrastructureReliabilityError(
                f"route {route!r} must name the access material it actually uses: "
                "either its credentials and loader path, or its ssh config and "
                "identity files (names and paths only, never values)"
            )
    # Every prepared action checks the route's local access materials, so a
    # missing key or an unreadable loader is a preparation failure rather than
    # a surprise at mutation time.
    infrastructure_reliability_policy._assert_route_materials(route, route_policy)
    infrastructure_reliability_policy._assert_operation_bindings(route, route_policy, operation)
    fields["operation"] = str(operation or "").strip()
    snapshot = infrastructure_reliability_policy._plan_policy_snapshot(route_policy)
    if route_policy["access_mode"] == "local":
        fields["local_policy_digest"] = _sha(json.dumps(snapshot, sort_keys=True, separators=(",", ":")))
    plan_digest = _sha(json.dumps(fields, sort_keys=True, separators=(",", ":")))
    payload = {
        **fields,
        "plan_digest": plan_digest,
        "prepared_run_id": run_id,
        "policy": snapshot,
    }
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        kb._append_event(conn, task_id, EVENT_PREPARED, payload, run_id=run_id)
    return payload


def record_checkpoint(
    conn, task_id: str, note: str, *, expected_run_id: Optional[int] = None
) -> dict[str, Any]:
    plan = latest_plan(conn, task_id)
    if plan is None:
        raise InfrastructureReliabilityError(
            "prepare the infrastructure action before recording a checkpoint"
        )
    run_id = _current_run(conn, task_id)
    if expected_run_id is not None and run_id != int(expected_run_id):
        raise InfrastructureReliabilityError(
            "stale worker run cannot checkpoint this task"
        )
    payload = {
        "plan_digest": plan["plan_digest"],
        "owner_task_id": task_id,
        "run_id": run_id,
        "note": _redact(note),
    }
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        kb._append_event(conn, task_id, EVENT_CHECKPOINT, payload, run_id=run_id)
    return payload


def record_blocked(conn, task_id: str, phase: str, reason: str) -> None:
    from hermes_cli import kanban_db as kb

    payload = {"phase": phase, "reason": _redact(reason)}
    try:
        with kb.write_txn(conn):
            kb._append_event(
                conn,
                task_id,
                EVENT_BLOCKED,
                payload,
                run_id=_current_run(conn, task_id),
            )
    except Exception:  # pragma: no cover - auditing must never mask the block
        logger.exception("Could not record infrastructure admission block")


# ---------------------------------------------------------------------------
# probe results, approval binding, mutation accounting
# ---------------------------------------------------------------------------


def unresolved_mutation(
    conn, task_id: str, plan_digest: str
) -> Optional[dict[str, Any]]:
    """Return the started attempt whose real outcome is still unknown."""
    starts = _event_rows(conn, task_id, (EVENT_STARTED,))
    # A reconciliation recorded when no attempt was open carries no attempt
    # id; it settles nothing and must not join this set as a null.
    settled = {
        row["payload"].get("attempt_id")
        for row in _event_rows(conn, task_id, (EVENT_FINISHED, EVENT_RECONCILED))
        if row["payload"].get("attempt_id")
    }
    for row in reversed(starts):
        payload = row["payload"]
        if (
            payload.get("plan_digest") == plan_digest
            and payload.get("attempt_id") not in settled
        ):
            return dict(payload)
    return None


def reconciled_state(conn, task_id: str, plan_digest: str) -> Optional[str]:
    """Return the last reconciled desired-state verdict for this action."""
    for row in reversed(_event_rows(conn, task_id, (EVENT_RECONCILED,))):
        if row["payload"].get("plan_digest") == plan_digest:
            return str(row["payload"].get("state") or "")
    return None


def attempt_count(conn, task_id: str, plan_digest: str) -> int:
    return sum(
        1
        for row in _event_rows(conn, task_id, (EVENT_STARTED,))
        if row["payload"].get("plan_digest") == plan_digest
    )


def find_live_approval(conn, task_id: str, command: str) -> Optional[dict[str, Any]]:
    """Return an unconsumed, unexpired approval bound to this exact command."""
    plan = latest_plan(conn, task_id)
    if plan is None:
        return None
    command_digest = _sha(command)
    consumed = {
        row["payload"].get("approval_id")
        for row in _event_rows(conn, task_id, (EVENT_STARTED,))
    }
    now = int(time.time())
    for row in reversed(_event_rows(conn, task_id, (EVENT_APPROVED,))):
        payload = row["payload"]
        if payload.get("plan_digest") != plan["plan_digest"]:
            continue
        if payload.get("command_digest") != command_digest:
            continue
        if payload.get("approval_id") in consumed:
            continue
        if int(payload.get("expires_at") or 0) < now:
            continue
        if payload.get("authority") == "delegated_task_authorization":
            from hermes_cli.infrastructure_delegation import valid
            if not valid(conn, task_id, payload):
                continue
        return dict(payload)
    return None


def bind_approval(
    conn, task_id: str, command: str, *, decision: Mapping[str, Any]
) -> dict[str, Any]:
    """Bind a decision the existing approval authority already made.

    No authorization is minted here. ``decision`` must carry the authority's
    own ``decision_id`` and its explicit ``user_approved`` verdict. Re-delivery
    of the same decision is idempotent; a decision that was already consumed by
    an attempt can never authorize a second one.
    """
    classification = classify_command(conn, task_id, command)
    if classification.kind != "mutation" or classification.plan is None:
        raise InfrastructureReliabilityError(
            classification.reason or "approval does not match a prepared route mutation"
        )
    if not decision.get("user_approved"):
        raise InfrastructureReliabilityError(
            "only an explicit human decision from the existing approval authority can "
            "authorize an infrastructure mutation"
        )
    if decision.get("choice") != "once":
        raise InfrastructureReliabilityError(
            "an infrastructure mutation requires one-action approval, not a broader scope"
        )
    decision_id = str(decision.get("decision_id") or "").strip()
    if not decision_id:
        raise InfrastructureReliabilityError(
            "the approval authority did not return a decision id to bind"
        )
    plan = classification.plan
    command_digest = _sha(command)
    consumed = {
        row["payload"].get("approval_id")
        for row in _event_rows(conn, task_id, (EVENT_STARTED,))
    }
    for row in _event_rows(conn, task_id, (EVENT_APPROVED,)):
        payload = row["payload"]
        if payload.get("decision_id") != decision_id:
            continue
        if payload.get("approval_id") in consumed:
            raise InfrastructureReliabilityError(
                "that human decision was already consumed by an attempt; a repeat "
                "needs a new decision from the approval authority, not a redelivery"
            )
        if (
            payload.get("plan_digest") != plan["plan_digest"]
            or payload.get("command_digest") != command_digest
        ):
            raise InfrastructureReliabilityError(
                "that decision is bound to a different action or command"
            )
        return dict(payload)
    now = int(time.time())
    ttl = int(
        (plan.get("policy") or {}).get("approval_ttl_seconds")
        or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
    )
    payload = {
        "approval_id": _sha(
            f"{task_id}:{plan['plan_digest']}:{command_digest}:{decision_id}"
        ),
        "decision_id": decision_id,
        "authority": str(decision.get("authority") or "hermes_approval_gate"),
        "pattern_key": str(decision.get("pattern_key") or ""),
        "choice": str(decision.get("choice") or ""),
        "session_key": str(decision.get("session_key") or ""),
        "plan_digest": plan["plan_digest"],
        "command_digest": command_digest,
        "route": plan.get("route"),
        "target": plan.get("target"),
        "granted_at": now,
        "expires_at": now + ttl,
        "scope": "one_action",
    }
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        for row in _event_rows(conn, task_id, (EVENT_APPROVED,)):
            if row["payload"].get("decision_id") == decision_id:
                return dict(row["payload"])
        kb._append_event(
            conn, task_id, EVENT_APPROVED, payload, run_id=_current_run(conn, task_id)
        )
    return payload


def begin_mutation(
    conn,
    task_id: str,
    command: str,
    *,
    backend: str,
    expected_run_id: Optional[int] = None,
    before_begin=None,
) -> dict[str, Any]:
    """Consume one exact approval and open an attempt, atomically."""
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        classification = classify_command(conn, task_id, command)
        if classification.kind != "mutation" or classification.plan is None:
            raise InfrastructureReliabilityError(
                classification.reason
                or "command is not a mapped mutation for the prepared route"
            )
        plan = classification.plan
        infrastructure_reliability_policy._assert_plan_access(
            plan, infrastructure_reliability_policy.load_policy()["routes"], backend=backend)
        run_id = _current_run(conn, task_id)
        if expected_run_id is not None and run_id != int(expected_run_id):
            raise InfrastructureReliabilityError(
                "stale worker run cannot start this mutation"
            )
        ok, reason = infrastructure_reliability_evidence._required_probes_fresh(conn, task_id, plan)
        if not ok:
            raise InfrastructureReliabilityError(reason)
        pending = unresolved_mutation(conn, task_id, plan["plan_digest"])
        if pending is not None:
            raise InfrastructureReliabilityError(
                "a prior attempt has no known outcome. Run the configured primary "
                "readback: 'applied' forbids a repeat, 'absent' permits one new "
                "attempt under a new human decision"
            )
        state = reconciled_state(conn, task_id, plan["plan_digest"])
        if state == "applied":
            raise InfrastructureReliabilityError(
                "the primary readback shows this action is already applied; "
                "do not run it again"
            )
        max_attempts = int(
            (plan.get("policy") or {}).get("max_attempts") or DEFAULT_MAX_ATTEMPTS
        )
        attempts = attempt_count(conn, task_id, plan["plan_digest"])
        if attempts >= max_attempts:
            raise InfrastructureReliabilityError(
                f"attempt budget for this action is exhausted ({attempts}/{max_attempts}); "
                "block the task for a human decision instead of retrying"
            )
        approval = find_live_approval(conn, task_id, command)
        if approval is None:
            raise InfrastructureReliabilityError(
                "this mutation needs an unconsumed, unexpired exact approval bound to "
                "the current action and command"
            )
        if before_begin is not None:
            before_begin()
        payload = {
            "attempt_id": _sha(
                f"attempt:{approval['approval_id']}:{attempts}:{run_id}"
            ),
            "attempt_number": attempts + 1,
            "approval_id": approval["approval_id"],
            "decision_id": approval.get("decision_id"),
            "plan_digest": plan["plan_digest"],
            "command_digest": _sha(command),
            "route": plan.get("route"),
            "target": plan.get("target"),
            "target_context": plan.get("target_context"),
            "backend": backend,
            "owner_task_id": task_id,
            "run_id": run_id,
            "started_at": int(time.time()),
        }
        kb._append_event(conn, task_id, EVENT_STARTED, payload, run_id=run_id)
    return payload


# ---------------------------------------------------------------------------
# cross-process approval handoff
#
# A Kanban worker runs detached, with no TTY and no gateway callback in its
# memory, so it cannot obtain a human decision inline.  What it can do is write
# one durable request row into the same ``task_events`` table it already uses,
# park its own task through a supported Kanban transition, and exit.  Chief's
# existing notifier loop delivers that request over the subscription that
# already owns the task; chief's existing authenticated ``/approve`` records
# the answer.  Authority is unchanged: the worker asks, chief relays, the human
# decides, and this module only binds what the human already decided.
# ---------------------------------------------------------------------------


class InfrastructureApprovalPending(InfrastructureReliabilityError):
    """A durable approval request is open; this process must stop and exit."""

    def __init__(self, request: Mapping[str, Any], message: str):
        super().__init__(message)
        self.request = dict(request)


def owning_subscriptions(conn, task_id: str) -> list[dict[str, Any]]:
    """Return the notification subscriptions that own this task's delivery."""
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_notify as kbn

    return list(kbn.list_notify_subs(conn, task_id))


def request_id_for(
    task_id: str,
    plan_digest: str,
    command_digest: str,
    attempts: int,
    generation: int = 0,
) -> str:
    """Return the stable id for this exact task/plan/command/attempt request.

    A worker that starts over, is killed and respawned, or is replaced by a
    fresh run recomputes the same id, so it re-reads one pending record rather
    than asking the human a second time for the same action.

    ``generation`` advances only when a previous request for the very same
    action expired with no answer.  Without it an unanswered card would block
    that action forever, because the id could never differ.  A generation is
    not an approval: the new request still has to be delivered and answered.
    """
    base = f"infra-approval:{task_id}:{plan_digest}:{command_digest}:{int(attempts)}"
    if int(generation) > 0:
        base = f"{base}:g{int(generation)}"
    return _sha(base)


def approval_generation(
    conn, task_id: str, plan_digest: str, command_digest: str, attempts: int
) -> int:
    """Return the generation a fresh request for this exact action must use.

    Counts the requests for this action that expired with no decision.  A
    decided request — approved or refused — never advances the generation, so a
    refusal can never quietly reappear as a new question.
    """
    generation = 0
    while generation < _MAX_APPROVAL_GENERATIONS:
        rid = request_id_for(task_id, plan_digest, command_digest, attempts, generation)
        existing = find_approval_request(conn, task_id, rid)
        if existing is None or not existing.get("expired"):
            return generation
        generation += 1
    raise InfrastructureReliabilityError(
        "every approval request for this action expired unanswered "
        f"({_MAX_APPROVAL_GENERATIONS} times). Block the task for a human decision "
        "instead of asking again"
    )


def approval_requests(conn, task_id: str) -> list[dict[str, Any]]:
    """Return every durable request for this task with its live state."""
    decisions = infrastructure_reliability_approval_helpers._decisions(conn, task_id)
    deliveries = infrastructure_reliability_approval_helpers._delivery_state(conn, task_id)
    resume_rows = _event_rows(
        conn, task_id, (EVENT_APPROVAL_RESUMED, EVENT_APPROVAL_RESUME_FAILED)
    )
    resume_state: dict[str, dict[str, Any]] = {}
    for row in resume_rows:
        rid = str(row["payload"].get("request_id") or "")
        if rid:
            resume_state[rid] = dict(row["payload"], kind=row["kind"])
    now = int(time.time())
    out: list[dict[str, Any]] = []
    for row in infrastructure_reliability_approval_helpers._requests(conn, task_id):
        payload = dict(row["payload"])
        rid = str(payload.get("request_id") or "")
        decision = decisions.get(rid)
        delivery = deliveries.get(rid) or {
            "attempts": 0,
            "delivered_at": None,
            "last_attempt_at": 0,
            "last_error": None,
            "destination": None,
        }
        expires_at = int(payload.get("expires_at") or 0)
        payload.update({
            "event_id": row["id"],
            "decision": decision,
            "resume": resume_state.get(rid),
            "delivery": delivery,
            "expired": bool(expires_at and expires_at < now and decision is None),
            "pending": decision is None and not (expires_at and expires_at < now),
        })
        out.append(payload)
    return out


def pending_approval_requests(conn, task_id: str) -> list[dict[str, Any]]:
    """Return the requests still waiting for a human answer."""
    return [item for item in approval_requests(conn, task_id) if item["pending"]]


def find_approval_request(
    conn, task_id: str, request_id: str
) -> Optional[dict[str, Any]]:
    for item in approval_requests(conn, task_id):
        if item.get("request_id") == request_id:
            return item
    return None


def delivery_due_at(request: Mapping[str, Any]) -> int:
    """Return the epoch second chief may next attempt delivery of a request."""
    delivery = dict(request.get("delivery") or {})
    attempts = int(delivery.get("attempts") or 0)
    if attempts == 0:
        return int(request.get("requested_at") or 0)
    index = min(attempts, len(_DELIVERY_BACKOFF_SECONDS) - 1)
    return int(delivery.get("last_attempt_at") or 0) + _DELIVERY_BACKOFF_SECONDS[index]


def delivery_is_due(request: Mapping[str, Any], *, now: Optional[int] = None) -> bool:
    """Whether an undelivered request is due for another send attempt.

    A delivered request is never re-sent on a schedule.  A request whose
    attempt budget is exhausted stops being re-sent too — it stays pending and
    visible, because losing the human is never a reason to grant permission.
    """
    delivery = dict(request.get("delivery") or {})
    if delivery.get("delivered_at"):
        return False
    if int(delivery.get("attempts") or 0) >= MAX_DELIVERY_ATTEMPTS:
        return False
    return int(now if now is not None else time.time()) >= delivery_due_at(request)


def open_approval_request(
    conn,
    task_id: str,
    command: str,
    *,
    expected_run_id: Optional[int] = None,
    backend: str = "",
) -> dict[str, Any]:
    """Record one durable request for a human decision on this exact command.

    Every runnability condition ``begin_mutation`` enforces is checked first,
    so a human is only ever asked about an action that could actually run.  A
    task with no notification subscription has no human to ask: that raises a
    named blocker instead of silently granting anything.

    Re-entrant by construction — the same task, plan, command, and attempt
    number yield the same request id, so a restarted worker re-reads the one
    pending record rather than asking twice.
    """
    from hermes_cli import kanban_db as kb

    classification = classify_command(conn, task_id, command)
    if classification.kind != "mutation" or classification.plan is None:
        raise InfrastructureReliabilityError(
            classification.reason
            or "command is not a mapped mutation for the prepared route"
        )
    plan = classification.plan
    run_id = _current_run(conn, task_id)
    if expected_run_id is not None and run_id != int(expected_run_id):
        raise InfrastructureReliabilityError(
            "stale worker run cannot request approval for this mutation"
        )
    ok, reason = infrastructure_reliability_evidence._required_probes_fresh(conn, task_id, plan)
    if not ok:
        raise InfrastructureReliabilityError(reason)
    if unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None:
        raise InfrastructureReliabilityError(
            "a prior attempt has no known outcome. Run the configured primary "
            "readback before asking for another decision"
        )
    if reconciled_state(conn, task_id, plan["plan_digest"]) == "applied":
        raise InfrastructureReliabilityError(
            "the primary readback shows this action is already applied; "
            "do not ask for approval to run it again"
        )
    policy = dict(plan.get("policy") or {})
    max_attempts = int(policy.get("max_attempts") or DEFAULT_MAX_ATTEMPTS)
    attempts = attempt_count(conn, task_id, plan["plan_digest"])
    if attempts >= max_attempts:
        raise InfrastructureReliabilityError(
            f"attempt budget for this action is exhausted ({attempts}/{max_attempts}); "
            "block the task for a human decision instead of asking again"
        )

    command_digest = _sha(command)
    generation = approval_generation(
        conn, task_id, plan["plan_digest"], command_digest, attempts
    )
    request_id = request_id_for(
        task_id, plan["plan_digest"], command_digest, attempts, generation
    )
    existing = find_approval_request(conn, task_id, request_id)
    if existing is not None and (existing["pending"] or existing.get("decision")):
        # A decided request is returned as it stands. A refusal must surface as
        # a refusal, never as a fresh question to the same human.
        return existing

    subs = owning_subscriptions(conn, task_id)
    if not subs:
        raise InfrastructureReliabilityError(
            "no notification subscription owns this task, so there is no human to "
            "ask and no channel to ask on. Subscribe the operator's chat to this "
            "task before an enrolled mutation can be authorized"
        )
    # Deterministic pick so a restart addresses the same destination: the
    # subscription whose identity sorts first. Chief owns the credentials for
    # whichever profile that row names; this module never resolves an adapter.
    sub = min(
        subs, key=lambda row: json.dumps(infrastructure_reliability_approval_helpers._subscription_identity(row), sort_keys=True)
    )
    identity = infrastructure_reliability_approval_helpers._subscription_identity(sub)
    if not identity["platform"] or not identity["chat_id"]:
        raise InfrastructureReliabilityError(
            "the subscription that owns this task names no delivery destination, so "
            "the approval request cannot reach a human"
        )
    if not identity["notifier_profile"]:
        raise InfrastructureReliabilityError(
            "the subscription that owns this task names no notifier profile, so no "
            "gateway can prove it owns the credentials for that destination"
        )
    if not (identity["user_id"] or identity["user_id_alt"]):
        raise InfrastructureReliabilityError(
            "the subscription that owns this task names no subscriber identity, so a "
            "reply could not be proved to come from the human who was asked. Record "
            "the operator's user id on the subscription before an enrolled mutation "
            "can be authorized"
        )

    now = int(time.time())
    ttl = int(
        policy.get("approval_request_ttl_seconds")
        or DEFAULT_APPROVAL_REQUEST_TTL_SECONDS
    )
    payload = {
        "request_id": request_id,
        "owner_task_id": task_id,
        "plan_digest": plan["plan_digest"],
        "command_digest": command_digest,
        "route": plan.get("route"),
        "target": plan.get("target"),
        "target_context": plan.get("target_context"),
        "candidate": plan.get("candidate"),
        "intent": _redact(plan.get("intent") or ""),
        "operation": plan.get("operation") or "",
        "backend": str(backend or ""),
        # Display only. Redacted and capped; the exact command is proved by
        # ``command_digest``, never reconstructed from this string.
        "command_display": _redact(command),
        "attempt_number": attempts + 1,
        "max_attempts": max_attempts,
        "generation": generation,
        "supersedes": (
            request_id_for(
                task_id, plan["plan_digest"], command_digest, attempts, generation - 1
            )
            if generation > 0
            else ""
        ),
        "scope": "once",
        "run_id": run_id,
        "requested_at": now,
        "expires_at": now + ttl,
        "decision_ttl_seconds": int(
            policy.get("approval_ttl_seconds") or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "subscription": identity,
    }
    with kb.write_txn(conn):
        for row in infrastructure_reliability_approval_helpers._requests(conn, task_id):
            if row["payload"].get("request_id") == request_id:
                return find_approval_request(conn, task_id, request_id) or dict(
                    row["payload"]
                )
        kb._append_event(
            conn, task_id, EVENT_APPROVAL_REQUESTED, payload, run_id=run_id
        )
    return find_approval_request(conn, task_id, request_id) or payload


def park_task_for_approval(conn, task_id: str, request: Mapping[str, Any]) -> bool:
    """Park the task through the supported block transition and end its run.

    ``block_task`` is the existing "waiting on a human" transition: it clears
    the claim, closes the run (so the exiting worker's run can no longer write
    anything), and takes the task out of the dispatcher's ready set, so nothing
    spins on it and nothing discards it.  Called after the request is durable,
    so a crash in between leaves a pending request on a task the dispatcher
    reclaims — which re-derives the same request id rather than a second ask.
    """
    from hermes_cli import kanban_db as kb

    reason = (
        f"waiting for infrastructure approval request {request.get('request_id')} "
        f"({request.get('route')} → {request.get('target')})"
    )
    # The run to fence is the one asking now, not the one recorded when the
    # request was first written: a replacement worker re-reads the same pending
    # request under a new run and still has to park itself.
    request_id = str(request.get("request_id") or "")
    prior_same_block = any(
        row["kind"] == "blocked"
        and request_id in str(row["payload"].get("reason") or "")
        for row in _event_rows(conn, task_id, ("blocked",))
    )
    if not prior_same_block:
        return bool(
            kb.block_task(
                conn,
                task_id,
                reason=reason,
                kind="needs_input",
                expected_run_id=_current_run(conn, task_id),
            )
        )

    # Re-parking the *same still-pending request* after a replacement worker
    # was dispatched is not a second human blocker.  Preserve the loop-breaker
    # count and close only this worker's run; otherwise the generic recurrence
    # guard routes a single durable question to triage on its first restart.
    run_id = _current_run(conn, task_id)
    with kb.write_txn(conn):
        cur = conn.execute(
            "UPDATE tasks SET status = 'blocked', claim_lock = NULL, "
            "claim_expires = NULL, worker_pid = NULL, block_kind = 'needs_input' "
            "WHERE id = ? AND status IN ('running', 'ready') "
            "AND current_run_id = ?",
            (task_id, run_id),
        )
        if cur.rowcount != 1:
            return False
        ended_run = kb._end_run(
            conn, task_id, outcome="blocked", status="blocked", summary=reason
        )
        kb._append_event(
            conn,
            task_id,
            "blocked",
            {
                "reason": reason,
                "kind": "needs_input",
                "recurrences": 1,
                "source_status": "ready",
                "durable_request_repark": True,
            },
            run_id=ended_run,
        )
    return True


def record_delivery_attempt(
    conn,
    task_id: str,
    request_id: str,
    *,
    ok: bool,
    destination: str = "",
    error: str = "",
) -> None:
    """Record that chief tried to deliver one request, and how it went.

    Delivery state is per request, not per notifier cursor: a gateway that
    crashes before sending, after sending, or before recording the send finds
    the same pending request on its next tick.  Re-sending one card is
    acceptable; the mutation behind it still runs at most once.
    """
    from hermes_cli import kanban_db as kb

    kind = EVENT_APPROVAL_DELIVERED if ok else EVENT_APPROVAL_DELIVERY_FAILED
    payload: dict[str, Any] = {
        "request_id": str(request_id),
        "destination": _redact(destination) if destination else "",
    }
    if not ok:
        payload["error"] = _redact(error or "delivery failed")
    with kb.write_txn(conn):
        kb._append_event(
            conn, task_id, kind, payload, run_id=_current_run(conn, task_id)
        )


def principal_owns_request(
    request: Mapping[str, Any],
    *,
    platform: str,
    chat_id: str,
    thread_id: str = "",
    user_id: str = "",
    user_id_alt: str = "",
    notifier_profile: str = "",
) -> tuple[bool, str]:
    """Whether this authenticated principal owns the request's destination.

    The card was delivered to exactly one platform, chat, thread, and notifier
    profile.  An answer from anywhere else is another person, another channel,
    or another gateway, and is refused by name rather than silently ignored.
    """
    wanted = dict(request.get("subscription") or {})
    if str(platform or "").strip().casefold() != wanted.get("platform"):
        return False, "that decision came from a different platform than the request"
    if str(chat_id or "") != wanted.get("chat_id"):
        return False, "that decision came from a different chat than the request"
    if str(thread_id or "") != (wanted.get("thread_id") or ""):
        return False, "that decision came from a different thread than the request"
    if str(notifier_profile or "") != (wanted.get("notifier_profile") or ""):
        return False, (
            "that decision was routed through a different notifier profile than the "
            "one that owns this request"
        )
    expected_user = wanted.get("user_id") or ""
    expected_alt = wanted.get("user_id_alt") or ""
    allowed = {expected_user, expected_alt} - {""}
    if not allowed:
        # No subscriber identity was recorded, so no reply can be proved to come
        # from the person who was asked. Anonymity is refused, never widened.
        return False, (
            "this request names no subscriber identity, so no reply to it can be "
            "proved to come from the human who was asked"
        )
    given = {str(user_id or ""), str(user_id_alt or "")} - {""}
    if not given:
        return False, "that decision carried no user identity"
    if not (given & allowed):
        return False, "that decision came from a different user than the subscriber"
    return True, ""


def decide_approval_request(
    conn,
    task_id: str,
    request_id: str,
    *,
    approve: bool,
    principal: Mapping[str, Any],
    choice: str = "once",
    reason: str = "",
) -> dict[str, Any]:
    """Record one authenticated human decision against one exact request.

    The decision and, when it is a grant, the binding it authorizes are written
    in a single Kanban transaction, so a reader never sees a decision without
    its binding or a binding without its decision.  Re-delivery of the same
    answer returns the recorded one unchanged; a rejected answer consumes
    nothing.
    """
    from hermes_cli import kanban_db as kb

    if str(choice or "once").strip().casefold() != "once":
        raise InfrastructureReliabilityError(
            "an infrastructure decision is once only; 'session' and 'always' cannot "
            "widen it to a later action"
        )
    decision_payload: dict[str, Any]
    with kb.write_txn(conn):
        # Every authorization check, including the idempotent replay path, is
        # made after BEGIN IMMEDIATE.  A concurrent plan/subscription/decision
        # writer therefore cannot change the meaning between check and commit.
        request = find_approval_request(conn, task_id, request_id)
        if request is None:
            raise InfrastructureReliabilityError(
                f"no infrastructure approval request {request_id!r} on this task"
            )
        if request["expired"]:
            raise InfrastructureReliabilityError(
                "that approval request expired before it was answered; the worker must "
                "re-establish its evidence and ask again"
            )
        ok, why = principal_owns_request(
            request,
            platform=str(principal.get("platform") or ""),
            chat_id=str(principal.get("chat_id") or ""),
            thread_id=str(principal.get("thread_id") or ""),
            user_id=str(principal.get("user_id") or ""),
            user_id_alt=str(principal.get("user_id_alt") or ""),
            notifier_profile=str(principal.get("notifier_profile") or ""),
        )
        if not ok:
            raise InfrastructureReliabilityError(why)
        if infrastructure_reliability_approval_helpers._matching_subscription(conn, task_id, request) is None:
            raise InfrastructureReliabilityError(
                "the subscription this request was addressed to no longer exists, so "
                "its ownership can no longer be checked"
            )
        plan = latest_plan(conn, task_id)
        if plan is None or plan.get("plan_digest") != request.get("plan_digest"):
            raise InfrastructureReliabilityError(
                "the prepared action changed after this request was sent; the decision "
                "would not describe what would run"
            )
        recorded = request.get("decision")
        if recorded is not None:
            if bool(recorded.get("approved")) == bool(approve):
                return dict(recorded)
            raise InfrastructureReliabilityError(
                "that request already carries the opposite decision; it cannot be changed"
            )

        now = int(time.time())
        decision_payload = {
            "request_id": request_id,
            "decision_id": request_id,
            "approved": bool(approve),
            "choice": "once",
            "scope": "one_action",
            "plan_digest": request.get("plan_digest"),
            "command_digest": request.get("command_digest"),
            "route": request.get("route"),
            "target": request.get("target"),
            "authority": "gateway_authenticated_human",
            "principal": {
                "platform": str(principal.get("platform") or "").strip().casefold(),
                "chat_id": str(principal.get("chat_id") or ""),
                "thread_id": str(principal.get("thread_id") or ""),
                "user_id": str(principal.get("user_id") or ""),
                "user_id_alt": str(principal.get("user_id_alt") or ""),
                "notifier_profile": str(principal.get("notifier_profile") or ""),
            },
            "reason": _redact(reason) if reason else "",
            "decided_at": now,
        }
        binding: Optional[dict[str, Any]] = None
        if approve:
            ttl = int(
                request.get("decision_ttl_seconds") or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
            )
            binding = {
                "approval_id": _sha(
                    f"{task_id}:{request['plan_digest']}:{request['command_digest']}:{request_id}"
                ),
                "decision_id": request_id,
                "authority": "gateway_authenticated_human",
                "pattern_key": f"infrastructure:{request_id}",
                "choice": "once",
                "session_key": "",
                "plan_digest": request.get("plan_digest"),
                "command_digest": request.get("command_digest"),
                "route": request.get("route"),
                "target": request.get("target"),
                "granted_at": now,
                "expires_at": now + ttl,
                "scope": "one_action",
                "request_id": request_id,
            }
        kb._append_event(conn, task_id, EVENT_APPROVAL_DECIDED, decision_payload)
        if binding is not None:
            kb._append_event(conn, task_id, EVENT_APPROVED, binding)
    return decision_payload


def locate_approval_request(request_id: str) -> Optional[dict[str, Any]]:
    """Find the board and task that own one request id.

    An inbound decision names only the request id, so the board is derived
    here rather than taken from the message.  A caller cannot point a decision
    at a board of its choosing.
    """
    from hermes_cli import kanban_db as kb
    from hermes_cli import kanban_db_connect as kbc

    rid = str(request_id or "").strip()
    if not rid:
        return None
    try:
        boards = kb.list_boards(include_archived=False)
    except Exception:
        logger.exception("Could not enumerate approval boards")
        boards = [kb.read_board_metadata(kb.DEFAULT_BOARD)]
    seen: set[str] = set()
    for meta in boards:
        slug = meta.get("slug") or kb.DEFAULT_BOARD
        try:
            resolved = str(kb.kanban_db_path(slug).resolve())
        except Exception:
            logger.exception("Could not resolve approval board")
            resolved = f"slug:{slug}"
        if resolved in seen:
            continue
        seen.add(resolved)
        try:
            conn = kbc.connect(board=slug)
        except Exception:
            logger.exception("Could not open approval board")
            continue
        try:
            row = conn.execute(
                "SELECT task_id FROM task_events WHERE kind = ? AND payload LIKE ? "
                "ORDER BY id ASC LIMIT 1",
                (EVENT_APPROVAL_REQUESTED, f"%{rid}%"),
            ).fetchone()
            if row is None:
                continue
            task_id = str(row["task_id"])
            request = find_approval_request(conn, task_id, rid)
            if request is None:
                continue
            return {"board": slug, "task_id": task_id, "request": request}
        finally:
            conn.close()
    return None


def resume_after_decision(conn, task_id: str, request_id: str) -> tuple[bool, str]:
    """Return the task to the dispatcher, but only from its own approval block.

    Clears exactly the block this request created.  A task that was re-blocked
    for something else, re-claimed by a live worker, or routed to triage is
    left alone: a granted approval is permission to run one command, not
    permission to overrule the board.
    """
    from hermes_cli import kanban_db as kb

    def fail(reason: str, *, durable: bool = False) -> tuple[bool, str]:
        if durable:
            kb._append_event(
                conn,
                task_id,
                EVENT_APPROVAL_RESUME_FAILED,
                {
                    "request_id": request_id,
                    "reason": _redact(reason),
                    "retryable": True,
                },
            )
        return False, reason

    with kb.write_txn(conn):
        request = find_approval_request(conn, task_id, request_id)
        if request is None:
            return fail("approval request no longer exists")
        decision = request.get("decision") or {}
        if not decision.get("approved"):
            return fail("request has no approved decision")
        plan = latest_plan(conn, task_id)
        if plan is None or plan.get("plan_digest") != request.get("plan_digest"):
            return fail("the approved request no longer matches the current plan")
        bindings = [
            row["payload"]
            for row in _event_rows(conn, task_id, (EVENT_APPROVED,))
            if row["payload"].get("request_id") == request_id
            and row["payload"].get("plan_digest") == request.get("plan_digest")
            and row["payload"].get("command_digest") == request.get("command_digest")
        ]
        if not bindings or int(bindings[-1].get("expires_at") or 0) < int(time.time()):
            return fail("the exact approved decision is missing or expired")
        if (request.get("resume") or {}).get("kind") == EVENT_APPROVAL_RESUMED:
            return True, "already resumed"

        row = conn.execute(
            "SELECT status, claim_lock, current_run_id FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if row is None:
            return fail("task no longer exists")
        status = str(row["status"])
        latest = infrastructure_reliability_approval_helpers._latest_block_event(conn, task_id)
        mine = (
            latest is not None
            and latest["kind"] == "blocked"
            and request_id in str(latest["payload"].get("reason") or "")
        )
        if status == "triage":
            return fail(
                "the board's repeated-block limit routed this task to triage; clear it "
                "there and the granted approval still applies to the same action"
            )
        if (
            status != "blocked"
            or row["claim_lock"] is not None
            or row["current_run_id"] is not None
        ):
            return fail(
                f"task is {status}, or has an active claim, not safely parked on this approval",
                durable=True,
            )
        if not mine:
            return fail("the task is blocked for a different reason than this request")

        landing = kb._landing_status_after_parents(conn, task_id)
        cur = conn.execute(
            "UPDATE tasks SET status = ?, current_run_id = NULL, "
            "consecutive_failures = 0, last_failure_error = NULL "
            "WHERE id = ? AND status = 'blocked' AND claim_lock IS NULL "
            "AND current_run_id IS NULL",
            (landing, task_id),
        )
        if cur.rowcount != 1:
            return fail(
                "the task changed while the approval wake was applied", durable=True
            )
        kb._append_event(conn, task_id, "unblocked", {"status": landing})
        kb._append_event(
            conn,
            task_id,
            EVENT_APPROVAL_RESUMED,
            {
                "request_id": request_id,
                "decision_id": decision.get("decision_id"),
                "plan_digest": request.get("plan_digest"),
                "status": landing,
                "resumed_at": int(time.time()),
            },
        )
        return True, ""


def resume_after_expiry(conn, task_id: str, request_id: str) -> tuple[bool, str]:
    """Release only an expired, unanswered request's precise parked block."""
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        request = find_approval_request(conn, task_id, request_id)
        if request is None or not request.get("expired") or request.get("decision"):
            return False, "request is not expired and unanswered"
        plan = latest_plan(conn, task_id)
        if plan is None or plan.get("plan_digest") != request.get("plan_digest"):
            return False, "expired request no longer matches the current plan"
        latest = infrastructure_reliability_approval_helpers._latest_block_event(conn, task_id)
        row = conn.execute(
            "SELECT status, claim_lock, current_run_id FROM tasks WHERE id = ?",
            (task_id,),
        ).fetchone()
        if (
            row is None
            or row["status"] != "blocked"
            or row["claim_lock"] is not None
            or row["current_run_id"] is not None
            or latest is None
            or latest["kind"] != "blocked"
            or request_id not in str(latest["payload"].get("reason") or "")
        ):
            return False, "task is not safely parked on this expired request"
        landing = kb._landing_status_after_parents(conn, task_id)
        cur = conn.execute(
            "UPDATE tasks SET status = ?, consecutive_failures = 0, "
            "last_failure_error = NULL WHERE id = ? AND status = 'blocked' "
            "AND claim_lock IS NULL AND current_run_id IS NULL",
            (landing, task_id),
        )
        if cur.rowcount != 1:
            return False, "task changed while expired request was released"
        kb._append_event(
            conn,
            task_id,
            "unblocked",
            {
                "status": landing,
                "expired_approval_request": request_id,
            },
        )
        kb._append_event(
            conn,
            task_id,
            EVENT_APPROVAL_RESUME_FAILED,
            {
                "request_id": request_id,
                "reason": "request expired unanswered; evidence and a fresh request are required",
                "retryable": False,
                "expired": True,
            },
        )
        return True, "expired request released for fresh evidence"


# ---------------------------------------------------------------------------
# review / done admission
# ---------------------------------------------------------------------------


def validate_handoff(conn, task_id: str) -> tuple[bool, str]:
    """Decide whether this task may enter review or done."""
    from hermes_cli.kanban_local_artifact import validate_local_acceptance

    local = validate_local_acceptance(conn, task_id)
    if local is not None:
        return local
    try:
        applicable = applies_to_task(conn, task_id)
    except InfrastructureReliabilityError as exc:
        # The policy is unknown, so whether this task is enrolled is unknown
        # too. A task with no protocol history is exactly the case an
        # unreadable config could have unenrolled, so it is not safe to treat
        # "no history" as "not covered". Refuse the transition and name the
        # real cause; ordinary read-only work is unaffected, and `hermes kanban
        # block` still works.
        return False, (
            f"infrastructure protocol state cannot be evaluated ({exc}); fix the "
            "profile configuration and complete again, or block this task with "
            "that reason"
        )
    if not applicable:
        return True, ""

    plan_row = _latest_plan_row(conn, task_id)
    if plan_row is None:
        blocked = [
            row
            for row in _event_rows(conn, task_id, (EVENT_BLOCKED,))
            if row["payload"].get("phase") == "admission"
        ]
        if blocked:
            return False, (
                "an infrastructure mutation was attempted without a prepared action. "
                "Either prepare the action, run it, and attach its primary readback, "
                "or block this task with the real reason instead of closing it"
            )
        # Nothing was ever observed. A diagnostic or no-change conclusion is a
        # legitimate outcome, but it is still a claim about the live system and
        # needs a real reading to support it. Absence of an attempted mutation
        # is not evidence that no change was needed.
        return False, (
            "this infrastructure task has no recorded observation of the live "
            "system, so a completion claim — including 'no change needed' — is "
            "unverified. Run `hermes kanban prepare <task> --mode observe "
            "--route ... --target ... --candidate ... --intent ... "
            "--target-context ...`, then run that route's primary readback and "
            "complete again. If the route cannot be reached, block the task with "
            "that reason instead of closing it"
        )
    plan = dict(plan_row["payload"])

    digest = plan["plan_digest"]
    mode = str(plan.get("mode") or "mutate")
    mutations = [
        row
        for row in _event_rows(conn, task_id, (EVENT_STARTED, EVENT_FINISHED))
        if row["payload"].get("plan_digest") == digest
    ]
    latest_mutation_event = max((row["id"] for row in mutations), default=0)
    if mode == "observe":
        if mutations:
            return False, (
                "this action was prepared as observation-only but a mutation "
                "attempt was recorded against it; re-prepare it as a mutating "
                "action and prove its outcome"
            )
        # An observation still has to come from the right place with working
        # access, so the route's readiness probes apply here exactly as they
        # do before a mutation.
        ready, ready_reason = infrastructure_reliability_evidence._required_probes_fresh(conn, task_id, plan)
        if not ready:
            return False, (
                "an observation-only completion still needs this route's required "
                f"readiness probes: {ready_reason}"
            )
        floor_event = plan_row["id"]
    else:
        if not mutations:
            return False, (
                "a route action was prepared but never executed; run it, or "
                "re-prepare it with `--mode observe` if no change is needed, or "
                "block the task rather than closing it as done"
            )
        if unresolved_mutation(conn, task_id, digest) is not None:
            return False, (
                "the latest attempt has no known outcome; run the configured primary "
                "readback before any review or completion"
            )
        # Only a reconciliation taken *after* the latest mutation event speaks
        # for the current state; an older reading is handled by the evidence
        # ordering check below, which gives a more precise reason.
        settlements = [
            row
            for row in _event_rows(conn, task_id, (EVENT_RECONCILED,))
            if row["payload"].get("plan_digest") == digest
        ]
        if (
            settlements
            and settlements[-1]["id"] > latest_mutation_event
            and settlements[-1]["payload"].get("state") == "absent"
        ):
            return False, (
                "the primary readback reports the desired state is absent; the action "
                "did not take effect"
            )
        floor_event = max(plan_row["id"], latest_mutation_event)

    return infrastructure_reliability_evidence.validate_primary_receipt(
        conn, task_id, plan, digest, floor_event, mode)


# ---------------------------------------------------------------------------
# worker context and status
# ---------------------------------------------------------------------------


def status_snapshot(conn, task_id: str) -> dict[str, Any]:
    try:
        applicable = applies_to_task(conn, task_id)
        config_error = None
    except InfrastructureReliabilityError as exc:
        applicable = None
        config_error = str(exc)
    plan = latest_plan(conn, task_id)
    digest = plan["plan_digest"] if plan else None
    ready, reason = validate_handoff(conn, task_id)
    return {
        "task_id": task_id,
        "applicable": applicable,
        "enrolled": is_enrolled(conn, task_id),
        "config_error": config_error,
        "prepared": bool(plan),
        "mode": (str(plan.get("mode") or "mutate") if plan else None),
        "route": plan.get("route") if plan else None,
        "target": plan.get("target") if plan else None,
        "candidate": plan.get("candidate") if plan else None,
        "target_context": plan.get("target_context") if plan else None,
        "operation": (plan.get("operation") or None) if plan else None,
        "plan_digest": digest,
        "attempts": attempt_count(conn, task_id, digest) if digest else 0,
        "unknown_outcome": bool(unresolved_mutation(conn, task_id, digest))
        if digest
        else False,
        "reconciled_state": reconciled_state(conn, task_id, digest) if digest else None,
        "handoff_ready": ready,
        "blocker": reason or None,
        "pending_approval_requests": [
            {
                "request_id": item["request_id"],
                "route": item.get("route"),
                "target": item.get("target"),
                "attempt_number": item.get("attempt_number"),
                "expires_at": item.get("expires_at"),
                "delivered": bool((item.get("delivery") or {}).get("delivered_at")),
                "delivery_attempts": int(
                    (item.get("delivery") or {}).get("attempts") or 0
                ),
                "delivery_error": (item.get("delivery") or {}).get("last_error"),
            }
            for item in pending_approval_requests(conn, task_id)
        ],
    }
