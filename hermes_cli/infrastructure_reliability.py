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
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional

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
    except Exception:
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


def _parse_cutoff(raw: Any) -> int:
    if raw is None or raw == "":
        return 0
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return int(raw)
    text = str(raw).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InfrastructureReliabilityError(
            "kanban.infrastructure_reliability.adoption_cutoff must be an "
            "ISO-8601 timestamp or a unix epoch integer"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return int(parsed.timestamp())


def _norm_argv(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            return shlex.split(raw)
        except ValueError as exc:
            raise InfrastructureReliabilityError(
                f"command prefix {raw!r} is not parseable as argv"
            ) from exc
    if isinstance(raw, (list, tuple)):
        return [str(part) for part in raw]
    raise InfrastructureReliabilityError(
        "a command prefix must be a string or a list of argv tokens"
    )


def _norm_spec(raw: Any) -> dict[str, Any]:
    """Normalize one command spec.

    A spec is an argv prefix, optionally with a remote-command constraint for
    an SSH alias whose account runs a forced command.  ``remote.exact`` matches
    the exact ``SSH_ORIGINAL_COMMAND`` string the far side will see;
    ``remote.prefix`` matches its leading argv tokens.

    ``remote.args_equal_prepared`` binds individual remote argv positions to
    prepared-action fields.  A broker verb that takes an operation id is only
    admitted for the id this task actually prepared, so one operation's receipt
    can never stand in for another's.
    """
    if isinstance(raw, (str, list, tuple)):
        return {
            "argv": _norm_argv(raw),
            "remote": None,
            "exact": False,
            "max_args": None,
        }
    if not isinstance(raw, Mapping):
        raise InfrastructureReliabilityError(
            "a command spec must be a string, list, or mapping"
        )
    argv = _norm_argv(raw.get("argv"))
    if not argv:
        raise InfrastructureReliabilityError(
            "a command spec needs a non-empty argv prefix"
        )
    remote_raw = raw.get("remote")
    remote: Optional[dict[str, Any]] = None
    if remote_raw is not None:
        if not isinstance(remote_raw, Mapping):
            raise InfrastructureReliabilityError(
                "command spec 'remote' must be a mapping"
            )
        exact = remote_raw.get("exact")
        prefix = _norm_argv(remote_raw.get("prefix"))
        if exact is None and not prefix:
            raise InfrastructureReliabilityError(
                "command spec 'remote' needs either 'exact' or 'prefix'"
            )
        bindings_raw = remote_raw.get("args_equal_prepared") or {}
        if not isinstance(bindings_raw, Mapping):
            raise InfrastructureReliabilityError(
                "command spec 'remote.args_equal_prepared' must map an argv index "
                "to a prepared-action field"
            )
        bindings: dict[int, str] = {}
        for index, field in bindings_raw.items():
            try:
                position = int(index)
            except (TypeError, ValueError) as exc:
                raise InfrastructureReliabilityError(
                    "each args_equal_prepared key must be a remote argv index"
                ) from exc
            if position < 0:
                raise InfrastructureReliabilityError(
                    "an args_equal_prepared index cannot be negative"
                )
            if str(field) not in _PREPARED_FIELDS:
                raise InfrastructureReliabilityError(
                    "args_equal_prepared must name "
                    + ", ".join(sorted(_PREPARED_FIELDS))
                )
            bindings[position] = str(field)
        if bindings and exact is not None:
            raise InfrastructureReliabilityError(
                "a command spec with 'remote.exact' takes no arguments, so "
                "args_equal_prepared has nothing to bind"
            )
        remote = {
            "exact": None if exact is None else str(exact),
            "prefix": prefix,
            "max_args": (
                None
                if remote_raw.get("max_args") is None
                else int(remote_raw["max_args"])
            ),
            "args_equal_prepared": bindings,
        }
    return {
        "argv": argv,
        "remote": remote,
        "exact": bool(raw.get("exact", False)),
        "max_args": None if raw.get("max_args") is None else int(raw["max_args"]),
    }


def _norm_assertions(raw: Any) -> list[dict[str, Any]]:
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raise InfrastructureReliabilityError("assert_json must be a list of assertions")
    out: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, Mapping) or not item.get("path"):
            raise InfrastructureReliabilityError(
                "each assert_json entry needs a 'path'"
            )
        entry: dict[str, Any] = {"path": str(item["path"])}
        if "equals" in item:
            entry["equals"] = item["equals"]
        elif "equals_prepared" in item:
            field = str(item["equals_prepared"])
            if field not in _PREPARED_FIELDS:
                raise InfrastructureReliabilityError(
                    "equals_prepared must name " + ", ".join(sorted(_PREPARED_FIELDS))
                )
            entry["equals_prepared"] = field
        else:
            raise InfrastructureReliabilityError(
                "each assert_json entry needs 'equals' or 'equals_prepared'"
            )
        out.append(entry)
    return out


def _norm_probe(name: str, raw: Any) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise InfrastructureReliabilityError(f"probe {name!r} must be a mapping")
    role = str(raw.get("role") or "").strip()
    if role not in {"credential", "context", "destination", "readback", "other"}:
        raise InfrastructureReliabilityError(
            f"probe {name!r} needs role credential|context|destination|readback|other"
        )
    commands = [_norm_spec(item) for item in (raw.get("commands") or [])]
    if not commands:
        raise InfrastructureReliabilityError(
            f"probe {name!r} needs at least one command"
        )
    assertions = _norm_assertions(raw.get("assert_json"))
    line_equals = raw.get("assert_line_equals")
    if role == "context" and not assertions and line_equals is None:
        raise InfrastructureReliabilityError(
            f"context probe {name!r} must assert an actual remote value "
            "(assert_json or assert_line_equals); a backend label is not a target context"
        )
    primary = bool(raw.get("primary", False))
    applied = [int(x) for x in (raw.get("applied_exit_codes") or [])]
    absent = [int(x) for x in (raw.get("absent_exit_codes") or [])]
    if role == "readback" and primary and not applied:
        raise InfrastructureReliabilityError(
            f"primary readback probe {name!r} must declare applied_exit_codes"
        )
    if primary and not assertions and line_equals is None:
        raise InfrastructureReliabilityError(
            f"primary readback probe {name!r} must assert the actual desired state"
        )
    return {
        "role": role,
        "commands": commands,
        "success_exit_codes": [int(x) for x in (raw.get("success_exit_codes") or [0])],
        "applied_exit_codes": applied,
        "absent_exit_codes": absent,
        "assert_json": assertions,
        "assert_line_equals": None if line_equals is None else str(line_equals),
        "primary": primary,
    }


def _norm_route(name: str, raw: Any, *, defaults: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(raw, Mapping):
        raise InfrastructureReliabilityError(f"route {name!r} must be a mapping")
    probes = {
        str(pname): _norm_probe(str(pname), pspec)
        for pname, pspec in dict(raw.get("probes") or {}).items()
    }
    primaries = [pname for pname, spec in probes.items() if spec["primary"]]
    mutations = [_norm_spec(item) for item in (raw.get("mutation_commands") or [])]
    if mutations and len(primaries) != 1:
        raise InfrastructureReliabilityError(
            f"route {name!r} performs mutations and must declare exactly one "
            "primary desired-state readback probe"
        )
    required = [str(x) for x in (raw.get("required_probes") or [])]
    unknown = [x for x in required if x not in probes]
    if unknown:
        raise InfrastructureReliabilityError(
            f"route {name!r} requires undefined probes: {', '.join(sorted(unknown))}"
        )
    if mutations and not any(probes[x]["role"] == "context" for x in required):
        raise InfrastructureReliabilityError(
            f"route {name!r} performs mutations and must require a context probe"
        )
    return {
        "description": str(raw.get("description") or ""),
        "credentials": [str(x) for x in (raw.get("credentials") or [])],
        "loader": str(raw.get("loader") or ""),
        "identity_files": [str(x) for x in (raw.get("identity_files") or [])],
        "required_files": [str(x) for x in (raw.get("required_files") or [])],
        "ssh_config": str(raw.get("ssh_config") or ""),
        "required_probes": required,
        "mutation_commands": mutations,
        "read_only_commands": [
            _norm_spec(item) for item in (raw.get("read_only_commands") or [])
        ],
        "probes": probes,
        "primary_probe": primaries[0] if primaries else None,
        "evidence_max_age_seconds": int(
            raw.get("evidence_max_age_seconds")
            or defaults.get("evidence_max_age_seconds")
            or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "approval_ttl_seconds": int(
            raw.get("approval_ttl_seconds")
            or defaults.get("approval_ttl_seconds")
            or defaults.get("evidence_max_age_seconds")
            or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "approval_request_ttl_seconds": int(
            raw.get("approval_request_ttl_seconds")
            or defaults.get("approval_request_ttl_seconds")
            or DEFAULT_APPROVAL_REQUEST_TTL_SECONDS
        ),
        "max_attempts": int(
            raw.get("max_attempts")
            or defaults.get("max_attempts")
            or DEFAULT_MAX_ATTEMPTS
        ),
    }


def load_policy() -> dict[str, Any]:
    """Return the validated protocol policy. Raises on a malformed config."""
    section = _raw_config()
    defaults = {
        "evidence_max_age_seconds": section.get("evidence_max_age_seconds"),
        "approval_ttl_seconds": section.get("approval_ttl_seconds"),
        "approval_request_ttl_seconds": section.get("approval_request_ttl_seconds"),
        "max_attempts": section.get("max_attempts"),
    }
    routes = {
        str(name): _norm_route(str(name), spec, defaults=defaults)
        for name, spec in dict(section.get("routes") or {}).items()
    }
    return {
        "enabled": bool(section.get("enabled")),
        "adoption_cutoff": _parse_cutoff(section.get("adoption_cutoff")),
        "adoption_cutoff_raw": section.get("adoption_cutoff"),
        "profiles": sorted({
            str(x).strip().casefold()
            for x in (section.get("profiles") or [])
            if str(x).strip()
        }),
        "evidence_max_age_seconds": int(
            section.get("evidence_max_age_seconds") or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "routes": routes,
    }


# ---------------------------------------------------------------------------
# enrollment and applicability
# ---------------------------------------------------------------------------


def is_enrolled(conn, task_id: str) -> bool:
    return bool(_event_rows(conn, task_id, (EVENT_ENROLLED,)))


def _config_applies(policy: Mapping[str, Any], row) -> bool:
    if not policy.get("enabled"):
        return False
    if row is None:
        return False
    profiles = policy.get("profiles") or []
    if profiles and str(row["assignee"] or "").casefold() not in profiles:
        return False
    if int(row["created_at"] or 0) < int(policy.get("adoption_cutoff") or 0):
        return False
    return True


def applies_to_task(conn, task_id: str) -> bool:
    """True when this task must satisfy the protocol.

    Persisted enrollment wins and is durable: once a task is enrolled, a later
    config edit cannot silently drop its gate mid-operation.  A task that is
    merely *applicable* by config is also covered, so a manual
    ``hermes kanban complete`` on a never-claimed task is gated too.
    """
    if is_enrolled(conn, task_id):
        return True
    return _config_applies(load_policy(), _task_row(conn, task_id))


def maybe_enroll_task(conn, task_id: str) -> bool:
    """Persist enrollment for a claimed task. Idempotent; never reopens done."""
    if is_enrolled(conn, task_id):
        return True
    policy = load_policy()
    row = _task_row(conn, task_id)
    if row is None or row["status"] in {"done", "archived"}:
        return False
    if not _config_applies(policy, row):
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


def _split_top_level(command: str) -> tuple[list[str], set[str]]:
    """Split *command* on unquoted shell operators.

    Returns the top-level segments plus the shell features that were found.
    Quoting is honored so a mapped operation inside a quoted argument is not
    mistaken for a shell operator, and an unbalanced quote is reported rather
    than silently dropped.
    """
    segments: list[str] = []
    features: set[str] = set()
    buf: list[str] = []
    quote: Optional[str] = None
    index = 0
    length = len(command)
    while index < length:
        char = command[index]
        if quote is not None:
            if char == "\\" and quote == '"' and index + 1 < length:
                buf.append(char)
                buf.append(command[index + 1])
                index += 2
                continue
            buf.append(char)
            if char == quote:
                quote = None
            index += 1
            continue
        if char in ("'", '"'):
            quote = char
            buf.append(char)
            index += 1
            continue
        if char == "\\" and index + 1 < length:
            buf.append(char)
            buf.append(command[index + 1])
            index += 2
            continue
        pair = command[index : index + 2]
        if pair in ("$(", "<(", ">("):
            features.add("substitution")
            buf.append(pair)
            index += 2
            continue
        if pair in (">>", "<<", ">&", "&>", "2>"):
            features.add("redirect")
            buf.append(pair)
            index += 2
            continue
        if pair in ("&&", "||"):
            features.add("compound")
            segments.append("".join(buf))
            buf = []
            index += 2
            continue
        if char in (";", "|", "\n", "&"):
            features.add("compound")
            segments.append("".join(buf))
            buf = []
            index += 1
            continue
        if char in (">", "<"):
            features.add("redirect")
            buf.append(char)
            index += 1
            continue
        if char == "`":
            features.add("substitution")
            buf.append(char)
            index += 1
            continue
        buf.append(char)
        index += 1
    if quote is not None:
        features.add("unbalanced_quote")
    segments.append("".join(buf))
    return [segment.strip() for segment in segments if segment.strip()], features


def _argv_of(segment: str) -> Optional[list[str]]:
    try:
        argv = shlex.split(segment)
    except ValueError:
        return None
    return argv or None


def _nested_scripts(argv: list[str]) -> list[str]:
    """Return script strings passed to an interpreter via -c/-e."""
    if not argv:
        return []
    name = os.path.basename(argv[0])
    if name not in _INTERPRETERS:
        return []
    scripts = []
    for position, token in enumerate(argv[1:], start=1):
        if token in _SCRIPT_FLAGS and position + 1 < len(argv):
            scripts.append(argv[position + 1])
    return scripts


def _all_argvs(command: str, depth: int = 0) -> tuple[list[list[str]], set[str]]:
    """Return every argv reachable from *command*, including nested scripts."""
    segments, features = _split_top_level(command)
    argvs: list[list[str]] = []
    for segment in segments:
        argv = _argv_of(segment)
        if argv is None:
            features.add("unparsable")
            continue
        argvs.append(argv)
        if depth < _MAX_NEST_DEPTH:
            for script in _nested_scripts(argv):
                nested_argvs, nested_features = _all_argvs(script, depth + 1)
                argvs.extend(nested_argvs)
                features |= {f"nested_{name}" for name in nested_features}
                features.add("nested")
    return argvs, features


def _strip_shell_tail(argv: list[str]) -> Optional[list[str]]:
    """Return *argv* truncated at its first shell operator token.

    Returns ``None`` when *argv* carries no operator token, so the caller can
    tell "nothing was stripped" from "the whole command was an operator".
    """
    for index, token in enumerate(argv):
        if token in _SHELL_OPERATOR_TOKENS or token[:1] in (">", "<"):
            return argv[:index] or None
    return None


def _spec_verb_matches(argv: list[str], spec: Mapping[str, Any]) -> bool:
    """True when *argv* invokes this spec's operation, whatever its arguments.

    Argument count and argument binding are checked separately, so a mapped
    mutation carrying extra or wrong arguments is still recognised as that
    mutation and refused, rather than falling through as unclassified and
    running unrecorded.
    """
    base = list(spec["argv"])
    if len(argv) < len(base) or argv[: len(base)] != base:
        return False
    rest = argv[len(base) :]
    remote = spec.get("remote")
    if remote is None:
        return True
    if not rest:
        return False
    # sshd hands the far side the space-joined remainder as
    # SSH_ORIGINAL_COMMAND, so both `alias 'a b'` and `alias a b` are the
    # same remote request and must classify identically.
    remote_command = " ".join(rest)
    if remote.get("exact") is not None:
        return remote_command == remote["exact"]
    remote_argv = _argv_of(remote_command)
    if remote_argv is None:
        return False
    prefix = list(remote.get("prefix") or [])
    return remote_argv[: len(prefix)] == prefix


def _spec_arity_ok(argv: list[str], spec: Mapping[str, Any]) -> bool:
    """True when *argv* carries no argument the spec did not allow for."""
    rest = argv[len(spec["argv"]) :]
    remote = spec.get("remote")
    if remote is None:
        if spec.get("exact") and rest:
            return False
        max_args = spec.get("max_args")
        return max_args is None or len(rest) <= int(max_args)
    if remote.get("exact") is not None:
        return True
    remote_argv = _argv_of(" ".join(rest)) or []
    max_args = remote.get("max_args")
    return max_args is None or len(remote_argv) <= int(max_args)


def _spec_matches(argv: list[str], spec: Mapping[str, Any]) -> bool:
    return _spec_verb_matches(argv, spec) and _spec_arity_ok(argv, spec)


def _spec_binding_ok(
    argv: list[str], spec: Mapping[str, Any], plan: Optional[Mapping[str, Any]]
) -> bool:
    """True when every bound remote argument equals the prepared field.

    A spec with no bindings is always satisfied. A spec *with* bindings and no
    prepared plan is never satisfied: there is nothing to bind to.
    """
    remote = spec.get("remote") or {}
    bindings = remote.get("args_equal_prepared") or {}
    if not bindings:
        return True
    if plan is None:
        return False
    remote_argv = _argv_of(" ".join(argv[len(spec["argv"]) :]))
    if remote_argv is None:
        return False
    for position, field in bindings.items():
        expected = str(plan.get(field) or "")
        if not expected or position >= len(remote_argv):
            return False
        if remote_argv[position] != expected:
            return False
    return True


def _first_match(
    argv: list[str],
    specs: Iterable[Mapping[str, Any]],
    plan: Optional[Mapping[str, Any]] = None,
) -> bool:
    """True when *argv* matches a spec and satisfies that spec's bindings."""
    return any(
        _spec_matches(argv, spec) and _spec_binding_ok(argv, spec, plan)
        for spec in specs
    )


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
    conn, task_id: str, command: str, *, policy=None
) -> Classification:
    """Classify *command* for an enrolled task.

    Read-only diagnostics that match no configured mutation stay
    ``unclassified`` and run exactly as they do today — including piped and
    compound shell forms.  A mapped mutation is only admitted as its own
    simple argv, for the route the task actually prepared.
    """
    plan = latest_plan(conn, task_id)
    policy = policy if policy is not None else load_policy()
    routes = dict(policy.get("routes") or {})
    argvs, features = _all_argvs(command)

    if "unbalanced_quote" in features or "unparsable" in features:
        # Fail closed only when the unparseable text could carry a mapped
        # mutation; otherwise leave ordinary quoting quirks alone.
        if any(_route_mutation_text_hint(command, route) for route in routes.values()):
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
        stripped = _strip_shell_tail(argv)
        if stripped is not None:
            candidates.append(stripped)

    # Structural matching only: a mapped mutation whose bound argument is
    # wrong is still a mapped mutation, and has to be refused rather than
    # falling through as unclassified and running unrecorded.
    matched: list[tuple[str, list[str], Mapping[str, Any]]] = []
    for name, route in routes.items():
        for argv in candidates:
            for spec in route["mutation_commands"]:
                if _spec_verb_matches(argv, spec):
                    matched.append((name, argv, spec))
    if matched:
        route_name, matched_argv, matched_spec = matched[0]
        if (
            len(argvs) > 1
            or len(candidates) > len(argvs)
            or features & {"compound", "redirect", "substitution", "nested"}
        ):
            return Classification(
                "reject",
                route=route_name,
                plan=plan,
                reason=(
                    "a mapped infrastructure mutation must be run as one simple "
                    "command with no pipeline, redirection, substitution, "
                    "background operator, or interpreter wrapper"
                ),
            )
        if plan is None:
            return Classification(
                "reject",
                route=route_name,
                plan=None,
                reason=(
                    f"route {route_name!r} mutation requires a prepared action; "
                    "run `hermes kanban prepare` first"
                ),
            )
        if plan.get("route") != route_name:
            return Classification(
                "reject",
                route=route_name,
                plan=plan,
                reason=(
                    f"this task prepared route {plan.get('route')!r}; it cannot run a "
                    f"{route_name!r} mutation without preparing that route"
                ),
            )
        if str(plan.get("mode") or "mutate") == "observe":
            return Classification(
                "reject",
                route=route_name,
                plan=plan,
                reason=(
                    "this task prepared an observation-only action; prepare a "
                    "mutating action with `--mode mutate` before running a "
                    "mapped route mutation"
                ),
            )
        if not _spec_arity_ok(matched_argv, matched_spec):
            return Classification(
                "reject",
                route=route_name,
                plan=plan,
                reason=(
                    "this mutation carries arguments the route does not map; a "
                    "mapped route mutation must run as its exact configured "
                    "operation with no appended arguments"
                ),
            )
        if not _spec_binding_ok(matched_argv, matched_spec, plan):
            bound = ", ".join(
                sorted(
                    (matched_spec.get("remote") or {})
                    .get("args_equal_prepared", {})
                    .values()
                )
            )
            return Classification(
                "reject",
                route=route_name,
                plan=plan,
                reason=(
                    f"this mutation's arguments do not match the prepared action "
                    f"({bound}); a route mutation may only run against the exact "
                    "operation this task prepared"
                ),
            )
        return Classification("mutation", route=route_name, plan=plan)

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
            if _first_match(single, probe["commands"], plan):
                return Classification(
                    "probe", route=plan["route"], probe=probe_name, plan=plan
                )
        if _first_match(single, route["read_only_commands"], plan):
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
        routes = (load_policy().get("routes") or {}).values()
    except InfrastructureReliabilityError:
        return True
    return any(_route_mutation_text_hint(text, route) for route in routes)


def _route_mutation_text_hint(command: str, route: Mapping[str, Any]) -> bool:
    """Cheap containment check used only when argv parsing failed."""
    for spec in route.get("mutation_commands") or []:
        head = (spec.get("argv") or [""])[0]
        remote = spec.get("remote") or {}
        needles = [head]
        if remote.get("exact"):
            needles.append(str(remote["exact"]))
        for token in remote.get("prefix") or []:
            needles.append(str(token))
        if all(needle and needle in command for needle in needles):
            return True
    return False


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
    policy = load_policy()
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
    if action_mode == "mutate" and route_policy["mutation_commands"]:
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
    _assert_route_materials(route, route_policy)
    _assert_operation_bindings(route, route_policy, operation)
    fields["operation"] = str(operation or "").strip()
    plan_digest = _sha(json.dumps(fields, sort_keys=True, separators=(",", ":")))
    payload = {
        **fields,
        "plan_digest": plan_digest,
        "prepared_run_id": run_id,
        "policy": _plan_policy_snapshot(route_policy),
    }
    from hermes_cli import kanban_db as kb

    with kb.write_txn(conn):
        kb._append_event(conn, task_id, EVENT_PREPARED, payload, run_id=run_id)
    return payload


def _assert_route_materials(route: str, route_policy: Mapping[str, Any]) -> None:
    """Check the route's *existing* local access materials are present.

    Only presence, type, and permission bits are inspected. Key material and
    credential values are never opened or read.
    """
    loader = route_policy.get("loader")
    if loader and not os.access(loader, os.X_OK):
        raise InfrastructureReliabilityError(
            f"route {route!r} loader is missing or not executable: {loader}"
        )
    ssh_config = route_policy.get("ssh_config")
    if ssh_config and not Path(ssh_config).is_file():
        raise InfrastructureReliabilityError(
            f"route {route!r} ssh_config is missing: {ssh_config}"
        )
    for identity in route_policy.get("identity_files") or []:
        path = Path(identity)
        if not path.is_file():
            raise InfrastructureReliabilityError(
                f"route {route!r} identity file is missing: {identity}"
            )
        mode = path.stat().st_mode & 0o077
        if mode:
            raise InfrastructureReliabilityError(
                f"route {route!r} identity file {identity} is group/world accessible"
            )
    # Files the route needs but that are not secret: a pinned CA bundle, a
    # pinned known_hosts entry. Presence only; the bytes are never opened.
    for required in route_policy.get("required_files") or []:
        if not Path(required).is_file():
            raise InfrastructureReliabilityError(
                f"route {route!r} required file is missing: {required}"
            )


def _route_bound_fields(route_policy: Mapping[str, Any]) -> set[str]:
    """Return the prepared fields this route's command arguments bind to."""
    specs = list(route_policy.get("mutation_commands") or [])
    specs.extend(route_policy.get("read_only_commands") or [])
    for probe in (route_policy.get("probes") or {}).values():
        specs.extend(probe.get("commands") or [])
    fields: set[str] = set()
    for spec in specs:
        fields.update(
            (spec.get("remote") or {}).get("args_equal_prepared", {}).values()
        )
    return fields


def _assert_operation_bindings(
    route: str, route_policy: Mapping[str, Any], operation: str
) -> None:
    """Refuse to prepare a route that binds an operation id without one."""
    if (
        "operation" in _route_bound_fields(route_policy)
        and not str(operation or "").strip()
    ):
        raise InfrastructureReliabilityError(
            f"route {route!r} binds its command arguments to a far-side operation "
            "id; prepare it with --operation <id> so no other operation's result "
            "can be used as this task's evidence"
        )


def _plan_policy_snapshot(route_policy: Mapping[str, Any]) -> dict[str, Any]:
    """Snapshot the parts of the route policy the plan is bound to."""
    return {
        "credentials": list(route_policy["credentials"]),
        "loader": route_policy["loader"],
        "identity_files": list(route_policy["identity_files"]),
        "required_files": list(route_policy["required_files"]),
        "ssh_config": route_policy["ssh_config"],
        "required_probes": list(route_policy["required_probes"]),
        "primary_probe": route_policy["primary_probe"],
        "evidence_max_age_seconds": route_policy["evidence_max_age_seconds"],
        "approval_ttl_seconds": route_policy["approval_ttl_seconds"],
        "approval_request_ttl_seconds": route_policy["approval_request_ttl_seconds"],
        "max_attempts": route_policy["max_attempts"],
    }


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
        pass


# ---------------------------------------------------------------------------
# probe results, approval binding, mutation accounting
# ---------------------------------------------------------------------------


def _json_path(document: Any, path: str) -> tuple[bool, Any]:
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
    from hermes_cli import kanban_db as kb

    directory = kb.task_attachments_dir(task_id)
    directory.mkdir(parents=True, exist_ok=True)
    encoded = (
        json.dumps(payload, sort_keys=True, indent=2, ensure_ascii=False) + "\n"
    ).encode("utf-8")
    stem = f"{RECEIPT_PREFIX}{payload['plan_digest'][:12]}-{int(time.time())}"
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


def _required_probes_fresh(
    conn, task_id: str, plan: Mapping[str, Any]
) -> tuple[bool, str]:
    snapshot = dict(plan.get("policy") or {})
    max_age = int(
        snapshot.get("evidence_max_age_seconds") or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
    )
    now = int(time.time())
    latest: dict[str, dict] = {}
    for row in _event_rows(conn, task_id, (EVENT_PROBE,)):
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
        run_id = _current_run(conn, task_id)
        if expected_run_id is not None and run_id != int(expected_run_id):
            raise InfrastructureReliabilityError(
                "stale worker run cannot start this mutation"
            )
        ok, reason = _required_probes_fresh(conn, task_id, plan)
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


def _subscription_identity(sub: Mapping[str, Any]) -> dict[str, Any]:
    """Reduce a notify subscription to the fields ownership is checked on."""
    return {
        "platform": str(sub.get("platform") or "").strip().casefold(),
        "chat_id": str(sub.get("chat_id") or ""),
        "thread_id": str(sub.get("thread_id") or ""),
        "user_id": str(sub.get("user_id") or ""),
        "user_id_alt": str(sub.get("user_id_alt") or ""),
        "notifier_profile": str(sub.get("notifier_profile") or ""),
        "chat_type": str(sub.get("chat_type") or ""),
    }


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


def _requests(conn, task_id: str) -> list[dict[str, Any]]:
    return _event_rows(conn, task_id, (EVENT_APPROVAL_REQUESTED,))


def _decisions(conn, task_id: str) -> dict[str, dict[str, Any]]:
    """Return the first recorded decision per request id.

    First, not last: a decision is once-only, so a replayed or contradictory
    second write can never reinterpret an answer that was already given.
    """
    out: dict[str, dict[str, Any]] = {}
    for row in _event_rows(conn, task_id, (EVENT_APPROVAL_DECIDED,)):
        rid = str(row["payload"].get("request_id") or "")
        if rid and rid not in out:
            out[rid] = dict(row["payload"], recorded_at=row["created_at"])
    return out


def _delivery_state(conn, task_id: str) -> dict[str, dict[str, Any]]:
    """Fold the delivery attempt log into one state per request id."""
    state: dict[str, dict[str, Any]] = {}
    kinds = (EVENT_APPROVAL_DELIVERED, EVENT_APPROVAL_DELIVERY_FAILED)
    for row in _event_rows(conn, task_id, kinds):
        rid = str(row["payload"].get("request_id") or "")
        if not rid:
            continue
        entry = state.setdefault(
            rid,
            {
                "attempts": 0,
                "delivered_at": None,
                "last_attempt_at": 0,
                "last_error": None,
                "destination": None,
            },
        )
        entry["attempts"] += 1
        entry["last_attempt_at"] = int(row["created_at"])
        entry["destination"] = row["payload"].get("destination") or entry["destination"]
        if row["kind"] == EVENT_APPROVAL_DELIVERED:
            entry["delivered_at"] = int(row["created_at"])
            entry["last_error"] = None
        else:
            entry["last_error"] = row["payload"].get("error")
    return state


def approval_requests(conn, task_id: str) -> list[dict[str, Any]]:
    """Return every durable request for this task with its live state."""
    decisions = _decisions(conn, task_id)
    deliveries = _delivery_state(conn, task_id)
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
    for row in _requests(conn, task_id):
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


def _matching_subscription(
    conn, task_id: str, request: Mapping[str, Any]
) -> Optional[dict[str, Any]]:
    """Return the live subscription this request was addressed to."""
    wanted = dict(request.get("subscription") or {})
    for sub in owning_subscriptions(conn, task_id):
        identity = _subscription_identity(sub)
        if (
            identity["platform"] == wanted.get("platform")
            and identity["chat_id"] == wanted.get("chat_id")
            and identity["thread_id"] == wanted.get("thread_id")
            and identity["notifier_profile"] == wanted.get("notifier_profile")
            and identity["user_id"] == (wanted.get("user_id") or "")
            and identity["user_id_alt"] == (wanted.get("user_id_alt") or "")
        ):
            return sub
    return None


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
    ok, reason = _required_probes_fresh(conn, task_id, plan)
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
        subs, key=lambda row: json.dumps(_subscription_identity(row), sort_keys=True)
    )
    identity = _subscription_identity(sub)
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
        for row in _requests(conn, task_id):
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
        if _matching_subscription(conn, task_id, request) is None:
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
        boards = [kb.read_board_metadata(kb.DEFAULT_BOARD)]
    seen: set[str] = set()
    for meta in boards:
        slug = meta.get("slug") or kb.DEFAULT_BOARD
        try:
            resolved = str(kb.kanban_db_path(slug).resolve())
        except Exception:
            resolved = f"slug:{slug}"
        if resolved in seen:
            continue
        seen.add(resolved)
        try:
            conn = kbc.connect(board=slug)
        except Exception:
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


def _latest_block_event(conn, task_id: str) -> Optional[dict[str, Any]]:
    rows = _event_rows(
        conn,
        task_id,
        ("blocked", "block_loop_detected", "unblocked", "dependency_wait"),
    )
    return rows[-1] if rows else None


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
        latest = _latest_block_event(conn, task_id)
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
        latest = _latest_block_event(conn, task_id)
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
    if not applies_to_task(conn, task_id):
        return None
    classification = classify_command(conn, task_id, command)
    if classification.plan is None or classification.kind not in {"probe", "mutation"}:
        return None
    plan = classification.plan
    run_id = _current_run(conn, task_id)
    if expected_run_id is not None and run_id != int(expected_run_id):
        raise InfrastructureReliabilityError(
            "the task run changed while this command executed; the outcome is unknown "
            "and must be reconciled by the current owner's primary readback"
        )
    from hermes_cli import kanban_db as kb

    command_digest = _sha(command)
    if classification.kind == "mutation":
        with kb.write_txn(conn):
            pending = unresolved_mutation(conn, task_id, plan["plan_digest"])
            if pending is None or pending.get("command_digest") != command_digest:
                raise InfrastructureReliabilityError(
                    "no open attempt matches this mutation result"
                )
            payload = {
                "attempt_id": pending["attempt_id"],
                "plan_digest": plan["plan_digest"],
                "command_digest": command_digest,
                "exit_code": int(exit_code),
                "status": "executed" if int(exit_code) == 0 else "failed",
                "backend": backend,
                "output_digest": _sha(output or ""),
                "finished_at": int(time.time()),
                "run_id": run_id,
            }
            kb._append_event(conn, task_id, EVENT_FINISHED, payload, run_id=run_id)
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
        "output_digest": _sha(output or ""),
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
        pending = unresolved_mutation(conn, task_id, plan["plan_digest"])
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
                "attempts": attempt_count(conn, task_id, plan["plan_digest"]),
            }
            attachment_id, attachment_path, attachment_sha = _write_receipt(
                conn, task_id, receipt
            )
            payload.update({
                "attachment_id": attachment_id,
                "attachment_path": attachment_path,
                "attachment_sha256": attachment_sha,
            })
        kb._append_event(conn, task_id, EVENT_PROBE, payload, run_id=run_id)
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
                    EVENT_RECONCILED,
                    {
                        "plan_digest": plan["plan_digest"],
                        "attempt_id": (pending or {}).get("attempt_id"),
                        "state": settle,
                        "probe": classification.probe,
                        "evidence_digest": _sha(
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
    if not probe_name:
        return None
    policy = load_policy()
    route = (policy.get("routes") or {}).get(str(plan.get("route")))
    if route is None:
        return None
    return route["probes"].get(str(probe_name))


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
        ready, ready_reason = _required_probes_fresh(conn, task_id, plan)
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

    primaries = [
        row
        for row in _event_rows(conn, task_id, (EVENT_PROBE,))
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
        or DEFAULT_EVIDENCE_MAX_AGE_SECONDS
    )
    if int(time.time()) - proof["created_at"] > max_age:
        return (
            False,
            "the primary readback evidence is stale; read the live state again",
        )

    row = _task_row(conn, task_id)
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


# ---------------------------------------------------------------------------
# worker context and status
# ---------------------------------------------------------------------------


def worker_context(conn, task_id: str) -> str:
    try:
        if not applies_to_task(conn, task_id):
            return ""
    except InfrastructureReliabilityError as exc:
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
    plan = latest_plan(conn, task_id)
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
        f"Attempts used: {attempt_count(conn, task_id, digest)} of "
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
    if unresolved_mutation(conn, task_id, digest) is not None:
        lines.append(
            "An attempt has no known outcome. Do NOT repeat it. Run the primary "
            "readback first: 'applied' means the work is done, 'absent' means one new "
            "attempt is allowed under a new human approval."
        )
    state = reconciled_state(conn, task_id, digest)
    if state == "applied":
        lines.append(
            "The primary readback already reports this action applied. Do not repeat it."
        )
    granted = None
    for request in approval_requests(conn, task_id):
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
        for row in _event_rows(conn, task_id, (EVENT_CHECKPOINT,))
        if row["payload"].get("plan_digest") == digest
    ]
    if checkpoints:
        lines.append(f"Latest checkpoint: {checkpoints[-1]['payload'].get('note')}")
    return "\n".join(lines)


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
