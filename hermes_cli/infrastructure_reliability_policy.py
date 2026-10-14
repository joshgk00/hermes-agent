from __future__ import annotations
import hashlib
import json
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional


def _parse_cutoff(raw: Any) -> int:
    from hermes_cli import infrastructure_reliability as ir
    if raw is None or raw == "":
        return 0
    if isinstance(raw, (int, float)) and not isinstance(raw, bool):
        return int(raw)
    text = str(raw).strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ir.InfrastructureReliabilityError(
            "kanban.infrastructure_reliability.adoption_cutoff must be an "
            "ISO-8601 timestamp or a unix epoch integer"
        ) from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return int(parsed.timestamp())


def _norm_argv(raw: Any) -> list[str]:
    from hermes_cli import infrastructure_reliability as ir
    if raw is None:
        return []
    if isinstance(raw, str):
        try:
            return shlex.split(raw)
        except ValueError as exc:
            raise ir.InfrastructureReliabilityError(
                f"command prefix {raw!r} is not parseable as argv"
            ) from exc
    if isinstance(raw, (list, tuple)):
        return [str(part) for part in raw]
    raise ir.InfrastructureReliabilityError(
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
    from hermes_cli import infrastructure_reliability as ir
    if isinstance(raw, (str, list, tuple)):
        return {
            "argv": _norm_argv(raw),
            "remote": None,
            "exact": False,
            "max_args": None,
        }
    if not isinstance(raw, Mapping):
        raise ir.InfrastructureReliabilityError(
            "a command spec must be a string, list, or mapping"
        )
    argv = _norm_argv(raw.get("argv"))
    if not argv:
        raise ir.InfrastructureReliabilityError(
            "a command spec needs a non-empty argv prefix"
        )
    remote_raw = raw.get("remote")
    remote: Optional[dict[str, Any]] = None
    if remote_raw is not None:
        if not isinstance(remote_raw, Mapping):
            raise ir.InfrastructureReliabilityError(
                "command spec 'remote' must be a mapping"
            )
        exact = remote_raw.get("exact")
        prefix = _norm_argv(remote_raw.get("prefix"))
        if exact is None and not prefix:
            raise ir.InfrastructureReliabilityError(
                "command spec 'remote' needs either 'exact' or 'prefix'"
            )
        bindings_raw = remote_raw.get("args_equal_prepared") or {}
        if not isinstance(bindings_raw, Mapping):
            raise ir.InfrastructureReliabilityError(
                "command spec 'remote.args_equal_prepared' must map an argv index "
                "to a prepared-action field"
            )
        bindings: dict[int, str] = {}
        for index, field in bindings_raw.items():
            try:
                position = int(index)
            except (TypeError, ValueError) as exc:
                raise ir.InfrastructureReliabilityError(
                    "each args_equal_prepared key must be a remote argv index"
                ) from exc
            if position < 0:
                raise ir.InfrastructureReliabilityError(
                    "an args_equal_prepared index cannot be negative"
                )
            if str(field) not in ir._PREPARED_FIELDS:
                raise ir.InfrastructureReliabilityError(
                    "args_equal_prepared must name "
                    + ", ".join(sorted(ir._PREPARED_FIELDS))
                )
            bindings[position] = str(field)
        if bindings and exact is not None:
            raise ir.InfrastructureReliabilityError(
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
    from hermes_cli import infrastructure_reliability as ir
    if raw is None:
        return []
    if not isinstance(raw, (list, tuple)):
        raise ir.InfrastructureReliabilityError("assert_json must be a list of assertions")
    out: list[dict[str, Any]] = []
    for item in raw:
        if not isinstance(item, Mapping) or not item.get("path"):
            raise ir.InfrastructureReliabilityError(
                "each assert_json entry needs a 'path'"
            )
        entry: dict[str, Any] = {"path": str(item["path"])}
        if "equals" in item:
            entry["equals"] = item["equals"]
        elif "equals_prepared" in item:
            field = str(item["equals_prepared"])
            if field not in ir._PREPARED_FIELDS:
                raise ir.InfrastructureReliabilityError(
                    "equals_prepared must name " + ", ".join(sorted(ir._PREPARED_FIELDS))
                )
            entry["equals_prepared"] = field
        else:
            raise ir.InfrastructureReliabilityError(
                "each assert_json entry needs 'equals' or 'equals_prepared'"
            )
        out.append(entry)
    return out


def _norm_probe(name: str, raw: Any) -> dict[str, Any]:
    from hermes_cli import infrastructure_reliability as ir
    if not isinstance(raw, Mapping):
        raise ir.InfrastructureReliabilityError(f"probe {name!r} must be a mapping")
    role = str(raw.get("role") or "").strip()
    if role not in {"credential", "context", "destination", "readback", "other"}:
        raise ir.InfrastructureReliabilityError(
            f"probe {name!r} needs role credential|context|destination|readback|other"
        )
    commands = [_norm_spec(item) for item in (raw.get("commands") or [])]
    if not commands:
        raise ir.InfrastructureReliabilityError(
            f"probe {name!r} needs at least one command"
        )
    assertions = _norm_assertions(raw.get("assert_json"))
    line_equals = raw.get("assert_line_equals")
    if role == "context" and not assertions and line_equals is None:
        raise ir.InfrastructureReliabilityError(
            f"context probe {name!r} must assert an actual remote value "
            "(assert_json or assert_line_equals); a backend label is not a target context"
        )
    primary = bool(raw.get("primary", False))
    applied = [int(x) for x in (raw.get("applied_exit_codes") or [])]
    absent = [int(x) for x in (raw.get("absent_exit_codes") or [])]
    if role == "readback" and primary and not applied:
        raise ir.InfrastructureReliabilityError(
            f"primary readback probe {name!r} must declare applied_exit_codes"
        )
    if primary and not assertions and line_equals is None:
        raise ir.InfrastructureReliabilityError(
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
    from hermes_cli import infrastructure_reliability as ir
    if not isinstance(raw, Mapping):
        raise ir.InfrastructureReliabilityError(f"route {name!r} must be a mapping")
    probes = {
        str(pname): _norm_probe(str(pname), pspec)
        for pname, pspec in dict(raw.get("probes") or {}).items()
    }
    primaries = [pname for pname, spec in probes.items() if spec["primary"]]
    mutations = [_norm_spec(item) for item in (raw.get("mutation_commands") or [])]
    if mutations and len(primaries) != 1:
        raise ir.InfrastructureReliabilityError(
            f"route {name!r} performs mutations and must declare exactly one "
            "primary desired-state readback probe"
        )
    required = [str(x) for x in (raw.get("required_probes") or [])]
    unknown = [x for x in required if x not in probes]
    if unknown:
        raise ir.InfrastructureReliabilityError(
            f"route {name!r} requires undefined probes: {', '.join(sorted(unknown))}"
        )
    if mutations and not any(probes[x]["role"] == "context" for x in required):
        raise ir.InfrastructureReliabilityError(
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
            or ir.DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "approval_ttl_seconds": int(
            raw.get("approval_ttl_seconds")
            or defaults.get("approval_ttl_seconds")
            or defaults.get("evidence_max_age_seconds")
            or ir.DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "approval_request_ttl_seconds": int(
            raw.get("approval_request_ttl_seconds")
            or defaults.get("approval_request_ttl_seconds")
            or ir.DEFAULT_APPROVAL_REQUEST_TTL_SECONDS
        ),
        "max_attempts": int(
            raw.get("max_attempts")
            or defaults.get("max_attempts")
            or ir.DEFAULT_MAX_ATTEMPTS
        ),
    }


def load_policy() -> dict[str, Any]:
    """Return the validated protocol policy. Raises on a malformed config."""
    from hermes_cli import infrastructure_reliability as ir
    section = ir._raw_config()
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
            section.get("evidence_max_age_seconds") or ir.DEFAULT_EVIDENCE_MAX_AGE_SECONDS
        ),
        "routes": routes,
    }


def _config_applies(policy: Mapping[str, Any], row) -> bool:
    from hermes_cli import infrastructure_reliability as ir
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


def _assert_route_materials(route: str, route_policy: Mapping[str, Any]) -> None:
    """Check the route's *existing* local access materials are present.

    Only presence, type, and permission bits are inspected. Key material and
    credential values are never opened or read.
    """
    from hermes_cli import infrastructure_reliability as ir
    loader = route_policy.get("loader")
    if loader and not os.access(loader, os.X_OK):
        raise ir.InfrastructureReliabilityError(
            f"route {route!r} loader is missing or not executable: {loader}"
        )
    ssh_config = route_policy.get("ssh_config")
    if ssh_config and not Path(ssh_config).is_file():
        raise ir.InfrastructureReliabilityError(
            f"route {route!r} ssh_config is missing: {ssh_config}"
        )
    for identity in route_policy.get("identity_files") or []:
        path = Path(identity)
        if not path.is_file():
            raise ir.InfrastructureReliabilityError(
                f"route {route!r} identity file is missing: {identity}"
            )
        mode = path.stat().st_mode & 0o077
        if mode:
            raise ir.InfrastructureReliabilityError(
                f"route {route!r} identity file {identity} is group/world accessible"
            )
    # Files the route needs but that are not secret: a pinned CA bundle, a
    # pinned known_hosts entry. Presence only; the bytes are never opened.
    for required in route_policy.get("required_files") or []:
        if not Path(required).is_file():
            raise ir.InfrastructureReliabilityError(
                f"route {route!r} required file is missing: {required}"
            )


def _route_bound_fields(route_policy: Mapping[str, Any]) -> set[str]:
    """Return the prepared fields this route's command arguments bind to."""
    from hermes_cli import infrastructure_reliability as ir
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
    from hermes_cli import infrastructure_reliability as ir
    if (
        "operation" in _route_bound_fields(route_policy)
        and not str(operation or "").strip()
    ):
        raise ir.InfrastructureReliabilityError(
            f"route {route!r} binds its command arguments to a far-side operation "
            "id; prepare it with --operation <id> so no other operation's result "
            "can be used as this task's evidence"
        )


def _plan_policy_snapshot(route_policy: Mapping[str, Any]) -> dict[str, Any]:
    """Snapshot the parts of the route policy the plan is bound to."""
    from hermes_cli import infrastructure_reliability as ir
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
