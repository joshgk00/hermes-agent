from __future__ import annotations
import hashlib
import json
import os
import shlex
import stat
import re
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


def _norm_route(
    name: str, raw: Any, *, defaults: Mapping[str, Any], access_mode: str = "remote",
    local_code: Optional[Mapping[str, Any]] = None
) -> dict[str, Any]:
    from hermes_cli import infrastructure_reliability as ir
    if not isinstance(raw, Mapping):
        raise ir.InfrastructureReliabilityError(f"route {name!r} must be a mapping")
    if access_mode not in ("local", "remote"):
        raise ir.InfrastructureReliabilityError("route_access_modes values must be local or remote")
    if access_mode == "local":
        _assert_local_raw(name, raw)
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
    normalized = {
        "access_mode": access_mode,
        "local_code": _norm_local_code(local_code) if access_mode == "local" else None,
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

    if "access_mode" in raw:
        raise ir.InfrastructureReliabilityError(
            "set access mode with infrastructure_reliability.route_access_modes, "
            "not inside immutable route bodies"
        )
    if access_mode == "local":
        _assert_local_route(name, normalized)
    return normalized


def _norm_local_code(raw: Any) -> dict[str, Any]:
    """Reviewed complete code tree: no import/cache/shadow files outside its pins."""
    from hermes_cli import infrastructure_reliability as ir
    if (not isinstance(raw, Mapping) or set(raw) != {"root", "file_sha256"}
            or not isinstance(raw["root"], str) or not Path(raw["root"]).is_absolute()
            or not isinstance(raw["file_sha256"], Mapping) or not raw["file_sha256"]):
        raise ir.InfrastructureReliabilityError("local route needs route_local_code root and complete file_sha256 map")
    for name, digest in raw["file_sha256"].items():
        if (not isinstance(name, str) or not name or Path(name).is_absolute()
                or ".." in Path(name).parts or Path(name).as_posix() != name
                or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None):
            raise ir.InfrastructureReliabilityError("local code needs relative canonical file paths and SHA-256 pins")
    return {"root": raw["root"], "file_sha256": dict(raw["file_sha256"])}


def _assert_local_raw(name: str, raw: Mapping[str, Any]) -> None:
    from hermes_cli import infrastructure_reliability as ir
    specs = list(raw.get("mutation_commands") or []) + list(raw.get("read_only_commands") or [])
    for probe in (raw.get("probes") or {}).values():
        specs.extend(probe.get("commands") or [])
    if any(not isinstance(spec, Mapping) or spec.get("exact") is not True for spec in specs):
        raise ir.InfrastructureReliabilityError(f"local route {name!r} requires literal exact: true specs")


def _assert_local_route(name: str, route: Mapping[str, Any]) -> None:
    """Local is a reviewed-program declaration, not a network sandbox."""
    from hermes_cli import infrastructure_reliability as ir
    if any(route.get(key) for key in ("credentials", "loader", "ssh_config", "identity_files")):
        raise ir.InfrastructureReliabilityError(
            f"local route {name!r} cannot declare credentials, loader, or SSH material"
        )
    code = route["local_code"]
    pinned = {str(Path(code["root"]) / name) for name in code["file_sha256"]}
    if any(name not in pinned for name in route["required_files"]):
        raise ir.InfrastructureReliabilityError(f"local route {name!r} required_files must be pinned in its closed code tree")
    specs = list(route["mutation_commands"]) + list(route["read_only_commands"])
    for probe in route["probes"].values():
        specs.extend(probe["commands"])
    for spec in specs:
        argv = spec["argv"]
        if (not argv or not spec["exact"] or spec["remote"] is not None
                or not Path(argv[0]).is_absolute()
                or argv[0] not in route["required_files"] or argv[0] not in pinned):
            raise ir.InfrastructureReliabilityError(
                f"local route {name!r} requires exact absolute local argv, no remote "
                "specs, and each executable in required_files"
            )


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
    raw_routes = dict(section.get("routes") or {})
    modes = section.get("route_access_modes", {})
    if (not isinstance(modes, Mapping)
            or any(name not in raw_routes or mode not in ("local", "remote")
                   for name, mode in modes.items())):
        raise ir.InfrastructureReliabilityError(
            "route_access_modes must map configured route names to local or remote"
        )
    code = section.get("route_local_code", {})
    if (not isinstance(code, Mapping)
            or any(name not in raw_routes or modes.get(name) != "local" for name in code)):
        raise ir.InfrastructureReliabilityError("route_local_code may only name explicitly local configured routes")
    routes = {
        str(name): _norm_route(str(name), spec, defaults=defaults,
                               access_mode=modes.get(name, "remote"), local_code=code.get(name))
        for name, spec in raw_routes.items()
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
    snapshot = {
        "access_mode": route_policy["access_mode"],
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
    if route_policy["access_mode"] == "local":
        snapshot["local_binding"] = _local_binding(route_policy)
    return snapshot


def _local_binding(route: Mapping[str, Any]) -> dict[str, Any]:
    _assert_local_code_files(route["local_code"])
    hashes = {name: _local_file_hash(name) for name in route["required_files"]}
    return {"route": dict(route), "file_sha256": hashes}


def _local_owner_ids() -> set[int]:
    from hermes_cli import infrastructure_reliability as ir
    uid = os.getuid() if hasattr(os, "getuid") else None
    if uid is None:
        raise ir.InfrastructureReliabilityError("reviewed local code requires POSIX file ownership")
    return {0, uid}


def _assert_local_code_files(code: Mapping[str, Any]) -> None:
    from hermes_cli import infrastructure_reliability as ir
    root = Path(code["root"])
    expected = set(code["file_sha256"])
    directories = {"."}
    for name in expected:
        directories.update(str(parent) for parent in Path(name).parents)
    try:
        for name in sorted(directories):
            directory = root / name
            meta = directory.lstat()
            if (not stat.S_ISDIR(meta.st_mode) or meta.st_mode & 0o022
                    or meta.st_uid not in _local_owner_ids()):
                raise ValueError("code directory is unsafe")
            for child in directory.iterdir():
                relative = str(child.relative_to(root))
                info = child.lstat()
                if relative in directories and stat.S_ISDIR(info.st_mode):
                    continue
                if relative not in expected or not stat.S_ISREG(info.st_mode):
                    raise ValueError("code tree has an unreviewed entry")
        if any(_local_file_hash(str(root / name)) != digest
               for name, digest in code["file_sha256"].items()):
            raise ValueError("code hash drift")
    except (OSError, ValueError) as exc:
        raise ir.InfrastructureReliabilityError("local code tree or reviewed file hashes changed") from exc


def _assert_local_command_access(routes: Mapping[str, Any], candidates: list[list[str]],
                                 *, backend: Optional[str] = None) -> None:
    """Even an unprepared context/plan command cannot import unreviewed code."""
    from hermes_cli import infrastructure_reliability as ir
    from hermes_cli import infrastructure_reliability_commands as commands
    for route in routes.values():
        if route["access_mode"] != "local":
            continue
        specs = list(route["mutation_commands"]) + list(route["read_only_commands"])
        for probe in route["probes"].values():
            specs.extend(probe["commands"])
        if any(commands._spec_verb_matches(argv, spec) for argv in candidates for spec in specs):
            if backend is not None and backend != "local":
                raise ir.InfrastructureReliabilityError("local route requires the local backend")
            _assert_local_code_files(route["local_code"])


def _local_file_hash(name: str) -> str:
    """Never block on a FIFO or follow a substituted symlink while pinning code."""
    from hermes_cli import infrastructure_reliability as ir
    try:
        if not Path(name).is_absolute():
            raise ValueError("required file path is not absolute")
        fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(fd, "rb") as handle:
            meta = os.fstat(handle.fileno())
            if (not stat.S_ISREG(meta.st_mode) or meta.st_mode & 0o022
                    or meta.st_uid not in _local_owner_ids()):
                raise ValueError("required file is not regular or is writable by others")
            raw = handle.read(16 * 1024 * 1024 + 1)
            if len(raw) > 16 * 1024 * 1024:
                raise ValueError("required file exceeds 16 MiB")
        return hashlib.sha256(raw).hexdigest()
    except (OSError, ValueError) as exc:
        raise ir.InfrastructureReliabilityError(f"local route required file is unsafe or unreadable: {name}") from exc


def _assert_plan_access(plan: Mapping[str, Any], routes: Mapping[str, Any],
                        *, backend: Optional[str] = None) -> None:
    """Revalidate local plans before classification, evidence, and consumption."""
    from hermes_cli import infrastructure_reliability as ir
    frozen = plan.get("policy") or {}
    current = routes.get(plan["route"]) or {}
    old_mode = frozen.get("access_mode", "remote")
    new_mode = current.get("access_mode", "remote")
    if old_mode != new_mode:
        raise ir.InfrastructureReliabilityError("route access mode changed; re-prepare the action")
    if old_mode != "local":
        return
    if backend is not None and backend != "local":
        raise ir.InfrastructureReliabilityError("local route requires the local backend")
    if not current or frozen.get("local_binding") != _local_binding(current):
        raise ir.InfrastructureReliabilityError("local route policy or file hashes changed; restore or re-prepare")
    _assert_route_materials(str(plan["route"]), current)
    for spec in current["mutation_commands"]:
        if not os.access(spec["argv"][0], os.X_OK):
            raise ir.InfrastructureReliabilityError("local route executable is not executable")
