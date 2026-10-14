from __future__ import annotations
import hashlib
import json
import os
import shlex
import time
from datetime import datetime, timezone, UTC
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional


def _split_top_level(command: str) -> tuple[list[str], set[str]]:
    """Split *command* on unquoted shell operators.

    Returns the top-level segments plus the shell features that were found.
    Quoting is honored so a mapped operation inside a quoted argument is not
    mistaken for a shell operator, and an unbalanced quote is reported rather
    than silently dropped.
    """
    from hermes_cli import infrastructure_reliability as ir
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
    from hermes_cli import infrastructure_reliability as ir
    try:
        argv = shlex.split(segment)
    except ValueError:
        return None
    return argv or None


def _nested_scripts(argv: list[str]) -> list[str]:
    """Return script strings passed to an interpreter via -c/-e."""
    from hermes_cli import infrastructure_reliability as ir
    if not argv:
        return []
    name = os.path.basename(argv[0])
    if name not in ir._INTERPRETERS:
        return []
    scripts = []
    for position, token in enumerate(argv[1:], start=1):
        if token in ir._SCRIPT_FLAGS and position + 1 < len(argv):
            scripts.append(argv[position + 1])
    return scripts


def _all_argvs(command: str, depth: int = 0) -> tuple[list[list[str]], set[str]]:
    """Return every argv reachable from *command*, including nested scripts."""
    from hermes_cli import infrastructure_reliability as ir
    segments, features = _split_top_level(command)
    argvs: list[list[str]] = []
    for segment in segments:
        argv = _argv_of(segment)
        if argv is None:
            features.add("unparsable")
            continue
        argvs.append(argv)
        if depth < ir._MAX_NEST_DEPTH:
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
    from hermes_cli import infrastructure_reliability as ir
    for index, token in enumerate(argv):
        if token in ir._SHELL_OPERATOR_TOKENS or token[:1] in (">", "<"):
            return argv[:index] or None
    return None


def _spec_verb_matches(argv: list[str], spec: Mapping[str, Any]) -> bool:
    """True when *argv* invokes this spec's operation, whatever its arguments.

    Argument count and argument binding are checked separately, so a mapped
    mutation carrying extra or wrong arguments is still recognised as that
    mutation and refused, rather than falling through as unclassified and
    running unrecorded.
    """
    from hermes_cli import infrastructure_reliability as ir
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
    from hermes_cli import infrastructure_reliability as ir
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
    from hermes_cli import infrastructure_reliability as ir
    return _spec_verb_matches(argv, spec) and _spec_arity_ok(argv, spec)


def _spec_binding_ok(
    argv: list[str], spec: Mapping[str, Any], plan: Optional[Mapping[str, Any]]
) -> bool:
    """True when every bound remote argument equals the prepared field.

    A spec with no bindings is always satisfied. A spec *with* bindings and no
    prepared plan is never satisfied: there is nothing to bind to.
    """
    from hermes_cli import infrastructure_reliability as ir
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
    from hermes_cli import infrastructure_reliability as ir
    return any(
        _spec_matches(argv, spec) and _spec_binding_ok(argv, spec, plan)
        for spec in specs
    )


def _route_mutation_text_hint(command: str, route: Mapping[str, Any]) -> bool:
    """Cheap containment check used only when argv parsing failed."""
    from hermes_cli import infrastructure_reliability as ir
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



def classify_mapped_mutation(plan, argvs, candidates, features, matched):
    from hermes_cli import infrastructure_reliability as ir
    route_name, matched_argv, matched_spec = matched[0]
    if (
        len(argvs) > 1
        or len(candidates) > len(argvs)
        or features & {"compound", "redirect", "substitution", "nested"}
    ):
        return ir.Classification(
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
        return ir.Classification(
            "reject",
            route=route_name,
            plan=None,
            reason=(
                f"route {route_name!r} mutation requires a prepared action; "
                "run `hermes kanban prepare` first"
            ),
        )
    if plan.get("route") != route_name:
        return ir.Classification(
            "reject",
            route=route_name,
            plan=plan,
            reason=(
                f"this task prepared route {plan.get('route')!r}; it cannot run a "
                f"{route_name!r} mutation without preparing that route"
            ),
        )
    if str(plan.get("mode") or "mutate") == "observe":
        return ir.Classification(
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
        return ir.Classification(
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
        return ir.Classification(
            "reject",
            route=route_name,
            plan=plan,
            reason=(
                f"this mutation's arguments do not match the prepared action "
                f"({bound}); a route mutation may only run against the exact "
                "operation this task prepared"
            ),
        )
    return ir.Classification("mutation", route=route_name, plan=plan)
