"""Resolve a mapped 1Password source in one CLI invocation when possible."""

from __future__ import annotations

import subprocess
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from pathlib import Path
from typing import Callable
from uuid import uuid4


def _fetch_template_batch(
    binary: Path,
    references: dict[str, str],
    *,
    environ: dict[str, str],
    account: str = "",
    timeout: float = 30,
) -> dict[str, str] | None:
    """Return resolved values, or None so callers retain per-reference reads.

    Random framing preserves embedded newlines without placing secret values
    in files or argv. References with template syntax use the original reader.
    """
    if any(any(char in reference for char in "{}$\r\n") for reference in references.values()):
        return None
    names = sorted(references)
    boundary = "HERMES_SECRET_BOUNDARY_" + uuid4().hex
    template = boundary.join("{{ " + references[name] + " }}" for name in names)
    command = [str(binary), "inject"]
    if account:
        command.extend(["--account", account])
    try:
        completed = subprocess.run(
            command, input=template, env=environ, capture_output=True,
            text=True, encoding="utf-8", errors="replace", timeout=timeout, check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if completed.returncode != 0:
        return None
    pieces = completed.stdout.split(boundary)
    if len(pieces) != len(names):
        return None
    values = dict(zip(names, (piece.rstrip("\r\n") for piece in pieces)))
    return {name: value for name, value in values.items() if value.strip()}


def _fetch_environment_batch(binary: Path, references: dict[str, str], *, environ: dict[str, str],
                             account: str, timeout: float) -> dict[str, str] | None:
    names = sorted(references)
    variables = ["HERMES_BATCH_REF_" + str(index) for index in range(len(names))]
    environment = dict(environ)
    environment.update({variable: references[name] for name, variable in zip(names, variables)})
    command = [str(binary), "run", "--no-masking"]
    if account:
        command.extend(["--account", account])
    command.extend(["--", sys.executable, "-I", "-c",
                    "import json,os,sys;json.dump([os.environ[name] for name in sys.argv[1:]],sys.stdout)",
                    *variables])
    try:
        completed = subprocess.run(command, env=environment, stdin=subprocess.DEVNULL,
                                   capture_output=True, text=True, encoding="utf-8", errors="replace",
                                   timeout=timeout, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if completed.returncode != 0:
        return None
    try:
        values = json.loads(completed.stdout)
    except (ValueError, TypeError):
        return None
    if not isinstance(values, list) or len(values) != len(names) or not all(isinstance(value, str) for value in values):
        return None
    return {name: value.rstrip("\r\n") for name, value in zip(names, values) if value.strip()}


def fetch_batch(binary: Path, references: dict[str, str], *, environ: dict[str, str],
                account: str = "", timeout: float = 30) -> dict[str, str] | None:
    """Resolve secrets through an isolated child; keep inject compatibility on older clients.

    The child's JSON travels only through captured pipes. Neither secret values
    nor authentication tokens enter argv or a persistent file.
    """
    if any(any(char in reference for char in "{}$\r\n") for reference in references.values()):
        return None
    values = _fetch_environment_batch(binary, references, environ=environ, account=account, timeout=timeout)
    if values is not None:
        return values
    return _fetch_template_batch(binary, references, environ=environ, account=account, timeout=timeout)


def read_references(reader: Callable[[str], str], references: dict[str, str]) -> tuple[dict[str, str], list[str]]:
    """Resolve independent fallbacks concurrently while retaining profile scope and error order."""
    resolved: dict[str, str] = {}
    warnings: list[str] = []
    if not references:
        return resolved, warnings
    with ThreadPoolExecutor(max_workers=min(8, len(references)), thread_name_prefix="op-read") as executor:
        pending = [(name, executor.submit(copy_context().run, reader, references[name]))
                   for name in sorted(references)]
        for name, future in pending:
            try:
                resolved[name] = future.result()
            except RuntimeError as error:
                warnings.append(str(error))
    return resolved, warnings
