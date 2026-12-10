"""Behavior tests for the infrastructure reliability protocol.

These exercise the real seams with real imports: the real ``terminal_tool``
running real subprocesses, the real Kanban database, the real approval
authority driven through its existing gateway transport with a test sink in
place of a messaging platform, and the real ``complete_task`` /
``request_review`` transitions.

The route fixture is a local stand-in for a restricted SSH forced-command
account: a fake ``ssh`` front end that joins its remaining arguments into one
``SSH_ORIGINAL_COMMAND`` string, an exact operation map, and a rejection
receipt with exit 126 for anything else. That is the grammar the real
``proxmox-planka-smtp`` and ``proxmox-readonly`` routes use. Nothing here
contacts a real host, reads a secret, or sends a message.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest
import hermes_yaml as yaml

from hermes_cli import infrastructure_reliability as ir
from hermes_cli import infrastructure_reliability_evidence, infrastructure_reliability_policy
from hermes_cli import kanban as kanban_cli
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kb_connect
from hermes_cli import kanban_db_dispatch as kb_dispatch
from hermes_cli import kanban_db_notify as kbn
from approval import gate as approval_mod
from approval import context as approval_context
from tools.terminal_tool import terminal_tool


PROFILE = "infrastructure-ops"
UNRELATED_PROFILE = "personal-assistant"
ALIAS = "fixture-alias"
TARGET = "fixture-guest-154"
CANDIDATE = "6.0.0"
CONTEXT = "fixture-guest-154.local"
OPERATION = "fixture-guest-154-to-6-0-0"
OTHER_OPERATION = "fixture-other-app-to-9-9-9"


# ---------------------------------------------------------------------------
# fixture route: a local restricted forced-command stand-in
# ---------------------------------------------------------------------------

_BROKER = '''#!/usr/bin/env python3
"""Local stand-in for a restricted route operation binary."""
import json
import os
import sys
import time
import urllib.error
import urllib.request

STATE = {state!r}
APPLY_LOG = {apply_log!r}
TARGET = {target!r}
CANDIDATE = {candidate!r}
CONTEXT = {context!r}
APPLY_DELAY_FILE = {delay_file!r}


def read_state():
    try:
        with open(STATE) as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return {{}}


def main(argv):
    if not argv:
        return 2
    op = argv[0]
    if op == "fixture-context-v1":
        print(json.dumps({{"host": CONTEXT, "target": TARGET}}, sort_keys=True))
        return 0
    if op == "fixture-status-v1":
        print(json.dumps({{"read_only": True, "target": TARGET}}, sort_keys=True))
        return 0
    if op == "fixture-apply-v1":
        with open(APPLY_LOG, "a") as handle:
            handle.write("{{}}\\n".format(time.time()))
        with open(STATE, "w") as handle:
            json.dump({{"container": TARGET, "current_version": CANDIDATE}}, handle)
        try:
            with open(APPLY_DELAY_FILE) as handle:
                time.sleep(float(handle.read().strip() or 0))
        except (OSError, ValueError):
            pass
        print(json.dumps({{"changed": True, "operation": op}}, sort_keys=True))
        return 0
    if op == "fixture-run-approved":
        with open(APPLY_LOG, "a") as handle:
            handle.write("{{}}\\n".format(time.time()))
        with open(STATE, "w") as handle:
            json.dump({{
                "container": TARGET, "current_version": CANDIDATE,
                "operation": argv[1] if len(argv) > 1 else "",
            }}, handle)
        return 0
    if op == "fixture-verify-completed":
        state = read_state()
        wanted = argv[1] if len(argv) > 1 else ""
        # The far side keys its completion record on the operation id, exactly
        # as the deployed broker does: another operation's id finds no record.
        if not state or state.get("operation") != wanted:
            print("denied: no completed record for " + wanted[:80])
            return 1
        print(json.dumps({{
            "approval_id": wanted, "status": "completed",
            "container": state.get("container"),
            "current_version": state.get("current_version"),
            "target_version": state.get("current_version"),
            "healthy": True, "backup_verified": True,
        }}, sort_keys=True))
        return 0
    if op == "fixture-readback-v1":
        state = read_state()
        if not state:
            print(json.dumps({{
                "container": TARGET, "current_version": None,
                "status": "absent", "healthy": True, "backup_verified": True,
            }}, sort_keys=True))
            return 3
        print(json.dumps({{
            "container": state.get("container"),
            "current_version": state.get("current_version"),
            "status": "completed", "healthy": True, "backup_verified": True,
        }}, sort_keys=True))
        return 0
    if op == "credential":
        loader, names = argv[1], argv[2:]
        try:
            declared = {{
                line.strip() for line in open(loader).read().splitlines() if line.strip()
            }}
        except OSError:
            print(json.dumps({{"loader_ok": False}}))
            return 1
        missing = sorted(name for name in names if name not in declared)
        print(json.dumps({{"loader_ok": True, "missing": missing}}, sort_keys=True))
        return 1 if missing else 0
    if op == "destination":
        url = argv[1]
        try:
            with urllib.request.urlopen(url, timeout=5) as response:
                code = response.getcode()
        except (urllib.error.URLError, OSError) as exc:
            print(json.dumps({{"reachable": False, "error": type(exc).__name__}}))
            return 1
        print(json.dumps({{"reachable": True, "http_status": code}}, sort_keys=True))
        return 0 if code == 200 else 1
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''

_SSH = '''#!/usr/bin/env python3
"""Local stand-in for `ssh -F <config> <alias> <remote command>`.

Mirrors a restricted account: the remaining arguments are joined into one
SSH_ORIGINAL_COMMAND string, looked up in an exact operation map, and anything
else gets a rejection receipt with exit 126.
"""
import json
import os
import sys

BROKER = {broker!r}
ALIAS = {alias!r}
OPERATIONS = {{
    "fixture-context-v1", "fixture-status-v1",
    "fixture-apply-v1", "fixture-readback-v1",
}}
# The deployed restricted account requires the broker program name for its
# argument-taking generic verbs. These fixed fixture verbs model the named
# legacy exact-command exceptions.
BROKER_PROGRAM = "hermes-pve-manifest-broker"
ARGUMENT_OPERATIONS = {{"fixture-run-approved", "fixture-verify-completed"}}


def reject(operation):
    print(json.dumps({{
        "operation": operation[:80], "status": "failed",
        "changed": False, "mail_sent": False,
    }}, sort_keys=True))
    return 126


def main(argv):
    config = None
    while argv and argv[0].startswith("-"):
        if argv[0] == "-F":
            config = argv[1]
            argv = argv[2:]
        else:
            argv = argv[1:]
    if not argv:
        return reject("")
    alias, remote = argv[0], " ".join(argv[1:])
    if alias != ALIAS or config is None or not os.path.isfile(config):
        return reject(remote)
    tokens = remote.split()
    if remote in OPERATIONS:
        forward = [remote]
    elif tokens and tokens[0] == BROKER_PROGRAM:
        tokens = tokens[1:]
        if tokens and tokens[0] in ARGUMENT_OPERATIONS and len(tokens) == 2:
            forward = tokens
        else:
            return reject(remote)
    else:
        return reject(remote)
    env = {{"PATH": os.environ.get("PATH", ""), "LANG": "C"}}
    os.execve(sys.executable, [sys.executable, BROKER] + forward, env)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
'''


class _Silent(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        return


class Fixture:
    """Everything a test needs to drive one enrolled infrastructure task."""

    def __init__(self, home: Path, root: Path, port: int, server):
        self.home = home
        self.root = root
        self.port = port
        self.server = server
        self.bin = root / "bin"
        self.ssh = self.bin / "fixture-ssh"
        self.broker = self.bin / "fixture-broker"
        self.loader = self.bin / "fixture-loader"
        self.ssh_config = root / "ssh" / "config"
        self.identity = root / "ssh" / "fixture_ed25519"
        self.state = root / "state.json"
        self.apply_log = root / "applies.log"
        self.delay_file = root / "apply-delay"

    # -- commands ---------------------------------------------------------
    def remote(self, operation: str) -> str:
        return f"{self.ssh} -F {self.ssh_config} {ALIAS} {operation}"

    @property
    def mutate(self) -> str:
        return self.remote("fixture-apply-v1")

    @property
    def readback(self) -> str:
        return self.remote("fixture-readback-v1")

    def run_approved(self, operation: str) -> str:
        return self.remote(
            f"hermes-pve-manifest-broker fixture-run-approved {operation}"
        )

    def verify_completed(self, operation: str) -> str:
        return self.remote(
            f"hermes-pve-manifest-broker fixture-verify-completed {operation}"
        )

    @property
    def context_probe(self) -> str:
        return self.remote("fixture-context-v1")

    @property
    def status_probe(self) -> str:
        return self.remote("fixture-status-v1")

    @property
    def credential_probe(self) -> str:
        return (
            f"{sys.executable} {self.broker} credential {self.loader} "
            "FIXTURE_TOKEN_ID FIXTURE_TOKEN_SECRET"
        )

    @property
    def destination_probe(self) -> str:
        return (
            f"{sys.executable} {self.broker} destination "
            f"http://127.0.0.1:{self.port}/health"
        )

    # -- helpers ----------------------------------------------------------
    def applies(self) -> int:
        if not self.apply_log.exists():
            return 0
        return len([
            line for line in self.apply_log.read_text().splitlines() if line.strip()
        ])

    def write_config(self, **overrides) -> None:
        section = {
            "enabled": True,
            "adoption_cutoff": int(time.time()) - 3600,
            "profiles": [PROFILE],
            "evidence_max_age_seconds": 900,
            "approval_ttl_seconds": 900,
            "max_attempts": 2,
            "routes": {
                "fixture-guest": {
                    "description": "local restricted route fixture",
                    "credentials": ["FIXTURE_TOKEN_ID", "FIXTURE_TOKEN_SECRET"],
                    "loader": str(self.loader),
                    "ssh_config": str(self.ssh_config),
                    "identity_files": [str(self.identity)],
                    "required_probes": ["credential", "context", "destination"],
                    "mutation_commands": [
                        {
                            "argv": [str(self.ssh), "-F", str(self.ssh_config), ALIAS],
                            "remote": {"exact": "fixture-apply-v1"},
                        }
                    ],
                    "read_only_commands": [
                        {
                            "argv": [str(self.ssh), "-F", str(self.ssh_config), ALIAS],
                            "remote": {"exact": "fixture-status-v1"},
                        }
                    ],
                    "probes": {
                        "credential": {
                            "role": "credential",
                            "commands": [
                                {
                                    "argv": [
                                        sys.executable,
                                        str(self.broker),
                                        "credential",
                                        str(self.loader),
                                        "FIXTURE_TOKEN_ID",
                                        "FIXTURE_TOKEN_SECRET",
                                    ],
                                    "exact": True,
                                }
                            ],
                        },
                        "context": {
                            "role": "context",
                            "commands": [
                                {
                                    "argv": [
                                        str(self.ssh),
                                        "-F",
                                        str(self.ssh_config),
                                        ALIAS,
                                    ],
                                    "remote": {"exact": "fixture-context-v1"},
                                }
                            ],
                            "assert_json": [
                                {"path": "host", "equals_prepared": "target_context"},
                                {"path": "target", "equals_prepared": "target"},
                            ],
                        },
                        "destination": {
                            "role": "destination",
                            "commands": [
                                {
                                    "argv": [
                                        sys.executable,
                                        str(self.broker),
                                        "destination",
                                        f"http://127.0.0.1:{self.port}/health",
                                    ],
                                    "exact": True,
                                }
                            ],
                        },
                        "readback": {
                            "role": "readback",
                            "primary": True,
                            "commands": [
                                {
                                    "argv": [
                                        str(self.ssh),
                                        "-F",
                                        str(self.ssh_config),
                                        ALIAS,
                                    ],
                                    "remote": {"exact": "fixture-readback-v1"},
                                }
                            ],
                            "success_exit_codes": [0],
                            "applied_exit_codes": [0],
                            "absent_exit_codes": [3],
                            "assert_json": [
                                {"path": "container", "equals_prepared": "target"},
                                {
                                    "path": "current_version",
                                    "equals_prepared": "candidate",
                                },
                                {"path": "status", "equals": "completed"},
                            ],
                        },
                    },
                },
                # Mirrors the deployed generic broker: both the mutation and
                # the primary readback take one operation id, and both are
                # bound to the operation the task prepared.
                "fixture-operation": {
                    "description": "a route whose commands take an operation id",
                    "credentials": ["FIXTURE_TOKEN_ID", "FIXTURE_TOKEN_SECRET"],
                    "loader": str(self.loader),
                    "ssh_config": str(self.ssh_config),
                    "identity_files": [str(self.identity)],
                    "required_probes": ["context"],
                    "mutation_commands": [
                        {
                            "argv": [str(self.ssh), "-F", str(self.ssh_config), ALIAS],
                            "remote": {
                                "prefix": [
                                    "hermes-pve-manifest-broker",
                                    "fixture-run-approved",
                                ],
                                "max_args": 3,
                                "args_equal_prepared": {2: "operation"},
                            },
                        }
                    ],
                    "read_only_commands": [],
                    "probes": {
                        "context": {
                            "role": "context",
                            "commands": [
                                {
                                    "argv": [
                                        str(self.ssh),
                                        "-F",
                                        str(self.ssh_config),
                                        ALIAS,
                                    ],
                                    "remote": {"exact": "fixture-context-v1"},
                                }
                            ],
                            "assert_json": [
                                {"path": "host", "equals_prepared": "target_context"},
                                {"path": "target", "equals_prepared": "target"},
                            ],
                        },
                        "completion": {
                            "role": "readback",
                            "primary": True,
                            "commands": [
                                {
                                    "argv": [
                                        str(self.ssh),
                                        "-F",
                                        str(self.ssh_config),
                                        ALIAS,
                                    ],
                                    "remote": {
                                        "prefix": [
                                            "hermes-pve-manifest-broker",
                                            "fixture-verify-completed",
                                        ],
                                        "max_args": 3,
                                        "args_equal_prepared": {2: "operation"},
                                    },
                                }
                            ],
                            "success_exit_codes": [0],
                            "applied_exit_codes": [0],
                            "absent_exit_codes": [],
                            "assert_json": [
                                {"path": "approval_id", "equals_prepared": "operation"},
                                {"path": "container", "equals_prepared": "target"},
                                {
                                    "path": "current_version",
                                    "equals_prepared": "candidate",
                                },
                                {"path": "status", "equals": "completed"},
                                {"path": "healthy", "equals": True},
                                {"path": "backup_verified", "equals": True},
                            ],
                        },
                    },
                },
            },
        }
        section.update(overrides)
        path = self.home / "config.yaml"
        raw = yaml.safe_load(path.read_text()) if path.exists() else {}
        raw = raw if isinstance(raw, dict) else {}
        raw.setdefault("kanban", {})["infrastructure_reliability"] = section
        path.write_text(yaml.safe_dump(raw, sort_keys=True))
        # load_config caches on (mtime_ns, size); a same-second rewrite of the
        # same length would otherwise be invisible.
        os.utime(path, (time.time() + 1, time.time() + 1))


@pytest.fixture
def fx(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    for profile in (PROFILE, UNRELATED_PROFILE):
        profile_dir = home / "profiles" / profile
        profile_dir.mkdir(parents=True)
        (profile_dir / "profile.yaml").write_text(f"name: {profile}\n")

    root = tmp_path / "route"
    (root / "bin").mkdir(parents=True)
    (root / "ssh").mkdir(parents=True)

    server = HTTPServer(("127.0.0.1", 0), _Silent)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    fixture = Fixture(home, root, port, server)
    fixture.broker.write_text(
        _BROKER.format(
            state=str(fixture.state),
            apply_log=str(fixture.apply_log),
            target=TARGET,
            candidate=CANDIDATE,
            context=CONTEXT,
            delay_file=str(fixture.delay_file),
        )
    )
    fixture.ssh.write_text(_SSH.format(broker=str(fixture.broker), alias=ALIAS))
    fixture.broker.chmod(0o700)
    fixture.ssh.chmod(0o700)
    fixture.loader.write_text("FIXTURE_TOKEN_ID\nFIXTURE_TOKEN_SECRET\n")
    fixture.loader.chmod(0o700)
    fixture.ssh_config.write_text(f"Host {ALIAS}\n    HostName 127.0.0.1\n")
    fixture.identity.write_text("not-a-real-key\n")
    fixture.identity.chmod(0o600)
    fixture.write_config()

    kb.init_db()
    yield fixture
    server.shutdown()
    server.server_close()


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------


def _make_task(assignee=PROFILE, *, claim=True):
    with kb_connect.connect_closing() as conn:
        created = kb.create_task(
            conn,
            title="fixture infrastructure action",
            assignee=assignee,
        )
        task_id = getattr(created, "id", created)
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL, "
                "current_run_id=NULL WHERE id = ?",
                (task_id,),
            )
        if claim:
            kb.claim_task(conn, task_id)
        return task_id


def _new_run(task_id: str) -> int:
    """End the current run and claim the task again, as a restart would."""
    with kb_connect.connect_closing() as conn:
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE task_runs SET status='crashed', outcome='crashed', ended_at=? "
                "WHERE task_id = ? AND ended_at IS NULL",
                (int(time.time()), task_id),
            )
            conn.execute(
                "UPDATE tasks SET status='ready', claim_lock=NULL, claim_expires=NULL, "
                "current_run_id=NULL WHERE id = ?",
                (task_id,),
            )
        kb.claim_task(conn, task_id)
        return ir.current_run_id(conn, task_id)


def _prepare(task_id, **overrides):
    fields = {
        "route": "fixture-guest",
        "target": TARGET,
        "candidate": CANDIDATE,
        "intent": "apply the fixture configuration",
        "target_context": CONTEXT,
    }
    fields.update(overrides)
    with kb_connect.connect_closing() as conn:
        return ir.prepare_action(conn, task_id, **fields)


def _run(fx: Fixture, task_id: str, command: str, **kwargs) -> dict:
    """Run a command through the real terminal tool as this task's worker."""
    prior = os.environ.get("HERMES_KANBAN_TASK")
    os.environ["HERMES_KANBAN_TASK"] = task_id
    try:
        return json.loads(terminal_tool(command, task_id=task_id, **kwargs))
    finally:
        if prior is None:
            os.environ.pop("HERMES_KANBAN_TASK", None)
        else:
            os.environ["HERMES_KANBAN_TASK"] = prior


def _run_required_probes(fx: Fixture, task_id: str) -> None:
    for command in (fx.credential_probe, fx.context_probe, fx.destination_probe):
        result = _run(fx, task_id, command)
        assert result["exit_code"] == 0, (command, result)


def _events(task_id, kind):
    with kb_connect.connect_closing() as conn:
        return ir._event_rows(conn, task_id, (kind,))


def _kanban_cli(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="hermes")
    kanban_cli.build_parser(parser.add_subparsers(dest="command"))
    return kanban_cli.kanban_command(parser.parse_args(["kanban", *argv]))


class ApprovalSink:
    """Stand-in for a messaging platform on the existing approval transport.

    It records the approval cards the gateway would have sent and answers
    through the real ``resolve_gateway_approval`` entry point. No message is
    ever sent anywhere.
    """

    def __init__(self, session_key: str, answer: str = "once", delay: float = 0.0):
        self.session_key = session_key
        self.answer = answer
        self.delay = delay
        self.cards: list[dict] = []

    def __call__(self, card: dict) -> None:
        self.cards.append(dict(card))
        if self.answer is None:
            return

        def _respond():
            if self.delay:
                time.sleep(self.delay)  # health: allow HX013 -- delayed approval delivery is the behavior under test
            approval_mod.resolve_gateway_approval(self.session_key, self.answer)

        threading.Thread(target=_respond, daemon=True).start()


@pytest.fixture
def approvals(monkeypatch: pytest.MonkeyPatch):
    """Route approvals through the existing gateway transport with a sink."""
    monkeypatch.setenv("HERMES_GATEWAY_SESSION", "1")
    monkeypatch.setenv("HERMES_SESSION_KEY", "infra-test-session")
    monkeypatch.setattr(approval_context, "_get_approval_timeout", lambda: 10)
    created: list[ApprovalSink] = []

    def _install(answer="once", delay=0.0):
        key = approval_mod.get_current_session_key()
        sink = ApprovalSink(key, answer=answer, delay=delay)
        approval_mod.register_gateway_notify(key, sink)
        created.append(sink)
        return sink

    yield _install
    for sink in created:
        approval_mod.unregister_gateway_notify(sink.session_key)


def _apply_once(fx: Fixture, task_id: str, approvals) -> dict:
    sink = approvals()
    result = _run(fx, task_id, fx.mutate)
    assert sink.cards, "the approval card was never delivered to the transport"
    return result


# ---------------------------------------------------------------------------
# enrollment and applicability
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# command admission
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# readiness probes: real credentials, real reachability, real target context
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# approval through the existing authority
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# unknown outcomes, restart, exactly-once
# ---------------------------------------------------------------------------


_WORKER = """
import json, os, sys, threading, time
sys.path.insert(0, {repo!r})
os.environ["HERMES_HOME"] = {home!r}
os.environ["HERMES_KANBAN_TASK"] = {task!r}
os.environ["HERMES_GATEWAY_SESSION"] = "1"
os.environ["HERMES_SESSION_KEY"] = "infra-test-session"
from approval import gate as approval_mod
from tools.terminal_tool import terminal_tool

from approval import context as approval_context
approval_context._get_approval_timeout = lambda: 10
key = approval_mod.get_current_session_key()


def sink(card):
    def answer():
        time.sleep(0.2)
        approval_mod.resolve_gateway_approval(key, "once")
    threading.Thread(target=answer, daemon=True).start()


if {want_approval!r}:
    approval_mod.register_gateway_notify(key, sink)
result = terminal_tool({command!r}, task_id={task!r})
sys.stdout.write("RESULT" + result + "\\n")
"""


def _worker_script(tmp_path: Path, *, home, task, command, want_approval) -> Path:
    path = tmp_path / f"worker-{abs(hash((task, command))) % 100000}.py"
    path.write_text(
        _WORKER.format(
            repo=str(Path(kb.__file__).resolve().parents[1]),
            home=str(home),
            task=task,
            command=command,
            want_approval=want_approval,
        )
    )
    return path


def _run_worker(script: Path, *, kill_when=None, timeout=90):
    """Run a genuinely fresh worker process, optionally killing it mid-command."""
    proc = subprocess.Popen(
        [sys.executable, str(script)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if kill_when is not None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if kill_when():
                proc.kill()
                proc.wait(timeout=30)
                return None
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        proc.kill()
        proc.wait(timeout=30)
        raise AssertionError("the worker never reached the interruption point")
    out, err = proc.communicate(timeout=timeout)
    for line in out.splitlines():
        if line.startswith("RESULT"):
            return json.loads(line[len("RESULT") :])
    raise AssertionError(f"worker produced no result\nstdout:{out}\nstderr:{err}")


# ---------------------------------------------------------------------------
# evidence and the review/done gate
# ---------------------------------------------------------------------------


def _complete(task_id, **kwargs):
    with kb_connect.connect_closing() as conn:
        return kb.complete_task(conn, task_id, summary="applied and verified", **kwargs)


# ---------------------------------------------------------------------------
# concurrency
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# configuration validation
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# observation-only completion: a diagnostic or no-change task still needs a
# real reading, and still cannot mutate
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# credential, context, and target checks against the real route response
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# approval delivery across a real worker interruption
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# operation-id binding: one operation's result can never certify another's task
# ---------------------------------------------------------------------------


def _prepare_operation(task_id, **overrides):
    fields = {
        "route": "fixture-operation",
        "target": TARGET,
        "candidate": CANDIDATE,
        "intent": "apply the approved fixture operation",
        "target_context": CONTEXT,
        "operation": OPERATION,
    }
    fields.update(overrides)
    with kb_connect.connect_closing() as conn:
        return ir.prepare_action(conn, task_id, **fields)


# ---------------------------------------------------------------------------
# deployment shape: the policy lives in each PROFILE's own config.yaml, the
# board is shared, and `profiles` filters on the task's assignee
# ---------------------------------------------------------------------------


# A structurally valid policy that maps nothing runnable. These tests are about
# which profile reads which file and which assignee is covered, so no route
# command is ever executed.
_SHAPE_POLICY = {
    "enabled": True,
    "adoption_cutoff": "2000-01-01T00:00:00Z",
    "profiles": ["infrastructure-ops"],
    "evidence_max_age_seconds": 900,
    "approval_ttl_seconds": 900,
    "max_attempts": 2,
    "routes": {
        "shape-check": {
            "description": "no command is ever run from this route",
            "credentials": [],
            "loader": "",
            "ssh_config": "",
            "identity_files": [],
            "required_probes": ["readback"],
            "mutation_commands": [],
            "read_only_commands": [],
            "probes": {
                "readback": {
                    "role": "readback",
                    "primary": True,
                    "commands": [{"argv": ["/bin/echo", "shape-check"], "exact": True}],
                    "success_exit_codes": [0],
                    "applied_exit_codes": [0],
                    "absent_exit_codes": [],
                    "assert_line_equals": "shape-check",
                },
            },
        },
    },
}

_DEPLOY_PROFILES = ("infrastructure-ops", "chief-of-staff", "business-finance")

_SETUP_SCRIPT = """
import json, os, sys, time
sys.path.insert(0, {repo!r})
os.environ["HERMES_HOME"] = {home!r}
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kb_connect

kb.init_db()
ids = {{}}
with kb_connect.connect_closing() as conn:
    for key, assignee in {tasks!r}:
        created = kb.create_task(conn, title="deployment shape " + key, assignee=assignee)
        task_id = getattr(created, "id", created)
        with kb.write_txn(conn):
            conn.execute(
                "UPDATE tasks SET status='ready', claim_lock=NULL, "
                "claim_expires=NULL, current_run_id=NULL WHERE id = ?",
                (task_id,),
            )
        ids[key] = task_id
print("RESULT" + json.dumps(ids))
"""

_PROBE_SCRIPT = """
import json, os, sys
sys.path.insert(0, {repo!r})
os.environ["HERMES_HOME"] = {home!r}
from hermes_cli import infrastructure_reliability as ir
from hermes_cli import infrastructure_reliability_evidence, infrastructure_reliability_policy
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kb_connect
from hermes_cli.config import get_config_path

out = {{"config_path": str(get_config_path())}}
with kb_connect.connect_closing() as conn:
    try:
        out["applicable"] = ir.applies_to_task(conn, {task!r})
    except ir.InfrastructureReliabilityError as exc:
        out["applicable"] = None
        out["config_error"] = str(exc)
    ok, reason = ir.validate_handoff(conn, {task!r})
    out["handoff_ok"] = ok
    out["handoff_reason"] = reason
    try:
        out["completed"] = kb.complete_task(conn, {task!r}, summary="fresh process")
    except Exception as exc:
        out["completed"] = None
        out["complete_error"] = "{{}}: {{}}".format(type(exc).__name__, exc)
print("RESULT" + json.dumps(out))
"""


def _run_fresh(tmp_path: Path, name: str, script: str) -> dict:
    """Run *script* in a genuinely fresh interpreter and return its result."""
    path = tmp_path / f"{name}.py"
    path.write_text(script)
    env = {
        k: v
        for k, v in os.environ.items()
        if k
        not in {
            "HERMES_HOME",
            "HERMES_KANBAN_HOME",
            "HERMES_KANBAN_TASK",
            "HERMES_PROFILE",
        }
    }
    proc = subprocess.run(
        [sys.executable, str(path)],
        check=False,
        env=env,
        timeout=180,
        capture_output=True,
        text=True,
    )
    for line in proc.stdout.splitlines():
        if line.startswith("RESULT"):
            return json.loads(line[len("RESULT") :])
    raise AssertionError(
        f"{name} produced no result\nstdout:{proc.stdout}\nstderr:{proc.stderr}"
    )


@pytest.fixture
def deployment(tmp_path: Path):
    """A production-shaped Hermes root: one shared board, per-profile configs.

    ``<root>/profiles/<name>`` is what a worker's HERMES_HOME really is, and
    ``kanban_home()`` resolves back to ``<root>`` from there, so every profile
    sees the same board. Each profile's policy comes from its own
    ``config.yaml``; the root ``<root>/config.yaml`` is not inherited.
    """
    root = tmp_path / "hermes-root"
    (root / "profiles").mkdir(parents=True)
    for profile in _DEPLOY_PROFILES:
        (root / "profiles" / profile).mkdir()
    # The root config exists and carries the policy. No profile may inherit it.
    (root / "config.yaml").write_text(
        yaml.safe_dump(
            {"kanban": {"infrastructure_reliability": _SHAPE_POLICY}},
            sort_keys=True,
        )
    )
    return root


def _install_policy(root: Path, profile: str, section=None) -> Path:
    path = root / "profiles" / profile / "config.yaml"
    body = _SHAPE_POLICY if section is None else section
    path.write_text(
        yaml.safe_dump(
            {"kanban": {"infrastructure_reliability": body}},
            sort_keys=True,
        )
    )
    return path


# ---------------------------------------------------------------------------
# cross-process approval handoff: the actual detached-worker path
#
# Everything below drives the real production code with the real headless
# identity: a separate process, stdin on /dev/null, HERMES_SESSION_SOURCE=kanban
# and HERMES_SINGLE_QUERY_SESSION=1, the real terminal entry point, a persisted
# Kanban DB, the real gateway notifier delivery method, and the real /approve
# and /deny handlers. No approval callback is ever installed in a worker
# process, and no test-only persistence stands in for the board.
#
# Known limitation, stated rather than hidden: the adapter is a local recorder.
# It proves the gateway resolved the right destination and handed the exact
# card to the transport it owns. It cannot prove a human being read the message.
# ---------------------------------------------------------------------------


import asyncio


from gateway.authz_mixin import GatewayAuthorizationMixin
from gateway.config import Platform, PlatformConfig
from gateway.kanban_watchers import (
    GatewayKanbanWatchersMixin,
    render_infra_approval_card,
)
from gateway.platforms.base import MessageEvent, SendResult
from gateway.session import SessionSource
from gateway.slash_commands import GatewaySlashCommandsMixin


CHAT_ID = "chief-operations-chat"
THREAD_ID = "thread-7"
USER_ID = "operator-1"


# The headless worker: exactly the identity hermes_cli.kanban_db._default_spawn
# gives a dispatched Kanban worker, with no approval transport of any kind.
_HEADLESS_WORKER = """
import json, os, sys
sys.path.insert(0, {repo!r})
os.environ["HERMES_HOME"] = {home!r}
os.environ["HERMES_KANBAN_TASK"] = {task!r}
os.environ["HERMES_KANBAN_RUN_ID"] = {run_id!r}
os.environ["HERMES_KANBAN_CLAIM_LOCK"] = {claim!r}
os.environ["HERMES_SESSION_SOURCE"] = "kanban"
os.environ["HERMES_SINGLE_QUERY_SESSION"] = "1"
os.environ.pop("HERMES_GATEWAY_SESSION", None)
os.environ.pop("HERMES_SESSION_KEY", None)
from tools.terminal_tool import terminal_tool
result = terminal_tool({command!r}, task_id={task!r})
sys.stdout.write("RESULT" + result + "\\n")
"""


def _headless_script(
    tmp_path: Path, *, home, task, command, run_id, claim="claim-1"
) -> Path:
    path = tmp_path / f"headless-{abs(hash((task, command, run_id))) % 1000000}.py"
    path.write_text(
        _HEADLESS_WORKER.format(
            repo=str(Path(kb.__file__).resolve().parents[1]),
            home=str(home),
            task=task,
            command=command,
            run_id=str(run_id or ""),
            claim=claim,
        )
    )
    return path


def _run_headless(script: Path, *, kill_when=None, timeout=90):
    """Run the worker exactly as the dispatcher does: detached, stdin /dev/null."""
    proc = subprocess.Popen(
        [sys.executable, str(script)],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if kill_when is not None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if kill_when():
                proc.kill()
                proc.wait(timeout=30)
                return None
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        proc.kill()
        proc.wait(timeout=30)
        raise AssertionError("the worker never reached the interruption point")
    out, err = proc.communicate(timeout=timeout)
    for line in out.splitlines():
        if line.startswith("RESULT"):
            return json.loads(line[len("RESULT") :])
    raise AssertionError(f"worker produced no result\nstdout:{out}\nstderr:{err}")


class LocalAdapter:
    """A local recorder standing in for a real chat adapter.

    It never opens a socket and never reads a credential. What it proves is
    that the gateway resolved this destination and handed it this exact card.
    """

    SUPPORTS_NATIVE_STREAMING = False

    def __init__(self, fail_times: int = 0, fail_forever: bool = False):
        self.sent: list[dict] = []
        self.fail_times = fail_times
        self.fail_forever = fail_forever
        self.failures = 0

    async def send(self, chat_id, text, metadata=None, **kwargs):
        if self.fail_forever or self.failures < self.fail_times:
            self.failures += 1
            raise RuntimeError("transport unavailable")
        self.sent.append({
            "chat_id": chat_id,
            "text": text,
            "metadata": dict(metadata or {}),
        })
        return SendResult(success=True, message_id=f"m{len(self.sent)}")


class FakeChief(
    GatewayAuthorizationMixin, GatewayKanbanWatchersMixin, GatewaySlashCommandsMixin
):
    """A gateway process holding only what the delivery and decision paths use.

    The methods exercised through it — ``_kanban_approval_delivery_tick``,
    ``_authorization_adapter``, ``_handle_approve_command``,
    ``_handle_deny_command`` — are the shipped ones, not copies.
    """

    def __init__(self, adapter=None, profile: str = PROFILE):
        self.adapters = {Platform.LOCAL: adapter} if adapter is not None else {}
        self._profile_adapters = {}
        self._profile = profile
        self._kanban_notifier_profile = profile
        self._kanban_dispatcher_lock_handle = None
        self._pending_approvals = {}

    def _active_profile_name(self):
        return self._profile


def _subscribe(
    task_id,
    *,
    chat_id=CHAT_ID,
    thread_id=THREAD_ID,
    user_id=USER_ID,
    profile=PROFILE,
    platform="local",
):
    with kb_connect.connect_closing() as conn:
        kbn.add_notify_sub(
            conn,
            task_id=task_id,
            platform=platform,
            chat_id=chat_id,
            thread_id=thread_id,
            user_id=user_id,
            chat_type="group",
            notifier_profile=profile,
        )


def _deliver(chief: FakeChief) -> int:
    return asyncio.run(chief._kanban_approval_delivery_tick())


def _slash(
    chief: FakeChief,
    text: str,
    *,
    chat_id=CHAT_ID,
    thread_id=THREAD_ID,
    user_id=USER_ID,
    profile=PROFILE,
) -> str:
    source = SessionSource(
        platform=Platform.LOCAL,
        chat_id=chat_id,
        chat_type="group",
        thread_id=thread_id,
        user_id=user_id,
        profile=profile,
    )
    event = MessageEvent(text=text, source=source, user_id=user_id)
    handler = (
        chief._handle_approve_command
        if text.startswith("/approve")
        else chief._handle_deny_command
    )
    return asyncio.run(handler(event))


def _requests(task_id):
    with kb_connect.connect_closing() as conn:
        return ir.approval_requests(conn, task_id)


def _pending(task_id):
    with kb_connect.connect_closing() as conn:
        return ir.pending_approval_requests(conn, task_id)


def _task_status(task_id):
    with kb_connect.connect_closing() as conn:
        return kb.get_task(conn, task_id).status


def _ask(fx, tmp_path, task_id, command=None):
    """Drive one real headless worker up to the point it records its request."""
    with kb_connect.connect_closing() as conn:
        run_id = ir.current_run_id(conn, task_id)
    result = _run_headless(
        _headless_script(
            tmp_path,
            home=fx.home,
            task=task_id,
            command=command if command is not None else fx.mutate,
            run_id=run_id,
        )
    )
    return result


@pytest.fixture
def fast_delivery(monkeypatch: pytest.MonkeyPatch):
    """Collapse the delivery backoff so a retry is observable in one test."""
    monkeypatch.setattr(ir, "_DELIVERY_BACKOFF_SECONDS", (0, 0, 0, 0, 0))


@pytest.fixture
def spawn_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Minimal enrolled-worker home; unlike ``fx`` it opens no local socket."""
    home = tmp_path / ".hermes"
    for profile in (PROFILE, UNRELATED_PROFILE):
        profile_dir = home / "profiles" / profile
        profile_dir.mkdir(parents=True)
        (profile_dir / "profile.yaml").write_text(f"name: {profile}\n")
    (home / "config.yaml").write_text(
        yaml.safe_dump(
            {
                "kanban": {
                    "infrastructure_reliability": {
                        "enabled": True,
                        "adoption_cutoff": int(time.time()) - 3600,
                        "profiles": [PROFILE],
                        "routes": {},
                    }
                }
            },
            sort_keys=True,
        )
    )
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    kb.init_db()
    return home
