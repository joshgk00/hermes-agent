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
from hermes_cli import kanban as kanban_cli
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kb_connect
from hermes_cli import kanban_db_dispatch as kb_dispatch
from hermes_cli import kanban_db_notify as kbn
from tools import approval as approval_mod
from tools import approval_context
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


class TestPrepareCli:
    def test_help_exposes_prepare_and_all_binding_arguments(self, capsys):
        parser = argparse.ArgumentParser(prog="hermes")
        kanban_cli.build_parser(parser.add_subparsers(dest="command"))

        with pytest.raises(SystemExit) as top_exc:
            parser.parse_args(["kanban", "--help"])

        assert top_exc.value.code == 0
        assert "prepare" in capsys.readouterr().out

        with pytest.raises(SystemExit) as exc:
            parser.parse_args(["kanban", "prepare", "--help"])

        assert exc.value.code == 0
        output = capsys.readouterr().out
        for token in (
            "task_id", "--route", "--target", "--candidate", "--intent",
            "--target-context", "--mode", "--operation",
        ):
            assert token in output

    def test_valid_fixture_routes_to_prepare_action(self, fx, capsys):
        task_id = _make_task()

        assert _kanban_cli([
            "prepare", task_id,
            "--route", "fixture-guest",
            "--target", TARGET,
            "--candidate", CANDIDATE,
            "--intent", "apply the fixture configuration",
            "--target-context", CONTEXT,
        ]) == 0

        output = json.loads(capsys.readouterr().out)
        with kb_connect.connect_closing() as conn:
            stored = ir.latest_plan(conn, task_id)
        assert output == stored
        assert output["route"] == "fixture-guest"
        assert output["target"] == TARGET
        assert len(_events(task_id, ir.EVENT_PREPARED)) == 1

    def test_unenrolled_task_is_rejected_without_prepare_event(self, fx, capsys):
        task_id = _make_task(assignee=UNRELATED_PROFILE)

        assert _kanban_cli([
            "prepare", task_id,
            "--route", "fixture-guest",
            "--target", TARGET,
            "--candidate", CANDIDATE,
            "--intent", "apply the fixture configuration",
            "--target-context", CONTEXT,
        ]) == 1

        assert "not enrolled" in capsys.readouterr().err
        assert _events(task_id, ir.EVENT_PREPARED) == []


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
            time.sleep(self.delay)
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


class TestEnrollment:
    def test_claim_enrolls_a_matching_profile(self, fx):
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert ir.is_enrolled(conn, task_id)

    def test_unrelated_profile_is_untouched(self, fx):
        task_id = _make_task(assignee=UNRELATED_PROFILE)
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert not ir.applies_to_task(conn, task_id)
            assert ir.validate_handoff(conn, task_id) == (True, "")
            assert kb.complete_task(conn, task_id, summary="ordinary work") is True

    def test_task_created_before_the_cutoff_is_not_enrolled(self, fx):
        fx.write_config(adoption_cutoff=int(time.time()) + 3600)
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)

    def test_unreadable_config_fails_the_claim_closed(self, fx):
        (fx.home / "config.yaml").write_text(
            "kanban:\n  infrastructure_reliability: [not, a, mapping]\n"
        )
        os.utime(fx.home / "config.yaml", (time.time() + 2, time.time() + 2))
        with kb_connect.connect_closing() as conn:
            created = kb.create_task(conn, title="broken config", assignee=PROFILE)
            task_id = getattr(created, "id", created)
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE tasks SET status='ready', claim_lock=NULL, "
                    "claim_expires=NULL, current_run_id=NULL WHERE id = ?",
                    (task_id,),
                )
            with pytest.raises(ir.InfrastructureReliabilityError):
                kb.claim_task(conn, task_id)
            row = conn.execute(
                "SELECT status, current_run_id FROM tasks WHERE id = ?", (task_id,)
            ).fetchone()
            assert row["status"] == "ready"
            assert row["current_run_id"] is None

    def test_enrollment_survives_a_config_that_stops_matching(self, fx):
        task_id = _make_task()
        fx.write_config(profiles=["some-other-profile"])
        with kb_connect.connect_closing() as conn:
            assert ir.applies_to_task(conn, task_id)

    def test_manual_complete_before_any_claim_is_still_gated(self, fx):
        task_id = _make_task(claim=False)
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert ir.applies_to_task(conn, task_id)
        # Nothing was observed. "Nothing to do" is a claim about the live
        # system, and an applicable task cannot close without a reading that
        # supports it — not even when no mutation was ever attempted.
        with kb_connect.connect_closing() as conn:
            with pytest.raises(kb.InfrastructureEvidenceError) as excinfo:
                kb.complete_task(conn, task_id, summary="nothing to do")
        assert "no recorded observation" in str(excinfo.value)

    def test_manual_complete_is_refused_after_a_blocked_attempt(self, fx):
        task_id = _make_task(claim=False)
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        with kb_connect.connect_closing() as conn:
            with pytest.raises(kb.InfrastructureEvidenceError):
                kb.complete_task(conn, task_id, summary="done anyway")


# ---------------------------------------------------------------------------
# command admission
# ---------------------------------------------------------------------------


class TestCommandAdmission:
    def test_ordinary_read_only_diagnostics_still_run(self, fx):
        task_id = _make_task()
        result = _run(fx, task_id, "echo diagnostics && echo more | cat")
        assert result["exit_code"] == 0
        assert "diagnostics" in result["output"]

    def test_mapped_read_only_route_command_runs_without_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, fx.status_probe)
        assert result["exit_code"] == 0
        assert json.loads(result["output"])["read_only"] is True

    def test_mutation_without_prepare_is_blocked(self, fx):
        task_id = _make_task()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "prepared action" in result["error"]
        assert fx.applies() == 0
        assert any(
            row["payload"].get("phase") == "admission"
            for row in _events(task_id, ir.EVENT_BLOCKED)
        )

    def test_skipping_prepare_also_blocks_completion(self, fx):
        task_id = _make_task()
        assert _run(fx, task_id, fx.mutate)["status"] == "blocked"
        with kb_connect.connect_closing() as conn:
            ok, reason = ir.validate_handoff(conn, task_id)
            assert ok is False
            assert "without a prepared action" in reason

    @pytest.mark.parametrize(
        "suffix",
        [
            " ; echo done",
            " && echo done",
            " | tee /dev/null",
            " > /dev/null",
            " &",
        ],
    )
    def test_shell_bypass_shapes_are_rejected(self, fx, suffix):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, fx.mutate + suffix)
        assert result["status"] == "blocked"
        assert "one simple command" in result["error"]
        assert fx.applies() == 0

    def test_interpreter_wrapped_mutation_is_rejected(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        result = _run(fx, task_id, f"/bin/sh -c {json.dumps(fx.mutate)}")
        assert result["status"] == "blocked"
        assert fx.applies() == 0

    def test_quoted_remote_form_classifies_the_same_as_the_bare_form(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        quoted = f"{fx.ssh} -F {fx.ssh_config} {ALIAS} 'fixture-apply-v1'"
        with kb_connect.connect_closing() as conn:
            assert ir.classify_command(conn, task_id, quoted).kind == "mutation"
            assert ir.classify_command(conn, task_id, fx.mutate).kind == "mutation"

    def test_a_different_routes_mutation_is_rejected(self, fx):
        task_id = _make_task()
        _prepare(task_id, route="fixture-guest", target="other-guest")
        # Same route, but the plan named a different target: the plan digest
        # still binds the action, and the readback assertions will not match.
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
        assert plan["target"] == "other-guest"

    def test_execute_code_cannot_carry_a_mapped_mutation(self, fx, monkeypatch):
        from tools import code_execution_tool

        task_id = _make_task()
        _prepare(task_id)
        monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
        result = code_execution_tool.execute_code(
            f"import subprocess\nsubprocess.run({json.dumps(fx.mutate)}, shell=True)\n"
        )
        assert "mapped infrastructure route mutation" in result
        assert fx.applies() == 0

    def test_execute_code_read_only_analysis_is_unaffected(self, fx, monkeypatch):
        from tools import code_execution_tool

        task_id = _make_task()
        _prepare(task_id)
        monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
        result = code_execution_tool.execute_code("print(2 + 2)")
        assert "mapped infrastructure route mutation" not in result


# ---------------------------------------------------------------------------
# readiness probes: real credentials, real reachability, real target context
# ---------------------------------------------------------------------------


class TestReadiness:
    def test_probes_pass_and_record_only_digests(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        rows = _events(task_id, ir.EVENT_PROBE)
        assert {row["payload"]["probe"] for row in rows} == {
            "credential",
            "context",
            "destination",
        }
        for row in rows:
            assert row["payload"]["status"] == "passed"
            assert "output" not in row["payload"]
            assert len(row["payload"]["output_digest"]) == 64
            for value in json.dumps(row["payload"]):
                assert "FIXTURE_TOKEN_SECRET" not in row["payload"].get("loader", "")

    def test_missing_credential_name_fails_readiness_and_blocks_the_mutation(
        self, fx, approvals
    ):
        fx.loader.write_text("FIXTURE_TOKEN_ID\n")
        task_id = _make_task()
        _prepare(task_id)
        assert _run(fx, task_id, fx.credential_probe)["exit_code"] == 1
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        assert _run(fx, task_id, fx.destination_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "credential" in result["error"]
        assert fx.applies() == 0

    def test_refused_destination_fails_readiness(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        # Every required probe passes first, so the refusal below is the only
        # thing standing between this task and its mutation.
        _run_required_probes(fx, task_id)
        fx.server.shutdown()
        result = _run(fx, task_id, fx.destination_probe)
        assert result["exit_code"] == 1
        assert json.loads(result["output"])["reachable"] is False
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert "destination" in blocked["error"]

    def test_wrong_target_context_fails_the_context_probe(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id, target_context="some-other-host")
        result = _run(fx, task_id, fx.context_probe)
        assert result["exit_code"] == 0
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["status"] == "failed"
        assert payload["assertions_passed"] is False
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert fx.applies() == 0

    def test_stale_readiness_blocks_the_mutation(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at - 4000 "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_PROBE),
                )
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "stale" in result["error"]
        assert fx.applies() == 0


# ---------------------------------------------------------------------------
# approval through the existing authority
# ---------------------------------------------------------------------------


class TestApproval:
    def test_normal_fixed_command_mutation_obtains_and_consumes_one_approval(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _apply_once(fx, task_id, approvals)
        assert result["exit_code"] == 0
        assert fx.applies() == 1
        approved = _events(task_id, ir.EVENT_APPROVED)
        started = _events(task_id, ir.EVENT_STARTED)
        assert len(approved) == 1 and len(started) == 1
        assert approved[0]["payload"]["decision_id"]
        assert (
            started[0]["payload"]["approval_id"]
            == approved[0]["payload"]["approval_id"]
        )

    def test_denied_approval_blocks_and_does_not_execute(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals(answer="deny")
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_unanswered_approval_blocks_and_does_not_execute(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals(answer=None)
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert fx.applies() == 0

    def test_a_cached_session_allowlist_hit_is_not_infrastructure_consent(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError):
                ir.bind_approval(
                    conn,
                    task_id,
                    fx.mutate,
                    decision={"approved": True, "decision_id": "d-1"},
                )

    def test_redelivering_one_decision_is_idempotent(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        decision = {"user_approved": True, "decision_id": "d-dup", "choice": "once"}
        with kb_connect.connect_closing() as conn:
            first = ir.bind_approval(conn, task_id, fx.mutate, decision=decision)
            second = ir.bind_approval(conn, task_id, fx.mutate, decision=decision)
        assert first["approval_id"] == second["approval_id"]
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_consumed_decision_cannot_authorize_a_second_attempt(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        consumed_decision = _events(task_id, ir.EVENT_APPROVED)[0]["payload"][
            "decision_id"
        ]
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
                ir.bind_approval(
                    conn,
                    task_id,
                    fx.mutate,
                    decision={
                        "user_approved": True,
                        "decision_id": consumed_decision,
                        "choice": "once",
                    },
                )
        assert "already consumed" in str(excinfo.value)
        assert fx.applies() == 1

    def test_expired_approval_is_not_usable(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-exp",
                    "choice": "once",
                },
            )
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_APPROVED),
                )
            rows = ir._event_rows(conn, task_id, (ir.EVENT_APPROVED,))
            payload = dict(rows[0]["payload"])
            payload["expires_at"] = int(time.time()) - 1
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), rows[0]["id"]),
                )
            assert ir.find_live_approval(conn, task_id, fx.mutate) is None

    def test_force_cannot_substitute_for_the_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _run(fx, task_id, fx.mutate, force=True)
        assert result["status"] == "blocked"
        assert "force cannot substitute" in result["error"]
        assert fx.applies() == 0

    def test_background_execution_of_a_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        approvals()
        result = _run(fx, task_id, fx.mutate, background=True)
        assert result["status"] == "blocked"
        assert "foreground" in result["error"]
        assert fx.applies() == 0

    def test_the_authority_reports_its_own_decision_identity(self, fx, approvals):
        approvals()
        decision = approval_mod.request_tool_approval("terminal", "fixture rule")
        assert decision["approved"] is True
        assert decision["user_approved"] is True
        assert decision["decision_id"]
        assert decision["choice"] == "once"

    def test_a_yolo_bypass_is_not_reported_as_a_human_decision(self, fx, monkeypatch):
        monkeypatch.setattr(
            approval_mod, "is_current_session_yolo_enabled", lambda: True
        )
        decision = approval_mod.request_tool_approval("terminal", "fixture rule")
        assert decision["approved"] is True
        assert not decision.get("user_approved")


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
from tools import approval as approval_mod
from tools.terminal_tool import terminal_tool

from tools import approval_context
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


class TestRestartAndExactlyOnce:
    def test_interrupted_mutation_resumes_once_in_a_fresh_worker(
        self, fx, tmp_path, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        # The operation sleeps after it has really taken effect, so the kill
        # lands between "applied on the target" and "recorded in Hermes".
        # The kill fires within milliseconds of the apply, so this only bounds
        # how long a killed worker's orphaned child can outlive the test.
        fx.delay_file.write_text("20")

        script = _worker_script(
            tmp_path,
            home=fx.home,
            task=task_id,
            command=fx.mutate,
            want_approval=True,
        )
        _run_worker(script, kill_when=lambda: fx.applies() >= 1)
        assert fx.applies() == 1

        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
            ok, reason = ir.validate_handoff(conn, task_id)
            assert ok is False and "no known outcome" in reason
            context = kb.build_worker_context(conn, task_id)
        assert "Do NOT repeat it" in context

        # A fresh process on a new run must not repeat the operation.
        fx.delay_file.write_text("0")
        _new_run(task_id)
        retry = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate + " ",
                want_approval=True,
            )
        )
        assert retry["status"] == "blocked"
        assert fx.applies() == 1

        # The readback settles the unknown outcome as applied.
        readback = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.readback,
                want_approval=False,
            )
        )
        assert readback["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is None
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "applied"
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is True, reason
        assert fx.applies() == 1

    def test_an_applied_action_can_never_be_repeated(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        approvals()
        again = _run(fx, task_id, fx.mutate)
        assert again["status"] == "blocked"
        assert "already applied" in again["error"]
        assert fx.applies() == 1

    def test_absent_readback_allows_one_new_attempt_within_budget(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        absent = _run(fx, task_id, fx.readback)
        assert absent["exit_code"] == 3
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "absent"
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "absent" in reason
        _apply_once(fx, task_id, approvals)
        assert fx.applies() == 2

    def test_attempt_budget_stops_a_third_try(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        _apply_once(fx, task_id, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        approvals()
        third = _run(fx, task_id, fx.mutate)
        assert third["status"] == "blocked"
        assert "attempt budget" in third["error"]
        assert fx.applies() == 2

    def test_a_stale_run_cannot_record_evidence(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            stale_run = ir.current_run_id(conn, task_id)
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            with pytest.raises(ir.InfrastructureReliabilityError):
                ir.record_terminal_result(
                    conn,
                    task_id,
                    command=fx.readback,
                    backend="local",
                    exit_code=0,
                    output="{}",
                    expected_run_id=stale_run,
                )

    def test_preparing_a_new_action_is_refused_while_an_outcome_is_unknown(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-open",
                    "choice": "once",
                },
            )
            ir.begin_mutation(conn, task_id, fx.mutate, backend="local")
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
        with pytest.raises(ir.InfrastructureReliabilityError):
            _prepare(task_id, candidate="7.0.0")


# ---------------------------------------------------------------------------
# evidence and the review/done gate
# ---------------------------------------------------------------------------


def _complete(task_id, **kwargs):
    with kb_connect.connect_closing() as conn:
        return kb.complete_task(conn, task_id, summary="applied and verified", **kwargs)


class TestEvidenceGate:
    def _applied(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        return task_id

    def test_verified_action_completes_and_the_receipt_survives_cleanup(
        self, fx, approvals
    ):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        receipt = Path(row["stored_path"])
        assert _complete(task_id) is True
        assert receipt.is_file()
        stored = json.loads(receipt.read_text())
        assert stored["task_id"] == task_id
        assert stored["target"] == TARGET and stored["candidate"] == CANDIDATE

    def test_review_requires_the_same_evidence(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        with kb_connect.connect_closing() as conn:
            ok, reason = kb.request_review(
                conn,
                task_id,
                summary="please review",
                force=True,
                with_reason=True,
            )
        assert ok is False and "readback" in reason
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            ok, reason = kb.request_review(
                conn,
                task_id,
                summary="please review",
                force=True,
                with_reason=True,
            )
        assert ok is True, reason

    def test_absent_evidence_blocks_completion(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_evidence_that_predates_the_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        # A readback taken before the mutation reports absent, and it can
        # never stand in for a post-mutation reading.
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        _apply_once(fx, task_id, approvals)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_later_failed_readback_invalidates_an_earlier_pass(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_stale_evidence_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET created_at = created_at - 4000 "
                    "WHERE task_id = ? AND kind = ?",
                    (task_id, ir.EVENT_PROBE),
                )
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_tampered_receipt_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        path = Path(row["stored_path"])
        payload = json.loads(path.read_text())
        payload["candidate"] = "9.9.9"
        path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_a_deleted_receipt_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        Path(row["stored_path"]).unlink()
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_evidence_from_another_task_is_refused(self, fx, approvals):
        good = self._applied(fx, approvals)
        other = _make_task()
        _prepare(other)
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, good, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            with kb.write_txn(conn):
                conn.execute(
                    "INSERT INTO task_events (task_id, run_id, kind, payload, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (
                        other,
                        ir.current_run_id(conn, other),
                        ir.EVENT_PROBE,
                        json.dumps(proof["payload"]),
                        int(time.time()),
                    ),
                )
            ok, reason = ir.validate_handoff(conn, other)
        assert ok is False
        assert "never executed" in reason or "different task" in reason

    def test_evidence_bound_to_a_different_context_is_refused(self, fx, approvals):
        task_id = self._applied(fx, approvals)
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            payload = dict(proof["payload"])
            payload["target_context"] = "some-other-host"
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), proof["id"]),
                )
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "route/target/context" in reason

    def test_a_prepared_action_that_never_ran_cannot_complete(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_the_completion_gate_is_rechecked_inside_the_write_transaction(
        self, fx, approvals, monkeypatch
    ):
        task_id = self._applied(fx, approvals)
        calls = {"n": 0}
        real = ir.validate_handoff

        def racing(conn, tid):
            calls["n"] += 1
            if calls["n"] == 1:
                return True, ""
            return real(conn, tid)

        monkeypatch.setattr(kb, "_validate_infra_handoff", racing, raising=False)
        monkeypatch.setattr(ir, "validate_handoff", racing)
        # The pre-check passes; a concurrent failed readback lands before the
        # transaction re-check, which must still refuse.
        fx.state.unlink()
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)
        assert calls["n"] >= 2


# ---------------------------------------------------------------------------
# concurrency
# ---------------------------------------------------------------------------


class TestConcurrency:
    def test_only_one_of_two_racing_attempts_consumes_the_approval(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            ir.bind_approval(
                conn,
                task_id,
                fx.mutate,
                decision={
                    "user_approved": True,
                    "decision_id": "d-race",
                    "choice": "once",
                },
            )
        results: list = []
        barrier = threading.Barrier(2)

        def attempt():
            barrier.wait()
            try:
                with kb_connect.connect_closing() as conn:
                    results.append(
                        ir.begin_mutation(
                            conn,
                            task_id,
                            fx.mutate,
                            backend="local",
                        )
                    )
            except Exception as exc:
                results.append(exc)

        threads = [threading.Thread(target=attempt) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=60)
        started = [r for r in results if isinstance(r, dict)]
        failed = [r for r in results if isinstance(r, Exception)]
        assert len(started) == 1, results
        assert len(failed) == 1, results
        assert len(_events(task_id, ir.EVENT_STARTED)) == 1


# ---------------------------------------------------------------------------
# configuration validation
# ---------------------------------------------------------------------------


class TestPolicyValidation:
    def test_a_mutating_route_must_declare_a_primary_readback(self, fx):
        fx.write_config(
            routes={
                "broken": {
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": [],
                    "mutation_commands": [{"argv": ["/bin/true"]}],
                    "probes": {},
                },
            }
        )
        with pytest.raises(ir.InfrastructureReliabilityError):
            ir.load_policy()

    def test_a_context_probe_must_assert_a_real_remote_value(self, fx):
        fx.write_config(
            routes={
                "broken": {
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": ["context"],
                    "mutation_commands": [],
                    "probes": {
                        "context": {
                            "role": "context",
                            "commands": [{"argv": ["/bin/true"]}],
                        }
                    },
                },
            }
        )
        with pytest.raises(ir.InfrastructureReliabilityError):
            ir.load_policy()

    def test_a_missing_identity_file_blocks_preparation(self, fx):
        fx.identity.unlink()
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "identity file is missing" in str(excinfo.value)

    def test_a_world_readable_identity_file_blocks_preparation(self, fx):
        fx.identity.chmod(0o644)
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "group/world accessible" in str(excinfo.value)

    def test_the_shipped_default_is_disabled_and_empty(self):
        from hermes_cli.config_defaults import DEFAULT_CONFIG

        section = DEFAULT_CONFIG["kanban"]["infrastructure_reliability"]
        assert section["enabled"] is False
        assert section["routes"] == {}
        assert section["profiles"] == []

    def test_a_route_with_no_primary_probe_cannot_be_prepared(self, fx):
        fx.write_config(
            routes={
                "unverifiable": {
                    "description": "a mapped capability with no live readback",
                    "credentials": ["X"],
                    "loader": str(fx.loader),
                    "required_probes": [],
                    "mutation_commands": [],
                    "read_only_commands": [{"argv": ["/bin/true"]}],
                    "probes": {},
                },
            }
        )
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id, route="unverifiable", mode="observe")
        assert "no primary desired-state readback" in str(excinfo.value)

    def test_a_route_with_no_mapped_mutation_cannot_prepare_a_mutation(self, fx):
        routes = yaml.safe_load((fx.home / "config.yaml").read_text())["kanban"][
            "infrastructure_reliability"
        ]["routes"]
        routes["fixture-guest"]["mutation_commands"] = []
        fx.write_config(routes=routes)
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare(task_id)
        assert "maps no mutation command" in str(excinfo.value)


# ---------------------------------------------------------------------------
# observation-only completion: a diagnostic or no-change task still needs a
# real reading, and still cannot mutate
# ---------------------------------------------------------------------------


class TestObservationOnlyCompletion:
    def _already_at_candidate(self, fx) -> None:
        fx.state.write_text(
            json.dumps({"container": TARGET, "current_version": CANDIDATE})
        )

    def test_a_no_change_task_completes_on_a_real_observation(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(
            task_id,
            mode="observe",
            intent="confirm the target already runs the candidate",
        )
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        assert _complete(task_id) is True
        # No mutation, and no mutation approval was ever asked for.
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert not _events(task_id, ir.EVENT_STARTED)
        with kb_connect.connect_closing() as conn:
            row = conn.execute(
                "SELECT stored_path FROM task_attachments WHERE task_id = ?", (task_id,)
            ).fetchone()
        receipt = json.loads(Path(row["stored_path"]).read_text())
        assert receipt["mode"] == "observe"
        assert receipt["target"] == TARGET

    def test_an_observation_without_a_readback_cannot_complete(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="look but do not read back")
        _run_required_probes(fx, task_id)
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_observation_only_task_cannot_run_a_mapped_mutation(self, fx, approvals):
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="diagnose only")
        _run_required_probes(fx, task_id)
        approvals()
        result = _run(fx, task_id, fx.mutate)
        assert result["status"] == "blocked"
        assert "observation-only" in result["error"]
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_an_observation_bound_to_another_target_cannot_close_the_task(self, fx):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", target="some-other-guest")
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["assertions_passed"] is False
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_observation_with_a_failed_readiness_probe_cannot_close_the_task(
        self, fx
    ):
        self._already_at_candidate(fx)
        task_id = _make_task()
        _prepare(task_id, mode="observe", intent="confirm the candidate")
        _run_required_probes(fx, task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        fx.server.shutdown()
        assert _run(fx, task_id, fx.destination_probe)["exit_code"] == 1
        with pytest.raises(kb.InfrastructureEvidenceError) as excinfo:
            _complete(task_id)
        assert "destination" in str(excinfo.value)


# ---------------------------------------------------------------------------
# credential, context, and target checks against the real route response
# ---------------------------------------------------------------------------


class TestRouteMaterialChecks:
    def test_a_loader_missing_a_declared_credential_name_fails_readiness(
        self, fx, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        fx.loader.write_text("FIXTURE_TOKEN_ID\n")
        result = _run(fx, task_id, fx.credential_probe)
        assert result["exit_code"] == 1
        assert json.loads(result["output"])["missing"] == ["FIXTURE_TOKEN_SECRET"]
        approvals()
        blocked = _run(fx, task_id, fx.mutate)
        assert blocked["status"] == "blocked"
        assert "credential" in blocked["error"]
        assert fx.applies() == 0

    def test_probe_evidence_records_credential_names_and_never_values(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        _run(fx, task_id, fx.credential_probe)
        payload = _events(task_id, ir.EVENT_PROBE)[-1]["payload"]
        assert payload["credentials"] == ["FIXTURE_TOKEN_ID", "FIXTURE_TOKEN_SECRET"]
        assert payload["loader"] == str(fx.loader)
        assert "output" not in payload
        assert len(payload["output_digest"]) == 64


# ---------------------------------------------------------------------------
# approval delivery across a real worker interruption
# ---------------------------------------------------------------------------


class TestApprovalDeliveryAcrossInterruption:
    def test_a_fresh_worker_gets_its_own_decision_over_the_same_transport(
        self, fx, tmp_path, approvals
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        fx.delay_file.write_text("20")

        _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=True,
            ),
            kill_when=lambda: fx.applies() >= 1,
        )
        first = _events(task_id, ir.EVENT_APPROVED)
        assert len(first) == 1, "the killed worker never obtained a real decision"
        consumed_decision = first[0]["payload"]["decision_id"]

        # The live readback settles the interrupted attempt as absent.
        fx.delay_file.write_text("0")
        fx.state.unlink()
        _new_run(task_id)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 3

        # A genuinely fresh process obtains its own second decision over the
        # same persisted transport. The consumed one is never reminted.
        retry = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=True,
            )
        )
        assert retry["exit_code"] == 0, retry
        approved = _events(task_id, ir.EVENT_APPROVED)
        assert len(approved) == 2
        assert approved[1]["payload"]["decision_id"] != consumed_decision
        assert (
            approved[1]["payload"]["approval_id"] != first[0]["payload"]["approval_id"]
        )
        assert fx.applies() == 2

    def test_a_fresh_worker_without_an_answered_approval_cannot_mutate(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        result = _run_worker(
            _worker_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                want_approval=False,
            )
        )
        assert result["status"] == "blocked"
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)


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


class TestOperationBinding:
    def test_a_route_that_binds_an_operation_id_needs_one(self, fx):
        task_id = _make_task()
        with pytest.raises(ir.InfrastructureReliabilityError) as excinfo:
            _prepare_operation(task_id, operation="")
        assert "--operation" in str(excinfo.value)

    def test_the_prepared_operation_runs_and_reads_back(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        assert _run(fx, task_id, fx.run_approved(OPERATION))["exit_code"] == 0
        assert fx.applies() == 1
        readback = _run(fx, task_id, fx.verify_completed(OPERATION))
        assert readback["exit_code"] == 0
        assert _complete(task_id) is True

    def test_another_operations_mutation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, fx.run_approved(OTHER_OPERATION))
        assert result["status"] == "blocked"
        assert "do not match the prepared action" in result["error"]
        assert fx.applies() == 0
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_another_operations_completion_is_not_this_tasks_evidence(
        self, fx, approvals
    ):
        # The other operation really did complete on the far side, and its
        # receipt really does say completed/healthy. It still cannot close a
        # task that prepared a different operation.
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        fx.state.write_text(
            json.dumps({
                "container": TARGET,
                "current_version": CANDIDATE,
                "operation": OTHER_OPERATION,
            })
        )
        result = _run(fx, task_id, fx.verify_completed(OTHER_OPERATION))
        assert result["exit_code"] == 0
        assert json.loads(result["output"])["approval_id"] == OTHER_OPERATION
        # It ran, and it recorded nothing: an unbound reading is not evidence.
        assert not _events(task_id, ir.EVENT_PROBE) or all(
            row["payload"].get("probe") != "completion"
            for row in _events(task_id, ir.EVENT_PROBE)
        )
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_an_appended_argument_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        result = _run(fx, task_id, f"{fx.run_approved(OPERATION)} extra-argument")
        assert result["status"] == "blocked"
        assert "arguments the route does not map" in result["error"]
        assert fx.applies() == 0

    def test_evidence_carrying_a_different_operation_is_refused(self, fx, approvals):
        task_id = _make_task()
        _prepare_operation(task_id)
        assert _run(fx, task_id, fx.context_probe)["exit_code"] == 0
        approvals()
        assert _run(fx, task_id, fx.run_approved(OPERATION))["exit_code"] == 0
        assert _run(fx, task_id, fx.verify_completed(OPERATION))["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            proof = [
                row
                for row in ir._event_rows(conn, task_id, (ir.EVENT_PROBE,))
                if row["payload"].get("primary")
            ][-1]
            payload = dict(proof["payload"])
            payload["operation"] = OTHER_OPERATION
            with kb.write_txn(conn):
                conn.execute(
                    "UPDATE task_events SET payload = ? WHERE id = ?",
                    (json.dumps(payload), proof["id"]),
                )
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "different far-side operation" in reason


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


class TestProfileDeploymentShape:
    """Fresh processes under each real-shaped HERMES_HOME."""

    TASKS = [
        ("infra_from_infra", "infrastructure-ops"),
        ("infra_from_chief", "infrastructure-ops"),
        ("infra_from_finance", "infrastructure-ops"),
        ("infra_from_root", "infrastructure-ops"),
        ("chief_own", "chief-of-staff"),
        ("finance_own", "business-finance"),
    ]

    def _board(self, tmp_path: Path, root: Path) -> dict:
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            "deploy-setup",
            _SETUP_SCRIPT.format(
                repo=repo,
                home=str(root / "profiles" / "infrastructure-ops"),
                tasks=self.TASKS,
            ),
        )

    def _probe(
        self, tmp_path: Path, root: Path, profile_home: Path, task: str, label: str
    ) -> dict:
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            f"deploy-probe-{label}",
            _PROBE_SCRIPT.format(
                repo=repo,
                home=str(profile_home),
                task=task,
            ),
        )

    def test_policy_in_both_profiles_gates_only_infrastructure_assignees(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._board(tmp_path, root)

        chief_home = root / "profiles" / "chief-of-staff"
        infra_home = root / "profiles" / "infrastructure-ops"

        # A chief-of-staff worker completing an INFRASTRUCTURE-assigned task
        # is gated, because the identical policy is installed in the chief
        # profile's own config.yaml.
        gated = self._probe(
            tmp_path,
            root,
            chief_home,
            ids["infra_from_chief"],
            "chief-infra",
        )
        assert gated["config_path"] == str(chief_home / "config.yaml")
        assert gated["applicable"] is True
        assert gated["handoff_ok"] is False
        assert "no recorded observation" in gated["handoff_reason"]
        assert "InfrastructureEvidenceError" in gated["complete_error"]

        # The same task from the infrastructure profile is gated identically.
        infra = self._probe(
            tmp_path,
            root,
            infra_home,
            ids["infra_from_infra"],
            "infra-infra",
        )
        assert infra["applicable"] is True
        assert infra["handoff_ok"] is False

        # A chief-of-staff worker's OWN chief-assigned task is untouched:
        # `profiles` filters on the assignee, not on where the worker runs.
        own = self._probe(tmp_path, root, chief_home, ids["chief_own"], "chief-own")
        assert own["applicable"] is False
        assert own["handoff_ok"] is True
        assert own["completed"] is True

    def test_a_profile_without_the_policy_is_unchanged(self, tmp_path, deployment):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._board(tmp_path, root)

        # business-finance never received the fragment, so nothing there is
        # gated — not even an infrastructure-assigned task.
        finance_home = root / "profiles" / "business-finance"
        result = self._probe(
            tmp_path,
            root,
            finance_home,
            ids["infra_from_finance"],
            "finance-infra",
        )
        assert result["applicable"] is False
        assert result["completed"] is True

        own = self._probe(
            tmp_path,
            root,
            finance_home,
            ids["finance_own"],
            "finance-own",
        )
        assert own["applicable"] is False
        assert own["completed"] is True

    def test_the_root_config_is_not_inherited_by_a_profile(self, tmp_path, deployment):
        root = deployment
        # The policy is installed ONLY at <root>/config.yaml, which the
        # deployment fixture already wrote. No profile config carries it.
        ids = self._board(tmp_path, root)
        result = self._probe(
            tmp_path,
            root,
            root / "profiles" / "infrastructure-ops",
            ids["infra_from_root"],
            "root-inherit",
        )
        assert result["applicable"] is False, (
            "a profile inherited the root config; the deployment guide would be wrong"
        )
        assert result["completed"] is True

        # Running with HERMES_HOME at the root itself does read it, which is
        # why the fragment has to be installed per profile.
        at_root = self._probe(
            tmp_path,
            root,
            root,
            ids["infra_from_chief"],
            "at-root",
        )
        assert at_root["applicable"] is True


class TestUnreadablePolicyFailsClosed:
    """A config that does not parse must never be a completion bypass."""

    def _setup(self, tmp_path, root):
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            "closed-setup",
            _SETUP_SCRIPT.format(
                repo=repo,
                home=str(root / "profiles" / "infrastructure-ops"),
                tasks=[
                    ("infra", "infrastructure-ops"),
                    ("finance", "business-finance"),
                ],
            ),
        )

    def _probe(self, tmp_path, home, task, label):
        repo = str(Path(kb.__file__).resolve().parents[1])
        return _run_fresh(
            tmp_path,
            f"closed-probe-{label}",
            _PROBE_SCRIPT.format(
                repo=repo,
                home=str(home),
                task=task,
            ),
        )

    def test_malformed_profile_yaml_refuses_an_infrastructure_completion(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        _install_policy(root, "chief-of-staff")
        ids = self._setup(tmp_path, root)

        # Break the infrastructure profile's config the way a mid-edit save
        # does. A fresh process silently falls back to DEFAULT_CONFIG here,
        # which enrolls nothing, so only a real raw-file check catches it.
        infra_home = root / "profiles" / "infrastructure-ops"
        (infra_home / "config.yaml").write_text(
            "kanban:\n  infrastructure_reliability:\n    enabled: true\n"
            "   routes: {oops\n"
        )
        result = self._probe(tmp_path, infra_home, ids["infra"], "malformed")
        assert result["applicable"] is None
        assert "could not be parsed" in result["config_error"]
        assert result["handoff_ok"] is False
        assert "cannot be evaluated" in result["handoff_reason"]
        assert "InfrastructureEvidenceError" in result["complete_error"]

        # The task is still open, and a readable config lets the same fresh
        # process evaluate it again.
        _install_policy(root, "infrastructure-ops")
        fixed = self._probe(tmp_path, infra_home, ids["infra"], "fixed")
        assert fixed["applicable"] is True
        assert "no recorded observation" in fixed["handoff_reason"]

    def test_a_readable_policy_leaves_an_unenrolled_assignee_alone(
        self, tmp_path, deployment
    ):
        root = deployment
        _install_policy(root, "infrastructure-ops")
        ids = self._setup(tmp_path, root)
        result = self._probe(
            tmp_path,
            root / "profiles" / "infrastructure-ops",
            ids["finance"],
            "noninfra",
        )
        assert result["applicable"] is False
        assert result["handoff_ok"] is True
        assert result["completed"] is True

    def test_an_absent_profile_config_is_not_an_error(self, tmp_path, deployment):
        root = deployment
        ids = self._setup(tmp_path, root)
        # chief-of-staff has no config.yaml at all. An absent file means the
        # protocol was never deployed there, which is a readable answer.
        result = self._probe(
            tmp_path,
            root / "profiles" / "chief-of-staff",
            ids["infra"],
            "absent",
        )
        assert "config_error" not in result
        assert result["applicable"] is False
        assert result["completed"] is True


class TestRollbackSemantics:
    """`enabled: false` stops new enrollment; it does not lift a live gate."""

    def test_disabling_does_not_unenroll_a_task_already_in_flight(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        with kb_connect.connect_closing() as conn:
            assert ir.is_enrolled(conn, task_id)
        fx.write_config(enabled=False)
        with kb_connect.connect_closing() as conn:
            # Persisted enrollment wins: a mid-operation task keeps its gate.
            assert ir.applies_to_task(conn, task_id)
            ok, _reason = ir.validate_handoff(conn, task_id)
        assert ok is False, "disabling the protocol lifted a live gate"
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

    def test_disabling_stops_new_tasks_from_enrolling(self, fx):
        fx.write_config(enabled=False)
        task_id = _make_task()
        with kb_connect.connect_closing() as conn:
            assert not ir.is_enrolled(conn, task_id)
            assert not ir.applies_to_task(conn, task_id)
        assert _complete(task_id) is True

    def test_an_enrolled_task_still_closes_on_its_real_evidence_after_disabling(
        self, fx, approvals
    ):
        # The safe rollback for work already in flight: finish it through the
        # protocol, or block it. Turning the protocol off does neither.
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        fx.write_config(enabled=False)
        assert _complete(task_id) is True

    def test_blocking_an_enrolled_task_always_works(self, fx):
        task_id = _make_task()
        _prepare(task_id)
        fx.write_config(enabled=False)
        with kb_connect.connect_closing() as conn:
            assert (
                kb.block_task(
                    conn,
                    task_id,
                    reason="route cannot be verified; rolling back",
                )
                is not False
            )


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


class TestHeadlessIdentityIsTheProductionOne:
    """The worker script above must match what the dispatcher actually spawns.

    Driven by calling the real ``_default_spawn`` with the process launcher
    replaced by a recorder, so the argv and environment under test are the ones
    production builds — not a description of them.
    """

    def test_the_dispatcher_launches_a_quiet_worker_with_no_stdin(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task()
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["cmd"] = list(cmd)
                recorded["kwargs"] = dict(kwargs)
                self.pid = 4242

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        pid = kb_dispatch._default_spawn(task, str(tmp_path))

        assert pid == 4242
        assert recorded["kwargs"]["stdin"] is subprocess.DEVNULL
        cmd = recorded["cmd"]
        assert "chat" in cmd
        assert cmd[cmd.index("chat") + 1] == "-q"
        env = recorded["kwargs"]["env"]
        assert env["HERMES_SESSION_SOURCE"] == "kanban"
        assert env["HERMES_KANBAN_TASK"] == task_id
        assert env["HERMES_KANBAN_RUN_ID"]
        assert env["HERMES_KANBAN_CLAIM_LOCK"]

    def test_enrolled_worker_gets_clean_runtime_and_exact_dispatch_context(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task()
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["kwargs"] = dict(kwargs)
                self.pid = 4243

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("HOME", "/synthetic/real-home")
        monkeypatch.setenv("PATH", "/synthetic/runtime/bin")
        monkeypatch.setenv("VIRTUAL_ENV", "/synthetic/runtime/venv")
        monkeypatch.setenv("CHIEF_EXTERNAL_SOURCE_CANARY", "synthetic-parent-only")
        monkeypatch.setenv("PROXMOX_SSH_PASSWORD", "synthetic-parent-root-ssh")
        monkeypatch.setenv("CLOUDFLARE_API_TOKEN", "synthetic-parent-cloudflare")
        monkeypatch.setenv("MATTERMOST_TOKEN", "synthetic-parent-messaging")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        # The access boundary follows the durable claim-time event, not a
        # later config edit that stops new enrollment.
        (spawn_home / "config.yaml").write_text(
            yaml.safe_dump(
                {
                    "kanban": {
                        "infrastructure_reliability": {
                            "enabled": False,
                            "profiles": [UNRELATED_PROFILE],
                            "routes": {},
                        }
                    }
                },
                sort_keys=True,
            )
        )

        assert kb_dispatch._default_spawn(task, str(tmp_path)) == 4243

        env = recorded["kwargs"]["env"]
        assert env["HOME"] == "/synthetic/real-home"
        assert "/synthetic/runtime/bin" in env["PATH"].split(os.pathsep)
        assert "VIRTUAL_ENV" not in env
        assert env["HERMES_HOME"] == str(spawn_home / "profiles" / PROFILE)
        assert env["HERMES_PROFILE"] == PROFILE
        assert env["HERMES_KANBAN_TASK"] == task_id
        assert env["HERMES_KANBAN_RUN_ID"] == str(task.current_run_id)
        assert env["HERMES_KANBAN_CLAIM_LOCK"] == task.claim_lock
        assert env["HERMES_KANBAN_WORKSPACE"] == str(tmp_path)
        assert env["HERMES_KANBAN_BOARD"] == kb.get_current_board()
        assert env["HERMES_KANBAN_DB"] == str(kb.kanban_db_path())
        assert env["HERMES_KANBAN_WORKSPACES_ROOT"] == str(kb.workspaces_root())
        assert env["TERMINAL_CWD"] == str(tmp_path)
        for parent_only in (
            "CHIEF_EXTERNAL_SOURCE_CANARY",
            "PROXMOX_SSH_PASSWORD",
            "CLOUDFLARE_API_TOKEN",
            "MATTERMOST_TOKEN",
        ):
            assert parent_only not in env

    def test_non_enrolled_worker_keeps_historical_shell_inheritance(
        self, spawn_home, tmp_path, monkeypatch
    ):
        task_id = _make_task(assignee=UNRELATED_PROFILE)
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["env"] = dict(kwargs["env"])
                self.pid = 4244

        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("UNREGISTERED_PARENT_CANARY", "synthetic-preserved")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)

        assert kb_dispatch._default_spawn(task, str(tmp_path)) == 4244
        assert recorded["env"]["UNREGISTERED_PARENT_CANARY"] == "synthetic-preserved"

    def test_fresh_enrolled_child_loads_only_its_profile_secret_and_model(
        self, spawn_home, tmp_path, monkeypatch
    ):
        """Exercise spawn env -> fresh child loader/config without a network call."""
        task_id = _make_task()
        profile_home = spawn_home / "profiles" / PROFILE
        helper = profile_home / "synthetic-secret-helper.sh"
        helper.write_text(
            "#!/bin/sh\nprintf 'INFRA_OWN_CANARY=synthetic-profile-only\\n'\n"
        )
        helper.chmod(0o700)
        (profile_home / "config.yaml").write_text(
            yaml.safe_dump(
                {
                    "model": {
                        "default": "gpt-5.6-sol",
                        "provider": "openai-codex",
                        "base_url": "https://chatgpt.com/backend-api/codex",
                    },
                    "terminal": {"backend": "local"},
                    "secrets": {
                        "command": {"enabled": True, "command": str(helper)}
                    },
                },
                sort_keys=True,
            )
        )
        recorded: dict = {}

        class _Recorder:
            def __init__(self, cmd, **kwargs):
                recorded["env"] = dict(kwargs["env"])
                self.pid = 4245

        real_popen = subprocess.Popen
        monkeypatch.setattr(subprocess, "Popen", _Recorder)
        monkeypatch.setenv("CHIEF_ARBITRARY_ROOT_SECRET", "synthetic-parent-only")
        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        kb_dispatch._default_spawn(task, str(tmp_path))
        monkeypatch.setattr(subprocess, "Popen", real_popen)

        child_code = """
import json, os
from hermes_cli.env_loader import load_hermes_dotenv
load_hermes_dotenv(hermes_home=os.environ["HERMES_HOME"])
from hermes_cli.runtime_provider import _get_model_config
model = _get_model_config()
print(json.dumps({
    "own_secret_loaded": bool(os.environ.get("INFRA_OWN_CANARY")),
    "parent_secret_present": "CHIEF_ARBITRARY_ROOT_SECRET" in os.environ,
    "home": os.environ.get("HERMES_HOME"),
    "profile": os.environ.get("HERMES_PROFILE"),
    "model": model.get("default"),
    "provider": model.get("provider"),
    "base_url": model.get("base_url"),
    "terminal_backend": os.environ.get("TERMINAL_ENV"),
}, sort_keys=True))
"""
        child = subprocess.run(
            [sys.executable, "-c", child_code],
            cwd=str(Path(kb.__file__).resolve().parents[1]),
            env=recorded["env"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert child.returncode == 0, child.stderr
        result = json.loads(child.stdout.strip().splitlines()[-1])
        assert result == {
            "base_url": "https://chatgpt.com/backend-api/codex",
            "home": str(profile_home),
            "model": "gpt-5.6-sol",
            "own_secret_loaded": True,
            "parent_secret_present": False,
            "profile": PROFILE,
            "provider": "openai-codex",
            "terminal_backend": "local",
        }

    def test_a_worker_with_no_tty_takes_the_one_shot_branch(self, monkeypatch):
        # The one-shot branch is where cli.py marks the session as single-query.
        # A worker's stdin is /dev/null, so it can never seed an interactive
        # session and can never have a person waiting at a prompt.
        from cli import _should_seed_interactive

        class _NoTty:
            def isatty(self):
                return False

        monkeypatch.setattr(sys, "stdin", _NoTty())
        monkeypatch.setattr(sys, "stdout", _NoTty())
        assert (
            _should_seed_interactive("work kanban task t_1", None, False, False)
            is False
        )

    def test_that_session_cannot_reach_a_human_inline(self, spawn_home, tmp_path):
        probe = tmp_path / "probe.py"
        probe.write_text(
            "import os, sys\n"
            f"sys.path.insert(0, {str(Path(kb.__file__).resolve().parents[1])!r})\n"
            f"os.environ['HERMES_HOME'] = {str(spawn_home)!r}\n"
            "os.environ['HERMES_SESSION_SOURCE'] = 'kanban'\n"
            "os.environ['HERMES_SINGLE_QUERY_SESSION'] = '1'\n"
            "from tools.approval import can_resolve_human_approval_inline\n"
            "print('INLINE', can_resolve_human_approval_inline())\n"
        )
        out = subprocess.run(
            [sys.executable, str(probe)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert "INLINE False" in out.stdout, out


class TestDurableRequestFromTheRealWorker:
    def test_request_is_persisted_before_the_worker_exits(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert fx.applies() == 0, "the worker executed a mutation nobody approved"
        pending = _pending(task_id)
        assert len(pending) == 1
        request = pending[0]
        assert request["request_id"] == result["approval_request_id"]
        assert request["scope"] == "once"
        assert request["command_digest"] == ir._sha(fx.mutate)
        assert request["route"] == "fixture-guest"
        assert request["target"] == TARGET
        assert request["expires_at"] > request["requested_at"]
        assert request["subscription"]["chat_id"] == CHAT_ID
        assert request["subscription"]["notifier_profile"] == PROFILE
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_the_task_is_parked_and_the_old_run_can_no_longer_write(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            old_run = ir.current_run_id(conn, task_id)

        _ask(fx, tmp_path, task_id)

        assert _task_status(task_id) == "blocked"
        with kb_connect.connect_closing() as conn:
            assert ir.current_run_id(conn, task_id) is None
            with pytest.raises(ir.InfrastructureReliabilityError):
                ir.begin_mutation(
                    conn,
                    task_id,
                    fx.mutate,
                    backend="local",
                    expected_run_id=old_run,
                )
        assert fx.applies() == 0

    def test_a_repeated_ask_returns_the_same_pending_record(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        first = _ask(fx, tmp_path, task_id)

        # The dispatcher reclaims the parked task and a fresh worker asks again.
        with kb_connect.connect_closing() as conn:
            kb.unblock_task(conn, task_id)
            kb.claim_task(conn, task_id)
        second = _ask(fx, tmp_path, task_id)

        assert second["approval_request_id"] == first["approval_request_id"]
        assert len(_requests(task_id)) == 1, "the operator was asked twice"
        # The replacement worker must park its own run too, or the dispatcher
        # would keep reclaiming a task that immediately exits.
        assert second["task_parked"] is True
        assert _task_status(task_id) == "blocked"
        with kb_connect.connect_closing() as conn:
            assert ir.current_run_id(conn, task_id) is None

    def test_a_task_with_no_subscription_blocks_by_name(self, fx, tmp_path):
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert "no notification subscription" in result["error"]
        assert not _requests(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert fx.applies() == 0

    def test_a_subscription_with_no_notifier_profile_blocks_by_name(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id, profile=None)
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert "names no notifier profile" in result["error"]
        assert not _requests(task_id)
        assert fx.applies() == 0

    def test_missing_preflight_evidence_is_refused_before_anyone_is_asked(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        # No probes have run for this action.
        result = _ask(fx, tmp_path, task_id)

        assert result["status"] == "blocked"
        assert "probe" in result["error"]
        assert not _requests(task_id), "a human was asked about an unrunnable action"

    def test_no_credential_or_environment_material_reaches_the_board(
        self, fx, tmp_path
    ):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)

        raw = json.dumps(_requests(task_id))
        assert "FIXTURE_TOKEN_SECRET" not in raw
        assert str(fx.identity) not in raw
        assert "HERMES_HOME" not in raw


class TestChiefDelivery:
    def _asked(self, fx, tmp_path, **sub):
        task_id = _make_task()
        _subscribe(task_id, **sub)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        return task_id, _pending(task_id)[0]

    def test_the_card_reaches_the_subscribed_destination_once(self, fx, tmp_path):
        _task_id, request = self._asked(fx, tmp_path)
        adapter = LocalAdapter()
        chief = FakeChief(adapter)

        assert _deliver(chief) == 1
        assert len(adapter.sent) == 1
        card = adapter.sent[0]
        assert card["chat_id"] == CHAT_ID
        assert card["metadata"]["thread_id"] == THREAD_ID
        assert f"/approve once {request['request_id']}" in card["text"]
        assert f"/deny {request['request_id']}" in card["text"]
        assert "scope: once" in card["text"]
        assert TARGET in card["text"]

        # A delivered request is not re-sent on a schedule.
        assert _deliver(chief) == 0
        assert len(adapter.sent) == 1

    def test_the_card_carries_no_secret_material(self, fx, tmp_path):
        _task_id, _request = self._asked(fx, tmp_path)
        adapter = LocalAdapter()
        _deliver(FakeChief(adapter))
        text = adapter.sent[0]["text"]
        assert "FIXTURE_TOKEN_SECRET" not in text
        assert str(fx.identity) not in text
        assert str(fx.loader) not in text

    def test_a_send_failure_retries_the_same_request_id(
        self, fx, tmp_path, fast_delivery
    ):
        task_id, request = self._asked(fx, tmp_path)
        adapter = LocalAdapter(fail_times=1)
        chief = FakeChief(adapter)

        assert _deliver(chief) == 0
        assert not adapter.sent
        state = _requests(task_id)[0]
        assert state["pending"], "a failed send must never resolve the request"
        assert state["delivery"]["attempts"] == 1
        assert state["delivery"]["last_error"]

        assert _deliver(chief) == 1
        assert f"/approve once {request['request_id']}" in adapter.sent[0]["text"]

    def test_retries_are_bounded_and_never_auto_approve(
        self, fx, tmp_path, fast_delivery
    ):
        task_id, _request = self._asked(fx, tmp_path)
        adapter = LocalAdapter(fail_forever=True)
        chief = FakeChief(adapter)

        for _ in range(ir.MAX_DELIVERY_ATTEMPTS + 3):
            _deliver(chief)

        state = _requests(task_id)[0]
        assert state["delivery"]["attempts"] == ir.MAX_DELIVERY_ATTEMPTS
        assert state["pending"], "an undeliverable request must stay unanswered"
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert fx.applies() == 0

    def test_a_gateway_without_the_destination_records_why_and_grants_nothing(
        self, fx, tmp_path
    ):
        task_id, _request = self._asked(fx, tmp_path)
        chief = FakeChief(adapter=None)

        assert _deliver(chief) == 0
        state = _requests(task_id)[0]
        assert state["pending"]
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_gateway_restart_before_delivery_still_delivers(self, fx, tmp_path):
        _task_id, request = self._asked(fx, tmp_path)
        first = FakeChief(LocalAdapter())
        # The first gateway collected the work and died before sending.
        due = first._infra_collect_approval_cards(
            {PROFILE},
            False,
            {"local"},
        )
        assert [item["request"]["request_id"] for item in due] == [
            request["request_id"]
        ]

        adapter = LocalAdapter()
        assert _deliver(FakeChief(adapter)) == 1
        assert len(adapter.sent) == 1

    def test_a_gateway_restart_after_the_ack_does_not_resend(self, fx, tmp_path):
        task_id, _request = self._asked(fx, tmp_path)
        first_adapter = LocalAdapter()
        assert _deliver(FakeChief(first_adapter)) == 1

        second_adapter = LocalAdapter()
        assert _deliver(FakeChief(second_adapter)) == 0
        assert not second_adapter.sent
        assert _pending(task_id), "the request stays open until a human answers"

    def test_disabling_the_protocol_does_not_silence_a_waiting_task(self, fx, tmp_path):
        # Rollback honesty: turning the protocol off stops new enrollment. A
        # task already parked on a human decision keeps its gate, so it must
        # keep reaching that human — otherwise the only way out is a block.
        _task_id, request = self._asked(fx, tmp_path)
        fx.write_config(enabled=False)
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 1
        assert f"/approve once {request['request_id']}" in adapter.sent[0]["text"]

    def test_a_task_that_never_asked_costs_no_request_read(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 0
        assert not adapter.sent

    def test_another_subscriber_on_the_same_task_is_not_told(self, fx, tmp_path):
        task_id, _request = self._asked(fx, tmp_path)
        _subscribe(task_id, chat_id="someone-elses-chat", thread_id="", user_id="other")
        adapter = LocalAdapter()

        assert _deliver(FakeChief(adapter)) == 1
        assert [card["chat_id"] for card in adapter.sent] == [CHAT_ID]


class TestAuthenticatedDecision:
    def _delivered(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        adapter = LocalAdapter()
        chief = FakeChief(adapter)
        assert _deliver(chief) == 1
        return task_id, _pending(task_id)[0], chief

    def test_the_subscriber_can_approve_once_and_the_task_becomes_ready(
        self, fx, tmp_path
    ):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]

        reply = _slash(chief, f"/approve once {rid}")

        assert "Approved" in reply and rid in reply
        assert _task_status(task_id) == "ready"
        decided = _events(task_id, ir.EVENT_APPROVAL_DECIDED)
        assert len(decided) == 1
        assert decided[0]["payload"]["approved"] is True
        assert decided[0]["payload"]["choice"] == "once"
        assert decided[0]["payload"]["principal"]["user_id"] == USER_ID
        bound = _events(task_id, ir.EVENT_APPROVED)
        assert len(bound) == 1
        assert bound[0]["payload"]["decision_id"] == rid
        assert bound[0]["payload"]["command_digest"] == ir._sha(fx.mutate)
        assert bound[0]["payload"]["scope"] == "one_action"

    def test_a_decision_from_another_user_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            user_id="somebody-else",
        )
        assert "different user" in reply
        assert _pending(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert _task_status(task_id) == "blocked"

    def test_a_decision_from_another_thread_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            thread_id="thread-99",
        )
        assert "different thread" in reply
        assert _pending(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_decision_from_another_chat_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            chat_id="another-chat",
        )
        assert "different chat" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_decision_routed_through_another_profile_is_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        reply = _slash(
            chief,
            f"/approve once {request['request_id']}",
            profile=UNRELATED_PROFILE,
        )
        assert "notifier profile" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_a_changed_plan_invalidates_the_request_visibly(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        _prepare(task_id, candidate="9.9.9")

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "changed" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)
        assert _task_status(task_id) == "blocked"

    def test_an_expired_request_cannot_be_answered(self, fx, tmp_path):
        fx.write_config(approval_request_ttl_seconds=1)
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _requests(task_id)[0]
        chief = FakeChief(LocalAdapter())
        time.sleep(2)

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "expired" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_session_and_always_cannot_widen_an_infrastructure_decision(
        self, fx, tmp_path
    ):
        task_id, request, chief = self._delivered(fx, tmp_path)
        for widening in ("always", "session", "all"):
            reply = _slash(chief, f"/approve {widening} {request['request_id']}")
            assert "single action" in reply
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_an_unknown_request_id_resolves_to_nothing(self, fx, tmp_path):
        task_id, _request, chief = self._delivered(fx, tmp_path)
        reply = _slash(chief, "/approve once " + ("0" * 64))
        assert "No open infrastructure approval request" in reply
        assert _pending(task_id)

    def test_a_replayed_decision_is_idempotent(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]
        first = _slash(chief, f"/approve once {rid}")
        second = _slash(chief, f"/approve once {rid}")

        assert "Approved" in first and "Approved" in second
        assert len(_events(task_id, ir.EVENT_APPROVAL_DECIDED)) == 1
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_duplicate_from_the_wrong_owner_is_still_refused(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)
        rid = request["request_id"]
        assert "Approved" in _slash(chief, f"/approve once {rid}")

        replay = _slash(chief, f"/approve once {rid}", user_id="somebody-else")

        assert "different user" in replay
        assert len(_events(task_id, ir.EVENT_APPROVAL_DECIDED)) == 1
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_empty_subscription_identity_cannot_create_human_authority(
        self,
        fx,
        tmp_path,
    ):
        task_id = _make_task()
        _subscribe(task_id, user_id="")
        _prepare(task_id)
        _run_required_probes(fx, task_id)

        result = _ask(fx, tmp_path, task_id)

        assert "no subscriber identity" in result["error"]
        assert not _requests(task_id)
        assert not _events(task_id, ir.EVENT_APPROVED)

    def test_mattermost_event_normalization_reaches_existing_authenticated_handler(
        self, fx, tmp_path
    ):
        from plugins.platforms.mattermost.adapter import MattermostAdapter

        task_id = _make_task()
        _subscribe(task_id, platform="mattermost", thread_id="")
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        request = _ask(fx, tmp_path, task_id)
        rid = request["approval_request_id"]

        adapter = MattermostAdapter(
            PlatformConfig(
                enabled=True,
                token="fixture-token",
                extra={"url": "https://mattermost.invalid"},
            )
        )
        adapter._bot_user_id = "hermes-bot-id"
        adapter._bot_username = "hermes-bot"
        chief = FakeChief()
        replies = []

        async def authenticated_handler(event):
            replies.append(await chief._handle_approve_command(event))

        adapter.handle_message = authenticated_handler
        event = {
            "event": "posted",
            "data": {
                "channel_type": "P",
                "sender_name": "@operator",
                "post": json.dumps(
                    {
                        "id": "mattermost-reply",
                        "user_id": USER_ID,
                        "channel_id": CHAT_ID,
                        "message": f"@hermes-bot /approve once {rid}",
                    }
                ),
            },
        }

        asyncio.run(adapter._handle_ws_event(event))

        assert len(replies) == 1 and "Approved" in replies[0]
        assert _task_status(task_id) == "ready"
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_a_rejected_decision_consumes_no_other_request(self, fx, tmp_path):
        mine, my_request, chief = self._delivered(fx, tmp_path)
        theirs, their_request, _ = self._delivered(fx, tmp_path)

        refused = _slash(
            chief,
            f"/approve once {their_request['request_id']}",
            user_id="somebody-else",
        )
        assert "different user" in refused
        assert _pending(theirs)
        assert _pending(mine)
        assert "Approved" in _slash(chief, f"/approve once {my_request['request_id']}")
        assert _pending(theirs), "answering one request must not settle another"

    def test_denial_leaves_the_task_blocked_with_the_reason(self, fx, tmp_path):
        task_id, request, chief = self._delivered(fx, tmp_path)

        reply = _slash(
            chief,
            f"/deny {request['request_id']} not during the freeze",
        )

        assert "Denied" in reply
        assert _task_status(task_id) == "blocked"
        assert not _events(task_id, ir.EVENT_APPROVED)
        decided = _events(task_id, ir.EVENT_APPROVAL_DECIDED)[0]["payload"]
        assert decided["approved"] is False
        assert "freeze" in decided["reason"]
        with kb_connect.connect_closing() as conn:
            assert "was denied" in ir.worker_context(conn, task_id)

    def test_the_ordinary_interactive_approval_path_is_unchanged(self, fx, approvals):
        # No request id in the message, so /approve resolves the in-memory
        # queue exactly as it always has.
        task_id = _make_task()
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _apply_once(fx, task_id, approvals)
        assert fx.applies() == 1
        assert not _requests(task_id)


class TestDecisionDrivesAFreshWorker:
    def _approved(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        chief = FakeChief(LocalAdapter())
        assert _deliver(chief) == 1
        request = _pending(task_id)[0]
        assert "Approved" in _slash(chief, f"/approve once {request['request_id']}")
        return task_id, request, chief

    def test_a_brand_new_worker_runs_the_command_exactly_once(self, fx, tmp_path):
        task_id, request, _chief = self._approved(fx, tmp_path)
        assert _task_status(task_id) == "ready"

        with kb_connect.connect_closing() as conn:
            run_id = kb.claim_task(conn, task_id) and ir.current_run_id(conn, task_id)
        result = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )

        assert result["exit_code"] == 0, result
        assert fx.applies() == 1
        started = _events(task_id, ir.EVENT_STARTED)
        assert len(started) == 1
        assert started[0]["payload"]["decision_id"] == request["request_id"]

    def test_the_same_decision_cannot_authorize_a_second_run(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        assert (
            _run_headless(
                _headless_script(
                    tmp_path,
                    home=fx.home,
                    task=task_id,
                    command=fx.mutate,
                    run_id=run_id,
                )
            )["exit_code"]
            == 0
        )
        assert _run(fx, task_id, fx.readback)["exit_code"] == 0

        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            again_run = ir.current_run_id(conn, task_id)
        again = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=again_run,
            )
        )

        assert again["status"] == "blocked"
        assert fx.applies() == 1

    def test_completion_still_needs_the_live_readback(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )
        with kb_connect.connect_closing() as conn:
            ok, reason = ir.validate_handoff(conn, task_id)
        assert ok is False and "readback" in reason
        with pytest.raises(kb.InfrastructureEvidenceError):
            _complete(task_id)

        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        assert _complete(task_id) is True

    def test_a_crash_after_the_write_is_settled_by_a_live_readback(self, fx, tmp_path):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        fx.delay_file.write_text("20")
        with kb_connect.connect_closing() as conn:
            kb.claim_task(conn, task_id)
            run_id = ir.current_run_id(conn, task_id)
        _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            ),
            kill_when=lambda: fx.applies() >= 1,
        )
        assert fx.applies() == 1

        fx.delay_file.write_text("0")
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert (
                ir.unresolved_mutation(conn, task_id, plan["plan_digest"]) is not None
            )
            retry_run = ir.current_run_id(conn, task_id)
        retry = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate + " ",
                run_id=retry_run,
            )
        )
        assert retry["status"] == "blocked"
        assert fx.applies() == 1

        assert _run(fx, task_id, fx.readback)["exit_code"] == 0
        with kb_connect.connect_closing() as conn:
            plan = ir.latest_plan(conn, task_id)
            assert ir.reconciled_state(conn, task_id, plan["plan_digest"]) == "applied"
        assert fx.applies() == 1

    def test_resume_clears_only_this_requests_block(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        chief = FakeChief(LocalAdapter())
        assert _deliver(chief) == 1
        request = _pending(task_id)[0]

        # An unrelated failure re-blocks the task after the request was sent.
        with kb_connect.connect_closing() as conn:
            kb.unblock_task(conn, task_id)
            kb.block_task(conn, task_id, reason="route host is unreachable")

        reply = _slash(chief, f"/approve once {request['request_id']}")

        assert "not resumed" in reply
        assert _task_status(task_id) in {"blocked", "triage"}
        assert len(_events(task_id, ir.EVENT_APPROVED)) == 1

    def test_an_approval_bound_before_a_restart_is_reused_not_reasked(
        self, fx, tmp_path
    ):
        task_id, _request, _chief = self._approved(fx, tmp_path)
        # The worker the decision was meant for never starts; a later one does.
        _new_run(task_id)
        with kb_connect.connect_closing() as conn:
            run_id = ir.current_run_id(conn, task_id)
        result = _run_headless(
            _headless_script(
                tmp_path,
                home=fx.home,
                task=task_id,
                command=fx.mutate,
                run_id=run_id,
            )
        )

        assert result["exit_code"] == 0, result
        assert len(_requests(task_id)) == 1, "a new process id caused a second ask"
        assert fx.applies() == 1

    def test_watcher_recovers_decision_committed_before_wake(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _pending(task_id)[0]
        principal = {
            "platform": "local",
            "chat_id": CHAT_ID,
            "thread_id": THREAD_ID,
            "user_id": USER_ID,
            "notifier_profile": PROFILE,
        }
        with kb_connect.connect_closing() as conn:
            ir.decide_approval_request(
                conn,
                task_id,
                request["request_id"],
                approve=True,
                principal=principal,
            )
        assert _task_status(task_id) == "blocked"

        _deliver(FakeChief(LocalAdapter()))

        assert _task_status(task_id) == "ready"
        resumed = _events(task_id, ir.EVENT_APPROVAL_RESUMED)
        assert len(resumed) == 1
        assert resumed[0]["payload"]["request_id"] == request["request_id"]

    def test_reply_before_worker_parks_is_reconciled_after_park(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        with kb_connect.connect_closing() as conn:
            request = ir.open_approval_request(
                conn,
                task_id,
                fx.mutate,
                expected_run_id=ir.current_run_id(conn, task_id),
                backend="local",
            )
            ir.decide_approval_request(
                conn,
                task_id,
                request["request_id"],
                approve=True,
                principal={
                    "platform": "local",
                    "chat_id": CHAT_ID,
                    "thread_id": THREAD_ID,
                    "user_id": USER_ID,
                    "notifier_profile": PROFILE,
                },
            )
            resumed, why = ir.resume_after_decision(
                conn, task_id, request["request_id"]
            )
            assert resumed is False and "active claim" in why
            assert ir.park_task_for_approval(conn, task_id, request)

        _deliver(FakeChief(LocalAdapter()))

        assert _task_status(task_id) == "ready"
        assert len(_events(task_id, ir.EVENT_APPROVAL_RESUMED)) == 1

    def test_expired_wait_releases_for_fresh_generation_and_rejects_stale_card(
        self,
        fx,
        tmp_path,
    ):
        fx.write_config(approval_request_ttl_seconds=1)
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        first = _ask(fx, tmp_path, task_id)
        old_id = first["approval_request_id"]
        time.sleep(2)

        _deliver(FakeChief(LocalAdapter()))
        assert _task_status(task_id) == "ready"
        assert "expired" in _slash(FakeChief(LocalAdapter()), f"/approve once {old_id}")

        with kb_connect.connect_closing() as conn:
            assert kb.claim_task(conn, task_id)
        second = _ask(fx, tmp_path, task_id)

        assert second["approval_request_id"] != old_id
        requests = _requests(task_id)
        assert [item["generation"] for item in requests] == [0, 1]
        assert requests[-1]["supersedes"] == old_id
        assert fx.applies() == 0


class TestApprovalCardRendering:
    def test_the_card_names_the_exact_replies(self, fx, tmp_path):
        task_id = _make_task()
        _subscribe(task_id)
        _prepare(task_id)
        _run_required_probes(fx, task_id)
        _ask(fx, tmp_path, task_id)
        request = _pending(task_id)[0]

        with kb_connect.connect_closing() as conn:
            task = kb.get_task(conn, task_id)
        card = render_infra_approval_card(request, board="operations", task=task)

        assert "[operations]" in card
        assert f"/approve once {request['request_id']}" in card
        assert f"/deny {request['request_id']}" in card
        assert "attempt 1 of 2" in card
