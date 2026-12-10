"""Synthetic normal workflow -> terminal -> local pipe integration; no live credentials."""
import importlib.util
import json
import threading
from pathlib import Path
import shlex
import sys
import time

import pytest
import hermes_yaml as yaml

from agent import secret_scope
from hermes_cli import infrastructure_reliability as ir
from hermes_cli import kanban_db as kb
from hermes_cli import kanban_db_connect as kc
from tools import terminal_tool as tt
from tools.registry import registry
from terminal_backends.local import LocalEnvironment
from tools import context as interrupt


@pytest.fixture
def workflow(tmp_path, monkeypatch):
    home = tmp_path / "home-a"
    home.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    for name in ("HERMES_KANBAN_DB", "HERMES_KANBAN_BOARD", "HERMES_KANBAN_TASK",
                 "HERMES_KANBAN_RUN_ID", "HERMES_KANBAN_DELEGATED_CHILD", "HERMES_YOLO_MODE"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("TERMINAL_ENV", "local")
    monkeypatch.setenv("TERMINAL_CWD", str(tmp_path))
    receiver = tmp_path / "receiver.py"
    receiver.write_text('''import json, sys, time
from pathlib import Path
root = Path(__file__).parent
mode = sys.argv[1]
if mode == "context":
    print('{"host":"synthetic-host"}')
elif mode == "readback":
    print('{"applied":true}' if (root / "applied").exists() else '{"applied":false}')
    sys.exit(0 if (root / "applied").exists() else 3)
else:
    with (root / "launches").open("a") as f: f.write("launch\\n")
    data = sys.stdin.read()
    if json.loads(data or '{}') != {"token":"synthetic-private-sentinel", "b":"2", "c":"3", "d":"4", "e":"5", "f":"6", "g":"7"}: sys.exit(65)
    (root / "applied").write_text("applied")
    if mode in ("echo", "timeout"):
        sys.stdout.write(data * 4000); sys.stdout.flush()
        sys.stderr.write(data); sys.stderr.flush()
    if mode == "timeout": time.sleep(10)
    if mode == "stderr": sys.stderr.write(data); sys.stderr.flush()
''')
    commands = {mode: shlex.join([sys.executable, str(receiver), mode])
                for mode in ("success", "echo", "timeout", "stderr", "context", "readback")}
    receiver.chmod(0o700)
    spec = lambda mode: {"argv": shlex.split(commands[mode]), "exact": True}
    route = {
        "credentials": ["SYNTHETIC_INPUT"], "loader": str(receiver),
        "required_probes": ["context"], "max_attempts": 1,
        "mutation_commands": [spec(x) for x in ("success", "echo", "timeout", "stderr")],
        "probes": {
            "context": {"role": "context", "commands": [spec("context")],
                        "assert_json": [{"path": "host", "equals_prepared": "target_context"}]},
            "readback": {"role": "readback", "primary": True,
                         "commands": [spec("readback")], "applied_exit_codes": [0],
                         "absent_exit_codes": [3],
                         "assert_json": [{"path": "applied", "equals": True}]},
        },
        "protected_stdin": {mode: {"profile_home": str(home), "operation": "synthetic-op",
                                   "command": commands[mode], "secret": "SYNTHETIC_INPUT"}
                            for mode in ("success", "echo", "timeout", "stderr")},
    }
    (home / "config.yaml").write_text(yaml.safe_dump({"kanban": {"infrastructure_reliability": {
        "enabled": True, "adoption_cutoff": int(time.time()) - 60,
        "profiles": ["synthetic-ops"], "routes": {"synthetic": route}}}}))
    kb.init_db()
    with kc.connect_closing() as conn:
        task = kb.create_task(conn, title="synthetic protected stdin", assignee="synthetic-ops")
        task = getattr(task, "id", task)
        with kb.write_txn(conn):
            conn.execute("UPDATE tasks SET status='ready' WHERE id=?", (task,))
        kb.claim_task(conn, task)
        run = ir.current_run_id(conn, task)
    monkeypatch.setenv("HERMES_KANBAN_TASK", task)
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(run))
    monkeypatch.setenv("HERMES_PROFILE", "synthetic-ops")
    path = Path(__file__).resolve().parents[2] / "candidate/workflow-controls/__init__.py"
    specmod = importlib.util.spec_from_file_location("synthetic_workflow", path)
    assert specmod is not None and specmod.loader is not None
    plugin = importlib.util.module_from_spec(specmod)
    specmod.loader.exec_module(plugin)
    registry.register(name="kanban_workflow", toolset="kanban", schema=plugin.SCHEMA,
                      handler=plugin.handle, check_fn=lambda: True)
    def call(**args):
        entry = registry.get_entry("kanban_workflow")
        assert entry is not None
        return json.loads(entry.handler(
            args, task_id=task, session_id="synthetic-session"))
    prepared = call(action="prepare", route="synthetic", target="synthetic-target",
                    candidate="synthetic-candidate", target_context="synthetic-host",
                    operation="synthetic-op", intent="synthetic input transport", mode="mutate")
    assert "plan_digest" in prepared, prepared
    assert call(action="execute", command=commands["context"])["exit_code"] == 0
    token = secret_scope.set_secret_scope({"SYNTHETIC_INPUT": '{"token":"synthetic-private-sentinel","b":"2","c":"3","d":"4","e":"5","f":"6","g":"7"}'})
    prior_multiplex = secret_scope.is_multiplex_active()
    secret_scope.set_multiplex_active(True)
    try:
        yield home, task, run, commands, call, prepared, plugin, tmp_path
    finally:
        secret_scope.reset_secret_scope(token)
        secret_scope.set_multiplex_active(prior_multiplex)
        tt.cleanup_all_environments()


def approve(task, command):
    with kc.connect_closing() as conn:
        return ir.bind_approval(conn, task, command, decision={
            "user_approved": True, "decision_id": "synthetic-decision", "choice": "once",
            "authority": "gateway_authenticated_human", "session_key": "synthetic-session"})


def events(task, kind):
    with kc.connect_closing() as conn:
        return ir._event_rows(conn, task, (kind,))


@pytest.mark.parametrize("provider_shape", ["encoded", "fields-worker"])
def test_protected_transport_and_reconciliation(workflow, monkeypatch, caplog, provider_shape):
    home, task, run, commands, call, prepared, plugin, root = workflow
    approval = approve(task, commands["success"])
    resolved = []
    resolve = plugin._resolve_stdin
    def observed_input(ref, state):
        assert not events(task, ir.EVENT_STARTED)
        with kc.connect_closing() as conn:
            live = ir.find_live_approval(conn, task, commands["success"])
            assert live is not None and live["approval_id"] == approval["approval_id"]
        resolved.append(ref)
        return resolve(ref, state)
    monkeypatch.setattr(plugin, "_resolve_stdin", observed_input)
    worker_token = None
    if provider_shape == "fields-worker":
        from hermes_cli import env_loader
        config_path = home / "config.yaml"
        config = yaml.safe_load(config_path.read_text())
        entry = config["kanban"]["infrastructure_reliability"]["routes"]["synthetic"]["protected_stdin"]["success"]
        del entry["secret"]
        entry["json_fields"] = {"token": "INPUT_TOKEN", "b": "INPUT_B", "c": "INPUT_C",
                                "d": "INPUT_D", "e": "INPUT_E", "f": "INPUT_F", "g": "INPUT_G"}
        config_path.write_text(yaml.safe_dump(config))
        monkeypatch.setitem(env_loader._SECRET_SOURCE_VALUES_BY_HOME, str(home.resolve()), {
            "INPUT_TOKEN": "synthetic-private-sentinel", "INPUT_B": "2", "INPUT_C": "3",
            "INPUT_D": "4", "INPUT_E": "5", "INPUT_F": "6", "INPUT_G": "7"})
        worker_token = secret_scope.set_secret_scope(None)
    launches = []
    execute = LocalEnvironment.execute
    def observed(env, command, **kwargs):
        if command == commands["success"]:
            assert json.loads(kwargs["stdin_data"]) == {"token": "synthetic-private-sentinel",
                "b": "2", "c": "3", "d": "4", "e": "5", "f": "6", "g": "7"}
            assert kwargs["protected_output"] is True
            assert "yield_handler" not in kwargs
            launches.append(command)
        return execute(env, command, **kwargs)
    monkeypatch.setattr(LocalEnvironment, "execute", observed)
    # Existing terminal guards are exercised, not bypassed by force or mocks.
    try:
        result = call(action="execute", command=commands["success"], stdin_ref="success")
    finally:
        if worker_token is not None:
            secret_scope.reset_secret_scope(worker_token)
    assert result.get("exit_code") == 0, result
    assert launches == [commands["success"]]
    assert resolved == ["success"]
    assert (root / "applied").read_text() == "applied"
    assert (root / "launches").read_text().splitlines() == ["launch"]
    started = events(task, ir.EVENT_STARTED)
    finished = events(task, ir.EVENT_FINISHED)
    assert len(started) == len(finished) == 1
    assert started[0]["payload"]["approval_id"] == approval["approval_id"]
    assert started[0]["payload"]["run_id"] == run
    assert started[0]["payload"]["plan_digest"] == prepared["plan_digest"]
    assert finished[0]["payload"]["attempt_id"] == started[0]["payload"]["attempt_id"]
    readback = call(action="execute", command=commands["readback"])
    assert readback["infrastructure_evidence"]["readback"] == "applied"
    with kc.connect_closing() as conn:
        latest = ir.latest_plan(conn, task)
        assert latest is not None and latest["plan_digest"] == prepared["plan_digest"]
        assert ir.find_live_approval(conn, task, commands["success"]) is None
        assert conn.execute("SELECT count(*) FROM task_attachments WHERE task_id=?", (task,)).fetchone()[0] == 1
    again = call(action="execute", command=commands["success"], stdin_ref="success")
    assert again.get("status") == "blocked", again
    assert (root / "launches").read_text().splitlines() == ["launch"]
    assert "synthetic-private-sentinel" not in json.dumps([result, readback, again]) + caplog.text
    assert not (home / "cache/terminal-output").exists()
    assert all(b"synthetic-private-sentinel" not in p.read_bytes()
               for p in home.rglob("*") if p.is_file())


@pytest.mark.parametrize("case", ["echo", "stderr", "timeout", "provider", "wrong-ref", "wrong-profile",
                                 "wrong-route", "stale-run", "denied", "background", "promoted", "remote",
                                 "missing-ref", "invalid-input", "ambient-fallback", "execution-error", "pty", "yield",
                                 "stale-probes"])
def test_protected_failures_do_not_leak_or_relaunch(workflow, case, monkeypatch, caplog):
    home, task, run, commands, call, _prepared, plugin, root = workflow
    mode = case if case in {"echo", "stderr", "timeout"} else "success"
    approved_command = commands[mode]
    approve(task, commands[mode])
    ref = "absent" if case == "wrong-ref" else mode
    if case == "provider":
        monkeypatch.setattr(plugin, "_resolve_stdin", lambda *a, **kw: (_ for _ in ()).throw(
            RuntimeError("synthetic-private-sentinel")))
    if case == "wrong-profile":
        other = root / "home-b"
        other.mkdir()
        (other / "config.yaml").write_bytes((home / "config.yaml").read_bytes())
        with kc.connect_closing() as conn:
            dbpath = conn.execute("PRAGMA database_list").fetchone()[2]
        monkeypatch.setenv("HERMES_KANBAN_DB", dbpath)
        monkeypatch.setenv("HERMES_HOME", str(other))
    if case == "wrong-route":
        commands[mode] = shlex.join([sys.executable, str(root / "receiver.py"), "foreign"])
        config_path = home / "config.yaml"
        config = yaml.safe_load(config_path.read_text())
        routes = config["kanban"]["infrastructure_reliability"]["routes"]
        routes["other"] = dict(routes["synthetic"], mutation_commands=[{
            "argv": shlex.split(commands[mode]), "exact": True}])
        config_path.write_text(yaml.safe_dump(config))
    if case == "stale-run":
        monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(run + 1))
    if case == "denied":
        monkeypatch.setattr(tt, "_run_approval_guards", lambda *a, **kw: (_ for _ in ()).throw(
            tt._Rejected(tt._error_json("synthetic security denial", status="blocked"))))
    if case == "invalid-input":
        monkeypatch.setattr(plugin, "_resolve_stdin", lambda *a, **kw: "\ud800")
    if case == "stale-probes":
        with kc.connect_closing() as conn, kb.write_txn(conn):
            conn.execute("DELETE FROM task_events WHERE task_id=? AND kind=?", (task, ir.EVENT_PROBE))
    if case == "ambient-fallback":
        scope_token = secret_scope.set_secret_scope({})
        monkeypatch.setenv("SYNTHETIC_INPUT", "synthetic-private-sentinel")
    if case == "execution-error":
        execute = LocalEnvironment.execute
        def failed(env, command, **kwargs):
            if command == commands[mode]:
                raise RuntimeError("synthetic-private-sentinel")
            return execute(env, command, **kwargs)
        monkeypatch.setattr(LocalEnvironment, "execute", failed)
    resolved = []
    resolve = plugin._resolve_stdin
    def observed_input(*args):
        resolved.append(True)
        return resolve(*args)
    monkeypatch.setattr(plugin, "_resolve_stdin", observed_input)
    # Count and inspect actual local execute calls, without replacing subprocess execution.
    original = tt._run_foreground
    def bounded(*args, **kwargs):
        args[2].effective_timeout = 1
        return original(*args, **kwargs)
    monkeypatch.setattr(tt, "_run_foreground", bounded)
    if case in {"background", "promoted", "remote", "pty"}:
        # Internal terminal call retains the real admission and security chain.
        if case == "remote":
            config = tt._get_env_config()
            monkeypatch.setattr(tt, "_get_env_config", lambda: dict(config, env_type="ssh"))
        result = json.loads(tt.terminal_tool(commands[mode], task_id=task,
            _protected_stdin_provider=lambda state: "synthetic-private-sentinel",
            background=case == "background", timeout=900 if case == "promoted" else 5,
            pty=case == "pty"))
    else:
        args = {"stdin_ref": ref} if case != "missing-ref" else {}
        if case == "yield":
            interrupt.request_yield(threading.get_ident())
        try:
            result = call(action="execute", command=commands[mode], **args)
        finally:
            if case == "yield":
                interrupt.consume_yield(threading.get_ident())
            if case == "ambient-fallback":
                secret_scope.reset_secret_scope(scope_token)
    assert "synthetic-private-sentinel" not in json.dumps(result) + caplog.text
    launched = case in {"echo", "stderr", "timeout", "yield"}
    assert (root / "launches").exists() == launched
    assert len(events(task, ir.EVENT_STARTED)) == int(launched or case == "execution-error")
    assert len(events(task, ir.EVENT_FINISHED)) == int(case == "yield")
    assert not (home / "cache/terminal-output").exists()
    if case in {"stale-run", "wrong-route", "denied", "background", "promoted", "remote", "pty", "stale-probes"}:
        assert not resolved
    if case == "execution-error":
        assert result["infrastructure_evidence"]["status"] == "unknown"
    if launched and case != "yield":
        assert (root / "launches").read_text().splitlines() == ["launch"]
        assert result["infrastructure_evidence"]["status"] == "unknown"
        blocked = call(action="execute", command=commands[mode], stdin_ref=ref)
        assert blocked.get("status") == "blocked", blocked
        assert (root / "launches").read_text().splitlines() == ["launch"]
        assert call(action="execute", command=commands["readback"])["infrastructure_evidence"]["readback"] == "applied"
    elif case not in {"wrong-profile", "stale-run", "yield", "execution-error"}:
        with kc.connect_closing() as conn:
            assert ir.find_live_approval(conn, task, approved_command) is not None
    if case == "wrong-profile":
        # A -> B -> A: B has the same declaration and secret names but cannot borrow A.
        monkeypatch.setenv("HERMES_HOME", str(home))
        restored = call(action="execute", command=commands[mode], stdin_ref=ref)
        assert restored["exit_code"] == 0, restored
        assert (root / "launches").read_text().splitlines() == ["launch"]
    assert all(b"synthetic-private-sentinel" not in p.read_bytes()
               for p in home.rglob("*") if p.is_file())
