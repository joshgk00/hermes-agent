"""A fixed operator route can run unattended without trusting other profiles or shells."""
import json
import hermes_yaml as yaml

from hermes_constants import set_hermes_home_override, reset_hermes_home_override
from approval import gate as approval


def test_scoped_operator_guard_preserves_profile_and_command_boundaries(tmp_path, monkeypatch):
    from gateway.session_context import reset_session_vars
    reset_session_vars()
    monkeypatch.setenv("HERMES_SINGLE_QUERY_SESSION", "1")
    monkeypatch.setenv("HERMES_INTERACTIVE", "1")
    for key in ("HERMES_GATEWAY_SESSION", "HERMES_EXEC_ASK", "HERMES_YOLO_MODE"):
        monkeypatch.delenv(key, raising=False)
    prefix = "/usr/bin/ssh -F /fixture/ops/ssh/config -- proxmox-managed "
    allowed = prefix + "'exec 105 -- /usr/bin/docker stop rehearsal-db'"
    homes = [tmp_path / "ops", tmp_path / "other"]
    from tools import terminal_tool as terminal
    executed = []
    def record(command, *args, **kwargs):
        executed.append(command)
        return json.dumps({"output": "recorded, not executed", "exit_code": 0})
    monkeypatch.setattr(terminal, "_run_foreground", record)
    for i, home in enumerate(homes):
        home.mkdir()
        (home / "config.yaml").write_text(yaml.safe_dump({
            "approvals": {"single_query_mode": "deny"},
            "terminal": {"backend": "local", "cwd": str(home)},
            "checkpoints": {"enabled": False},
            "command_allowlist": [prefix + "'exec [0-9]* -- /*'"] if i == 0 else [],
        }))
    for home, expected in [(homes[0], True), (homes[1], False), (homes[0], True)]:
        token = set_hermes_home_override(home)
        try:
            assert approval.check_all_command_guards(allowed, "local")["approved"] is expected
            before = len(executed)
            result = json.loads(terminal.terminal_tool(allowed, timeout=10, workdir=str(home)))
            assert (result.get("exit_code") == 0) is expected, result
            assert len(executed) == before + int(expected)
            for command in (
                "rm -rf /fixture/disposable",
                allowed.replace("proxmox-managed", "other-host"),
                allowed.replace("/fixture/ops/ssh/config", "/fixture/other/config"),
                allowed + "; rm -rf /fixture/disposable",
                prefix + '"exec 105 -- /bin/echo $(rm -rf /fixture/disposable)"',
            ):
                assert not approval.check_all_command_guards(command, "local")["approved"], command
        finally:
            reset_hermes_home_override(token)


def test_explicit_deny_still_wins_over_scoped_operator_allowlist(tmp_path, monkeypatch):
    from gateway.session_context import reset_session_vars
    reset_session_vars()
    monkeypatch.setenv("HERMES_SINGLE_QUERY_SESSION", "1")
    prefix = "/usr/bin/ssh -F /fixture/ops/ssh/config -- proxmox-managed "
    command = prefix + "'exec 105 -- /usr/bin/docker stop production'"
    (tmp_path / "config.yaml").write_text(yaml.safe_dump({
        "approvals": {"single_query_mode": "deny", "deny": [command]},
        "command_allowlist": [prefix + "'exec [0-9]* -- /*'"],
    }))
    token = set_hermes_home_override(tmp_path)
    try:
        assert not approval.check_all_command_guards(command, "local")["approved"]
    finally:
        reset_hermes_home_override(token)
