"""Tests for foreground timeout cap in terminal_tool.

A foreground command with timeout > FOREGROUND_MAX_TIMEOUT is promoted to a tracked background
process with notify_on_complete (never refused: in one 1,393-agent run 454 refusals were every one
re-sent lower/split/background, 251 of them test suites).
"""
import json
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

# ---------------------------------------------------------------------------
# Shared test config dict — mirrors _get_env_config() return shape.
# ---------------------------------------------------------------------------
def _make_env_config(**overrides):
    """Return a minimal _get_env_config()-shaped dict with optional overrides."""
    config = {
        "env_type": "local",
        "timeout": 180,
        "cwd": "/tmp",
        "host_cwd": None,
        "modal_mode": "auto",
        "docker_image": "",
        "modal_image": "",
        "daytona_image": "",
    }
    config.update(overrides)
    return config

class TestForegroundTimeoutCap:
    """FOREGROUND_MAX_TIMEOUT rejects foreground commands that exceed it."""

    def test_foreground_timeout_above_max_is_promoted_to_tracked_background(self, tmp_path, monkeypatch):
        """Real local backend, real registry: the command runs (once), the result is a background
        session with notify_on_complete and a note naming the requested and cap seconds."""
        import time
        from tools.terminal_tool import terminal_tool, FOREGROUND_MAX_TIMEOUT

        monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hh"))
        marker = tmp_path / "ran"
        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config(cwd=str(tmp_path))), \
             patch("tools.terminal_tool._start_cleanup_thread"), \
             patch("tools.terminal_tool._check_all_guards", return_value={"approved": True}):
            result = json.loads(terminal_tool(command=f"echo x >> {marker}", timeout=9999))

        assert result.get("error") is None
        assert result["output"] == "Background process started" and result["session_id"].startswith("proc_")
        assert result["notify_on_complete"] is True
        assert "9999" in result["promoted_from_foreground"]
        assert str(FOREGROUND_MAX_TIMEOUT) in result["promoted_from_foreground"]
        deadline = time.time() + 10
        while not marker.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert marker.read_text(encoding="utf-8-sig").count("x") == 1  # ran exactly once, in the background

    def test_zero_timeout_rejected(self):
        """timeout=0 must be rejected, not silently coerced to the default."""
        from tools.terminal_tool import terminal_tool

        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread"):
            result = json.loads(terminal_tool(command="echo hi", timeout=0))

        assert result.get("error")
        assert "positive" in result["error"]

    def test_negative_timeout_rejected(self):
        """timeout=-1 must be rejected, not fire an immediate '-1s' timeout."""
        from tools.terminal_tool import terminal_tool

        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread"):
            result = json.loads(terminal_tool(command="echo hi", timeout=-1))

        assert result.get("error")
        assert "positive" in result["error"]

    def test_foreground_allows_help_variant_for_server_command(self):
        """Informational variants like '--help' should not be blocked."""
        from tools.terminal_tool import terminal_tool

        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread"):

            mock_env = MagicMock()
            mock_env.execute.return_value = {"output": "usage", "returncode": 0}

            with patch("tools.terminal_tool._active_environments", {"default": mock_env}), \
                 patch("tools.terminal_tool._last_activity", {"default": 0}), \
                 patch("tools.terminal_tool._check_all_guards", return_value={"approved": True}):
                result = json.loads(terminal_tool(command="pnpm dev --help"))

        assert result["error"] is None
        call_kwargs = mock_env.execute.call_args
        assert call_kwargs[0][0] == "pnpm dev --help"

    def test_config_default_above_cap_not_rejected(self):
        """When config default timeout > cap but model passes no timeout, execute normally.

        Only the model's explicit timeout parameter triggers rejection,
        not the user's configured default.
        """
        from tools.terminal_tool import terminal_tool

        # User configured TERMINAL_TIMEOUT=900 in their env
        with patch("tools.terminal_tool._get_env_config",
                    return_value=_make_env_config(timeout=900)), \
             patch("tools.terminal_tool._start_cleanup_thread"):

            mock_env = MagicMock()
            mock_env.execute.return_value = {"output": "done", "returncode": 0}

            with patch("tools.terminal_tool._active_environments", {"default": mock_env}), \
                 patch("tools.terminal_tool._last_activity", {"default": 0}), \
                 patch("tools.terminal_tool._check_all_guards", return_value={"approved": True}):
                result = json.loads(terminal_tool(command="make build"))

        # Should execute with the config default, NOT be rejected
        call_kwargs = mock_env.execute.call_args
        assert call_kwargs[1]["timeout"] == 900
        assert "error" not in result or result["error"] is None

    def test_exactly_at_max_not_rejected(self):
        """Timeout exactly at FOREGROUND_MAX_TIMEOUT should execute normally."""
        from tools.terminal_tool import terminal_tool, FOREGROUND_MAX_TIMEOUT

        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread"):

            mock_env = MagicMock()
            mock_env.execute.return_value = {"output": "done", "returncode": 0}

            with patch("tools.terminal_tool._active_environments", {"default": mock_env}), \
                 patch("tools.terminal_tool._last_activity", {"default": 0}), \
                 patch("tools.terminal_tool._check_all_guards", return_value={"approved": True}):
                result = json.loads(terminal_tool(
                    command="echo hello",
                    timeout=FOREGROUND_MAX_TIMEOUT,  # Exactly at limit
                ))

        call_kwargs = mock_env.execute.call_args
        assert call_kwargs[1]["timeout"] == FOREGROUND_MAX_TIMEOUT
        assert "error" not in result or result["error"] is None


class TestRingerForegroundPrelaunch:
    INCIDENT = (
        "python3.12 /Users/slaughterassistant/ringer/ringer.py run "
        "/tmp/remediation-3-debian-manifest.json --verified "
        "--identity josh-hermes"
    )

    def test_exact_incident_rejected_before_environment_or_approval(self):
        from tools.terminal_tool import terminal_tool
        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread") as cleanup, \
             patch("tools.terminal_tool._check_all_guards") as approval, \
             patch("tools.terminal_tool._acquire_env") as create:
            result = json.loads(terminal_tool(command=self.INCIDENT, timeout=5000))
        assert result["status"] == "blocked"
        assert result["guidance"] == {"background": True, "notify": True}
        assert result["process_started"] is False
        assert result["approval_consumed"] is False
        assert result["ringer_manifest"].endswith("remediation-3-debian-manifest.json")
        cleanup.assert_not_called()
        approval.assert_not_called()
        create.assert_not_called()

    def test_background_ringer_run_and_diagnostics_stay_allowed(self):
        from tools.terminal_tool import terminal_prelaunch_block
        assert terminal_prelaunch_block({
            "command": self.INCIDENT, "background": True, "timeout": 5000,
        }, outer_deadline_s=420) is None
        for command in (
            "python3.12 /opt/ringer/ringer.py models",
            "python /opt/ringer/ringer.py lint manifest.json",
            "python /opt/ringer/ringer.py scoreboard",
            "python /opt/ringer/ringer.py run manifest.json --dry-run",
            "echo 'python /opt/ringer/ringer.py run manifest.json'",
            "cat notes-about-ringer.py",
        ):
            assert terminal_prelaunch_block(
                {"command": command, "timeout": 180}, outer_deadline_s=420
            ) is None

    def test_executor_blocks_before_approval_or_dispatch(self):
        from agent.tool_executor import _run_agent_tool_execution_middleware
        guardrails = MagicMock()
        execute = MagicMock(side_effect=AssertionError("must not dispatch"))
        begin = MagicMock()
        agent = SimpleNamespace(
            session_id="session", _current_turn_id="turn",
            _current_api_request_id="request", _tool_guardrails=guardrails,
        )
        with patch("hermes_cli.plugins._dispatch_pre_tool_call_hooks") as approval:
            managed = _run_agent_tool_execution_middleware(
                agent, function_name="terminal",
                function_args={"command": self.INCIDENT, "timeout": 5000},
                effective_task_id="task", tool_call_id="call", execute=execute,
                begin_execution=begin, outer_deadline_s=420,
            )
        result = json.loads(managed.result)
        assert result["process_started"] is False
        assert result["approval_consumed"] is False
        approval.assert_not_called()
        guardrails.before_call.assert_not_called()
        execute.assert_not_called()
        begin.assert_called_once_with(None)


class TestPromotionKeepsTheDetachmentGuard:
    def test_over_cap_timeout_with_shell_backgrounding_is_still_refused(self):
        """Independent-review witness: a promoted `cmd &` started a tracked shell that exited at once
        while the payload ran untracked, defeating the guidance the refusal exists for."""
        from tools.terminal_tool import terminal_tool

        with patch("tools.terminal_tool._get_env_config", return_value=_make_env_config()), \
             patch("tools.terminal_tool._start_cleanup_thread"):
            result = json.loads(terminal_tool(command="sleep 5 & echo started", timeout=9999))
            result2 = json.loads(terminal_tool(command="nohup make test", timeout=9999))
        assert "'&' backgrounding" in result["error"]
        assert "nohup" in result2["error"]
