"""The iteration-exhaustion bridge carries the current worker run fence."""
from unittest.mock import MagicMock, patch
from tests.agent import test_run_agent as agent_fixtures
from tests.agent.test_run_agent import _mock_tool_call, _mock_response
from tests.agent.test_run_agent_conversation import TestRunConversation as _AgentSetup

agent = agent_fixtures.agent

def test_kanban_block_called_on_iteration_exhaustion(agent, monkeypatch):
    """Regression: kanban worker must signal the dispatcher when its
    iteration budget is exhausted, otherwise the task silently re-runs
    forever without ever tripping the failure_limit circuit breaker
    (issue #23216 / #29747 gap 2).

    As of #29747, the exhaustion path routes through
    ``kanban_db._record_task_failure(outcome="timed_out")`` so the
    ``consecutive_failures`` counter increments and the dispatcher's
    ``failure_limit`` breaker eventually trips. The legacy
    ``kanban_block`` call was replaced because blocked-outcome runs
    bypass the failure counter.
    """
    _AgentSetup._setup_agent(None, agent)
    agent.max_iterations = 2

    monkeypatch.setenv("HERMES_KANBAN_TASK", "t_test_task_123")
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", "23")

    # Return a tool call for every iteration to exhaust the budget.
    tc = _mock_tool_call(name="web_search", arguments="{}", call_id="c1")
    tool_resp = _mock_response(
        content="", finish_reason="tool_calls", tool_calls=[tc],
    )
    # Final summary response from _handle_max_iterations.
    summary_resp = _mock_response(
        content="Could not finish — budget exhausted.", finish_reason="stop",
    )
    agent.client.chat.completions.create.side_effect = [
        tool_resp, tool_resp, summary_resp,
    ]

    mock_record_failure = MagicMock(return_value=False)
    mock_connect = MagicMock(return_value=MagicMock())

    with (
        patch("model_tools.handle_function_call", return_value="ok"),
        patch("hermes_cli.kanban_db_dispatch._record_task_failure",
              mock_record_failure),
        patch("hermes_cli.kanban_db_connect.connect", mock_connect),
        patch.object(agent, "_persist_session"),
        patch.object(agent, "_save_trajectory"),
        patch.object(agent, "_cleanup_task_resources"),
    ):
        result = agent.run_conversation("do the kanban work")

    # The agent should have reported the task as not completed.
    assert result["completed"] is False

    # _record_task_failure should have been called exactly once for
    # the exhaustion event, with outcome="timed_out".
    assert mock_record_failure.call_count == 1, (
        f"Expected exactly 1 _record_task_failure call, "
        f"got {mock_record_failure.call_count}. "
        f"Calls: {mock_record_failure.call_args_list}"
    )
    call = mock_record_failure.call_args_list[0]
    # Positional: (conn, task_id, ...)
    assert call.args[1] == "t_test_task_123"
    assert call.kwargs.get("expected_run_id") == 23
    assert call.kwargs.get("outcome") == "timed_out"
    assert call.kwargs.get("release_claim") is True
    assert call.kwargs.get("end_run") is True
