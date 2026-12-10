"""Batch credential loading must preserve values and permit legacy fallback."""

import subprocess
import threading
from pathlib import Path
from unittest.mock import patch

import pytest

from agent.secret_sources.onepassword_batch import _fetch_template_batch, fetch_batch


def test_batch_preserves_values_and_uses_one_process():
    references = {"KEY_B": "op://vault/item/key-b", "KEY_A": "op://vault/item/key-a"}
    environment = {"OP_SERVICE_ACCOUNT_TOKEN": "profile-token"}

    def inject(command, **kwargs):
        assert command == ["/fake/op", "inject", "--account", "profile-account"]
        assert kwargs["env"] == environment
        assert "profile-token" not in kwargs["input"]
        output = kwargs["input"].replace("{{ op://vault/item/key-a }}", "line1\nline2\n")
        output = output.replace("{{ op://vault/item/key-b }}", 'quote"\\value\r\n')
        return subprocess.CompletedProcess(command, 0, output, "")

    with patch("agent.secret_sources.onepassword_batch.subprocess.run", side_effect=inject) as run:
        values = _fetch_template_batch(Path("/fake/op"), references, environ=environment, account="profile-account")
    assert values == {"KEY_A": "line1\nline2", "KEY_B": 'quote"\\value'}
    assert run.call_count == 1


@pytest.mark.parametrize("failure", ["exit", "empty", "framing", "timeout", "missing"])
def test_batch_failure_permits_legacy_fallback(failure):
    def inject(command, **kwargs):
        if failure == "timeout":
            raise subprocess.TimeoutExpired(command, 30)
        if failure == "missing":
            raise FileNotFoundError()
        if failure == "exit":
            return subprocess.CompletedProcess(command, 1, "", "failure")
        output = kwargs["input"].replace("{{ op://vault/item/key }}", "" if failure == "empty" else "value")
        if failure == "framing":
            output = "unframed"
        return subprocess.CompletedProcess(command, 0, output, "")

    with patch("agent.secret_sources.onepassword_batch.subprocess.run", side_effect=inject):
        result = _fetch_template_batch(Path("/fake/op"), {"KEY_A": "op://vault/item/key", "KEY_B": "op://vault/item/key"}, environ={})
    assert result == ({} if failure == "empty" else None)


@pytest.mark.parametrize("reference", ["op://vault/{{item}}/key", "op://$vault/item/key", "op://vault/item/key\n"])
def test_template_syntax_retains_literal_reader(reference):
    with patch("agent.secret_sources.onepassword_batch.subprocess.run") as run:
        assert fetch_batch(Path("/fake/op"), {"KEY": reference}, environ={}) is None
    run.assert_not_called()


@pytest.mark.parametrize("batch_available", [True, False])
def test_fetch_retains_all_values_when_batch_is_partial_or_unavailable(monkeypatch, batch_available):
    from agent.secret_sources import onepassword

    references = {"KEY_" + str(index): "op://vault/item/key-" + str(index) for index in range(4)}
    expected = {name: "value-" + name for name in references}
    batch_values = {"KEY_0": expected["KEY_0"], "KEY_2": expected["KEY_2"]} if batch_available else None
    monkeypatch.setattr("agent.secret_sources.onepassword_batch.fetch_batch", lambda *args, **kwargs: batch_values)
    calls = []

    def read(binary, reference, **kwargs):
        name = next(name for name, candidate in references.items() if candidate == reference)
        calls.append(name)
        return expected[name]

    monkeypatch.setattr(onepassword, "_run_op_read", read)
    actual, warnings = onepassword.fetch_onepassword_secrets(references=references, binary=Path("/fake/op"), use_cache=False)
    assert actual == expected
    assert warnings == []
    assert sorted(calls) == (["KEY_1", "KEY_3"] if batch_available else sorted(references))


def test_concurrent_fallback_reads_retain_profile_environment():
    from agent.secret_sources.base import get_source_environment, reset_source_environment, set_source_environment
    from agent.secret_sources.onepassword_batch import read_references

    barrier = threading.Barrier(2, timeout=2)
    environment = {"OP_SERVICE_ACCOUNT_TOKEN": "scoped-token"}

    def read(reference):
        assert get_source_environment() is environment
        barrier.wait()
        return reference + "-value"

    token = set_source_environment(environment)
    try:
        values, warnings = read_references(read, {"KEY_B": "second", "KEY_A": "first"})
    finally:
        reset_source_environment(token)
    assert values == {"KEY_A": "first-value", "KEY_B": "second-value"}
    assert warnings == []


def test_fallback_errors_retain_stable_order_and_successful_values():
    from agent.secret_sources.onepassword_batch import read_references

    def read(reference):
        if reference != "success":
            raise RuntimeError(reference)
        return "kept"

    values, warnings = read_references(read, {"KEY_C": "third-error", "KEY_B": "success", "KEY_A": "first-error"})
    assert values == {"KEY_B": "kept"}
    assert warnings == ["first-error", "third-error"]


def test_environment_batch_preserves_zero_values_and_does_not_put_secrets_in_argv():
    references = {"KEY_A": "op://vault/item/first", "KEY_B": "op://vault/item/second"}

    def run(command, **kwargs):
        assert command[1:3] == ["run", "--no-masking"]
        assert "-I" in command
        assert "profile-token" not in command
        assert not any("op://" in argument for argument in command)
        assert kwargs["env"]["OP_SERVICE_ACCOUNT_TOKEN"] == "profile-token"
        assert kwargs["env"]["HERMES_BATCH_REF_0"] == references["KEY_A"]
        return subprocess.CompletedProcess(command, 0, '["0", "multiline\\nvalue\\n"]', "")

    with patch("agent.secret_sources.onepassword_batch.subprocess.run", side_effect=run) as process:
        values = fetch_batch(Path("/fake/op"), references, environ={"OP_SERVICE_ACCOUNT_TOKEN": "profile-token"})
    assert values == {"KEY_A": "0", "KEY_B": "multiline\nvalue"}
    assert process.call_count == 1


def test_unsupported_environment_batch_retains_template_fallback():
    def run(command, **kwargs):
        if command[1] == "run":
            return subprocess.CompletedProcess(command, 1, "", "unsupported")
        output = kwargs["input"].replace("{{ op://vault/item/key }}", "kept")
        return subprocess.CompletedProcess(command, 0, output, "")

    with patch("agent.secret_sources.onepassword_batch.subprocess.run", side_effect=run):
        assert fetch_batch(Path("/fake/op"), {"KEY": "op://vault/item/key"}, environ={}) == {"KEY": "kept"}
