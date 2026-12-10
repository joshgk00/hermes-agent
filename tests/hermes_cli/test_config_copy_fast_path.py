"""Mutable config reads retain isolation without generic traversal of builtin trees."""
import copy

import pytest

from hermes_cli import config


@pytest.mark.parametrize(("readonly", "mutable"), [
    ("read_raw_config_readonly", "read_raw_config"),
    ("load_config_readonly", "load_config"),
])
def test_cached_mutable_read_copies_builtin_data_without_generic_dispatch(tmp_path, monkeypatch, readonly, mutable):
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    (tmp_path / "config.yaml").write_text("fixture:\n  nested:\n    - safe\n")
    shared = getattr(config, readonly)()
    original = copy.deepcopy
    def reject_container_dispatch(value, *args, **kwargs):
        if type(value) in (dict, list):
            raise AssertionError("Builtin config containers must avoid generic deepcopy dispatch")
        return original(value, *args, **kwargs)
    with monkeypatch.context() as bounded:
        bounded.setattr(copy, "deepcopy", reject_container_dispatch)
        first = getattr(config, mutable)()
        second = getattr(config, mutable)()
    assert first == second == shared
    first["fixture"]["nested"].append("changed")
    assert second["fixture"]["nested"] == shared["fixture"]["nested"] == ["safe"]
    assert getattr(config, readonly)() is shared
