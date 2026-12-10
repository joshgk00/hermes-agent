"""Read-only startup paths preserve live policy and detached parser values."""
from copy import deepcopy
from types import SimpleNamespace

from hermes_cli import auth, config


class UnrelatedCopyBomb:
    def __deepcopy__(self, memo):
        raise AssertionError("unrelated configuration must not be copied by a read-only consumer")


def test_structure_validation_matches_explicit_input_without_copying(monkeypatch):
    cfg = {"model": {"provider": "fixture"}, "custom_providers": "malformed",
           "unrelated": UnrelatedCopyBomb()}
    expected = config.validate_config_structure(cfg)
    monkeypatch.setattr(config, "load_config_readonly", lambda: cfg)
    actual = config.validate_config_structure()
    assert actual == expected
    assert any(issue.severity == "error" for issue in actual)
    assert cfg["custom_providers"] == "malformed"


def test_auth_provider_selection_observes_changed_model_and_auxiliary_policy(monkeypatch):
    cfg = {"model": {"provider": "first"}, "unrelated": UnrelatedCopyBomb()}
    monkeypatch.setattr(config, "load_config_readonly", lambda: cfg)
    assert auth._config_selects_provider("first")
    cfg["model"]["provider"] = "second"
    assert not auth._config_selects_provider("first")
    assert auth._config_selects_provider("second")
    cfg["auxiliary"] = {"vision": {"provider": "first"}}
    assert auth._config_selects_provider("first")


def test_plugin_override_uses_owner_profile_and_live_grants(monkeypatch, tmp_path):
    from hermes_constants import get_hermes_home
    from hermes_cli.plugins import PluginContext
    owner = tmp_path / "owner"
    caller = tmp_path / "caller"
    owner.mkdir()
    caller.mkdir()
    monkeypatch.setenv("HERMES_HOME", str(caller))
    cfg = {"plugins": {"entries": {"fixture": {"granted_capabilities": []}}}}
    before = deepcopy(cfg)
    def read():
        assert get_hermes_home() == owner
        return cfg
    monkeypatch.setattr(config, "load_config_readonly", read)
    ctx = PluginContext(SimpleNamespace(name="fixture", key="fixture", source="user"),
                        SimpleNamespace(owner_home=owner))
    assert not ctx._tool_override_allowed("terminal")
    assert cfg == before
    cfg["plugins"]["entries"]["fixture"]["granted_capabilities"] = ["tools.override"]
    assert ctx._tool_override_allowed("terminal")
    assert get_hermes_home() == caller
