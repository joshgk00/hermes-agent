"""Provider readers detach the requested section and keep current profile policy."""
from copy import deepcopy
from unittest.mock import patch

import pytest

from hermes_cli import config, models, runtime_provider


class UnrelatedCopyBomb:
    def __deepcopy__(self, memo):
        raise AssertionError("provider reader copied an unrelated config section")


def test_runtime_model_projection_normalizes_and_detaches_nested_values(monkeypatch):
    source = {"model": {"default": {"model": "fixture-model", "provider": "fixture"},
                        "metadata": {"items": ["original"]}}, "unrelated": UnrelatedCopyBomb()}
    before = deepcopy(source["model"])
    monkeypatch.setattr(config, "load_config_readonly", lambda: source)
    result = runtime_provider._get_model_config()
    assert result["default"] == "fixture-model"
    assert result["provider"] == "fixture"
    result["metadata"]["items"].append("changed")
    assert source["model"] == before


@pytest.mark.parametrize("value,expected", [(" fixture-model ", {"default": "fixture-model"}),
                                           (None, {}), ([], {}), (42, {})])
def test_runtime_model_projection_preserves_scalar_and_invalid_config(monkeypatch, value, expected):
    monkeypatch.setattr(config, "load_config_readonly", lambda: {"model": value})
    assert runtime_provider._get_model_config() == expected


def test_model_projection_retains_model_alias(monkeypatch):
    source = {"model": {"model": "alias-model", "provider": "fixture"}}
    monkeypatch.setattr(config, "load_config_readonly", lambda: source)
    assert runtime_provider._get_model_config()["default"] == "alias-model"
    assert "default" not in source["model"]


def test_model_config_helpers_return_detached_sections_without_copying_unrelated_data(monkeypatch):
    source = {"providers": {"fixture": {"extra_headers": {"X-Fixture": ["original"]}}},
              "model": {"metadata": {"items": ["original"]}}, "unrelated": UnrelatedCopyBomb()}
    monkeypatch.setattr(config, "load_config_readonly", lambda: source)
    entry = models._get_provider_config_dict("FIXTURE")
    entry["extra_headers"]["X-Fixture"].append("changed")
    model = models._get_model_config_dict()
    model["metadata"]["items"].append("changed")
    assert source["providers"]["fixture"]["extra_headers"]["X-Fixture"] == ["original"]
    assert source["model"]["metadata"]["items"] == ["original"]
    assert models._get_provider_config_dict("missing") == {}
    assert models._get_provider_config_dict("") == {}


def test_provider_disable_check_observes_current_policy_without_copying(monkeypatch):
    source = {"providers": {"fixture": {"enabled": True}}, "unrelated": UnrelatedCopyBomb()}
    monkeypatch.setattr(config, "load_config_readonly", lambda: source)
    runtime_provider._raise_if_provider_disabled("fixture")
    source["providers"]["fixture"]["enabled"] = False
    with pytest.raises(ValueError, match="disabled"):
        runtime_provider._raise_if_provider_disabled("fixture")


def test_runtime_reader_does_not_capture_an_import_time_mock():
    sentinel = {"model": {"default": "temporary-config-sentinel"}}
    with patch("hermes_cli.config.load_config_readonly", return_value=sentinel):
        assert runtime_provider._get_model_config()["default"] == "temporary-config-sentinel"
    assert runtime_provider._get_model_config().get("default") != "temporary-config-sentinel"
