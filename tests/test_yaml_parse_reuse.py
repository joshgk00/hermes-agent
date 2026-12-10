"""Large YAML documents retain mutable ownership and content-based freshness."""

import io

import pytest

import hermes_yaml


@pytest.mark.parametrize("binary", [False, True])
def test_repeated_large_documents_preserve_aliases_without_sharing_mutation(binary):
    document = "anchor: &value {setting: original}\nreference: *value\npadding: '" + "x" * 9000 + "'\n"
    stream = document.encode() if binary else document
    first = hermes_yaml.safe_load(stream)
    assert first["anchor"] is first["reference"]
    first["anchor"]["setting"] = "changed by caller"
    second = hermes_yaml.safe_load(io.BytesIO(stream) if binary else io.StringIO(stream))
    assert second["anchor"]["setting"] == "original"
    assert second["anchor"] is second["reference"]
    assert first is not second
    changed = document.replace("setting: original", "setting: updated")
    assert hermes_yaml.safe_load(changed)["anchor"]["setting"] == "updated"


def test_failed_large_document_does_not_poison_later_parse():
    padding = "#" + "x" * 9000 + "\n"
    with pytest.raises(hermes_yaml.YAMLError):
        hermes_yaml.safe_load(padding + "setting: [unterminated")
    assert hermes_yaml.safe_load(padding + "setting: restored") == {"setting": "restored"}
