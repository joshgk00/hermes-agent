"""Repeated manifest reads reuse parsing without sharing mutation or stale file values."""
from concurrent.futures import ThreadPoolExecutor
import io
import os

import pytest

import hermes_yaml


@pytest.fixture(autouse=True)
def clear_small_document_cache():
    hermes_yaml._cached_small_document.cache_clear()
    yield
    hermes_yaml._cached_small_document.cache_clear()


@pytest.mark.parametrize("binary", [False, True])
def test_repeated_stream_reads_parse_once_and_return_independent_values(monkeypatch, binary):
    original = hermes_yaml._load_document
    calls = []

    def observe(document):
        calls.append(document)
        return original(document)

    monkeypatch.setattr(hermes_yaml, "_load_document", observe)
    text = "name: example\noptions: &shared {enabled: y}\nalias: *shared\n"
    document = text.encode() if binary else text
    first = hermes_yaml.safe_load(document)
    assert first["options"] is first["alias"]
    first["options"]["enabled"] = "caller mutation"
    stream = io.BytesIO(document) if binary else io.StringIO(document)
    second = hermes_yaml.safe_load(stream)
    assert second["options"] is second["alias"]
    assert second["options"]["enabled"] is True
    assert first is not second
    assert len(calls) == 1


def test_changed_contents_are_fresh_even_when_file_metadata_is_unchanged(tmp_path):
    path = tmp_path / "plugin.yaml"
    path.write_text("name: alpha\n")
    original = path.stat()
    with path.open() as stream:
        assert hermes_yaml.safe_load(stream) == {"name": "alpha"}
    path.write_text("name: bravo\n")
    os.utime(path, ns=(original.st_atime_ns, original.st_mtime_ns))
    with path.open() as stream:
        assert hermes_yaml.safe_load(stream) == {"name": "bravo"}


def test_concurrent_callers_do_not_share_mutable_values():
    document = "name: same\nsettings: {label: original}\n"
    hermes_yaml.safe_load(document)

    def load(index):
        result = hermes_yaml.safe_load(document)
        result["settings"]["label"] = index
        return result

    with ThreadPoolExecutor(max_workers=8) as pool:
        values = list(pool.map(load, range(32)))
    assert [value["settings"]["label"] for value in values] == list(range(32))
    assert hermes_yaml.safe_load(document)["settings"]["label"] == "original"


def test_failures_are_not_cached_and_repaired_input_loads(monkeypatch):
    original = hermes_yaml._load_document
    calls = []

    def observe(document):
        calls.append(document)
        return original(document)

    monkeypatch.setattr(hermes_yaml, "_load_document", observe)
    for _ in range(2):
        with pytest.raises(hermes_yaml.YAMLError):
            hermes_yaml.safe_load("options: [unterminated")
    assert len(calls) == 2
    assert hermes_yaml.safe_load("options: [repaired]") == {"options": ["repaired"]}


def test_small_cache_has_a_fixed_entry_budget():
    for index in range(256):
        assert hermes_yaml.safe_load(f"number: {index}\n") == {"number": index}
    assert hermes_yaml._cached_small_document.cache_info().currsize <= 128


def test_recursive_aliases_remain_local_to_each_read():
    document = "recursive: &node [*node]\n"
    first = hermes_yaml.safe_load(document)
    second = hermes_yaml.safe_load(document)
    assert first["recursive"][0] is first["recursive"]
    assert second["recursive"][0] is second["recursive"]
    assert first["recursive"] is not second["recursive"]
