"""Native resolver acceleration retains ruamel's scalar, alias and error contracts."""
from datetime import date
import math

import pytest
from ruamel.yaml import YAML

import hermes_yaml as yaml


@pytest.mark.parametrize("document", [
    "flags: [y, n, yes, no, on, off, true, false]\nquoted: ['y', 'off']\n",
    "numbers: [012, 0x10, 0.5, 1.0e+2]\nsexagesimal: 1:20\nday: 2026-12-03\n",
    "defaults: &base {enabled: true, mode: off}\nlocal: {<<: *base, enabled: false}\n",
    "%YAML 1.1\n---\nflag: on\n",
    "%YAML 1.2\n---\nflag: on\n",
    "text: 'hello 🦀'\nbinary: !!binary SGVybWVz\n",
    "set: !!set {one: null, two: null}\nempty: null\n",
])
@pytest.mark.parametrize("pure", [False, True])
def test_matches_native_or_python_reference(document, pure):
    reference = YAML(typ="safe", pure=pure)
    reference.version = (1, 1)
    assert yaml._load(document, pure=pure) == reference.load(document)


def test_public_reader_keeps_alias_identity_and_scalar_types():
    value = yaml.safe_load("first: &shared [y, 012]\nsecond: *shared\nday: 2026-12-03\n")
    assert value["first"] is value["second"]
    assert value["first"] == [True, 10]
    assert value["day"] == date(2026, 12, 3)
    special = yaml.safe_load("positive: .inf\nnegative: -.inf\nmissing: .nan\n")
    assert special["positive"] == math.inf
    assert special["negative"] == -math.inf
    assert math.isnan(special["missing"])


def test_native_rejection_keeps_directive_aware_python_fallback():
    assert yaml.safe_load("%YAML 1.1\n---\nnumbers: [1:20]\n") == {"numbers": [80]}
    assert yaml.safe_load("%YAML 1.2\n---\nnumbers: [1:20]\n") == {"numbers": ["1:20"]}


@pytest.mark.parametrize("pure", [False, True])
@pytest.mark.parametrize("document", [
    "key: 1\nkey: 2\n",
    "!!python/object/apply:builtins.str ['must not construct']",
    "key: [unterminated",
    "---\none\n---\ntwo\n",
])
def test_rejects_unsafe_ambiguous_and_malformed_documents(document, pure):
    with pytest.raises(yaml.YAMLError):
        yaml._load(document, pure=pure)
