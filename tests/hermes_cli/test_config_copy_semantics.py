"""Config copies preserve deepcopy's graph, scalar, subclass and hook contracts."""
import copy
from datetime import date
from decimal import Decimal
import threading

import pytest

from hermes_cli.config_copy import PreparedConfigCopy, copy_cached_config_data, copy_config_data


@pytest.fixture(params=("direct", "prepared"))
def copier(request):
    return copy_config_data if request.param == "direct" else lambda value: PreparedConfigCopy(value).clone()


@pytest.mark.parametrize("value", [None, True, 0, 1.5, "text", b"bytes", 2j, range(4)])
def test_atomic_values_keep_standard_copy_identity(value, copier):
    assert copier(value) is copy.deepcopy(value)


def test_nested_containers_preserve_aliases_and_cycles_without_sharing_mutability(copier):
    shared = {"items": [1, "two"]}
    root = {"left": shared, "right": shared}
    root["self"] = root
    shared["items"].append(root)
    result = copier(root)
    assert result is not root
    assert result["left"] is result["right"]
    assert result["self"] is result
    assert result["left"]["items"][2] is result
    result["left"]["items"].append("changed")
    assert len(shared["items"]) == 3


def test_tuple_cycle_and_shared_container_match_standard_copy(copier):
    items = []
    pair = (items,)
    items.append(pair)
    root = {"pair": pair, "items": items, "empty": ()}
    result = copier(root)
    assert result["pair"][0] is result["items"]
    assert result["items"][0] is result["pair"]
    assert result["empty"] is copy.deepcopy(root["empty"])


def test_nonstring_keys_and_non_json_scalars_retain_values_and_types(copier):
    nan = float("nan")
    root = {nan: "nan", (1, 2): {date(2024, 1, 2), Decimal("1.25")}, 4: bytearray(b"value")}
    result = copier(root)
    expected = copy.deepcopy(root)
    assert result == expected
    assert result[nan] == "nan"
    assert result[4] is not root[4]


def test_container_subclasses_keep_attributes_and_shared_memo(copier):
    class CustomDict(dict):
        pass
    child = {"nested": []}
    special = CustomDict(value=child)
    special.note = child
    result = copier({"ordinary": child, "special": special})
    assert type(result["special"]) is CustomDict
    assert result["special"].note is result["ordinary"]
    assert result["special"]["value"] is result["ordinary"]
    assert result["ordinary"] is not child


def test_custom_copy_hooks_share_memo_and_preserve_value_before_key_order(copier):
    trace = []
    class Hook:
        def __init__(self, label, shared):
            self.label = label
            self.shared = shared
        def __deepcopy__(self, memo):
            trace.append(self.label)
            result = Hook(self.label, copy.deepcopy(self.shared, memo))
            memo[id(self)] = result
            return result
    shared = []
    key, child = Hook("key", shared), Hook("value", shared)
    source = {key: child}
    result = copier(source)
    assert trace == ["value", "key"]
    result_key = next(iter(result))
    assert result_key.shared is result[result_key].shared
    assert result_key.shared is not shared


def test_generic_failure_is_not_silenced(copier):
    with pytest.raises(TypeError):
        copier({"lock": threading.Lock()})


def test_prepared_copies_share_no_mutable_containers_between_calls():
    from concurrent.futures import ThreadPoolExecutor
    shared = {"items": []}
    source = {"left": shared, "right": shared}
    prepared = PreparedConfigCopy(source)
    with ThreadPoolExecutor(max_workers=4) as executor:
        copies = list(executor.map(lambda _: prepared.clone(), range(16)))
    copies[0]["left"]["items"].append("changed")
    assert all(c["left"] is c["right"] for c in copies)
    assert all(c["left"]["items"] == [] for c in copies[1:])
    assert source["left"]["items"] == []


def test_metadata_for_another_snapshot_is_never_reused():
    old = {"model": ["old"]}
    current = {"model": ["current"]}
    for entry in ((old,), (old, PreparedConfigCopy(old)), None):
        result = copy_cached_config_data(current, entry)
        assert result == current
        result["model"].append("changed")
        assert current == {"model": ["current"]}
