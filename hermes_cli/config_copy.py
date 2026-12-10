"""Defensive config copies with direct traversal of exact builtin containers.

Scalar leaves keep deepcopy's identities. Subclasses and other objects retain
their ordinary deepcopy hooks, sharing the same memo as builtin containers.
"""

import copy
from functools import partial
from threading import Lock

_ATOMIC_TYPES = frozenset((type(None), bool, int, float, str, bytes))
_ABSENT = object()


def copy_config_data(value):
    """Copy mutable config data, preserving aliases, cycles and custom hooks."""
    memo = {}
    memo[id(memo)] = []
    return _copy_value(value, memo)


def _copy_value(value, memo):
    kind = type(value)
    if kind in _ATOMIC_TYPES:
        return value
    saved = memo.get(id(value), _ABSENT)
    if saved is not _ABSENT:
        return saved
    if kind is dict:
        result = {}
        memo[id(value)] = result
        for key, child in value.items():
            result[key if type(key) in _ATOMIC_TYPES else _copy_value(key, memo)] = (
                child if type(child) in _ATOMIC_TYPES else _copy_value(child, memo)
            )
    elif kind is list:
        result = []
        memo[id(value)] = result
        result.extend(child if type(child) in _ATOMIC_TYPES else _copy_value(child, memo) for child in value)
    else:
        return copy.deepcopy(value, memo)
    # Match deepcopy's keep-alive rule: a custom hook may mutate the input graph,
    # so source containers must outlive all id-keyed memo entries in this copy.
    memo[id(memo)].append(value)
    return result


class PreparedConfigCopy:
    """Reuse graph structure only for an owning cache's immutable snapshot."""

    def __init__(self, source):
        self.source = source
        self._plan = _ABSENT
        self._lock = Lock()

    def clone(self):
        plan = self._plan
        if plan is _ABSENT:
            with self._lock:
                if self._plan is _ABSENT:
                    self._plan = _prepare_snapshot(self.source)
                plan = self._plan
        return copy_config_data(self.source) if plan is None else plan()


def copy_cached_config_data(value, entry):
    """Use metadata only when it still belongs to the exact validated snapshot."""
    prepared = entry[-1] if entry else None
    if isinstance(prepared, PreparedConfigCopy) and prepared.source is value:
        return prepared.clone()
    return copy_config_data(value)


def _prepare_snapshot(value):
    if type(value) not in (dict, list):
        return None
    nodes = [value]
    positions = {id(value): 0}
    edges = []
    for node in nodes:
        children = node.items() if type(node) is dict else enumerate(node)
        replacements = []
        for key, child in children:
            if type(key) not in _ATOMIC_TYPES:
                return None
            kind = type(child)
            if kind in _ATOMIC_TYPES:
                continue
            if kind not in (dict, list):
                return None
            if id(child) not in positions:
                positions[id(child)] = len(nodes)
                nodes.append(child)
                if len(nodes) > 8192:
                    return None
            replacements.append((key, positions[id(child)]))
        edges.append(tuple(replacements))
    return partial(_clone_snapshot, tuple(nodes), tuple(edges))


def _clone_snapshot(nodes, edges):
    copies = [node.copy() for node in nodes]
    for result, replacements in zip(copies, edges):
        for key, target in replacements:
            result[key] = copies[target]
    return copies[0]
