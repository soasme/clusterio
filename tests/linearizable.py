"""Whether a history of operations on one register is linearizable.

An operation was invoked at one time and completed at a later one, or never
completed, as a write that timed out: it may or may not have taken effect.
A history is linearizable when each operation that completed, and some of
those that did not, can be put in one order in which each takes effect at
an instant between its invocation and its completion, and each read sees
the value the order gives. This is the search of Wing and Gong, with Lowe's
memo of states seen.
"""

from __future__ import annotations

import math
import sys
from dataclasses import dataclass
from typing import Any

UNKNOWN = object()  # the result of an operation that did not complete


@dataclass(frozen=True)
class Op:
    kind: str  # "read", "write" or "cas"
    arg: Any  # write: the value; cas: (expected, new); read: None
    result: Any  # read: the value; cas: whether it swapped; write: None; UNKNOWN if it did not complete
    invoke: float
    complete: float = math.inf  # inf: it did not complete


def _apply(state: Any, op: Op) -> tuple[bool, Any]:
    """Whether ``op`` can take effect in ``state`` with its result, and the state after."""
    if op.kind == "read":
        return op.result is UNKNOWN or op.result == state, state
    if op.kind == "write":
        return True, op.arg
    expected, new = op.arg
    swapped = state == expected
    if op.result is not UNKNOWN and op.result != swapped:
        return False, state
    return True, new if swapped else state


def linearizable(history: list[Op], initial: Any = None) -> bool:
    ops = sorted(history, key=lambda o: o.invoke)
    must = sum(1 << i for i, o in enumerate(ops) if o.complete != math.inf)
    seen: set[tuple[int, Any]] = set()
    limit = sys.getrecursionlimit()
    sys.setrecursionlimit(max(limit, 4 * len(ops) + 100))
    try:
        return _search(ops, must, 0, initial, seen)
    finally:
        sys.setrecursionlimit(limit)


def _search(ops: list[Op], must: int, done: int, state: Any, seen: set[tuple[int, Any]]) -> bool:
    if done & must == must:
        return True
    key = (done, _hashable(state))
    if key in seen:
        return False
    seen.add(key)
    # An operation can take effect next if none still to take effect completed before it was invoked.
    first_completion = min(o.complete for i, o in enumerate(ops) if not done >> i & 1)
    for i, op in enumerate(ops):
        if done >> i & 1:
            continue
        if op.invoke > first_completion:
            break  # sorted by invocation: none later can go next either
        ok, after = _apply(state, op)
        if ok and _search(ops, must, done | 1 << i, after, seen):
            return True
    return False


def _hashable(value: Any) -> Any:
    return repr(value) if isinstance(value, (list, dict)) else value
