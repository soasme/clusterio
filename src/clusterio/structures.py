"""Counters, sequences and deques shared by the cluster, as ``collections`` and ``itertools`` have them.

Each change is one step that every node agrees on, so two nodes counting at
once never lose a count, and two nodes drawing from a sequence never get the
same number.
"""

from __future__ import annotations

import builtins
import collections
import heapq
from collections.abc import Iterable, Iterator, Mapping, MutableMapping
from typing import Any

from .coordination import _in_transaction, _state
from .data import Dict, Getter, List, Transaction, _index, _key, _name

Number = int | float


def _number(value: object) -> Number:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"a count is an int or a float, not {type(value).__name__}")
    return value


# Counters.


def _add(name: str, deltas: builtins.dict[str, Number]) -> builtins.dict[str, Number]:
    """Add each delta to its key's count, a missing key counting 0; return the new counts."""
    counts = Dict(_in_transaction, name)
    added = {}
    for key, delta in deltas.items():
        added[key] = counts[key] = counts.get(key, 0) + delta
    return added


class _Count(int):
    """A count read from a ``Counter``: ``c[k] + n``, stored back under ``k``, adds ``n`` in one step.

    So ``c[k] += 1`` on two nodes at once counts two, as it would under a lock.
    """

    _counter: Counter
    _key: str
    _delta: int

    def __new__(cls, value: int, counter: Counter, key: str, delta: int = 0) -> _Count:
        count = super().__new__(cls, value)
        count._counter, count._key, count._delta = counter, key, delta
        return count

    def __add__(self, other: Any) -> Any:
        if isinstance(other, int) and not isinstance(other, bool):
            return _Count(int(self) + other, self._counter, self._key, self._delta + other)
        return int(self) + other

    __radd__ = __add__

    def __sub__(self, other: Any) -> Any:
        if isinstance(other, int) and not isinstance(other, bool):
            return _Count(int(self) - other, self._counter, self._key, self._delta - other)
        return int(self) - other


class Counter(MutableMapping[str, Number]):
    """Counts of ``str`` keys shared by the cluster, as ``collections.Counter``.

    A missing key counts 0. ``c[k] += n`` and ``c[k] -= n`` add to the count
    in one step, whatever other nodes add meanwhile; so do ``update`` and
    ``subtract``, for many keys at once. Setting a count, ``c[k] = 5``, sets
    it. Operators such as ``+`` and ``most_common`` work on a snapshot, a
    ``collections.Counter``.
    """

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = _name(name)
        self._counts = Dict(cluster, f"clusterio.counter:{name}")
        self._add = Transaction(_add, cluster)

    def __getitem__(self, key: str) -> Number:
        value = self._counts.get(_key(key), 0)
        return _Count(value, self, key) if isinstance(value, int) else value

    def __setitem__(self, key: str, value: Number) -> None:
        if isinstance(value, _Count) and value._counter.name == self.name and value._key == key:
            if value._delta:
                self.add(key, value._delta)
            return
        self._counts[_key(key)] = _number(value)

    def __delitem__(self, key: str) -> None:
        self._counts.pop(_key(key), None)  # as collections.Counter: deleting a missing key is no error

    def __iter__(self) -> Iterator[str]:
        return iter(self._counts)

    def __len__(self) -> int:
        return len(self._counts)

    def __contains__(self, key: object) -> bool:
        return key in self._counts

    def add(self, key: str, n: Number = 1) -> Number:
        """Add ``n`` to the count of ``key`` in one step; return the new count."""
        return self._add(self._counts.name, {_key(key): _number(n)})[key]  # type: ignore[no-any-return]

    def update(self, iterable: Any = None, /, **kwds: Number) -> None:
        """Add counts, from keys to count once each or from a mapping of counts, all in one step."""
        self._change(iterable, kwds, 1)

    def subtract(self, iterable: Iterable[str] | Mapping[str, Number] | None = None, /, **kwds: Number) -> None:
        """Take counts away, as ``update`` adds them; counts may go to zero or below."""
        self._change(iterable, kwds, -1)

    def _change(self, iterable: Any, kwds: Mapping[str, Number], sign: int) -> None:
        deltas: builtins.dict[str, Number] = {}
        if isinstance(iterable, Mapping):
            for key, n in iterable.items():
                deltas[_key(key)] = deltas.get(key, 0) + sign * _number(n)
        elif iterable is not None:
            for key in iterable:
                deltas[_key(key)] = deltas.get(key, 0) + sign
        for key, n in kwds.items():
            deltas[key] = deltas.get(key, 0) + sign * _number(n)
        if deltas:
            self._add(self._counts.name, deltas)

    def clear(self) -> None:
        self._counts.clear()

    # Reads of many counts read once, so they see one state.

    def copy(self) -> collections.Counter[str]:
        """A ``collections.Counter`` of the counts, as of one read."""
        return collections.Counter(self._counts.copy())

    def most_common(self, n: int | None = None) -> builtins.list[tuple[str, Number]]:
        counts = self._counts.copy()
        if n is None:
            return sorted(counts.items(), key=lambda kv: kv[1], reverse=True)
        return heapq.nlargest(n, counts.items(), key=lambda kv: kv[1])

    def elements(self) -> Iterator[str]:
        return self.copy().elements()

    def total(self) -> Number:
        return sum(self._counts.values())

    def __add__(self, other: Any) -> collections.Counter[str]:
        return self.copy() + _counter(other)

    def __sub__(self, other: Any) -> collections.Counter[str]:
        return self.copy() - _counter(other)

    def __or__(self, other: Any) -> collections.Counter[str]:  # type: ignore[override]
        return self.copy() | _counter(other)

    def __and__(self, other: Any) -> collections.Counter[str]:
        return self.copy() & _counter(other)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, (Counter, collections.Counter, builtins.dict)):
            return self.copy() == _counter(other)
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"clusterio.counter({self.name!r})"


def _counter(other: Any) -> collections.Counter[str]:
    return other.copy() if isinstance(other, Counter) else collections.Counter(other)


# Sequences.


def _next(name: str, start: Number, step: Number) -> Number:
    """The next number of the sequence ``name``, which moves on by ``step``."""
    sequences = _state("clusterio.counts")
    sequence = sequences.get(name) or {"start": start, "step": step, "next": start}
    if [sequence["start"], sequence["step"]] != [start, step]:
        raise ValueError(f"{name!r} is a count from {sequence['start']} by {sequence['step']}, not {start} by {step}")
    number = sequence["next"]
    sequence["next"] = number + step
    sequences[name] = sequence
    return number  # type: ignore[no-any-return]


class Count(Iterator[Number]):
    """Numbers from ``start`` by ``step``, shared by the cluster, as ``itertools.count``.

    Each ``next`` takes the next number in one step: no two calls, on any
    nodes, get the same one, so it makes unique ids. A number taken by a call
    whose caller then failed is skipped, never given again. Every user of a
    name must give the same ``start`` and ``step``.
    """

    def __init__(self, cluster: Getter, name: str, start: Number = 0, step: Number = 1):
        self.name = _name(name)
        self.start = _number(start)
        self.step = _number(step)
        self._next = Transaction(_next, cluster)

    def __next__(self) -> Number:
        return self._next(self.name, self.start, self.step)  # type: ignore[no-any-return]

    def __iter__(self) -> Count:
        return self

    def __repr__(self) -> str:
        return f"clusterio.count({self.name!r}, {self.start}, {self.step})"


# Deques.


def _deque(name: str, maxlen: int | None) -> List:
    sizes = _state("clusterio.deques")
    if name in sizes and sizes[name] != maxlen:
        raise ValueError(f"{name!r} is a deque of maxlen {sizes[name]}, not {maxlen}")
    sizes[name] = maxlen
    return List(_in_transaction, f"clusterio.deque:{name}")


def _push(name: str, maxlen: int | None, items: builtins.list[Any], left: bool) -> None:
    """Add ``items`` at one end; past ``maxlen``, as many fall off the other."""
    d = _deque(name, maxlen)
    if left:
        for item in items:
            d.insert(0, item)
    else:
        d.extend(items)
    while maxlen is not None and len(d) > maxlen:
        d.pop(-1 if left else 0)


def _insert(name: str, maxlen: int | None, index: int, item: Any) -> None:
    d = _deque(name, maxlen)
    if maxlen is not None and len(d) >= maxlen:
        raise IndexError("deque already at its maximum size")
    d.insert(index, item)


def _rotate(name: str, n: int) -> None:
    d = List(_in_transaction, f"clusterio.deque:{name}")
    values = d.copy()
    if values:
        n %= len(values)
        d.clear()
        d.extend(values[-n:] + values[:-n])


class Deque(List):
    """A deque of JSON values shared by the cluster, as ``collections.deque``.

    ``append``, ``appendleft``, ``pop``, ``popleft``, ``extend``,
    ``extendleft`` and ``rotate`` are each one step. With ``maxlen``, adding
    past it drops as many items from the other end in the same step: the
    last ``maxlen`` events, kept on every node. Every user of a name must
    give the same ``maxlen``.
    """

    def __init__(self, cluster: Getter, name: str, maxlen: int | None = None):
        if maxlen is not None and (isinstance(maxlen, bool) or not isinstance(maxlen, int) or maxlen < 0):
            raise ValueError("maxlen must be a non-negative int or None")
        super().__init__(cluster, f"clusterio.deque:{_name(name)}")
        self.deque_name = name
        self.maxlen = maxlen
        self._push = Transaction(_push, cluster)
        self._insert = Transaction(_insert, cluster)
        self._rotate = Transaction(_rotate, cluster)

    def append(self, value: Any) -> None:
        self._push(self.deque_name, self.maxlen, [value], False)

    def appendleft(self, value: Any) -> None:
        self._push(self.deque_name, self.maxlen, [value], True)

    def extend(self, values: Iterable[Any]) -> None:
        self._push(self.deque_name, self.maxlen, builtins.list(values), False)

    def extendleft(self, values: Iterable[Any]) -> None:
        """Add each value at the left in turn, so they end up in reverse order, as ``deque.extendleft``."""
        self._push(self.deque_name, self.maxlen, builtins.list(values), True)

    def insert(self, index: int, value: Any) -> None:
        self._insert(self.deque_name, self.maxlen, _index(index), value)

    def pop(self, index: int = -1) -> Any:
        try:
            return super().pop(index)
        except IndexError:
            raise IndexError("pop from an empty deque") from None

    def popleft(self) -> Any:
        return self.pop(0)

    def rotate(self, n: int = 1) -> None:
        """Move the last ``n`` items to the front, in one step; to the back if ``n`` is negative."""
        self._rotate(self.deque_name, _index(n))

    def __repr__(self) -> str:
        maxlen = "" if self.maxlen is None else f", maxlen={self.maxlen}"
        return f"clusterio.deque({self.deque_name!r}{maxlen})"
