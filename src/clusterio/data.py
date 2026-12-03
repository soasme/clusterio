"""The types user code holds: Dict, List, files and transactions.

Each holds a function that gives its Cluster, called only when needed: in a
transaction, a read or a write goes to the entry being applied instead, so
the cluster a value was made for does not matter there.
"""

from __future__ import annotations

import base64
import builtins
import functools
import inspect
import io
import sys
import types
from collections.abc import (
    Callable,
    ItemsView,
    Iterable,
    Iterator,
    KeysView,
    MutableMapping,
    MutableSequence,
    ValuesView,
)
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar, overload

from . import store

if TYPE_CHECKING:
    from .cluster import Cluster

Getter = Callable[[], "Cluster"]
File = io.BytesIO | io.TextIOWrapper

P = ParamSpec("P")
R = TypeVar("R")

_MISSING = object()


def _read(cluster: Getter, query: Callable[..., Any], *args: Any) -> Any:
    current = store.applying()
    if current is not None:
        return query(current[0], *args)
    return cluster().read(query, *args)


def _write(cluster: Getter, op: str, *args: Any) -> Any:
    current = store.applying()
    if current is not None:
        return store.OPS[op](current[0], *args)
    return cluster().write(op, *args)


def _key(key: object) -> str:
    if not isinstance(key, str):
        raise TypeError(f"clusterio.dict keys are str, not {type(key).__name__}")
    return key


def _name(name: object) -> str:
    """``name`` if it can name a dict, list or coordination type: a ``str``, so ``5`` and ``"5"`` are not one."""
    if not isinstance(name, str):
        raise TypeError(f"a clusterio name is a str, not {type(name).__name__}")
    return name


def _index(index: object) -> int:
    if not isinstance(index, int):
        raise TypeError(f"clusterio.list indices must be integers, not {type(index).__name__}")
    return index


class Dict(MutableMapping[str, Any]):
    """A dict shared by the cluster: ``str`` keys, JSON values."""

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = _name(name)

    def __getitem__(self, key: str) -> Any:
        return _read(self._cluster, store.dict_get, self.name, _key(key))

    def __setitem__(self, key: str, value: Any) -> None:
        _write(self._cluster, "dict_set", self.name, _key(key), value)

    def __delitem__(self, key: str) -> None:
        _write(self._cluster, "dict_delete", self.name, _key(key))

    def __iter__(self) -> Iterator[str]:
        return iter(_read(self._cluster, store.dict_keys, self.name))

    def __len__(self) -> int:
        return _read(self._cluster, store.dict_len, self.name)  # type: ignore[no-any-return]

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and _read(self._cluster, store.dict_contains, self.name, key)

    def pop(self, key: str, default: Any = _MISSING) -> Any:
        return _write(self._cluster, "dict_pop", self.name, _key(key), [] if default is _MISSING else [default])

    def setdefault(self, key: str, default: Any = None) -> Any:
        return _write(self._cluster, "dict_setdefault", self.name, _key(key), default)

    def update(self, other: Any = (), /, **kwargs: Any) -> None:
        items = builtins.dict(other, **kwargs)
        for key in items:
            _key(key)
        _write(self._cluster, "dict_update", self.name, items)

    def clear(self) -> None:
        _write(self._cluster, "dict_clear", self.name)

    def popitem(self) -> tuple[str, Any]:
        """Remove and return the last key inserted and its value, atomically."""
        key, value = _write(self._cluster, "dict_popitem", self.name)
        return key, value

    # Reads of many keys read once, so they see one state, not a write in the middle.

    def items(self) -> ItemsView[str, Any]:  # type: ignore[override]
        """A snapshot: the items as of one read, as a builtin dict's view."""
        return self.copy().items()

    def keys(self) -> KeysView[str]:  # type: ignore[override]
        return self.copy().keys()

    def values(self) -> ValuesView[Any]:  # type: ignore[override]
        return self.copy().values()

    def copy(self) -> builtins.dict[str, Any]:
        """A builtin dict of the items, as of one read."""
        return builtins.dict(_read(self._cluster, store.dict_items, self.name))

    def __eq__(self, other: object) -> bool:
        if isinstance(other, (Dict, builtins.dict)):
            return self.copy() == (other.copy() if isinstance(other, Dict) else other)
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __or__(self, other: Any) -> builtins.dict[str, Any]:
        return self.copy() | builtins.dict(other)

    def __ror__(self, other: Any) -> builtins.dict[str, Any]:
        return builtins.dict(other) | self.copy()

    def __ior__(self, other: Any) -> Dict:
        self.update(other)
        return self

    def __repr__(self) -> str:
        return f"clusterio.dict({self.name!r})"


class List(MutableSequence[Any]):
    """A list shared by the cluster, of JSON values."""

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = _name(name)

    @overload
    def __getitem__(self, index: int) -> Any: ...
    @overload
    def __getitem__(self, index: slice) -> builtins.list[Any]: ...
    def __getitem__(self, index: int | slice) -> Any:
        if isinstance(index, slice):
            return _read(self._cluster, store.list_values, self.name)[index]
        return _read(self._cluster, store.list_get, self.name, _index(index))

    def __setitem__(self, index: Any, value: Any) -> None:
        _write(self._cluster, "list_set", self.name, _index(index), value)

    def __delitem__(self, index: Any) -> None:
        self.pop(_index(index))

    def __len__(self) -> int:
        return _read(self._cluster, store.list_len, self.name)  # type: ignore[no-any-return]

    def __iter__(self) -> Iterator[Any]:
        return iter(_read(self._cluster, store.list_values, self.name))

    def insert(self, index: int, value: Any) -> None:
        _write(self._cluster, "list_insert", self.name, _index(index), value)

    def append(self, value: Any) -> None:
        self.extend([value])

    def extend(self, values: Iterable[Any]) -> None:
        _write(self._cluster, "list_extend", self.name, builtins.list(values))

    def pop(self, index: int = -1) -> Any:
        return _write(self._cluster, "list_pop", self.name, _index(index))

    def clear(self) -> None:
        _write(self._cluster, "list_clear", self.name)

    def remove(self, value: Any) -> None:
        """Remove the first item equal to ``value``, atomically; ``ValueError`` if there is none."""
        _write(self._cluster, "list_remove", self.name, value)

    def reverse(self) -> None:
        _write(self._cluster, "list_reverse", self.name)

    def sort(self, *, key: None = None, reverse: bool = False) -> None:
        """Sort the list in place, atomically. With a ``key``, sort a copy, or in a transaction."""
        if key is not None:
            raise TypeError("clusterio.list.sort takes no key: a key function cannot run on every node")
        _write(self._cluster, "list_sort", self.name, bool(reverse))

    # Reads of many items read once, so they see one state, not a write in the middle.

    def copy(self) -> builtins.list[Any]:
        """A builtin list of the items, as of one read."""
        return builtins.list(_read(self._cluster, store.list_values, self.name))

    def index(self, value: Any, start: int = 0, stop: int = sys.maxsize) -> int:
        return self.copy().index(value, start, stop)

    def count(self, value: Any) -> int:
        return self.copy().count(value)

    def __reversed__(self) -> Iterator[Any]:
        return reversed(self.copy())

    def __add__(self, other: builtins.list[Any]) -> builtins.list[Any]:
        return self.copy() + other

    def __radd__(self, other: builtins.list[Any]) -> builtins.list[Any]:
        return other + self.copy()

    def __eq__(self, other: object) -> bool:
        if isinstance(other, (List, builtins.list)):
            return builtins.list(self) == builtins.list(other)
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"clusterio.list({self.name!r})"


class _Writer(io.BytesIO):
    """Collects what is written, and writes it to the cluster in one entry on close."""

    def __init__(self, cluster: Getter, path: str, append: bool):
        super().__init__()
        self._cluster = cluster
        self._path = path
        self._append = append

    def close(self) -> None:
        if self.closed:
            return
        try:
            data = base64.b64encode(self.getvalue()).decode()
            _write(self._cluster, "file_write", self._path, data, self._append)
        finally:
            super().close()  # closed even if the write raised, as a file is: never written twice, nor by the collector


def open_file(cluster: Getter, path: str, mode: str = "r", encoding: str | None = None) -> File:
    """Open a file shared by the cluster. Modes: r, w, a, each with or without b."""
    kind = mode.replace("b", "").replace("t", "")
    if kind not in ("r", "w", "a") or ("b" in mode and "t" in mode) or len(set(mode)) != len(mode):
        raise ValueError(f"invalid mode: {mode!r}; clusterio.open takes r, w or a, with or without b")
    if "b" in mode and encoding is not None:
        raise ValueError("binary mode doesn't take an encoding argument")
    path = store.file_path(path)  # refused now, not when the file is closed
    raw: io.BytesIO = (
        io.BytesIO(_read(cluster, store.file_read, path)) if kind == "r" else _Writer(cluster, path, kind == "a")
    )
    if "b" in mode:
        return raw
    # Text is stored as written and read with universal newlines, as open() does on POSIX.
    return io.TextIOWrapper(raw, encoding=encoding or "utf-8", newline=None if kind == "r" else "")


class Transaction(Generic[P, R]):
    """A function that runs as one entry of the log, on every node, in log order.

    Its arguments and result are JSON values. In it, ``clusterio.dict``,
    ``clusterio.list`` and files read and write the state as of its entry,
    and ``clusterio.now()`` is the entry's time. It must depend on nothing
    else, so that every node computes the same thing; and every node must
    have its code. An exception it raises undoes its writes and is raised to
    its caller.
    """

    def __init__(self, fn: Callable[P, R], cluster: Getter):
        if not isinstance(fn, types.FunctionType) or "<" in fn.__qualname__:
            raise TypeError("a transaction is a function defined at a module's top level, so every node can find it")
        if inspect.isgeneratorfunction(fn) or inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn):
            raise TypeError("a transaction is a plain function: a generator or coroutine would not run in its entry")
        self.fn = fn
        self.cluster = cluster
        self.name = f"{fn.__module__}:{fn.__qualname__}"
        store.TRANSACTIONS.setdefault(self.name, fn)
        functools.update_wrapper(self, fn)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        if store.applying() is not None:
            return self.fn(*args, **kwargs)
        return _write(self.cluster, "call", self.name, builtins.list(args), kwargs)  # type: ignore[no-any-return]
