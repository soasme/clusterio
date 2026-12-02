"""The types user code holds: Dict, List, files, transactions and locks.

Each holds a function that gives its Cluster, called only when needed: in a
transaction, a read or a write goes to the entry being applied instead, so
the cluster a value was made for does not matter there.
"""

from __future__ import annotations

import base64
import builtins
import functools
import io
import secrets
import threading
import time
import types
from collections.abc import Callable, Iterable, Iterator, MutableMapping, MutableSequence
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


def _index(index: object) -> int:
    if not isinstance(index, int):
        raise TypeError(f"clusterio.list indices must be integers, not {type(index).__name__}")
    return index


class Dict(MutableMapping[str, Any]):
    """A dict shared by the cluster: ``str`` keys, JSON values."""

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = name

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

    def __repr__(self) -> str:
        return f"clusterio.dict({self.name!r})"


class List(MutableSequence[Any]):
    """A list shared by the cluster, of JSON values."""

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = name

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
        if not self.closed:
            data = base64.b64encode(self.getvalue()).decode()
            _write(self._cluster, "file_write", self._path, data, self._append)
        super().close()


def open_file(cluster: Getter, path: str, mode: str = "r", encoding: str | None = None) -> File:
    """Open a file shared by the cluster. Modes: r, w, a, each with or without b."""
    kind = mode.replace("b", "").replace("t", "")
    if kind not in ("r", "w", "a") or ("b" in mode and "t" in mode) or len(set(mode)) != len(mode):
        raise ValueError(f"invalid mode: {mode!r}; clusterio.open takes r, w or a, with or without b")
    if "b" in mode and encoding is not None:
        raise ValueError("binary mode doesn't take an encoding argument")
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
        self.fn = fn
        self.cluster = cluster
        self.name = f"{fn.__module__}:{fn.__qualname__}"
        store.TRANSACTIONS.setdefault(self.name, fn)
        functools.update_wrapper(self, fn)

    def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        if store.applying() is not None:
            return self.fn(*args, **kwargs)
        return _write(self.cluster, "call", self.name, builtins.list(args), kwargs)  # type: ignore[no-any-return]


def _acquire(name: str, owner: str, ttl: float) -> bool:
    from . import cluster

    locks = Dict(cluster.default, "clusterio.locks")
    held = locks.get(name)
    if held is None or held["owner"] == owner or held["expires"] <= cluster.now():
        locks[name] = {"owner": owner, "expires": cluster.now() + ttl}
        return True
    return False


def _release(name: str, owner: str) -> bool:
    from . import cluster

    locks = Dict(cluster.default, "clusterio.locks")
    held = locks.get(name)
    if held is not None and held["owner"] == owner:
        del locks[name]
        return True
    return False


class Lock:
    """A lock held by one holder in the cluster at a time, for ``ttl`` seconds unless renewed.

    Used as ``threading.Lock``. While held, a thread renews it every ``ttl / 3``
    seconds; if the holder cannot reach a majority, the lock lapses after
    ``ttl`` and another may take it, so ``ttl`` must be longer than any clock
    difference between nodes.
    """

    def __init__(self, cluster: Getter, name: str, ttl: float = 10.0):
        self.name = name
        self.ttl = ttl
        self._cluster = cluster
        self._acquire = Transaction(_acquire, cluster)
        self._release = Transaction(_release, cluster)
        self._owner = secrets.token_hex(8)
        self._stop = threading.Event()
        self._renewer: threading.Thread | None = None

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        deadline = None if timeout < 0 else time.monotonic() + timeout
        while not self._acquire(self.name, self._owner, self.ttl):
            if not blocking or (deadline is not None and time.monotonic() >= deadline):
                return False
            # Wait for a release, or for the holder's lease to lapse.
            held = Dict(self._cluster, "clusterio.locks").get(self.name)
            lapse = held["expires"] - time.time() if held else 0.0
            left = None if deadline is None else deadline - time.monotonic()
            wait = max(0.0, lapse if left is None else min(lapse, left))
            self._cluster().wait_for(lambda: not self.locked(), timeout=wait)
        self._stop.clear()
        self._renewer = threading.Thread(target=self._renew, name=f"clusterio-lock-{self.name}", daemon=True)
        self._renewer.start()
        return True

    def release(self) -> None:
        self._stop.set()
        if self._renewer:
            self._renewer.join()
            self._renewer = None
        if not self._release(self.name, self._owner):
            raise RuntimeError(f"release of a lock not held: {self.name!r}")

    def locked(self) -> bool:
        held = Dict(self._cluster, "clusterio.locks").get(self.name)
        return held is not None and held["expires"] > time.time()

    def _renew(self) -> None:
        while not self._stop.wait(self.ttl / 3):
            try:
                if not self._acquire(self.name, self._owner, self.ttl):
                    return
            except TimeoutError:
                pass

    def __enter__(self) -> Lock:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()

    def __repr__(self) -> str:
        return f"clusterio.lock({self.name!r}, ttl={self.ttl})"
