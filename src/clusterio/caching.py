"""Results kept for the cluster, as ``functools.cache`` and ``functools.lru_cache`` keep them for a process.

A result one node computed is there for every node: the cache lives in the
data, under ``clusterio.cache:MODULE:FUNCTION``. Arguments and results are
JSON values. Two nodes that miss at once may both compute; the first result
stored is kept, and both return it.
"""

from __future__ import annotations

import functools
import json
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, NamedTuple, cast

from .coordination import _in_transaction, _state
from .data import Dict, Getter, Transaction

if TYPE_CHECKING:
    from .cluster import Cluster


class CacheInfo(NamedTuple):
    hits: int
    misses: int
    maxsize: int | None
    currsize: int


def _plain(value: Any) -> Any:
    """``value`` as a key compares it: 1, 1.0 and True alike, a tuple as a list, as an untyped lru_cache does."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    return value


def _key(args: tuple[Any, ...], kwargs: dict[str, Any], typed: bool) -> str:
    try:
        if typed:
            return json.dumps([args, sorted(kwargs.items()), [type(a).__name__ for a in args]], sort_keys=True)
        return json.dumps([_plain(args), _plain(sorted(kwargs.items()))], sort_keys=True)
    except (TypeError, ValueError):
        raise TypeError("a cached function's arguments are JSON values") from None


def _store(name: str, key: str, value: Any, maxsize: int | None) -> Any:
    """Keep ``value`` under ``key``, unless a node kept one first; past ``maxsize``, drop the least recently used."""
    entries = Dict(_in_transaction, name)
    if key in entries:
        entry = entries[key]
    else:
        entry = {"value": value}
        if maxsize is not None:
            uses = _state("clusterio.caches")
            entry["used"] = uses[name] = uses.get(name, 0) + 1
            while len(entries) >= maxsize > 0:
                oldest = min(entries.items(), key=lambda kv: kv[1]["used"])[0]
                del entries[oldest]
        if maxsize != 0:
            entries[key] = entry
    return entry["value"]


def _touch(name: str, key: str) -> None:
    """Count ``key`` as used now: the last an lru_cache drops."""
    entries = Dict(_in_transaction, name)
    if key in entries:
        uses = _state("clusterio.caches")
        uses[name] = uses.get(name, 0) + 1
        entries[key] = {**entries[key], "used": uses[name]}


class _Cached:
    def __init__(self, fn: Callable[..., Any], cluster: Getter, maxsize: int | None, typed: bool):
        self.__wrapped__ = fn
        self._cluster = cluster
        self.maxsize = maxsize
        self.typed = typed
        self._qualname: str = getattr(fn, "__qualname__", "")
        if not self._qualname or "<" in self._qualname:
            raise TypeError("a cached function is defined at a module's top level: every node names its cache alike")
        self.name = f"clusterio.cache:{fn.__module__}:{self._qualname}"
        self._entries = Dict(cluster, self.name)
        self._store = Transaction(_store, cluster)
        self._touch = Transaction(_touch, cluster)
        self._hits = self._misses = 0
        self._guard = threading.Lock()
        functools.update_wrapper(self, fn)

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        key = _key(args, kwargs, self.typed)
        entry = self._entries.get(key)
        if entry is not None:
            with self._guard:
                self._hits += 1
            if self.maxsize is not None:
                self._touch(self.name, key)
            return entry["value"]
        with self._guard:
            self._misses += 1
        result = self.__wrapped__(*args, **kwargs)
        try:
            json.dumps(result)
        except (TypeError, ValueError):
            raise TypeError(f"{self._qualname} returned a value that is not JSON: it cannot be cached") from None
        return self._store(self.name, key, result, self.maxsize)

    def cache_info(self) -> CacheInfo:
        """Hits and misses of this process; the size, of the cluster's cache."""
        with self._guard:
            return CacheInfo(self._hits, self._misses, self.maxsize, len(self._entries))

    def cache_clear(self) -> None:
        """Empty the cache, for every node."""
        self._entries.clear()
        with self._guard:
            self._hits = self._misses = 0

    def cache_parameters(self) -> dict[str, Any]:
        return {"maxsize": self.maxsize, "typed": self.typed}

    def __repr__(self) -> str:
        return f"<clusterio cached {self._qualname}>"


def _getter(cluster: Cluster | None) -> Getter:
    if cluster is not None:
        return cluster._self
    from .cluster import default

    return default


def lru_cache(
    maxsize: int | None | Callable[..., Any] = 128, typed: bool = False, *, cluster: Cluster | None = None
) -> Any:
    """Keep the results of a function for the cluster, at most ``maxsize``, as ``functools.lru_cache``.

    With ``maxsize`` set, each hit is a write that marks the entry used, so
    the least recently used, on any node, is the one dropped. With ``None``,
    the cache grows without bound and a hit only reads.
    """
    if callable(maxsize):  # @lru_cache without arguments
        return _Cached(maxsize, _getter(cluster), 128, typed)
    if maxsize is not None and (isinstance(maxsize, bool) or not isinstance(maxsize, int)):
        raise TypeError("maxsize should be an integer or None")
    size = None if maxsize is None else max(0, maxsize)

    def decorate(fn: Callable[..., Any]) -> Any:
        return _Cached(fn, _getter(cluster), size, typed)

    return decorate


def cache(fn: Callable[..., Any] | None = None, *, cluster: Cluster | None = None) -> Any:
    """Keep every result of a function for the cluster, as ``functools.cache``: a hit only reads."""
    if fn is None:
        return lambda f: _Cached(f, _getter(cluster), None, False)
    return cast(Any, _Cached(fn, _getter(cluster), None, False))
