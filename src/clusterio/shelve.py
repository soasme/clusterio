"""Shelves shared by the cluster, as the ``shelve`` module has them on one disk.

    from clusterio import shelve

    with shelve.open("settings") as db:
        db["theme"] = {"dark": True}

A shelf is a ``str``-keyed mapping that every node sees, kept in the data
under ``clusterio.shelf:NAME``. Values are JSON values, not pickles: a node
must never run code another node stored. ``protocol`` is taken and ignored.
"""

from __future__ import annotations

import builtins
from collections.abc import Iterator, MutableMapping
from typing import TYPE_CHECKING, Any

from .data import Dict, Getter

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = ["Shelf", "error", "open"]


class error(Exception):  # noqa: N801  # dbm.error's name
    """A shelf opened with ``r`` or ``w`` that does not exist."""


class Shelf(MutableMapping[str, Any]):
    """A shelf: a dict of the cluster with ``sync``, ``close`` and ``writeback``, as ``shelve.Shelf``.

    With ``writeback``, values read are kept here, so changing one in place,
    ``db["list"].append(1)``, is written on ``sync`` or ``close``; without it,
    assign the changed value back, as with ``shelve``.
    """

    def __init__(self, cluster: Getter, name: str, flag: str = "c", writeback: bool = False):
        if flag not in ("r", "w", "c", "n"):
            raise ValueError("flag must be one of 'r', 'w', 'c', or 'n'")
        self.name = name
        self.writeback = writeback
        self._readonly = flag == "r"
        self._data = Dict(cluster, f"clusterio.shelf:{name}")
        self._shelves = Dict(cluster, "clusterio.shelves")
        if flag in ("r", "w") and name not in self._shelves:
            raise error(f"need 'c' or 'n' flag to open new shelf {name!r}")
        if flag in ("c", "n"):
            self._shelves.setdefault(name, True)
        if flag == "n":
            self._data.clear()
        self._cache: builtins.dict[str, Any] = {}
        self._closed = False

    def _open(self) -> Dict:
        if self._closed:
            raise ValueError("invalid operation on closed shelf")
        return self._data

    def _writable(self) -> Dict:
        if self._readonly:
            raise error("the shelf was opened read-only")
        return self._open()

    def __getitem__(self, key: str) -> Any:
        data = self._open()
        if key in self._cache:
            return self._cache[key]
        value = data[key]
        if self.writeback:
            self._cache[key] = value
        return value

    def __setitem__(self, key: str, value: Any) -> None:
        data = self._writable()
        if self.writeback:
            self._cache[key] = value
        data[key] = value

    def __delitem__(self, key: str) -> None:
        data = self._writable()
        self._cache.pop(key, None)
        del data[key]

    def __contains__(self, key: object) -> bool:
        return key in self._cache or key in self._open()

    def __iter__(self) -> Iterator[str]:
        return iter(self._open())

    def __len__(self) -> int:
        return len(self._open())

    def sync(self) -> None:
        """Write back the values read with ``writeback``, in one step."""
        if self.writeback and self._cache and not self._readonly:
            self._open().update(self._cache)
        self._cache.clear()

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.sync()
        finally:
            self._closed = True

    def __enter__(self) -> Shelf:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"clusterio.shelve.open({self.name!r})"


def open(  # noqa: A001  # shelve.open's name
    filename: str,
    flag: str = "c",
    protocol: int | None = None,
    writeback: bool = False,
    *,
    cluster: Cluster | None = None,
) -> Shelf:
    """Open the shelf ``filename``, as ``shelve.open``: ``c`` creates it, ``n`` empties it, ``r`` only reads."""
    if cluster is not None:
        return Shelf(cluster._self, filename, flag, writeback)
    from .cluster import default

    return Shelf(default, filename, flag, writeback)
