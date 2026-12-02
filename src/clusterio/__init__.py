"""Build distributed applications with the Python you know.

    import clusterio

    users = clusterio.dict("users")
    users["ada"] = {"lang": "python"}

The module functions use a cluster made from ``CLUSTERIO_NODE``,
``CLUSTERIO_PEERS`` and ``CLUSTERIO_DATA`` on first use. A ``Cluster`` has
the same methods, for choosing the configuration in code.
"""

from __future__ import annotations

import builtins
from collections.abc import Callable
from typing import ParamSpec, TypeVar

from .cluster import Cluster, Unavailable, default, now
from .data import Dict, File, List, Lock, Transaction, open_file

__all__ = [
    "Cluster",
    "Dict",
    "List",
    "Lock",
    "Transaction",
    "Unavailable",
    "dict",
    "list",
    "listdir",
    "lock",
    "now",
    "open",
    "remove",
    "transaction",
    "wait_for",
]

P = ParamSpec("P")
R = TypeVar("R")


def dict(name: str) -> Dict:
    """The dict called ``name``, shared by the cluster."""
    return Dict(default, name)


def list(name: str) -> List:
    """The list called ``name``, shared by the cluster."""
    return List(default, name)


def open(path: str, mode: str = "r", encoding: str | None = None) -> File:
    """Open the file at ``path``, shared by the cluster. Modes: r, w, a, each with or without b."""
    return open_file(default, path, mode, encoding)


def listdir(path: str = "") -> builtins.list[str]:
    """The names in the directory ``path``, as ``os.listdir``."""
    return default().listdir(path)


def remove(path: str) -> None:
    """Remove the file at ``path``, as ``os.remove``."""
    default().remove(path)


def transaction(fn: Callable[P, R]) -> Transaction[P, R]:
    """Make ``fn`` run atomically on every node, in log order. See ``Transaction``."""
    return Transaction(fn, default)


def lock(name: str, ttl: float = 10.0) -> Lock:
    """The lock called ``name``, held for ``ttl`` seconds unless renewed. See ``Lock``."""
    return Lock(default, name, ttl)


def wait_for(predicate: Callable[[], object], timeout: float | None = None) -> bool:
    """Block until ``predicate()`` is true of this node's copy of the data; False if ``timeout`` passes first."""
    return default().wait_for(predicate, timeout)
