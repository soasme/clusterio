"""Build distributed applications with the Python you know.

    import clusterio

    users = clusterio.dict("users")
    users["ada"] = {"lang": "python"}

The module functions use a cluster made from ``CLUSTERIO_NODE``,
``CLUSTERIO_PEERS``, ``CLUSTERIO_DATA`` and ``CLUSTERIO_JOIN`` on first use. A ``Cluster`` has
the same methods, for choosing the configuration in code.
"""

from __future__ import annotations

import builtins
from collections.abc import Callable
from typing import Any, ParamSpec, TypeVar

from . import _temporal_typing

_temporal_typing.load_specs()
from . import schedule, shelve, sqlite3  # noqa: E402
from .caching import cache, lru_cache  # noqa: E402
from .cluster import Cluster, Unavailable, default, now  # noqa: E402
from .coordination import (  # noqa: E402
    Barrier,
    BoundedSemaphore,
    BrokenBarrierError,
    Condition,
    Event,
    LifoQueue,
    Lock,
    PriorityQueue,
    Queue,
    RLock,
    Semaphore,
    Set,
)
from .data import Dict, File, List, Transaction, open_file  # noqa: E402
from .futures import Executor, executor  # noqa: E402
from .structures import Count, Counter, Deque  # noqa: E402

__all__ = [
    "Barrier",
    "BoundedSemaphore",
    "BrokenBarrierError",
    "Cluster",
    "Condition",
    "Count",
    "Counter",
    "Deque",
    "Dict",
    "Event",
    "Executor",
    "LifoQueue",
    "List",
    "Lock",
    "PriorityQueue",
    "Queue",
    "RLock",
    "Semaphore",
    "Set",
    "Transaction",
    "Unavailable",
    "add_follower",
    "add_member",
    "barrier",
    "bounded_semaphore",
    "cache",
    "condition",
    "count",
    "counter",
    "deque",
    "dict",
    "event",
    "executor",
    "list",
    "lifo_queue",
    "listdir",
    "lock",
    "lru_cache",
    "now",
    "open",
    "priority_queue",
    "queue",
    "remove",
    "remove_follower",
    "remove_member",
    "rlock",
    "schedule",
    "semaphore",
    "set",
    "shelve",
    "sqlite3",
    "status",
    "sync",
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


def semaphore(name: str, value: int = 1, ttl: float = 10.0) -> Semaphore:
    """The semaphore called ``name``, of ``value`` permits, each a lease of ``ttl`` seconds. See ``Semaphore``."""
    return Semaphore(default, name, value, ttl)


def rlock(name: str, ttl: float = 10.0) -> RLock:
    """The lock ``name`` as ``threading.RLock``: the thread that holds it may take it again."""
    return RLock(default, name, ttl)


def condition(name: str, lock: Lock | RLock | None = None, ttl: float = 10.0) -> Condition:
    """The condition ``name``, as ``threading.Condition``: ``wait`` on one node, ``notify`` from another."""
    return Condition(default, name, lock, ttl)


def bounded_semaphore(name: str, value: int = 1, ttl: float = 10.0) -> BoundedSemaphore:
    """The semaphore ``name``, as ``threading.BoundedSemaphore``: ``clusterio.semaphore`` is one already."""
    return BoundedSemaphore(default, name, value, ttl)


def event(name: str) -> Event:
    """The event called ``name``, as ``threading.Event``."""
    return Event(default, name)


def barrier(name: str, parties: int, timeout: float | None = None) -> Barrier:
    """The barrier called ``name``, for ``parties`` parties, as ``threading.Barrier``."""
    return Barrier(default, name, parties, timeout)


def queue(name: str, maxsize: int = 0) -> Queue:
    """The queue called ``name``, as ``queue.Queue``: each item goes to one ``get``."""
    return Queue(default, name, maxsize)


def lifo_queue(name: str, maxsize: int = 0) -> LifoQueue:
    """The LIFO queue ``name``, as ``queue.LifoQueue``: each item to one ``get``, the last put first."""
    return LifoQueue(default, name, maxsize)


def priority_queue(name: str, maxsize: int = 0) -> PriorityQueue:
    """The priority queue ``name``, as ``queue.PriorityQueue``: each item to one ``get``, the lowest first."""
    return PriorityQueue(default, name, maxsize)


def set(name: str) -> Set:
    """The set called ``name``, shared by the cluster."""
    return Set(default, name)


def counter(name: str) -> Counter:
    """The counter ``name``, as ``collections.Counter``: ``c[k] += 1`` on any node never loses a count."""
    return Counter(default, name)


def count(name: str, start: int | float = 0, step: int | float = 1) -> Count:
    """The sequence ``name``, as ``itertools.count``: each ``next`` on any node takes a number none other gets."""
    return Count(default, name, start, step)


def deque(name: str, maxlen: int | None = None) -> Deque:
    """The deque ``name``, as ``collections.deque``; with ``maxlen``, the last ``maxlen`` items, on every node."""
    return Deque(default, name, maxlen)


def add_member(name: str, address: str) -> None:
    """Add the node ``name``, at ``address``, to the cluster. See ``Cluster.add_member``."""
    default().add_member(name, address)


def remove_member(name: str) -> None:
    """Remove the member ``name`` from the cluster. See ``Cluster.remove_member``."""
    default().remove_member(name)


def add_follower(name: str, address: str) -> None:
    """Send the log to the node ``name``, which neither votes nor counts. See ``Cluster.add_follower``."""
    default().add_follower(name, address)


def remove_follower(name: str) -> None:
    """Stop sending the log to the follower ``name``. See ``Cluster.remove_follower``."""
    default().remove_follower(name)


def status() -> builtins.dict[str, Any]:
    """What this node knows of itself and the cluster. See ``Cluster.status``."""
    return default().status()


def sync() -> None:
    """Wait until this node has applied every write that completed before the call. See ``Cluster.sync``."""
    default().sync()


def wait_for(predicate: Callable[[], object], timeout: float | None = None) -> bool:
    """Block until ``predicate()`` is true of this node's copy of the data; False if ``timeout`` passes first."""
    return default().wait_for(predicate, timeout)
