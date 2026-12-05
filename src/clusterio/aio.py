"""clusterio for asyncio: the coordination types with the interfaces of ``asyncio``.

    from clusterio import aio

    jobs = aio.queue("jobs")
    await jobs.put({"n": 1})
    job = await jobs.get()

    async with aio.lock("scheduler"):
        ...

Waiting never blocks the event loop: a waiting coroutine is woken when
the node applies entries. Each change is a write, which runs in a thread.
Cancelling a coroutine is safe: a ``get`` cancelled after it took an item
puts the item back at the front, and an ``acquire`` cancelled after it took
a permit gives the permit back. A write already sent may still be applied,
as with ``clusterio.Unavailable``: so a cancelled ``put`` may still put.

Reads of ``clusterio.dict`` and the other shared data are local SQLite
queries, fine to call from a coroutine; their writes take a round trip to
a majority, about a millisecond on a LAN; in a coroutine, make them in a
transaction with ``aio.transaction``.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import queue as queue_module
import secrets
import threading
from collections.abc import Callable
from typing import TYPE_CHECKING, Any, Generic, ParamSpec, TypeVar

from . import coordination
from .coordination import BrokenBarrierError
from .data import Getter
from .data import Transaction as _Transaction

if TYPE_CHECKING:
    from .cluster import Cluster

P = ParamSpec("P")
R = TypeVar("R")

log = logging.getLogger("clusterio")

__all__ = ["API", "Barrier", "BrokenBarrierError", "Event", "Lock", "Queue", "Semaphore", "Transaction"]


async def _call(fn: Callable[..., R], *args: Any, undo: Callable[[R], object] | None = None) -> R:
    """Run a blocking call in a thread.

    If the caller is cancelled before it gets the result, ``undo`` gets the
    result instead, once: decided between the thread and the caller, so
    it does not depend on the event loop still running.
    """
    loop = asyncio.get_running_loop()
    future: asyncio.Future[R] = loop.create_future()
    lock = threading.Lock()
    state: dict[str, Any] = {"abandoned": False, "outcome": None}

    def settle() -> None:
        if not future.done():
            ok, value = state["outcome"]
            future.set_result(value) if ok else future.set_exception(value)

    def work() -> None:
        try:
            outcome = (True, fn(*args))
        except BaseException as e:
            outcome = (False, e)
        with lock:
            state["outcome"] = outcome
            abandoned = state["abandoned"]
        if not abandoned:
            try:
                loop.call_soon_threadsafe(settle)
                return
            except RuntimeError:  # the loop closed: the caller is gone
                pass
        if outcome[0] and undo is not None:
            _undo(undo, outcome[1])

    threading.Thread(target=work, name="clusterio-aio", daemon=True).start()
    try:
        return await future
    except asyncio.CancelledError:
        with lock:
            state["abandoned"] = True
            outcome = state["outcome"]
        if outcome is not None and outcome[0] and undo is not None:  # done, but the result never reached the caller
            threading.Thread(target=_undo, args=(undo, outcome[1]), daemon=True).start()
        raise


def _undo(undo: Callable[[R], object], result: R) -> None:
    try:
        undo(result)
    except Exception:
        log.exception("could not undo the work of a cancelled call")


async def _wait_for(cluster: Cluster, predicate: Callable[[], object], timeout: float | None = None) -> bool:
    """Wait until ``predicate()`` is true of this node's data, without blocking the event loop."""
    if timeout is not None and timeout != timeout:
        raise ValueError("Invalid value NaN (not a number)")  # as asyncio and threading say it
    loop = asyncio.get_running_loop()
    changed = asyncio.Event()

    def wake() -> None:
        loop.call_soon_threadsafe(changed.set)

    async def until() -> bool:
        while True:
            cluster._check_open()
            changed.clear()
            if predicate():
                return True
            await changed.wait()

    cluster._watch(wake)
    try:
        if timeout is None:
            return await until()
        try:
            return await asyncio.wait_for(until(), max(0.0, timeout))
        except asyncio.TimeoutError:
            return False
    finally:
        cluster._unwatch(wake)


class Queue:
    """A FIFO queue of JSON values shared by the cluster, as ``asyncio.Queue``, without ``join``.

    ``put_nowait`` and ``get_nowait`` each make a write, and raise
    ``asyncio.QueueFull`` and ``asyncio.QueueEmpty``. See ``clusterio.Queue``.
    """

    _sync: type[coordination.Queue] = coordination.Queue

    def __init__(self, cluster: Getter, name: str, maxsize: int = 0):
        self._cluster = cluster
        self._q = self._sync(cluster, name, maxsize)
        self.name = name
        self.maxsize = maxsize

    async def put(self, item: Any) -> None:
        while not await _call(self._q._put, self.name, self.maxsize, [item]):
            await _wait_for(self._cluster(), lambda: not self._q.full())

    async def get(self) -> Any:
        def give_back(result: list[Any]) -> None:
            if result[0]:
                self._q._unget(self.name, result[1])

        while True:
            found, item = await _call(self._q._get, self.name, undo=give_back)
            if found:
                return item
            await _wait_for(self._cluster(), lambda: not self._q.empty())

    def put_nowait(self, item: Any) -> None:
        try:
            self._q.put_nowait(item)
        except queue_module.Full:
            raise asyncio.QueueFull from None

    def get_nowait(self) -> Any:
        try:
            return self._q.get_nowait()
        except queue_module.Empty:
            raise asyncio.QueueEmpty from None

    def qsize(self) -> int:
        return self._q.qsize()

    def empty(self) -> bool:
        return self._q.empty()

    def full(self) -> bool:
        return self._q.full()

    def __repr__(self) -> str:
        return f"clusterio.aio.queue({self.name!r}, maxsize={self.maxsize})"


class LifoQueue(Queue):
    """A LIFO queue shared by the cluster, as ``asyncio.LifoQueue``. See ``clusterio.LifoQueue``."""

    _sync = coordination.LifoQueue

    def __repr__(self) -> str:
        return f"clusterio.aio.lifo_queue({self.name!r}, maxsize={self.maxsize})"


class PriorityQueue(Queue):
    """A priority queue shared by the cluster, as ``asyncio.PriorityQueue``. See ``clusterio.PriorityQueue``."""

    _sync = coordination.PriorityQueue

    def __repr__(self) -> str:
        return f"clusterio.aio.priority_queue({self.name!r}, maxsize={self.maxsize})"


class _Leases:
    def __init__(self, leases: coordination._Leases):
        self._leases = leases
        self.name = leases.name

    async def acquire(self) -> bool:
        """Wait for a permit and take it; True."""
        leases = self._leases
        permit = secrets.token_hex(8)

        def give_back(token: int) -> None:
            if token:
                leases._give(leases._table, leases.name, permit)

        while True:
            token = await _call(leases._try, permit, undo=give_back)
            if token:
                leases._hold(permit, token)
                return True
            await _wait_for(leases._cluster(), lambda: leases._free() > 0, leases._wait(None))

    @property
    def token(self) -> int | None:
        """The fencing token of the permit held last. See ``clusterio.Lock.token``."""
        return self._leases.token

    async def __aenter__(self) -> None:
        await self.acquire()

    async def __aexit__(self, *exc: object) -> None:
        await _call(self.release)

    def release(self) -> None:
        raise NotImplementedError


class Lock(_Leases):
    """A lock held by one holder in the cluster at a time, as ``asyncio.Lock``; a lease. See ``clusterio.Lock``."""

    def __init__(self, cluster: Getter, name: str, ttl: float = 10.0):
        self._lock = coordination.Lock(cluster, name, ttl)
        super().__init__(self._lock)

    def release(self) -> None:
        """Give the lock back; ``RuntimeError`` if not held. Makes a write."""
        self._lock.release()

    def locked(self) -> bool:
        return self._lock.locked()

    def __repr__(self) -> str:
        return f"clusterio.aio.lock({self.name!r}, ttl={self._lock.ttl})"


class Semaphore(_Leases):
    """A semaphore of ``value`` permits, as ``asyncio.BoundedSemaphore``; leases. See ``clusterio.Semaphore``."""

    def __init__(self, cluster: Getter, name: str, value: int = 1, ttl: float = 10.0):
        self._semaphore = coordination.Semaphore(cluster, name, value, ttl)
        super().__init__(self._semaphore)

    def release(self) -> None:
        """Give a permit back; ``ValueError`` if this object holds none. Makes a write."""
        self._semaphore.release()

    def locked(self) -> bool:
        """Whether no permit is free, as this node sees it."""
        return self._semaphore._free() == 0

    def __repr__(self) -> str:
        return f"clusterio.aio.semaphore({self.name!r}, {self._semaphore.value}, ttl={self._semaphore.ttl})"


class Event:
    """A flag shared by the cluster, as ``asyncio.Event``. ``set`` and ``clear`` make a write."""

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self._event = coordination.Event(cluster, name)
        self.name = name

    async def wait(self) -> bool:
        return await _wait_for(self._cluster(), self._event.is_set)

    def is_set(self) -> bool:
        return self._event.is_set()

    def set(self) -> None:
        self._event.set()

    def clear(self) -> None:
        self._event.clear()

    def __repr__(self) -> str:
        return f"clusterio.aio.event({self.name!r})"


class Barrier:
    """A barrier for ``parties`` parties anywhere in the cluster, as ``asyncio.Barrier``.

    A party cancelled while it waits breaks the barrier, as one that times
    out does in ``threading.Barrier``.
    """

    def __init__(self, cluster: Getter, name: str, parties: int):
        self._cluster = cluster
        self._barrier = coordination.Barrier(cluster, name, parties)
        self.name = name
        self.parties = parties

    async def wait(self) -> int:
        b = self._barrier
        generation, index = await _call(b._arrive, b.name, b.parties)
        if generation < 0:
            raise BrokenBarrierError
        if index == self.parties - 1:
            return index

        def released() -> bool:
            state = b._now()
            return state["generation"] != generation or state["broken"]

        try:
            await _wait_for(self._cluster(), released)
        except asyncio.CancelledError:
            threading.Thread(target=b._break, args=(b.name, generation), daemon=True).start()
            raise
        state = b._now()
        if (state["generation"] == generation and state["broken"]) or generation in state["reset"]:
            raise BrokenBarrierError
        return index

    async def reset(self) -> None:
        await _call(self._barrier.reset)

    async def abort(self) -> None:
        await _call(self._barrier.abort)

    @property
    def n_waiting(self) -> int:
        return self._barrier.n_waiting

    @property
    def broken(self) -> bool:
        return self._barrier.broken

    def __repr__(self) -> str:
        return f"clusterio.aio.barrier({self.name!r}, {self.parties})"


class Transaction(Generic[P, R]):
    """A transaction, awaited: ``await f(...)`` runs it as ``clusterio.transaction`` does, in a thread."""

    def __init__(self, fn: Callable[P, R], cluster: Getter):
        self._transaction = _Transaction(fn, cluster)
        self.__wrapped__ = fn
        self.__name__ = getattr(fn, "__name__", "transaction")

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> R:
        return await _call(functools.partial(self._transaction, *args, **kwargs))  # its kwargs are not _call's


class API:
    """The asyncio functions on one node: ``clusterio.aio`` for the default node, ``Cluster.aio`` for another."""

    def __init__(self, cluster: Getter):
        self._cluster = cluster

    def queue(self, name: str, maxsize: int = 0) -> Queue:
        return Queue(self._cluster, name, maxsize)

    def lifo_queue(self, name: str, maxsize: int = 0) -> LifoQueue:
        return LifoQueue(self._cluster, name, maxsize)

    def priority_queue(self, name: str, maxsize: int = 0) -> PriorityQueue:
        return PriorityQueue(self._cluster, name, maxsize)

    def lock(self, name: str, ttl: float = 10.0) -> Lock:
        return Lock(self._cluster, name, ttl)

    def semaphore(self, name: str, value: int = 1, ttl: float = 10.0) -> Semaphore:
        return Semaphore(self._cluster, name, value, ttl)

    def event(self, name: str) -> Event:
        return Event(self._cluster, name)

    def barrier(self, name: str, parties: int) -> Barrier:
        return Barrier(self._cluster, name, parties)

    def transaction(self, fn: Callable[P, R]) -> Transaction[P, R]:
        return Transaction(fn, self._cluster)

    async def wait_for(self, predicate: Callable[[], object], timeout: float | None = None) -> bool:
        """Wait until ``predicate()`` is true of this node's data; False if ``timeout`` passes first."""
        return await _wait_for(self._cluster(), predicate, timeout)

    async def sync(self) -> None:
        """Wait until this node has applied every write that completed before the call."""
        await _call(self._cluster().sync)


def _default() -> Cluster:
    from .cluster import default

    return default()


_api = API(_default)
queue = _api.queue
lifo_queue = _api.lifo_queue
priority_queue = _api.priority_queue
lock = _api.lock
semaphore = _api.semaphore
event = _api.event
barrier = _api.barrier
transaction = _api.transaction
wait_for = _api.wait_for
sync = _api.sync
