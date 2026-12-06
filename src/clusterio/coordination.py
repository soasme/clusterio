"""Coordination across a cluster, with the interfaces of ``threading`` and ``queue``.

``Lock``, ``RLock``, ``Condition``, ``Semaphore``, ``Event``, ``Barrier``,
``Queue`` and ``Set`` behave as their namesakes do between threads, between
the nodes of a cluster. Each
change is a transaction, so every node agrees on it; a blocking call waits
for this node to apply a change that may let it through, with no polling.

Their state lives in dicts and lists whose names start with ``clusterio.``,
which are reserved.
"""

from __future__ import annotations

import bisect
import builtins
import json
import logging
import math
import queue as queue_module
import secrets
import threading
import time
from collections.abc import Iterable, Iterator, MutableSet
from collections.abc import Set as AbstractSet
from typing import TYPE_CHECKING, Any

from . import protocols, store
from .data import Dict, Getter, List, Transaction, _name

if TYPE_CHECKING:
    from .cluster import Cluster

log = logging.getLogger("clusterio")


def _in_transaction() -> Cluster:
    raise RuntimeError("only a transaction reads this state")


def _state(name: str) -> Dict:
    """A dict of coordination state, read and written in the transaction being applied."""
    return Dict(_in_transaction, name)


def _now() -> float:
    current = store.applying()
    assert current is not None, "only in a transaction"
    return current[1]


def _deadline(timeout: float | None) -> float | None:
    if timeout is not None and timeout != timeout:
        raise ValueError("Invalid value NaN (not a number)")  # as threading says it
    if timeout is not None and timeout < 0:
        raise ValueError("timeout must be a non-negative number")
    return None if timeout is None else time.monotonic() + timeout


def _left(deadline: float | None) -> float | None:
    return None if deadline is None else max(0.0, deadline - time.monotonic())


# Leases: a semaphore's permits, and a lock's.


# The state of a name: {"value": permits, "fence": tokens granted, "holders": {permit: [until, token]}}.


def _acquire(table: str, name: str, value: int, permit: str, ttl: float) -> int:
    """Grant ``permit`` a lease: its fencing token, or 0 if every permit is held."""
    sems = _state(table)
    held: builtins.dict[str, Any] = sems.get(name) or {"value": value, "fence": 0, "holders": {}}
    if held["value"] != value:
        raise ValueError(f"{name!r} is a semaphore of value {held['value']}, not {value}")
    now = _now()
    holders = {p: lease for p, lease in held["holders"].items() if protocols.lease_held(lease[0], now)}  # ty: ignore[invalid-argument-type]
    if permit in holders:
        token = holders[permit][1]
    elif protocols.may_grant(len(holders), value):
        held["fence"] += 1
        token = held["fence"]
    else:
        token = 0
    if token:
        holders[permit] = [now + ttl, token]
    sems[name] = {**held, "holders": holders}
    return token


def _renew(table: str, name: str, permits: builtins.list[str], ttl: float) -> builtins.list[str]:
    """Extend the leases of ``permits`` still held; return those."""
    sems = _state(table)
    held = sems.get(name)
    if held is None:
        return []
    now = _now()
    kept = [p for p in permits if p in held["holders"] and protocols.lease_held(held["holders"][p][0], now)]  # ty: ignore[invalid-argument-type]
    for p in kept:
        held["holders"][p][0] = now + ttl
    sems[name] = held
    return kept


def _release(table: str, name: str, permit: str) -> bool:
    sems = _state(table)
    held = sems.get(name)
    if held is None or permit not in held["holders"]:
        return False
    del held["holders"][permit]
    sems[name] = held
    return True


class _Leases:
    """Permits of a name, each a lease renewed while this object holds it: what Semaphore and Lock share."""

    _table = ""

    def __init__(self, cluster: Getter, name: str, value: int, ttl: float):
        if value < 1:
            raise ValueError("semaphore value must be at least 1")
        if isinstance(ttl, bool) or not isinstance(ttl, (int, float)):
            raise TypeError(f"ttl is a number of seconds, not {type(ttl).__name__}")
        if not 0 < ttl < math.inf:
            raise ValueError("ttl must be a positive, finite number of seconds")
        self.name = _name(name)
        self.value = value
        self.ttl = ttl
        self._cluster = cluster
        self._take = Transaction(_acquire, cluster)
        self._keep = Transaction(_renew, cluster)
        self._give = Transaction(_release, cluster)
        self._permits: builtins.list[str] = []
        self._tokens: builtins.dict[str, int] = {}
        self._guard = threading.Lock()
        self._renewer: threading.Thread | None = None

    def _acquire(self, blocking: bool, timeout: float | None) -> bool:
        deadline = _deadline(timeout)
        permit = secrets.token_hex(8)
        while not (token := self._try(permit)):
            if not blocking or (deadline is not None and time.monotonic() >= deadline):
                return False
            # Wait until a permit is given back or a lease lapses, as this node sees it, then try again.
            self._cluster().wait_for(lambda: self._free() > 0, timeout=self._wait(deadline))
        self._hold(permit, token)
        return True

    def _try(self, permit: str) -> int:
        """Take ``permit`` if one is free: its token, or 0."""
        return self._take(self._table, self.name, self.value, permit, self.ttl)  # type: ignore[no-any-return]

    def _wait(self, deadline: float | None) -> float:
        """How long to wait before trying again: until the next lease lapses, or the deadline."""
        lapse = self._next_lapse()
        left = _left(deadline)
        return lapse if left is None else min(lapse, left)

    def _hold(self, permit: str, token: int) -> None:
        """Count ``permit`` as this object's, and renew it while held."""
        with self._guard:
            self._permits.append(permit)
            self._tokens[permit] = token
            if self._renewer is None:
                self._renewer = threading.Thread(target=self._renew, name=f"clusterio-{self.name}", daemon=True)
                self._renewer.start()

    def _release(self) -> bool:
        """Give back a permit; False if this object holds none, or it had lapsed."""
        with self._guard:
            if not self._permits:
                return False
            permit = self._permits.pop()
            self._tokens.pop(permit, None)
        return bool(self._give(self._table, self.name, permit))

    @property
    def token(self) -> int | None:
        """The fencing token of the permit this object took last and holds, or None.

        Tokens grow with every grant of the name. A resource outside
        clusterio that is told the token with each request, and refuses
        tokens lower than the highest it has seen, is safe from a holder
        whose lease lapsed during a pause.
        """
        with self._guard:
            return self._tokens[self._permits[-1]] if self._permits else None

    def _free(self) -> int:
        held = Dict(self._cluster, self._table).get(self.name)
        if held is None:
            return self.value
        now = time.time()
        return held["value"] - sum(lease[0] > now for lease in held["holders"].values())

    def _next_lapse(self) -> float:
        held = Dict(self._cluster, self._table).get(self.name)
        if not held or not held["holders"]:
            return 0.0
        return max(0.0, min(lease[0] for lease in held["holders"].values()) - time.time())

    def _renew(self) -> None:
        """Renew the permits held every ``ttl / 3``; stop once none are, deciding under the guard acquire takes."""
        while True:
            time.sleep(self.ttl / 3)
            with self._guard:
                permits = builtins.list(self._permits)
                if not permits:
                    self._renewer = None
                    return
            try:
                kept = self._keep(self._table, self.name, permits, self.ttl)
            except TimeoutError:  # unavailable for now: the leases may yet be renewed in time
                continue
            except Exception:  # the node closed or stopped: the leases lapse
                log.warning("stopped renewing %r: its node cannot write", self.name, exc_info=True)
                with self._guard:
                    self._permits, self._tokens, self._renewer = [], {}, None
                return
            with self._guard:
                self._permits = [p for p in self._permits if p in kept or p not in permits]
                self._tokens = {p: t for p, t in self._tokens.items() if p in self._permits}


class Semaphore(_Leases):
    """A semaphore of ``value`` permits shared by the cluster, as ``threading.BoundedSemaphore``.

    A permit is a lease of ``ttl`` seconds. While this object holds permits,
    a thread renews them every ``ttl / 3``; a holder that dies or loses the
    majority loses them after ``ttl``, and another may take them. So ``ttl``
    must be well above any difference between the nodes' clocks. Every user
    of a name must give the same ``value``: a ``ValueError`` says otherwise.
    """

    _table = "clusterio.semaphores"

    def __init__(self, cluster: Getter, name: str, value: int = 1, ttl: float = 10.0):
        super().__init__(cluster, name, value, ttl)

    def acquire(self, blocking: bool = True, timeout: float | None = None) -> bool:
        """Take a permit; False if none came within ``timeout`` seconds, or at once when not ``blocking``."""
        if not blocking and timeout is not None:
            raise ValueError("can't specify timeout for non-blocking acquire")
        return self._acquire(blocking, timeout)

    def release(self, n: int = 1) -> None:
        """Give back ``n`` permits this object holds; ``ValueError`` if it holds fewer, or one had lapsed."""
        if n < 1:
            raise ValueError("n must be one or more")
        for _ in range(n):
            if not self._release():
                raise ValueError(f"Semaphore {self.name!r} released too many times, or its lease lapsed")

    def __enter__(self) -> Semaphore:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()

    def __repr__(self) -> str:
        return f"clusterio.semaphore({self.name!r}, {self.value}, ttl={self.ttl})"


class Lock(_Leases):
    """A lock held by one holder in the cluster at a time, as ``threading.Lock``: a lease of ``ttl`` seconds.

    While held, a thread renews it every ``ttl / 3``; a holder that dies or
    loses the majority loses it after ``ttl``, and another may take it.
    """

    _table = "clusterio.mutexes"

    def __init__(self, cluster: Getter, name: str, ttl: float = 10.0):
        super().__init__(cluster, name, 1, ttl)

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        if not blocking and timeout != -1:
            raise ValueError("can't specify a timeout for a non-blocking call")
        if timeout < 0 and timeout != -1:
            raise ValueError("timeout value must be a non-negative number")
        return self._acquire(blocking, None if timeout == -1 else timeout)

    def release(self) -> None:
        if not self._release():
            raise RuntimeError(f"release unlocked lock {self.name!r}, or its lease lapsed")

    def locked(self) -> bool:
        """Whether a holder holds the lock, as this node sees it."""
        return self._free() == 0

    def __enter__(self) -> Lock:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()

    def __repr__(self) -> str:
        return f"clusterio.lock({self.name!r}, ttl={self.ttl})"

    # What a Condition asks of its lock, as threading.Condition does.

    def _is_owned(self) -> bool:
        return self.token is not None

    def _release_save(self) -> int:
        self.release()
        return 1

    def _acquire_restore(self, _: int) -> None:
        self.acquire()


BoundedSemaphore = Semaphore  # a permit released that this object does not hold raises, as BoundedSemaphore's does


class RLock:
    """A lock its holder may take again, as ``threading.RLock``: a ``Lock`` held by one thread of this object.

    The thread that holds it takes it again at once, without the cluster, and
    must release it as many times; then the cluster's lock is released. It is
    the lock ``clusterio.lock(name)`` names, a lease of ``ttl`` seconds.
    """

    def __init__(self, cluster: Getter, name: str, ttl: float = 10.0):
        self._lock = Lock(cluster, name, ttl)
        self.name = self._lock.name
        self.ttl = ttl
        self._owner: int | None = None
        self._depth = 0

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        if self._owner == threading.get_ident():
            self._depth += 1
            return True
        if not self._lock.acquire(blocking, timeout):
            return False
        self._owner, self._depth = threading.get_ident(), 1
        return True

    def release(self) -> None:
        if self._owner != threading.get_ident():
            raise RuntimeError("cannot release un-acquired lock")
        self._depth -= 1
        if not self._depth:
            self._owner = None
            self._lock.release()

    def locked(self) -> bool:
        """Whether a holder holds the lock, as this node sees it."""
        return self._lock.locked()

    @property
    def token(self) -> int | None:
        """The fencing token of the lease while held, as ``Lock.token``."""
        return self._lock.token

    def __enter__(self) -> RLock:
        self.acquire()
        return self

    def __exit__(self, *exc: object) -> None:
        self.release()

    def _is_owned(self) -> bool:
        return self._owner == threading.get_ident()

    def _release_save(self) -> int:
        """Release however many times the holder took it; a Condition's wait gives it back so."""
        depth, self._depth, self._owner = self._depth, 0, None
        self._lock.release()
        return depth

    def _acquire_restore(self, depth: int) -> None:
        self._lock.acquire()
        self._owner, self._depth = threading.get_ident(), depth

    def __repr__(self) -> str:
        return f"clusterio.rlock({self.name!r}, ttl={self.ttl})"


# Conditions.


# The state of a name: {"order": waiters so far, "waiting": {ticket: [until, order]}, "woken": {ticket: until}}.


def _condition(name: str) -> builtins.dict[str, Any]:
    return _state("clusterio.conditions").get(name) or {"order": 0, "waiting": {}, "woken": {}}


def _keep(name: str, c: builtins.dict[str, Any]) -> None:
    """Store the condition, without the tickets of waiters that stopped renewing them: they are gone.

    A woken waiter gone before it left passes its wake to the waiter that waited longest, so a notify is not
    lost while another waits. ConditionSpec checks it (clusterio.protocols).
    """
    now = _now()
    lapsed = sum(1 for until in c["woken"].values() if not protocols.lease_held(until, now))  # ty: ignore[invalid-argument-type]
    live = sorted((w[1], t) for t, w in c["waiting"].items() if protocols.lease_held(w[0], now))  # ty: ignore[invalid-argument-type]
    c["woken"] = {t: until for t, until in c["woken"].items() if protocols.lease_held(until, now)}  # ty: ignore[invalid-argument-type]
    for _, ticket in live[: protocols.handed_on(lapsed, len(live))]:
        c["woken"][ticket] = c["waiting"].pop(ticket)[0]
    c["waiting"] = {t: w for t, w in c["waiting"].items() if protocols.lease_held(w[0], now)}  # ty: ignore[invalid-argument-type]
    _state("clusterio.conditions")[name] = c


def _enter(name: str, ticket: str, ttl: float) -> None:
    """Wait with ``ticket`` for ``ttl`` seconds more: a waiter renews it while it waits."""
    c = _condition(name)
    until = _now() + ttl
    if ticket in c["woken"]:
        c["woken"][ticket] = until
    elif ticket in c["waiting"]:
        c["waiting"][ticket][0] = until
    else:
        c["order"] += 1
        c["waiting"][ticket] = [until, c["order"]]
    _keep(name, c)


def _notify(name: str, n: int) -> int:
    """Wake the ``n`` waiters that waited longest, all if ``n`` is negative; return how many woke."""
    c = _condition(name)
    now = _now()
    live = sorted((w[1], t) for t, w in c["waiting"].items() if protocols.lease_held(w[0], now))  # ty: ignore[invalid-argument-type]
    chosen = live if n < 0 else live[:n]
    for _, ticket in chosen:
        c["woken"][ticket] = c["waiting"].pop(ticket)[0]
    _keep(name, c)
    return len(chosen)


def _leave(name: str, ticket: str) -> bool:
    """Stop waiting with ``ticket``; whether it was woken."""
    c = _condition(name)
    woken = c["woken"].pop(ticket, None) is not None
    c["waiting"].pop(ticket, None)
    _keep(name, c)
    return woken


class Condition:
    """A condition variable shared by the cluster, as ``threading.Condition``.

    ``wait`` releases the lock, waits until another holder of it, on any node,
    calls ``notify`` or ``notify_all``, then takes the lock again. ``notify(n)``
    wakes the ``n`` waiters that waited longest. Each waiter renews its place
    every ``ttl / 3``: one that dies loses it after ``ttl``, so a ``notify``
    is not spent on it. The lock is an ``RLock`` of its own unless given one.
    """

    def __init__(self, cluster: Getter, name: str, lock: Lock | RLock | None = None, ttl: float = 10.0):
        if not 0 < ttl < math.inf:
            raise ValueError("ttl must be a positive, finite number of seconds")
        self._cluster = cluster
        self.name = _name(name)
        self.ttl = ttl
        self._lock = lock if lock is not None else RLock(cluster, f"condition:{name}", ttl)
        self.acquire = self._lock.acquire
        self.release = self._lock.release
        self._enter = Transaction(_enter, cluster)
        self._notify = Transaction(_notify, cluster)
        self._leave = Transaction(_leave, cluster)

    def __enter__(self) -> bool:
        return self._lock.acquire()

    def __exit__(self, *exc: object) -> None:
        self._lock.release()

    def wait(self, timeout: float | None = None) -> bool:
        """Wait until notified or ``timeout`` seconds pass, holding the lock before and after; whether notified."""
        if not self._lock._is_owned():
            raise RuntimeError("cannot wait on un-acquired lock")
        deadline = _deadline(timeout)
        ticket = secrets.token_hex(8)
        self._enter(self.name, ticket, self.ttl)  # before the lock is released: a notify after it finds this waiter
        saved = self._lock._release_save()
        try:
            while not self._cluster().wait_for(lambda: self._woken(ticket), self._step(deadline)):
                if deadline is not None and time.monotonic() >= deadline:
                    break
                self._enter(self.name, ticket, self.ttl)
        finally:
            try:
                woken = self._leave(self.name, ticket)
            finally:
                self._lock._acquire_restore(saved)
        return woken

    def wait_for(self, predicate: Any, timeout: float | None = None) -> Any:
        """Wait until ``predicate()`` is true, as ``threading.Condition.wait_for``; return its last value."""
        deadline = _deadline(timeout)
        result = predicate()
        while not result:
            left = _left(deadline)
            if left is not None and left <= 0:
                break
            self.wait(left)
            result = predicate()
        return result

    def notify(self, n: int = 1) -> None:
        if not self._lock._is_owned():
            raise RuntimeError("cannot notify on un-acquired lock")
        self._notify(self.name, n)

    def notify_all(self) -> None:
        if not self._lock._is_owned():
            raise RuntimeError("cannot notify on un-acquired lock")
        self._notify(self.name, -1)

    def _woken(self, ticket: str) -> bool:
        c = Dict(self._cluster, "clusterio.conditions").get(self.name)
        return c is not None and ticket in c["woken"]

    def _step(self, deadline: float | None) -> float:
        left = _left(deadline)
        return self.ttl / 3 if left is None else min(self.ttl / 3, left)

    def __repr__(self) -> str:
        return f"clusterio.condition({self.name!r}, ttl={self.ttl})"


# Events.


class Event:
    """A flag shared by the cluster, as ``threading.Event``."""

    _table = "clusterio.events"

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = _name(name)

    def is_set(self) -> bool:
        return Dict(self._cluster, self._table).get(self.name, False) is True

    def set(self) -> None:
        Dict(self._cluster, self._table)[self.name] = True

    def clear(self) -> None:
        Dict(self._cluster, self._table).pop(self.name, None)

    def wait(self, timeout: float | None = None) -> bool:
        """Block until the flag is set, as this node sees it; return the flag."""
        if timeout is not None:
            _deadline(abs(timeout))  # NaN raises; a negative timeout does not wait, as threading.Event's
            timeout = max(0.0, timeout)
        return self._cluster().wait_for(self.is_set, timeout)

    def __repr__(self) -> str:
        return f"clusterio.event({self.name!r})"


# Barriers.

BrokenBarrierError = threading.BrokenBarrierError
_HISTORY = 64  # how many reset generations a barrier remembers, for waiters that wake late: older ones cannot tell


def _barrier(parties: int) -> builtins.dict[str, Any]:
    return {"parties": parties, "generation": 0, "arrived": 0, "broken": False, "reset": []}


def _arrive(name: str, parties: int) -> builtins.list[int]:
    """Join the current generation: its number and this arrival's index, or [-1, -1] if the barrier is broken."""
    barriers = _state("clusterio.barriers")
    b = barriers.get(name) or _barrier(parties)
    if b["parties"] != parties:
        raise ValueError(f"{name!r} is a barrier of {b['parties']} parties, not {parties}")
    if b["broken"]:
        return [-1, -1]
    generation, index = b["generation"], b["arrived"]
    b["arrived"] += 1
    if b["arrived"] == parties:
        b["generation"] += 1
        b["arrived"] = 0
    barriers[name] = b
    return [generation, index]


def _break(name: str, generation: int) -> None:
    """Break the barrier, if its generation is still ``generation``: a waiter gave up."""
    barriers = _state("clusterio.barriers")
    b = barriers.get(name)
    if b is not None and b["generation"] == generation:
        b["broken"] = True
        barriers[name] = b


def _reset(name: str, parties: int) -> None:
    barriers = _state("clusterio.barriers")
    b = barriers.get(name) or _barrier(parties)
    if b["arrived"] or b["broken"]:
        b["reset"] = list(protocols.remembered(tuple(b["reset"]), b["generation"], _HISTORY))
        b["generation"] += 1
    b["arrived"] = 0
    b["broken"] = False
    barriers[name] = b


class Barrier:
    """A barrier for ``parties`` parties anywhere in the cluster, as ``threading.Barrier``.

    A party that dies while others wait leaves them waiting until their
    timeout, as a thread would; then the barrier breaks.
    """

    def __init__(self, cluster: Getter, name: str, parties: int, timeout: float | None = None):
        if parties < 1:
            raise ValueError("parties must be at least 1")
        self._cluster = cluster
        self.name = _name(name)
        self.parties = parties
        self.timeout = timeout
        self._arrive = Transaction(_arrive, cluster)
        self._break = Transaction(_break, cluster)
        self._reset = Transaction(_reset, cluster)

    def wait(self, timeout: float | None = None) -> int:
        """Wait until all parties have called ``wait``; return this party's index, 0 to parties - 1."""
        timeout = self.timeout if timeout is None else timeout
        deadline = _deadline(timeout)
        generation, index = self._arrive(self.name, self.parties)
        if generation < 0:
            raise BrokenBarrierError
        if index == self.parties - 1:
            return index

        def released() -> bool:
            b = self._now()
            return b["generation"] != generation or b["broken"]

        if not self._cluster().wait_for(released, _left(deadline)):
            # Break it, unless the last party arrived meanwhile: then it released, and so do we.
            self._break(self.name, generation)
        b = self._now()
        if protocols.barrier_broke(b["generation"], b["broken"], tuple(b["reset"]), _HISTORY, generation):
            raise BrokenBarrierError
        return index

    def reset(self) -> None:
        """Return the barrier to its first state; parties waiting get ``BrokenBarrierError``."""
        self._reset(self.name, self.parties)

    def abort(self) -> None:
        """Break the barrier: parties waiting, and parties that wait until a reset, get ``BrokenBarrierError``."""
        self._break(self.name, self._now()["generation"])

    @property
    def n_waiting(self) -> int:
        b = self._now()
        return 0 if b["broken"] else b["arrived"]

    @property
    def broken(self) -> bool:
        return bool(self._now()["broken"])

    def _now(self) -> builtins.dict[str, Any]:
        return Dict(self._cluster, "clusterio.barriers").get(self.name) or _barrier(self.parties)

    def __repr__(self) -> str:
        return f"clusterio.barrier({self.name!r}, {self.parties})"


# Queues.


def _put(name: str, maxsize: int, items: builtins.list[Any]) -> bool:
    sizes = _state("clusterio.queues")
    if sizes.setdefault(name, maxsize) != maxsize:
        raise ValueError(f"{name!r} is a queue of maxsize {sizes[name]}, not {maxsize}")
    q = List(_in_transaction, f"clusterio.queue:{name}")
    if maxsize > 0 and len(q) + len(items) > maxsize:
        return False
    q.extend(items)
    return True


def _unget(name: str, item: Any) -> None:
    """Put ``item`` back at the front: a get whose caller was gone when it returned."""
    List(_in_transaction, f"clusterio.queue:{name}").insert(0, item)


def _get(name: str) -> builtins.list[Any]:
    """[True, the first item] or [False, None] if the queue is empty."""
    q = List(_in_transaction, f"clusterio.queue:{name}")
    return [True, q.pop(0)] if len(q) else [False, None]


class Queue:
    """A FIFO queue of JSON values shared by the cluster, as ``queue.Queue``.

    Each item goes to exactly one ``get``, on whichever node. ``maxsize``
    bounds it when positive; every user of a name must give the same one.
    Raises ``queue.Empty`` and ``queue.Full``, as ``queue.Queue`` does.
    """

    def __init__(self, cluster: Getter, name: str, maxsize: int = 0):
        self._cluster = cluster
        self.name = _name(name)
        self.maxsize = maxsize
        self._items = List(cluster, f"clusterio.queue:{name}")
        self._put = Transaction(_put, cluster)
        self._get = Transaction(_get, cluster)
        self._unget = Transaction(_unget, cluster)

    def put(self, item: Any, block: bool = True, timeout: float | None = None) -> None:
        deadline = _deadline(timeout)
        while not self._put(self.name, self.maxsize, [item]):
            expired = deadline is not None and time.monotonic() >= deadline
            if not block or expired or not self._cluster().wait_for(lambda: not self.full(), _left(deadline)):
                raise queue_module.Full

    def get(self, block: bool = True, timeout: float | None = None) -> Any:
        deadline = _deadline(timeout)
        while True:
            found, item = self._get(self.name)
            if found:
                return item
            expired = deadline is not None and time.monotonic() >= deadline
            if not block or expired or not self._cluster().wait_for(lambda: not self.empty(), _left(deadline)):
                raise queue_module.Empty

    def put_nowait(self, item: Any) -> None:
        self.put(item, block=False)

    def get_nowait(self) -> Any:
        return self.get(block=False)

    def qsize(self) -> int:
        return len(self._items)

    def empty(self) -> bool:
        return self.qsize() == 0

    def full(self) -> bool:
        return 0 < self.maxsize <= self.qsize()

    def __repr__(self) -> str:
        return f"clusterio.queue({self.name!r}, maxsize={self.maxsize})"


# LIFO and priority queues: their items in lists of their own, ``clusterio.lifoqueue:NAME`` and the like.


def _put_in(kind: str, name: str, maxsize: int, items: builtins.list[Any]) -> bool:
    """Put ``items`` in the queue: at the end of a LIFO queue's list, in order in a priority queue's."""
    sizes = _state(f"clusterio.{kind}queues")
    if sizes.setdefault(name, maxsize) != maxsize:
        raise ValueError(f"{name!r} is a queue of maxsize {sizes[name]}, not {maxsize}")
    q = List(_in_transaction, f"clusterio.{kind}queue:{name}")
    if maxsize > 0 and len(q) + len(items) > maxsize:
        return False
    if kind == "lifo":
        q.extend(items)
        return True
    values = q.copy()
    for item in items:
        at = bisect.bisect_right(values, item)  # items of one kind compare, as queue.PriorityQueue needs
        values.insert(at, item)
        q.insert(at, item)
    return True


def _take(kind: str, name: str) -> builtins.list[Any]:
    """[True, the item next out] or [False, None]: the last put of a LIFO queue, the lowest of a priority queue."""
    q = List(_in_transaction, f"clusterio.{kind}queue:{name}")
    if not len(q):
        return [False, None]
    return [True, q.pop(-1 if kind == "lifo" else 0)]


def _give_back(kind: str, name: str, item: Any) -> None:
    """Put ``item`` back where it came out: a get whose caller was gone when it returned."""
    q = List(_in_transaction, f"clusterio.{kind}queue:{name}")
    if kind == "lifo":
        q.append(item)
    else:
        q.insert(bisect.bisect_right(q.copy(), item), item)


class _KindQueue(Queue):
    _kind = ""

    def __init__(self, cluster: Getter, name: str, maxsize: int = 0):
        super().__init__(cluster, name, maxsize)
        self._items = List(cluster, f"clusterio.{self._kind}queue:{name}")
        put, take, give_back, kind = (
            Transaction(_put_in, cluster),
            Transaction(_take, cluster),
            Transaction(_give_back, cluster),
            self._kind,
        )
        self._put = lambda name, maxsize, items: put(kind, name, maxsize, items)  # type: ignore[assignment]
        self._get = lambda name: take(kind, name)  # type: ignore[assignment]
        self._unget = lambda name, item: give_back(kind, name, item)  # type: ignore[assignment]


class LifoQueue(_KindQueue):
    """A LIFO queue of JSON values shared by the cluster, as ``queue.LifoQueue``: ``get`` takes the last put."""

    _kind = "lifo"

    def __repr__(self) -> str:
        return f"clusterio.lifo_queue({self.name!r}, maxsize={self.maxsize})"


class PriorityQueue(_KindQueue):
    """A priority queue of JSON values shared by the cluster, as ``queue.PriorityQueue``: ``get`` takes the lowest.

    Items are compared as Python compares them, so they must be of one kind:
    numbers, strings, or lists such as ``[priority, data]`` whose ``data``
    compare too when priorities tie. A ``put`` of an item that cannot be
    compared with those in the queue raises ``TypeError`` and puts nothing.
    """

    _kind = "priority"

    def __repr__(self) -> str:
        return f"clusterio.priority_queue({self.name!r}, maxsize={self.maxsize})"


# Sets.


def _element_key(value: Any) -> str:
    """Equal elements, as Python counts them (1 == 1.0 == True), have one key; at the top level, not inside lists."""
    if isinstance(value, bool):
        value = int(value)
    elif isinstance(value, float) and value.is_integer():
        value = int(value)
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _set_keep(name: str, keys: builtins.list[str], keep: bool) -> None:
    """Remove the elements whose keys are in ``keys`` (keep=False), or all but those (keep=True)."""
    elements = Dict(_in_transaction, name)
    chosen = builtins.set(keys)
    for key in builtins.list(elements):
        if (key in chosen) != keep:
            del elements[key]


def _set_toggle(name: str, items: builtins.dict[str, Any]) -> None:
    """Remove the elements given that are in the set, and add those that are not."""
    elements = Dict(_in_transaction, name)
    for key, value in items.items():
        if key in elements:
            del elements[key]
        else:
            elements[key] = value


def _set_pop(name: str) -> builtins.list[Any]:
    """[True, an element, removed] or [False, None] if the set is empty."""
    elements = Dict(_in_transaction, name)
    for key in elements:
        return [True, elements.pop(key)]
    return [False, None]


class Set(MutableSet[Any]):
    """A set of JSON values shared by the cluster, as ``set``.

    Elements are equal as Python counts them: 1, 1.0 and True are one
    element. ``add``, ``discard``, ``remove``, ``pop`` and ``clear`` are each
    atomic. Operators such as ``|`` and ``&`` give a builtin ``set``.
    """

    def __init__(self, cluster: Getter, name: str):
        self._cluster = cluster
        self.name = _name(name)
        self._elements = Dict(cluster, f"clusterio.set:{name}")
        self._pop = Transaction(_set_pop, cluster)
        self._keep = Transaction(_set_keep, cluster)
        self._toggle = Transaction(_set_toggle, cluster)

    def __contains__(self, value: object) -> bool:
        try:
            return _element_key(value) in self._elements
        except TypeError:
            return False

    def __iter__(self) -> Iterator[Any]:
        return iter(builtins.list(self._elements.values()))

    def __len__(self) -> int:
        return len(self._elements)

    def add(self, value: Any) -> None:
        self._elements[_element_key(value)] = value

    def discard(self, value: Any) -> None:
        self._elements.pop(_element_key(value), None)

    def remove(self, value: Any) -> None:
        try:
            self._elements.pop(_element_key(value))
        except KeyError:
            raise KeyError(value) from None

    def pop(self) -> Any:
        found, value = self._pop(f"clusterio.set:{self.name}")
        if not found:
            raise KeyError("pop from an empty set")
        return value

    def clear(self) -> None:
        self._elements.clear()

    def update(self, *others: Iterable[Any]) -> None:
        self._elements.update({_element_key(v): v for other in others for v in other})

    # Each change of many elements is one step: no other node's change lands half-way.

    def difference_update(self, *others: Iterable[Any]) -> None:
        self._keep(self._elements.name, [_element_key(v) for other in others for v in other], False)

    def intersection_update(self, *others: Iterable[Any]) -> None:
        if not others:
            return
        keys = builtins.set.intersection(*({_element_key(v) for v in other} for other in others))
        self._keep(self._elements.name, sorted(keys), True)

    def symmetric_difference_update(self, other: Iterable[Any]) -> None:
        self._toggle(self._elements.name, {_element_key(v): v for v in other})

    def __ior__(self, other: AbstractSet[Any]) -> Set:  # type: ignore[override]
        self.update(other)
        return self

    def __isub__(self, other: AbstractSet[Any]) -> Set:  # type: ignore[override]
        self.difference_update(other)
        return self

    def __iand__(self, other: AbstractSet[Any]) -> Set:  # type: ignore[override]
        self.intersection_update(other)
        return self

    def __ixor__(self, other: AbstractSet[Any]) -> Set:  # type: ignore[override]
        self.symmetric_difference_update(other)
        return self

    def copy(self) -> builtins.set[Any]:
        """A builtin set of the elements, as of one read."""
        return builtins.set(self)

    def union(self, *others: Iterable[Any]) -> builtins.set[Any]:
        return self.copy().union(*others)

    def intersection(self, *others: Iterable[Any]) -> builtins.set[Any]:
        return self.copy().intersection(*others)

    def difference(self, *others: Iterable[Any]) -> builtins.set[Any]:
        return self.copy().difference(*others)

    def symmetric_difference(self, other: Iterable[Any]) -> builtins.set[Any]:
        return self.copy().symmetric_difference(other)

    def issubset(self, other: Iterable[Any]) -> bool:
        return self.copy().issubset(other)

    def issuperset(self, other: Iterable[Any]) -> bool:
        return self.copy().issuperset(other)

    @classmethod
    def _from_iterable(cls, it: Iterable[Any]) -> builtins.set[Any]:
        return builtins.set(it)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, (Set, builtins.set, frozenset)):
            return {_element_key(v) for v in self} == {_element_key(v) for v in other}
        return NotImplemented

    __hash__ = None  # type: ignore[assignment]

    def __repr__(self) -> str:
        return f"clusterio.set({self.name!r})"
