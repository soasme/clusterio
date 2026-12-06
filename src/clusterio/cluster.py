"""A Cluster: this process's node, run on a background thread, and the API on it."""

from __future__ import annotations

import asyncio
import atexit
import builtins
import concurrent.futures
import contextlib
import itertools
import logging
import os
import secrets
import sqlite3
import threading
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, ParamSpec, TypeVar

from . import store
from .coordination import (
    Barrier,
    BoundedSemaphore,
    Condition,
    Event,
    LifoQueue,
    Lock,
    PriorityQueue,
    Queue,
    RLock,
    Semaphore,
    Set,
    _state,
)
from .data import Dict, File, List, Transaction, open_file
from .net import Transport, fingerprint
from .replica import Replica, Snapshot
from .store import Store, dumps
from .structures import Count, Counter, Deque

if TYPE_CHECKING:
    from .aio import API
    from .futures import Executor
    from .schedule import Scheduler

log = logging.getLogger("clusterio")

P = ParamSpec("P")
R = TypeVar("R")

TICK = 0.01
RETRY = 0.5
MAX_ENTRY = 64 * 2**20  # bytes in one write's entry: it must fit a frame, escaped


class Unavailable(TimeoutError):
    """A write was not applied in time: no majority could be reached. It may still be applied later."""


FOLLOWERS = "clusterio.followers"  # name -> address: nodes that get the log, and neither vote nor count


def _follow(name: str, address: str) -> None:
    _state(FOLLOWERS)[name] = address


def _unfollow(name: str) -> bool:
    followers = _state(FOLLOWERS)
    return followers.pop(name, None) is not None


def check_name(name: object) -> None:
    if not isinstance(name, str) or not name or any(c in name for c in ",=") or not name.isprintable():
        raise ValueError(f"a node's name is a printable str without ',' or '=', not {name!r}")


def parse_peers(text: str) -> dict[str, str]:
    """``a=10.0.0.1:7000,b=10.0.0.2:7000`` as a dict."""
    peers = {}
    for item in text.split(","):
        name, sep, address = item.strip().partition("=")
        if not sep or not name or not address:
            raise ValueError(f"CLUSTERIO_PEERS: expected name=host:port, got {item!r}")
        peers[name] = address
    return peers


def check_address(name: str, address: str) -> None:
    """Refuse an address a node could not listen on or be reached at, now rather than as it starts or connects."""
    if not isinstance(address, str):
        raise TypeError(f"peer {name!r}: an address is a str, not {type(address).__name__}")
    host, sep, port = address.rpartition(":")
    if not sep or not host.strip("[]") or not (port.isascii() and port.isdigit()) or not 1 <= int(port) <= 65535:
        raise ValueError(f"peer {name!r}: expected host:port, with a port from 1 to 65535, got {address!r}")


class Cluster:
    """This process's node of a cluster.

    An argument left out falls back to ``CLUSTERIO_NODE``, ``CLUSTERIO_PEERS``,
    ``CLUSTERIO_DATA`` and ``CLUSTERIO_JOIN``; with none, the cluster is this
    node alone. With ``join``, the node joins a running cluster, whose
    members ``peers`` names, once one of them adds it with ``add_member``.
    """

    def __init__(
        self,
        node: str | None = None,
        peers: Mapping[str, str] | None = None,
        data: str | os.PathLike[str] | None = None,
        timeout: float = 5.0,
        join: bool | None = None,
    ):
        self.node = node or os.environ.get("CLUSTERIO_NODE") or "local"
        self.join = join if join is not None else os.environ.get("CLUSTERIO_JOIN", "") not in ("", "0", "false")
        env_peers = os.environ.get("CLUSTERIO_PEERS")
        self.peers = dict(peers) if peers is not None else parse_peers(env_peers) if env_peers else {self.node: ""}
        if self.node not in self.peers:
            raise ValueError(f"node {self.node!r} is not one of the peers {sorted(self.peers)}")
        if self.peers != {self.node: ""}:  # but this node alone, as when nothing is configured, has no address
            for name, address in self.peers.items():
                check_address(name, address)
        elif self.join:
            raise ValueError(f"node {self.node!r} cannot join a cluster with no peers configured")
        self.data = Path(data or os.environ.get("CLUSTERIO_DATA") or Path(".clusterio") / self.node)
        self.timeout = timeout
        self.data.mkdir(parents=True, exist_ok=True)
        self.path = str(self.data / "clusterio.db")
        self._lock = _lock_data(self.data)  # released by the node's thread as it ends

        self._boot = secrets.token_hex(6)
        self._seq = itertools.count()
        # Writes not applied yet: entry, future, when to send again, and the term this node appended it in as leader.
        self._pending: dict[str, tuple[str, concurrent.futures.Future[Any], float, int | None]] = {}
        # Read-only connections not in use; a read takes one or opens one, and gives it back, or closes it if the
        # node closed meanwhile, so no connection is closed while another thread reads with it.
        self._readers: builtins.list[sqlite3.Connection] = []
        self._halted = False  # stopped applying the log: it still stores and votes
        self._failed = False  # stopped taking part in Raft at all, after a failed step
        self._removed = False  # a member told it it was removed, which it never applies itself
        self._snapshotting = False  # a snapshot is being made, on a thread of its own
        self._closed = False
        self._watchers: builtins.set[Callable[[], None]] = builtins.set()  # called after each apply, and on close
        self._writes: builtins.set[concurrent.futures.Future[Any]] = builtins.set()  # writes waiting, failed on close
        self._writes_lock = threading.Lock()
        self._changed = threading.Condition()  # notified after each batch of entries is applied
        self._version = 0
        self._loop = asyncio.new_event_loop()
        self._started: concurrent.futures.Future[None] = concurrent.futures.Future()
        self._thread = threading.Thread(target=self._run, name=f"clusterio-{self.node}", daemon=True)
        self._thread.start()
        self._started.result()
        from .schedule import _runner

        _runner(self)  # every node runs the jobs the leader gives it

    # The API.

    def dict(self, name: str) -> Dict:
        return Dict(self._self, name)

    def list(self, name: str) -> List:
        return List(self._self, name)

    def open(self, path: str, mode: str = "r", encoding: str | None = None) -> File:
        return open_file(self._self, path, mode, encoding)

    def listdir(self, path: str = "") -> builtins.list[str]:
        return self.read(store.file_names, path)

    def remove(self, path: str) -> None:
        self.write("file_remove", path)

    def transaction(self, fn: Callable[P, R]) -> Transaction[P, R]:
        return Transaction(fn, self._self)

    def lock(self, name: str, ttl: float = 10.0) -> Lock:
        return Lock(self._self, name, ttl)

    def semaphore(self, name: str, value: int = 1, ttl: float = 10.0) -> Semaphore:
        return Semaphore(self._self, name, value, ttl)

    def rlock(self, name: str, ttl: float = 10.0) -> RLock:
        return RLock(self._self, name, ttl)

    def condition(self, name: str, lock: Lock | RLock | None = None, ttl: float = 10.0) -> Condition:
        return Condition(self._self, name, lock, ttl)

    def bounded_semaphore(self, name: str, value: int = 1, ttl: float = 10.0) -> BoundedSemaphore:
        return BoundedSemaphore(self._self, name, value, ttl)

    def event(self, name: str) -> Event:
        return Event(self._self, name)

    def barrier(self, name: str, parties: int, timeout: float | None = None) -> Barrier:
        return Barrier(self._self, name, parties, timeout)

    def queue(self, name: str, maxsize: int = 0) -> Queue:
        return Queue(self._self, name, maxsize)

    def lifo_queue(self, name: str, maxsize: int = 0) -> LifoQueue:
        return LifoQueue(self._self, name, maxsize)

    def priority_queue(self, name: str, maxsize: int = 0) -> PriorityQueue:
        return PriorityQueue(self._self, name, maxsize)

    def set(self, name: str) -> Set:
        return Set(self._self, name)

    def counter(self, name: str) -> Counter:
        return Counter(self._self, name)

    def count(self, name: str, start: int | float = 0, step: int | float = 1) -> Count:
        return Count(self._self, name, start, step)

    def deque(self, name: str, maxlen: int | None = None) -> Deque:
        return Deque(self._self, name, maxlen)

    def executor(self, name: str = "default", max_workers: int | None = None, *, retries: int = 0) -> Executor:
        """This node's workers for the executor ``name``, as ``ThreadPoolExecutor``. See ``clusterio.futures``."""
        from .futures import Executor

        return Executor(self._self, name, max_workers, retries=retries)

    def now(self) -> float:
        return now()

    def sync(self) -> None:
        """Wait until this node has applied every write that completed before the call.

        Reads are local, and may lag writes made through other nodes; a read
        after ``sync()`` sees them, as a read of the leader would. Costs one
        write's round trip. Raises ``Unavailable`` without a majority.
        """
        self.write("noop")

    def wait_for(self, predicate: Callable[[], object], timeout: float | None = None) -> bool:
        """Block until ``predicate()`` is true of this node's copy; False if ``timeout`` passes first.

        The predicate runs now and again each time this node applies entries.
        """
        if store.applying() is not None:
            raise RuntimeError("a transaction cannot wait: it would stop the log it waits on")
        if timeout is not None and timeout != timeout:
            raise ValueError("Invalid value NaN (not a number)")  # as threading says it
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self._check_open()
            with self._changed:
                seen = self._version
            if predicate():
                return True
            with self._changed:
                while self._version == seen and not (self._closed or self._halted):
                    remaining = None if deadline is None else deadline - time.monotonic()
                    if remaining is not None and remaining <= 0:
                        return False
                    self._changed.wait(remaining)

    def _self(self) -> Cluster:
        return self

    def status(self) -> builtins.dict[str, Any]:
        """What this node knows of itself and the cluster, taken between two of its steps.

        ``role`` is ``leader``, ``candidate`` or ``follower``; ``commit_index``
        is how many entries this node knows committed, and ``applied`` how
        many it has applied; ``log_length`` is the index of its last entry,
        and ``snapshot_index`` that of the last one compacted into its
        snapshot, which the log no longer holds. On a leader, ``heard`` gives the seconds since
        each peer last answered. ``halted`` is True once the node has
        stopped applying the log (it still stores and votes), and ``failed``
        once it has stopped altogether; each after an error it logged. ``removed`` is True once this node
        was removed from the members: a node removed by another never applies the change, so a member tells it.
        """
        if store.applying() is not None:
            raise RuntimeError("a transaction cannot read status(): it differs from node to node")

        def snapshot() -> builtins.dict[str, Any]:
            now = time.monotonic()
            r = self.raft
            return {
                "node": self.node,
                "peers": sorted(self.peers),
                "members": sorted(r.members),
                "followers": sorted(n for n in self._followers if n not in r.members),
                "role": r.role,
                "term": r.term,
                "leader": r.leader,
                "commit_index": r.commit_index,
                "applied": r.applied,
                "log_length": r.last_index,
                "snapshot_index": r.base_index,
                "heard": {p: round(now - t, 3) for p, t in sorted(r.heard.items())} if r.role == "leader" else {},
                "halted": self._halted,
                "failed": self._failed,
                "closed": self._closed,
                "removed": self._removed or self.node in store.removed(self.store.conn),
            }

        if not self._loop.is_running() or threading.current_thread() is self._thread:  # nothing changes it meanwhile
            return snapshot()
        future: concurrent.futures.Future[builtins.dict[str, Any]] = concurrent.futures.Future()
        self._loop.call_soon_threadsafe(lambda: future.set_result(snapshot()))
        return future.result(self.timeout)

    @property
    def scheduler(self) -> Scheduler:
        """The jobs of the cluster, as the schedule library's ``Scheduler``. See ``clusterio.schedule``."""
        from .schedule import Scheduler

        return Scheduler(self._self)

    @property
    def aio(self) -> API:
        """The asyncio functions of ``clusterio.aio``, on this node."""
        from .aio import API

        return API(self._self)

    @property
    def leader(self) -> str | None:
        """The node this node follows, or None during an election."""
        return self.raft.leader

    def close(self) -> None:
        """Leave the cluster. Calls waiting on this node, and any later, raise ``RuntimeError``."""
        if self._loop.is_running():
            self._loop.call_soon_threadsafe(self._farewell)
            self._loop.call_soon_threadsafe(self._loop.stop)
            self._thread.join()
        with self._writes_lock:
            self._closed = True
            writes, self._writes = self._writes, builtins.set()
            readers, self._readers = self._readers, []
        for conn in readers:  # those not in use; one in use is closed by its reader as it gives it back
            conn.close()
        for future in writes:
            if not future.done():
                future.set_exception(RuntimeError(f"node {self.node} is closed"))
        self._wake()

    def _check_open(self) -> None:
        if threading.current_thread() is self._thread:
            # Code run by the node itself, such as a file's finalizer when the collector runs here: waiting on the
            # node from its own thread would wait forever.
            raise RuntimeError(f"node {self.node}'s own thread cannot wait on the node")
        if self._closed:
            raise RuntimeError(f"node {self.node} is closed")
        if self._halted:
            raise RuntimeError(f"node {self.node} stopped applying the log; see its log for why")

    def __enter__(self) -> Cluster:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return f"<Cluster node={self.node!r} peers={sorted(self.peers)} data={str(self.data)!r}>"

    # Reads and writes, for Dict, List and File.

    def read(self, query: Callable[..., Any], *args: Any) -> Any:
        """Run a read query on this node's copy, or on the transaction being applied."""
        current = store.applying()
        if current is not None:
            return query(current[0], *args)
        if self._closed:
            raise RuntimeError(f"node {self.node} is closed")
        with self._writes_lock:
            conn = self._readers.pop() if self._readers else None
        if conn is None:
            conn = store.connect(self.path, readonly=True)
        try:
            return query(conn, *args)
        finally:
            with self._writes_lock:
                if self._closed:
                    conn.close()
                else:
                    self._readers.append(conn)

    def add_member(self, name: str, address: str) -> None:
        """Add the node ``name``, at ``address``, to the cluster, and wait until this node applies the change.

        Start the new node first, with ``join`` (``CLUSTERIO_JOIN=1``) and every member in its peers; the
        leader sends it the log, or a snapshot. Members are added one at a time: a change waits for the last
        to be committed. ``Unavailable`` if it was not applied in time, as of any write; it may be later.
        Two members added at once from different nodes: the leader takes one, and the other, which would
        drop it, is never applied, and raises ``Unavailable`` once the time is up. Call it again.
        Adding a member already added, at the same address, does nothing.
        """
        check_name(name)
        check_address(name, address)
        config = self._configuration()
        if name in config:
            if config[name] == address:
                return
            raise ValueError(f"{name!r} is a member already, at {config[name]}")
        self.write("members", {**config, name: address})

    def remove_member(self, name: str) -> None:
        """Remove the member ``name`` from the cluster, and wait until this node applies the change.

        As adding one, one at a time. A leader that removes itself leads until the change commits, then
        another is elected. A removed node is sent nothing more, and does not hear it was removed: it stands
        for election, and no member that hears from a leader takes its elections up. Stop it. To bring it back, start it from new data
        and add it again. Removing a node that is not a member does
        nothing; the last member cannot be removed.
        """
        check_name(name)
        config = self._configuration()
        if name not in config:
            return
        if len(config) == 1:
            raise ValueError(f"{name!r} is the last member: a cluster keeps one")
        self.write("members", {n: a for n, a in config.items() if n != name})

    def add_follower(self, name: str, address: str) -> None:
        """Send the log to the node ``name``, at ``address``, which neither votes nor counts in a majority.

        Start it first, as a node that joins (``join=True``). It serves reads of its copy of the data, and
        forwards writes to the leader, as any node; it never stands for election. ``add_member`` makes it a
        member; ``remove_follower`` stops sending to it.
        """
        check_name(name)
        check_address(name, address)
        config = self._configuration()
        if name in config:
            raise ValueError(f"{name!r} is a member: a member gets the log already")
        Transaction(_follow, self._self)(name, address)

    def remove_follower(self, name: str) -> None:
        """Stop sending the log to the follower ``name``. Removing a node that is not a follower does nothing."""
        check_name(name)
        Transaction(_unfollow, self._self)(name)

    def _configuration(self) -> builtins.dict[str, str]:
        """The members and their addresses, as a change of them starts from; only on a member with an address."""
        if self.transport is None:
            raise RuntimeError(f"node {self.node} has no address: configure its peers to change members")
        config = self._on_loop(self.raft.addresses)
        if not config:
            raise RuntimeError(f"node {self.node} is not a member yet: change members from a member")
        return config

    def _on_loop(self, fn: Callable[[], R]) -> R:
        """``fn()``, called on the node's thread, where the node's state changes."""
        self._check_open()
        if threading.current_thread() is self._thread:
            return fn()
        future: concurrent.futures.Future[R] = concurrent.futures.Future()

        def call() -> None:
            try:
                future.set_result(fn())
            except BaseException as e:
                future.set_exception(e)

        self._loop.call_soon_threadsafe(call)
        return future.result(self.timeout)

    def write(self, op: str, *args: Any) -> Any:
        """Append an operation to the log and wait until this node applies it."""
        current = store.applying()
        if current is not None:
            return store.OPS[op](current[0], *args)
        self._check_open()
        rid = f"{self.node}:{self._boot}:{next(self._seq)}"
        entry = dumps({"id": rid, "now": time.time(), "op": [op, *args]}, store.ENTRY_DEPTH)
        size = store.utf8_size(entry)
        if size > MAX_ENTRY:
            raise ValueError(f"a write of {size} bytes is over clusterio's limit of {MAX_ENTRY} bytes")
        future: concurrent.futures.Future[Any] = concurrent.futures.Future()
        with self._writes_lock:
            self._writes.add(future)
        try:
            try:
                self._loop.call_soon_threadsafe(self._submit, rid, entry, future)
            except RuntimeError:  # the loop closed after the check above
                raise RuntimeError(f"node {self.node} is closed") from None
            if self._closed:  # closed between the check and the add: close may have missed this write
                raise RuntimeError(f"node {self.node} is closed")
            try:
                applied: store.Applied = future.result(self.timeout)
            except concurrent.futures.TimeoutError:
                with contextlib.suppress(RuntimeError):
                    self._loop.call_soon_threadsafe(self._pending.pop, rid, None)
                raise Unavailable(f"write not applied within {self.timeout}s; leader: {self.raft.leader}") from None
        finally:
            with self._writes_lock:
                self._writes.discard(future)
        if applied.error:
            store.raise_error(applied.error)
        return applied.value

    # The node's thread.

    def _run(self) -> None:
        asyncio.set_event_loop(self._loop)
        try:
            self.store = Store(self.path)
            first = self.store.claim(self.node, self.peers, fingerprint(self.peers), self.join)
            self.raft = Replica(self.node, first, self.store)
            self._members = self.raft.members
            self._followers: builtins.dict[str, str] = {}
            self.transport: Transport | None = None
            if self.peers != {self.node: ""}:  # a node with an address: it may have peers, or be given some
                cluster = self.store.meta("cluster")
                addresses = {**self.raft.addresses(), **self.peers}  # configured here, an address may have moved
                self.transport = Transport(self.node, addresses, self._deliver, cluster, self.store.adopt)
                self._loop.run_until_complete(self.transport.start())
            self._send(self.raft.start(time.monotonic()))
            self._apply()
            self._sync_followers()
            ticker = self._loop.create_task(self._tick())
        except BaseException as e:  # release what was taken, so a failed start leaves nothing behind
            transport = getattr(self, "transport", None)
            if transport is not None:
                with contextlib.suppress(Exception):
                    self._loop.run_until_complete(transport.stop())
            if getattr(self, "store", None) is not None:
                self.store.close()
            self._loop.close()
            self._lock.close()
            self._started.set_exception(e)
            return
        self._started.set_result(None)
        try:
            self._loop.run_forever()
        finally:
            ticker.cancel()
            if self.transport:
                self._loop.run_until_complete(self.transport.stop())
            self._loop.run_until_complete(self._loop.shutdown_asyncgens())
            self._loop.close()
            self.raft.close()
            self.store.close()
            self._lock.close()

    async def _tick(self) -> None:
        while True:
            await asyncio.sleep(TICK)
            now = time.monotonic()
            if self._failed:
                continue
            try:
                self._send(self.raft.tick(now))
                for rid, (entry, future, due, appended) in list(self._pending.items()):
                    if future.done():
                        del self._pending[rid]
                    elif now >= due and not (self.raft.role == "leader" and appended == self.raft.term):
                        self._forward(rid, entry, future)
                self._apply()
            except Exception:
                log.exception("node %s stopped: its clock failed", self.node)
                self._failed = self._halted = True

    def _farewell(self) -> None:
        """A leader that leaves tells every peer how far the log is committed."""
        self._send(self.raft.heartbeat())

    def _deliver(self, message: builtins.dict[str, Any]) -> None:
        if self._failed:
            return
        try:
            self._receive(message)
        except Exception:
            # A bug, not a bad message: those are dropped. Stop this node rather than run on from a half-made step.
            log.exception("node %s stopped: it failed to take a message", self.node)
            self._failed = self._halted = True

    def _receive(self, message: builtins.dict[str, Any]) -> None:
        source = message.get("source")
        if message.get("type") == "removed":
            index = message.get("index")
            if type(index) is int and self._member_since() < index:
                self._removed = True
            return
        if type(source) is str and source not in self.raft.members and source not in self._followers:
            index = store.removed(self.store.conn).get(source)
            if index is not None and self.transport:  # it was removed, and has not heard: tell it
                self.transport.send(
                    {"type": "removed", "term": self.raft.term, "source": self.node, "dest": source, "index": index}
                )
        if message.get("type") == "forward":
            entry = message.get("entry")
            known = source in self.peers or source in self.raft.members or source in self._followers
            if type(entry) is str and known and store.parse_entry(entry) is not None:
                self._send(self.raft.propose([entry]) or [])
        else:
            leader, applied = self.raft.leader, self.raft.applied
            self._send(self.raft.receive(message))
            if self.raft.applied != applied:  # a snapshot replaced the state: wake whoever waits on it
                self._sync_followers()
                self._wake()
            if self.raft.leader is not None and self.raft.leader != leader:
                # A new leader: send it the writes that had nowhere to go.
                for rid, (entry, future, _, _) in list(self._pending.items()):
                    if not future.done():
                        self._forward(rid, entry, future)
        self._apply()

    def _member_since(self) -> int:
        """The index of the newest configuration this node holds that names it: -1 if none does."""
        n = self.raft.node
        for i in range(len(n.configs) - 1, -1, -1):
            if self.node in n.configs[i]:
                return n.base_index + 1 + i
        if self.node in n.base_config:
            return n.base_index
        return 0 if self.node in n.members and not n.base_config else -1

    def _submit(self, rid: str, entry: str, future: concurrent.futures.Future[Any]) -> None:
        self._forward(rid, entry, future)
        self._apply()

    def _forward(self, rid: str, entry: str, future: concurrent.futures.Future[Any]) -> None:
        """Send an entry to the leader, or append it if this node leads; try again after RETRY."""
        out = self.raft.propose([entry])
        self._pending[rid] = (entry, future, time.monotonic() + RETRY, self.raft.term if out is not None else None)
        if out is not None:
            self._send(out)
        elif self.raft.leader and self.transport:
            self.transport.send(
                {
                    "type": "forward",
                    "term": self.raft.term,
                    "source": self.node,
                    "dest": self.raft.leader,
                    "entry": entry,
                }
            )

    def _send(self, messages: builtins.list[builtins.dict[str, Any]]) -> None:
        if self.transport and self.raft.members != self._members:  # a member added: send to it from now on
            self._members = self.raft.members
            for name, address in self.raft.addresses().items():
                if name not in self.peers:
                    self.transport.add(name, address)
        if self.transport:
            for m in messages:
                self.transport.send(m)
        if self.raft.wanted and not self._snapshotting:
            self._make_snapshot()

    def _make_snapshot(self) -> None:
        """Copy the store for the peers that need a snapshot, on a thread: a large store takes a while."""
        self._snapshotting = True
        raft = self.raft

        def make() -> None:
            try:
                made: Snapshot | None = raft.make_snapshot()
            except Exception:
                log.exception("node %s could not make a snapshot", self.node)
                made = None

            def done() -> None:
                self._snapshotting = False
                if made is not None and not self._failed:
                    self._send(raft.snapshot_made(made))

            with contextlib.suppress(RuntimeError):  # the loop closed: the node is gone
                self._loop.call_soon_threadsafe(done)

        threading.Thread(target=make, name=f"clusterio-snapshot-{self.node}", daemon=True).start()

    def _apply(self) -> None:
        entries = self.raft.committed()
        if not entries or self._halted:
            return
        try:
            results = self.store.apply(self.raft.applied + 1, entries)
        except (store.Missing, sqlite3.Error):
            log.exception("node %s stopped applying the log at index %d", self.node, self.raft.applied + 1)
            self._halted = True
            return
        self.raft.applied += len(entries)
        self._sync_followers()
        self.raft.compact()
        for result in results:
            pending = self._pending.pop(result.id, None) if result.id else None
            if pending:
                pending[1].set_result(result)
        self._wake()

    def _sync_followers(self) -> None:
        """Send the log to the followers the data names, as this node applies them; only a leader sends any."""
        followers = builtins.dict(store.dict_items(self.store.conn, FOLLOWERS))
        if followers == self._followers:
            return
        self._followers = followers
        if self.transport:
            for name, address in followers.items():
                if name not in self.peers:
                    self.transport.add(name, address)
        self._send(self.raft.set_learners(followers))

    def _wake(self) -> None:
        with self._changed:
            self._version += 1
            self._changed.notify_all()
            watchers = builtins.list(self._watchers)
        for watcher in watchers:
            watcher()

    def _watch(self, watcher: Callable[[], None]) -> None:
        """Call ``watcher``, from the node's thread, each time it applies entries, and when it closes."""
        with self._changed:
            self._watchers.add(watcher)

    def _unwatch(self, watcher: Callable[[], None]) -> None:
        with self._changed:
            self._watchers.discard(watcher)


_default: Cluster | None = None
_default_lock = threading.Lock()
_using: Callable[[], Cluster] | None = None  # in a test, what picks the node: clusterio.testing.use


def default() -> Cluster:
    """The cluster the module functions use, made from the environment on first use."""
    global _default
    using = _using
    if using is not None:
        return using()
    with _default_lock:
        if _default is None:
            _default = Cluster()
            atexit.register(_default.close)  # leave gracefully: a leader tells its peers what it committed
        return _default


def _lock_data(data: Path) -> IO[str]:
    """Hold ``data`` for this node: two running nodes on one node's data would vote twice in a term."""
    lock = open(data / "clusterio.lock", "a")  # noqa: SIM115  # held open for the node's life
    try:
        import fcntl
    except ImportError:  # Windows: not locked
        return lock
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        lock.close()
        raise RuntimeError(f"{data} is in use by a running node: a node's data serves one running node") from None
    return lock


def now() -> float:
    """The time: inside a transaction, the time its entry was made, the same on every node."""
    current = store.applying()
    return current[1] if current is not None else time.time()
