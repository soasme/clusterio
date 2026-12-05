"""Test a clusterio app: a cluster on this machine whose nodes a test can stop, restart and cut off.

    from clusterio.testing import TestCluster, use

    def test_orders_survive_the_leader():
        with TestCluster(3) as cluster:
            leader = cluster.leader()
            with use(leader):  # clusterio.dict and the rest use this node
                place_order("tea")
            cluster.crash(leader.node)
            assert cluster.leader().dict("orders")["tea"]

With pytest, the ``clusterio_node`` and ``clusterio_cluster`` fixtures make
these for a test; see ``clusterio.pytest_plugin``.
"""

from __future__ import annotations

import contextlib
import shutil
import socket
import string
import tempfile
import threading
import time
from collections.abc import Callable, Generator, Iterator
from pathlib import Path
from typing import Any

from . import cluster as cluster_module
from .cluster import Cluster

__all__ = ["TestCluster", "eventually", "free_ports", "use"]


def free_ports(n: int) -> list[int]:
    """``n`` ports of localhost free now, for nodes to listen on."""
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def eventually(check: Callable[[], object], timeout: float = 10.0, interval: float = 0.01) -> None:
    """Wait until ``check()`` is true; ``AssertionError`` if it is not within ``timeout`` seconds."""
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() >= deadline:
            raise AssertionError(f"not true within {timeout}s: {getattr(check, '__name__', check)}")
        time.sleep(interval)


@contextlib.contextmanager
def use(target: Cluster | TestCluster) -> Generator[Cluster]:
    """Make ``clusterio.dict``, ``clusterio.lock`` and the other module functions use ``target``, for a while.

    A node, or a ``TestCluster``: then its leader, and after the leader is
    stopped or crashed, the next. The node an app reaches through the module
    functions is made from the environment otherwise.
    """
    follow = target._current if isinstance(target, TestCluster) else lambda: target
    with cluster_module._default_lock:
        previous, cluster_module._using = cluster_module._using, follow
    try:
        yield follow()
    finally:
        with cluster_module._default_lock:
            cluster_module._using = previous


def _names(size: int) -> list[str]:
    return list(string.ascii_lowercase[:size]) if size <= 26 else [f"node{i}" for i in range(size)]


class TestCluster:
    """``size`` nodes on this machine, named a, b, c, …, on free ports of localhost.

    Their data is in ``data``, a temporary directory removed on ``close``
    unless given. Each node is a ``Cluster``: ``cluster["a"]``. A test can
    ``stop`` a node, as a process that exits; ``crash`` it, so that nothing it
    would say on leaving gets out; ``start`` it again with its data; and cut
    nodes off from each other with ``isolate`` and ``partition`` until ``heal``.
    """

    __test__ = False  # not a test class, for pytest

    def __init__(self, size: int = 3, data: str | Path | None = None, timeout: float = 5.0):
        if size < 1:
            raise ValueError("a cluster has one node or more")
        self._own = data is None
        self.data = Path(tempfile.mkdtemp(prefix="clusterio-test-") if data is None else data)
        self.timeout = timeout
        names = _names(size)
        self.peers = {n: f"127.0.0.1:{p}" for n, p in zip(names, free_ports(size), strict=True)}
        self.nodes: dict[str, Cluster] = {}
        self._cut: set[tuple[str, str]] = set()
        self._guard = threading.Lock()
        self._used: Cluster | None = None
        try:
            for name in names:
                self.start(name)
        except BaseException:
            self.close()
            raise

    def __getitem__(self, name: str) -> Cluster:
        return self.nodes[name]

    def __iter__(self) -> Iterator[Cluster]:
        return iter(list(self.nodes.values()))

    def __len__(self) -> int:
        return len(self.nodes)

    def leader(self, timeout: float = 10.0) -> Cluster:
        """The node that leads now, once one does and has applied every write completed before.

        So a read of it sees them: a leader just elected applies the last
        term's writes only once it commits one of its own. ``AssertionError``
        if there is no such leader within ``timeout``.
        """
        found: list[Cluster] = []

        def elected() -> bool:
            leaders = [n for n in self.nodes.values() if n.status()["role"] == "leader" and self._reaches(n.node)]
            for node in sorted(leaders, key=lambda n: n.status()["term"], reverse=True):
                try:
                    node.sync()
                except Exception:  # deposed meanwhile, or not yet able to commit: look again
                    continue
                if node.status()["role"] == "leader":
                    found[:] = [node]
                    return True
            return False

        eventually(elected, timeout)
        return found[0]

    def _current(self) -> Cluster:
        """The leader the module functions use: the last found, while it runs; else the leader now."""
        current = self._used
        if current is None or self.nodes.get(current.node) is not current:
            current = self._used = self.leader()
        return current

    def followers(self) -> list[Cluster]:
        leader = self.leader()
        return [n for n in self.nodes.values() if n is not leader]

    def sync(self) -> None:
        """Make each running node apply every write completed before; a node cut off waits for the majority."""
        for node in list(self.nodes.values()):
            node.sync()

    # Nodes coming and going.

    def start(self, name: str) -> Cluster:
        """Start node ``name``, or start it again with its data."""
        if name not in self.peers:
            raise KeyError(name)
        if name in self.nodes:
            raise RuntimeError(f"node {name} is running")
        node = Cluster(node=name, peers=self.peers, data=self.data / name, timeout=self.timeout)
        self._wrap(node)
        self.nodes[name] = node
        return node

    def stop(self, name: str) -> None:
        """Stop node ``name`` as a process that exits does: a leader tells the others what it committed."""
        self.nodes.pop(name).close()

    def crash(self, name: str) -> None:
        """Stop node ``name`` as a process that dies does: what it would say on leaving never gets out."""
        node = self.nodes.pop(name)
        self.isolate(name)
        try:
            node.close()
        finally:
            with self._guard:
                self._cut = {c for c in self._cut if name not in c}

    def close(self) -> None:
        for name in list(self.nodes):
            with contextlib.suppress(Exception):
                self.stop(name)
        if self._own:
            shutil.rmtree(self.data, ignore_errors=True)

    def __enter__(self) -> TestCluster:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # The network.

    def isolate(self, name: str) -> None:
        """Cut node ``name`` off from every other, both ways."""
        with self._guard:
            self._cut |= {(name, b) for b in self.peers} | {(b, name) for b in self.peers}

    def partition(self, *groups: list[str] | set[str] | tuple[str, ...]) -> None:
        """Let messages through only within each group: ``partition(["a"], ["b", "c"])``. A node in none is cut off."""
        side = {n: i for i, group in enumerate(groups) for n in group}
        with self._guard:
            self._cut = {
                (a, b) for a in self.peers for b in self.peers if a != b and (a not in side or side[a] != side.get(b))
            }

    def heal(self) -> None:
        """Let every message through again."""
        with self._guard:
            self._cut = set()

    def _reaches(self, name: str) -> bool:
        """Whether ``name`` reaches a majority, itself counted: a leader cut off from it is a leader no more."""
        with self._guard:
            reached = sum((name, b) not in self._cut for b in self.peers if b != name and b in self.nodes)
        return 2 * (reached + 1) > len(self.peers)

    def _wrap(self, node: Cluster) -> None:
        transport = node.transport
        if transport is None:
            return
        send = transport.send

        def through(message: dict[str, Any]) -> None:
            with self._guard:
                if (node.node, message["dest"]) in self._cut:
                    return
            send(message)

        transport.send = through  # type: ignore[method-assign]

    def __repr__(self) -> str:
        return f"TestCluster({', '.join(self.peers)})"
