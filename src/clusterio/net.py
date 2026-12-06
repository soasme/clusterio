"""Messages between nodes: length-prefixed JSON frames over TCP.

Each node dials every peer and sends on that connection; it reads on the
connections peers dial to it. A message waits, in a queue bounded in frames
and bytes, while its peer is being dialled; messages to a peer that cannot
be reached are dropped when the queue is full or the connection breaks:
Raft sends again.

Every frame carries the cluster's name: a fingerprint of its first
configuration, every node's name and address. A node refuses frames from a
node of another cluster, which would count a majority otherwise, and says so
in its log. A node joining a running cluster takes the name from the first
frame it receives: its leader's.

Every frame carries its sender's address too. A node learns a member's
address from the entry that added it; one behind that entry hears from the
new member, perhaps its leader, and answers it at the address its frames
give, or it could never catch up.
"""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import json
import logging
import socket
import struct
from collections.abc import Callable
from typing import Any

from .store import dumps

QUEUE = 10_000  # frames waiting for one peer, at most
QUEUE_BYTES = 64 * 2**20  # and their bytes, at most: a peer down for long must not fill memory
MAX_FRAME = 256 * 2**20  # bytes; a larger frame closes the connection
RETRY = 0.02
DRAIN = 0.5
STALL = 5.0  # seconds a peer may take to take a write before its connection is dropped and dialled again
HEADER = struct.Struct(">I")

log = logging.getLogger("clusterio")


def fingerprint(addresses: dict[str, str]) -> str:
    """Names the configuration: two nodes with the same fingerprint count the same majority."""
    return hashlib.sha256(dumps(sorted(addresses.items())).encode()).hexdigest()[:16]


def split_address(address: str) -> tuple[str, int]:
    host, _, port = address.rpartition(":")
    return host.strip("[]") or "0.0.0.0", int(port)


class Transport:
    def __init__(
        self,
        me: str,
        addresses: dict[str, str],
        deliver: Callable[[dict[str, Any]], None],
        cluster: str | None = None,
        adopt: Callable[[str], None] | None = None,
    ):
        """``cluster`` names the cluster; None for a joining node, which calls ``adopt`` once it learns it."""
        self.me = me
        self.addresses = dict(addresses)
        self.deliver = deliver
        self.adopt = adopt
        self.queues: dict[str, asyncio.Queue[bytes]] = {}
        self.queued: dict[str, int] = {}  # bytes in each peer's queue
        self.tasks: set[asyncio.Task[Any]] = set()
        self.server: asyncio.Server | None = None
        self.cluster = cluster if cluster is not None or adopt is not None else fingerprint(addresses)

    async def start(self) -> None:
        host, port = split_address(self.addresses[self.me])
        self.server = await asyncio.start_server(self._serve, host, port)
        for peer in list(self.addresses):
            self._connect(peer)

    def add(self, peer: str, address: str) -> None:
        """Send to ``peer`` at ``address`` from now on: a member added, or one that moved."""
        if self.addresses.get(peer) == address:
            return
        self.addresses[peer] = address  # its dialler reads it at its next attempt
        if self.server is not None:
            self._connect(peer)

    def _connect(self, peer: str) -> None:
        if peer != self.me and peer not in self.queues:
            self.queues[peer] = asyncio.Queue(QUEUE)
            self.queued[peer] = 0
            self.tasks.add(asyncio.create_task(self._dial(peer)))

    async def stop(self) -> None:
        """Send what is queued, for up to DRAIN seconds, then close every connection."""
        deadline = asyncio.get_running_loop().time() + DRAIN
        while any(not q.empty() for q in self.queues.values()) and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.005)
        if self.server:
            self.server.close()
        await asyncio.sleep(0)  # a connection accepted as the server closed: let its task start, to cancel it
        while self.tasks:
            tasks = list(self.tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.tasks.difference_update(tasks)

    def send(self, message: dict[str, Any]) -> None:
        peer = message["dest"]
        if peer not in self.queues or self.cluster is None:
            return  # a node with no address known, or not yet in a cluster: dropped, as the network may
        frame = dumps({**message, "cluster": self.cluster, "address": self.addresses[self.me]}).encode()
        if self.queued[peer] + len(frame) > QUEUE_BYTES:
            return  # dropped: Raft sends again
        with contextlib.suppress(asyncio.QueueFull):
            self.queues[peer].put_nowait(HEADER.pack(len(frame)) + frame)
            self.queued[peer] += HEADER.size + len(frame)

    def _take(self, peer: str, frame: bytes) -> bytes:
        self.queued[peer] -= len(frame)
        return frame

    async def _dial(self, peer: str) -> None:
        """Send ``peer`` its queue, over a connection dialled again whenever it closes or stalls.

        The peer never writes on it: a read that returns means it closed, as a node that stopped does. Its
        address is read at each dial, so a peer back at another, as a pod at a new IP, is reached there; a
        connection to an address gone takes writes without an answer, so a write that stalls drops it too.
        """
        queue = self.queues[peer]
        while True:
            try:
                reader, writer = await asyncio.open_connection(*split_address(self.addresses[peer]))
            except OSError:
                await asyncio.sleep(RETRY)  # keep what is queued: Raft takes late messages
                continue
            _nodelay(writer)
            closed = asyncio.ensure_future(reader.read(1))
            get: asyncio.Future[bytes] | None = None
            try:
                while True:
                    get = asyncio.ensure_future(queue.get())
                    await asyncio.wait({get, closed}, return_when=asyncio.FIRST_COMPLETED)
                    if not get.done():
                        raise ConnectionResetError("the peer closed the connection")
                    writer.write(self._take(peer, get.result()))
                    get = None
                    while not queue.empty():
                        writer.write(self._take(peer, queue.get_nowait()))
                    drained = asyncio.ensure_future(writer.drain())  # not wait_for: on 3.10 it may eat a cancel
                    try:
                        await asyncio.wait({drained, closed}, timeout=STALL, return_when=asyncio.FIRST_COMPLETED)
                    finally:
                        drained.cancel()
                    if not drained.done() or drained.cancelled():
                        raise ConnectionResetError("the peer closed the connection, or took no writes")
                    drained.result()
            except (OSError, asyncio.IncompleteReadError):
                while not queue.empty():
                    self._take(peer, queue.get_nowait())
            finally:
                if get is not None:
                    get.cancel()
                closed.cancel()
                writer.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        _nodelay(writer)
        try:
            while True:
                (size,) = HEADER.unpack(await reader.readexactly(HEADER.size))
                if size > MAX_FRAME:
                    log.warning("node %s closed a connection that sent a frame of %d bytes", self.me, size)
                    return
                message = json.loads(await reader.readexactly(size))
                if not isinstance(message, dict):
                    continue
                if self.cluster is None and isinstance(message.get("cluster"), str) and self.adopt is not None:
                    self.cluster = message["cluster"]  # joining: the cluster that added this node
                    self.adopt(self.cluster)
                if message.get("cluster") != self.cluster:
                    log.warning(
                        "node %s refused a connection from a node configured with other peers (source %r): "
                        "every node needs the same CLUSTERIO_PEERS",
                        self.me,
                        message.get("source"),
                    )
                    return
                self._learn(message.get("source"), message.get("address"))
                self.deliver(message)
        except (OSError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            self.tasks.discard(task)
            writer.close()

    def _learn(self, source: Any, address: Any) -> None:
        """Answer a sender whose address this node does not know where its frames say it is."""
        if not isinstance(source, str) or not isinstance(address, str) or source in self.addresses:
            return
        try:
            split_address(address)
        except ValueError:
            return
        self.add(source, address)


def _nodelay(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
