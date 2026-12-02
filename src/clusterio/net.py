"""Messages between nodes: length-prefixed JSON frames over TCP.

Each node dials every peer and sends on that connection; it reads on the
connections peers dial to it. A message waits, in a bounded queue, while its
peer is being dialled; messages to a peer that cannot be reached are
dropped when the queue is full or the connection breaks: Raft sends again.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import socket
import struct
from collections.abc import Callable
from typing import Any

from .store import dumps

QUEUE = 10_000
RETRY = 0.02
DRAIN = 0.5
HEADER = struct.Struct(">I")


def split_address(address: str) -> tuple[str, int]:
    host, _, port = address.rpartition(":")
    return host.strip("[]") or "0.0.0.0", int(port)


class Transport:
    def __init__(self, me: str, addresses: dict[str, str], deliver: Callable[[dict[str, Any]], None]):
        self.me = me
        self.addresses = addresses
        self.deliver = deliver
        self.queues: dict[str, asyncio.Queue[bytes]] = {}
        self.tasks: set[asyncio.Task[Any]] = set()
        self.server: asyncio.Server | None = None

    async def start(self) -> None:
        host, port = split_address(self.addresses[self.me])
        self.server = await asyncio.start_server(self._serve, host, port)
        for peer in self.addresses:
            if peer != self.me:
                self.queues[peer] = asyncio.Queue(QUEUE)
                self.tasks.add(asyncio.create_task(self._dial(peer)))

    async def stop(self) -> None:
        """Send what is queued, for up to DRAIN seconds, then close every connection."""
        deadline = asyncio.get_running_loop().time() + DRAIN
        while any(not q.empty() for q in self.queues.values()) and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.005)
        if self.server:
            self.server.close()
        tasks = list(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    def send(self, message: dict[str, Any]) -> None:
        frame = dumps(message).encode()
        with contextlib.suppress(asyncio.QueueFull):
            self.queues[message["dest"]].put_nowait(HEADER.pack(len(frame)) + frame)

    async def _dial(self, peer: str) -> None:
        queue = self.queues[peer]
        while True:
            try:
                _, writer = await asyncio.open_connection(*split_address(self.addresses[peer]))
            except OSError:
                await asyncio.sleep(RETRY)  # keep what is queued: Raft takes late messages
                continue
            _nodelay(writer)
            try:
                while True:
                    writer.write(await queue.get())
                    while not queue.empty():
                        writer.write(queue.get_nowait())
                    await writer.drain()
            except (OSError, asyncio.IncompleteReadError):
                _drain(queue)
            finally:
                writer.close()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        self.tasks.add(task)
        _nodelay(writer)
        try:
            while True:
                (size,) = HEADER.unpack(await reader.readexactly(HEADER.size))
                self.deliver(json.loads(await reader.readexactly(size)))
        except (OSError, asyncio.IncompleteReadError, ValueError):
            pass
        finally:
            self.tasks.discard(task)
            writer.close()


def _drain(queue: asyncio.Queue[bytes]) -> None:
    while not queue.empty():
        queue.get_nowait()


def _nodelay(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is not None:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
