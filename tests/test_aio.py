"""clusterio.aio: the coordination types as asyncio has them, waiting without blocking the loop, safe to cancel."""

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes

import clusterio
from clusterio import BrokenBarrierError, Cluster


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


def run(coroutine: Any) -> Any:
    return asyncio.run(asyncio.wait_for(coroutine, 30))


class Slow:
    """``fn``, taking ``seconds`` longer: a write whose caller is cancelled while it is on the way.

    ``done`` is set once the write has been made, so a test can check what
    followed it, rather than a state from before it.
    """

    def __init__(self, fn: Any, seconds: float):
        self.fn, self.seconds = fn, seconds
        self.done = threading.Event()
        self.results: list[Any] = []

    def __call__(self, *args: Any) -> Any:
        time.sleep(self.seconds)
        result = self.fn(*args)
        self.results.append(result)
        self.done.set()
        return result


async def ticks_while(coroutine: Any) -> tuple[Any, int]:
    """Run ``coroutine`` and count how often the loop got to run something else meanwhile."""
    count = 0
    done = asyncio.Event()

    async def tick() -> None:
        nonlocal count
        while not done.is_set():
            count += 1
            await asyncio.sleep(0.005)

    ticker = asyncio.ensure_future(tick())
    try:
        return await coroutine, count
    finally:
        done.set()
        await ticker


def test_queue_waits_without_blocking_the_loop(cluster: Cluster) -> None:
    q = cluster.aio.queue("jobs")

    async def main() -> tuple[Any, int]:
        async def later() -> None:
            await asyncio.sleep(0.2)
            await q.put({"n": 1})

        producer = asyncio.ensure_future(later())
        got = await ticks_while(q.get())
        await producer
        return got

    item, ticks = run(main())
    assert item == {"n": 1}
    assert ticks > 10


def test_queue_nowait_raises_asyncio_exceptions(cluster: Cluster) -> None:
    q = cluster.aio.queue("q", maxsize=1)
    with pytest.raises(asyncio.QueueEmpty):
        q.get_nowait()
    q.put_nowait(1)
    assert q.full() and q.qsize() == 1
    with pytest.raises(asyncio.QueueFull):
        q.put_nowait(2)

    async def main() -> Any:
        putter = asyncio.ensure_future(q.put(2))  # waits for room
        await asyncio.sleep(0.1)
        assert not putter.done()
        first = await q.get()
        await putter
        return first, await q.get(), q.empty()

    assert run(main()) == (1, 2, True)


def test_a_get_cancelled_after_it_took_an_item_puts_it_back_first(cluster: Cluster) -> None:
    q = cluster.aio.queue("q")
    q.put_nowait("first")
    q.put_nowait("second")
    q._q._get = taking = Slow(q._q._get, 0.3)  # type: ignore[method-assign]

    async def main() -> None:
        getter = asyncio.ensure_future(q.get())
        await asyncio.sleep(0.1)  # the get is on its way
        getter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await getter

    run(main())
    assert taking.done.wait(5) and taking.results == [[True, "first"]]  # it took the item, for no one
    assert cluster.wait_for(lambda: cluster.queue("q").qsize() == 2, timeout=5)  # and gave it back
    assert cluster.queue("q").get_nowait() == "first"


def test_lock_excludes_across_tasks_and_gives_tokens(cluster: Cluster) -> None:
    holding, most = 0, 0

    async def worker() -> None:
        nonlocal holding, most
        lock = cluster.aio.lock("l", ttl=5)
        for _ in range(3):
            async with lock:
                assert lock.token is not None
                holding += 1
                most = max(most, holding)
                await asyncio.sleep(0.01)
                holding -= 1

    async def main() -> None:
        await asyncio.gather(*(worker() for _ in range(4)))

    run(main())
    assert most == 1
    assert not cluster.lock("l").locked()


def test_an_acquire_cancelled_after_it_took_the_lock_gives_it_back(cluster: Cluster) -> None:
    lock = cluster.aio.lock("l", ttl=30)
    lock._leases._try = granting = Slow(lock._leases._try, 0.3)  # type: ignore[method-assign]

    async def main() -> None:
        acquirer = asyncio.ensure_future(lock.acquire())
        await asyncio.sleep(0.1)
        acquirer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await acquirer

    run(main())
    assert granting.done.wait(5) and granting.results[0] > 0  # it was granted, for no one
    # Not held for 30 s by nobody: given back once the grant arrived.
    assert cluster.lock("l").acquire(timeout=5)


def test_semaphore_bounds_tasks(cluster: Cluster) -> None:
    holding, most = 0, 0

    async def worker() -> None:
        nonlocal holding, most
        async with cluster.aio.semaphore("s", 2):
            holding += 1
            most = max(most, holding)
            await asyncio.sleep(0.05)
            holding -= 1

    async def main() -> None:
        await asyncio.gather(*(worker() for _ in range(6)))

    run(main())
    assert most == 2
    with pytest.raises(ValueError):
        cluster.aio.semaphore("s", 2).release()


def test_event(cluster: Cluster) -> None:
    e = cluster.aio.event("ready")

    async def main() -> tuple[bool, int]:
        async def later() -> None:
            await asyncio.sleep(0.2)
            await asyncio.to_thread(e.set)

        setter = asyncio.ensure_future(later())
        got = await ticks_while(e.wait())
        await setter
        return got

    assert e.is_set() is False
    woke, ticks = run(main())
    assert woke is True and ticks > 10
    e.clear()
    assert not e.is_set()


def test_barrier(cluster: Cluster) -> None:
    async def main() -> list[int]:
        b = cluster.aio.barrier("b", 3)
        return sorted(await asyncio.gather(*(b.wait() for _ in range(3))))

    assert run(main()) == [0, 1, 2]


def test_a_party_cancelled_while_it_waits_breaks_the_barrier(cluster: Cluster) -> None:
    b = cluster.aio.barrier("b", 3)

    async def main() -> None:
        waiters = [asyncio.ensure_future(b.wait()) for _ in range(2)]
        await asyncio.sleep(0.2)
        waiters[0].cancel()
        with pytest.raises(BrokenBarrierError):
            await waiters[1]

    run(main())
    assert b.broken

    async def again() -> None:
        await b.reset()

    run(again())
    assert not b.broken


def transfer(source: str, target: str, amount: int) -> int:
    accounts = clusterio.dict("accounts")
    accounts[source] = accounts.get(source, 0) - amount
    accounts[target] = accounts.get(target, 0) + amount
    return accounts[source]


def test_transaction_wait_for_and_sync(cluster: Cluster) -> None:
    move = cluster.aio.transaction(transfer)

    async def main() -> tuple[int, bool, bool]:
        left = await move("a", "b", amount=3)
        missing = await cluster.aio.wait_for(lambda: "z" in cluster.dict("accounts"), timeout=0.1)
        await cluster.aio.sync()
        present = await cluster.aio.wait_for(lambda: "b" in cluster.dict("accounts"), timeout=1)
        return left, missing, present

    assert run(main()) == (-3, False, True)


def test_a_coroutine_waiting_on_a_node_that_closes_raises(tmp_path: Path) -> None:
    c = Cluster(data=tmp_path)
    e = c.aio.event("never")

    async def main() -> None:
        threading.Timer(0.2, c.close).start()
        with pytest.raises(RuntimeError, match="closed"):
            await e.wait()

    run(main())


def test_queue_across_nodes(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        clusters = list(nodes.nodes.values())

        async def main() -> list[int]:
            async def produce(c: Cluster, start: int) -> None:
                q = c.aio.queue("work")
                for i in range(start, start + 20):
                    await q.put(i)

            async def consume(c: Cluster, n: int) -> list[int]:
                q = c.aio.queue("work")
                return [await q.get() for _ in range(n)]

            results = await asyncio.gather(
                *(produce(c, 100 * k) for k, c in enumerate(clusters)),
                *(consume(c, 20) for c in clusters),
            )
            return sorted(x for r in results if r for x in r)

        assert run(main()) == sorted(i for k in range(3) for i in range(100 * k, 100 * k + 20))
    finally:
        nodes.close()


def test_module_functions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from clusterio import aio

    monkeypatch.setenv("CLUSTERIO_DATA", str(tmp_path))
    monkeypatch.setattr(clusterio.cluster, "_default", None)
    try:

        async def main() -> Any:
            q = aio.queue("jobs")
            await q.put(1)
            async with aio.lock("l"), aio.semaphore("s", 2):
                pass
            aio.event("e").set()
            await aio.event("e").wait()
            await aio.sync()
            return await q.get()

        assert run(main()) == 1
    finally:
        clusterio.cluster.default().close()


def test_wait_for_raises_for_a_nan_timeout_and_takes_a_negative_one_as_none_left(cluster: Cluster) -> None:
    async def main() -> bool:
        with pytest.raises(ValueError, match="NaN"):
            await cluster.aio.wait_for(lambda: False, timeout=float("nan"))
        return await cluster.aio.wait_for(lambda: False, timeout=-1)

    assert run(main()) is False
