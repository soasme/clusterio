"""LifoQueue, PriorityQueue, deque, cache, lru_cache and shelve, shared by the cluster as the standard library's."""

from __future__ import annotations

import asyncio
import queue
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes

import clusterio
from clusterio import Cluster, shelve


@pytest.fixture
def one(tmp_path: Path) -> Iterator[Cluster]:
    node = Cluster(node="a", peers={"a": ""}, data=tmp_path / "a")
    yield node
    node.close()


# Queues.


def test_a_lifo_queue_gives_the_last_put_and_a_priority_queue_the_lowest(one: Cluster) -> None:
    lifo, prio, fifo = one.lifo_queue("jobs"), one.priority_queue("jobs"), one.queue("jobs")
    for i in (1, 2, 3):
        lifo.put(i)
    for item in ([3, "c"], [1, "b"], [2, "x"], [1, "a"]):
        prio.put(item)
    fifo.put("fifo")  # the same name, another kind: another queue
    assert [lifo.get() for _ in range(3)] == [3, 2, 1]
    assert [prio.get() for _ in range(4)] == [[1, "a"], [1, "b"], [2, "x"], [3, "c"]]
    assert fifo.get() == "fifo" and lifo.empty() and prio.empty()
    with pytest.raises(queue.Empty):
        prio.get(timeout=0.05)


def test_a_priority_queue_refuses_an_item_it_cannot_order_and_keeps_its_items(one: Cluster) -> None:
    prio = one.priority_queue("mixed", maxsize=2)
    prio.put(5)
    with pytest.raises(TypeError):
        prio.put("five")
    prio.put(1)
    with pytest.raises(queue.Full):
        prio.put_nowait(3)
    assert [prio.get(), prio.get()] == [1, 5]


def test_a_get_waits_for_a_put_from_another_thread(one: Cluster) -> None:
    got: list[object] = []
    t = threading.Thread(target=lambda: got.append(one.priority_queue("wait").get(timeout=10)))
    t.start()
    time.sleep(0.1)
    one.priority_queue("wait").put(7)
    t.join(10)
    assert got == [7]


def test_asyncio_has_them_too(one: Cluster) -> None:
    async def go() -> list[object]:
        lifo, prio = one.aio.lifo_queue("a"), one.aio.priority_queue("a")
        for i in (2, 1, 3):
            await lifo.put(i)
            await prio.put(i)
        return [await lifo.get(), await prio.get()]

    assert asyncio.run(go()) == [3, 1]


# Deques.


def test_a_deque_adds_and_takes_at_both_ends_as_collections_deque(one: Cluster) -> None:
    d = one.deque("d")
    d.extend([1, 2])
    d.appendleft(0)
    d.extendleft([-1, -2])  # each to the left in turn: reversed
    assert list(d) == [-2, -1, 0, 1, 2]
    d.rotate(2)
    assert list(d) == [1, 2, -2, -1, 0]
    d.rotate(-2)
    assert d.popleft() == -2 and d.pop() == 2 and d[0] == -1
    d.clear()
    with pytest.raises(IndexError, match="empty deque"):
        d.popleft()


def test_a_deque_with_maxlen_keeps_the_last_items_and_every_user_agrees_on_it(one: Cluster) -> None:
    recent = one.deque("recent", maxlen=3)
    recent.extend(range(5))
    assert list(recent) == [2, 3, 4]
    recent.appendleft(9)  # full: the right end falls off
    assert list(recent) == [9, 2, 3]
    with pytest.raises(IndexError):
        recent.insert(1, 7)
    with pytest.raises(ValueError, match="maxlen 3"):
        one.deque("recent", maxlen=4).append(1)
    assert repr(recent) == "clusterio.deque('recent', maxlen=3)"


def test_threads_appending_at_once_leave_exactly_maxlen(one: Cluster) -> None:
    log = one.deque("log", maxlen=10)
    threads = [threading.Thread(target=lambda i=i: [log.append([i, k]) for k in range(10)]) for i in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(log) == 10


# Caches.

CALLS: list[object] = []


def square(x: float) -> float:
    CALLS.append(x)
    return x * x


def test_a_cached_result_is_computed_once_and_read_on_every_node(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        a, b = nodes.nodes["a"], nodes.nodes["b"]
        on_a, on_b = clusterio.cache(cluster=a)(square), clusterio.cache(cluster=b)(square)
        CALLS.clear()
        assert on_a(3) == 9
        b.sync()
        assert on_b(3) == 9 and on_b(3.0) == 9  # 3.0 is 3, as an untyped lru_cache counts it
        assert CALLS == [3] and on_b.cache_info().hits == 2
    finally:
        nodes.close()


def test_an_lru_cache_drops_the_least_recently_used_on_any_node(one: Cluster) -> None:
    cached = clusterio.lru_cache(maxsize=2, cluster=one)(square)
    cached.cache_clear()
    CALLS.clear()
    cached(1), cached(2), cached(1), cached(3)  # 2 was used least recently: dropped
    cached(1), cached(2)
    assert CALLS == [1, 2, 3, 2]
    assert cached.cache_info().currsize == 2 and cached.cache_parameters() == {"maxsize": 2, "typed": False}
    nothing = clusterio.lru_cache(maxsize=0, cluster=one)(square)  # square's cache: the one named for it
    nothing.cache_clear()
    nothing(5), nothing(5)
    assert CALLS[-2:] == [5, 5] and nothing.cache_info().currsize == 0


def test_a_typed_cache_tells_1_from_1_0_and_values_must_be_json(one: Cluster) -> None:
    cached = clusterio.lru_cache(typed=True, cluster=one)(square)
    cached.cache_clear()
    CALLS.clear()
    cached(1), cached(1.0)
    assert CALLS == [1, 1.0]
    with pytest.raises(TypeError, match="JSON"):
        cached(object())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="top level"):
        clusterio.cache(cluster=one)(lambda x: x)


# Shelves.


def test_a_shelf_is_a_mapping_every_node_sees_and_writeback_saves_changes_in_place(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        a, b = nodes.nodes["a"], nodes.nodes["b"]
        with shelve.open("settings", cluster=a) as db:
            db["tags"] = ["x"]
            db["tags"].append("lost")  # without writeback, as shelve: a copy
        with shelve.open("settings", writeback=True, cluster=a) as db:
            db["tags"].append("kept")
        b.sync()
        with shelve.open("settings", "r", cluster=b) as db:
            assert dict(db) == {"tags": ["x", "kept"]}
    finally:
        nodes.close()


def test_a_shelf_is_opened_as_shelve_opens_one(one: Cluster) -> None:
    with pytest.raises(shelve.error):
        shelve.open("missing", "w", cluster=one)
    with shelve.open("s", "c", cluster=one) as db:
        db["k"] = 1
    with shelve.open("s", "r", cluster=one) as db:
        assert db["k"] == 1
        with pytest.raises(shelve.error):
            db["k"] = 2
    with shelve.open("s", "n", cluster=one) as db:
        assert len(db) == 0
    with pytest.raises(ValueError, match="closed"):
        db["k"]
    with pytest.raises(ValueError):
        shelve.open("s", "x", cluster=one)
