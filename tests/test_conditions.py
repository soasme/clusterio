"""RLock and Condition across the cluster, as threading's between threads."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes, eventually

import clusterio
from clusterio import Cluster
from clusterio.coordination import _enter


@pytest.fixture
def one(tmp_path: Path) -> Iterator[Cluster]:
    node = Cluster(node="a", peers={"a": ""}, data=tmp_path / "a")
    yield node
    node.close()


def in_thread(fn: object) -> threading.Thread:
    t = threading.Thread(target=fn, daemon=True)  # type: ignore[arg-type]
    t.start()
    return t


def test_an_rlock_is_taken_again_by_its_holder_and_released_as_often(one: Cluster) -> None:
    r = one.rlock("r")
    with r, r:
        assert r.locked() and r.token is not None
        other = one.rlock("r")  # another holder: as another node would
        assert not other.acquire(blocking=False)
        assert not one.lock("r").acquire(blocking=False)  # the lock clusterio.lock names
    assert not r.locked()
    assert other.acquire(blocking=False)
    other.release()
    with pytest.raises(RuntimeError):
        r.release()


def test_an_rlock_is_released_only_by_the_thread_that_holds_it(one: Cluster) -> None:
    r = one.rlock("r")
    r.acquire()
    errors: list[BaseException] = []

    def release() -> None:
        try:
            r.release()
        except RuntimeError as e:
            errors.append(e)

    in_thread(release).join()
    assert len(errors) == 1 and r.locked()
    r.release()


def test_wait_releases_the_lock_until_notified_and_takes_it_again(one: Cluster) -> None:
    items = one.list("items")
    got: list[object] = []

    def consume() -> None:
        c = one.condition("ready")  # its own object, as a consumer on another node holds
        with c:
            assert c.wait_for(lambda: len(items) > 0, timeout=10)
            got.append(items.pop(0))

    t = in_thread(consume)
    time.sleep(0.2)
    c = one.condition("ready")
    with c:  # free: the waiter released it
        items.append("job")
        c.notify()
    t.join(10)
    assert got == ["job"]


def test_notify_wakes_the_longest_waiting_and_notify_all_wakes_every_waiter(one: Cluster) -> None:
    woken: list[int] = []
    guard = threading.Lock()

    def waiter(i: int) -> None:
        c = one.condition("turn")
        with c:
            if c.wait(timeout=10):
                with guard:
                    woken.append(i)

    threads = []
    for i in range(4):
        threads.append(in_thread(lambda i=i: waiter(i)))
        eventually(lambda i=i: len(one.dict("clusterio.conditions").get("turn", {}).get("waiting", {})) == i + 1)
    c = one.condition("turn")
    with c:
        c.notify(2)
    eventually(lambda: len(woken) == 2)
    assert sorted(woken) == [0, 1]  # the two that waited longest
    with c:
        c.notify_all()
    for t in threads:
        t.join(10)
    assert sorted(woken) == [0, 1, 2, 3]


def test_a_wait_that_times_out_returns_false_holding_the_lock(one: Cluster) -> None:
    c = one.condition("never", lock=one.lock("plain"))
    with c:
        start = time.monotonic()
        assert c.wait(timeout=0.3) is False
        assert time.monotonic() - start >= 0.3
        assert one.lock("plain").locked()
    with pytest.raises(RuntimeError):
        c.wait(0.1)
    with pytest.raises(RuntimeError):
        c.notify()


def test_a_notify_is_not_spent_on_a_waiter_that_died(one: Cluster) -> None:
    one.transaction(_enter)("turn", "a-dead-waiter", 0.2)  # it waited, then stopped renewing
    time.sleep(0.3)
    woken: list[bool] = []

    def waiter() -> None:
        c = one.condition("turn")
        with c:
            woken.append(c.wait(timeout=10))

    t = in_thread(waiter)
    eventually(lambda: len(one.dict("clusterio.conditions")["turn"]["waiting"]) == 1)
    c = one.condition("turn")
    with c:
        c.notify()
    t.join(10)
    assert woken == [True]


def test_a_waiter_renews_its_place_and_is_woken_after_its_ttl(one: Cluster) -> None:
    woken: list[bool] = []

    def waiter() -> None:
        c = one.condition("slow", ttl=0.3)
        with c:
            woken.append(c.wait(timeout=10))

    t = in_thread(waiter)
    time.sleep(1.0)  # three ttls: alive only if it renewed
    c = one.condition("slow", ttl=0.3)
    with c:
        c.notify()
    t.join(10)
    assert woken == [True]


def test_a_node_waits_and_another_notifies(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        a, b = nodes.nodes["a"], nodes.nodes["b"]
        got: list[bool] = []

        def wait_on_a() -> None:
            c = a.condition("cross")
            with c:
                got.append(c.wait_for(lambda: a.dict("d").get("ready") is True, timeout=15))

        t = in_thread(wait_on_a)
        eventually(lambda: "cross" in b.dict("clusterio.conditions"))
        c = b.condition("cross")
        with c:
            b.dict("d")["ready"] = True
            c.notify_all()
        t.join(15)
        assert got == [True]
    finally:
        nodes.close()


def test_a_bounded_semaphore_is_a_semaphore() -> None:
    assert clusterio.BoundedSemaphore is clusterio.Semaphore


def test_a_wake_passes_on_when_the_waiter_woken_dies_before_it_leaves(one: Cluster) -> None:

    cond = one.condition("handoff", ttl=0.6)
    one.transaction(_enter)("handoff", "a waiter that dies", 0.6)  # waits longest, then never renews
    woken: list[bool] = []

    def wait() -> None:
        with cond:
            woken.append(cond.wait(timeout=10))

    waiter = in_thread(wait)
    eventually(lambda: len(one.dict("clusterio.conditions")["handoff"]["waiting"]) == 2)
    with cond:
        cond.notify()  # wakes the one that waited longest: the one that died
    waiter.join(10)
    assert woken == [True]  # its wake passed on once its lease lapsed
