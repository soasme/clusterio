"""Lock, Semaphore, Event, Barrier, Queue and Set: each against its namesake in threading, queue and builtins.

On one node, a random sequence of calls gives the same results and raises
the same exceptions as the namesake. Across three nodes, threads on every
node coordinate as threads in one process would.
"""

from __future__ import annotations

import queue
import random
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_api import outcome
from test_cluster import Nodes, eventually

import clusterio
from clusterio import BrokenBarrierError, Cluster, coordination


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


@pytest.fixture
def nodes(tmp_path: Path) -> Iterator[Nodes]:
    n = Nodes(tmp_path)
    yield n
    n.close()


def run(threads: list[threading.Thread], timeout: float = 30) -> None:
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout)
        assert not t.is_alive(), "a thread is still blocked"


# Set


@pytest.mark.parametrize("seed", range(10))
def test_set_behaves_like_set(cluster: Cluster, seed: int) -> None:
    rng = random.Random(seed)
    shared, model = cluster.set("s"), set()
    values = [0, 1, 2, "a", "b", None, 1.0, True, 2.5, -3]
    for _ in range(150):
        v = rng.choice(values)
        op = rng.randrange(8)
        if op == 0:
            shared.add(v)
            model.add(v)
        elif op == 1:
            assert outcome(shared.remove, v) == outcome(model.remove, v)
        elif op == 2:
            shared.discard(v)
            model.discard(v)
        elif op == 3:
            got = outcome(shared.pop)
            if got[0] == "ok":
                model.remove(got[1])
            else:
                assert got == outcome(model.pop)
        elif op == 4:
            more = rng.sample(values, 3)
            shared.update(more)
            model.update(more)
        elif op == 5 and rng.random() < 0.1:
            shared.clear()
            model.clear()
        elif op == 6:
            other = set(rng.sample(values, 4))
            how = rng.choice(["|=", "-=", "&=", "^=", "difference_update", "intersection_update", "sdu"])
            if how == "|=":
                shared |= other
                model |= other
            elif how == "-=":
                shared -= other
                model -= other
            elif how == "&=":
                shared &= other
                model &= other
            elif how == "^=":
                shared ^= other
                model ^= other
            elif how == "difference_update":
                shared.difference_update(other, {v})
                model.difference_update(other, {v})
            elif how == "intersection_update":
                shared.intersection_update(other, other | {v})
                model.intersection_update(other, other | {v})
            else:
                shared.symmetric_difference_update(other)
                model.symmetric_difference_update(other)
        elif op == 7:
            other = set(rng.sample(values, 3))
            assert shared.union(other) == model.union(other)
            assert shared.intersection(other) == model.intersection(other)
            assert shared.difference(other) == model.difference(other)
            assert shared.symmetric_difference(other) == model.symmetric_difference(other)
            assert shared.issubset(other) == model.issubset(other)
            assert shared.issuperset(other) == model.issuperset(other)
            assert shared.copy() == model.copy()
        assert len(shared) == len(model)
        assert (v in shared) == (v in model)
        assert shared == model
        assert sorted(map(repr, shared)) == sorted(map(repr, model)) or set(shared) == model
    other = {1, "a", "z"}
    assert shared | other == model | other
    assert shared & other == model & other
    assert shared - other == model - other
    assert (shared <= model | other) and shared.isdisjoint({"never"})


def test_set_refuses_what_json_cannot_hold(cluster: Cluster) -> None:
    s = cluster.set("s")
    with pytest.raises(TypeError):
        s.add(object())
    assert object() not in s
    assert [] not in s  # unhashable: not an element, as for set it raises; here it is simply absent


def test_set_pop_hands_each_element_to_one_node(nodes: Nodes) -> None:
    clusters = list(nodes.nodes.values())
    sets = [c.set("work") for c in clusters]
    sets[0].update(range(60))
    for c, s in zip(clusters, sets, strict=True):
        assert c.wait_for(lambda s=s: len(s) == 60, timeout=10)
    taken: list[Any] = []
    guard = threading.Lock()

    def worker(s: clusterio.Set) -> None:
        while True:
            try:
                v = s.pop()
            except KeyError:
                return
            with guard:
                taken.append(v)

    run([threading.Thread(target=worker, args=(s,)) for s in sets for _ in range(2)])
    assert sorted(taken) == list(range(60))


# Queue


@pytest.mark.parametrize("maxsize", [0, 1, 3])
@pytest.mark.parametrize("seed", range(5))
def test_queue_behaves_like_queue(cluster: Cluster, maxsize: int, seed: int) -> None:
    rng = random.Random(seed)
    shared, model = cluster.queue("q", maxsize), queue.Queue(maxsize)
    for i in range(120):
        op = rng.randrange(4)
        if op == 0:
            assert outcome(shared.put_nowait, i) == outcome(model.put_nowait, i)
        elif op == 1:
            assert outcome(shared.get_nowait) == outcome(model.get_nowait)
        elif op == 2:
            assert outcome(shared.put, i, True, 0.01) == outcome(model.put, i, True, 0.01)
        else:
            assert outcome(shared.get, True, 0.01) == outcome(model.get, True, 0.01)
        assert (shared.qsize(), shared.empty(), shared.full()) == (model.qsize(), model.empty(), model.full())


def test_queue_get_blocks_until_a_put(cluster: Cluster) -> None:
    q = cluster.queue("q")
    got: list[Any] = []
    t = threading.Thread(target=lambda: got.append(q.get(timeout=10)))
    t.start()
    time.sleep(0.1)
    assert not got
    q.put({"job": 1})
    t.join(10)
    assert got == [{"job": 1}]


def test_queue_with_a_mismatched_maxsize_is_refused(cluster: Cluster) -> None:
    cluster.queue("q", 2).put(1)
    with pytest.raises(ValueError):
        cluster.queue("q", 3).put(2)


def test_queue_names_are_separate_from_lists(cluster: Cluster) -> None:
    cluster.queue("jobs").put(1)
    assert list(cluster.list("jobs")) == []


def test_queue_hands_each_item_to_exactly_one_consumer_across_nodes(nodes: Nodes) -> None:
    queues = [n.queue("jobs", maxsize=5) for n in nodes.nodes.values()]
    got: list[int] = []
    guard = threading.Lock()

    def producer(q: clusterio.Queue, start: int) -> None:
        for i in range(start, start + 40):
            q.put(i, timeout=20)

    def consumer(q: clusterio.Queue) -> None:
        while True:
            try:
                item = q.get(timeout=2)
            except queue.Empty:
                return
            with guard:
                got.append(item)

    run(
        [threading.Thread(target=producer, args=(q, 100 * i)) for i, q in enumerate(queues)]
        + [threading.Thread(target=consumer, args=(q,)) for q in queues]
    )
    assert sorted(got) == sorted(i for k in range(3) for i in range(100 * k, 100 * k + 40))


# Event


def test_event_behaves_like_event(cluster: Cluster) -> None:
    shared, model = cluster.event("e"), threading.Event()
    for op in ["is_set", "set", "is_set", "set", "clear", "is_set", "clear", "is_set"]:
        assert outcome(getattr(shared, op)) == outcome(getattr(model, op))
    assert shared.wait(0.05) is model.wait(0.05) is False
    shared.set()
    model.set()
    assert shared.wait(0.05) is model.wait(0.05) is True
    assert shared.wait(-1) == shared.is_set()  # a negative timeout does not wait, as threading.Event's


def test_event_wakes_waiters_on_every_node(nodes: Nodes) -> None:
    events = [n.event("ready") for n in nodes.nodes.values()]
    woke: list[bool] = []
    threads = [threading.Thread(target=lambda e=e: woke.append(e.wait(timeout=10))) for e in events]
    for t in threads:
        t.start()
    time.sleep(0.2)
    assert not woke
    events[-1].set()
    for t in threads:
        t.join(15)
    assert woke == [True, True, True]


# Semaphore and Lock


def test_semaphore_behaves_like_bounded_semaphore(cluster: Cluster) -> None:
    shared, model = cluster.semaphore("s", 2), threading.BoundedSemaphore(2)
    for op, args in [
        ("acquire", (False,)),
        ("acquire", (False,)),
        ("acquire", (False,)),
        ("release", ()),
        ("acquire", (True, 0.05)),
        ("acquire", (True, 0.05)),
        ("release", ()),
        ("release", ()),
        ("release", ()),
    ]:
        assert outcome(getattr(shared, op), *args) == outcome(getattr(model, op), *args), (op, args)
    with pytest.raises(ValueError):
        shared.acquire(False, 1)
    with pytest.raises(ValueError):
        cluster.semaphore("s", 0)


def test_semaphore_with_a_mismatched_value_is_refused(cluster: Cluster) -> None:
    with cluster.semaphore("api", 3):
        with pytest.raises(ValueError):
            cluster.semaphore("api", 4).acquire()


def test_lock_behaves_like_lock(cluster: Cluster) -> None:
    shared, model = cluster.lock("l"), threading.Lock()
    for op, args in [
        ("locked", ()),
        ("release", ()),
        ("acquire", ()),
        ("locked", ()),
        ("acquire", (False,)),
        ("acquire", (True, 0.05)),
        ("release", ()),
        ("locked", ()),
    ]:
        assert outcome(getattr(shared, op), *args) == outcome(getattr(model, op), *args), (op, args)
    with pytest.raises(ValueError):
        shared.acquire(False, 1)


def test_a_lock_and_a_semaphore_of_one_name_are_separate(cluster: Cluster) -> None:
    with cluster.lock("x"), cluster.semaphore("x", 3):
        pass


def test_semaphore_bounds_holders_across_nodes(nodes: Nodes) -> None:
    holding = 0
    most = 0
    guard = threading.Lock()

    def worker(c: Cluster) -> None:
        nonlocal holding, most
        sem = c.semaphore("api", 2, ttl=5)
        for _ in range(4):
            with sem:
                with guard:
                    holding += 1
                    most = max(most, holding)
                time.sleep(0.02)
                with guard:
                    holding -= 1

    run([threading.Thread(target=worker, args=(c,)) for c in nodes.nodes.values() for _ in range(2)], timeout=60)
    assert most == 2


# Three ttls: renewed every ttl / 3, the lease is renewed some nine times. A ttl of a second leaves each renewal
# two thirds of one to commit, which a loaded CI runner needs.


def test_a_held_permit_outlives_its_ttl_while_renewed(cluster: Cluster) -> None:
    sem = cluster.semaphore("s", 1, ttl=1)
    assert sem.acquire()
    time.sleep(3)
    assert not cluster.semaphore("s", 1, ttl=1).acquire(blocking=False)
    sem.release()


def test_reacquiring_right_after_release_is_still_renewed(cluster: Cluster) -> None:
    lock = cluster.lock("l", ttl=1)
    for _ in range(3):
        lock.acquire()
        lock.release()
    lock.acquire()
    time.sleep(3)
    assert not cluster.lock("l", ttl=1).acquire(blocking=False)
    lock.release()


# Barrier


def test_barrier_releases_all_parties_together_across_nodes(nodes: Nodes) -> None:
    clusters = list(nodes.nodes.values())
    indices: list[int] = []
    after: list[float] = []
    arrivals: list[float] = []
    guard = threading.Lock()

    def party(c: Cluster, delay: float) -> None:
        time.sleep(delay)
        with guard:
            arrivals.append(time.monotonic())
        i = c.barrier("start", 6).wait(timeout=20)
        with guard:
            indices.append(i)
            after.append(time.monotonic())

    run([threading.Thread(target=party, args=(clusters[k % 3], k * 0.05)) for k in range(6)])
    assert sorted(indices) == list(range(6))
    assert min(after) >= max(arrivals)


def test_barrier_can_be_used_again(cluster: Cluster) -> None:
    b = cluster.barrier("b", 2)
    for _ in range(3):
        results: list[int] = []
        run([threading.Thread(target=lambda r=results: r.append(b.wait(5))) for _ in range(2)])
        assert sorted(results) == [0, 1]
    assert b.n_waiting == 0 and not b.broken


def test_barrier_breaks_on_timeout_as_threading_barrier(cluster: Cluster) -> None:
    shared, model = cluster.barrier("b", 2), threading.Barrier(2)
    for b in (shared, model):
        with pytest.raises(BrokenBarrierError):
            b.wait(0.05)
        assert b.broken
        with pytest.raises(BrokenBarrierError):
            b.wait(0.05)
        b.reset()
        assert not b.broken and b.n_waiting == 0


def test_barrier_abort_and_reset_break_waiters(cluster: Cluster) -> None:
    for how in ("abort", "reset"):
        b = cluster.barrier(how, 3)
        errors: list[type] = []

        def waiter(b: clusterio.Barrier = b, errors: list[type] = errors) -> None:
            try:
                b.wait(10)
            except BrokenBarrierError as e:
                errors.append(type(e))

        threads = [threading.Thread(target=waiter) for _ in range(2)]
        for t in threads:
            t.start()
        assert cluster.wait_for(lambda b=b: b.n_waiting == 2, timeout=5)
        getattr(b, how)()
        for t in threads:
            t.join(10)
        assert errors == [BrokenBarrierError, BrokenBarrierError], how


def test_a_party_that_wakes_past_the_resets_a_barrier_keeps_is_told_it_broke(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its generation was reset, and so was the next: the barrier keeps one, and cannot tell how the first ended."""
    monkeypatch.setattr(coordination, "_HISTORY", 1)
    b = cluster.barrier("late", 2)
    woken = threading.Event()
    monkeypatch.setattr(cluster, "wait_for", lambda *args, **kwargs: woken.wait(10))  # every party wakes late
    errors: list[type] = []

    def party() -> None:
        try:
            b.wait()
        except BrokenBarrierError as e:
            errors.append(type(e))

    threads = []
    for _ in range(2):  # a party arrives, and its generation is reset
        threads.append(threading.Thread(target=party))
        threads[-1].start()
        eventually(lambda: b.n_waiting == 1)
        b.reset()
    woken.set()
    for t in threads:
        t.join(10)
    assert errors == [BrokenBarrierError, BrokenBarrierError]


def test_barrier_with_a_mismatched_parties_is_refused(cluster: Cluster) -> None:
    b = cluster.barrier("b", 2)
    t = threading.Thread(target=b.wait, args=(5,))
    t.start()
    assert cluster.wait_for(lambda: b.n_waiting == 1, timeout=5)
    with pytest.raises(ValueError):
        cluster.barrier("b", 3).wait(0.1)
    b.wait(5)
    t.join()


# The module's functions use the default cluster.


def test_module_functions(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLUSTERIO_DATA", str(tmp_path))
    monkeypatch.setattr(clusterio.cluster, "_default", None)
    try:
        q = clusterio.queue("jobs")
        q.put(1)
        assert q.get() == 1
        s = clusterio.set("members")
        s.add("ada")
        assert "ada" in s
        e = clusterio.event("ready")
        e.set()
        assert e.wait(1)
        with clusterio.semaphore("api", 2), clusterio.lock("l"):
            pass
        assert clusterio.barrier("solo", 1).wait() == 0
    finally:
        clusterio.cluster.default().close()


def test_fencing_tokens_grow_with_every_grant(cluster: Cluster) -> None:
    lock, other = cluster.lock("l", ttl=0.3), cluster.lock("l", ttl=0.3)
    assert lock.token is None
    lock.acquire()
    first = lock.token
    assert first is not None and first > 0
    lock.release()
    assert lock.token is None
    with other:
        assert other.token is not None and other.token > first
    sem = cluster.semaphore("s", 2)
    sem.acquire()
    sem.acquire()
    a = sem.token
    sem.release()
    assert sem.token is not None and sem.token < a  # the permit still held is the earlier
    sem.release()


def test_a_lapsed_holder_has_a_lower_token_than_the_next(cluster: Cluster) -> None:
    lock = cluster.lock("l", ttl=0.2)
    stale = lock._take(lock._table, lock.name, 1, "paused holder", 0.2)  # held, and never renewed
    assert lock.acquire(timeout=2)
    assert lock.token is not None and lock.token > stale
    lock.release()


def test_a_waiter_whose_timeout_races_the_last_arrival_is_released(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The waiter times out, but the last party arrives before its break: the barrier released, so wait returns."""
    b = cluster.barrier("race", 2)
    last = cluster.barrier("race", 2)
    original = cluster.wait_for

    def late(predicate, timeout=None):  # type: ignore[no-untyped-def]
        last.wait(5)  # the last party arrives just as the waiter gives up
        return False

    monkeypatch.setattr(cluster, "wait_for", late)
    assert b.wait(0.01) == 0
    monkeypatch.setattr(cluster, "wait_for", original)
    assert not b.broken


def test_a_renewer_stops_when_its_node_closes(tmp_path: Path) -> None:
    c = Cluster(data=tmp_path)
    lock = c.lock("l", ttl=0.15)
    lock.acquire()
    renewer = lock._renewer
    assert renewer is not None
    c.close()
    renewer.join(2)
    assert not renewer.is_alive() and lock.token is None


NAN = float("nan")


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.lock("l").acquire(timeout=NAN),
        lambda c: c.semaphore("s", 1).acquire(timeout=NAN),
        lambda c: c.event("e").wait(timeout=NAN),
        lambda c: c.queue("q").get(timeout=NAN),
        lambda c: c.queue("q", maxsize=1).put(1, timeout=NAN),
        lambda c: c.barrier("b", 2).wait(timeout=NAN),
        lambda c: c.wait_for(lambda: False, timeout=NAN),
    ],
)
def test_a_nan_timeout_raises_as_threading_and_queue_raise(cluster: Cluster, call: Any) -> None:
    started = time.monotonic()
    with pytest.raises(ValueError, match="NaN"):
        call(cluster)
    assert time.monotonic() - started < 1


@pytest.mark.parametrize(
    ("ttl", "error"),
    [
        (0, ValueError),
        (-1, ValueError),
        (NAN, ValueError),
        (float("inf"), ValueError),
        ("5", TypeError),
        (True, TypeError),
    ],
)
def test_a_ttl_is_a_positive_finite_number_of_seconds(cluster: Cluster, ttl: Any, error: type[Exception]) -> None:
    with pytest.raises(error):
        cluster.lock("l", ttl=ttl)
    with pytest.raises(error):
        cluster.semaphore("s", 2, ttl=ttl)


def test_negative_timeouts_do_what_threading_and_queue_do(cluster: Cluster) -> None:
    assert threading.Event().wait(-1) is False and cluster.event("e").wait(-1) is False
    with pytest.raises(ValueError):
        queue.Queue().get(timeout=-1)
    with pytest.raises(ValueError):
        cluster.queue("q").get(timeout=-1)
    assert cluster.lock("l").acquire(timeout=-1)  # -1 is "no timeout", as for threading.Lock
    with pytest.raises(ValueError):
        cluster.lock("m").acquire(timeout=-2)


@pytest.mark.parametrize("name", [5, None, b"q", ("t",)])
def test_names_are_str(cluster: Cluster, name: Any) -> None:
    for make in (
        cluster.dict,
        cluster.list,
        cluster.lock,
        cluster.event,
        cluster.queue,
        cluster.set,
        lambda n: cluster.semaphore(n, 1),
        lambda n: cluster.barrier(n, 2),
    ):
        with pytest.raises(TypeError, match="name is a str"):
            make(name)
    cluster.dict("5")["k"] = 1  # "5" is a name; 5 never aliased it
    assert dict(cluster.dict("5")) == {"k": 1}


def test_each_repr_reads_as_the_call_that_makes_it(cluster: Cluster) -> None:
    for made in [
        cluster.lock("l", ttl=3),
        cluster.semaphore("s", 2, ttl=4),
        cluster.event("e"),
        cluster.barrier("b", 3),
        cluster.queue("q", maxsize=5),
        cluster.set("t"),
    ]:
        again = eval(repr(made), {"clusterio": cluster})  # noqa: S307  # our own repr
        assert type(again) is type(made) and repr(again) == repr(made)


def test_argument_edges_are_as_their_builtin_namesakes(cluster: Cluster) -> None:
    assert outcome(lambda: cluster.semaphore("s", 2).release(0)) == outcome(lambda: threading.Semaphore(2).release(0))
    with pytest.raises(ValueError):  # threading.Barrier takes 0 parties, then never releases a waiter
        cluster.barrier("b", 0)

    s, builtin = cluster.set("t"), {1, 2}
    s.update(builtin)
    s.intersection_update()
    builtin.intersection_update()
    assert set(s) == builtin
    for other in ([1, 2], (1, 2), {1: None, 2: None}, "12", None):
        assert (s == other) == (builtin == other) and (s != other) == (builtin != other)


def test_a_lock_outlives_an_outage_shorter_than_its_lease(tmp_path: Path) -> None:
    """Renewals that time out without a majority are tried again, and the lock is still held once it is back."""
    from test_cluster import eventually, free_ports

    peers = {n: f"127.0.0.1:{p}" for n, p in zip("abc", free_ports(3), strict=True)}

    def start(name: str) -> Cluster:
        return Cluster(node=name, peers=peers, data=tmp_path / name, timeout=0.3)

    nodes = {n: start(n) for n in "abc"}
    try:
        eventually(lambda: any(c.raft.role == "leader" for c in nodes.values()))
        lock = nodes["a"].lock("held", ttl=9)  # renewed every 3 s
        assert lock.acquire(timeout=5)
        acquired, token = time.monotonic(), lock.token
        nodes.pop("b").close()
        nodes.pop("c").close()
        time.sleep(3.5 - (time.monotonic() - acquired))  # the renewal at 3 s gives up after 0.3 s
        nodes["b"], nodes["c"] = start("b"), start("c")  # back before the one at 6 s
        eventually(lambda: all(c.leader is not None for c in nodes.values()))
        other = nodes["b"].lock("held", ttl=9)
        time.sleep(max(0.0, acquired + 9.5 - time.monotonic()))  # past when the first lease would lapse unrenewed
        assert not other.acquire(blocking=False) and lock.locked() and lock.token == token
        lock.release()  # still its own: a lapsed one raises ValueError here
        assert other.acquire(timeout=5)
        other.release()
    finally:
        for c in nodes.values():
            c.close()
