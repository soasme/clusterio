"""An executor whose workers are the cluster's nodes: each task runs once, on one node, its result to its future."""

from __future__ import annotations

import collections
import concurrent.futures
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes, eventually

import clusterio
from clusterio import Cluster
from clusterio.futures import Executor

RAN: collections.Counter[str] = collections.Counter()
GUARD = threading.Lock()
RELEASE = threading.Event()


class Refused(Exception):
    pass


def add(a: int, b: int = 0) -> int:
    with GUARD:
        RAN[threading.current_thread().name.split("-")[1]] += 1
    return a + b


def fail(message: str) -> None:
    raise Refused(message)


def builtin_fail() -> None:
    raise ValueError("bad value")


def not_json() -> object:
    return object()


def block() -> str:
    RELEASE.wait(30)
    return "released"


@pytest.fixture
def one(tmp_path: Path) -> Iterator[Cluster]:
    node = Cluster(node="a", peers={"a": ""}, data=tmp_path / "a")
    yield node
    node.close()


def test_submit_and_map_give_results_as_concurrent_futures_does(one: Cluster) -> None:
    with one.executor("pool", max_workers=2) as pool:
        assert pool.submit(add, 1, b=2).result(timeout=10) == 3
        assert list(pool.map(add, [1, 2, 3], [10, 20, 30], timeout=10)) == [11, 22, 33]
        futures = [pool.submit(add, i) for i in range(5)]
        assert sorted(f.result() for f in concurrent.futures.as_completed(futures, timeout=10)) == list(range(5))


def test_a_task_that_raises_raises_in_its_future_as_the_same_class(one: Cluster) -> None:
    with one.executor("errors", max_workers=1) as pool:
        with pytest.raises(Refused, match="no"):
            pool.submit(fail, "no").result(timeout=10)
        with pytest.raises(ValueError, match="bad value"):
            pool.submit(builtin_fail).result(timeout=10)
        with pytest.raises(TypeError, match="not JSON"):
            pool.submit(not_json).result(timeout=10)
        with pytest.raises(TypeError, match="top level"):
            pool.submit(lambda: 1)


def test_tasks_from_any_node_run_once_each_on_the_nodes_with_workers(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        workers = [nodes.nodes[n].executor("spread", max_workers=2) for n in ("b", "c")]
        submitter = nodes.nodes["a"].executor("spread", max_workers=0)  # only submits
        RAN.clear()
        futures = [submitter.submit(add, i) for i in range(30)]
        assert sorted(f.result(timeout=20) for f in futures) == list(range(30))
        assert sum(RAN.values()) == 30 and set(RAN) <= {"b", "c"}
        for pool in (submitter, *workers):
            pool.shutdown()
        assert len(nodes.nodes["a"].dict("clusterio.tasks:spread")) == 0  # results collected are dropped
    finally:
        nodes.close()


def test_a_task_not_started_is_cancelled_and_shutdown_takes_no_more(one: Cluster) -> None:
    pool = one.executor("idle", max_workers=0)  # no workers: tasks wait
    waiting = pool.submit(add, 1)
    assert waiting.cancel() and waiting.cancelled()
    later = pool.submit(add, 2)
    pool.shutdown(wait=True, cancel_futures=True)
    assert later.cancelled()
    with pytest.raises(RuntimeError, match="after shutdown"):
        pool.submit(add, 3)


def test_a_task_running_cannot_be_cancelled(one: Cluster) -> None:
    RELEASE.clear()
    pool = one.executor("busy", max_workers=1)
    future = pool.submit(block)
    eventually(lambda: any(t["state"] == "running" for t in one.dict("clusterio.tasks:busy").values()))
    assert not future.cancel()
    RELEASE.set()
    assert future.result(timeout=10) == "released"
    pool.shutdown()


def test_a_task_whose_node_dies_fails_and_runs_nowhere_else(tmp_path: Path) -> None:
    RELEASE.clear()
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        Executor(nodes.nodes["b"]._self, "fragile", max_workers=1, ttl=1.0)
        submitter = Executor(nodes.nodes["a"]._self, "fragile", max_workers=0, ttl=1.0)
        future = submitter.submit(block)
        eventually(
            lambda: any(t["state"] == "running" for t in nodes.nodes["a"].dict("clusterio.tasks:fragile").values())
        )
        nodes.stop("b")  # mid-task: its lease is never renewed again
        start = time.monotonic()
        with pytest.raises(concurrent.futures.BrokenExecutor, match="node b"):
            future.result(timeout=20)
        assert time.monotonic() - start < 15
        submitter.shutdown()
    finally:
        RELEASE.set()
        nodes.close()


def test_the_module_function_names_the_default_executor() -> None:
    assert clusterio.executor.__doc__ and "max_workers" in clusterio.executor.__doc__


def test_an_idle_executor_writes_nothing(one: Cluster) -> None:
    with Executor(one._self, "quiet", max_workers=4, ttl=0.3) as pool:
        assert pool.submit(add, 1).result(timeout=10) == 1
        time.sleep(0.5)  # its future settled, its record forgotten
        before = one.status()["commit_index"]
        time.sleep(1.0)  # over three rounds of every thread
        assert one.status()["commit_index"] == before


HOLD = threading.Event()


def hold() -> str:
    """Keeps the only worker busy until the test lets it go: a wait that timed out would free it too soon."""
    HOLD.wait(120)
    return "held"


ORPHANS: list[str] = []  # its own, as a worker of another test may still be running add()


def lead_probe(nodes):
    return [n for n, c in nodes.nodes.items() if c.status()["role"] == "leader"]


def orphan() -> None:
    ORPHANS.append(threading.current_thread().name)


def test_the_tasks_of_a_submitter_that_died_are_dropped_and_never_run(tmp_path: Path) -> None:
    HOLD.clear()
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        worker = Executor(nodes.nodes["b"]._self, "orphans", max_workers=1, ttl=1.0)
        submitter = Executor(nodes.nodes["a"]._self, "orphans", max_workers=0, ttl=1.0)
        submitter.submit(hold)
        eventually(
            lambda: any(t["state"] == "running" for t in nodes.nodes["b"].dict("clusterio.tasks:orphans").values())
        )
        ORPHANS.clear()
        submitter.submit(orphan)  # waits behind hold: the only worker is busy
        nodes.stop("a")  # the submitter dies, and stops renewing its lease
        tasks = nodes.nodes["b"].dict("clusterio.tasks:orphans")
        eventually(lambda: len(tasks) == 1, timeout=10)  # the pending task is dropped; the running one stays
        print("LEFT", lead_probe(nodes), {k: (v["state"], v.get("fn")) for k, v in tasks.items()})
        HOLD.set()
        eventually(lambda: len(tasks) == 0, timeout=10)  # and goes once it finishes
        assert not ORPHANS
        worker.shutdown()
    finally:
        HOLD.set()
        nodes.close()


STARTS: list[str] = []


def block_first_run() -> str:
    """Blocks on its first run, as if its node died mid-run; later runs return."""
    with GUARD:
        STARTS.append(threading.current_thread().name.split("-")[1])
        first = len(STARTS) == 1
    if first:
        RELEASE.wait(30)
    return "ran again"


def test_with_retries_a_task_whose_node_dies_runs_again_on_another(tmp_path: Path) -> None:
    RELEASE.clear()
    STARTS.clear()
    nodes = Nodes(tmp_path)
    try:
        lead = nodes.leader()  # the submitter: the node that dies must not be the leader, whose election
        first, second = sorted(n for n in "abc" if n != lead)  # could outlast the submitter's lease
        Executor(nodes.nodes[first]._self, "retried", max_workers=1, ttl=2.0, retries=1)
        submitter = Executor(nodes.nodes[lead]._self, "retried", max_workers=0, ttl=2.0, retries=1)
        future = submitter.submit(block_first_run)
        eventually(lambda: bool(STARTS))
        assert STARTS == [first], STARTS
        Executor(nodes.nodes[second]._self, "retried", max_workers=1, ttl=2.0, retries=1)
        nodes.stop(first)  # mid-run: its lease lapses, and the task is pending again
        assert future.result(timeout=20) == "ran again"
        assert STARTS == [first, second]
        submitter.shutdown()
    finally:
        RELEASE.set()
        nodes.close()


def test_a_task_that_ran_cannot_be_cancelled_while_pending_again(one: Cluster) -> None:
    from clusterio.futures import _cancel

    one.dict("clusterio.tasks:again")["t"] = {"state": "pending", "run": 1, "order": 1}  # lapsed, to run again
    assert one.transaction(_cancel)("again", "t") is False
    assert one.dict("clusterio.tasks:again")["t"]["state"] == "pending"


def test_retries_must_be_a_count(one: Cluster) -> None:
    with pytest.raises(ValueError, match="retries"):
        one.executor("bad", max_workers=0, retries=-1)
