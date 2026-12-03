"""The contract of a transaction, enforced where it can be, alike on every node.

A transaction is a plain function at a module's top level; its arguments
and result are JSON values; it does not wait and reads nothing that differs
between nodes. What it raises, of any kind, is its outcome: its writes are
undone on every node and the caller gets the exception.
"""

from __future__ import annotations

import functools
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes

import clusterio
from clusterio import Cluster


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


def marked(result: Any) -> Any:
    clusterio.dict("d")["written"] = True
    return result


NOT_JSON = {
    "set": lambda: {1, 2},
    "bytes": lambda: b"x",
    "object": object,
    "int key": lambda: {1: "a"},
    "nan": lambda: float("nan"),
    "surrogate": lambda: chr(0xD800),
    "too deep": lambda: functools.reduce(lambda v, _: [v], range(101), 0),
}


def makes(kind: str) -> Any:
    clusterio.dict("d")["written"] = True
    return NOT_JSON[kind]()


def generator() -> Iterator[int]:
    clusterio.dict("d")["written"] = True
    yield 1


async def coroutine() -> int:
    return 1


async def async_generator() -> Any:
    yield 1


def reads_status() -> Any:
    return clusterio.status()


def waits() -> Any:
    return clusterio.wait_for(lambda: True, timeout=0.1)


def syncs() -> str:
    clusterio.sync()  # already linearizable here: nothing to wait for
    return "synced"


class Stop(BaseException):
    """Not an Exception: raised by the transaction's own code, so it is its outcome all the same."""


def raises(kind: str) -> None:
    clusterio.dict("d")["written"] = True
    raise {"stop": Stop("x"), "interrupt": KeyboardInterrupt(), "exit": SystemExit(3)}[kind]


def keywords(*, a: int, b: int = 2) -> list[int]:
    return [a, b]


class Holder:
    def method(self) -> int:
        return 1


@pytest.mark.parametrize("kind", NOT_JSON)
def test_a_result_that_is_not_json_raises_and_undoes_the_writes(cluster: Cluster, kind: str) -> None:
    with pytest.raises((TypeError, ValueError)):
        cluster.transaction(makes)(kind)
    assert "written" not in cluster.dict("d")


def test_a_json_result_comes_back(cluster: Cluster) -> None:
    for result in [None, 1, "s", [1, {"a": None}], {"k": [True]}]:
        assert cluster.transaction(marked)(result) == result


@pytest.mark.parametrize(
    "fn",
    [generator, coroutine, async_generator, functools.partial(marked, 1), Holder().method, lambda: 1, len],
)
def test_only_a_plain_top_level_function_is_a_transaction(cluster: Cluster, fn: Any) -> None:
    with pytest.raises(TypeError):
        cluster.transaction(fn)
    with pytest.raises(TypeError):
        clusterio.transaction(fn)


def test_a_transaction_cannot_wait_nor_read_what_differs_between_nodes(cluster: Cluster) -> None:
    with pytest.raises(RuntimeError, match="cannot wait"):
        cluster.transaction(waits)()
    with pytest.raises(RuntimeError, match="status"):
        cluster.transaction(reads_status)()
    assert cluster.transaction(syncs)() == "synced"


def test_keyword_arguments(cluster: Cluster) -> None:
    t = cluster.transaction(keywords)
    assert t(a=1) == [1, 2] and t(a=1, b=5) == [1, 5]
    with pytest.raises(TypeError, match="keyword-only"):
        t()  # type: ignore[call-arg]
    with pytest.raises(TypeError):
        t(1)  # type: ignore[misc]


@pytest.mark.parametrize(("kind", "error"), [("stop", Stop), ("interrupt", KeyboardInterrupt), ("exit", SystemExit)])
def test_whatever_a_transaction_raises_is_its_outcome_on_every_node(
    tmp_path: Path, kind: str, error: type[BaseException]
) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        with pytest.raises(error):
            leader.transaction(raises)(kind)
        leader.dict("d")["after"] = 1
        for c in nodes.nodes.values():
            assert c.wait_for(lambda c=c: c.dict("d").get("after") == 1, timeout=5)
            assert "written" not in c.dict("d")
            status = c.status()
            assert not status["halted"] and not status["failed"] and not status["closed"]
    finally:
        nodes.close()
