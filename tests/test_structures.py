"""Counter and count, shared by the cluster: each change one step, so nothing counted twice or lost."""

from __future__ import annotations

import collections
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes

from clusterio import Cluster


@pytest.fixture
def one(tmp_path: Path) -> Iterator[Cluster]:
    node = Cluster(node="a", peers={"a": ""}, data=tmp_path / "a")
    yield node
    node.close()


def test_a_missing_key_counts_zero_and_counts_add_and_set_as_collections_counter_does(one: Cluster) -> None:
    c = one.counter("words")
    assert c["nothing"] == 0 and "nothing" not in c
    c["spam"] += 2
    c["spam"] -= 1
    c["eggs"] = 5
    c["ham"] = c["eggs"] + 1  # computed from another key: a value to set, not a change of ham
    c["eggs"] = c["eggs"] * 2  # not an addition: set
    del c["nothing"]  # a missing key: no error, as collections.Counter
    c["half"] = 0.5
    c["half"] += 1  # a float count: read, added and set
    assert c.copy() == collections.Counter({"spam": 1, "eggs": 10, "ham": 6, "half": 1.5})


def test_update_and_subtract_take_keys_or_counts_in_one_step(one: Cluster) -> None:
    c = one.counter("votes")
    c.update(["ada", "bob", "ada"])
    c.update({"bob": 3}, cy=2)
    c.subtract(["cy"], ada=1)
    assert c == {"ada": 1, "bob": 4, "cy": 1}
    assert c.add("bob", 10) == 14
    assert c.most_common(1) == [("bob", 14)] and c.total() == 16
    assert sorted(c.elements()) == ["ada"] + ["bob"] * 14 + ["cy"]
    assert c + collections.Counter(ada=1) == collections.Counter(ada=2, bob=14, cy=1)
    assert c - {"bob": 20} == collections.Counter(ada=1, cy=1)
    c.clear()
    assert len(c) == 0


def test_counts_are_numbers_and_keys_are_str(one: Cluster) -> None:
    c = one.counter("typed")
    with pytest.raises(TypeError):
        c[1] = 2  # type: ignore[index]
    with pytest.raises(TypeError):
        c["k"] = True
    with pytest.raises(TypeError):
        c.update({"k": "1"})  # type: ignore[dict-item]


def test_threads_counting_at_once_lose_no_count(one: Cluster) -> None:
    c = one.counter("hits")

    def hit() -> None:
        for _ in range(25):
            c["page"] += 1

    threads = [threading.Thread(target=hit) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert c["page"] == 200


def test_nodes_counting_and_drawing_numbers_at_once_lose_none_and_share_none(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        taken: list[int] = []
        guard = threading.Lock()

        def work(node: Cluster) -> None:
            c, ids = node.counter("hits"), node.count("ids", 1)
            for _ in range(10):
                c["page"] += 1
                number = next(ids)
                with guard:
                    taken.append(number)

        threads = [threading.Thread(target=work, args=(node,)) for node in nodes.nodes.values()]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for node in nodes.nodes.values():
            node.sync()
            assert node.counter("hits")["page"] == 30
        assert sorted(taken) == list(range(1, 31))
    finally:
        nodes.close()


def test_a_count_starts_and_steps_as_itertools_count_and_every_user_agrees_on_both(one: Cluster) -> None:
    evens = one.count("evens", 0, 2)
    assert [next(evens) for _ in range(3)] == [0, 2, 4]
    assert next(iter(one.count("evens", 0, 2))) == 6  # another object of the name: the same sequence
    halves = one.count("halves", 1, 0.5)
    assert [next(halves), next(halves)] == [1, 1.5]
    with pytest.raises(ValueError, match="from 0 by 2"):
        next(one.count("evens", 1, 2))
    with pytest.raises(TypeError):
        one.count("bad", "0")  # type: ignore[arg-type]
    assert repr(evens) == "clusterio.count('evens', 0, 2)"
