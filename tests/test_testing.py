"""clusterio.testing and its pytest fixtures: what an app's tests use to run a cluster and break it."""

from __future__ import annotations

import pytest

import clusterio
from clusterio import cluster as cluster_module
from clusterio.testing import TestCluster, eventually, use

pytest_plugins = ["pytester"]


def test_a_test_cluster_elects_a_leader_and_every_node_sees_a_write() -> None:
    with TestCluster(3) as cluster:
        leader = cluster.leader()
        leader.dict("orders")["tea"] = 1
        cluster.sync()
        assert [n.dict("orders").get("tea") for n in cluster] == [1, 1, 1]
        assert len(cluster.followers()) == 2 and len(cluster) == 3
    assert not cluster.data.exists()  # its temporary data is gone


def test_a_crashed_leader_is_replaced_and_comes_back_with_its_data() -> None:
    with TestCluster(3) as cluster:
        old = cluster.leader()
        old.dict("d")["k"] = "v"
        cluster.crash(old.node)
        new = cluster.leader()
        assert new.node != old.node and new.dict("d")["k"] == "v"
        new.dict("d")["later"] = True
        back = cluster.start(old.node)
        eventually(lambda: back.dict("d").get("later") is True)


def test_a_minority_cut_off_cannot_write_and_catches_up_once_healed() -> None:
    with TestCluster(3, timeout=1.0) as cluster:
        leader = cluster.leader()
        alone = next(n for n in cluster if n is not leader)
        cluster.isolate(alone.node)
        with pytest.raises(clusterio.Unavailable):
            alone.dict("d")["from the minority"] = 1
        leader.dict("d")["from the majority"] = 1
        cluster.heal()
        eventually(lambda: alone.dict("d").get("from the majority") == 1)


def test_a_partition_leaves_the_leader_with_the_majority() -> None:
    with TestCluster(3) as cluster:
        cluster.leader()
        cluster.partition(["a"], ["b", "c"])
        assert cluster.leader().node in ("b", "c")
        cluster.heal()


def test_use_points_the_module_functions_at_a_node_and_puts_back_what_was_there() -> None:
    before = cluster_module._using
    with TestCluster(1) as cluster, use(cluster["a"]) as node:
        clusterio.dict("d")["k"] = 1
        assert node.dict("d")["k"] == 1 and clusterio.status()["node"] == "a"
    assert cluster_module._using is before


APP = """
import clusterio

def place(item):
    clusterio.counter("orders")[item] += 1
"""

TESTS = """
import pytest
import clusterio
from app import place

def test_on_one_node(clusterio_node):
    place("tea")
    assert clusterio.counter("orders")["tea"] == 1

@pytest.mark.clusterio(size=5)
def test_on_five_nodes(clusterio_cluster):
    place("tea")
    assert len(clusterio_cluster) == 5
    clusterio_cluster.sync()
    assert all(node.counter("orders")["tea"] == 1 for node in clusterio_cluster)

def test_the_module_functions_follow_the_leader(clusterio_cluster):
    place("tea")
    clusterio_cluster.crash(clusterio_cluster.leader().node)
    place("tea")  # through the next leader
    assert clusterio.counter("orders")["tea"] == 2
"""


def test_an_apps_tests_get_the_fixtures_by_installing_clusterio(pytester: pytest.Pytester) -> None:
    pytester.makepyfile(app=APP, test_app=TESTS)
    result = pytester.runpytest_subprocess("-p", "no:cacheprovider")
    result.assert_outcomes(passed=3)
