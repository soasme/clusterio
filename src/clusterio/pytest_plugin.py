"""Fixtures for testing clusterio apps with pytest, loaded wherever clusterio and pytest are installed.

``clusterio_node``
    A one-node cluster on the test's temporary directory, which the module
    functions (``clusterio.dict`` and the rest) use for the test.

``clusterio_cluster``
    A ``clusterio.testing.TestCluster`` of three nodes with a leader elected;
    the module functions use the leader, and the next after it stops. Size it with
    ``@pytest.mark.clusterio(size=5)``.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest

from .cluster import Cluster
from .testing import TestCluster, use


def pytest_configure(config: pytest.Config) -> None:
    config.addinivalue_line("markers", "clusterio(size=3): the number of nodes clusterio_cluster starts")


@pytest.fixture
def clusterio_node(tmp_path: Path) -> Iterator[Cluster]:
    """A one-node cluster for the test, which ``clusterio.dict`` and the other module functions use."""
    node = Cluster(node="test", peers={"test": ""}, data=tmp_path / "clusterio")
    try:
        with use(node):
            yield node
    finally:
        node.close()


@pytest.fixture
def clusterio_cluster(request: pytest.FixtureRequest, tmp_path: Path) -> Iterator[TestCluster]:
    """A TestCluster of three nodes, or ``@pytest.mark.clusterio(size=N)``; the module functions use its leader.

    After the leader is stopped or crashed, they use the next.
    """
    marker = request.node.get_closest_marker("clusterio")
    size = marker.kwargs.get("size", 3) if marker else 3
    with TestCluster(size, data=tmp_path / "clusterio") as cluster, use(cluster):
        yield cluster
