"""Members that follow a StatefulSet's scale: the pods' peers, adding pods, and pods that leave as they go."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from test_cluster import eventually

from clusterio import Cluster
from clusterio.kubernetes import LEFT, Scaler, StatefulSet, configure, from_environment
from clusterio.testing import free_ports


@dataclass(frozen=True)
class Local(StatefulSet):
    """Pods on ports of localhost, instead of addresses of a Service."""

    ports: tuple[int, ...] = ()

    def address(self, pod: str) -> str:
        return f"127.0.0.1:{self.ports[self.ordinal(pod) or 0]}"


ENV = {
    "CLUSTERIO_KUBERNETES": "1",
    "CLUSTERIO_STATEFULSET": "web",
    "CLUSTERIO_NAMESPACE": "shop",
    "CLUSTERIO_MEMBERS": "3",
    "CLUSTERIO_PORT": "7000",
}


def test_the_chart_names_the_statefulset_in_the_environment() -> None:
    assert from_environment({}) is None
    sts = from_environment(dict(ENV))
    assert sts == StatefulSet("web", "shop", "web", "cluster.local", 7000, 3)
    assert sts.address("web-1") == "web-1.web.shop.svc.cluster.local:7000"
    assert (sts.ordinal("web-12"), sts.ordinal("api-1"), sts.ordinal("web-x")) == (12, None, None)


def test_a_first_member_names_the_first_members_and_a_later_pod_joins(tmp_path: Path) -> None:
    sts = from_environment(dict(ENV))
    assert sts is not None
    first = {**ENV, "CLUSTERIO_NODE": "web-1", "CLUSTERIO_DATA": str(tmp_path / "1")}
    configure(sts, first)
    assert first["CLUSTERIO_PEERS"].split(",") == [f"web-{i}=web-{i}.web.shop.svc.cluster.local:7000" for i in range(3)]
    assert "CLUSTERIO_JOIN" not in first
    later = {**ENV, "CLUSTERIO_NODE": "web-4", "CLUSTERIO_DATA": str(tmp_path / "4")}
    configure(sts, later)
    assert later["CLUSTERIO_PEERS"].endswith(",web-4=web-4.web.shop.svc.cluster.local:7000")
    assert later["CLUSTERIO_JOIN"] == "1"


def test_a_pod_that_left_starts_from_new_data_and_joins(tmp_path: Path) -> None:
    sts = from_environment(dict(ENV))
    assert sts is not None
    data = tmp_path / "data"
    data.mkdir()
    (data / "clusterio.db").write_text("old")
    (data / LEFT).touch()
    env = {**ENV, "CLUSTERIO_NODE": "web-0", "CLUSTERIO_DATA": str(data)}  # a first member, scaled away and back
    configure(sts, env)
    assert env["CLUSTERIO_JOIN"] == "1"
    assert [p.name for p in data.iterdir()] == [LEFT]  # its database is gone; the mark goes once it starts


@pytest.fixture
def pods(tmp_path: Path) -> Iterator[tuple[Local, dict[str, Cluster]]]:
    sts = Local("web", "shop", "web", "cluster.local", 0, 3, tuple(free_ports(5)))
    nodes = {
        sts.pod(i): Cluster(node=sts.pod(i), peers=sts.peers(sts.pod(i)), data=tmp_path / str(i), timeout=3)
        for i in range(3)
    }
    yield sts, nodes
    for node in nodes.values():
        node.close()


def leader(nodes: dict[str, Cluster]) -> Cluster:
    found: list[Cluster] = []
    eventually(lambda: bool(found.extend(n for n in nodes.values() if n.status()["role"] == "leader") or found))
    return found[0]


def start(sts: Local, nodes: dict[str, Cluster], ordinal: int, data: Path) -> Cluster:
    pod = sts.pod(ordinal)
    nodes[pod] = Cluster(node=pod, peers=sts.peers(pod), data=data, join=True, timeout=3)
    return nodes[pod]


def test_the_leader_adds_the_pods_a_scale_up_starts_one_at_a_time(tmp_path: Path, pods) -> None:
    sts, nodes = pods
    lead = leader(nodes)
    lead.dict("orders")["tea"] = 1
    replicas = 5
    scaler = Scaler(lead, sts, replicas=lambda: replicas)
    assert scaler.reconcile() is None  # pods 3 and 4 are not up yet: nothing to add
    start(sts, nodes, 3, tmp_path / "3")
    start(sts, nodes, 4, tmp_path / "4")
    assert scaler.reconcile() == "added web-3"
    assert scaler.reconcile() == "added web-4"
    assert scaler.reconcile() is None
    assert sorted(lead._configuration()) == [f"web-{i}" for i in range(5)]
    eventually(lambda: nodes["web-4"].dict("orders").get("tea") == 1)


def test_a_pod_scaled_away_leaves_as_it_stops_and_one_restarting_stays(tmp_path: Path, pods) -> None:
    sts, nodes = pods
    lead = leader(nodes)
    replicas = 4
    start(sts, nodes, 3, tmp_path / "3")
    assert Scaler(lead, sts, replicas=lambda: replicas).reconcile() == "added web-3"
    eventually(lambda: "web-3" in nodes["web-3"].status()["members"])
    assert Scaler(nodes["web-3"], sts, replicas=lambda: replicas).leave() is False  # a restart: it stays
    replicas = 3
    assert Scaler(nodes["web-3"], sts, replicas=lambda: replicas).leave() is True
    assert sorted(lead._configuration()) == ["web-0", "web-1", "web-2"]
    assert (tmp_path / "3" / LEFT).exists()


def test_the_leader_removes_a_pod_scaled_away_that_is_gone_without_leaving(tmp_path: Path, pods) -> None:
    sts, nodes = pods
    lead = leader(nodes)
    replicas = 4
    start(sts, nodes, 3, tmp_path / "3")
    scaler = Scaler(lead, sts, replicas=lambda: replicas)
    assert scaler.reconcile() == "added web-3"
    nodes.pop("web-3").close()  # killed, as by a scale-down that left it no time
    assert scaler.reconcile() is None  # still wanted: a pod restarting
    replicas = 3
    assert scaler.reconcile() == "removed web-3"
    assert sorted(lead._configuration()) == ["web-0", "web-1", "web-2"]


def test_clusterio_run_closes_its_node_on_sigterm_as_kubernetes_stops_a_pod(tmp_path: Path) -> None:
    import signal
    import subprocess
    import sys

    [port] = free_ports(1)
    command = [sys.executable, "-m", "clusterio.cli", "run", "--node", "a", "--peers", f"a=127.0.0.1:{port}"]
    node = subprocess.Popen([*command, "--data", str(tmp_path / "a")], stderr=subprocess.PIPE, text=True)
    try:
        eventually(lambda: (tmp_path / "a" / "clusterio.db").exists())
        node.send_signal(signal.SIGTERM)
        _, err = node.communicate(timeout=20)
    finally:
        node.kill()
    assert node.returncode == 0, err
    assert "Traceback" not in err


def test_a_pod_scaled_away_and_back_starts_from_new_data_and_gets_the_log(tmp_path: Path, pods) -> None:
    sts, nodes = pods
    lead = leader(nodes)
    replicas = 4
    scaler = Scaler(lead, sts, replicas=lambda: replicas)
    start(sts, nodes, 3, tmp_path / "3")
    assert scaler.reconcile() == "added web-3"
    eventually(lambda: "web-3" in nodes["web-3"].status()["members"])
    lead.dict("orders")["before"] = 1
    eventually(lambda: nodes["web-3"].dict("orders").get("before") == 1)
    replicas = 3
    assert Scaler(nodes["web-3"], sts, replicas=lambda: replicas).leave() is True
    nodes.pop("web-3").close()
    lead.dict("orders")["away"] = 1
    replicas = 4
    env = {**ENV, "CLUSTERIO_STATEFULSET": "web", "CLUSTERIO_NODE": "web-3", "CLUSTERIO_DATA": str(tmp_path / "3")}
    configure(sts, env)
    assert env["CLUSTERIO_JOIN"] == "1"
    back = start(sts, nodes, 3, tmp_path / "3")
    Scaler(back, sts, replicas=lambda: replicas, interval=3600).start().stop()
    assert not (tmp_path / "3" / LEFT).exists()
    eventually(lambda: scaler.reconcile() == "added web-3" or "web-3" in lead._configuration())
    eventually(lambda: back.dict("orders").get("away") == 1, timeout=20)
