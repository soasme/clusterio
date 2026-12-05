"""The Helm chart renders a cluster whose nodes find each other: rendered with ``helm template``, no Kubernetes."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from clusterio.cluster import check_name, parse_peers

CHART = Path(__file__).parent.parent / "charts" / "clusterio"
pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")


def render(*sets: str) -> dict[str, Any]:
    args = [a for s in ("image.repository=myapp", *sets) for a in ("--set", s)]
    out = subprocess.run(
        ["helm", "template", "demo", str(CHART), "-n", "prod", *args], capture_output=True, text=True, check=True
    ).stdout
    return {d["kind"]: d for d in yaml.safe_load_all(out) if d}


def env(stateful: dict[str, Any]) -> dict[str, Any]:
    [container] = stateful["spec"]["template"]["spec"]["containers"]
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in container["env"]}


def test_each_pod_is_a_node_named_after_it_and_the_peers_name_every_pod_at_its_stable_address() -> None:
    docs = render()
    stateful, service = docs["StatefulSet"], docs["Service"]
    assert stateful["spec"]["replicas"] == 3 and stateful["spec"]["podManagementPolicy"] == "Parallel"
    assert stateful["spec"]["serviceName"] == service["metadata"]["name"] == "demo-clusterio"
    assert service["spec"]["clusterIP"] == "None" and service["spec"]["publishNotReadyAddresses"] is True
    variables = env(stateful)
    assert variables["CLUSTERIO_NODE"] == {"fieldRef": {"fieldPath": "metadata.name"}}
    peers = parse_peers(variables["CLUSTERIO_PEERS"])
    pods = [f"demo-clusterio-{i}" for i in range(3)]
    assert list(peers) == pods
    for pod in pods:
        check_name(pod)
        assert peers[pod] == f"{pod}.demo-clusterio.prod.svc.cluster.local:7000"


def test_each_node_keeps_its_data_on_a_volume_of_its_own() -> None:
    stateful = render("storage.size=5Gi", "storage.storageClass=fast")["StatefulSet"]
    [container] = stateful["spec"]["template"]["spec"]["containers"]
    [mount] = container["volumeMounts"]
    assert env(stateful)["CLUSTERIO_DATA"] == mount["mountPath"]
    [claim] = stateful["spec"]["volumeClaimTemplates"]
    assert claim["metadata"]["name"] == mount["name"]
    assert claim["spec"]["resources"]["requests"]["storage"] == "5Gi" and claim["spec"]["storageClassName"] == "fast"
    assert container["command"] == ["clusterio", "run", "app:main"]


def test_the_number_of_members_makes_the_pods_and_the_peers() -> None:
    stateful = render("members=5", "port=9000")["StatefulSet"]
    assert stateful["spec"]["replicas"] == 5
    peers = parse_peers(env(stateful)["CLUSTERIO_PEERS"])
    assert len(peers) == 5 and all(a.endswith(":9000") for a in peers.values())


def test_a_chart_without_an_image_or_members_is_refused() -> None:
    for sets in ([], ["image.repository=myapp", "members=0"]):
        args = [a for s in sets for a in ("--set", s)]
        done = subprocess.run(["helm", "template", "demo", str(CHART), *args], capture_output=True, text=True)
        assert done.returncode != 0
    lint = subprocess.run(["helm", "lint", str(CHART), "--set", "image.repository=myapp"], capture_output=True)
    assert lint.returncode == 0, lint.stdout
