"""The Helm chart renders a cluster whose nodes find each other: rendered with ``helm template``, no Kubernetes."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from clusterio.cluster import check_name, parse_peers
from clusterio.kubernetes import from_environment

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


def test_scaling_gives_the_pods_their_statefulset_and_leave_to_read_only_it() -> None:
    docs = render("replicas=5", "members=3")
    stateful = docs["StatefulSet"]
    assert stateful["spec"]["replicas"] == 5
    assert len(parse_peers(env(stateful)["CLUSTERIO_PEERS"])) == 3  # the first members name the cluster
    variables = {k: v for k, v in env(stateful).items() if k != "CLUSTERIO_PEERS"}
    environ = {k: v for k, v in variables.items() if isinstance(v, str)}
    environ["CLUSTERIO_NAMESPACE"] = "prod"
    assert variables["CLUSTERIO_NAMESPACE"] == {"fieldRef": {"fieldPath": "metadata.namespace"}}
    sts = from_environment(environ)
    assert sts is not None and (sts.name, sts.first, sts.port) == ("demo-clusterio", 3, 7000)
    assert sts.address("demo-clusterio-4") == "demo-clusterio-4.demo-clusterio.prod.svc.cluster.local:7000"
    pod = stateful["spec"]["template"]["spec"]
    assert pod["serviceAccountName"] == docs["ServiceAccount"]["metadata"]["name"]
    assert docs["Role"]["rules"] == [
        {"apiGroups": ["apps"], "resources": ["statefulsets"], "resourceNames": ["demo-clusterio"], "verbs": ["get"]}
    ]
    assert docs["RoleBinding"]["roleRef"]["name"] == docs["Role"]["metadata"]["name"]


def test_without_scaling_the_pods_are_the_first_members_and_need_no_account() -> None:
    docs = render("scaling.enabled=false")
    assert "ServiceAccount" not in docs and "Role" not in docs
    assert "CLUSTERIO_KUBERNETES" not in env(docs["StatefulSet"])
    args = ["--set", "image.repository=myapp", "--set", "scaling.enabled=false", "--set", "replicas=5"]
    done = subprocess.run(["helm", "template", "demo", str(CHART), *args], capture_output=True, text=True)
    assert done.returncode != 0 and "scaling.enabled" in done.stderr
