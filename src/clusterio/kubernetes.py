"""Members that follow a StatefulSet's scale, for the Helm chart: ``clusterio run`` does this when
``CLUSTERIO_KUBERNETES`` is set.

A StatefulSet's pods are ``NAME-0``, ``NAME-1`` and so on, each at a stable
address of its headless Service. The first ``CLUSTERIO_MEMBERS`` pods are the
cluster's first members; a pod past them starts as a node that joins. The
leader checks the StatefulSet's replicas through the Kubernetes API, with
the pod's service account, and adds the pods below them that are up and not
yet members, one at a time. A pod at or past the replicas, which Kubernetes
is stopping because the StatefulSet was scaled down, removes itself before
it exits, and marks its data: it is no member, and if the StatefulSet grows
again, it starts from new data, as a node that joins. A pod that restarts
below the replicas keeps its data and its place. The leader also removes the
members past the replicas that are gone without leaving.
"""

from __future__ import annotations

import contextlib
import json
import logging
import os
import shutil
import socket
import ssl
import threading
import time
import urllib.request
from collections.abc import Callable, MutableMapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .cluster import Cluster

log = logging.getLogger("clusterio")

ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
LEFT = "clusterio.left"  # in a node's data: it left the cluster, and its data serves no member


@dataclass(frozen=True)
class StatefulSet:
    """The StatefulSet whose pods are the nodes, and where each is."""

    name: str
    namespace: str
    service: str
    domain: str
    port: int
    first: int  # the first members: pods 0 to first - 1

    def pod(self, ordinal: int) -> str:
        return f"{self.name}-{ordinal}"

    def ordinal(self, pod: str) -> int | None:
        prefix, _, number = pod.rpartition("-")
        return int(number) if prefix == self.name and number.isdigit() else None

    def address(self, pod: str) -> str:
        return f"{pod}.{self.service}.{self.namespace}.svc.{self.domain}:{self.port}"

    def peers(self, pod: str) -> dict[str, str]:
        """What ``pod`` names in ``CLUSTERIO_PEERS``: the first members, and itself."""
        peers = {self.pod(i): self.address(self.pod(i)) for i in range(self.first)}
        return {**peers, pod: self.address(pod)}

    def joins(self, pod: str) -> bool:
        ordinal = self.ordinal(pod)
        return ordinal is None or ordinal >= self.first

    def replicas(self) -> int:
        """The StatefulSet's replicas, as the Kubernetes API has them now."""
        host = os.environ["KUBERNETES_SERVICE_HOST"]
        host = f"[{host}]" if ":" in host else host
        url = (
            f"https://{host}:{os.environ.get('KUBERNETES_SERVICE_PORT', '443')}"
            f"/apis/apps/v1/namespaces/{self.namespace}/statefulsets/{self.name}"
        )
        token = (ACCOUNT / "token").read_text().strip()
        request = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
        context = ssl.create_default_context(cafile=str(ACCOUNT / "ca.crt"))
        with urllib.request.urlopen(request, timeout=5, context=context) as response:
            return int(json.load(response)["spec"]["replicas"])


def from_environment(env: MutableMapping[str, str] | None = None) -> StatefulSet | None:
    """The StatefulSet the chart names in the environment; None outside Kubernetes mode."""
    env = os.environ if env is None else env
    if env.get("CLUSTERIO_KUBERNETES", "") in ("", "0", "false"):
        return None
    return StatefulSet(
        name=env["CLUSTERIO_STATEFULSET"],
        namespace=env["CLUSTERIO_NAMESPACE"],
        service=env.get("CLUSTERIO_SERVICE", env["CLUSTERIO_STATEFULSET"]),
        domain=env.get("CLUSTERIO_CLUSTER_DOMAIN", "cluster.local"),
        port=int(env.get("CLUSTERIO_PORT", "7000")),
        first=int(env["CLUSTERIO_MEMBERS"]),
    )


def configure(sts: StatefulSet, env: MutableMapping[str, str] | None = None) -> None:
    """Set this pod's peers and whether it joins; clear the data of a pod that left, so it joins anew."""
    env = os.environ if env is None else env
    pod = env["CLUSTERIO_NODE"]
    left = Path(env.get("CLUSTERIO_DATA", f".clusterio/{pod}")) / LEFT
    env["CLUSTERIO_PEERS"] = ",".join(f"{n}={a}" for n, a in sts.peers(pod).items())
    if left.exists():
        clear(left.parent)
    if left.exists() or sts.joins(pod):
        env["CLUSTERIO_JOIN"] = "1"  # the mark stays until the node has started, on new data, as one that joins


def clear(data: Path) -> None:
    """Delete a node's data, which serves no member: its database, not the directory, a volume's mount."""
    for path in data.iterdir():
        if path.name not in (LEFT, "lost+found"):
            shutil.rmtree(path) if path.is_dir() else path.unlink()


def reachable(address: str, timeout: float = 1.0) -> bool:
    host, _, port = address.rpartition(":")
    try:
        with socket.create_connection((host, int(port)), timeout=timeout):
            return True
    except OSError:
        return False


class Scaler:
    """Keeps the members the StatefulSet's pods, on the leader; and has a pod scaled away leave."""

    def __init__(
        self,
        node: Cluster,
        sts: StatefulSet,
        interval: float = 5.0,
        replicas: Callable[[], int] | None = None,
        reachable: Callable[[str], bool] = reachable,
    ):
        self.node = node
        self.sts = sts
        self.interval = interval
        self.replicas = replicas or sts.replicas
        self.reachable = reachable
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name=f"clusterio-{node.node}-scaler", daemon=True)

    def start(self) -> Scaler:
        """Start reconciling; the node has started, so a mark that it had left is no longer needed."""
        with contextlib.suppress(FileNotFoundError):
            (self.node.data / LEFT).unlink()
        self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join()

    def _run(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                if self.node.status()["role"] == "leader":
                    done = self.reconcile()
                    if done:
                        log.info("scaler: %s", done)
            except Exception:  # the API, or a change not applied in time: the next round tries again
                log.info("scaler: could not reconcile the members", exc_info=True)

    def reconcile(self) -> str | None:
        """Make one change toward members that are the pods below the replicas: what it did, or None."""
        replicas = self.replicas()
        members = self.node._configuration()
        for ordinal in range(replicas):
            pod = self.sts.pod(ordinal)
            if pod not in members and self.reachable(self.sts.address(pod)):
                self.node.add_member(pod, self.sts.address(pod))
                return f"added {pod}"
        for pod in sorted(members):
            ordinal = self.sts.ordinal(pod)
            if ordinal is not None and ordinal >= replicas and len(members) > 1 and not self.reachable(members[pod]):
                self.node.remove_member(pod)
                return f"removed {pod}"
        return None

    def leave(self, timeout: float = 30.0) -> bool:
        """If this pod is past the replicas, remove it from the members, and mark its data: whether it left."""
        ordinal = self.sts.ordinal(self.node.node)
        try:
            if ordinal is None or ordinal < self.replicas():
                return False  # a restart: it keeps its place
        except Exception:
            log.warning("scaler: cannot tell if this pod is scaled away; it stays a member", exc_info=True)
            return False
        deadline = time.monotonic() + timeout
        # A node removed never applies the change, as it is sent nothing more: a member tells it, once committed.
        while not self.node.status()["removed"]:
            try:
                members = self.node._configuration()
                if self.node.node not in members:
                    break  # a leader that removed itself applies the change
                if len(members) == 1:
                    return False  # the last member stays
                self.node.remove_member(self.node.node)
            except Exception:  # not yet a member, another change first, no majority, or removed and not told yet
                if self.node.status()["removed"]:
                    break
                if time.monotonic() >= deadline:
                    log.warning("scaler: %s could not leave the members in time", self.node.node, exc_info=True)
                    return False
                time.sleep(0.5)
        (self.node.data / LEFT).touch()
        log.info("scaler: %s left the members", self.node.node)
        return True
