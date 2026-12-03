"""Nodes as real processes, killed with SIGKILL mid-write, and many threads at once.

A process that is killed loses its memory and its open transactions: only
what SQLite stored survives. Every write a process saw acknowledged must
still be there once the cluster comes back, and none applied twice.
"""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import textwrap
import threading
import time
from pathlib import Path

import pytest
from test_cluster import Nodes, free_ports

from clusterio import Cluster, Unavailable

WRITER = textwrap.dedent(
    """
    import sys, itertools
    import clusterio

    def main():
        name = clusterio.cluster.default().node
        acked = clusterio.list("acked")
        for i in itertools.count():
            value = f"{name}-{sys.argv[-1]}-{i}"
            try:
                acked.append(value)
            except clusterio.Unavailable:
                continue
            print(value, flush=True)
    """
)


def start(tmp: Path, name: str, peers: dict[str, str], life: int) -> subprocess.Popen[str]:
    env = {
        **os.environ,
        "CLUSTERIO_NODE": name,
        "CLUSTERIO_PEERS": ",".join(f"{n}={a}" for n, a in peers.items()),
        "CLUSTERIO_DATA": str(tmp / name),
    }
    return subprocess.Popen(
        [sys.executable, "-m", "clusterio.cli", "run", f"{tmp / 'writer.py'}:main", "--", str(life)],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )


@pytest.mark.parametrize("seed", range(2))
def test_no_acknowledged_write_is_lost_when_nodes_are_killed(tmp_path: Path, seed: int) -> None:
    rng = random.Random(seed)
    (tmp_path / "writer.py").write_text(WRITER)
    names = ["a", "b", "c"]
    peers = {n: f"127.0.0.1:{p}" for n, p in zip(names, free_ports(3), strict=True)}
    acked: list[str] = []
    readers: list[threading.Thread] = []
    procs: dict[str, subprocess.Popen[str]] = {}
    lives = 0

    def launch(name: str) -> None:
        nonlocal lives
        lives += 1
        p = start(tmp_path, name, peers, lives)
        procs[name] = p
        t = threading.Thread(target=lambda: acked.extend(line.strip() for line in p.stdout or []))
        t.start()
        readers.append(t)

    for name in names:
        launch(name)
    deadline = time.monotonic() + 8
    try:
        while time.monotonic() < deadline:
            time.sleep(rng.uniform(0.3, 0.8))
            victim = rng.choice(names)
            procs[victim].send_signal(signal.SIGKILL)
            procs[victim].wait()
            time.sleep(rng.uniform(0, 0.3))
            launch(victim)
    finally:
        for p in procs.values():
            p.send_signal(signal.SIGKILL)
            p.wait()
        for t in readers:
            t.join(10)

    assert len(acked) > 100, f"only {len(acked)} writes acknowledged"
    nodes = {n: Cluster(node=n, peers=peers, data=tmp_path / n, timeout=2) for n in names}
    try:
        deadline = time.monotonic() + 30
        while True:
            try:
                nodes["a"].sync()
                break
            except Unavailable:
                assert time.monotonic() < deadline, "the restarted cluster does not commit"
        for n in nodes.values():
            n.sync()
        final = [list(n.list("acked")) for n in nodes.values()]
    finally:
        for n in nodes.values():
            n.close()
    assert final[0] == final[1] == final[2]
    assert len(final[0]) == len(set(final[0])), "a write was applied twice"
    missing = set(acked) - set(final[0])
    assert not missing, f"{len(missing)} acknowledged writes lost, e.g. {sorted(missing)[:5]}"


def bump(name: str) -> int:
    import clusterio

    counters = clusterio.dict("counters")
    counters[name] = counters.get(name, 0) + 1
    return counters[name]


def test_many_threads_on_every_node_count_exactly(tmp_path: Path) -> None:
    """24 threads across three nodes, 40 increments each, through transactions: the count is exact, and each value is seen once."""
    nodes = Nodes(tmp_path)
    seen: list[int] = []
    guard = threading.Lock()

    def worker(c: Cluster) -> None:
        increment = c.transaction(bump)
        for _ in range(40):
            v = increment("hits")
            with guard:
                seen.append(v)

    try:
        threads = [threading.Thread(target=worker, args=(c,)) for c in nodes.nodes.values() for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(120)
        assert sorted(seen) == list(range(1, 24 * 40 + 1))
        for c in nodes.nodes.values():
            c.sync()
            assert c.dict("counters")["hits"] == 24 * 40
    finally:
        nodes.close()


MOVER = textwrap.dedent(
    """
    import itertools
    import clusterio

    @clusterio.transaction
    def move(i):
        accounts = clusterio.dict("accounts")
        a, b = accounts.get("a", 1000), accounts.get("b", 0)
        accounts["a"], accounts["b"] = a - 1, b + 1
        clusterio.list("moves").append(i)

    def main():
        for i in itertools.count():
            move(i)
            with clusterio.open(f"f{i}", "w") as f:
                f.write(str(i % 10) * 100_000)
            print(i, flush=True)
    """
)


@pytest.mark.parametrize("seed", range(3))
def test_a_transaction_and_a_file_are_whole_or_absent_after_sigkill(
    tmp_path: Path, seed: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Killed between any two instructions, a process leaves each transaction and each file whole or not at all."""
    (tmp_path / "mover.py").write_text(MOVER)
    data = tmp_path / "data"
    proc = subprocess.Popen(
        [sys.executable, "-m", "clusterio.cli", "run", f"{tmp_path / 'mover.py'}:main"],
        env={**os.environ, "CLUSTERIO_DATA": str(data)},
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        text=True,
    )
    assert proc.stdout is not None
    acked = [int(proc.stdout.readline())]  # under way
    time.sleep(random.Random(seed).uniform(0.05, 0.5))
    proc.send_signal(signal.SIGKILL)
    acked += [int(line) for line in proc.stdout.read().split()]
    proc.wait()

    monkeypatch.syspath_prepend(str(tmp_path))  # the transaction's code, for entries applied as the node restarts
    monkeypatch.delitem(sys.modules, "mover", raising=False)
    import mover  # noqa: F401  # registers it, as the app did

    with Cluster(data=data) as c:
        accounts, moves = dict(c.dict("accounts")), list(c.list("moves"))
        assert accounts["a"] + accounts["b"] == 1000 and accounts["b"] == len(moves), (accounts, len(moves))
        assert moves == list(range(len(moves)))  # each move once, in order, none lost in the middle
        assert set(acked) <= set(moves)
        files = c.listdir()
        for name in files:
            i = int(name[1:])
            with c.open(name) as f:
                assert f.read() == str(i % 10) * 100_000, f"{name} is not whole"
        assert {f"f{i}" for i in acked} <= set(files)
    assert len(acked) > 1
