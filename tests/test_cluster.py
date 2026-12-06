"""Clusters of real nodes over TCP on localhost, in one process and across processes."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import textwrap
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

import clusterio
from clusterio import Cluster


def free_ports(n: int) -> list[int]:
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def eventually(check: Callable[[], bool], timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.01)


class Nodes:
    def __init__(self, tmp: Path, size: int = 3):
        self.tmp = tmp
        names = "abcde"[:size]
        self.peers = {n: f"127.0.0.1:{p}" for n, p in zip(names, free_ports(size), strict=True)}
        self.nodes: dict[str, Cluster] = {}
        for n in names:
            self.start(n)

    def start(self, name: str) -> Cluster:
        self.nodes[name] = Cluster(node=name, peers=self.peers, data=self.tmp / name)
        return self.nodes[name]

    def stop(self, name: str) -> None:
        self.nodes.pop(name).close()

    def leader(self) -> str:
        eventually(lambda: any(c.raft.role == "leader" for c in self.nodes.values()))
        return next(n for n, c in self.nodes.items() if c.raft.role == "leader")

    def follower(self) -> str:
        leader = self.leader()
        return next(n for n in self.nodes if n != leader)

    def close(self) -> None:
        for c in self.nodes.values():
            c.close()


@pytest.fixture
def nodes(tmp_path: Path) -> Iterator[Nodes]:
    n = Nodes(tmp_path)
    yield n
    n.close()


def test_every_node_sees_every_write(nodes: Nodes) -> None:
    for i, c in enumerate(nodes.nodes.values()):
        c.dict("users")[f"user{i}"] = i
        c.list("log").append(i)
    for c in nodes.nodes.values():
        eventually(lambda c=c: len(c.dict("users")) == 3 and len(c.list("log")) == 3)
    logs = [list(c.list("log")) for c in nodes.nodes.values()]
    assert logs[0] == logs[1] == logs[2]


def test_a_node_reads_its_own_writes(nodes: Nodes) -> None:
    c = nodes.nodes[nodes.follower()]
    for i in range(50):
        c.dict("d")["k"] = i
        assert c.dict("d")["k"] == i


@clusterio.transaction
def take(worker: str) -> str | None:
    jobs = clusterio.list("jobs")
    if not jobs:
        return None
    job = jobs.pop(0)
    clusterio.dict("taken")[job] = worker
    return job  # type: ignore[no-any-return]


def test_workers_on_every_node_take_each_job_once(nodes: Nodes) -> None:
    leader = nodes.nodes[nodes.leader()]
    leader.list("jobs").extend([f"job{i}" for i in range(60)])
    got: dict[str, list[str]] = {n: [] for n in nodes.nodes}

    def work(name: str) -> None:
        run = nodes.nodes[name].transaction(take.fn)
        while (job := run(name)) is not None:
            got[name].append(job)

    threads = [threading.Thread(target=work, args=(n,)) for n in nodes.nodes for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    every = sorted(j for jobs in got.values() for j in jobs)
    assert every == sorted(f"job{i}" for i in range(60))
    for c in nodes.nodes.values():
        eventually(lambda c=c: len(c.dict("taken")) == 60)
        assert {n: sorted(j for j, w in c.dict("taken").items() if w == n) for n in got} == {
            n: sorted(jobs) for n, jobs in got.items()
        }


def test_a_lock_has_one_holder_across_nodes(nodes: Nodes) -> None:
    inside: list[str] = []
    overlap: list[bool] = []

    def hold(name: str) -> None:
        for _ in range(5):
            with nodes.nodes[name].lock("singleton", ttl=2):
                inside.append(name)
                overlap.append(len(inside) > 1)
                time.sleep(0.01)
                inside.remove(name)

    threads = [threading.Thread(target=hold, args=(n,)) for n in nodes.nodes]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(overlap) == 15 and not any(overlap)


def test_writes_go_on_after_the_leader_stops(nodes: Nodes) -> None:
    old = nodes.leader()
    nodes.nodes[old].dict("d")["before"] = 1
    nodes.stop(old)
    c = nodes.nodes[nodes.follower()]
    c.dict("d")["after"] = 2
    assert nodes.leader() != old
    nodes.start(old)
    eventually(lambda: dict(nodes.nodes[old].dict("d")) == {"before": 1, "after": 2})


def test_no_majority_no_write(nodes: Nodes) -> None:
    survivor = nodes.follower()
    for n in list(nodes.nodes):
        if n != survivor:
            nodes.stop(n)
    c = nodes.nodes[survivor]
    c.timeout = 1.0
    with pytest.raises(clusterio.Unavailable):
        c.dict("d")["k"] = 1
    assert "k" not in c.dict("d")


def test_a_restarted_cluster_keeps_its_data(tmp_path: Path) -> None:
    first = Nodes(tmp_path)
    writer = first.follower()
    first.nodes[writer].dict("d")["k"] = "v"
    first.close()
    again = Nodes.__new__(Nodes)
    again.tmp, again.peers, again.nodes = tmp_path, first.peers, {}
    for n in first.peers:
        again.start(n)
    try:
        assert again.nodes[writer].dict("d")["k"] == "v"  # it applied the write before it returned
        for c in again.nodes.values():
            eventually(lambda c=c: "k" in c.dict("d"))  # the others catch up once a leader commits
        again.nodes[again.follower()].dict("d")["k2"] = "v2"
    finally:
        again.close()


APP = """
import clusterio

@clusterio.transaction
def visit(node):
    visits = clusterio.dict("visits")
    visits[node] = visits.get(node, 0) + 1
    return sum(visits.values())

def main():
    import os
    total = visit(os.environ["CLUSTERIO_NODE"])
    print("total", total, flush=True)
    while sum(clusterio.dict("visits").values()) < 3:
        pass
    print("seen", dict(clusterio.dict("visits")), flush=True)
    # Stay until every node has seen all three, so none is left without a majority.
    clusterio.dict("done")[os.environ["CLUSTERIO_NODE"]] = True
    while len(clusterio.dict("done")) < 3:
        pass
"""


def test_clusterio_run_starts_an_app_on_every_node(tmp_path: Path) -> None:
    (tmp_path / "app.py").write_text(textwrap.dedent(APP))
    ports = free_ports(3)
    peers = ",".join(f"{n}=127.0.0.1:{p}" for n, p in zip("abc", ports, strict=True))
    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "clusterio.cli", "run", "app:main"],
            cwd=tmp_path,
            env={**os.environ, "CLUSTERIO_NODE": n, "CLUSTERIO_PEERS": peers, "CLUSTERIO_DATA": str(tmp_path / n)},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for n in "abc"
    ]
    outs = [p.communicate(timeout=30) for p in procs]
    for p, (out, err) in zip(procs, outs, strict=True):
        assert p.returncode == 0, err
        assert "seen {" in out
        assert "clusterio: node" in err
    totals = sorted(int(out.split()[1]) for out, _ in outs)
    assert totals == [1, 2, 3]


def test_clusterio_run_with_options_and_a_file(tmp_path: Path) -> None:
    (tmp_path / "job.py").write_text("import clusterio\n\ndef go():\n    clusterio.dict('d')['k'] = 1\n    return 3\n")
    done = subprocess.run(
        [
            sys.executable,
            "-m",
            "clusterio.cli",
            "run",
            str(tmp_path / "job.py") + ":go",
            "--node",
            "x",
            "--data",
            str(tmp_path / "x"),
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 3, done.stderr
    with Cluster(node="x", data=tmp_path / "x") as c:
        assert c.dict("d")["k"] == 1


def test_clusterio_run_passes_the_arguments_after_the_app(tmp_path: Path) -> None:
    (tmp_path / "app.py").write_text("import sys\n\ndef main():\n    print(sys.argv)\n")
    for k, extra in enumerate((["--", "-x", "1"], ["--node", "n"])):
        done = subprocess.run(
            [
                sys.executable,
                "-m",
                "clusterio.cli",
                "run",
                str(tmp_path / "app.py"),
                "--data",
                str(tmp_path / f"d{k}"),  # a node's data is its own: another node name, other data
                *extra,
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert done.returncode == 0, done.stderr
        assert done.stdout.strip() == repr(
            [str(tmp_path / "app.py"), *extra[1:]] if extra[0] == "--" else [str(tmp_path / "app.py")]
        )


def test_clusterio_run_refuses_a_file_named_as_an_imported_module(tmp_path: Path) -> None:
    (tmp_path / "queue.py").write_text("def main():\n    pass\n")
    done = subprocess.run(
        [sys.executable, "-m", "clusterio.cli", "run", str(tmp_path / "queue.py"), "--data", str(tmp_path / "d")],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode != 0
    assert "has the name of the module 'queue'" in done.stderr


def test_wait_for_wakes_when_another_node_writes(nodes: Nodes) -> None:
    writer, reader = list(nodes.nodes.values())[:2]
    woke: list[float] = []

    def wait() -> None:
        assert reader.wait_for(lambda: "go" in reader.dict("flags"), timeout=5)
        woke.append(time.monotonic())

    t = threading.Thread(target=wait)
    t.start()
    time.sleep(0.2)
    start = time.monotonic()
    writer.dict("flags")["go"] = True
    t.join()
    # Woken by the apply: without it, wait_for sleeps to its 5 s timeout. The bound leaves room for a busy CI runner,
    # where one replication took 0.21 s.
    assert woke[0] - start < 1.0
    assert not reader.wait_for(lambda: "never" in reader.dict("flags"), timeout=0.2)


def test_a_lock_passes_between_nodes_without_polling(nodes: Nodes) -> None:
    a, b = list(nodes.nodes.values())[:2]
    held = a.lock("baton", ttl=5)
    held.acquire()
    got: list[float] = []

    def take() -> None:
        with b.lock("baton", ttl=5):
            got.append(time.monotonic())

    t = threading.Thread(target=take)
    t.start()
    time.sleep(0.3)
    start = time.monotonic()
    held.release()
    t.join()
    assert got[0] - start < 1.0  # woken by the release, not by the lease lapsing 5 s on; room for a busy runner


def test_a_read_after_sync_sees_every_write_that_completed_before_it(nodes: Nodes) -> None:
    leader = nodes.nodes[nodes.leader()]
    follower = nodes.nodes[nodes.follower()]
    for i in range(50):
        leader.dict("d")["k"] = i
        follower.sync()
        assert follower.dict("d")["k"] == i


def test_status(nodes: Nodes) -> None:
    leader = nodes.leader()
    nodes.nodes[leader].dict("d")["k"] = 1
    for c in nodes.nodes.values():
        c.sync()
    statuses = {n: c.status() for n, c in nodes.nodes.items()}
    for n, st in statuses.items():
        assert st["node"] == n and st["peers"] == ["a", "b", "c"] and st["leader"] == leader
        assert st["role"] == ("leader" if n == leader else "follower")
        assert st["applied"] == st["commit_index"] <= st["log_length"]
        assert st["failed"] is False
    assert set(statuses[leader]["heard"]) == set(nodes.nodes) - {leader}
    assert all(0 <= t < 1 for t in statuses[leader]["heard"].values())
    assert len({st["term"] for st in statuses.values()}) == 1


def test_a_write_waiting_for_a_majority_fails_at_once_when_its_node_closes(tmp_path: Path) -> None:
    peers = {n: f"127.0.0.1:{p}" for n, p in zip("ab", free_ports(2), strict=True)}
    a = Cluster(node="a", peers=peers, data=tmp_path / "a", timeout=30)  # b never starts: no majority
    errors: list[BaseException] = []

    def write() -> None:
        try:
            a.dict("d")["k"] = 1
        except BaseException as e:
            errors.append(e)

    t = threading.Thread(target=write)
    t.start()
    time.sleep(0.2)
    started = time.monotonic()
    a.close()
    t.join(5)
    assert not t.is_alive() and time.monotonic() - started < 5
    assert isinstance(errors[0], RuntimeError) and "closed" in str(errors[0])


def test_a_script_closes_its_node_at_exit(tmp_path: Path) -> None:
    """So a leader that exits tells its peers what it committed, and drains what it queued for them."""
    script = (
        "import clusterio\n"
        "close = clusterio.Cluster.close\n"
        "clusterio.Cluster.close = lambda self: (print('closed', self.node), close(self))\n"
        "clusterio.dict('d')['k'] = 1\n"
    )
    env = {**os.environ, "CLUSTERIO_DATA": str(tmp_path)}
    done = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "closed local"


def test_concurrent_removes_on_every_node_remove_exactly_their_items(nodes: Nodes) -> None:
    clusters = list(nodes.nodes.values())
    clusters[0].list("l").extend(range(90))
    for c in clusters:
        c.sync()

    def remove(c: Cluster, k: int) -> None:
        shared = c.list("l")
        for v in range(k, 90, 3):
            shared.remove(v)

    threads = [threading.Thread(target=remove, args=(c, k)) for k, c in enumerate(clusters) if k < 2]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    clusters[2].sync()
    assert list(clusters[2].list("l")) == list(range(2, 90, 3))


def test_clusterio_run_finds_the_apps_transactions_before_the_node_applies_them(tmp_path: Path) -> None:
    """A node restarting after a crash applies, as it starts, entries it had not: their code must be loaded."""
    import sqlite3

    (tmp_path / "appdir").mkdir()
    (tmp_path / "appdir" / "counter_app.py").write_text(
        "import sys\n"
        "import clusterio\n\n\n"
        "@clusterio.transaction\n"
        "def bump():\n"
        "    d = clusterio.dict('d')\n"
        "    d['n'] = d.get('n', 0) + 1\n"
        "    return d['n']\n\n\n"
        "def main():\n"
        "    print(bump() if sys.argv[1:] == ['write'] else clusterio.dict('d').get('n'))\n"
    )
    elsewhere = tmp_path / "elsewhere"  # the app's directory is not the working one
    elsewhere.mkdir()

    def run(*extra: str) -> str:
        done = subprocess.run(
            [
                sys.executable,
                "-m",
                "clusterio.cli",
                "run",
                str(tmp_path / "appdir" / "counter_app.py"),
                "--data",
                str(tmp_path / "data"),
                *extra,
            ],
            capture_output=True,
            text=True,
            timeout=30,
            cwd=elsewhere,
        )
        assert done.returncode == 0, done.stderr
        return done.stdout.strip()

    assert run("--", "write") == "1"
    # As if it had died after storing the entry and before applying it.
    with sqlite3.connect(tmp_path / "data" / "clusterio.db") as db:
        (index,) = db.execute("SELECT idx FROM log WHERE entry LIKE '%counter_app:bump%'").fetchone()
        db.execute("UPDATE meta SET value = ? WHERE key = 'applied'", (index - 1,))
        db.execute("DELETE FROM dicts")
        db.execute("DELETE FROM requests")
        db.execute("DELETE FROM writers")
    assert run() == "1"  # applied again as it started, with the app's code


def test_clusterio_run_says_why_a_node_cannot_start(tmp_path: Path) -> None:
    (tmp_path / "app.py").write_text("def main():\n    pass\n")
    command = [sys.executable, "-m", "clusterio.cli", "run", str(tmp_path / "app.py"), "--data", str(tmp_path / "d")]
    with Cluster(data=tmp_path / "d"):  # holds the data
        done = subprocess.run(command, capture_output=True, text=True, timeout=30)
    assert done.returncode != 0
    assert "clusterio: " in done.stderr and "in use by a running node" in done.stderr
    assert "Traceback" not in done.stderr


def stamp() -> list[float]:
    return [clusterio.now(), clusterio.now()]


clusterio.transaction(stamp)


def test_every_node_names_the_same_leader_and_tells_the_time_of_an_entry(nodes: Nodes) -> None:
    leader = nodes.leader()
    eventually(lambda: all(c.leader == leader for c in nodes.nodes.values()))
    assert all(c.status()["leader"] == leader for c in nodes.nodes.values())
    assert all(f"node={name!r}" in repr(c) for name, c in nodes.nodes.items())

    follower = nodes.nodes[nodes.follower()]
    before = time.time()
    assert before - 1 <= follower.now() <= time.time() + 1  # outside a transaction, this node's clock
    made = follower.transaction(stamp)()
    assert made[0] == made[1] and before - 1 <= made[0] <= time.time() + 1  # the entry's time, fixed

    nodes.stop(leader)  # an election: no leader, then a new one every node names
    new = nodes.leader()
    assert new != leader
    eventually(lambda: all(c.leader == new for c in nodes.nodes.values()))


CLI_CASES = {
    "no such function": (
        "app.py",
        "def other():\n    pass\n",
        ["apps/app.py:main"],
        1,
        "clusterio: app has no function 'main'",
    ),
    "a file shadowed by a module": (
        "json.py",
        "def main():\n    pass\n",
        ["apps/json.py"],
        1,
        "clusterio: json.py has the name of the module 'json', which is imported instead; rename it",
    ),
    "malformed peers": (
        "app.py",
        "def main():\n    pass\n",
        ["apps/app.py", "--node", "a", "--peers", "a=nowhere"],
        1,
        "clusterio: peer 'a': expected host:port, with a port from 1 to 65535, got 'nowhere'",
    ),
    "an exit status": ("app.py", "def main():\n    return 3\n", ["apps/app.py"], 3, None),
}


@pytest.mark.parametrize("case", CLI_CASES)
def test_the_cli_says_what_is_wrong_in_one_line(tmp_path: Path, case: str) -> None:
    filename, source, args, status, message = CLI_CASES[case]
    (tmp_path / "apps").mkdir()  # not the working directory, which python -m imports from and the clusterio script not
    (tmp_path / "apps" / filename).write_text(source)
    done = subprocess.run(
        [sys.executable, "-m", "clusterio.cli", "run", *args],
        cwd=tmp_path,
        env={**os.environ, "CLUSTERIO_DATA": str(tmp_path / "data")},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == status, done.stderr
    assert "Traceback" not in done.stderr, done.stderr
    if message is not None:
        assert done.stderr.strip().splitlines()[-1] == message


def test_the_cli_without_an_app_runs_until_interrupted_and_then_closes_its_node(tmp_path: Path) -> None:
    import signal

    data = tmp_path / "data"
    proc = subprocess.Popen(
        [sys.executable, "-m", "clusterio.cli", "run", "--data", str(data)],
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert proc.stderr is not None
        assert proc.stderr.readline().startswith("clusterio: node local of local, data in ")
        proc.send_signal(signal.SIGINT)
        assert proc.wait(30) == 0
        assert "Traceback" not in proc.stderr.read()
    finally:
        proc.kill()
        proc.wait()
    with Cluster(data=data) as c:  # closed, so its data is free
        assert c.status()["role"] == "leader"
