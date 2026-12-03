"""What a node does when something goes wrong inside it: it stops, says so, and never diverges.

- A node without a transaction's code stops applying the log, still stores
  and votes, refuses writes, and resumes from where it stopped once it has
  the code again.
- A node whose step raises stops altogether; the others go on.
- A node that cannot start raises from its constructor.
- Errors raised in a transaction reach the caller as what they were.
"""

from __future__ import annotations

import socket
import sys
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes, eventually, free_ports

import clusterio
from clusterio import Cluster, store


def bump(name: str) -> int:
    counters = clusterio.dict("counters")
    counters[name] = counters.get(name, 0) + 1
    return counters[name]


def lacking_code_on(monkeypatch: pytest.MonkeyPatch, node: Cluster) -> None:
    """Make ``node``, and only it, unable to find any transaction's code."""
    find = store.transaction_function

    def without(name: str) -> Any:
        current = store.applying()
        if current is not None and current[0] is node.store.conn:
            raise store.Missing(name)
        return find(name)

    monkeypatch.setattr(store, "transaction_function", without)


def test_a_node_without_a_transactions_code_stops_applying_but_not_voting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        lacking = nodes.nodes[nodes.follower()]
        lacking_code_on(monkeypatch, lacking)
        assert leader.transaction(bump)("hits") == 1
        eventually(lambda: lacking.status()["halted"])
        stopped_at = lacking.status()["applied"]

        # It refuses writes, and says why.
        with pytest.raises(RuntimeError, match="stopped applying"):
            lacking.dict("d")["k"] = 1
        with pytest.raises(RuntimeError, match="stopped applying"):
            lacking.wait_for(lambda: False, timeout=1)

        # The others go on, and it still stores the log: with its vote, a majority can lose another node.
        assert leader.transaction(bump)("hits") == 2
        other = next(n for n in nodes.nodes.values() if n is not leader and n is not lacking)
        nodes.stop(other.node)
        leader.dict("d")["still"] = "committing"
        eventually(lambda: len(lacking.raft.log) == len(leader.raft.log))
        assert lacking.status()["applied"] == stopped_at
        assert lacking.status()["failed"] is False

        # With the code again, after a restart, it applies from where it stopped and catches up.
        monkeypatch.undo()
        nodes.stop(lacking.node)
        back = nodes.start(lacking.node)
        assert back.wait_for(lambda: back.dict("counters").get("hits") == 2, timeout=10)
        assert back.wait_for(lambda: back.dict("d").get("still") == "committing", timeout=10)
        assert back.status()["halted"] is False
    finally:
        nodes.close()


def test_a_node_whose_step_raises_stops_and_the_others_go_on(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        broken = nodes.nodes[nodes.follower()]

        def fail(message: Any) -> Any:
            raise ZeroDivisionError("a bug in the step")

        monkeypatch.setattr(broken.raft, "receive", fail)
        leader.dict("d")["k"] = 1
        eventually(lambda: broken.status()["failed"])
        assert broken.status()["halted"] is True
        for i in range(5):
            leader.dict("d")[f"after{i}"] = i  # two of three still commit
        with pytest.raises(RuntimeError, match="stopped applying"):
            broken.dict("d")["k"] = 2
    finally:
        nodes.close()


def test_a_node_whose_clock_tick_raises_stops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with Cluster(data=tmp_path) as c:
        c.dict("d")["k"] = 1

        def fail(now: float) -> Any:
            raise ZeroDivisionError("a bug in the tick")

        monkeypatch.setattr(c.raft, "tick", fail)
        eventually(lambda: c.status()["failed"])
        assert c.dict("d")["k"] == 1  # reads of what it applied still work


def test_a_node_that_cannot_listen_raises_from_its_constructor(tmp_path: Path) -> None:
    with socket.socket() as taken:
        taken.bind(("127.0.0.1", 0))
        taken.listen()
        port = taken.getsockname()[1]
        (other,) = free_ports(1)
        peers = {"a": f"127.0.0.1:{port}", "b": f"127.0.0.1:{other}"}
        before = threading.active_count()
        with pytest.raises(OSError):
            Cluster(node="a", peers=peers, data=tmp_path / "a")
        eventually(lambda: threading.active_count() <= before)


def outer(name: str) -> int:
    first = inner(name)
    return first + inner(name)


@clusterio.transaction
def inner(name: str) -> int:
    return bump(name)


def test_a_transaction_calling_a_transaction_is_one_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLUSTERIO_DATA", str(tmp_path))
    monkeypatch.setattr(clusterio.cluster, "_default", None)
    try:
        c = clusterio.cluster.default()
        before = len(c.raft.log)
        assert c.transaction(outer)("n") == 3
        assert len(c.raft.log) == before + 1
        assert c.dict("counters")["n"] == 2
    finally:
        clusterio.cluster.default().close()


class Refused(Exception):
    """An exception of the caller's own, raised from a transaction."""


def refuse(reason: str) -> None:
    clusterio.dict("d")["written"] = True
    raise Refused(reason, 42)


def raise_unjsonable() -> None:
    raise ValueError(object(), {1, 2})


def raise_local() -> None:
    class Local(Exception):
        pass

    raise Local("x")


class Picky(Exception):
    def __init__(self, code: int, *, detail: str):
        super().__init__(code)
        self.detail = detail


def raise_picky() -> None:
    raise Picky(3, detail="x")


def raise_from_a_module_the_caller_lacks() -> None:
    raise type("Gone", (Exception,), {"__module__": "no_such_module_here"})("why")


def test_errors_reach_the_caller_as_what_they_were(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c:
        with pytest.raises(Refused) as e:
            c.transaction(refuse)("no")
        assert e.value.args == ("no", 42)
        assert "written" not in c.dict("d")
        with pytest.raises(ValueError) as v:
            c.transaction(raise_unjsonable)()
        assert all(isinstance(a, str) for a in v.value.args)  # the arguments, as text
        with pytest.raises(RuntimeError, match="Local"):
            c.transaction(raise_local)()  # its class cannot be found by name
        with pytest.raises(RuntimeError, match=r"Picky\(3,\)"):
            c.transaction(raise_picky)()  # its class cannot be made again from its args
        with pytest.raises(RuntimeError, match="no_such_module_here.Gone"):
            c.transaction(raise_from_a_module_the_caller_lacks)()
        c.dict("d")["after"] = 1


def test_comparisons_with_other_types(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c:
        d, lst = c.dict("d"), c.list("l")
        assert d != 5 and lst != "x" and d != lst
        assert d == {} and lst == []
        assert repr(d) == "clusterio.dict('d')" and repr(lst) == "clusterio.list('l')"


def test_the_nodes_own_thread_cannot_wait_on_the_node(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c:
        raised: list[BaseException] = []
        done = threading.Event()

        def on_the_loop() -> None:
            for call in (lambda: c.dict("d").__setitem__("k", 1), lambda: c.wait_for(lambda: True), c.sync):
                try:
                    call()
                except RuntimeError as e:
                    raised.append(e)
            raised.append(c.status())  # type: ignore[arg-type]  # a snapshot, not a wait
            done.set()

        c._loop.call_soon_threadsafe(on_the_loop)
        assert done.wait(5)
        assert len(raised) == 4 and all("own thread" in str(e) for e in raised[:3])
        c.dict("d")["k"] = 2
        assert c.dict("d")["k"] == 2


def stack_depth(key: str) -> None:
    """Record how deep the stack is where this transaction runs: a node-dependent value, on purpose."""
    frame, depth = sys._getframe(), 0
    while frame is not None:
        frame, depth = frame.f_back, depth + 1
    clusterio.dict("depths")[key] = depth


def test_every_node_runs_a_transaction_as_deep_in_its_stack(tmp_path: Path) -> None:
    """Else one recursing near the limit raises RecursionError on one node and not another, and they diverge."""
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        lagging = nodes.follower()
        nodes.stop(lagging)
        leader.transaction(stack_depth)("while one was down")
        leader.transaction(stack_depth)("again")
        back = nodes.start(lagging)  # catches up on what it missed
        leader.transaction(stack_depth)("with all")
        for c in nodes.nodes.values():
            c.sync()
            assert c.wait_for(lambda c=c: len(c.dict("depths")) == 3, timeout=10)
        seen = {name: dict(c.dict("depths")) for name, c in nodes.nodes.items()}
        assert len({str(sorted(d.items())) for d in seen.values()}) == 1, seen
        assert back.dict("depths") == leader.dict("depths")
    finally:
        nodes.close()


def test_a_nodes_data_serves_only_that_node_of_that_cluster(tmp_path: Path) -> None:
    """Run as another node or with other members, its term, vote and log could break Raft's safety."""
    pa, pb, pc = free_ports(3)
    peers = {"a": f"127.0.0.1:{pa}", "b": f"127.0.0.1:{pb}", "c": f"127.0.0.1:{pc}"}
    Cluster(node="a", peers=peers, data=tmp_path / "a").close()
    with Cluster(data=tmp_path / "alone") as c:
        c.dict("d")["k"] = 1
    for node, members, data in [
        ("b", peers, "a"),  # another node of the same cluster
        ("a", {**peers, "d": "127.0.0.1:1"}, "a"),  # other members: another majority
        ("a", {"a": peers["a"], "b": peers["b"]}, "a"),
        ("local", None, "a"),  # alone
        ("a", peers, "alone"),  # a lone node's data, which committed alone, joining a cluster
    ]:
        before = threading.active_count()
        with pytest.raises(ValueError, match="serves only that node of that cluster"):
            Cluster(node=node, peers=members, data=tmp_path / data)
        eventually(lambda before=before: threading.active_count() <= before)
    moved = {**peers, "a": f"127.0.0.1:{free_ports(1)[0]}"}  # the same members at another address: fine
    Cluster(node="a", peers=moved, data=tmp_path / "a").close()
    with Cluster(data=tmp_path / "alone") as c:
        assert c.dict("d")["k"] == 1


def test_a_node_that_cannot_open_its_data_raises_and_leaves_nothing_behind(tmp_path: Path) -> None:
    """Run alone, in a process of its own, so what other tests left to the collector is not counted."""
    import os
    import subprocess

    (tmp_path / "a file").write_text("x")
    (tmp_path / "garbage").mkdir()
    (tmp_path / "garbage" / "clusterio.db").write_bytes(b"not a database" * 100)
    (tmp_path / "read-only").mkdir()
    os.chmod(tmp_path / "read-only", 0o500)
    script = (
        "import gc, sys, threading\n"
        "from clusterio import Cluster\n"
        "for data in sys.argv[1:]:\n"
        "    try:\n"
        "        Cluster(data=data)\n"
        "    except Exception as e:\n"
        "        print(type(e).__name__)\n"
        "    else:\n"
        "        raise SystemExit('started on ' + data)\n"
        "gc.collect()\n"
        "assert threading.active_count() == 1, threading.enumerate()\n"
    )
    try:
        done = subprocess.run(
            [
                sys.executable,
                "-X",
                "dev",
                "-W",
                "always::ResourceWarning",
                "-c",
                script,
                *(str(tmp_path / d) for d in ("a file", "garbage", "read-only")),
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
    finally:
        os.chmod(tmp_path / "read-only", 0o700)
    assert done.returncode == 0, done.stderr
    assert len(done.stdout.split()) == 3
    assert "ResourceWarning" not in done.stderr and "unclosed" not in done.stderr, done.stderr


@pytest.mark.parametrize("size", [1, 3])
def test_closing_a_node_under_load_ends_every_call_at_once(tmp_path: Path, size: int) -> None:
    import collections

    from clusterio import Unavailable

    if size == 1:
        target, closing = Cluster(data=tmp_path), None
    else:
        closing = Nodes(tmp_path)
        target = closing.nodes[closing.follower()]
    outcomes: collections.Counter[str] = collections.Counter()
    guard = threading.Lock()

    def worker(k: int) -> None:
        for i in range(100_000):
            try:
                if i % 4 == 0:
                    target.dict("d")[str(k)] = i
                elif i % 4 == 1:
                    target.list("l").append(i)
                elif i % 4 == 2:
                    target.queue("q").put(i)
                else:
                    target.event(f"e{k}").wait(0.01)
                outcome = "ok"
            except (RuntimeError, Unavailable) as e:
                outcome = type(e).__name__
            except Exception as e:  # noqa: BLE001  # anything else is a failure, reported below
                outcome = f"unexpected {e!r}"
            with guard:
                outcomes[outcome] += 1
            if outcome != "ok":
                return

    threads = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(20)]
    for t in threads:
        t.start()
    time.sleep(0.3)
    started = time.monotonic()
    if closing is None:
        target.close()
    else:
        closing.close()
    for t in threads:
        t.join(10)
    assert not any(t.is_alive() for t in threads)
    assert time.monotonic() - started < 5
    assert outcomes["ok"] > 0 and set(outcomes) <= {"ok", "RuntimeError", "Unavailable"}, outcomes


def test_a_nodes_data_serves_one_running_node_at_a_time(tmp_path: Path) -> None:
    import subprocess

    first = Cluster(data=tmp_path)
    with pytest.raises(RuntimeError, match="in use by a running node"):
        Cluster(data=tmp_path)
    other = subprocess.run(
        [sys.executable, "-c", f"from clusterio import Cluster; Cluster(data={str(tmp_path)!r})"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert other.returncode != 0 and "in use by a running node" in other.stderr
    first.dict("d")["k"] = 1
    first.close()
    with Cluster(data=tmp_path) as again:  # free once the first has closed
        assert again.dict("d")["k"] == 1


def test_a_closed_node_leaves_no_connection_open(tmp_path: Path) -> None:
    """Reads from many threads take connections; closing the node closes every one, in use or not."""
    import subprocess

    script = (
        "import gc, sys, threading\n"
        "from clusterio import Cluster\n"
        "c = Cluster(data=sys.argv[1])\n"
        "c.dict('d')['k'] = 1\n"
        "def reads():\n"
        "    for _ in range(200):\n"
        "        try:\n"
        "            c.dict('d').get('k')\n"
        "        except RuntimeError:\n"
        "            return\n"
        "threads = [threading.Thread(target=reads) for _ in range(8)]\n"
        "for t in threads:\n"
        "    t.start()\n"
        "c.close()\n"
        "for t in threads:\n"
        "    t.join()\n"
        "del c, threads\n"
        "gc.collect()\n"
    )
    done = subprocess.run(
        [sys.executable, "-X", "dev", "-W", "always::ResourceWarning", "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert "unclosed" not in done.stderr and "ResourceWarning" not in done.stderr, done.stderr


def test_a_read_in_flight_when_its_node_closes_returns_and_closes_its_connection(tmp_path: Path) -> None:
    c = Cluster(data=tmp_path)
    c.dict("d")["k"] = 1
    reading, closed = threading.Event(), threading.Event()
    got: list[Any] = []

    def slow_query(conn: Any, name: str) -> Any:
        reading.set()
        assert closed.wait(5)
        return store.dict_get(conn, name, "k")

    reader = threading.Thread(target=lambda: got.append(c.read(slow_query, "d")), daemon=True)
    reader.start()
    assert reading.wait(5)
    c.close()
    closed.set()
    reader.join(5)
    assert got == [1]  # it finished with the data it had
    assert c._readers == []  # and its connection was closed, not given back
    with pytest.raises(RuntimeError, match="closed"):
        c.dict("d")["k"]


def test_a_node_on_data_that_is_not_a_database_raises_and_leaves_nothing_open(tmp_path: Path) -> None:
    import subprocess

    (tmp_path / "clusterio.db").write_bytes(b"not a database, but a file someone left here" * 100)
    script = (
        "import gc, os, sqlite3, sys\n"
        "from clusterio import Cluster\n"
        "try:\n"
        "    Cluster(data=sys.argv[1])\n"
        "except sqlite3.DatabaseError as e:\n"
        "    print('raised', e)\n"
        "gc.collect()\n"
        "os.remove(os.path.join(sys.argv[1], 'clusterio.db'))\n"
        "with Cluster(data=sys.argv[1]) as c:  # the data is free again: no lock left held\n"
        "    c.dict('d')['k'] = 1\n"
        "    print('started', c.dict('d')['k'])\n"
    )
    done = subprocess.run(
        [sys.executable, "-X", "dev", "-W", "always::ResourceWarning", "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.splitlines() == ["raised file is not a database", "started 1"], done.stdout
    assert "unclosed" not in done.stderr and "ResourceWarning" not in done.stderr, done.stderr
