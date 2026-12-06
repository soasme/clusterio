"""Real clusters under faults, checked as Jepsen checks databases.

Three nodes over TCP. Client threads run operations on every node while a
nemesis partitions the network, crashes and restarts nodes, and delays,
drops and repeats messages. Each operation's invocation, completion and
result go into a history, which is checked afterwards:

- register: reads, writes and compare-and-sets through the log, and local
  reads after ``sync()``, are linearizable, per key;
- set: every acknowledged append is in the final list, and no append is in
  it twice, whether acknowledged, timed out or retried;
- SQL: transfers between accounts keep the total, and every node ends with
  the same database, rowids, random blobs and timestamps included.

Then the network heals, and every node must converge to the same state.
"""

from __future__ import annotations

import asyncio
import itertools
import queue as queue_module
import random
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from linearizable import UNKNOWN, Op, linearizable
from test_cluster import free_ports

import clusterio
from clusterio import Cluster, Unavailable, replica, sqlite3

NAMES = ["a", "b", "c"]
KEYS = ["k0", "k1", "k2"]


# The register's operations, as transactions: each runs through the log.


def reg_read(key: str) -> Any:
    return clusterio.dict("register").get(key)


def reg_write(key: str, value: int) -> None:
    clusterio.dict("register")[key] = value


def reg_cas(key: str, expected: Any, new: int) -> bool:
    register = clusterio.dict("register")
    if register.get(key) != expected:
        return False
    register[key] = new
    return True


class Network:
    """Which messages get through, decided per message: partitions, loss, delay and repetition."""

    def __init__(self, rng: random.Random, names: list[str]):
        self.rng = rng
        self.names = names
        self.lock = threading.Lock()
        self.cut: set[tuple[str, str]] = set()
        self.loss = 0.0
        self.delay = 0.0
        self.repeat = 0.0

    def wrap(self, node: Cluster) -> None:
        transport = node.transport
        assert transport is not None
        send = transport.send

        def faulty(message: dict[str, Any]) -> None:
            with self.lock:
                if (node.node, message["dest"]) in self.cut or self.rng.random() < self.loss:
                    return
                delay = self.rng.uniform(0, self.delay) if self.delay else 0.0
                copies = 2 if self.rng.random() < self.repeat else 1
            for _ in range(copies):
                if delay:
                    asyncio.get_running_loop().call_later(delay, send, message)
                else:
                    send(message)

        transport.send = faulty  # type: ignore[method-assign]

    def partition(self, side: set[str]) -> None:
        with self.lock:
            self.cut = {(a, b) for a in self.names for b in self.names if (a in side) != (b in side)}

    def isolate(self, name: str) -> None:
        with self.lock:
            self.cut |= {(name, b) for b in self.names} | {(b, name) for b in self.names}

    def heal(self) -> None:
        with self.lock:
            self.cut = set()
            self.loss = self.delay = self.repeat = 0.0


class Harness:
    def __init__(self, tmp: Path, seed: int, joining: tuple[str, ...] = ()):
        """Nodes a, b and c, and ``joining`` nodes started to join, which a test may add."""
        self.tmp = tmp
        self.rng = random.Random(seed)
        self.names = [*NAMES, *joining]
        self.joining = joining
        self.peers = {n: f"127.0.0.1:{p}" for n, p in zip(self.names, free_ports(len(self.names)), strict=True)}
        self.net = Network(random.Random(seed + 1), self.names)
        self.nodes: dict[str, Cluster | None] = dict.fromkeys(self.names)
        self.guard = threading.Lock()
        for name in self.names:
            self.start(name)
        self.stop = threading.Event()

    def start(self, name: str) -> None:
        if name in self.joining:  # it knows every node; the first members know only each other
            node = Cluster(node=name, peers=self.peers, data=self.tmp / name, timeout=1.0, join=True)
        else:
            first = {n: self.peers[n] for n in NAMES}
            node = Cluster(node=name, peers=first, data=self.tmp / name, timeout=1.0)
        self.net.wrap(node)
        with self.guard:
            self.nodes[name] = node

    def crash(self, name: str) -> None:
        """Cut the node off, so even its farewell is lost, then stop it: what it stored is all that survives."""
        with self.guard:
            node, self.nodes[name] = self.nodes[name], None
        if node is not None:
            self.net.isolate(name)
            node.close()
            with self.net.lock:
                self.net.cut = {c for c in self.net.cut if name not in c}

    def node(self, name: str) -> Cluster | None:
        with self.guard:
            return self.nodes[name]

    def nemesis(self) -> None:
        while not self.stop.wait(self.rng.uniform(0.2, 0.6)):
            fault = self.rng.choice(["partition", "isolate", "crash", "flaky", "heal", "heal"])
            if fault == "partition":
                self.net.partition({self.rng.choice(self.names)})
            elif fault == "isolate":
                self.net.isolate(self.rng.choice(self.names))
            elif fault == "crash":
                down = [n for n in self.names if self.node(n) is None]
                if down:
                    self.start(down[0])
                else:
                    self.crash(self.rng.choice(self.names))
            elif fault == "flaky":
                with self.net.lock:
                    self.net.loss, self.net.delay, self.net.repeat = 0.2, 0.03, 0.2
            else:
                self.net.heal()

    def heal(self) -> None:
        self.stop.set()
        self.net.heal()
        for name in self.names:
            if self.node(name) is None:
                self.start(name)

    def close(self) -> None:
        for name in self.names:
            node = self.node(name)
            if node is not None:
                node.close()


def compacting(monkeypatch: pytest.MonkeyPatch, on: bool) -> None:
    """Compact every few entries and send snapshots in small chunks, so faults meet both often."""
    if on:
        monkeypatch.setattr(replica, "COMPACT_AFTER", 20)
        monkeypatch.setattr(replica, "COMPACT_KEEP", 2)
        monkeypatch.setattr(replica, "CHUNK", 4096)


def run_clients(h: Harness, seconds: float, op: Any, enough: Any, clients: int = 6) -> None:
    """Run ``op`` from every client for ``seconds`` under the nemesis, and on, for a minute at most, until ``enough()``.

    A slow machine completes fewer operations in a given time; it runs longer rather than checks less.
    """
    start = time.monotonic()

    def running() -> bool:
        elapsed = time.monotonic() - start
        return elapsed < seconds or (elapsed < 60 and not enough())

    def client(i: int) -> None:
        rng = random.Random(i)
        name = NAMES[i % len(NAMES)]
        while running():
            node = h.node(name)
            if node is None:
                time.sleep(0.05)
                continue
            op(node, rng, i)
            time.sleep(rng.uniform(0, 0.01))

    threads = [threading.Thread(target=client, args=(i,)) for i in range(clients)]
    nemesis = threading.Thread(target=h.nemesis)
    nemesis.start()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Stop the nemesis before healing: one caught mid-crash has marked its node down but not yet closed it, and
    # restarting the node then would find its data still held.
    h.stop.set()
    nemesis.join()
    h.heal()


def describe(nodes: list[Cluster]) -> str:
    return "; ".join(
        f"{n.node}: {n.raft.role} term {n.raft.term} log {len(n.raft.log)} commit {n.raft.commit_index} "
        f"applied {n.raft.applied} halted {n._halted} failed {n._failed} leader {n.raft.leader}"
        + (
            f" next {n.raft.node.next_index} match {n.raft.node.match_index} waiting {sorted(n.raft.node.waiting)}"
            if n.raft.role == "leader"
            else ""
        )
        for n in nodes
    )


def converge(h: Harness) -> None:
    """After healing, every node has the same state."""
    nodes = [n for n in (h.node(x) for x in h.names) if n is not None]
    marker = f"done-{time.monotonic()}"
    deadline = time.monotonic() + 30
    while True:
        try:
            nodes[0].dict("markers")[marker] = True
            break
        except Unavailable:
            assert time.monotonic() < deadline, (
                f"the healed cluster does not commit: {describe(nodes)}; cut {h.net.cut}"
            )
    for n in nodes:
        assert n.wait_for(lambda n=n: marker in n.dict("markers"), timeout=30), (
            f"{n.node} does not catch up: {describe(nodes)}"
        )
        assert not n._failed
    states = [(dict(n.dict("register")), list(n.list("set"))) for n in nodes]
    assert all(s == states[0] for s in states), states


@pytest.mark.parametrize("compact", [False, True], ids=["log", "compacting"])
@pytest.mark.parametrize("seed", range(3))
def test_register_is_linearizable_under_faults(
    tmp_path: Path, seed: int, compact: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    compacting(monkeypatch, compact)
    h = Harness(tmp_path, seed)
    history: dict[str, list[Op]] = {k: [] for k in KEYS}
    lock = threading.Lock()
    values = itertools.count(1)

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        key = rng.choice(KEYS)
        kind = rng.choice(["read", "write", "cas", "local read"])
        arg: Any = None
        start = time.monotonic()
        try:
            if kind == "read":
                result = node.transaction(reg_read)(key)
            elif kind == "local read":
                node.sync()
                result = node.dict("register").get(key)
            elif kind == "write":
                with lock:
                    arg = next(values)
                result = node.transaction(reg_write)(key, arg)
            else:
                with lock:
                    arg = (rng.choice([None, *range(max(1, next(values) - 5), next(values))]), next(values))
                result = node.transaction(reg_cas)(key, *arg)
            end = time.monotonic()
        except (Unavailable, RuntimeError):
            result, end = UNKNOWN, float("inf")
        with lock:
            history[key].append(Op("read" if kind == "local read" else kind, arg, result, start, end))

    def completed() -> int:
        return sum(o.complete != float("inf") for ops in list(history.values()) for o in list(ops))

    try:
        run_clients(h, 6.0, op, lambda: completed() > 50)
        converge(h)
    finally:
        h.close()
    total = sum(len(ops) for ops in history.values())
    assert completed() > 50, f"only {completed()} of {total} operations completed"
    for key, ops in history.items():
        assert linearizable(ops), f"{key}: not linearizable"


@pytest.mark.parametrize("compact", [False, True], ids=["log", "compacting"])
@pytest.mark.parametrize("seed", range(2))
def test_members_added_under_faults_keep_every_acknowledged_append(
    tmp_path: Path, seed: int, compact: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """d and e are added, one after the other, while clients append and the nemesis partitions and crashes."""
    compacting(monkeypatch, compact)
    h = Harness(tmp_path, 300 + seed, joining=("d", "e"))
    acknowledged: set[int] = set()
    lock = threading.Lock()
    values = itertools.count()
    added: list[str] = []

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        with lock:
            v = next(values)
        try:
            node.list("set").append(v)
        except (Unavailable, RuntimeError):
            return
        with lock:
            acknowledged.add(v)

    def add() -> None:
        """From whichever first member is up, as an operator would, until each change is applied there."""
        rng = random.Random(seed)
        deadline = time.monotonic() + 60
        for name in h.joining:
            while time.monotonic() < deadline:
                node = h.node(rng.choice(NAMES))
                try:
                    if node is not None:
                        node.add_member(name, h.peers[name])
                        break
                except (Unavailable, RuntimeError):
                    pass
                time.sleep(0.05)
            else:
                return
            added.append(name)

    adder = threading.Thread(target=add)
    adder.start()
    try:
        run_clients(h, 6.0, op, lambda: len(acknowledged) > 50)
        adder.join(60)
        assert added == ["d", "e"]
        converge(h)
        nodes = [n for n in (h.node(x) for x in h.names) if n is not None]
        assert all(n.status()["members"] == h.names for n in nodes)
        final = list(nodes[0].list("set"))
    finally:
        h.stop.set()
        adder.join(60)
        h.close()
    assert len(acknowledged) > 50
    assert len(final) == len(set(final)), "an append was applied twice"
    assert acknowledged <= set(final), f"lost acknowledged appends: {sorted(acknowledged - set(final))[:10]}"


@pytest.mark.parametrize("seed", range(3))
@pytest.mark.parametrize("compact", [False, True], ids=["log", "compacting"])
def test_no_acknowledged_append_is_lost_or_doubled_under_faults(
    tmp_path: Path, seed: int, compact: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    compacting(monkeypatch, compact)
    h = Harness(tmp_path, 100 + seed)
    acknowledged: set[int] = set()
    attempted: set[int] = set()
    lock = threading.Lock()
    values = itertools.count()

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        with lock:
            v = next(values)
            attempted.add(v)
        try:
            node.list("set").append(v)
        except (Unavailable, RuntimeError):
            return
        with lock:
            acknowledged.add(v)

    try:
        run_clients(h, 6.0, op, lambda: len(acknowledged) > 50)
        converge(h)
        final = list(next(n for n in (h.node(x) for x in NAMES) if n is not None).list("set"))
    finally:
        h.close()
    assert len(acknowledged) > 50
    assert len(final) == len(set(final)), "an append was applied twice"
    assert acknowledged <= set(final), f"lost acknowledged appends: {sorted(acknowledged - set(final))[:10]}"
    assert set(final) <= attempted


@pytest.mark.parametrize("seed", range(2))
def test_a_queue_hands_no_item_out_twice_under_faults(tmp_path: Path, seed: int) -> None:
    h = Harness(tmp_path, 200 + seed)
    put: set[int] = set()
    got: list[int] = []
    failed_gets = 0
    lock = threading.Lock()
    values = itertools.count()

    def op(node: Cluster, rng: random.Random, i: int) -> None:
        nonlocal failed_gets
        q = node.queue("jobs")
        if i % 2:
            with lock:
                v = next(values)
            try:
                q.put(v)
            except (Unavailable, RuntimeError):
                return
            with lock:
                put.add(v)
        else:
            try:
                item = q.get(timeout=0.2)
            except queue_module.Empty:
                return
            except (Unavailable, RuntimeError):
                with lock:
                    failed_gets += 1
                return
            with lock:
                got.append(item)

    try:
        run_clients(h, 6.0, op, lambda: len(put) > 50 and len(got) > 20)
        converge(h)
        q = next(n for n in (h.node(x) for x in NAMES) if n is not None).queue("jobs")
        while True:
            try:
                got.append(q.get_nowait())
            except queue_module.Empty:
                break
    finally:
        h.close()
    assert len(put) > 50 and len(got) > 20
    assert len(got) == len(set(got)), "an item was got twice"
    missing = put - set(got)
    assert len(missing) <= failed_gets, f"{len(missing)} items lost, but only {failed_gets} gets failed"


@pytest.mark.parametrize("seed", range(2))
def test_every_lock_grant_has_its_own_token_under_faults(tmp_path: Path, seed: int) -> None:
    """Leases may lapse and pass on under faults; fencing still holds, as no two grants share a token."""
    h = Harness(tmp_path, 300 + seed)
    tokens: list[int] = []
    lock = threading.Lock()

    def op(node: Cluster, rng: random.Random, i: int) -> None:
        held = node.lock("resource", ttl=0.5)
        try:
            if not held.acquire(timeout=1):
                return
        except (Unavailable, RuntimeError):
            return
        token = held.token
        assert token is not None
        with lock:
            tokens.append(token)
        time.sleep(rng.uniform(0, 0.05))  # work, during which the lease may lapse
        try:
            held.release()
        except (Unavailable, RuntimeError):
            pass

    try:
        run_clients(h, 6.0, op, lambda: len(tokens) > 20)
        converge(h)
    finally:
        h.close()
    assert len(tokens) > 20
    assert len(tokens) == len(set(tokens)), "two grants had one token"


def count(key: str, by: int) -> int:
    """A transaction: read, compute, write; applied twice it would count twice."""
    counters = clusterio.dict("counters")
    counters[key] = counters.get(key, 0) + by
    clusterio.list("increments").append(by)
    return counters[key]


@pytest.mark.parametrize("seed", range(2))
@pytest.mark.parametrize("compact", [False, True], ids=["log", "compacting"])
def test_a_transaction_counts_once_under_faults(
    tmp_path: Path, seed: int, compact: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    compacting(monkeypatch, compact)
    h = Harness(tmp_path, 300 + seed)
    acknowledged, attempted = [], []
    lock = threading.Lock()
    values = itertools.count(1)

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        with lock:
            by = next(values)  # each increment its own amount, so a doubled one shows
            attempted.append(by)
        try:
            node.transaction(count)("n", by)
        except (Unavailable, RuntimeError):
            return
        with lock:
            acknowledged.append(by)

    try:
        run_clients(h, 6.0, op, lambda: len(acknowledged) > 30)
        converge(h)
        nodes = [n for n in (h.node(x) for x in NAMES) if n is not None]
        states = [(dict(n.dict("counters")), list(n.list("increments"))) for n in nodes]
    finally:
        h.close()
    assert len(acknowledged) > 30
    assert all(s == states[0] for s in states), "the nodes computed different states"
    counters, increments = states[0]
    assert len(increments) == len(set(increments)), "a transaction was applied twice"
    assert set(acknowledged) <= set(increments) <= set(attempted)
    assert counters.get("n", 0) == sum(increments)


@pytest.mark.parametrize("seed", range(2))
def test_a_set_pops_no_element_twice_under_faults(tmp_path: Path, seed: int) -> None:
    h = Harness(tmp_path, 400 + seed)
    added: set[int] = set()
    popped: list[int] = []
    failed_pops = 0
    lock = threading.Lock()
    values = itertools.count()

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        nonlocal failed_pops
        s = node.set("pool")
        if rng.random() < 0.6:
            with lock:
                v = next(values)
            try:
                s.add(v)
            except (Unavailable, RuntimeError):
                return
            with lock:
                added.add(v)
        else:
            try:
                v = s.pop()
            except KeyError:
                return
            except (Unavailable, RuntimeError):  # it may have been applied all the same, for no one
                with lock:
                    failed_pops += 1
                return
            with lock:
                popped.append(v)

    try:
        run_clients(h, 6.0, op, lambda: len(added) > 30 and bool(popped))
        converge(h)
        nodes = [n for n in (h.node(x) for x in NAMES) if n is not None]
        left = [set(n.set("pool")) for n in nodes]
    finally:
        h.close()
    assert len(added) > 30 and popped
    assert all(s == left[0] for s in left), "the nodes hold different sets"
    assert len(popped) == len(set(popped)), "an element was popped twice"
    assert not set(popped) & left[0], "a popped element is still there"
    lost = added - set(popped) - left[0]
    assert len(lost) <= failed_pops, f"lost {sorted(lost)[:10]}, with only {failed_pops} pops that raised"


def sql_database(node: Cluster) -> list[Any]:
    from test_sqlite3 import database

    return database(node)


@pytest.mark.parametrize("seed", range(2))
@pytest.mark.parametrize("compact", [False, True], ids=["log", "compacting"])
def test_sql_transfers_keep_the_total_and_every_node_the_same_database_under_faults(
    tmp_path: Path, seed: int, compact: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    compacting(monkeypatch, compact)
    h = Harness(tmp_path, 500 + seed)
    accounts = 5
    schema = (
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INT NOT NULL CHECK (balance >= 0));"
        "CREATE TABLE transfers (id INTEGER PRIMARY KEY, src INT, dst INT, amount INT,"
        " token BLOB DEFAULT (randomblob(8)), at TEXT DEFAULT CURRENT_TIMESTAMP, n INT DEFAULT (random()));"
        "CREATE TABLE seen (x);"  # rowids of its own, which a snapshot must keep
        + "".join(f"INSERT INTO accounts VALUES ({k}, 100);" for k in range(accounts))
    )
    deadline = time.monotonic() + 30
    while True:
        node = h.node("a")
        assert node is not None
        try:
            sqlite3.connect(cluster=node).executescript(schema)
            break
        except Unavailable:
            assert time.monotonic() < deadline
    acknowledged: set[int] = set()
    lock = threading.Lock()
    values = itertools.count()

    def op(node: Cluster, rng: random.Random, _: int) -> None:
        with lock:
            v = next(values)
        src, dst = rng.sample(range(accounts), 2)
        amount = rng.randint(1, 60)
        db = sqlite3.connect(cluster=node)
        try:
            if rng.random() < 0.2:
                db.execute("INSERT INTO seen VALUES (?)", (v,))
                db.execute("DELETE FROM seen WHERE x % 3 = 0")
                return
            db.executescript(
                f"UPDATE accounts SET balance = balance - {amount} WHERE id = {src};"
                f"UPDATE accounts SET balance = balance + {amount} WHERE id = {dst};"
                f"INSERT INTO transfers (id, src, dst, amount) VALUES ({v}, {src}, {dst}, {amount});"
            )
        except (Unavailable, RuntimeError, sqlite3.IntegrityError):  # an overdraft is refused, on every node
            return
        with lock:
            acknowledged.add(v)

    try:
        run_clients(h, 6.0, op, lambda: len(acknowledged) > 30)
        converge(h)
        nodes = [n for n in (h.node(x) for x in NAMES) if n is not None]
        databases = [sql_database(n) for n in nodes]
        db = sqlite3.connect(cluster=nodes[0])
        balances = dict(db.execute("SELECT id, balance FROM accounts").fetchall())
        transfers = db.execute("SELECT id, src, dst, amount FROM transfers").fetchall()
    finally:
        h.close()
    assert len(acknowledged) > 30
    assert all(d == databases[0] for d in databases), "the nodes hold different databases"
    assert sum(balances.values()) == 100 * accounts
    assert acknowledged <= {t[0] for t in transfers}
    for k in range(accounts):
        moved = sum(a for _, s, _, a in transfers if s == k) - sum(a for _, _, d, a in transfers if d == k)
        assert balances[k] == 100 - moved
