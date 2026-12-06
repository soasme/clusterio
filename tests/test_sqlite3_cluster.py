"""clusterio.sqlite3 on clusters of real nodes, as dqlite's cluster tests check its SQL.

canonical/dqlite tests its replicated SQLite on real clusters: restarts, a new node that gets the data, writes
whose leader goes away, concurrent writers, readers during writes, snapshots taken while writes go on, a node
closed with writes in flight (test/integration/test_cluster.c, test_node.c, test_membership.c, test_fsm.c,
test_stress.c, test/unit/test_replication.c and test_concurrency.c). These are those checks, on clusterio: each
ends with every node holding the same database, rowids and all.
"""

from __future__ import annotations

import itertools
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes, eventually, free_ports
from test_compaction import compacting  # noqa: F401  # a fixture
from test_members import join
from test_sqlite3 import database

from clusterio import Cluster, Unavailable, sqlite3


@pytest.fixture
def nodes(tmp_path: Path) -> Iterator[Nodes]:
    n = Nodes(tmp_path)
    yield n
    n.close()


def same_everywhere(nodes: Nodes) -> None:
    """Every node applies what was written, and holds the same database."""
    for node in nodes.nodes.values():
        node.sync()
    first, *rest = nodes.nodes.values()
    expected = database(first)
    for node in rest:
        assert database(node) == expected, f"{node.node} holds another database than {first.node}"


def retried(node: Cluster, sql: str, parameters: object = ()) -> None:
    """Write until the cluster answers: as a client does while a leader is elected."""
    deadline = time.monotonic() + 30
    while True:
        try:
            sqlite3.connect(cluster=node).execute(sql, parameters)
            return
        except Unavailable:
            assert time.monotonic() < deadline, "the cluster does not take writes"


def test_a_restarted_cluster_keeps_its_database(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        db = sqlite3.connect(cluster=nodes.nodes[nodes.leader()])
        db.execute("CREATE TABLE test (n INT, token BLOB DEFAULT (randomblob(8)))")
        db.executemany("INSERT INTO test (n) VALUES (?)", [(k,) for k in range(500)])
        same_everywhere(nodes)
        before = database(nodes.nodes["a"])
    finally:
        nodes.close()
    nodes = Nodes(tmp_path)
    try:
        assert all(database(n) == before for n in nodes.nodes.values())
        retried(nodes.nodes["b"], "INSERT INTO test (n) VALUES (500)")
        same_everywhere(nodes)
    finally:
        nodes.close()


@pytest.mark.parametrize("records", [100, 2500])
def test_a_node_added_gets_the_database_and_takes_over(tmp_path: Path, records: int) -> None:
    """A new member gets every row written through each node; with the first members gone, it writes on."""
    nodes = Nodes(tmp_path)
    try:
        sqlite3.connect(cluster=nodes.nodes["a"]).execute("CREATE TABLE test (n INT)")
        for k in range(records):
            sqlite3.connect(cluster=nodes.nodes["abc"[k % 3]]).execute("INSERT INTO test (n) VALUES (?)", (k,))
        [port] = free_ports(1)
        d = join(nodes, "d", f"127.0.0.1:{port}")
        nodes.nodes["a"].add_member("d", f"127.0.0.1:{port}")
        eventually(lambda: d.status()["applied"] >= nodes.nodes["a"].status()["commit_index"], timeout=30)
        assert sqlite3.connect(cluster=d).execute("SELECT count(*), sum(n) FROM test").fetchone() == (
            records,
            records * (records - 1) // 2,
        )
        deadline = time.monotonic() + 30
        while "a" in nodes.nodes["b"].status()["members"]:  # through a member that stays, while a leader is elected
            try:
                nodes.nodes["b"].remove_member("a")
            except Unavailable:
                assert time.monotonic() < deadline, "a is not removed"
        nodes.stop("a")
        retried(d, "INSERT INTO test (n) VALUES (?)", (5000,))
        same_everywhere(nodes)
    finally:
        nodes.close()


def test_a_node_added_after_compaction_gets_the_database_by_snapshot(
    tmp_path: Path,
    compacting: None,  # noqa: F811
) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        db = sqlite3.connect(cluster=leader)
        db.executescript("CREATE TABLE test (n INT); CREATE VIRTUAL TABLE docs USING fts5(body);")
        for k in range(200):
            db.execute("INSERT INTO test (n) VALUES (?)", (k,))
            db.execute("INSERT INTO docs VALUES (?)", (f"row {k}",))
        eventually(lambda: leader.status()["snapshot_index"] > 50)
        [port] = free_ports(1)
        d = join(nodes, "d", f"127.0.0.1:{port}")
        leader.add_member("d", f"127.0.0.1:{port}")
        eventually(lambda: d.status()["applied"] >= leader.status()["commit_index"], timeout=30)
        assert d.status()["snapshot_index"] > 0
        same_everywhere(nodes)
    finally:
        nodes.close()


def test_a_write_whose_leader_goes_away_is_applied_once(nodes: Nodes) -> None:
    """Through a follower, while the leader stops: a write retried after ``Unavailable`` is applied at most once,
    and a write that returned is there."""
    sqlite3.connect(cluster=nodes.nodes["a"]).execute("CREATE TABLE test (id INTEGER PRIMARY KEY)")
    done: list[int] = []
    for k in range(3):
        leader = nodes.leader()
        follower = next(n for n in nodes.nodes if n != leader)
        db = sqlite3.connect(cluster=nodes.nodes[follower])
        writer = threading.Thread(target=lambda db=db, k=k: done.extend(write_until_there(db, k * 100, 20)))
        writer.start()
        time.sleep(0.05)
        nodes.stop(leader)
        writer.join()
        nodes.start(leader)
    same_everywhere(nodes)
    ids = [i for (i,) in sqlite3.connect(cluster=nodes.nodes["a"]).execute("SELECT id FROM test")]
    assert sorted(ids) == sorted(set(ids)) and set(done) <= set(ids)


def write_until_there(db: sqlite3.Connection, start: int, count: int) -> list[int]:
    written = []
    for i in range(start, start + count):
        deadline = time.monotonic() + 30
        while True:
            try:
                db.execute("INSERT INTO test (id) VALUES (?)", (i,))
            except sqlite3.IntegrityError:  # a try that timed out was applied after all
                pass
            except (Unavailable, RuntimeError):
                assert time.monotonic() < deadline
                continue
            written.append(i)
            break
    return written


def test_concurrent_writers_on_every_node_lose_no_update(nodes: Nodes) -> None:
    sqlite3.connect(cluster=nodes.nodes["a"]).executescript(
        "CREATE TABLE counter (n INT); INSERT INTO counter VALUES (0); CREATE TABLE seen (node, k);"
    )
    per_thread = 40

    def work(node: Cluster, k: int) -> None:
        db = sqlite3.connect(cluster=node)
        for i in range(per_thread):
            db.execute("UPDATE counter SET n = n + 1")
            db.execute("INSERT INTO seen VALUES (?, ?)", (node.node, k * per_thread + i))

    threads = [threading.Thread(target=work, args=(n, k)) for k, n in enumerate(list(nodes.nodes.values()) * 3)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    db = sqlite3.connect(cluster=nodes.nodes["b"])
    nodes.nodes["b"].sync()
    assert db.execute("SELECT n FROM counter").fetchone() == (len(threads) * per_thread,)
    assert db.execute("SELECT count(DISTINCT k) FROM seen").fetchone() == (len(threads) * per_thread,)
    same_everywhere(nodes)


def test_readers_see_every_write_whole_while_writes_go_on(nodes: Nodes) -> None:
    """A read on any node sees a write all or not at all: transfers keep the total, whenever it is read."""
    accounts = 10
    sqlite3.connect(cluster=nodes.nodes["a"]).executescript(
        "CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INT NOT NULL);"
        + "".join(f"INSERT INTO accounts VALUES ({k}, 100);" for k in range(accounts))
    )
    for node in nodes.nodes.values():
        node.sync()
    stop = threading.Event()
    seen: list[int] = []
    errors: list[BaseException] = []

    def transfer(node: Cluster, seed: int) -> None:
        db = sqlite3.connect(cluster=node)
        for i in itertools.count():
            if stop.is_set():
                return
            src, dst = (seed + i) % accounts, (seed + 3 * i + 1) % accounts
            if src != dst:
                db.executescript(
                    f"UPDATE accounts SET balance = balance - 7 WHERE id = {src};"
                    f"UPDATE accounts SET balance = balance + 7 WHERE id = {dst};"
                )

    def read(node: Cluster) -> None:
        db = sqlite3.connect(cluster=node)
        try:
            while not stop.is_set():
                seen.append(db.execute("SELECT sum(balance) FROM accounts").fetchone()[0])
                assert db.execute("SELECT count(*) FROM accounts").fetchone() == (accounts,)
        except BaseException as e:
            errors.append(e)

    threads = [threading.Thread(target=transfer, args=(n, k)) for k, n in enumerate(nodes.nodes.values())]
    threads += [threading.Thread(target=read, args=(n,)) for n in nodes.nodes.values() for _ in range(2)]
    for t in threads:
        t.start()
    time.sleep(3)
    stop.set()
    for t in threads:
        t.join()
    assert not errors
    assert len(seen) > 100 and set(seen) == {100 * accounts}
    same_everywhere(nodes)


def test_a_node_catches_up_by_snapshot_while_writes_go_on(tmp_path: Path, compacting: None) -> None:  # noqa: F811
    """The snapshot is made, sent and installed while writes go on; the node then takes the writes after it."""
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        behind = next(n for n in nodes.nodes if n != leader.node)
        db = sqlite3.connect(cluster=leader)
        db.execute("CREATE TABLE test (id INTEGER PRIMARY KEY, token BLOB DEFAULT (randomblob(16)))")
        nodes.stop(behind)
        stop = threading.Event()

        def write() -> None:
            while not stop.is_set():
                db.execute("INSERT INTO test DEFAULT VALUES")

        writer = threading.Thread(target=write)
        writer.start()
        try:
            eventually(lambda: leader.status()["snapshot_index"] > 100, timeout=30)
            back = nodes.start(behind)
            eventually(lambda: back.status()["snapshot_index"] > 0, timeout=30)
            time.sleep(0.5)  # and the writes after the snapshot
        finally:
            stop.set()
            writer.join()
        same_everywhere(nodes)
        # Restarted from the snapshot it installed, it holds the same database still.
        nodes.stop(behind)
        back = nodes.start(behind)
        same_everywhere(nodes)
    finally:
        nodes.close()


def test_sql_goes_on_through_another_node_once_the_leader_stops(nodes: Nodes) -> None:
    leader = nodes.leader()
    sqlite3.connect(cluster=nodes.nodes[leader]).execute("CREATE TABLE test (n INT)")
    nodes.stop(leader)
    other = next(iter(nodes.nodes.values()))
    retried(other, "INSERT INTO test (n) VALUES (1)")
    assert sqlite3.connect(cluster=other).execute("SELECT n FROM test").fetchall() == [(1,)]  # its own write, at once
    nodes.start(leader)
    same_everywhere(nodes)


def test_a_node_closed_with_writes_in_flight_applies_each_at_most_once(nodes: Nodes) -> None:
    sqlite3.connect(cluster=nodes.nodes["a"]).execute("CREATE TABLE test (id INTEGER PRIMARY KEY)")
    for node in nodes.nodes.values():
        node.sync()
    closing = nodes.nodes["c"]
    acknowledged: list[int] = []
    ids = itertools.count()

    def write() -> None:
        db = sqlite3.connect(cluster=closing)
        while True:
            i = next(ids)
            try:
                db.execute("INSERT INTO test (id) VALUES (?)", (i,))
            except (RuntimeError, Unavailable):
                return
            acknowledged.append(i)

    writers = [threading.Thread(target=write) for _ in range(4)]
    for t in writers:
        t.start()
    time.sleep(0.5)
    nodes.stop("c")
    for t in writers:
        t.join()
    assert acknowledged
    nodes.start("c")
    same_everywhere(nodes)
    rows = {i for (i,) in sqlite3.connect(cluster=nodes.nodes["a"]).execute("SELECT id FROM test")}
    assert set(acknowledged) <= rows
