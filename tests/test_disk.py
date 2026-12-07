"""A disk that fails: full, or erring. dqlite's Raft tests fail its I/O at each step of a node
(test/raft/integration/test_election.c: ioError*; test_replication.c: persistError, diskWriteFailure,
failPersistBarrier); these do so to clusterio's.

A node stores what Raft decides before it sends a word of it, so a step whose write fails sends nothing: no vote,
no acknowledgement and no entry goes out that its disk does not hold. The node stops, and the others go on; once
its disk is back, it restarts from what it stored, and catches up. A state machine's write that fails stops the
node too, even inside a transaction that catches the error: on another node it succeeded.

The disk fills for real here: ``PRAGMA max_page_count`` holds the file at its size, and SQLite fails the write
that would grow it as it fails on a full disk.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes, eventually

from clusterio import Cluster, data, store
from clusterio.replica import Replica
from clusterio.store import Store, dumps

NAMES = ["a", "b", "c"]


def fill(s: Store) -> None:
    """Hold the store's file at its size: the next write that needs a page fails, as on a full disk."""
    pages = s.conn.execute("PRAGMA page_count").fetchone()[0]
    s.conn.execute(f"PRAGMA max_page_count = {pages}")


def follower(tmp_path: Path, name: str = "b") -> tuple[Replica, Store]:
    s = Store(str(tmp_path / f"{name}.db"))
    s.claim(name, {n: f"{n}:1" for n in NAMES}, "disk")
    return Replica(name, NAMES, s), s


def big(k: int) -> str:
    return dumps({"id": None, "now": 0.0, "op": ["dict_set", "d", str(k), "x" * 4000]})


def append(term: int, prev: int, prev_term: int, entries: list[str], commit: int = 0) -> dict[str, Any]:
    return {
        "type": "append_entries",
        "term": term,
        "source": "a",
        "dest": "b",
        "prev_log_index": prev,
        "prev_log_term": prev_term,
        "leader_commit": commit,
        "entry_terms": [term] * len(entries),
        "entry_values": entries,
    }


def test_the_store_says_the_disk_is_full_not_that_it_could_not_roll_back(tmp_path: Path) -> None:
    s = Store(str(tmp_path / "s.db"))
    fill(s)
    with pytest.raises(sqlite3.OperationalError, match="full"):
        for k in range(100):
            s.write_log(k + 1, [(1, "x" * 4000)])
    assert all(e == (1, "x" * 4000) for e in s.entries())  # whole entries, the last one written or none of it


def test_entries_the_disk_cannot_hold_are_not_acknowledged(tmp_path: Path) -> None:
    b, s = follower(tmp_path)
    [answer] = b.receive(append(1, 0, 0, [big(1)]))
    assert answer["success"] and answer["match_index"] == 1
    fill(s)
    with pytest.raises(sqlite3.OperationalError, match="full"):
        b.receive(append(1, 1, 1, [big(k) for k in range(2, 40)]))  # raises: no answer goes out
    assert len(s.entries()) == 1
    s.conn.execute("PRAGMA max_page_count = 1073741823")  # the disk is back: a restart resumes from what it stored
    b = Replica("b", NAMES, s)
    assert b.last_index == 1 and b.term == 1
    [answer] = b.receive(append(1, 1, 1, [big(2)]))
    assert answer["success"] and answer["match_index"] == 2


def test_a_vote_the_disk_cannot_hold_is_not_given(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    b, s = follower(tmp_path)

    def full(term: int, voted_for: str | None) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(s, "save_vote", full)
    request = {"type": "request_vote", "term": 1, "source": "a", "dest": "b", "last_log_term": 0, "last_log_index": 0}
    with pytest.raises(sqlite3.OperationalError):
        b.receive(request)
    monkeypatch.undo()
    assert (s.meta("term", 0), s.meta("voted_for")) == (0, None)
    # Restarted, it has given no vote in term 1: it may give it to c, as it never told a it had.
    b = Replica("b", NAMES, s)
    [vote] = b.receive({**request, "source": "c"})
    assert vote["granted"] and s.meta("voted_for") == "c"


def test_a_term_the_disk_cannot_hold_starts_no_election(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    a = Replica("a", NAMES, Store(str(tmp_path / "a.db")))
    a.start(0.0)
    a.timeout()

    def full(term: int, voted_for: str | None) -> None:
        raise sqlite3.OperationalError("database or disk is full")

    monkeypatch.setattr(a.store, "save_vote", full)
    with pytest.raises(sqlite3.OperationalError):  # a majority would vote: it stands, and cannot store its term
        a.receive({"type": "pre_vote", "term": 1, "source": "b", "dest": "a", "granted": True})
    assert a.store.meta("term", 0) == 0


def test_a_leader_sends_no_entry_its_disk_cannot_hold(tmp_path: Path) -> None:
    s = Store(str(tmp_path / "a.db"))
    a = Replica("a", NAMES, s)
    a.start(0.0)
    a.timeout()
    a.receive({"type": "pre_vote", "term": 1, "source": "b", "dest": "a", "granted": True})
    a.receive({"type": "vote", "term": 1, "source": "b", "dest": "a", "granted": True})
    assert a.role == "leader"
    fill(s)
    with pytest.raises(sqlite3.OperationalError, match="full"):
        a.propose([big(k) for k in range(40)])
    assert len(s.entries()) == 1  # its no-op


def test_a_fault_a_transaction_catches_still_stops_the_node(monkeypatch: pytest.MonkeyPatch) -> None:
    """On another node the write succeeded: this one must not apply the entry as if it had failed."""
    writes = {"n": 0}

    def flaky(conn: sqlite3.Connection, *args: Any) -> Any:
        writes["n"] += 1
        error = sqlite3.OperationalError("disk I/O error")
        error.sqlite_errorcode = 10  # type: ignore[attr-defined]  # SQLITE_IOERR, named in sqlite3 from Python 3.11
        raise error

    def careless() -> str:
        try:
            data.Dict(lambda: None, "d")["k"] = 1  # type: ignore[arg-type,return-value]
        except Exception:
            return "caught"
        return "written"

    monkeypatch.setitem(store.TRANSACTIONS, "nowhere:careless", careless)
    monkeypatch.setitem(store.OPS, "dict_set", flaky)
    s = Store(":memory:")
    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        s.apply(1, [dumps({"id": "r:1", "now": 0.0, "op": ["call", "nowhere:careless", [], {}]})])
    assert writes["n"] == 1 and s.meta("applied", 0) == 0


def test_a_follower_whose_disk_fills_stops_and_catches_up_once_it_is_back(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        name = nodes.follower()
        fill(nodes.nodes[name].store)
        for k in range(30):
            leader.dict("d")[str(k)] = "x" * 4000  # two of three commit each
        eventually(lambda: nodes.nodes[name].status()["failed"])
        nodes.stop(name)  # its disk is back: it restarts from what it stored
        back = nodes.start(name)
        eventually(lambda: back.dict("d").get("29") == "x" * 4000)
        assert dict(back.dict("d")) == dict(leader.dict("d"))
    finally:
        nodes.close()


def test_a_leader_whose_disk_fills_stops_and_another_leads(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        name = nodes.leader()
        old = nodes.nodes[name]
        old.dict("d")["before"] = 1
        fill(old.store)
        for k in range(30):
            try:
                old.dict("d")[str(k)] = "x" * 4000
            except Exception:  # it stopped: not every write made it
                break
        eventually(lambda: old.status()["failed"])
        other = nodes.nodes[next(n for n in NAMES if n != name)]
        eventually(lambda: other.status()["leader"] not in (None, name), timeout=10)
        other.dict("d")["after"] = 2
        acknowledged = dict(other.dict("d"))
        nodes.stop(name)
        back = nodes.start(name)
        eventually(lambda: back.dict("d").get("after") == 2)
        assert dict(back.dict("d")) == acknowledged
    finally:
        nodes.close()


def test_a_snapshot_the_disk_cannot_take_leaves_the_follower_as_it_was(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from clusterio import replica

    monkeypatch.setattr(replica, "COMPACT_AFTER", 20)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 2)
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        name = nodes.follower()
        nodes.stop(name)
        for k in range(100):
            leader.dict("d")[str(k)] = k
        eventually(lambda: leader.status()["snapshot_index"] > 20)
        behind = Cluster(node=name, peers=nodes.peers, data=tmp_path / name)
        before = behind.store.entries(), behind.store.base()

        def full(*args: Any) -> None:
            raise sqlite3.OperationalError("database or disk is full")

        monkeypatch.setattr(behind.store, "install_snapshot", full)
        nodes.nodes[name] = behind
        eventually(lambda: behind.status()["failed"], timeout=20)
        assert (behind.store.entries(), behind.store.base()) == before
        monkeypatch.undo()
        nodes.stop(name)
        back = nodes.start(name)
        eventually(lambda: back.dict("d").get("99") == 99, timeout=20)
    finally:
        nodes.close()
