"""Log compaction and snapshots, on real nodes.

A node drops the entries it has applied once there are enough of them: the
store holds their effects. A peer that needs one of them gets the store
instead, as a snapshot sent in chunks. ``test_raft.py`` checks the same under
loss, repetition, reordering and crashes, against Raft's safety properties.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes, eventually

from clusterio import Cluster, replica


@pytest.fixture
def compacting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(replica, "COMPACT_AFTER", 50)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 5)
    monkeypatch.setattr(replica, "CHUNK", 4096)


def leftovers(data: Path) -> list[str]:
    return sorted(p.name for p in data.iterdir() if p.name.startswith(("snapshot-", "incoming-")))


def test_a_node_back_after_compaction_catches_up_by_snapshot(tmp_path: Path, compacting: None) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        behind = next(n for n in nodes.nodes if n != leader.node)
        nodes.stop(behind)
        d, items = leader.dict("d"), leader.list("items")
        for k in range(300):
            d[str(k)] = k
        items.extend(range(100))
        with leader.open("big", "wb") as f:
            f.write(bytes(range(256)) * 800)  # 200 KB: a snapshot of many chunks
        eventually(lambda: leader.status()["snapshot_index"] > 50)
        assert leader.status()["log_length"] - leader.status()["snapshot_index"] < 60

        back = nodes.start(behind)
        eventually(lambda: back.status()["applied"] >= leader.status()["commit_index"], timeout=30)
        assert back.status()["snapshot_index"] > 0  # it came by a snapshot, not by the entries
        assert dict(back.dict("d")) == {str(k): k for k in range(300)}
        assert list(back.list("items")) == list(range(100))
        with back.open("big", "rb") as f:
            assert f.read() == bytes(range(256)) * 800
        back.dict("d")["after"] = True  # and it takes part in what follows
        eventually(lambda: all(n.dict("d").get("after") for n in nodes.nodes.values()))
        eventually(lambda: all(leftovers(tmp_path / name) == [] for name in nodes.nodes))
    finally:
        nodes.close()


def test_a_node_restarted_after_compaction_resumes_from_its_snapshot(tmp_path: Path, compacting: None) -> None:
    with Cluster(data=tmp_path) as c:
        for k in range(200):
            c.dict("d")[str(k)] = k
        eventually(lambda: c.status()["snapshot_index"] > 100)
        before = c.status()
    with Cluster(data=tmp_path) as c:
        assert dict(c.dict("d")) == {str(k): k for k in range(200)}
        assert c.status()["snapshot_index"] == before["snapshot_index"]
        c.dict("d")["more"] = 1
        assert c.status()["applied"] > before["applied"]


def test_a_snapshot_wakes_whoever_waits_on_the_data_it_brings(
    tmp_path: Path, compacting: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No entry is applied on the node that takes it, yet its state changed: wait_for must see that."""
    import time

    make = replica.Replica.make_snapshot

    def slowly(self: replica.Replica) -> replica.Snapshot:
        time.sleep(0.5)  # so the node below is waiting before the snapshot arrives
        return make(self)

    monkeypatch.setattr(replica.Replica, "make_snapshot", slowly)
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        behind = next(n for n in nodes.nodes if n != leader.node)
        nodes.stop(behind)
        for k in range(100):
            leader.dict("d")[str(k)] = k
        eventually(lambda: leader.status()["snapshot_index"] > 50)
        back = nodes.start(behind)
        assert "99" not in back.dict("d")
        assert back.wait_for(lambda: "99" in back.dict("d"), timeout=10)
    finally:
        nodes.close()


# The snapshot protocol, message by message, between two replicas.


def entry(k: int) -> str:
    from clusterio.store import dumps

    return dumps({"id": f"r:{k}", "now": float(k), "op": ["dict_set", "d", str(k), k]})


def compacted_leader_and_empty_follower(monkeypatch: pytest.MonkeyPatch) -> tuple[replica.Replica, replica.Replica]:
    """``a`` has applied 20 entries and keeps only the last; ``b`` has nothing. ``a`` is elected."""
    from clusterio.store import Store

    monkeypatch.setattr(replica, "CHUNK", 1024)
    sa, sb = Store(":memory:"), Store(":memory:")
    for name, s in (("a", sa), ("b", sb)):
        s.claim(name, {"a": "a:1", "b": "b:1"}, "test")
    sa.save_vote(1, None)
    sa.write_log(1, [(1, entry(k)) for k in range(1, 21)])
    sa.apply(1, [entry(k) for k in range(1, 21)])
    sa.compact(19, 1)
    a, b = replica.Replica("a", ["a", "b"], sa), replica.Replica("b", ["a", "b"], sb)
    assert (a.base_index, a.applied, a.commit_index) == (19, 20, 20)
    [ask] = a.timeout()
    [request] = a.receive(b.receive(ask)[0])
    [vote] = b.receive(request)
    out = a.receive(vote)  # a leads: append-entries after its last entry, which b rejects
    out = a.receive(b.receive(out[0])[0])
    assert out == [] and a.wanted == {"b"}  # its next entry is in the snapshot: one must be made
    return a, b


def test_compaction_keeps_the_entries_committed_but_not_yet_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    """The store holds the effects of applied entries only: an entry committed but not applied stays in the log."""
    from clusterio.store import Store

    monkeypatch.setattr(replica, "COMPACT_AFTER", 5)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 2)
    s = Store(":memory:")
    s.claim("a", {"a": "a:1"}, "test")
    s.save_vote(1, None)
    s.write_log(1, [(1, entry(k)) for k in range(1, 61)])
    s.apply(1, [entry(k) for k in range(1, 11)])
    a = replica.Replica("a", ["a"], s)
    a.node.commit_index = 60  # all sixty committed, ten applied: the applier is behind
    a.compact()
    assert a.base_index == 8 and a.committed() == [entry(k) for k in range(11, 61)]


def chunks_of(a: replica.Replica) -> list[dict]:
    out = a.snapshot_made(a.make_snapshot())
    assert [m["type"] for m in out] == ["snapshot_chunk"]
    return out


def deliver(a: replica.Replica, b: replica.Replica, out: list[dict]) -> list[dict]:
    """Deliver until quiet; returns what b sent last."""
    last: list[dict] = []
    while out:
        last = out
        out = [r for m in out for r in (a if m["dest"] == "a" else b).receive(m)]
    return last


def test_a_snapshot_goes_in_acknowledged_chunks_and_brings_the_state(monkeypatch: pytest.MonkeyPatch) -> None:
    from clusterio.store import dict_items

    a, b = compacted_leader_and_empty_follower(monkeypatch)
    out, chunks = chunks_of(a), 0
    while out and out[0]["type"] == "snapshot_chunk":
        chunks += 1
        [answer] = b.receive(out[0])
        out = a.receive(answer)
    assert chunks > 3
    assert (b.base_index, b.applied, b.commit_index) == (20, 20, 20)
    assert dict_items(b.store.conn, "d") == dict_items(a.store.conn, "d")
    assert b.store.meta("now") == a.store.meta("now") == 20.0  # the clock, so leases lapse alike
    requests = (
        "SELECT * FROM requests ORDER BY writer, seq"  # and the writes applied, so a retried write is applied once
    )
    assert b.store.conn.execute(requests).fetchall() == a.store.conn.execute(requests).fetchall() != []
    deliver(a, b, out)
    assert a.node.match_index["b"] == a.last_index and b.last_index == a.last_index
    assert a.outgoing == {} and a.snapshot is None and b.incoming is None


def test_a_snapshot_the_leader_compacted_past_as_it_went_is_followed_by_a_newer_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """b, far behind, takes a snapshot while a and c commit and compact past it: then it needs one newer."""
    from clusterio.store import Store

    monkeypatch.setattr(replica, "CHUNK", 1024)
    monkeypatch.setattr(replica, "COMPACT_AFTER", 5)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 1)
    stores = {n: Store(":memory:") for n in "abc"}
    for name, s in stores.items():
        s.claim(name, {n: f"{n}:1" for n in "abc"}, "test")
    for s in (stores["a"], stores["c"]):
        s.save_vote(1, None)
        s.write_log(1, [(1, entry(k)) for k in range(1, 21)])
    stores["a"].apply(1, [entry(k) for k in range(1, 21)])
    stores["a"].compact(19, 1)
    nodes = {n: replica.Replica(n, list("abc"), s) for n, s in stores.items()}
    a, b = nodes["a"], nodes["b"]

    def run(out: list[dict], cut: str = "") -> list[dict]:
        """Deliver until quiet, but for messages to or from ``cut``, which are returned."""
        held = []
        while out:
            held += [m for m in out if cut in (m["dest"], m["source"])]
            out = [r for m in out if cut not in (m["dest"], m["source"]) for r in nodes[m["dest"]].receive(m)]
            for n in nodes.values():  # apply what is committed, as a node does, and compact
                if entries := n.committed():
                    n.store.apply(n.applied + 1, entries)
                    n.applied += len(entries)
                    n.compact()
        return held

    run(a.timeout())
    assert a.node.role == "leader" and a.wanted == {"b"}
    held = run(a.snapshot_made(a.make_snapshot()), cut="b")  # b's first chunk, on its way
    old = a.base_index
    held += run(a.propose([entry(k) for k in range(21, 41)]), cut="b")
    assert a.applied == a.last_index and a.base_index > old  # committed by a and c, and compacted past b's snapshot
    for _ in range(10):
        held = run(held)
        if not a.wanted:
            break
        held = a.snapshot_made(a.make_snapshot())
    assert b.last_index == b.applied == a.last_index


def test_a_lost_or_repeated_chunk_is_sent_again_from_where_the_follower_is(monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = compacted_leader_and_empty_follower(monkeypatch)
    [first] = chunks_of(a)
    [ack] = b.receive(first)
    [second] = a.receive(ack)
    [ack2] = b.receive(second)
    assert ack2["received"] == second["offset"] + 1024
    [again] = b.receive(first)  # a repeat of the first, after the second: b says where it is
    assert again["received"] == ack2["received"]
    [third] = a.receive(ack2)
    lost = third  # never arrives
    a.now += replica.RESEND  # no answer for long enough: a sends it again
    [resent] = a.heartbeat()
    assert resent == {**lost}
    assert b.receive(resent)[0]["received"] == lost["offset"] + 1024


def test_a_follower_never_splices_two_snapshots_of_the_same_index_and_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """The leader drops a transfer and starts another, of a file made anew: same index, same size, other bytes."""
    a, b = compacted_leader_and_empty_follower(monkeypatch)
    installed: list[bytes] = []
    install = b.store.install_snapshot

    def record(path: str, *rest: Any) -> None:
        installed.append(Path(path).read_bytes())
        install(path, *rest)

    monkeypatch.setattr(b.store, "install_snapshot", record)
    [chunk] = chunks_of(a)
    while chunk["offset"] < 10 * 1024:  # b holds ten chunks of one file
        [chunk] = a.receive(b.receive(chunk)[0])
    del a.outgoing["b"]
    a.snapshot = None  # as if dropped, no peer needing it
    assert a.propose([entry(21)]) is not None  # the log is copied too, uncommitted entries and all
    assert a.heartbeat() == [] and a.wanted == {"b"}
    again = a.snapshot_made(a.make_snapshot())
    assert a.snapshot is not None and (again[0]["index"], again[0]["size"]) == (chunk["index"], chunk["size"])
    sent = Path(a.snapshot.path).read_bytes()
    deliver(a, b, again)
    assert installed == [sent]


def test_a_follower_restarted_mid_transfer_gets_the_snapshot_from_its_start(monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = compacted_leader_and_empty_follower(monkeypatch)
    [first] = chunks_of(a)
    [second] = a.receive(b.receive(first)[0])
    b.close()
    b = replica.Replica("b", ["a", "b"], b.store)  # its partial file is gone with it
    [ack] = b.receive(second)
    assert ack["received"] == 0
    out = a.receive(ack)
    assert out[0]["offset"] == 0
    deliver(a, b, out)
    assert b.base_index == 20 and b.applied == 20


def test_a_chunk_from_a_deposed_leader_is_dropped(monkeypatch: pytest.MonkeyPatch) -> None:
    a, b = compacted_leader_and_empty_follower(monkeypatch)
    [first] = chunks_of(a)
    b.timeout()
    b.receive({"type": "pre_vote", "term": b.term + 1, "source": "a", "dest": "b", "granted": True})
    assert b.role == "candidate"  # b moves to a later term
    assert b.receive(first) == [] and b.incoming is None


def test_a_snapshot_that_is_not_one_is_refused_and_changes_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    import base64

    a, b = compacted_leader_and_empty_follower(monkeypatch)
    [first] = chunks_of(a)
    junk = b"not a database" * 10
    out = b.receive({**first, "offset": 0, "size": len(junk), "data": base64.b64encode(junk).decode()})
    assert out == [] and "refused a snapshot" in caplog.text
    assert (b.base_index, b.applied, b.commit_index) == (0, 0, 0) and b.incoming is None
    assert [f for f in __import__("os").listdir(b.directory) if f.startswith("incoming-")] == []


@pytest.mark.parametrize("change", ["other columns", "a value missing"])
def test_a_snapshot_with_other_tables_is_refused(tmp_path: Path, change: str) -> None:
    """Its tables are there, so it looks like a snapshot. One whose tables are made otherwise, with other columns
    or without a constraint the store's have, is refused before anything changes: a snapshot replaces the whole
    store, and the store would take rows its own tables would not."""
    import json
    import sqlite3

    from clusterio import store
    from clusterio.store import Store

    def entry(rid: str, *op: object) -> str:
        return json.dumps({"id": rid, "now": 1, "op": list(op)})

    source = Store(str(tmp_path / "source.db"))
    source.write_log(1, [(1, entry("s:1", "dict_set", "d", "k", "theirs")), (1, entry("s:2", "list_extend", "l", [1]))])
    source.apply(1, [v for _, v in source.entries()])
    path = str(tmp_path / "snap.db")
    assert source.export_snapshot(path) == (2, 1)
    source.close()
    db = sqlite3.connect(path)
    if change == "other columns":
        db.execute("DROP TABLE files")
        db.execute("CREATE TABLE files (only_one_column)")
        db.execute("INSERT INTO files VALUES ('x')")
    else:  # the same columns, but without the NOT NULL the store's has
        db.execute("DROP TABLE lists")
        db.execute("CREATE TABLE lists (name TEXT, pos INTEGER, value TEXT, PRIMARY KEY (name, pos)) WITHOUT ROWID")
        db.execute("INSERT INTO lists VALUES ('l', 0, NULL)")
    db.commit()
    db.close()

    target = Store(str(tmp_path / "target.db"))
    target.save_vote(1, None)
    target.write_log(1, [(1, entry("t:1", "dict_set", "d", "k", "mine")), (1, entry("t:2", "list_extend", "l", [9]))])
    target.apply(1, [v for _, v in target.entries()])
    tables = ("dicts", "lists", "files", "writers", "requests", "meta", "log")

    def everything() -> list[object]:
        return [target.conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall() for t in tables]  # noqa: S608

    before = everything()
    with pytest.raises(ValueError, match="made otherwise"):
        store.snapshot_point(path)
    with pytest.raises(ValueError):
        target.install_snapshot(path, 2, 1, [])
    assert everything() == before
    assert store.dict_get(target.conn, "d", "k") == "mine"
    target.close()


def test_a_snapshot_is_read_for_its_point_and_configuration_or_refused(tmp_path: Path) -> None:
    import json
    import sqlite3

    from clusterio import store
    from clusterio.store import Store

    s = Store(str(tmp_path / "s.db"))
    s.save_vote(1, None)
    s.write_log(1, [(1, json.dumps({"id": f"r:{k}", "now": 1, "op": ["list_extend", "l", [k]]})) for k in range(3)])
    s.apply(1, [v for _, v in s.entries()])
    s.compact(3, 1)
    at_its_base = str(tmp_path / "base.db")
    assert s.export_snapshot(at_its_base) == (3, 1)  # nothing applied past its own snapshot: its point is that
    s.close()
    assert store.snapshot_config(at_its_base) is None  # an unclaimed store names no members

    no_tables = tmp_path / "no_tables.db"
    sqlite3.connect(no_tables).close()
    not_a_database = tmp_path / "junk.db"
    not_a_database.write_bytes(b"junk" * 100)
    no_term = str(tmp_path / "no_term.db")
    with sqlite3.connect(at_its_base) as db:
        db.execute("VACUUM INTO ?", (no_term,))
    db.close()
    db = sqlite3.connect(no_term)
    db.execute("UPDATE meta SET value = 1 WHERE key = 'base_index'")  # applied 3, past a base of 1, with no log
    db.commit()
    db.close()
    for path, why in [(no_tables, "lacks tables"), (not_a_database, "not a snapshot"), (no_term, "lacks the term")]:
        with pytest.raises(ValueError, match=why):
            store.snapshot_point(str(path))
    assert store.snapshot_config(str(not_a_database)) is None
    assert store.snapshot_config(str(no_tables)) is None
    assert store.snapshot_config(str(tmp_path / "missing" / "x.db")) is None


def test_a_follower_takes_the_entries_past_its_snapshot_from_a_message_that_starts_before_it() -> None:
    """Entries up to the snapshot's last are skipped, as committed; those after it are appended."""
    from clusterio import raft

    b = raft.Node(id="b", members=("a", "b"), term=1, base_index=5, base_term=1, commit_index=5)
    [reply] = b.receive_append_entries(1, "a", 3, 1, 5, [1] * 5, [f"v{k}" for k in range(4, 9)], [()] * 5)
    assert reply["success"] and reply["match_index"] == 8
    assert (b.base_index, b.terms, b.values) == (5, [1, 1, 1], ["v6", "v7", "v8"])
