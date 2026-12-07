"""What a node takes from the network: any bytes, any JSON, any message.

A node drops what its actions do not accept and changes nothing; it keeps
every clause of ``raft.Node`` under every message it does accept; and a
real node keeps serving after garbage on its port.
"""

from __future__ import annotations

import json
import logging
import random
import socket
import struct
from pathlib import Path
from typing import Any

import pytest
from clauses import Clauses, snapshot
from test_cluster import Nodes, free_ports

from clusterio import Cluster, Unavailable, raft, replica
from clusterio.replica import FIELDS, Replica
from clusterio.store import Store, config_of

NODE = Clauses(raft.Node)
NAMES = ["a", "b", "c"]


def leader_with_a_log() -> Replica:
    """Node a, leading term 2 of three, with a log of four entries, two committed."""
    store = Store(":memory:")
    store.save_vote(1, None)
    store.write_log(1, [(1, "x"), (1, "y")])
    a = Replica("a", NAMES, store)
    a.start(0.0)
    a.timeout()
    a.receive({"type": "pre_vote", "term": 2, "source": "b", "dest": "a", "granted": True})
    a.receive({"type": "vote", "term": 2, "source": "b", "dest": "a", "granted": True})
    assert a.role == "leader"
    a.propose(["z"])
    a.receive({"type": "appended", "term": 2, "source": "b", "dest": "a", "success": True, "match_index": 2})
    return a


def test_a_follower_whose_answer_was_lost_hears_from_a_leader_busy_with_writes() -> None:
    """b answers every write at once; c's answer is lost. A heartbeat still comes to c, though writes go to b."""
    a = leader_with_a_log()
    to_c, now = 0, 0.0
    for k in range(40):  # a write every 10 ms, for 0.4 s
        now += 0.01
        out = a.tick(now) + (a.propose([f"w{k}"]) or [])
        to_c += sum(m["dest"] == "c" for m in out if m["type"] == "append_entries")
        a.receive(
            {"type": "appended", "term": 2, "source": "b", "dest": "a", "success": True, "match_index": a.last_index}
        )
    assert a.role == "leader" and to_c >= 0.4 / replica.HEARTBEAT // 2


def follower_with_a_log() -> Replica:
    store = Store(":memory:")
    store.save_vote(2, "b")
    store.write_log(1, [(1, "x"), (2, "y"), (2, "z")])
    store.conn.execute("INSERT OR REPLACE INTO meta VALUES ('applied', 2)")
    b = Replica("b", NAMES, store)
    b.start(0.0)
    return b


def junk(rng: random.Random) -> Any:
    return rng.choice(
        [None, True, False, -1, 0, 1, 2, 3, 10**12, 1.5, "", "a", "b", "z", [], [1], ["x"], {}, [[1, "x"]]]
    )


def message(rng: random.Random, well_typed: bool) -> dict[str, Any]:
    kind = rng.choice([*FIELDS, "forward", "nonsense"])
    m: dict[str, Any] = {"type": kind, "dest": rng.choice(["a", "b", "a", "b", "q"])}
    for name, typ in FIELDS.get(kind, {"term": int}).items():
        if rng.random() < 0.05:
            continue  # missing
        if not well_typed or rng.random() < 0.1:
            m[name] = junk(rng)
        elif name == "source":
            m[name] = rng.choice(["a", "b", "c", "c", "q"])
        elif name == "entry_terms":
            m[name] = sorted(rng.choice([1, 2, 3]) for _ in range(rng.randrange(3)))
        elif name == "entry_values":
            terms = m.get("entry_terms")
            m[name] = [rng.choice("xyz") for _ in range(len(terms) if isinstance(terms, list) else rng.randrange(2))]
        elif typ is bool:
            m[name] = rng.random() < 0.5
        else:
            m[name] = rng.randrange(5)
    return m


def member_entry(op: Any) -> str:
    return json.dumps({"id": None, "now": 1, "op": op})


ADDRESSES = {name: f"127.0.0.1:{9000 + k}" for k, name in enumerate("abcde")}
# Entries that change the members, well formed or not: a follower takes what its leader sends, whatever it names.
CONFIGS = [
    member_entry(["members", {n: ADDRESSES[n] for n in "abcd"}]),
    member_entry(["members", {n: ADDRESSES[n] for n in "abcde"}]),
    member_entry(["members", {n: ADDRESSES[n] for n in "ab"}]),
    member_entry(["members", {"d": ADDRESSES["d"]}]),  # one without this node
    member_entry(["members", {}]),
    member_entry(["members", {"d": ""}]),
    member_entry(["members", {"": "x"}]),
    member_entry(["members", ["d"]]),
    member_entry(["members", json.dumps({n: ADDRESSES[n] for n in "abcd"})]),
    member_entry(["members"]),
    member_entry(["members", {"d": ADDRESSES["d"]}, "extra"]),
    '{"members": broken',
]


def plausible_append_entries(rng: random.Random, node: Replica, values: Any = "xyz") -> dict[str, Any]:
    """An append-entries message that could have come from a leader: it fits the node's log more often than not."""
    term = node.term + rng.choice([-1, 0, 0, 1, 2])
    prev = rng.randrange(len(node.log) + 2)
    prev_term = raft.term_of([t for t, _ in node.log], prev) if prev and rng.random() < 0.8 else rng.randrange(term + 1)
    prev_term = 0 if prev == 0 else max(prev_term, 1)
    low, high = max(prev_term, 1), max(term, 1)
    terms = sorted(rng.randint(low, high) for _ in range(rng.randrange(4))) if low <= high else []
    return {
        "type": "append_entries",
        "term": term,
        "source": rng.choice([p for p in NAMES if p != node.id]),
        "dest": node.id,
        "prev_log_index": prev,
        "prev_log_term": prev_term,
        "leader_commit": rng.randrange(len(node.log) + 4),
        "entry_terms": terms,
        "entry_values": [rng.choice(values) for _ in terms],
    }


@pytest.mark.parametrize("make", [leader_with_a_log, follower_with_a_log])
@pytest.mark.parametrize("seed", range(20))
def test_any_message_leaves_the_node_whole(make: Any, seed: int) -> None:
    """Rejected: nothing changes. Accepted: every clause of raft.Node holds of the step and the state after."""
    rng = random.Random(seed)
    node = make()
    for _ in range(300):
        m = plausible_append_entries(rng, node) if rng.random() < 0.3 else message(rng, well_typed=rng.random() < 0.8)
        before = snapshot(node.node)
        accepted = node.accepts(m)
        node.receive(m)
        if accepted:
            NODE.check(before, node.node)
        else:
            assert node.node == before, m
        assert node.store.entries() == node.log


def newest_members(log: list[tuple[int, str]]) -> tuple[str, ...]:
    """The members the newest configuration in ``log`` names, found by scanning it all: what the node keeps."""
    for _, value in reversed(log):
        config = config_of(value)
        if config is not None:
            return tuple(sorted(config))
    return tuple(NAMES)


@pytest.mark.parametrize("make", [leader_with_a_log, follower_with_a_log])
@pytest.mark.parametrize("seed", range(20))
def test_any_message_with_changes_of_members_leaves_the_node_whole(make: Any, seed: int) -> None:
    """Entries that change the members, well formed or not, kept or overwritten: the node's members follow the log."""
    rng = random.Random(seed)
    node = make()
    values = [*"xyz", *CONFIGS]
    now = 0.0
    for _ in range(300):
        if rng.random() < 0.6:
            m = plausible_append_entries(rng, node, values)
        else:
            m = message(rng, well_typed=rng.random() < 0.8)
        before = snapshot(node.node)
        accepted = node.accepts(m)
        node.receive(m)
        if accepted:
            NODE.check(before, node.node)
        else:
            assert node.node == before, m
        assert node.store.entries() == node.log
        assert tuple(sorted(node.members)) == newest_members(node.log)
        n = node.node
        if n.role != "leader" and not raft.may_stand(
            n.id, n.members, n.base_index, n.base_config, n.configs, n.commit_index
        ):
            now += 1.0
            assert node.tick(now) == [] and node.role != "candidate"  # nor of the one committed: it never stands


def test_a_message_that_contradicts_the_committed_log_is_refused(caplog: pytest.LogCaptureFixture) -> None:
    b = follower_with_a_log()  # entries 1 and 2 committed: (1, x), (2, y)
    lie = {
        "type": "append_entries",
        "term": 3,
        "source": "c",
        "dest": "b",
        "prev_log_index": 1,
        "prev_log_term": 1,
        "leader_commit": 3,
        "entry_terms": [3],
        "entry_values": ["evil"],
    }
    with caplog.at_level(logging.ERROR, logger="clusterio"):
        assert b.receive(lie) == []
    assert b.log[:2] == [(1, "x"), (2, "y")]
    assert "contradict its committed log" in caplog.text


def frame(payload: bytes) -> bytes:
    return struct.pack(">I", len(payload)) + payload


def test_a_node_keeps_serving_after_garbage_on_its_port(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        host, port = nodes.peers["a"].rsplit(":", 1)
        garbage = [
            b"\x00\x00\x00\x05hello",  # not JSON
            frame(b"[1, 2, 3]"),  # not an object
            frame(json.dumps({"type": "vote", "term": 99, "source": "b", "dest": "a"}).encode()),  # no fingerprint
            frame(b"{" * 100),
            b"\xff\xff\xff\xff",  # a 4 GiB frame
            b"\x00",  # a partial header
        ]
        for data in garbage:
            with socket.create_connection((host, int(port))) as s:
                s.sendall(data)
        nodes.nodes["a"].dict("d")["after"] = 1
        leader.dict("d")["more"] = 2
        for n in nodes.nodes.values():
            assert n.wait_for(lambda n=n: n.dict("d").get("more") == 2, timeout=5)
            assert not n._failed
    finally:
        for name in list(nodes.nodes):
            nodes.stop(name)


def test_nodes_configured_with_other_peers_refuse_each_other(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    pa, pb, pc = free_ports(3)
    a = {"a": f"127.0.0.1:{pa}", "b": f"127.0.0.1:{pb}"}
    b = {**a, "c": f"127.0.0.1:{pc}"}
    with caplog.at_level(logging.WARNING, logger="clusterio"):
        with (
            Cluster(node="a", peers=a, data=tmp_path / "a", timeout=1) as na,
            Cluster(node="b", peers=b, data=tmp_path / "b", timeout=1),
        ):
            with pytest.raises(Unavailable):
                na.dict("d")["x"] = 1
    assert "configured with other peers" in caplog.text


def test_messages_to_a_peer_that_is_down_are_bounded_in_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    from clusterio import net

    monkeypatch.setattr(net, "QUEUE_BYTES", 10_000)
    pa, pb = free_ports(2)
    t = net.Transport("a", {"a": f"127.0.0.1:{pa}", "b": f"127.0.0.1:{pb}"}, lambda m: None)

    async def go() -> int:
        await t.start()
        for _ in range(1000):
            t.send({"type": "append_entries", "dest": "b", "entry_values": ["x" * 100]})
        queued = t.queued["b"]
        await t.stop()
        return queued

    queued = asyncio.run(go())
    assert 9_000 < queued <= 10_000


@pytest.mark.parametrize(
    "text",
    [
        "not json",
        "[1, 2]",
        '{"now": 1, "op": ["noop"], "id": 5}',
        '{"now": "soon", "op": ["noop"]}',
        '{"now": NaN, "op": ["noop"]}',
        '{"now": true, "op": ["noop"]}',
        '{"now": 1, "op": []}',
        '{"now": 1, "op": [3]}',
        '{"now": 1}',
    ],
)
def test_every_node_skips_a_malformed_entry_alike(text: str) -> None:
    store = Store(":memory:")
    good = '{"id": "r:0", "now": 1, "op": ["dict_set", "d", "k", 1]}'
    results = store.apply(1, [text, good])
    assert results[0].error is not None and results[0].error[1] == "ValueError"
    assert results[1].error is None and store.conn.execute("SELECT count(*) FROM dicts").fetchone()[0] == 1
    assert store.meta("applied", 0) == 2


def test_a_leader_refuses_a_malformed_forward(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        follower = nodes.nodes[nodes.follower()]
        before = len(leader.raft.log)
        assert follower.transport is not None
        follower._loop.call_soon_threadsafe(
            follower.transport.send,
            {"type": "forward", "term": 0, "source": follower.node, "dest": leader.node, "entry": "garbage"},
        )
        follower.dict("d")["k"] = (
            1  # forwarded after it on the same connection: when it is applied, the garbage arrived
        )
        assert len(leader.raft.log) == before + 1
        for n in nodes.nodes.values():
            assert not n._failed and not n._halted
    finally:
        nodes.close()
