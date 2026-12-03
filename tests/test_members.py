"""Adding members to a running cluster, on real nodes.

A new node starts with ``join``, knowing the members but not a member
itself; a member adds it, and the leader sends it the log or a snapshot.
``test_raft.py`` checks member changes under faults, and ``RaftSpec``
proves that two majorities still overlap.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from test_cluster import Nodes, eventually, free_ports

from clusterio import Cluster, Unavailable, raft, replica


def join(nodes: Nodes, name: str, address: str) -> Cluster:
    peers = {**nodes.peers, name: address}
    nodes.nodes[name] = Cluster(node=name, peers=peers, data=nodes.tmp / name, join=True)
    return nodes.nodes[name]


def test_a_node_added_gets_the_data_and_counts_in_majorities(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        member = nodes.nodes["a"]
        member.dict("d")["before"] = 1
        [port] = free_ports(1)
        d = join(nodes, "d", f"127.0.0.1:{port}")
        assert d.status()["members"] == []  # not a member yet: it does not stand for election
        member.add_member("d", f"127.0.0.1:{port}")
        eventually(lambda: d.dict("d").get("before") == 1)
        assert member.status()["members"] == ["a", "b", "c", "d"]
        eventually(lambda: all(n.status()["members"] == ["a", "b", "c", "d"] for n in nodes.nodes.values()))
        member.add_member("d", f"127.0.0.1:{port}")  # again: nothing to do
        # Four members: a majority is three. With one of the first three gone, the new one makes it.
        leader = nodes.leader()
        nodes.stop(next(n for n in "abc" if n != leader))
        nodes.nodes[leader].dict("d")["after"] = 2
        eventually(lambda: d.dict("d").get("after") == 2)
    finally:
        nodes.close()


def test_a_node_added_after_compaction_gets_a_snapshot(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(replica, "COMPACT_AFTER", 50)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 5)
    monkeypatch.setattr(replica, "CHUNK", 4096)
    nodes = Nodes(tmp_path)
    try:
        member = nodes.nodes[nodes.leader()]
        for k in range(200):
            member.dict("d")[str(k)] = k
        eventually(lambda: member.status()["snapshot_index"] > 50)
        [port] = free_ports(1)
        d = join(nodes, "d", f"127.0.0.1:{port}")
        member.add_member("d", f"127.0.0.1:{port}")
        added_at = member.status()["applied"]  # the entry that added d is at or before it
        eventually(lambda: d.status()["applied"] >= member.status()["commit_index"], timeout=20)
        assert d.status()["snapshot_index"] > 0
        assert dict(d.dict("d")) == {str(k): k for k in range(200)}
        assert d.status()["members"] == ["a", "b", "c", "d"]
        # Once the entry that added it is compacted away, only its data says who the members are: restarted, it
        # still knows, from the configuration the snapshot brought.
        for k in range(100):
            member.dict("more")[str(k)] = k
        eventually(lambda: d.status()["snapshot_index"] >= added_at, timeout=20)
        nodes.nodes.pop("d").close()
        d = nodes.nodes["d"] = Cluster(node="d", peers={**nodes.peers, "d": f"127.0.0.1:{port}"}, data=tmp_path / "d")
        assert d.status()["members"] == ["a", "b", "c", "d"]
    finally:
        nodes.close()


def test_members_are_added_one_after_another_and_survive_restarts(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        ports = free_ports(2)
        for name, port in zip("de", ports, strict=True):
            join(nodes, name, f"127.0.0.1:{port}")
            nodes.nodes["b"].add_member(name, f"127.0.0.1:{port}")  # from a follower, or the leader
        everyone = ["a", "b", "c", "d", "e"]
        eventually(lambda: all(n.status()["members"] == everyone for n in nodes.nodes.values()))
        # Restarted, a first member keeps its configuration, from its log or its data; so does an added one.
        nodes.stop("a")
        nodes.stop("e")
        a = nodes.start("a")
        e = nodes.nodes["e"] = Cluster(
            node="e", peers={**nodes.peers, "e": f"127.0.0.1:{ports[1]}"}, data=tmp_path / "e"
        )
        assert a.status()["members"] == everyone and e.status()["members"] == everyone
        a.dict("x")["k"] = 1
        eventually(lambda: e.dict("x").get("k") == 1)
    finally:
        nodes.close()


def test_a_member_whose_address_differs_is_refused(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        with pytest.raises(ValueError, match="a member already"):
            nodes.nodes["a"].add_member("b", "127.0.0.1:1")
        with pytest.raises(ValueError, match="host:port"):
            nodes.nodes["a"].add_member("d", "nowhere")
        with pytest.raises(ValueError, match="name"):
            nodes.nodes["a"].add_member("d,e", "127.0.0.1:1")
    finally:
        nodes.close()


def test_a_node_alone_with_no_address_cannot_add_members(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c, pytest.raises(RuntimeError, match="no address"):
        c.add_member("d", "127.0.0.1:1")


def test_a_change_that_cannot_commit_is_unavailable(tmp_path: Path) -> None:
    """With two of three members gone, no change commits: the caller hears so, as of any write."""
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.leader()
        for n in [n for n in "abc" if n != leader]:
            nodes.stop(n)
        nodes.nodes[leader].timeout = 1.0
        [port] = free_ports(1)
        with pytest.raises(Unavailable):
            nodes.nodes[leader].add_member("d", f"127.0.0.1:{port}")
    finally:
        nodes.close()


def test_data_restarts_with_the_first_members_or_the_newest_and_no_others() -> None:
    from clusterio.store import Store, dumps

    first = {"a": "h:1", "b": "h:2"}
    s = Store(":memory:")
    assert s.claim("a", first, "id") == ["a", "b"]
    s.write_log(1, [(1, dumps({"id": None, "now": 0, "op": ["members", {**first, "c": "h:3"}]}))])
    assert s.claim("a", first, "id") == ["a", "b"]
    assert s.claim("a", {**first, "c": "h:3"}, "id") == ["a", "b"]  # the newest, as its log holds it
    for wrong in ({"a": "h:1", "z": "h:9"}, {"a": "h:1"}):
        with pytest.raises(ValueError, match="serves only that node"):
            s.claim("a", wrong, "id")
    with pytest.raises(ValueError, match="serves only that node"):
        s.claim("b", first, "id")
    assert s.meta("cluster") == "id"

    joined = Store(":memory:")
    assert joined.claim("d", {**first, "d": "h:4"}, "unknown", joining=True) == []
    assert joined.meta("cluster") is None and joined.config() is None  # it learns both from its leader
    assert joined.claim("d", first, "unknown") == []  # restarted, without join: still the node that joined


def test_an_entry_is_a_configuration_only_if_well_formed() -> None:
    from clusterio.store import config_of, dumps

    def entry(*op: object) -> str:
        return dumps({"id": None, "now": 0, "op": list(op)})

    assert config_of(entry("members", {"a": "h:1"})) == {"a": "h:1"}
    for not_one in (
        entry("members", {}),
        entry("members", {"a": 1}),
        entry("members", {"": "h:1"}),
        entry("members", ["a"]),
        entry("members", {"a": "h:1"}, "more"),
        entry("dict_set", "members", "a", 1),
        '{"id": null, "now": 0, "op": ["members", {"a": "h:1"}]',
    ):
        assert config_of(not_one) is None, not_one


def test_a_joining_transport_takes_the_first_cluster_name_it_hears_and_refuses_others() -> None:
    import asyncio

    from clusterio import net

    pa, pb, pc = free_ports(3)
    got: list[dict] = []
    adopted: list[str] = []
    addresses = {"a": f"127.0.0.1:{pa}", "b": f"127.0.0.1:{pb}", "c": f"127.0.0.1:{pc}"}
    joiner = net.Transport("c", addresses, got.append, None, adopted.append)
    member = net.Transport("a", addresses, lambda m: None, "the-cluster")
    stranger = net.Transport("b", addresses, lambda m: None, "another")

    async def go() -> None:
        await joiner.start()
        await member.start()
        await stranger.start()
        joiner.send({"type": "appended", "dest": "a"})  # it knows no cluster yet: dropped, not sent unnamed
        assert joiner.queued["a"] == 0
        member.send({"type": "append_entries", "source": "a", "dest": "c"})
        for _ in range(200):
            if got:
                break
            await asyncio.sleep(0.01)
        stranger.send({"type": "append_entries", "source": "b", "dest": "c"})
        await asyncio.sleep(0.2)
        for t in (joiner, member, stranger):
            await t.stop()

    asyncio.run(go())
    assert adopted == ["the-cluster"] and joiner.cluster == "the-cluster"
    assert [m["source"] for m in got] == ["a"]  # the other cluster's frame was refused


def test_a_transport_sends_to_a_member_added_while_it_runs() -> None:
    import asyncio

    from clusterio import net

    pa, pd = free_ports(2)
    got: list[dict] = []
    a = net.Transport("a", {"a": f"127.0.0.1:{pa}"}, lambda m: None, "x")
    d = net.Transport("d", {"d": f"127.0.0.1:{pd}"}, got.append, "x")

    async def go() -> None:
        await a.start()
        await d.start()
        a.send({"type": "append_entries", "source": "a", "dest": "d"})  # not known yet: dropped
        a.add("d", f"127.0.0.1:{pd}")
        a.send({"type": "append_entries", "source": "a", "dest": "d", "n": 2})
        for _ in range(200):
            if got:
                break
            await asyncio.sleep(0.01)
        await a.stop()
        await d.stop()

    asyncio.run(go())
    assert [m.get("n") for m in got] == [2]


def test_a_member_added_but_never_started_leaves_three_of_four_to_commit(tmp_path: Path) -> None:
    """Its slot counts in every majority: a, b and c are three of four. One more loss would stop writes."""
    nodes = Nodes(tmp_path)
    try:
        [port] = free_ports(1)
        nodes.nodes["a"].add_member("d", f"127.0.0.1:{port}")  # nothing listens there
        for k in range(20):
            nodes.nodes["b"].dict("d")[str(k)] = k
        eventually(lambda: len(nodes.nodes["c"].dict("d")) == 20)
    finally:
        nodes.close()


def test_clusterio_run_join_starts_a_node_a_member_then_adds(tmp_path: Path) -> None:
    import subprocess
    import sys

    nodes = Nodes(tmp_path)
    try:
        nodes.nodes["a"].dict("d")["k"] = "v"
        [port] = free_ports(1)
        (tmp_path / "joiner.py").write_text(
            "import clusterio\n\n\ndef main():\n"
            "    assert clusterio.wait_for(lambda: clusterio.dict('d').get('k') == 'v', timeout=20)\n"
            "    print(clusterio.status()['members'])\n"
        )
        peers = ",".join(f"{n}={a}" for n, a in {**nodes.peers, "d": f"127.0.0.1:{port}"}.items())
        command = [sys.executable, "-m", "clusterio.cli", "run", f"{tmp_path / 'joiner.py'}:main"]
        command += ["--node", "d", "--peers", peers, "--data", str(tmp_path / "d"), "--join"]
        joiner = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        try:
            eventually(lambda: (tmp_path / "d" / "clusterio.db").exists())
            nodes.nodes["b"].add_member("d", f"127.0.0.1:{port}")
            out, err = joiner.communicate(timeout=30)
        finally:
            joiner.kill()
        assert joiner.returncode == 0, err
        assert out.strip() == "['a', 'b', 'c', 'd']"
    finally:
        nodes.close()


def test_a_node_yet_to_join_cannot_add_members(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        ports = free_ports(2)
        d = join(nodes, "d", f"127.0.0.1:{ports[0]}")
        with pytest.raises(RuntimeError, match="not a member yet"):
            d.add_member("e", f"127.0.0.1:{ports[1]}")
    finally:
        nodes.close()


def test_a_candidate_counts_only_the_votes_of_members() -> None:
    """A vote from a server out of its configuration, as from one a truncated change had added, wins nothing."""
    from clusterio.raft import Node

    node = Node(id="a", members=("a", "b", "c"))
    node.timeout()
    assert node.role == "candidate"
    for stranger in ("d", "e", "f"):
        node.receive_vote(node.term, stranger, True)
    assert node.role == "candidate"
    node.receive_vote(node.term, "b", True)
    assert node.role == "leader"


def test_members_added_at_once_from_two_nodes_are_added_or_refused_and_none_lost(tmp_path: Path) -> None:
    """Both read the members, then each writes them with its node more: the leader takes one, and refuses the
    other, which would add one member and drop another. Tried again, it is added. No added member is lost."""
    import threading

    nodes = Nodes(tmp_path)
    try:
        ports = dict(zip("de", free_ports(2), strict=True))
        for name, port in ports.items():
            join(nodes, name, f"127.0.0.1:{port}")
        added: list[str] = []
        refused: list[str] = []
        start = threading.Barrier(2)

        def add(by: str, name: str) -> None:
            start.wait()
            try:
                nodes.nodes[by].add_member(name, f"127.0.0.1:{ports[name]}")
                added.append(name)
            except Unavailable:
                refused.append(name)

        threads = [threading.Thread(target=add, args=a) for a in (("a", "d"), ("b", "e"))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert added, "neither change was taken"
        first = ["a", "b", "c"]
        eventually(lambda: all(set(added) <= set(nodes.nodes[n].status()["members"]) for n in first))
        for name in refused:
            nodes.nodes["c"].add_member(name, f"127.0.0.1:{ports[name]}")
        everyone = ["a", "b", "c", "d", "e"]
        eventually(lambda: all(n.status()["members"] == everyone for n in nodes.nodes.values()))
    finally:
        nodes.close()


def test_a_leader_appends_a_batch_in_order_and_drops_a_change_too_soon() -> None:
    """Values and changes of members in one proposal keep their order; a change made before the last is
    committed is dropped, and the values around it are not."""
    import json

    from clusterio.store import Store

    def change(*members: str) -> str:
        return json.dumps({"id": None, "now": 1, "op": ["members", {m: f"127.0.0.1:{9000 + ord(m)}" for m in members}]})

    a = replica.Replica("a", ["a", "b", "c"], Store(":memory:"))
    a.start(0.0)
    a.timeout()
    a.receive({"type": "vote", "term": 1, "source": "b", "dest": "a", "granted": True})
    assert a.role == "leader" and a.log == [(1, raft.NOOP)]
    a.receive({"type": "appended", "term": 1, "source": "b", "dest": "a", "success": True, "match_index": 1})
    assert a.commit_index == 1  # the leader has committed an entry of its term: a change may go
    add_d, add_e = change("a", "b", "c", "d"), change("a", "b", "c", "d", "e")
    assert a.propose(["x", add_d, "y", add_e, "z"]) is not None
    assert [v for _, v in a.log] == [raft.NOOP, "x", add_d, "y", "z"]
    assert a.members == ("a", "b", "c", "d") and a.node.configs[2] == ("a", "b", "c", "d")
    assert a.propose([add_e]) is None  # alone, and refused: the caller hears it was not taken
    a.receive({"type": "appended", "term": 1, "source": "b", "dest": "a", "success": True, "match_index": 5})
    a.receive({"type": "appended", "term": 1, "source": "c", "dest": "a", "success": True, "match_index": 5})
    assert a.commit_index == 5
    assert a.propose([add_e]) is not None and a.members == ("a", "b", "c", "d", "e")
