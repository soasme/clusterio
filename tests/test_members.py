"""Adding members to a running cluster, on real nodes.

A new node starts with ``join``, knowing the members but not a member
itself; a member adds it, and the leader sends it the log or a snapshot.
``test_raft.py`` checks member changes under faults, and ``RaftSpec``
proves that two majorities still overlap.
"""

from __future__ import annotations

import time
from pathlib import Path

import pytest
from test_cluster import Nodes, eventually, free_ports

from clusterio import Cluster, Unavailable, raft, replica, store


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


def test_a_transport_dials_again_once_a_peer_closes_and_finds_it_where_its_address_now_leads() -> None:
    """As a pod that left and came back at another IP: the old connection, idle, is dropped as it closes."""
    import asyncio

    from clusterio import net

    pa, p_old, p_new = free_ports(3)
    got: list[dict] = []
    a = net.Transport("a", {"a": f"127.0.0.1:{pa}", "d": f"127.0.0.1:{p_old}"}, lambda m: None, "x")
    old = net.Transport("d", {"d": f"127.0.0.1:{p_old}"}, lambda m: None, "x")
    new = net.Transport("d", {"d": f"127.0.0.1:{p_new}"}, got.append, "x")

    async def go() -> None:
        await old.start()
        await a.start()
        a.send({"type": "append_entries", "source": "a", "dest": "d", "n": 1})
        await asyncio.sleep(0.2)
        a.addresses["d"] = f"127.0.0.1:{p_new}"  # where its name now resolves
        await old.stop()  # it closes the connection a dialled, which a does not write on meanwhile
        await new.start()
        await asyncio.sleep(0.3)
        a.send({"type": "append_entries", "source": "a", "dest": "d", "n": 2})  # the first since: not lost
        for _ in range(200):
            if got:
                break
            await asyncio.sleep(0.01)
        await a.stop()
        await new.stop()

    asyncio.run(go())
    assert [m.get("n") for m in got] == [2]


def test_a_node_answers_a_member_it_has_no_address_for_where_its_frames_say_it_is() -> None:
    """A node behind the entry that added d hears from d, maybe its leader: its answers must reach d."""
    import asyncio

    from clusterio import net

    pa, pd = free_ports(2)
    got: list[dict] = []
    a = net.Transport("a", {"a": f"127.0.0.1:{pa}"}, lambda m: None, "x")
    d = net.Transport("d", {"a": f"127.0.0.1:{pa}", "d": f"127.0.0.1:{pd}"}, got.append, "x")

    async def go() -> None:
        await a.start()
        await d.start()
        d.send({"type": "append_entries", "source": "d", "dest": "a"})
        for _ in range(200):
            if "d" in a.addresses:
                break
            await asyncio.sleep(0.01)
        a.send({"type": "appended", "source": "a", "dest": "d"})
        for _ in range(200):
            if got:
                break
            await asyncio.sleep(0.01)
        a._learn("s", "nowhere")  # an address that is none: not taken
        a._learn("d", "127.0.0.1:1")  # nor one for a node it knows: the configuration says where d is
        for t in (a, d):
            await t.stop()

    asyncio.run(go())
    assert [m["type"] for m in got] == ["appended"]
    assert a.addresses == {"a": f"127.0.0.1:{pa}", "d": f"127.0.0.1:{pd}"}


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


# Removing members.


def test_a_member_removed_takes_no_part_and_the_rest_commit_without_it(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.leader()
        gone = next(n for n in "abc" if n != leader)
        stays = next(n for n in "abc" if n not in (leader, gone))
        nodes.nodes[stays].remove_member(gone)
        eventually(lambda: all(nodes.nodes[n].status()["members"] == sorted({leader, stays}) for n in (leader, stays)))
        # It never hears it was removed, as the leader sends it nothing more: it stands, term after term, and no
        # member with a leader takes its terms up, so the leader leads on.
        term = nodes.nodes[leader].raft.term
        eventually(lambda: nodes.nodes[gone].raft.term > term + 2)
        assert nodes.nodes[leader].raft.role == "leader" and nodes.nodes[leader].raft.term == term
        nodes.stop(gone)
        nodes.nodes[leader].dict("d")["after"] = 1  # two members: both commit it
        eventually(lambda: nodes.nodes[stays].dict("d").get("after") == 1)
        nodes.nodes[leader].remove_member(gone)  # not a member: nothing
        with pytest.raises(ValueError, match="is a member already"):
            nodes.nodes[leader].add_member(stays, "127.0.0.1:1")
    finally:
        nodes.close()


def test_a_leader_that_removes_itself_hands_over_once_the_change_commits(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.leader()
        rest = sorted(n for n in "abc" if n != leader)
        nodes.nodes[leader].remove_member(leader)
        eventually(lambda: any(nodes.nodes[n].raft.role == "leader" for n in rest), timeout=10)
        assert nodes.nodes[leader].raft.role != "leader"
        nodes.stop(leader)
        nodes.nodes[rest[0]].dict("d")["after"] = 2
        eventually(lambda: nodes.nodes[rest[1]].dict("d").get("after") == 2)
        assert all(nodes.nodes[n].status()["members"] == rest for n in rest)
    finally:
        nodes.close()


def test_a_removed_member_comes_back_from_new_data_added_again(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        address = nodes.peers["c"]
        nodes.nodes["a"].remove_member("c")
        eventually(lambda: nodes.nodes["b"].status()["members"] == ["a", "b"])
        nodes.stop("c")
        nodes.nodes["a"].dict("d")["while away"] = 1
        back = nodes.nodes["c"] = Cluster(node="c", peers=nodes.peers, data=tmp_path / "c-again", join=True)
        nodes.nodes["a"].add_member("c", address)
        eventually(lambda: back.dict("d").get("while away") == 1)
        eventually(lambda: all(n.status()["members"] == ["a", "b", "c"] for n in nodes.nodes.values()))
        # A member that lags, and has applied only the removal, tells it so: it holds a newer change, and stays.
        assert store.removed(nodes.nodes["a"].store.conn) == {}  # added again: no longer removed
        back._loop.call_soon_threadsafe(back._receive, {"type": "removed", "source": "a", "dest": "c", "index": 3})
        time.sleep(0.2)
        assert back.status()["removed"] is False
    finally:
        nodes.close()


def test_a_member_removed_hears_so_from_a_member_once_the_change_commits(tmp_path: Path) -> None:
    """It is sent nothing more, so never applies the change: it stands for election, and a member answers."""
    nodes = Nodes(tmp_path)
    try:
        c = nodes.nodes[nodes.follower()]  # a leader that removes itself applies the change: see the next test
        assert c.status()["removed"] is False
        other = next(n for n in nodes.nodes.values() if n is not c)
        other.remove_member(c.node)
        assert store.removed(other.store.conn) == {c.node: other.status()["applied"]}
        eventually(lambda: c.status()["removed"], timeout=15)
        assert c.node in c.status()["members"]  # what its own log holds
        assert other.status()["removed"] is False
    finally:
        nodes.close()


def test_a_leader_that_removes_itself_knows_it_was_removed(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        leader.remove_member(leader.node)
        assert leader.status()["removed"] is True
    finally:
        nodes.close()


def test_the_last_member_cannot_be_removed(tmp_path: Path) -> None:
    [port] = free_ports(1)
    node = Cluster(node="a", peers={"a": f"127.0.0.1:{port}"}, data=tmp_path / "a")
    try:
        eventually(lambda: node.raft.role == "leader")
        with pytest.raises(ValueError, match="last member"):
            node.remove_member("a")
    finally:
        node.close()


def test_a_node_drops_a_vote_request_from_a_server_not_a_member() -> None:
    """A removed server that never heard so stands with ever higher terms: no member with a leader takes them up."""
    node = raft.Node(id="a", members=("a", "b"), term=3, leader="b")
    assert node.receive_request_vote(9, "c", 5, 5) == [] and node.term == 3
    [vote] = node.receive_request_vote(4, "b", 0, 0)
    assert vote["granted"] and node.term == 4
    # With no leader known, it takes one: a node that joins knows no members, and a member may be new to it.
    [vote] = raft.Node(id="d", members=()).receive_request_vote(1, "a", 0, 0)
    assert vote["granted"]
    # Nor does a node that joins, which knows no members, though it heard of a leader: it never stands, so it
    # would never forget it, and the cluster may need its vote.
    [vote] = raft.Node(id="d", members=(), term=1, leader="b").receive_request_vote(2, "a", 0, 0)
    assert vote["granted"]


def test_a_leader_that_removed_itself_stands_until_the_change_commits() -> None:
    """Of two, "a" removes itself and stops leading before "b" has the change. "b" still needs a's vote, which a
    gives no candidate with a shorter log: so a stands, and wins on b's vote alone, the only one that counts."""
    a = raft.Node(id="a", members=("a", "b"))
    [request] = a.timeout()
    [vote] = raft.Node(id="b", members=("a", "b")).receive_request_vote(1, "a", 0, 0)
    a.receive_vote(vote["term"], "b", vote["granted"])
    a.receive_appended(1, "b", True, 1)
    a.change_members("removes a", ("b",))
    a.step_down()
    assert a.commit_index == 1 and a.config == ("b",)
    [request] = a.timeout()
    assert request["dest"] == "b" and a.role == "candidate"
    a.receive_vote(2, "b", True)
    assert a.role == "leader"  # a leader not a member, whose change is yet to commit
    a.receive_appended(2, "b", True, 3)
    assert a.commit_index == 3 and a.role == "follower"  # committed: it leads no more, and stands no more
    assert not raft.may_stand(a.id, a.members, a.base_index, a.base_config, a.configs, a.commit_index)


# Followers.


def test_a_follower_gets_the_log_forwards_writes_and_never_counts(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        [port] = free_ports(1)
        f = join(nodes, "f", f"127.0.0.1:{port}")
        nodes.nodes["b"].dict("d")["before"] = 1
        nodes.nodes["a"].add_follower("f", f"127.0.0.1:{port}")
        eventually(lambda: f.dict("d").get("before") == 1)
        f.dict("d")["from the follower"] = 2  # forwarded to the leader, as from any node
        eventually(lambda: nodes.nodes["c"].dict("d").get("from the follower") == 2)
        assert all(nodes.nodes[n].status()["members"] == ["a", "b", "c"] for n in "abc")
        assert "f" not in f.status()["members"]
        assert nodes.nodes["a"].status()["followers"] == ["f"]
        # With two of the three members gone, the follower and the last member are no majority.
        leader = nodes.leader()
        for name in [n for n in "abc" if n != leader]:
            nodes.stop(name)
        with pytest.raises(Unavailable):
            nodes.nodes[leader].dict("d")["no majority"] = 3
        assert f.raft.role == "follower"  # it never stands
    finally:
        nodes.close()


def test_a_follower_made_a_member_counts_and_one_removed_gets_no_more(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        nodes.leader()
        ports = free_ports(2)
        f = join(nodes, "f", f"127.0.0.1:{ports[0]}")
        g = join(nodes, "g", f"127.0.0.1:{ports[1]}")
        nodes.nodes["a"].add_follower("f", f"127.0.0.1:{ports[0]}")
        nodes.nodes["a"].add_follower("g", f"127.0.0.1:{ports[1]}")
        nodes.nodes["a"].dict("d")["k"] = 1
        eventually(lambda: f.dict("d").get("k") == 1 and g.dict("d").get("k") == 1)
        nodes.nodes["a"].add_member("f", f"127.0.0.1:{ports[0]}")
        eventually(lambda: nodes.nodes["b"].status()["members"] == ["a", "b", "c", "f"])
        assert nodes.nodes["b"].status()["followers"] == ["g"]
        nodes.nodes["a"].remove_follower("g")
        eventually(lambda: nodes.nodes["b"].status()["followers"] == [])
        nodes.nodes["a"].dict("d")["after"] = 2
        eventually(lambda: f.dict("d").get("after") == 2)
        time.sleep(0.5)
        assert g.dict("d").get("after") is None  # sent nothing more
        with pytest.raises(ValueError, match="is a member"):
            nodes.nodes["a"].add_follower("f", f"127.0.0.1:{ports[0]}")
    finally:
        nodes.close()
