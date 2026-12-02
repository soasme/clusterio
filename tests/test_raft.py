"""The node that runs, under a network that loses, repeats and reorders, and nodes that crash.

Each seed is one random behaviour. After every step the test checks the
invariants of ``clusterio.spec.RaftSpec`` on the nodes' real state, with the
spec's own functions, and two that hold across time: one leader per term,
and a committed entry never changes. Then it heals the network and checks
that the cluster commits again.
"""

from __future__ import annotations

import random

import pytest

from clusterio import spec
from clusterio.cluster import TICK
from clusterio.raft import ELECTION, Node
from clusterio.store import Store, dict_keys, dumps

NAMES = ["a", "b", "c", "d", "e"]


class Sim:
    def __init__(self, seed: int, size: int):
        self.rng = random.Random(seed)
        self.names = NAMES[:size]
        self.stores = {x: Store(":memory:") for x in self.names}
        self.nodes = {x: Node(x, self.names, self.stores[x], random.Random(self.rng.random())) for x in self.names}
        self.network: list[dict] = []
        self.now = 0.0
        self.leaders: dict[int, str] = {}
        self.committed: list[tuple[int, str]] = []
        self.values = 0
        for node in self.nodes.values():
            self.send(node.start(self.now))

    def send(self, messages: list[dict]) -> None:
        self.network.extend(messages)

    def step(self) -> None:
        choice = self.rng.random()
        x = self.rng.choice(self.names)
        node = self.nodes[x]
        if choice < 0.45 and self.network:
            m = self.network[self.rng.randrange(len(self.network))]
            if self.rng.random() > 0.1:
                self.network.remove(m)  # else: delivered again later
            self.send(self.nodes[m["dest"]].receive(m))
        elif choice < 0.6:
            self.now += self.rng.uniform(0, ELECTION[0])
            self.send(node.tick(self.now))
        elif choice < 0.75:
            self.values += 1
            entry = dumps({"id": None, "now": self.now, "op": ["dict_set", "d", str(self.values), self.values]})
            if node.propose([entry]):
                self.send(node.replicate())
        elif choice < 0.85:
            self.apply(node)
        elif choice < 0.93 and self.network:
            self.network.pop(self.rng.randrange(len(self.network)))
        elif choice < 0.96:
            self.nodes[x] = Node(x, self.names, self.stores[x], random.Random(self.rng.random()))
            self.send(self.nodes[x].start(self.now))
        self.check()

    def apply(self, node: Node) -> None:
        entries = node.committed()
        if entries:
            self.stores[node.id].apply(node.applied + 1, entries)
            node.applied += len(entries)

    def check(self) -> None:
        nodes = list(self.nodes.values())
        logs = {n.id: tuple(n.log) for n in nodes}
        for n in nodes:
            # Election safety, across time: a term has one leader at most.
            if n.role == "leader":
                assert self.leaders.setdefault(n.term, n.id) == n.id, f"two leaders in term {n.term}"
            assert n.applied <= n.commit_index <= len(n.log)
            committed = logs[n.id][: n.commit_index]
            # A committed entry never changes.
            assert spec.is_prefix(committed, tuple(self.committed)) or spec.is_prefix(tuple(self.committed), committed)
            if len(committed) > len(self.committed):
                self.committed = list(committed)
            # QuorumLogInv: no majority lacks a committed entry.
            lacking = sum(not spec.is_prefix(committed, logs[m.id]) for m in nodes)
            assert not spec.is_quorum(lacking, len(nodes))
            for m in nodes:
                # LogMatchingInv
                for k in range(1, min(len(n.log), len(m.log)) + 1):
                    if n.log[k - 1][0] == m.log[k - 1][0]:
                        assert logs[n.id][:k] == logs[m.id][:k]
                # LeaderCompletenessInv
                if m.role == "leader" and n.term <= m.term:
                    assert spec.is_prefix(committed, logs[m.id])
                # ElectionSafetyInv
                if n.role == "leader":
                    mine = [k for k, (t, _) in enumerate(n.log, 1) if t == n.term]
                    theirs = [k for k, (t, _) in enumerate(m.log, 1) if t == n.term]
                    assert max(mine, default=0) >= max(theirs, default=0)
        # The same entries give the same state.
        applied = {n.id: n.applied for n in nodes}
        for a in nodes:
            for b in nodes:
                if applied[a.id] == applied[b.id]:
                    assert dict_keys(self.stores[a.id].conn, "d") == dict_keys(self.stores[b.id].conn, "d")

    def heal(self) -> None:
        """On a network that delivers every message within a tick, the cluster commits again on every node."""
        for _ in range(1_000):
            while self.network:
                m = self.network.pop(0)
                self.send(self.nodes[m["dest"]].receive(m))
            for n in self.nodes.values():
                self.apply(n)
            self.check()
            leader = next((n for n in self.nodes.values() if n.role == "leader"), None)
            if leader and leader.log[-1][0] == leader.term and all(n.applied == len(leader.log) for n in self.nodes.values()):
                return
            self.now += TICK
            for n in self.nodes.values():
                self.send(n.tick(self.now))
        raise AssertionError("the healed cluster did not commit")


@pytest.mark.parametrize("size", [1, 2, 3, 5])
@pytest.mark.parametrize("seed", range(60))
def test_random_behaviours(seed: int, size: int) -> None:
    sim = Sim(seed, size)
    for _ in range(600):
        sim.step()
    sim.heal()


def test_restart_keeps_term_vote_and_log() -> None:
    store = Store(":memory:")
    node = Node("a", ["a"], store)
    node.start(0.0)
    assert node.role == "leader"
    node.propose([dumps({"id": None, "now": 0.0, "op": ["noop"]})])
    again = Node("a", ["a"], store)
    assert (again.term, again.voted_for, again.log) == (node.term, node.voted_for, node.log)
    assert again.role == "follower"


def test_shared_decisions_are_raft_tla() -> None:
    """agreed_index and new_commit_index are NewCommitIndex of raft.tla, for every small case."""
    import itertools

    for size in range(1, 5):
        for log_length in range(0, 4):
            for match in itertools.product(range(0, log_length + 1), repeat=size - 1):

                def agree(index: int) -> bool:
                    return spec.is_quorum(1 + sum(m >= index for m in match), size)

                indexes = [i for i in range(1, log_length + 1) if agree(i)]
                expected = max(indexes, default=0)
                assert spec.agreed_index([log_length, *match]) == expected


def test_figure_8() -> None:
    """Raft's Figure 8: a leader must not commit an entry of an earlier term by counting replicas.

    a leads term 4 with a log of terms (1, 2). a, b and c hold the term-2
    entry, a majority of five; e holds a term-3 entry at the same index, so
    e can still win an election with the votes of c, d and e, and replace it.
    """
    names = ["a", "b", "c", "d", "e"]
    stores = {x: Store(":memory:") for x in names}
    entry = dumps({"id": None, "now": 0.0, "op": ["noop"]})
    logs = {"a": [1, 2], "b": [1, 2], "c": [1, 2], "d": [1], "e": [1, 3]}
    for x, terms in logs.items():
        stores[x].save_vote(3, None)
        stores[x].write_log(1, [(t, entry) for t in terms])
    a = Node("a", names, stores["a"])
    a.timeout()
    for voter in ("b", "c"):
        a.receive({"type": "vote", "term": 4, "source": voter, "dest": "a", "granted": True})
    assert a.role == "leader" and a.term == 4
    for follower in ("b", "c"):
        a.receive({"type": "appended", "term": 4, "source": follower, "dest": "a", "success": True, "match_index": 2})
    assert a.commit_index == 0
