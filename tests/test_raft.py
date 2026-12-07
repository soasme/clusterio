"""The node that runs, under a network that loses, repeats and reorders, and nodes that crash.

Each seed is one random behaviour. After every step the test checks the
five safety properties ``clusterio.raft.RaftSpec`` states (Election Safety,
Leader Append-Only, Log Matching, Leader Completeness and State Machine
Safety) on the nodes' real state, keeping the history they speak of. Then
it heals the network and checks that the cluster commits again. Some runs
add members as they go: nodes that start out of the cluster, and join it; some remove them too; and some
have learners, which get the log and never count.
"""

from __future__ import annotations

import random
from typing import Any

import pytest
from clauses import Clauses, snapshot

from clusterio import raft
from clusterio.cluster import TICK
from clusterio.replica import ELECTION, Replica
from clusterio.store import Store, dumps

NODE = Clauses(raft.Node)  # the clauses declared on the node, checked on running ones

NAMES = ["a", "b", "c", "d", "e"]


class Sim:
    def __init__(self, seed: int, size: int, joining: int = 0, removing: bool = False, learners: int = 0):
        """``size`` first members, ``joining`` nodes more that the members may add, members removed if
        ``removing``, and ``learners`` nodes more that every node names learners, as the data would."""
        self.rng = random.Random(seed)
        self.first = NAMES[:size]
        self.removing = removing
        self.learners = tuple(NAMES[size + joining : size + joining + learners])
        self.names = NAMES[: size + joining + learners]
        self.stores = {x: Store(":memory:") for x in self.names}
        for x in self.names:
            self.stores[x].claim(x, {n: f"{n}:1" for n in self.first}, "sim", joining=x not in self.first)
        self.nodes = {x: self.replica(x) for x in self.names}
        self.network: list[dict] = []
        self.now = 0.0
        self.leaders: dict[int, str] = {}
        self.leader_logs: dict[str, tuple[int, int, list[int], list[str]] | None] = {}
        self.committed: dict[int, tuple[tuple[int, str], int]] = {}  # index: (entry, term it was seen committed in)
        self.seen_commit: dict[str, int] = {}
        self.before: dict[str, raft.Node | None] = dict.fromkeys(self.names)  # each node's state before the step
        self.values = 0
        for node in self.nodes.values():
            self.send(node.start(self.now))
            self.send(node.set_learners(self.learners))

    def replica(self, x: str) -> Replica:
        return Replica(x, self.first if x in self.first else [], self.stores[x], random.Random(self.rng.random()))

    def change(self, node: Replica) -> list[str] | None:
        """A change of members, from what ``node`` knows, which may be stale: a leader refuses one that is not."""
        candidates = [n for n in self.names if n not in node.members and n not in self.learners]
        if self.removing and len(node.members) > 1 and (not candidates or self.rng.random() < 0.5):
            # Itself, often: a leader that removes itself leads on until the change commits.
            gone = node.id if node.id in node.members and self.rng.random() < 0.4 else self.rng.choice(node.members)
            return [n for n in node.members if n != gone]
        return [*node.members, self.rng.choice(candidates)] if candidates else None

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
            changed = self.change(node) if self.rng.random() < 0.3 else None
            if changed:
                entry = dumps({"id": None, "now": self.now, "op": ["members", {n: f"{n}:1" for n in changed}]})
            self.send(node.propose([entry]) or [])
        elif choice < 0.85:
            self.apply(node)
        elif choice < 0.93 and self.network:
            self.network.pop(self.rng.randrange(len(self.network)))
        elif choice < 0.96:
            self.nodes[x] = self.replica(x)
            self.before[x] = None  # a restart is not a step of the node
            self.send(self.nodes[x].start(self.now))
            self.send(self.nodes[x].set_learners(self.learners))
        self.make_snapshots()
        self.check()

    def apply(self, node: Replica) -> None:
        entries = node.committed()
        if entries:
            self.stores[node.id].apply(node.applied + 1, entries)
            node.applied += len(entries)
            node.compact()

    def make_snapshots(self) -> None:
        """What a node's thread does: make a snapshot for the peers that want one, here at once."""
        for node in self.nodes.values():
            if node.wanted:
                self.send(node.snapshot_made(node.make_snapshot()))

    def check(self) -> None:
        """The clauses of raft.Node and the five safety properties of the Raft paper's Figure 3, on the nodes' real state.

        A node's log starts after its snapshot, at ``base_index + 1``: the properties speak of the entries each keeps.
        """
        nodes = list(self.nodes.values())

        def entry(n: Replica, k: int) -> tuple[int, str]:
            return n.log[k - n.base_index - 1]

        for n in nodes:
            # The clauses declared on raft.Node, on the running node.
            NODE.check(self.before[n.id], n.node)
            self.before[n.id] = snapshot(n.node)
            # What the node stored is what it decided, so a restart resumes it.
            store = self.stores[n.id]
            assert store.entries() == n.log and store.base() == (n.base_index, n.node.base_term)
            assert (store.meta("term", 0), store.meta("voted_for")) == (n.term, n.voted_for)
            assert n.base_index <= n.applied <= n.commit_index <= n.last_index
            if n.role == "leader":
                # Election Safety: at most one leader is elected in a term.
                assert self.leaders.setdefault(n.term, n.id) == n.id, f"two leaders in term {n.term}"
                # Leader Append-Only: a leader only appends to its log.
                before = self.leader_logs.get(n.id)
                if before and before[0] == n.term:
                    assert raft.same_entries(*before[1:], n.base_index, n.node.terms, n.node.values)
            self.leader_logs[n.id] = (
                (n.term, n.base_index, list(n.node.terms), list(n.node.values)) if n.role == "leader" else None
            )
            # Record what each node counts as committed, and in which term; a snapshot's entries, others recorded.
            for k in range(max(self.seen_commit.get(n.id, 0), n.base_index) + 1, n.commit_index + 1):
                # State Machine Safety: one entry per index, whoever applies it.
                assert self.committed.setdefault(k, (entry(n, k), n.term))[0] == entry(n, k)
            self.seen_commit[n.id] = n.commit_index
        for n in nodes:
            for m in nodes:
                # Log Matching: an entry with the same index and term means the same log up to it, as both keep it.
                first = max(n.base_index, m.base_index) + 1
                for k in range(first, min(n.last_index, m.last_index) + 1):
                    if entry(n, k)[0] == entry(m, k)[0]:
                        assert all(entry(n, j) == entry(m, j) for j in range(first, k + 1))
            # Leader Completeness: a leader holds every entry committed in an earlier term, or a snapshot past it.
            if n.role == "leader":
                for k, (e, term) in self.committed.items():
                    if term < n.term and k > n.base_index:
                        assert k <= n.last_index and entry(n, k) == e
        # The same entries give the same state, however a node came by them: applied, or a snapshot.
        applied = {n.id: n.applied for n in nodes}
        for a in nodes:
            for b in nodes:
                if applied[a.id] == applied[b.id]:
                    assert state(self.stores[a.id]) == state(self.stores[b.id])

    def check_states(self) -> None:
        """Each node's state is what applying the committed entries in order, from the first, gives."""
        reference = Store(":memory:")
        reference.claim("x", {n: f"{n}:1" for n in self.first}, "sim")
        done = 0
        for n in sorted(self.nodes.values(), key=lambda n: n.applied):
            entries = [self.committed[k][0][1] for k in range(done + 1, n.applied + 1)]
            if entries:
                reference.apply(done + 1, entries)
                done = n.applied
            assert state(self.stores[n.id]) == state(reference), f"{n.id} at {n.applied}"

    def heal(self) -> None:
        """On a network that delivers every message within a tick, the cluster commits again on every node."""
        for _ in range(1_000):
            while self.network:
                m = self.network.pop(0)
                self.send(self.nodes[m["dest"]].receive(m))
                self.make_snapshots()
                self.check()  # before entries are compacted away, so every commit is seen
            for n in self.nodes.values():
                self.apply(n)
                self.make_snapshots()
                self.check()
            leader = next((n for n in self.nodes.values() if n.role == "leader"), None)
            if (
                leader
                and term_of_last(leader) == leader.term
                and all(
                    n.applied == leader.last_index
                    for n in self.nodes.values()
                    if n.id in leader.members or n.id in self.learners
                )
            ):
                self.check_states()
                return
            self.now += TICK
            for n in self.nodes.values():
                self.send(n.tick(self.now))
        raise AssertionError("the healed cluster did not commit")


def term_of_last(n: Replica) -> int:
    return raft.term_at(n.base_index, n.node.base_term, n.node.terms, n.last_index)


def state(s: Store) -> list[Any]:
    return [s.conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall() for t in ("dicts", "lists", "files")]


@pytest.mark.parametrize("size", [1, 2, 3, 5])
@pytest.mark.parametrize("seed", range(60))
def test_random_behaviours(seed: int, size: int) -> None:
    sim = Sim(seed, size)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.fixture
def compacting(monkeypatch: pytest.MonkeyPatch) -> None:
    """Compact after every few entries, and send snapshots in small chunks, so a run does both often."""
    from clusterio import replica

    monkeypatch.setattr(replica, "COMPACT_AFTER", 3)
    monkeypatch.setattr(replica, "COMPACT_KEEP", 1)
    monkeypatch.setattr(replica, "CHUNK", 4096)


@pytest.mark.parametrize("size", [2, 3, 5])
@pytest.mark.parametrize("seed", range(40))
def test_random_behaviours_with_compaction_and_snapshots(seed: int, size: int, compacting: None) -> None:
    sim = Sim(1000 + seed, size)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.mark.parametrize("size", [1, 2, 3])
@pytest.mark.parametrize("seed", range(40))
def test_random_behaviours_adding_members(seed: int, size: int) -> None:
    sim = Sim(2000 + seed, size, joining=2)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.mark.parametrize("size", [1, 3])
@pytest.mark.parametrize("seed", range(20))
def test_random_behaviours_adding_members_with_snapshots(seed: int, size: int, compacting: None) -> None:
    sim = Sim(3000 + seed, size, joining=2)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.mark.parametrize("size", [2, 3])
@pytest.mark.parametrize("seed", range(40))
def test_random_behaviours_changing_members(seed: int, size: int) -> None:
    sim = Sim(4000 + seed, size, joining=1, removing=True)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.mark.parametrize("seed", range(20))
def test_random_behaviours_changing_members_with_snapshots(seed: int, compacting: None) -> None:
    sim = Sim(5000 + seed, 3, joining=1, removing=True)
    for _ in range(600):
        sim.step()
    sim.heal()


@pytest.mark.parametrize("size", [1, 2, 3])
@pytest.mark.parametrize("seed", range(30))
def test_random_behaviours_with_learners(seed: int, size: int) -> None:
    sim = Sim(6000 + seed, size, joining=1, removing=True, learners=1)
    for _ in range(600):
        sim.step()
    sim.heal()


def test_runs_that_remove_members_remove_them() -> None:
    """The runs above are not vacuous: most remove a member, and leaders remove themselves and lead on outside
    their configuration. That such a leader steps down once the change commits, which a newer term overtakes in
    these runs, ``tests/test_members.py`` and the node's models check."""
    shrunk = led_outside = 0
    for seed in range(20):
        sim = Sim(4000 + seed, 3, joining=1, removing=True)
        outside = False
        for _ in range(600):
            sim.step()
            outside = outside or any(n.role == "leader" and n.id not in n.members for n in sim.nodes.values())
        sim.heal()
        shrunk += min(len(n.members) for n in sim.nodes.values()) < 3
        led_outside += outside
    assert shrunk >= 10 and led_outside >= 3, (shrunk, led_outside)


def test_runs_that_add_members_add_them() -> None:
    """The runs above are not vacuous: most add a member, and some both."""
    grown = []
    for seed in range(20):
        sim = Sim(2000 + seed, 2, joining=2)
        for _ in range(600):
            sim.step()
        sim.heal()
        grown.append(max(len(n.members) for n in sim.nodes.values()))
    assert grown.count(4) >= 5 and grown.count(2) <= 5, grown


def test_restart_keeps_term_vote_and_log() -> None:
    store = Store(":memory:")
    node = Replica("a", ["a"], store)
    node.start(0.0)
    assert node.role == "leader"
    node.propose([dumps({"id": None, "now": 0.0, "op": ["noop"]})])
    again = Replica("a", ["a"], store)
    assert (again.term, again.voted_for, again.log) == (node.term, node.voted_for, node.log)
    assert again.role == "follower"


def test_agreed_index_is_the_papers_commit_rule() -> None:
    """agreed_index is the highest N that a majority of matchIndex[i] >= N, for every small case (Figure 2)."""
    import itertools

    for size in range(1, 5):
        for log_length in range(0, 4):
            for match in itertools.product(range(0, log_length + 1), repeat=size - 1):
                indexes = [i for i in range(1, log_length + 1) if raft.is_quorum(1 + sum(m >= i for m in match), size)]
                expected = max(indexes, default=0)
                assert raft.agreed_index([log_length, *match]) == expected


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
    a = Replica("a", names, stores["a"])
    a.timeout()
    for voter in ("b", "c"):
        a.receive({"type": "pre_vote", "term": 4, "source": voter, "dest": "a", "granted": True})
    for voter in ("b", "c"):
        a.receive({"type": "vote", "term": 4, "source": voter, "dest": "a", "granted": True})
    assert a.role == "leader" and a.term == 4
    for follower in ("b", "c"):
        a.receive({"type": "appended", "term": 4, "source": follower, "dest": "a", "success": True, "match_index": 2})
    assert a.commit_index == 0


def test_a_follower_commits_only_what_it_matched() -> None:
    """A follower whose log has a stale tail commits no further than the entries the leader sent.

    The leader sends one entry (as when its log runs past one batch) and a
    commit index of 3; the follower's entries 2 and 3 are from a term the
    leader never saw, so committing them would apply entries no majority holds.
    """
    names = ["a", "b", "c"]
    store = Store(":memory:")
    entry = dumps({"id": None, "now": 0.0, "op": ["noop"]})
    store.save_vote(2, None)
    store.write_log(1, [(1, entry), (2, entry), (2, entry)])
    b = Replica("b", names, store)
    b.receive(
        {
            "type": "append_entries",
            "term": 3,
            "source": "a",
            "dest": "b",
            "prev_log_index": 0,
            "prev_log_term": 0,
            "leader_commit": 3,
            "entry_terms": [1],
            "entry_values": [entry],
        }
    )
    assert b.commit_index == 1


@pytest.mark.parametrize("follower_terms", [[1] * 10, [1] * 10 + [2] * 500, [1] * 1500])
def test_a_lagging_follower_catches_up_in_few_round_trips(follower_terms: list[int]) -> None:
    """Behind by 1500 entries, or holding 500 of a term the leader never saw: a handful of round trips, not one per entry."""
    names = ["a", "b"]
    stores = {x: Store(":memory:") for x in names}
    stores["a"].save_vote(3, None)
    stores["a"].write_log(1, [(1, "x")] * 10 + [(3, "y")] * 1500)
    stores["b"].save_vote(3, None)
    stores["b"].write_log(1, [(t, "x" if t == 1 else "z") for t in follower_terms])
    a, b = Replica("a", names, stores["a"]), Replica("b", names, stores["b"])
    network = a.timeout()
    deliveries = 0  # one way; a round trip is two
    while network:
        deliveries += 1
        assert deliveries < 40, "catching up one entry at a time"  # an election, a few backups, six batches of 256
        network = [r for m in network for r in (b if m["dest"] == "b" else a).receive(m)]
    assert b.log == a.log and a.commit_index == len(a.log)


def test_a_follower_behind_by_large_entries_catches_up_in_frames_that_fit(monkeypatch: pytest.MonkeyPatch) -> None:
    """Twenty entries of 1000 bytes, at most 2500 bytes a message: each message carries what fits, and they all arrive."""
    from clusterio import replica

    monkeypatch.setattr(replica, "BATCH_BYTES", 2500)
    names = ["a", "b"]
    stores = {x: Store(":memory:") for x in names}
    stores["a"].save_vote(3, None)
    stores["a"].write_log(1, [(3, "v" * 1000)] * 20)
    stores["b"].save_vote(3, None)
    a, b = Replica("a", names, stores["a"]), Replica("b", names, stores["b"])
    network = a.timeout()
    while network:
        for m in network:
            if m["type"] == "append_entries":
                assert sum(len(v) for v in m["entry_values"]) <= 2500 or len(m["entry_values"]) == 1
        network = [r for m in network for r in (b if m["dest"] == "b" else a).receive(m)]
    assert b.log == a.log


def test_one_entry_larger_than_the_batch_still_goes(monkeypatch: pytest.MonkeyPatch) -> None:
    from clusterio import replica

    monkeypatch.setattr(replica, "BATCH_BYTES", 10)
    m = {"type": "append_entries", "entry_terms": [1, 1], "entry_values": ["x" * 50, "y"]}
    assert replica.fit(m)["entry_values"] == ["x" * 50]
