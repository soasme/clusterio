"""A Raft node with its disk and its clock.

``clusterio.raft.Node`` decides and does nothing else. A ``Replica`` gives
it what the model checker leaves out: it loads the node from the store,
stores what the node decides before anything the node said is sent,
delivers messages to the node's actions, and keeps time, calling
``timeout``, ``heartbeat`` and ``step_down`` when theirs comes.
"""

from __future__ import annotations

import logging
import random
from collections.abc import Sequence
from typing import Any

from . import raft
from .raft import NONE, Message, Node
from .store import Store, is_utf8, utf8_size

HEARTBEAT = 0.05
BATCH_BYTES = 64 * 2**20  # entries in one append-entries message, at most, unless one entry is larger
ELECTION = (0.15, 0.3)

log = logging.getLogger("clusterio")

# The fields of each message a node receives, and their types; a count is an int of at least 0.
FIELDS: dict[str, dict[str, type]] = {
    "request_vote": {"term": int, "source": str, "last_log_term": int, "last_log_index": int},
    "vote": {"term": int, "source": str, "granted": bool},
    "append_entries": {
        "term": int,
        "source": str,
        "prev_log_index": int,
        "prev_log_term": int,
        "leader_commit": int,
        "entry_terms": list,
        "entry_values": list,
    },
    "appended": {"term": int, "source": str, "success": bool, "match_index": int},
}


class Replica:
    def __init__(self, id: str, members: Sequence[str], store: Store, rng: random.Random | None = None):
        assert id in members
        self.store = store
        self.rng = rng or random.Random()
        log = store.entries()
        self.applied: int = store.meta("applied", 0)
        self.node = Node(
            id=id,
            peers=tuple(m for m in members if m != id),
            term=store.meta("term", 0),
            voted_for=store.meta("voted_for") or NONE,
            terms=[t for t, _ in log],
            values=[v for _, v in log],
            commit_index=self.applied,  # what it applied was committed
        )
        self._stored_vote = (self.node.term, self.node.voted_for)
        self._stored_terms = list(self.node.terms)
        self._stored_commit = self.node.commit_index  # entries up to here are stored and never change
        self.heard: dict[str, float] = {}  # when each peer last answered this leader
        self.now = 0.0
        self.election_due = 0.0
        self.heartbeat_due = 0.0

    # What the node is.

    @property
    def id(self) -> str:
        return self.node.id

    @property
    def term(self) -> int:
        return self.node.term

    @property
    def role(self) -> raft.Role:
        return self.node.role

    @property
    def leader(self) -> str | None:
        return self.node.leader or None

    @property
    def voted_for(self) -> str | None:
        return self.node.voted_for or None

    @property
    def commit_index(self) -> int:
        return self.node.commit_index

    @property
    def log(self) -> list[tuple[int, str]]:
        return list(zip(self.node.terms, self.node.values, strict=True))

    def committed(self) -> list[str]:
        """Entries committed but not applied; the caller applies them and moves ``applied``."""
        return self.node.values[self.applied : self.node.commit_index]

    # Time.

    def start(self, now: float) -> list[Message]:
        self.now = now
        self._reset_election()
        return self.timeout() if not self.node.peers else []

    def tick(self, now: float) -> list[Message]:
        self.now = now
        if self.node.role != "leader":
            return self.timeout() if now >= self.election_due else []
        heard = 1 + sum(now - self.heard[p] < ELECTION[1] for p in self.node.peers)
        if not raft.is_quorum(heard, len(self.node.peers) + 1):
            self.node.step_down()
            self._reset_election()
            return []
        return self.heartbeat() if now >= self.heartbeat_due else []

    def heartbeat(self) -> list[Message]:
        """Append-entries to every peer, if this node leads."""
        return self._step(self.node.heartbeat()) if self.node.role == "leader" else []

    def propose(self, values: list[str]) -> list[Message] | None:
        """Append values to the log and send them, if this node leads; None if it does not."""
        if self.node.role != "leader":
            return None
        return self._step(self.node.propose(values))

    # Messages.

    def accepts(self, m: object) -> bool:
        """Whether ``m`` is a message the node's actions take: what their ``Requires`` say, checked here.

        A message that is not is dropped, which Raft allows of any message.
        """
        if not isinstance(m, dict) or m.get("type") not in FIELDS or m.get("dest") != self.node.id:
            return False
        for name, kind in FIELDS[m["type"]].items():
            value = m.get(name)
            if kind is int and (type(value) is not int or value < 0):
                return False
            if kind is not int and type(value) is not kind:
                return False
        node = self.node
        if m["source"] not in node.peers:
            return False
        if m["type"] == "appended":
            return m["match_index"] <= len(node.terms) or m["term"] != node.term  # a stale answer is ignored anyway
        if m["type"] == "append_entries":
            terms, values = m["entry_terms"], m["entry_values"]
            if not all(type(t) is int for t in terms) or not all(type(v) is str and is_utf8(v) for v in values):
                return False
            if not raft.well_formed(m["term"], m["prev_log_index"], m["prev_log_term"], terms, values):
                return False
            if m["term"] >= node.term and not raft.keeps_committed(
                node.terms, node.commit_index, m["prev_log_index"], terms
            ):
                # No leader sends this: Raft is broken somewhere. Refuse it rather than lose a committed entry.
                log.error("node %s refused entries from %s that contradict its committed log", node.id, m["source"])
                return False
        return True

    def receive(self, m: dict[str, Any]) -> list[Message]:
        """Deliver ``m`` to the node's action for its type; a message the node does not accept is dropped."""
        if not self.accepts(m):
            return []
        node = self.node
        kind = m["type"]
        if kind == "request_vote":
            out = node.receive_request_vote(m["term"], m["source"], m["last_log_term"], m["last_log_index"])
            if out[0]["granted"]:
                self._reset_election()
        elif kind == "vote":
            out = node.receive_vote(m["term"], m["source"], m["granted"])
        elif kind == "append_entries":
            out = node.receive_append_entries(
                m["term"],
                m["source"],
                m["prev_log_index"],
                m["prev_log_term"],
                m["leader_commit"],
                m["entry_terms"],
                m["entry_values"],
            )
            if m["term"] == node.term and node.leader == m["source"]:
                self._reset_election()
        elif kind == "appended":
            out = node.receive_appended(m["term"], m["source"], m["success"], m["match_index"])
            if m["term"] == node.term:
                self.heard[m["source"]] = self.now
        else:  # accepts() let no other type through
            raise AssertionError(kind)
        return self._step(out)

    # Helpers.

    def timeout(self) -> list[Message]:
        """Start an election now."""
        self._reset_election()
        return self._step(self.node.timeout())

    def _reset_election(self) -> None:
        self.election_due = self.now + self.rng.uniform(*ELECTION)

    def _step(self, out: list[Message]) -> list[Message]:
        """Store what the node decided, then hand over what it sends."""
        node = self.node
        if (node.term, node.voted_for) != self._stored_vote:
            self.store.save_vote(node.term, node.voted_for or None)
            self._stored_vote = (node.term, node.voted_for)
        # Entries committed before this step never change; compare the rest. Same index and term, same entry.
        stored = self._stored_terms
        k = min(self._stored_commit, len(stored), len(node.terms))
        while k < len(stored) and k < len(node.terms) and stored[k] == node.terms[k]:
            k += 1
        if k < len(stored) or k < len(node.terms):
            self.store.write_log(k + 1, list(zip(node.terms[k:], node.values[k:], strict=True)))
            del stored[k:]
            stored.extend(node.terms[k:])
        self._stored_commit = node.commit_index
        if node.role == "leader" and not self.heard.keys() >= set(node.peers):
            self.heard = {p: self.now for p in node.peers}  # a new leader
        if node.role != "leader":
            self.heard = {}
        if any(m["type"] == "append_entries" for m in out):
            self.heartbeat_due = self.now + HEARTBEAT
        return [fit(m) for m in out]


def fit(m: Message) -> Message:
    """An append-entries message with only as many entries as fit BATCH_BYTES, and always one.

    Sending fewer entries than the node chose is safe: the leader moves its
    next index only by the answer, and a follower commits only what it
    received. It keeps every frame under the network's limit, even escaped.
    """
    if m["type"] != "append_entries":
        return m
    values = m["entry_values"]
    assert isinstance(values, list)
    size, n = 0, 0
    for v in values:
        size += utf8_size(v) if isinstance(v, str) else len(str(v))
        if n and size > BATCH_BYTES:
            break
        n += 1
    if n == len(values):
        return m
    terms = m["entry_terms"]
    assert isinstance(terms, list)
    return {**m, "entry_terms": terms[:n], "entry_values": values[:n]}
