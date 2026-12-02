"""A Raft node that does no I/O.

Each method is an action of ``clusterio.spec.RaftSpec`` taken by this node,
and makes its decisions with the spec's functions. A method takes a message
or the time and returns the messages to send; the caller moves them.

The node departs from the spec in three ways, each one a sequence of spec
steps or a choice the spec leaves open:

- An append-entries message carries up to ``BATCH`` entries, handled as
  that many one-entry messages in a row.
- Time decides when a follower times out, when a leader sends heartbeats,
  and when a leader that has not heard from a majority steps down.
- A restarted node's commit index starts at the last index it applied,
  which was committed, instead of 0.
"""

from __future__ import annotations

import random
from collections.abc import Sequence
from typing import Any, Literal

from . import spec
from .store import Store, dumps

Message = dict[str, Any]
Role = Literal["follower", "candidate", "leader"]

HEARTBEAT = 0.05
ELECTION = (0.15, 0.3)
BATCH = 256


class Node:
    def __init__(self, id: str, members: Sequence[str], store: Store, rng: random.Random | None = None):
        assert id in members
        self.id = id
        self.peers = [m for m in members if m != id]
        self.size = len(members)
        self.store = store
        self.rng = rng or random.Random()
        self.term: int = store.meta("term", 1)
        self.voted_for: str | None = store.meta("voted_for")
        self.log: list[tuple[int, str]] = store.entries()
        self.applied: int = store.meta("applied", 0)
        self.commit_index = self.applied
        self.role: Role = "follower"
        self.leader: str | None = None
        self.votes: set[str] = set()
        self.next_index: dict[str, int] = {}
        self.match_index: dict[str, int] = {}
        self.waiting: set[str] = set()  # peers with an append-entries message unanswered
        self.heard: dict[str, float] = {}  # when each peer last answered this leader
        self.now = 0.0
        self.election_due = 0.0
        self.heartbeat_due = 0.0

    # Time.

    def start(self, now: float) -> list[Message]:
        self.now = now
        self._reset_election()
        return self.timeout() if self.size == 1 else []

    def tick(self, now: float) -> list[Message]:
        self.now = now
        if self.role != "leader":
            return self.timeout() if now >= self.election_due else []
        if not spec.is_quorum(1 + sum(now - self.heard[p] < ELECTION[1] for p in self.peers), self.size):
            self.leader_step_down()
            return []
        if now >= self.heartbeat_due:
            self.waiting.clear()
            return self.replicate()
        return []

    def _reset_election(self) -> None:
        self.election_due = self.now + self.rng.uniform(*ELECTION)

    # Actions.

    def timeout(self) -> list[Message]:
        self.role = "candidate"
        self.term += 1
        self.voted_for = self.id
        self.store.save_vote(self.term, self.voted_for)
        self.votes = {self.id}
        self.leader = None
        self._reset_election()
        if spec.is_quorum(len(self.votes), self.size):
            return self.become_leader()
        return [
            self._message(p, "request_vote", last_log_term=self.last_term(), last_log_index=len(self.log))
            for p in self.peers
        ]

    def become_leader(self) -> list[Message]:
        self.role = "leader"
        self.leader = self.id
        self.next_index = {p: len(self.log) + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.heard = {p: self.now for p in self.peers}
        self.waiting.clear()
        # A no-op of this term lets the leader commit the entries of earlier terms.
        self.propose([dumps({"id": None, "now": self.now, "op": ["noop"]})])
        return self.replicate()

    def propose(self, entries: list[str]) -> bool:
        """ClientRequest: append entries if this node leads. ``replicate`` sends them."""
        if self.role != "leader":
            return False
        new = [(self.term, e) for e in entries]
        self.store.write_log(len(self.log) + 1, new)
        self.log.extend(new)
        self.advance_commit_index()
        return True

    def replicate(self) -> list[Message]:
        """AppendEntries to every peer not waiting on an answer."""
        self.heartbeat_due = self.now + HEARTBEAT
        out = [self.append_entries(p) for p in self.peers if p not in self.waiting]
        self.waiting.update(m["dest"] for m in out)
        return out

    def append_entries(self, peer: str) -> Message:
        nxt = self.next_index[peer]
        entries = self.log[nxt - 1 : nxt - 1 + BATCH]
        return self._message(
            peer,
            "append_entries",
            prev_log_index=nxt - 1,
            prev_log_term=max(self.term_at(nxt - 1), 0),
            commit_index=min(self.commit_index, nxt - 1 + len(entries)),
            entries=entries,
        )

    def advance_commit_index(self) -> None:
        agreed = spec.agreed_index([len(self.log), *self.match_index.values()])
        self.commit_index = spec.new_commit_index(agreed, self.term_at(agreed), self.term, self.commit_index)

    def leader_step_down(self) -> None:
        self.role = "follower"
        self.leader = None
        self._reset_election()

    # Receive.

    def receive(self, m: Message) -> list[Message]:
        if m["term"] > self.term:
            self.update_term(m["term"])
        handler = getattr(self, "handle_" + m["type"])
        return handler(m)  # type: ignore[no-any-return]

    def update_term(self, term: int) -> None:
        self.term = term
        self.role = "follower"
        self.voted_for = None
        self.leader = None
        self.store.save_vote(self.term, self.voted_for)

    def handle_request_vote(self, m: Message) -> list[Message]:
        log_ok = spec.log_up_to_date(m["last_log_term"], m["last_log_index"], self.last_term(), len(self.log))
        granted = spec.grant_vote(m["term"], self.term, log_ok, self.voted_for in (None, m["source"]))
        if granted and self.voted_for != m["source"]:
            self.voted_for = m["source"]
            self.store.save_vote(self.term, self.voted_for)
        if granted:
            self._reset_election()
        return [self._message(m["source"], "vote", granted=granted)]

    def handle_vote(self, m: Message) -> list[Message]:
        if m["term"] != self.term:
            return []
        if m["granted"]:
            self.votes.add(m["source"])
        if self.role == "candidate" and spec.is_quorum(len(self.votes), self.size):
            return self.become_leader()
        return []

    def handle_append_entries(self, m: Message) -> list[Message]:
        prev = m["prev_log_index"]
        if m["term"] == self.term and self.role == "candidate":
            self.role = "follower"
        rejects = m["term"] < self.term or (
            self.role != "leader" and not spec.append_log_ok(prev, m["prev_log_term"], self.term_at(prev))
        )
        if m["term"] == self.term and self.role != "leader":
            self.leader = m["source"]
            self._reset_election()
        if rejects:
            return [self._message(m["source"], "appended", success=False, match_index=0)]
        if self.role == "leader":
            return []
        entries: list[tuple[int, str]] = [(t, e) for t, e in m["entries"]]
        for k, (term, _) in enumerate(entries):
            at = prev + k
            if spec.must_write(len(self.log), at, self.term_at(at + 1), term):
                tail = entries[k:]
                self.store.write_log(at + 1, tail)
                del self.log[at:]
                self.log.extend(tail)
                break
        if m["commit_index"] > self.commit_index:
            self.commit_index = m["commit_index"]
        return [self._message(m["source"], "appended", success=True, match_index=prev + len(entries))]

    def handle_appended(self, m: Message) -> list[Message]:
        peer = m["source"]
        if m["term"] != self.term or self.role != "leader":
            return []
        self.waiting.discard(peer)
        self.heard[peer] = self.now
        if m["success"]:
            if m["match_index"] > self.match_index[peer]:
                self.next_index[peer] = m["match_index"] + 1
                self.match_index[peer] = m["match_index"]
                committed = self.commit_index
                self.advance_commit_index()
                if self.commit_index > committed:
                    return self.replicate()  # tell the followers now, not at the next heartbeat
        else:
            self.next_index[peer] = spec.next_index_after_reject(self.next_index[peer], self.match_index[peer])
        if not m["success"] or self.next_index[peer] <= len(self.log):
            self.waiting.add(peer)
            return [self.append_entries(peer)]
        return []

    # Helpers.

    def last_term(self) -> int:
        return self.log[-1][0] if self.log else 0

    def term_at(self, index: int) -> int:
        """The term of the entry at ``index`` (from 1), or -1 if there is none."""
        return self.log[index - 1][0] if 1 <= index <= len(self.log) else -1

    def committed(self) -> list[str]:
        """Entries committed but not applied; the caller applies them and moves ``applied``."""
        return [e for _, e in self.log[self.applied : self.commit_index]]

    def _message(self, dest: str, type: str, **fields: Any) -> Message:
        return {"type": type, "term": self.term, "source": self.id, "dest": dest, **fields}
