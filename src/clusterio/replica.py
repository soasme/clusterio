"""A Raft node with its disk and its clock.

``clusterio.raft.Node`` decides and does nothing else. A ``Replica`` gives
it what the model checker leaves out: it loads the node from the store,
stores what the node decides before anything the node said is sent,
delivers messages to the node's actions, and keeps time, calling
``timeout``, ``heartbeat`` and ``step_down`` when theirs comes.
"""

from __future__ import annotations

import base64
import binascii
import contextlib
import logging
import os
import random
import secrets
import tempfile
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import Any

from . import protocols, raft
from .raft import NONE, Message, Node
from .store import Store, config_of, is_utf8, snapshot_config, snapshot_point, utf8_size

HEARTBEAT = 0.05
BATCH_BYTES = 64 * 2**20  # entries in one append-entries message, at most, unless one entry is larger
ELECTION = (0.15, 0.3)
COMPACT_AFTER = 10_000  # applied entries in the log before it is compacted
COMPACT_KEEP = 1_000  # of them, the last kept, for followers a little behind, which a snapshot would cost more
CHUNK = 2**20  # bytes of a snapshot in one message
RESEND = 0.5  # seconds without an answer before a snapshot's chunk is sent again

log = logging.getLogger("clusterio")

# The fields of each message a node receives, and their types; a count is an int of at least 0.
FIELDS: dict[str, dict[str, type]] = {
    "request_pre_vote": {"term": int, "source": str, "last_log_term": int, "last_log_index": int},
    "pre_vote": {"term": int, "source": str, "granted": bool},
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
    "snapshot_chunk": {
        "term": int,
        "source": str,
        "index": int,
        "last_term": int,
        "name": str,
        "offset": int,
        "size": int,
        "data": str,
    },
    "snapshot_ack": {"term": int, "source": str, "name": str, "received": int},
}


@dataclass
class Snapshot:
    """A file holding the state machine as of ``index``, whose entry is of ``term``.

    Two files of the same index may differ, as the log and the vote are copied too, so each has a ``name`` of its
    own, which its chunks carry: a follower never splices two (``protocols.SnapshotSpec``).
    """

    path: str
    index: int
    term: int
    size: int
    name: str


@dataclass
class Transfer:
    """A snapshot a leader is sending a peer, ``offset`` bytes of it acknowledged."""

    term: int
    snapshot: Snapshot
    offset: int = 0
    sent: float = float("-inf")  # when the chunk at ``offset`` was last sent


@dataclass
class Incoming:
    """A snapshot a follower is receiving, into ``path``."""

    source: str
    term: int
    index: int
    last_term: int
    name: str
    size: int
    path: str
    received: int = 0


def names(value: str) -> raft.Members:
    """The members an entry's value names, if it is a configuration; ``()`` if it is not."""
    config = config_of(value)
    return tuple(sorted(config)) if config is not None else ()


class Replica:
    def __init__(self, id: str, members: Sequence[str], store: Store, rng: random.Random | None = None):
        """``members`` is the first configuration: ``()`` for a node that joins a running cluster."""
        assert not members or id in members
        self.store = store
        self.rng = rng or random.Random()
        log = store.entries()
        base_index, base_term = store.base()
        self.applied: int = store.meta("applied", 0)
        # The configuration applied is the snapshot's, unless an entry in the log after the snapshot changed it,
        # and then that entry is the newest configuration anyway.
        applied_config = store.config()
        base_config = tuple(sorted(applied_config)) if applied_config else ()
        configs = [names(v) for _, v in log]
        self.node = Node(
            id=id,
            members=tuple(sorted(members)),
            term=store.meta("term", 0),
            voted_for=store.meta("voted_for") or NONE,
            base_index=base_index,
            base_term=base_term,
            base_config=base_config,
            terms=[t for t, _ in log],
            values=[v for _, v in log],
            configs=configs,
            config=raft.configuration((), base_config, configs),
            commit_index=self.applied,  # what it applied was committed
        )
        self._stored_vote = (self.node.term, self.node.voted_for)
        self._stored_base = base_index
        self._stored_terms = list(self.node.terms)  # of the stored entries after the base
        self._stored_commit = self.node.commit_index  # entries up to here are stored and never change
        # Snapshots: where their files go, the leader's latest and what it sends, and what a follower receives.
        if store.path == ":memory:":
            self._scratch: tempfile.TemporaryDirectory[str] | None = tempfile.TemporaryDirectory(prefix="clusterio-")
            self.directory = self._scratch.name
        else:
            self._scratch = None
            self.directory = os.path.dirname(os.path.abspath(store.path))
            for name in os.listdir(self.directory):  # left by a node that stopped while making or receiving one
                if name.startswith(("snapshot-", "incoming-")) and name.endswith(".db"):
                    with contextlib.suppress(FileNotFoundError):
                        os.remove(os.path.join(self.directory, name))
        self.snapshot: Snapshot | None = None
        self.wanted: set[str] = set()  # peers waiting for a snapshot to be made
        self.outgoing: dict[str, Transfer] = {}
        self.incoming: Incoming | None = None
        self._installing: Incoming | None = None
        self._files: set[str] = set()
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
        """The entries after the snapshot's last, at ``base_index + 1`` on."""
        return list(zip(self.node.terms, self.node.values, strict=True))

    @property
    def members(self) -> raft.Members:
        """The newest configuration this node knows, committed or not: ``()`` for a node yet to join."""
        return raft.current(self.node.members, self.node.config)

    @property
    def peers(self) -> raft.Members:
        return raft.others(self.id, self.members)

    def addresses(self) -> dict[str, str]:
        """The members of the newest configuration with their addresses, as its entry names them; {} if none does."""
        node = self.node
        for k in range(len(node.configs) - 1, -1, -1):
            if node.configs[k]:
                return config_of(node.values[k]) or {}
        return self.store.config() or {}

    @property
    def base_index(self) -> int:
        return self.node.base_index

    @property
    def last_index(self) -> int:
        return self.node.base_index + len(self.node.terms)

    def committed(self) -> list[str]:
        """Entries committed but not applied; the caller applies them and moves ``applied``."""
        base = self.node.base_index
        return self.node.values[self.applied - base : self.node.commit_index - base]

    def compact(self) -> None:
        """Drop applied entries from the log once there are enough of them: the store holds their effects."""
        node = self.node
        if self.applied - node.base_index >= COMPACT_AFTER:
            node.compact(max(node.base_index, self.applied - COMPACT_KEEP))
            self._step([])

    # Time.

    def start(self, now: float) -> list[Message]:
        self.now = now
        self._reset_election()
        return self.timeout() if self.members == (self.id,) else []

    def tick(self, now: float) -> list[Message]:
        self.now = now
        if self.node.role != "leader":
            if now < self.election_due:
                return []
            node = self.node
            if not raft.may_stand(
                self.id, node.members, node.base_index, node.base_config, node.configs, node.commit_index
            ):
                # Not a member, yet or any more: it waits for a leader to add it, and would vote for one meanwhile.
                self._reset_election()
                if node.role == "follower":
                    node.forget_leader()
                return []
            return self.timeout()
        heard = (self.id in self.members) + sum(now - self.heard.get(p, now) < ELECTION[1] for p in self.peers)
        if not raft.is_quorum(heard, len(self.members)):
            self.node.step_down()
            self._reset_election()
            return []
        return self.heartbeat() if now >= self.heartbeat_due else []

    def set_learners(self, names: Iterable[str]) -> list[Message]:
        """Send the log to the followers ``names`` too, when this node leads: they never count."""
        learners = tuple(sorted(n for n in names if n != self.id))
        if learners == self.node.learners:
            return []
        return self._step(self.node.set_learners(learners))

    def heartbeat(self) -> list[Message]:
        """Append-entries to every peer, if this node leads."""
        return self._step(self.node.heartbeat()) if self.node.role == "leader" else []

    def propose(self, values: list[str]) -> list[Message] | None:
        """Append values to the log and send them, if this node leads; None if it does not.

        A value that is a configuration is appended only if it adds one member to this one or removes one, and
        the last change is committed, as is an entry of this leader's term; otherwise it is dropped, and the caller
        retries: None too, if it was the only value.
        """
        node = self.node
        if node.role != "leader":
            return None
        out: list[Message] = []
        plain: list[str] = []
        refused = False
        for v in values:
            config = names(v)
            if not config:
                plain.append(v)
                continue
            if plain:
                out.extend(node.propose(plain))
                plain = []
            if raft.changes_one(self.members, config) and raft.changes_settled(
                node.base_index, node.base_term, node.terms, node.configs, node.commit_index, node.term
            ):
                out.extend(node.change_members(v, config))
            else:
                refused = True
        if plain:
            out.extend(node.propose(plain))
        sent = self._step(out)
        return None if refused and len(values) == 1 else sent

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
        if not m["source"] or m["source"] == node.id:
            return False  # a leader may not be a member this node knows yet: it may be joining
        last = node.base_index + len(node.terms)
        if m["type"] == "appended":
            return m["match_index"] <= last or m["term"] != node.term  # a stale answer is ignored anyway
        if m["type"] == "snapshot_chunk":
            try:
                data = base64.b64decode(m["data"], validate=True)
            except (binascii.Error, ValueError):
                return False
            return 1 <= m["last_term"] <= m["term"] and m["index"] >= 1 and m["offset"] + len(data) <= m["size"]
        if m["type"] == "append_entries":
            terms, values = m["entry_terms"], m["entry_values"]
            if not all(type(t) is int for t in terms) or not all(type(v) is str and is_utf8(v) for v in values):
                return False
            if not raft.well_formed(m["term"], m["prev_log_index"], m["prev_log_term"], terms, values):
                return False
            if m["term"] >= node.term and not raft.keeps_committed(
                node.base_index, node.base_term, node.terms, node.commit_index, m["prev_log_index"], terms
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
        if kind == "request_pre_vote":
            out = node.receive_request_pre_vote(m["term"], m["source"], m["last_log_term"], m["last_log_index"])
        elif kind == "pre_vote":
            out = node.receive_pre_vote(m["term"], m["source"], m["granted"])
        elif kind == "request_vote":
            out = node.receive_request_vote(m["term"], m["source"], m["last_log_term"], m["last_log_index"])
            if out and out[0]["granted"]:  # none, to a server not a member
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
                [names(v) for v in m["entry_values"]],
            )
            if m["term"] == node.term and node.leader == m["source"]:
                self._reset_election()
        elif kind == "appended":
            out = node.receive_appended(m["term"], m["source"], m["success"], m["match_index"])
            if m["term"] == node.term:
                self.heard[m["source"]] = self.now
        elif kind == "snapshot_chunk":
            out = self._receive_chunk(m)
        elif kind == "snapshot_ack":
            out = self._receive_ack(m)
        else:  # accepts() let no other type through
            raise AssertionError(kind)
        return self._step(out)

    # Snapshots, sent in chunks: each answered, by a follower, with how much it has; the last, by the node.

    def snapshot_made(self, snapshot: Snapshot) -> list[Message]:
        """A snapshot was made, as ``wanted`` asked: send it to the peers that want it."""
        self._files.add(snapshot.path)
        if self.node.role != "leader" or snapshot.index < self.node.base_index:
            return self._step([])  # too late: a newer one will be wanted
        self.snapshot = snapshot
        wanted, self.wanted = self.wanted, set()
        return self._step([{"type": "snapshot", "term": self.node.term, "source": self.id, "dest": p} for p in wanted])

    def make_snapshot(self) -> Snapshot:
        """Copy the store into a new file of the snapshot directory: what a node does when ``wanted`` is not empty."""
        fd, path = tempfile.mkstemp(prefix="snapshot-", suffix=".db", dir=self.directory)
        os.close(fd)
        os.remove(path)  # VACUUM INTO writes a new file
        index, term = self.store.export_snapshot(path)
        return Snapshot(path, index, term, os.path.getsize(path), secrets.token_hex(8))

    def _send_snapshot(self, peer: str) -> list[Message]:
        """What to send ``peer``, which needs a snapshot: the next chunk of one, or nothing yet."""
        node = self.node
        transfer = self.outgoing.get(peer)
        # A transfer of another term, or of a snapshot the peer holds already, as the log was compacted past it: anew.
        if transfer is None or transfer.term != node.term or transfer.snapshot.index < node.next_index[peer]:
            if self.snapshot is None or self.snapshot.index < node.base_index:
                self.wanted.add(peer)  # its next entry is in no snapshot this node has made
                return []
            transfer = self.outgoing[peer] = Transfer(node.term, self.snapshot)
        if self.now - transfer.sent < RESEND:
            return []  # answered soon, or sent again then
        transfer.sent = self.now
        snapshot = transfer.snapshot
        with open(snapshot.path, "rb") as f:
            f.seek(transfer.offset)
            data = f.read(CHUNK)
        return [
            {
                "type": "snapshot_chunk",
                "term": node.term,
                "source": self.id,
                "dest": peer,
                "index": snapshot.index,
                "last_term": snapshot.term,
                "name": snapshot.name,
                "offset": transfer.offset,
                "size": snapshot.size,
                "data": base64.b64encode(data).decode(),
            }
        ]

    def _receive_ack(self, m: dict[str, Any]) -> list[Message]:
        transfer = self.outgoing.get(m["source"])
        if m["term"] == self.node.term:
            self.heard[m["source"]] = self.now
        if transfer is None or (m["term"], m["name"]) != (transfer.term, transfer.snapshot.name):
            return []
        transfer.offset = min(m["received"], transfer.snapshot.size)  # back to where it is, if it lost some
        transfer.sent = float("-inf")
        return self._send_snapshot(m["source"])

    def _receive_chunk(self, m: dict[str, Any]) -> list[Message]:
        node = self.node
        if m["term"] < node.term:
            return []  # from a deposed leader: dropped
        self._reset_election()  # a leader is sending
        key = (m["source"], m["term"], m["index"], m["last_term"], m["name"], m["size"])
        incoming = self.incoming
        same = incoming is not None and (
            (incoming.source, incoming.term, incoming.index, incoming.last_term, incoming.name, incoming.size) == key
        )
        received = incoming.received if incoming is not None and same else 0
        if protocols.chunk_at(m["offset"], received, same) == -1:
            return [self._ack(m, received)]  # lost, repeated, or of a file not under way: say where it is
        if not same:  # the start of another file, or of one when none is under way: receive this one
            self._drop_incoming()
            fd, path = tempfile.mkstemp(prefix="incoming-", suffix=".db", dir=self.directory)
            os.close(fd)
            self._files.add(path)
            incoming = self.incoming = Incoming(*key, path)
        assert incoming is not None
        data = base64.b64decode(m["data"])
        with open(incoming.path, "ab") as f:
            f.write(data)
        incoming.received += len(data)
        if incoming.received < incoming.size:
            return [self._ack(m, incoming.received)]
        self.incoming = None
        try:
            point = snapshot_point(incoming.path)
        except ValueError:
            point = None
        agrees = raft.snapshot_agrees(
            node.base_index, node.base_term, node.terms, node.commit_index, incoming.index, incoming.last_term
        )
        config = snapshot_config(incoming.path) if point is not None else None
        if point != (incoming.index, incoming.last_term) or not agrees or not config:
            log.error("node %s refused a snapshot from %s that is not of what it says", node.id, incoming.source)
            self._drop_file(incoming.path)
            return []
        self._installing = incoming
        try:
            out = node.receive_snapshot(
                m["term"], m["source"], incoming.index, incoming.last_term, tuple(sorted(config))
            )
            self._step([])  # installs it, while its file is known to be the one being installed
        finally:
            self._installing = None
            self._drop_file(incoming.path)
        return out

    def _ack(self, m: dict[str, Any], received: int) -> Message:
        return {
            "type": "snapshot_ack",
            "term": self.node.term,
            "source": self.id,
            "dest": m["source"],
            "name": m["name"],
            "received": received,
        }

    def _drop_incoming(self) -> None:
        if self.incoming is not None:
            self._drop_file(self.incoming.path)
            self.incoming = None

    def _drop_file(self, path: str) -> None:
        self._files.discard(path)
        with contextlib.suppress(FileNotFoundError):
            os.remove(path)

    def close(self) -> None:
        """Remove the snapshot files this replica made or received."""
        for path in list(self._files):
            self._drop_file(path)
        if self._scratch is not None:
            self._scratch.cleanup()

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
        if node.base_index != self._stored_base:
            installing = self._installing
            if installing is not None and node.base_index == installing.index:
                # The snapshot replaces the state, and the log is what the node kept after it, in one transaction.
                entries = list(zip(node.terms, node.values, strict=True))
                self.store.install_snapshot(installing.path, node.base_index, node.base_term, entries)
                self.applied = node.base_index
                self._stored_terms = list(node.terms)
            else:
                self.store.compact(node.base_index, node.base_term)
                del self._stored_terms[: node.base_index - self._stored_base]
            self._stored_base = node.base_index
        # Entries committed before this step never change; compare the rest. Same index and term, same entry.
        base = node.base_index
        stored = self._stored_terms
        k = max(0, min(self._stored_commit - base, len(stored), len(node.terms)))
        while k < len(stored) and k < len(node.terms) and stored[k] == node.terms[k]:
            k += 1
        if k < len(stored) or k < len(node.terms):
            self.store.write_log(base + k + 1, list(zip(node.terms[k:], node.values[k:], strict=True)))
            del stored[k:]
            stored.extend(node.terms[k:])
        self._stored_commit = node.commit_index
        if node.role == "leader":
            for p in self.peers:
                self.heard.setdefault(p, self.now)  # a new leader, or a new member: heard from as it starts
        else:
            self.heard = {}
        # A heartbeat is due once a peer has gone HEARTBEAT without a message: messages to the others, as a leader
        # sends while writes go on, must not keep one whose answer was lost waiting.
        sent_to = {m["dest"] for m in out if m["type"] in ("append_entries", "snapshot")}
        if node.role == "leader" and sent_to >= set(raft.targets(self.id, self.members, node.learners)):
            self.heartbeat_due = self.now + HEARTBEAT
        sent: list[Message] = []
        for m in out:
            if m["type"] == "snapshot":
                sent.extend(self._send_snapshot(str(m["dest"])))
            else:
                sent.append(fit({k: v for k, v in m.items() if k != "entry_configs"}))  # its receiver reads them
        self._forget_transfers()
        return sent

    def _forget_transfers(self) -> None:
        """Stop sending snapshots no peer needs any more, and remove files no transfer uses."""
        node = self.node
        if node.role != "leader":
            self.outgoing.clear()
            self.wanted.clear()
            self.snapshot = None
        for peer, transfer in list(self.outgoing.items()):
            if transfer.term != node.term or node.next_index[peer] > node.base_index:
                del self.outgoing[peer]
        self.wanted = {p for p in self.wanted if node.next_index[p] <= node.base_index}
        if not self.outgoing and not self.wanted:
            self.snapshot = None  # as large as the store: made again when a peer needs one
        used = {t.snapshot.path for t in self.outgoing.values()}
        if self.snapshot is not None:
            used.add(self.snapshot.path)
        if self.incoming is not None:
            used.add(self.incoming.path)
        if self._installing is not None:
            used.add(self._installing.path)
        for path in self._files - used:
            self._drop_file(path)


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
