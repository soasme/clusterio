"""Raft, as clusterio runs it, with its specification on it.

``Node`` is the Raft server that runs: its fields are its state, its methods
its actions, and Temporal Typing clauses on both say what must hold. Tanny
checks the methods' bodies against them for every message in a model's
domains (``tests/specs/node_models.py``). ``clusterio.replica`` runs a
``Node``, storing what it decides and keeping time for it.

``RaftSpec`` is a model of a whole cluster, every server and the network at
once, in which the five safety properties of the Raft paper's Figure 3 are
stated and checked (``tests/specs/raft_models.py``): Election Safety, Leader
Append-Only, Log Matching, Leader Completeness and State Machine Safety.

Both make Raft's decisions with the functions at the top, the rules of
Figure 2 of the paper (Ongaro and Ousterhout, "In Search of an
Understandable Consensus Algorithm", 2014), so the decisions the model
checker checks across a cluster are the decisions the node makes. They live
in one module because Tanny 0.3 calls only functions of the module of the
specification that calls them (soasme/tanny#1).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Annotated, Literal, Protocol

from temporal_typing import (
    Action,
    ActionInvariant,
    Constant,
    Ensures,
    Ghost,
    Init,
    Invariant,
    Pure,
    Requires,
    State,
    implies,
    prime,
    spec,
)

# Raft's decisions: the rules of the paper's Figure 2. The node and the model of a cluster both make them
# with these functions.


def is_quorum(count: int, size: int) -> bool:
    """Whether ``count`` servers of ``size`` are a majority."""
    return count * 2 > size


def log_up_to_date(last_log_term: int, last_log_index: int, my_last_term: int, my_last_index: int) -> bool:
    """Whether a candidate's log is at least as up to date as mine (§5.4.1)."""
    return last_log_term > my_last_term or (last_log_term == my_last_term and last_log_index >= my_last_index)


def grant_vote(term: int, current_term: int, log_ok: bool, free: bool) -> bool:
    """Whether to vote for a candidate; ``free`` says I have not voted for another in this term."""
    return term == current_term and log_ok and free


def grant_pre_vote(term: int, current_term: int, log_ok: bool, free: bool, leaderless: bool) -> bool:
    """Whether I would vote for a candidate in ``term``, were it to stand (Ongaro's dissertation, §9.6): its term
    is past mine, or mine and my vote is free; its log is up to date; and I know no leader, so I too would stand."""
    return (term > current_term or (term == current_term and free)) and log_ok and leaderless


def append_log_ok(prev_log_index: int, prev_log_term: int, my_term_at_prev: int) -> bool:
    """Whether my log holds the leader's entry at ``prev_log_index``; ``my_term_at_prev`` is -1 past my log's end."""
    return prev_log_index == 0 or my_term_at_prev == prev_log_term


def must_write(log_length: int, prev_log_index: int, my_term_at_next: int, entry_term: int) -> bool:
    """Whether an entry after ``prev_log_index`` is new or conflicts, so my log is replaced from there on."""
    return log_length == prev_log_index or my_term_at_next != entry_term


def follower_commit_index(commit_index: int, leader_commit: int, last_new_index: int) -> int:
    """A follower commits up to the leader's commit index, within what it has just matched."""
    return max(commit_index, min(leader_commit, last_new_index))


def agreed_index(acks: list[int]) -> int:
    """The highest index a majority holds, given each server's highest matching index."""
    return sorted(acks)[(len(acks) - 1) // 2]


def new_commit_index(agreed: int, agreed_term: int, current_term: int, commit_index: int) -> int:
    """A leader counts replicas only of an entry of its own term (§5.4.2)."""
    return agreed if agreed > commit_index and agreed_term == current_term else commit_index


def reject_hint(terms: list[int], prev_log_index: int) -> int:
    """Where a follower whose log check failed may match the leader's log (§5.3, its end).

    Past the end of its log, at its last entry; otherwise before every entry
    of the term that conflicts, which in a log in term order is the number
    of entries of earlier terms. The leader sends from the entry after it.
    """
    if prev_log_index > len(terms):
        return len(terms)
    return len([t for t in terms if t < terms[prev_log_index - 1]])


def next_index_after_reject(next_index: int, match_index: int, hint: int) -> int:
    """Back up to the follower's hint, but never past what it is known to match."""
    return max(min(next_index - 1, hint + 1), match_index + 1)


# The node: the code that runs, with its specification on it. It does no
# I/O and keeps no time: ``clusterio.replica`` stores what it decides before
# sending what it returns, and calls ``timeout``, ``heartbeat`` and
# ``step_down`` when their time comes.

Role = Literal["follower", "candidate", "leader"]
Message = dict[str, int | str | bool | list[int] | list[str] | list[tuple[str, ...]]]
Terms = list[int]
Values = list[str]
Members = tuple[str, ...]
Configs = list[Members]

NONE = ""  # no server: voted for no one, or no leader known
NOOP = '{"id": null, "now": 0, "op": ["noop"]}'  # a new leader's first entry, so it can commit
BATCH = 256  # most entries in one append-entries message


def term_of(terms: list[int], index: int) -> int:
    """The term of the entry at ``index`` (from 1), or -1 if there is none."""
    return terms[index - 1] if 1 <= index <= len(terms) else -1


# A node's log is a snapshot, whose last entry is at ``base_index`` of ``base_term``, then the entries after it:
# ``terms`` and ``values``, from ``base_index + 1`` on. With no snapshot, both are 0.
#
# Some entries are configurations: the members of the cluster from that entry on. ``configs`` holds, for each
# entry, the members it names, or ``()`` if it names none. A node uses the newest configuration in its log,
# committed or not, and a leader adds or removes one member at a time (Ongaro's dissertation, §4.1-4.2).
# Learners are not members: a leader sends them the log, and counts neither their votes nor their entries.


def configuration(members: Members, base_config: Members, configs: Configs) -> Members:
    """The newest configuration in a log: its last in ``configs``, else its snapshot's, else the first one."""
    found = [c for c in configs if len(c) > 0]
    if len(found) > 0:
        return found[len(found) - 1]
    return base_config if len(base_config) > 0 else members


def current(members: Members, config: Members) -> Members:
    """A node's configuration: the newest it holds, ``config``, or the first if it holds none."""
    return config if len(config) > 0 else members


def others(id: str, config: Members) -> Members:
    return tuple(p for p in config if p != id)


def adds_one(config: Members, new: Members) -> bool:
    """Whether ``new`` is ``config`` and one more member."""
    return len(new) == len(config) + 1 and all(m in new for m in config)


def changes_one(config: Members, new: Members) -> bool:
    """Whether ``new`` is ``config`` with one member more, or one fewer and some left."""
    return adds_one(config, new) or (len(new) > 0 and adds_one(new, config))


def may_stand(
    id: str, members: Members, base_index: int, base_config: Members, configs: Configs, commit_index: int
) -> bool:
    """Whether a server may stand for election: a member of its newest configuration, or of the one before it
    while the change to the newest may not be committed. A leader that removed itself may be needed until the
    change commits (Ongaro's dissertation, §4.2.2); and a server that restarted knows of fewer commits than it
    did, so the configuration before its last change says whether it is needed, not the one it knows committed."""
    if id in configuration(members, base_config, configs):
        return True
    changed = [k for k in range(len(configs)) if len(configs[k]) > 0]
    return (
        len(changed) > 0
        and base_index + changed[len(changed) - 1] + 1 > commit_index
        and id in configuration(members, base_config, configs[: changed[len(changed) - 1]])
    )


def targets(id: str, config: Members, learners: Members) -> Members:
    """The servers a leader sends the log to: the other members, and the learners, who never count."""
    return others(id, config) + tuple(p for p in learners if p not in config and p != id)


def acks(id: str, config: Members, last: int, match_index: dict[str, int]) -> list[int]:
    """Each member's highest matching index, as a leader counts them: its own only if it is a member itself."""
    return ([last] if id in config else []) + [match_index[p] for p in others(id, config)]


def changes_settled(
    base_index: int, base_term: int, terms: list[int], configs: Configs, commit_index: int, term: int
) -> bool:
    """Whether a leader may change the configuration: the last change is committed, and an entry of its term.

    The second is the fix to single-server changes in the dissertation's erratum (raft-dev, 2015): without it,
    two leaders of different terms could each add a member and commit with majorities that do not overlap.
    """
    return all(len(c) == 0 for c in configs[commit_index - base_index :]) and (
        term_at(base_index, base_term, terms, commit_index) == term
    )


def term_at(base_index: int, base_term: int, terms: list[int], index: int) -> int:
    """The term of the entry at ``index``: the snapshot's at its last entry, -1 before it or past the log's end."""
    if index == base_index:
        return base_term
    return terms[index - base_index - 1] if base_index < index <= base_index + len(terms) else -1


def same_entries(
    base_index: int,
    terms: list[int],
    values: list[str],
    base_after: int,
    terms_after: list[int],
    values_after: list[str],
) -> bool:
    """Whether a log after a step holds every entry the log before held, at every index both keep."""
    last = base_index + len(terms)
    return base_after + len(terms_after) >= last and all(
        terms_after[k - base_after - 1] == terms[k - base_index - 1]
        and values_after[k - base_after - 1] == values[k - base_index - 1]
        for k in range(max(base_index, base_after) + 1, last + 1)
    )


def append_entries(
    term: int,
    source: str,
    dest: str,
    next_index: int,
    base_index: int,
    base_term: int,
    terms: list[int],
    values: list[str],
    configs: Configs,
    leader_commit: int,
) -> Message:
    """The append-entries message a leader sends a peer whose next entry is ``next_index``.

    If that entry is in the leader's snapshot, the peer needs the snapshot: a ``snapshot`` message, which
    ``clusterio.replica`` sends as the state it is the snapshot of.
    """
    if next_index <= base_index:
        return {"type": "snapshot", "term": term, "source": source, "dest": dest}
    prev = next_index - 1
    start = prev - base_index
    return {
        "type": "append_entries",
        "term": term,
        "source": source,
        "dest": dest,
        "prev_log_index": prev,
        "prev_log_term": term_at(base_index, base_term, terms, prev),
        "leader_commit": leader_commit,
        "entry_terms": terms[start : start + BATCH],
        "entry_values": values[start : start + BATCH],
        "entry_configs": configs[start : start + BATCH],
    }


def well_formed(
    term: int, prev_log_index: int, prev_log_term: int, entry_terms: list[int], entry_values: list[str]
) -> bool:
    """What every append-entries message a leader sends satisfies: entries are in term order, none past its term."""
    return (
        prev_log_index >= 0
        and (prev_log_index == 0) == (prev_log_term == 0)
        and len(entry_terms) == len(entry_values)
        and all(prev_log_term <= t <= term for t in entry_terms)
        and all(entry_terms[k] <= entry_terms[k + 1] for k in range(len(entry_terms) - 1))
    )


def keeps_committed(
    base_index: int, base_term: int, terms: list[int], commit_index: int, prev_log_index: int, entry_terms: list[int]
) -> bool:
    """An append-entries message agrees with every entry the receiver counted committed and still keeps.

    No leader sends one that does not: that is Leader Completeness, which
    ``RaftSpec`` checks across a cluster. A node assumes it.
    """
    return all(
        not base_index <= prev_log_index + k + 1 <= commit_index  # the snapshot's last entry's term is known too
        or entry_terms[k] == term_at(base_index, base_term, terms, prev_log_index + k + 1)
        for k in range(len(entry_terms))
    )


def snapshot_agrees(
    base_index: int, base_term: int, terms: list[int], commit_index: int, index: int, term: int
) -> bool:
    """A snapshot's last entry agrees with the receiver's, if it counted that entry committed and still keeps it.

    A snapshot holds only committed entries, so Leader Completeness says it does: a node assumes it.
    """
    return not base_index <= index <= commit_index or term_at(base_index, base_term, terms, index) == term


@spec(
    # What holds of a node in every state, whatever messages it receives.
    log_shape=Invariant(
        lambda s: (
            len(s.terms) == len(s.values) == len(s.configs)
            and 0 <= s.base_index <= s.commit_index <= s.base_index + len(s.terms)
        )
    ),
    log_in_term_order=Invariant(
        lambda s: (
            s.base_term <= s.term
            and all(s.base_term <= t <= s.term for t in s.terms)
            and all(s.terms[k] <= s.terms[k + 1] for k in range(len(s.terms) - 1))
        )
    ),
    candidates_vote_for_themselves=Invariant(
        lambda s: implies(s.role != "follower", s.voted_for == s.id and s.id in s.votes)
    ),
    leaders_lead=Invariant(lambda s: (s.role == "leader") == (s.leader == s.id)),
    # Pre-votes are counted only while no leader is known: a leader, or a message from one, ends them.
    pre_votes_only_without_a_leader=Invariant(
        lambda s: implies(len(s.pre_votes) > 0, s.role != "leader" and s.leader == NONE and s.id in s.pre_votes)
    ),
    # Only a member stands for election.
    config_is_the_newest=Invariant(
        lambda s: current(s.members, s.config) == configuration(s.members, s.base_config, s.configs)
    ),
    # may_stand, said again: a member of the newest configuration, or of the one before its last change, uncommitted.
    candidates_are_members=Invariant(
        lambda s: implies(
            s.role == "candidate",
            s.id in configuration(s.members, s.base_config, s.configs)
            or any(
                len(s.configs[k]) > 0
                and all(len(c) == 0 for c in s.configs[k + 1 :])
                and s.base_index + k + 1 > s.commit_index
                and s.id in configuration(s.members, s.base_config, s.configs[:k])
                for k in range(len(s.configs))
            ),
        )
    ),
    leaders_track_peers=Invariant(
        lambda s: implies(
            s.role == "leader",
            all(
                p in s.next_index
                and p in s.match_index
                and p in s.told
                and 0 <= s.match_index[p] < s.next_index[p] <= s.base_index + len(s.terms) + 1
                and s.told[p] <= s.commit_index
                for p in targets(s.id, configuration(s.members, s.base_config, s.configs), s.learners)
            ),
        )
    ),
    # A leader that removed itself leads only until the change commits.
    leaders_are_members_or_removing_themselves=Invariant(
        lambda s: implies(
            s.role == "leader" and s.id not in configuration(s.members, s.base_config, s.configs),
            any(len(c) > 0 for c in s.configs[s.commit_index - s.base_index :]),
        )
    ),
    # What holds of every step.
    terms_only_grow=ActionInvariant(lambda s: prime(s.term) >= s.term),
    one_vote_per_term=ActionInvariant(
        lambda s: implies(prime(s.term) == s.term and s.voted_for != NONE, prime(s.voted_for) == s.voted_for)
    ),
    commits_only_grow=ActionInvariant(lambda s: prime(s.commit_index) >= s.commit_index),
    snapshots_only_grow=ActionInvariant(lambda s: prime(s.base_index) >= s.base_index),
    committed_entries_never_change=ActionInvariant(
        lambda s: all(
            term_at(prime(s.base_index), prime(s.base_term), prime(s.terms), k)
            == term_at(s.base_index, s.base_term, s.terms, k)
            for k in range(max(s.base_index, prime(s.base_index)) + 1, s.commit_index + 1)
        )
    ),
    # A server stands for election only once a majority of its configuration would vote for it: a server cut off
    # from the others does not raise its term, and so cannot depose a leader when it is back (§9.6).
    candidates_stand_by_a_majority_of_pre_votes=ActionInvariant(
        lambda s: implies(
            s.role != "candidate" and prime(s.role) == "candidate",
            2 * len({v for v in prime(s.pre_votes) if v in current(prime(s.members), prime(s.config))})
            > len(current(prime(s.members), prime(s.config))),
        )
    ),
    # A candidate becomes leader by the votes of a majority of its configuration, counting no one else's.
    leaders_are_elected_by_a_majority_of_members=ActionInvariant(
        lambda s: implies(
            s.role != "leader" and prime(s.role) == "leader",
            2 * len({v for v in prime(s.votes) if v in current(prime(s.members), prime(s.config))})
            > len(current(prime(s.members), prime(s.config))),
        )
    ),
    # A leader's configuration changes only by one member more or one fewer, once its last change is committed.
    leaders_change_one_member_at_a_time=ActionInvariant(
        lambda s: implies(
            s.role == "leader"
            and prime(s.role) == "leader"
            and configuration(prime(s.members), prime(s.base_config), prime(s.configs))
            != configuration(s.members, s.base_config, s.configs),
            (
                adds_one(
                    configuration(s.members, s.base_config, s.configs),
                    configuration(prime(s.members), prime(s.base_config), prime(s.configs)),
                )
                or adds_one(
                    configuration(prime(s.members), prime(s.base_config), prime(s.configs)),
                    configuration(s.members, s.base_config, s.configs),
                )
            )
            # changes_settled, said again: a clause that called it would agree with any bug in it.
            and all(len(c) == 0 for c in s.configs[s.commit_index - s.base_index :])
            and term_at(s.base_index, s.base_term, s.terms, s.commit_index) == s.term,
        )
    ),
    leaders_only_append=ActionInvariant(
        lambda s: implies(
            s.role == "leader" and prime(s.role) == "leader" and prime(s.term) == s.term,
            same_entries(s.base_index, s.terms, s.values, prime(s.base_index), prime(s.terms), prime(s.values)),
        )
    ),
    # A leader commits only what a majority of its configuration holds: itself, if it is a member, and those whose
    # match index is past it. Learners never count.
    leaders_commit_what_a_majority_of_members_holds=ActionInvariant(
        lambda s: implies(
            s.role == "leader" and prime(s.term) == s.term and prime(s.commit_index) > s.commit_index,
            2
            * len(
                [
                    p
                    for p in configuration(prime(s.members), prime(s.base_config), prime(s.configs))
                    if p == s.id or prime(s.match_index)[p] >= prime(s.commit_index)
                ]
            )
            > len(configuration(prime(s.members), prime(s.base_config), prime(s.configs))),
        )
    ),
    leaders_commit_by_count_only_their_own_term=ActionInvariant(
        lambda s: implies(
            s.role == "leader" and prime(s.role) == "leader" and prime(s.commit_index) > s.commit_index,
            term_at(prime(s.base_index), prime(s.base_term), prime(s.terms), prime(s.commit_index)) == s.term,
        )
    ),
)
@dataclass
class Node:
    """One Raft server, as clusterio runs it.

    The fields are its state: ``term``, ``voted_for`` and the log (the
    snapshot's last entry, ``base_index`` and ``base_term``, then ``terms``
    and ``values``, entry by entry) are what it stores. Each public method
    is an action: it changes the state and returns the messages to send.
    The clauses above are checked by Tanny, over every message a model's
    domains give, against these bodies (``tests/specs/node_models.py``).

    An action cannot call another (soasme/tanny#3), so becoming leader is
    written out where a node becomes one.
    """

    id: Constant[str]
    members: Constant[Members]  # the first configuration; () for a node that joins a running cluster
    term: State[int] = 0
    voted_for: State[str] = NONE
    base_index: State[int] = 0
    base_term: State[int] = 0
    base_config: State[Members] = ()  # the configuration at base_index, if the snapshot came with one
    terms: State[list[int]] = field(default_factory=list)
    values: State[list[str]] = field(default_factory=list)
    configs: State[Configs] = field(default_factory=list)
    config: State[Members] = ()  # the newest configuration in the log or the snapshot, kept: () if none
    learners: State[Members] = ()  # servers a leader sends the log to that are not members: followers
    commit_index: State[int] = 0
    role: State[Role] = "follower"
    leader: State[str] = NONE
    votes: State[frozenset[str]] = frozenset()
    pre_votes: State[frozenset[str]] = frozenset()  # who would vote for this node in the next term, itself too
    next_index: State[dict[str, int]] = field(default_factory=dict)
    match_index: State[dict[str, int]] = field(default_factory=dict)
    waiting: State[frozenset[str]] = frozenset()  # peers with an append-entries message unanswered
    told: State[dict[str, int]] = field(default_factory=dict)  # the commit index last sent to each peer

    def timeout(
        self,
    ) -> Annotated[
        list[Message],
        Requires(
            lambda s: (
                s.role != "leader"
                and may_stand(s.id, s.members, s.base_index, s.base_config, s.configs, s.commit_index)
            )
        ),
        Action(
            lambda s: (
                implies(prime(s.role) == "leader", prime(s.term) == s.term + 1 and prime(s.voted_for) == s.id)
                and implies(
                    prime(s.role) != "leader",
                    prime(s.term) == s.term and prime(s.role) == "follower" and prime(s.pre_votes) == {s.id},
                )
            )
        ),
    ]:
        """Ask the others whether they would vote for this node in the next term: a member, follower or candidate,
        that heard from no leader in time. A majority would, and it stands (``receive_pre_vote``); alone, it leads.

        A server that removed itself, the change not yet committed, asks too: only the members' answers count.
        """
        config = current(self.members, self.config)
        peers = others(self.id, config)
        self.leader = NONE
        if self.id in config and is_quorum(1, len(config)):  # alone: lead at once
            self.term += 1
            self.voted_for = self.id
            self.votes = frozenset({self.id})
            self.pre_votes = frozenset()
            self.role = "leader"
            self.leader = self.id
            self.terms.append(self.term)
            self.values.append(NOOP)
            self.configs.append(())
            self.commit_index = self.base_index + len(self.terms)
            sent = targets(self.id, current(self.members, self.config), self.learners)
            self.next_index = {p: self.base_index + len(self.terms) for p in sent}
            self.match_index = {p: 0 for p in sent}
            self.waiting = frozenset(sent)
            self.told = {p: self.commit_index for p in sent}
            return [
                append_entries(
                    self.term,
                    self.id,
                    p,
                    self.next_index[p],
                    self.base_index,
                    self.base_term,
                    self.terms,
                    self.values,
                    self.configs,
                    self.commit_index,
                )
                for p in sent
            ]
        self.role = "follower"
        self.pre_votes = frozenset({self.id})
        last = self.base_index + len(self.terms)
        return [
            {
                "type": "request_pre_vote",
                "term": self.term + 1,
                "source": self.id,
                "dest": p,
                "last_log_term": term_at(self.base_index, self.base_term, self.terms, last),
                "last_log_index": last,
            }
            for p in peers
        ]

    def propose(
        self, values: Values
    ) -> Annotated[
        list[Message],
        Requires(lambda s, values: s.role == "leader"),
        Action(lambda s, values: prime(s.values) == s.values + values),
    ]:
        """Append client values to a leader's log, and send them to the peers not waiting on an answer."""
        config = current(self.members, self.config)
        for v in values:
            self.terms.append(self.term)
            self.values.append(v)
            self.configs.append(())
        last = self.base_index + len(self.terms)
        agreed = agreed_index(acks(self.id, config, last, self.match_index))
        self.commit_index = new_commit_index(
            agreed, term_at(self.base_index, self.base_term, self.terms, agreed), self.term, self.commit_index
        )
        ready = [p for p in targets(self.id, config, self.learners) if p not in self.waiting]
        self.waiting = self.waiting | frozenset(ready)
        for p in ready:
            self.told[p] = self.commit_index
        return [
            append_entries(
                self.term,
                self.id,
                p,
                self.next_index[p],
                self.base_index,
                self.base_term,
                self.terms,
                self.values,
                self.configs,
                self.commit_index,
            )
            for p in ready
        ]

    def heartbeat(self) -> Annotated[list[Message], Requires(lambda s: s.role == "leader"), Action()]:
        """Send every peer append-entries, answered or not: a leader's heartbeat."""
        peers = targets(self.id, current(self.members, self.config), self.learners)
        self.waiting = frozenset(peers)
        self.told = {p: self.commit_index for p in peers}
        return [
            append_entries(
                self.term,
                self.id,
                p,
                self.next_index[p],
                self.base_index,
                self.base_term,
                self.terms,
                self.values,
                self.configs,
                self.commit_index,
            )
            for p in peers
        ]

    def step_down(
        self,
    ) -> Annotated[None, Requires(lambda s: s.role == "leader"), Action(lambda s: prime(s.role) == "follower")]:
        """Stop leading: a leader that has not heard from a majority for an election timeout."""
        self.role = "follower"
        self.leader = NONE

    def forget_leader(
        self,
    ) -> Annotated[
        None,
        Requires(lambda s: s.role == "follower"),
        Action(lambda s: prime(s.leader) == NONE and prime(s.term) == s.term and prime(s.voted_for) == s.voted_for),
    ]:
        """Forget the leader: a follower that may not stand, and heard from no leader in time. It would vote, were
        it asked, so it says so to a pre-vote, as a member that stands would: a server that joins, until its log
        names it, may be the vote a member needs."""
        self.leader = NONE

    def set_learners(
        self, learners: Members
    ) -> Annotated[list[Message], Requires(lambda s, learners: s.id not in learners), Action()]:
        """Send the log to ``learners`` too, if this node leads: followers, which never count. The state machine
        names them, and every node sets them as it applies them; only a leader sends them anything."""
        before = targets(self.id, current(self.members, self.config), self.learners)
        self.learners = learners
        if self.role != "leader":
            return []
        new = [p for p in targets(self.id, current(self.members, self.config), learners) if p not in before]
        for p in new:
            self.next_index[p] = self.base_index + len(self.terms) + 1
            self.match_index[p] = 0
            self.told[p] = self.commit_index
        self.waiting = self.waiting | frozenset(new)
        return [
            append_entries(
                self.term,
                self.id,
                p,
                self.next_index[p],
                self.base_index,
                self.base_term,
                self.terms,
                self.values,
                self.configs,
                self.commit_index,
            )
            for p in new
        ]

    def change_members(
        self, value: str, config: Members
    ) -> Annotated[
        list[Message],
        Requires(
            lambda s, value, config: (
                s.role == "leader"
                and changes_one(configuration(s.members, s.base_config, s.configs), config)
                and changes_settled(s.base_index, s.base_term, s.terms, s.configs, s.commit_index, s.term)
            )
        ),
        Action(
            lambda s, value, config: configuration(prime(s.members), prime(s.base_config), prime(s.configs)) == config
        ),
    ]:
        """Append the configuration ``config``, this one's with a member more or one fewer, as ``value``; it counts
        at once.

        A new member starts with nothing: the leader sends it entries, or its snapshot, from the start. A leader
        that removes itself leads on, counting the others only, until the change commits.
        """
        before = targets(self.id, current(self.members, self.config), self.learners)
        self.terms.append(self.term)
        self.values.append(value)
        self.configs.append(config)
        self.config = config
        last = self.base_index + len(self.terms)
        peers = targets(self.id, config, self.learners)
        for p in peers:
            if p not in before:  # new, or back with other data: what it held before counts no more
                self.next_index[p] = last
                self.match_index[p] = 0
                self.told[p] = self.commit_index
        # It counts at once: a leader that removed the other members holds a majority of the new configuration
        # alone, and no answer will come to commit it.
        agreed = agreed_index(acks(self.id, config, last, self.match_index))
        self.commit_index = new_commit_index(
            agreed, term_at(self.base_index, self.base_term, self.terms, agreed), self.term, self.commit_index
        )
        ready = [p for p in peers if p not in self.waiting]
        self.waiting = self.waiting | frozenset(ready)
        for p in ready:
            self.told[p] = self.commit_index
        return [
            append_entries(
                self.term,
                self.id,
                p,
                self.next_index[p],
                self.base_index,
                self.base_term,
                self.terms,
                self.values,
                self.configs,
                self.commit_index,
            )
            for p in ready
        ]

    def compact(
        self, index: int
    ) -> Annotated[
        None,
        Requires(lambda s, index: s.base_index <= index <= s.commit_index),
        Action(
            lambda s, index: (
                prime(s.base_index) == index
                and prime(s.base_index) + len(prime(s.terms)) == s.base_index + len(s.terms)
                and prime(s.base_term) == term_at(s.base_index, s.base_term, s.terms, index)
                and configuration(prime(s.members), prime(s.base_config), prime(s.configs))
                == configuration(s.members, s.base_config, s.configs)
            )
        ),
    ]:
        """Drop the entries up to ``index``, which the state machine has applied: the store holds their snapshot."""
        self.base_term = term_at(self.base_index, self.base_term, self.terms, index)
        self.base_config = configuration((), self.base_config, self.configs[: index - self.base_index])
        self.terms = self.terms[index - self.base_index :]
        self.values = self.values[index - self.base_index :]
        self.configs = self.configs[index - self.base_index :]
        self.base_index = index

    def receive_request_vote(
        self, term: int, source: str, last_log_term: int, last_log_index: int
    ) -> Annotated[
        list[Message],
        Requires(lambda s, term, source, last_log_term, last_log_index: source != s.id),
        Action(),
        Ensures(lambda s, term, source, last_log_term, last_log_index, result: len(result) <= 1),
    ]:
        config = current(self.members, self.config)
        if len(config) > 0 and source not in config and self.leader != NONE:
            # A server removed, that has not heard so, would disrupt a cluster that has a leader with its terms:
            # drop it, as Raft lets any message be dropped (Ongaro's dissertation, §4.2.3). With no leader known,
            # take it, as the node may be yet to hear of the member that asks; and with no configuration known, as
            # a node that joins never stands, so never forgets the leader it heard of.
            return []
        if term > self.term:
            self.term = term
            self.role = "follower"
            self.voted_for = NONE
            self.leader = NONE
            self.pre_votes = frozenset()
        last = self.base_index + len(self.terms)
        log_ok = log_up_to_date(
            last_log_term, last_log_index, term_at(self.base_index, self.base_term, self.terms, last), last
        )
        granted = grant_vote(term, self.term, log_ok, self.voted_for in (NONE, source))
        if granted:
            self.voted_for = source
        return [{"type": "vote", "term": self.term, "source": self.id, "dest": source, "granted": granted}]

    def receive_vote(
        self, term: int, source: str, granted: bool
    ) -> Annotated[list[Message], Requires(lambda s, term, source, granted: source != s.id), Action()]:
        if term > self.term:
            self.term = term
            self.role = "follower"
            self.voted_for = NONE
            self.leader = NONE
            self.pre_votes = frozenset()
        if term != self.term or not granted or self.role != "candidate":
            return []
        self.votes = self.votes | {source}
        config = current(self.members, self.config)
        if not is_quorum(len({v for v in self.votes if v in config}), len(config)):
            return []  # a vote counts only from a member of the configuration
        peers = targets(self.id, config, self.learners)
        # Become leader, and append a no-op of this term to commit the earlier terms' entries.
        self.role = "leader"
        self.leader = self.id
        self.pre_votes = frozenset()
        self.terms.append(self.term)
        self.values.append(NOOP)
        self.configs.append(())
        self.next_index = {p: self.base_index + len(self.terms) for p in peers}
        self.match_index = {p: 0 for p in peers}
        self.waiting = frozenset(peers)
        self.told = {p: self.commit_index for p in peers}
        return [
            append_entries(
                self.term,
                self.id,
                p,
                self.next_index[p],
                self.base_index,
                self.base_term,
                self.terms,
                self.values,
                self.configs,
                self.commit_index,
            )
            for p in peers
        ]

    def receive_request_pre_vote(
        self, term: int, source: str, last_log_term: int, last_log_index: int
    ) -> Annotated[
        list[Message],
        Requires(lambda s, term, source, last_log_term, last_log_index: source != s.id),
        # Asking changes nothing: a server that cannot win raises no one's term.
        Action(
            lambda s, term, source, last_log_term, last_log_index: (
                prime(s.term) == s.term
                and prime(s.voted_for) == s.voted_for
                and prime(s.role) == s.role
                and prime(s.leader) == s.leader
            )
        ),
        Ensures(lambda s, term, source, last_log_term, last_log_index, result: len(result) <= 1),
    ]:
        """Say whether this node would vote for ``source`` in ``term``, were it to stand; a refusal carries this
        node's term, so a server behind learns it, as a server whose log is the most up to date must to win.
        A server removed that asks, as one does that never heard so, is refused while there is a leader."""
        last = self.base_index + len(self.terms)
        log_ok = log_up_to_date(
            last_log_term, last_log_index, term_at(self.base_index, self.base_term, self.terms, last), last
        )
        granted = grant_pre_vote(term, self.term, log_ok, self.voted_for in (NONE, source), self.leader == NONE)
        return [
            {
                "type": "pre_vote",
                "term": term if granted else self.term,
                "source": self.id,
                "dest": source,
                "granted": granted,
            }
        ]

    def receive_pre_vote(
        self, term: int, source: str, granted: bool
    ) -> Annotated[list[Message], Requires(lambda s, term, source, granted: source != s.id), Action()]:
        """Count an answer to ``request_pre_vote``; with a majority of the configuration's, stand for election."""
        if not granted:
            if term > self.term:
                self.term = term
                self.role = "follower"
                self.voted_for = NONE
                self.leader = NONE
                self.pre_votes = frozenset()
            return []
        if term != self.term + 1 or len(self.pre_votes) == 0 or self.role != "follower":
            return []  # an answer to another round, or this node asks no more
        self.pre_votes = self.pre_votes | {source}
        config = current(self.members, self.config)
        if not is_quorum(len({v for v in self.pre_votes if v in config}), len(config)):
            return []
        self.term += 1
        self.role = "candidate"
        self.voted_for = self.id
        self.votes = frozenset({self.id})
        last = self.base_index + len(self.terms)
        return [
            {
                "type": "request_vote",
                "term": self.term,
                "source": self.id,
                "dest": p,
                "last_log_term": term_at(self.base_index, self.base_term, self.terms, last),
                "last_log_index": last,
            }
            for p in others(self.id, config)
        ]

    def receive_append_entries(
        self,
        term: int,
        source: str,
        prev_log_index: int,
        prev_log_term: int,
        leader_commit: int,
        entry_terms: Terms,
        entry_values: Values,
        entry_configs: Configs,
    ) -> Annotated[
        list[Message],
        Requires(
            lambda s, term, source, prev_log_index, prev_log_term, leader_commit, entry_terms, entry_values, entry_configs: (
                source != s.id
                and leader_commit >= 0
                and well_formed(term, prev_log_index, prev_log_term, entry_terms, entry_values)
                and len(entry_configs) == len(entry_terms)
                and keeps_committed(s.base_index, s.base_term, s.terms, s.commit_index, prev_log_index, entry_terms)
            )
        ),
        # Figure 2: reply false if term < currentTerm, and change nothing.
        Action(
            lambda s, term, source, prev_log_index, prev_log_term, leader_commit, entry_terms, entry_values, entry_configs: (
                implies(
                    term < s.term,
                    prime(s.terms) == s.terms
                    and prime(s.leader) == s.leader
                    and prime(s.commit_index) == s.commit_index,
                )
            )
        ),
    ]:
        if term > self.term:
            self.term = term
            self.role = "follower"
            self.voted_for = NONE
            self.leader = NONE
            self.pre_votes = frozenset()
        if term < self.term:
            return [
                {
                    "type": "appended",
                    "term": self.term,
                    "source": self.id,
                    "dest": source,
                    "success": False,
                    "match_index": 0,
                }
            ]
        if self.role == "leader":
            return []  # another leader of my term: Election Safety says there is none
        self.role = "follower"
        self.leader = source
        self.pre_votes = frozenset()
        last_new = prev_log_index + len(entry_terms)
        start = 0
        if prev_log_index < self.base_index:
            # The entries up to the snapshot's last are committed here, so they match the leader's: skip them.
            start = min(self.base_index - prev_log_index, len(entry_terms))
        elif not append_log_ok(
            prev_log_index, prev_log_term, term_at(self.base_index, self.base_term, self.terms, prev_log_index)
        ):
            hint = self.base_index + reject_hint(self.terms, prev_log_index - self.base_index)
            return [
                {
                    "type": "appended",
                    "term": self.term,
                    "source": self.id,
                    "dest": source,
                    "success": False,
                    "match_index": hint,  # on a rejection: where this node may match
                }
            ]
        for k in range(start, len(entry_terms)):
            at = prev_log_index + k
            last = self.base_index + len(self.terms)
            if must_write(last, at, term_at(self.base_index, self.base_term, self.terms, at + 1), entry_terms[k]):
                removed = self.configs[at - self.base_index :]
                self.terms = self.terms[: at - self.base_index] + entry_terms[k:]
                self.values = self.values[: at - self.base_index] + entry_values[k:]
                self.configs = self.configs[: at - self.base_index] + entry_configs[k:]
                if any(len(c) > 0 for c in entry_configs[k:]) or any(len(c) > 0 for c in removed):
                    self.config = configuration((), self.base_config, self.configs)
                break
        self.commit_index = follower_commit_index(self.commit_index, leader_commit, last_new)
        return [
            {
                "type": "appended",
                "term": self.term,
                "source": self.id,
                "dest": source,
                "success": True,
                "match_index": last_new,
            }
        ]

    def receive_snapshot(
        self, term: int, source: str, last_index: int, last_term: int, config: Members
    ) -> Annotated[
        list[Message],
        Requires(
            lambda s, term, source, last_index, last_term, config: (
                source != s.id
                and len(config) > 0
                and 1 <= last_term <= term
                and last_index >= 1
                and snapshot_agrees(s.base_index, s.base_term, s.terms, s.commit_index, last_index, last_term)
            )
        ),
        Action(
            lambda s, term, source, last_index, last_term, config: implies(
                term < s.term, prime(s.terms) == s.terms and prime(s.base_index) == s.base_index
            )
        ),
    ]:
        """Take a leader's snapshot of the state machine up to ``last_index``, all of it now received (Figure 13)."""
        if term > self.term:
            self.term = term
            self.role = "follower"
            self.voted_for = NONE
            self.leader = NONE
            self.pre_votes = frozenset()
        if term < self.term:
            return [
                {
                    "type": "appended",
                    "term": self.term,
                    "source": self.id,
                    "dest": source,
                    "success": False,
                    "match_index": 0,
                }
            ]
        if self.role == "leader":
            return []  # another leader of my term: Election Safety says there is none
        self.role = "follower"
        self.leader = source
        self.pre_votes = frozenset()
        if last_index > self.commit_index:  # else what it holds this node has applied already
            if term_at(self.base_index, self.base_term, self.terms, last_index) == last_term:
                self.terms = self.terms[last_index - self.base_index :]  # keep the entries after it
                self.values = self.values[last_index - self.base_index :]
                self.configs = self.configs[last_index - self.base_index :]
            else:
                self.terms = []
                self.values = []
                self.configs = []
            self.base_index = last_index
            self.base_term = last_term
            self.base_config = config
            self.config = configuration((), config, self.configs)
            self.commit_index = last_index
        return [
            {
                "type": "appended",
                "term": self.term,
                "source": self.id,
                "dest": source,
                "success": True,
                "match_index": last_index,
            }
        ]

    def receive_appended(
        self, term: int, source: str, success: bool, match_index: int
    ) -> Annotated[
        list[Message],
        Requires(
            lambda s, term, source, success, match_index: (
                source != s.id and 0 <= match_index <= s.base_index + len(s.terms)
            )
        ),
        Action(),
    ]:
        if term > self.term:
            self.term = term
            self.role = "follower"
            self.voted_for = NONE
            self.leader = NONE
            self.pre_votes = frozenset()
        config = current(self.members, self.config)
        peers = targets(self.id, config, self.learners)
        if term != self.term or self.role != "leader" or source not in peers:
            return []
        self.waiting = self.waiting - {source}
        last = self.base_index + len(self.terms)
        if success and match_index > self.match_index[source]:
            self.next_index[source] = match_index + 1
            self.match_index[source] = match_index
            committed = self.commit_index
            agreed = agreed_index(acks(self.id, config, last, self.match_index))
            self.commit_index = new_commit_index(
                agreed, term_at(self.base_index, self.base_term, self.terms, agreed), self.term, self.commit_index
            )
            if self.commit_index > committed:  # tell the followers now, not at the next heartbeat
                ready = [p for p in peers if p not in self.waiting]
                self.waiting = self.waiting | frozenset(ready)
                for p in ready:
                    self.told[p] = self.commit_index
                if self.id not in config and all(
                    len(c) == 0 for c in self.configs[self.commit_index - self.base_index :]
                ):
                    # It removed itself, and the change is committed: it leads no more (§4.2.2).
                    self.role = "follower"
                    self.leader = NONE
                return [
                    append_entries(
                        self.term,
                        self.id,
                        p,
                        self.next_index[p],
                        self.base_index,
                        self.base_term,
                        self.terms,
                        self.values,
                        self.configs,
                        self.commit_index,
                    )
                    for p in ready
                ]
        if not success:
            self.next_index[source] = next_index_after_reject(
                self.next_index[source], self.match_index[source], match_index
            )
        # Send again if it rejected, lags, or missed a commit while its answer was on the way.
        if not success or self.next_index[source] <= last or self.told[source] < self.commit_index:
            self.waiting = self.waiting | {source}
            self.told[source] = self.commit_index
            return [
                append_entries(
                    self.term,
                    self.id,
                    source,
                    self.next_index[source],
                    self.base_index,
                    self.base_term,
                    self.terms,
                    self.values,
                    self.configs,
                    self.commit_index,
                )
            ]
        return []


# The model of a cluster: every server and the network at once, in which the
# five safety properties of the paper's Figure 3 are stated and checked
# (``tests/specs/raft_models.py``). A server here is a node above with its
# state as integers, and a message a tuple of integers.
#
# In the model, servers are ``1..n``, ``NIL`` is no server, a log entry is
# ``(term, value)``, and a message is a tuple of integers whose first item is
# its type:
#
#     (REQUEST_VOTE,   term, source, dest, last_log_term, last_log_index)
#     (VOTE,           term, source, dest, granted)
#     (APPEND_ENTRIES, term, source, dest, prev_log_index, prev_log_term, leader_commit, *entry)
#     (APPENDED,       term, source, dest, success, match_index)
#     (SNAPSHOT,       term, source, dest, last_index, last_term, *entries)
#
# The first configuration is servers ``1..first``; an entry whose value is ``ADD + j`` adds server ``j``, and
# one whose value is ``REMOVE + j`` removes it, never to come back. A server uses the newest configuration in
# its log, committed or not, as the node does.
#
# A snapshot carries the entries it is the state of, up to ``last_index``,
# flattened: the model keeps whole logs, so that the properties can speak of
# every entry, and a snapshot replaces a prefix of the receiver's log.
#
# A sent message stays in ``network`` and may be received any number of
# times, or never: the network may lose, repeat, delay and reorder.
#
# A node stands for election only once a majority answers its pre-vote (``Node.timeout``). The model leaves that
# out: ``start_election`` may be taken whenever a server may stand, which a pre-vote only makes rarer, so the
# properties that hold here hold with it.

NIL = 0
REQUEST_VOTE = 1
VOTE = 2
APPEND_ENTRIES = 3
APPENDED = 4
SNAPSHOT = 5
ADD = 100  # an entry's value above it adds a server; client values are below it
REMOVE = 200  # an entry's value above it removes a server

ModelLog = tuple[tuple[int, ...], ...]
Packet = tuple[int, ...]


def servers(n: int) -> list[int]:
    return list(range(1, n + 1))


def model_last_term(log: ModelLog) -> int:
    return log[-1][0] if log else 0


def model_term_at(log: ModelLog, index: int) -> int:
    """The term of the entry at ``index`` (from 1), or -1 if there is none."""
    return log[index - 1][0] if 1 <= index <= len(log) else -1


def is_prefix(prefix: ModelLog, log: ModelLog) -> bool:
    return len(prefix) <= len(log) and log[: len(prefix)] == prefix


def model_config(first: int, log: ModelLog) -> frozenset[int]:
    """The servers of the newest configuration in ``log``: the first, and each one an entry added, but those
    one removed; a server removed is never added again, so the order of the entries does not matter."""
    added = frozenset(e[1] - ADD for e in log if ADD < e[1] < REMOVE)
    return (frozenset(range(1, first + 1)) | added) - model_removed(log)


def model_removed(log: ModelLog) -> frozenset[int]:
    return frozenset(e[1] - REMOVE for e in log if e[1] > REMOVE)


def model_may_stand(first: int, log: ModelLog, commit_index: int, i: int) -> bool:
    """``may_stand``, of a log in the model: a member of its newest configuration, or of the one before its last
    change while that change is not committed."""
    changed = [k for k in range(len(log)) if log[k][1] > ADD]
    return i in model_config(first, log) or (
        len(changed) > 0
        and changed[len(changed) - 1] + 1 > commit_index
        and i in model_config(first, log[: changed[len(changed) - 1]])
    )


def model_changes_settled(log: ModelLog, commit_index: int, term: int) -> bool:
    """``changes_settled``, of a log in the model: no change after what is committed, and an entry of ``term``."""
    return all(e[1] < ADD for e in log[commit_index:]) and model_term_at(log, commit_index) == term


def flat(log: ModelLog) -> tuple[int, ...]:
    return tuple(x for entry in log for x in entry)


def snapshot_entries(m: Packet) -> ModelLog:
    return tuple((m[6 + 2 * k], m[7 + 2 * k]) for k in range(m[4]))


def send(network: tuple[Packet, ...], new: list[Packet]) -> tuple[Packet, ...]:
    sent = list(network)
    for m in new:
        if m not in sent:
            sent.append(m)
    return tuple(sent)


@spec(
    init=Init(
        lambda s: (
            s.current_term == {i: 0 for i in servers(s.n)}
            and s.voted_for == {i: NIL for i in servers(s.n)}
            and s.log == {i: () for i in servers(s.n)}
            and s.commit_index == {i: 0 for i in servers(s.n)}
            and s.role == {i: "follower" for i in servers(s.n)}
            and s.votes == {i: frozenset() for i in servers(s.n)}
            and s.next_index == {i: {j: 1 for j in servers(s.n)} for i in servers(s.n)}
            and s.match_index == {i: {j: 0 for j in servers(s.n)} for i in servers(s.n)}
            and s.network == ()
            and s.elected == frozenset()
            and s.committed == frozenset()
        )
    ),
    # At most one leader can be elected in a given term.
    election_safety=Invariant(lambda s: all(implies(a[0] == b[0], a[1] == b[1]) for a in s.elected for b in s.elected)),
    # A leader never overwrites or deletes entries in its log; it only appends.
    leader_append_only=ActionInvariant(
        lambda s: all(
            implies(
                s.role[i] == "leader"
                and prime(s.role[i]) == "leader"
                and prime(s.current_term[i]) == s.current_term[i],
                is_prefix(s.log[i], prime(s.log[i])),
            )
            for i in servers(s.n)
        )
    ),
    # If two logs contain an entry with the same index and term, the logs are identical up to that index.
    log_matching=Invariant(
        lambda s: all(
            implies(s.log[i][k - 1][0] == s.log[j][k - 1][0], s.log[i][:k] == s.log[j][:k])
            for i in servers(s.n)
            for j in servers(s.n)
            for k in range(1, min(len(s.log[i]), len(s.log[j])) + 1)
        )
    ),
    # An entry committed in a term is in the log of every leader of a later term.
    leader_completeness=Invariant(
        lambda s: all(
            implies(
                s.role[i] == "leader" and s.current_term[i] > c[3],
                c[0] <= len(s.log[i]) and s.log[i][c[0] - 1] == (c[1], c[2]),
            )
            for c in s.committed
            for i in servers(s.n)
        )
    ),
    # No two servers apply different entries at the same index: every committed
    # entry is recorded, and the record holds one entry per index.
    state_machine_safety=Invariant(
        lambda s: (
            all(implies(a[0] == b[0], a[1:3] == b[1:3]) for a in s.committed for b in s.committed)
            and all(
                any(c[0] == k and (c[1], c[2]) == s.log[i][k - 1] for c in s.committed)
                for i in servers(s.n)
                for k in range(1, s.commit_index[i] + 1)
            )
        )
    ),
)
class RaftSpec(Protocol):
    n: Constant[int]
    first: Constant[int]  # servers in the first configuration; the others may be added
    values: Constant[frozenset[int]]
    current_term: State[dict[int, int]]
    voted_for: State[dict[int, int]]
    log: State[dict[int, ModelLog]]
    commit_index: State[dict[int, int]]
    role: State[dict[int, Role]]
    votes: State[dict[int, frozenset[int]]]
    next_index: State[dict[int, dict[int, int]]]
    match_index: State[dict[int, dict[int, int]]]
    network: State[tuple[Packet, ...]]
    elected: Ghost[frozenset[tuple[int, ...]]]
    committed: Ghost[frozenset[tuple[int, ...]]]

    # A server's own steps.

    def restart(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n)),
        Action(
            lambda s, i: (
                prime(s.role) == {**s.role, i: "follower"}
                and prime(s.votes) == {**s.votes, i: frozenset()}
                and prime(s.next_index) == {**s.next_index, i: {j: 1 for j in servers(s.n)}}
                and prime(s.match_index) == {**s.match_index, i: {j: 0 for j in servers(s.n)}}
                and prime(s.commit_index) == {**s.commit_index, i: 0}
            )
        ),
    ]: ...

    def start_election(
        self, i: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i: (
                i in servers(s.n) and s.role[i] != "leader" and model_may_stand(s.first, s.log[i], s.commit_index[i], i)
            )
        ),
        Action(
            lambda s, i: (
                prime(s.current_term) == {**s.current_term, i: s.current_term[i] + 1}
                and prime(s.role) == {**s.role, i: "candidate"}
                and prime(s.voted_for) == {**s.voted_for, i: i}
                and prime(s.votes) == {**s.votes, i: frozenset({i})}
                and prime(s.network)
                == send(
                    s.network,
                    [
                        (REQUEST_VOTE, s.current_term[i] + 1, i, j, model_last_term(s.log[i]), len(s.log[i]))
                        for j in servers(s.n)
                        if j != i
                    ],
                )
            )
        ),
    ]: ...

    def become_leader(
        self, i: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i: (
                i in servers(s.n)
                and s.role[i] == "candidate"
                and is_quorum(len(s.votes[i] & model_config(s.first, s.log[i])), len(model_config(s.first, s.log[i])))
            )
        ),
        Action(
            lambda s, i: (
                prime(s.role) == {**s.role, i: "leader"}
                and prime(s.next_index) == {**s.next_index, i: {j: len(s.log[i]) + 1 for j in servers(s.n)}}
                and prime(s.match_index) == {**s.match_index, i: {j: 0 for j in servers(s.n)}}
                and prime(s.elected) == s.elected | {(s.current_term[i], i)}
            )
        ),
    ]: ...

    def step_down(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n) and s.role[i] == "leader"),
        Action(lambda s, i: prime(s.role) == {**s.role, i: "follower"}),
    ]: ...

    def client_request(
        self, i: int, v: int
    ) -> Annotated[
        None,
        Requires(lambda s, i, v: i in servers(s.n) and v in s.values and s.role[i] == "leader"),
        Action(lambda s, i, v: prime(s.log) == {**s.log, i: (*s.log[i], (s.current_term[i], v))}),
    ]: ...

    def add_member(
        self, i: int, j: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i, j: (
                i in servers(s.n)
                and j in servers(s.n)
                and s.role[i] == "leader"
                and j not in model_config(s.first, s.log[i])
                and j not in model_removed(s.log[i])
                and model_changes_settled(s.log[i], s.commit_index[i], s.current_term[i])
            )
        ),
        Action(lambda s, i, j: prime(s.log) == {**s.log, i: (*s.log[i], (s.current_term[i], ADD + j))}),
    ]: ...

    def remove_member(
        self, i: int, j: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i, j: (
                i in servers(s.n)
                and j in model_config(s.first, s.log[i])
                and len(model_config(s.first, s.log[i])) > 1
                and s.role[i] == "leader"
                and model_changes_settled(s.log[i], s.commit_index[i], s.current_term[i])
            )
        ),
        Action(lambda s, i, j: prime(s.log) == {**s.log, i: (*s.log[i], (s.current_term[i], REMOVE + j))}),
    ]: ...

    def send_append_entries(
        self, i: int, j: int
    ) -> Annotated[
        None,
        Requires(lambda s, i, j: i in servers(s.n) and j in servers(s.n) and i != j and s.role[i] == "leader"),
        Action(
            lambda s, i, j: (
                prime(s.network)
                == send(
                    s.network,
                    [
                        (
                            APPEND_ENTRIES,
                            s.current_term[i],
                            i,
                            j,
                            s.next_index[i][j] - 1,
                            max(model_term_at(s.log[i], s.next_index[i][j] - 1), 0),
                            s.commit_index[i],
                            *(s.log[i][s.next_index[i][j] - 1] if s.next_index[i][j] <= len(s.log[i]) else ()),
                        )
                    ],
                )
            )
        ),
    ]: ...

    def advance_commit_index(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n) and s.role[i] == "leader" and s.leader_commit(i) > s.commit_index[i]),
        Action(
            lambda s, i: (
                prime(s.commit_index) == {**s.commit_index, i: s.leader_commit(i)}
                and prime(s.committed)
                == s.committed
                | {
                    (k, *s.log[i][k - 1], s.current_term[i])
                    for k in range(s.commit_index[i] + 1, s.leader_commit(i) + 1)
                }
            )
        ),
    ]: ...

    def send_snapshot(
        self, i: int, j: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i, j: (
                i in servers(s.n) and j in servers(s.n) and i != j and s.role[i] == "leader" and s.commit_index[i] >= 1
            )
        ),
        Action(
            lambda s, i, j: (
                prime(s.network)
                == send(
                    s.network,
                    [
                        (
                            SNAPSHOT,
                            s.current_term[i],
                            i,
                            j,
                            s.commit_index[i],
                            model_term_at(s.log[i], s.commit_index[i]),
                            *flat(s.log[i][: s.commit_index[i]]),
                        )
                    ],
                )
            )
        ),
    ]: ...

    # Receiving the message at position k of the network, at its destination m[3].
    # A message with a newer term first makes its receiver adopt the term and follow.

    def receive_request_vote(
        self, k: int
    ) -> Annotated[
        None,
        # The node drops a request from a server not a member while it knows a leader: here, as the network may
        # lose any message, every request may be taken.
        Requires(lambda s, k: k < len(s.network) and s.network[k][0] == REQUEST_VOTE),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.network[k][3]: s.term_on(s.network[k])}
                and prime(s.role) == {**s.role, s.network[k][3]: s.role_on(s.network[k])}
                and prime(s.voted_for)
                == {
                    **s.voted_for,
                    s.network[k][3]: s.network[k][2] if s.grants(s.network[k]) else s.vote_on(s.network[k]),
                }
                and prime(s.network)
                == send(
                    s.network,
                    [
                        (
                            VOTE,
                            s.term_on(s.network[k]),
                            s.network[k][3],
                            s.network[k][2],
                            1 if s.grants(s.network[k]) else 0,
                        )
                    ],
                )
            )
        ),
    ]: ...

    def receive_vote(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.network) and s.network[k][0] == VOTE and s.network[k][1] >= s.current_term[s.network[k][3]]
            )
        ),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.network[k][3]: s.term_on(s.network[k])}
                and prime(s.role) == {**s.role, s.network[k][3]: s.role_on(s.network[k])}
                and prime(s.voted_for) == {**s.voted_for, s.network[k][3]: s.vote_on(s.network[k])}
                and prime(s.votes)
                == (
                    {**s.votes, s.network[k][3]: s.votes[s.network[k][3]] | {s.network[k][2]}}
                    if s.network[k][1] == s.current_term[s.network[k][3]] and s.network[k][4] == 1
                    else s.votes
                )
            )
        ),
    ]: ...

    def receive_append_entries(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.network)
                and s.network[k][0] == APPEND_ENTRIES
                and not (s.role[s.network[k][3]] == "leader" and s.network[k][1] == s.current_term[s.network[k][3]])
            )
        ),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.network[k][3]: s.term_on(s.network[k])}
                and prime(s.voted_for) == {**s.voted_for, s.network[k][3]: s.vote_on(s.network[k])}
                and prime(s.role)
                == {
                    **s.role,
                    s.network[k][3]: (
                        "follower" if s.network[k][1] >= s.current_term[s.network[k][3]] else s.role[s.network[k][3]]
                    ),
                }
                and prime(s.log) == {**s.log, s.network[k][3]: s.log_on(s.network[k])}
                and prime(s.commit_index) == {**s.commit_index, s.network[k][3]: s.commit_on(s.network[k])}
                and prime(s.committed)
                == s.committed
                | {
                    (c, *s.log_on(s.network[k])[c - 1], s.network[k][1])
                    for c in range(s.commit_index[s.network[k][3]] + 1, s.commit_on(s.network[k]) + 1)
                }
                and prime(s.network)
                == send(
                    s.network,
                    [
                        (
                            APPENDED,
                            s.term_on(s.network[k]),
                            s.network[k][3],
                            s.network[k][2],
                            1 if s.accepts(s.network[k]) else 0,
                            s.network[k][4] + (len(s.network[k]) - 7) // 2
                            if s.accepts(s.network[k])
                            else reject_hint([e[0] for e in s.log[s.network[k][3]]], s.network[k][4]),
                        )
                    ],
                )
            )
        ),
    ]: ...

    def receive_appended(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.network)
                and s.network[k][0] == APPENDED
                and (
                    s.network[k][1] > s.current_term[s.network[k][3]]
                    or (s.network[k][1] == s.current_term[s.network[k][3]] and s.role[s.network[k][3]] == "leader")
                )
            )
        ),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.network[k][3]: s.term_on(s.network[k])}
                and prime(s.role) == {**s.role, s.network[k][3]: s.role_on(s.network[k])}
                and prime(s.voted_for) == {**s.voted_for, s.network[k][3]: s.vote_on(s.network[k])}
                and prime(s.next_index)
                == (
                    s.next_index
                    if s.network[k][1] > s.current_term[s.network[k][3]]
                    else {
                        **s.next_index,
                        s.network[k][3]: {
                            **s.next_index[s.network[k][3]],
                            s.network[k][2]: (
                                (
                                    s.network[k][5] + 1
                                    if s.network[k][5] > s.match_index[s.network[k][3]][s.network[k][2]]
                                    else s.next_index[s.network[k][3]][s.network[k][2]]
                                )
                                if s.network[k][4] == 1
                                else next_index_after_reject(
                                    s.next_index[s.network[k][3]][s.network[k][2]],
                                    s.match_index[s.network[k][3]][s.network[k][2]],
                                    s.network[k][5],
                                )
                            ),
                        },
                    }
                )
                and prime(s.match_index)
                == (
                    {
                        **s.match_index,
                        s.network[k][3]: {
                            **s.match_index[s.network[k][3]],
                            s.network[k][2]: max(s.network[k][5], s.match_index[s.network[k][3]][s.network[k][2]]),
                        },
                    }
                    if s.network[k][1] == s.current_term[s.network[k][3]] and s.network[k][4] == 1
                    else s.match_index
                )
            )
        ),
    ]: ...

    def receive_snapshot(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.network)
                and s.network[k][0] == SNAPSHOT
                and not (s.role[s.network[k][3]] == "leader" and s.network[k][1] == s.current_term[s.network[k][3]])
            )
        ),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.network[k][3]: s.term_on(s.network[k])}
                and prime(s.voted_for) == {**s.voted_for, s.network[k][3]: s.vote_on(s.network[k])}
                and prime(s.role)
                == {
                    **s.role,
                    s.network[k][3]: (
                        "follower" if s.network[k][1] >= s.current_term[s.network[k][3]] else s.role[s.network[k][3]]
                    ),
                }
                and prime(s.log) == {**s.log, s.network[k][3]: s.log_after_snapshot(s.network[k])}
                and prime(s.commit_index) == {**s.commit_index, s.network[k][3]: s.commit_after_snapshot(s.network[k])}
                and prime(s.committed)
                == s.committed
                | {
                    (c, *s.log_after_snapshot(s.network[k])[c - 1], s.network[k][1])
                    for c in range(s.commit_index[s.network[k][3]] + 1, s.commit_after_snapshot(s.network[k]) + 1)
                }
                and prime(s.network)
                == send(
                    s.network,
                    [
                        (
                            APPENDED,
                            s.term_on(s.network[k]),
                            s.network[k][3],
                            s.network[k][2],
                            1 if s.network[k][1] >= s.current_term[s.network[k][3]] else 0,
                            s.network[k][4] if s.network[k][1] >= s.current_term[s.network[k][3]] else 0,
                        )
                    ],
                )
            )
        ),
    ]: ...

    # What a server makes of a message, as functions of the message.

    def term_on(self, m: Packet) -> Pure[int]:
        return max(self.current_term[m[3]], m[1])

    def role_on(self, m: Packet) -> Pure[Role]:
        return "follower" if m[1] > self.current_term[m[3]] else self.role[m[3]]

    def vote_on(self, m: Packet) -> Pure[int]:
        return NIL if m[1] > self.current_term[m[3]] else self.voted_for[m[3]]

    def grants(self, m: Packet) -> Pure[bool]:
        return grant_vote(
            m[1],
            self.term_on(m),
            log_up_to_date(m[4], m[5], model_last_term(self.log[m[3]]), len(self.log[m[3]])),
            self.vote_on(m) in (NIL, m[2]),
        )

    def accepts(self, m: Packet) -> Pure[bool]:
        return m[1] >= self.current_term[m[3]] and append_log_ok(m[4], m[5], model_term_at(self.log[m[3]], m[4]))

    def log_on(self, m: Packet) -> Pure[ModelLog]:
        log = self.log[m[3]]
        if self.accepts(m) and len(m) > 7 and must_write(len(log), m[4], model_term_at(log, m[4] + 1), m[7]):
            return (*log[: m[4]], (m[7], m[8]))
        return log

    def commit_on(self, m: Packet) -> Pure[int]:
        if not self.accepts(m):
            return self.commit_index[m[3]]
        return follower_commit_index(self.commit_index[m[3]], m[6], m[4] + (len(m) - 7) // 2)

    def snapshot_taken(self, m: Packet) -> Pure[bool]:
        """Whether the receiver takes a snapshot: from a leader of its term or later, and past what it committed."""
        return m[1] >= self.current_term[m[3]] and m[4] > self.commit_index[m[3]]

    def log_after_snapshot(self, m: Packet) -> Pure[ModelLog]:
        """The snapshot's entries, then the receiver's after them if it holds the snapshot's last (Figure 13)."""
        log = self.log[m[3]]
        if not self.snapshot_taken(m):
            return log
        keep = log[m[4] :] if model_term_at(log, m[4]) == m[5] else ()
        return (*snapshot_entries(m), *keep)

    def commit_after_snapshot(self, m: Packet) -> Pure[int]:
        return m[4] if self.snapshot_taken(m) else self.commit_index[m[3]]

    def leader_commit(self, i: int) -> Pure[int]:
        acks = [
            len(self.log[i]) if j == i else self.match_index[i][j]
            for j in sorted(model_config(self.first, self.log[i]))
        ]
        agreed = agreed_index(acks)
        return new_commit_index(agreed, model_term_at(self.log[i], agreed), self.current_term[i], self.commit_index[i])
