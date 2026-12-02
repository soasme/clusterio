"""Raft, as clusterio runs it, written with Temporal Typing.

The functions at the top are Raft's decisions over plain integers, the rules
of Figure 2 of the Raft paper (Ongaro and Ousterhout, "In Search of an
Understandable Consensus Algorithm", 2014). ``clusterio.raft`` calls them to
run a node; ``RaftSpec`` calls them to describe every node and the network
at once, so the model checker checks the decisions the nodes make.
``tests/specs`` holds the models Tanny checks.

``RaftSpec`` states the five safety properties of the paper's Figure 3:
Election Safety, Leader Append-Only, Log Matching, Leader Completeness and
State Machine Safety. Two ghost variables keep the history they speak of:
``elected``, each ``(term, server)`` that won an election, and
``committed``, each ``(index, term, value, commit_term)`` a server has
counted as committed.

In the model, servers are ``1..n``, ``NIL`` is no server, a log entry is
``(term, value)``, and a message is a tuple of integers whose first item is
its type:

    (REQUEST_VOTE,   term, source, dest, last_log_term, last_log_index)
    (VOTE,           term, source, dest, granted)
    (APPEND_ENTRIES, term, source, dest, prev_log_index, prev_log_term, leader_commit, *entry)
    (APPENDED,       term, source, dest, success, match_index)

A sent message stays in ``network`` and may be received any number of
times, or never: the network may lose, repeat, delay and reorder.
"""

from __future__ import annotations

from typing import Annotated, Literal, Protocol

from temporal_typing import (
    Action,
    ActionInvariant,
    Constant,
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

# Decisions shared with clusterio.raft: the rules of the paper's Figure 2.


def is_quorum(count: int, size: int) -> bool:
    """Whether ``count`` servers of ``size`` are a majority."""
    return count * 2 > size


def log_up_to_date(last_log_term: int, last_log_index: int, my_last_term: int, my_last_index: int) -> bool:
    """Whether a candidate's log is at least as up to date as mine (§5.4.1)."""
    return last_log_term > my_last_term or (last_log_term == my_last_term and last_log_index >= my_last_index)


def grant_vote(term: int, current_term: int, log_ok: bool, free: bool) -> bool:
    """Whether to vote for a candidate; ``free`` says I have not voted for another in this term."""
    return term == current_term and log_ok and free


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


def next_index_after_reject(next_index: int, match_index: int) -> int:
    return max(next_index - 1, match_index + 1)


# The specification.

NIL = 0
REQUEST_VOTE = 1
VOTE = 2
APPEND_ENTRIES = 3
APPENDED = 4

Role = Literal["follower", "candidate", "leader"]
Log = tuple[tuple[int, ...], ...]
Message = tuple[int, ...]


def servers(n: int) -> list[int]:
    return list(range(1, n + 1))


def last_term(log: Log) -> int:
    return log[-1][0] if log else 0


def term_at(log: Log, index: int) -> int:
    """The term of the entry at ``index`` (from 1), or -1 if there is none."""
    return log[index - 1][0] if 1 <= index <= len(log) else -1


def is_prefix(prefix: Log, log: Log) -> bool:
    return len(prefix) <= len(log) and log[: len(prefix)] == prefix


def send(network: tuple[Message, ...], new: list[Message]) -> tuple[Message, ...]:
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
    values: Constant[frozenset[int]]
    current_term: State[dict[int, int]]
    voted_for: State[dict[int, int]]
    log: State[dict[int, Log]]
    commit_index: State[dict[int, int]]
    role: State[dict[int, Role]]
    votes: State[dict[int, frozenset[int]]]
    next_index: State[dict[int, dict[int, int]]]
    match_index: State[dict[int, dict[int, int]]]
    network: State[tuple[Message, ...]]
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
        Requires(lambda s, i: i in servers(s.n) and s.role[i] != "leader"),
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
                        (REQUEST_VOTE, s.current_term[i] + 1, i, j, last_term(s.log[i]), len(s.log[i]))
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
        Requires(lambda s, i: i in servers(s.n) and s.role[i] == "candidate" and is_quorum(len(s.votes[i]), s.n)),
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
                            max(term_at(s.log[i], s.next_index[i][j] - 1), 0),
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

    # Receiving the message at position k of the network, at its destination m[3].
    # A message with a newer term first makes its receiver adopt the term and follow.

    def receive_request_vote(
        self, k: int
    ) -> Annotated[
        None,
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
                            s.network[k][4] + (len(s.network[k]) - 7) // 2 if s.accepts(s.network[k]) else 0,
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

    # What a server makes of a message, as functions of the message.

    def term_on(self, m: Message) -> Pure[int]:
        return max(self.current_term[m[3]], m[1])

    def role_on(self, m: Message) -> Pure[Role]:
        return "follower" if m[1] > self.current_term[m[3]] else self.role[m[3]]

    def vote_on(self, m: Message) -> Pure[int]:
        return NIL if m[1] > self.current_term[m[3]] else self.voted_for[m[3]]

    def grants(self, m: Message) -> Pure[bool]:
        return grant_vote(
            m[1],
            self.term_on(m),
            log_up_to_date(m[4], m[5], last_term(self.log[m[3]]), len(self.log[m[3]])),
            self.vote_on(m) in (NIL, m[2]),
        )

    def accepts(self, m: Message) -> Pure[bool]:
        return m[1] >= self.current_term[m[3]] and append_log_ok(m[4], m[5], term_at(self.log[m[3]], m[4]))

    def log_on(self, m: Message) -> Pure[Log]:
        log = self.log[m[3]]
        if self.accepts(m) and len(m) > 7 and must_write(len(log), m[4], term_at(log, m[4] + 1), m[7]):
            return (*log[: m[4]], (m[7], m[8]))
        return log

    def commit_on(self, m: Message) -> Pure[int]:
        if not self.accepts(m):
            return self.commit_index[m[3]]
        return follower_commit_index(self.commit_index[m[3]], m[6], m[4] + (len(m) - 7) // 2)

    def leader_commit(self, i: int) -> Pure[int]:
        acks = [len(self.log[i]) if j == i else self.match_index[i][j] for j in servers(self.n)]
        agreed = agreed_index(acks)
        return new_commit_index(agreed, term_at(self.log[i], agreed), self.current_term[i], self.commit_index[i])
