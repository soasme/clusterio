"""Raft, as clusterio runs it, written with Temporal Typing.

The functions at the top are the decisions of Raft over plain integers.
``clusterio.raft`` calls them to run a node, and ``RaftSpec`` calls them to
describe every node and the network at once, so the model checker checks
the code the nodes run. ``tests/specs`` holds the models Tanny checks.

``RaftSpec`` follows canonical/raft-tla (raft.tla, © 2026 Canonical Ltd.,
CC BY-NC-SA 4.0, https://github.com/canonical/raft-tla), action for action
and invariant for invariant. In it, servers are ``1..n``, ``NIL`` is no
server, a log entry is ``(term, value)``, and a message is a tuple of
integers whose first item is its type:

    (REQUEST_VOTE,      term, source, dest, last_log_term, last_log_index)
    (VOTE,              term, source, dest, granted)
    (APPEND_ENTRIES,    term, source, dest, prev_log_index, prev_log_term, commit_index, *entry)
    (APPENDED,          term, source, dest, success, match_index)

As in raft.tla, the network is a set that only grows: a message may be
lost, delayed, reordered or delivered more than once. ``messages`` keeps
the set in the order it was sent, so that an action can pick a message by
its position.
"""

from __future__ import annotations

from typing import Annotated, Literal, Protocol

from temporal_typing import Action, Constant, Init, Invariant, Pure, Requires, State, implies, prime, spec

# Decisions shared with clusterio.raft.


def is_quorum(count: int, size: int) -> bool:
    """Whether ``count`` servers of ``size`` are a majority."""
    return count * 2 > size


def log_up_to_date(last_log_term: int, last_log_index: int, my_last_term: int, my_last_index: int) -> bool:
    """Whether a candidate's log is at least as up to date as mine."""
    return last_log_term > my_last_term or (last_log_term == my_last_term and last_log_index >= my_last_index)


def grant_vote(term: int, current_term: int, log_ok: bool, free: bool) -> bool:
    """Whether to vote for a candidate; ``free`` says I have not voted for another in this term."""
    return term == current_term and log_ok and free


def append_log_ok(prev_log_index: int, prev_log_term: int, my_term_at_prev: int) -> bool:
    """Whether my log matches the leader's at ``prev_log_index``; ``my_term_at_prev`` is -1 past my log's end."""
    return prev_log_index == 0 or my_term_at_prev == prev_log_term


def must_write(log_length: int, prev_log_index: int, my_term_at_next: int, entry_term: int) -> bool:
    """Whether an entry after ``prev_log_index`` must replace my log from there on."""
    return log_length == prev_log_index or my_term_at_next != entry_term


def agreed_index(acks: list[int]) -> int:
    """The highest index a majority holds, given each server's highest matching index."""
    return sorted(acks)[(len(acks) - 1) // 2]


def new_commit_index(agreed: int, agreed_term: int, current_term: int, commit_index: int) -> int:
    """A leader commits only entries of its own term."""
    return agreed if agreed > 0 and agreed_term == current_term else commit_index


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


def peers(n: int, i: int) -> list[int]:
    return [*range(1, i), *range(i + 1, n + 1)]


def last_term(log: Log) -> int:
    return log[-1][0] if log else 0


def term_at(log: Log, index: int) -> int:
    """The term of the entry at ``index`` (from 1), or -1 if there is none."""
    return log[index - 1][0] if 1 <= index <= len(log) else -1


def last_index_of_term(log: Log, term: int) -> int:
    return max([0, *[n if log[n - 1][0] == term else 0 for n in range(1, len(log) + 1)]])


def is_prefix(prefix: Log, log: Log) -> bool:
    return len(prefix) <= len(log) and log[: len(prefix)] == prefix


def send(messages: tuple[Message, ...], new: list[Message]) -> tuple[Message, ...]:
    sent = list(messages)
    for m in new:
        if m not in sent:
            sent.append(m)
    return tuple(sent)


def leader_commit_index(n: int, i: int, term: int, log: Log, commit_index: int, match: dict[int, int]) -> int:
    agreed = agreed_index([len(log) if k == i else match[k] for k in servers(n)])
    return new_commit_index(agreed, term_at(log, agreed), term, commit_index)


def append_entries_message(n: int, i: int, j: int, term: int, log: Log, commit_index: int, next_index: int) -> Message:
    prev = next_index - 1
    last = min(len(log), next_index)
    entry = log[next_index - 1] if next_index <= last else ()
    return (APPEND_ENTRIES, term, i, j, prev, max(term_at(log, prev), 0), min(commit_index, last), *entry)


@spec(
    init=Init(
        lambda s: (
            s.messages == ()
            and s.current_term == {i: 1 for i in servers(s.n)}
            and s.role == {i: "follower" for i in servers(s.n)}
            and s.voted_for == {i: NIL for i in servers(s.n)}
            and s.votes_responded == {i: frozenset() for i in servers(s.n)}
            and s.votes_granted == {i: frozenset() for i in servers(s.n)}
            and s.next_index == {i: {j: 1 for j in servers(s.n)} for i in servers(s.n)}
            and s.match_index == {i: {j: 0 for j in servers(s.n)} for i in servers(s.n)}
            and s.log == {i: () for i in servers(s.n)}
            and s.commit_index == {i: 0 for i in servers(s.n)}
        )
    ),
    send_invariant=Invariant(lambda s: all(m[1] <= s.current_term[m[2]] and m[2] != m[3] for m in s.messages)),
    log_inv=Invariant(
        lambda s: all(
            is_prefix(s.log[i][: s.commit_index[i]], s.log[j][: s.commit_index[j]])
            or is_prefix(s.log[j][: s.commit_index[j]], s.log[i][: s.commit_index[i]])
            for i in servers(s.n)
            for j in servers(s.n)
        )
    ),
    more_than_one_leader_inv=Invariant(
        lambda s: all(
            implies(
                s.current_term[i] == s.current_term[j] and s.role[i] == "leader" and s.role[j] == "leader",
                i == j,
            )
            for i in servers(s.n)
            for j in servers(s.n)
        )
    ),
    election_safety_inv=Invariant(
        lambda s: all(
            implies(
                s.role[i] == "leader",
                last_index_of_term(s.log[i], s.current_term[i]) >= last_index_of_term(s.log[j], s.current_term[i]),
            )
            for i in servers(s.n)
            for j in servers(s.n)
        )
    ),
    log_matching_inv=Invariant(
        lambda s: all(
            implies(s.log[i][n - 1][0] == s.log[j][n - 1][0], s.log[i][:n] == s.log[j][:n])
            for i in servers(s.n)
            for j in servers(s.n)
            for n in range(1, min(len(s.log[i]), len(s.log[j])) + 1)
        )
    ),
    quorum_log_inv=Invariant(
        lambda s: all(
            not is_quorum(
                sum(0 if is_prefix(s.log[i][: s.commit_index[i]], s.log[j]) else 1 for j in servers(s.n)), s.n
            )
            for i in servers(s.n)
        )
    ),
    leader_completeness_inv=Invariant(
        lambda s: all(
            implies(
                s.role[leader] == "leader" and s.current_term[i] <= s.current_term[leader],
                is_prefix(s.log[i][: s.commit_index[i]], s.log[leader]),
            )
            for i in servers(s.n)
            for leader in servers(s.n)
        )
    ),
)
class RaftSpec(Protocol):
    n: Constant[int]
    values: Constant[frozenset[int]]
    messages: State[tuple[Message, ...]]
    current_term: State[dict[int, int]]
    role: State[dict[int, Role]]
    voted_for: State[dict[int, int]]
    votes_responded: State[dict[int, frozenset[int]]]
    votes_granted: State[dict[int, frozenset[int]]]
    next_index: State[dict[int, dict[int, int]]]
    match_index: State[dict[int, dict[int, int]]]
    log: State[dict[int, Log]]
    commit_index: State[dict[int, int]]

    def restart(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n)),
        Action(
            lambda s, i: (
                prime(s.role) == {**s.role, i: "follower"}
                and prime(s.votes_responded) == {**s.votes_responded, i: frozenset()}
                and prime(s.votes_granted) == {**s.votes_granted, i: frozenset()}
                and prime(s.next_index) == {**s.next_index, i: {j: 1 for j in servers(s.n)}}
                and prime(s.match_index) == {**s.match_index, i: {j: 0 for j in servers(s.n)}}
                and prime(s.commit_index) == {**s.commit_index, i: 0}
            )
        ),
    ]: ...

    def timeout(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n) and s.role[i] != "leader"),
        Action(
            lambda s, i: (
                prime(s.role) == {**s.role, i: "candidate"}
                and prime(s.current_term) == {**s.current_term, i: s.current_term[i] + 1}
                and prime(s.voted_for) == {**s.voted_for, i: i}
                and prime(s.votes_responded) == {**s.votes_responded, i: frozenset({i})}
                and prime(s.votes_granted) == {**s.votes_granted, i: frozenset({i})}
                and prime(s.messages)
                == send(
                    s.messages,
                    [
                        (REQUEST_VOTE, s.current_term[i] + 1, i, j, last_term(s.log[i]), len(s.log[i]))
                        for j in peers(s.n, i)
                    ],
                )
            )
        ),
    ]: ...

    def append_entries(
        self, i: int, j: int
    ) -> Annotated[
        None,
        Requires(lambda s, i, j: i in servers(s.n) and j in servers(s.n) and i != j and s.role[i] == "leader"),
        Action(
            lambda s, i, j: (
                prime(s.messages)
                == send(
                    s.messages,
                    [
                        append_entries_message(
                            s.n, i, j, s.current_term[i], s.log[i], s.commit_index[i], s.next_index[i][j]
                        )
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
            lambda s, i: i in servers(s.n) and s.role[i] == "candidate" and is_quorum(len(s.votes_granted[i]), s.n)
        ),
        Action(
            lambda s, i: (
                prime(s.role) == {**s.role, i: "leader"}
                and prime(s.next_index) == {**s.next_index, i: {j: len(s.log[i]) + 1 for j in servers(s.n)}}
                and prime(s.match_index) == {**s.match_index, i: {j: 0 for j in servers(s.n)}}
            )
        ),
    ]: ...

    def client_request(
        self, i: int, v: int
    ) -> Annotated[
        None,
        Requires(lambda s, i, v: i in servers(s.n) and v in s.values and s.role[i] == "leader"),
        Action(lambda s, i, v: prime(s.log) == {**s.log, i: (*s.log[i], (s.current_term[i], v))}),
    ]: ...

    def advance_commit_index(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n) and s.role[i] == "leader"),
        Action(
            lambda s, i: (
                prime(s.commit_index)
                == {
                    **s.commit_index,
                    i: leader_commit_index(s.n, i, s.current_term[i], s.log[i], s.commit_index[i], s.match_index[i]),
                }
            )
        ),
    ]: ...

    def leader_step_down(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in servers(s.n) and s.role[i] == "leader"),
        Action(lambda s, i: prime(s.role) == {**s.role, i: "follower"}),
    ]: ...

    # Receive(m): the message at position k, for its destination m[3] from its source m[2].

    def update_term(
        self, k: int
    ) -> Annotated[
        None,
        Requires(lambda s, k: k < len(s.messages) and s.messages[k][1] > s.current_term[s.messages[k][3]]),
        Action(
            lambda s, k: (
                prime(s.current_term) == {**s.current_term, s.messages[k][3]: s.messages[k][1]}
                and prime(s.role) == {**s.role, s.messages[k][3]: "follower"}
                and prime(s.voted_for) == {**s.voted_for, s.messages[k][3]: NIL}
            )
        ),
    ]: ...

    def handle_request_vote(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.messages)
                and s.messages[k][0] == REQUEST_VOTE
                and s.messages[k][1] <= s.current_term[s.messages[k][3]]
            )
        ),
        Action(
            lambda s, k: (
                prime(s.voted_for)
                == ({**s.voted_for, s.messages[k][3]: s.messages[k][2]} if s.granted(s.messages[k]) else s.voted_for)
                and prime(s.messages)
                == send(
                    s.messages,
                    [
                        (
                            VOTE,
                            s.current_term[s.messages[k][3]],
                            s.messages[k][3],
                            s.messages[k][2],
                            1 if s.granted(s.messages[k]) else 0,
                        )
                    ],
                )
            )
        ),
    ]: ...

    def handle_vote(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.messages)
                and s.messages[k][0] == VOTE
                and s.messages[k][1] == s.current_term[s.messages[k][3]]
            )
        ),
        Action(
            lambda s, k: (
                prime(s.votes_responded)
                == {**s.votes_responded, s.messages[k][3]: s.votes_responded[s.messages[k][3]] | {s.messages[k][2]}}
                and prime(s.votes_granted)
                == (
                    {**s.votes_granted, s.messages[k][3]: s.votes_granted[s.messages[k][3]] | {s.messages[k][2]}}
                    if s.messages[k][4] == 1
                    else s.votes_granted
                )
            )
        ),
    ]: ...

    def handle_append_entries(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.messages)
                and s.messages[k][0] == APPEND_ENTRIES
                and s.messages[k][1] <= s.current_term[s.messages[k][3]]
                and (s.rejects(s.messages[k]) or s.role[s.messages[k][3]] != "leader")
            )
        ),
        Action(
            lambda s, k: (
                prime(s.role)
                == (
                    {**s.role, s.messages[k][3]: "follower"}
                    if s.messages[k][1] == s.current_term[s.messages[k][3]] and s.role[s.messages[k][3]] == "candidate"
                    else s.role
                )
                and prime(s.messages)
                == send(
                    s.messages,
                    [
                        (
                            APPENDED,
                            s.current_term[s.messages[k][3]],
                            s.messages[k][3],
                            s.messages[k][2],
                            0 if s.rejects(s.messages[k]) else 1,
                            0 if s.rejects(s.messages[k]) else s.messages[k][4] + (1 if len(s.messages[k]) > 7 else 0),
                        )
                    ],
                )
                and prime(s.commit_index)
                == (
                    {**s.commit_index, s.messages[k][3]: s.messages[k][6]}
                    if not s.rejects(s.messages[k]) and s.messages[k][6] > s.commit_index[s.messages[k][3]]
                    else s.commit_index
                )
                and prime(s.log)
                == (
                    {
                        **s.log,
                        s.messages[k][3]: (
                            *s.log[s.messages[k][3]][: s.messages[k][4]],
                            (s.messages[k][7], s.messages[k][8]),
                        ),
                    }
                    if not s.rejects(s.messages[k])
                    and len(s.messages[k]) > 7
                    and must_write(
                        len(s.log[s.messages[k][3]]),
                        s.messages[k][4],
                        term_at(s.log[s.messages[k][3]], s.messages[k][4] + 1),
                        s.messages[k][7],
                    )
                    else s.log
                )
            )
        ),
    ]: ...

    def handle_appended(
        self, k: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, k: (
                k < len(s.messages)
                and s.messages[k][0] == APPENDED
                and s.messages[k][1] == s.current_term[s.messages[k][3]]
                and s.role[s.messages[k][3]] == "leader"
            )
        ),
        Action(
            lambda s, k: (
                prime(s.next_index)
                == {
                    **s.next_index,
                    s.messages[k][3]: {
                        **s.next_index[s.messages[k][3]],
                        s.messages[k][2]: (
                            (
                                s.messages[k][5] + 1
                                if s.messages[k][5] > s.match_index[s.messages[k][3]][s.messages[k][2]]
                                else s.next_index[s.messages[k][3]][s.messages[k][2]]
                            )
                            if s.messages[k][4] == 1
                            else next_index_after_reject(
                                s.next_index[s.messages[k][3]][s.messages[k][2]],
                                s.match_index[s.messages[k][3]][s.messages[k][2]],
                            )
                        ),
                    },
                }
                and prime(s.match_index)
                == {
                    **s.match_index,
                    s.messages[k][3]: {
                        **s.match_index[s.messages[k][3]],
                        s.messages[k][2]: (
                            max(s.messages[k][5], s.match_index[s.messages[k][3]][s.messages[k][2]])
                            if s.messages[k][4] == 1
                            else s.match_index[s.messages[k][3]][s.messages[k][2]]
                        ),
                    },
                }
            )
        ),
    ]: ...

    def granted(self, m: Message) -> Pure[bool]:
        """Whether m[3] grants the vote m asks for."""
        return grant_vote(
            m[1],
            self.current_term[m[3]],
            log_up_to_date(m[4], m[5], last_term(self.log[m[3]]), len(self.log[m[3]])),
            self.voted_for[m[3]] in (NIL, m[2]),
        )

    def rejects(self, m: Message) -> Pure[bool]:
        """Whether m[3] rejects the entries m appends."""
        return m[1] < self.current_term[m[3]] or (
            self.role[m[3]] != "leader" and not append_log_ok(m[4], m[5], term_at(self.log[m[3]], m[4]))
        )
