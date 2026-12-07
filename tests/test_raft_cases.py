"""Raft's cases one at a time, on the node that runs: dqlite's Raft tests, as clusterio's node has them.

canonical/dqlite tests its Raft with a case for each rule: a vote refused for each reason, a pre-vote, each way
an append-entries message is refused, a configuration rolled back, a stale answer ignored, a snapshot from a
deposed leader (test/raft/integration/test_election.c, test_replication.c, test_snapshot.c, test_membership.c,
test_apply.c and test_tick.c). Tanny checks the node over every message of small models, and ``test_raft.py``
over random runs; these name each rule, with a test that fails on the line that breaks it. Every action here
is checked against the clauses on ``raft.Node`` too.
"""

from __future__ import annotations

from typing import Any

import pytest
from clauses import Clauses, snapshot

from clusterio import raft
from clusterio.raft import NONE, NOOP

NODE = Clauses(raft.Node)
THREE = ("a", "b", "c")


class Checked:
    """A ``raft.Node`` whose every action is checked against its clauses."""

    def __init__(self, node: raft.Node):
        NODE.check(None, node)
        self.node = node

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self.node, name)
        if not callable(attribute):
            return attribute

        def action(*args: Any) -> Any:
            before = snapshot(self.node)
            out = attribute(*args)
            NODE.check(before, self.node)
            return out

        return action


def node(id: str = "a", members: raft.Members = THREE, terms: tuple[int, ...] = (), **state: Any) -> Checked:
    """A node with a log of entries of ``terms``, its term the last of them unless given."""
    state.setdefault("term", terms[-1] if terms else 0)
    state.setdefault("configs", [()] * len(terms))
    return Checked(
        raft.Node(
            id=id, members=members, terms=list(terms), values=[f"v{k}" for k in range(1, len(terms) + 1)], **state
        )
    )


def elect(n: Checked, *voters: str) -> list[raft.Message]:
    """Make ``n`` leader by the pre-votes and votes of ``voters``: the append-entries it sends as it leads."""
    n.timeout()
    term = n.term + 1
    for v in voters:
        n.receive_pre_vote(term, v, True)
    out: list[raft.Message] = []
    for v in voters:
        out = n.receive_vote(term, v, True) or out
    assert n.role == "leader" and n.term == term
    return out


def deliver(nodes: dict[str, Checked], messages: list[raft.Message]) -> list[raft.Message]:
    """Each message to its node's action for it, as ``clusterio.replica`` does: what they send back."""
    out: list[raft.Message] = []
    for m in messages:
        n = nodes[str(m["dest"])]
        if m["type"] == "request_pre_vote":
            out += n.receive_request_pre_vote(m["term"], m["source"], m["last_log_term"], m["last_log_index"])
        elif m["type"] == "pre_vote":
            out += n.receive_pre_vote(m["term"], m["source"], m["granted"])
        elif m["type"] == "request_vote":
            out += n.receive_request_vote(m["term"], m["source"], m["last_log_term"], m["last_log_index"])
        elif m["type"] == "vote":
            out += n.receive_vote(m["term"], m["source"], m["granted"])
        elif m["type"] == "append_entries":
            out += n.receive_append_entries(
                m["term"],
                m["source"],
                m["prev_log_index"],
                m["prev_log_term"],
                m["leader_commit"],
                m["entry_terms"],
                m["entry_values"],
                m["entry_configs"],
            )
        elif m["type"] == "appended":
            out += n.receive_appended(m["term"], m["source"], m["success"], m["match_index"])
        else:
            raise AssertionError(m)
    return out


def run(nodes: dict[str, Checked], messages: list[raft.Message], cut: frozenset[str] = frozenset()) -> None:
    """Deliver until no message is left, dropping those to or from a node in ``cut``."""
    while messages:
        messages = deliver(nodes, [m for m in messages if m["dest"] not in cut and m["source"] not in cut])


def append(
    n: Checked, term: int, prev: int, prev_term: int, terms: list[int], commit: int = 0, configs: Any = None
) -> raft.Message:
    """``n`` receives append-entries from "b", leader of ``term``: its one answer."""
    [answer] = n.receive_append_entries(
        term,
        "b",
        prev,
        prev_term,
        commit,
        terms,
        [f"new{prev + k + 1}" for k in range(len(terms))],
        configs if configs is not None else [()] * len(terms),
    )
    return answer


# Votes (test_election.c).


def test_a_vote_is_granted_again_to_the_candidate_it_went_to() -> None:
    b = node("b", terms=(1,))
    for _ in range(2):
        [vote] = b.receive_request_vote(2, "a", 1, 1)
        assert vote["granted"] and b.voted_for == "a"


@pytest.mark.parametrize(
    "last_term, last_index, granted",
    [
        (2, 3, True),  # the same log
        (2, 4, True),  # longer, of the same last term
        (3, 1, True),  # shorter, of a later last term
        (1, 5, False),  # longer, of an earlier last term
        (2, 2, False),  # shorter, of the same last term
    ],
)
def test_a_vote_goes_only_to_a_log_at_least_as_up_to_date(last_term: int, last_index: int, granted: bool) -> None:
    b = node("b", terms=(1, 2, 2))
    [vote] = b.receive_request_vote(3, "a", last_term, last_index)
    assert vote["granted"] is granted and b.term == 3
    assert b.voted_for == ("a" if granted else NONE)


def test_a_vote_for_an_earlier_term_is_refused_and_says_the_later_one() -> None:
    b = node("b", term=5)
    [vote] = b.receive_request_vote(4, "a", 0, 0)
    assert not vote["granted"] and vote["term"] == 5 and b.term == 5 and b.voted_for == NONE


def test_one_vote_per_term() -> None:
    b = node("b", terms=(1,))
    [first] = b.receive_request_vote(2, "a", 1, 1)
    [second] = b.receive_request_vote(2, "c", 1, 1)
    assert first["granted"] and not second["granted"] and b.voted_for == "a"
    [later] = b.receive_request_vote(3, "c", 1, 1)  # a later term frees the vote
    assert later["granted"] and b.voted_for == "c"


@pytest.mark.parametrize("members", [("a", "b"), ("a", "b", "c", "d", "e")])
def test_a_candidate_leads_once_a_majority_votes_and_not_before(members: raft.Members) -> None:
    a = node(members=members)
    a.timeout()
    others = [m for m in members if m != "a"]
    for m in others:
        a.receive_pre_vote(1, m, True)
    assert a.role == "candidate"
    needed = len(members) // 2  # votes but its own
    for m in others[: needed - 1]:
        a.receive_vote(1, m, True)
        assert a.role == "candidate"
    a.receive_vote(1, others[needed - 1], True)
    assert a.role == "leader"


def test_a_vote_refused_leaves_a_candidate_standing_and_a_later_term_ends_it() -> None:
    a = node()
    a.timeout()
    a.receive_pre_vote(1, "b", True)
    a.receive_vote(1, "b", False)
    assert a.role == "candidate" and a.term == 1
    a.receive_vote(2, "c", False)
    assert a.role == "follower" and a.term == 2 and a.voted_for == NONE


def test_a_vote_from_an_earlier_election_is_not_counted() -> None:
    a = node()
    a.timeout()
    a.receive_pre_vote(1, "b", True)
    a.timeout()
    a.receive_pre_vote(2, "b", True)
    assert a.term == 2
    a.receive_vote(1, "c", True)  # c voted for a in term 1
    assert a.role == "candidate"


# Pre-votes (test_election.c: preVote, preVoteWithcandidateCrash, preVoteNoStaleVotes; rejectIfHasLeader).


def test_a_timeout_asks_who_would_vote_and_raises_no_term() -> None:
    a, b = node(terms=(1, 1)), node("b", terms=(1,))
    asks = a.timeout()
    assert {m["dest"] for m in asks} == {"b", "c"} and {m["type"] for m in asks} == {"request_pre_vote"}
    assert asks[0]["term"] == 2 and asks[0]["last_log_term"] == 1 and asks[0]["last_log_index"] == 2
    assert (a.term, a.voted_for, a.role, a.pre_votes) == (1, NONE, "follower", {"a"})
    before = snapshot(b.node)
    [answer] = deliver({"b": b}, [asks[0]])
    assert answer == {"type": "pre_vote", "term": 2, "source": "b", "dest": "a", "granted": True}
    assert b.node == before  # answering changes nothing: no term, no vote


def test_a_majority_of_pre_votes_makes_a_candidate_of_the_next_term() -> None:
    a = node(terms=(1,))
    a.timeout()
    requests = a.receive_pre_vote(2, "b", True)
    assert a.role == "candidate" and a.term == 2 and a.voted_for == "a"
    assert sorted(m["dest"] for m in requests) == ["b", "c"] and {m["type"] for m in requests} == {"request_vote"}
    assert a.receive_pre_vote(2, "c", True) == [] and a.term == 2  # one more answer: nothing more


def test_a_pre_vote_is_refused_while_a_leader_is_known() -> None:
    b = node("b", terms=(1,), leader="c")
    [answer] = b.receive_request_pre_vote(2, "a", 1, 1)
    assert not answer["granted"] and answer["term"] == 1
    b.forget_leader()
    [answer] = b.receive_request_pre_vote(2, "a", 1, 1)
    assert answer["granted"]


@pytest.mark.parametrize(
    "term, last_term, last_index, voted_for, granted",
    [
        (3, 2, 2, NONE, True),
        (3, 1, 5, NONE, False),  # a log behind
        (2, 2, 2, NONE, True),  # this node's term: its vote is free
        (2, 2, 2, "c", False),  # this node's term, its vote gone to another
        (2, 2, 2, "a", True),  # or to the asker
        (1, 2, 2, NONE, False),  # an earlier term
    ],
)
def test_a_pre_vote_is_granted_as_a_vote_would_be(
    term: int, last_term: int, last_index: int, voted_for: str, granted: bool
) -> None:
    b = node("b", terms=(1, 2), voted_for=voted_for)
    [answer] = b.receive_request_pre_vote(term, "a", last_term, last_index)
    assert answer["granted"] is granted and answer["term"] == (term if granted else 2)


def test_a_pre_vote_from_another_round_is_not_counted() -> None:
    a = node(terms=(1,))
    a.timeout()  # asks for term 2
    a.receive_pre_vote(2, "b", False)  # b is in term 2: a learns it, and stops asking
    assert a.term == 2 and a.pre_votes == frozenset()
    a.receive_pre_vote(2, "c", True)  # c's answer to the question of term 2
    assert a.role == "follower" and a.term == 2
    a.timeout()  # asks for term 3
    assert a.receive_pre_vote(2, "c", True) == [] and a.role == "follower"


def test_a_refusal_teaches_its_term_so_the_most_up_to_date_log_can_win() -> None:
    """a's log is the most up to date, its term the oldest; b's term is later and its log behind; c is down.

    b asks, and a refuses: b's log is behind. a asks for term 4, and b refuses: b is in term 5 already. Without
    b's term in the refusal, a would ask for term 4 forever, and neither could ever lead.
    """
    a, b = node(terms=(1, 3), term=3), node("b", terms=(1,), term=5)
    nodes = {"a": a, "b": b}
    run(nodes, b.timeout(), cut=frozenset("c"))
    assert b.role == "follower" and b.term == 5
    run(nodes, a.timeout(), cut=frozenset("c"))
    assert a.term == 5 and a.role == "follower"  # refused, it learned b's term
    run(nodes, a.timeout(), cut=frozenset("c"))
    assert a.role == "leader" and a.term == 6 and b.leader == "a"


def test_a_server_cut_off_raises_no_term_and_deposes_no_leader_when_back() -> None:
    nodes = {x: node(x) for x in THREE}
    run(nodes, elect(nodes["a"], "b"))
    for _ in range(10):  # c hears from no one, and asks, time after time
        nodes["c"].timeout()
    assert nodes["c"].term == 1
    run(nodes, nodes["c"].timeout())  # back: a and b know their leader, and say no
    assert nodes["a"].role == "leader" and nodes["a"].term == 1 and nodes["c"].term == 1


def test_a_candidate_that_wins_no_election_in_time_asks_again() -> None:
    a = node()
    a.timeout()
    a.receive_pre_vote(1, "b", True)
    assert a.role == "candidate" and a.term == 1
    asks = a.timeout()
    assert a.role == "follower" and a.term == 1 and a.voted_for == "a" and asks[0]["term"] == 2


def test_a_follower_that_may_not_stand_forgets_its_leader_in_time_and_would_vote() -> None:
    """A server that joins stands for nothing until its log names it; a member may need its vote meanwhile."""
    d = node("d", members=(), term=1, leader="a")
    [answer] = d.receive_request_pre_vote(2, "a", 0, 0)
    assert not answer["granted"]
    d.forget_leader()
    [answer] = d.receive_request_pre_vote(2, "a", 0, 0)
    assert answer["granted"] and d.term == 1


# Append-entries, as a follower takes it (test_replication.c: recv*).


def test_entries_of_an_earlier_term_are_refused_and_change_nothing() -> None:
    a = node(terms=(1, 2), term=3, commit_index=1)
    before = snapshot(a.node)
    answer = append(a, 2, 2, 2, [2], commit=3)
    assert not answer["success"] and answer["term"] == 3 and a.node == before


def test_entries_past_the_end_of_the_log_are_refused_with_where_it_ends() -> None:
    a = node(terms=(1, 1))
    answer = append(a, 1, 5, 1, [1])
    assert not answer["success"] and answer["match_index"] == 2 and a.leader == "b"


def test_entries_whose_previous_term_differs_are_refused_with_where_that_term_starts() -> None:
    a = node(terms=(1, 2, 2, 2), term=3)
    answer = append(a, 3, 4, 3, [3])
    assert not answer["success"] and answer["match_index"] == 1  # before every entry of term 2
    assert a.terms == [1, 2, 2, 2]


def test_conflicting_entries_are_replaced_from_the_first_conflict() -> None:
    a = node(terms=(1, 2, 2, 2), term=2)
    answer = append(a, 3, 1, 1, [1, 3])
    assert answer["success"] and answer["match_index"] == 3
    assert a.terms == [1, 1, 3] and a.values == ["v1", "new2", "new3"]


def test_entries_held_already_are_kept_and_answered_alike_twice() -> None:
    a = node(terms=(1, 1, 1))
    first = append(a, 1, 0, 0, [1, 1])  # older than what it holds: its third entry stays
    second = append(a, 1, 0, 0, [1, 1])
    assert first == second and first["match_index"] == 2 and a.values == ["v1", "v2", "v3"]


def test_a_follower_commits_up_to_the_leaders_commit_within_what_it_matched() -> None:
    a = node(terms=(1, 1, 1, 1))
    append(a, 1, 1, 1, [1], commit=9)
    assert a.commit_index == 2  # the leader sent up to 2: past it, its log may not be the leader's
    append(a, 1, 4, 1, [], commit=3)
    assert a.commit_index == 3
    append(a, 1, 0, 0, [], commit=1)
    assert a.commit_index == 3  # never back


def test_entries_after_a_snapshot_match_on_its_last_entry() -> None:
    a = node(terms=(), term=2, base_index=3, base_term=2, commit_index=3)
    assert append(a, 2, 3, 2, [2])["success"] and a.terms == [2]
    answer = append(a, 2, 1, 1, [1, 2, 2, 2])  # from before the snapshot: those it holds already
    assert answer["success"] and answer["match_index"] == 5 and a.base_index == 3 and a.terms == [2, 2]


@pytest.mark.parametrize("term", [1, 2])
def test_a_candidate_follows_a_leader_of_its_term_or_a_later_one(term: int) -> None:
    a = node()
    a.timeout()
    a.receive_pre_vote(1, "c", True)
    assert a.role == "candidate"
    assert append(a, term, 0, 0, [])["success"]
    assert a.role == "follower" and a.leader == "b" and a.term == term and a.pre_votes == frozenset()


# A change of members that a new leader overwrites (test_replication.c: recvRollbackConfiguration*).


def test_an_overwritten_change_falls_back_to_the_first_configuration() -> None:
    a = node(terms=(1,))
    append(a, 1, 1, 1, [1], configs=[("a", "b", "c", "d")])
    assert a.config == ("a", "b", "c", "d")
    append(a, 2, 1, 1, [2])
    assert a.config == () and raft.current(a.members, a.config) == THREE


def test_an_overwritten_change_falls_back_to_the_change_before() -> None:
    a = node(terms=(1,))
    append(a, 1, 1, 1, [1, 1], configs=[("a", "b"), ("a", "b", "d")], commit=2)
    assert a.config == ("a", "b", "d")
    append(a, 2, 2, 1, [2])
    assert a.config == ("a", "b")


def test_an_overwritten_change_falls_back_to_the_snapshots_configuration() -> None:
    a = node(terms=(), term=1, base_index=2, base_term=1, base_config=("a", "b"), config=("a", "b"), commit_index=2)
    append(a, 1, 2, 1, [1], configs=[("a", "b", "d")])
    assert a.config == ("a", "b", "d")
    append(a, 2, 2, 1, [2])
    assert a.config == ("a", "b")


# Answers, as a leader takes them (test_replication.c: result*, send*).


def test_a_new_leader_sends_every_follower_its_first_entry_at_once() -> None:
    a = node(terms=(1, 1))
    out = elect(a, "b")
    assert sorted(m["dest"] for m in out) == ["b", "c"]
    assert all(m["prev_log_index"] == 2 and m["entry_values"] == [NOOP] for m in out)


def test_answers_of_an_earlier_term_or_to_a_follower_are_ignored() -> None:
    a = node()
    elect(a, "b")
    before = snapshot(a.node)
    assert a.receive_appended(0, "b", True, 1) == [] and a.node == before
    c = node("c", term=1, leader="a")
    before = snapshot(c.node)
    assert c.receive_appended(1, "b", True, 0) == [] and c.node == before


def test_an_answer_of_a_later_term_ends_a_leadership() -> None:
    a = node()
    elect(a, "b")
    a.receive_appended(5, "c", False, 0)
    assert (a.role, a.term, a.leader, a.voted_for) == ("follower", 5, NONE, NONE)


def test_a_refusal_backs_up_to_where_the_follower_may_match_and_sends_from_there() -> None:
    a = node(terms=(1, 1, 1, 1))
    elect(a, "b")
    [again] = a.receive_appended(a.term, "c", False, 2)
    assert again["prev_log_index"] == 2 and again["entry_terms"] == [1, 1, a.term]
    [again] = a.receive_appended(a.term, "c", False, 0)
    assert again["prev_log_index"] == 0 and len(again["entry_terms"]) == 5


def test_a_leader_sends_new_entries_to_followers_not_waiting_and_a_heartbeat_to_all() -> None:
    a = node()
    elect(a, "b")
    a.receive_appended(1, "b", True, 1)  # b answered: a commits, and tells b at once
    a.receive_appended(1, "b", True, 1)  # b answered that too; c answered nothing
    [out] = a.propose(["x"])
    assert out["dest"] == "b" and out["entry_values"] == ["x"]
    assert sorted(m["dest"] for m in a.heartbeat()) == ["b", "c"]


def test_an_entry_of_a_deposed_leader_is_overwritten_and_never_committed() -> None:
    nodes = {x: node(x) for x in THREE}
    run(nodes, elect(nodes["a"], "b"))
    nodes["a"].propose(["lost"])  # no one hears of it
    nodes["a"].step_down()
    nodes["c"].timeout()  # c too heard from no leader in time: it would vote
    run(nodes, nodes["b"].timeout(), cut=frozenset("a"))
    assert nodes["b"].role == "leader" and nodes["b"].term == 2
    run(nodes, nodes["b"].propose(["kept"]) + nodes["b"].heartbeat())
    assert "lost" not in nodes["a"].values and nodes["a"].values == nodes["b"].values
    assert nodes["a"].commit_index == nodes["b"].commit_index == 3


# Snapshots (test_snapshot.c).


def test_a_follower_behind_the_leaders_snapshot_is_sent_the_snapshot() -> None:
    a = node(terms=(1,), term=1, base_index=5, base_term=1, commit_index=6)
    elect(a, "b")
    [out] = a.receive_appended(a.term, "c", False, 0)
    assert out == {"type": "snapshot", "term": a.term, "source": "a", "dest": "c"}


def test_a_snapshot_of_an_earlier_term_is_refused_and_changes_nothing() -> None:
    a = node(terms=(1, 2), term=3)
    before = snapshot(a.node)
    [answer] = a.receive_snapshot(2, "b", 5, 2, THREE)
    assert not answer["success"] and a.node == before


def test_a_snapshot_of_what_is_committed_changes_nothing_and_is_acknowledged() -> None:
    a = node(terms=(1, 1, 1), commit_index=3)
    [answer] = a.receive_snapshot(1, "b", 2, 1, THREE)
    assert answer["success"] and answer["match_index"] == 2 and a.base_index == 0 and a.terms == [1, 1, 1]


@pytest.mark.parametrize("last_term, kept", [(1, ["v3", "v4"]), (2, [])])
def test_a_snapshot_keeps_the_entries_after_it_if_its_last_one_matches(last_term: int, kept: list[str]) -> None:
    a = node(terms=(1, 1, 1, 1), term=2)
    [answer] = a.receive_snapshot(2, "b", 2, last_term, THREE)
    assert answer["success"] and (a.base_index, a.base_term, a.commit_index) == (2, last_term, 2)
    assert a.values == kept


# Changes of members (test_membership.c, test_assign.c).


def test_a_change_waits_for_the_last_to_commit_and_for_an_entry_of_the_leaders_term() -> None:
    a = node(terms=(1,))
    elect(a, "b")

    def settled() -> bool:
        return raft.changes_settled(a.base_index, a.base_term, a.terms, a.configs, a.commit_index, a.term)

    assert not settled()  # a new leader that has committed nothing of its term (the erratum to §4.1)
    a.receive_appended(a.term, "b", True, 2)
    assert settled()
    a.change_members("add d", ("a", "b", "c", "d"))
    assert not settled()  # the change is not committed
    a.receive_appended(a.term, "b", True, 3)
    a.receive_appended(a.term, "c", True, 3)
    assert settled()


@pytest.mark.parametrize(
    "new, ok",
    [
        (("a", "b", "c", "d"), True),
        (("a", "b"), True),
        (THREE, False),  # the same members: no change
        (("a", "b", "c", "d", "e"), False),  # two at once
        (("a", "b", "d"), False),  # one out and one in
        ((), False),
    ],
)
def test_a_change_adds_or_removes_exactly_one_member(new: raft.Members, ok: bool) -> None:
    assert raft.changes_one(THREE, new) is ok


def test_a_leader_that_removes_the_others_commits_the_change_alone() -> None:
    """Found by test_raft.py once pre-votes kept the removed servers from deposing it: no answer comes to commit
    a change that leaves the leader a majority by itself, so the change commits as it is appended."""
    a = node(members=("a", "b"))
    elect(a, "b")
    a.receive_appended(a.term, "b", True, 1)
    a.change_members("removes b", ("a",))
    assert a.commit_index == 2


def test_a_server_added_again_starts_from_nothing_whatever_it_held_before() -> None:
    """Found by test_members.py once pre-votes kept a leader in place: c, back with new data, was counted at what
    it had held, so each refusal backed up no further than that, and it never got the log's first entry."""
    a = node(terms=(1,))
    elect(a, "b", "c")
    a.receive_appended(a.term, "b", True, 2)
    a.receive_appended(a.term, "c", True, 2)
    a.change_members("removes c", ("a", "b"))
    a.receive_appended(a.term, "b", True, 3)
    a.change_members("adds c", THREE)
    assert (a.match_index["c"], a.next_index["c"]) == (0, a.base_index + len(a.terms))
    assert a.receive_appended(a.term, "c", False, 0) and a.next_index["c"] == 1  # it holds nothing: from the start


def test_a_server_whose_removal_is_not_committed_stands_though_it_was_removed_before() -> None:
    """Removed, added again, then removing itself: restarted, it knows only of commits from before it was added
    again. Its last change, its removal, may not be committed: the members before it, itself among them, may
    need it, as the only server with that change may be the only one whose log a majority would vote for."""
    configs: list[raft.Members] = [(), ("b",), (), ("a", "b"), ("b",)]
    a = node(members=("a", "b"), terms=(1, 1, 1, 1, 1), configs=configs, config=("b",), commit_index=2)
    assert raft.may_stand("a", a.members, a.base_index, a.base_config, a.configs, a.commit_index)
    # The removal known committed: removed, it stands no more.
    assert not raft.may_stand("a", a.members, a.base_index, a.base_config, a.configs, 5)
