"""Plant known Raft bugs in clusterio.raft and check the tests find each: ``make mutants``.

``raft.py`` holds the decisions the node runs and the model of a cluster
checks, so one bug in them breaks both; and the node's own bodies, which
Tanny and the simulation check against the clauses on ``Node``. A mutant the
tests miss is a hole in them.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from pathlib import Path

SPEC = Path(__file__).parent.parent / "src" / "clusterio" / "raft.py"

MUTANTS = {
    "a server added again is counted at what it held before": (
        "            if p not in before:  # new, or back with other data: what it held before counts no more",
        "            if p not in self.next_index:",
    ),
    "vote twice in a term": (
        "return term == current_term and log_ok and free",
        "return term == current_term and log_ok",
    ),
    "vote for a stale log": (
        "return term == current_term and log_ok and free",
        "return term == current_term and free",
    ),
    "commit an entry of an earlier term": (
        "return agreed if agreed > commit_index and agreed_term == current_term else commit_index",
        "return agreed if agreed > commit_index else commit_index",
    ),
    "follow the leader's commit past what matched": (
        "return max(commit_index, min(leader_commit, last_new_index))",
        "return max(commit_index, leader_commit)",
    ),
    "commit without a majority": (
        "return sorted(acks)[(len(acks) - 1) // 2]",
        "return max(acks)",
    ),
    "half is a quorum": ("return count * 2 > size", "return count * 2 >= size"),
    "append without the log check": (
        "return prev_log_index == 0 or my_term_at_prev == prev_log_term",
        "return True",
    ),
    "keep a conflicting entry": (
        "return log_length == prev_log_index or my_term_at_next != entry_term",
        "return log_length == prev_log_index",
    ),
    "back up one entry at a time": (
        "return max(min(next_index - 1, hint + 1), match_index + 1)",
        "return max(next_index - 1, match_index + 1)",
    ),
    # In the node's bodies.
    "forget the vote it gave": ("            self.voted_for = source\n", "            pass\n"),
    "truncate the terms but not the values": (
        "self.values = self.values[: at - self.base_index] + entry_values[k:]",
        "self.values = self.values + entry_values[k:]",
    ),
    "follow a leader of an older term": (
        '        if term < self.term:\n            return [\n                {\n                    "type": "appended",\n'
        '                    "term": self.term,\n                    "source": self.id,\n'
        '                    "dest": source,\n                    "success": False,\n'
        '                    "match_index": 0,\n                }\n            ]\n        if self.role == "leader":\n'
        "            return []  # another leader of my term: Election Safety says there is none\n"
        '        self.role = "follower"\n        self.leader = source\n        self.pre_votes = frozenset()\n'
        "        last_new",
        '        if term < self.term - 1:\n            return [\n                {\n                    "type": "appended",\n'
        '                    "term": self.term,\n                    "source": self.id,\n'
        '                    "dest": source,\n                    "success": False,\n'
        '                    "match_index": 0,\n                }\n            ]\n        if self.role == "leader":\n'
        "            return []  # another leader of my term: Election Safety says there is none\n"
        '        self.role = "follower"\n        self.leader = source\n        self.pre_votes = frozenset()\n'
        "        last_new",
    ),
    # Pre-votes.
    "grant a pre-vote while a leader is known": (
        "return (term > current_term or (term == current_term and free)) and log_ok and leaderless",
        "return (term > current_term or (term == current_term and free)) and log_ok",
    ),
    "grant a pre-vote to a stale log": (
        "return (term > current_term or (term == current_term and free)) and log_ok and leaderless",
        "return (term > current_term or (term == current_term and free)) and leaderless",
    ),
    "stand without a majority of pre-votes": (
        "        if not is_quorum(len({v for v in self.pre_votes if v in config}), len(config)):\n            return []\n"
        "        self.term += 1",
        "        self.term += 1",
    ),
    "count a pre-vote of another round": (
        'if term != self.term + 1 or len(self.pre_votes) == 0 or self.role != "follower":',
        'if len(self.pre_votes) == 0 or self.role != "follower":',
    ),
    "a pre-vote refused teaches no term": (
        "        if not granted:\n            if term > self.term:",
        "        if not granted:\n            if False:",
    ),
    "a node that may not stand never forgets its leader": (
        "        self.leader = NONE\n\n    def set_learners",
        "        pass\n\n    def set_learners",
    ),
    # Compaction and snapshots.
    "compaction forgets the base term": (
        "        self.base_term = term_at(self.base_index, self.base_term, self.terms, index)\n",
        "",
    ),
    "skip entries past the snapshot": (
        "start = min(self.base_index - prev_log_index, len(entry_terms))",
        "start = len(entry_terms)",
    ),
    "a snapshot keeps a conflicting log": (
        "            if term_at(self.base_index, self.base_term, self.terms, last_index) == last_term:",
        "            if True:",
    ),
    "a snapshot is not counted committed": (
        "            self.config = configuration((), config, self.configs)\n            self.commit_index = last_index\n",
        "            self.config = configuration((), config, self.configs)\n",
    ),
    # Adding members.
    "change members again before the last change commits": (
        "    return all(len(c) == 0 for c in configs[commit_index - base_index :]) and (",
        "    return (",
    ),
    "change members before committing an entry of its term": (
        "    return all(len(c) == 0 for c in configs[commit_index - base_index :]) and (\n"
        "        term_at(base_index, base_term, terms, commit_index) == term\n    )",
        "    return all(len(c) == 0 for c in configs[commit_index - base_index :])",
    ),
    "count the votes of servers that are not members": (
        "        if not is_quorum(len({v for v in self.votes if v in config}), len(config)):",
        "        if not is_quorum(len(self.votes), len(config)):",
    ),
    "a follower keeps a configuration a leader overwrote": (
        "                if any(len(c) > 0 for c in entry_configs[k:]) or any(len(c) > 0 for c in removed):",
        "                if any(len(c) > 0 for c in entry_configs[k:]):",
    ),
    "a snapshot loses its configuration": (
        "            self.config = configuration((), config, self.configs)\n",
        "",
    ),
    # Removing members, and learners.
    "a leader that removed itself counts itself": (
        "    return ([last] if id in config else []) + [match_index[p] for p in others(id, config)]",
        "    return [last] + [match_index[p] for p in others(id, config)]",
    ),
    "a leader counts its learners": (
        "        agreed = agreed_index(acks(self.id, config, last, self.match_index))\n            self.commit_index",
        "        agreed = agreed_index([last] + [self.match_index[p] for p in peers if p != self.id])\n"
        "            self.commit_index",
    ),
    "a leader that removed itself leads on": (
        "                    # It removed itself, and the change is committed: it leads no more (§4.2.2).\n"
        '                    self.role = "follower"\n',
        "                    # It removed itself, and the change is committed: it leads no more (§4.2.2).\n"
        "                    pass\n",
    ),
    "a leader sends nothing to learners": (
        "    return others(id, config) + tuple(p for p in learners if p not in config and p != id)",
        "    return others(id, config)",
    ),
    "a leader that removed itself never stands again": (
        "    changed = [k for k in range(len(configs)) if len(configs[k]) > 0]\n",
        "    changed: list[int] = []\n",
    ),
    "a lone leader's change waits for an answer that never comes": (
        "        # It counts at once: a leader that removed the other members holds a majority of the new configuration\n"
        "        # alone, and no answer will come to commit it.\n"
        "        agreed = agreed_index(acks(self.id, config, last, self.match_index))\n"
        "        self.commit_index = new_commit_index(\n"
        "            agreed, term_at(self.base_index, self.base_term, self.terms, agreed), self.term, self.commit_index\n"
        "        )\n",
        "",
    ),
    "a removed server's vote requests are taken up": (
        "        if len(config) > 0 and source not in config and self.leader != NONE:\n",
        "        if False:\n",
    ),
}


def shard(names: list[str]) -> list[str]:
    """The ``k``-th of ``n`` shares of ``names``, for ``SHARD=k/n`` (``k`` from 1), as CI splits a run; all without it."""
    k, n = map(int, os.environ.get("SHARD", "1/1").split("/"))
    return names[k - 1 :: n]


def exit_on_signals() -> None:
    """Make a kill or a closed terminal exit as Ctrl-C does, through ``finally``: the planted code is taken out."""

    def leave(signum: int, _: object) -> None:
        raise SystemExit(128 + signum)

    for sig in (signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, leave)


def main(command: list[str]) -> int:
    exit_on_signals()
    original = SPEC.read_text()
    missed = []
    try:
        for name in shard(list(MUTANTS)):
            before, after = MUTANTS[name]
            assert before in original, name
            SPEC.write_text(original.replace(before, after))
            caught = subprocess.run(command, capture_output=True).returncode != 0
            print(f"{'caught' if caught else 'MISSED'}  {name}", flush=True)
            if not caught:
                missed.append(name)
    finally:
        SPEC.write_text(original)
    return 1 if missed else 0


if __name__ == "__main__":
    # The simulation first, as it is quicker; then Tanny on the node's own models.
    default = (
        "uv run pytest -x -q tests/test_raft_cases.py"
        " tests/test_members.py::test_a_candidate_counts_only_the_votes_of_members"
        " tests/test_members.py::test_a_node_drops_a_vote_request_from_a_server_not_a_member"
        " tests/test_members.py::test_a_leader_that_removed_itself_stands_until_the_change_commits"
        " tests/test_compaction.py::test_a_follower_takes_the_entries_past_its_snapshot_from_a_message_that_starts_before_it"
        " tests/test_raft.py"
        " && uv run tanny check --workers 4 --root src tests/specs/node_models.py"
    )
    sys.exit(main(sys.argv[1:] or ["sh", "-c", default]))
