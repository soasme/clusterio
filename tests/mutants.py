"""Plant known Raft bugs in clusterio.spec and check the tests find each: ``make mutants``.

``spec.py`` holds the decisions the node runs and the spec checks, so one
bug breaks both. A mutant the tests miss is a hole in them.
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

SPEC = Path(__file__).parent.parent / "src" / "clusterio" / "spec.py"

MUTANTS = {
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
}


def main(command: list[str]) -> int:
    original = SPEC.read_text()
    missed = []
    try:
        for name, (before, after) in MUTANTS.items():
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
    sys.exit(main(sys.argv[1:] or [sys.executable, "-m", "pytest", "-x", "-q", "tests/test_raft.py"]))
