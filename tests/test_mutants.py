"""Every planted bug still has its code to change: a mutant whose code moved would plant nothing, and pass."""

from __future__ import annotations

import signal
import subprocess
import sys
from pathlib import Path

import api_mutants
import mutants
import pytest


@pytest.mark.parametrize("name", list(mutants.MUTANTS))
def test_each_raft_mutant_has_its_code(name: str) -> None:
    before, after = mutants.MUTANTS[name]
    assert mutants.SPEC.read_text().count(before) == 1 and before != after


@pytest.mark.parametrize("name", list(api_mutants.MUTANTS))
def test_each_api_mutant_has_its_code(name: str) -> None:
    file, before, after, tests = api_mutants.MUTANTS[name]
    assert (api_mutants.SRC / file).read_text().count(before) == 1 and before != after
    root = api_mutants.SRC.parent.parent
    for test in tests:
        file, _, name = test.partition("::")
        assert (root / file).exists() and (not name or f"def {name}(" in (root / file).read_text()), test


def test_the_shards_of_a_run_plant_each_mutant_once(monkeypatch: pytest.MonkeyPatch) -> None:
    names = list(api_mutants.MUTANTS)
    shards = []
    for k in range(1, 5):
        monkeypatch.setenv("SHARD", f"{k}/4")
        shards += mutants.shard(names)
    assert sorted(shards) == sorted(names)
    monkeypatch.delenv("SHARD")
    assert mutants.shard(names) == names


KILLED = """
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import mutants
mutants.SPEC = Path(sys.argv[2])
mutants.MUTANTS = {"planted": ("good", "bad")}
mutants.main(["sh", "-c", "kill -TERM $PPID; sleep 5"])
"""


def test_a_run_killed_takes_its_planted_code_out(tmp_path: Path) -> None:
    spec = tmp_path / "raft.py"
    spec.write_text("good\n")
    done = subprocess.run([sys.executable, "-c", KILLED, str(Path(__file__).parent), str(spec)], timeout=30)
    assert done.returncode == 128 + signal.SIGTERM and spec.read_text() == "good\n"
