"""Every planted bug still has its code to change: a mutant whose code moved would plant nothing, and pass."""

from __future__ import annotations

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
    assert tests and all((api_mutants.SRC.parent.parent / t).exists() for t in tests)
