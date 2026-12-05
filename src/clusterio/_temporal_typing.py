"""What ``clusterio.raft`` and ``clusterio.protocols`` take from temporal-typing, for when it is not installed.

The clauses on ``raft.Node`` and ``RaftSpec`` are for checkers, Tanny and the
tests, and the code that runs never reads them; temporal-typing itself leaves
a class as it is. Without it, the same names make the same objects, which
nothing reads. ``pip install clusterio[spec]`` to check them.

``raft.py`` and ``protocols.py`` import ``temporal_typing`` by its name, as
Tanny reads it; so without the package, this module stands in under that
name while they are imported, and only then.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated, Any, TypeVar

_T = TypeVar("_T")
_C = TypeVar("_C")

Constant = Annotated[_T, "constant"]
State = Annotated[_T, "state"]
Ghost = Annotated[_T, "ghost"]
Pure = Annotated[_T, "pure"]


@dataclass(frozen=True)
class _Clause:
    predicate: Callable[..., Any]
    description: str | None = None


class Init(_Clause):
    """A predicate of the initial state."""


class Invariant(_Clause):
    """A predicate of every reachable state."""


class ActionInvariant(_Clause):
    """A predicate of every step."""


class Requires(_Clause):
    """On a method: the guard of an action."""


class Ensures(_Clause):
    """On a method: a postcondition."""


@dataclass(frozen=True)
class Action:
    """On a method: the method is an action of the specification."""

    predicate: Callable[..., Any] | None = None
    description: str | None = None


def spec(**clauses: _Clause) -> Callable[[_C], _C]:
    """Give a class named clauses, leaving the class as it is."""
    return lambda cls: cls


def prime(value: _T) -> _T:
    """``value'``: a checker's, never called."""
    raise RuntimeError("prime() is read by a checker, not called")


def implies(antecedent: bool, consequent: bool) -> bool:
    """``antecedent => consequent``: a checker's, never called."""
    raise RuntimeError("implies() is read by a checker, not called")


def load_specs() -> None:
    """Import ``clusterio.raft`` and ``clusterio.protocols``, with this module as ``temporal_typing`` if need be."""
    try:
        import temporal_typing  # noqa: F401
    except ImportError:
        sys.modules["temporal_typing"] = sys.modules[__name__]
        try:
            from . import protocols, raft  # noqa: F401
        finally:
            del sys.modules["temporal_typing"]
