"""Evaluate the Temporal Typing clauses of a class on its real objects.

Tanny checks a class's ``Invariant`` and ``ActionInvariant`` clauses in every
state of a model. This checks the same clauses, read from the same source,
on objects of a running program, step by step: ``prime(e)`` is ``e`` in the
state after the step, and ``implies(a, b)`` is ``not a or b``, which does
not evaluate ``b`` when ``a`` is false.
"""

from __future__ import annotations

import ast
import copy
import inspect
from collections.abc import Callable
from typing import Any

from temporal_typing import ActionInvariant, Invariant, clauses_of


class _Python(ast.NodeTransformer):
    """``prime(e)`` becomes ``e`` with ``s`` read as ``after``; ``implies(a, b)`` becomes ``not a or b``."""

    def visit_Call(self, node: ast.Call) -> ast.AST:
        if isinstance(node.func, ast.Name) and node.func.id == "prime":
            return _After().visit(self.visit(node.args[0]))
        if isinstance(node.func, ast.Name) and node.func.id == "implies":
            a, b = (self.visit(arg) for arg in node.args)
            return ast.BoolOp(ast.Or(), [ast.UnaryOp(ast.Not(), a), b])
        return self.generic_visit(node)


class _After(ast.NodeTransformer):
    def visit_Name(self, node: ast.Name) -> ast.AST:
        return ast.Name("after", node.ctx) if node.id == "s" else node


class Clauses:
    def __init__(self, cls: type):
        module = inspect.getmodule(cls)
        assert module is not None
        tree = ast.parse(inspect.getsource(module))
        definition = next(n for n in ast.walk(tree) if isinstance(n, ast.ClassDef) and n.name == cls.__name__)
        decorator = next(
            d for d in definition.decorator_list if isinstance(d, ast.Call) and getattr(d.func, "id", None) == "spec"
        )
        env = vars(module)
        kinds = clauses_of(cls)
        self.invariants: dict[str, Callable[[Any], bool]] = {}
        self.action_invariants: dict[str, Callable[[Any, Any], bool]] = {}
        for keyword in decorator.keywords:
            assert keyword.arg is not None
            predicate = keyword.value.args[0]  # type: ignore[attr-defined]
            assert isinstance(predicate, ast.Lambda)
            if isinstance(kinds[keyword.arg], Invariant):
                self.invariants[keyword.arg] = _compile(_Python().visit(predicate), env)
            elif isinstance(kinds[keyword.arg], ActionInvariant):
                step = ast.Lambda(
                    args=ast.arguments(
                        posonlyargs=[],
                        args=[ast.arg("s"), ast.arg("after")],
                        kwonlyargs=[],
                        kw_defaults=[],
                        defaults=[],
                    ),
                    body=_Python().visit(predicate.body),
                )
                self.action_invariants[keyword.arg] = _compile(step, env)
        assert self.invariants and self.action_invariants, f"{cls.__name__} declares no clauses to check"

    def check(self, before: Any, after: Any) -> None:
        """Every invariant of ``after``, and every action invariant of the step from ``before`` (None: none)."""
        for name, holds in self.invariants.items():
            assert holds(after), f"invariant {name} fails of {after}"
        if before is not None:
            for name, holds_of_step in self.action_invariants.items():
                assert holds_of_step(before, after), f"action invariant {name} fails of the step {before} -> {after}"


def snapshot(obj: Any) -> Any:
    return copy.deepcopy(obj)


def _compile(node: ast.Lambda, env: dict[str, Any]) -> Callable[..., bool]:
    expression = ast.fix_missing_locations(ast.Expression(node))
    return eval(compile(expression, "<clause>", "eval"), env)  # noqa: S307
