"""A SQL database shared by the cluster, as the ``sqlite3`` module has one on disk.

    from clusterio import sqlite3

    db = sqlite3.connect()
    db.execute("CREATE TABLE IF NOT EXISTS users (name TEXT PRIMARY KEY, lang TEXT)")
    db.execute("INSERT INTO users VALUES (?, ?)", ("ada", "python"))
    print(db.execute("SELECT * FROM users").fetchall())

The database is the cluster's, one for all: every node holds a copy in its SQLite file. A statement that writes
goes through the log, and runs on every node in log order, as a transaction does; it returns once this node has
run it. A statement that only reads runs on this node's copy. Each call to ``execute``, ``executemany`` and
``executescript`` is one transaction already, applied whole or not at all, so ``commit`` and ``rollback`` have
nothing to do; for a read, a decision and a write as one step, run them in a ``clusterio.transaction``.
"""

from __future__ import annotations

import builtins
import itertools
from collections.abc import Iterable, Iterator
from sqlite3 import (
    DatabaseError,
    DataError,
    Error,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
)
from typing import TYPE_CHECKING, Any

from . import sql, store
from .data import Getter

if TYPE_CHECKING:
    from .cluster import Cluster

__all__ = [
    "Connection",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Error",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Warning",
    "connect",
]


class Connection:
    """The cluster's database, as ``sqlite3.Connection``, in autocommit mode: each call is a transaction."""

    def __init__(self, cluster: Getter):
        self._cluster = cluster
        self._closed = False

    def cursor(self) -> Cursor:
        self._check()
        return Cursor(self)

    def execute(self, sql: str, parameters: Any = (), /) -> Cursor:
        return self.cursor().execute(sql, parameters)

    def executemany(self, sql: str, parameters: Iterable[Any], /) -> Cursor:
        return self.cursor().executemany(sql, parameters)

    def executescript(self, sql_script: str, /) -> Cursor:
        return self.cursor().executescript(sql_script)

    def commit(self) -> None:
        """Nothing to do: each call is committed, on the cluster, when it returns."""
        self._check()

    def rollback(self) -> None:
        """Nothing to do: a call that raised changed nothing."""
        self._check()

    @property
    def in_transaction(self) -> bool:
        return False

    def close(self) -> None:
        self._closed = True

    def __enter__(self) -> Connection:
        return self

    def __exit__(self, *exc: object) -> None:
        pass

    def _check(self) -> None:
        if self._closed:
            raise ProgrammingError("Cannot operate on a closed database.")

    def _run(self, op: str, *args: Any) -> sql.Result:
        """Run an operation of the log: in a transaction, on its entry; a read, here; a write, through the log."""
        current = store.applying()
        if current is not None:
            return store.OPS[op](current[0], *args)  # type: ignore[no-any-return]
        cluster = self._cluster()
        if op == "sql_execute":
            result = cluster.read(sql.read, store.RESERVED, *args)
            if result is not None:
                return result  # type: ignore[no-any-return]
        return cluster.write(op, *args)  # type: ignore[no-any-return]

    def __repr__(self) -> str:
        return "clusterio.sqlite3.connect()"


class Cursor:
    """The rows of a statement, as ``sqlite3.Cursor``: every row read when the statement runs."""

    def __init__(self, connection: Connection):
        self.connection = connection
        self.arraysize = 1
        self.description: tuple[tuple[Any, ...], ...] | None = None
        self.rowcount = -1
        self.lastrowid: int | None = None
        self._rows: Iterator[tuple[Any, ...]] = iter(())
        self._closed = False

    def execute(self, sql_: str, parameters: Any = (), /) -> Cursor:
        self._check()
        statement = sql.one(sql_)
        params = sql.encode(parameters)
        if statement is None:
            return self._take(sql.Result([], None, -1, None))
        sql.check_style(statement, params)
        return self._take(self.connection._run("sql_execute", statement, params))

    def executemany(self, sql_: str, parameters: Iterable[Any], /) -> Cursor:
        self._check()
        statement = sql.one(sql_)
        params = [sql.encode(p) for p in parameters]
        if statement is not None:
            for p in params:
                sql.check_style(statement, p)
        if statement is None or not params:
            return self._take(sql.Result([], None, 0 if statement is not None else -1, None))
        return self._take(self.connection._run("sql_executemany", statement, params))

    def executescript(self, sql_script: str, /) -> Cursor:
        self._check()
        if not sql.split(sql_script):
            return self._take(sql.Result([], None, -1, None))
        return self._take(self.connection._run("sql_executescript", sql_script))

    def _take(self, result: sql.Result) -> Cursor:
        self.description = result.description
        self.rowcount = result.rowcount
        if result.lastrowid is not None:
            self.lastrowid = result.lastrowid
        self._rows = iter(result.rows)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        self._check()
        return next(self._rows, None)

    def fetchmany(self, size: int | None = None) -> builtins.list[tuple[Any, ...]]:
        self._check()
        return builtins.list(itertools.islice(self._rows, self.arraysize if size is None else size))

    def fetchall(self) -> builtins.list[tuple[Any, ...]]:
        self._check()
        return builtins.list(self._rows)

    def __iter__(self) -> Iterator[tuple[Any, ...]]:
        return self

    def __next__(self) -> tuple[Any, ...]:
        self._check()
        return next(self._rows)

    def close(self) -> None:
        self._closed = True

    def _check(self) -> None:
        if self._closed:
            raise ProgrammingError("Cannot operate on a closed cursor.")
        self.connection._check()


def connect(*, cluster: Cluster | None = None) -> Connection:
    """The cluster's database, as ``sqlite3.connect`` opens one on disk."""
    if cluster is not None:
        return Connection(cluster._self)
    from .cluster import default

    return Connection(default)
