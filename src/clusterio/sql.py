"""SQL that every node runs alike: the statements of ``clusterio.sqlite3``, as the log applies them.

A statement that writes is an entry of the log: its text and its parameters. Every node runs it, in log order,
inside the transaction that applies the entry, so it must compute the same on every node. So, while user SQL runs:

- an authorizer refuses what is a node's own: transactions and savepoints (each call is one already), ATTACH,
  temporary objects, most pragmas and clusterio's own tables;
- on the node's connection, ``random()``, ``randomblob()`` and the time functions are replaced by ones that are
  the same on every node: random numbers drawn from the entry's index, and ``'now'`` the entry's time; and
  functions whose value is the connection's or the build's, such as ``last_insert_rowid()``, by ones that refuse.
  Replaced, they hold wherever SQL calls them, in a default or a trigger as in a statement.

A statement that only reads runs on this node's copy, under the same authorizer, which tells it from one that
writes before it runs. An error SQLite gives a statement is its outcome on every node, but one of the node's
own, a full disk or a failed read, is not: the node stops applying the log rather than diverge.
"""

from __future__ import annotations

import base64
import contextvars
import datetime
import math
import random
import sqlite3
import sys
import weakref
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

Params = list[Any] | dict[str, Any]

# Writes, which a read must go through the log for: the action codes of SQLite's authorizer.
WRITES = {
    sqlite3.SQLITE_CREATE_INDEX,
    sqlite3.SQLITE_CREATE_TABLE,
    sqlite3.SQLITE_CREATE_TRIGGER,
    sqlite3.SQLITE_CREATE_VIEW,
    sqlite3.SQLITE_DELETE,
    sqlite3.SQLITE_DROP_INDEX,
    sqlite3.SQLITE_DROP_TABLE,
    sqlite3.SQLITE_DROP_TRIGGER,
    sqlite3.SQLITE_DROP_VIEW,
    sqlite3.SQLITE_INSERT,
    sqlite3.SQLITE_UPDATE,
    sqlite3.SQLITE_ALTER_TABLE,
    sqlite3.SQLITE_REINDEX,
    sqlite3.SQLITE_ANALYZE,
    sqlite3.SQLITE_CREATE_VTABLE,
    sqlite3.SQLITE_DROP_VTABLE,
}
# Actions on an index or trigger, which name its table second; ALTER TABLE names the table second, the others first.
ON_TABLES = {
    sqlite3.SQLITE_CREATE_INDEX,
    sqlite3.SQLITE_DROP_INDEX,
    sqlite3.SQLITE_CREATE_TRIGGER,
    sqlite3.SQLITE_DROP_TRIGGER,
}
READS = {sqlite3.SQLITE_SELECT, sqlite3.SQLITE_READ, sqlite3.SQLITE_FUNCTION, sqlite3.SQLITE_PRAGMA, 33}  # RECURSIVE
REFUSED_ACTIONS = {
    sqlite3.SQLITE_TRANSACTION: "BEGIN, COMMIT and ROLLBACK are not supported: each call is a transaction already",
    sqlite3.SQLITE_SAVEPOINT: "savepoints are not supported: each call is a transaction already",
    sqlite3.SQLITE_ATTACH: "ATTACH and VACUUM are not supported: the database is the cluster's",
    sqlite3.SQLITE_DETACH: "DETACH is not supported: the database is the cluster's",
}
# Pragmas that read the schema, and user_version, which a migration may set: the database's, not the connection's;
# and data_version, which FTS5 reads.
PRAGMAS = {
    "data_version",
    "table_info",
    "table_xinfo",
    "table_list",
    "index_list",
    "index_info",
    "index_xinfo",
    "foreign_key_list",
    "foreign_key_check",
    "user_version",
}
# Virtual tables that compute the same on every node.
MODULES = {"fts3", "fts4", "fts5", "rtree", "rtree_i32"}
# Tables whose rows are how the node lays out its file, which differs from node to node.
LAYOUT = {"dbstat", "sqlite_dbpage", "sqlite_stmt"}
# Functions whose value is the connection's or the build's, and the number of arguments each takes.
LOCAL_FUNCTIONS = {
    "last_insert_rowid": 0,
    "total_changes": 0,
    "sqlite_version": 0,
    "sqlite_source_id": 0,
    "sqlite_compileoption_get": 1,
    "sqlite_compileoption_used": 1,
    "sqlite_offset": 1,
    "fts5_source_id": 0,
}


class Policy:
    """The authorizer: what a statement may do. On a read, a write is not refused but noted, for the log to run."""

    def __init__(self, reserved: frozenset[str], read: bool):
        self.reserved = reserved
        self.read = read
        self.refused: str | None = None
        self.written: set[str] = set()  # the tables a write inserts into or updates, its triggers' included

    def __call__(self, action: int, a: str | None, b: str | None, db: str | None, _: str | None) -> int:
        why = self._why(action, a, b, db)
        if why is None:
            return sqlite3.SQLITE_OK
        if why != "write" and self.refused is None:
            self.refused = why
        return sqlite3.SQLITE_DENY

    def _why(self, action: int, a: str | None, b: str | None, db: str | None) -> str | None:
        if action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_UPDATE) and a is not None:
            self.written.add(a)
        if action in REFUSED_ACTIONS:
            return REFUSED_ACTIONS[action]
        if action not in WRITES and action not in READS:
            return f"this statement is not supported: SQLite's authorizer action {action}"
        if db not in (None, "main"):
            return "temporary tables, views, indexes and triggers are not supported: they would be one node's"
        if action == sqlite3.SQLITE_FUNCTION:
            return None
        if action == sqlite3.SQLITE_PRAGMA:
            name = (a or "").lower()
            if name not in PRAGMAS:
                return f"PRAGMA {name} is not supported: it is about this node's connection or file"
            if name == "user_version" and b is not None:
                return "write" if self.read else None
            return self._names(b)
        if action == sqlite3.SQLITE_READ and (a or "").lower() in LAYOUT:
            return f"{a} is not supported: it reads how this node lays out its file"
        if action == sqlite3.SQLITE_CREATE_VTABLE and (b or "").lower() not in MODULES:
            return f"virtual tables of {b} are not supported; those of {', '.join(sorted(MODULES))} are"
        why = self._names(*(b,) if action == sqlite3.SQLITE_ALTER_TABLE else (a, b) if action in ON_TABLES else (a,))
        if why is None and action in WRITES and self.read:
            return "write"
        return why

    def _names(self, *names: str | None) -> str | None:
        for name in names:
            if name is not None and (name.lower() in self.reserved or name.lower().startswith("clusterio")):
                return f"the name {name!r} is clusterio's own: name tables, indexes, views and triggers otherwise"
        return None


def _allow(*_: Any) -> int:
    return sqlite3.SQLITE_OK


# Python 3.10 takes None, but then refuses every statement: an authorizer that allows all is the same, there.
NO_AUTHORIZER: Callable[..., int] | None = None if sys.version_info >= (3, 11) else _allow


# What the statements of a write share, set while its entry is applied: its index, time and random numbers.


@dataclass
class Entry:
    index: int
    clock: float
    rng: random.Random = field(init=False)
    refused: str | None = None  # why a replaced function refused its arguments
    faults: list[BaseException] = field(default_factory=list)  # the node's own errors, which stop it

    def __post_init__(self) -> None:
        self.rng = random.Random(self.index)

    @property
    def now(self) -> str:
        """The entry's time, as SQLite's ``'now'`` is: UTC, to the millisecond."""
        ms = math.floor(self.clock * 1000)
        day = datetime.datetime.fromtimestamp(ms // 1000, datetime.timezone.utc)
        return f"{day:%Y-%m-%d %H:%M:%S}.{ms % 1000:03d}"


ENTRY: contextvars.ContextVar[Entry | None] = contextvars.ContextVar("clusterio_sql_entry", default=None)


def _entry() -> Entry:
    entry = ENTRY.get()
    if entry is None:
        raise RuntimeError("clusterio's SQL functions run only while an entry is applied")
    return entry


def _refuse(why: str) -> None:
    _entry().refused = why
    raise ValueError(why)


# The time functions: which argument holds the time, the others being modifiers (-1: each is a time), and the
# number of arguments SQLite takes (-1: any).
TIME_FUNCTIONS: dict[str, tuple[int, int]] = {
    "date": (0, -1),
    "time": (0, -1),
    "datetime": (0, -1),
    "julianday": (0, -1),
    "unixepoch": (0, -1),
    "strftime": (1, -1),
    "timediff": (-1, 2),
}
NOW_FUNCTIONS = {"current_date": "date", "current_time": "time", "current_timestamp": "datetime"}
LENGTH = 1_000_000_000  # SQLite's longest string or blob, as it is built by default


def _now_word(value: Any) -> str | None:
    """``now``, or ``subsec``, if ``value`` is a time that SQLite reads as the current one: ``subsec`` with its
    fraction of a second."""
    text = value.decode("utf-8", "replace") if isinstance(value, bytes) else value
    if not isinstance(text, str) or not text.isascii():
        return None
    word = text.lower()
    return "now" if word == "now" else "subsec" if word in ("subsec", "subsecond") else None


def install(conn: sqlite3.Connection) -> sqlite3.Connection:
    """Replace, on the node's connection, the functions that differ between nodes. Returns the helper to close.

    The time functions run SQLite's own, on a helper connection, with the entry's time for the current one. They
    run there in a generated column, where SQLite refuses any that still reads the clock or the time zone, such as
    the ``'localtime'`` modifier: refused, it is refused on every node. A function this SQLite lacks is not added.
    """
    helper = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
    have = {name for (name,) in helper.execute("SELECT name FROM pragma_function_list")}
    made: set[str] = set()

    def call(name: str, args: list[Any]) -> Any:
        """``name(*args)``, as SQLite computes it where a value may not depend on when or where it is computed."""
        table = f"{name}_{len(args)}"
        columns = [f"a{k}" for k in range(len(args))] or ["unused"]
        if table not in made:
            helper.execute(
                f"CREATE TABLE {table} ({', '.join(columns)}, v GENERATED ALWAYS AS ({name}({', '.join(columns[: len(args)])})))"
            )
            made.add(table)
        helper.execute(f"DELETE FROM {table}")  # noqa: S608  # names of its own
        try:
            return helper.execute(  # noqa: S608
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join('?' * len(columns))}) RETURNING v",
                args or [None],
            ).fetchone()[0]
        except sqlite3.OperationalError as e:
            if "non-deterministic" in str(e):
                _refuse(
                    f"{name}() is not supported here with these arguments where a statement writes: they read this"
                    " node's clock or time zone"
                )
            raise

    def timed(name: str, at: int) -> Callable[..., Any]:
        def function(*args: Any) -> Any:
            values = list(args)
            if len(values) == at:  # no time: the current one
                values.append("now")
            if at == -1:  # timediff: each is a time
                return call(name, [_entry().now if _now_word(v) else v for v in values])
            word = _now_word(values[at]) if at < len(values) else None
            if word is not None:
                values[at : at + 1] = [_entry().now, "subsec"] if word == "subsec" else [_entry().now]
            return call(name, values)

        return function

    for name, (at, arity) in TIME_FUNCTIONS.items():
        if name in have:
            conn.create_function(name, arity, timed(name, at), deterministic=True)
    for name, of in NOW_FUNCTIONS.items():
        if name in have:
            conn.create_function(name, 0, lambda of=of: call(of, [_entry().now]), deterministic=True)

    def random_() -> int:
        return _entry().rng.getrandbits(64) - 2**63

    def randomblob(n: Any) -> bytes:
        size = max(1, helper.execute("SELECT coalesce(CAST(? AS INTEGER), 0)", (n,)).fetchone()[0])  # as SQLite
        if size > LENGTH:
            _refuse("string or blob too big")
        return _entry().rng.randbytes(size)

    conn.create_function("random", 0, random_)
    conn.create_function("randomblob", 1, randomblob)
    for name, arity in LOCAL_FUNCTIONS.items():
        if name in have:
            why = f"{name}() is not supported where a statement writes: it differs from node to node"
            conn.create_function(name, arity, lambda *_, why=why: _refuse(why))
    return helper


# Parameters: JSON in the log. A blob, or a float JSON has no number for, is an object naming what it is.


def encode(parameters: Any) -> Params:
    """``parameters`` as a log entry holds them; ``ProgrammingError`` or ``OverflowError`` as sqlite3 binds."""
    if isinstance(parameters, Mapping):
        return {_key(k): _encode(v) for k, v in parameters.items()}
    if isinstance(parameters, (list, tuple)):
        return [_encode(v) for v in parameters]
    raise sqlite3.ProgrammingError("parameters are of unsupported type")


def _key(key: Any) -> str:
    if not isinstance(key, str):
        raise sqlite3.ProgrammingError(f"a named parameter's name is a str, not {type(key).__name__}")
    return key


def _encode(value: Any) -> Any:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, int):  # and bool, bound as 0 or 1
        if not -(2**63) <= value < 2**63:
            raise OverflowError("Python int too large to convert to SQLite INTEGER")
        return int(value)
    if isinstance(value, float):
        return float(value) if math.isfinite(value) else {"float": repr(float(value))}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"blob": base64.b64encode(bytes(value)).decode()}
    raise sqlite3.ProgrammingError(f"Error binding parameter: type {type(value).__name__!r} is not supported")


def decode(parameters: Any) -> Params:
    if isinstance(parameters, dict):
        return {_key(k): _decode(v) for k, v in parameters.items()}
    if isinstance(parameters, list):
        return [_decode(v) for v in parameters]
    raise TypeError(f"SQL parameters are a list or a dict, not {type(parameters).__name__}")


def _decode(value: Any) -> Any:
    if isinstance(value, dict):
        if list(value) == ["blob"] and isinstance(value["blob"], str):
            return base64.b64decode(value["blob"], validate=True)
        if list(value) == ["float"] and value["float"] in ("inf", "-inf", "nan"):
            return float(value["float"])
    elif value is None or isinstance(value, (str, int, float)):
        return value
    raise TypeError(f"not a SQL value: {value!r}")


# Statements.


def _skip(text: str, i: int) -> int:
    """The index of the first character at or after ``i`` that is not whitespace, a comment or ``;``."""
    n = len(text)
    while i < n:
        if text[i].isspace() or text[i] == ";":
            i += 1
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = n if end < 0 else end + 1
        elif text.startswith("/*", i):
            end = text.find("*/", i + 2)
            i = n if end < 0 else end + 2
        else:
            return i
    return n


def split(script: Any) -> list[str]:
    """The statements of ``script``, each with its ``;``, as SQLite reads them; none that is only comments."""
    if not isinstance(script, str):
        raise TypeError(f"SQL is a str, not {type(script).__name__}")
    if "\x00" in script:
        raise sqlite3.ProgrammingError("the query contains a null character")
    statements, start, at = [], 0, script.find(";")
    while at >= 0:
        if sqlite3.complete_statement(script[start : at + 1]):
            if _skip(script, start) <= at:
                statements.append(script[start : at + 1])
            start = at + 1
        at = script.find(";", at + 1)
    if _skip(script, start) < len(script):
        statements.append(script[start:])
    return statements


def one(sql: Any) -> str | None:
    """The one statement ``sql`` holds, or None if it is only comments; ``ProgrammingError`` if it holds more."""
    statements = split(sql)
    if len(statements) > 1:
        raise sqlite3.ProgrammingError("You can only execute one statement at a time.")
    return statements[0] if statements else None


def check_style(sql: str, parameters: Params) -> None:
    """Named parameters for a dict, ``?`` for a list, as sqlite3 requires from Python 3.14 on, so every
    Python a node runs binds a statement alike."""
    qmark, named = _placeholders(sql)
    if isinstance(parameters, list) and named:
        raise sqlite3.ProgrammingError("named parameters take a dict of values, not a sequence")
    if isinstance(parameters, dict) and qmark:
        raise sqlite3.ProgrammingError("? parameters take a sequence of values, not a dict")


def _placeholders(sql: str) -> tuple[bool, bool]:
    """Whether ``sql`` has ``?`` parameters, and named ones (``:a``, ``@a``, ``$a``), outside quotes and comments."""
    qmark = named = False
    i, n = 0, len(sql)
    while i < n:
        c = sql[i]
        close = {"'": "'", '"': '"', "`": "`", "[": "]"}.get(c)
        if close is not None:
            end = sql.find(close, i + 1)
            i = n if end < 0 else end + 1
        elif sql.startswith("--", i) or sql.startswith("/*", i):
            end = sql.find("\n" if c == "-" else "*/", i + 2)
            i = n if end < 0 else end + (1 if c == "-" else 2)
        else:
            if c == "?":
                qmark = True
            elif c in ":@$" and i + 1 < n and (sql[i + 1].isalnum() or sql[i + 1] == "_"):
                named = named or i == 0 or not (sql[i - 1].isalnum() or sql[i - 1] in "_$")
            i += 1
    return qmark, named


def is_insert(sql: str) -> bool:
    """Whether ``sql`` starts with INSERT or REPLACE, after which sqlite3 sets ``lastrowid``."""
    return sql[_skip(sql, 0) :][:7].lower().startswith(("insert", "replace"))


@dataclass
class Result:
    rows: list[tuple[Any, ...]]
    description: tuple[tuple[Any, ...], ...] | None
    rowcount: int
    lastrowid: int | None


# The errors SQL gave as the outcome of its statements, the same on every node, rather than as a node's fault.
_OUTCOMES: weakref.WeakSet[BaseException] = weakref.WeakSet()


def _outcome(e: BaseException) -> BaseException:
    _OUTCOMES.add(e)
    return e


def is_outcome(e: BaseException) -> bool:
    return e in _OUTCOMES


# SQLite's result codes for what a statement does wrong, the same on every node: ERROR, TOOBIG, CONSTRAINT,
# MISMATCH, MISUSE, AUTH and RANGE. Any other, such as IOERR or FULL, is the node's own. Python 3.10 gives no code:
# there, the messages of the node's own.
OUTCOME_CODES = {1, 18, 19, 20, 21, 23, 25}
FAULT_MESSAGES = (
    "database is locked",
    "database table is locked",
    "out of memory",
    "attempt to write a readonly database",
    "interrupted",
    "disk I/O error",
    "database disk image is malformed",
    "malformed database schema",
    "database or disk is full",
    "unable to open database file",
    "locking protocol",
    "file is not a database",
)


def is_fault(e: BaseException) -> bool:
    if isinstance(e, MemoryError):
        return True
    if not isinstance(e, sqlite3.Error):
        return False
    code = getattr(e, "sqlite_errorcode", None)
    if code is not None:
        return code & 0xFF not in OUTCOME_CODES
    return type(e) in (sqlite3.DatabaseError, sqlite3.InternalError) or str(e).startswith(FAULT_MESSAGES)


LARGEST = 2**63 - 1


def _check_rowids(conn: sqlite3.Connection, tables: set[str]) -> None:
    """Refuse a write that leaves a table at the largest rowid, or AUTOINCREMENT at the largest number.

    At the largest rowid, SQLite picks the next row's at random, and each node would pick its own; past the
    largest AUTOINCREMENT number, it says the disk is full, which would stop every node.
    """
    for table in sorted(tables):
        if table.lower() == "sqlite_sequence":
            query = "SELECT max(seq) FROM sqlite_sequence"
        else:
            try:
                columns = {row[1].lower() for row in conn.execute("SELECT * FROM pragma_table_xinfo(?)", (table,))}
            except sqlite3.Error as e:
                if is_fault(e):
                    raise
                continue
            alias = next((a for a in ("rowid", "_rowid_", "oid") if a not in columns), None)
            if alias is None:
                continue
            quoted = table.replace('"', '""')
            query = f'SELECT max({alias}) FROM "{quoted}"'  # noqa: S608
        try:
            (largest,) = conn.execute(query).fetchone()
        except sqlite3.Error as e:  # a view, or a table WITHOUT ROWID: no rowid to pick
            if is_fault(e):
                raise
            continue
        if largest == LARGEST:
            raise sqlite3.NotSupportedError(
                f"{table} would hold {LARGEST}, the largest rowid or AUTOINCREMENT number: SQLite then picks rowids"
                " at random, or fails as if the disk were full, on each node apart"
            )


def run(conn: sqlite3.Connection, reserved: frozenset[str], statements: list[tuple[str, Params]]) -> Result:
    """Run ``statements`` on the node's connection, while an entry is applied: all of them, or, if one raises, none.

    Returns the rows of the last; ``rowcount`` adds up the changes of all, as ``executemany`` does.
    """
    entry = _entry()
    rows: list[tuple[Any, ...]] = []
    description = None
    rowcount = -1
    lastrowid = None
    conn.execute("SAVEPOINT clusterio_sql")
    try:
        for sql, parameters in statements:
            policy = Policy(reserved, read=False)
            entry.refused = None
            conn.set_authorizer(policy)
            try:
                check_style(sql, parameters)
                cursor = conn.execute(sql, parameters)
                rows = cursor.fetchall()  # every row now: no statement stays open on the connection
                _check_rowids(conn, policy.written)
            except Exception as e:
                if policy.refused is not None:  # what SQLite says of it, "not authorized", says less
                    raise _outcome(sqlite3.NotSupportedError(policy.refused)) from None
                if entry.refused is not None:
                    raise _outcome(sqlite3.NotSupportedError(entry.refused)) from None
                if str(e).startswith("cannot VACUUM"):  # SQLite says so before the authorizer is asked
                    raise _outcome(sqlite3.NotSupportedError(REFUSED_ACTIONS[sqlite3.SQLITE_ATTACH])) from None
                if is_fault(e):
                    entry.faults.append(e)
                    raise
                _outcome(e)
                raise
            finally:
                conn.set_authorizer(NO_AUTHORIZER)
            description = cursor.description
            if cursor.rowcount >= 0:
                rowcount = max(rowcount, 0) + cursor.rowcount
            lastrowid = cursor.lastrowid if is_insert(sql) and cursor.rowcount > 0 else None
    except BaseException:
        if conn.in_transaction:  # else SQLite rolled it all back, on a fault, which is raised
            conn.execute("ROLLBACK TO clusterio_sql")
        raise
    finally:
        if conn.in_transaction:
            conn.execute("RELEASE clusterio_sql")
    return Result(rows, description, rowcount, lastrowid)


def read(conn: sqlite3.Connection, reserved: frozenset[str], sql: str, parameters: Params) -> Result | None:
    """Run ``sql`` on this node's copy if it only reads; None if it writes, or fails, so the log decides."""
    policy = Policy(reserved, read=True)
    conn.set_authorizer(policy)
    try:
        cursor = conn.execute(sql, parameters)
        rows = cursor.fetchall()
    except sqlite3.Error:
        if policy.refused is not None:
            raise sqlite3.NotSupportedError(policy.refused) from None
        return None  # a write, which SQLite refused before it ran; or an error the log's state may not give
    finally:
        conn.set_authorizer(NO_AUTHORIZER)
    return Result(rows, cursor.description, -1, None)
