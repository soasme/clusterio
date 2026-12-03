"""SQLite: the Raft term, vote and log, and the tables the log is applied to.

A log entry is a JSON object ``{"id": ..., "now": ..., "op": [name, *args]}``.
``apply`` runs committed entries through ``OPS`` and records the last index
applied in the same transaction, so a restart never applies an entry twice.
The read functions take any connection, so the same queries serve a
reader's thread and a transaction running inside ``apply``.
"""

from __future__ import annotations

import base64
import contextvars
import importlib
import json
import logging
import math
import sqlite3
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, entry TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS requests (id TEXT PRIMARY KEY, idx INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS requests_idx ON requests (idx);
CREATE TABLE IF NOT EXISTS dicts (name TEXT, key TEXT, value TEXT NOT NULL, PRIMARY KEY (name, key));
CREATE TABLE IF NOT EXISTS lists (name TEXT, pos INTEGER, value TEXT NOT NULL, PRIMARY KEY (name, pos)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, data BLOB NOT NULL) WITHOUT ROWID;
"""

# Entries remember their request id this many indexes, so a retried write is applied once.
DEDUPE_WINDOW = 10_000


def connect(path: str, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, isolation_level=None, check_same_thread=False)
    else:
        conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.executescript(SCHEMA)
    conn.execute("PRAGMA busy_timeout=5000")
    return conn


log = logging.getLogger("clusterio")


def dumps(value: Any) -> str:
    """JSON text of ``value``; ``TypeError`` for a dict key that JSON would turn into a string."""
    _check_keys(value)
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _check_keys(value: Any) -> None:
    if isinstance(value, dict):
        for k, v in value.items():
            if not isinstance(k, str):
                raise TypeError(f"keys of a dict in a JSON value are str, not {type(k).__name__}: {k!r}")
            _check_keys(v)
    elif isinstance(value, (list, tuple)):
        for v in value:
            _check_keys(v)


@dataclass
class Applied:
    """The outcome of one entry: ``error`` is ``(module, qualname, args)`` when it raised."""

    id: str | None
    value: Any = None
    error: tuple[str, str, list[Any]] | None = None


class Store:
    """The node's database, used from the node's thread only."""

    def __init__(self, path: str):
        self.path = path
        self.conn = connect(path)

    def close(self) -> None:
        self.conn.close()

    # Raft state.

    def meta(self, key: str, default: Any = None) -> Any:
        row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return default if row is None else row[0]

    def save_vote(self, term: int, voted_for: str | None) -> None:
        with self._tx():
            self.conn.executemany(
                "INSERT OR REPLACE INTO meta VALUES (?, ?)", [("term", term), ("voted_for", voted_for)]
            )

    def entries(self) -> list[tuple[int, str]]:
        return [(t, e) for t, e in self.conn.execute("SELECT term, entry FROM log ORDER BY idx")]

    def write_log(self, start: int, entries: list[tuple[int, str]]) -> None:
        """Replace the log from index ``start`` (from 1) on with ``entries``."""
        with self._tx():
            self.conn.execute("DELETE FROM log WHERE idx >= ?", (start,))
            self.conn.executemany(
                "INSERT INTO log VALUES (?, ?, ?)", [(start + k, t, e) for k, (t, e) in enumerate(entries)]
            )

    # The state machine.

    def apply(self, first: int, entries: list[str]) -> list[Applied]:
        """Apply the committed entries at ``first, first + 1, ...``."""
        results = []
        with self._tx():
            for index, text in enumerate(entries, first):
                entry = parse_entry(text)
                if entry is None:  # every node skips it alike, rather than every node stopping
                    log.error("skipped a malformed entry at index %d: %.200r", index, text)
                    results.append(Applied(None, error=("builtins", "ValueError", ["malformed log entry"])))
                    continue
                results.append(self._apply_one(index, entry))
            self.conn.execute("INSERT OR REPLACE INTO meta VALUES ('applied', ?)", (first + len(entries) - 1,))
            self.conn.execute("DELETE FROM requests WHERE idx <= ?", (first + len(entries) - 1 - DEDUPE_WINDOW,))
        return results

    def _apply_one(self, index: int, entry: dict[str, Any]) -> Applied:
        """Apply one well-formed entry, as ``parse_entry`` gives it."""
        rid = entry.get("id")
        if rid is not None:
            if self.conn.execute("SELECT 1 FROM requests WHERE id = ?", (rid,)).fetchone():
                return Applied(None)
            self.conn.execute("INSERT INTO requests VALUES (?, ?)", (rid, index))
        clock = max(self.meta("now", 0.0), entry["now"])
        self.conn.execute("INSERT OR REPLACE INTO meta VALUES ('now', ?)", (clock,))
        op, *args = entry["op"]
        self.conn.execute("SAVEPOINT op")
        token = _applying.set((self.conn, clock))
        try:
            value = OPS[op](self.conn, *args)
        except (Missing, sqlite3.Error):
            raise  # Not the entry's outcome but this node's: stop rather than diverge.
        except (Exception, SystemExit) as e:  # what the entry does, the same on every node; not Ctrl-C
            self.conn.execute("ROLLBACK TO op")
            return Applied(rid, error=(type(e).__module__, type(e).__qualname__, _jsonable(e.args)))
        finally:
            _applying.reset(token)
            self.conn.execute("RELEASE op")
        return Applied(rid, value)

    @contextmanager
    def _tx(self) -> Generator[None]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.conn.execute("COMMIT")


def parse_entry(text: str) -> dict[str, Any] | None:
    """The entry ``text`` encodes, or None unless it is ``{"id": str | None, "now": number, "op": [str, ...]}``."""
    try:
        entry = json.loads(text)
    except ValueError:
        return None
    if not isinstance(entry, dict):
        return None
    rid, now, op = entry.get("id"), entry.get("now"), entry.get("op")
    if not (rid is None or isinstance(rid, str)):
        return None
    if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now):
        return None
    if not isinstance(op, list) or not op or not isinstance(op[0], str):
        return None
    return entry


# While an entry is applied: the node's connection and the entry's time.
_applying: contextvars.ContextVar[tuple[sqlite3.Connection, float] | None] = contextvars.ContextVar(
    "clusterio_applying", default=None
)


def applying() -> tuple[sqlite3.Connection, float] | None:
    return _applying.get()


def _jsonable(args: tuple[Any, ...]) -> list[Any]:
    try:
        dumps(args)
        return list(args)
    except (TypeError, ValueError):
        return [str(a) for a in args]


def raise_error(error: tuple[str, str, list[Any]]) -> None:
    """Raise, in the caller, the exception an entry raised when it was applied."""
    module, qualname, args = error
    described = RuntimeError(f"{module}.{qualname}{tuple(args)!r}")
    try:
        cls: Any = importlib.import_module(module)
    except ImportError:
        raise described from None
    for part in qualname.split("."):
        cls = getattr(cls, part, None)
    if not (isinstance(cls, type) and issubclass(cls, (Exception, SystemExit))):
        raise described
    try:
        exception = cls(*args)
    except Exception:  # its arguments came back as text, or it takes others than its args
        raise described from None
    raise exception


# Reads.


def dict_get(conn: sqlite3.Connection, name: str, key: str) -> Any:
    row = conn.execute("SELECT value FROM dicts WHERE name = ? AND key = ?", (name, key)).fetchone()
    if row is None:
        raise KeyError(key)
    return json.loads(row[0])


def dict_keys(conn: sqlite3.Connection, name: str) -> list[str]:
    return [k for (k,) in conn.execute("SELECT key FROM dicts WHERE name = ? ORDER BY rowid", (name,))]


def dict_items(conn: sqlite3.Connection, name: str) -> list[tuple[str, Any]]:
    rows = conn.execute("SELECT key, value FROM dicts WHERE name = ? ORDER BY rowid", (name,))
    return [(k, json.loads(v)) for k, v in rows]


def dict_len(conn: sqlite3.Connection, name: str) -> int:
    return conn.execute("SELECT count(*) FROM dicts WHERE name = ?", (name,)).fetchone()[0]


def dict_contains(conn: sqlite3.Connection, name: str, key: str) -> bool:
    return conn.execute("SELECT 1 FROM dicts WHERE name = ? AND key = ?", (name, key)).fetchone() is not None


def list_len(conn: sqlite3.Connection, name: str) -> int:
    return conn.execute("SELECT count(*) FROM lists WHERE name = ?", (name,)).fetchone()[0]


def list_values(conn: sqlite3.Connection, name: str) -> list[Any]:
    return [json.loads(v) for (v,) in conn.execute("SELECT value FROM lists WHERE name = ? ORDER BY pos", (name,))]


def list_get(conn: sqlite3.Connection, name: str, index: int) -> Any:
    pos = _position(conn, name, index)
    return json.loads(conn.execute("SELECT value FROM lists WHERE name = ? AND pos = ?", (name, pos)).fetchone()[0])


def file_read(conn: sqlite3.Connection, path: str) -> bytes:
    row = conn.execute("SELECT data FROM files WHERE path = ?", (path,)).fetchone()
    if row is None:
        raise FileNotFoundError(2, "No such file", path)
    return bytes(row[0])


def file_names(conn: sqlite3.Connection, path: str) -> list[str]:
    prefix = path.rstrip("/") + "/" if path.strip("/") else ""
    rows = conn.execute("SELECT path FROM files WHERE substr(path, 1, ?) = ? ORDER BY path", (len(prefix), prefix))
    names = {p[len(prefix) :].split("/", 1)[0] for (p,) in rows}
    if prefix and not names:
        raise FileNotFoundError(2, "No such directory", path)
    return sorted(names)


# Writes: the operations a log entry names.


def _position(conn: sqlite3.Connection, name: str, index: int) -> int:
    n = list_len(conn, name)
    pos = index + n if index < 0 else index
    if not 0 <= pos < n:
        raise IndexError("list index out of range")
    return pos


def _shift(conn: sqlite3.Connection, name: str, start: int, by: int) -> None:
    # Two steps, so that no two items share a position in between.
    conn.execute("UPDATE lists SET pos = -(pos + ?) - 1 WHERE name = ? AND pos >= ?", (by, name, start))
    conn.execute("UPDATE lists SET pos = -pos - 1 WHERE name = ? AND pos < 0", (name,))


def dict_set(conn: sqlite3.Connection, name: str, key: str, value: Any) -> None:
    conn.execute(
        "INSERT INTO dicts VALUES (?, ?, ?) ON CONFLICT (name, key) DO UPDATE SET value = excluded.value",
        (name, key, dumps(value)),
    )


def dict_update(conn: sqlite3.Connection, name: str, items: dict[str, Any]) -> None:
    for key, value in items.items():
        dict_set(conn, name, key, value)


def dict_delete(conn: sqlite3.Connection, name: str, key: str) -> None:
    if conn.execute("DELETE FROM dicts WHERE name = ? AND key = ?", (name, key)).rowcount == 0:
        raise KeyError(key)


def dict_pop(conn: sqlite3.Connection, name: str, key: str, default: list[Any]) -> Any:
    """``default`` is ``[]`` for none, or ``[value]``."""
    try:
        value = dict_get(conn, name, key)
    except KeyError:
        if default:
            return default[0]
        raise
    dict_delete(conn, name, key)
    return value


def dict_setdefault(conn: sqlite3.Connection, name: str, key: str, value: Any) -> Any:
    try:
        return dict_get(conn, name, key)
    except KeyError:
        dict_set(conn, name, key, value)
        return value


def dict_popitem(conn: sqlite3.Connection, name: str) -> list[Any]:
    """The last key inserted and its value, removed, as ``dict.popitem``."""
    row = conn.execute("SELECT key, value FROM dicts WHERE name = ? ORDER BY rowid DESC LIMIT 1", (name,)).fetchone()
    if row is None:
        raise KeyError("popitem(): dictionary is empty")
    dict_delete(conn, name, row[0])
    return [row[0], json.loads(row[1])]


def dict_clear(conn: sqlite3.Connection, name: str) -> None:
    conn.execute("DELETE FROM dicts WHERE name = ?", (name,))


def list_set(conn: sqlite3.Connection, name: str, index: int, value: Any) -> None:
    pos = _position(conn, name, index)
    conn.execute("UPDATE lists SET value = ? WHERE name = ? AND pos = ?", (dumps(value), name, pos))


def list_insert(conn: sqlite3.Connection, name: str, index: int, value: Any) -> None:
    n = list_len(conn, name)
    pos = max(0, min(n, index + n if index < 0 else index))
    _shift(conn, name, pos, 1)
    conn.execute("INSERT INTO lists VALUES (?, ?, ?)", (name, pos, dumps(value)))


def list_extend(conn: sqlite3.Connection, name: str, values: list[Any]) -> None:
    n = list_len(conn, name)
    conn.executemany("INSERT INTO lists VALUES (?, ?, ?)", [(name, n + k, dumps(v)) for k, v in enumerate(values)])


def list_pop(conn: sqlite3.Connection, name: str, index: int) -> Any:
    if list_len(conn, name) == 0:
        raise IndexError("pop from empty list")
    pos = _position(conn, name, index)
    value = list_get(conn, name, pos)
    conn.execute("DELETE FROM lists WHERE name = ? AND pos = ?", (name, pos))
    _shift(conn, name, pos + 1, -1)
    return value


def list_clear(conn: sqlite3.Connection, name: str) -> None:
    conn.execute("DELETE FROM lists WHERE name = ?", (name,))


def list_remove(conn: sqlite3.Connection, name: str, value: Any) -> None:
    """Remove the first item equal to ``value``, as ``list.remove``."""
    try:
        index = list_values(conn, name).index(value)
    except ValueError:
        raise ValueError("list.remove(x): x not in list") from None
    list_pop(conn, name, index)


def list_reverse(conn: sqlite3.Connection, name: str) -> None:
    values = list_values(conn, name)
    list_clear(conn, name)
    list_extend(conn, name, values[::-1])


def list_sort(conn: sqlite3.Connection, name: str, reverse: bool) -> None:
    values = sorted(list_values(conn, name), reverse=reverse)
    list_clear(conn, name)
    list_extend(conn, name, values)


def file_write(conn: sqlite3.Connection, path: str, data: str, append: bool) -> None:
    raw = base64.b64decode(data)
    if append:
        row = conn.execute("SELECT data FROM files WHERE path = ?", (path,)).fetchone()
        raw = (bytes(row[0]) if row else b"") + raw
    conn.execute("INSERT OR REPLACE INTO files VALUES (?, ?)", (path, raw))


def file_remove(conn: sqlite3.Connection, path: str) -> None:
    if conn.execute("DELETE FROM files WHERE path = ?", (path,)).rowcount == 0:
        raise FileNotFoundError(2, "No such file", path)


def noop(conn: sqlite3.Connection) -> None:
    pass


def call(conn: sqlite3.Connection, name: str, args: list[Any], kwargs: dict[str, Any]) -> Any:
    """Run a transaction: the function registered as ``module:qualname``."""
    return transaction_function(name)(*args, **kwargs)


TRANSACTIONS: dict[str, Callable[..., Any]] = {}


def transaction_function(name: str) -> Callable[..., Any]:
    if name not in TRANSACTIONS:
        try:
            importlib.import_module(name.split(":", 1)[0])  # registers it, if the module has it
        except ImportError as e:
            raise Missing(name) from e
    if name not in TRANSACTIONS:
        raise Missing(name)
    return TRANSACTIONS[name]


class Missing(Exception):
    """This node does not have a transaction's code. It stops applying rather than diverge."""


OPS: dict[str, Callable[..., Any]] = {
    f.__name__: f
    for f in (
        dict_set,
        dict_update,
        dict_delete,
        dict_pop,
        dict_setdefault,
        dict_clear,
        dict_popitem,
        list_set,
        list_insert,
        list_extend,
        list_pop,
        list_clear,
        list_remove,
        list_reverse,
        list_sort,
        file_write,
        file_remove,
        noop,
        call,
    )
}
