"""SQLite: the Raft term, vote and log, and the tables the log is applied to.

A log entry is a JSON object ``{"id": ..., "low": ..., "now": ..., "op": [name, *args]}``.
``apply`` runs committed entries through ``OPS`` and records the last index
applied in the same transaction, so a restart never applies an entry twice.
The read functions take any connection, so the same queries serve a
reader's thread and a transaction running inside ``apply``.
"""

from __future__ import annotations

import base64
import contextvars
import importlib
import inspect
import json
import logging
import math
import sqlite3
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from . import protocols, sql

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS log (idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, entry TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS writers (writer TEXT PRIMARY KEY, floor INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS requests (writer TEXT, seq INTEGER, PRIMARY KEY (writer, seq)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS dicts (name TEXT, key TEXT, value TEXT NOT NULL, PRIMARY KEY (name, key));
CREATE TABLE IF NOT EXISTS lists (name TEXT, pos INTEGER, value TEXT NOT NULL, PRIMARY KEY (name, pos)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS files (path TEXT PRIMARY KEY, data BLOB NOT NULL) WITHOUT ROWID;
"""


def _made(conn: sqlite3.Connection) -> dict[str, str]:
    """The tables and indexes ``SCHEMA`` makes, as ``conn`` holds them: name and the SQL that made it."""
    names = list(OWN)
    rows = conn.execute(f"SELECT name, sql FROM sqlite_master WHERE name IN ({','.join('?' * len(names))})", names)
    return dict(rows.fetchall())


def _schema() -> dict[str, str]:
    conn = sqlite3.connect(":memory:")
    try:
        conn.executescript(SCHEMA)
        return dict(conn.execute("SELECT name, sql FROM sqlite_master").fetchall())
    finally:
        conn.close()


# clusterio's own tables and indexes, and the SQL that makes each: a snapshot's must be the same to replace them.
# The tables of clusterio.sqlite3 are beside them, under other names.
OWN = _schema()
RESERVED = frozenset(OWN)


def snapshot_point(path: str) -> tuple[int, int]:
    """The index a snapshot file has applied and its entry's term; ``ValueError`` if it is not a snapshot."""
    try:
        conn = connect(path, readonly=True)
    except sqlite3.Error as e:
        raise ValueError(f"{path} is not a snapshot: {e}") from None
    try:
        made = _made(conn)
        if made.keys() != OWN.keys():
            raise ValueError(f"{path} is not a snapshot: it lacks tables")
        if made != OWN:
            raise ValueError(f"{path} is not a snapshot: its tables are made otherwise than this version makes them")
        meta = dict(conn.execute("SELECT key, value FROM meta").fetchall())
        applied, base_index = meta.get("applied", 0), meta.get("base_index", 0)
        if applied == base_index:
            return applied, meta.get("base_term", 0)
        row = conn.execute("SELECT term FROM log WHERE idx = ?", (applied,)).fetchone()
        if row is None:
            raise ValueError(f"{path} is not a snapshot: it lacks the term of its last applied entry")
        return applied, row[0]
    except sqlite3.Error as e:
        raise ValueError(f"{path} is not a snapshot: {e}") from None
    finally:
        conn.close()


def snapshot_config(path: str) -> dict[str, str] | None:
    """The configuration a snapshot file holds, members and their addresses; None if it holds none."""
    try:
        conn = connect(path, readonly=True)
    except sqlite3.Error:
        return None
    try:
        row = conn.execute("SELECT value FROM meta WHERE key = 'config'").fetchone()
    except sqlite3.Error:
        return None
    finally:
        conn.close()
    return _config(row[0]) if row is not None else None


def config_of(text: str) -> dict[str, str] | None:
    """The configuration an entry names, members and their addresses; None if it is not a configuration.

    Every node reads an entry the same way, so they agree on which entries change the members.
    """
    if '"members"' not in text:  # most entries: no need to parse them
        return None
    entry = parse_entry(text)
    if entry is None or len(entry["op"]) != 2 or entry["op"][0] != "members":
        return None
    return _config(entry["op"][1])


def _config(value: Any) -> dict[str, str] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None
    if not isinstance(value, dict) or not value:
        return None
    if not all(isinstance(k, str) and k and isinstance(v, str) and v for k, v in value.items()):
        return None
    return value


def connect(path: str, readonly: bool = False) -> sqlite3.Connection:
    if readonly:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True, isolation_level=None, check_same_thread=False)
    else:
        conn = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
    try:
        if not readonly:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=FULL")
            _migrate(conn)
            conn.executescript(SCHEMA)
        conn.execute("PRAGMA busy_timeout=5000")
    except BaseException:  # not a database, or not writable: close it rather than leave it to the collector
        conn.close()
        raise
    return conn


log = logging.getLogger("clusterio")


MAX_DEPTH = 100  # lists and dicts in a value, one in another: far from the stack's limit on any node
ENTRY_DEPTH = MAX_DEPTH + 3  # an entry holds a transaction's arguments three deep: {"op": ["call", name, [...]]}


def dumps(value: Any, depth: int = MAX_DEPTH) -> str:
    """JSON text of ``value``.

    ``TypeError`` for a dict key that JSON would turn into a string, and
    ``ValueError`` for text that is not Unicode, such as a lone surrogate
    from ``"\\ud800"``: SQLite stores UTF-8, and could not store it. Also
    ``ValueError`` for lists and dicts nested more than ``depth`` deep: how
    deep Python can go depends on the version and the thread, so a value
    one node could store might overflow another node's stack.
    """
    _check_value(value, depth)
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
    _check_utf8(text)
    return text


def _check_utf8(text: str) -> None:
    if not text.isascii():
        try:
            text.encode("utf-8")
        except UnicodeEncodeError as e:
            raise ValueError(f"a string holds {text[e.start : e.end]!r}, which is not Unicode text") from None


def utf8_size(text: str) -> int:
    """The bytes of ``text`` in UTF-8, as the log, a frame and the disk hold it."""
    return len(text) if text.isascii() else len(text.encode("utf-8"))


def is_utf8(text: str) -> bool:
    """Whether SQLite can store ``text``: it has no lone surrogate."""
    try:
        _check_utf8(text)
    except ValueError:
        return False
    return True


_CONTAINERS = (dict, list, tuple)


def _check_value(value: Any, depth: int) -> None:
    """Refuse non-str dict keys and nesting past ``depth``; calls itself only for containers, as most items are not."""
    if not isinstance(value, _CONTAINERS):
        return
    if depth <= 0:
        raise ValueError(f"lists and dicts nest more than {MAX_DEPTH} deep in a clusterio value")
    if isinstance(value, dict):
        for k in value:
            if not isinstance(k, str):
                raise TypeError(f"keys of a dict in a JSON value are str, not {type(k).__name__}: {k!r}")
        items = value.values()
    else:
        items = value
    for v in items:
        if isinstance(v, _CONTAINERS):
            _check_value(v, depth - 1)


def _depth(value: Any) -> int:
    """How deep lists and dicts nest in a value JSON gave, counting up to ``ENTRY_DEPTH + 1``."""
    deepest, level = 0, [value] if isinstance(value, (dict, list)) else []
    while deepest <= ENTRY_DEPTH:
        if not level:
            break
        deepest += 1
        level = [v for x in level for v in (x.values() if isinstance(x, dict) else x) if isinstance(v, (dict, list))]
    return deepest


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
        # clusterio.sqlite3's foreign keys hold, as dqlite has them: the same on every node, as the setting is
        # the connection's, set here, not a pragma a statement could change on some nodes and not others.
        self.conn.execute("PRAGMA foreign_keys = ON")
        self._sql = sql.install(self.conn)

    def close(self) -> None:
        self.conn.close()
        self._sql.close()

    # Raft state.

    def meta(self, key: str, default: Any = None) -> Any:
        row = self.conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return default if row is None else row[0]

    def claim(self, node: str, addresses: dict[str, str], cluster: str, joining: bool = False) -> list[str]:
        """Bind this data to ``node`` of the cluster ``addresses`` configure, or check it is bound to them.

        Returns the cluster's first members, as this data knows them: ``[]`` if this node joined a running
        cluster. Raft's state is a node's own: the same data run as another node, or in another cluster, could
        vote twice in a term or count a majority of another cluster. ``addresses`` may name the first members
        or the newest; members are named, not addressed: a node may move. ``cluster`` names the cluster, and
        is kept: a joining node learns it from its leader (``adopt``).
        """
        members = sorted(addresses)
        with self._tx():
            known = self.meta("node"), self.meta("members")
            if known == (None, None):
                first = [] if joining else members
                rows = [("node", node), ("members", dumps(first))]
                if not joining:
                    rows += [("config", dumps(addresses)), ("cluster", cluster)]
                self.conn.executemany("INSERT INTO meta VALUES (?, ?)", rows)
                return first
            first = json.loads(known[1])
            newest = [sorted(c) for c in self._configs()]
            joined = not first  # its configuration comes from its data: the peers only say where they are
            if known[0] != node or not (joining or joined or members == first or members in newest):
                raise ValueError(
                    f"{self.path} holds node {known[0]!r} of a cluster of {known[1]}, not node {node!r} of"
                    f" {dumps(members)}: a node's data serves only that node of that cluster; start any other"
                    " from new data, or add it to the cluster as a member"
                )
            if self.meta("config") is None and members == first:  # data of a version that kept no addresses
                self.conn.executemany(
                    "INSERT OR REPLACE INTO meta VALUES (?, ?)", [("config", dumps(addresses)), ("cluster", cluster)]
                )
            return first

    def _configs(self) -> list[dict[str, str]]:
        """The configurations this data holds: the one applied, then those in the log."""
        applied = self.config()
        found = [applied] if applied else []
        for (text,) in self.conn.execute("SELECT entry FROM log WHERE entry LIKE '%\"members\"%' ORDER BY idx"):
            config = config_of(text)
            if config is not None:
                found.append(config)
        return found

    def config(self) -> dict[str, str] | None:
        """The configuration applied, members and their addresses; None for a node yet to join."""
        text = self.meta("config")
        return _config(text) if text is not None else None

    def adopt(self, cluster: str) -> None:
        """Keep the name of the cluster this joining node was added to."""
        with self._tx():
            self.conn.execute("INSERT OR REPLACE INTO meta VALUES ('cluster', ?)", (cluster,))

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

    # Snapshots: the state machine as of an applied index, which the entries up to it are no longer needed for.

    def base(self) -> tuple[int, int]:
        """The index and term of the last entry dropped from the log: its effects are in the state, as applied."""
        return self.meta("base_index", 0), self.meta("base_term", 0)

    def compact(self, index: int, term: int) -> None:
        """Drop the log up to ``index``, which has been applied and whose entry is of ``term``."""
        with self._tx():
            self.conn.execute("DELETE FROM log WHERE idx <= ?", (index,))
            self.conn.executemany(
                "INSERT OR REPLACE INTO meta VALUES (?, ?)", [("base_index", index), ("base_term", term)]
            )

    def export_snapshot(self, path: str) -> tuple[int, int]:
        """Copy this store to ``path``, as of one moment: the index the copy has applied, and its entry's term.

        A file store is copied on a connection of its own, so another thread may do it while the node runs.
        """
        conn = self.conn if self.path == ":memory:" else connect(self.path, readonly=True)
        try:
            conn.execute("VACUUM INTO ?", (path,))
        finally:
            if conn is not self.conn:
                conn.close()
        return snapshot_point(path)

    def install_snapshot(self, path: str, index: int, term: int, entries: list[tuple[int, str]]) -> None:
        """Replace the state with the snapshot at ``path``, of ``index`` and ``term``; ``entries`` follow it.

        ``ValueError`` if the file is not such a snapshot; the store is then unchanged.
        """
        if snapshot_point(path) != (index, term):
            raise ValueError(f"{path} is not a snapshot of index {index}, term {term}")
        # The file becomes the whole store, page for page, with the tables of clusterio.sqlite3 as they are: first
        # it takes this node's own state, its vote and its log after the snapshot, then it is copied in, at once.
        meta = dict(self.conn.execute("SELECT key, value FROM meta").fetchall())
        snapshot = sqlite3.connect(path, isolation_level=None)
        try:
            clock = snapshot.execute("SELECT value FROM meta WHERE key = 'now'").fetchone()
            config = snapshot.execute("SELECT value FROM meta WHERE key = 'config'").fetchone()
            meta.update(applied=index, base_index=index, base_term=term, now=clock[0] if clock else 0.0)
            if config:
                meta["config"] = config[0]
            snapshot.execute("BEGIN IMMEDIATE")
            snapshot.execute("DELETE FROM meta")
            snapshot.executemany("INSERT INTO meta VALUES (?, ?)", meta.items())
            snapshot.execute("DELETE FROM log")
            snapshot.executemany(
                "INSERT INTO log VALUES (?, ?, ?)", [(index + 1 + k, t, e) for k, (t, e) in enumerate(entries)]
            )
            snapshot.execute("COMMIT")
            snapshot.backup(self.conn)
        finally:
            snapshot.close()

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
        return results

    def _apply_one(self, index: int, entry: dict[str, Any]) -> Applied:
        """Apply one well-formed entry, as ``parse_entry`` gives it."""
        rid = entry.get("id")
        if rid is not None:  # a write: applied once, however often and late its copies come (``protocols.WriteSpec``)
            writer, seq = request(rid)
            row = self.conn.execute("SELECT floor FROM writers WHERE writer = ?", (writer,)).fetchone()
            floor = row[0] if row else 0
            applied = self.conn.execute("SELECT 1 FROM requests WHERE writer = ? AND seq = ?", (writer, seq)).fetchone()
            if protocols.stale(seq, floor, applied is not None):
                return Applied(None)
            floor = max(floor, entry.get("low", 0))
            self.conn.execute("INSERT OR REPLACE INTO writers VALUES (?, ?)", (writer, floor))
            self.conn.execute("INSERT INTO requests VALUES (?, ?)", (writer, seq))
            self.conn.execute("DELETE FROM requests WHERE writer = ? AND seq < ?", (writer, floor))
        clock = max(self.meta("now", 0.0), entry["now"])
        self.conn.execute("INSERT OR REPLACE INTO meta VALUES ('now', ?)", (clock,))
        op, *args = entry["op"]
        self.conn.execute("SAVEPOINT op")
        token = _applying.set((self.conn, clock))
        statements = sql.Entry(index, clock)
        sql_token = sql.ENTRY.set(statements)
        try:
            try:
                _check_args(op, args)
                value = OPS[op](self.conn, *args)
            except sqlite3.InterfaceError as e:  # an argument SQLite cannot bind: the entry's doing, on every node
                raise TypeError(f"{op} cannot take its arguments: {e}") from None
        except (Missing, sqlite3.Error) as e:
            if isinstance(e, Missing) or statements.faults or not sql.is_outcome(e):
                raise  # Not the entry's outcome but this node's: stop rather than diverge.
            self.conn.execute("ROLLBACK TO op")  # what clusterio.sqlite3's SQL gave, the same on every node
            return Applied(rid, error=describe_error(e))
        except BaseException as e:  # what the entry does, the same on every node: signals reach only the main thread
            if statements.faults:  # a transaction that caught the node's own error from its SQL
                raise statements.faults[0] from e
            self.conn.execute("ROLLBACK TO op")
            return Applied(rid, error=describe_error(e))
        finally:
            sql.ENTRY.reset(sql_token)
            _applying.reset(token)
            if self.conn.in_transaction:  # else SQLite rolled it all back, on a fault, which is raised
                self.conn.execute("RELEASE op")
        if statements.faults:
            raise statements.faults[0]
        return Applied(rid, value)

    @contextmanager
    def _tx(self) -> Generator[None]:
        self.conn.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            if self.conn.in_transaction:  # a full disk, among others, has SQLite roll it back itself
                self.conn.execute("ROLLBACK")
            raise
        self.conn.execute("COMMIT")


def parse_entry(text: str) -> dict[str, Any] | None:
    """The entry ``text`` encodes, or None unless it is ``{"id": "writer:seq" | None, "now": number, "op": [str, ...]}``,
    with ``"low": int`` beside an id or not."""
    try:
        _check_utf8(text)  # the log stores it as UTF-8
        entry = json.loads(text)
    except (ValueError, RecursionError):
        return None
    if not isinstance(entry, dict) or _depth(entry) > ENTRY_DEPTH:
        return None
    rid, now, op = entry.get("id"), entry.get("now"), entry.get("op")
    if not (rid is None or (isinstance(rid, str) and request(rid)[1] >= 0)):
        return None
    low = entry.get("low", 0)
    if isinstance(low, bool) or not isinstance(low, int) or low < 0:
        return None
    if isinstance(now, bool) or not isinstance(now, (int, float)) or not math.isfinite(now):
        return None
    if not isinstance(op, list) or not op or not isinstance(op[0], str):
        return None
    return entry


def request(rid: str) -> tuple[str, int]:
    """A write's writer, a node's run, and its number there; number -1 if ``rid`` is not ``writer:seq``."""
    writer, _, seq = rid.rpartition(":")
    return writer, int(seq) if writer and seq.isascii() and seq.isdigit() else -1


def _migrate(conn: sqlite3.Connection) -> None:
    """Move a store of clusterio 0.8 or before, whose ``requests`` are ids by index, to writers and their numbers."""
    if "id" not in {column for _, column, *_ in conn.execute("PRAGMA table_info(requests)")}:
        return
    conn.execute("BEGIN IMMEDIATE")
    try:
        rows = [request(rid) for (rid,) in conn.execute("SELECT id FROM requests")]
        conn.execute("DROP TABLE requests")
        for statement in SCHEMA.split(";"):  # not executescript, which would commit
            conn.execute(statement)
        conn.executemany("INSERT INTO requests VALUES (?, ?)", [(w, seq) for w, seq in rows if seq >= 0])
        conn.execute("COMMIT")
    except BaseException:
        conn.execute("ROLLBACK")
        raise


# While an entry is applied: the node's connection and the entry's time.
_applying: contextvars.ContextVar[tuple[sqlite3.Connection, float] | None] = contextvars.ContextVar(
    "clusterio_applying", default=None
)


def applying() -> tuple[sqlite3.Connection, float] | None:
    return _applying.get()


def in_entry(query: Callable[..., Any], *args: Any) -> Any:
    """``query(conn, *args)`` on the entry being applied. A fault of this node's, a disk full or failing, stops it,
    even if a transaction catches it: on another node the same call succeeded."""
    current = _applying.get()
    assert current is not None, "only while an entry is applied"
    try:
        return query(current[0], *args)
    except BaseException as e:
        entry = sql.ENTRY.get()
        if entry is not None and sql.is_fault(e):
            entry.faults.append(e)
        raise


def _args(e: BaseException) -> tuple[Any, ...]:
    """What makes ``e`` again: its args, and an ``OSError``'s file name, which its args leave out."""
    if isinstance(e, OSError) and e.filename is not None and len(e.args) == 2:
        return (*e.args, e.filename)
    return e.args


def _jsonable(args: tuple[Any, ...]) -> list[Any]:
    try:
        dumps(args)
        return list(args)
    except (TypeError, ValueError):
        return [str(a) for a in args]


def describe_error(e: BaseException) -> tuple[str, str, list[Any]]:
    """An exception as JSON: its class's module and name, and its arguments."""
    return (type(e).__module__, type(e).__qualname__, _jsonable(_args(e)))


def make_error(error: tuple[str, str, list[Any]] | list[Any]) -> BaseException:
    """The exception ``describe_error`` described, made again; a ``RuntimeError`` saying what it was if it cannot be."""
    module, qualname, args = error
    described = RuntimeError(f"{module}.{qualname}{tuple(args)!r}")
    try:
        cls: Any = importlib.import_module(module)
    except ImportError:
        return described
    for part in qualname.split("."):
        cls = getattr(cls, part, None)
    if not (isinstance(cls, type) and issubclass(cls, BaseException)):
        return described
    try:
        return cls(*args)  # type: ignore[no-any-return]
    except Exception:  # its arguments came back as text, or it takes others than its args
        return described


def raise_error(error: tuple[str, str, list[Any]]) -> None:
    """Raise, in the caller, the exception an entry raised when it was applied."""
    raise make_error(error)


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


def file_path(path: object, directory: bool = False) -> str:
    """``path`` if it names a file: names joined by ``/``, relative, none empty, ``.`` or ``..``.

    With ``directory``, it may also be ``""``, the top, and end with ``/``.
    """
    if not isinstance(path, str):
        raise TypeError(f"a clusterio path is a str, not {type(path).__name__}")
    name = path[:-1] if directory and path.endswith("/") else path
    if directory and name == "":
        return ""
    if name.startswith("/") or any(part in ("", ".", "..") for part in name.split("/")):
        raise ValueError(f"{path!r} is not a clusterio path: names joined by '/', relative, none empty, '.' or '..'")
    return name


def _is_directory(conn: sqlite3.Connection, path: str) -> bool:
    prefix = path + "/"
    return (
        conn.execute("SELECT 1 FROM files WHERE substr(path, 1, ?) = ? LIMIT 1", (len(prefix), prefix)).fetchone()
        is not None
    )


def file_read(conn: sqlite3.Connection, path: str) -> bytes:
    path = file_path(path)
    row = conn.execute("SELECT data FROM files WHERE path = ?", (path,)).fetchone()
    if row is None:
        if _is_directory(conn, path):
            raise IsADirectoryError(21, "Is a directory", path)
        raise FileNotFoundError(2, "No such file", path)
    return bytes(row[0])


def file_names(conn: sqlite3.Connection, path: str) -> list[str]:
    path = file_path(path, directory=True)
    prefix = path + "/" if path else ""
    rows = conn.execute("SELECT path FROM files WHERE substr(path, 1, ?) = ? ORDER BY path", (len(prefix), prefix))
    names = {p[len(prefix) :].split("/", 1)[0] for (p,) in rows}
    if prefix and not names:
        if conn.execute("SELECT 1 FROM files WHERE path = ?", (path,)).fetchone():
            raise NotADirectoryError(20, "Not a directory", path)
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
    """Write a file, as ``open(path, "w" or "a")`` and ``close`` do: a file is not under a file, nor over one."""
    path = file_path(path)
    parts = path.split("/")
    parents = ["/".join(parts[:k]) for k in range(1, len(parts))]
    if (
        parents
        and conn.execute(
            f"SELECT 1 FROM files WHERE path IN ({','.join('?' * len(parents))}) LIMIT 1", parents
        ).fetchone()
    ):
        raise NotADirectoryError(20, "Not a directory", path)
    if _is_directory(conn, path):
        raise IsADirectoryError(21, "Is a directory", path)
    raw = base64.b64decode(data, validate=True)
    if append:
        row = conn.execute("SELECT data FROM files WHERE path = ?", (path,)).fetchone()
        raw = (bytes(row[0]) if row else b"") + raw
    conn.execute("INSERT OR REPLACE INTO files VALUES (?, ?)", (path, raw))


def file_remove(conn: sqlite3.Connection, path: str) -> None:
    path = file_path(path)
    if conn.execute("DELETE FROM files WHERE path = ?", (path,)).rowcount == 0:
        if _is_directory(conn, path):
            raise IsADirectoryError(21, "Is a directory", path)
        raise FileNotFoundError(2, "No such file", path)


def noop(conn: sqlite3.Connection) -> None:
    pass


def members(conn: sqlite3.Connection, config: dict[str, Any]) -> None:
    """Keep the configuration applied, for snapshots: it took effect when its entry was appended."""
    if _config(config) is None:
        raise ValueError("a configuration names each member's address")
    conn.execute("INSERT OR REPLACE INTO meta VALUES ('config', ?)", (dumps(config),))


def sql_execute(conn: sqlite3.Connection, statement: str, parameters: Any) -> sql.Result:
    """One statement of ``clusterio.sqlite3``, with its parameters as ``sql.encode`` makes them."""
    one = sql.one(statement)
    return sql.run(conn, RESERVED, [(one, sql.decode(parameters))] if one is not None else [])


def sql_executemany(conn: sqlite3.Connection, statement: str, parameters: list[Any]) -> sql.Result:
    """One statement, once for each set of parameters, all or none."""
    one = sql.one(statement)
    return sql.run(conn, RESERVED, [(one, sql.decode(p)) for p in parameters] if one is not None else [])


def sql_executescript(conn: sqlite3.Connection, script: str) -> sql.Result:
    """The statements of a script, all or none."""
    sql.run(conn, RESERVED, [(s, []) for s in sql.split(script)])
    return sql.Result([], None, -1, None)


def call(conn: sqlite3.Connection, name: str, args: list[Any], kwargs: dict[str, Any]) -> Any:
    """Run a transaction: the function registered as ``module:qualname``. Its result is a JSON value."""
    result = transaction_function(name)(*args, **kwargs)
    dumps(result)  # TypeError or ValueError, and its writes undone, on every node alike
    return result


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


# What each op's arguments must be, from its signature: a log entry is checked before any of it reaches SQLite,
# whose errors would stop the node, and so every node, as they are not the entry's outcome.
_KINDS: dict[str, Callable[[Any], bool]] = {
    "str": lambda v: isinstance(v, str),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "bool": lambda v: isinstance(v, bool),
    "list[Any]": lambda v: isinstance(v, list),
    "dict[str, Any]": lambda v: isinstance(v, dict),
    "Any": lambda v: True,
}


def _signature(fn: Callable[..., Any]) -> list[tuple[str, str]]:
    params = list(inspect.signature(fn).parameters.values())[1:]  # after the connection
    return [(p.name, str(p.annotation)) for p in params]


def _check_args(op: str, args: list[Any]) -> None:
    signature = SIGNATURES.get(op)
    if signature is None:
        raise ValueError(f"no such operation: {op!r}")
    if len(args) != len(signature):
        raise TypeError(f"{op} takes {len(signature)} arguments, not {len(args)}")
    for (name, kind), value in zip(signature, args, strict=True):
        if not _KINDS[kind](value):
            raise TypeError(f"{op}: {name} is {kind}, not {type(value).__name__}")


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
        members,
        sql_execute,
        sql_executemany,
        sql_executescript,
        call,
    )
}
SIGNATURES = {name: _signature(fn) for name, fn in OPS.items()}
assert all(kind in _KINDS for signature in SIGNATURES.values() for _, kind in signature), SIGNATURES
