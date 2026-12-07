"""clusterio.sqlite3: the cluster's SQL database, as the sqlite3 module's.

Every node must end with the same database, byte for byte as SQL sees it: the same rows, the same rowids, the
same values from random() and the clock. So the tests compare whole databases across nodes, and plant what
would make a node differ: another time zone, a dropped log, a snapshot, a node's own error.
"""

from __future__ import annotations

import json
import sqlite3 as stdlib_sqlite3
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes, eventually
from test_compaction import compacting  # noqa: F401  # a fixture

import clusterio
from clusterio import Cluster, sql, sqlite3, store
from clusterio.store import Store


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


@pytest.fixture
def db(cluster: Cluster) -> sqlite3.Connection:
    return sqlite3.connect(cluster=cluster)


def dump(conn: stdlib_sqlite3.Connection) -> list[Any]:
    """Every object of clusterio.sqlite3's, with its SQL, and every row of each table, with its rowid."""
    names = [
        (kind, name, text)
        for kind, name, text in conn.execute("SELECT type, name, sql FROM sqlite_master ORDER BY name")
        if name not in store.RESERVED
    ]
    rows = []
    for kind, name, _ in names:
        if kind == "table":
            rowid = (
                ""
                if "WITHOUT ROWID"
                in conn.execute("SELECT sql FROM sqlite_master WHERE name = ?", (name,)).fetchone()[0].upper()
                else "rowid, "
            )
            rows.append(conn.execute(f'SELECT {rowid}* FROM "{name}" ORDER BY 1').fetchall())  # noqa: S608
    version = conn.execute("PRAGMA user_version").fetchone()
    return [names, rows, version]


def database(node: Cluster) -> list[Any]:
    return node.read(dump)


# The API, as sqlite3's.


def test_a_write_returns_what_sqlite3_returns_and_a_read_its_rows(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT UNIQUE, lang TEXT)")
    cur = db.execute("INSERT INTO users (name, lang) VALUES (?, ?)", ("ada", "python"))
    assert (cur.lastrowid, cur.rowcount, cur.description) == (1, 1, None)
    db.executemany("INSERT INTO users (name, lang) VALUES (:name, :lang)", [{"name": "grace", "lang": "cobol"}])
    cur = db.execute("SELECT name, lang FROM users ORDER BY id")
    assert [d[0] for d in cur.description] == ["name", "lang"]
    assert cur.fetchone() == ("ada", "python")
    assert cur.fetchall() == [("grace", "cobol")]
    assert cur.fetchone() is None
    cur = db.cursor().execute("INSERT INTO users (name) VALUES ('alan')")
    cur.execute("UPDATE users SET lang = 'logic' RETURNING name")
    assert (cur.rowcount, sorted(cur)) == (3, [("ada",), ("alan",), ("grace",)])
    assert cur.lastrowid == 3  # unchanged by a statement that inserts nothing, as sqlite3 keeps it
    cur = db.cursor()
    cur.arraysize = 2
    assert cur.execute("SELECT id FROM users ORDER BY id").fetchmany() == [(1,), (2,)]
    assert cur.fetchmany(5) == [(3,)]
    with db:  # commits, as sqlite3's does; each call was committed already
        db.execute("DELETE FROM users WHERE name = ?", ["ada"])
    db.commit()
    db.rollback()  # nothing to undo: the delete is the cluster's
    assert db.execute("SELECT count(*) FROM users").fetchone() == (2,)
    assert not db.in_transaction


def test_values_come_back_as_sqlite3_gives_them(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE v (x)")
    values = [None, 0, -(2**63), 2**63 - 1, 1.5, float("inf"), float("-inf"), "", "héllo\n", b"", b"\x00\xff", True]
    db.executemany("INSERT INTO v VALUES (?)", [(v,) for v in values])
    db.execute("INSERT INTO v VALUES (?)", (bytearray(b"ab"),))
    db.execute("INSERT INTO v VALUES (?)", (memoryview(b"cd"),))
    db.execute("INSERT INTO v VALUES (?)", (float("nan"),))  # SQLite stores NaN as NULL
    got = [x for (x,) in db.execute("SELECT x FROM v ORDER BY rowid")]
    assert got == [*values[:-1], 1, b"ab", b"cd", None]
    assert [type(x) for x in got[9:11]] == [bytes, bytes]
    with pytest.raises(OverflowError):
        db.execute("INSERT INTO v VALUES (?)", (2**63,))
    with pytest.raises(sqlite3.ProgrammingError, match="not supported"):
        db.execute("INSERT INTO v VALUES (?)", (object(),))
    with pytest.raises(sqlite3.ProgrammingError):
        db.execute("INSERT INTO v VALUES (?)", 5)


def test_a_statement_that_fails_raises_sqlite3s_error_and_changes_nothing(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE t (x INTEGER PRIMARY KEY)")
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE"):
        db.executemany("INSERT INTO t VALUES (?)", [(1,), (2,), (1,)])
    with pytest.raises(sqlite3.IntegrityError):
        db.executescript("INSERT INTO t VALUES (3); INSERT INTO t VALUES (3);")
    assert db.execute("SELECT count(*) FROM t").fetchone() == (0,)  # all of a call, or none
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        db.execute("SELECT * FROM missing")
    with pytest.raises(sqlite3.OperationalError, match="syntax"):
        db.execute("INSRT INTO t VALUES (1)")
    with pytest.raises(sqlite3.ProgrammingError, match="one statement"):
        db.execute("INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)")
    with pytest.raises(sqlite3.ProgrammingError):
        db.execute("INSERT INTO t VALUES (?)", (1, 2))
    assert db.execute("SELECT count(*) FROM t").fetchone() == (0,)
    with pytest.raises(sqlite3.ProgrammingError, match="null character"):
        db.execute("SELECT 1\x00")


def test_a_script_runs_its_statements_in_order_and_a_trigger_is_one_of_them(db: sqlite3.Connection) -> None:
    db.executescript(
        """
        -- a comment; with a semicolon
        CREATE TABLE t (x TEXT);
        CREATE TABLE audit (x TEXT);
        CREATE TRIGGER t_audit AFTER INSERT ON t BEGIN INSERT INTO audit VALUES (new.x || ';'); END;
        INSERT INTO t VALUES ('a;b'); /* and ; here */
        INSERT INTO t VALUES ('c')
        """
    )
    assert db.execute("SELECT x FROM audit ORDER BY rowid").fetchall() == [("a;b;",), ("c;",)]
    assert db.execute("-- only a comment").fetchall() == []
    assert db.executescript("").fetchall() == []


def test_named_parameters_take_a_dict_and_question_marks_a_sequence(db: sqlite3.Connection) -> None:
    assert db.execute("SELECT :a, @b, $c", {"a": 1, "b": 2, "c": 3}).fetchone() == (1, 2, 3)
    assert db.execute("SELECT ?, ?2", (1, 2)).fetchone() == (1, 2)
    assert db.execute("SELECT ':a', \"?\", ? -- :b\n", (5,)).fetchone() == (":a", "?", 5)
    with pytest.raises(sqlite3.ProgrammingError, match="named"):
        db.execute("SELECT :a", (1,))
    with pytest.raises(sqlite3.ProgrammingError):
        db.execute("SELECT ?", {"a": 1})


def test_a_closed_connection_or_cursor_refuses_work(db: sqlite3.Connection) -> None:
    cur = db.execute("SELECT 1")
    cur.close()
    with pytest.raises(sqlite3.ProgrammingError, match="closed cursor"):
        cur.fetchall()
    db.close()
    with pytest.raises(sqlite3.ProgrammingError, match="closed database"):
        db.execute("SELECT 1")


def test_the_module_mirrors_sqlite3s_errors() -> None:
    import sqlite3 as std

    for name in ("Error", "IntegrityError", "OperationalError", "ProgrammingError", "NotSupportedError"):
        assert getattr(sqlite3, name) is getattr(std, name)
    assert clusterio.sqlite3 is sqlite3


def test_the_module_connects_to_the_default_cluster(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    from clusterio import cluster as cluster_module

    with Cluster(data=tmp_path) as c:
        monkeypatch.setattr(cluster_module, "_using", lambda: c)
        clusterio.sqlite3.connect().execute("CREATE TABLE t (x)")
        assert sqlite3.connect(cluster=c).execute("SELECT name FROM sqlite_master WHERE name = 't'").fetchall()


# Reads are local; writes go through the log.


def test_a_read_runs_here_and_a_write_through_the_log(cluster: Cluster, db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE t (x)")
    length = cluster.status()["log_length"]
    for read in ["SELECT * FROM t", "WITH c AS (SELECT 1) SELECT * FROM c", "PRAGMA table_info(t)", "EXPLAIN SELECT 1"]:
        db.execute(read).fetchall()
    assert cluster.status()["log_length"] == length
    for write in [
        "INSERT INTO t VALUES (1)",
        "WITH c AS (SELECT 2) INSERT INTO t SELECT * FROM c",
        "PRAGMA user_version = 3",
    ]:
        db.execute(write)
    assert cluster.status()["log_length"] == length + 3
    assert db.execute("PRAGMA user_version").fetchone() == (3,)


def test_a_read_that_fails_here_is_decided_by_the_log(
    cluster: Cluster, db: sqlite3.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A table another node made may not be here yet: this node's copy does not say it is missing, the log does."""
    db.execute("CREATE TABLE t (x)")
    db.execute("INSERT INTO t VALUES (1)")
    lagging = Store(str(cluster.data / "lagging.db"))  # a copy that has not applied the table yet
    assert sql.read(lagging.conn, store.RESERVED, "SELECT x FROM t", []) is None
    lagging.close()
    monkeypatch.setattr(sql, "read", lambda *_: None)
    length = cluster.status()["log_length"]
    assert db.execute("SELECT x FROM t").fetchall() == [(1,)]
    assert cluster.status()["log_length"] == length + 1
    with pytest.raises(sqlite3.OperationalError, match="no such table"):
        db.execute("SELECT x FROM missing")


@pytest.fixture
def nodes(tmp_path: Path) -> Iterator[Nodes]:
    n = Nodes(tmp_path)
    yield n
    n.close()


# What would make nodes differ is refused, or made the same on each.

DBSTAT = "ENABLE_DBSTAT_VTAB" in {o for (o,) in stdlib_sqlite3.connect(":memory:").execute("PRAGMA compile_options")}


@pytest.mark.parametrize(
    "statement, why",
    [
        ("BEGIN", "each call is a transaction"),
        ("COMMIT", "each call is a transaction"),
        ("SAVEPOINT s", "savepoints"),
        ("ATTACH 'other.db' AS other", "ATTACH"),
        ("VACUUM", "VACUUM"),
        ("CREATE TEMP TABLE t (x)", "temporary"),
        ("CREATE TABLE temp.t (x)", "temporary"),
        ("PRAGMA journal_mode = DELETE", "PRAGMA journal_mode"),
        ("PRAGMA foreign_keys = ON", "PRAGMA foreign_keys"),
        ("PRAGMA writable_schema = ON", "PRAGMA writable_schema"),
        ("SELECT * FROM log", "clusterio's own"),
        ("SELECT * FROM dicts", "clusterio's own"),
        ("CREATE TABLE meta (x)", "clusterio's own"),
        ("CREATE TABLE Files (x)", "clusterio's own"),
        ("CREATE TABLE clusterio_next (x)", "clusterio's own"),
        ("CREATE INDEX i ON requests (seq)", "clusterio's own"),
        ("CREATE TRIGGER tr AFTER INSERT ON lists BEGIN SELECT 1; END", "clusterio's own"),
        ("DROP TABLE log", "clusterio's own"),
        ("ALTER TABLE meta RENAME TO m", "clusterio's own"),
        pytest.param(
            "SELECT * FROM dbstat",
            "lays out",
            marks=pytest.mark.skipif(not DBSTAT, reason="this SQLite is built without dbstat: no such table"),
        ),
        ("CREATE VIRTUAL TABLE s USING dbstat", "virtual tables of dbstat"),
    ],
)
def test_what_is_a_nodes_own_is_refused(db: sqlite3.Connection, statement: str, why: str) -> None:
    with pytest.raises(sqlite3.NotSupportedError, match=why):
        db.execute(statement)


def test_a_view_or_trigger_on_clusterios_tables_is_refused_where_it_reads_them(db: sqlite3.Connection) -> None:
    db.execute("CREATE VIEW v AS SELECT * FROM log")
    db.execute("CREATE TABLE t (x)")
    db.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN DELETE FROM dicts; END")
    with pytest.raises(sqlite3.NotSupportedError, match="clusterio's own"):
        db.execute("SELECT * FROM v")
    with pytest.raises(sqlite3.NotSupportedError, match="clusterio's own"):
        db.execute("INSERT INTO t VALUES (1)")


@pytest.mark.parametrize(
    "function",
    ["last_insert_rowid()", "total_changes()", "sqlite_version()", "sqlite_source_id()"],
)
def test_a_function_of_the_node_is_refused_where_a_statement_writes(db: sqlite3.Connection, function: str) -> None:
    db.execute("CREATE TABLE t (x)")
    assert db.execute(f"SELECT {function}").fetchone() is not None  # a read: this node's, and fine
    with pytest.raises(sqlite3.NotSupportedError, match="differs from node to node"):
        db.execute(f"INSERT INTO t VALUES ({function})")
    db.execute(f"CREATE TABLE d (x DEFAULT ({function}))")  # SQL may call a function where no statement names it
    with pytest.raises(sqlite3.NotSupportedError, match="differs from node to node"):
        db.execute("INSERT INTO d DEFAULT VALUES")


def test_localtime_is_refused_where_a_statement_writes(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE t (x)")
    for modifier in ("localtime", "UTC"):
        with pytest.raises(sqlite3.NotSupportedError, match="time zone"):
            db.execute("INSERT INTO t VALUES (datetime('2020-01-01', ?))", (modifier,))
    db.execute("INSERT INTO t VALUES (datetime('2020-01-01', '+1 day'))")
    assert db.execute("SELECT x FROM t").fetchall() == [("2020-01-02 00:00:00",)]


@pytest.mark.parametrize(
    "write",
    [
        "INSERT INTO plain (rowid, x) VALUES (9223372036854775807, 1)",
        "UPDATE plain SET rowid = 9223372036854775807",
        "INSERT INTO counted (id) VALUES (9223372036854775807)",
        "UPDATE sqlite_sequence SET seq = 9223372036854775807",
        "INSERT INTO docs (rowid, body) VALUES (9223372036854775807, 'x')",
        "INSERT INTO shadowed (rowid, _rowid_, x) VALUES ('a', 'b', 1); UPDATE shadowed SET oid = 9223372036854775807",
        "INSERT INTO audited VALUES (1)",  # its trigger writes the largest rowid
    ],
)
def test_no_write_leaves_the_largest_rowid_which_sqlite_follows_at_random(db: sqlite3.Connection, write: str) -> None:
    db.executescript(
        "CREATE TABLE plain (x);"
        "CREATE TABLE counted (id INTEGER PRIMARY KEY AUTOINCREMENT, x);"
        "INSERT INTO plain VALUES (0); INSERT INTO counted (x) VALUES (0);"
        "CREATE VIRTUAL TABLE docs USING fts5(body);"
        "CREATE TABLE shadowed (rowid, _rowid_, x);"
        "CREATE TABLE audited (x);"
        "CREATE TRIGGER audit AFTER INSERT ON audited BEGIN INSERT INTO plain (rowid) VALUES (9223372036854775807); END;"
        "CREATE TABLE keyed (k INTEGER PRIMARY KEY, v) WITHOUT ROWID;"
    )
    before = database(db._cluster())
    with pytest.raises(sqlite3.NotSupportedError, match="largest rowid"):
        db.executescript(write)
    assert database(db._cluster()) == before
    db.execute("INSERT INTO plain (rowid) VALUES (9223372036854775806)")  # one below is fine
    db.execute("INSERT INTO keyed VALUES (9223372036854775807, 1)")  # a key, not a rowid SQLite picks


def stamped() -> list[Any]:
    """A transaction: the entry's time, as clusterio.now() and as SQL's 'now'."""
    db = sqlite3.connect()
    row = db.execute(
        "SELECT unixepoch('now', 'subsec'), datetime('now'), CURRENT_TIMESTAMP, julianday() > 0, strftime('%s')"
    ).fetchone()
    return [clusterio.now(), *row]


def test_now_in_sql_is_the_entrys_time(cluster: Cluster) -> None:
    now, subsec, text, current, julian, seconds = cluster.transaction(stamped)()
    assert abs(subsec - now) < 0.001
    assert text == current == time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(int(now)))
    assert julian == 1 and int(seconds) == int(now)


def test_random_and_the_clock_give_every_node_the_same_rows(nodes: Nodes) -> None:
    a = sqlite3.connect(cluster=nodes.nodes["a"])
    a.execute(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, token BLOB DEFAULT (randomblob(16)), n INT DEFAULT (random()),"
        " at TEXT DEFAULT CURRENT_TIMESTAMP, day TEXT DEFAULT (date('now')), ms REAL DEFAULT (unixepoch('subsec')))"
    )
    for name, node in nodes.nodes.items():
        db = sqlite3.connect(cluster=node)
        db.executemany("INSERT INTO t (id) VALUES (?)", [(k,) for k in range(10)] if name == "a" else [])
        db.execute("INSERT INTO t DEFAULT VALUES")
        db.execute("INSERT INTO t (n) SELECT random() FROM t WHERE id < 3 ORDER BY id")
    rows = a.execute("SELECT token, n FROM t").fetchall()
    assert len({token for token, _ in rows}) == len(rows) and len({n for _, n in rows}) == len(rows)
    clusterio_now = time.time()
    assert all(abs(ms - clusterio_now) < 30 for (ms,) in a.execute("SELECT ms FROM t"))
    for node in nodes.nodes.values():
        node.sync()
    assert database(nodes.nodes["a"]) == database(nodes.nodes["b"]) == database(nodes.nodes["c"])


# SQL in transactions: read, decide and write as one step.


def transfer(source: str, dest: str, amount: int) -> bool:
    db = sqlite3.connect()
    (balance,) = db.execute("SELECT balance FROM accounts WHERE name = ?", (source,)).fetchone()
    if balance < amount:
        return False
    db.execute("UPDATE accounts SET balance = balance - ? WHERE name = ?", (amount, source))
    db.execute("UPDATE accounts SET balance = balance + ? WHERE name = ?", (amount, dest))
    clusterio.list("transfers").append([source, dest, amount])
    return True


def insert_or_count(name: str) -> int:
    db = sqlite3.connect()
    try:
        db.execute("INSERT INTO names (name) VALUES (?)", (name,))
    except sqlite3.IntegrityError:
        db.execute("UPDATE names SET seen = seen + 1 WHERE name = ?", (name,))
    return db.execute("SELECT seen FROM names WHERE name = ?", (name,)).fetchone()[0]  # type: ignore[no-any-return]


def inserts_some(names: list[str]) -> list[Any]:
    db = sqlite3.connect()
    try:
        db.executemany("INSERT INTO names (name) VALUES (?)", [(n,) for n in names])
    except sqlite3.IntegrityError:
        pass
    return db.execute("SELECT name FROM names WHERE name = ?", (names[0],)).fetchall()


def fails_after_writing() -> None:
    db = sqlite3.connect()
    db.execute("INSERT INTO names (name) VALUES ('half')")
    clusterio.dict("d")["half"] = True
    raise ValueError("undo all")


def test_a_transaction_reads_decides_and_writes_sql_as_one_step(cluster: Cluster, db: sqlite3.Connection) -> None:
    db.executescript(
        "CREATE TABLE accounts (name TEXT PRIMARY KEY, balance INT CHECK (balance >= 0));"
        "INSERT INTO accounts VALUES ('a', 10), ('b', 0);"
        "CREATE TABLE names (name TEXT PRIMARY KEY, seen INT DEFAULT 1);"
    )
    move = cluster.transaction(transfer)
    assert move("a", "b", 7) and not move("a", "b", 7)
    assert db.execute("SELECT * FROM accounts ORDER BY name").fetchall() == [("a", 3), ("b", 7)]
    assert list(cluster.list("transfers")) == [["a", "b", 7]]
    count = cluster.transaction(insert_or_count)
    assert [count("x"), count("x"), count("y")] == [1, 2, 1]  # an error caught in it is the transaction's to handle
    assert cluster.transaction(inserts_some)(["p", "x"]) == []  # a call that raised left none of its rows
    with pytest.raises(ValueError, match="undo all"):
        cluster.transaction(fails_after_writing)()
    assert db.execute("SELECT * FROM names WHERE name = 'half'").fetchall() == []
    assert "half" not in cluster.dict("d")


# Snapshots carry the database whole.


def test_a_node_back_after_compaction_gets_the_database_by_snapshot(tmp_path: Path, compacting: None) -> None:  # noqa: F811
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        behind = next(n for n in nodes.nodes if n != leader.node)
        nodes.stop(behind)
        db = sqlite3.connect(cluster=leader)
        db.executescript(
            "CREATE TABLE plain (x);"  # rowids SQLite may renumber when it copies a table: they must be kept
            "CREATE TABLE counted (id INTEGER PRIMARY KEY AUTOINCREMENT, x);"
            "CREATE TABLE keyed (k TEXT PRIMARY KEY, v) WITHOUT ROWID;"
            "CREATE VIRTUAL TABLE docs USING fts5(body);"
            "CREATE INDEX plain_x ON plain (x);"
            "CREATE VIEW big AS SELECT * FROM plain WHERE x > 50;"
            "CREATE TRIGGER count_it AFTER INSERT ON plain BEGIN INSERT INTO counted (x) VALUES (new.x); END;"
            "PRAGMA user_version = 9;"
        )
        for k in range(120):
            db.execute("INSERT INTO plain VALUES (?)", (k,))
            db.execute("INSERT INTO keyed VALUES (?, randomblob(8))", (str(k),))
            db.execute("INSERT INTO docs VALUES (?)", (f"document {k} about clusters",))
        db.execute("DELETE FROM plain WHERE x % 3 = 0")
        db.execute("DELETE FROM counted WHERE id > 100")  # AUTOINCREMENT never gives these ids again
        eventually(lambda: leader.status()["snapshot_index"] > 50)

        back = nodes.start(behind)
        eventually(lambda: back.status()["applied"] >= leader.status()["commit_index"], timeout=30)
        assert back.status()["snapshot_index"] > 0
        assert database(back) == database(leader)
        mine = sqlite3.connect(cluster=back)
        assert mine.execute("SELECT count(*) FROM docs WHERE docs MATCH 'document'").fetchone() == (120,)
        mine.execute("INSERT INTO plain VALUES (1000)")
        for node in nodes.nodes.values():
            node.sync()
        assert database(back) == database(leader)
        assert mine.execute("SELECT max(id) FROM counted").fetchone()[0] > 120
    finally:
        nodes.close()


def entry(rid: str, *op: object) -> str:
    return json.dumps({"id": rid, "now": 1, "op": list(op)})


def test_a_snapshot_brings_the_database_and_keeps_the_nodes_own_state(tmp_path: Path) -> None:
    source = Store(str(tmp_path / "source.db"))
    source.save_vote(3, "source")
    source.write_log(
        1,
        [
            (1, entry("s:1", "sql_executescript", "CREATE TABLE t (x); INSERT INTO t VALUES (1), (2);")),
            (1, entry("s:2", "sql_execute", "DELETE FROM t WHERE x = 1", [])),
        ],
    )
    source.apply(1, [v for _, v in source.entries()])
    path = str(tmp_path / "snap.db")
    assert source.export_snapshot(path) == (2, 1)
    source.close()

    target = Store(str(tmp_path / "target.db"))
    target.claim("target", {"target": "x:1", "source": "y:1"}, "c")
    target.save_vote(5, "target")
    target.install_snapshot(path, 2, 1, [(2, entry("t:3", "noop"))])
    assert target.conn.execute("SELECT rowid, x FROM t").fetchall() == [(2, 2)]
    assert (target.meta("node"), target.meta("term"), target.meta("voted_for")) == ("target", 5, "target")
    assert (target.meta("applied"), target.base(), target.entries()) == (2, (2, 1), [(2, entry("t:3", "noop"))])
    target.close()


# A node's own error stops it; it is never taken for the statement's outcome.


def swallows(statement: str) -> str:
    """A transaction that catches whatever its SQL raises."""
    try:
        sqlite3.connect().execute(statement)
    except Exception as e:
        return type(e).__name__
    return "ran"


def test_a_nodes_own_error_stops_it_even_when_a_transaction_catches_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    s = Store(str(tmp_path / "s.db"))
    s.apply(1, [entry("r:1", "sql_execute", "CREATE TABLE t (x UNIQUE)", [])])
    s.apply(2, [entry("r:2", "sql_execute", "INSERT INTO t VALUES (1)", [])])
    [outcome] = s.apply(3, [entry("r:3", "sql_execute", "INSERT INTO t VALUES (1)", [])])
    assert outcome.error is not None and outcome.error[1] == "IntegrityError"  # the statement's: on every node

    # As if this node's disk failed as the statement ran: the error is the node's, not the statement's.
    monkeypatch.setattr(sql, "is_fault", lambda e: isinstance(e, stdlib_sqlite3.IntegrityError))
    for op in (
        ["sql_execute", "INSERT INTO t VALUES (1)", []],
        ["call", f"{__name__}:swallows", ["INSERT INTO t VALUES (1)"], {}],
    ):
        store.TRANSACTIONS.setdefault(f"{__name__}:swallows", swallows)
        with pytest.raises(stdlib_sqlite3.IntegrityError):
            s.apply(4, [entry("r:4", *op)])
        assert s.meta("applied") == 3  # nothing of the batch applied
    s.close()


def test_a_refused_statement_is_its_outcome_on_every_node_not_a_fault(tmp_path: Path) -> None:
    s = Store(str(tmp_path / "s.db"))
    [outcome] = s.apply(1, [entry("r:1", "sql_execute", "CREATE TABLE meta (x)", [])])
    assert outcome.error is not None and outcome.error[:2] == ("sqlite3", "NotSupportedError")
    [outcome] = s.apply(2, [entry("r:2", "sql_execute", "SELECT ?", [{"blob": 5}])])
    assert outcome.error is not None and outcome.error[1] == "TypeError"
    assert s.meta("applied") == 2
    s.close()


def test_an_entry_gives_its_time_and_random_numbers_to_its_sql(tmp_path: Path) -> None:
    """Applied at any time on any node, an entry's SQL sees the time stamped on it, and random numbers drawn
    from its index."""
    table = (
        "CREATE TABLE t (a DEFAULT CURRENT_TIMESTAMP, b DEFAULT (datetime('now')), c DEFAULT (unixepoch('subsec')),"
        " d DEFAULT (strftime('%s')), e DEFAULT (date()), f DEFAULT (time('NOW', '+1 hour')), r DEFAULT (random()),"
        " g DEFAULT (randomblob(4)))"
    )
    stores = [Store(str(tmp_path / f"{k}.db")) for k in range(2)]
    for s in stores:
        s.apply(1, [entry("r:1", "sql_execute", table, [])])
        s.apply(
            2,
            [
                json.dumps(
                    {
                        "id": "r:2",
                        "now": 86400.5,
                        "op": ["sql_executescript", "INSERT INTO t DEFAULT VALUES; INSERT INTO t DEFAULT VALUES;"],
                    }
                )
            ],
        )
    rows = [s.conn.execute("SELECT * FROM t").fetchall() for s in stores]
    for s in stores:
        s.close()
    assert rows[0] == rows[1]
    first, second = rows[0]
    assert first[:6] == ("1970-01-02 00:00:00", "1970-01-02 00:00:00", 86400.5, "86400", "1970-01-02", "01:00:00")
    assert first[6:] != second[6:]  # two draws of the entry's numbers


def test_sql_survives_a_restart(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c:
        sqlite3.connect(cluster=c).executescript("CREATE TABLE t (x); INSERT INTO t VALUES (randomblob(4));")
        before = database(c)
    with Cluster(data=tmp_path) as c:
        assert database(c) == before


# What dqlite's gateway and client tests check of one node's SQL (canonical/dqlite, test/unit/test_gateway.c and
# test/integration/test_client.c), as clusterio.sqlite3 has it.


def test_a_statement_takes_as_many_parameters_as_sqlite_does(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE test (n INT)")
    db.executemany("INSERT INTO test VALUES (?)", [(k,) for k in range(1000)])
    where = f"n IN ({', '.join(['?'] * 999)})"
    assert db.execute(f"SELECT count(*) FROM test WHERE {where}", list(range(999))).fetchone() == (999,)
    assert db.execute(f"DELETE FROM test WHERE {where}", list(range(999))).rowcount == 999
    named = {f"p{k}": k for k in range(999, 1000)}
    assert db.execute("SELECT count(*) FROM test WHERE n = :p999", named).fetchone() == (1,)
    too_many = f"n IN ({', '.join(['?'] * 40000)})"
    for sql_ in (f"SELECT * FROM test WHERE {too_many}", f"DELETE FROM test WHERE {too_many}"):
        with pytest.raises(sqlite3.OperationalError, match="too many SQL variables"):
            db.execute(sql_, list(range(40000)))


def test_a_script_of_ten_thousand_statements_runs_each(db: sqlite3.Connection) -> None:
    db.executescript("CREATE TABLE IF NOT EXISTS test (n INT);" * 10000 + "INSERT INTO test (n) VALUES (17);")
    cur = db.execute("SELECT n FROM test")
    assert [d[0] for d in cur.description] == ["n"] and cur.fetchall() == [(17,)]


def test_null_comes_back_null_whatever_the_declared_type(db: sqlite3.Connection) -> None:
    types = ["INTEGER", "TEXT", "REAL", "BLOB", "BOOLEAN", "DATETIME", "DATE", "TIMESTAMP"]
    db.execute(f"CREATE TABLE t ({', '.join(f'c{k} {t}' for k, t in enumerate(types))})")
    db.execute(f"INSERT INTO t VALUES ({', '.join(['NULL'] * len(types))})")
    db.execute(f"INSERT INTO t VALUES ({', '.join(['?'] * len(types))})", [None] * len(types))
    assert db.execute("SELECT * FROM t").fetchall() == [(None,) * len(types)] * 2


def test_a_huge_row_is_written_and_replaced_whole(cluster: Cluster, db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE model (key TEXT, value TEXT, UNIQUE (key))")
    huge = "A" * 20_000_000
    literal = f"INSERT OR REPLACE INTO model (key, value) VALUES ('my-key-1', '{huge}')"
    for _ in range(2):
        db.execute(literal)
        db.execute("INSERT OR REPLACE INTO model VALUES (?, ?)", ("my-key-2", huge.encode()))
    rows = db.execute("SELECT key, length(value), typeof(value) FROM model ORDER BY key").fetchall()
    assert rows == [("my-key-1", 20_000_000, "text"), ("my-key-2", 20_000_000, "blob")]
    length = cluster.status()["log_length"]
    with pytest.raises(ValueError, match="over clusterio's limit"):
        db.execute("INSERT INTO model VALUES ('too big', ?)", ("A" * 70_000_000,))
    assert cluster.status()["log_length"] == length  # refused before it reached the log


def test_returning_rows_and_a_returning_write_that_fails_writes_nothing(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE test (n INT)")
    db.execute("CREATE UNIQUE INDEX test_n ON test (n)")
    assert db.execute("INSERT INTO test (n) VALUES (123) RETURNING n").fetchall() == [(123,)]
    with pytest.raises(sqlite3.IntegrityError, match="UNIQUE constraint failed: test.n"):
        db.execute("INSERT INTO test (n) VALUES (124), (123) RETURNING n")
    assert db.execute("SELECT n FROM test").fetchall() == [(123,)]
    big = db.execute(
        "INSERT INTO test (n) WITH RECURSIVE seq(k) AS (SELECT 1000 UNION ALL SELECT k + 1 FROM seq WHERE k < 10999)"
        " SELECT k FROM seq RETURNING n"
    ).fetchall()
    assert big == [(k,) for k in range(1000, 11000)]


def test_a_query_of_many_rows_gives_them_all_in_order(db: sqlite3.Connection) -> None:
    cur = db.execute(
        "WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < ?) SELECT * FROM seq", (100_000,)
    )
    assert cur.description[0][0] == "n"
    assert cur.fetchmany(3) == [(1,), (2,), (3,)]
    rest = cur.fetchall()
    assert len(rest) == 99_997 and rest[-1] == (100_000,)


@pytest.mark.parametrize("empty", ["", " -- This is a comment", "  ;  ", "/* only */ ;;"])
def test_an_empty_statement_does_nothing(cluster: Cluster, db: sqlite3.Connection, empty: str) -> None:
    length = cluster.status()["log_length"]
    for cur in (db.execute(empty), db.executescript(empty), db.executemany(empty, [()])):
        assert (cur.fetchall(), cur.description) == ([], None)
    assert cluster.status()["log_length"] == length


def test_a_comment_after_a_statement_is_no_second_statement(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE test (n INT); /* comment */")
    db.execute("INSERT INTO test VALUES (1); -- comment")
    assert db.execute("SELECT n FROM test; ").fetchall() == [(1,)]
    for two in ("SELECT * FROM test; SELECT (n) FROM test", "INSERT INTO test VALUES (2); SELECT 1"):
        with pytest.raises(sqlite3.ProgrammingError, match="one statement"):
            db.execute(two)
    assert db.execute("SELECT n FROM test").fetchall() == [(1,)]


@pytest.mark.parametrize(
    "vacuum",
    [" VACUUM \r\t\n ", " VACUUM \r\t\n main \t\n", " VACUUM 'main'", ' VACUUM "main"', "VACUUM INTO 'copy.db'"],
)
def test_vacuum_is_refused_however_it_is_written(db: sqlite3.Connection, vacuum: str) -> None:
    db.execute("CREATE TABLE test (n INTEGER PRIMARY KEY)")
    db.execute("INSERT INTO test VALUES (1)")
    with pytest.raises(sqlite3.NotSupportedError, match="VACUUM"):
        db.execute(vacuum)
    with pytest.raises(sqlite3.NotSupportedError, match="VACUUM"):
        db.executescript(f"INSERT INTO test VALUES (2); {vacuum}")
    assert db.execute("SELECT n FROM test").fetchall() == [(1,)]


def test_foreign_keys_hold_and_cascade(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY NOT NULL)")
    db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY NOT NULL, a_id NOT NULL REFERENCES a (id) ON DELETE CASCADE)")
    db.execute("INSERT INTO a (id) VALUES (1), (2)")
    with pytest.raises(sqlite3.IntegrityError, match="FOREIGN KEY constraint failed"):
        db.execute("INSERT INTO b (id, a_id) VALUES (1, 10)")
    db.execute("INSERT INTO b (a_id) VALUES (1), (1), (2)")
    db.execute("DELETE FROM a WHERE id = 1")
    assert db.execute("SELECT a_id FROM b").fetchall() == [(2,)]
    assert db.execute("PRAGMA foreign_key_check").fetchall() == []


def test_a_large_table_definition_needs_no_pragma(db: sqlite3.Connection) -> None:
    with pytest.raises(sqlite3.NotSupportedError, match="auto_vacuum"):
        db.executescript("PRAGMA auto_vacuum = FULL")
    comments = "".join(f" -- line {k} of a definition big enough for an overflow page\n" for k in range(100))
    db.execute(f"CREATE TABLE IF NOT EXISTS test (id INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT{comments})")
    db.executemany("INSERT INTO test DEFAULT VALUES", [()] * 100)
    assert db.execute("SELECT max(id) FROM test").fetchone() == (100,)


def test_a_check_constraint_says_what_failed(db: sqlite3.Connection) -> None:
    db.execute("CREATE TABLE test (id CHECK (id <> 2))")
    with pytest.raises(sqlite3.IntegrityError, match=r"CHECK constraint failed: id <> 2"):
        db.execute("INSERT INTO test VALUES (?)", (2,))


@pytest.mark.parametrize(
    "op",
    [
        ["sql_execute", "SELECT ?", 1],
        ["sql_execute", "SELECT ?", [[1]]],
        ["sql_execute", "SELECT ?", [{"blob": "not base64!"}]],
        ["sql_execute", "SELECT ?", [{"float": "1e999"}]],
        ["sql_execute", "SELECT ?", [{"what": 1}]],
        ["sql_execute", 5, []],
        ["sql_executemany", "SELECT ?", [1]],
        ["sql_executescript", ["SELECT 1"]],
        ["sql_execute", "SELECT 1"],
        ["sql_nothing", "SELECT 1"],
    ],
)
def test_a_malformed_entry_fails_alike_on_every_node_and_the_log_goes_on(tmp_path: Path, op: list[Any]) -> None:
    outcomes = []
    for k in range(2):
        s = Store(str(tmp_path / f"{k}.db"))
        [outcome] = s.apply(1, [json.dumps({"id": "r:1", "now": 1, "op": op})])
        [after] = s.apply(2, [entry("r:2", "sql_execute", "CREATE TABLE t (x)", [])])
        assert outcome.error is not None and after.error is None and s.meta("applied") == 2
        outcomes.append(outcome.error)
        s.close()
    assert outcomes[0] == outcomes[1]


def test_a_snapshot_of_the_database_is_whole_and_sound(
    cluster: Cluster, db: sqlite3.Connection, tmp_path: Path
) -> None:
    db.execute("CREATE TABLE test (n INT, data BLOB)")
    db.execute("INSERT INTO test (n, data) VALUES (1, randomblob(256))")
    path = str(tmp_path / "dump.db")
    cluster.store.export_snapshot(path)
    copy = stdlib_sqlite3.connect(path)
    assert copy.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
    assert dump(copy) == database(cluster)
    copy.close()
