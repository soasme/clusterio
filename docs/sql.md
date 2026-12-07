# SQL

`clusterio.sqlite3` is the `sqlite3` module with the cluster's database
behind it. Every node holds a copy, in the same SQLite file as the rest of
its data, and every node sees the same tables.

```python
from clusterio import sqlite3

db = sqlite3.connect()
db.execute("CREATE TABLE IF NOT EXISTS users (id INTEGER PRIMARY KEY, name TEXT UNIQUE, lang TEXT)")
cur = db.execute("INSERT INTO users (name, lang) VALUES (?, ?)", ("ada", "python"))
print(cur.lastrowid)
db.executemany("INSERT INTO users (name, lang) VALUES (:name, :lang)", [{"name": "grace", "lang": "cobol"}])
for name, lang in db.execute("SELECT name, lang FROM users ORDER BY id"):
    print(name, lang)
```

`connect()` takes no file name: the database is the cluster's, one for
all. `connect(cluster=c)` uses a [`Cluster`](embedding.md) of your own.

## Writes go through the log, reads stay here

A statement that writes is an entry of the log, its text and its
parameters. Every node runs it, in log order, as it runs a
[transaction](transactions.md), and `execute` returns once this node has
run it. A statement that only reads runs on this node's copy, with no
network round trip, and may lag writes made through other nodes, as a read
of a `clusterio.dict` may: call `clusterio.sync()` first to see them all.

Each call to `execute`, `executemany` and `executescript` is one
transaction already, applied whole or not at all: a script that fails
halfway leaves nothing behind, and neither does an `executemany`. So the
connection is in autocommit mode, as `sqlite3.connect(isolation_level=None)`
is, and `commit()` and `rollback()` have nothing to do.

```python
from clusterio import sqlite3

db = sqlite3.connect()
db.executescript("""
    CREATE TABLE IF NOT EXISTS accounts (name TEXT PRIMARY KEY, balance INT CHECK (balance >= 0));
    INSERT OR IGNORE INTO accounts VALUES ('a', 10), ('b', 0);
""")
try:
    db.executescript("""
        UPDATE accounts SET balance = balance + 50 WHERE name = 'b';
        UPDATE accounts SET balance = balance - 50 WHERE name = 'a';
    """)
except sqlite3.IntegrityError:
    print("refused: neither update happened")
print(db.execute("SELECT * FROM accounts ORDER BY name").fetchall())   # [('a', 10), ('b', 0)]
```

Errors are `sqlite3`'s own classes, so `except sqlite3.IntegrityError`
works as it does on one disk. Foreign keys are enforced, as if every
connection had run `PRAGMA foreign_keys = ON`: a `REFERENCES` clause holds,
and `ON DELETE CASCADE` cascades, on every node.

## Read, decide and write as one step

Between a `SELECT` on one node and an `UPDATE` after it, another node can
write. Put the two in a transaction: SQL inside one runs on the entry being
applied, on every node, and sees the writes made before it in the same
transaction.

```python
import clusterio
from clusterio import sqlite3

@clusterio.transaction
def transfer(source, dest, amount):
    db = sqlite3.connect()
    (balance,) = db.execute("SELECT balance FROM accounts WHERE name = ?", (source,)).fetchone()
    if balance < amount:
        return False
    db.execute("UPDATE accounts SET balance = balance - ? WHERE name = ?", (amount, source))
    db.execute("UPDATE accounts SET balance = balance + ? WHERE name = ?", (amount, dest))
    return True

db = sqlite3.connect()
db.execute("CREATE TABLE IF NOT EXISTS accounts (name TEXT PRIMARY KEY, balance INT)")
db.execute("INSERT OR IGNORE INTO accounts VALUES ('a', 10), ('b', 0)")
print(transfer("a", "b", 7), transfer("a", "b", 7))   # True False
```

A transaction may catch an error from its SQL and go on: the call that
raised changed nothing. The transaction's result must be a JSON value, so
return rows, not a cursor.

## Every node computes the same

A write runs on every node, so each must get the same result from it. What
SQLite would compute differently on each node is made the same, or refused
where a statement writes and in a transaction:

| SQL | On every node |
| --- | --- |
| `random()`, `randomblob(n)` | The same numbers, drawn from the entry's place in the log |
| `'now'`, `CURRENT_TIMESTAMP`, `date()` with no time | The entry's time, as `clusterio.now()` gives it, to the millisecond |
| `'localtime'`, `'utc'` | Refused: each node has its own time zone |
| `last_insert_rowid()`, `total_changes()`, `sqlite_version()` | Refused: use `RETURNING`, or `cursor.lastrowid` |

This holds wherever SQLite calls them, in a column's default or a trigger
as in a statement. A read on this node's copy is not a write: there,
`datetime('now')` is this node's clock.

```python
from clusterio import sqlite3

db = sqlite3.connect()
db.execute("""CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY,
    token BLOB DEFAULT (randomblob(8)),
    at TEXT DEFAULT CURRENT_TIMESTAMP,
    what TEXT)""")
print(db.execute("INSERT INTO events (what) VALUES (?) RETURNING id, at", ("deploy",)).fetchone())
```

Random numbers from the log are the same on every node, and so anyone who
can read the log can know them: make secrets with `secrets` and pass them
in.

## What is not supported

Some statements are about one node's connection or file. They raise
`sqlite3.NotSupportedError`:

- `BEGIN`, `COMMIT`, `ROLLBACK` and `SAVEPOINT`: each call is a transaction
  already.
- `ATTACH`, `DETACH` and `VACUUM`.
- Temporary tables, views, indexes and triggers.
- Pragmas, but for those that read the schema (`table_info`,
  `table_xinfo`, `table_list`, `index_list`, `index_info`, `index_xinfo`,
  `foreign_key_list`, `foreign_key_check`) and `user_version`, which a
  migration may read and set.
- Virtual tables but FTS3, FTS4, FTS5 and R*Tree, and `dbstat`.
- A write that leaves a table at the largest rowid, 2⁶³ - 1, or
  AUTOINCREMENT at the largest number: SQLite would then pick the next
  rowid at random, each node its own, or fail as if the disk were full.
- clusterio's own tables, which share the file: `meta`, `log`,
  `writers`, `requests`, `dicts`, `lists` and `files`, and any name that
  starts with `clusterio`. `sqlite_master` lists them; name yours
  otherwise.

The connection takes `str`, `int`, `float`, `bytes` and `None`, as
`sqlite3` does without adapters, and a sequence for `?` parameters or a
dict for named ones. Each statement reads all its rows when it runs, so a
cursor holds them, and `row_factory`, `create_function` and the rest of a
connection's settings are not there.

## Rules

- **Every node runs the same SQLite.** Another version may compute a
  statement differently; `sqlite3.sqlite_version` says which a node runs.
  Upgrade every node to a version of clusterio with `clusterio.sqlite3`
  before using it.
- **A statement does not wait.** It runs while the log waits for it, as a
  transaction does: keep each short, and split a large migration into
  calls of a few thousand rows.
