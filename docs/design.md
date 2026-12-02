# Design

clusterio shares Python data between hosts. Each host runs a node; the
nodes keep one replicated log with Raft and apply it to a local SQLite
database. Code reads and writes the data through the types it already
knows: `dict`, `list` and `open`.

## 1. The API

```python
import clusterio

users = clusterio.dict("users")          # a MutableMapping
users["ada"] = {"lang": "python"}
users.get("ada")                         # {'lang': 'python'}

jobs = clusterio.list("jobs")            # a MutableSequence
jobs.append({"id": 1})
job = jobs.pop(0)

with clusterio.open("reports/today.txt", "w") as f:
    f.write("hello")
with clusterio.open("reports/today.txt") as f:
    f.read()                             # 'hello'

clusterio.listdir("reports")             # ['today.txt']
clusterio.remove("reports/today.txt")
```

That is the whole surface: three constructors named after the builtins they
mirror, and the two `os` functions a file store needs. Each name refers to
the same data on every node: `clusterio.dict("users")` on host A and on
host B is one dict.

| Name | Behaves like | Holds |
| --- | --- | --- |
| `clusterio.dict(name)` | `dict` (`collections.abc.MutableMapping`) | `str` keys, JSON values |
| `clusterio.list(name)` | `list` (`collections.abc.MutableSequence`) | JSON values |
| `clusterio.open(path, mode="r", encoding=None)` | `open` | bytes; modes `r`, `w`, `a`, each with or without `b` |
| `clusterio.listdir(path="")` | `os.listdir` | names under `path` |
| `clusterio.remove(path)` | `os.remove` | |

A JSON value is `None`, `bool`, `int`, `float`, `str`, or a `list` or
`dict` (with `str` keys) of JSON values. A tuple comes back as a list.

A value read out is a copy: `users["ada"]["lang"] = "go"` changes the copy,
not the shared dict. Write the whole value back, as with `shelve`.

A list index or a file write that fails raises what Python raises:
`KeyError`, `IndexError`, `FileNotFoundError`.

## 2. Configuration is not code

User code never says where the cluster is. The module functions use a
default `Cluster` that reads three environment variables on first use:

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | Every node, this one included: `a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000` | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's SQLite database | `.clusterio/<node>` |

With nothing set, clusterio is a one-node cluster on disk: a script runs
the same way on a laptop and, with three variables set, across three hosts.

## 3. Embedding

`Cluster` is the object behind the module functions. Make one to choose
the configuration in code, or to run more than one node in a process:

```python
from clusterio import Cluster

with Cluster(node="a", peers={"a": "127.0.0.1:7001", "b": "127.0.0.1:7002"}, data="/tmp/a") as cluster:
    cluster.dict("users")["ada"] = 1
```

A `Cluster` has the same five methods as the module, and `close()`.
An argument left out falls back to its environment variable.

## 4. The command line

```sh
clusterio run app:main              # start a node, then call main() from app.py
clusterio run                       # start a node that only stores and votes
clusterio run app:main --node a --peers a=10.0.0.1:7000,b=10.0.0.2:7000
```

`APP` is `module:function` or `path/to/file.py:function`; the function
defaults to `main`. Options override the environment variables. `run`
stops the node when the function returns, or on Ctrl-C when there is none.

## 5. Consistency

- **Writes are linearizable.** Every write is a Raft log entry. A write
  returns when the entry is committed and applied on the node that made it.
- **Each operation is atomic.** `list.pop`, `dict.pop`, `dict.setdefault`
  and `dict.update` run as one step on every node. A read followed by a
  write (`d[k] = d[k] + 1`) is two steps.
- **Reads are local.** A read is a SQLite query on the node's own copy, with
  no network round trip. It sees every write its node made, and may lag
  writes from other nodes by the replication delay.
- **A write needs a majority.** Without one it raises `clusterio.Unavailable`
  after `timeout` seconds (default 5). The write may still be applied later.

## 6. Inside

```
user code ── Dict / List / File ── Cluster ──┬── reads ──► SQLite (WAL)
                                             └── writes ─► Raft node ── TCP ── peers
                                                              │
                                              apply committed entries
                                                              ▼
                                                        SQLite (WAL)
```

- `clusterio.spec` holds the Raft decisions as pure functions over
  integers (who gets a vote, which log is up to date, how far the commit
  index moves) and `RaftSpec`, the
  [canonical raft.tla](https://github.com/canonical/raft-tla) written with
  [Temporal Typing](https://github.com/soasme/temporal-typing). `RaftSpec`
  calls the same functions as the running node, and
  [Tanny](https://github.com/soasme/tanny) checks its invariants: election
  safety, log matching, leader completeness and committed-log agreement.
- `clusterio.raft` is the node: the spec's actions as methods that take a
  message and return the messages to send. It does no I/O.
- `clusterio.store` is SQLite: the Raft term, vote and log, and the tables
  the log is applied to. An entry and the index it was applied at commit in
  one transaction, so a restart never applies an entry twice.
- `clusterio.net` moves length-prefixed JSON frames over TCP.
- A background thread runs the node and the network with `asyncio`. A write
  waits on a future; a read opens the database from the caller's thread.

Membership is fixed by `CLUSTERIO_PEERS`. The log is not compacted. Both
can come later without changing the API.
