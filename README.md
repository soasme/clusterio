<p align="center">
  <img src="docs/assets/logo.svg" width="72" height="72" alt="clusterio">
</p>

<h1 align="center">ClusterIO</h1>

<p align="center">
  <strong>Build distributed applications with the Python you know.</strong><br>
  A shared <code>dict</code>, <code>list</code>, <code>set</code> and file system across hosts, transactions,
  and <code>threading</code>'s locks, queues and barriers,
  on a model-checked Raft core. Pure Python.
</p>

<p align="center">
  <a href="https://pypi.org/project/clusterio/"><img src="https://img.shields.io/pypi/v/clusterio" alt="PyPI"></a>
  <a href="https://pypi.org/project/clusterio/"><img src="https://img.shields.io/pypi/pyversions/clusterio" alt="Python"></a>
  <a href="https://github.com/soasme/clusterio/actions/workflows/test.yml"><img src="https://github.com/soasme/clusterio/actions/workflows/test.yml/badge.svg" alt="Tests"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="License: MIT"></a>
</p>

<p align="center">
  <a href="https://clusterio.julin.ai/">Documentation</a> ·
  <a href="https://clusterio.julin.ai/quickstart/">Quick start</a> ·
  <a href="https://clusterio.julin.ai/examples/">Examples</a> ·
  <a href="https://clusterio.julin.ai/correctness/">How it is verified</a>
</p>

---

```python
import clusterio

users = clusterio.dict("users")          # a MutableMapping, the same on every host
users["ada"] = {"lang": "python"}

jobs = clusterio.list("jobs")            # a MutableSequence
jobs.append({"id": 1})

with clusterio.open("reports/today.txt", "w") as f:
    f.write("hello")
```

Run that file on one laptop and it is a program with persistent state. Run
it on three hosts with three environment variables set and it is a
distributed application: every host sees the same `users`, `jobs` and
files, and keeps working when one host dies.

## Why ClusterIO

- **Familiar.** `dict`, `list`, `set`, `open`, `sqlite3`,
  `threading.Lock`, `queue.Queue`. No client library or new query
  language to learn.
- **Nothing to operate.** No ZooKeeper, etcd or Redis. Each process that
  imports `clusterio` is a node; `pip install clusterio` is the whole setup.
- **Peer-to-peer and fast.** Every node holds the whole state, so reads are
  local SQLite queries. Writes take about a millisecond.
- **Coordination built in.** Transactions, and the lock, semaphore, event,
  barrier and queue of `threading` and `queue`, across hosts: enough to
  build an etcd, a job queue or a cron scheduler in an afternoon.
- **Verified, not just tested.** The Raft node that runs carries its own
  [Temporal Typing](https://temporal-typing.julin.ai/) specification, and
  [Tanny](https://tanny.julin.ai/) model-checks its method bodies against
  it; a model of a whole cluster is checked against the five safety
  properties of the Raft paper.
- **Config is not code.** Where the cluster is lives in the environment, so
  the same script runs on a laptop and in production.

## Install

```sh
pip install clusterio        # or: uv add clusterio
```

Python 3.10 or later, on Linux and macOS, with no dependencies.
`pip install clusterio[spec]` adds `temporal-typing`, to check the clauses on
its Raft node yourself.

## Coordinate with transactions

Two hosts that read, decide and write can both decide. A transaction runs
on every node, in log order, as one step, so exactly one wins:

```python
import clusterio

@clusterio.transaction
def claim(job_id, worker):
    owners = clusterio.dict("owners")
    if job_id in owners:
        return False
    owners[job_id] = {"worker": worker, "at": clusterio.now()}
    return True

if claim("nightly-report", "host-a"):
    print("exactly one host gets here")
```

Threads anywhere in the cluster coordinate as threads in one process do.
A lock has one holder at a time, and lapses if its holder dies; a queue
gives each item to one `get`, on whichever host:

```python
import clusterio

with clusterio.lock("scheduler", ttl=10):
    print("one scheduler, wherever it runs")

jobs = clusterio.queue("jobs")
jobs.put({"url": "https://example.com"})
print(jobs.get(timeout=5))
```

## Query with SQL

`clusterio.sqlite3` is the `sqlite3` module with a database every host
shares. A write runs on every host in log order; a read is a local query:

```python
from clusterio import sqlite3

db = sqlite3.connect()
db.execute("CREATE TABLE IF NOT EXISTS users (name TEXT PRIMARY KEY, lang TEXT)")
db.execute("INSERT OR REPLACE INTO users VALUES (?, ?)", ("ada", "python"))
print(db.execute("SELECT * FROM users").fetchall())
```

`random()`, `CURRENT_TIMESTAMP` and the rest give every host the same
values; see [SQL](https://clusterio.julin.ai/sql/).

## From one host to three

```sh
export CLUSTERIO_PEERS=a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000
CLUSTERIO_NODE=a clusterio run app.py:main      # on host a
CLUSTERIO_NODE=b clusterio run app.py:main      # on host b
CLUSTERIO_NODE=c clusterio run app.py:main      # on host c
```

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | Every node, this one included | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's SQLite database | `.clusterio/<node>` |

A running cluster can grow: start a fourth node with `CLUSTERIO_JOIN=1`, then call
`clusterio.add_member("d", "10.0.0.4:7000")` on any member, and shrink with
`clusterio.remove_member("d")`. Followers get the log without counting in a
majority: `clusterio.add_follower("r", "10.0.0.9:7000")`. See
[Adding members](https://clusterio.julin.ai/configuration/#adding-members).

Or embed a node and choose its configuration in code:

```python
from clusterio import Cluster

with Cluster(node="a", peers={"a": "127.0.0.1:7001"}, data=".clusterio/a") as cluster:
    cluster.dict("users")["ada"] = 1
```

## The whole API

| | |
| --- | --- |
| `clusterio.dict(name)` | A shared `dict`: `str` keys, JSON values |
| `clusterio.list(name)` | A shared `list` of JSON values |
| `clusterio.open(path, mode="r", encoding=None)` | A shared file; modes `r`, `w`, `a`, each with or without `b` |
| `clusterio.listdir(path="")`, `clusterio.remove(path)` | As `os.listdir` and `os.remove` |
| `@clusterio.transaction` | Run a function atomically on every node |
| `clusterio.sqlite3.connect()` | As `sqlite3.connect`: a SQL database every host shares, each write run on every host |
| `clusterio.set(name)` | A shared `set` of JSON values |
| `clusterio.lock(name, ttl=10)` | A lock with a lease, used as `threading.Lock` |
| `clusterio.semaphore(name, value, ttl=10)` | As `threading.BoundedSemaphore`, each permit a lease |
| `clusterio.event(name)`, `clusterio.barrier(name, parties)` | As `threading.Event` and `threading.Barrier` |
| `clusterio.rlock(name)`, `clusterio.condition(name)` | As `threading.RLock` and `threading.Condition`: wait on one host, notify from another |
| `clusterio.queue(name, maxsize=0)` | As `queue.Queue`: each item to one `get`, on any host |
| `clusterio.counter(name)`, `clusterio.count(name)` | As `collections.Counter` and `itertools.count`: no count lost, no number twice |
| `clusterio.lifo_queue`, `clusterio.priority_queue`, `clusterio.deque` | As `queue.LifoQueue`, `queue.PriorityQueue` and `collections.deque` |
| `clusterio.executor(name)` | As `concurrent.futures.ThreadPoolExecutor`, the nodes its workers: `submit` on one host, run on another |
| `@clusterio.cache`, `@clusterio.lru_cache`, `clusterio.shelve` | As `functools.cache`, `functools.lru_cache` and `shelve`: one node computes, every node reads |
| `clusterio.aio` | The same coordination types for `asyncio`: `await aio.queue("jobs").get()` |
| `clusterio.sync()` | Make the reads that follow see every write completed before |
| `clusterio.wait_for(predicate, timeout=None)` | Block until `predicate()` holds of this node's data |
| `clusterio.now()` | The time; in a transaction, the same on every node |
| `clusterio.status()` | This node's role, term, leader and progress, for health checks |
| `clusterio.Cluster(node, peers, data)` | The node behind all of these, for use as a library |
| `clusterio.testing.TestCluster`, `clusterio_node` | A cluster in your tests, its nodes crashed and cut off at will; pytest fixtures included |
| `clusterio run [APP]` | Start a node, then call `APP`'s function on it |

## Examples

- [An etcd-like key-value server](examples/kv.py) over HTTP, with
  compare-and-set.
- [A work queue](examples/work_queue.py): each job got by one worker, on any
  host.
- [A cron scheduler](examples/cron.py): every host runs it, each job runs
  once per period.

## Guarantees

- **Writes are linearizable**, and a node always reads its own writes.
- **Reads are local**, and may lag other nodes' writes by the replication
  delay; after `clusterio.sync()` they are linearizable too.
- **Each operation and each transaction is atomic.**
- **A write needs a majority**; without one it raises
  `clusterio.Unavailable`.

Details, and what ClusterIO does not do yet, are in
[Consistency](https://clusterio.julin.ai/consistency/).

## How it is verified

Raft is easy to get almost right, so ClusterIO checks itself in layers:

| Layer | What it checks |
| --- | --- |
| The node is its specification | `raft.Node`, the code that runs, carries Temporal Typing clauses; Tanny checks its method bodies against them for every message a model gives |
| Model checking a cluster | Tanny explores every state of bounded models of a cluster and checks Election Safety, Leader Append-Only, Log Matching, Leader Completeness and State Machine Safety, with the node's decision functions |
| Simulation | Real nodes on a network that loses, repeats and reorders messages, with crashes: the node's own clauses and the five properties after every step |
| Faults, checked as Jepsen does | Real three-node clusters over TCP under partitions, crashes, loss, delay and repetition: histories of reads, writes and compare-and-sets checked linearizable; no acknowledged write lost or applied twice; SQL transfers keep their total; every node converges after healing, to the same SQL database byte for byte |
| Hostile input | Random and malformed messages leave a node unchanged or keep every clause of its specification; garbage on its port, and nodes configured with other peers, are refused |
| Mutants | Twelve planted Raft bugs, Figure 8 among them: the tests or the model checker must catch each |
| Differential | `Dict`, `List`, `Set`, `Queue`, `Lock`, `Semaphore`, `Event` and `Barrier` against their builtin and `threading` namesakes on random operations |
| Integration | Real clusters over TCP and real processes: failover, restarts, coordination across nodes, `clusterio run` |
| Docs | Every Python example in this README and the docs runs |

Read more in [Correctness](https://clusterio.julin.ai/correctness/).

## Status

Alpha: the API may change before 1.0. Membership is fixed, the log is not
compacted, and traffic between nodes is neither authenticated nor
encrypted, so run it on a network you trust.

## Contributing

```sh
git clone https://github.com/soasme/clusterio && cd clusterio
uv sync
make check      # ruff, ty, the model check, the tests
make mutants    # each planted bug must be caught
make docs       # build the site into build/site
```

A change to Raft starts in the specification: see [AGENTS.md](AGENTS.md).
Bugs and ideas are welcome as
[issues](https://github.com/soasme/clusterio/issues).

## License

[MIT](LICENSE)
