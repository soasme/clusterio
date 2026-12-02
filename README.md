# clusterio

**Build distributed applications with the Python you know.**

clusterio gives a group of hosts one shared `dict`, `list` and file
system, and functions that run atomically on all of them. Underneath, the
nodes keep a log with Raft and apply it to SQLite. It is pure Python, with
no server to run and no dependency outside the standard library except
[Temporal Typing](https://github.com/soasme/temporal-typing).

```sh
pip install clusterio        # or: uv add clusterio
```

```python
import clusterio

users = clusterio.dict("users")          # a MutableMapping, the same on every host
users["ada"] = {"lang": "python"}

jobs = clusterio.list("jobs")            # a MutableSequence
jobs.append({"id": 1})

with clusterio.open("reports/today.txt", "w") as f:
    f.write("hello")
```

## Building with it

The containers share data. Transactions and locks coordinate the nodes,
which is what an etcd, a job queue or a cron scheduler needs.

A **transaction** runs on every node, in log order, as one step:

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
    ...  # exactly one node gets here
```

A **lock** has one holder in the cluster at a time, and lapses if its
holder dies:

```python
import clusterio

with clusterio.lock("scheduler", ttl=10):
    print("one scheduler, wherever it runs")
```

See [examples/](examples/): a key-value server, a work queue and a cron
scheduler.

## The API

| | |
| --- | --- |
| `clusterio.dict(name)` | A shared `dict`: `str` keys, JSON values |
| `clusterio.list(name)` | A shared `list` of JSON values |
| `clusterio.open(path, mode="r", encoding=None)` | A shared file; modes `r`, `w`, `a`, each with or without `b` |
| `clusterio.listdir(path="")`, `clusterio.remove(path)` | As `os.listdir` and `os.remove` |
| `@clusterio.transaction` | Run a function atomically on every node |
| `clusterio.lock(name, ttl=10)` | A lock with a lease, used as `threading.Lock` |
| `clusterio.now()` | The time; in a transaction, the same on every node |
| `clusterio.Cluster(node, peers, data)` | The node behind all of these, for use as a library |

A value read out is a copy: `users["ada"]["lang"] = "go"` changes the copy.
Write the value back, or use a transaction.

## Configuration

User code does not say where the cluster is. Three variables do:

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | Every node, this one included: `a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000` | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's SQLite database | `.clusterio/<node>` |

With none set, clusterio is a one-node cluster on disk, so the same script
runs on a laptop and, with three variables set, across three hosts.

## The command line

```sh
clusterio run app:main              # start a node, then call main() from app.py
clusterio run app.py:main --node a --peers a=10.0.0.1:7000,b=10.0.0.2:7000,c=10.0.0.3:7000
clusterio run                       # a node that only stores and votes
```

The options override the variables. `run` stops the node when the function
returns, or on Ctrl-C when there is none.

## As a library

```python
from clusterio import Cluster


def claim(job_id, worker):
    ...


with Cluster(node="a", peers={"a": "127.0.0.1:7001"}, data=".clusterio/a") as cluster:
    cluster.dict("users")["ada"] = 1
    claim = cluster.transaction(claim)
```

`peers` lists every node, as `CLUSTERIO_PEERS` does.

## Guarantees

- **Writes are linearizable**, and a write returns once the node that made
  it has applied it, so a node always reads its own writes.
- **Reads are local**: a SQLite query, with no network round trip. A node may
  lag writes from other nodes by the time it takes to replicate them.
- **Each operation is atomic**, and so is each transaction. `d[k] += 1` is a
  read and then a write: use a transaction.
- **A write needs a majority.** Without one it raises
  `clusterio.Unavailable` after 5 seconds; the write may still be applied
  later.
- Locks assume the nodes' clocks differ by much less than `ttl`.

Writes take about 0.5 ms on one node, and 1.4 ms from the leader or 2.4 ms
from a follower of three nodes on one host.

Membership is fixed, the log is not compacted, and the network is neither
authenticated nor encrypted: run it on a network you trust.

## How it is verified

Raft is easy to get almost right, so clusterio checks itself in layers:

1. **The spec is model-checked.** `clusterio/spec.py` holds Raft's decisions
   (who gets a vote, when a log matches, how far the commit index moves) as
   pure functions, and `RaftSpec`, the
   [canonical raft.tla](https://github.com/canonical/raft-tla) written with
   Temporal Typing on top of them. [Tanny](https://github.com/soasme/tanny)
   checks its invariants: election safety, log matching, leader
   completeness, and agreement on committed entries.
2. **The node runs the spec's functions.** `clusterio/raft.py` makes the
   same decisions by calling the same functions, so the code that runs is
   the code that was checked.
3. **The node is tested against the spec's invariants.** Seeded simulations
   run real nodes on a network that loses, repeats and reorders messages,
   with crashes, and check every invariant after every step, then check that
   the healed cluster commits again.
4. **The tests are tested.** `make mutants` plants known Raft bugs,
   Figure 8 among them; each must be caught.
5. **The API is tested against Python.** `Dict` and `List` run random
   operations next to a `dict` and a `list` and must agree; real clusters
   over TCP are tested for failover, restarts, locks and `clusterio run`.
6. **Types and lint**: `ty` and `ruff`.

```sh
make check      # lint, types, the model check, the tests
make mutants    # each planted bug must be caught
make spec-deep  # a larger model, before a release
```

## Status

Alpha. The API may change before 1.0. The design is in
[docs/design.md](docs/design.md).

## License

MIT, except `src/clusterio/spec.py`, which follows canonical/raft-tla and
carries its license, CC BY-NC-SA 4.0 ([LICENSES/](LICENSES/)).
