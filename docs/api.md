# API reference

Everything here is importable from `clusterio`. The module functions use the
default node, configured by the [environment](configuration.md); a
[`Cluster`](embedding.md) has the same functions as methods.

## Data

### clusterio.dict(name)

The dict called `name`, shared by the cluster: a `Dict`, which is a
`collections.abc.MutableMapping` with `str` keys and JSON values. `pop`,
`setdefault`, `update` and `clear` are atomic. See [Shared data](data.md#dict).

### clusterio.list(name)

The list called `name`: a `List`, which is a
`collections.abc.MutableSequence` of JSON values. Slices can be read, not
assigned. `pop` is atomic. See [Shared data](data.md#list).

### clusterio.open(path, mode="r", encoding=None)

Open the shared file at `path`. Modes are `r`, `w` and `a`, each with or
without `b`; text modes use `encoding`, UTF-8 by default. A file opened for
writing is written to the cluster as one write when it is closed. Raises
`FileNotFoundError` for a missing file in mode `r`.

### clusterio.listdir(path="")

The names directly under the directory `path`, sorted, as `os.listdir`.

### clusterio.remove(path)

Remove the file at `path`, as `os.remove`. Raises `FileNotFoundError` if
there is none.

## Coordination

### @clusterio.transaction

Make a module-level function run as one entry of the log, atomically, on
every node, in log order. Returns a `Transaction`, called as the function
is. Its arguments and result are JSON values. Raises `TypeError` for a
function that is not defined at a module's top level. See
[Transactions](transactions.md).

### clusterio.lock(name, ttl=10.0)

The lock called `name`: a `Lock` with `acquire(blocking=True, timeout=-1)`,
`release()`, `locked()` and the context-manager protocol, as
`threading.Lock`. It is held for `ttl` seconds and renewed every `ttl / 3`
while held. See [Locks](locks.md).

### clusterio.now()

The time in seconds since the epoch. Inside a transaction, the time its
entry was made, the same on every node; outside, `time.time()`.

## Nodes

### clusterio.Cluster(node=None, peers=None, data=None, timeout=5.0)

This process's node of a cluster. It has the functions above as methods,
and `leader`, `close()` and the context-manager protocol. See
[Embedding](embedding.md).

### clusterio.Unavailable

Raised by a write that cannot reach a majority within the cluster's
`timeout`. A subclass of `TimeoutError`. The write may still be applied.

## Environment

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | `name=host:port` for every node, comma-separated | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's database | `.clusterio/<node>` |

## Command line

```text
clusterio run [APP] [--node NAME] [--peers PEERS] [--data DIR]
```

Start a node, call `APP` (`module:function` or `file.py:function`; the
function defaults to `main`), and stop the node when it returns. See
[Configuration and CLI](configuration.md#clusterio-run).
