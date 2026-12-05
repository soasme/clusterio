# API reference

Everything here is importable from `clusterio`. The module functions use the
default node, configured by the [environment](configuration.md); a
[`Cluster`](embedding.md) has the same functions as methods.

Every name is a `str` (`TypeError` otherwise), and every value a JSON
value of at most 100 nested lists and dicts, with no lone surrogate
([Values](data.md#values)). Timeouts are taken as `threading` and `queue`
take them: `None` waits for ever, and NaN raises `ValueError`.

## Data

### clusterio.dict(name)

The dict called `name`, shared by the cluster: a `Dict`, which is a
`collections.abc.MutableMapping` with `str` keys and JSON values. Each
write method is atomic; `items()`, `keys()`, `values()` and `copy()` are
snapshots. See [Shared data](data.md#dict).

### clusterio.list(name)

The list called `name`: a `List`, which is a
`collections.abc.MutableSequence` of JSON values. Slices can be read, not
assigned. Each write method is atomic; `sort` takes no `key`. See [Shared data](data.md#list).

### clusterio.open(path, mode="r", encoding=None)

Open the shared file at `path`. Modes are `r`, `w` and `a`, each with or
without `b`; text modes use `encoding`, UTF-8 by default. A file opened for
writing is written to the cluster as one write when it is closed, and is
closed even if that write raises. A path is names joined by `/`, relative,
none empty, `.` or `..` (`ValueError`). Raises `FileNotFoundError` for a
missing file in mode `r`, `IsADirectoryError` for a directory, and
`NotADirectoryError` for a path under a file.

### clusterio.listdir(path="")

The names directly under the directory `path`, sorted, as `os.listdir`.
`""` or `"/"` is the top; a trailing `/` is allowed. Raises
`FileNotFoundError` for a missing directory and `NotADirectoryError` for a
file.

### clusterio.remove(path)

Remove the file at `path`, as `os.remove`. Raises `FileNotFoundError` if
there is none, and `IsADirectoryError` for a directory.

### clusterio.shelve.open(filename, flag="c", protocol=None, writeback=False)

A `Shelf`, as `shelve.open` gives: a mapping of JSON values every node
sees, with `sync` and `close`.

### @clusterio.cache, @clusterio.lru_cache(maxsize=128, typed=False)

Keep a function's results for the cluster, as `functools.cache` and
`functools.lru_cache`, with `cache_info` and `cache_clear`. Both take a
`cluster=` keyword for a `Cluster` other than the default.

## Coordination

### @clusterio.transaction

Make a module-level function run as one entry of the log, atomically, on
every node, in log order. Returns a `Transaction`, called as the function
is. Its arguments and result are JSON values: a result that is not raises,
and undoes its writes. Raises `TypeError` for a function that is not a
plain function at a module's top level (a generator, coroutine, method,
lambda or `functools.partial`). Whatever it raises is raised to the
caller, or a `RuntimeError` naming it if the caller cannot make it again. See
[Transactions](transactions.md).

### clusterio.lock(name, ttl=10.0)

The lock called `name`: a `Lock`, as `threading.Lock`, held by one holder
in the cluster at a time. A lease of `ttl` seconds, renewed every `ttl / 3`
while held; `ttl` is a positive, finite number. See [Coordination](coordination.md#locks-and-semaphores).

### clusterio.semaphore(name, value=1, ttl=10.0)

The semaphore called `name`: a `Semaphore` of `value` permits, as
`threading.BoundedSemaphore`, each a lease as a lock is.

### clusterio.rlock(name, ttl=10.0)

The lock called `name` as an `RLock`, `threading.RLock`: the thread that
holds it takes it again at once, and must release it as many times.

### clusterio.condition(name, lock=None, ttl=10.0)

The condition called `name`: a `Condition`, as `threading.Condition`,
whose `wait` and `notify` reach every node. `lock` defaults to an `RLock`
of its own.

### clusterio.bounded_semaphore(name, value=1, ttl=10.0)

`clusterio.semaphore`, which is `threading.BoundedSemaphore` already;
`BoundedSemaphore` is `Semaphore`.

### clusterio.event(name)

The event called `name`: an `Event`, as `threading.Event`.

### clusterio.barrier(name, parties, timeout=None)

The barrier called `name`: a `Barrier` for `parties` parties, as
`threading.Barrier`. Raises `clusterio.BrokenBarrierError`. Unlike
`threading.Barrier`, which takes `0` parties and then never releases its
waiters, `parties` below 1 raises `ValueError`.

### clusterio.queue(name, maxsize=0)

The queue called `name`: a `Queue` of JSON values, as `queue.Queue`,
without `task_done` and `join`. Raises `queue.Empty` and `queue.Full`.

### clusterio.lifo_queue(name, maxsize=0), clusterio.priority_queue(name, maxsize=0)

A `LifoQueue` and a `PriorityQueue`, as `queue.LifoQueue` and
`queue.PriorityQueue`; `clusterio.aio` has both too.

### clusterio.deque(name, maxlen=None)

The deque called `name`: a `Deque`, as `collections.deque`, each end's
methods one step; with `maxlen`, the last `maxlen` items.

### clusterio.set(name)

The set called `name`: a `Set`, a `collections.abc.MutableSet` of JSON
values.

### clusterio.counter(name)

The counter called `name`: a `Counter` of `str` keys, as
`collections.Counter`. `c[k] += n`, `update`, `subtract` and `add(k, n)`
add in one step; operators and `most_common` read a snapshot.

### clusterio.count(name, start=0, step=1)

The sequence called `name`: a `Count`, an iterator as `itertools.count`
whose `next` gives each number to one caller, on any node.

### clusterio.executor(name="default", max_workers=None, *, retries=0)

An `Executor`, a `concurrent.futures.Executor` whose workers are the
`max_workers` threads of each node that made one of the name; `submit`
returns a `concurrent.futures.Future`. A task runs at most once; one whose
node dies fails with `BrokenExecutor`, or runs again while it has `retries`. See [Running tasks](futures.md).

### clusterio.aio

The coordination types with the interfaces of `asyncio`, and `transaction`,
`wait_for` and `sync` as coroutines. `Cluster.aio` has the same functions
for a given node. See [Coordination](coordination.md#with-asyncio).

### clusterio.sync()

Wait until this node has applied every write that completed before the
call, anywhere in the cluster, so the reads that follow are linearizable.
One write's round trip; raises `Unavailable` without a majority. See
[Consistency](consistency.md#reads-are-local).

### clusterio.wait_for(predicate, timeout=None)

Block until `predicate()` is true of this node's copy of the data, calling
it again each time this node applies entries; `False` if `timeout` passes
first. Not in a transaction.

### clusterio.now()

The time in seconds since the epoch. Inside a transaction, the time its
entry was made, the same on every node; outside, `time.time()`.

## Testing

### clusterio.testing.TestCluster(size=3, data=None, timeout=5.0)

Nodes on localhost for a test, with `leader`, `stop`, `crash`, `start`,
`isolate`, `partition`, `heal` and `sync`. `use(node)` points the module
functions at a node for a `with` block; `eventually(check)` waits for a
condition. The pytest fixtures `clusterio_node` and `clusterio_cluster`
come with clusterio. See [Testing your app](testing.md).

## Nodes

### clusterio.Cluster(node=None, peers=None, data=None, timeout=5.0, join=None)

This process's node of a cluster. It has the functions above as methods,
and `leader`, `close()` and the context-manager protocol. After `close()`,
as after a file's, every call raises `RuntimeError`; so do calls waiting on
the node when it closes, a write waiting for a majority among them. See
[Embedding](embedding.md). With `join=True`, the node joins a running
cluster once a member adds it.

### clusterio.add_member(name, address)

Add the node `name`, listening at `address` (`host:port`), to the cluster,
and wait until this node applies the change. Start the new node first, with
`CLUSTERIO_JOIN=1`; the leader sends it the data. Members are added one at a
time. Adding a member already added, at the same address, does nothing; at
another, raises `ValueError`. Raises `Unavailable` as a write does. See
[Adding members](configuration.md#adding-members).

### clusterio.remove_member(name)

Remove the member `name` from the cluster, and wait until this node applies
the change. Members are removed one at a time; a leader that removes itself
steps down once the change commits. Removing a node that is not a member
does nothing; removing the last raises `ValueError`. See
[Removing members](configuration.md#removing-members).

### clusterio.add_follower(name, address), clusterio.remove_follower(name)

Send the log to the node `name`, at `address`, which serves reads and
forwards writes but neither votes nor counts in a majority; or stop sending
it. Start the follower first, with `CLUSTERIO_JOIN=1`. Adding a member as a
follower raises `ValueError`; removing a node that is not a follower does
nothing. See [Followers](configuration.md#followers).

### clusterio.status()

What this node knows of itself and the cluster, as a dict: `node`, `peers`
(as configured), `members` (the cluster's members as of this node's log;
empty on a node yet to join), `followers` (the nodes that get the log and do
not count),
`role` (`leader`, `candidate` or `follower`), `term`, `leader`,
`commit_index`, `applied`, `log_length` (the index of the last entry),
`snapshot_index` (the last entry compacted away), `heard` (on a leader, the seconds
since each peer last answered), `halted` (True once the node has stopped
applying the log, as when it lacks a transaction's code; it still stores
and votes), `failed` (True once it has stopped altogether), `removed` (True
once a member told it that it was removed from the members) and `closed`. For health checks:

```python
import clusterio

status = clusterio.status()
print(status["role"], status["leader"], status["applied"])
```

### clusterio.Unavailable

Raised by a write that cannot reach a majority within the cluster's
`timeout`. A subclass of `TimeoutError`. The write may still be applied.

## Environment

| Variable | Meaning | Default |
| --- | --- | --- |
| `CLUSTERIO_NODE` | This node's name | `local` |
| `CLUSTERIO_PEERS` | `name=host:port` for every node, comma-separated | this node alone |
| `CLUSTERIO_DATA` | Directory for the node's database | `.clusterio/<node>` |
| `CLUSTERIO_JOIN` | `1` to join a running cluster, once a member adds this node | unset |

## Command line

```text
clusterio run [APP] [--node NAME] [--peers PEERS] [--data DIR] [--join] [-- ARGS...]
```

Start a node, call `APP` (`module:function` or `file.py:function`; the
function defaults to `main`), and stop the node when it returns. See
[Configuration and CLI](configuration.md#clusterio-run).
