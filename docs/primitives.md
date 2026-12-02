# Proposal: coordination primitives

Status: proposal, not built. The API may change.

Python already has a vocabulary for coordination. clusterio should speak it
across hosts, name for name:

| One process | A cluster | Built from |
| --- | --- | --- |
| `dict()` | `clusterio.dict("state")` | exists |
| `list()` | `clusterio.list("log")` | exists |
| `set()` | `clusterio.set("members")` | a new table |
| `queue.Queue()` | `clusterio.queue("jobs")` | `list` + transaction + wait |
| `threading.Lock()` | `clusterio.lock("resource")` | exists; becomes `semaphore(name, 1)` |
| `threading.Semaphore(10)` | `clusterio.semaphore("api", 10)` | leases + transaction + wait |
| `threading.Event()` | `clusterio.event("ready")` | a flag + wait |
| `threading.Barrier(10)` | `clusterio.barrier("workers", 10)` | a counter + transaction + wait |

Each mirrors the `threading` / `queue` class of the same name, method for
method, so code moves from threads to hosts by changing one constructor.
The `asyncio` forms (`await queue.get()`) are the same objects' async
methods, in a later step (§6).

## 1. One new mechanism: waiting on the log

Every blocking call (`queue.get`, `semaphore.acquire`, `event.wait`,
`barrier.wait`) is "try a transaction; if it could not proceed, wait until
the state changes, then try again". Today `Lock.acquire` polls with
backoff, which is slow to notice and busy when idle.

Instead, each node keeps one `threading.Condition` and notifies it after
it applies a batch of entries. A waiter re-checks after each notification:

```python
def wait_for(self, predicate, timeout=None):
    """Block until predicate() is true of this node's copy, or timeout."""
```

A waiter wakes as soon as the change reaches its node: one replication
delay after the write, with no polling. This is also the "watches" item of
the roadmap, and it is public:

```python
clusterio.wait_for(lambda: "ready" in clusterio.dict("state"), timeout=30)
```

## 2. The primitives

### set

```python
members = clusterio.set("members")      # a MutableSet of JSON values
members.add("host-a"); "host-a" in members; members.discard("host-a")
```

Elements are JSON values, compared by their canonical JSON form, so `1`
and `1.0` are distinct and `[1, 2]` can be an element (as a frozen copy).

### queue

```python
jobs = clusterio.queue("jobs", maxsize=0)   # as queue.Queue
jobs.put({"id": 1})                         # blocks while full, if maxsize > 0
job = jobs.get(timeout=5)                   # blocks while empty; raises queue.Empty
jobs.get_nowait(); jobs.put_nowait(x); jobs.qsize(); jobs.empty(); jobs.full()
```

`get` is a transaction that pops the head, so each item goes to exactly
one getter in the cluster. `task_done` / `join` are left out: across hosts
"done" needs an owner that can die, which is what leases (below) are for.

### semaphore and lock

```python
api = clusterio.semaphore("api", 10, ttl=10)   # as threading.BoundedSemaphore
with api:
    call_rate_limited_api()
api.acquire(blocking=True, timeout=None); api.release()
```

A permit is a lease: `{holder: expires}` in one record. `acquire` is a
transaction that takes a permit if fewer than `value` unexpired leases
exist. A holder renews its leases every `ttl / 3`; a dead holder's permit
returns after `ttl`. `lock(name, ttl)` becomes `semaphore(name, 1, ttl)`,
with the same API it has today.

### event

```python
ready = clusterio.event("ready")        # as threading.Event
ready.set(); ready.clear(); ready.is_set()
ready.wait(timeout=30)                  # True once set, False on timeout
```

### barrier

```python
gate = clusterio.barrier("workers", 10)     # as threading.Barrier
index = gate.wait(timeout=60)               # 0..parties-1; raises BrokenBarrierError on timeout
gate.parties; gate.n_waiting; gate.abort(); gate.reset()
```

State is `{generation, arrived}`. `wait` is a transaction that joins the
current generation and returns its arrival index; the arrival that makes
`parties` starts the next generation. Waiters wait for the generation to
move on. A party that dies leaves the others waiting until their timeout,
as with threads; `abort` breaks the barrier for all.

## 3. Names and types

Each primitive has its own namespace: `clusterio.dict("x")` and
`clusterio.queue("x")` are different objects. Creating a primitive writes
nothing; its state appears on first write. Parameters given at creation
(`semaphore`'s value, `barrier`'s parties, `queue`'s maxsize) are stored
on first use, and a later call with a different value raises `ValueError`,
so two hosts cannot disagree about a semaphore's size.

## 4. Failure

- A node that loses the majority cannot take a permit, item or arrival: its
  blocking calls wait, then raise on timeout, as `Unavailable` for writes.
- Leases are the only state that expires. Their clock is the entry's time
  (`clusterio.now()`), so every node agrees when a lease has lapsed; the
  holders' clocks must agree to well within `ttl`.
- Nothing here is checked by the model checker yet: the next spec models
  the state machine of a semaphore and a queue on top of the log (at most
  `value` holders; each item taken once).

## 5. Implementation

1. `Cluster.wait_for` and the apply condition. Port `Lock` to it.
2. `set`: a table `sets(name, key, value)`, keyed by canonical JSON.
3. `queue`, `event`, `barrier`, `semaphore` as transactions in
   `clusterio.primitives`, over `Dict` and `List` state under reserved
   names (`clusterio.queue.<name>`), plus `wait_for`.
4. Tests: each against its `threading` / `queue` counterpart on one node
   (differential, as `Dict` and `List` are), then across three nodes:
   mutual exclusion with `value` holders, each item delivered once, every
   party released by a barrier, lapsed leases returned.

## 6. Later

- `async` methods on each object (`await jobs.get()`), driven by the same
  apply notification through `loop.call_soon_threadsafe`.
- `queue.task_done` / `join` with leased deliveries: an item a dead worker
  took returns to the queue after its lease.
- `clusterio.condition(name)`, if a use appears that `wait_for` does not
  already cover.
