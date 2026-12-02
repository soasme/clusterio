# Locks

A lock has one holder in the cluster at a time. It is used as
`threading.Lock`:

```python
import clusterio

with clusterio.lock("scheduler", ttl=10):
    print("one scheduler, wherever it runs")

lock = clusterio.lock("migrations")
if lock.acquire(timeout=5):
    try:
        print("migrating")
    finally:
        lock.release()
```

## Leases

A node can die while it holds a lock, so a lock is a lease. While it is
held, a thread renews it every `ttl / 3` seconds. If the holder dies, or
loses touch with the majority, the lock lapses after `ttl` seconds and
another node may take it.

Pick `ttl` longer than a pause your holder might take (a garbage collection,
a slow disk), and much longer than the difference between the nodes'
clocks: a lease's expiry is the leader's time, and a holder decides it
still holds the lock by its own.

## Methods

| Method | Meaning |
| --- | --- |
| `acquire(blocking=True, timeout=-1)` | Take the lock; `False` if not taken in `timeout` seconds, or at once when not `blocking` |
| `release()` | Give it up; `RuntimeError` if this object does not hold it |
| `locked()` | Whether some holder holds it now |
| `with lock:` | `acquire()`, then `release()` |

A `Lock` object is one holder. Two `clusterio.lock("x")` objects in one
process are two holders that exclude each other, as two hosts do.

## When a lock is not enough

A lease guarantees one holder only as far as clocks and pauses allow. When
the work itself writes to clusterio, do the write in a
[transaction](transactions.md) that checks the condition it depends on;
that is exact, whatever the clocks.
