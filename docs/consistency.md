# Consistency

## Writes are linearizable

Every write is a Raft log entry. A write returns when the entry is
committed, that is, stored by a majority, and applied on the node that made
it. Writes appear to happen one at a time, in an order every node agrees on,
and each between its call and its return.

## Each operation is atomic

Every write method of a dict, list or set, a file write, each call of
`clusterio.sqlite3` that writes, and a transaction each run as one step on
every node. A read followed by a write,
`d[k] = d[k] + 1`, is two steps, and another node can write in between: put
them in a [transaction](transactions.md).

## Reads are local

A read is a SQLite query on the node's own copy, with no network round trip.
It sees every write its own node made, and may lag writes from other nodes
by the time it takes to replicate them, usually a millisecond or two on a
LAN. A node cut off from the others keeps serving reads of what it has.

To see every write that completed before, anywhere, call
`clusterio.sync()` first. It is one write's round trip, a no-op through
the log; once this node has applied it, a local read is linearizable:

```python
import clusterio

clusterio.sync()
print(clusterio.dict("config").get("mode"))
```

When a decision must see the latest state and act on it in one step, make
it a transaction: a transaction reads the state as of its place in the
log, on every node.

## A write needs a majority

Without one, a write raises `clusterio.Unavailable` (a `TimeoutError`)
after the cluster's `timeout`, 5 seconds by default. The write may still be
applied later, if the entry reached a node that goes on to lead, so retry
writes that are safe to repeat, or make them transactions that check
whether they already happened. It may also have been applied already: a
node that fell far behind takes a snapshot of the state instead of the
entries, and the results of the writes in it do not come with it.

A write that is sent again after a lost reply is applied once, however late
the copy comes: each carries its node's number for it, and the lowest
number that node still waited for as it wrote. Nodes remember the writes
applied at or above that floor, and refuse a copy below it.

## Durability

Each node stores its log and its state in SQLite in WAL mode with
`synchronous=FULL`, and an entry and the index it was applied at commit
together. A node that crashes and restarts applies no entry twice and loses
none it acknowledged.

## Time

`clusterio.now()` in a transaction is the time the node that made the
write stamped on its entry, or the latest time of an earlier entry if that
is later: time in the shared state never goes back, so a lease does not
come back to life when a node with a slow clock writes. Leases compare it
with the holders' clocks, so [locks and semaphores](coordination.md#locks-and-semaphores)
assume the clocks differ by much less than `ttl`. Nothing else depends on
clocks.

The other side of never going back: one write from a node whose clock is
far ahead moves the shared time there, and it stays until the other
clocks catch up. Meanwhile leases granted before last until then, and
`clusterio.now()` stands still. Keep the nodes' clocks synchronized (NTP,
chrony), and keep a node whose clock jumped forward out of the cluster.

## Limits

- Members can be added, one at a time, but not removed.
- Values are read and written whole; a file is held in memory. One write,
  value and all, is at most 64 MiB of JSON (a file, about 48 MiB); a larger
  one raises `ValueError`.
- Traffic between nodes is neither authenticated nor encrypted.

Each can come later without changing the API.
