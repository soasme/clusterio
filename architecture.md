# Architecture

```text
user code ── Dict / List / File ── Cluster ──┬── reads ──► SQLite (WAL)
                                             └── writes ─► Raft node ── TCP ── peers
                                                              │
                                              apply committed entries
                                                              ▼
                                                        SQLite (WAL)
```

Each host runs a node. The nodes keep one replicated log with Raft and apply
it, in order, to a SQLite database on each node. Reads query the local
database; writes append to the log and wait until it is applied.

## Modules

| Module | Role |
| --- | --- |
| `clusterio.raft` | The Raft node, with its Temporal Typing specification on it; `RaftSpec`, a model of a cluster; and Raft's decisions as pure functions |
| `clusterio.replica` | A node with its disk and its clock: stores what the node decides, then sends what it says |
| `clusterio.store` | SQLite: the term, vote and log, and the tables the log is applied to |
| `clusterio.data` | `Dict`, `List`, files, `Transaction` and `Lock`: what user code sees |
| `clusterio.net` | Length-prefixed JSON frames over TCP |
| `clusterio.cluster` | `Cluster`: runs the node and the network in a background thread |
| `clusterio.cli` | `clusterio run` |

## A write

1. `users["ada"] = 1` becomes a log entry: an operation, its arguments, a
   request id and the time.
2. If this node leads, it appends the entry to its log; if not, it forwards
   the entry to the leader. The caller waits on a future.
3. The leader sends the entry to the followers in `AppendEntries`, batched
   with any others waiting. Once a majority stores it, it is committed, and
   the leader tells the followers at once, not at the next heartbeat.
4. Each node applies committed entries in order, in one SQLite transaction
   per entry together with the index it was applied at.
5. When the calling node applies the entry, the future resolves with its
   result.

A write is retried after a lost message; the request id makes the retry
apply once.

## A transaction

A transaction's entry holds its name, `module:qualname`, and its arguments.
Each node looks the function up and runs it inside the SQLite transaction
that applies the entry, with the entry's time as `clusterio.now()`. A
savepoint undoes its writes if it raises. A context variable tells `Dict`,
`List` and files whether they run inside an entry (read and write the
database directly) or outside (read the local copy, write through the log).

## Threads

The node and the network run on an `asyncio` event loop in a background
thread, so the API is synchronous and works from any thread. A read opens a
SQLite connection per calling thread; WAL mode lets reads run while the node
applies entries.

## Raft

The node implements Raft as the [paper](https://raft.github.io/raft.pdf)
describes it: elections with randomized timeouts, log replication with the
consistency check, and commitment of entries from the leader's current term
only. On top of the paper:

- a new leader appends a no-op entry, so it commits its predecessors'
  entries promptly;
- a leader that has not heard from a majority for an election timeout steps
  down;
- a leader that closes tells its followers its commit index first;
- followers forward writes to the leader;
- a node compacts its log (section 7 of the paper): once 10,000 entries it
  has applied are in its log, it drops all but the last 1,000, as their
  effects are in its tables. A follower that needs a dropped entry gets the
  leader's database instead, copied as of one applied index on a thread of
  its own, and sent in chunks of 1 MiB, each acknowledged. The follower
  replaces its tables with it in one transaction, keeping the entries of
  its log after the snapshot's last if they agree with it (Figure 13).
- members are added one at a time (Ongaro's dissertation, §4.1): a
  configuration is a log entry naming every member and its address, and each
  node uses the newest in its log, committed or not. A leader appends one
  only once the last is committed, and once it has committed an entry of its
  own term, the fix the dissertation's erratum gives. A joining node starts
  with no configuration, never stands for election, and takes the cluster's
  name from the first frame its leader sends.

`raft.Node` is the node and its specification at once: a dataclass whose
fields are the server's state and whose methods are its actions, with
Temporal Typing clauses on both. It does no I/O and keeps no time, which is
what lets Tanny check its bodies. `replica.Replica` wraps it: it loads the
node from SQLite, stores the term, the vote and any change to the log
before the node's messages leave, delivers each message to the action for
its type, and keeps the election and heartbeat timers.

How this is checked is in [Correctness](correctness.md).
