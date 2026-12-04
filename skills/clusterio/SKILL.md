---
name: clusterio
description: Build distributed Python applications with ClusterIO - shared dict, list and files across hosts, transactions and leased locks on Raft and SQLite. Use when writing, reviewing or debugging code that imports ClusterIO, or when asked to share state or coordinate work across hosts or processes in Python.
---

# ClusterIO

ClusterIO makes a group of hosts share `dict`, `list` and files, and run
functions atomically on all of them. Docs: https://clusterio.julin.ai/

## The API

```python
import clusterio

d = clusterio.dict("name")        # MutableMapping: str keys, JSON values
l = clusterio.list("name")        # MutableSequence of JSON values
with clusterio.open("dir/file.txt", "w") as f: f.write("x")
clusterio.listdir("dir"); clusterio.remove("dir/file.txt")

@clusterio.transaction            # runs atomically on every node, in log order
def claim(key, owner):
    owners = clusterio.dict("owners")
    if key in owners:
        return False
    owners[key] = {"owner": owner, "at": clusterio.now()}
    return True

with clusterio.lock("name", ttl=10):   # leased lock, as threading.Lock
    ...
```

Configuration is environment only: `CLUSTERIO_NODE`, `CLUSTERIO_PEERS`
(`a=host:port,b=host:port,...`, every node including this one),
`CLUSTERIO_DATA`. Nothing set means a one-node cluster in `.clusterio/local`.
Start apps with `clusterio run module:function`. Embed with
`clusterio.Cluster(node=, peers=, data=)`.

## Rules that prevent bugs

1. **Read-then-write is two steps.** `d[k] = d[k] + 1` races across nodes.
   Put any decision that reads shared state and then writes it in a
   `@clusterio.transaction`.
2. **Transactions must be deterministic.** Use only their arguments, shared
   state and `clusterio.now()`. Never `time.time()`, `random`, `os.environ`,
   local files, network calls or sleeps inside one; compute those outside and
   pass them in. Arguments and results must be JSON values.
3. **Transactions are module-level functions**, and every node runs the same
   code: they are looked up by `module:qualname`.
4. **Values read out are copies.** `d["k"]["x"] = 1` changes nothing; write
   the whole value back, or use a transaction.
5. **Values are JSON**: `None`, `bool`, `int`, `float`, `str`, `list`, `dict`
   with `str` keys. Tuples come back as lists; sets are rejected.
6. **Reads are local and may lag** other nodes' writes by a replication delay.
   A node always reads its own writes. Decisions that need the latest state
   belong in a transaction.
7. **Writes need a majority.** Without one they raise `clusterio.Unavailable`
   (a `TimeoutError`) after 5 s, and may still be applied later: retry only
   writes that are safe to repeat.
8. **Locks are leases.** Pick `ttl` far above clock skew and expected pauses.
   For exactness, check the condition in a transaction instead.

## Patterns

- Exactly-once job: claim it in a transaction keyed by job and time slot
  (`int(clusterio.now() // period)`), then run it if the claim returned True.
- Work queue: `list.append` to enqueue; a transaction that `pop(0)`s to take.
- Leader election: hold `clusterio.lock("leader")` while leading.
- Tests: `Cluster(data=tmp_path)` is a real one-node cluster; three
  `Cluster`s with distinct ports in one process test failover.
