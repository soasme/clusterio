# Roadmap

What is planned next, in no fixed order. What ships moves to
[CHANGELOG.md](CHANGELOG.md).

Raft features dqlite has and clusterio does not yet:

- **Leadership transfer.** A leader hands over to a follower whose log is up
  to date, as before a planned restart, rather than leaving the cluster to
  elect another after a timeout (Ongaro's dissertation, §3.10).
- **Promotion once caught up.** `add_member` of a follower counts it at once,
  however far behind it is, so a majority may wait on it while it catches
  up. dqlite promotes a node only once it holds the leader's log, sending it
  more rounds until it does (§4.2.1).
- **Reads without a log entry.** `clusterio.sync()` appends a no-op to see
  every write before it. A leader can instead confirm with a majority that
  it still leads and serve from its commit index (§6.4), as dqlite's barrier
  makes reads safe after a change of leader.

Ideas are welcome as issues.
