# Changelog

## Unreleased

* Share `dict`, `list` and files between hosts, replicated with Raft on SQLite.
* Run functions atomically on every node with `@clusterio.transaction`, and hold leased locks with `clusterio.lock`.
* Configure nodes with `CLUSTERIO_NODE`, `CLUSTERIO_PEERS` and `CLUSTERIO_DATA`, and start apps with `clusterio run`.
* Check the Raft spec with Tanny, and test the node against its invariants under faults.
