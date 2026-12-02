# Changelog

## 0.1.0

* Document the release steps, and let bumpversion.py write the changelog
* Declare spec.py's CC BY-NC-SA 4.0 license in the package metadata, and ship its text
* Release with scripts/bumpversion.py, and publish tags to PyPI with trusted publishing
* Link the Tanny issue that keeps the spec and its functions in one module
* Write the spec's filters as comprehensions again, which Tanny supports
* Stop a leader appending a pending write again while it still leads the same term
* Model-check two servers to term 3 in make spec, and three servers in make spec-deep
* Add AGENTS.md and CHANGELOG.md
* Run the design doc's examples in the tests too
* Design transactions, locks and now() for building distributed applications
* Write the README: the API, configuration, guarantees and how clusterio is verified
* Run lint, types, the model check and the tests with make check, on Linux and macOS in CI
* Add examples: an etcd-like key-value server, a work queue and a cron scheduler
* Satisfy ruff in the tests
* Test real clusters over TCP: replication, failover, restart, locks, work queues and clusterio run
* Tell peers the commit index when a leader closes, and send queued messages before closing
* Test dict, list, files, transactions and locks against the builtins they mirror
* Test Raft's Figure 8: a leader does not commit an earlier term's entry by count
* Test the Raft node against the spec's invariants on a faulty network
* Run Raft over TCP and SQLite behind dict, list, open, transactions and locks
* Write canonical raft.tla as a Temporal Typing spec that Tanny checks
* Design the API: dict, list and open shared by a Raft cluster
* Start clusterio, a uv-managed Python library
