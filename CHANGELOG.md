# Changelog

## 0.9.0

* Give the merged disk and SQL tests request ids in the writer:seq form writes now carry
* Merge remote-tracking branch 'origin/tanny-specs'
* Merge remote-tracking branch 'origin/port-dqlite-tests'
* Stop a node whose disk fails inside a transaction rather than apply the failure as the transaction's outcome
* Add pre-vote, so a server cut off and back no longer deposes a working leader, and fix the waits it uncovered
* Tell a barrier party that wakes past the resets the barrier keeps that it broke, rather than let it go on from a generation that was reset
* Never splice two snapshots of the same index and size into one file on a follower
* Apply a write sent again once however late its copy comes, where nodes forgot it after 10,000 entries
* Specify scheduled jobs for Tanny: each run of a job is taken once, by its node, never early, whatever each node last read
* Enforce foreign keys in clusterio.sqlite3, and refuse every spelling of VACUUM

## 0.8.0

* Run the dbstat refusal test only where SQLite has dbstat, and give the lease renewal tests a ttl a loaded CI runner renews in time
* Refuse a SQL write that leaves the largest rowid or AUTOINCREMENT number, after which nodes would pick rowids apart
* Add clusterio.sqlite3: the sqlite3 module with a SQL database every node shares, each write run on every node in log order
* Run the fault tests' clients on until enough operations complete, so a slow runner checks as much as a fast one

## 0.7.0

* Stop the orphan test's submitter only once the worker's node has its tasks, and drop a debug print
* Keep the orphan test's worker busy until the test frees it, not for at most 30 seconds
* Remove the Helm chart: clusterio is a library first
* Leave out of the changelog a commit reverted before the release, and its revert
* Add retries to clusterio.executor: a task whose node dies runs again, and only its latest run records its outcome

## 0.6.0

* Model-check the leases, conditions and tasks above Raft with Tanny, on CI
* Pass a wake on when the waiter woken lapses before it leaves, so a notify is not lost while another waits
* Add a report service example, with tests on clusterio's pytest fixtures that crash the leader
* Let the module functions follow a TestCluster's leader, and clusterio_cluster's, after it stops
* Write nothing from an idle executor, and drop the tasks of a submitter that died
* Check changes with unit tests and Tanny; hunt with mutants only now and then

## 0.5.1

* Make TestCluster.leader wait until the new leader has applied every completed write, so a read of it sees them

## 0.5.0

* Add clusterio.testing and pytest fixtures: a cluster in an app's tests, its nodes crashed and cut off at will
* Add clusterio.executor: concurrent.futures with the cluster's nodes as workers, each task run at most once
* Add LIFO and priority queues, deque, cache, lru_cache and shelve, as the standard library's
* Let every commit's tests on main finish: only a pull request's newer push cancels a run
* Add clusterio.rlock, clusterio.condition and clusterio.bounded_semaphore, as threading's
* Add clusterio.counter and clusterio.count, as collections.Counter and itertools.count
* Add a Helm chart: a node per pod, stable names for the peers, a volume per node
* Take the planted code out when a mutant run is killed or its terminal closes
* Test that a follower takes the entries past its snapshot from a message that starts before it

## 0.4.1

* Give the release's tests an hour: they take about 40 minutes now

## 0.4.0

* Check that CI lists every model of a cluster, and leaves the node's to the devbox
* Run the node's models and the mutants on the devbox, not on CI
* Make the misfire grace test independent of how late a run starts
* Test that compaction keeps the entries committed but not yet applied
* Make the schedule tests independent of how late a run starts
* Answer a member whose address this node has not learned yet
* Call it ClusterIO in the docs
* Run the mutants on GitHub Actions, in four shares each
* Add removing members and followers
* Add clusterio.schedule: jobs on a schedule, each run once on a node the leader picks
* Make temporal-typing optional: clusterio has no runtime dependency
* Add a roadmap: a Helm chart, followers, and removing members
* Drop the Ecosystem links from the site's navigation
* Test a leader's batch of values and member changes, and each way a snapshot is refused
* Refuse a snapshot whose tables have other columns, before the node takes it
* Test members added at once from two nodes: one is taken, none lost
* Fuzz a node with entries that change its members, well formed or not

## 0.3.0

* Compact the log once 10,000 applied entries accumulate, keeping the last 1,000
* Send a peer that needs a compacted entry the leader's store, in acknowledged chunks
* Add members to a running cluster, one at a time: clusterio.add_member and CLUSTERIO_JOIN
* Show a node's members, log length and snapshot index in status()
* Check under faults that members added while nodes crash and the network splits lose nothing
* Cancel a connection's task accepted as a transport stops
* Check each model of make spec in a CI job of its own

## 0.2.0

* Give the release's make check 20 minutes: it takes about 9
* Update the model checks' state counts: the reject hint changed them
* Add clusterio.aio: Queue, Lock, Semaphore, Event and Barrier as asyncio has them
* Check under faults that no two lock grants share a fencing token
* Describe the malformed-entry and frame-size checks in Correctness
* Raise a transaction's SystemExit to its caller, instead of stopping every node
* Keep every append-entries frame under the network's limit
* Skip a malformed log entry on every node alike, and refuse it at the leader
* Make every change of many set elements one step: |=, -=, &=, ^= and their named methods
* Make every write method of Dict and List one step, and their many-item reads one read
* Close the default node when the interpreter exits
* Stop renewing leases when the node closes, instead of retrying forever
* Make a closed node refuse every call, and wake what waits on it
* Cancel a test run superseded by a newer push to the same branch
* Release a barrier waiter whose timeout races the last arrival
* Name the traps of determinism in transactions: set order, per-process values, module state, code upgrades
* Give locks and semaphores fencing tokens
* Fail a test that hangs after 300 s, with every thread's stack
* Rewrap net's docstring
* Bound the messages waiting for a peer by bytes as well as frames
* Test a queue under faults: no item got twice, none lost but by a get that raised
* Say what a queue's put and get do when they raise Unavailable
* Add clusterio.status(): a node's role, term, leader, progress and peers heard, for health checks
* Refuse a dict key in a value that JSON would turn into a string
* Kill nodes with SIGKILL mid-write and check no acknowledged write is lost; pass arguments after -- to the app
* Add clusterio.sync(): reads after it are linearizable
* Add Semaphore, Event, Barrier, Queue and Set, as threading, queue and set have them, across the cluster
* Refuse to run a file named as a module that is imported instead
* Test real clusters under partitions, crashes, loss, delay and repetition, checking linearizability
* Catch a lagging follower up in a few round trips, not one per entry
* Refuse frames from nodes configured with other peers, cap frames at 256 MiB, and stop a node whose step fails
* Drop messages the node's actions do not accept, checked with the functions their Requires use
* Tell a follower the new commit index when its answer arrives, not at the next heartbeat
* Send pending writes to a new leader as soon as it is known
* Add wait_for: block until a predicate holds, woken as entries are applied; locks use it
* Keep messages queued while a peer is dialled, and dial again after 20 ms
* Propose set, queue, semaphore, event and barrier, built on waiting for the log
* Describe the node as its own specification in the README and docs
* Plant bugs in the node's bodies too, and catch them with the node's models
* Put the Temporal Typing specification on the Raft node that runs, and check its bodies with Tanny
* Deploy the docs to clusterio.julin.ai on push to main
* Rewrite the README: why clusterio, the whole API, guarantees and verification, linking the docs
* Add the documentation site: a quick start, a guide, examples, internals and an API reference
* Ignore .claude/ worktrees
* License all of clusterio under MIT, and describe the spec as written from the Raft paper
* Commit on followers by the paper's rule, and test the five safety properties on running nodes
* Write RaftSpec from the Raft paper, and check its five safety properties
* Install from PyPI: pip install clusterio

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
