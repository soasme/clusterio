# Correctness

Raft is easy to get almost right, and an almost-right consensus protocol
loses data in the one interleaving nobody tested. ClusterIO checks itself
in layers, from the model checker down to real processes on a real
network. The specification is not a separate document: it is written on the
code that runs, so what is checked is what runs.

## 1. The node is its own specification

[`clusterio/raft.py`](../src/clusterio/raft.py) holds `Node`, the Raft
server that runs, written with [Temporal Typing](https://temporal-typing.julin.ai/).
Its fields are its state and its methods are its actions, and clauses on
both say what each state and each step must keep:

```py
@spec(
    log_in_term_order=Invariant(lambda s: all(t <= s.term for t in s.terms) and ...),
    leaders_lead=Invariant(lambda s: (s.role == "leader") == (s.leader == s.id)),
    one_vote_per_term=ActionInvariant(
        lambda s: implies(prime(s.term) == s.term and s.voted_for != NONE, prime(s.voted_for) == s.voted_for)
    ),
    leaders_commit_by_count_only_their_own_term=ActionInvariant(...),
    ...
)
@dataclass
class Node:
    id: Constant[str]
    term: State[int] = 0
    terms: State[list[int]] = field(default_factory=list)
    ...

    def receive_append_entries(self, term, source, prev_log_index, ...) -> Annotated[
        list[Message],
        Requires(lambda s, term, ...: well_formed(...) and keeps_committed(...)),
        # Figure 2: reply false if term < currentTerm, and change nothing.
        Action(lambda s, term, ...: implies(term < s.term, prime(s.terms) == s.terms and ...)),
    ]:
        ...
```

[Tanny](https://tanny.julin.ai/) checks these bodies, the code that runs,
against these clauses: it delivers every message a model's domains give, in
every order, from every reachable state, and fails with the steps that
lead to a state or step that breaks one. The node does no I/O and keeps no
time, so nothing it does is out of the checker's reach; a `Replica` stores
what it decides before sending what it says, and calls `timeout` and
`heartbeat` when their time comes.

| Model | Bounds | States | Run by |
| --- | --- | --- | --- |
| `node_models.of_three` | a node of three, terms ≤ 2, logs ≤ 3 entries | 21,910 | `make spec` |
| `node_models.alone` | a node alone, terms ≤ 3, logs ≤ 4 entries | 29 | `make spec` |

A node alone cannot know what the rest of the cluster guarantees, so its
actions `Require` it: messages are well formed, as a leader sends them, and
no leader contradicts an entry the node counted committed, nor sends a
snapshot that does. The second is Leader Completeness, which the model of a
cluster checks.

A node's log starts after its snapshot: `base_index` and `base_term` name
the last entry compacted into it, and the clauses speak of indexes, not of
positions in a list. `compact` and `receive_snapshot` are actions like the
others, and two clauses are about them: a snapshot only grows, and no step
changes an entry the node counted committed, whether it keeps it in its log
or in its snapshot.

Members are entries too. `configs` says, for each entry, the members it
names, and the node keeps the newest in `config`; a clause checks it is
what scanning the log would give, so no step need scan it. Four more say
that only a member stands for election, that it stands only once a majority
of its configuration would vote for it, that a candidate leads by the
votes of a majority of its configuration and of no one else, and that a
leader's configuration changes only by one member more, once its last
change is committed and it has committed an entry of its own term. These
are written out, not checked by calling the functions the node runs, which
would agree with any bug in them. Adding a member is three models: a
leader adding one, a follower taking the change in entries or a snapshot,
and a node joining with no configuration at all.

## 2. A cluster is model-checked against Raft's safety properties

Raft's decisions are pure functions over integers at the top of
`raft.py`, the rules of Figure 2 of the
[Raft paper](https://raft.github.io/raft.pdf), and the node makes each
decision with them:

```py
def grant_vote(term, current_term, log_ok, free):
    """Whether to vote for a candidate; free says I have not voted for another in this term."""
    return term == current_term and log_ok and free

def new_commit_index(agreed, agreed_term, current_term, commit_index):
    """A leader counts replicas only of an entry of its own term (§5.4.2)."""
    return agreed if agreed > commit_index and agreed_term == current_term else commit_index
```

`RaftSpec` models a whole cluster with the same functions: every server,
the actions that change them (time out, request a vote, append entries,
crash and restart, ...) and a network that loses, repeats, delays and
reorders messages. It states the five safety properties of the paper's
Figure 3, each as its own invariant:

| Property | `RaftSpec` invariant |
| --- | --- |
| **Election Safety**: at most one leader can be elected in a given term | `election_safety` |
| **Leader Append-Only**: a leader never overwrites or deletes entries in its log | `leader_append_only` (an action invariant) |
| **Log Matching**: if two logs contain an entry with the same index and term, the logs are identical up to that index | `log_matching` |
| **Leader Completeness**: an entry committed in a term is in the logs of the leaders of all later terms | `leader_completeness` |
| **State Machine Safety**: no two servers apply different entries at the same index | `state_machine_safety` |

Two ghost variables keep the history the properties speak of: who was
elected in each term, and which entry each server counted as committed, in
which term. A leader may also send a snapshot of its committed entries, at
any time: the receiver takes it as Figure 13 of the paper says, keeping its
own entries after the snapshot's last if it holds that entry. The model
keeps whole logs, so the properties still speak of every entry, and a
snapshot replaces a prefix.

A model may also start with fewer servers than it has: an entry adds one,
and each server counts votes and replicas among the servers of the newest
configuration in its log. `growing` starts with server 1 alone, which may
add 2 and then 3, and checks the five properties as the cluster grows. It
does not show what the rules on changes prevent: with servers only added,
two majorities that do not overlap take five servers ({2, 3} of a first
configuration of three, and {1, 4, 5} of one with two servers more), past
what the model checker can go. The rules themselves are clauses on the
node, which the simulation below checks on every step.

| Model | Bounds | States | Run by |
| --- | --- | --- | --- |
| `two_servers` | 2 servers, terms ≤ 3, logs ≤ 2 entries, ≤ 8 messages | 1,085,393 | `make spec`, on every change |
| `three_servers` | 3 servers, terms ≤ 2, logs ≤ 1 entry, ≤ 8 messages | 772,417 | `make spec-deep`, before a release |
| `two_servers_ten_messages` | 2 servers, terms ≤ 3, logs ≤ 2 entries, ≤ 10 messages | 15,420,471 | `make spec-deep` |

### The protocols above Raft

Locks, semaphores, conditions, barriers, executors and scheduled jobs are
records in the replicated data, changed by transactions that every node
applies alike, at the time each entry carries. Their leases are what make
them fail-safe: a holder, waiter or worker that dies, pauses or is cut off
stops renewing, and loses what it held. Under them all, a write sent again
is applied once, and a snapshot goes to a follower whole.
`clusterio.protocols` states each protocol as a specification for Tanny,
`WriteSpec`, `SnapshotSpec`, `LeaseSpec`, `ConditionSpec`, `BarrierSpec`,
`TaskSpec` and `ScheduleSpec`, and makes its decisions with the same
functions the code does. A party's pause, or death, is its steps not
coming; time is a count that only steps forward, as an entry's time does.

| Model | Checks | States |
| --- | --- | --- |
| `writes` | each write applied at most once, however late, often or out of order its copies come; nodes keep a row only for each write in flight, and never turn away one its writer waits for | 1,309 |
| `snapshots` | whatever chunks and answers are lost, repeated or late, and whenever the leader starts another file, a follower holds one file's chunks, each in its place, and installs a whole file | 2,169 |
| `lock`, `semaphore` | never more holders than permits; every grant a fresh, higher fencing token | 9,246; 21,773 |
| `condition` | a waiter is waiting or woken; a wake goes to a live waiter; no wake is lost while a waiter waits | 178,655 |
| `barrier` | a party goes on only from a generation every party arrived in, never from one broken or reset, however late it wakes; it is told the barrier broke on a release only if it woke past the resets the barrier keeps | 9,458 |
| `tasks` | without retries, a task runs at most once, on one worker, whatever dies or lapses; a cancelled task never ran; an outcome is its latest run's, and stays | 284,496 |
| `retried_tasks` | with a retry, a task runs at most twice, and fails only once it is spent; a stale run records nothing | 13,632 |
| `jobs` | whatever each node last read, and wherever the leader gives the job, each run of a job is taken once, by the node the record names, never before its time | 8,676 |

Writing the writes model showed a hole in what it replaced: nodes
remembered the request ids of the last 10,000 entries, so a copy queued
for a leader out of reach, and delivered after 10,000 more entries, was
applied twice. The snapshots model found two files spliced: a follower
told chunks apart by index and size, and two snapshots of one index, made
apart, differ in the log and the vote they copy; each file now has a name.
The barrier model found a party that woke past the 64 resets a barrier
keeps going on from a generation that was reset; it now cannot tell, and
is told the barrier broke. The condition model found a lost wakeup: a
waiter woken, then paused past its lease, lost its wake, and a live waiter
slept on. A wake now passes to the waiter that waited longest. Each model
takes seconds, and runs on CI.

## 3. Running nodes are checked against the same clauses

[`tests/test_raft.py`](../tests/test_raft.py) runs real nodes, with real
SQLite stores, on a simulated network that loses, repeats and reorders
messages, while nodes crash and restart. After every step of each of 240
seeded runs over clusters of 1, 2, 3 and 5 nodes it checks:

- every clause declared on `Node`, read from its source and evaluated on
  each running node ([`tests/clauses.py`](../tests/clauses.py));
- the five safety properties, keeping the history they need;
- that what each node stored is what it decided, so a restart resumes it;
- that nodes that applied as many entries hold the same state.

Another 120 runs compact the log every three entries and send snapshots in
small chunks, which the network loses, repeats and reorders like any
message. After healing, each node's state must be what applying the
committed entries in order gives, whether it applied them or took a
snapshot.

Another 160 runs add members as they go: nodes that start outside the
cluster, and a member that proposes to add one from what it knows, which a
leader refuses unless it is one member more and the last change is
committed. Some of them compact the log too, so new members come by
snapshot.

Then it heals the network and checks that the cluster commits again. A
scripted test reproduces the paper's Figure 8, where a leader must not
commit an earlier term's entry by counting replicas.

## 4. The checks are checked

[`tests/mutants.py`](../tests/mutants.py) plants known Raft bugs, one at a
time, in the decision functions and in the node's bodies: vote twice in a
term, vote for a stale log, commit an entry of an earlier term, follow the
leader's commit index past what matched, commit without a majority, take
half for a majority, append without the log check, keep a conflicting
entry, forget a vote given, truncate a log's terms but not its values,
follow a leader of an older term, back up one entry at a time after a
rejection, forget the term of the last entry compacted, skip entries past a
snapshot, keep a log that conflicts with a snapshot, take a snapshot
without counting it committed, change members again before the last change
commits or before an entry of the leader's term does, count the votes of
servers that are not members, keep a configuration a leader overwrote, lose
a snapshot's configuration. `make mutants` fails unless the simulation
or Tanny catches every one. The fault tests of the next section, alone, catch nine of the first
twelve; the three they miss need exact interleavings that the simulation
and the model checker find.

## 5. Real clusters under faults, checked as Jepsen checks databases

[`tests/test_faults.py`](../tests/test_faults.py) runs three nodes over
TCP while client threads on every node read, write and compare-and-set
keys, and a nemesis partitions the network, isolates and crashes nodes, and
drops, delays and repeats messages. Each operation's invocation,
completion and result go into a history:

- the history of each key, of reads, writes and compare-and-sets in
  transactions and of local reads after `sync()`, must be linearizable, which
  [`tests/linearizable.py`](../tests/linearizable.py) decides by the search
  of Wing and Gong, counting an operation that timed out as one that may or
  may not have taken effect; the checker itself is tested against brute
  force on random histories;
- every acknowledged append must be in the final list, and none twice;
- after healing, every node must commit again and reach the same state.

This found a bug that no safety check could: a follower far behind took
one round trip per entry to catch up, as the paper's basic rule has it.
Followers now say where their log may match, as §5.3 suggests, and a
regression test counts the round trips.

[`tests/test_durability.py`](../tests/test_durability.py) runs three nodes
as processes that write as fast as they can while one after another is
killed with SIGKILL and restarted: of about 10,000 writes acknowledged in a
run, none may be lost or applied twice. Twenty-four threads across three
nodes increment one counter through transactions, and the count must be
exact.

[`tests/test_wire.py`](../tests/test_wire.py) feeds a node random and
malformed messages: each is either refused, leaving the node unchanged, or
accepted, keeping every clause of `raft.Node`. Garbage on a real node's
port, and nodes configured with other peers, are refused. A malformed log
entry is refused by the leader, and skipped alike by every node that finds
one; no append-entries frame outgrows the network's limit, however large
the entries.

## 6. The API is tested against Python

`Dict`, `List`, `Set` and `Queue` run long random sequences of operations
next to a `dict`, `list`, `set` and `queue.Queue` and must agree after each
one, exceptions included; `Lock`, `Semaphore`, `Event` and `Barrier` are
checked against their `threading` namesakes the same way. Real clusters
over TCP are tested for replication, failover, restarts, every
coordination type across nodes, and `clusterio run` with several
processes. Every Python example in the README
and in these docs runs in the tests.

## 7. Types and lint

`ty` checks the types of the library, and `ruff` its style.

## Running the checks

```sh
make check      # ruff, ty, the model check, the tests: before every push
make mutants    # each planted bug must be caught
make spec-deep  # larger models: before a release
```

CI runs the lint, the types, the tests, the models of a cluster and those
of the protocols on every pull request and push to main. The node's models and the mutants take
hours, more than a CI job may, and run on a larger machine when a change
needs them; `SHARD=k/n` runs every `n`th mutant from the `k`th, to split
them across processes.

## What is not checked yet

- Liveness: that a cluster with a stable majority elects a leader and
  commits. The simulation's heal step and the fault tests' convergence
  test it; the model checker does not.
- That a cluster of `Node`s refines `RaftSpec`: the two share their
  decisions, and the simulation checks the five properties on running
  nodes, but the model checker does not yet run the node's bodies across a
  cluster.
- The state machine above the log is tested, not model-checked:
  transactions, queues, barriers and the other types without leases. The
  protocols with leases are modelled as records, not as the transactions'
  code: the decisions are shared, the bodies are not.
- Larger models, and checking recorded traces of the node against the
  specification.
