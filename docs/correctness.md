# Correctness

Raft is easy to get almost right, and an almost-right consensus protocol
loses data in the one interleaving nobody tested. clusterio checks itself
in layers, from a model-checked specification down to real processes on a
real network, and the layers share code so that what is checked is what
runs.

## 1. The specification is model-checked

[`clusterio/spec.py`](../src/clusterio/spec.py) holds Raft's decisions as
pure functions over integers, the rules of Figure 2 of the
[Raft paper](https://raft.github.io/raft.pdf):

```py
def grant_vote(term, current_term, log_ok, free):
    """Whether to vote for a candidate; free says I have not voted for another in this term."""
    return term == current_term and log_ok and free

def new_commit_index(agreed, agreed_term, current_term, commit_index):
    """A leader counts replicas only of an entry of its own term (§5.4.2)."""
    return agreed if agreed > commit_index and agreed_term == current_term else commit_index
```

On top of them, `RaftSpec` describes every server and the network at once
as a [Temporal Typing](https://temporal-typing.julin.ai/) specification: the
state, the actions that change it (time out, request a vote, append
entries, crash and restart, ...) and a network that loses, repeats, delays
and reorders messages. It states the five safety properties of the paper's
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
which term.

[Tanny](https://tanny.julin.ai/) explores every state of bounded models and
checks all five in each:

| Model | Bounds | States | Run by |
| --- | --- | --- | --- |
| `two_servers` | 2 servers, terms ≤ 3, logs ≤ 2 entries, ≤ 8 messages | 1,086,247 | `make spec`, on every change |
| `three_servers` | 3 servers, terms ≤ 2, logs ≤ 1 entry, ≤ 8 messages | | `make spec-deep`, before a release |
| `two_servers_ten_messages` | 2 servers, terms ≤ 3, logs ≤ 2 entries, ≤ 10 messages | | `make spec-deep` |

A counterexample is a trace from the initial state to the state that
breaks a property, which Tanny prints step by step.

## 2. The node runs the specification's functions

The running node, [`clusterio/raft.py`](../src/clusterio/raft.py), makes
every Raft decision by calling the same functions the specification calls.
It does no I/O: it takes a message and returns the messages to send, which
makes it easy to test exhaustively. The node decides nothing that the
specification does not decide with the same function.

## 3. The node is tested against the same five properties

[`tests/test_raft.py`](../tests/test_raft.py) runs real nodes, with real
SQLite stores, on a simulated network that loses, repeats and reorders
messages, while nodes crash and restart. Each of 240 seeded runs over
clusters of 1, 2, 3 and 5 nodes checks the five properties after every
step, keeping the history they need, then heals the network and checks that
the cluster commits again. A scripted test reproduces the paper's Figure 8,
where a leader must not commit an earlier term's entry by counting replicas.

## 4. The tests are tested

[`tests/mutants.py`](../tests/mutants.py) plants known Raft bugs in the
shared functions, one at a time: vote twice in a term, vote for a stale log,
commit an entry of an earlier term, follow the leader's commit index past
what matched, commit without a majority, take half for a majority, append
without the log check, keep a conflicting entry. `make mutants` fails
unless the tests catch every one.

## 5. The API is tested against Python

`Dict` and `List` run long random sequences of operations next to a `dict`
and a `list` and must agree after each one. Real clusters over TCP are
tested for replication, failover, restarts, locks, work queues and
`clusterio run` with several processes. Every Python example in the README
and in these docs runs in the tests.

## 6. Types and lint

`ty` checks the types of the library, and `ruff` its style.

## Running the checks

```sh
make check      # ruff, ty, the model check, the tests: before every push
make mutants    # each planted bug must be caught
make spec-deep  # larger models: before a release
```

## What is not checked yet

- Liveness: that a cluster with a stable majority elects a leader and
  commits. The simulation's heal step tests it; the model checker does not.
- The state machine above the log: transactions, locks and leases.
- Larger models, and checking recorded traces of the node against the
  specification.
