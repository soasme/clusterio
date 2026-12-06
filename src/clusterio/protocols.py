"""The protocols clusterio builds on Raft, with their specifications: writes, snapshots, leases, conditions, tasks
and jobs.

A write sent again is applied once, and a snapshot goes to a follower whole.
Above them, a lock's lease, a condition's waiters, an executor's tasks and a
job's runs are records that transactions change, each transaction one entry
that every node applies alike, at the time the entry carries, which never
goes back. The functions at the top of each part make its decisions;
``store``, ``replica``, ``coordination``, ``futures`` and ``schedule`` make
them with these, and so do the specifications, ``WriteSpec``,
``SnapshotSpec``, ``LeaseSpec``, ``ConditionSpec``, ``TaskSpec`` and
``ScheduleSpec``, which Tanny checks (``tests/specs/protocol_models.py``).
Raft itself is ``clusterio.raft``'s.

The specifications model the records alone, with time as a count that steps
forward: what a node believes, and when it acts, is any order of the steps,
so a node that pauses, dies or is cut off is a node whose steps do not come.

The functions take times and nodes as ``int``, as Tanny models them: ticks,
and nodes numbered from 1. The code passes seconds as ``float`` and nodes by
name, which they compare alike. They keep to what Tanny translates (0.4):
no parameter assigned again in a body, and a conditional expression in an
action names the value of each field it may change on both branches.
"""

from __future__ import annotations

from typing import Annotated, Literal, Protocol

from temporal_typing import (
    Action,
    ActionInvariant,
    Constant,
    Ghost,
    Init,
    Invariant,
    Requires,
    State,
    implies,
    prime,
    spec,
)

# Leases: a lock's and a semaphore's permits, a waiter's place, a task's run, a submitter's interest.


def lease_held(until: int, now: int) -> bool:
    """Whether a lease that lasts until ``until`` holds at ``now``: renewed in time, it holds on."""
    return until > now


def may_grant(held: int, value: int) -> bool:
    """Whether a lease can be granted, ``held`` of a semaphore's ``value`` permits being held."""
    return held < value


# A condition's waiters: each waits with a lease on its place, renewed while it waits; notify moves the oldest
# live waiters to woken, each with the lease it had.


def handed_on(lapsed: int, live: int) -> int:
    """Of ``lapsed`` woken waiters gone before they left, how many wakes pass to the ``live`` waiters still waiting.

    Each: a wake is not lost on a waiter that died, or paused past its lease, while another waits.
    """
    return min(lapsed, live)


# Tasks of an executor: pending, then running on one node, then done or failed; or cancelled before it starts.

TaskState = Literal["none", "pending", "running", "done", "failed", "cancelled"]


def task_lapses(state: str, until: int, now: int) -> bool:
    """Whether a running task's node stopped renewing it: it fails, and is never run again."""
    return state == "running" and not lease_held(until, now)


def task_abandoned(state: str, submitted_until: int, now: int) -> bool:
    """Whether a task's submitter is gone: its record goes, unless it is running, when it goes once finished."""
    return state != "running" and not lease_held(submitted_until, now)


def may_finish(state: str, run: int, mine: int) -> bool:
    """Whether the run ``mine`` may record a task's outcome: only while it is the task's run, so a run that lapsed,
    whose task failed or went to another run, records nothing."""
    return state == "running" and run == mine


def may_renew(state: str, run: int, mine: int, until: int, now: int) -> bool:
    return may_finish(state, run, mine) and lease_held(until, now)


def may_cancel(state: str, run: int) -> bool:
    """Whether a task can be cancelled: only before a worker first takes it, so a cancelled task never ran, even a
    task pending again to run once more."""
    return (state == "pending" and run == 0) or state == "cancelled"


def final(state: str) -> bool:
    return state == "done" or state == "failed" or state == "cancelled"


def after_lapse(state: str, until: int, submitted_until: int, now: int, retries: int) -> str:
    """A task's state once settled at ``now``: if its lease lapsed, pending again while it has ``retries`` left,
    else failed; "none" if its submitter is gone."""
    lapsed = "pending" if retries > 0 else "failed"
    settled = lapsed if task_lapses(state, until, now) else state
    return "none" if task_abandoned(settled, submitted_until, now) else settled


# The specifications. Each names its parties 1..n, and counts time from 0.


def ids(n: int) -> list[int]:
    return list(range(1, n + 1))


def oldest_pending(state: dict[int, TaskState], order: dict[int, int], t: int) -> bool:
    """Whether ``t`` is the pending task submitted first, the one a claim takes."""
    return state[t] == "pending" and all(state[u] != "pending" or order[t] <= order[u] for u in state)


# An executor's tasks: one submitter, ``workers`` nodes that claim and run them, each task submitted once, with
# ``retries``. ``run`` is the number of a task's latest run, which the record holds, and ``working`` the run each
# worker believes it runs of each task (0: none), which lags the record when its lease lapsed. ``left`` is a task's
# retries left. Ghost ``outcome_run`` is the run whose outcome a task's record holds.


@spec(
    init=Init(
        lambda s: (
            s.now == 0
            and s.state == {t: "none" for t in ids(s.tasks)}
            and s.run == {t: 0 for t in ids(s.tasks)}
            and s.until == {t: 0 for t in ids(s.tasks)}
            and s.order == {t: 0 for t in ids(s.tasks)}
            and s.left == {t: s.retries for t in ids(s.tasks)}
            and s.submitted_until == 0
            and s.submitters == 1
            and s.alive == {i: True for i in ids(s.workers)}
            and s.working == {i: {t: 0 for t in ids(s.tasks)} for i in ids(s.workers)}
            and s.submitted == frozenset()
            and s.outcome_run == {t: 0 for t in ids(s.tasks)}
        )
    ),
    # A task runs at most once more than its retries, whatever dies, pauses or lapses: once, without retries.
    runs_bounded=Invariant(lambda s: all(s.run[t] <= 1 + s.retries for t in ids(s.tasks))),
    # Without retries, no two workers run the same task, even one whose lease lapsed.
    one_runner=Invariant(
        lambda s: implies(
            s.retries == 0,
            all(sum(1 for i in ids(s.workers) if s.working[i][t] != 0) <= 1 for t in ids(s.tasks)),
        )
    ),
    # A cancelled task never ran.
    cancelled_never_ran=Invariant(
        lambda s: all(implies(s.state[t] == "cancelled", s.run[t] == 0) for t in ids(s.tasks))
    ),
    # A task done was done by its latest run, not by one that lapsed.
    done_by_its_run=Invariant(
        lambda s: all(implies(s.state[t] == "done", s.outcome_run[t] == s.run[t]) for t in ids(s.tasks))
    ),
    # A task fails for its node only once its retries are spent.
    failed_after_retries=Invariant(
        lambda s: all(implies(s.state[t] == "failed", s.left[t] == 0) for t in ids(s.tasks))
    ),
    # A task's outcome, once recorded, stays until its record goes.
    outcomes_stay=ActionInvariant(
        lambda s: all(
            implies(final(s.state[t]), prime(s.state[t]) == s.state[t] or prime(s.state[t]) == "none")
            for t in ids(s.tasks)
        )
    ),
)
class TaskSpec(Protocol):
    workers: Constant[int]
    tasks: Constant[int]
    ttl: Constant[int]
    retries: Constant[int]
    now: State[int]
    state: State[dict[int, TaskState]]
    run: State[dict[int, int]]
    until: State[dict[int, int]]
    order: State[dict[int, int]]
    left: State[dict[int, int]]
    submitted_until: State[int]
    submitters: State[int]  # 1 while the submitter lives, 0 once it died
    alive: State[dict[int, bool]]
    working: State[dict[int, dict[int, int]]]
    submitted: Ghost[frozenset[int]]
    outcome_run: Ghost[dict[int, int]]

    def tick(self) -> Annotated[None, Action(lambda s: prime(s.now) == s.now + 1)]: ...

    # The submitter.

    def submit(
        self, t: int
    ) -> Annotated[
        None,
        Requires(lambda s, t: t in ids(s.tasks) and s.submitters == 1 and t not in s.submitted),
        Action(
            lambda s, t: (
                prime(s.state) == {**s.state, t: "pending"}
                and prime(s.order) == {**s.order, t: len(s.submitted) + 1}
                and prime(s.submitted_until) == s.now + s.ttl
                and prime(s.submitted) == s.submitted | {t}
            )
        ),
    ]: ...

    def attend(
        self,
    ) -> Annotated[
        None,
        Requires(lambda s: s.submitters == 1),
        Action(lambda s: prime(s.submitted_until) == s.now + s.ttl),
    ]: ...

    def cancel(
        self, t: int
    ) -> Annotated[
        None,
        Requires(lambda s, t: t in ids(s.tasks) and s.submitters == 1 and may_cancel(s.state[t], s.run[t])),
        Action(lambda s, t: prime(s.state) == {**s.state, t: "cancelled"}),
    ]: ...

    def forget(
        self, t: int
    ) -> Annotated[
        None,
        Requires(lambda s, t: t in ids(s.tasks) and s.submitters == 1 and final(s.state[t])),
        Action(lambda s, t: prime(s.state) == {**s.state, t: "none"}),
    ]: ...

    def submitter_dies(
        self,
    ) -> Annotated[None, Requires(lambda s: s.submitters == 1), Action(lambda s: prime(s.submitters) == 0)]: ...

    # The workers.

    def claim(
        self, i: int, t: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i, t: (
                i in ids(s.workers)
                and t in ids(s.tasks)
                and s.alive[i]
                and s.working[i][t] == 0
                and oldest_pending(s.state, s.order, t)
            )
        ),
        Action(
            lambda s, i, t: (
                prime(s.state) == {**s.state, t: "running"}
                and prime(s.run) == {**s.run, t: s.run[t] + 1}
                and prime(s.until) == {**s.until, t: s.now + s.ttl}
                and prime(s.working) == {**s.working, i: {**s.working[i], t: s.run[t] + 1}}
            )
        ),
    ]: ...

    def renew(
        self, i: int, t: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, i, t: (
                i in ids(s.workers)
                and t in ids(s.tasks)
                and s.alive[i]
                and s.working[i][t] != 0
                and may_renew(s.state[t], s.run[t], s.working[i][t], s.until[t], s.now)
            )
        ),
        Action(lambda s, i, t: prime(s.until) == {**s.until, t: s.now + s.ttl}),
    ]: ...

    def finish(
        self, i: int, t: int
    ) -> Annotated[
        None,
        Requires(lambda s, i, t: i in ids(s.workers) and t in ids(s.tasks) and s.alive[i] and s.working[i][t] != 0),
        Action(
            lambda s, i, t: (
                prime(s.working) == {**s.working, i: {**s.working[i], t: 0}}
                and prime(s.state)
                == ({**s.state, t: "done"} if may_finish(s.state[t], s.run[t], s.working[i][t]) else s.state)
                and prime(s.outcome_run)
                == (
                    {**s.outcome_run, t: s.working[i][t]}
                    if may_finish(s.state[t], s.run[t], s.working[i][t])
                    else s.outcome_run
                )
            )
        ),
    ]: ...

    def crash(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in ids(s.workers) and s.alive[i]),
        Action(
            lambda s, i: (
                prime(s.alive) == {**s.alive, i: False}
                and prime(s.working) == {**s.working, i: {t: 0 for t in ids(s.tasks)}}
            )
        ),
    ]: ...

    def restart(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in ids(s.workers) and not s.alive[i]),
        Action(lambda s, i: prime(s.alive) == {**s.alive, i: True}),
    ]: ...

    # Any node's write that settles the tasks: a claim, a renewal or a finish does it too.

    def lapse(
        self,
    ) -> Annotated[
        None,
        Action(
            lambda s: (
                prime(s.state)
                == {t: after_lapse(s.state[t], s.until[t], s.submitted_until, s.now, s.left[t]) for t in ids(s.tasks)}
                and prime(s.left)
                == {
                    t: (
                        s.left[t] - 1
                        if s.state[t] == "running"
                        and after_lapse(s.state[t], s.until[t], s.submitted_until, s.now, s.left[t]) == "pending"
                        else s.left[t]
                    )
                    for t in ids(s.tasks)
                }
            )
        ),
    ]: ...


# A semaphore's leases, a lock's when ``value`` is 1: ``clients`` each with one permit. ``holders`` is the
# record, client -> until (0: none); ``tokens`` the fencing token of each grant; ``believes`` the token a client
# believes it holds, which lags the record: a client learns it lost its lease only when a renewal fails. A client
# that believes it holds a lease it lost is what fencing tokens are for: a resource that refuses tokens lower than
# the highest it has seen refuses that client's writes once the next holder's token has reached it.


@spec(
    init=Init(
        lambda s: (
            s.now == 0
            and s.fence == 0
            and s.holders == {c: 0 for c in ids(s.clients)}
            and s.tokens == {c: 0 for c in ids(s.clients)}
            and s.believes == {c: 0 for c in ids(s.clients)}
        )
    ),
    # At no time do more clients hold a lease than there are permits.
    exclusion=Invariant(lambda s: sum(1 for c in ids(s.clients) if lease_held(s.holders[c], s.now)) <= s.value),
    # Each grant has a token of its own, higher than every one before.
    tokens_unique=Invariant(
        lambda s: all(
            implies(a != b and s.tokens[a] != 0, s.tokens[a] != s.tokens[b]) and s.tokens[a] <= s.fence
            for a in ids(s.clients)
            for b in ids(s.clients)
        )
    ),
    # Tokens only grow: a later grant's token is higher than every earlier one's.
    tokens_grow=ActionInvariant(lambda s: prime(s.fence) >= s.fence),
)
class LeaseSpec(Protocol):
    clients: Constant[int]
    value: Constant[int]
    ttl: Constant[int]
    now: State[int]
    fence: State[int]
    holders: State[dict[int, int]]
    tokens: State[dict[int, int]]
    believes: State[dict[int, int]]

    def tick(self) -> Annotated[None, Action(lambda s: prime(s.now) == s.now + 1)]: ...

    def acquire(
        self, c: int
    ) -> Annotated[
        None,
        Requires(
            lambda s, c: (
                c in ids(s.clients)
                and s.believes[c] == 0
                and may_grant(sum(1 for d in ids(s.clients) if lease_held(s.holders[d], s.now)), s.value)
            )
        ),
        Action(
            lambda s, c: (
                prime(s.fence) == s.fence + 1
                and prime(s.holders) == {**s.holders, c: s.now + s.ttl}
                and prime(s.tokens) == {**s.tokens, c: s.fence + 1}
                and prime(s.believes) == {**s.believes, c: s.fence + 1}
            )
        ),
    ]: ...

    def renew(
        self, c: int
    ) -> Annotated[
        None,
        Requires(lambda s, c: c in ids(s.clients) and s.believes[c] != 0 and lease_held(s.holders[c], s.now)),
        Action(lambda s, c: prime(s.holders) == {**s.holders, c: s.now + s.ttl}),
    ]: ...

    def learn_lapsed(
        self, c: int
    ) -> Annotated[
        None,
        Requires(lambda s, c: c in ids(s.clients) and s.believes[c] != 0 and not lease_held(s.holders[c], s.now)),
        Action(lambda s, c: prime(s.believes) == {**s.believes, c: 0}),
    ]: ...

    def release(
        self, c: int
    ) -> Annotated[
        None,
        Requires(lambda s, c: c in ids(s.clients) and s.believes[c] != 0),
        Action(lambda s, c: prime(s.holders) == {**s.holders, c: 0} and prime(s.believes) == {**s.believes, c: 0}),
    ]: ...


# A condition: ``waiters`` threads, on any nodes, each waiting or not. ``waiting`` and ``woken`` hold each waiter's
# lease, -1 when it has none there; ``order`` when it took its place. A waiter's pause is steps of it that do not
# come: its lease lapses, and the record drops it. Ghost ``lost`` counts wakes that vanished while a live waiter
# could have taken them: a notify that wakes no one who waits.


def rank(waiting: dict[int, int], order: dict[int, int], now: int, w: int) -> int:
    """How many live waiters took their place before ``w``."""
    return sum(1 for u in sorted(waiting) if waiting[u] != -1 and lease_held(waiting[u], now) and order[u] < order[w])


def live(waiting: dict[int, int], now: int, w: int) -> bool:
    return waiting[w] != -1 and lease_held(waiting[w], now)


def live_count(waiting: dict[int, int], now: int) -> int:
    return sum(1 for u in sorted(waiting) if live(waiting, now, u))


def lapsed_count(woken: dict[int, int], now: int) -> int:
    return sum(1 for u in sorted(woken) if woken[u] != -1 and not lease_held(woken[u], now))


def chosen(waiting: dict[int, int], order: dict[int, int], now: int, w: int, n: int) -> bool:
    """Whether ``notify(n)`` wakes ``w``: live, and among the ``n`` that took their places first; all if n < 0."""
    return live(waiting, now, w) and (n < 0 or rank(waiting, order, now, w) < n)


def heir(waiting: dict[int, int], woken: dict[int, int], order: dict[int, int], now: int, w: int) -> bool:
    """Whether ``w`` takes the wake of a woken waiter that lapsed."""
    return live(waiting, now, w) and rank(waiting, order, now, w) < handed_on(
        lapsed_count(woken, now), live_count(waiting, now)
    )


@spec(
    init=Init(
        lambda s: (
            s.now == 0
            and s.waiting == {w: -1 for w in ids(s.waiters)}
            and s.woken == {w: -1 for w in ids(s.waiters)}
            and s.order == {w: 0 for w in ids(s.waiters)}
            and s.next_order == 1
            and s.active == {w: False for w in ids(s.waiters)}
            and s.lost == 0
        )
    ),
    # A waiter is waiting or woken, never both.
    one_place=Invariant(lambda s: all(s.waiting[w] == -1 or s.woken[w] == -1 for w in ids(s.waiters))),
    # Every wake reaches a waiter that waits, as long as one does.
    no_lost_wakeup=Invariant(lambda s: s.lost == 0),
    # A wake goes to a waiter whose lease holds.
    woken_live=ActionInvariant(
        lambda s: all(
            implies(s.woken[w] == -1 and prime(s.woken[w]) != -1, lease_held(prime(s.woken[w]), s.now))
            for w in ids(s.waiters)
        )
    ),
)
class ConditionSpec(Protocol):
    waiters: Constant[int]
    ttl: Constant[int]
    now: State[int]
    waiting: State[dict[int, int]]
    woken: State[dict[int, int]]
    order: State[dict[int, int]]
    next_order: State[int]
    active: State[dict[int, bool]]
    lost: Ghost[int]

    def tick(self) -> Annotated[None, Action(lambda s: prime(s.now) == s.now + 1)]: ...

    def enter(
        self, w: int
    ) -> Annotated[
        None,
        Requires(lambda s, w: w in ids(s.waiters) and not s.active[w]),
        Action(
            lambda s, w: (
                prime(s.active) == {**s.active, w: True}
                and prime(s.waiting) == {**s.waiting, w: s.now + s.ttl}
                and prime(s.order) == {**s.order, w: s.next_order}
                and prime(s.next_order) == s.next_order + 1
            )
        ),
    ]: ...

    def renew(
        self, w: int
    ) -> Annotated[
        None,
        Requires(lambda s, w: w in ids(s.waiters) and s.active[w]),
        Action(
            lambda s, w: (
                prime(s.woken) == ({**s.woken, w: s.now + s.ttl} if s.woken[w] != -1 else s.woken)
                and prime(s.waiting) == (s.waiting if s.woken[w] != -1 else {**s.waiting, w: s.now + s.ttl})
                and prime(s.order)
                == ({**s.order, w: s.next_order} if s.woken[w] == -1 and s.waiting[w] == -1 else s.order)
                and prime(s.next_order)
                == (s.next_order + 1 if s.woken[w] == -1 and s.waiting[w] == -1 else s.next_order)
            )
        ),
    ]: ...

    def leave(
        self, w: int
    ) -> Annotated[
        None,
        Requires(lambda s, w: w in ids(s.waiters) and s.active[w]),
        Action(
            lambda s, w: (
                prime(s.active) == {**s.active, w: False}
                and prime(s.waiting) == {**s.waiting, w: -1}
                and prime(s.woken) == {**s.woken, w: -1}
            )
        ),
    ]: ...

    def notify(
        self, n: int
    ) -> Annotated[
        None,
        Requires(lambda s, n: n == -1 or n == 1 or n == 2),
        Action(
            lambda s, n: (
                prime(s.woken)
                == {
                    w: (s.waiting[w] if chosen(s.waiting, s.order, s.now, w, n) else s.woken[w]) for w in ids(s.waiters)
                }
                and prime(s.waiting)
                == {w: (-1 if chosen(s.waiting, s.order, s.now, w, n) else s.waiting[w]) for w in ids(s.waiters)}
            )
        ),
    ]: ...

    # What every transaction on the condition does first: drop the leases that lapsed.

    def prune(
        self,
    ) -> Annotated[
        None,
        Action(
            lambda s: (
                prime(s.woken)
                == {
                    w: (
                        s.waiting[w]
                        if heir(s.waiting, s.woken, s.order, s.now, w)
                        else (-1 if s.woken[w] != -1 and not lease_held(s.woken[w], s.now) else s.woken[w])
                    )
                    for w in ids(s.waiters)
                }
                and prime(s.waiting)
                == {
                    w: (
                        -1
                        if heir(s.waiting, s.woken, s.order, s.now, w) or not live(s.waiting, s.now, w)
                        else s.waiting[w]
                    )
                    for w in ids(s.waiters)
                }
                and prime(s.lost)
                == s.lost
                + min(lapsed_count(s.woken, s.now), live_count(s.waiting, s.now))
                - handed_on(lapsed_count(s.woken, s.now), live_count(s.waiting, s.now))
            )
        ),
    ]: ...


# Jobs on a schedule: each job's record names the node that runs it and when it is next due. A node reads its own
# copy, which lags the record, decides a run is due, and claims it in the log: the claim takes the run only if the
# record still names the node and still holds that due time, so of the nodes that believe a run theirs, one takes
# it, once. It sets the job next due at a later time, or removes it if it never is again.


def may_claim(node: int, due: int, mine: int, believed_due: int, ends: bool, following: int) -> bool:
    """Whether node ``mine``, which believes the job due at ``believed_due``, takes that run: the record names it and
    holds that time still, and the job is next due later, or never (``ends``), so no time comes round again."""
    return node == mine and due == believed_due and (ends or following > believed_due)


# ``nodes`` nodes and ``jobs`` jobs. The record: ``node`` and ``due`` of each job, due 0 once it is gone. Each node's
# copy: ``sees_node`` and ``sees_due``, of each job, as it last read them. The leader gives a job to any node at any
# time, as it may judge a node dead that is not. Ghost ``ran`` holds the due times of each job's runs, in order of
# their claims, and ``runner`` the node of each job's last run.


@spec(
    init=Init(
        lambda s: (
            s.now == 0
            and s.node == {j: 1 for j in ids(s.jobs)}
            and s.due == {j: 1 for j in ids(s.jobs)}
            and s.sees_node == {i: {j: 1 for j in ids(s.jobs)} for i in ids(s.nodes)}
            and s.sees_due == {i: {j: 1 for j in ids(s.jobs)} for i in ids(s.nodes)}
            and s.ran == {j: () for j in ids(s.jobs)}
            and s.runner == {j: 0 for j in ids(s.jobs)}
        )
    ),
    # Each due time of a job runs at most once, and the runs come in the order of their times.
    each_run_once=Invariant(
        lambda s: all(s.ran[j][k] < s.ran[j][k + 1] for j in ids(s.jobs) for k in range(len(s.ran[j]) - 1))
    ),
    # No run comes before its time.
    never_early=Invariant(lambda s: all(t <= s.now for j in ids(s.jobs) for t in s.ran[j])),
    # A run is taken by the node the record names, whatever any node believes.
    run_by_its_node=ActionInvariant(
        lambda s: all(
            implies(len(prime(s.ran[j])) > len(s.ran[j]), prime(s.runner[j]) == s.node[j]) for j in ids(s.jobs)
        )
    ),
    # A job is due later and later, until it is gone, for good.
    due_only_grows=ActionInvariant(
        lambda s: all(
            (s.due[j] == 0 and prime(s.due[j]) == 0)
            or (s.due[j] != 0 and (prime(s.due[j]) >= s.due[j] or prime(s.due[j]) == 0))
            for j in ids(s.jobs)
        )
    ),
)
class ScheduleSpec(Protocol):
    nodes: Constant[int]
    jobs: Constant[int]
    now: State[int]
    node: State[dict[int, int]]
    due: State[dict[int, int]]
    sees_node: State[dict[int, dict[int, int]]]
    sees_due: State[dict[int, dict[int, int]]]
    ran: Ghost[dict[int, tuple[int, ...]]]
    runner: Ghost[dict[int, int]]

    def tick(self) -> Annotated[None, Action(lambda s: prime(s.now) == s.now + 1)]: ...

    def give(
        self, j: int, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, j, i: j in ids(s.jobs) and i in ids(s.nodes) and s.due[j] != 0),
        Action(lambda s, j, i: prime(s.node) == {**s.node, j: i}),
    ]: ...

    def read(
        self, i: int
    ) -> Annotated[
        None,
        Requires(lambda s, i: i in ids(s.nodes)),
        Action(
            lambda s, i: (
                prime(s.sees_node) == {**s.sees_node, i: dict(s.node)}
                and prime(s.sees_due) == {**s.sees_due, i: dict(s.due)}
            )
        ),
    ]: ...

    def remove(
        self, j: int
    ) -> Annotated[
        None,
        Requires(lambda s, j: j in ids(s.jobs) and s.due[j] != 0),
        Action(lambda s, j: prime(s.due) == {**s.due, j: 0}),
    ]: ...

    def claim(
        self, i: int, j: int, following: int
    ) -> Annotated[
        None,
        # Node i believes the job its own and due: it computes the next time, on its own clock, and claims.
        Requires(
            lambda s, i, j, following: (
                i in ids(s.nodes)
                and j in ids(s.jobs)
                and s.sees_node[i][j] == i
                and s.sees_due[i][j] != 0
                and s.sees_due[i][j] <= s.now
            )
        ),
        Action(
            lambda s, i, j, following: (
                prime(s.due)
                == (
                    {**s.due, j: following}
                    if may_claim(s.node[j], s.due[j], i, s.sees_due[i][j], following == 0, following)
                    else s.due
                )
                and prime(s.ran)
                == (
                    {**s.ran, j: (*s.ran[j], s.sees_due[i][j])}
                    if may_claim(s.node[j], s.due[j], i, s.sees_due[i][j], following == 0, following)
                    else s.ran
                )
                and prime(s.runner)
                == (
                    {**s.runner, j: i}
                    if may_claim(s.node[j], s.due[j], i, s.sees_due[i][j], following == 0, following)
                    else s.runner
                )
            )
        ),
    ]: ...


# Writes: a node numbers its writes, from 0 at each start, and sends the leader copies of each until it hears it
# applied, or gives up. Copies arrive late, twice or never, and each that arrives is appended. Each says, as ``low``,
# the lowest number its writer waited for as it wrote it: below that, the writer had heard every write applied, or
# given up on it. Every node keeps, for each writer, a floor, the highest ``low`` applied, and the numbers applied at or
# above it, and applies a copy only if it is neither below the floor nor applied: each write once, however late its
# copies come, in rows as few as the writes in flight.


def stale(seq: int, floor: int, applied: bool) -> bool:
    """Whether a copy of write ``seq`` is not applied: it is below its writer's floor, or applied already."""
    return seq < floor or applied


Copy = tuple[int, ...]  # a copy of a write on its way: (its number, its low)


# One writer, of ``writes`` writes. It: ``issued`` writes so far, ``waiting`` for those it has not heard of or given up
# on. The network: ``copies``, each of which may be taken any number of times, or never. Each node: the ``floor`` and
# the numbers applied at or above it, ``rows``. Ghost ``count``: how many times each write was applied.


@spec(
    init=Init(
        lambda s: (
            s.issued == 0
            and s.waiting == frozenset()
            and s.copies == ()
            and s.floor == 0
            and s.rows == frozenset()
            and s.count == {w: 0 for w in range(s.writes)}
        )
    ),
    # Each write is applied at most once, however late or often its copies come.
    applied_at_most_once=Invariant(lambda s: all(s.count[w] <= 1 for w in range(s.writes))),
    # No write its writer waits for is below the floor, where its copies would be turned away unapplied.
    waiting_above_the_floor=Invariant(lambda s: all(w >= s.floor for w in s.waiting)),
    # A row for each write applied at or above the floor, and none else: as few as the writes in flight.
    rows_above_the_floor=Invariant(
        lambda s: all((w in s.rows) == (w >= s.floor and s.count[w] == 1) for w in range(s.writes))
    ),
)
class WriteSpec(Protocol):
    writes: Constant[int]
    issued: State[int]
    waiting: State[frozenset[int]]
    copies: State[tuple[Copy, ...]]
    floor: State[int]
    rows: State[frozenset[int]]
    count: Ghost[dict[int, int]]

    def write(
        self,
    ) -> Annotated[
        None,
        Requires(lambda s: s.issued < s.writes),
        Action(
            lambda s: (
                prime(s.issued) == s.issued + 1
                and prime(s.waiting) == s.waiting | {s.issued}
                and prime(s.copies) == (*s.copies, (s.issued, min(s.waiting | {s.issued})))
            )
        ),
    ]: ...

    def give_up(
        self, w: int
    ) -> Annotated[
        None,
        # Heard applied, or timed out: it waits no more, and its copies may still come.
        Requires(lambda s, w: w in s.waiting),
        Action(lambda s, w: prime(s.waiting) == s.waiting - {w}),
    ]: ...

    def apply(
        self, k: int
    ) -> Annotated[
        None,
        Requires(lambda s, k: 0 <= k < len(s.copies)),
        Action(
            lambda s, k: (
                (prime(s.count) == s.count and prime(s.floor) == s.floor and prime(s.rows) == s.rows)
                if stale(s.copies[k][0], s.floor, s.copies[k][0] in s.rows)
                else (
                    prime(s.count) == {**s.count, s.copies[k][0]: s.count[s.copies[k][0]] + 1}
                    and prime(s.floor) == max(s.floor, s.copies[k][1])
                    and prime(s.rows)
                    == frozenset(w for w in s.rows | {s.copies[k][0]} if w >= max(s.floor, s.copies[k][1]))
                )
            )
        ),
    ]: ...


# Snapshots, sent in chunks: a leader sends a follower a file from an offset, and the follower appends a chunk only at
# the end of what it has, answering how much it has; the leader goes on from there. Chunks and answers come late,
# twice or never, and a leader may drop a transfer and start another, of another file. Two files may be of the same
# index and size and still differ, so a file goes by a name of its own: a chunk of another name is never appended.


def chunk_at(offset: int, received: int, same: bool) -> int:
    """Where a chunk at ``offset`` goes in the file a follower receives, ``received`` bytes of it so far, if it is of
    that file (``same``); a chunk at 0 of another starts that one. -1: nowhere, and the follower says what it has."""
    if not same:
        return 0 if offset == 0 else -1
    return offset if offset == received else -1


Chunk = tuple[int, ...]  # (file, offset), and an answer (file, received)


# Files 1 .. ``files``, each of ``size`` chunks. The leader: ``sending``, 0 for none, from ``offset``. The follower:
# ``incoming``, 0 for none, and ``got``, the chunks it has, in order, each (file, offset). Ghost ``installed``: the last
# file it installed, as ``got`` was then.


@spec(
    init=Init(
        lambda s: (
            s.sending == 0
            and s.offset == 0
            and s.chunks == frozenset()
            and s.acks == frozenset()
            and s.incoming == 0
            and s.got == ()
            and s.installed == ()
        )
    ),
    # What a follower has of a file is that file, chunk for chunk, each in its place: never two spliced.
    one_file_received=Invariant(lambda s: all(s.got[k] == (s.incoming, k) for k in range(len(s.got)))),
    # A follower installs a whole file, and only one.
    one_whole_file_installed=Invariant(
        lambda s: (
            s.installed == ()
            or (len(s.installed) == s.size and all(s.installed[k] == (s.installed[0][0], k) for k in range(s.size)))
        )
    ),
)
class SnapshotSpec(Protocol):
    files: Constant[int]
    size: Constant[int]
    sending: State[int]
    offset: State[int]
    chunks: State[frozenset[Chunk]]
    acks: State[frozenset[Chunk]]
    incoming: State[int]
    got: State[tuple[Chunk, ...]]
    installed: Ghost[tuple[Chunk, ...]]

    def start(
        self, f: int
    ) -> Annotated[
        None,
        # A new transfer, of a file made anew, dropping the one under way.
        Requires(lambda s, f: 1 <= f <= s.files and f != s.sending),
        Action(lambda s, f: prime(s.sending) == f and prime(s.offset) == 0),
    ]: ...

    def send(
        self,
    ) -> Annotated[
        None,
        Requires(lambda s: s.sending != 0 and s.offset < s.size),
        Action(lambda s: prime(s.chunks) == s.chunks | {(s.sending, s.offset)}),
    ]: ...

    def receive_chunk(
        self, f: int, o: int
    ) -> Annotated[
        None,
        Requires(lambda s, f, o: (f, o) in s.chunks),
        Action(
            lambda s, f, o: (
                (
                    prime(s.acks) == s.acks | {(f, len(s.got) if s.incoming == f else 0)}
                    and prime(s.incoming) == s.incoming
                    and prime(s.got) == s.got
                    and prime(s.installed) == s.installed
                )
                if chunk_at(o, len(s.got), s.incoming == f) == -1
                else (
                    (
                        prime(s.installed) == (*(s.got if s.incoming == f else ()), (f, o))
                        and prime(s.incoming) == 0
                        and prime(s.got) == ()
                        and prime(s.acks) == s.acks | {(f, s.size)}
                    )
                    if chunk_at(o, len(s.got), s.incoming == f) + 1 == s.size
                    else (
                        prime(s.incoming) == f
                        and prime(s.got) == (*(s.got if s.incoming == f else ()), (f, o))
                        and prime(s.installed) == s.installed
                        and prime(s.acks) == s.acks | {(f, chunk_at(o, len(s.got), s.incoming == f) + 1)}
                    )
                )
            )
        ),
    ]: ...

    def receive_ack(
        self, f: int, r: int
    ) -> Annotated[
        None,
        Requires(lambda s, f, r: (f, r) in s.acks and f == s.sending),
        Action(lambda s, f, r: prime(s.offset) == min(r, s.size)),
    ]: ...


# Barriers: each party joins the current generation; the last to arrive releases it, and the next begins. A party
# that gives up breaks it, and a reset ends it, as a release does, unreleased. A party wakes late, perhaps after its
# generation ended, and decides by the record how it ended: the record keeps the generations ended by the last
# ``history`` resets, and a party whose generation is older than all of those cannot tell, and does not go on.


def barrier_broke(generation: int, broken: bool, reset: tuple[int, ...], history: int, g: int) -> bool:
    """Whether generation ``g`` of a barrier now at ``generation`` ended without releasing its parties, or may have:
    broken, reset, or reset so long ago that the resets the barrier keeps do not reach back to it."""
    return (generation == g and broken) or g in reset or (len(reset) == history and reset[0] > g)


def remembered(reset: tuple[int, ...], g: int, history: int) -> tuple[int, ...]:
    """The resets a barrier keeps once generation ``g`` is reset too: the last ``history``."""
    every = (*reset, g)
    return tuple(every[k] for k in range(max(0, len(every) - history), len(every)))


Arrival = tuple[int, ...]  # (party, generation)


# Parties 1 .. ``parties``, each idle, ``at`` -1, or waiting in generation ``at``. The record: ``generation``,
# ``arrived`` in it, ``broken``, and ``reset``. Ghosts: ``released``, the generations all parties arrived in, and
# each arrival's outcome, ``passed`` or ``raised``.


@spec(
    init=Init(
        lambda s: (
            s.generation == 0
            and s.arrived == 0
            and s.broken == False  # noqa: E712
            and s.reset == ()
            and s.at == {p: -1 for p in ids(s.parties)}
            and s.released == frozenset()
            and s.passed == frozenset()
            and s.raised == frozenset()
        )
    ),
    # A party goes on only from a generation all parties arrived in: never from one broken or reset.
    passes_only_a_release=Invariant(lambda s: all(a[1] in s.released for a in s.passed)),
    # A party of a released generation is told it broke only if it woke past the resets the barrier keeps.
    raises_on_a_release_only_when_it_cannot_tell=Invariant(
        lambda s: all(implies(a[1] in s.released, len(s.reset) == s.history and s.reset[0] > a[1]) for a in s.raised)
    ),
)
class BarrierSpec(Protocol):
    parties: Constant[int]
    history: Constant[int]
    generation: State[int]
    arrived: State[int]
    broken: State[bool]
    reset: State[tuple[int, ...]]
    at: State[dict[int, int]]
    released: Ghost[frozenset[int]]
    passed: Ghost[frozenset[Arrival]]
    raised: Ghost[frozenset[Arrival]]

    def arrive(
        self, p: int
    ) -> Annotated[
        None,
        Requires(lambda s, p: p in ids(s.parties) and s.at[p] == -1 and not s.broken),
        Action(
            lambda s, p: (
                (
                    prime(s.generation) == s.generation + 1
                    and prime(s.arrived) == 0
                    and prime(s.released) == s.released | {s.generation}
                    and prime(s.passed) == s.passed | {(p, s.generation)}
                    and prime(s.at) == s.at
                )
                if s.arrived + 1 == s.parties
                else (
                    prime(s.generation) == s.generation
                    and prime(s.arrived) == s.arrived + 1
                    and prime(s.released) == s.released
                    and prime(s.passed) == s.passed
                    and prime(s.at) == {**s.at, p: s.generation}
                )
            )
        ),
    ]: ...

    def give_up(
        self, p: int
    ) -> Annotated[
        None,
        # Its timeout: it breaks its generation, if that is still the barrier's.
        Requires(lambda s, p: p in ids(s.parties) and s.at[p] != -1),
        Action(lambda s, p: prime(s.broken) == (s.broken or s.generation == s.at[p])),
    ]: ...

    def wake(
        self, p: int
    ) -> Annotated[
        None,
        Requires(lambda s, p: p in ids(s.parties) and s.at[p] != -1 and (s.generation != s.at[p] or s.broken)),
        Action(
            lambda s, p: (
                prime(s.at) == {**s.at, p: -1}
                and (
                    (prime(s.raised) == s.raised | {(p, s.at[p])} and prime(s.passed) == s.passed)
                    if barrier_broke(s.generation, s.broken, s.reset, s.history, s.at[p])
                    else (prime(s.passed) == s.passed | {(p, s.at[p])} and prime(s.raised) == s.raised)
                )
            )
        ),
    ]: ...

    def abort(self) -> Annotated[None, Action(lambda s: prime(s.broken) == True)]: ...  # noqa: E712

    def reset_barrier(
        self,
    ) -> Annotated[
        None,
        Action(
            lambda s: (
                (
                    (
                        prime(s.reset) == remembered(s.reset, s.generation, s.history)
                        and prime(s.generation) == s.generation + 1
                    )
                    if s.arrived > 0 or s.broken
                    else (prime(s.reset) == s.reset and prime(s.generation) == s.generation)
                )
                and prime(s.arrived) == 0
                and prime(s.broken) == False  # noqa: E712
            )
        ),
    ]: ...
