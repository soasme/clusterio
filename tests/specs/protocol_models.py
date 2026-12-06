"""Models of the protocols of clusterio.protocols, for Tanny: ``make spec``.

Each is small enough for CI: seconds, not minutes.
"""

from temporal_typing import Model

from clusterio.protocols import BarrierSpec, ConditionSpec, LeaseSpec, ScheduleSpec, SnapshotSpec, TaskSpec, WriteSpec

# An executor: two workers, two tasks, leases of two ticks, over five ticks. Workers die, come back and pause (a
# worker whose steps do not come); the submitter dies; leases lapse while their holder still runs.
tasks = Model(
    TaskSpec,
    constants={"workers": 2, "tasks": 2, "ttl": 2, "retries": 0},
    domains={int: range(0, 4)},
    state_constraint=lambda s: s.now <= 5,
    check_deadlock=False,
)

# A lock of three clients, leases of two ticks, over five: clients pause past their lease, and believe they hold
# it after another has taken it.
lock = Model(
    LeaseSpec,
    constants={"clients": 3, "value": 1, "ttl": 2},
    domains={int: range(0, 4)},
    state_constraint=lambda s: s.now <= 5 and s.fence <= 4,
    check_deadlock=False,
)

# A semaphore of two permits among three clients.
semaphore = Model(
    LeaseSpec,
    constants={"clients": 3, "value": 2, "ttl": 2},
    domains={int: range(0, 4)},
    state_constraint=lambda s: s.now <= 4 and s.fence <= 4,
    check_deadlock=False,
)

# A condition of three waiters, leases of two ticks, over four: waiters pause past their lease, before and after
# they are woken.
condition = Model(
    ConditionSpec,
    constants={"waiters": 3, "ttl": 2},
    domains={int: range(-1, 4)},
    state_constraint=lambda s: s.now <= 4 and s.next_order <= 6,
    check_deadlock=False,
)

# The same with a retry: a task whose node dies or pauses runs again, once, maybe while the first run goes on; only
# the latest run records its outcome. One task is enough to have two runs at once.
retried_tasks = Model(
    TaskSpec,
    constants={"workers": 2, "tasks": 1, "ttl": 2, "retries": 1},
    domains={int: range(0, 3)},
    state_constraint=lambda s: s.now <= 6,
    check_deadlock=False,
)

# A job of two nodes over five ticks: the leader gives it to either at any time, each node reads the record when it
# will, and claims on what it last read, with any time next due, or none.
jobs = Model(
    ScheduleSpec,
    constants={"nodes": 2, "jobs": 1},
    domains={int: range(0, 6)},
    state_constraint=lambda s: s.now <= 5,
    check_deadlock=False,
)

# A writer of four writes, whose copies come late, twice or never, while it waits and gives up in any order.
writes = Model(WriteSpec, constants={"writes": 4}, domains={int: range(0, 4)}, check_deadlock=False)

# A leader sends a follower files of three chunks, starts another at any time, and chunks and answers come late,
# twice or never.
snapshots = Model(
    SnapshotSpec,
    constants={"files": 2, "size": 3},
    domains={int: range(0, 4)},
    state_constraint=lambda s: len(s.got) <= s.size,  # as long as a file: a model with a bug may go on
    check_deadlock=False,
)

# A barrier of two parties that keeps one reset: parties arrive, give up, wake late, and anyone aborts or resets.
barrier = Model(
    BarrierSpec,
    constants={"parties": 2, "history": 1},
    domains={int: range(0, 5)},
    state_constraint=lambda s: s.generation <= 4,
    check_deadlock=False,
)
