"""Models of clusterio.raft.RaftSpec, a whole cluster, for Tanny: ``make spec``.

Two servers, up to term 3, logs of up to 2 entries, up to 8 messages; and a
cluster that grows from one server to three, adding one at a time.
``raft_deep.py`` holds larger models.
"""

from temporal_typing import Model

from clusterio.raft import RaftSpec

two_servers = Model(
    RaftSpec,
    constants={"n": 2, "first": 2, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 3 and len(s.log[i]) <= 2 for i in (1, 2)) and len(s.network) <= 8
    ),
    check_deadlock=False,
)

# Adding members: server 1 alone at first, which may add 2 and then 3, and the others receive the changes as
# entries, or in snapshots. The five properties hold as the cluster grows. These bounds do not show what the
# rules on changes prevent: with members only added, that takes five servers (majorities {2, 3} of a first
# configuration of three, and {1, 4, 5} of one with two more), past what this model can check.
growing = Model(
    RaftSpec,
    constants={"n": 3, "first": 1, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 2 and len(s.log[i]) <= 3 for i in (1, 2, 3)) and len(s.network) <= 6
    ),
    check_deadlock=False,
)

# Removing members: three servers, of which the leader may remove any, itself too, one at a time. A leader that
# removed itself counts the others only.
shrinking = Model(
    RaftSpec,
    constants={"n": 3, "first": 3, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 2 and len(s.log[i]) <= 3 for i in (1, 2, 3)) and len(s.network) <= 6
    ),
    check_deadlock=False,
)

# Of two, a leader removes itself, then stands again while the change is uncommitted, and leads on the other's vote
# alone: past what the bounds above reach, as it takes eight messages.
removing_the_leader = Model(
    RaftSpec,
    constants={"n": 2, "first": 2, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 2 and len(s.log[i]) <= 3 for i in (1, 2)) and len(s.network) <= 8
    ),
    check_deadlock=False,
)
