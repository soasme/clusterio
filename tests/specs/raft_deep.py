"""Larger models of clusterio.raft.RaftSpec: ``make spec-deep``, minutes with 4 workers."""

from temporal_typing import Model

from clusterio.raft import RaftSpec

three_servers = Model(
    RaftSpec,
    constants={"n": 3, "first": 3, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 2 and len(s.log[i]) <= 1 for i in (1, 2, 3)) and len(s.network) <= 8
    ),
    check_deadlock=False,
)

two_servers_ten_messages = Model(
    RaftSpec,
    constants={"n": 2, "first": 2, "values": frozenset({1})},
    domains={int: range(0, 10)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 3 and len(s.log[i]) <= 2 for i in (1, 2)) and len(s.network) <= 10
    ),
    check_deadlock=False,
)
