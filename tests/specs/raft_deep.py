"""A larger model of clusterio.spec.RaftSpec: ``make spec-deep``, minutes with 4 workers."""

from temporal_typing import Model

from clusterio.spec import RaftSpec

two_servers_three_terms = Model(
    RaftSpec,
    constants={"n": 2, "values": frozenset({1})},
    domains={int: range(0, 10)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 3 and len(s.log[i]) <= 2 for i in (1, 2)) and len(s.messages) <= 10
    ),
    check_deadlock=False,
)
