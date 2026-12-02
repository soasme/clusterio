"""Models of clusterio.spec.RaftSpec for Tanny: ``make spec``."""

from temporal_typing import Model

from clusterio.spec import RaftSpec

two_servers = Model(
    RaftSpec,
    constants={"n": 2, "values": frozenset({1})},
    domains={int: range(0, 16)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 2 and len(s.log[i]) <= 1 for i in (1, 2)) and len(s.messages) <= 6
    ),
    check_deadlock=False,
)
