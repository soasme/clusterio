"""Models of clusterio.raft.RaftSpec, a whole cluster, for Tanny: ``make spec``.

Two servers, up to term 3, logs of up to 2 entries, up to 8 messages.
``raft_deep.py`` holds larger models.
"""

from temporal_typing import Model

from clusterio.raft import RaftSpec

two_servers = Model(
    RaftSpec,
    constants={"n": 2, "values": frozenset({1})},
    domains={int: range(0, 8)},
    state_constraint=lambda s: (
        all(s.current_term[i] <= 3 and len(s.log[i]) <= 2 for i in (1, 2)) and len(s.network) <= 8
    ),
    check_deadlock=False,
)
