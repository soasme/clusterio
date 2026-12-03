"""Models of clusterio.raft.Node, the node that runs, for Tanny: ``make spec``.

A node receives every message the domains give, in every state, in any
order, and its bodies must keep every clause of ``Node``. The messages are
the well-formed ones each action ``Requires``: what a leader sends.
"""

from temporal_typing import Model

from clusterio.raft import Node, Terms, Values

of_three = Model(
    Node,
    constants={"id": "a", "peers": ("b", "c")},
    domains={
        str: ("b", "c"),
        int: range(0, 3),
        Terms: ([], [1], [2], [1, 1], [1, 2]),
        Values: ([], ["x"], ["x", "y"]),
    },
    # Without a snapshot: of_two_compacting checks compact and receive_snapshot, which here would only cost time.
    actions=[
        "timeout",
        "propose",
        "heartbeat",
        "step_down",
        "receive_request_vote",
        "receive_vote",
        "receive_append_entries",
        "receive_appended",
    ],
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 3 and s.base_index == 0,
    check_deadlock=False,
)

# Compaction and snapshots, where a node of three would take too long: a node of two, its log short.
of_two_compacting = Model(
    Node,
    constants={"id": "a", "peers": ("b",)},
    domains={
        str: ("b",),
        int: range(0, 3),
        Terms: ([], [1], [2], [1, 2]),
        Values: ([], ["x"], ["x", "y"]),
    },
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 2 and s.base_index <= 2,
    check_deadlock=False,
)

alone = Model(
    Node,
    constants={"id": "a", "peers": ()},
    domains={str: ("a",), int: range(0, 3), Terms: ([],), Values: ([], ["x"])},
    state_constraint=lambda s: s.term <= 3 and len(s.terms) <= 4 and s.base_index <= 2,
    check_deadlock=False,
)
