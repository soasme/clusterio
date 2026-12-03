"""Models of clusterio.raft.Node, the node that runs, for Tanny: ``make spec``.

A node receives every message the domains give, in every state, in any
order, and its bodies must keep every clause of ``Node``. The messages are
the well-formed ones each action ``Requires``: what a leader sends.
"""

from temporal_typing import Model

from clusterio.raft import Configs, Members, Node, Terms, Values

# The actions of a node of a cluster whose members do not change, and that takes no snapshot.
STEADY = [
    "timeout",
    "propose",
    "heartbeat",
    "step_down",
    "receive_request_vote",
    "receive_vote",
    "receive_append_entries",
    "receive_appended",
]

of_three = Model(
    Node,
    constants={"id": "a", "members": ("a", "b", "c")},
    domains={
        str: ("b", "c"),
        int: range(0, 3),
        Terms: ([], [1], [2], [1, 1], [1, 2]),
        Values: ([], ["x"], ["x", "y"]),
        Configs: ([], [()], [(), ()]),
    },
    actions=STEADY,
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 3 and s.base_index == 0,
    check_deadlock=False,
)

# Compaction and snapshots, where a node of three would take too long: a node of two, its log short.
of_two_compacting = Model(
    Node,
    constants={"id": "a", "members": ("a", "b")},
    domains={
        str: ("b",),
        int: range(0, 3),
        Terms: ([], [1], [2], [1, 2]),
        Values: ([], ["x"], ["x", "y"]),
        Configs: ([], [()], [(), ()]),
        Members: (("a", "b"),),
    },
    actions=[*STEADY, "compact", "receive_snapshot"],
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 2 and s.base_index <= 2,
    check_deadlock=False,
)

# A member is added: a node of two that leads and adds "c", or follows a leader that did, or takes a snapshot
# that holds the change.
of_two_adding = Model(
    Node,
    constants={"id": "a", "members": ("a", "b")},
    domains={
        str: ("b", "c"),
        int: range(0, 3),
        Terms: ([], [1], [2]),
        Values: ([], ["x"]),
        Configs: ([], [()], [("a", "b", "c")]),
        Members: (("a", "b"), ("a", "b", "c")),
    },
    actions=[*STEADY, "add_member", "compact", "receive_snapshot"],
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 2 and s.base_index <= 1,
    check_deadlock=False,
)

# A node that joins: it has no configuration until a leader's entries or snapshot give it one with it.
joining = Model(
    Node,
    constants={"id": "c", "members": ()},
    domains={
        str: ("a",),
        int: range(0, 3),
        Terms: ([], [1], [2]),
        Values: ([], ["x"]),
        Configs: ([], [()], [("a", "c")]),
        Members: (("a",), ("a", "c")),
    },
    state_constraint=lambda s: s.term <= 2 and len(s.terms) <= 2 and s.base_index <= 1,
    check_deadlock=False,
)

alone = Model(
    Node,
    constants={"id": "a", "members": ("a",)},
    domains={str: ("a",), int: range(0, 3), Terms: ([],), Values: ([], ["x"]), Configs: ([],), Members: (("a",),)},
    state_constraint=lambda s: s.term <= 3 and len(s.terms) <= 4 and s.base_index <= 2,
    check_deadlock=False,
)
