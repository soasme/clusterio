"""The linearizability checker, on histories whose answer is known."""

from __future__ import annotations

import random

from linearizable import UNKNOWN, Op, linearizable


def test_sequential_histories() -> None:
    assert linearizable([Op("write", 1, None, 0, 1), Op("read", None, 1, 2, 3)])
    assert not linearizable([Op("write", 1, None, 0, 1), Op("read", None, None, 2, 3)])
    assert linearizable([Op("read", None, None, 0, 1)])
    assert not linearizable([Op("read", None, 5, 0, 1)])


def test_a_read_concurrent_with_a_write_sees_either_value() -> None:
    write = Op("write", 1, None, 0, 10)
    assert linearizable([write, Op("read", None, None, 1, 2)])
    assert linearizable([write, Op("read", None, 1, 1, 2)])


def test_reads_cannot_go_back() -> None:
    history = [
        Op("write", 1, None, 0, 10),
        Op("read", None, 1, 1, 2),
        Op("read", None, None, 3, 4),  # after a read saw 1, the write has taken effect
    ]
    assert not linearizable(history)


def test_compare_and_set() -> None:
    assert linearizable([Op("cas", (None, 1), True, 0, 1), Op("read", None, 1, 2, 3)])
    assert not linearizable([Op("cas", (None, 1), False, 0, 1)])
    # Two swaps from the same value cannot both win.
    assert not linearizable([Op("cas", (None, 1), True, 0, 5), Op("cas", (None, 2), True, 0, 5)])
    assert linearizable([Op("cas", (None, 1), True, 0, 5), Op("cas", (None, 2), False, 0, 5)])


def test_an_operation_that_did_not_complete_may_or_may_not_take_effect() -> None:
    lost = Op("write", 1, None, 0)
    assert linearizable([lost, Op("read", None, None, 5, 6)])
    assert linearizable([lost, Op("read", None, 1, 5, 6)])
    assert not linearizable([lost, Op("read", None, 1, 5, 6), Op("read", None, None, 7, 8)])
    assert linearizable([Op("cas", (None, 1), UNKNOWN, 0), Op("read", None, 1, 5, 6)])


def test_against_brute_force_on_random_histories() -> None:
    """On small random histories, the search agrees with trying every order."""
    from itertools import permutations

    def brute(history: list[Op]) -> bool:
        must = [o for o in history if o.complete != float("inf")]
        maybe = [o for o in history if o.complete == float("inf")]
        for k in range(1 << len(maybe)):
            chosen = must + [o for i, o in enumerate(maybe) if k >> i & 1]
            for order in permutations(chosen):
                if all(not (b.complete < a.invoke) for i, a in enumerate(order) for b in order[i + 1 :]):
                    state, ok = None, True
                    for op in order:
                        if op.kind == "read":
                            ok = op.result == state
                        elif op.kind == "write":
                            state = op.arg
                        else:
                            swapped = state == op.arg[0]
                            ok = op.result is UNKNOWN or op.result == swapped
                            state = op.arg[1] if swapped else state
                        if not ok:
                            break
                    if ok:
                        return True
        return False

    rng = random.Random(0)
    for _ in range(400):
        history = []
        for _ in range(rng.randrange(1, 6)):
            start = rng.uniform(0, 10)
            end = start + rng.uniform(0, 4) if rng.random() < 0.85 else float("inf")
            kind = rng.choice(["read", "write", "cas"])
            done = end != float("inf")
            if kind == "read":
                history.append(Op("read", None, rng.choice([None, 1, 2]) if done else UNKNOWN, start, end))
            elif kind == "write":
                history.append(Op("write", rng.choice([1, 2]), None if done else UNKNOWN, start, end))
            else:
                result = rng.choice([True, False]) if done else UNKNOWN
                history.append(Op("cas", (rng.choice([None, 1, 2]), rng.choice([1, 2])), result, start, end))
        assert linearizable(history) == brute(history), history
