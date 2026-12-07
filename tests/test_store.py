"""The state machine, entry by entry: what every node computes from the same log.

These drive ``Store.apply`` directly, with entries as the log holds them,
so each property is checked where it is decided rather than through a
node's timing.
"""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from typing import Any

import pytest

import clusterio
from clusterio import store
from clusterio.store import Store


def entry(rid: str | None, now: float, *op: Any, low: int = 0) -> str:
    return json.dumps({"id": rid, "low": low, "now": now, "op": list(op)})


def entry_time() -> float:
    return clusterio.now()


store.TRANSACTIONS["test_store:entry_time"] = entry_time


def test_an_entry_retried_under_the_same_id_is_applied_once() -> None:
    """A write sent again, to a new leader or after a lost answer, lands twice in the log; it counts once."""
    s = Store(":memory:")
    once = entry("node:boot:1", 1, "list_extend", "l", ["x"])
    results = s.apply(1, [once, entry("node:boot:2", 1, "list_extend", "l", ["y"]), once])
    assert store.list_values(s.conn, "l") == ["x", "y"]
    assert results[2].error is None and results[2].value is None  # the retry's caller has its answer already
    s.apply(4, [once])  # in a later batch too
    assert store.list_values(s.conn, "l") == ["x", "y"]


def test_a_copy_of_a_write_is_refused_however_many_entries_come_before_it() -> None:
    """A copy queued for a leader long out of reach, under load, comes after any number of entries: still once."""
    s = Store(":memory:")
    once = entry("node:boot:0", 1, "list_extend", "l", ["x"])
    s.apply(1, [once, *[entry(None, 1, "noop")] * 20_000, once])
    assert store.list_values(s.conn, "l") == ["x"]


def test_a_node_forgets_the_writes_below_their_writers_floor_and_still_refuses_their_copies() -> None:
    s = Store(":memory:")
    writes = [entry(f"w:{k}", 1, "list_extend", "l", [k], low=k) for k in range(5)]  # each heard before the next
    s.apply(1, writes)
    assert s.conn.execute("SELECT * FROM requests").fetchall() == [("w", 4)]  # a row per write in flight
    assert s.conn.execute("SELECT * FROM writers").fetchall() == [("w", 4)]
    s.apply(6, writes)
    assert store.list_values(s.conn, "l") == [0, 1, 2, 3, 4]


def test_a_writers_floor_never_goes_back() -> None:
    """Writes 0 and 1 go at once, so both say 0; 0 is heard, and 2 says 1. Copies come 0, 2, 1 and 0 again."""
    s = Store(":memory:")
    w0, w1, w2 = (entry(f"w:{k}", 1, "list_extend", "l", [k], low=low) for k, low in ((0, 0), (1, 0), (2, 1)))
    s.apply(1, [w0, w2, w1, w0])
    assert store.list_values(s.conn, "l") == [0, 2, 1]


@pytest.mark.parametrize("rid", ["", "w", "w:", ":1", "w:-1", "w:1.0", "w:x", "w:١"])
def test_an_id_that_is_not_a_writer_and_a_number_is_malformed(rid: str) -> None:
    s = Store(":memory:")
    assert s.apply(1, [entry(rid, 1, "list_extend", "l", ["x"])])[0].error is not None
    assert store.list_values(s.conn, "l") == []


def test_a_write_waited_for_is_applied_after_a_later_write_is(tmp_path: Any, monkeypatch: Any) -> None:
    """Its copies come after a later write's: that one's ``low`` must not pass it."""
    node = clusterio.Cluster(node="a", peers={"a": ""}, data=tmp_path / "a", timeout=3)
    try:
        held: list[Any] = []
        submit = node._submit
        monkeypatch.setattr(node, "_submit", lambda *a: held.append(a) if not held else submit(*a))
        first = threading.Thread(target=node.dict("d").__setitem__, args=("first", 1))
        first.start()
        while not held:
            time.sleep(0.01)
        node.dict("d")["second"] = 2
        node._loop.call_soon_threadsafe(submit, *held[0])
        first.join()
        assert dict(node.dict("d")) == {"first": 1, "second": 2}
    finally:
        node.close()


def test_a_store_of_clusterio_0_8_keeps_the_writes_it_applied(tmp_path: Any) -> None:
    path = str(tmp_path / "old.db")
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE requests (id TEXT PRIMARY KEY, idx INTEGER NOT NULL)")
        db.execute("CREATE INDEX requests_idx ON requests (idx)")
        db.execute("INSERT INTO requests VALUES ('node:boot:3', 1), ('a:b:c:7', 2)")
    s = Store(path)
    assert s.conn.execute("SELECT * FROM requests ORDER BY 1").fetchall() == [("a:b:c", 7), ("node:boot", 3)]
    s.apply(1, [entry("node:boot:3", 1, "list_extend", "l", ["x"])])
    assert store.list_values(s.conn, "l") == []
    assert store._made(s.conn) == store.OWN


def test_entries_without_an_id_are_each_applied() -> None:
    s = Store(":memory:")
    s.apply(1, [entry(None, 1, "list_extend", "l", ["x"])] * 3)
    assert store.list_values(s.conn, "l") == ["x", "x", "x"]


def test_the_clock_of_the_state_never_goes_back() -> None:
    """Entries carry their maker's clock; one made on a slow clock does not move time back, as leases need."""
    s = Store(":memory:")
    times = [100.0, 50.0, 100.5, 99.0, 200.0]
    results = s.apply(1, [entry(f"r:{k}", t, "call", "test_store:entry_time", [], {}) for k, t in enumerate(times)])
    assert [r.value for r in results] == [100.0, 100.0, 100.5, 100.5, 200.0]
    restarted = s.apply(6, [entry("r:9", 10.0, "call", "test_store:entry_time", [], {})])
    assert restarted[0].value == 200.0  # kept with the state, not with the process


def lease(s: Store, index: int, now: float, fn: str, *args: Any) -> Any:
    [result] = s.apply(index, [entry(f"r:{index}", now, "call", f"clusterio.coordination:{fn}", list(args), {})])
    assert result.error is None, result.error
    return result.value


def test_a_lease_renewed_in_time_is_kept_and_one_that_lapsed_is_not_brought_back() -> None:
    from clusterio import coordination

    for fn in (coordination._acquire, coordination._renew):  # registered as a lock would register them
        store.TRANSACTIONS.setdefault(f"clusterio.coordination:{fn.__name__}", fn)
    s = Store(":memory:")
    table, name = "clusterio.mutexes", "m"
    assert lease(s, 1, 100.0, "_acquire", table, name, 1, "a", 10.0) == 1
    assert lease(s, 2, 105.0, "_acquire", table, name, 1, "b", 10.0) == 0  # held
    assert lease(s, 3, 109.0, "_renew", table, name, ["a"], 10.0) == ["a"]  # in time: now until 119
    assert lease(s, 4, 118.0, "_acquire", table, name, 1, "b", 10.0) == 0  # still held, thanks to the renewal
    assert lease(s, 5, 130.0, "_renew", table, name, ["a"], 10.0) == []  # lapsed at 119: not renewed
    assert lease(s, 6, 130.5, "_acquire", table, name, 1, "b", 10.0) == 2  # free, with a greater token
    assert lease(s, 7, 131.0, "_renew", table, name, ["a", "b"], 10.0) == ["b"]
    assert lease(s, 8, 131.0, "_renew", table, "no such name", ["a"], 10.0) == []


def test_an_acquire_retried_for_a_permit_it_holds_takes_no_second_permit() -> None:
    """A retry sent under a new request id, as after a lost answer, finds its permit held: same token, no other."""
    from clusterio import coordination

    store.TRANSACTIONS.setdefault("clusterio.coordination:_acquire", coordination._acquire)
    s = Store(":memory:")
    table, name = "clusterio.semaphores", "s"
    assert lease(s, 1, 100.0, "_acquire", table, name, 2, "a", 10.0) == 1
    assert lease(s, 2, 101.0, "_acquire", table, name, 2, "a", 10.0) == 1  # the retry: a's token again
    assert lease(s, 3, 102.0, "_acquire", table, name, 2, "b", 10.0) == 2  # the second permit is still free
    assert lease(s, 4, 103.0, "_acquire", table, name, 2, "c", 10.0) == 0
    assert lease(s, 5, 115.0, "_acquire", table, name, 2, "a", 10.0) == 3  # lapsed at 110: taken anew


def test_a_transactions_code_is_found_by_importing_its_module(tmp_path: Any, monkeypatch: Any) -> None:
    """As on a node whose process has not imported the module yet: it imports it by name, or stops."""
    import sys

    (tmp_path / "late_module.py").write_text(
        "import clusterio\n\n\ndef set_it(v):\n    clusterio.dict('d')['v'] = v\n    return v\n\n\n"
        "clusterio.transaction(set_it)  # registers it, as importing a module of transactions does\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "late_module", raising=False)
    for name in [n for n in store.TRANSACTIONS if n.startswith("late_module:")]:
        monkeypatch.delitem(store.TRANSACTIONS, name)
    s = Store(":memory:")
    [result] = s.apply(1, [entry("r:1", 1, "call", "late_module:set_it", [7], {})])
    assert result.value == 7 and store.dict_get(s.conn, "d", "v") == 7
    for missing in ("no_such_module_anywhere:f", "late_module:no_such_function"):
        try:
            s.apply(2, [entry("r:2", 1, "call", missing, [], {})])
        except store.Missing as e:
            assert str(e) == missing  # the node stops applying, rather than diverge
        else:
            raise AssertionError(f"{missing} was applied")
    s.close()


JUNK = [None, True, False, 0, -1, 3, 2**70, 1.5, -0.0, "", "x", "a/b", "d", [], ["a"], [1, [2]], {}, {"a": 1}]


def junk_entry(rng: Any, index: int) -> str:
    op = rng.choice(sorted(set(store.OPS) - {"call"}) + ["no_such_op"])
    args = [rng.choice(JUNK) for _ in range(rng.randint(0, 5))]
    return entry(f"f:{index}" if rng.random() < 0.8 else None, rng.choice([1, 2, 1.5]), op, *args)


def state(s: Store) -> list[Any]:
    return [s.conn.execute(f"SELECT * FROM {t} ORDER BY 1, 2").fetchall() for t in ("dicts", "lists", "files")]


@pytest.mark.parametrize("seed", range(5))
def test_no_entry_stops_the_state_machine_and_every_node_computes_the_same(seed: int) -> None:
    """Any well-formed entry, with any arguments, is an outcome: a value or an error, the same on every node.

    An exception the store does not count as the entry's, such as a SQLite binding error, would stop every node
    at once, since every node applies the same entry.
    """
    import random

    rng = random.Random(seed)
    entries = [junk_entry(rng, i) for i in range(400)]
    a, b = Store(":memory:"), Store(":memory:")
    try:
        for k in range(0, len(entries), 7):
            batch = entries[k : k + 7]
            ra, rb = a.apply(k + 1, batch), b.apply(k + 1, batch)
            assert [(r.value, r.error) for r in ra] == [(r.value, r.error) for r in rb]
        assert state(a) == state(b)
        assert a.meta("applied") == len(entries)
    finally:
        a.close()
        b.close()


COORDINATION = ["_acquire", "_renew", "_release", "_put", "_get", "_unget", "_arrive", "_break", "_reset"]


@pytest.mark.parametrize("name", COORDINATION)
def test_no_call_of_a_coordination_transaction_stops_the_state_machine(name: str) -> None:
    import random

    from clusterio import coordination

    fn = getattr(coordination, name)
    store.TRANSACTIONS.setdefault(f"clusterio.coordination:{name}", fn)  # as a lock, queue or barrier registers it
    rng = random.Random(name)
    junk = [*JUNK, "clusterio.mutexes", "clusterio.queue:q"]
    s = Store(":memory:")
    try:
        entries = [
            entry(
                None,
                rng.choice([1, 50, 100]),
                "call",
                f"clusterio.coordination:{name}",
                [rng.choice(junk) for _ in range(rng.randint(0, 6))],
                {},
            )
            for _ in range(200)
        ]
        results = s.apply(1, entries)  # raises if any entry stops it
        assert len(results) == 200 and s.meta("applied") == 200
    finally:
        s.close()
