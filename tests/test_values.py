"""What a value can be, and that no value, however odd, stops a node.

A value is JSON: ``None``, ``bool``, ``int``, ``float``, ``str``, lists and
``str``-keyed dicts. What JSON or SQLite cannot hold is refused where it is
written, with the same error on every node, rather than stored by one node
and refused by another:

- a lone surrogate (``"\\ud800"``): not Unicode, so SQLite cannot store it;
- lists and dicts nested more than ``MAX_DEPTH`` deep: how deep Python can
  go depends on the version and on the thread's stack, so one node's step
  could overflow where the caller's did not;
- NaN and infinities, which JSON has not; bytes, sets and other objects.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from test_cluster import Nodes, eventually

import clusterio
from clusterio import Cluster, store
from clusterio.store import MAX_DEPTH, Store


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


def nested(depth: int, leaf: Any = 0) -> Any:
    """A value with lists and dicts ``depth`` deep, alternating."""
    value = leaf
    for i in range(depth):
        value = [value] if i % 2 else {"k": value}
    return value


def healthy(c: Cluster) -> bool:
    status = c.status()
    return not status["halted"] and not status["failed"]


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0,
        -(2**63),
        2**64 + 1,
        1.5,
        -0.0,
        1e308,
        "",
        "naïve ☃ 𝄞 \x00  ",
        [],
        {},
        {"": [None, {"a": []}]},
        nested(MAX_DEPTH),
    ],
)
def test_a_json_value_reads_back_as_it_was_written(cluster: Cluster, value: Any) -> None:
    cluster.dict("d")["k"] = value
    cluster.list("l").append(value)
    assert cluster.dict("d")["k"] == value and cluster.list("l")[0] == value
    assert type(cluster.dict("d")["k"]) is type(value)


def test_names_and_keys_are_any_text(cluster: Cluster) -> None:
    for name in ["", "a\x00b", "☃", "clusterio", "x" * 10_000, "'; DROP TABLE dicts; --"]:
        cluster.dict(name)[name] = name
        cluster.list(name).append(name)
        with cluster.open(name or "empty", "w") as f:
            f.write(name)
    for name in ["", "a\x00b", "☃", "clusterio", "x" * 10_000, "'; DROP TABLE dicts; --"]:
        assert dict(cluster.dict(name)) == {name: name}
        assert list(cluster.list(name)) == [name]
        assert cluster.open(name or "empty").read() == name
    assert dict(cluster.dict("a")) == {} and list(cluster.dict("a\x00")) == []  # a NUL does not cut a name short


@pytest.mark.parametrize(
    ("value", "error"),
    [
        ("\ud800", ValueError),
        ({"k": "a\udfffb"}, ValueError),
        (nested(MAX_DEPTH + 1), ValueError),
        (nested(5000), ValueError),
        (float("nan"), ValueError),
        (float("inf"), ValueError),
        (b"bytes", TypeError),
        ({1, 2}, TypeError),
        (object(), TypeError),
        ({1: "a"}, TypeError),
    ],
)
def test_a_value_json_or_sqlite_cannot_hold_is_refused_and_the_node_goes_on(
    cluster: Cluster, value: Any, error: type[Exception]
) -> None:
    for write in (
        lambda: cluster.dict("d").__setitem__("k", value),
        lambda: cluster.list("l").append(value),
        lambda: cluster.dict("d").update(k=value),
    ):
        with pytest.raises(error):
            write()
    with pytest.raises(error):
        cluster.dict("\ud800" if value == "\ud800" else "d")["k"] = value
    cluster.dict("d")["after"] = 1
    assert healthy(cluster) and dict(cluster.dict("d")) == {"after": 1}


def write_deep(depth: int) -> None:
    clusterio.dict("d")["deep"] = nested(depth)


def write_text(text_code: int) -> None:
    clusterio.dict("d")["text"] = chr(text_code)


def name_text(text_code: int) -> None:
    clusterio.dict(chr(text_code))["k"] = 1


def test_a_transaction_writing_such_a_value_raises_on_every_node_alike(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        for fn, arg, error in [
            (write_deep, MAX_DEPTH + 1, ValueError),
            (write_deep, 900, ValueError),
            (write_text, 0xD800, ValueError),
            (name_text, 0xDC00, RuntimeError),  # UnicodeEncodeError, which its args as text cannot make
        ]:
            with pytest.raises(error):
                leader.transaction(fn)(arg)
        leader.transaction(write_deep)(MAX_DEPTH)
        for n in nodes.nodes.values():
            assert n.wait_for(lambda n=n: "deep" in n.dict("d"), timeout=5)
            assert healthy(n) and set(n.dict("d")) == {"deep"}
    finally:
        nodes.close()


def test_a_value_as_deep_as_the_limit_goes_through_a_transactions_arguments(cluster: Cluster) -> None:
    def keep(value: Any) -> Any:
        clusterio.dict("d")["kept"] = value
        return value

    keep.__qualname__ = "keep"  # defined here, found by name: registered on this, the only node
    store.TRANSACTIONS["test_values:keep"] = keep
    keep.__module__ = "test_values"
    deepest = nested(MAX_DEPTH)
    assert cluster.transaction(keep)(deepest) == deepest
    assert cluster.transaction(keep)(value=deepest) == deepest
    with pytest.raises(ValueError):
        cluster.transaction(keep)(nested(MAX_DEPTH + 1))


@pytest.mark.parametrize(
    "entry",
    [
        '{"id": "r", "now": 1, "op": ["dict_set", "d", "k", "\ud800"]}',  # a lone surrogate, not escaped
        '{"id": "r", "now": 1, "op": ["dict_set", "d", "k", ' + "[" * 5000 + "]" * 5000 + "]}",
        '{"id": "r", "now": 1, "op": ["dict_set", "d", "k", ' + "[" * (MAX_DEPTH + 2) + "]" * (MAX_DEPTH + 2) + "]}",
    ],
)
def test_an_entry_the_log_cannot_hold_is_malformed(entry: str) -> None:
    assert store.parse_entry(entry) is None
    s = Store(":memory:")
    results = s.apply(1, [entry])
    assert results[0].error is not None and s.meta("applied", 0) == 1


def test_an_escaped_surrogate_in_an_entry_is_refused_by_the_state_machine_alike() -> None:
    entry = (
        r'{"id": "r", "now": 1, "op": ["dict_set", "d", "k", "\ud800"]}'  # valid UTF-8 text; JSON makes it a surrogate
    )
    assert store.parse_entry(entry) is not None
    results = Store(":memory:").apply(1, [entry])
    assert results[0].error is not None and results[0].error[1] == "ValueError"


@pytest.mark.parametrize(
    "entry",
    [
        '{"id": "x", "now": 1, "op": ["dict_set", "d", "k", "\ud800"]}',
        '{"id": "x", "now": 1, "op": ["dict_set", "d", "k", ' + "[" * 3000 + "]" * 3000 + "]}",
    ],
)
def test_a_leader_refuses_a_forward_the_log_cannot_hold(tmp_path: Path, entry: str) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        follower = nodes.nodes[nodes.follower()]
        before = len(leader.raft.log)
        message = {"type": "forward", "term": 0, "source": follower.node, "dest": leader.node, "entry": entry}
        leader._loop.call_soon_threadsafe(leader._receive, message)
        leader.dict("d")["k"] = 1  # made after the forward was taken, on the same loop
        assert len(leader.raft.log) == before + 1
        for n in nodes.nodes.values():
            assert n.wait_for(lambda n=n: n.dict("d").get("k") == 1, timeout=5)
            assert healthy(n)
    finally:
        nodes.close()


def test_a_follower_drops_entries_the_log_cannot_hold(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        follower = nodes.nodes[nodes.follower()]
        leader.dict("d")["k"] = 1
        eventually(lambda: len(follower.raft.log) == len(leader.raft.log))
        n = len(leader.raft.log)
        message = {
            "type": "append_entries",
            "term": leader.raft.node.term,
            "source": leader.node,
            "dest": follower.node,
            "prev_log_index": n,
            "prev_log_term": leader.raft.node.terms[-1],
            "entry_terms": [leader.raft.node.term],
            "entry_values": ['{"id": null, "now": 1, "op": ["noop", "\ud800"]}'],
            "leader_commit": 0,
        }
        assert not follower.raft.accepts(message)
        follower._loop.call_soon_threadsafe(follower._receive, message)
        leader.dict("d")["k"] = 2
        assert follower.wait_for(lambda: follower.dict("d").get("k") == 2, timeout=5)
        assert healthy(follower)
    finally:
        nodes.close()


def test_limits_count_bytes_not_characters(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A character outside the BMP is one str character and four UTF-8 bytes: counted as one, an entry under the
    limit could make a frame over the network's, which a peer refuses; the entry would never replicate."""
    from clusterio import cluster, net, replica

    monkeypatch.setattr(cluster, "MAX_ENTRY", 4_000)  # the same ratio as clusterio's: 64 MiB, 64 MiB, 256 MiB
    monkeypatch.setattr(replica, "BATCH_BYTES", 4_000)
    monkeypatch.setattr(net, "MAX_FRAME", 16_000)
    nodes = Nodes(tmp_path)
    try:
        leader = nodes.nodes[nodes.leader()]
        with pytest.raises(ValueError, match="over clusterio's limit"):
            leader.dict("d")["big"] = "𝄞" * 3_900  # 3,900 characters, 15,600 bytes
        for i in range(6):
            leader.dict("d")[f"k{i}"] = "𝄞" * 900  # under the limit: 3,600 bytes, and batched by bytes
        leader.dict("d")["quotes"] = '"\\' * 900  # escaped twice in a frame: still under its limit
        for c in nodes.nodes.values():
            assert c.wait_for(lambda c=c: len(c.dict("d")) == 7, timeout=10)
    finally:
        nodes.close()


def test_a_batch_is_cut_by_bytes() -> None:
    from clusterio import replica

    message = {"type": "append_entries", "entry_terms": [1] * 4, "entry_values": ["𝄞" * (replica.BATCH_BYTES // 8)] * 4}
    fitted = replica.fit(message)
    assert len(fitted["entry_values"]) == 2  # two entries of a quarter of the limit each, in bytes
