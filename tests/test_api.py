"""The API on a one-node cluster: each type against the builtin it mirrors."""

from __future__ import annotations

import random
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

import clusterio
from clusterio import Cluster


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


def outcome(f, *args, **kwargs):
    try:
        return ("ok", f(*args, **kwargs))
    except Exception as e:
        return ("raised", type(e))


@pytest.mark.parametrize("seed", range(10))
def test_dict_behaves_like_dict(cluster: Cluster, seed: int) -> None:
    rng = random.Random(seed)
    shared, model = cluster.dict("d"), {}
    keys = ["a", "b", "c", "d"]
    for _ in range(150):
        k, v = rng.choice(keys), rng.choice([0, 1.5, "x", None, True, [1, 2], {"n": [None]}])
        op = rng.randrange(13)
        if op == 0:
            shared[k] = v
            model[k] = v
        elif op == 8:
            assert outcome(shared.popitem) == outcome(model.popitem)
        elif op == 9:
            assert list(shared.items()) == list(model.items())
            assert list(shared.keys()) == list(model.keys()) and list(shared.values()) == list(model.values())
            assert shared.items() == model.items() and ((k, v) in shared.items()) == ((k, v) in model.items())
        elif op == 10:
            other = {k: v, "e": 1}
            assert shared | other == model | other and other | shared == other | model
            shared |= other
            model |= other
        elif op == 11:
            assert shared.copy() == model.copy() and shared == model and shared == cluster.dict("d")
            assert outcome(shared.get, k) == outcome(model.get, k)
        elif op == 1:
            assert outcome(shared.__delitem__, k) == outcome(model.__delitem__, k)
        elif op == 2:
            assert outcome(shared.pop, k) == outcome(model.pop, k)
        elif op == 3:
            assert shared.pop(k, "dflt") == model.pop(k, "dflt")
        elif op == 4:
            assert shared.setdefault(k, v) == model.setdefault(k, v)
        elif op == 5:
            shared.update({k: v}, z=1)
            model.update({k: v}, z=1)
        elif op == 6:
            assert outcome(shared.__getitem__, k) == outcome(model.__getitem__, k)
        elif op == 7 and rng.random() < 0.1:
            shared.clear()
            model.clear()
        assert dict(shared) == model
        assert list(shared) == list(model)
        assert len(shared) == len(model)
        assert (k in shared) == (k in model)


@pytest.mark.parametrize("seed", range(10))
def test_list_behaves_like_list(cluster: Cluster, seed: int) -> None:
    rng = random.Random(seed)
    shared, model = cluster.list("l"), []
    for _ in range(150):
        i, v = rng.randint(-6, 6), rng.choice([0, 3, -2, 1.5, True, "x", "b", None, [1], {"a": 1}])
        op = rng.randrange(14)
        if op == 0:
            shared.append(v)
            model.append(v)
        elif op == 1:
            shared.insert(i, v)
            model.insert(i, v)
        elif op == 2:
            assert outcome(shared.pop, i) == outcome(model.pop, i)
        elif op == 3:
            assert outcome(shared.pop) == outcome(model.pop)
        elif op == 4:
            assert outcome(shared.__setitem__, i, v) == outcome(model.__setitem__, i, v)
        elif op == 5:
            assert outcome(shared.__delitem__, i) == outcome(model.__delitem__, i)
        elif op == 6:
            shared.extend([v, v])
            model.extend([v, v])
        elif op == 7:
            assert outcome(shared.__getitem__, i) == outcome(model.__getitem__, i)
        elif op == 8:
            assert outcome(shared.remove, v) == outcome(model.remove, v)
        elif op == 9:
            shared.reverse()
            model.reverse()
        elif op == 10:
            reverse = rng.random() < 0.5
            before = list(model)
            got = outcome(shared.sort, reverse=reverse)
            assert got == outcome(model.sort, reverse=reverse)
            if got[0] == "raised":  # list.sort may leave the list half sorted; clusterio leaves it as it was
                assert list(shared) == before
                model[:] = before
        elif op == 11:
            assert outcome(shared.index, v) == outcome(model.index, v)
            assert outcome(shared.index, v, 1, 4) == outcome(model.index, v, 1, 4)
            assert shared.count(v) == model.count(v)
        elif op == 12:
            assert list(reversed(shared)) == list(reversed(model))
            assert shared + [v] == model + [v] and [v] + shared == [v] + model
            assert shared.copy() == model.copy()
        elif op == 13:
            shared += [v]
            model += [v]
        assert list(shared) == model
        assert shared[1:3] == model[1:3]
        assert len(shared) == len(model)
    assert shared == model
    assert v in shared or v not in model
    shared.clear()
    assert list(shared) == []


def test_list_sort_takes_no_key(cluster: Cluster) -> None:
    with pytest.raises(TypeError):
        cluster.list("l").sort(key=len)  # type: ignore[arg-type]


def test_keys_and_values_are_checked(cluster: Cluster) -> None:
    d = cluster.dict("d")
    with pytest.raises(TypeError):
        d[1] = "x"  # type: ignore[index]
    with pytest.raises(TypeError):
        d["x"] = object()
    with pytest.raises(TypeError):
        cluster.list("l")["0"]  # type: ignore[index]
    d["t"] = (1, 2)
    assert d["t"] == [1, 2]
    assert 1 not in d


def test_files(cluster: Cluster) -> None:
    with cluster.open("reports/a.txt", "w") as f:
        f.write("one\r\ntwo\n")
    with cluster.open("reports/a.txt", "a") as f:
        f.write("three")
    with cluster.open("reports/a.txt") as f:
        assert f.read() == "one\ntwo\nthree"
    with cluster.open("reports/a.txt", "rb") as f:
        assert f.read() == b"one\r\ntwo\nthree"
    with cluster.open("reports/deep/b.bin", "wb") as f:
        f.write(bytes(range(256)))
    assert cluster.open("reports/deep/b.bin", "rb").read() == bytes(range(256))
    assert cluster.listdir() == ["reports"]
    assert cluster.listdir("reports") == ["a.txt", "deep"]
    assert cluster.listdir("reports/") == ["a.txt", "deep"]
    cluster.remove("reports/a.txt")
    with pytest.raises(FileNotFoundError):
        cluster.open("reports/a.txt")
    with pytest.raises(FileNotFoundError):
        cluster.remove("reports/a.txt")
    with pytest.raises(FileNotFoundError):
        cluster.listdir("nowhere")
    with pytest.raises(ValueError):
        cluster.open("x", "r+")
    with pytest.raises(ValueError):
        cluster.open("x", "wb", encoding="utf-8")


def test_a_file_is_written_when_closed(cluster: Cluster) -> None:
    f = cluster.open("x.txt", "w")
    f.write("hi")
    assert cluster.listdir() == []
    f.close()
    assert cluster.open("x.txt").read() == "hi"


@clusterio.transaction
def transfer(source: str, dest: str, amount: int) -> int:
    accounts = clusterio.dict("accounts")
    if accounts[source] < amount:
        raise ValueError("insufficient funds", source)
    accounts[source] -= amount
    accounts[dest] = accounts.get(dest, 0) + amount
    return accounts[source]


@clusterio.transaction
def stamp() -> list[float]:
    return [clusterio.now(), clusterio.now()]


def test_transaction_is_atomic(cluster: Cluster) -> None:
    run = cluster.transaction(transfer.fn)
    cluster.dict("accounts").update(alice=10)
    assert run("alice", "bob", 4) == 6
    with pytest.raises(ValueError) as e:
        run("alice", "bob", 7)
    assert e.value.args == ("insufficient funds", "alice")
    assert dict(cluster.dict("accounts")) == {"alice": 6, "bob": 4}
    with pytest.raises(KeyError):
        run("carol", "bob", 1)
    assert dict(cluster.dict("accounts")) == {"alice": 6, "bob": 4}


def test_transactions_run_one_at_a_time(cluster: Cluster) -> None:
    run = cluster.transaction(transfer.fn)
    cluster.dict("accounts").update(alice=100)
    threads = [threading.Thread(target=run, args=("alice", "bob", 1)) for _ in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert dict(cluster.dict("accounts")) == {"alice": 50, "bob": 50}


def test_transaction_time_is_fixed_and_grows(cluster: Cluster) -> None:
    run = cluster.transaction(stamp.fn)
    first, again = run()
    assert first == again
    assert run()[0] >= first


def test_transaction_must_be_found_by_name(cluster: Cluster) -> None:
    def local() -> None: ...

    with pytest.raises(TypeError):
        cluster.transaction(local)


def test_lock(cluster: Cluster) -> None:
    lock = cluster.lock("job", ttl=0.3)
    other = cluster.lock("job", ttl=0.3)
    assert lock.acquire()
    assert lock.locked()
    assert not other.acquire(blocking=False)
    assert not other.acquire(timeout=0.5)  # renewed while held: it does not lapse
    lock.release()
    with other:
        assert not lock.acquire(blocking=False)
    with pytest.raises(RuntimeError):
        other.release()


def test_lock_lapses_without_renewal(cluster: Cluster) -> None:
    lock = cluster.lock("job", ttl=0.2)
    assert lock._take(lock._table, lock.name, 1, "someone else", 0.2)  # held, and never renewed
    assert not lock.acquire(blocking=False)
    assert lock.acquire(timeout=1)
    lock.release()


def test_data_survives_restart(tmp_path: Path) -> None:
    with Cluster(data=tmp_path) as c:
        c.dict("d")["k"] = "v"
        c.list("l").append(1)
    with Cluster(data=tmp_path) as c:
        assert c.dict("d")["k"] == "v"
        assert list(c.list("l")) == [1]
        c.dict("d")["k2"] = "v2"
        assert dict(c.dict("d")) == {"k": "v", "k2": "v2"}


def test_module_functions_use_the_environment(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CLUSTERIO_NODE", "solo")
    monkeypatch.setenv("CLUSTERIO_DATA", str(tmp_path / "solo"))
    monkeypatch.setattr(clusterio.cluster, "_default", None)
    try:
        clusterio.dict("d")["k"] = 1
        assert transfer.__name__ == "transfer"
        clusterio.dict("accounts")["a"] = 5
        assert transfer("a", "b", 2) == 3
        with clusterio.open("f", "w") as f:
            f.write("x")
        assert clusterio.listdir() == ["f"]
        clusterio.remove("f")
        with clusterio.lock("l"):
            pass
        node = clusterio.cluster.default()
        assert (node.node, node.data) == ("solo", tmp_path / "solo")
    finally:
        clusterio.cluster.default().close()


def test_bad_peers() -> None:
    with pytest.raises(ValueError):
        clusterio.cluster.parse_peers("a=1:2,b")
    with pytest.raises(ValueError):
        Cluster(node="z", peers={"a": "127.0.0.1:1"})


@pytest.mark.parametrize("address", ["nowhere", ":7000", "h:", "h:0", "h:65536", "h:x", "[]:1", "h:+1", "h:\u0663"])
def test_an_address_no_node_could_listen_on_is_refused_before_the_node_starts(tmp_path: Path, address: str) -> None:
    """Else a node of one starts on it unused, and a cluster never elects, its messages to that peer never sent."""
    for peers in ({"a": address}, {"a": "127.0.0.1:7001", "b": address}):
        with pytest.raises(ValueError, match=f"peer {next(n for n, a in peers.items() if a == address)!r}"):
            Cluster(node="a", peers=peers, data=tmp_path)
    with pytest.raises(TypeError):
        Cluster(node="a", peers={"a": 7001}, data=tmp_path)  # type: ignore[dict-item]
    from test_cluster import free_ports

    [port] = free_ports(1)
    for k, good in enumerate(("127.0.0.1:7002", "[::1]:7002", "host.example:65535")):
        Cluster(node="a", peers={"a": f"127.0.0.1:{port}", "b": good}, data=tmp_path / str(k)).close()


@clusterio.transaction
def waits() -> None:
    clusterio.wait_for(lambda: True)


def test_a_transaction_cannot_wait(cluster: Cluster) -> None:
    with pytest.raises(RuntimeError):
        cluster.transaction(waits.fn)()


def test_values_that_json_would_change_or_cannot_hold_are_refused(cluster: Cluster) -> None:
    d = cluster.dict("d")
    for bad in ({1, 2}, b"x", float("nan"), float("inf"), {1: "x"}, [{"ok": {None: 1}}], object()):
        with pytest.raises((TypeError, ValueError)):
            d["k"] = bad
    assert "k" not in d
    d["k"] = (1, [2, {"a": None}])
    assert d["k"] == [1, [2, {"a": None}]]


def test_a_closed_node_refuses_every_call_and_wakes_its_waiters(tmp_path: Path) -> None:
    c = Cluster(data=tmp_path)
    c.dict("d")["k"] = 1
    outcomes: list[str] = []

    def waiter() -> None:
        try:
            c.event("never").wait()
        except RuntimeError as e:
            outcomes.append(str(e))

    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.1)
    c.close()
    t.join(5)
    assert not t.is_alive() and outcomes == ["node local is closed"]
    for call in (
        lambda: c.dict("d")["k"],
        lambda: c.dict("d").__setitem__("k", 2),
        c.sync,
        lambda: c.wait_for(lambda: True),
    ):
        with pytest.raises(RuntimeError, match="is closed"):
            call()
    assert c.status()["closed"] is True
    c.close()  # again: nothing happens


def test_a_write_over_the_limit_is_refused(cluster: Cluster, monkeypatch: pytest.MonkeyPatch) -> None:
    from clusterio import cluster as module

    monkeypatch.setattr(module, "MAX_ENTRY", 1000)
    with pytest.raises(ValueError, match="over clusterio's limit"):
        cluster.dict("d")["k"] = "x" * 1000
    assert "k" not in cluster.dict("d")


def exits(code: int) -> None:
    import sys

    clusterio.dict("d")["exiting"] = True
    sys.exit(code)


def test_a_transaction_that_exits_raises_systemexit_to_its_caller_only(cluster: Cluster) -> None:
    with pytest.raises(SystemExit):
        cluster.transaction(exits)(3)
    assert "exiting" not in cluster.dict("d")
    cluster.dict("d")["after"] = 1  # the node goes on
