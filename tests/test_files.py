"""Files: paths as os has them, writes in one step, the same bytes on every node.

A path is names joined by ``/``: relative, none empty, ``.`` or ``..``,
so one file has one path. A file is not under a file nor over a
directory, as on a disk; each write is one entry, so a reader sees a file
whole, as of one close.
"""

from __future__ import annotations

import gc
import re
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest
from test_cluster import Nodes

import clusterio
from clusterio import Cluster, store


@pytest.fixture
def cluster(tmp_path: Path) -> Iterator[Cluster]:
    with Cluster(data=tmp_path) as c:
        yield c


def write(c: Cluster, path: str, text: str = "x", mode: str = "w") -> None:
    with c.open(path, mode) as f:
        f.write(text)


@pytest.mark.parametrize("path", ["", "/abs", "a/", "a//b", ".", "..", "./a", "a/./b", "a/../b", "a/.."])
def test_a_path_is_relative_names_without_empty_dot_or_dot_dot(cluster: Cluster, path: str) -> None:
    for call in (
        lambda: cluster.open(path, "w"),
        lambda: cluster.open(path),
        lambda: cluster.remove(path),
    ):
        with pytest.raises(ValueError, match="not a clusterio path"):
            call()
    assert cluster.listdir() == []


@pytest.mark.parametrize("path", ["a", "a.txt", ".hidden", "...", "a b/c d", "☃/❄", "a\\b", "x" * 1000])
def test_a_path_can_be_any_other_names(cluster: Cluster, path: str) -> None:
    write(cluster, path, path)
    assert cluster.open(path).read() == path
    assert cluster.listdir() == [path.split("/")[0]]
    cluster.remove(path)
    assert cluster.listdir() == []


def test_paths_are_str(cluster: Cluster) -> None:
    with pytest.raises(TypeError):
        cluster.open(b"a", "w")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        cluster.listdir(Path("a"))  # type: ignore[arg-type]


def test_listdir_takes_the_top_and_a_trailing_slash(cluster: Cluster) -> None:
    write(cluster, "d/e/f")
    assert cluster.listdir() == cluster.listdir("") == cluster.listdir("/") == ["d"]
    assert cluster.listdir("d") == cluster.listdir("d/") == ["e"]
    with pytest.raises(ValueError):
        cluster.listdir("d//")


def test_a_file_is_not_under_a_file_nor_over_a_directory(cluster: Cluster) -> None:
    write(cluster, "f", "file")
    write(cluster, "d/inner", "inner")
    with pytest.raises(NotADirectoryError) as e:
        write(cluster, "f/x")
    assert e.value.filename == "f/x" and e.value.errno == 20
    with pytest.raises(NotADirectoryError):
        write(cluster, "f/x/y", mode="a")
    with pytest.raises(IsADirectoryError) as d:
        write(cluster, "d")
    assert d.value.filename == "d"
    with pytest.raises(IsADirectoryError):
        cluster.open("d").read()
    with pytest.raises(IsADirectoryError):
        cluster.remove("d")
    with pytest.raises(NotADirectoryError):
        cluster.listdir("f")
    with pytest.raises(FileNotFoundError) as m:
        cluster.open("missing")
    assert m.value.filename == "missing"
    assert cluster.open("f").read() == "file" and cluster.open("d/inner").read() == "inner"
    cluster.remove("d/inner")  # the directory goes with its last file, and the name is free
    write(cluster, "d", "now a file")
    assert cluster.open("d").read() == "now a file"


def test_bytes_come_back_as_written(cluster: Cluster) -> None:
    data = bytes(range(256)) * 3
    with cluster.open("bin", "wb") as f:
        f.write(data)
    with cluster.open("bin", "ab") as f:
        f.write(b"\x00")
    assert cluster.open("bin", "rb").read() == data + b"\x00"
    with cluster.open("empty", "wb"):
        pass
    assert cluster.open("empty", "rb").read() == b""


def test_text_is_written_as_is_and_read_as_open_reads_it(cluster: Cluster, tmp_path: Path) -> None:
    text = "a\r\nb\rc\nd ☃"
    write(cluster, "t", text)
    local = tmp_path / "local.txt"
    with open(local, "w", newline="") as f:
        f.write(text)
    assert cluster.open("t", "rb").read() == local.read_bytes()
    with open(local) as f:
        assert cluster.open("t").read() == f.read()
    with cluster.open("latin", "w", encoding="latin-1") as f:
        f.write("é")
    assert cluster.open("latin", "rb").read() == b"\xe9"
    assert cluster.open("latin", encoding="latin-1").read() == "é"
    with pytest.raises(UnicodeDecodeError):
        cluster.open("latin").read()


@pytest.mark.parametrize("mode", ["x", "r+", "w+", "rw", "rr", "wbt", "", "U"])
def test_modes_open_does_not_take(cluster: Cluster, mode: str) -> None:
    with pytest.raises(ValueError):
        cluster.open("f", mode)


def test_a_file_appears_whole_as_of_its_close(cluster: Cluster) -> None:
    f = cluster.open("f", "w")
    f.write("part one, ")
    with pytest.raises(FileNotFoundError):
        cluster.open("f")
    f.write("part two")
    f.close()
    f.close()  # closing twice writes once
    assert cluster.open("f").read() == "part one, part two"
    with pytest.raises(ValueError):
        f.write("more")


def test_a_binary_file_closed_twice_appends_once(cluster: Cluster) -> None:
    """In binary mode the caller holds the writer itself, with no text layer to absorb a second close."""
    for _ in range(2):
        f = cluster.open("log", "ab")
        f.write(b"entry\n")
        f.close()
        f.close()
    with cluster.open("log", "rb") as f:
        assert f.read() == b"entry\nentry\n"


def test_concurrent_appends_each_land_whole(tmp_path: Path) -> None:
    nodes = Nodes(tmp_path)
    try:
        clusters = list(nodes.nodes.values())

        def appender(c: Cluster, k: int) -> None:
            for i in range(15):
                write(c, "log", f"<{k}:{i}:" + "y" * 50 + ">\n", mode="a")

        threads = [threading.Thread(target=appender, args=(c, k)) for k, c in enumerate(clusters * 2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        texts = set()
        for c in clusters:
            c.sync()
            texts.add(c.open("log").read())
        assert len(texts) == 1  # every node has the same bytes
        lines = texts.pop().splitlines()
        assert len(lines) == 6 * 15 and len(set(lines)) == 6 * 15
        assert all(re.fullmatch(r"<\d:\d+:y{50}>", line) for line in lines)  # none torn or interleaved
        for k in range(6):  # each writer's appends in its order
            mine = [int(line.split(":")[1]) for line in lines if line.startswith(f"<{k}:")]
            assert mine == list(range(15))
    finally:
        nodes.close()


def fill(path: str, text: str) -> None:
    with clusterio.open(path, "w") as f:
        f.write(text)
    if text == "fail":
        raise RuntimeError("after the write")


def test_a_transaction_writes_files_in_its_step(cluster: Cluster) -> None:
    cluster.transaction(fill)("kept", "yes")
    assert cluster.open("kept").read() == "yes"
    with pytest.raises(RuntimeError):
        cluster.transaction(fill)("undone", "fail")
    with pytest.raises(FileNotFoundError):
        cluster.open("undone")
    with pytest.raises(ValueError):
        cluster.transaction(fill)("../escape", "no")
    with pytest.raises(NotADirectoryError):
        cluster.transaction(fill)("kept/under", "no")


def test_an_entry_with_bad_file_data_raises_alike() -> None:
    s = store.Store(":memory:")
    results = s.apply(
        1,
        [
            '{"id": "w:0", "now": 1, "op": ["file_write", "f", "not base64!", false]}',
            '{"id": "w:1", "now": 1, "op": ["file_write", "/abs", "", false]}',
            '{"id": "w:2", "now": 1, "op": ["file_write", "g", "eA==", false]}',
        ],
    )
    assert [r.error and r.error[1] for r in results] == ["Error", "ValueError", None]
    assert store.file_read(s.conn, "g") == b"x"


def test_a_file_whose_close_raised_is_closed_and_not_written_again(cluster: Cluster) -> None:
    write(cluster, "d/inner")
    f = cluster.open("d", "w")
    f.write("x")
    with pytest.raises(IsADirectoryError):
        f.close()
    assert f.closed
    f.close()  # nothing more to do: it does not raise again
    cluster.remove("d/inner")
    del f
    gc.collect()  # its finalizer writes nothing either
    assert cluster.listdir() == []


def test_a_file_collected_on_the_nodes_own_thread_does_not_stop_the_node(cluster: Cluster) -> None:
    done = threading.Event()

    def on_the_loop() -> None:
        f = cluster.open("lost", "w")
        f.write("never closed")
        del f  # collected here, on the node's thread: its finalizer cannot wait on the node
        done.set()

    cluster._loop.call_soon_threadsafe(on_the_loop)
    assert done.wait(5)
    assert cluster.status()["failed"] is False
    write(cluster, "after", "fine")
    assert cluster.listdir() == ["after"]  # what was never closed is lost, as the finalizer could not write it
