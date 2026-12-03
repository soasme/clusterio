"""clusterio without temporal-typing: an optional dependency, for checking the clauses on ``raft.Node``."""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

import temporal_typing

from clusterio import _temporal_typing, raft

WITHOUT = """
import importlib.abc, sys

class NotInstalled(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name.split(".")[0] == "temporal_typing":
            raise ImportError(f"No module named {name!r}")

sys.meta_path.insert(0, NotInstalled())
import clusterio
from clusterio import raft

assert "temporal_typing" not in sys.modules  # it stood in only while raft was imported
try:
    import temporal_typing
except ImportError:
    pass
else:
    raise SystemExit("temporal_typing was importable")
assert raft.State.__metadata__ == ("state",)  # the stand-in's
node = clusterio.Cluster(node="a", peers={"a": ""}, data=sys.argv[1])
node.dict("d")["k"] = [1, 2]
assert node.dict("d")["k"] == [1, 2]
lock = node.lock("l")
with lock:
    node.list("l").append("x")
assert list(node.list("l")) == ["x"]
node.close()
print("ok")
"""


def test_clusterio_runs_without_temporal_typing(tmp_path: Path) -> None:
    done = subprocess.run(
        [sys.executable, "-c", WITHOUT, str(tmp_path / "d")], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "ok"


def test_the_stand_in_has_every_name_raft_takes_from_temporal_typing() -> None:
    tree = ast.parse(Path(raft.__file__).read_text())
    [names] = [
        [a.name for a in node.names]
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module == "temporal_typing"
    ]
    for name in names:
        assert hasattr(temporal_typing, name) and hasattr(_temporal_typing, name), name
    assert raft.spec is temporal_typing.spec  # with it installed, raft has the real one
