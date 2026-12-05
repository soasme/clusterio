"""CI checks each model of a cluster, and of the protocols, in a job of its own: none may be left out of its list.

The node's models take longer than a CI job may run, and run on the devbox instead.
"""

from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).parent.parent


def models_of_make_spec() -> set[str]:
    makefile = (ROOT / "Makefile").read_text()
    files = re.search(r"^spec:\n\t.*?((?:tests/specs/\S+\.py ?)+)$", makefile, re.M)
    assert files is not None
    found = set()
    for file in files.group(1).split():
        source = (ROOT / file).read_text()
        found |= {f"{file}::{name}" for name in re.findall(r"^(\w+) = Model\(", source, re.M)}
    return found


def test_ci_checks_every_model_of_a_cluster_in_make_spec() -> None:
    every = models_of_make_spec()
    models = {m for m in every if m.startswith(("tests/specs/raft_models.py::", "tests/specs/protocol_models.py::"))}
    assert len(models) >= 8 and len(every - models) >= 7  # the rest: the node's models
    for workflow in ("test.yml", "release.yml"):
        text = (ROOT / ".github" / "workflows" / workflow).read_text()
        listed = set(re.findall(r"^\s+- (tests/specs/\S+::\w+)$", text, re.M))
        assert listed == models, f"{workflow}: {sorted(models ^ listed)}"
