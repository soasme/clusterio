"""CI checks each model of ``make spec`` in a job of its own: none may be left out of its list."""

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


def test_ci_checks_every_model_of_make_spec() -> None:
    models = models_of_make_spec()
    assert len(models) >= 7
    for workflow in ("test.yml", "release.yml"):
        text = (ROOT / ".github" / "workflows" / workflow).read_text()
        listed = set(re.findall(r"^\s+- (tests/specs/\S+::\w+)$", text, re.M))
        assert listed == models, f"{workflow}: {sorted(models ^ listed)}"
