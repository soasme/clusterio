.PHONY: check lint types spec test mutants spec-deep

# Everything a change must pass.
check: lint types spec test

lint:
	uv run ruff check src tests
	uv run ruff format --check src tests

types:
	uv run ty check src

# Model-check the Raft spec with Tanny.
spec:
	uv run tanny check --workers 2 --root src tests/specs/raft_models.py

test:
	uv run pytest -q

# Plant known Raft bugs in clusterio.spec; the tests must catch each.
mutants:
	uv run python tests/mutants.py

# A larger model: minutes, not seconds. Run before a release.
spec-deep:
	uv run tanny check --workers 4 --root src tests/specs/raft_deep.py
