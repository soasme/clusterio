.PHONY: check lint types spec spec-one test mutants mutants-api spec-deep docs deploy-docs

# Everything a change must pass.
check: lint types spec test

lint:
	uv run ruff check src tests scripts
	uv run ruff format --check src tests scripts

types:
	uv run ty check src

# Model-check with Tanny: the node that runs, against the clauses on it; a cluster, against Raft's five safety properties;
# and the protocols above Raft, leases, conditions and tasks, against theirs.
spec:
	uv run tanny check --workers 4 --root src tests/specs/node_models.py tests/specs/raft_models.py tests/specs/protocol_models.py

test:
	uv run pytest -q

# One model of make spec, as CI runs each: make spec-one MODEL=tests/specs/node_models.py::of_three
spec-one:
	uv run tanny check --workers 4 --root src -m $(lastword $(subst ::, ,$(MODEL))) $(firstword $(subst ::, ,$(MODEL)))

# Plant known Raft bugs in clusterio.raft; the tests or the node's models must catch each.
mutants:
	uv run python tests/mutants.py

# Plant bugs above Raft: the state machine, coordination, asyncio, the node. Each must fail the tests named with it.
mutants-api:
	uv run python tests/api_mutants.py

# A larger model: minutes, not seconds. Run before a release.
spec-deep:
	uv run tanny check --workers 4 --root src tests/specs/raft_deep.py

# The documentation site, https://clusterio.julin.ai, from docs/*.md.
DOCS_DIR := build/site
DOCS_REMOTE ?= $(shell git remote get-url origin)

docs:
	python3 scripts/build_docs.py $(DOCS_DIR)

deploy-docs: docs
	@sha=$$(git rev-parse --short HEAD); \
	name="$${GIT_AUTHOR_NAME:-$$(git config user.name)}"; \
	email="$${GIT_AUTHOR_EMAIL:-$$(git config user.email)}"; \
	cd $(DOCS_DIR) && git init -q -b gh-pages && git add -A && \
	git -c user.name="$$name" -c user.email="$$email" commit -qm "Deploy docs at $$sha" && \
	git push -qf "$(DOCS_REMOTE)" gh-pages
