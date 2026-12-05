# AGENTS.md

## Code taste

Before you finish, ask:

- What can I delete until nothing cannot be deleted?
- Would a newcomer read this without help?
- Did I solve the real problem?
- Did I follow YAGNI (You ain't gonna need it)?
- Does it match its neighbours?

Prefer few concepts, symmetry with Python's own types, and no config,
comment or abstraction a reader does not need. API stability, verification
and speed are features.

## Workflow

* Commit as often as you make progress. Commit subjects become CHANGELOG.md
  lines, so write each as a line a user would read; the body gives the test
  or benchmark results.
* `make check` (ruff, ty, Tanny, pytest) passes before every push.
* Raft lives in `src/clusterio/raft.py`, with its specification on it:
  `Node` is the node that runs, and its Temporal Typing clauses say what
  each state and step must keep; `RaftSpec` models a cluster, with the Raft
  paper's five safety properties. Both decide with the functions at the top
  of the module. A change to Raft changes the code and its clauses
  together, and `make spec` checks both. Keep `Node` in the subset Tanny
  checks: no I/O, no time, no calls into other modules; those belong in
  `src/clusterio/replica.py`.
* Never weaken an invariant, a model bound or a test to make a check pass.
  A counterexample is a bug in the spec or the code.
* Check a change with unit tests and Tanny's models: CI runs both. Mutant
  runs (`make mutants`, `make mutants-api`) are an occasional hunt for
  cases the tests miss, not a step of each change; the resources are
  limited. A new Raft bug found is a new mutant in `tests/mutants.py` and
  a test that catches it. The node's models (`make spec`), the mutants and
  `make spec-deep` take hours: run them on the devbox, never on CI or a
  laptop.
* Every Python example in README.md and docs/ runs: `tests/test_docs.py`.
  A ```py block is shown but not run. docs/*.md is the site
  (https://clusterio.julin.ai): add a page to `PAGES` in
  scripts/build_docs.py; `make docs` builds it, and a push to main that
  touches docs/ deploys it.
* The library has no runtime dependency. `temporal-typing`, for the
  clauses on `raft.Node`, is the optional `spec` extra, which the `dev`
  group installs; without it, `clusterio/_temporal_typing.py` stands in.
  Development tools live in the `dev` dependency group.
* Release with `python scripts/bumpversion.py patch|minor|major` (add `-y`
  to commit, tag and push). The `vX.Y.Z` tag runs
  .github/workflows/release.yml, which runs `make check` and publishes to
  PyPI from the `pypi` environment.
