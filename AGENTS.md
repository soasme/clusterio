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
* A change to Raft starts in `src/clusterio/spec.py`: change the shared
  function or `RaftSpec`, model-check it (`make spec`), then make
  `src/clusterio/raft.py` call it. The node decides nothing the spec does
  not decide with the same function.
* Never weaken an invariant, a model bound or a test to make a check pass.
  A counterexample is a bug in the spec or the code.
* A new Raft bug found is a new mutant in `tests/mutants.py` and a test
  that catches it. `make mutants` catches every mutant before a release, and
  `make spec-deep` passes.
* Every Python example in README.md and docs/ runs: `tests/test_docs.py`.
  A ```py block is shown but not run. docs/*.md is the site
  (https://clusterio.julin.ai): add a page to `PAGES` in
  scripts/build_docs.py; `make docs` builds it, and a push to main that
  touches docs/ deploys it.
* The library has one runtime dependency, `temporal-typing`. Development
  tools live in the `dev` dependency group.
* Release with `python scripts/bumpversion.py patch|minor|major` (add `-y`
  to commit, tag and push). The `vX.Y.Z` tag runs
  .github/workflows/release.yml, which runs `make check` and publishes to
  PyPI from the `pypi` environment. Run `make mutants` and `make spec-deep`
  before a release.
