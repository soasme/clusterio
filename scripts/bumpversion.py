#!/usr/bin/env python3
"""Prepare a release: update the changelog, version and lockfile, then commit, tag and push.

Pushing the ``vX.Y.Z`` tag triggers .github/workflows/release.yml, which publishes to PyPI.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import tempfile
from pathlib import Path

REPO_URL = "https://github.com/soasme/clusterio"
VERSION_PATTERN = re.compile(r"^version = \"([^\"]+)\"$", re.MULTILINE)
RELEASE_VERSION_PATTERN = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
PULL_REQUEST_PATTERN = re.compile(r" \(#(\d+)\)$")
CHANGELOG_HEADER = "# Changelog\n"
RELEASE_FILES = ("CHANGELOG.md", "pyproject.toml", "uv.lock")


def run(*args: str, cwd: Path) -> str:
    return subprocess.run(args, cwd=cwd, check=True, text=True, capture_output=True).stdout


def run_checked(*args: str, cwd: Path) -> None:
    subprocess.run(args, cwd=cwd, check=True)


def repository_root() -> Path:
    return Path(run("git", "rev-parse", "--show-toplevel", cwd=Path.cwd()).strip())


def origin_url(root: Path) -> str:
    return run("git", "remote", "get-url", "origin", cwd=root).strip()


def latest_release_commit(root: Path) -> str | None:
    for line in run("git", "log", "--format=%H%x00%s", cwd=root).splitlines():
        commit_id, subject = line.split("\0", maxsplit=1)
        if subject.startswith("chore(release): "):
            return commit_id
    return None


def changelog_entries(root: Path, release_commit: str | None) -> list[str]:
    revision = f"{release_commit}..HEAD" if release_commit else "HEAD"
    entries = []
    for subject in shipped(run("git", "log", "--format=%s", revision, cwd=root).splitlines()):
        entry = PULL_REQUEST_PATTERN.sub(
            lambda m: f" ([#{m.group(1)}]({REPO_URL}/pull/{m.group(1)}))",
            subject.rstrip("."),
        )
        entries.append(f"* {entry}")
    return entries


def shipped(subjects: list[str]) -> list[str]:
    """The subjects, newest first, without a commit reverted since and without its revert: neither shipped."""
    kept = list(subjects)
    for subject in subjects:
        if subject.startswith('Revert "') and subject.endswith('"') and subject in kept:
            reverted = subject[len('Revert "') : -1]
            later = kept.index(subject)
            if reverted in kept[later + 1 :]:
                kept.pop(kept.index(reverted, later + 1))
                kept.remove(subject)
    return kept


def current_version(path: Path) -> re.Match[str]:
    match = VERSION_PATTERN.search(path.read_text(encoding="utf-8"))
    if match is None:
        raise RuntimeError(f"Could not find a project version in {path}.")
    return match


def bumped_version(path: Path, part: str) -> str:
    version = current_version(path).group(1)
    version_match = RELEASE_VERSION_PATTERN.fullmatch(version)
    if version_match is None:
        raise RuntimeError(f"Project version is not major.minor.patch: {version}")
    major, minor, patch = map(int, version_match.groups())
    if part == "major":
        return f"{major + 1}.0.0"
    if part == "minor":
        return f"{major}.{minor + 1}.0"
    return f"{major}.{minor}.{patch + 1}"


def update_pyproject(path: Path, version: str) -> None:
    content = path.read_text(encoding="utf-8")
    match = current_version(path)
    path.write_text(content[: match.start(1)] + version + content[match.end(1) :], encoding="utf-8")


def update_changelog(path: Path, version: str, entries: list[str]) -> None:
    content = path.read_text(encoding="utf-8") if path.exists() else CHANGELOG_HEADER
    if f"## {version}\n" in content:
        raise RuntimeError(f"CHANGELOG.md already contains version {version}.")
    body = content.removeprefix(CHANGELOG_HEADER).lstrip("\n")
    section = f"## {version}\n\n" + "\n".join(entries) + "\n"
    path.write_text(f"{CHANGELOG_HEADER}\n{section}\n{body}".rstrip("\n") + "\n", encoding="utf-8")


def prepare_release(root: Path, part: str) -> str:
    version = bumped_version(root / "pyproject.toml", part)
    entries = changelog_entries(root, latest_release_commit(root))
    if not entries:
        raise RuntimeError("No commits found since the latest chore(release) commit.")
    update_changelog(root / "CHANGELOG.md", version, entries)
    update_pyproject(root / "pyproject.toml", version)
    run_checked("uv", "lock", cwd=root)
    run_checked("uv", "build", "--out-dir", "dist", cwd=root)
    return version


def print_plan(root: Path) -> None:
    print("Release plan:")
    print(run("git", "diff", "--", *RELEASE_FILES, cwd=root), end="")


def commit_release(root: Path, version: str) -> None:
    run_checked("git", "add", *RELEASE_FILES, cwd=root)
    run_checked("git", "commit", "-m", f"chore(release): {version}", cwd=root)
    run_checked("git", "tag", f"v{version}", cwd=root)
    run_checked("git", "push", cwd=root)
    run_checked("git", "push", "origin", f"v{version}", cwd=root)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("part", choices=("major", "minor", "patch"), help="version component to bump")
    parser.add_argument("--commit", default="main", help="branch, tag, or commit to release from (default: main)")
    parser.add_argument("-y", "--yes", action="store_true", help="commit, tag, and push the planned release")
    args = parser.parse_args()

    root = repository_root()
    with tempfile.TemporaryDirectory(prefix="clusterio-bumpversion-") as temporary_directory:
        clone = Path(temporary_directory) / "clusterio"
        run_checked("git", "clone", "--quiet", origin_url(root), str(clone), cwd=root)
        run_checked("git", "checkout", "--quiet", args.commit, cwd=clone)
        version = prepare_release(clone, args.part)
        print_plan(clone)
        if args.yes:
            commit_release(clone, version)
            print(f"Pushed v{version}; watch: {REPO_URL}/actions")


if __name__ == "__main__":
    main()
