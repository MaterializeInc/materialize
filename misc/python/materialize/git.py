# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Git utilities."""

import functools
import os
import subprocess
import sys
from pathlib import Path
from typing import TypeVar

import requests

from materialize import spawn
from materialize.mz_version import MzVersion, TypedVersionBase
from materialize.util import YesNoOnce

VERSION_TYPE = TypeVar("VERSION_TYPE", bound=TypedVersionBase)

DEFAULT_GITHUB_REPO = "MaterializeInc/materialize"


def _org_repos(git_command: list[str]) -> set[str]:
    """The repositories in the organization of `DEFAULT_GITHUB_REPO` among the
    remote URLs that `git_command` prints, or `BUILDKITE_REPO` in Buildkite."""
    urls = os.getenv("BUILDKITE_REPO")
    if not urls:
        try:
            urls = spawn.capture(git_command, stderr=subprocess.DEVNULL)
        # FileNotFoundError: an image that imports this package without git.
        except (subprocess.CalledProcessError, FileNotFoundError):
            urls = ""
    owner = DEFAULT_GITHUB_REPO.split("/")[0].lower()
    repos = set()
    for url in urls.split():
        # Both git@github.com:owner/name.git and https://github.com/owner/name.
        repo = url.partition("github.com")[2][1:].removesuffix(".git")
        if repo.lower().startswith(f"{owner}/"):
            repos.add(repo)
    return repos


@functools.cache
def get_github_repos() -> frozenset[str]:
    """The "owner/name" of every GitHub repository this checkout could belong
    to: all its remotes in the organization of `DEFAULT_GITHUB_REPO`."""
    return frozenset(_org_repos(["git", "remote", "--verbose"]))


@functools.cache
def get_github_repo() -> str:
    """The "owner/name" of the GitHub repository this checkout belongs to.

    In Buildkite this is the repository the pipeline builds. Locally it is the
    remote the current branch tracks, or `origin` without one. A fork there
    does not count, so next comes the one remote in the organization of
    `DEFAULT_GITHUB_REPO`, and last `DEFAULT_GITHUB_REPO`.
    """
    # Without an argument this prints the URL of the branch's default remote.
    default_remote = _org_repos(["git", "ls-remote", "--get-url"])
    for repos in (default_remote, get_github_repos()):
        if len(repos) == 1:
            return next(iter(repos))
    return DEFAULT_GITHUB_REPO


def get_remote_url() -> str:
    return f"https://github.com/{get_github_repo()}"


fetched_tags_in_remotes: set[str | None] = set()


def get_config(key: str) -> str | None:
    """Read a git config value, returning None if unset."""
    try:
        return spawn.capture(["git", "config", key]).strip()
    except subprocess.CalledProcessError:
        return None


def get_user_name() -> str | None:
    """Get the configured git user.name."""
    return get_config("user.name")


def get_user_email() -> str | None:
    """Get the configured git user.email."""
    return get_config("user.email")


def rev_count(rev: str) -> int:
    """Count the commits up to a revision.

    Args:
        rev: A Git revision in any format know to the Git CLI.

    Returns:
        count: The number of commits in the Git repository starting from the
            initial commit and ending with the specified commit, inclusive.
    """
    return int(spawn.capture(["git", "rev-list", "--count", rev, "--"]).strip())


def get_first_parent_commits(rev: str, limit: int) -> list[str]:
    """Get commit hashes along the first-parent chain starting from rev.

    Returns up to `limit` commit hashes (including rev itself), following
    only first parents (i.e., staying on the main branch).
    """
    return (
        spawn.capture(["git", "rev-list", "--first-parent", f"-{limit}", rev])
        .strip()
        .splitlines()
    )


def rev_parse(rev: str, *, abbrev: bool = False) -> str:
    """Compute the hash for a revision.

    Args:
        rev: A Git revision in any format known to the Git CLI.
        abbrev: Return a branch or tag name instead of a git sha

    Returns:
        ref: A 40 character hex-encoded SHA-1 hash representing the ID of the
            named revision in Git's object database.

            With "abbrev=True" this will return an abbreviated ref, or throw an
            error if there is no abbrev.
    """
    a = ["--abbrev-ref"] if abbrev else []
    out = spawn.capture(["git", "rev-parse", *a, "--verify", rev]).strip()
    if not out:
        raise RuntimeError(f"No parsed rev for {rev}")
    return out


@functools.cache
def expand_globs(root: Path, *specs: Path | str) -> set[str]:
    """Find unignored files within the specified paths."""
    # The goal here is to find all files in the working tree that are not
    # ignored by .gitignore. Naively using `git ls-files` doesn't work, because
    # it reports files that have been deleted in the working tree if they are
    # still present in the index. Using `os.walkdir` doesn't work because there
    # is no good way to evaluate .gitignore rules from Python. So we use a
    # combination of `git diff` and `git ls-files`.

    # `git diff` against the empty tree surfaces all tracked files that have
    # not been deleted.
    empty_tree = (
        "4b825dc642cb6eb9a060e54bf8d69288fbee4904"  # git hash-object -t tree /dev/null
    )
    diff_files = spawn.capture(
        ["git", "diff", "--name-only", "-z", "--relative", empty_tree, "--", *specs],
        cwd=root,
    )

    # `git ls-files --others --exclude-standard` surfaces any non-ignored,
    # untracked files, which are not included in the `git diff` output above.
    ls_files = spawn.capture(
        ["git", "ls-files", "--others", "--exclude-standard", "-z", "--", *specs],
        cwd=root,
    )

    return set(f for f in (diff_files + ls_files).split("\0") if f.strip() != "")


def get_version_tags(
    *,
    version_type: type[VERSION_TYPE],
    newest_first: bool = True,
    fetch: bool = True,
    remote_url: str | None = None,
) -> list[VERSION_TYPE]:
    """List all the version-like tags in the repo

    Args:
        fetch: If false, don't automatically run `git fetch --tags`.
        prefix: A prefix to strip from each tag before attempting to parse the
            tag as a version.
    """
    if fetch:
        _fetch(
            remote=get_remote(remote_url),
            include_tags=YesNoOnce.ONCE,
            force=True,
            only_tags=True,
        )
    tags = []
    for t in spawn.capture(["git", "tag"]).splitlines():
        if not t.startswith(version_type.get_prefix()):
            continue
        try:
            tags.append(version_type.parse(t))
        except ValueError as e:
            print(f"WARN: {e}", file=sys.stderr)

    return sorted(tags, reverse=newest_first)


def get_latest_version(
    version_type: type[VERSION_TYPE],
    excluded_versions: set[VERSION_TYPE] | None = None,
    current_version: VERSION_TYPE | None = None,
) -> VERSION_TYPE:
    all_version_tags: list[VERSION_TYPE] = get_version_tags(
        version_type=version_type, fetch=True
    )

    if excluded_versions is not None:
        all_version_tags = [
            v
            for v in all_version_tags
            if v not in excluded_versions
            and (not current_version or v < current_version)
        ]

    return max(all_version_tags)


def get_tags_of_current_commit(include_tags: YesNoOnce = YesNoOnce.ONCE) -> list[str]:
    if include_tags != YesNoOnce.NO:
        fetch(get_remote(), include_tags=include_tags, only_tags=True)

    result = spawn.capture(["git", "tag", "--points-at", "HEAD"])

    if len(result) == 0:
        return []

    return result.splitlines()


def is_ancestor(earlier: str, later: str) -> bool:
    """True if earlier is in an ancestor of later"""
    try:
        headers = {"Accept": "application/vnd.github+json"}
        if token := os.getenv("GITHUB_CI_ISSUE_REFERENCE_CHECKER_TOKEN") or os.getenv(
            "GITHUB_TOKEN"
        ):
            headers["Authorization"] = f"Bearer {token}"

        # GitHub resolves the ref "HEAD" server-side to the repo's default
        # branch, not the local checkout's HEAD. Resolve it to a concrete SHA
        # first, otherwise e.g. compare/HEAD...main becomes main...main.
        api_earlier = rev_parse(earlier) if earlier == "HEAD" else earlier
        api_later = rev_parse(later) if later == "HEAD" else later

        resp = requests.get(
            f"https://api.github.com/repos/{get_github_repo()}/compare/{api_earlier}...{api_later}",
            headers=headers,
        )
        resp.raise_for_status()
        data = resp.json()
        return data.get("status") in ("ahead", "identical")
    except Exception as e:
        # Try locally if Github is down or the change has not been pushed yet when running locally
        print(f"Failed to get ancestor status from Github, running locally: {e}")

        # Make sure we have an up to date view of main.
        command = ["git", "fetch"]
        if (
            spawn.capture(["git", "rev-parse", "--is-shallow-repository"]).strip()
            == "true"
        ):
            command.append("--unshallow")
        spawn.runv(command + [get_remote(), earlier, later])

        return (
            spawn.run_and_get_return_code(
                ["git", "merge-base", "--is-ancestor", earlier, later]
            )
            == 0
        )


def is_dirty() -> bool:
    """Check if the working directory has modifications to tracked files"""
    proc = subprocess.run("git diff --no-ext-diff --quiet --exit-code".split())
    idx = subprocess.run("git diff --cached --no-ext-diff --quiet --exit-code".split())
    return proc.returncode != 0 or idx.returncode != 0


def describe() -> str:
    """Describe the relationship between the current commit and the most recent tag"""
    return spawn.capture(["git", "describe"]).strip()


def fetch(
    remote: str | None = None,
    all_remotes: bool = False,
    include_tags: YesNoOnce = YesNoOnce.NO,
    force: bool = False,
    branch: str | None = None,
    only_tags: bool = False,
) -> str:
    """Fetch from remotes"""

    if remote is not None and all_remotes:
        raise RuntimeError("all_remotes must be false when a remote is specified")

    if branch is not None and remote is None:
        raise RuntimeError("remote must be specified when a branch is specified")

    if branch is not None and only_tags:
        raise RuntimeError("branch must not be specified if only_tags is set")

    command = ["git", "fetch"]
    if spawn.capture(["git", "rev-parse", "--is-shallow-repository"]).strip() == "true":
        command.append("--unshallow")

    if remote:
        command.append(remote)

    if branch:
        command.append(branch)

    if all_remotes:
        command.append("--all")

    fetch_tags = (
        include_tags == YesNoOnce.YES
        # fetch tags again if used with force (tags might have changed)
        or (include_tags == YesNoOnce.ONCE and force)
        or (
            include_tags == YesNoOnce.ONCE
            and remote not in fetched_tags_in_remotes
            and "*" not in fetched_tags_in_remotes
        )
    )

    if fetch_tags:
        command.append("--tags")

    if force:
        command.append("--force")

    if not fetch_tags and only_tags:
        return ""

    output = spawn.capture(command).strip()

    if fetch_tags:
        fetched_tags_in_remotes.add(remote)

        if all_remotes:
            fetched_tags_in_remotes.add("*")

    return output


_fetch = fetch  # renamed because an argument shadows the fetch name in get_tags


def try_get_remote_name_by_url(url: str) -> str | None:
    result = spawn.capture(["git", "remote", "--verbose"])
    for line in result.splitlines():
        remote, desc = line.split("\t")
        # A partial clone has its filter after the kind, as in `(fetch) [blob:none]`.
        desc = desc.split(" [")[0]
        if desc.lower() in (f"{url} (fetch)".lower(), f"{url}.git (fetch)".lower()):
            return remote
    return None


def get_remote(
    url: str | None = None,
    default_remote_name: str = "origin",
) -> str:
    url = url or get_remote_url()
    # Alternative syntaxes
    remote = (
        try_get_remote_name_by_url(url)
        or try_get_remote_name_by_url(
            url.replace("https://github.com/", "git@github.com:")
        )
        or try_get_remote_name_by_url(
            url.replace("https://github.com/", "ssh://git@github.com/")
        )
    )
    if not remote:
        remote = default_remote_name
        print(f"Remote for URL {url} not found, using {remote}")

    return remote


def get_common_ancestor_commit(remote: str, branch: str) -> str:
    try:
        head = spawn.capture(["git", "rev-parse", "HEAD"]).strip()
        headers = {"Accept": "application/vnd.github+json"}
        if token := os.getenv("GITHUB_CI_ISSUE_REFERENCE_CHECKER_TOKEN") or os.getenv(
            "GITHUB_TOKEN"
        ):
            headers["Authorization"] = f"Bearer {token}"

        resp = requests.get(
            f"https://api.github.com/repos/{get_github_repo()}/compare/{head}...{branch}",
            headers=headers,
        )
        resp.raise_for_status()
        data = resp.json()
        return data["merge_base_commit"]["sha"]
    except Exception as e:
        # Try locally if Github is down or the change has not been pushed yet when running locally
        print(f"Failed to get ancestor commit from Github, running locally: {e}")

        # Make sure we have an up to date view
        command = ["git", "fetch"]
        if (
            spawn.capture(["git", "rev-parse", "--is-shallow-repository"]).strip()
            == "true"
        ):
            command.append("--unshallow")
        spawn.runv(command + [remote, branch])

        return spawn.capture(
            ["git", "merge-base", "HEAD", f"{remote}/{branch}"]
        ).strip()


def is_on_release_version() -> bool:
    git_tags = get_tags_of_current_commit()
    return any(MzVersion.is_valid_version_string(git_tag) for git_tag in git_tags)


def contains_commit(
    commit_sha: str,
    target: str = "HEAD",
    remote_url: str | None = None,
) -> bool:
    return is_ancestor(commit_sha, target)


def get_tagged_release_version(
    version_type: type[VERSION_TYPE],
) -> VERSION_TYPE | None:
    """
    This returns the release version if exactly this commit is tagged.
    If multiple release versions are present, the highest one will be returned.
    None will be returned if the commit is not tagged.
    """
    git_tags = get_tags_of_current_commit()

    versions: list[VERSION_TYPE] = []

    for git_tag in git_tags:
        if version_type.is_valid_version_string(git_tag):
            versions.append(version_type.parse(git_tag))

    if len(versions) == 0:
        return None

    if len(versions) > 1:
        print(
            "Warning! Commit is tagged with multiple release versions! Returning the highest."
        )

    return max(versions)


def get_commit_message(commit_sha: str) -> str | None:
    try:
        command = ["git", "log", "-1", "--pretty=format:%s", commit_sha]
        return spawn.capture(command, stderr=subprocess.DEVNULL).strip()
    except subprocess.CalledProcessError:
        # Sometimes mz_version() will report a Git SHA that is not available
        # in the current repository
        return None


def get_branch_name() -> str:
    """This may not work on Buildkite; consider using the same function from build_context."""
    command = ["git", "branch", "--show-current"]
    return spawn.capture(command).strip()


# Work tree mutation


def create_branch(name: str) -> None:
    spawn.runv(["git", "checkout", "-b", name])


def checkout(rev: str, path: str | None = None) -> None:
    """Git checkout the rev"""
    cmd = ["git", "checkout", rev]
    if path:
        cmd.extend(["--", path])
    spawn.runv(cmd)


def add_file(file: str) -> None:
    """Git add a file"""
    spawn.runv(["git", "add", file])


def commit_all_changed(message: str) -> None:
    """Commit all changed files with the given message"""
    spawn.runv(["git", "commit", "-a", "-m", message])


def tag_annotated(tag: str) -> None:
    """Create an annotated tag on HEAD"""
    spawn.runv(["git", "tag", "-a", "-m", tag, tag])
