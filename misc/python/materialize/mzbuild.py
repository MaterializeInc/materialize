# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The implementation of the mzbuild system for Docker images.

For an overview of what mzbuild is and why it exists, see the [user-facing
documentation][user-docs].

[user-docs]: https://github.com/MaterializeInc/materialize/blob/main/doc/developer/mzbuild.md
"""

import argparse
import base64
import collections
import fcntl
import hashlib
import io
import json
import multiprocessing
import os
import platform
import re
import selectors
import shutil
import stat
import subprocess
import sys
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from enum import Enum, auto
from functools import cache
from pathlib import Path
from tempfile import TemporaryFile
from threading import Lock
from typing import IO, Any, NoReturn, cast

import requests
import yaml
from requests.auth import HTTPBasicAuth

from materialize import MZ_ROOT, buildkite, cargo, git, rustc_flags, spawn, ui, xcompile
from materialize.docker import check_image_publishing, image_registry, image_suffix
from materialize.rustc_flags import Sanitizer
from materialize.xcompile import Arch, target

GHCR_PREFIX = "ghcr.io/materializeinc/"


class RustIncrementalBuildFailure(Exception):
    """A build failure that corrupted incremental artifacts explain. Recovering
    requires clearing the cargo target directories before retrying."""


class CargoRegistryFetchFailure(Exception):
    """A crates.io fetch that failed for transport reasons. Retrying recovers,
    and the target directories must be kept: nothing in them is corrupted."""


def raise_if_retryable_build_failure(output: str) -> None:
    """Raises `RustIncrementalBuildFailure` or `CargoRegistryFetchFailure` if
    the output of a failed cargo invocation matches a known signature."""
    incremental_build_failure_msgs = [
        "panicked at compiler/rustc_metadata/src/rmeta/def_path_hash_map.rs",
        "Found unstable fingerprints for",
        "ld.lld: error: undefined symbol",
        "truncated or malformed archive",
        "signal: 11, SIGSEGV",
    ]
    registry_fetch_failure_msgs = [
        "unable to update registry",
    ]
    # A cached build-script binary poisoned by cargo cache corruption dies
    # with a bare ENOENT before doing any work. Both halves are required,
    # and the error must be the exact bare line: "failed to run custom
    # build command" alone is any build-script bug, which a retry cannot
    # fix, and a build script that fails on a missing file with an error
    # context of its own produces the ENOENT in a "Caused by:" detail line
    # instead of the bare "Error:" line.
    custom_build_script_enoent = "failed to run custom build command" in output and any(
        line.strip() == "Error: No such file or directory (os error 2)"
        for line in output.splitlines()
    )
    if custom_build_script_enoent or any(
        msg in output for msg in incremental_build_failure_msgs
    ):
        raise RustIncrementalBuildFailure()
    if any(msg in output for msg in registry_fetch_failure_msgs):
        raise CargoRegistryFetchFailure()


def exit_for_retryable_build_failure(
    e: RustIncrementalBuildFailure | CargoRegistryFetchFailure,
) -> NoReturn:
    """Exits with 199, which Buildkite retries automatically (see
    mkpipeline.py), after clearing the cargo target directories if they are
    corrupted."""
    if isinstance(e, RustIncrementalBuildFailure):
        print(
            "--- Detected incremental build failure, clearing cargo target directories"
        )
        for dir in ["target", "target-xcompile"]:
            shutil.rmtree(MZ_ROOT / dir, ignore_errors=True)
    else:
        # Nothing on disk is corrupted, so keep the target directories. Wiping
        # them would turn a network blip into a full rebuild of the workspace,
        # here and in every later job that shares the agent's target directory.
        print("--- Detected transient cargo registry failure, retrying")
    sys.exit(199)


def run_and_detect_retryable_build_failure(
    cmd: list[str],
    cwd: str | Path,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess:
    """This function is complex since it prints out each line immediately to
    stdout/stderr, but still records them at the same time so that we can scan
    for known retryable build failures."""
    stdout_result = io.StringIO()
    stderr_result = io.StringIO()
    base_env = env if env is not None else os.environ
    p = subprocess.Popen(
        cmd,
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        env={**base_env, "CARGO_TERM_COLOR": "always", "RUSTC_COLOR": "always"},
    )

    sel = selectors.DefaultSelector()
    sel.register(p.stdout, selectors.EVENT_READ)  # type: ignore
    sel.register(p.stderr, selectors.EVENT_READ)  # type: ignore
    assert p.stdout is not None
    assert p.stderr is not None
    os.set_blocking(p.stdout.fileno(), False)
    os.set_blocking(p.stderr.fileno(), False)
    running = True
    while running:
        for key, val in sel.select():
            output = io.StringIO()
            running = False
            while True:
                new_output = key.fileobj.read(1024)  # type: ignore
                if not new_output:
                    break
                output.write(new_output)
            contents = output.getvalue()
            output.close()
            if not contents:
                continue
            # Keep running as long as stdout or stderr have any content
            running = True
            if key.fileobj is p.stdout:
                print(
                    contents,
                    end="",
                    flush=True,
                )
                stdout_result.write(contents)
            else:
                print(
                    contents,
                    end="",
                    file=sys.stderr,
                    flush=True,
                )
                stderr_result.write(contents)
    p.wait()
    retcode = p.poll()
    assert retcode is not None
    stdout_contents = stdout_result.getvalue()
    stdout_result.close()
    stderr_contents = stderr_result.getvalue()
    stderr_result.close()
    if retcode:
        raise_if_retryable_build_failure(stdout_contents + stderr_contents)
        raise subprocess.CalledProcessError(
            retcode, p.args, output=stdout_contents, stderr=stderr_contents
        )
    return subprocess.CompletedProcess(
        p.args, retcode, stdout_contents, stderr_contents
    )


class Fingerprint(bytes):
    """A SHA-1 hash of the inputs to an `Image`.

    The string representation uses base32 encoding to distinguish mzbuild
    fingerprints from Git's hex encoded SHA-1 hashes while still being
    URL safe.
    """

    def __str__(self) -> str:
        return base64.b32encode(self).decode()


class Profile(Enum):
    RELEASE = auto()
    OPTIMIZED = auto()
    DEV = auto()


class RepositoryDetails:
    """Immutable details about a `Repository`.

    Used internally by mzbuild.

    Attributes:
        root: The path to the root of the repository.
        arch: The CPU architecture to build for.
        profile: What profile the repository is being built with.
        coverage: Whether the repository has code coverage instrumentation
            enabled.
        sanitizer: Whether to use a sanitizer (address, hwaddress, cfi, thread, leak, memory, none)
        antithesis: Whether to build the Rust binaries for Antithesis.
        cargo_workspace: The `cargo.Workspace` associated with the repository.
        cargo_builds: The `CargoBuild` actions of all images in the repository.
        image_registry: The Docker image registry to pull images from and push
            images to.
        image_prefix: A prefix to apply to all Docker image names.
    """

    def __init__(
        self,
        root: Path,
        arch: Arch,
        profile: Profile,
        coverage: bool,
        sanitizer: Sanitizer,
        image_registry: str,
        image_prefix: str,
        antithesis: bool,
    ):
        self.root = root
        self.arch = arch
        self.profile = profile
        self.coverage = coverage
        self.sanitizer = sanitizer
        self.antithesis = antithesis
        self.cargo_workspace = cargo.Workspace(root)
        self.cargo_builds: list[CargoBuild] = []
        self.image_registry = image_registry
        self.image_prefix = image_prefix
        self.image_suffix = image_suffix()

    def build(
        self,
        subcommand: str,
        rustflags: list[str],
        channel: str | None = None,
        extra_env: dict[str, str] = {},
        extra_cflags: list[str] = [],
    ) -> list[str]:
        """Start a build invocation for the configured architecture."""
        return xcompile.cargo(
            arch=self.arch,
            channel=channel,
            subcommand=subcommand,
            rustflags=rustflags,
            extra_env=extra_env,
            extra_cflags=extra_cflags,
        )

    def tool(self, name: str) -> list[str]:
        """Start a binutils tool invocation for the configured architecture."""
        if platform.system() != "Linux":
            # We can't use the local tools from macOS to build a Linux executable
            return ["bin/ci-builder", "run", "stable", name]
        # If we're on Linux, trust that the tools are installed instead of
        # loading the slow ci-builder. If you don't have compilation tools
        # installed you can still run `bin/ci-builder run stable
        # bin/mzcompose ...`, and most likely the Cargo build will already
        # fail earlier if you don't have compilation tools installed and
        # run without the ci-builder.
        return [name]

    def builder(self, args: list[str]) -> list[str]:
        """Start an invocation of `args` inside the ci-builder for the
        configured architecture, from the repository root.

        Unlike `build`, this enters the ci-builder on macOS too, so `args` can
        rely on files that only the ci-builder image provides.
        """
        if "MZ_DEV_CI_BUILDER" in os.environ:
            return args
        return [
            "env",
            f"MZ_DEV_CI_BUILDER_ARCH={self.arch}",
            "bin/ci-builder",
            "run",
            "stable",
            *args,
        ]

    def cargo_target_dir(self) -> Path:
        """Determine the path to the target directory for Cargo."""
        return self.root / "target-xcompile" / xcompile.target(self.arch)

    def rewrite_builder_path_for_host(self, path: Path) -> Path:
        """Rewrite a path that is relative to the target directory inside the
        builder to a path that is relative to the target directory on the host.

        If path does is not relative to the target directory inside the builder,
        it is returned unchanged.
        """
        builder_target_dir = Path("/mnt/build") / xcompile.target(self.arch)
        try:
            return self.cargo_target_dir() / path.relative_to(builder_target_dir)
        except ValueError:
            return path


@cache
def docker_images() -> set[str]:
    """List the Docker images available on the local machine."""
    return set(
        spawn.capture(["docker", "images", "--format", "{{.Repository}}:{{.Tag}}"])
        .strip()
        .split("\n")
    )


KNOWN_DOCKER_IMAGES_FILE = Path(MZ_ROOT / "known-docker-images.txt")
_known_docker_images: set[str] | None = None
_known_docker_images_lock = Lock()


def is_docker_image_pushed(name: str) -> bool:
    """Check whether the named image is pushed to Docker Hub.

    Note that this operation requires a rather slow network request.
    """
    global _known_docker_images

    if _known_docker_images is None:
        with _known_docker_images_lock:
            if not KNOWN_DOCKER_IMAGES_FILE.exists():
                _known_docker_images = set()
            else:
                with KNOWN_DOCKER_IMAGES_FILE.open() as f:
                    _known_docker_images = set(line.strip() for line in f)

    if name in _known_docker_images:
        return True

    if ":" not in name:
        image, tag = name, "latest"
    else:
        image, tag = name.rsplit(":", 1)

    dockerhub_username = os.getenv("DOCKERHUB_USERNAME")
    dockerhub_token = os.getenv("DOCKERHUB_ACCESS_TOKEN")

    exists: bool = False

    try:
        if dockerhub_username and dockerhub_token:
            response = requests.head(
                f"https://registry-1.docker.io/v2/{image}/manifests/{tag}",
                headers={
                    "Accept": "application/vnd.docker.distribution.manifest.v2+json",
                },
                auth=HTTPBasicAuth(dockerhub_username, dockerhub_token),
                timeout=10,
            )
        else:
            token = requests.get(
                "https://auth.docker.io/token",
                params={
                    "service": "registry.docker.io",
                    "scope": f"repository:{image}:pull",
                },
                timeout=10,
            ).json()["token"]
            response = requests.head(
                f"https://registry-1.docker.io/v2/{image}/manifests/{tag}",
                headers={
                    "Accept": "application/vnd.docker.distribution.manifest.v2+json",
                    "Authorization": f"Bearer {token}",
                },
                timeout=10,
            )

        if response.status_code in (401, 429, 500, 502, 503, 504):
            # Fall back to 5x slower method
            proc = subprocess.run(
                ["docker", "manifest", "inspect", name],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=dict(os.environ, DOCKER_CLI_EXPERIMENTAL="enabled"),
            )
            exists = proc.returncode == 0
        else:
            exists = response.status_code == 200

    except Exception as e:
        print(f"Error checking Docker image: {e}")
        return False

    if exists:
        with _known_docker_images_lock:
            _known_docker_images.add(name)
            with KNOWN_DOCKER_IMAGES_FILE.open("a") as f:
                print(name, file=f)

    return exists


def is_ghcr_image_pushed(name: str) -> bool:
    global _known_docker_images

    if _known_docker_images is None:
        with _known_docker_images_lock:
            if not KNOWN_DOCKER_IMAGES_FILE.exists():
                _known_docker_images = set()
            else:
                with KNOWN_DOCKER_IMAGES_FILE.open() as f:
                    _known_docker_images = set(line.strip() for line in f)

    name_without_ghcr = name.removeprefix("ghcr.io/")
    if name in _known_docker_images:
        return True

    if ":" not in name_without_ghcr:
        image, tag = name_without_ghcr, "latest"
    else:
        image, tag = name_without_ghcr.rsplit(":", 1)

    exists: bool = False

    try:
        token = requests.get(
            "https://ghcr.io/token",
            params={
                "scope": f"repository:{image}:pull",
            },
            timeout=10,
        ).json()["token"]
        response = requests.head(
            f"https://ghcr.io/v2/{image}/manifests/{tag}",
            headers={"Authorization": f"Bearer {token}"},
            timeout=10,
        )

        if response.status_code in (401, 429, 500, 502, 503, 504):
            # Fall back to 5x slower method
            proc = subprocess.run(
                ["docker", "manifest", "inspect", name],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                env=dict(os.environ, DOCKER_CLI_EXPERIMENTAL="enabled"),
            )
            exists = proc.returncode == 0
        else:
            exists = response.status_code == 200

    except Exception as e:
        print(f"Error checking Docker image: {e}")
        return False

    if exists:
        with _known_docker_images_lock:
            _known_docker_images.add(name)
            with KNOWN_DOCKER_IMAGES_FILE.open("a") as f:
                print(name, file=f)

    return exists


# Registry HTTP statuses that indicate a transient problem rather than a
# definitive answer about visibility, so the public check retries instead of
# concluding the image is private.
_TRANSIENT_REGISTRY_STATUSES = frozenset({429, 500, 502, 503, 504})


def _get_with_retries(url: str, **kwargs: Any) -> requests.Response | None:
    """GET `url`, retrying transient failures; returns None if all retries fail."""
    for sleep_time in [2, 5, 10, None]:
        try:
            response = requests.get(url, timeout=10, **kwargs)
        except requests.RequestException as e:
            if sleep_time is None:
                print(f"Error requesting {url}: {e}")
                return None
        else:
            if response.status_code not in _TRANSIENT_REGISTRY_STATUSES:
                return response
        if sleep_time is not None:
            time.sleep(sleep_time)
    return None


# These intentionally do *not* share code with `is_*_image_pushed`: those check
# existence, authenticate when possible, and cache hits in `known-docker-images`.
# These check *public visibility*, so they must stay anonymous (no auth
# fallback) and uncached. They return a tri-state so callers can tell a private
# repo (actionable) apart from a registry blip (retry the build), see
# `_get_with_retries` returning None:
#   True  -> definitively public
#   False -> definitively not public (private, or repo does not exist)
#   None  -> could not determine (transient registry/network error)


def _json_dict_or_none(response: requests.Response) -> dict[str, Any] | None:
    """Parse `response` as a JSON object, or None if the body isn't one.

    A malformed body must read as "couldn't determine" (None), not crash the
    caller out of the tri-state handling and fail the whole build.
    """
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def is_docker_image_public(name: str) -> bool | None:
    """Whether the Docker Hub repository for `name` is public (tri-state).

    Reads repository metadata (`is_private`) via the Hub API rather than the
    registry, which both avoids the registry's anonymous pull-rate limit (see
    `mz_image_tag_exists`) and is tag-independent. A 404 means the repo is
    private or absent; transient errors yield None rather than a false "private".
    """
    repo = name.rsplit(":", 1)[0]
    response = _get_with_retries(f"https://hub.docker.com/v2/repositories/{repo}/")
    if response is None:
        return None
    if response.status_code == 404:
        return False
    if response.status_code != 200:
        return None
    body = _json_dict_or_none(response)
    return None if body is None else not body.get("is_private", True)


def is_ghcr_image_public(name: str) -> bool | None:
    """Whether the GHCR repository for `name` is public (tri-state).

    Requests an *anonymous* pull token and lists tags: a public repo authorizes
    the anonymous client (200), a private or missing one rejects it (401/403/404).
    Like the Docker Hub check, this is tag-independent.
    """
    image = name.removeprefix("ghcr.io/").rsplit(":", 1)[0]
    token_response = _get_with_retries(
        "https://ghcr.io/token", params={"scope": f"repository:{image}:pull"}
    )
    if token_response is None:
        return None
    if token_response.status_code in (401, 403):
        return False
    if token_response.status_code != 200:
        return None
    body = _json_dict_or_none(token_response)
    if body is None or "token" not in body:
        return None
    token = body["token"]
    response = _get_with_retries(
        f"https://ghcr.io/v2/{image}/tags/list",
        params={"n": 1},
        headers={"Authorization": f"Bearer {token}"},
    )
    if response is None:
        return None
    if response.status_code == 200:
        return True
    if response.status_code in (401, 403, 404):
        return False
    return None


def chmod_x(path: Path) -> None:
    """Set the executable bit on a file or directory."""
    # https://stackoverflow.com/a/30463972/1122351
    mode = os.stat(path).st_mode
    mode |= (mode & 0o444) >> 2  # copy R bits to X
    os.chmod(path, mode)


class PreImage:
    """An action to run before building a Docker image.

    Args:
        rd: The `RepositoryDetails` for the repository.
        path: The path to the `Image` associated with this action.
    """

    def __init__(self, rd: RepositoryDetails, path: Path):
        self.rd = rd
        self.path = path

    @classmethod
    def prepare_batch(cls, instances: list["PreImage"]) -> Any:
        """Prepare a batch of actions.

        This is useful for `PreImage` actions that are more efficient when
        their actions are applied to several images in bulk.

        Returns an arbitrary output that is passed to `PreImage.run`.
        """
        pass

    def run(self, prep: Any) -> None:
        """Perform the action.

        Args:
            prep: Any prep work returned by `prepare_batch`.
        """
        pass

    def inputs(self) -> set[str]:
        """Return the files which are considered inputs to the action."""
        raise NotImplementedError

    def extra(self) -> str:
        """Returns additional data for incorporation in the fingerprint."""
        return ""


class Copy(PreImage):
    """A `PreImage` action which copies files from a directory.

    See doc/developer/mzbuild.md for an explanation of the user-facing
    parameters.
    """

    def __init__(self, rd: RepositoryDetails, path: Path, config: dict[str, Any]):
        super().__init__(rd, path)

        self.source = config.pop("source", None)
        if self.source is None:
            raise ValueError("mzbuild config is missing 'source' argument")

        self.destination = config.pop("destination", None)
        if self.destination is None:
            raise ValueError("mzbuild config is missing 'destination' argument")

        self.matching = config.pop("matching", "*")

    def run(self, prep: Any) -> None:
        super().run(prep)
        for src in self._source_files():
            dst = self.path / self.destination / src
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(self.rd.root / self.source / src, dst)

    def _source_files(self) -> set[str]:
        """The files to copy, relative to `source`."""
        return set(git.expand_globs(self.rd.root / self.source, self.matching))

    def inputs(self) -> set[str]:
        return {str(Path(self.source) / src) for src in self._source_files()}


class CargoPreImage(PreImage):
    """A `PreImage` action that uses Cargo."""

    @staticmethod
    @cache
    def _cargo_shared_inputs() -> frozenset[str]:
        """Resolve shared Cargo inputs once and cache the result.

        This expands the 'ci/builder' directory glob and filters out
        non-existent files like '.cargo/config', avoiding repeated
        git subprocess calls in fingerprint().
        """
        inputs: set[str] = set()
        inputs |= git.expand_globs(Path("."), "ci/builder/**")
        inputs.add("Cargo.toml")
        inputs.add("Cargo.lock")
        if Path(".cargo/config").exists():
            inputs.add(".cargo/config")
        return frozenset(inputs)

    def inputs(self) -> set[str]:
        return set(CargoPreImage._cargo_shared_inputs())

    def extra(self) -> str:
        # Cargo images depend on the release mode and whether
        # coverage/sanitizer is enabled.
        flags: list[str] = []
        if self.rd.profile == Profile.RELEASE:
            flags += "release"
        if self.rd.profile == Profile.OPTIMIZED:
            flags += "optimized"
        if self.rd.coverage:
            flags += "coverage"
        if self.rd.sanitizer != Sanitizer.none:
            flags += self.rd.sanitizer.value
        if self.rd.antithesis:
            flags += "antithesis"
        flags.sort()
        return ",".join(flags)


def sccache_enabled(rd: RepositoryDetails) -> bool:
    """Whether to compile through sccache's S3 cache.

    False outside the ci-builder, without `SCCACHE_BUCKET` and for tag builds.
    False for the release profile too, so a release build never links objects
    that another build wrote to the shared cache.
    """
    return (
        "MZ_DEV_CI_BUILDER" in os.environ
        and bool(os.getenv("SCCACHE_BUCKET"))
        and not ui.env_is_truthy("BUILDKITE_TAG")
        and rd.profile != Profile.RELEASE
    )


def sccache_recache_key() -> str:
    return f"sccache-recache-{os.environ['BUILDKITE_STEP_ID']}"


def sccache_env(rd: RepositoryDetails) -> dict[str, str]:
    """Environment that routes compiles through sccache, if enabled."""
    if not sccache_enabled(rd):
        return {}
    env = {
        "RUSTC_WRAPPER": str(MZ_ROOT / "misc" / "sccache" / "sccache"),
        "SCCACHE_ALLOW_INCREMENTAL": "cache",
        # With `--network host` the default TCP port is shared by every
        # container on the agent, so a build could use another checkout's server.
        "SCCACHE_SERVER_UDS": "/tmp/sccache.sock",
        # Compile locally if the server goes away during the build.
        # `start_sccache` handles a server that can't start at all.
        "SCCACHE_IGNORE_SERVER_IO_ERROR": "1",
        "CMAKE_C_COMPILER_LAUNCHER": "sccache",
        "CMAKE_CXX_COMPILER_LAUNCHER": "sccache",
    }
    # A failed compile may come from a bad cache entry, which a retry must
    # overwrite, see `request_sccache_recache`. Other retries, such as after a
    # lost agent or a registry failure, keep using the cache.
    #
    # `CI_SCCACHE_RECACHE=1` overwrites an entry that compiles but is wrong. It
    # only works on a build that still has images to build.
    #
    # NOTE: `meta-data exists` exits with 100 for a key that is not set. Any
    # other failure, such as an API error, has to recache: with `== 0` it would
    # read as "not set" and the retry would fetch the bad entry again.
    if ui.env_is_truthy("CI_SCCACHE_RECACHE") or (
        int(os.getenv("BUILDKITE_RETRY_COUNT") or "0") > 0
        and subprocess.run(
            ["buildkite-agent", "meta-data", "exists", sccache_recache_key()]
        ).returncode
        != 100
    ):
        env["SCCACHE_RECACHE"] = "1"
    return env


def request_sccache_recache() -> None:
    """Make the retries of this Buildkite step recompile everything and
    overwrite the cache entries they use.

    Never raises, see `report_sccache_stats`.
    """
    if not buildkite.is_in_buildkite():
        return
    try:
        spawn.runv(["buildkite-agent", "meta-data", "set", sccache_recache_key(), "1"])
    except Exception as e:
        print(f"Failed to request recaching on retry: {e}")


def warn_sccache(message: str) -> None:
    """Print a warning about the cache and annotate the Buildkite build with it.

    Never raises. A failed annotation must not fail a build that can fall back
    to compiling without the cache.
    """
    print(f"sccache: {message}")
    if buildkite.is_in_buildkite():
        try:
            buildkite.add_annotation_raw("warning", f"sccache: {message}", "sccache")
        except Exception as e:
            print(f"Failed to annotate: {e}")


def start_sccache(env: dict[str, str]) -> bool:
    """Start the sccache server, returning whether it can read the cache.

    Without this, a bucket that the server can't read costs one failed server
    start per compiler invocation, in a build that stays green.
    """
    env = {**os.environ, **env}
    try:
        # A server left by an earlier build in this container makes the start
        # fail with "Address in use".
        subprocess.run(["sccache", "--stop-server"], env=env, capture_output=True)
        subprocess.run(["sccache", "--start-server"], env=env, check=True)
    except (OSError, subprocess.CalledProcessError) as e:
        warn_sccache(f"Building without the cache, the server failed to start: {e}")
        return False
    return True


def report_sccache_stats(env: dict[str, str]) -> None:
    """Print the sccache stats, and warn if the cache was not fully usable.

    Never raises. It runs while a build failure may be propagating, and an
    exception from here would replace the one that makes the job retry.
    """
    ui.section("sccache stats")
    env = {**os.environ, **env}
    try:
        subprocess.run(["sccache", "--show-stats"], env=env)
        stats = json.loads(
            subprocess.run(
                ["sccache", "--show-stats", "--stats-format=json"],
                env=env,
                check=True,
                capture_output=True,
            ).stdout
        )
        # A server that can write is "ReadWrite". One whose `PutObject` fails
        # is "ReadOnly", and one that could not start is `None`.
        mode = stats["effective_cache_mode"]
        counters = stats["stats"]
        # NOTE: `cache_errors` also counts compiles whose preprocessor fails,
        # which every cold build has. Failed reads are in `cache_read_errors`.
        errors = {
            "cache_read_errors": counters["cache_read_errors"],
            "cache_write_errors": counters["cache_write_errors"],
            "cache_timeouts": counters["cache_timeouts"],
        }
        if mode != "ReadWrite" or any(errors.values()):
            warn_sccache(f"The cache was not fully usable: mode {mode}, {errors}")
    except Exception as e:
        print(f"Failed to report the sccache stats: {e}")


def glob_profile_dirs(rd: RepositoryDetails, pattern: str) -> list[Path]:
    """Match `pattern` in each of Cargo's profile directories.

    These are `target-xcompile/<profile>` for what Cargo builds for the host,
    such as build scripts and proc macros, and
    `target-xcompile/<triple>/<profile>` for the target.
    """
    target = rd.root / "target-xcompile"
    return [*target.glob(f"*/{pattern}"), *target.glob(f"*/*/{pattern}")]


def remove_incremental_state(rd: RepositoryDetails) -> None:
    """Delete rustc's incremental state, so that sccache uploads only what a
    compile from scratch produces.

    A cache miss reuses the local incremental state, and stale state can make
    rustc produce a bad rlib, which every later build with the same inputs
    would then fetch.
    """
    for path in glob_profile_dirs(rd, "incremental"):
        shutil.rmtree(path)


def remove_profile_dirs(rd: RepositoryDetails) -> None:
    """Delete Cargo's profile directories, so that a retried build recompiles
    everything and `SCCACHE_RECACHE` overwrites every cache entry it uses.

    Cargo doesn't run rustc for a unit whose fingerprint is fresh. A bad rlib
    that the previous attempt fetched would be linked again, and never
    overwritten in the cache.
    """
    for path in glob_profile_dirs(rd, ".fingerprint"):
        shutil.rmtree(path.parent)


def remove_sccache_cmake_caches(rd: RepositoryDetails) -> None:
    """Delete the CMake caches of build scripts configured with sccache.

    CMake keeps a compiler launcher once it is in its cache, so a build without
    sccache would still compile through it. That fails on `CARGO_INCREMENTAL`,
    or on the missing binary in the builder image of an older revision. A cache
    without a launcher takes the one from the environment on its next
    configure, so the switch to sccache needs no cleanup.
    """
    for path in glob_profile_dirs(rd, "build/*/out/build/CMakeCache.txt"):
        if "COMPILER_LAUNCHER:STRING=sccache" in path.read_text(errors="replace"):
            path.unlink()


class CargoBuild(CargoPreImage):
    """A `PreImage` action that builds a single binary with Cargo.

    See doc/developer/mzbuild.md for an explanation of the user-facing
    parameters.
    """

    def __init__(self, rd: RepositoryDetails, path: Path, config: dict[str, Any]):
        super().__init__(rd, path)
        bin = config.pop("bin", [])
        self.bins = bin if isinstance(bin, list) else [bin]
        example = config.pop("example", [])
        self.examples = example if isinstance(example, list) else [example]
        self.strip = config.pop("strip", True)
        self.extract = config.pop("extract", {})
        self.builder_files = config.pop("builder-files", {})
        features = config.pop("features", [])
        self.features = features if isinstance(features, list) else [features]

        if len(self.bins) == 0 and len(self.examples) == 0:
            raise ValueError("mzbuild config is missing pre-build target")

    @staticmethod
    def generate_cargo_build_command(
        rd: RepositoryDetails,
        bins: list[str],
        examples: list[str],
        features: list[str] | None = None,
        sccache: dict[str, str] = {},
    ) -> list[str]:
        rustflags = (
            rustc_flags.coverage
            if rd.coverage
            else (
                rustc_flags.sanitizer[rd.sanitizer]
                if rd.sanitizer != Sanitizer.none
                else ["--cfg=tokio_unstable"]
            )
        )
        cflags = (
            [
                f"--target={target(rd.arch)}",
                "-fuse-ld=lld",
            ]
            + rustc_flags.sanitizer_cflags[rd.sanitizer]
            if rd.sanitizer != Sanitizer.none
            else []
        )
        extra_env = (
            {
                "CFLAGS": " ".join(cflags),
                "CXXFLAGS": " ".join(cflags),
                "LDFLAGS": " ".join(cflags),
                "CXXSTDLIB": "stdc++",
                "CC": "cc",
                "CXX": "c++",
                "CPP": "clang-cpp-19",
                "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER": "cc",
                "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER": "cc",
                "PATH": "/sanshim:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
                "TSAN_OPTIONS": "report_bugs=0",  # build-scripts fail
            }
            if rd.sanitizer != Sanitizer.none
            else {}
        )
        extra_cflags: list[str] = []

        # clang/lld `-22` suffixes must match the LLVM version of the rustc in
        # rust-version (root Cargo.toml) and the apt.llvm.org release in
        # ci/builder/Dockerfile.
        if (
            rd.profile == Profile.RELEASE
            and rd.sanitizer == Sanitizer.none
            and not rd.coverage
            and not rd.antithesis
        ):
            rustflags += [
                "-Clinker-plugin-lto",
            ]
            extra_cflags = ["-flto=thin"]
            extra_env = {
                "CC": "clang-22",
                "CXX": "clang++-22",
                "AR": "llvm-ar-22",
                "RANLIB": "llvm-ranlib-22",
                # `-static-libstdc++` is unused when clang links a C program,
                # and jemalloc's configure runs its `strerror_r` link checks
                # with `-Werror`. Without `-Wno-unused-command-line-argument`
                # both checks fail and configure aborts with "cannot determine
                # return type of strerror_r".
                "LDFLAGS": "--ld-path=/usr/bin/ld.lld-22 -static-libstdc++ -Wno-unused-command-line-argument",
                "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER": "/usr/local/bin/clang-lld-22",
                "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER": "/usr/local/bin/clang-lld-22",
            }

        if rd.antithesis:
            rustflags = [*rustflags, *rustc_flags.antithesis]
            # AWS-LC seeds from CPU jitter by default and aborts when its
            # health tests fail, as they do on Antithesis's deterministic CPU.
            extra_env = {**extra_env, "AWS_LC_SYS_NO_JITTER_ENTROPY": "1"}
            features = [*(features or []), "mz-ore/antithesis"]

        if sccache_enabled(rd):
            # Line tables shrink the cache entries of C and C++ dependencies.
            # They stay when the server fails to start: the cc crate tracks
            # these flags, so dropping them would rebuild every such dependency.
            triple = target(rd.arch).replace("-", "_")
            extra_env = {
                **extra_env,
                f"CFLAGS_{triple}": "-g1",
                f"CXXFLAGS_{triple}": "-g1",
            }
        extra_env = {**extra_env, **sccache}
        cargo_build = rd.build(
            "build",
            channel=None,
            rustflags=rustflags,
            extra_env=extra_env,
            extra_cflags=extra_cflags,
        )

        packages = set()
        for bin in bins:
            cargo_build.extend(["--bin", bin])
            packages.add(rd.cargo_workspace.crate_for_bin(bin).name)
        for example in examples:
            cargo_build.extend(["--example", example])
            packages.add(rd.cargo_workspace.crate_for_example(example).name)
        if sccache:
            # Cargo unifies features over the selected packages. Selecting
            # those of all images gives shared crates the same features, and
            # cache keys, whichever images are built.
            # NOTE: Without sccache this would only add compiles (`mz` alone:
            # 451 to 735), so there an image's features still depend on which
            # images are built with it, under the same tag.
            for build in rd.cargo_builds:
                for bin in build.bins:
                    packages.add(rd.cargo_workspace.crate_for_bin(bin).name)
                for example in build.examples:
                    packages.add(rd.cargo_workspace.crate_for_example(example).name)
        cargo_build.extend(f"--package={p}" for p in packages)

        if rd.profile == Profile.RELEASE:
            cargo_build.append("--release")
        if rd.profile == Profile.OPTIMIZED:
            cargo_build.extend(["--profile", "optimized"])
        if rd.sanitizer != Sanitizer.none:
            # ASan doesn't work with jemalloc
            cargo_build.append("--no-default-features")
            # Uses more memory, so reduce the number of jobs
            cargo_build.extend(
                ["--jobs", str(round(multiprocessing.cpu_count() * 2 / 3))]
            )
        if features:
            cargo_build.append(f"--features={','.join(features)}")

        return cargo_build

    @classmethod
    def prepare_batch(cls, instances: list["PreImage"]) -> dict[str, Any]:
        super().prepare_batch(instances)

        if not instances:
            return {}

        # Building all binaries and examples in the same `cargo build` command
        # allows Cargo to link in parallel with other work, which can
        # meaningfully speed up builds.

        rd: RepositoryDetails | None = None
        builds = cast(list[CargoBuild], instances)
        bins = set()
        examples = set()
        features = set()
        for build in builds:
            if not rd:
                rd = build.rd
            bins.update(build.bins)
            examples.update(build.examples)
            features.update(build.features)
        assert rd

        ui.section(f"Common build for: {', '.join(bins | examples)}")

        sccache = sccache_env(rd)
        # Decided before the fallback below. A recache attempt whose server
        # fails to start would otherwise link the previous attempt's bad rlib
        # again.
        recache = "SCCACHE_RECACHE" in sccache
        if sccache and not start_sccache(sccache):
            sccache = {}

        cargo_build = cls.generate_cargo_build_command(
            rd,
            list(bins),
            list(examples),
            list(features) if features else None,
            sccache,
        )

        if recache:
            remove_profile_dirs(rd)
        elif sccache:
            remove_incremental_state(rd)
        else:
            # Left behind by a build with sccache that was killed.
            remove_sccache_cmake_caches(rd)
        try:
            run_and_detect_retryable_build_failure(cargo_build, cwd=rd.root)

            # Re-run with JSON-formatted messages and capture the output so we
            # can later analyze the build artifacts in `run`. This should be
            # nearly instantaneous since we just compiled above with the same
            # crates and features. (We don't want to do the compile above with
            # JSON-formatted messages because it wouldn't be human readable.)
            json_output = spawn.capture(
                cargo_build + ["--message-format=json"],
                cwd=rd.root,
            )
        except CargoRegistryFetchFailure:
            raise
        except Exception:
            if sccache:
                request_sccache_recache()
            raise
        finally:
            if sccache:
                report_sccache_stats(sccache)
                # Builds of older revisions don't run this cleanup themselves.
                # Must not raise, see `report_sccache_stats`.
                try:
                    remove_sccache_cmake_caches(rd)
                except OSError as e:
                    print(f"Failed to remove the sccache CMake caches: {e}")
        prep = {"cargo": json_output}

        return prep

    def build(self, build_output: dict[str, Any]) -> None:
        cargo_profile = (
            "release"
            if self.rd.profile == Profile.RELEASE
            else "optimized" if self.rd.profile == Profile.OPTIMIZED else "debug"
        )

        def copy(src: Path, relative_dst: Path) -> None:
            exe_path = self.path / relative_dst
            exe_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(src, exe_path)

            if self.strip and not self.rd.antithesis:
                # The debug information is large enough that it slows down CI,
                # since we're packaging these binaries up into Docker images and
                # shipping them around.
                spawn.runv(
                    [*self.rd.tool("strip"), "--strip-debug", exe_path],
                    cwd=self.rd.root,
                )
            else:
                # Even if we've been asked not to strip the binary, remove the
                # `.debug_pubnames` and `.debug_pubtypes` sections. These are just
                # indexes that speed up launching a debugger against the binary,
                # and we're happy to have slower debugger start up in exchange for
                # smaller binaries. Plus the sections have been obsoleted by a
                # `.debug_names` section in DWARF 5, and so debugger support for
                # `.debug_pubnames`/`.debug_pubtypes` is minimal anyway.
                # See: https://github.com/rust-lang/rust/issues/46034
                spawn.runv(
                    [
                        *self.rd.tool("objcopy"),
                        # Antithesis found no source locations in the DWARF
                        # that the linker compressed with zstd.
                        *(
                            ["--decompress-debug-sections"]
                            if self.rd.antithesis
                            else []
                        ),
                        "-R",
                        ".debug_pubnames",
                        "-R",
                        ".debug_pubtypes",
                        exe_path,
                    ],
                    cwd=self.rd.root,
                )

        for bin in self.bins:
            src_path = self.rd.cargo_target_dir() / cargo_profile / bin
            copy(src_path, bin)
        for example in self.examples:
            src_path = (
                self.rd.cargo_target_dir() / cargo_profile / Path("examples") / example
            )
            copy(src_path, Path("examples") / example)

        for src, dst in self.builder_files.items():
            dst_path = self.path / dst
            dst_path.parent.mkdir(parents=True, exist_ok=True)
            spawn.runv(
                self.rd.builder(["cp", src, str(dst_path.relative_to(self.rd.root))]),
                cwd=self.rd.root,
            )

        if self.extract:
            cargo_build_json_output = build_output["cargo"]

            target_dir = self.rd.cargo_target_dir()
            for line in cargo_build_json_output.split("\n"):
                if line.strip() == "" or not line.startswith("{"):
                    continue
                message = json.loads(line)
                if message["reason"] != "build-script-executed":
                    continue
                out_dir = self.rd.rewrite_builder_path_for_host(
                    Path(message["out_dir"])
                )
                if not out_dir.is_relative_to(target_dir):
                    # Some crates are built for both the host and the target.
                    # Ignore the built-for-host out dir.
                    continue
                # parse the package name from a package_id that looks like one of:
                # git+https://github.com/MaterializeInc/rust-server-sdk#launchdarkly-server-sdk@1.0.0
                # path+file:///Users/roshan/materialize/src/catalog#mz-catalog@0.0.0
                # registry+https://github.com/rust-lang/crates.io-index#num-rational@0.4.0
                # file:///path/to/my-package#0.1.0
                package_id = message["package_id"]
                if "@" in package_id:
                    package = package_id.split("@")[0].split("#")[-1]
                else:
                    package = message["package_id"].split("#")[0].split("/")[-1]
                for src, dst in self.extract.get(package, {}).items():
                    spawn.runv(["cp", "-R", out_dir / src, self.path / dst])

        self.acquired = True

    def run(self, prep: dict[str, Any]) -> None:
        super().run(prep)
        self.build(prep)

    @cache
    def inputs(self) -> set[str]:
        deps = set()

        for bin in self.bins:
            crate = self.rd.cargo_workspace.crate_for_bin(bin)
            deps |= self.rd.cargo_workspace.transitive_path_dependencies(crate)
        for example in self.examples:
            crate = self.rd.cargo_workspace.crate_for_example(example)
            deps |= self.rd.cargo_workspace.transitive_path_dependencies(
                crate, dev=True
            )

        inputs = super().inputs() | set(inp for dep in deps for inp in dep.inputs())
        if self.rd.antithesis:
            inputs.add("misc/python/materialize/rustc_flags.py")
        return inputs


class Image:
    """A Docker image whose build and dependencies are managed by mzbuild.

    An image corresponds to a directory in a repository that contains a
    `mzbuild.yml` file. This directory is called an "mzbuild context."

    Attributes:
        name: The name of the image.
        publish: Whether the image should be pushed to Docker Hub.
        depends_on: The names of the images upon which this image depends.
        root: The path to the root of the associated `Repository`.
        path: The path to the directory containing the `mzbuild.yml`
            configuration file.
        pre_images: Optional actions to perform before running `docker build`.
        build_args: An optional list of --build-arg to pass to the dockerfile
    """

    _DOCKERFILE_MZFROM_RE = re.compile(rb"^MZFROM\s*(\S+)")

    _context_files_cache: set[str] | None

    def __init__(self, rd: RepositoryDetails, path: Path):
        self.rd = rd
        self.path = path
        self._context_files_cache = None
        self.pre_images: list[PreImage] = []
        with open(self.path / "mzbuild.yml") as f:
            data = yaml.safe_load(f)
            self.name: str = data.pop("name")
            self.publish: bool = data.pop("publish", True)
            self.description: str | None = data.pop("description", None)
            self.mainline: bool = data.pop("mainline", True)
            for pre_image in data.pop("pre-image", []):
                typ = pre_image.pop("type", None)
                if typ == "cargo-build":
                    self.pre_images.append(CargoBuild(self.rd, self.path, pre_image))
                elif typ == "copy":
                    self.pre_images.append(Copy(self.rd, self.path, pre_image))
                else:
                    raise ValueError(
                        f"mzbuild config in {self.path} has unknown pre-image type"
                    )
            self.build_args = data.pop("build-args", {})

        if re.search(r"[^A-Za-z0-9\-]", self.name):
            raise ValueError(
                f"mzbuild image name {self.name} contains invalid character; only alphanumerics and hyphens allowed"
            )

        self.depends_on: list[str] = []
        with open(self.path / "Dockerfile", "rb") as f:
            for line in f:
                match = self._DOCKERFILE_MZFROM_RE.match(line)
                if match:
                    self.depends_on.append(match.group(1).decode())

    def sync_description(self) -> None:
        """Sync the description to Docker Hub if the image is publishable
        and a README.md file exists."""

        if not self.publish:
            ui.say(f"{self.name} is not publishable")
            return

        readme_path = self.path / "README.md"
        has_readme = readme_path.exists()
        if not has_readme:
            ui.say(f"{self.name} has no README.md or description")
            return

        docker_config = os.getenv("DOCKER_CONFIG")
        spawn.runv(
            [
                "docker",
                "pushrm",
                f"--file={readme_path}",
                *([f"--config={docker_config}/config.json"] if docker_config else []),
                *([f"--short={self.description}"] if self.description else []),
                self.docker_name(),
            ]
        )

    def docker_name(self, tag: str | None = None) -> str:
        """Return the name of the image on Docker Hub at the given tag."""
        name = f"{self.rd.image_registry}/{self.rd.image_prefix}{self.name}{self.rd.image_suffix}"
        if tag:
            name += f":{tag}"
        return name


class ResolvedImage:
    """An `Image` whose dependencies have been resolved.

    Attributes:
        image: The underlying `Image`.
        acquired: Whether the image is available locally.
        dependencies: A mapping from dependency name to `ResolvedImage` for
            each of the images that `image` depends upon.
    """

    def __init__(self, image: Image, dependencies: Iterable["ResolvedImage"]):
        self.image = image
        self.acquired = False
        self.dependencies = {}
        for d in dependencies:
            self.dependencies[d.name] = d

    def __repr__(self) -> str:
        return f"ResolvedImage<{self.spec()}>"

    @property
    def name(self) -> str:
        """The name of the underlying image."""
        return self.image.name

    @property
    def publish(self) -> bool:
        """Whether the underlying image should be pushed to Docker Hub."""
        return self.image.publish

    @cache
    def spec(self) -> str:
        """Return the "spec" for the image.

        A spec is the unique identifier for the image given its current
        fingerprint. It is a valid Docker Hub name.
        """
        return self.image.docker_name(tag=f"mzbuild-{self.fingerprint()}")

    def write_dockerfile(self) -> IO[bytes]:
        """Render the Dockerfile without mzbuild directives.

        Returns:
            file: A handle to a temporary file containing the adjusted
                Dockerfile."""
        with open(self.image.path / "Dockerfile", "rb") as f:
            lines = f.readlines()
        f = TemporaryFile()
        for line in lines:
            match = Image._DOCKERFILE_MZFROM_RE.match(line)
            if match:
                image = match.group(1).decode()
                spec = self.dependencies[image].spec()
                line = Image._DOCKERFILE_MZFROM_RE.sub(b"FROM %b" % spec.encode(), line)
            f.write(line)
        f.seek(0)
        return f

    def build(self, prep: dict[type[PreImage], Any], push: bool = False) -> None:
        """Build the image from source.

        Requires that the caller has already acquired all dependencies and
        prepared all `PreImage` actions via `PreImage.prepare_batch`.
        """
        if push:
            check_image_publishing()
        # Use a file lock to prevent parallel mzcompose processes from
        # racing on git clean / copy / strip for the same image directory.
        lock_dir = self.image.rd.root / "target" / "mzbuild-locks"
        lock_dir.mkdir(parents=True, exist_ok=True)
        profile = self.image.rd.profile.name.lower()
        lock_path = lock_dir / f"{self.image.name}-{profile}.lock"
        with open(lock_path, "w") as lock_file:
            ui.say(f"Acquiring lock for {self.spec()}")
            fcntl.flock(lock_file, fcntl.LOCK_EX)
            try:
                self._build_locked(prep, push)
            finally:
                fcntl.flock(lock_file, fcntl.LOCK_UN)
        self.acquired = True
        docker_images().add(self.spec())

    def _build_locked(
        self, prep: dict[type[PreImage], Any], push: bool = False
    ) -> None:
        ui.section(f"Building {self.spec()}")
        spawn.runv(["git", "clean", "-ffdX", self.image.path])

        for pre_image in self.image.pre_images:
            pre_image.run(prep[type(pre_image)])
        build_args = {
            **self.image.build_args,
            "BUILD_PROFILE": self.image.rd.profile.name,
            "ARCH_GCC": str(self.image.rd.arch),
            "ARCH_GO": self.image.rd.arch.go_str(),
            "CI_SANITIZER": str(self.image.rd.sanitizer),
            "ANTITHESIS": "1" if self.image.rd.antithesis else "",
        }
        f = self.write_dockerfile()

        try:
            spawn.capture(["docker", "buildx", "version"])
        except subprocess.CalledProcessError:
            if push:
                print(
                    "docker buildx not found, required to push images. Installation: https://github.com/docker/buildx?tab=readme-ov-file#installing"
                )
                raise
            print(
                "docker buildx not found, you can install it to build faster. Installation: https://github.com/docker/buildx?tab=readme-ov-file#installing"
            )
            print("Falling back to docker build")
            cmd: Sequence[str] = [
                "docker",
                "build",
                "-f",
                "-",
                *(f"--build-arg={k}={v}" for k, v in build_args.items()),
                "-t",
                self.spec(),
                f"--platform=linux/{self.image.rd.arch.go_str()}",
                str(self.image.path),
            ]
        else:
            # `self.spec()` may already be ghcr-qualified (MZ_GHCR), so strip the
            # prefix before re-deriving each tag. Otherwise they double-prefix and
            # a dependent image's `FROM self.spec()` can't resolve the local build.
            spec = self.spec()
            if spec.startswith(GHCR_PREFIX):
                spec = spec.removeprefix(GHCR_PREFIX)
            docker_tag = f"docker.io/{spec}"
            ghcr_tag = f"{GHCR_PREFIX}{spec}"
            # Suffixed images are private and only go to Docker Hub.
            tags = (
                [docker_tag] if self.image.rd.image_suffix else [docker_tag, ghcr_tag]
            )
            cmd: Sequence[str] = [
                "docker",
                "buildx",
                "build",
                "--progress=plain",  # less noisy
                "-f",
                "-",
                *(f"--build-arg={k}={v}" for k, v in build_args.items()),
                *(arg for tag in tags for arg in ("-t", tag)),
                f"--platform=linux/{self.image.rd.arch.go_str()}",
                str(self.image.path),
                "--load",
            ]

        if not self.image.rd.image_suffix and (token := os.getenv("GITHUB_GHCR_TOKEN")):
            spawn.runv(
                [
                    "docker",
                    "login",
                    "ghcr.io",
                    "-u",
                    "materialize-bot",
                    "--password-stdin",
                ],
                stdin=token.encode(),
            )

        spawn.runv(cmd, stdin=f, stdout=sys.stderr.buffer)

        if push:
            # Push to both registries in parallel. With the docker driver,
            # the image is already in the local daemon after --load, so
            # docker push is the same mechanism buildx --push uses internally.
            pending = tags
            for sleep_time in [5, 10, 20, 40, 60, None]:
                procs = [
                    subprocess.Popen(
                        ["docker", "push", tag],
                        stdout=sys.stderr,
                        stderr=sys.stderr,
                    )
                    for tag in pending
                ]
                pending = [tag for tag, proc in zip(pending, procs) if proc.wait() != 0]
                if not pending:
                    break
                if sleep_time is None:
                    raise subprocess.CalledProcessError(
                        1, ["docker", "push", pending[0]]
                    )
                print(f"docker push failed for {pending}, retrying in {sleep_time}s")
                time.sleep(sleep_time)

    def try_pull(self, max_retries: int) -> bool:
        """Download the image if it does not exist locally. Returns whether it was found."""
        command = ["docker", "pull"]
        # --quiet skips printing the progress bar, which does not display well in CI.
        if ui.env_is_truthy("CI"):
            command.append("--quiet")
        command.append(self.spec())
        if not self.acquired:
            ui.header(f"Acquiring {self.spec()}")
            sleep_time = 1
            for retry in range(1, max_retries + 1):
                try:
                    spawn.runv(
                        command,
                        stdin=subprocess.DEVNULL,
                        stdout=sys.stderr.buffer,
                    )
                    self.acquired = True
                    docker_images().add(self.spec())
                    break
                except subprocess.CalledProcessError:
                    if retry < max_retries:
                        # There seems to be no good way to tell what error
                        # happened based on error code
                        # (https://github.com/docker/cli/issues/538) and we
                        # want to print output directly to terminal.
                        print(f"Retrying in {sleep_time}s ...")
                        time.sleep(sleep_time)
                        sleep_time = min(sleep_time * 2, 60)
                        continue
                    else:
                        break
        return self.acquired

    def is_published_if_necessary(self) -> bool:
        """Report whether the image exists on DockerHub & GHCR if it is publishable."""
        if not self.publish:
            return False
        spec = self.spec()
        if spec.startswith(GHCR_PREFIX):
            spec = spec.removeprefix(GHCR_PREFIX)
        ghcr_spec = f"{GHCR_PREFIX}{spec}"
        if is_docker_image_pushed(spec) and (
            self.image.rd.image_suffix or is_ghcr_image_pushed(ghcr_spec)
        ):
            ui.say(f"{spec} already exists")
            return True
        return False

    def is_public(self) -> tuple[bool | None, bool | None]:
        """Report whether the image's repo is public on (Docker Hub, GHCR).

        Each element is True (public), False (private/absent), or None (could
        not determine). Non-publishable images are reported as public on both,
        since they are never pushed and so the check does not apply to them.
        """
        if not self.publish:
            return (True, True)
        spec = self.spec()
        if spec.startswith(GHCR_PREFIX):
            spec = spec.removeprefix(GHCR_PREFIX)
        ghcr_spec = f"{GHCR_PREFIX}{spec}"
        return (is_docker_image_public(spec), is_ghcr_image_public(ghcr_spec))

    def run(
        self,
        args: list[str] = [],
        docker_args: list[str] = [],
        env: dict[str, str] = {},
    ) -> None:
        """Run a command in the image.

        Creates a container from the image and runs the command described by
        `args` in the image.
        """
        envs = []
        for key, val in env.items():
            envs.extend(["--env", f"{key}={val}"])
        spawn.runv(
            [
                "docker",
                "run",
                "--tty",
                "--rm",
                *envs,
                "--init",
                *docker_args,
                self.spec(),
                *args,
            ],
        )

    def list_dependencies(self, transitive: bool = False) -> set[str]:
        out = set()
        for dep in self.dependencies.values():
            out.add(dep.name)
            if transitive:
                out |= dep.list_dependencies(transitive)
        return out

    @cache
    def inputs(self, transitive: bool = False) -> set[str]:
        """List the files tracked as inputs to the image.

        These files are used to compute the fingerprint for the image. See
        `ResolvedImage.fingerprint` for details.

        Returns:
            inputs: A list of input files, relative to the root of the
                repository.
        """
        if self.image._context_files_cache is not None:
            paths = set(self.image._context_files_cache)
        else:
            paths = set(git.expand_globs(self.image.rd.root, f"{self.image.path}/**"))
        if not paths:
            # While we could find an `mzbuild.yml` file for this service, expland_globs didn't
            # return any files that matched this service. At the very least, the `mzbuild.yml`
            # file itself should have been returned. We have a bug if paths is empty.
            raise AssertionError(
                f"{self.image.name} mzbuild exists but its files are unknown to git"
            )
        for pre_image in self.image.pre_images:
            paths |= pre_image.inputs()
        if transitive:
            for dep in self.dependencies.values():
                paths |= dep.inputs(transitive)
        return paths

    @cache
    def fingerprint(self) -> Fingerprint:
        """Fingerprint the inputs to the image.

        Compute the fingerprint of the image. Changing the contents of any of
        the files or adding or removing files to the image will change the
        fingerprint, as will modifying the inputs to any of its dependencies.

        The image considers all non-gitignored files in its mzbuild context to
        be inputs. If it has a pre-image action, that action may add additional
        inputs via `PreImage.inputs`.
        """
        self_hash = hashlib.sha1()
        # When inputs come from precomputed sources (crate and image context
        # batching + resolved CargoPreImage paths), they are already individual
        # file paths from git. Skip the expensive expand_globs subprocess calls.
        inputs = self.inputs()
        if self.image._context_files_cache is not None:
            resolved_inputs = sorted(inputs)
        else:
            resolved_inputs = sorted(set(git.expand_globs(self.image.rd.root, *inputs)))
        for rel_path in resolved_inputs:
            abs_path = self.image.rd.root / rel_path
            file_hash = hashlib.sha1()
            raw_file_mode = os.lstat(abs_path).st_mode
            # Compute a simplified file mode using the same rules as Git.
            # https://github.com/git/git/blob/3bab5d562/Documentation/git-fast-import.txt#L610-L616
            if stat.S_ISLNK(raw_file_mode):
                file_mode = 0o120000
            elif raw_file_mode & stat.S_IXUSR:
                file_mode = 0o100755
            else:
                file_mode = 0o100644
            with open(abs_path, "rb") as f:
                file_hash.update(f.read())
            self_hash.update(file_mode.to_bytes(2, byteorder="big"))
            self_hash.update(rel_path.encode())
            self_hash.update(file_hash.digest())
            self_hash.update(b"\0")

        for pre_image in self.image.pre_images:
            self_hash.update(pre_image.extra().encode())
            self_hash.update(b"\0")

        self_hash.update(f"profile={self.image.rd.profile}".encode())
        self_hash.update(f"arch={self.image.rd.arch}".encode())
        self_hash.update(f"coverage={self.image.rd.coverage}".encode())
        self_hash.update(f"sanitizer={self.image.rd.sanitizer}".encode())
        # This exists to make sure all hashes from before we had a GHCR mirror are invalidated, so that we rebuild when an image doesn't exist on GHCR yet
        self_hash.update(b"mirror=ghcr")

        full_hash = hashlib.sha1()
        full_hash.update(self_hash.digest())
        for dep in sorted(self.dependencies.values(), key=lambda d: d.name):
            full_hash.update(dep.name.encode())
            full_hash.update(dep.fingerprint())
            full_hash.update(b"\0")

        return Fingerprint(full_hash.digest())


class DependencySet:
    """A set of `ResolvedImage`s.

    Iterating over a dependency set yields the contained images in an arbitrary
    order. Indexing a dependency set yields the image with the specified name.
    """

    def __init__(self, dependencies: Iterable[Image]):
        """Construct a new `DependencySet`.

        The provided `dependencies` must be topologically sorted.
        """
        self._dependencies: dict[str, ResolvedImage] = {}
        dependencies = list(dependencies)
        known_images = docker_images() if dependencies else set()
        for d in dependencies:
            image = ResolvedImage(
                image=d,
                dependencies=(self._dependencies[d0] for d0 in d.depends_on),
            )
            image.acquired = image.spec() in known_images
            self._dependencies[d.name] = image

    def _prepare_batch(self, images: list[ResolvedImage]) -> dict[type[PreImage], Any]:
        pre_images = collections.defaultdict(list)
        for image in images:
            for pre_image in image.image.pre_images:
                pre_images[type(pre_image)].append(pre_image)
        pre_image_prep = {}
        for cls, instances in pre_images.items():
            pre_image = cast(PreImage, cls)
            pre_image_prep[cls] = pre_image.prepare_batch(instances)
        return pre_image_prep

    def acquire(self, max_retries: int | None = None) -> None:
        """Download or build all of the images in the dependency set that do not
        already exist locally.

        Args:
            max_retries: Number of retries on failure.
        """

        # Only retry in CI runs since we struggle with flaky docker pulls there.
        # 10 attempts with `try_pull`'s back-off span about 4 minutes. In GHCR
        # incidents single pulls kept failing for minutes while others succeeded.
        if not max_retries:
            max_retries = (
                10
                if ui.env_is_truthy("CI")
                and not ui.env_is_truthy("CI_ALLOW_LOCAL_BUILD")
                else 1
            )
        assert max_retries > 0

        deps_to_check = [dep for dep in self if dep.publish]
        deps_to_build = [dep for dep in self if not dep.publish]
        if len(deps_to_check):
            with ThreadPoolExecutor(max_workers=len(deps_to_check)) as executor:
                futures = [
                    executor.submit(dep.try_pull, max_retries) for dep in deps_to_check
                ]
                for dep, future in zip(deps_to_check, futures):
                    try:
                        if not future.result():
                            deps_to_build.append(dep)
                    except Exception:
                        deps_to_build.append(dep)

        # Don't attempt to build in CI, as our timeouts and small machines won't allow it anyway
        if ui.env_is_truthy("CI") and not ui.env_is_truthy("CI_ALLOW_LOCAL_BUILD"):
            expected_deps = [dep for dep in deps_to_build if dep.publish]
            if expected_deps:
                print(
                    f"+++ Expected builds to be available, the build probably failed, so not proceeding: {expected_deps}"
                )
                sys.exit(128)

        prep = self._prepare_batch(deps_to_build)
        for dep in deps_to_build:
            dep.build(prep)

    def ensure(self, pre_build: Callable[[list[ResolvedImage]], None] | None = None):
        """Ensure all publishable images in this dependency set exist on Docker
        Hub.

        Images are pushed using their spec as their tag.

        Args:
            pre_build: A callback to invoke with all dependency that are going
                       to be built locally, invoked after their cargo build is
                       done, but before the Docker images are build and
                       uploaded to DockerHub.
        """
        num_deps = len(list(self))
        if not num_deps:
            deps_to_build = []
        else:
            with ThreadPoolExecutor(max_workers=num_deps) as executor:
                futures = list(
                    executor.map(
                        lambda dep: (dep, not dep.is_published_if_necessary()), self
                    )
                )

            deps_to_build = [dep for dep, should_build in futures if should_build]

        prep = self._prepare_batch(deps_to_build)
        if pre_build:
            pre_build(deps_to_build)
        lock = Lock()
        built_deps: set[str] = set([dep.name for dep in self]) - set(
            [dep.name for dep in deps_to_build]
        )

        def build_dep(dep):
            end_time = time.time() + 1200
            while True:
                if time.time() > end_time:
                    raise TimeoutError(
                        f"Timed out in {dep.name} waiting for {[dep2 for dep2 in dep.dependencies if dep2 not in built_deps]}"
                    )
                with lock:
                    if all(dep2 in built_deps for dep2 in dep.dependencies):
                        break
                time.sleep(0.01)
            for attempts_remaining in reversed(range(3)):
                try:
                    dep.build(prep, push=dep.publish)
                    with lock:
                        built_deps.add(dep.name)
                    break
                except Exception:
                    if not dep.publish or attempts_remaining == 0:
                        raise

        if deps_to_build:
            with ThreadPoolExecutor(max_workers=len(deps_to_build)) as executor:
                futures = [executor.submit(build_dep, dep) for dep in deps_to_build]
                for future in as_completed(futures):
                    future.result()

    def check(self) -> bool:
        """Check all publishable images in this dependency set exist on Docker
        Hub. Don't try to download or build them."""
        num_deps = len(list(self))
        if num_deps == 0:
            return True
        with ThreadPoolExecutor(max_workers=num_deps) as executor:
            results = list(
                executor.map(lambda dep: dep.is_published_if_necessary(), list(self))
            )
        return all(results)

    def __iter__(self) -> Iterator[ResolvedImage]:
        return iter(self._dependencies.values())

    def __getitem__(self, key: str) -> ResolvedImage:
        return self._dependencies[key]


class Repository:
    """A collection of mzbuild `Image`s.

    Creating a repository will walk the filesystem beneath `root` to
    automatically discover all contained `Image`s.

    Iterating over a repository yields the contained images in an arbitrary
    order.

    Args:
        root: The path to the root of the repository.
        arch: The CPU architecture to build for.
        profile: What profile to build the repository in.
        coverage: Whether to enable code coverage instrumentation.
        sanitizer: Whether to a sanitizer (address, thread, leak, memory, none)
        image_registry: The Docker image registry to pull images from and push
            images to.
        image_prefix: A prefix to apply to all Docker image names.

    Attributes:
        images: A mapping from image name to `Image` for all contained images.
        compose_dirs: The set of directories containing a `mzcompose.py` file.
    """

    def __init__(
        self,
        root: Path,
        arch: Arch = Arch.host(),
        profile: Profile = (
            Profile.RELEASE if ui.env_is_truthy("CI_LTO") else Profile.OPTIMIZED
        ),
        coverage: bool = False,
        sanitizer: Sanitizer = Sanitizer.none,
        image_registry: str = image_registry(),
        image_prefix: str = "",
    ):
        self.rd = RepositoryDetails(
            root,
            arch,
            profile,
            coverage,
            sanitizer,
            image_registry,
            image_prefix,
            ui.env_is_truthy("CI_ANTITHESIS"),
        )
        self.images: dict[str, Image] = {}
        self.compositions: dict[str, Path] = {}
        for rel_path_s in sorted(
            git.expand_globs(self.root, "**/mzbuild.yml", "**/mzcompose.py")
        ):
            rel_path = Path(rel_path_s)
            if rel_path.parts[:2] == ("misc", "python"):
                continue

            parent = self.root / rel_path.parent
            if rel_path.name == "mzbuild.yml":
                image = Image(self.rd, parent)
                if not image.name:
                    raise ValueError(f"config at {parent} missing name")
                if image.name in self.images:
                    raise ValueError(f"image {image.name} exists twice")
                self.images[image.name] = image
            elif rel_path.name == "mzcompose.py":
                name = parent.name
                if name in self.compositions:
                    raise ValueError(f"composition {name} exists twice")
                self.compositions[name] = parent

        self.rd.cargo_builds = [
            pre_image
            for image in self.images.values()
            for pre_image in image.pre_images
            if isinstance(pre_image, CargoBuild)
        ]

        # Validate dependencies.
        for image in self.images.values():
            for d in image.depends_on:
                if d not in self.images:
                    raise ValueError(
                        f"image {image.name} depends on non-existent image {d}"
                    )

    @staticmethod
    def install_arguments(parser: argparse.ArgumentParser) -> None:
        """Install options to configure a repository into an argparse parser.

        This function installs the following options:

          * The mutually-exclusive `--dev`/`--optimized`/`--release` options to control the
            `profile` repository attribute.
          * The `--coverage` boolean option to control the `coverage` repository
            attribute.

        Use `Repository.from_arguments` to construct a repository from the
        parsed command-line arguments.
        """
        build_mode = parser.add_mutually_exclusive_group()
        build_mode.add_argument(
            "--dev",
            action="store_true",
            help="build Rust binaries with the dev profile",
        )
        build_mode.add_argument(
            "--release",
            action="store_true",
            help="build Rust binaries with the release profile (default)",
        )
        build_mode.add_argument(
            "--optimized",
            action="store_true",
            help="build Rust binaries with the optimized profile (optimizations, no LTO, no debug symbols)",
        )
        parser.add_argument(
            "--coverage",
            help="whether to enable code coverage compilation flags",
            default=ui.env_is_truthy("CI_COVERAGE_ENABLED"),
            action="store_true",
        )
        parser.add_argument(
            "--sanitizer",
            help="whether to enable a sanitizer",
            default=Sanitizer[os.getenv("CI_SANITIZER", "none")],
            type=Sanitizer,
            choices=Sanitizer,
        )

        def _parse_arch(s: str) -> Arch:
            try:
                return Arch(s)
            except ValueError:
                valid = ", ".join(m.value for m in Arch)
                raise argparse.ArgumentTypeError(
                    f"invalid arch: {s!r} (choose from {valid})"
                )

        parser.add_argument(
            "--arch",
            default=Arch.host(),
            help="the CPU architecture to build for",
            type=_parse_arch,
            choices=list(Arch),
        )
        parser.add_argument(
            "--image-registry",
            default=image_registry(),
            help="the Docker image registry to pull images from and push images to",
        )
        parser.add_argument(
            "--image-prefix",
            default="",
            help="a prefix to apply to all Docker image names",
        )

    @classmethod
    def from_arguments(cls, root: Path, args: argparse.Namespace) -> "Repository":
        """Construct a repository from command-line arguments.

        The provided namespace must contain the options installed by
        `Repository.install_arguments`.
        """
        if args.release:
            profile = Profile.RELEASE
        elif args.optimized:
            profile = Profile.OPTIMIZED
        elif args.dev:
            profile = Profile.DEV
        else:
            profile = (
                Profile.RELEASE if ui.env_is_truthy("CI_LTO") else Profile.OPTIMIZED
            )

        return cls(
            root,
            profile=profile,
            coverage=args.coverage,
            sanitizer=args.sanitizer,
            image_registry=args.image_registry,
            image_prefix=args.image_prefix,
            arch=args.arch,
        )

    @property
    def root(self) -> Path:
        """The path to the root directory for the repository."""
        return self.rd.root

    def resolve_dependencies(self, targets: Iterable[Image]) -> DependencySet:
        """Compute the dependency set necessary to build target images.

        The dependencies of `targets` will be crawled recursively until the
        complete set of transitive dependencies is determined or a circular
        dependency is discovered. The returned dependency set will be sorted
        in topological order.

        Raises:
           ValueError: A circular dependency was discovered in the images
               in the repository.
        """
        # Pre-fetch all crate input files in a single batched git call,
        # replacing ~118 individual subprocess pairs with one pair.
        self.rd.cargo_workspace.precompute_crate_inputs()
        # Pre-fetch all image context files in a single batched git call,
        # replacing ~41 individual subprocess pairs with one pair.
        self._precompute_image_context_files()

        resolved = OrderedDict()
        visiting = set()

        def visit(image: Image, path: list[str] = []) -> None:
            if image.name in resolved:
                return
            if image.name in visiting:
                diagram = " -> ".join(path + [image.name])
                raise ValueError(f"circular dependency in mzbuild: {diagram}")

            visiting.add(image.name)
            for d in sorted(image.depends_on):
                visit(self.images[d], path + [image.name])
            resolved[image.name] = image

        for target_image in sorted(targets, key=lambda image: image.name):
            visit(target_image)

        return DependencySet(resolved.values())

    def _precompute_image_context_files(self) -> None:
        """Pre-fetch all image context files in a single batched git call.

        This replaces ~41 individual pairs of git subprocess calls (one per
        image) with a single pair, then partitions the results by image path.
        """
        root = self.rd.root
        # Use paths relative to root for git specs and partitioning, since
        # git --relative outputs paths relative to cwd (root). Image paths
        # may be absolute when MZ_ROOT is an absolute path.
        image_rel_paths = sorted(
            set(str(img.path.relative_to(root)) for img in self.images.values())
        )
        specs = [f"{p}/**" for p in image_rel_paths]

        empty_tree = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
        diff_files = spawn.capture(
            ["git", "diff", "--name-only", "-z", "--relative", empty_tree, "--"]
            + specs,
            cwd=root,
        )
        ls_files = spawn.capture(
            ["git", "ls-files", "--others", "--exclude-standard", "-z", "--"] + specs,
            cwd=root,
        )
        all_files = set(
            f for f in (diff_files + ls_files).split("\0") if f.strip() != ""
        )

        # Partition files by image path (longest match first for nested paths)
        image_file_map: dict[str, set[str]] = {p: set() for p in image_rel_paths}
        sorted_paths = sorted(image_rel_paths, key=len, reverse=True)
        for f in all_files:
            for ip in sorted_paths:
                if f.startswith(ip + "/"):
                    image_file_map[ip].add(f)
                    break

        for img in self.images.values():
            rel = str(img.path.relative_to(root))
            img._context_files_cache = image_file_map.get(rel, set())

    def __iter__(self) -> Iterator[Image]:
        return iter(self.images.values())


def publish_multiarch_images(
    tag: str,
    dependency_sets: Iterable[Iterable[ResolvedImage]],
    pinned: dict[str, str] | None = None,
) -> None:
    """Publishes a set of docker images under a given tag.

    `pinned` maps an image spec to a `repo@sha256:...` reference to use in
    its place, on Docker Hub and GHCR alike.
    """
    refs: dict[str, str] = pinned or {}
    check_image_publishing()
    always_push_tags = ("latest", "unstable")
    ghcr_token = None if image_suffix() else os.getenv("GITHUB_GHCR_TOKEN")
    if ghcr_token:
        spawn.runv(
            [
                "docker",
                "login",
                "ghcr.io",
                "-u",
                "materialize-bot",
                "--password-stdin",
            ],
            stdin=ghcr_token.encode(),
        )
    for images in zip(*dependency_sets):
        names = set(image.image.name for image in images)
        assert len(names) == 1, "dependency sets did not contain identical images"
        name = images[0].image.docker_name(tag)
        if tag in always_push_tags or not is_docker_image_pushed(name):
            spawn.run_with_retries(
                lambda: (
                    spawn.runv(
                        [
                            "docker",
                            "manifest",
                            "create",
                            "--amend",
                            name,
                            *(refs.get(image.spec(), image.spec()) for image in images),
                        ]
                    ),
                    spawn.runv(["docker", "manifest", "push", name]),
                )
            )

        ghcr_name = f"{GHCR_PREFIX}{name}"
        if ghcr_token and (
            tag in always_push_tags or not is_ghcr_image_pushed(ghcr_name)
        ):
            spawn.run_with_retries(
                lambda: (
                    spawn.runv(
                        [
                            "docker",
                            "manifest",
                            "create",
                            "--amend",
                            ghcr_name,
                            *(
                                f"{GHCR_PREFIX}{refs.get(image.spec(), image.spec())}"
                                for image in images
                            ),
                        ]
                    ),
                    spawn.runv(["docker", "manifest", "push", ghcr_name]),
                )
            )
    print(f"--- Nofifying for tag {tag}")
    markdown = f"""Pushed images with Docker tag `{tag}`"""
    spawn.runv(
        [
            "buildkite-agent",
            "annotate",
            "--style=info",
            f"--context=build-tags-{tag}",
        ],
        stdin=markdown.encode(),
    )
