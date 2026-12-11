# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Runs the Rust-based unit tests in Debug mode.
"""

import json
import multiprocessing
import os
import shutil
import subprocess
import threading
import time
from argparse import Namespace
from typing import Any, Literal
from urllib.parse import quote

from materialize import MZ_ROOT, buildkite, gcp_oidc, rustc_flags, spawn, ui
from materialize.cli.run import SANITIZER_TARGET
from materialize.mzbuild import (
    CargoRegistryFetchFailure,
    RustIncrementalBuildFailure,
    exit_for_retryable_build_failure,
    run_and_detect_retryable_build_failure,
)
from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.service import Service as MzComposeService
from materialize.mzcompose.services.azurite import Azurite
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.metadata_store import CockroachOrPostgresMetadata
from materialize.mzcompose.services.minio import Minio
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.schema_registry import SchemaRegistry
from materialize.mzcompose.services.spanner_emulator import SpannerEmulator
from materialize.rustc_flags import Sanitizer
from materialize.util import PropagatingThread
from materialize.xcompile import Arch, target

SERVICES = [
    Kafka(
        # We need a stable port to advertise, so pick one that is unlikely to
        # conflict with a Kafka cluster running on the local machine.
        ports=["30123:30123"],
        allow_host_ports=True,
        advertised_listeners=[
            "HOST://127.0.0.1:30123",
            "PLAINTEXT://kafka:9092",
        ],
        environment_extra=[
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,HOST:PLAINTEXT,PLAINTEXT:PLAINTEXT",
        ],
    ),
    SchemaRegistry(),
    Postgres(),
    MySql(),
    CockroachOrPostgresMetadata(),
    Minio(
        # We need a stable port exposed to the host since we can't pass any arguments
        # to the .pt files used in the tests.
        ports=["40109:9000", "40110:9001"],
        allow_host_ports=True,
        additional_directories=["copytos3"],
    ),
    Azurite(
        ports=["40111:10000"],
        allow_host_ports=True,
    ),
    SpannerEmulator(
        # The Spanner connector reaches the emulator's REST gateway on the gRPC
        # port plus 10, so the host ports have to keep that distance.
        ports=["40112:9010", "40122:9020"],
        allow_host_ports=True,
    ),
    MzComposeService(
        "clusterd", {"mzbuild": "clusterd"}
    ),  # Only to download the binary
]


# How long to keep waiting for the clusterd image once the test build is done.
# The build step finished within 2.7 min of an uncontended test build in 54 of
# 55 PR builds (2026-12).
CLUSTERD_IMAGE_GRACE_SECONDS = 180
CLUSTERD_IMAGE_POLL_SECONDS = 20


def pull_image(image: str) -> None:
    # Check if image exists locally before pulling
    image_exists = subprocess.run(
        ["docker", "images", "-q", image],
        capture_output=True,
        text=True,
    ).stdout.strip()
    if not image_exists:
        subprocess.run(
            ["docker", "pull", image],
            check=True,
            capture_output=True,
            stdin=subprocess.DEVNULL,
        )


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    parser.add_argument("--miri-full", action="store_true")
    parser.add_argument("--miri-fast", action="store_true")
    parser.add_argument("args", nargs="*")
    args = parser.parse_args()

    coverage = ui.env_is_truthy("CI_COVERAGE_ENABLED")

    # Miri excludes the network-based tests, so it needs none of the services
    # below and pulls none of their mzbuild images. Dispatch before `c.up()` so
    # the Buildkite step has nothing to depend on the build for.
    if not coverage:
        if args.miri_full:
            run_miri_slow(dict(os.environ))
            return
        if args.miri_fast:
            run_miri_fast(dict(os.environ))
            return

    c.up(
        "kafka",
        "schema-registry",
        "postgres",
        "mysql",
        c.metadata_store(),
        "minio",
        "azurite",
        "spanner-emulator",
    )
    # Heads up: this intentionally runs on the host rather than in a Docker
    # image. See database-issues#3739.
    postgres_url = (
        f"postgres://postgres:postgres@localhost:{c.default_port('postgres')}"
    )
    mysql_url = (
        f"mysql://root:{quote(MySql.DEFAULT_ROOT_PASSWORD, safe='')}"
        f"@localhost:{c.default_port('mysql')}"
    )
    metadata_backend_url = (
        f"postgres://root@localhost:{c.default_port(c.metadata_store())}"
    )

    persist_gcs_bucket = os.getenv("PERSIST_GCS_BUCKET")
    if persist_gcs_bucket:
        gcp_oidc.authenticate()

    env = dict(
        os.environ,
        KAFKA_ADDRS="127.0.0.1:30123",
        SCHEMA_REGISTRY_URL=f"http://localhost:{c.default_port('schema-registry')}",
        POSTGRES_URL=postgres_url,
        MZ_TEST_MYSQL_URL=mysql_url,
        METADATA_BACKEND_URL=metadata_backend_url,
        MZ_SOFT_ASSERTIONS="1",
        MZ_PERSIST_EXTERNAL_STORAGE_TEST_S3_BUCKET="mz-test-persist-1d-lifecycle-delete",
        MZ_S3_UPLOADER_TEST_S3_BUCKET="mz-test-1d-lifecycle-delete",
        MZ_PERSIST_EXTERNAL_STORAGE_TEST_AZURE_CONTAINER="mz-test-azure",
        MZ_PERSIST_EXTERNAL_STORAGE_TEST_POSTGRES_URL=metadata_backend_url,
        SPANNER_EMULATOR_HOST=f"localhost:{c.port('spanner-emulator', 9010)}",
    )
    if persist_gcs_bucket:
        env["MZ_PERSIST_EXTERNAL_STORAGE_TEST_GCS_BUCKET"] = persist_gcs_bucket

    sanitizer = Sanitizer[os.getenv("CI_SANITIZER", "none")]

    metadata = json.loads(
        subprocess.check_output(
            ["cargo", "metadata", "--no-deps", "--format-version=1"]
        )
    )

    if coverage:
        run_coverage_test(args, env)
    elif sanitizer != Sanitizer.none:
        run_sanitizer(args, env, metadata, sanitizer)
    else:
        run_cargo_nextest(c, args, env, metadata)


def run_coverage_test(args: Namespace, env: dict[str, str]):
    # TODO(def-): For coverage inside of clusterd called from unit tests need
    # to set LLVM_PROFILE_FILE in test code invoking clusterd and later
    # aggregate the data.
    (MZ_ROOT / "coverage").mkdir(exist_ok=True)
    env["CARGO_LLVM_COV_SETUP"] = "no"
    # There is no pure build command in cargo-llvm-cov, so run with
    # --version as a workaround.
    spawn.runv(
        [
            "cargo",
            "llvm-cov",
            "run",
            "--bin",
            "clusterd",
            "--release",
            "--no-report",
            "--",
            "--version",
        ],
        env=env,
    )

    cmd = [
        "cargo",
        "llvm-cov",
        "nextest",
        "--release",
        "--no-clean",
        "--workspace",
        "--lcov",
        "--output-path",
        "coverage/cargotest.lcov",
        "--profile=coverage",
        # We still want a coverage report on crash
        "--ignore-run-fail",
    ]
    try:
        spawn.runv(cmd + args.args, env=env)
    finally:
        spawn.runv(["zstd", "coverage/cargotest.lcov"])
        buildkite.upload_artifact("coverage/cargotest.lcov.zst")


def run_miri_slow(env: dict[str, str]):
    spawn.runv(
        [
            "bin/ci-builder",
            "run",
            "nightly",
            "ci/test/cargo-test-miri.sh",
        ],
        env=env,
    )


def run_miri_fast(env: dict[str, str]):
    spawn.runv(
        [
            "bin/ci-builder",
            "run",
            "nightly",
            "ci/test/cargo-test-miri-fast.sh",
        ],
        env=env,
    )


def run_sanitizer(
    args: Namespace,
    env: dict[str, str],
    metadata,
    sanitizer: Literal[
        Sanitizer.address,
        Sanitizer.hwaddress,
        Sanitizer.cfi,
        Sanitizer.thread,
        Sanitizer.leak,
        Sanitizer.undefined,
    ],
):
    cflags = [
        f"--target={target(Arch.host())}",
    ] + rustc_flags.sanitizer_cflags[sanitizer]
    ldflags = cflags + [
        "-fuse-ld=lld",
    ]
    extra_env = {
        "CFLAGS": " ".join(cflags),
        "CXXFLAGS": " ".join(cflags),
        "LDFLAGS": " ".join(ldflags),
        "CXXSTDLIB": "stdc++",
        "CC": "cc",
        "CXX": "c++",
        "CPP": "clang-cpp-19",
        "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER": "cc",
        "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER": "cc",
        "PATH": "/sanshim:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
        "RUSTFLAGS": (
            env.get("RUSTFLAGS", "") + " " + " ".join(rustc_flags.sanitizer[sanitizer])
        ),
        "TSAN_OPTIONS": "report_bugs=0",  # build-scripts fail
    }
    # `bin/ci-builder run` forwards only an allowlist of host variables, so the
    # sanitizer environment has to be set inside the container. `env` also
    # resolves `cargo` through the `PATH` it just set, which is what puts the
    # `/sanshim` compiler wrappers ahead of the real ones.
    env_prefix = ["env", *(f"{key}={val}" for key, val in extra_env.items())]
    spawn.runv(
        [
            "bin/ci-builder",
            "run",
            "nightly",
            *env_prefix,
            "cargo",
            "build",
            "--workspace",
            "--no-default-features",
            "--bin",
            "clusterd",
            "-Zbuild-std",
            "--target",
            SANITIZER_TARGET,
            "--profile=ci",
        ],
    )
    # Can't just use --workspace because of https://github.com/rust-lang/cargo/issues/7160
    failed_pkgs: list[str] = []
    for pkg in metadata["packages"]:
        try:
            spawn.runv(
                [
                    "bin/ci-builder",
                    "run",
                    "nightly",
                    *env_prefix,
                    "cargo",
                    "nextest",
                    "run",
                    "--package",
                    pkg["name"],
                    "--no-default-features",
                    "--profile=sanitizer",
                    "--cargo-profile=ci",
                    # We want all tests to run
                    "--no-fail-fast",
                    "-Zbuild-std",
                    "--target",
                    SANITIZER_TARGET,
                    *args.args,
                ],
                env=env,
            )
        except subprocess.CalledProcessError:
            print(f"Test against package {pkg['name']} failed, continuing")
            failed_pkgs.append(pkg["name"])
    if failed_pkgs:
        raise ui.UIError(
            f"Sanitizer tests failed for {len(failed_pkgs)} package(s): "
            + ", ".join(failed_pkgs)
        )


def run_cargo_nextest(
    c: Composition, args: Namespace, env: dict[str, str], metadata: Any
) -> None:
    # Common args for all nextest runs
    nextest_common_args = [
        "--all-features",
        "--cargo-profile=ci",
        "--profile=ci",
    ]

    pkgs = [
        f"--package={p['name']}"
        for p in metadata["packages"]
        if p["name"] not in ("mz-environmentd", "mz-balancerd")
    ]

    # Build `nextest_test_args` based on args and Buildkite parallelism
    if args.args:
        nextest_test_args = args.args
    elif buildkite.get_parallelism_count() == 2:
        if buildkite.get_parallelism_index() == 1:
            nextest_test_args = pkgs
        else:
            nextest_test_args = [
                "--package=mz-environmentd",
                "--package=mz-balancerd",
            ]
    else:
        nextest_test_args = ["--workspace"]

    assert (
        buildkite.get_parallelism_count() <= 2
    ), "Special handling of parallelism, only 1 and 2 supported"
    if buildkite.get_parallelism_count() == 1 or buildkite.get_parallelism_index() == 0:

        test_build_done = threading.Event()
        test_build_ok = False

        def copy_clusterd_from_image(image: str) -> None:
            pull_image(image)
            container_id = subprocess.check_output(
                ["docker", "create", image], text=True
            ).strip()
            try:
                target_dir = os.getenv("CARGO_TARGET_DIR", "target") + "/ci"
                os.makedirs(target_dir, exist_ok=True)
                subprocess.run(
                    [
                        "docker",
                        "cp",
                        f"{container_id}:/usr/local/bin/clusterd",
                        target_dir,
                    ],
                    check=True,
                )
            finally:
                subprocess.run(
                    ["docker", "rm", container_id],
                    check=False,
                )

        def worker() -> None:
            image = c.compose["services"]["clusterd"]["image"]
            # This step has no `depends_on`, so it starts alongside the build
            # step that publishes the image, which usually lands while the test
            # binaries below are still compiling. Compiling clusterd here as
            # well competes with that compile for CPU, which cost ~2 min in 15
            # of 24 PR runs (2026-12).
            give_up_at: float | None = None
            while True:
                try:
                    copy_clusterd_from_image(image)
                    return
                except subprocess.CalledProcessError as e:
                    error = e
                if not buildkite.is_in_buildkite():
                    break
                if test_build_done.is_set():
                    if not test_build_ok:
                        return
                    if give_up_at is None:
                        print(f"Waiting for {image} to be published")
                        give_up_at = time.monotonic() + CLUSTERD_IMAGE_GRACE_SECONDS
                    if time.monotonic() >= give_up_at:
                        break
                    time.sleep(CLUSTERD_IMAGE_POLL_SECONDS)
                else:
                    test_build_done.wait(CLUSTERD_IMAGE_POLL_SECONDS)
            print(f"Failed to get clusterd image: {error}")
            target_dir = os.getenv("CARGO_TARGET_DIR", "target")
            clusterd_target_dir = target_dir + "/ci-clusterd"
            spawn.runv(
                [
                    "cargo",
                    "build",
                    "--workspace",
                    "--bin",
                    "clusterd",
                    "--profile=ci",
                ],
                env={**env, "CARGO_TARGET_DIR": clusterd_target_dir},
            )
            shutil.copy(
                clusterd_target_dir + "/ci/clusterd",
                target_dir + "/ci/",
            )

        clusterd_thread = PropagatingThread(target=worker)
        clusterd_thread.start()
        try:
            run_and_detect_retryable_build_failure(
                [
                    "cargo",
                    "nextest",
                    "run",
                    "--no-run",
                    *nextest_common_args,
                    *nextest_test_args,
                ],
                cwd=MZ_ROOT,
                env=env,
            )
            test_build_ok = True
        except (RustIncrementalBuildFailure, CargoRegistryFetchFailure) as e:
            exit_for_retryable_build_failure(e)
        finally:
            test_build_done.set()
        clusterd_thread.join()

    try:
        run_and_detect_retryable_build_failure(
            [
                "cargo",
                "nextest",
                "run",
                # We want all tests to run
                "--no-fail-fast",
                *nextest_common_args,
                # Be careful about raising this since it will cause
                # contention in cargo test when running against CRDB
                # for tagged builds. Also increases test flakiness in
                # general.
                f"--test-threads={multiprocessing.cpu_count()}",
                *nextest_test_args,
            ],
            cwd=MZ_ROOT,
            env=env,
        )
    except (RustIncrementalBuildFailure, CargoRegistryFetchFailure) as e:
        exit_for_retryable_build_failure(e)
