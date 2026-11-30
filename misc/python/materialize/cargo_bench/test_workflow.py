# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import importlib.util
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from materialize import MZ_ROOT
from materialize.cargo_bench.targets import BenchTarget, BuiltBench


@pytest.fixture
def workflow(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "cargo_bench_workflow", MZ_ROOT / "test/cargo-bench/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    workflow = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, workflow)
    spec.loader.exec_module(workflow)
    return workflow


@pytest.mark.parametrize("ancestor", [False, True])
@pytest.mark.parametrize("pattern", [None, "^plumbing/shard_metrics_gather/"])
def test_benchmark_filter_forwarded(
    tmp_path: Path, monkeypatch, workflow, ancestor, pattern
):
    monkeypatch.setattr(workflow, "cargo_bench_dir", lambda: tmp_path)
    monkeypatch.setattr(workflow, "loaded_image_digest", lambda *args: None)
    monkeypatch.setattr(workflow, "compare", lambda *args: SimpleNamespace(results=[]))
    calls = []

    def run_bench(binary, args, *rest):
        calls.append((binary.executable.name, args))
        return None

    monkeypatch.setattr(workflow, "run_bench", run_bench)
    target = BenchTarget("test-package", "benches", ())
    current = BuiltBench(target.package, target.name, tmp_path / "current", tmp_path)
    previous = BuiltBench(target.package, target.name, tmp_path / "ancestor", tmp_path)
    result = workflow.run_benches(
        [current],
        [previous] if ancestor else [],
        [target],
        [target] if ancestor else [],
        {},
        tmp_path,
        0.1,
        benchmark_filter=pattern,
    )
    assert result == ([], [], [], [])
    prefix = [pattern] if pattern is not None else []
    expected = [("current", [*prefix, "--baseline-lenient", "ancestor"])]
    if ancestor:
        expected.insert(0, ("ancestor", [*prefix, "--save-baseline", "ancestor"]))
    assert calls == expected


@pytest.mark.parametrize("use_sha", [False, True])
def test_fetch_baseline_outside_checked_out_history(
    tmp_path, monkeypatch, workflow, use_sha
):
    # Checkout selectors inherited from a JJ wrapper would redirect these writes
    # into the developer's repository instead of the temporary repositories.
    for key in list(os.environ):
        if key.startswith("GIT_"):
            monkeypatch.delenv(key)
    remote = tmp_path / "remote"
    checkout = tmp_path / "checkout"

    def git(path, *args):
        return subprocess.check_output(
            ["git", "-C", str(path), *args], text=True
        ).strip()

    subprocess.run(["git", "init", "-b", "main", str(remote)], check=True)
    git(remote, "config", "user.name", "Test")
    git(remote, "config", "user.email", "test@example.com")
    git(remote, "commit", "--allow-empty", "-m", "base")
    git(remote, "switch", "-c", "baseline")
    git(remote, "commit", "--allow-empty", "-m", "baseline fixture")
    baseline = git(remote, "rev-parse", "HEAD")
    subprocess.run(
        [
            "git",
            "clone",
            "--no-local",
            "--single-branch",
            "--branch",
            "main",
            str(remote),
            str(checkout),
        ],
        check=True,
    )
    monkeypatch.setattr(workflow, "MZ_ROOT", checkout)
    probe = subprocess.run(["git", "-C", str(checkout), "cat-file", "-e", baseline])
    assert probe.returncode != 0
    with monkeypatch.context() as local:

        def unexpected_fetch(*args, **kwargs):
            pytest.fail("an available commit must not require a fetch")

        local.setattr(workflow.spawn, "runv", unexpected_fetch)
        assert workflow.ensure_commit_available("HEAD") == git(
            checkout, "rev-parse", "HEAD"
        )
    assert (
        workflow.ensure_commit_available(baseline if use_sha else "baseline")
        == baseline
    )
    assert git(checkout, "diff", "--name-only", "HEAD", baseline) == ""
