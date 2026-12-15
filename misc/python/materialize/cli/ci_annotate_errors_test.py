# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from unittest.mock import Mock

import pytest

from materialize import MZ_ROOT
from materialize.buildkite_insights.data.build_history import BuildHistory
from materialize.cli import ci_annotate_errors


@pytest.mark.parametrize("status,missing_log", [(1, False), (1, True), (0, False)])
def test_command_step_reports_failure_and_passing_retry(
    status: int, missing_log: bool, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("BUILDKITE", "true")
    monkeypatch.setenv("BUILDKITE_COMMAND", "run tests")
    monkeypatch.setenv("BUILDKITE_COMMAND_EXIT_STATUS", str(status))
    monkeypatch.setenv("BUILDKITE_RETRY_COUNT", "0" if status else "1")
    hooks = MZ_ROOT / "ci/plugins/annotate-errors/hooks"
    # Capture the annotator's arguments without starting a builder container.
    Path("bin").mkdir()
    for name in ("ci-builder", "ci-annotate-errors"):
        script = Path("bin") / name
        script.write_text(
            '#!/bin/bash\n: "${STEP_START_TIMESTAMP_WITH_TZ:?}"\n'
            'printf "%s\\n" "$0" "$@" > args\nexit 1\n'
        )
        script.chmod(0o755)
    subprocess.run(
        ["bash", "-c", 'source "$1/pre-command"; bash "$1/post-command"', "_", hooks],
        check=True,
    )
    args = Path("args").read_text().splitlines()
    monkeypatch.setattr(sys, "argv", args[args.index("bin/ci-annotate-errors") :])
    analytics = Mock()
    monkeypatch.setattr(
        ci_annotate_errors, "create_test_analytics_config_with_hostname", Mock()
    )
    monkeypatch.setattr(ci_annotate_errors, "TestAnalyticsDb", lambda _: analytics)
    log = Mock(return_value="buildkite.log")
    if missing_log:
        log.side_effect = OSError("log unavailable")
    else:
        Path("buildkite.log").write_text("test failed\n")
    monkeypatch.setattr(ci_annotate_errors, "write_buildkite_log", log)
    artifacts = Mock(return_value=[])
    monkeypatch.setattr(ci_annotate_errors.ci_util, "get_artifacts", artifacts)
    monkeypatch.setattr(ci_annotate_errors, "job_was_canceled", lambda: False)
    monkeypatch.setattr(
        ci_annotate_errors,
        "get_failures_on_main",
        lambda _: BuildHistory("test", "main", []),
    )
    annotation = Mock()
    monkeypatch.setattr(ci_annotate_errors, "add_annotation_raw", annotation)

    assert ci_annotate_errors.main() == status
    analytics.builds.add_build_job.assert_called_once_with(was_successful=status == 0)
    analytics.submit_updates.assert_called_once_with()
    if status:
        log.assert_called_once_with("ci-annotate-errors: Annotating the failure above")
        assert analytics.build_annotations.add_annotation.call_args.args[0].is_failure
        if missing_log:
            assert "log unavailable" in annotation.call_args.kwargs["markdown"]
    else:
        log.assert_not_called()
        artifacts.assert_not_called()
        annotation.assert_not_called()
        analytics.build_annotations.add_annotation.assert_not_called()


def test_cargo_bench_regression_details_render_as_a_table(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("BUILDKITE_STEP_KEY", "cargo-bench")
    rows = [f"| some/bench/{i} | +23.6% |" for i in range(500)]
    table = "\n".join(["| Benchmark | Change |", "| --- | --- |", *rows])
    error = ci_annotate_errors.ObservedErrorWithLocation(
        error_message="benchmark regressions: some/bench",
        error_details=table,
        error_type="Unknown error",
        internal_error_type="UNKNOWN ERROR",
        location="workflow-default",
    )
    annotation = ci_annotate_errors.Annotation(
        suite_name="Cargo bench",
        buildkite_job_id="job",
        is_failure=True,
        ignore_failure=False,
        build_history_on_main=BuildHistory("nightly", "main", []),
        test_cmd="bench",
        test_desc="bench",
        unknown_errors=[error],
    )
    assert f"\n\n{table}\n" in annotation.to_markdown()
    shortened = annotation.to_markdown(approx_max_length=1_000)
    shown = [
        line for line in shortened.splitlines() if line.startswith("| some/bench/")
    ]
    assert 0 < len(shown) < len(rows)
    assert shown == rows[: len(shown)]
    assert f"{len(rows) - len(shown)} regression rows omitted." in shortened


def test_log_start_at_last(tmp_path: Path) -> None:
    log_file = tmp_path / "run.log"
    log_file.write_text(
        "environmentd: fatal: historical setup failure\n"
        "--- Upgrading to v26.0.0\n"
        "environmentd: fatal: historical upgrade failure\n"
        "--- Upgrading to current-build\n"
        "environmentd: fatal: current build failure\n"
    )

    errors = ci_annotate_errors.get_errors(
        [str(log_file)], log_start_at_last="--- Upgrading to"
    )

    assert errors == [
        ci_annotate_errors.ErrorLog(
            b"environmentd: fatal: current build failure", str(log_file)
        )
    ]


def test_log_start_marker_absent(tmp_path: Path) -> None:
    log_file = tmp_path / "run.log"
    log_file.write_text("environmentd: fatal: setup failure\n")

    errors = ci_annotate_errors.get_errors(
        [str(log_file)], log_start_at_last="--- Upgrading to"
    )

    assert errors == [
        ci_annotate_errors.ErrorLog(
            b"environmentd: fatal: setup failure", str(log_file)
        )
    ]


def test_glibc_heap_abort_is_an_error(tmp_path: Path) -> None:
    log_file = tmp_path / "run.log"
    log_file.write_text(
        "--- list.td\n"
        "malloc(): unsorted double linked list corrupted\n"
        "--- load-generator.td\n"
    )

    errors = ci_annotate_errors.get_errors([str(log_file)])

    assert errors == [
        ci_annotate_errors.ErrorLog(
            b"malloc(): unsorted double linked list corrupted", str(log_file)
        )
    ]
