# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

from __future__ import annotations

from pathlib import Path

import pytest

from materialize.buildkite_insights.data.build_history import BuildHistory
from materialize.cli import ci_annotate_errors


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
