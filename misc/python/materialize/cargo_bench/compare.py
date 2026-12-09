# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Comparison of criterion results between an ancestor baseline and the current run.

Reads the JSON files criterion writes under its output directory. Criterion
itself never fails a run on a regression, so the verdict logic lives here.
"""

import csv
import json
from dataclasses import dataclass, field, replace
from enum import Enum
from pathlib import Path
from typing import Any

from materialize.mzcompose.test_result import TestFailureDetails


class Verdict(Enum):
    REGRESSION = "regression"
    UNCONFIRMED = "unconfirmed"
    IMPROVEMENT = "improvement"
    UNCHANGED = "unchanged"
    NEW = "new"


@dataclass(frozen=True)
class BenchResult:
    """Outcome for one criterion benchmark id.

    Means are in the report's unit for `id`. Change fields are relative to
    the ancestor mean, so 0.1 is a 10% slowdown. They are `None` when there is
    no ancestor measurement to compare against.
    """

    id: str
    current_mean: float
    ancestor_mean: float | None
    change_mean: float | None
    change_lower: float | None
    change_upper: float | None
    verdict: Verdict
    # Relative mean change on the confirmation rerun, set only for benchmarks
    # that regressed in the first round and were measured again.
    rerun_change: float | None = None


@dataclass(frozen=True)
class CompareReport:
    results: list[BenchResult]
    warnings: list[str]
    units: dict[str, str] = field(default_factory=dict)

    @property
    def regressions(self) -> list[BenchResult]:
        return [r for r in self.results if r.verdict == Verdict.REGRESSION]

    @property
    def has_regressions(self) -> bool:
        return bool(self.regressions)


_VERDICT_ORDER = {
    Verdict.REGRESSION: 0,
    Verdict.UNCONFIRMED: 1,
    Verdict.IMPROVEMENT: 2,
    Verdict.UNCHANGED: 3,
    Verdict.NEW: 4,
}


def _sorted(results: list[BenchResult]) -> list[BenchResult]:
    def sort_key(r: BenchResult) -> tuple[int, float, str]:
        change = r.change_mean if r.change_mean is not None else 0.0
        return (_VERDICT_ORDER[r.verdict], -change, r.id)

    return sorted(results, key=sort_key)


def _load(path: Path) -> Any:
    with path.open() as f:
        return json.load(f)


def measurement_unit(result_dir: Path) -> str:
    """Return the unit criterion recorded in `result_dir`'s `raw.csv`, or `ns` without one."""
    raw = result_dir / "raw.csv"
    if not raw.exists():
        return "ns"
    with raw.open() as f:
        return next(csv.DictReader(f))["unit"]


def compare(
    criterion_dir: Path, threshold: float, *, current_first: bool = False
) -> CompareReport:
    """Compare current measurements against the ancestor in either measurement order.

    A benchmark is a regression when the lower bound of criterion's 95%
    confidence interval on the relative mean change exceeds `threshold`, and
    an improvement when the upper bound is below `-threshold`. A benchmark
    with no ancestor baseline, or one in another unit, is reported as new.
    """
    results: list[BenchResult] = []
    warnings: list[str] = []
    units: dict[str, str] = {}

    # Criterion saves the first side under its baseline name and the second in new/.
    current_name, ancestor_name = (
        ("current", "new") if current_first else ("new", "ancestor")
    )
    for benchmark_json in sorted(criterion_dir.rglob(f"{current_name}/benchmark.json")):
        current_dir = benchmark_json.parent
        bench_dir = current_dir.parent
        ancestor_dir = bench_dir / ancestor_name
        full_id = _load(benchmark_json)["full_id"]
        current_mean = _load(current_dir / "estimates.json")["mean"]["point_estimate"]
        units[full_id] = measurement_unit(current_dir)
        ancestor_unit = measurement_unit(ancestor_dir)

        ancestor_estimates = ancestor_dir / "estimates.json"
        change_estimates = bench_dir / "change" / "estimates.json"
        # A change file is only meaningful when the ancestor baseline it was
        # computed against is present. A stale change file from an earlier
        # run must not produce a verdict.
        if ancestor_estimates.exists() and ancestor_unit != units[full_id]:
            warnings.append(
                f"{full_id}: ancestor measured {ancestor_unit}, current {units[full_id]}, treating as new"
            )
        if not ancestor_estimates.exists() or ancestor_unit != units[full_id]:
            results.append(
                BenchResult(full_id, current_mean, None, None, None, None, Verdict.NEW)
            )
            continue
        ancestor_mean = _load(ancestor_estimates)["mean"]["point_estimate"]
        if not change_estimates.exists():
            warnings.append(
                f"{full_id}: ancestor baseline exists but criterion wrote no change estimate, treating as new"
            )
            results.append(
                BenchResult(
                    full_id, current_mean, ancestor_mean, None, None, None, Verdict.NEW
                )
            )
            continue

        change = _load(change_estimates)["mean"]
        point = change["point_estimate"]
        lower = change["confidence_interval"]["lower_bound"]
        upper = change["confidence_interval"]["upper_bound"]
        if current_first:
            # Criterion reports second / first - 1. Taking the reciprocal
            # of the ratio also exchanges the confidence interval endpoints.
            point = -point / (1 + point)
            lower, upper = -upper / (1 + upper), -lower / (1 + lower)
        if lower > threshold:
            verdict = Verdict.REGRESSION
        elif upper < -threshold:
            verdict = Verdict.IMPROVEMENT
        else:
            verdict = Verdict.UNCHANGED
        results.append(
            BenchResult(
                full_id,
                current_mean,
                ancestor_mean,
                point,
                lower,
                upper,
                verdict,
            )
        )

    return CompareReport(_sorted(results), warnings, units)


def confirm(first: CompareReport, rerun: CompareReport) -> CompareReport:
    """Keep a regression from `first` only if `rerun` measured the same benchmark as a regression too.

    A regression that the rerun measured and did not reproduce becomes
    `UNCONFIRMED`, which never fails the step. A regression the rerun did not
    compare at all, because it is missing from `rerun` or because criterion
    wrote no change estimate for it, keeps its verdict and is reported with a
    warning: the confirmation did not happen, so there is nothing to downgrade
    on. Rows that never regressed pass through untouched.
    """
    by_id = {r.id: r for r in rerun.results}
    results = []
    warnings = list(first.warnings) + list(rerun.warnings)
    for r in first.results:
        if r.verdict != Verdict.REGRESSION:
            results.append(r)
            continue
        again = by_id.get(r.id)
        # `change_mean is None` is exactly "no comparison was computed": the
        # rerun's ancestor side failed and only the current side landed.
        if again is None or again.change_mean is None:
            warnings.append(
                f"{r.id}: the rerun produced no comparison, keeping the regression"
            )
            results.append(r)
            continue
        verdict = (
            Verdict.REGRESSION
            if again.verdict == Verdict.REGRESSION
            else Verdict.UNCONFIRMED
        )
        results.append(replace(r, verdict=verdict, rerun_change=again.change_mean))
    return CompareReport(_sorted(results), warnings, first.units)


def format_duration(ns: float) -> str:
    """Format nanoseconds with the largest unit that keeps the value below 1000."""
    for unit, scale in (("s", 1e9), ("ms", 1e6), ("µs", 1e3)):
        if ns >= scale:
            return f"{ns / scale:.2f} {unit}"
    return f"{ns:.2f} ns"


def format_value(value: float, unit: str) -> str:
    """Format a mean in `unit`, as a duration for `ns` and with an SI prefix otherwise."""
    if unit == "ns":
        return format_duration(value)
    for prefix, scale in (("G", 1e9), ("M", 1e6), ("k", 1e3)):
        if value >= scale:
            return f"{value / scale:.2f} {prefix} {unit}"
    return f"{value:.2f} {unit}"


def _pct(value: float) -> str:
    return f"{value * 100:+.1f}%"


def render_markdown(report: CompareReport) -> str:
    """Render the results as a markdown table, one row per benchmark."""
    lines = [
        "| Benchmark | Ancestor | Current | Change | 95% CI | Rerun | Verdict |",
        "| --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in report.results:
        unit = report.units.get(r.id, "ns")
        ancestor = (
            format_value(r.ancestor_mean, unit) if r.ancestor_mean is not None else ""
        )
        change = _pct(r.change_mean) if r.change_mean is not None else ""
        ci = (
            f"[{_pct(r.change_lower)}, {_pct(r.change_upper)}]"
            if r.change_lower is not None and r.change_upper is not None
            else ""
        )
        rerun = _pct(r.rerun_change) if r.rerun_change is not None else ""
        verdict = r.verdict.value
        if r.verdict == Verdict.REGRESSION:
            verdict = f"**{verdict}**"
        lines.append(
            f"| {r.id} | {ancestor} | {format_value(r.current_mean, unit)} | {change} | {ci} | {rerun} | {verdict} |"
        )
    return "\n".join(lines)


def failure_details(
    report: CompareReport, failed_targets: int, mispredicted: list[str]
) -> list[TestFailureDetails]:
    """Collect all failures a Cargo bench shard should report to CI."""
    errors = []
    if failed_targets:
        message = f"{failed_targets} bench target(s) failed on the current commit"
        errors.append(TestFailureDetails(message, None))
    if regressions := report.regressions:
        message = f"benchmark regressions: {', '.join(r.id for r in regressions)}"
        table = render_markdown(replace(report, results=regressions))
        errors.append(TestFailureDetails(message, table))
    if mispredicted:
        message = f"closure prefilter predicted unchanged but binaries differ: {', '.join(mispredicted)}"
        errors.append(TestFailureDetails(message, None))
    return errors
