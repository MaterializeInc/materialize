# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import json
from importlib import import_module
from pathlib import Path
from unittest.mock import Mock

import pytest

from materialize import MZ_ROOT
from materialize.cargo_bench.compare import (
    Verdict,
    compare,
    confirm,
    failure_details,
    format_duration,
    render_markdown,
)
from materialize.cargo_bench.targets import BenchTarget, BuiltBench


def _estimate(point: float, lower: float, upper: float) -> dict:
    return {
        "confidence_interval": {
            "confidence_level": 0.95,
            "lower_bound": lower,
            "upper_bound": upper,
        },
        "point_estimate": point,
        "standard_error": 0.0,
    }


def _estimates(mean_ns: float) -> dict:
    e = _estimate(mean_ns, mean_ns * 0.99, mean_ns * 1.01)
    return {
        "mean": e,
        "median": e,
        "median_abs_dev": e,
        "slope": None,
        "std_dev": e,
    }


def _write(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))


def _bench(
    root: Path,
    directory: str,
    full_id: str,
    current_ns: float,
    ancestor_ns: float | None = None,
    change: tuple[float, float, float] | None = None,
) -> None:
    d = root / directory
    _write(d / "new" / "benchmark.json", {"full_id": full_id})
    _write(d / "new" / "estimates.json", _estimates(current_ns))
    if ancestor_ns is not None:
        _write(d / "ancestor" / "estimates.json", _estimates(ancestor_ns))
    if change is not None:
        point, lower, upper = change
        e = _estimate(point, lower, upper)
        _write(d / "change" / "estimates.json", {"mean": e, "median": e})


def test_verdicts(tmp_path: Path) -> None:
    _bench(tmp_path, "g/regressed", "g/regressed", 120.0, 100.0, (0.20, 0.15, 0.25))
    _bench(tmp_path, "g/noisy", "g/noisy", 115.0, 100.0, (0.15, 0.05, 0.25))
    _bench(tmp_path, "g/faster", "g/faster", 80.0, 100.0, (-0.20, -0.25, -0.15))
    _bench(tmp_path, "g/same", "g/same", 101.0, 100.0, (0.01, -0.01, 0.03))
    _bench(tmp_path, "g/brand_new", "g/brand_new", 50.0)

    report = compare(tmp_path, threshold=0.10)

    verdicts = {r.id: r.verdict for r in report.results}
    assert verdicts == {
        "g/regressed": Verdict.REGRESSION,
        "g/noisy": Verdict.UNCHANGED,
        "g/faster": Verdict.IMPROVEMENT,
        "g/same": Verdict.UNCHANGED,
        "g/brand_new": Verdict.NEW,
    }
    assert report.has_regressions
    assert report.warnings == []


def test_ordering_regressions_first(tmp_path: Path) -> None:
    _bench(tmp_path, "a", "a", 50.0)
    _bench(tmp_path, "b", "b", 101.0, 100.0, (0.01, -0.01, 0.03))
    _bench(tmp_path, "c", "c", 80.0, 100.0, (-0.20, -0.25, -0.15))
    _bench(tmp_path, "d", "d", 120.0, 100.0, (0.20, 0.15, 0.25))
    _bench(tmp_path, "e", "e", 150.0, 100.0, (0.50, 0.45, 0.55))

    report = compare(tmp_path, threshold=0.10)

    assert [r.id for r in report.results] == ["e", "d", "c", "b", "a"]


def test_new_benchmark_has_no_ancestor_fields(tmp_path: Path) -> None:
    _bench(tmp_path, "n", "n", 50.0)

    [result] = compare(tmp_path, threshold=0.10).results

    assert result.verdict == Verdict.NEW
    assert result.current_mean == 50.0
    assert result.ancestor_mean is None
    assert result.change_mean is None


def test_missing_change_with_ancestor_warns_and_is_new(tmp_path: Path) -> None:
    _bench(tmp_path, "m", "m", 50.0, ancestor_ns=40.0)

    report = compare(tmp_path, threshold=0.10)

    [result] = report.results
    assert result.verdict == Verdict.NEW
    assert result.ancestor_mean == 40.0
    assert len(report.warnings) == 1
    assert "m" in report.warnings[0]


def test_stale_change_without_ancestor_is_ignored(tmp_path: Path) -> None:
    _bench(tmp_path, "s", "s", 50.0, change=(0.5, 0.4, 0.6))

    [result] = compare(tmp_path, threshold=0.10).results

    assert result.verdict == Verdict.NEW


def test_ancestor_benchmark_json_not_double_counted(tmp_path: Path) -> None:
    _bench(tmp_path, "d", "d", 110.0, 100.0, (0.10, 0.05, 0.15))
    # Criterion copies benchmark.json into the baseline directory it saves,
    # not just into "new/". A discovery loop keyed on "any benchmark.json"
    # rather than the "new" directory name would count this id twice.
    _write(tmp_path / "d" / "ancestor" / "benchmark.json", {"full_id": "d"})

    report = compare(tmp_path, threshold=0.10)

    assert len(report.results) == 1


def test_no_regressions(tmp_path: Path) -> None:
    _bench(tmp_path, "b", "b", 101.0, 100.0, (0.01, -0.01, 0.03))

    assert not compare(tmp_path, threshold=0.10).has_regressions


def test_current_first_confirmation_uses_current_over_ancestor(tmp_path: Path) -> None:
    # Criterion timed current first (125) and reported ancestor (100) relative to it.
    _bench(tmp_path, "id", "id", 100, 125, (-0.20, -0.25, -0.10))
    (tmp_path / "id/ancestor").rename(tmp_path / "id/current")
    _write(tmp_path / "id/current/benchmark.json", {"full_id": "id"})
    [result] = compare(tmp_path, 0.10, current_first=True).results

    assert (result.current_mean, result.ancestor_mean) == (125, 100)
    assert result.change_mean == pytest.approx(0.25)
    assert result.change_lower == pytest.approx(1 / 9)
    assert result.change_upper == pytest.approx(1 / 3)
    assert result.verdict == Verdict.REGRESSION


def test_regression_reruns_current_first(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(MZ_ROOT / "test"))
    runner = import_module("cargo-bench.mzcompose")
    target = BenchTarget("pkg", "bench", ())
    ancestor, head = [
        BuiltBench("pkg", "bench", tmp_path / side, tmp_path)
        for side in ("ancestor", "current")
    ]
    _bench(tmp_path, "id", "id", 125, 100, (0.25, 0.21, 0.29))
    monkeypatch.setattr(runner, "compare", Mock(return_value=compare(tmp_path, 0.10)))
    monkeypatch.setattr(runner, "cargo_bench_dir", lambda: tmp_path)
    monkeypatch.setattr(runner, "loaded_image_digest", lambda *_: None)
    measure = Mock(side_effect=[None, None, 17, None])
    monkeypatch.setattr(runner, "run_bench", measure)
    _, current_failures, _, _ = runner.run_benches(
        [head], [ancestor], [target], [target], {}, tmp_path, 0.10
    )
    assert [(c.args[0], c.args[1][-2:]) for c in measure.call_args_list] == [
        (ancestor, ["--save-baseline", "ancestor"]),
        (head, ["--baseline-lenient", "ancestor"]),
        (head, ["--save-baseline", "current"]),
        (ancestor, ["--baseline-lenient", "current"]),
    ]
    assert current_failures == [runner.TargetFailure(target, 17)]


def test_ancestor_without_raw_csv_measured_wall_time(tmp_path: Path) -> None:
    _bench(tmp_path, "w", "w", 2.5e7, 2.0e6, (11.5, 11.4, 11.6))
    (tmp_path / "w" / "new" / "raw.csv").write_text(
        "group,function,value,throughput_num,throughput_type,sample_measured_value,unit,iteration_count\n"
        "w,,,,,1.0,instructions,1\n"
    )

    report = compare(tmp_path, threshold=0.10)

    assert [r.verdict for r in report.results] == [Verdict.NEW]
    assert report.warnings == [
        "w: ancestor measured ns, current instructions, treating as new"
    ]


def test_format_duration() -> None:
    assert format_duration(999.4) == "999.40 ns"
    assert format_duration(1_500.0) == "1.50 µs"
    assert format_duration(2_500_000.0) == "2.50 ms"
    assert format_duration(3_000_000_000.0) == "3.00 s"


def test_render_markdown(tmp_path: Path) -> None:
    _bench(tmp_path, "g/regressed", "g/regressed", 120.0, 100.0, (0.20, 0.15, 0.25))
    _bench(tmp_path, "g/brand_new", "g/brand_new", 50.0)
    report = compare(tmp_path, threshold=0.10)

    markdown = render_markdown(report)

    lines = markdown.splitlines()
    assert (
        lines[0]
        == "| Benchmark | Ancestor | Current | Change | 95% CI | Rerun | Verdict |"
    )
    assert lines[1] == "| --- | --- | --- | --- | --- | --- | --- |"
    assert lines[2] == (
        "| g/regressed | 100.00 ns | 120.00 ns | +20.0% | [+15.0%, +25.0%] |  | **regression** |"
    )
    assert lines[3] == "| g/brand_new |  | 50.00 ns |  |  |  | new |"


def test_target_failure_keeps_regression_table(tmp_path: Path) -> None:
    _bench(tmp_path, "slow", "slow", 125, 100, (0.25, 0.21, 0.29))
    _bench(tmp_path, "new", "added", 50)
    report = compare(tmp_path, 0.10)
    target, regression, closure = failure_details(report, 1, ["pkg"])
    assert "1 bench target" in target.message
    assert regression.message == "benchmark regressions: slow"
    assert regression.details == "\n".join(render_markdown(report).splitlines()[:3])
    assert "pkg" in closure.message


def test_confirm_keeps_regression_the_rerun_reproduces(tmp_path: Path) -> None:
    _bench(tmp_path / "a", "g/slow", "g/slow", 120.0, 100.0, (0.20, 0.15, 0.25))
    _bench(tmp_path / "a", "g/same", "g/same", 100.0, 100.0, (0.0, -0.01, 0.01))
    _bench(tmp_path / "b", "g/slow", "g/slow", 118.0, 100.0, (0.18, 0.14, 0.22))

    report = confirm(compare(tmp_path / "a", 0.10), compare(tmp_path / "b", 0.10))

    assert [(r.id, r.verdict) for r in report.results] == [
        ("g/slow", Verdict.REGRESSION),
        ("g/same", Verdict.UNCHANGED),
    ]
    assert report.results[0].rerun_change == 0.18
    assert report.has_regressions
    assert report.warnings == []


def test_confirm_downgrades_regression_the_rerun_does_not_reproduce(
    tmp_path: Path,
) -> None:
    _bench(tmp_path / "a", "g/slow", "g/slow", 120.0, 100.0, (0.20, 0.15, 0.25))
    _bench(tmp_path / "a", "g/fast", "g/fast", 80.0, 100.0, (-0.20, -0.25, -0.15))
    _bench(tmp_path / "b", "g/slow", "g/slow", 101.0, 100.0, (0.01, -0.01, 0.03))

    report = confirm(compare(tmp_path / "a", 0.10), compare(tmp_path / "b", 0.10))

    assert [(r.id, r.verdict) for r in report.results] == [
        ("g/slow", Verdict.UNCONFIRMED),
        ("g/fast", Verdict.IMPROVEMENT),
    ]
    assert report.results[0].rerun_change == 0.01
    assert not report.has_regressions
    assert "| +1.0% | unconfirmed |" in render_markdown(report).splitlines()[2]


def test_confirm_warns_when_rerun_lacks_the_benchmark(tmp_path: Path) -> None:
    _bench(tmp_path / "a", "g/slow", "g/slow", 120.0, 100.0, (0.20, 0.15, 0.25))
    (tmp_path / "b").mkdir()

    report = confirm(compare(tmp_path / "a", 0.10), compare(tmp_path / "b", 0.10))

    assert report.results[0].verdict == Verdict.REGRESSION
    assert report.results[0].rerun_change is None
    assert report.has_regressions
    assert report.warnings == [
        "g/slow: the rerun produced no comparison, keeping the regression"
    ]


def test_confirm_keeps_regression_when_the_rerun_has_no_comparison(
    tmp_path: Path,
) -> None:
    _bench(tmp_path / "a", "g/slow", "g/slow", 120.0, 100.0, (0.20, 0.15, 0.25))
    # The rerun's ancestor run failed, so only the current side landed and
    # criterion wrote no change estimate.
    _bench(tmp_path / "b", "g/slow", "g/slow", 120.0)

    report = confirm(compare(tmp_path / "a", 0.10), compare(tmp_path / "b", 0.10))

    assert report.results[0].verdict == Verdict.REGRESSION
    assert report.has_regressions
    assert report.warnings == [
        "g/slow: the rerun produced no comparison, keeping the regression"
    ]


def test_confirm_with_no_rerun_directory(tmp_path: Path) -> None:
    _bench(tmp_path / "a", "g/same", "g/same", 100.0, 100.0, (0.0, -0.01, 0.01))

    report = confirm(compare(tmp_path / "a", 0.10), compare(tmp_path / "gone", 0.10))

    assert [(r.id, r.verdict) for r in report.results] == [
        ("g/same", Verdict.UNCHANGED)
    ]
    assert report.warnings == []
