# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import argparse
import sys
from importlib import import_module
from unittest.mock import MagicMock, Mock, call

import pytest

from materialize import MZ_ROOT
from materialize.feature_benchmark.measurement import (
    Measurement,
    MeasurementType,
    MeasurementUnit,
)
from materialize.mzcompose import loader


@pytest.fixture
def load_benchmark(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(MZ_ROOT / "test"))
    monkeypatch.setattr(loader, "composition_path", tmp_path)
    return lambda name: import_module(f"{name}.mzcompose")


def test_parallel_retry_keeps_current_guarantees(monkeypatch, load_benchmark):
    runner = load_benchmark("parallel-benchmark")
    monkeypatch.setattr(
        sys, "argv", ["bench", "--scenario", "Scenario", "--other-tag", "baseline"]
    )
    monkeypatch.setattr(runner.buildkite, "shard_list", lambda items, key: items)
    scenario = object.__new__(runner.Scenario)
    stats = [{scenario: {"query": i}} for i in range(4)]
    measure = Mock(side_effect=[(s, []) for s in stats])
    compare = Mock(side_effect=[([], {"Scenario"}), ([], set())])
    monkeypatch.setattr(runner, "run_once", measure)
    monkeypatch.setattr(runner, "check_regressions", compare)
    monkeypatch.setattr(runner, "upload_results_to_test_analytics", Mock())

    runner.workflow_default(Mock(), argparse.ArgumentParser())

    assert [
        (c.kwargs["tag"], c.kwargs["guarantees"]) for c in measure.call_args_list
    ] == [(None, True), ("baseline", False), ("baseline", False), (None, True)]
    assert compare.call_args_list == [
        call(stats[0], stats[1], "baseline"),
        call(stats[3], stats[2], "baseline"),
    ]


def feature_args(*, measure_memory: bool) -> argparse.Namespace:
    return argparse.Namespace(
        this_size=1,
        other_size=2,
        this_tag=None,
        other_tag=None,
        this_params=None,
        other_params=None,
        this_balancerd=False,
        other_balancerd=False,
        scale=None,
        measure_memory=measure_memory,
        skip_other=False,
        azurite=False,
        max_measurements=2,
    )


def test_feature_retry_runs_shared_setup_on_baseline(monkeypatch, load_benchmark):
    runner = load_benchmark("feature-benchmark")
    composition = MagicMock()
    composition.query_mz_version.return_value = "v26.1.0"
    events = []

    def measure(benchmark):
        size = benchmark._default_size
        setup = Mock()
        setup.run.side_effect = lambda **_: events.append(("setup", size))
        benchmark.run_shared(Mock(shared=lambda: setup))
        events.append(("measure", size))
        result = Mock(measurement_type=MeasurementType.WALLCLOCK)
        result.aggregate.return_value = size
        result.unit.return_value = MeasurementUnit.SECONDS
        return {result.measurement_type: result}

    monkeypatch.setattr(runner, "start_overridden_mz_clusterd_and_cockroach", Mock())
    monkeypatch.setattr(runner.Benchmark, "run", measure)
    result = runner.run_one_scenario(
        composition,
        runner.Scenario,
        feature_args(measure_memory=False),
        first_run=False,
        other_first=True,
    )
    assert events == [("setup", 2), ("measure", 2), ("measure", 1)]
    [metric] = result.metrics
    assert (metric.this(), metric.other()) == (1, 2)


def test_feature_memory_compares_shared_iterations(monkeypatch, load_benchmark):
    runner = load_benchmark("feature-benchmark")
    composition = MagicMock()
    composition.query_mz_version.return_value = "v26.1.0"
    # The candidate runs one iteration more than the baseline.
    series = {1: [5, 7, 1], 2: [5, 7]}

    def measure(benchmark):
        for kind, aggregation in benchmark._aggregations.items():
            for value in series[benchmark._default_size]:
                aggregation.append_measurement(
                    Measurement(kind, value, MeasurementUnit.COUNT)
                )
        return benchmark._aggregations

    monkeypatch.setattr(runner, "start_overridden_mz_clusterd_and_cockroach", Mock())
    monkeypatch.setattr(runner.Benchmark, "run", measure)
    result = runner.run_one_scenario(
        composition, runner.Scenario, feature_args(measure_memory=True), first_run=False
    )
    assert {m.measurement_type: (m.this(), m.other()) for m in result.metrics} == {
        MeasurementType.WALLCLOCK: (1, 5),
        MeasurementType.MEMORY_MZ: (6, 6),
        MeasurementType.MEMORY_CLUSTERD: (6, 6),
    }
