# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import argparse
import copy
import importlib.util
from contextlib import nullcontext
from types import SimpleNamespace
from typing import cast
from unittest import SkipTest
from unittest.mock import MagicMock, Mock, call

import pytest

from materialize import MZ_ROOT, mzbuild
from materialize.cli.mzcompose import RunCommand
from materialize.mz_version import MzVersion
from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.services.pubsub import Pubsub


@pytest.fixture
def composition(tmp_path, monkeypatch):
    (tmp_path / "mzcompose.py").write_text("SERVICES = []\n")
    repo = cast(
        mzbuild.Repository,
        SimpleNamespace(
            compositions={"results": tmp_path}, rd=SimpleNamespace(coverage=False)
        ),
    )
    c = Composition(repo, "results", resolve_image_specs=False, silent=True)
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("BUILDKITE_JOB_ID", raising=False)
    monkeypatch.setattr("materialize.buildkite.is_in_buildkite", lambda: False)
    return c


def run_workflow(c, monkeypatch, body, name="default", composition_name="results"):
    c.workflows[name] = body
    monkeypatch.setattr(c, "workflow", lambda *args: body())
    RunCommand().handle_composition(
        argparse.Namespace(
            workflow=name,
            unknown_args=[],
            unknown_subargs=[name],
            find=composition_name,
        ),
        c,
    )


@pytest.mark.parametrize("image", [None, "known-compatible-native-image"])
def test_native_deployment_overrides_keep_the_external_relay(image):
    path = MZ_ROOT / "test/0dt/mzcompose.py"
    spec = importlib.util.spec_from_file_location("native_deployment_workflow", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    service = module.native_mz(
        name="candidate", image=image, options=["--unsafe-mode"], depends_on=["other"]
    )
    assert "--persist-pubsub-external" in service.config["command"]
    assert "--persist-pubsub-url=http://pubsub:6879" in service.config["command"]
    assert "--unsafe-mode" in service.config["command"]
    assert {"pubsub", "other"} <= service.config["depends_on"].keys()
    relay = module.Pubsub(image=image).config
    assert ("mzbuild" in relay) == (image is None)
    assert ("image" in relay) == (image is not None)
    assert relay["entrypoint"] == ["tini", "--", "pubsubd"]
    assert "ports" not in relay
    assert "volumes" not in relay


def test_native_relay_needs_no_standalone_published_image():
    repo = mzbuild.Repository(MZ_ROOT)
    published = {
        image.name
        for image in repo.resolve_dependencies(image for image in repo if image.publish)
    }
    relay = Pubsub().config
    assert relay["mzbuild"] == "materialized"
    assert relay["mzbuild"] in published
    assert "pubsubd" not in published


def test_cleanup_does_not_overwrite_reports(composition, monkeypatch, tmp_path):
    c = composition
    for filename in ("junit_mzcompose.xml", "junit_mzcompose-skipped.xml"):
        (tmp_path / filename).write_text("existing report")
    annotate = Mock()
    monkeypatch.setattr("materialize.buildkite.is_in_buildkite", lambda: True)
    monkeypatch.setattr("materialize.buildkite.add_annotation", annotate)

    def body():
        with c.test_case("unsupported"):
            raise SkipTest("Unsupported upgrade")

    run_workflow(c, monkeypatch, body, name="ci-cleanup")
    assert all(
        path.read_text() == "existing report" for path in tmp_path.glob("junit_*.xml")
    )
    annotate.assert_not_called()


@pytest.mark.parametrize("external", [False, True])
def test_zippy_storage_topology_keeps_source_actions_eligible(external):
    from datetime import timedelta

    from materialize.zippy.framework import Action, Test
    from materialize.zippy.mz_actions import Mz0dtDeploy
    from materialize.zippy.scenarios import Scenario
    from materialize.zippy.storaged_actions import StoragedStart
    from materialize.zippy.storaged_capabilities import StoragedRunning

    class NeedsStorage(Action):
        @classmethod
        def requires(cls):
            return {StoragedRunning}

        def run(self, c, state):
            c.sql("storage action remains eligible")

    class StorageScenario(Scenario):
        def bootstrap(self):
            return [StoragedStart]

        def actions_with_weight(self):
            actions: dict[type[Action], int] = {NeedsStorage: 1}
            if not external:
                actions[Mz0dtDeploy] = 0
            return actions

        def finalization(self):
            return []

    c = MagicMock(spec=Composition)
    Test(StorageScenario(), actions=2, max_execution_time=timedelta(seconds=10)).run(c)
    c.sql.assert_called_once_with("storage action remains eligible")
    assert c.up.call_args_list == ([call("storaged")] if external else [])


@pytest.mark.parametrize("scenario", ["UserTables", "PostgresCdc"])
def test_zippy_native_replica_override_spans_execution_and_restores(
    monkeypatch, scenario
):
    repo = mzbuild.Repository(MZ_ROOT)
    c = Composition(repo, "zippy", resolve_image_specs=False)
    scope = c.workflows["default"].__globals__
    before = copy.deepcopy(c.compose["services"])
    rm = Mock()
    monkeypatch.setattr(c, "rm", rm)
    for operation in ("up", "sql", "enable_minio_versioning", "pull_if_variable"):
        monkeypatch.setattr(c, operation, Mock())
    monkeypatch.setattr(c, "sql_query", Mock(return_value=[("u10", "u20")]))
    monkeypatch.setitem(scope, "setup_default_ssh_test_connection", Mock())
    shared_options = ["--catalog-config=test", "--catalog-deploy-generation=0"]
    options = Mock(return_value=shared_options)
    monkeypatch.setitem(scope, "native_catalog_options", options)

    def run(composition):
        rm.assert_called_once_with("materialized")
        command = composition.compose["services"]["storaged"]["command"]
        if scenario == "PostgresCdc":
            assert "--catalog-cluster-id=u10" in command
            assert "--catalog-replica-id=u20" in command
            assert all(option in command for option in shared_options)
            assert "--persist-pubsub-url=http://pubsub:6879" in command
        else:
            options.assert_not_called()
        for service in ("materialized", "materialized2"):
            config = composition.compose["services"][service]
            assert "pubsub" in config["depends_on"]
            assert "--persist-pubsub-external" in config["command"]

    execute = Mock(side_effect=run)
    monkeypatch.setitem(scope, "Test", lambda **kwargs: SimpleNamespace(run=execute))
    c.workflows["default"](
        c,
        WorkflowArgumentParser(
            "default", "", ["--scenario", scenario, "--actions", "0"]
        ),
    )
    execute.assert_called_once_with(c)
    for service in ("materialized", "materialized2", "storaged"):
        assert c.compose["services"][service] == before[service]


@pytest.mark.parametrize(
    "scenario_name",
    [
        "RestartClusterdCompute",
        "RestartEnvironmentdClusterdStorage",
        "KillClusterdStorage",
    ],
)
def test_native_compute_plans_declare_inventory_before_launch(scenario_name):
    from materialize.checks import mzcompose_actions, scenarios
    from materialize.checks.executors import MzcomposeExecutor
    from materialize.checks.features import Features

    scenario = getattr(scenarios, scenario_name)(
        [], MzcomposeExecutor(Mock()), Features([])
    )
    plan = scenario.actions()
    declaration = next(
        i
        for i, a in enumerate(plan)
        if isinstance(a, mzcompose_actions.UseClusterdCompute)
    )
    starts = [
        (i, a)
        for i, a in enumerate(plan)
        if isinstance(a, mzcompose_actions.StartClusterdCompute)
    ]
    assert starts and all(declaration < i for i, _ in starts)
    assert all(action is starts[0][1] for _, action in starts)


@pytest.mark.parametrize("preserve_ports", [False, True])
def test_native_compute_start_retains_inventory_and_shared_context(
    composition, monkeypatch, preserve_ports
):
    from materialize.checks import mzcompose_actions

    c = composition
    c.preserve_ports = preserve_ports
    c.repo.images = {
        "materialized": Mock(docker_name=Mock(return_value="materialize/materialized"))
    }
    c.compose["services"]["clusterd_compute_1"] = {}
    lookup = Mock(return_value=[("u1", "u2")])
    monkeypatch.setattr(c, "sql_query", lookup)
    monkeypatch.setattr(c, "pull_if_variable", Mock())
    launches = []
    monkeypatch.setattr(
        c,
        "up",
        lambda *args: launches.append(
            copy.deepcopy(c.compose["services"]["clusterd_compute_1"])
        ),
    )
    context = Mock(
        return_value=["--catalog-deploy-generation=7", "--catalog-config={}"]
    )
    monkeypatch.setattr(mzcompose_actions, "native_catalog_options", context)
    executor = Mock()
    executor.mzcompose_composition.return_value = c
    start = mzcompose_actions.StartClusterdCompute()
    start.execute(executor)
    lookup.return_value = [("u1", "u3")]
    start.execute(executor)

    first, second = launches
    assert first == second
    assert {
        "--catalog-cluster-id=u1",
        "--catalog-replica-id=u2",
        *context.return_value,
    } <= set(first["command"])
    assert first["ports"] == [
        f"127.0.0.1:{port if preserve_ports else ''}:{port}"
        for port in (2100, 2101, 6878)
    ]
    lookup.assert_called_once()
    context.assert_called_once_with(c)


def test_native_compute_start_requires_declared_inventory(monkeypatch):
    from materialize.checks import mzcompose_actions

    c = Mock()
    c.sql_query.return_value = []
    executor = Mock()
    executor.mzcompose_composition.return_value = c
    with pytest.raises(ValueError):
        mzcompose_actions.StartClusterdCompute().execute(executor)
    c.override.assert_not_called()
    c.up.assert_not_called()


def test_historical_compute_start_keeps_its_original_interface(monkeypatch):
    from materialize.checks import mzcompose_actions

    c = Mock()
    c.override.side_effect = lambda *args: nullcontext()
    context = Mock(
        side_effect=AssertionError("historical launch requested native context")
    )
    monkeypatch.setattr(mzcompose_actions, "native_catalog_options", context)
    executor = Mock()
    executor.mzcompose_composition.return_value = c
    mzcompose_actions.StartClusterdCompute(tag=MzVersion.parse_mz("v26.30.0")).execute(
        executor
    )
    service = c.override.call_args.args[0]
    assert service.config["image"] == "materialize/clusterd:v26.30.0"
    assert not any(arg.startswith("--catalog-") for arg in service.config["command"])
    c.sql_query.assert_not_called()
    context.assert_not_called()
