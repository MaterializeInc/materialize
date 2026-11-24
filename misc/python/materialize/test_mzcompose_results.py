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
import json
import threading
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
from materialize.ui import CommandFailureCausedUIError, UIError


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


def test_native_promotion_does_not_retire_or_kill(composition, monkeypatch):
    execute = Mock(return_value=SimpleNamespace(stdout='{"result":"Success"}'))
    cleanup = Mock()
    monkeypatch.setattr(composition, "exec", execute)
    monkeypatch.setattr(composition, "kill_fenced_mz", cleanup)

    composition.promote_mz("candidate", retire_mz_service=None)

    assert execute.call_count == 1
    assert "localhost:6878/api/leader/promote" in execute.call_args.args
    cleanup.assert_not_called()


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


@pytest.mark.parametrize("failure", ["lifecycle", "interrupt", "setup"])
def test_upsert_failure_joins_workers_before_returning(monkeypatch, failure):
    spec = importlib.util.spec_from_file_location(
        "native_upsert_workflow", MZ_ROOT / "test/0dt/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    started = threading.Event()
    release = threading.Event()
    expired = threading.Event()
    retried_after_failure = threading.Event()
    workers = []
    in_flight = threading.Condition()
    entered = []
    now = module.datetime.now(module.UTC)

    class Clock:
        @staticmethod
        def now(tz):
            return now + module.timedelta(seconds=201 if expired.is_set() else 0)

    class Worker(threading.Thread):
        def __init__(self, **kwargs):
            super().__init__(**kwargs)
            workers.append(self)

        def join(self, timeout=None):
            # Finish the outstanding fake I/O when its owner waits for it.
            # Without shutdown ownership, the blocked worker remains live at
            # workflow return, and the assertion below fails deterministically.
            release.set()
            super().join(timeout)

    c = MagicMock()
    c.override.side_effect = lambda *args: nullcontext()

    def testdrive(sql):
        if "CREATE SOURCE kafka_source" in sql:
            if failure == "setup" and threading.current_thread().name == "worker_0":
                expired.set()
                started.set()
                raise UIError("source setup failed")
        elif "kafka-ingest" in sql:
            if release.is_set():
                # Fail promptly rather than spin forever under the frozen
                # clock if cancellation stops preventing new batches.
                retried_after_failure.set()
                expired.set()
            else:
                with in_flight:
                    entered.append(threading.current_thread())
                    in_flight.notify_all()
                started.set()
                assert release.wait(10), "owner did not join its in-flight worker"

    def up(*services):
        if services == ("mz_new",):
            assert started.wait(10), "worker did not start"
            if failure != "setup":
                with in_flight:
                    assert in_flight.wait_for(
                        lambda: len(entered) == len(workers), timeout=10
                    ), "workers did not reach their in-flight batches"
            if failure == "interrupt":
                raise KeyboardInterrupt("candidate startup interrupted")
            if failure == "lifecycle":
                raise UIError("candidate startup failed")

    c.testdrive.side_effect = testdrive
    c.up.side_effect = up
    monkeypatch.setattr(module, "Thread", Worker)
    monkeypatch.setattr(module, "datetime", Clock)
    monkeypatch.setattr(module, "setup", lambda c: None)
    try:
        message = (
            "candidate startup failed"
            if failure == "lifecycle"
            else "source setup failed"
        )
        error = UIError
        if failure == "interrupt":
            error = KeyboardInterrupt
            message = "candidate startup interrupted"
        with pytest.raises(error, match=message):
            module.workflow_upsert_sources(c)
        assert workers and not any(worker.is_alive() for worker in workers)
        assert not retried_after_failure.is_set()
    finally:
        # Also reap workers when testing the unfixed implementation.
        expired.set()
        release.set()
        for worker in workers:
            if worker.ident is not None:
                worker.join(timeout=10)
                assert not worker.is_alive()


@pytest.mark.parametrize("expected_host", [None, "new"])
def test_cdc_reader_wait_requires_stable_convergence(monkeypatch, expected_host):
    spec = importlib.util.spec_from_file_location(
        "native_reader_workflow", MZ_ROOT / "test/0dt/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    def observe():
        if now < 1:
            return []
        if now < 2:
            return [None]
        if now < 3:
            return ["old", "new"]
        if now < 4:
            return ["old"]
        if now < 9:
            return ["intermediate"]
        return ["new"]

    monkeypatch.setattr(
        module, "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    )
    assert (
        module._wait_for_cdc_reader(
            observe, expected_host=expected_host, excluded_host="old"
        )
        == "new"
    )
    # Neither overlap nor a changing eligible host satisfies the stable window.
    assert now == 19


def test_cdc_reader_wait_rejects_sustained_old_ownership(monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "native_reader_workflow", MZ_ROOT / "test/0dt/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    now = 0.0

    def sleep(seconds):
        nonlocal now
        now += seconds

    monkeypatch.setattr(
        module, "time", SimpleNamespace(monotonic=lambda: now, sleep=sleep)
    )
    with pytest.raises(AssertionError, match="old"):
        module._wait_for_cdc_reader(lambda: ["old"], excluded_host="old")
    assert now == 300


@pytest.mark.parametrize(
    "receipt",
    [
        {"retired": 7, "environment_id": "expected-environment"},
        {"retired": 8, "environment_id": "expected-environment"},
        {"retired": 7, "environment_id": "other-environment"},
        {},
        None,
    ],
)
def test_native_retirement_checks_identity_without_cleanup(
    composition, monkeypatch, receipt
):
    execute = Mock(return_value=SimpleNamespace(stdout=json.dumps(receipt)))
    if receipt is None:
        execute.side_effect = UIError("HTTP 409")
    cleanup = Mock()
    monkeypatch.setattr(composition, "exec", execute)
    monkeypatch.setattr(composition, "kill_fenced_mz", cleanup)

    def retire():
        composition.retire_mz_deployment(
            "survivor", 7, environment_id="expected-environment"
        )

    if receipt is None:
        with pytest.raises(UIError, match="HTTP 409"):
            retire()
    elif receipt == {"retired": 7, "environment_id": "expected-environment"}:
        retire()
    else:
        with pytest.raises(AssertionError, match="Unexpected retirement receipt"):
            retire()

    args = execute.call_args.args
    assert args[0] == "survivor"
    assert args[-1] == "http://localhost:6882/api/deployments/7/retire"
    assert "--fail-with-body" in args
    assert json.loads(args[args.index("--data") + 1]) == {
        "environment_id": "expected-environment"
    }
    cleanup.assert_not_called()


@pytest.mark.parametrize("outcome", ["retired", "still_writable", "retire_error"])
def test_native_basic_checks_retired_writer_before_cleanup(monkeypatch, outcome):
    import psycopg

    spec = importlib.util.spec_from_file_location(
        "native_basic_workflow", MZ_ROOT / "test/0dt/mzcompose.py"
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "setup", Mock())
    monkeypatch.setattr(module, "setup_sql_server_testing", Mock())
    c = MagicMock(spec=Composition)
    old_session = MagicMock()
    c.sql_connection.return_value.__enter__.return_value = old_session
    c.attach_mock(old_session, "old_session")

    def execute(sql):
        if sql == "INSERT INTO t VALUES (99, 100)" and outcome == "retired":
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        rows = [(42,)] if sql == "SELECT * FROM basic_peer" else [(1,)]
        return SimpleNamespace(fetchall=lambda: rows)

    old_session.execute.side_effect = execute
    if outcome == "retire_error":
        c.retire_mz_deployment.side_effect = UIError("retirement failed")
        with pytest.raises(UIError, match="retirement failed"):
            module.workflow_basic(c)
    elif outcome == "still_writable":
        with pytest.raises(AssertionError, match="retired deployment accepted"):
            module.workflow_basic(c)
    else:
        module.workflow_basic(c)
        c.kill_fenced_mz.assert_called_once_with("mz_old")

    c.sql_connection.assert_called_once_with(service="mz_old")
    c.promote_mz.assert_called_once_with("mz_new", retire_mz_service=None)
    c.retire_mz_deployment.assert_called_once_with(
        "mz_new", 0, environment_id=module.DEFAULT_MZ_ENVIRONMENT_ID
    )
    events = c.method_calls
    promotion = events.index(call.promote_mz("mz_new", retire_mz_service=None))
    promoted = events.index(
        call.await_mz_deployment_status(module.DeploymentStatus.IS_LEADER, "mz_new")
    )
    recovered = events.index(
        call.sql("SELECT 1", service="mz_new", reuse_connection=False)
    )
    peer_write = events.index(call.old_session.execute("INSERT INTO t VALUES (13, 14)"))
    retirement = next(
        i for i, event in enumerate(events) if event[0] == "retire_mz_deployment"
    )
    assert promotion < promoted < recovered < peer_write < retirement
    if outcome == "retired":
        rejected_write = events.index(
            call.old_session.execute("INSERT INTO t VALUES (99, 100)")
        )
        assert retirement < rejected_write < events.index(call.kill_fenced_mz("mz_old"))
    else:
        c.kill_fenced_mz.assert_not_called()
    survivor_checks = [
        i
        for i, event in enumerate(events)
        if event[0] == "testdrive" and "CREATE TABLE basic_survivor" in event.args[0]
    ]
    if outcome == "retired":
        assert len(survivor_checks) == 1
        assert events.index(call.kill_fenced_mz("mz_old")) < survivor_checks[0]
    else:
        assert not survivor_checks


@pytest.mark.parametrize(
    "outcome", ["retry_then_success", "exhausted", "wrong_identity"]
)
def test_native_retirement_retries_only_explicit_contention(
    composition, monkeypatch, outcome
):
    message = (
        "environment identity does not match this controller"
        if outcome == "wrong_identity"
        else "catalog changed; retry the request"
    )
    failure = CommandFailureCausedUIError(
        "HTTP 409", cmd=["curl"], stdout=json.dumps({"error": message})
    )
    replies: list[CommandFailureCausedUIError | SimpleNamespace] = [failure] * (
        3 if outcome == "exhausted" else 1
    )
    if outcome == "retry_then_success":
        replies.append(
            SimpleNamespace(stdout='{"retired":7,"environment_id":"expected"}')
        )
    execute = Mock(side_effect=replies)
    cleanup = Mock()
    monkeypatch.setattr(composition, "exec", execute)
    monkeypatch.setattr(composition, "kill_fenced_mz", cleanup)
    monkeypatch.setattr("materialize.mzcompose.composition.time.sleep", lambda _: None)

    if outcome == "retry_then_success":
        composition.retire_mz_deployment("survivor", 7, environment_id="expected")
    else:
        with pytest.raises(CommandFailureCausedUIError, match="HTTP 409"):
            composition.retire_mz_deployment("survivor", 7, environment_id="expected")

    assert execute.call_count == len(replies)
    assert all(call == execute.call_args_list[0] for call in execute.call_args_list)
    cleanup.assert_not_called()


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


@pytest.fixture
def legacy_upgrade():
    path = MZ_ROOT / "test/legacy-upgrade/mzcompose.py"
    spec = importlib.util.spec_from_file_location("legacy_upgrade_workflow", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("retirement_fails", [False, True])
def test_current_source_native_lifecycle(legacy_upgrade, retirement_fails):
    c = MagicMock(spec=Composition)
    if retirement_fails:
        c.retire_mz_deployment.side_effect = UIError("retirement failed")
        with pytest.raises(UIError, match="retirement failed"):
            legacy_upgrade.test_upgrade_from_version(c, "current_source", "selected")
    else:
        legacy_upgrade.test_upgrade_from_version(c, "current_source", "selected")

    deployments = [
        invocation.args[0]
        for invocation in c.override.call_args_list
        if isinstance(invocation.args[0], legacy_upgrade.Materialized)
    ]
    assert [deployment.name for deployment in deployments] == [
        "materialized",
        "materialized2",
    ]
    for generation, deployment in enumerate(deployments):
        assert "pubsub" in deployment.config["depends_on"]
        assert "--persist-pubsub-external" in deployment.config["command"]
        assert "--persist-pubsub-url=http://pubsub:6879" in deployment.config["command"]
        assert (
            f"--environment-id={legacy_upgrade.DEFAULT_MZ_ENVIRONMENT_ID}"
            in deployment.config["command"]
        )
        assert f"--deploy-generation={generation}" in deployment.config["command"]

    lifecycle = [
        invocation
        for invocation in c.method_calls
        if invocation[0]
        in {
            "await_mz_deployment_status",
            "promote_mz",
            "retire_mz_deployment",
            "kill_fenced_mz",
        }
    ]
    expected = [
        call.await_mz_deployment_status(
            legacy_upgrade.DeploymentStatus.READY_TO_PROMOTE, "materialized2"
        ),
        call.promote_mz("materialized2", retire_mz_service=None),
        call.await_mz_deployment_status(
            legacy_upgrade.DeploymentStatus.IS_LEADER, "materialized2"
        ),
        call.retire_mz_deployment(
            "materialized2", 0, environment_id=legacy_upgrade.DEFAULT_MZ_ENVIRONMENT_ID
        ),
    ]
    if not retirement_fails:
        expected.append(call.kill_fenced_mz("materialized"))
    assert lifecycle == expected
    assert c.run_testdrive_files.call_count == (1 if retirement_fails else 2)


def test_data_ingest_retirement_tracks_generations_across_service_reuse():
    from materialize.data_ingest import transaction_def
    from materialize.data_ingest.workload import Workload

    c = MagicMock(spec=Composition)
    workload = Workload(azurite=False)
    deploy = transaction_def.ZeroDowntimeDeploy(c, 1, workload, azurite=False)
    expected = []
    for generation in range(3):
        previous = workload.mz_service
        assert list(deploy.generate([])) == [None]
        target = workload.mz_service
        expected.extend(
            [
                call.promote_mz(target, retire_mz_service=None),
                call.retire_mz_deployment(
                    target,
                    generation,
                    environment_id=transaction_def.DEFAULT_MZ_ENVIRONMENT_ID,
                ),
                call.kill_fenced_mz(previous),
            ]
        )
        service = c.override.call_args.args[0]
        assert service.name == target
        assert f"--deploy-generation={generation + 1}" in service.config["command"]

    assert [
        invocation
        for invocation in c.method_calls
        if invocation[0] in {"promote_mz", "retire_mz_deployment", "kill_fenced_mz"}
    ] == expected

    restart = transaction_def.RestartMz(c, 1, workload, azurite=False)
    assert list(restart.generate([])) == [None]
    assert c.retire_mz_deployment.call_count == 3
    assert "--deploy-generation=3" in c.override.call_args.args[0].config["command"]
    for invocation in c.override.call_args_list:
        service = invocation.args[0]
        assert "pubsub" in service.config["depends_on"]
        assert "--persist-pubsub-external" in service.config["command"]
        assert "--persist-pubsub-url=http://pubsub:6879" in service.config["command"]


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


@pytest.mark.parametrize("retirement_fails", [False, True])
def test_zippy_retirement_precedes_cleanup_and_routing(monkeypatch, retirement_fails):
    from materialize.zippy import mz_actions
    from materialize.zippy.framework import Capabilities, State

    c = MagicMock(spec=Composition)
    c.blob_store.return_value = "minio"
    c.is_running.return_value = True
    route = Mock()
    c.attach_mock(route, "route")
    monkeypatch.setattr(mz_actions, "restart_balancerd", route)
    state = State(external_storage=False)
    state.deploy_generation = 2
    if retirement_fails:
        c.retire_mz_deployment.side_effect = UIError("retirement failed")
        with pytest.raises(UIError, match="retirement failed"):
            mz_actions.Mz0dtDeploy(Capabilities()).run(c, state)
        c.kill_fenced_mz.assert_not_called()
        route.assert_not_called()
    else:
        mz_actions.Mz0dtDeploy(Capabilities()).run(c, state)
        c.kill_fenced_mz.assert_called_once_with("materialized")
        route.assert_called_once_with(c, state)
        events = [invocation[0] for invocation in c.method_calls]
        assert events.index("retire_mz_deployment") < events.index("kill_fenced_mz")
        assert events.index("kill_fenced_mz") < events.index("route")
    c.retire_mz_deployment.assert_called_once_with(
        "materialized2", 2, environment_id=mz_actions.DEFAULT_MZ_ENVIRONMENT_ID
    )
    c.promote_mz.assert_called_once_with("materialized2", retire_mz_service=None)
    service = c.override.call_args.args[0]
    assert "--deploy-generation=3" in service.config["command"]
    assert "--persist-pubsub-external" in service.config["command"]


@pytest.mark.parametrize("action_name", ["MzStart", "MzRestart"])
def test_zippy_restart_factories_keep_shared_relay_and_generation(action_name):
    from materialize.zippy import mz_actions
    from materialize.zippy.framework import Capabilities, State

    c = MagicMock(spec=Composition)
    c.blob_store.return_value = "minio"
    state = State(external_storage=False)
    state.mz_service = "materialized2"
    state.deploy_generation = 3
    getattr(mz_actions, action_name)(Capabilities()).run(c, state)
    service = c.override.call_args.args[0]
    assert service.name == "materialized2"
    assert "--deploy-generation=3" in service.config["command"]
    assert "pubsub" in service.config["depends_on"]
    assert "--persist-pubsub-external" in service.config["command"]
    assert "--persist-pubsub-url=http://pubsub:6879" in service.config["command"]
    c.up.assert_called_once_with("materialized2")
    assert call("pubsub") not in c.kill.call_args_list


@pytest.mark.parametrize("external", [False, True])
@pytest.mark.parametrize("restore_fails", [False, True])
def test_zippy_restore_quiesces_relay_and_only_external_storage(
    external, restore_fails
):
    from materialize.zippy.backup_and_restore_actions import BackupAndRestore
    from materialize.zippy.framework import Capabilities, State

    c = MagicMock(spec=Composition)
    c.blob_store.return_value = "minio"
    c.metadata_store.return_value = "cockroach"
    c.restore.side_effect = lambda *args: Composition.restore(c, *args)

    def execute(*args):
        if restore_fails and args[0] == "persistcli":
            raise UIError("blob restoration failed")

    c.exec.side_effect = execute
    state = State(external_storage=external)
    state.mz_service = "materialized2"
    state.deploy_generation = 3
    action = BackupAndRestore(Capabilities())
    if restore_fails:
        with pytest.raises(UIError, match="blob restoration failed"):
            action.run(c, state)
    else:
        action.run(c, state)

    # Exercise the real Composition/Cockroach restore helpers, mocking only I/O.
    events = []
    for invocation in c.method_calls:
        name, args, _ = invocation
        if name == "kill":
            events.append(("stop", args[0]))
        elif name == "backup":
            events.append(("backup",))
        elif name == "exec" and args[0] == "cockroach":
            assert "RESTORE DATABASE" in args[-1]
            events.append(("restore metadata",))
        elif name == "exec" and args[0] == "persistcli":
            assert "restore-blob" in args
            events.append(("restore blobs",))
        elif name == "up" and args[0] in ("materialized2", "storaged"):
            events.append(("start", args[0]))
    expected = [("stop", "storaged")] if external else []
    expected += [
        ("backup",),
        ("stop", "pubsub"),
        ("stop", "materialized2"),
        ("restore metadata",),
        ("restore blobs",),
    ]
    if not restore_fails:
        expected.append(("start", "materialized2"))
        if external:
            expected.append(("start", "storaged"))
    assert events == expected
    service = c.override.call_args.args[0]
    assert service.name == "materialized2"
    assert "--deploy-generation=3" in service.config["command"]
    assert "pubsub" in service.config["depends_on"]
    assert "--persist-pubsub-url=http://pubsub:6879" in service.config["command"]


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


@pytest.mark.parametrize("retirement_fails", [False, True])
def test_parallel_deploy_retires_captured_generation_before_cleanup(
    monkeypatch, retirement_fails
):
    from random import Random

    from materialize.parallel_workload import action
    from materialize.parallel_workload.executor import Executor

    sleep = Mock()
    monkeypatch.setattr(action.time, "sleep", sleep)
    c = MagicMock(spec=Composition)
    deploy = action.ZeroDowntimeDeployAction(Random(0), c, False, False)
    # Deployment only updates this state. Composition I/O is mocked separately.
    executor = SimpleNamespace(db=SimpleNamespace(retiring_generations=frozenset()))
    for generation in range(3):
        c.reset_mock()
        target = "materialized2" if generation % 2 == 0 else "materialized"
        previous = "materialized" if generation % 2 == 0 else "materialized2"

        def retiring(*args, **kwargs):
            assert executor.db.retiring_generations == frozenset(range(generation + 1))
            if retirement_fails and generation == 2:
                raise UIError("retirement failed")

        c.retire_mz_deployment.side_effect = retiring
        c.promote_mz.side_effect = lambda *args, **kwargs: (
            executor.db.retiring_generations == frozenset(range(generation))
        ) or pytest.fail("promotion alone must not authorize retirement errors")
        if retirement_fails and generation == 2:
            with pytest.raises(UIError, match="retirement failed"):
                deploy.run(cast(Executor, executor))
            c.kill_fenced_mz.assert_not_called()
        else:
            assert deploy.run(cast(Executor, executor))
            c.kill_fenced_mz.assert_called_once_with(previous)
        expected = [
            call.await_mz_deployment_status(
                action.DeploymentStatus.READY_TO_PROMOTE, target, timeout=1800
            ),
            call.promote_mz(target, retire_mz_service=None),
            call.await_mz_deployment_status(action.DeploymentStatus.IS_LEADER, target),
            call.retire_mz_deployment(
                target, generation, environment_id=action.DEFAULT_MZ_ENVIRONMENT_ID
            ),
        ]
        assert [
            invocation
            for invocation in c.method_calls
            if invocation[0]
            in {"await_mz_deployment_status", "promote_mz", "retire_mz_deployment"}
        ] == expected
        events = [invocation[0] for invocation in c.method_calls]
        if "kill_fenced_mz" in events:
            assert events.index("retire_mz_deployment") < events.index("kill_fenced_mz")
        service = c.override.call_args.args[0]
        assert service.name == target
        assert f"--deploy-generation={generation + 1}" in service.config["command"]
        assert "pubsub" in service.config["depends_on"]
        assert "--persist-pubsub-external" in service.config["command"]
        assert "--persist-pubsub-url=http://pubsub:6879" in service.config["command"]
        c.kill.assert_not_called()
    assert sleep.call_count == (2 if retirement_fails else 3)
    assert all(60 <= invocation.args[0] <= 120 for invocation in sleep.call_args_list)


@pytest.mark.parametrize(
    "scenario", ["0dt-deploy", "kill", "backup-restore", "regression"]
)
def test_parallel_launch_keeps_shared_relay_only_for_coexistence(monkeypatch, scenario):
    c = Composition(
        mzbuild.Repository(MZ_ROOT), "parallel-workload", resolve_image_specs=False
    )
    scope = c.workflows["default"].__globals__
    for operation in ("up", "exec", "default_port", "port"):
        monkeypatch.setattr(c, operation, Mock(return_value=6975))
    monkeypatch.setitem(scope, "toxiproxy_start", Mock())
    monkeypatch.setitem(scope, "setup_sql_server_testing", Mock())
    monkeypatch.setitem(scope, "os", SimpleNamespace(_exit=Mock()))

    def run(*args):
        config = c.compose["services"]["materialized"]
        shared = scenario == "0dt-deploy"
        assert ("pubsub" in config["depends_on"]) == shared
        assert ("--persist-pubsub-external" in config["command"]) == shared
        assert (
            "--persist-pubsub-url=http://pubsub:6879" in config["command"]
        ) == shared
        assert ("materialized2" in args[1]) == shared
        assert args[3] == 7 and args[6] == 3

    execute = Mock(side_effect=run)
    monkeypatch.setitem(scope, "run", execute)
    c.workflows["default"](
        c,
        WorkflowArgumentParser(
            "default", "", ["--scenario", scenario, "--runtime", "7", "--threads", "3"]
        ),
    )
    execute.assert_called_once()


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
