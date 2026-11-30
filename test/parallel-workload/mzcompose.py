# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Runs a randomized parallel workload stressing all parts of Materialize, can
mostly find panics and unexpected errors. See zippy for a sequential randomized
tests which can verify correctness.
"""

import os
import random

import requests

from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.service import Service as MzComposeService
from materialize.mzcompose.services.azurite import Azurite
from materialize.mzcompose.services.cockroach import Cockroach
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.services.minio import Mc, Minio
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.polaris import Polaris, PolarisBootstrap
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.schema_registry import SchemaRegistry
from materialize.mzcompose.services.sql_server import (
    SqlServer,
    setup_sql_server_testing,
)
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.mzcompose.services.toxiproxy import Toxiproxy
from materialize.parallel_workload.catalog_transactions import (
    catalog_result_outcome,
    description_outcome,
    explain_ddl_rejection,
    hammer,
    independent_ddl,
    late_binding,
    rename_noop,
    schema_swap,
    source_ddl,
    source_drop_conflicts,
    source_late_binding,
    source_noop,
    source_noop_conflict,
)
from materialize.parallel_workload.parallel_workload import parse_common_args, run
from materialize.parallel_workload.settings import (
    ADDITIONAL_SYSTEM_PARAMETER_DEFAULTS,
    COCKROACH_SCENARIOS,
    Complexity,
    Scenario,
)
from materialize.parallel_workload.staged_catalog import (
    PREPARATION_LOG_FILTER,
    purification_connection_change,
)

SERVICES = [
    Cockroach(setup_materialize=True, in_memory=True),
    Postgres(),
    MySql(),
    SqlServer(),
    PolarisBootstrap(),
    Polaris(),
    Kafka(
        auto_create_topics=False,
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
    Minio(setup_materialize=True, additional_directories=["copytos3"]),
    Azurite(),
    Mc(),
    Materialized(),
    Materialized(name="materialized2"),
    MzComposeService("sqlsmith", {"mzbuild": "sqlsmith"}),
    MzComposeService(
        name="persistcli",
        config={"mzbuild": "jobs"},
    ),
    Toxiproxy(),
    Testdrive(no_reset=True),
]


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    parse_common_args(parser)
    args = parser.parse_args()

    print(f"--- Random seed is {args.seed}")
    service_names = [
        "postgres",
        "mysql",
        "sql-server",
        "kafka",
        "schema-registry",
        # Still required for backups/s3 testing even when we use Azurite as blob store
        "minio",
        "materialized",
    ]

    random.seed(args.seed)
    scenario = Scenario(args.scenario)
    complexity = Complexity(args.complexity)
    sanity_restart = False

    external = scenario in COCKROACH_SCENARIOS

    if external:
        service_names.append("cockroach")

    with c.override(
        Materialized(
            external_blob_store=external,
            blob_store_is_azure=args.azurite,
            external_metadata_store=("toxiproxy" if external else False),
            metadata_store=("cockroach" if external else "postgres-metadata"),
            ports=["6975:6875", "6976:6876", "6977:6877"],
            sanity_restart=sanity_restart,
            default_replication_factor=1,
            additional_system_parameter_defaults=ADDITIONAL_SYSTEM_PARAMETER_DEFAULTS,
            lazyfs=scenario == Scenario.PowerLoss,
        ),
        Toxiproxy(seed=random.randrange(2**63)),
    ):
        toxiproxy_start(c, external)
        c.up(
            *service_names,
            Service("polaris-bootstrap", idle=True),
            Service("polaris", idle=True),
        )
        setup_sql_server_testing(c)

        c.up(Service("mc", idle=True))
        c.exec(
            "mc",
            "mc",
            "alias",
            "set",
            "persist",
            "http://minio:9000/",
            "minioadmin",
            "minioadmin",
        )
        c.exec("mc", "mc", "version", "enable", "persist/persist")

        ports = {s: c.default_port(s) for s in service_names}
        ports["http"] = c.port("materialized", 6876)
        ports["mz_system"] = c.port("materialized", 6877)
        if scenario == Scenario.ZeroDowntimeDeploy:
            ports["materialized2"] = 7075
            ports["http2"] = 7076
            ports["mz_system2"] = 7077
        # try:
        run(
            "127.0.0.1",
            ports,
            args.seed,
            args.runtime,
            complexity,
            scenario,
            args.threads,
            args.naughty_identifiers,
            args.replicas,
            c,
            args.azurite,
            sanity_restart,
        )
        # Don't wait for potentially hanging threads that we are ignoring
        os._exit(0)
        # TODO: Only ignore errors that will be handled by parallel-workload, not others
        # except Exception:
        #     print("--- Execution of parallel-workload failed")
        #     print_exc()
        #     # Don't fail the entire run. We ran into a crash,
        #     # ci-annotate-errors will handle this if it's an unknown failure.
        #     return


def workflow_catalog_transactions(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Opt-in catalog command execution contracts and a no-retry DDL hammer."""
    rename_cases = [
        "independent",
        "replacement",
        "rename_away",
        "destination",
        "authorization",
        "rename-noop",
        "source-noop-boundary",
        "show-create",
        "explain-rejection",
        "description",
        "swap",
        "hammer",
    ]
    cases = [
        *rename_cases,
        "source",
        "source-binding",
        "source-noop",
        "source-drop",
        "source-preparation",
    ]
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=25)
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument(
        "--materialized-image", help="Use a prebuilt baseline or candidate image"
    )
    parser.add_argument(
        "--case",
        choices=["all", "rename", *cases],
        default="all",
    )
    args = parser.parse_args()
    if args.workers < 2 or args.rounds < 1:
        parser.error("at least two workers and one round are required")

    # Restart with the selected image before restoring the composition. The outer
    # override suppresses the framework's post-workflow restart with its default image.
    with (
        c.override(Materialized(image=args.materialized_image, sanity_restart=False)),
        c.override(
            Materialized(
                image=args.materialized_image,
                additional_system_parameter_defaults={
                    "log_filter": PREPARATION_LOG_FILTER,
                    "enable_alter_table_add_column": "true",
                },
            )
        ),
    ):
        c.up("materialized")

        def process(case: str) -> None:
            with c.test_case(f"catalog-transactions-{case}"):
                print(f"catalog-transactions case={case} seed={args.seed}", flush=True)
                if case == "independent":
                    for before_commit in (False, True):
                        for same_schema in (False, True):
                            independent_ddl(c, before_commit, same_schema)
                elif case == "hammer":
                    hammer(c, args.workers, args.rounds)
                elif case == "source":
                    source_ddl(c)
                elif case == "source-binding":
                    for interference in ("replacement", "rename_away"):
                        for before_commit in (False, True):
                            source_late_binding(c, interference, before_commit)
                elif case == "source-noop":
                    source_noop_conflict(c)
                elif case == "rename-noop":
                    rename_noop(c)
                elif case == "source-noop-boundary":
                    source_noop(c)
                elif case == "explain-rejection":
                    explain_ddl_rejection(c)
                elif case == "show-create":
                    catalog_result_outcome(c)
                elif case == "description":
                    description_outcome(c)
                elif case == "swap":
                    schema_swap(c)
                elif case == "source-drop":
                    source_drop_conflicts(c)
                elif case == "source-preparation":
                    c.up("postgres")
                    purification_connection_change(c)
                else:
                    for steps in (0, 8):
                        late_binding(c, case, args.seed, steps)

        selected = (
            cases
            if args.case == "all"
            else rename_cases if args.case == "rename" else [args.case]
        )
        c.test_parts(selected, process)
        if c.is_sanity_restart_mz:
            c.sanity_restart_mz()


def toxiproxy_start(c: Composition, external: bool) -> None:
    c.up("toxiproxy")

    port = c.default_port("toxiproxy")
    if external:
        r = requests.post(
            f"http://localhost:{port}/proxies",
            json={
                "name": "cockroach",
                "listen": "0.0.0.0:26257",
                "upstream": "cockroach:26257",
                "enabled": True,
            },
        )
        assert r.status_code == 201, r
    r = requests.post(
        f"http://localhost:{port}/proxies",
        json={
            "name": "minio",
            "listen": "0.0.0.0:9000",
            "upstream": "minio:9000",
            "enabled": True,
        },
    )
    assert r.status_code == 201, r
    r = requests.post(
        f"http://localhost:{port}/proxies",
        json={
            "name": "azurite",
            "listen": "0.0.0.0:10000",
            "upstream": "azurite:10000",
            "enabled": True,
        },
    )
    assert r.status_code == 201, r
    if external:
        r = requests.post(
            f"http://localhost:{port}/proxies/cockroach/toxics",
            json={
                "name": "cockroach",
                "type": "latency",
                "attributes": {"latency": 0, "jitter": 10},
            },
        )
        assert r.status_code == 200, r
    r = requests.post(
        f"http://localhost:{port}/proxies/minio/toxics",
        json={
            "name": "minio",
            "type": "latency",
            "attributes": {"latency": 0, "jitter": 10},
        },
    )
    assert r.status_code == 200, r
    r = requests.post(
        f"http://localhost:{port}/proxies/minio/toxics",
        json={
            "name": "azurite",
            "type": "latency",
            "attributes": {"latency": 0, "jitter": 10},
        },
    )
    assert r.status_code == 200, r
