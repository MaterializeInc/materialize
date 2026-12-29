# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Explicit deterministic tests for read-only mode and zero downtime deploys (same
version, no upgrade).
"""

import json
import re
import time
from datetime import UTC, datetime, timedelta
from textwrap import dedent
from threading import Event, Thread

import psycopg
import pymysql
import requests
from psycopg.errors import OperationalError
from psycopg.sql import SQL, Identifier

from materialize import buildkite
from materialize.docker import mz_image
from materialize.mz_version import MzVersion
from materialize.mzcompose import get_default_system_parameters, sanitizer_enabled
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.service import Service as DockerService
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.materialized import (
    LEADER_STATUS_HEALTHCHECK,
    DeploymentStatus,
    Materialized,
)
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.mz import Mz
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.schema_registry import SchemaRegistry
from materialize.mzcompose.services.sql_server import (
    SqlServer,
    setup_sql_server_testing,
)
from materialize.mzcompose.services.testdrive import Testdrive
from materialize.ui import CommandFailureCausedUIError

DEFAULT_TIMEOUT = "300s"

# Sanitized builds run the whole read path several times slower, so the bounds
# on "this SELECT is fast, hence the source is hydrated" have to move with them.
# NOTE: that weakens those assertions under a sanitizer, where a read that is
# slow because the source is only partly hydrated can still come in under the
# scaled bound. The unscaled bound guards the non-sanitizer runs.
HYDRATED_SELECT_FACTOR = 10 if sanitizer_enabled() else 1

SYSTEM_PARAMETER_DEFAULTS = get_default_system_parameters()


def _mz_new(*, force_catalog_migration: bool = False) -> Materialized:
    return Materialized(
        name="mz_new",
        sanity_restart=False,
        deploy_generation=1,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        restart="on-failure",
        external_metadata_store=True,
        default_replication_factor=2,
        force_catalog_migration=force_catalog_migration,
    )


SERVICES = [
    DockerService(
        name="hydration-flags",
        config={
            # renovate: datasource=docker depName=python versioning=docker
            "image": "python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a",
            "volumes": ["./mock_hydration_flags.py:/app/server.py"],
            "command": ["python3", "-u", "/app/server.py"],
            "healthcheck": {
                "test": [
                    "CMD",
                    "python3",
                    "-c",
                    "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')",
                ],
                "interval": "1s",
                "start_period": "30s",
            },
        },
    ),
    MySql(),
    Postgres(),
    SqlServer(),
    Kafka(),
    SchemaRegistry(),
    Mz(app_password=""),
    Materialized(
        name="mz_old",
        sanity_restart=False,
        deploy_generation=0,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        external_metadata_store=True,
        default_replication_factor=2,
    ),
    _mz_new(),
    # A second process of mz_new's generation, as the container entrypoint
    # starts it after `restart_in_place!`.
    Materialized(
        name="mz_restarted_in_place",
        sanity_restart=False,
        deploy_generation=1,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        external_metadata_store=True,
        default_replication_factor=2,
        environment_extra=["MZ_RESTARTED_IN_PLACE=true"],
    ),
    Testdrive(
        materialize_url="postgres://materialize@mz_old:6875",
        materialize_url_internal="postgres://materialize@mz_old:6877",
        mz_service="mz_old",
        materialize_params={"cluster": "cluster"},
        no_reset=True,
        seed=1,
        default_timeout=DEFAULT_TIMEOUT,
    ),
]


def _wait_for_mz_count(
    c: Composition,
    query: str,
    expected: int,
    service: str,
    timeout: int = 300,
) -> None:
    """Poll MZ until *query* returns *expected* count."""
    deadline = time.time() + timeout
    while True:
        result = c.sql_query(query, service=service)
        if result[0][0] == expected:
            return
        if time.time() > deadline:
            raise RuntimeError(
                f"Timed out waiting for {query} to return {expected}, got {result[0][0]}"
            )
        time.sleep(1)


def _pg_direct_ingest(c: Composition, table: str, count: int, repeats: int) -> None:
    """Bulk-load *count* × *repeats* rows into a Postgres table via COPY."""
    conn = psycopg.connect(
        host="localhost",
        user="postgres",
        password="postgres",
        port=c.default_port("postgres"),
    )
    conn.autocommit = True
    with conn.cursor() as cur:
        for _ in range(repeats):
            with cur.copy(
                SQL("COPY {} (f1) FROM STDIN").format(Identifier(table))
            ) as copy:
                for i in range(count):
                    copy.write_row([i])
    conn.close()


def _mysql_direct_ingest(c: Composition, table: str, count: int, repeats: int) -> None:
    """Bulk-load *count* × *repeats* rows into a MySQL table via batched INSERT."""
    conn = pymysql.connect(
        host="localhost",
        user="root",
        password=MySql.DEFAULT_ROOT_PASSWORD,
        database="public",
        port=c.default_port("mysql"),
    )
    batch_size = 10_000
    with conn.cursor() as cur:
        for _ in range(repeats):
            for start in range(0, count, batch_size):
                n = min(batch_size, count - start)
                values = ", ".join(f"({i})" for i in range(start, start + n))
                cur.execute(f"INSERT INTO {table} VALUES {values}")
            conn.commit()
    conn.close()


def _sql_server_direct_ingest(c: Composition, insert_stmt: str, repeats: int) -> None:
    """Execute *repeats* copies of *insert_stmt* in SQL Server via a single testdrive call."""
    all_inserts = "\n".join([insert_stmt] * repeats)
    c.testdrive(
        f"""\
$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

$ sql-server-execute name=sql-server
USE test;
{all_inserts}
""",
        quiet=True,
    )


def workflow_default(c: Composition) -> None:
    def process(name: str) -> None:
        # `catalog-server-huge-catalog` takes long enough for a CI step of its own.
        if name in ["default", "catalog-server-huge-catalog"]:
            return
        with c.test_case(name):
            c.workflow(name)

    workflows = buildkite.shard_list(
        list(c.workflows.keys()), lambda workflow: workflow
    )
    c.test_parts(workflows, process)


def workflow_read_only(c: Composition) -> None:
    """Verify read-only mode."""
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "postgres",
        "mysql",
        "sql-server",
        "mz_old",
        Service("testdrive", idle=True),
    )
    setup(c)
    setup_sql_server_testing(c)

    # Inserts should be reflected when writes are allowed.
    c.testdrive(dedent(f"""
        > SET CLUSTER = cluster;
        > CREATE TABLE t (a int, b int);

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${{testdrive.schema-registry-url}}';
        > CREATE SINK kafka_sink
          IN CLUSTER cluster
          FROM t
          INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE DEBEZIUM;

        > INSERT INTO t VALUES (1, 2);
        > CREATE INDEX t_idx ON t (a, b);
        > CREATE MATERIALIZED VIEW mv AS SELECT sum(a) FROM t;
        > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
        > SELECT * FROM mv;
        1
        > SELECT max(b) FROM t;
        2

        $ kafka-create-topic topic=kafka
        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
        key1A,key1B:value1A,value1B
        > CREATE SOURCE kafka_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-${{testdrive.seed}}');

        > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
          FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-${{testdrive.seed}}")
          KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          ENVELOPE UPSERT;
        > SELECT * FROM kafka_source_tbl
        key1A key1B value1A value1B

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        CREATE USER postgres1 WITH SUPERUSER PASSWORD 'postgres';
        ALTER USER postgres1 WITH replication;
        DROP PUBLICATION IF EXISTS postgres_source;
        DROP TABLE IF EXISTS postgres_source_table;
        CREATE TABLE postgres_source_table (f1 TEXT, f2 INTEGER);
        ALTER TABLE postgres_source_table REPLICA IDENTITY FULL;
        INSERT INTO postgres_source_table SELECT 'A', 0;
        CREATE PUBLICATION postgres_source FOR ALL TABLES;

        > CREATE SECRET pgpass AS 'postgres';
        > CREATE CONNECTION pg FOR POSTGRES
          HOST 'postgres',
          DATABASE postgres,
          USER postgres1,
          PASSWORD SECRET pgpass;
        > CREATE SOURCE postgres_source
          IN CLUSTER cluster
          FROM POSTGRES CONNECTION pg
          (PUBLICATION 'postgres_source');
        > CREATE TABLE postgres_source_table FROM SOURCE postgres_source (REFERENCE postgres_source_table)
        > SELECT * FROM postgres_source_table;
        A 0

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        # create the database if it does not exist yet but do not drop it
        CREATE DATABASE IF NOT EXISTS public;
        USE public;
        CREATE USER mysql1 IDENTIFIED BY 'mysql';
        GRANT REPLICATION SLAVE ON *.* TO mysql1;
        GRANT ALL ON public.* TO mysql1;
        CREATE TABLE mysql_source_table (f1 VARCHAR(32), f2 INTEGER);
        INSERT INTO mysql_source_table VALUES ('A', 0);

        > CREATE SECRET mysqlpass AS 'mysql';
        > CREATE CONNECTION mysql TO MYSQL (
          HOST 'mysql',
          USER mysql1,
          PASSWORD SECRET mysqlpass);
        > CREATE SOURCE mysql_source
          IN CLUSTER cluster
          FROM MYSQL CONNECTION mysql;
        > CREATE TABLE mysql_source_table FROM SOURCE mysql_source (REFERENCE public.mysql_source_table);
        > SELECT * FROM mysql_source_table;
        A 0

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        CREATE TABLE sql_server_source_table (f1 VARCHAR(32), f2 INTEGER);
        EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'sql_server_source_table', @role_name = 'SA', @supports_net_changes = 0;
        INSERT INTO sql_server_source_table VALUES ('A', 0);

        > CREATE SECRET sqlserverpass AS '{SqlServer.DEFAULT_SA_PASSWORD}';
        > CREATE CONNECTION sqlserver TO SQL SERVER (
          HOST 'sql-server',
          DATABASE test,
          USER {SqlServer.DEFAULT_USER},
          PASSWORD SECRET sqlserverpass);
        > CREATE SOURCE sql_server_source
          IN CLUSTER cluster
          FROM SQL SERVER CONNECTION sqlserver;
        > CREATE TABLE sql_server_source_table FROM SOURCE sql_server_source (REFERENCE sql_server_source_table);
        > SELECT * FROM sql_server_source_table;
        A 0

        $ kafka-verify-topic sink=materialize.public.kafka_sink

        > CREATE SOURCE kafka_sink_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')

        > CREATE TABLE kafka_sink_source_tbl FROM SOURCE kafka_sink_source (REFERENCE "testdrive-kafka-sink-${{testdrive.seed}}")
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE NONE

        > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
        <null> <null> 1 2

        > CREATE SOURCE webhook_source
          IN CLUSTER cluster_singlereplica
          FROM WEBHOOK BODY FORMAT TEXT

        $ webhook-append database=materialize schema=public name=webhook_source
        AAA
        > SELECT * FROM webhook_source
        AAA
        """))

    # Restart in a new deploy generation, which will cause Materialize to
    # boot in read-only mode.
    with c.override(
        Materialized(
            name="mz_old",
            deploy_generation=1,
            external_metadata_store=True,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            default_replication_factor=2,
        )
    ):
        c.up("mz_old")

        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source status=500
            BBB

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key2A,key2B:value2A,value2B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('B', 1);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('B', 1);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('B', 1);

            > SET CLUSTER = cluster;
            > SELECT 1
            1
            ! INSERT INTO t VALUES (3, 4);
            contains: cannot write in read-only mode
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM mv;
            1
            # TODO: Currently hangs
            # > SELECT max(b) FROM t;
            # 2
            > SELECT mz_unsafe.mz_sleep(5)
            <null>
            ! INSERT INTO t VALUES (5, 6);
            contains: cannot write in read-only mode
            > SELECT * FROM mv;
            1
            ! DROP INDEX t_idx
            contains: cannot write in read-only mode
            ! CREATE INDEX t_idx2 ON t (a, b)
            contains: cannot write in read-only mode
            ! CREATE SOURCE readonly_source FROM LOAD GENERATOR COUNTER;
            contains: cannot write in read-only mode
            ! CREATE TABLE readonly_export FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-${{testdrive.seed}}") FORMAT BYTES;
            contains: cannot write in read-only mode
            ! ALTER SOURCE postgres_source REFRESH REFERENCES;
            contains: cannot write in read-only mode
            ! CREATE CONNECTION readonly_conn TO KAFKA (BROKER 'localhost:1', SECURITY PROTOCOL = 'PLAINTEXT');
            contains: cannot write in read-only mode
            ! ALTER CONNECTION kafka_conn SET (BROKER 'localhost:1');
            contains: cannot write in read-only mode
            > SELECT 1;
            1
            ! CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;
            contains: cannot write in read-only mode

            $ set-regex match=(s\\d+|\\d{{13}}|[ ]{{12}}0|u\\d{{1,3}}|\\(\\d+-\\d\\d-\\d\\d\\s\\d\\d:\\d\\d:\\d\\d\\.\\d\\d\\d\\)) replacement=<>

            > EXPLAIN TIMESTAMP FOR SELECT * FROM mv;
            "                query timestamp: <> <>\\nlargest not in advance of upper: <> <>\\n                          upper:[<> <>]\\n                          since:[<> <>]\\n        can respond immediately: true\\n                       timeline: Some(EpochMilliseconds)\\n              session wall time: <> <>\\n\\nsource materialize.public.mv (<>, storage):\\n                  read frontier:[<> <>]\\n                 write frontier:[<> <>]\\n\\nbinding constraints:\\nlower:\\n  (Storage inputs: [<>]): [<> <>]\\n"

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            > SELECT * FROM postgres_source_table
            A 0
            > SELECT * FROM mysql_source_table;
            A 0
            > SELECT * FROM sql_server_source_table;
            A 0
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            > SELECT * FROM webhook_source
            AAA
            """))

        c.up("mz_old")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_old")
        c.promote_mz("mz_old", retire_mz_service=None)

    # After promotion, the deployment should boot with writes allowed.
    with c.override(
        Materialized(
            name="mz_old",
            healthcheck=[
                "CMD-SHELL",
                """[ "$(curl -f localhost:6878/api/leader/status)" = '{"status":"IsLeader"}' ]""",
            ],
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            external_metadata_store=True,
            default_replication_factor=2,
        )
    ):
        c.up("mz_old")

        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source
            CCC
            > SET CLUSTER = cluster;
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;
            > SELECT * FROM mv;
            1
            > SELECT * FROM mv2;
            1
            > SELECT max(b) FROM t;
            2
            > INSERT INTO t VALUES (7, 8);
            > SELECT * FROM mv;
            8
            > SELECT * FROM mv2;
            8
            > SELECT max(b) FROM t;
            8
            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            <null> <null> 7 8

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key3A,key3B:value3A,value3B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('C', 2);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('C', 2);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('C', 2);

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM webhook_source
            AAA
            CCC
            """))


def workflow_basic_forced_catalog_migration(c: Composition) -> None:
    with c.override(_mz_new(force_catalog_migration=True)):
        workflow_basic(c)


def workflow_basic(c: Composition) -> None:
    """Verify basic 0dt deployment flow."""
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "postgres",
        "mysql",
        "sql-server",
        "mz_old",
        Service("testdrive", idle=True),
    )
    setup(c)
    setup_sql_server_testing(c)

    # Inserts should be reflected when writes are allowed.
    c.testdrive(dedent(f"""
        > SET CLUSTER = cluster;
        > CREATE TABLE t (a int, b int);
        # drop_idx exists only to be dropped while mz_new is in read-only mode.
        # Nothing reads from it, unlike t_idx, which mv reads from.
        > CREATE TABLE drop_t (a int);
        > CREATE INDEX drop_idx ON drop_t (a);

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${{testdrive.schema-registry-url}}';
        > CREATE SINK kafka_sink
          IN CLUSTER cluster
          FROM t
          INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE DEBEZIUM;

        > INSERT INTO t VALUES (1, 2);
        > CREATE INDEX t_idx ON t (a, b);
        > CREATE MATERIALIZED VIEW mv AS SELECT sum(a) FROM t;
        > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
        > SELECT * FROM mv;
        1
        > SELECT max(b) FROM t;
        2

        $ kafka-create-topic topic=kafka
        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
        key1A,key1B:value1A,value1B
        > CREATE SOURCE kafka_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-${{testdrive.seed}}');

        > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
          FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-${{testdrive.seed}}")
          KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          ENVELOPE UPSERT;
        > SELECT * FROM kafka_source_tbl
        key1A key1B value1A value1B

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        CREATE USER postgres1 WITH SUPERUSER PASSWORD 'postgres';
        ALTER USER postgres1 WITH replication;
        DROP PUBLICATION IF EXISTS postgres_source;
        DROP TABLE IF EXISTS postgres_source_table;
        CREATE TABLE postgres_source_table (f1 TEXT, f2 INTEGER);
        ALTER TABLE postgres_source_table REPLICA IDENTITY FULL;
        INSERT INTO postgres_source_table SELECT 'A', 0;
        CREATE PUBLICATION postgres_source FOR ALL TABLES;

        > CREATE SECRET pgpass AS 'postgres';
        > CREATE CONNECTION pg FOR POSTGRES
          HOST 'postgres',
          DATABASE postgres,
          USER postgres1,
          PASSWORD SECRET pgpass;
        > CREATE SOURCE postgres_source
          IN CLUSTER cluster
          FROM POSTGRES CONNECTION pg
          (PUBLICATION 'postgres_source');
        > CREATE TABLE postgres_source_table FROM SOURCE postgres_source (REFERENCE postgres_source_table)
        > SELECT * FROM postgres_source_table;
        A 0

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        # create the database if it does not exist yet but do not drop it
        CREATE DATABASE IF NOT EXISTS public;
        USE public;
        CREATE USER mysql1 IDENTIFIED BY 'mysql';
        GRANT REPLICATION SLAVE ON *.* TO mysql1;
        GRANT ALL ON public.* TO mysql1;
        CREATE TABLE mysql_source_table (f1 VARCHAR(32), f2 INTEGER);
        INSERT INTO mysql_source_table VALUES ('A', 0);

        > CREATE SECRET mysqlpass AS 'mysql';
        > CREATE CONNECTION mysql TO MYSQL (
          HOST 'mysql',
          USER mysql1,
          PASSWORD SECRET mysqlpass);
        > CREATE SOURCE mysql_source1
          IN CLUSTER cluster
          FROM MYSQL CONNECTION mysql;
        > CREATE TABLE mysql_source_table FROM SOURCE mysql_source1 (REFERENCE public.mysql_source_table);
        > SELECT * FROM mysql_source_table;
        A 0

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        CREATE TABLE sql_server_source_table (f1 VARCHAR(32), f2 INTEGER);
        EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'sql_server_source_table', @role_name = 'SA', @supports_net_changes = 0;
        INSERT INTO sql_server_source_table VALUES ('A', 0);

        > CREATE SECRET sqlserverpass AS '{SqlServer.DEFAULT_SA_PASSWORD}';
        > CREATE CONNECTION sqlserver TO SQL SERVER (
          HOST 'sql-server',
          DATABASE test,
          USER {SqlServer.DEFAULT_USER},
          PASSWORD SECRET sqlserverpass);
        > CREATE SOURCE sql_server_source
          IN CLUSTER cluster
          FROM SQL SERVER CONNECTION sqlserver;
        > CREATE TABLE sql_server_source_table FROM SOURCE sql_server_source (REFERENCE sql_server_source_table);
        > SELECT * FROM sql_server_source_table;
        A 0

        $ kafka-verify-topic sink=materialize.public.kafka_sink

        > CREATE SOURCE kafka_sink_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')

        > CREATE TABLE kafka_sink_source_tbl FROM SOURCE kafka_sink_source (REFERENCE "testdrive-kafka-sink-${{testdrive.seed}}")
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE NONE

        > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
        <null> <null> 1 2

        > CREATE SOURCE webhook_source
          IN CLUSTER cluster_singlereplica
          FROM WEBHOOK BODY FORMAT TEXT

        $ webhook-append database=materialize schema=public name=webhook_source
        AAA
        > SELECT * FROM webhook_source
        AAA

        $ set-max-tries max-tries=1
        $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
        > BEGIN
        > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
        > FETCH ALL c WITH (timeout='5s');
        <TIMESTAMP> 1 1
        > COMMIT
        """))

    # Start new Materialize in a new deploy generation, which will cause
    # Materialize to boot in read-only mode.
    c.up("mz_new")

    # Verify against new Materialize that it is in read-only mode
    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up(Service("testdrive", idle=True))
        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source status=500
            BBB

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key2A,key2B:value2A,value2B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('B', 1);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('B', 1);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('B', 1);

            > SET CLUSTER = cluster;
            > SELECT 1
            1
            ! INSERT INTO t VALUES (3, 4);
            contains: cannot write in read-only mode
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM mv;
            1
            # TODO: Currently hangs
            # > SELECT max(b) FROM t;
            # 2
            > SELECT mz_unsafe.mz_sleep(5)
            <null>
            ! INSERT INTO t VALUES (5, 6);
            contains: cannot write in read-only mode
            > SELECT * FROM mv;
            1
            ! DROP INDEX t_idx
            contains: cannot write in read-only mode
            ! CREATE INDEX t_idx2 ON t (a, b)
            contains: cannot write in read-only mode
            ! CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;
            contains: cannot write in read-only mode

            $ set-regex match=(s\\d+|\\d{{13}}|[ ]{{12}}0|u\\d{{1,3}}|\\(\\d+-\\d\\d-\\d\\d\\s\\d\\d:\\d\\d:\\d\\d\\.\\d\\d\\d\\)) replacement=<>

            > EXPLAIN TIMESTAMP FOR SELECT * FROM mv;
            "                query timestamp: <> <>\\nlargest not in advance of upper: <> <>\\n                          upper:[<> <>]\\n                          since:[<> <>]\\n        can respond immediately: true\\n                       timeline: Some(EpochMilliseconds)\\n              session wall time: <> <>\\n\\nsource materialize.public.mv (<>, storage):\\n                  read frontier:[<> <>]\\n                 write frontier:[<> <>]\\n\\nbinding constraints:\\nlower:\\n  (Storage inputs: [<>]): [<> <>]\\n"

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2

            > SELECT * FROM webhook_source
            AAA

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
            > BEGIN
            ! DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            contains: cannot write in read-only mode
            > ROLLBACK
            # Actual subscribes without a declare still work though
            > SUBSCRIBE (WITH a(x) AS (SELECT 'a') SELECT generate_series(1, 2), x FROM a)
            <TIMESTAMP> 1 1 a
            <TIMESTAMP> 1 2 a
            """))

    # But the old Materialize can still run writes
    c.up(Service("testdrive", idle=True))
    c.testdrive(dedent(f"""
        $ webhook-append database=materialize schema=public name=webhook_source
        CCC

        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
        key3A,key3B:value3A,value3B

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        INSERT INTO postgres_source_table VALUES ('C', 2);

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        USE public;
        INSERT INTO mysql_source_table VALUES ('C', 2);

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        INSERT INTO sql_server_source_table VALUES ('C', 2);

        > SET CLUSTER = cluster;
        > SELECT 1
        1
        > INSERT INTO t VALUES (3, 4);
        > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
        > SELECT * FROM mv;
        4
        > SELECT max(b) FROM t;
        4
        > SELECT mz_unsafe.mz_sleep(5)
        <null>
        > INSERT INTO t VALUES (5, 6);
        > SELECT * FROM mv;
        9
        > DROP INDEX drop_idx
        # NOTE: This deliberately orphans t_idx, which mv reads from, to cover
        # the first upgrade from a release that allowed it: mz_new has to
        # follow an old leader whose catalog no longer has an index that a
        # running dataflow reads.
        $ postgres-execute connection=mz_system
        ALTER SYSTEM SET enable_drop_in_use_index = true
        > DROP INDEX t_idx
        $ postgres-execute connection=mz_system
        ALTER SYSTEM RESET enable_drop_in_use_index
        > CREATE INDEX t_idx2 ON t (a, b)
        > CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;

        $ set-regex match=(s\\d+|\\d{{13}}|[ ]{{12}}0|u\\d{{1,3}}|\\(\\d+-\\d\\d-\\d\\d\\s\\d\\d:\\d\\d:\\d\\d\\.\\d\\d\\d\\)) replacement=<>

        > EXPLAIN TIMESTAMP FOR SELECT * FROM mv;
        "                query timestamp: <> <>\\nlargest not in advance of upper: <> <>\\n                          upper:[<> <>]\\n                          since:[<> <>]\\n        can respond immediately: true\\n                       timeline: Some(EpochMilliseconds)\\n              session wall time: <> <>\\n\\nsource materialize.public.mv (<>, storage):\\n                  read frontier:[<> <>]\\n                 write frontier:[<> <>]\\n\\nbinding constraints:\\nlower:\\n  (Storage inputs: [<>]): [<> <>]\\n"

        > SELECT * FROM kafka_source_tbl
        key1A key1B value1A value1B
        key2A key2B value2A value2B
        key3A key3B value3A value3B
        > SELECT * FROM postgres_source_table
        A 0
        B 1
        C 2
        > SELECT * FROM mysql_source_table;
        A 0
        B 1
        C 2
        > SELECT * FROM sql_server_source_table;
        A 0
        B 1
        C 2
        > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
        <null> <null> 1 2
        <null> <null> 3 4
        <null> <null> 5 6
        > SELECT * FROM webhook_source
        AAA
        CCC

        $ set-max-tries max-tries=1
        $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
        > BEGIN
        > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
        > FETCH ALL c WITH (timeout='5s');
        <TIMESTAMP> 1 1
        <TIMESTAMP> 1 3
        <TIMESTAMP> 1 5
        > COMMIT
        """))

    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up(Service("testdrive", idle=True))
        c.testdrive(dedent("""
            $ webhook-append database=materialize schema=public name=webhook_source status=500
            DDD

            > SET CLUSTER = cluster;
            > SELECT 1
            1
            ! INSERT INTO t VALUES (3, 4);
            contains: cannot write in read-only mode
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM mv;
            9
            > SELECT max(b) FROM t;
            6
            > SELECT * FROM mv;
            9
            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            <null> <null> 3 4
            <null> <null> 5 6
            > SELECT * FROM webhook_source
            AAA
            CCC

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{13,20} replacement=<TIMESTAMP>
            > BEGIN
            ! DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            contains: cannot write in read-only mode
            > ROLLBACK
            # Actual subscribes without a declare still work though
            > SUBSCRIBE (WITH a(x) AS (SELECT 'a') SELECT generate_series(1, 2), x FROM a)
            <TIMESTAMP> 1 1 a
            <TIMESTAMP> 1 2 a
            """))

        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        # mz_old runs without a restart policy, so its container exits once
        # the fence stops environmentd. The loop below asserts exactly that.
        c.promote_mz("mz_new", retire_mz_service=None)

        # Give some time for Mz to restart after promotion
        for i in range(10):
            try:
                c.sql("SELECT 1", service="mz_old")
            except OperationalError as e:
                assert (
                    "server closed the connection unexpectedly" in str(e)
                    or "Can't create a connection to host" in str(e)
                    or "Connection refused" in str(e)
                    or "the connection is closed" in str(e)
                ), f"Unexpected error: {e}"
            except CommandFailureCausedUIError as e:
                # service "mz_old" is not running
                assert "running docker compose failed" in str(
                    e
                ), f"Unexpected error: {e}"
                break
            time.sleep(1)
        else:
            raise RuntimeError("mz_old didn't stop running within 10 seconds")

        for i in range(10):
            try:
                c.sql("SELECT 1", service="mz_new")
                break
            except CommandFailureCausedUIError:
                pass
            except OperationalError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("mz_new didn't come up within 10 seconds")

        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source
            EEE
            > SET CLUSTER = cluster;
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > CREATE MATERIALIZED VIEW mv3 AS SELECT sum(a) FROM t;
            > SELECT * FROM mv;
            9
            > SELECT * FROM mv2;
            9
            > SELECT * FROM mv3;
            9
            > SELECT max(b) FROM t;
            6
            > INSERT INTO t VALUES (7, 8);
            > SELECT * FROM mv;
            16
            > SELECT * FROM mv2;
            16
            > SELECT max(b) FROM t;
            8
            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key4A,key4B:value4A,value4B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('D', 3);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('D', 3);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('D', 3);

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            key4A key4B value4A value4B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            D 3
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            D 3
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2
            D 3
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            <null> <null> 3 4
            <null> <null> 5 6
            <null> <null> 7 8
            > SELECT * FROM webhook_source
            AAA
            CCC
            EEE

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
            > BEGIN
            > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            > FETCH ALL c WITH (timeout='5s');
            <TIMESTAMP> 1 1
            <TIMESTAMP> 1 3
            <TIMESTAMP> 1 5
            <TIMESTAMP> 1 7
            > COMMIT
            """))


def workflow_kafka_source_rehydration(c: Composition) -> None:
    """Verify Kafka source rehydration in 0dt deployment"""
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "mz_old",
        Service("testdrive", idle=True),
    )
    setup(c)

    count = 1000000
    repeats = 20

    start_time = time.time()
    c.testdrive(dedent(f"""
        > SET CLUSTER = cluster;

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${{testdrive.schema-registry-url}}';

        $ kafka-create-topic topic=kafka-large
        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-large repeat={count}
        key0A,key${{kafka-ingest.iteration}}:value0A,${{kafka-ingest.iteration}}
        > CREATE SOURCE kafka_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-large-${{testdrive.seed}}');

        > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
          FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-large-${{testdrive.seed}}")
          KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          ENVELOPE UPSERT;
        > CREATE VIEW kafka_source_cnt AS SELECT count(*) FROM kafka_source_tbl
        > CREATE DEFAULT INDEX on kafka_source_cnt
        > SELECT * FROM kafka_source_cnt
        {count}
        """))
    for i in range(1, repeats):
        c.testdrive(dedent(f"""
        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-large repeat={count}
        key{i}A,key{i}${{kafka-ingest.iteration}}:value{i}A,${{kafka-ingest.iteration}}
        > SELECT * FROM kafka_source_cnt
        {count*(i+1)}
            """))

    elapsed = time.time() - start_time
    print(f"initial ingestion took {elapsed} seconds")

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        start_time = time.time()
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        elapsed = time.time() - start_time
        print(f"re-hydration took {elapsed} seconds")
        # Retire mz_old only after timing the promotion.
        c.promote_mz("mz_new", retire_mz_service=None)
        start_time = time.time()
        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )
        elapsed = time.time() - start_time
        print(f"promotion took {elapsed} seconds")
        c.kill_fenced_mz("mz_old")

        start_time = time.time()
        result = c.sql_query("SELECT * FROM kafka_source_cnt", service="mz_new")
        elapsed = time.time() - start_time
        print(f"final check took {elapsed} seconds")
        assert result[0][0] == count * repeats, f"Wrong result: {result}"
        result = c.sql_query("SELECT count(*) FROM kafka_source_tbl", service="mz_new")
        assert result[0][0] == count * repeats, f"Wrong result: {result}"
        assert (
            elapsed < 3 * HYDRATED_SELECT_FACTOR
        ), f"Took {elapsed}s to SELECT on Kafka source after 0dt upgrade, is it hydrated?"

        start_time = time.time()
        result = c.sql_query("SELECT 1", service="mz_new")
        elapsed = time.time() - start_time
        print(f"bootstrapping (checked via SELECT 1) took {elapsed} seconds")
        assert result[0][0] == 1, f"Wrong result: {result}"

        print("Ingesting again")
        for i in range(repeats, repeats * 2):
            c.testdrive(dedent(f"""
                $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-large repeat={count}
                key{i}A,key{i}${{kafka-ingest.iteration}}:value{i}A,${{kafka-ingest.iteration}}
                """))

        c.testdrive(dedent(f"""
            > SET CLUSTER = cluster;
            > SELECT * FROM kafka_source_cnt
            {2*count*repeats}
            > SELECT count(*) FROM kafka_source_tbl
            {2*count*repeats}
            """))


def workflow_kafka_source_rehydration_large_initial(c: Composition) -> None:
    """Verify Kafka source rehydration in 0dt deployment"""
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "mz_old",
        Service("testdrive", idle=True),
    )
    setup(c)

    count = 1000000
    repeats = 20

    start_time = time.time()
    c.testdrive(dedent("""
        $ kafka-create-topic topic=kafka-large
            """))
    for i in range(repeats):
        c.testdrive(dedent(f"""
            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-large repeat={count}
            key{i}A,key{i}${{kafka-ingest.iteration}}:value{i}A,${{kafka-ingest.iteration}}
            """))

    c.testdrive(dedent(f"""
        > SET CLUSTER = cluster;

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${{testdrive.schema-registry-url}}';

        > CREATE SOURCE kafka_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-large-${{testdrive.seed}}');

        > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
          FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-large-${{testdrive.seed}}")
          KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          ENVELOPE UPSERT;
        > CREATE VIEW kafka_source_cnt AS SELECT count(*) FROM kafka_source_tbl
        > CREATE DEFAULT INDEX on kafka_source_cnt
        > SELECT * FROM kafka_source_cnt
        {count*repeats}
        """))

    elapsed = time.time() - start_time
    print(f"initial ingestion took {elapsed} seconds")

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        start_time = time.time()
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        elapsed = time.time() - start_time
        print(f"re-hydration took {elapsed} seconds")
        # Retire mz_old only after timing the promotion.
        c.promote_mz("mz_new", retire_mz_service=None)
        start_time = time.time()
        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )
        elapsed = time.time() - start_time
        print(f"promotion took {elapsed} seconds")
        c.kill_fenced_mz("mz_old")

        start_time = time.time()
        result = c.sql_query("SELECT * FROM kafka_source_cnt", service="mz_new")
        elapsed = time.time() - start_time
        print(f"final check took {elapsed} seconds")
        assert result[0][0] == count * repeats, f"Wrong result: {result}"
        result = c.sql_query("SELECT count(*) FROM kafka_source_tbl", service="mz_new")
        assert result[0][0] == count * repeats, f"Wrong result: {result}"
        assert (
            elapsed < 3 * HYDRATED_SELECT_FACTOR
        ), f"Took {elapsed}s to SELECT on Kafka source after 0dt upgrade, is it hydrated?"

        start_time = time.time()
        result = c.sql_query("SELECT 1", service="mz_new")
        elapsed = time.time() - start_time
        print(f"bootstrapping (checked via SELECT 1) took {elapsed} seconds")
        assert result[0][0] == 1, f"Wrong result: {result}"

        print("Ingesting again")
        for i in range(repeats, repeats * 2):
            c.testdrive(dedent(f"""
                $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-large repeat={count}
                key{i}A,key{i}${{kafka-ingest.iteration}}:value{i}A,${{kafka-ingest.iteration}}
                """))

        c.testdrive(dedent(f"""
            > SET CLUSTER = cluster;
            > SELECT * FROM kafka_source_cnt
            {2*count*repeats}
            > SELECT count(*) FROM kafka_source_tbl
            {2*count*repeats}
            """))


def workflow_pg_source_rehydration(c: Composition) -> None:
    """Verify Postgres source rehydration in 0dt deployment"""
    c.down(destroy_volumes=True)
    c.up("postgres", "mz_old", Service("testdrive", idle=True))
    setup(c)

    count = 500000
    repeats = 100
    total = count * repeats

    # Setup upstream Postgres table and publication
    c.testdrive(
        dedent("""
        > SET CLUSTER = cluster;

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        CREATE USER postgres1 WITH SUPERUSER PASSWORD 'postgres';
        ALTER USER postgres1 WITH replication;
        DROP PUBLICATION IF EXISTS postgres_source;
        DROP TABLE IF EXISTS postgres_source_table;
        CREATE TABLE postgres_source_table (f1 INTEGER);
        ALTER TABLE postgres_source_table REPLICA IDENTITY FULL;
        CREATE PUBLICATION postgres_source FOR ALL TABLES;
        """),
        quiet=True,
    )

    # Bulk-load data via COPY FROM STDIN (much faster than testdrive INSERT)
    start_time = time.time()
    _pg_direct_ingest(c, "postgres_source_table", count, repeats)
    elapsed = time.time() - start_time
    print(f"initial ingestion took {elapsed} seconds")

    # Create MZ source and wait for snapshot to complete
    c.testdrive(
        dedent(f"""
        > SET CLUSTER = cluster;

        > CREATE SECRET pgpass AS 'postgres';
        > CREATE CONNECTION pg FOR POSTGRES
          HOST 'postgres',
          DATABASE postgres,
          USER postgres1,
          PASSWORD SECRET pgpass;
        > CREATE SOURCE postgres_source
          IN CLUSTER cluster
          FROM POSTGRES CONNECTION pg
          (PUBLICATION 'postgres_source');
        > CREATE TABLE postgres_source_table FROM SOURCE postgres_source (REFERENCE postgres_source_table)
        > CREATE VIEW postgres_source_cnt AS SELECT count(*) FROM postgres_source_table
        > CREATE DEFAULT INDEX ON postgres_source_cnt
        > SELECT * FROM postgres_source_cnt;
        {total}
        """),
        quiet=True,
    )

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        start_time = time.time()
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        elapsed = time.time() - start_time
        print(f"re-hydration took {elapsed} seconds")
        # Retire mz_old only after timing the promotion.
        c.promote_mz("mz_new", retire_mz_service=None)
        start_time = time.time()
        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )
        elapsed = time.time() - start_time
        print(f"promotion took {elapsed} seconds")
        c.kill_fenced_mz("mz_old")
        start_time = time.time()
        result = c.sql_query("SELECT * FROM postgres_source_cnt", service="mz_new")
        elapsed = time.time() - start_time
        print(f"final check took {elapsed} seconds")
        assert result[0][0] == total, f"Wrong result: {result}"
        assert (
            elapsed < 4 * HYDRATED_SELECT_FACTOR
        ), f"Took {elapsed}s to SELECT on Postgres source after 0dt upgrade, is it hydrated?"

        result = c.sql_query(
            "SELECT count(*) FROM postgres_source_table", service="mz_new"
        )
        assert result[0][0] == total, f"Wrong result: {result}"

        # Verify source still works after promotion (small batch is enough)
        print("Ingesting again")
        post_repeats = 10
        post_total = total + count * post_repeats
        _pg_direct_ingest(c, "postgres_source_table", count, post_repeats)
        _wait_for_mz_count(
            c,
            "SELECT * FROM postgres_source_cnt",
            post_total,
            service="mz_new",
        )

        result = c.sql_query("SELECT * FROM postgres_source_cnt", service="mz_new")
        assert result[0][0] == post_total, f"Wrong result: {result}"

        result = c.sql_query(
            "SELECT count(*) FROM postgres_source_table", service="mz_new"
        )
        assert result[0][0] == post_total, f"Wrong result: {result}"


def workflow_mysql_source_rehydration(c: Composition) -> None:
    """Verify MySQL source rehydration in 0dt deployment"""
    c.down(destroy_volumes=True)
    c.up("mysql", "mz_old", Service("testdrive", idle=True))
    setup(c)

    count = 1000000
    repeats = 100
    total = count * repeats

    # Setup upstream MySQL table and replication user
    c.testdrive(
        dedent(f"""
        > SET CLUSTER = cluster;

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        # create the database if it does not exist yet but do not drop it
        CREATE DATABASE IF NOT EXISTS public;
        USE public;
        CREATE USER mysql1 IDENTIFIED BY 'mysql';
        GRANT REPLICATION SLAVE ON *.* TO mysql1;
        GRANT ALL ON public.* TO mysql1;
        CREATE TABLE mysql_source_table (f1 INTEGER);
        """),
        quiet=True,
    )

    # Bulk-load data via batched INSERT (much faster than testdrive)
    start_time = time.time()
    _mysql_direct_ingest(c, "mysql_source_table", count, repeats)
    elapsed = time.time() - start_time
    print(f"initial ingestion took {elapsed} seconds")

    # Create MZ source and wait for snapshot to complete
    c.testdrive(
        dedent(f"""
        > SET CLUSTER = cluster;

        > CREATE SECRET mysqlpass AS 'mysql';
        > CREATE CONNECTION mysql TO MYSQL (
          HOST 'mysql',
          USER mysql1,
          PASSWORD SECRET mysqlpass);
        > CREATE SOURCE mysql_source
          IN CLUSTER cluster
          FROM MYSQL CONNECTION mysql;
        > CREATE TABLE mysql_source_table FROM SOURCE mysql_source (REFERENCE public.mysql_source_table);
        > CREATE VIEW mysql_source_cnt AS SELECT count(*) FROM mysql_source_table
        > CREATE DEFAULT INDEX ON mysql_source_cnt
        > SELECT * FROM mysql_source_cnt;
        {total}
        """),
        quiet=True,
    )

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        start_time = time.time()
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        elapsed = time.time() - start_time
        print(f"re-hydration took {elapsed} seconds")
        # Retire mz_old only after timing the promotion.
        c.promote_mz("mz_new", retire_mz_service=None)
        start_time = time.time()
        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )
        elapsed = time.time() - start_time
        print(f"promotion took {elapsed} seconds")
        c.kill_fenced_mz("mz_old")
        start_time = time.time()
        result = c.sql_query("SELECT * FROM mysql_source_cnt", service="mz_new")
        elapsed = time.time() - start_time
        print(f"final check took {elapsed} seconds")
        assert result[0][0] == total, f"Wrong result: {result}"
        assert (
            elapsed < 4 * HYDRATED_SELECT_FACTOR
        ), f"Took {elapsed}s to SELECT on MySQL source after 0dt upgrade, is it hydrated?"

        result = c.sql_query(
            "SELECT count(*) FROM mysql_source_table", service="mz_new"
        )
        assert result[0][0] == total, f"Wrong result: {result}"

        # Verify source still works after promotion (small batch is enough)
        print("Ingesting again")
        post_repeats = 10
        post_total = total + count * post_repeats
        _mysql_direct_ingest(c, "mysql_source_table", count, post_repeats)
        _wait_for_mz_count(
            c,
            "SELECT * FROM mysql_source_cnt",
            post_total,
            service="mz_new",
        )

        result = c.sql_query("SELECT * FROM mysql_source_cnt", service="mz_new")
        assert result[0][0] == post_total, f"Wrong result: {result}"

        result = c.sql_query(
            "SELECT count(*) FROM mysql_source_table", service="mz_new"
        )
        assert result[0][0] == post_total, f"Wrong result: {result}"


def workflow_sql_server_source_rehydration(c: Composition) -> None:
    """Verify SQL Server source rehydration in 0dt deployment"""
    c.down(destroy_volumes=True)
    c.up("sql-server", "mz_old", Service("testdrive", idle=True))
    setup(c)
    setup_sql_server_testing(c)

    # The number of row value expressions in the INSERT statement exceeds the maximum allowed number of 1000 row values.
    count = 1000
    repeats = 100
    total = count * repeats

    insert_stmt = (
        "INSERT INTO sql_server_source_table VALUES "
        + ", ".join([f"({i})" for i in range(count)])
        + ";"
    )

    # Setup table and enable CDC
    c.testdrive(
        dedent(f"""
        > SET CLUSTER = cluster;

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        CREATE TABLE sql_server_source_table (f1 INTEGER);
        EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'sql_server_source_table', @role_name = 'SA', @supports_net_changes = 0;
        """),
        quiet=True,
    )

    # Bulk-insert all data in one testdrive call (avoid per-call overhead)
    start_time = time.time()
    _sql_server_direct_ingest(c, insert_stmt, repeats)
    elapsed = time.time() - start_time
    print(f"initial ingestion took {elapsed} seconds")

    # Create MZ source and wait for snapshot to complete
    c.testdrive(
        dedent(f"""
        > SET CLUSTER = cluster;

        > CREATE SECRET sqlserverpass AS '{SqlServer.DEFAULT_SA_PASSWORD}';
        > CREATE CONNECTION sqlserver TO SQL SERVER (
          HOST 'sql-server',
          DATABASE test,
          USER {SqlServer.DEFAULT_USER},
          PASSWORD SECRET sqlserverpass);
        > CREATE SOURCE sql_server_source
          IN CLUSTER cluster
          FROM SQL SERVER CONNECTION sqlserver;
        > CREATE TABLE sql_server_source_table FROM SOURCE sql_server_source (REFERENCE sql_server_source_table);
        > CREATE VIEW sql_server_source_cnt AS SELECT count(*) FROM sql_server_source_table
        > CREATE DEFAULT INDEX ON sql_server_source_cnt
        > SELECT * FROM sql_server_source_cnt;
        {total}
        """),
        quiet=True,
    )

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        start_time = time.time()
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        elapsed = time.time() - start_time
        print(f"re-hydration took {elapsed} seconds")
        # Retire mz_old only after timing the promotion.
        c.promote_mz("mz_new", retire_mz_service=None)
        start_time = time.time()
        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )
        elapsed = time.time() - start_time
        print(f"promotion took {elapsed} seconds")
        c.kill_fenced_mz("mz_old")
        start_time = time.time()
        result = c.sql_query("SELECT * FROM sql_server_source_cnt", service="mz_new")
        elapsed = time.time() - start_time
        print(f"final check took {elapsed} seconds")
        assert result[0][0] == total, f"Wrong result: {result}"
        assert (
            elapsed < 4 * HYDRATED_SELECT_FACTOR
        ), f"Took {elapsed}s to SELECT on SQL Server source after 0dt upgrade, is it hydrated?"

        result = c.sql_query(
            "SELECT count(*) FROM sql_server_source_table", service="mz_new"
        )
        assert result[0][0] == total, f"Wrong result: {result}"

        # Verify source still works after promotion (small batch is enough)
        print("Ingesting again")
        post_repeats = 10
        post_total = total + count * post_repeats
        _sql_server_direct_ingest(c, insert_stmt, post_repeats)
        _wait_for_mz_count(
            c,
            "SELECT * FROM sql_server_source_cnt",
            post_total,
            service="mz_new",
        )

        result = c.sql_query("SELECT * FROM sql_server_source_cnt", service="mz_new")
        assert result[0][0] == post_total, f"Wrong result: {result}"

        result = c.sql_query(
            "SELECT count(*) FROM sql_server_source_table", service="mz_new"
        )
        assert result[0][0] == post_total, f"Wrong result: {result}"


def workflow_kafka_source_failpoint(c: Composition) -> None:
    """Verify that source status updates of the newly deployed environment take
    precedent over older source status updates when promoted.

    The original Materialized instance (mz_old) is started with a failpoint
    that simulates a failure during state multi-put. After creating a Kafka
    source, we promote a new deployment (mz_new) and verify that the source
    status in mz_source_statuses is marked as 'running', indicating that the
    source has rehydrated correctly despite the injected failure."""
    c.down(destroy_volumes=True)
    # Start the required services.
    c.up(
        "kafka",
        "schema-registry",
        Service("testdrive", idle=True),
    )

    # The fail_state_multi_put failpoint exists only in the v1 upsert
    # operator. Under v2 it is never hit and the source stays running.
    upsert_v1 = {"enable_upsert_v2": "false"}

    # Start the original Materialized instance with the failpoint enabled.
    with c.override(
        Materialized(
            name="mz_old",
            sanity_restart=False,
            deploy_generation=0,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            additional_system_parameter_defaults=upsert_v1,
            external_metadata_store=True,
            environment_extra=["FAILPOINTS=fail_state_multi_put=return"],
            default_replication_factor=2,
        )
    ):
        c.up("mz_old")
        setup(c)

        c.testdrive(dedent("""
                > SET CLUSTER = cluster;
                > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL = 'PLAINTEXT';

                $ kafka-create-topic topic=kafka-fp
                $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka-fp
                keyA,keyA:valA,valA

                > CREATE SOURCE kafka_source_fp
                  IN CLUSTER cluster
                  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-fp-${testdrive.seed}');

                > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
                  FROM SOURCE kafka_source_fp (REFERENCE "testdrive-kafka-fp-${testdrive.seed}")
                  KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
                  VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
                  ENVELOPE UPSERT;

                > SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'kafka_source_fp';
                stalled
                """))

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            additional_system_parameter_defaults=upsert_v1,
            restart="on-failure",
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        ),
    ):
        c.up("mz_new")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        c.promote_mz("mz_new", retire_mz_service="mz_old")

        c.await_mz_deployment_status(
            DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None
        )

        # Verify that the Kafka source's status is marked as "running" in mz_source_statuses.
        c.testdrive(dedent("""
                > SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'kafka_source_fp';
                running
                """))


def fetch_reconciliation_metrics(c: Composition, process: str) -> tuple[int, int]:
    # TODO: Replace me with mz_internal.mz_cluster_replica_ports when it exists
    internal_http = c.exec(
        process,
        "bash",
        "-c",
        'ps aux | grep -v grep | grep "cluster_id=s2" | sed -e "s#.* --internal-http-listen-addr=\\([^ ]*\\) .*#\\1#"',
        capture=True,
    ).stdout.strip()
    metrics = c.exec(
        process,
        "curl",
        "--silent",
        "--unix-socket",
        internal_http,
        "localhost/metrics",
        capture=True,
    ).stdout

    reused = 0
    replaced = 0
    for metric in metrics.splitlines():
        if metric.startswith("mz_compute_reconciliation_reused_dataflows_count_total"):
            reused += int(metric.split()[1])
        elif metric.startswith(
            "mz_compute_reconciliation_replaced_dataflows_count_total"
        ):
            replaced += int(metric.split()[1])

    return reused, replaced


def await_reconciliation_metrics(c: Composition, process: str) -> tuple[int, int]:
    """
    Like `fetch_reconciliation_metrics`, but waits for up to 120 s until the
    replica reports that it reconciled dataflows, and until two reads in a row
    agree.

    A leader reports `IsLeader` before it reconnects to its replicas, which is
    when they reconcile, and that can take a while after a long catalog
    migration. A read can also land in the middle of a reconciliation.
    """
    metrics = (0, 0)
    for _ in range(120):
        previous, metrics = metrics, fetch_reconciliation_metrics(c, process)
        if sum(metrics) > 0 and metrics == previous:
            break
        time.sleep(1)
    return metrics


def get_persist_shard_id(c: Composition, item_id: str, service: str) -> str:
    # `mz_storage_shards` is not linearizable, so we might have to wait for
    # the shard to show up.
    for _ in range(5):
        result = c.sql_query(
            f"SELECT shard_id FROM mz_internal.mz_storage_shards WHERE object_id = '{item_id}'",
            service=service,
            reuse_connection=False,
        )
        if result:
            return result[0][0]
        time.sleep(1)

    raise RuntimeError(f"no shard found for item {item_id}")


def workflow_builtin_schema_migrations_replacement(c: Composition) -> None:
    """
    Verify builtin schema migrations by shard replacement.
    """

    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        "CREATE MATERIALIZED VIEW mv AS SELECT name FROM mz_tables",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    mz_tables_gid = c.sql_query(
        "SELECT id FROM mz_materialized_views WHERE name = 'mz_tables'",
        service="mz_old",
    )[0][0]
    mv_gid = c.sql_query(
        "SELECT id FROM mz_materialized_views WHERE name = 'mv'",
        service="mz_old",
    )[0][0]

    mz_tables_shard_id = get_persist_shard_id(c, mz_tables_gid, "mz_old")
    mv_shard_id = get_persist_shard_id(c, mv_gid, "mz_old")

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            force_migrations="replacement",
            healthcheck=LEADER_STATUS_HEALTHCHECK,
            default_replication_factor=2,
        ),
    ):
        c.up("mz_new")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")

        # The new generation is ready to promote while still read-only, so its migrated builtin MVs
        # must already be hydrated off their replacement shards. If they were excluded from the
        # caught-up gate they would hydrate at cut-over instead, spiking catalog-server CPU. Reading
        # them here from the read-only generation asserts the write-enable-while-read-only path
        # actually filled those shards.
        #
        # NOTE: this covers hydration, not the caught-up gate's lag comparison.
        # `force_migrations="replacement"` replaces `mz_cluster_replica_frontiers` too, and the gate
        # reads the leader's "live" frontiers out of that collection, so here it compares this
        # generation against itself.
        for relation in ["mz_databases", "mz_clusters"]:
            count = c.sql_query(
                f"SELECT count(*) FROM mz_catalog.{relation}",
                service="mz_new",
                reuse_connection=False,
            )[0][0]
            assert count > 0, f"{relation} returned {count} on the read-only generation"

        c.promote_mz("mz_new", retire_mz_service="mz_old")
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        new_mz_tables_gid = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'mz_tables'",
            service="mz_new",
            reuse_connection=False,
        )[0][0]
        new_mv_gid = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'mv'",
            service="mz_new",
            reuse_connection=False,
        )[0][0]
        assert new_mz_tables_gid == mz_tables_gid
        assert new_mv_gid == mv_gid
        new_mz_tables_shard_id = get_persist_shard_id(c, mz_tables_gid, "mz_new")
        new_mv_shard_id = get_persist_shard_id(c, mv_gid, "mz_new")
        assert new_mz_tables_shard_id != mz_tables_shard_id
        assert new_mv_shard_id == mv_shard_id

        reused, replaced = await_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        assert (
            replaced == 0
        ), f"{replaced} dataflows have been replaced, expected all to be reused"


def workflow_new_builtins_survive_promotion(c: Composition) -> None:
    """
    Verify that builtin storage collections that are new in this version are
    written before promotion and keep their dataflows across it.

    The old generation runs pinned releases that we still support upgrading
    from, each lacking some of the current version's builtin storage
    collections. v26.17.1 has no builtin materialized views yet and lacks
    tables and sources that have indexes on them. v26.47.1 already has builtin
    materialized views, and in its run the old leader stops before the new
    generation boots, as when a region is enabled again. That run does not
    check the dataflows.
    """
    for from_version, leader_down in [("v26.17.1", False), ("v26.47.1", True)]:
        check_new_builtins_survive_promotion(c, from_version, leader_down)


def check_new_builtins_survive_promotion(
    c: Composition, from_version: str, leader_down: bool
) -> None:
    c.down(destroy_volumes=True)
    with c.override(
        Materialized(
            name="mz_old",
            image=mz_image("materialized", from_version),
            sanity_restart=False,
            deploy_generation=0,
            system_parameter_defaults=get_default_system_parameters(
                version=MzVersion.parse_mz(from_version)
            ),
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            healthcheck=LEADER_STATUS_HEALTHCHECK,
            default_replication_factor=2,
        ),
    ):
        c.up("mz_old")
        old_collections = {
            row[0]
            for row in c.sql_query(
                """
                SELECT s.name || '.' || o.name
                FROM mz_objects o JOIN mz_schemas s ON s.id = o.schema_id
                WHERE o.id LIKE 's%' AND o.type IN ('table', 'source', 'materialized-view')
                """,
                service="mz_old",
            )
        }

        if leader_down:
            # The leader also records frontiers that lie in the future: a `REFRESH` MV's frontier
            # sits at its next refresh. Such a frontier must not be taken for the leader's time
            # once the leader is gone, or the new builtins would lag behind it for good.
            c.sql(
                """
                CREATE TABLE refresh_input (a int);
                CREATE MATERIALIZED VIEW refresh_mv WITH (REFRESH EVERY '1 day') AS
                    SELECT count(*) AS n FROM refresh_input;
                """,
                service="mz_old",
            )
            for _ in range(120):
                recorded = c.sql_query(
                    """
                    SELECT count(*) > 0
                    FROM mz_cluster_replica_frontiers f
                    JOIN mz_objects o ON o.id = f.object_id
                    WHERE o.name = 'refresh_mv' AND f.write_frontier > mz_now()
                    """,
                    service="mz_old",
                )
                if recorded[0][0]:
                    break
                time.sleep(1)
            else:
                raise RuntimeError(
                    "leader never recorded the next refresh of refresh_mv"
                )
            # Shorten the allowed lag of the caught-up check, so that the wait below can be short.
            c.sql(
                "ALTER SYSTEM SET with_0dt_caught_up_check_allowed_lag = '10s'",
                service="mz_old",
                port=6877,
                user="mz_system",
            )
            c.kill("mz_old")
            # Wait longer than the allowed lag. After that, inputs that only the leader advances
            # are too far behind the current time, so a check that compared against it would
            # never pass.
            time.sleep(20)

        c.up("mz_new")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")

        # Catalog relations on the read-only generation describe the leader's catalog, which does
        # not have the new builtins yet, so take them from the lists built into this version.
        def new_builtins(relation: str) -> set[str]:
            rows = c.sql_query(
                f"SELECT schema_name || '.' || name FROM mz_internal.{relation}",
                service="mz_new",
                reuse_connection=False,
            )
            return {row[0] for row in rows} - old_collections

        written = new_builtins("mz_builtin_materialized_views") | new_builtins(
            "mz_builtin_sources"
        )
        assert (
            written
        ), f"{from_version} has all current builtin materialized views and sources, pick an older pin"

        # The collections that a read of `name` uses. Each one's `name` contains its global id.
        def explain_sources(name: str) -> list[dict]:
            explain = c.sql_query(
                f"EXPLAIN TIMESTAMP AS JSON FOR SELECT * FROM {name}",
                service="mz_new",
                user="mz_system",
                port=6877,
                reuse_connection=False,
            )[0][0]
            return json.loads(explain)["sources"]

        # Only the read-only generation can have advanced these before promotion. A read would
        # block on a collection that nobody writes, so check the write frontiers instead. A new
        # table without rows stays at the minimum until something reads it (the read then writes
        # an empty batch), so tables are only covered by the reconciliation check below.
        read_only_ids = {}
        for name in sorted(written):
            sources = explain_sources(name)
            frontiers = [source["write_frontier"] for source in sources]
            assert all(
                frontier and frontier[0] > 0 for frontier in frontiers
            ), f"{name} was not written on the read-only generation: {frontiers}"
            read_only_ids[name] = [source["name"] for source in sources]

        c.promote_mz("mz_new", retire_mz_service=None if leader_down else "mz_old")
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        reused, replaced = await_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        # NOTE: with the old leader killed, a promotion can replace dataflows that have nothing to
        # do with new builtins. The new leader starts from the since the old leader last persisted,
        # which can be a second behind the since the read-only generation held, so some as-ofs go
        # backwards.
        if not leader_down:
            assert (
                replaced == 0
            ), f"{replaced} dataflows have been replaced, expected all to be reused"

        # A replica only counts a dataflow as reused or replaced if it had one with the same
        # global ids before. A collection that came back under another id would be rebuilt
        # without being counted, so also check that the ids did not change.
        for name, ids in read_only_ids.items():
            leader_ids = [source["name"] for source in explain_sources(name)]
            assert (
                leader_ids == ids
            ), f"global ids changed across promotion for {name}: {ids} -> {leader_ids}"


HUGE_CATALOG_FROM_VERSION = "v26.51.1"


def catalog_server_hydration(
    c: Composition, service: str
) -> dict[str, tuple[float, float] | None]:
    """When each dataflow on the catalog server's replica in `service` hydrated,
    in seconds since the epoch, and how many seconds that took. None for one
    that has not hydrated."""
    cursor = c.sql_cursor(service=service, user="mz_system", port=6877)
    cursor.execute("SET cluster = mz_catalog_server")
    cursor.execute("SET cluster_replica = r1")
    cursor.execute("""
        SELECT
            d.name,
            bool_or(h.hydrated_at IS NULL),
            extract(epoch FROM max(h.hydrated_at))::float8,
            extract(epoch FROM max(h.hydrated_at - h.installed_at))::float8
        FROM mz_introspection.mz_compute_hydration_times_per_worker h
        JOIN mz_introspection.mz_compute_exports e ON e.export_id = h.export_id
        JOIN mz_introspection.mz_dataflows d ON d.id = e.dataflow_id
        WHERE h.export_id NOT LIKE 't%'
        GROUP BY d.name
        """)
    return {
        name: None if unhydrated else (hydrated_at, seconds)
        for name, unhydrated, hydrated_at, seconds in cursor.fetchall()
    }


def ready_to_promote_at(c: Composition, service: str) -> float:
    """When `service` last announced that it is ready to promote, in seconds
    since the epoch."""
    logs = c.invoke("logs", service, capture=True, silent=True).stdout
    times = re.findall(
        r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(\.\d+)?Z +INFO .*announced as ready to promote",
        logs,
    )
    assert times, f"{service} never announced that it is ready to promote"
    seconds, fraction = times[-1]
    return datetime.fromisoformat(seconds).replace(tzinfo=UTC).timestamp() + float(
        fraction or 0
    )


def seed_huge_catalog(c: Composition, scale: float) -> dict[str, int]:
    """Grow the catalog on `mz_old` in the dimensions where production
    catalogs are largest: the audit log, sink and source status history,
    columns and comments, objects with frontiers, and dependencies. Returns
    the minimum sizes that the catalog reached."""
    tables = int(1000 * scale)
    sinks = int(200 * scale)
    sources = int(50 * scale)
    status_toggles = int(100 * scale)
    audit_events = int(2_000_000 * scale)

    conn = c.sql_connection(service="mz_old", user="mz_system", port=6877)
    cursor = conn.cursor()

    def query(sql: str) -> list[tuple]:
        cursor.execute(sql.encode())
        return cursor.fetchall() if cursor.description else []

    for limit in [
        "max_tables",
        "max_sinks",
        "max_sources",
        "max_materialized_views",
        "max_objects_per_schema",
    ]:
        query(f"ALTER SYSTEM SET {limit} = 100000")
    query("CREATE CLUSTER compute SIZE 'scale=1,workers=1', REPLICATION FACTOR 1")
    query("CREATE CLUSTER storage SIZE 'scale=1,workers=1', REPLICATION FACTOR 1")

    start = time.time()
    columns = ", ".join(
        f"c{i} {'bigint' if i % 3 == 0 else 'text'}" for i in range(100)
    )
    for i in range(tables):
        query(f"CREATE TABLE wide_{i} ({columns})")
        query(f"COMMENT ON TABLE wide_{i} IS 'wide table {i}'")
        if i % 10 == 0:
            query(f"CREATE VIEW wide_{i}_v AS SELECT c0, c1 FROM wide_{i}")
            query(f"CREATE INDEX wide_{i}_v_idx IN CLUSTER compute ON wide_{i}_v (c0)")
        if i % 50 == 0:
            query(
                f"CREATE MATERIALIZED VIEW wide_{i}_mv IN CLUSTER compute AS "
                f"SELECT c0, count(*) FROM wide_{i} GROUP BY c0"
            )
    print(f"Created {tables} tables in {time.time() - start:.0f}s")

    # Every toggle of the storage cluster's replication factor adds statuses to
    # the history of each sink and source on it.
    start = time.time()
    query(
        "CREATE CONNECTION kafka TO KAFKA (BROKER 'kafka:9092', SECURITY PROTOCOL PLAINTEXT)"
    )
    query("CREATE TABLE sink_input (a int)")
    query("INSERT INTO sink_input VALUES (1)")
    for i in range(sinks):
        query(
            f"CREATE SINK sink_{i} IN CLUSTER storage FROM sink_input "
            f"INTO KAFKA CONNECTION kafka (TOPIC 'huge-catalog-sink-{i}') "
            "FORMAT JSON ENVELOPE DEBEZIUM"
        )
    for i in range(sources):
        query(
            f"CREATE SOURCE counter_{i} IN CLUSTER storage "
            "FROM LOAD GENERATOR COUNTER (TICK INTERVAL '1s')"
        )
        query(f"CREATE TABLE counter_{i}_t FROM SOURCE counter_{i}")

    def await_running_sinks(expected: int) -> None:
        for _ in range(600):
            running = query("""
                SELECT count(*)
                FROM mz_internal.mz_sink_statuses s
                JOIN mz_sinks k ON k.id = s.id
                JOIN mz_clusters c ON c.id = k.cluster_id
                WHERE c.name = 'storage' AND s.status = 'running'
                """)[0][0]
            if running == expected:
                return
            time.sleep(0.5)
        raise RuntimeError(f"{running} sinks running, expected {expected}")

    await_running_sinks(sinks)
    for _ in range(status_toggles):
        query("ALTER CLUSTER storage SET (REPLICATION FACTOR 0)")
        await_running_sinks(0)
        query("ALTER CLUSTER storage SET (REPLICATION FACTOR 1)")
        await_running_sinks(sinks)
    print(
        f"Created {sinks} sinks and {sources} sources and toggled their cluster "
        f"{status_toggles} times in {time.time() - start:.0f}s"
    )

    # Audit events of short-lived tables and replicas, as a deployment tool
    # that recreates objects leaves behind. Injected, because generating this
    # many through DDL would take hours.
    start = time.time()
    url = f"http://127.0.0.1:{c.port('mz_old', 6878)}/api/catalog/inject-audit-events"
    batch: list[dict] = []
    for i in range(audit_events // 4):
        item = {
            "id": f"u{1_000_000 + i}",
            "database": "materialize",
            "schema": "public",
            "item": f"churn_{i}",
        }
        replica = {
            "cluster_id": "u1",
            "cluster_name": "quickstart",
            "replica_id": f"u{1_000_000 + i}",
            "replica_name": f"churn_{i}",
            "reason": "manual",
        }
        batch += [
            {
                "event_type": event_type,
                "object_type": "table",
                "details": {"IdFullNameV1": item},
                "user": "deployer",
            }
            for event_type in ["create", "drop"]
        ]
        batch += [
            {
                "event_type": "create",
                "object_type": "cluster-replica",
                "details": {
                    "CreateClusterReplicaV4": {
                        **replica,
                        "logical_size": "scale=1,workers=1",
                        "billed_as": None,
                        "internal": False,
                    }
                },
                "user": "deployer",
            },
            {
                "event_type": "drop",
                "object_type": "cluster-replica",
                "details": {"DropClusterReplicaV3": replica},
                "user": "deployer",
            },
        ]
        # The endpoint refuses bodies over its size limit.
        if len(batch) >= 20_000:
            requests.post(url, json=batch, timeout=600).raise_for_status()
            batch = []
    if batch:
        requests.post(url, json=batch, timeout=600).raise_for_status()
    print(f"Injected {audit_events} audit events in {time.time() - start:.0f}s")

    return {
        "audit events": audit_events,
        "sink status history": 3 * sinks * status_toggles,
        "source status history": sources * status_toggles,
        "user columns": 100 * tables,
        "comments": tables,
    }


def catalog_sizes(c: Composition, service: str) -> dict[str, int]:
    cursor = c.sql_cursor(service=service, user="mz_system", port=6877)
    # A read of a collection that never hydrates blocks forever.
    cursor.execute("SET statement_timeout = '120s'")
    cursor.execute("""
        SELECT 'audit events', count(*) FROM mz_audit_events
        UNION ALL SELECT 'sink status history', count(*) FROM mz_internal.mz_sink_status_history
        UNION ALL SELECT 'source status history', count(*) FROM mz_internal.mz_source_status_history
        UNION ALL SELECT 'user columns', count(*) FROM mz_columns WHERE id LIKE 'u%'
        UNION ALL SELECT 'comments', count(*) FROM mz_internal.mz_comments
        """)
    return dict(cursor.fetchall())


def workflow_catalog_server_huge_catalog(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    parser.add_argument(
        "--scale",
        type=float,
        default=1.0,
        help="multiplies the size of the seeded catalog",
    )
    args = parser.parse_args()

    c.down(destroy_volumes=True)
    with c.override(
        Materialized(
            name="mz_old",
            image=mz_image("materialized", HUGE_CATALOG_FROM_VERSION),
            sanity_restart=False,
            deploy_generation=0,
            system_parameter_defaults=get_default_system_parameters(
                version=MzVersion.parse_mz(HUGE_CATALOG_FROM_VERSION)
            ),
            external_metadata_store=True,
        ),
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            healthcheck=LEADER_STATUS_HEALTHCHECK,
        ),
    ):
        c.up("kafka", "mz_old")
        minimums = seed_huge_catalog(c, args.scale)

        def check_sizes(service: str, minimums: dict[str, int]) -> dict[str, int]:
            sizes = catalog_sizes(c, service)
            print(f"Catalog sizes in {service}: {sizes}")
            small = {k: v for k, v in sizes.items() if v < minimums[k]}
            assert not small, f"{service} has less than {minimums}: {small}"
            return sizes

        old_sizes = check_sizes("mz_old", minimums)

        replaced = ["mz_audit_events", "mz_comments", "mz_default_privileges"]

        def shard_ids(service: str) -> dict[str, str]:
            ids = c.sql_query(
                f"""
                SELECT name, id FROM mz_materialized_views
                WHERE id LIKE 's%'
                AND name IN ({", ".join(f"'{name}'" for name in replaced)})
                """,
                service=service,
                reuse_connection=False,
            )
            assert len(ids) == len(replaced), f"{service} has {ids}"
            return {name: get_persist_shard_id(c, id, service) for name, id in ids}

        old_shards = shard_ids("mz_old")

        start = time.time()
        c.up("mz_new")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        ready_at = ready_to_promote_at(c, "mz_new")

        hydration = catalog_server_hydration(c, "mz_new")
        # Builtin materialized views are left out, because one that folds to a
        # constant has no dataflow, such as `mz_aws_privatelink_connections`
        # without an AWS context.
        expected = {
            f"Dataflow: {schema}.{name}"
            for schema, name in c.sql_query(
                "SELECT schema_name, name FROM mz_internal.mz_builtin_indexes",
                service="mz_new",
                reuse_connection=False,
            )
        }
        slowest = sorted(
            (h[1], name) for name, h in hydration.items() if h is not None
        )[-5:]
        print(
            f"Ready to promote after {ready_at - start:.0f}s, the catalog server "
            f"hydrated {len(hydration)} dataflows, the slowest in seconds: {slowest}"
        )
        unhydrated = sorted(
            name
            for name in expected | hydration.keys()
            if (h := hydration.get(name)) is None or h[0] > ready_at
        )
        assert (
            not unhydrated
        ), f"catalog server dataflows not hydrated at ReadyToPromote: {unhydrated}"

        # Reading what the workflow seeded off the new generation's catalog
        # server shows that it hydrated over all of it. All of these only grow
        # on the leader.
        check_sizes("mz_new", old_sizes)

        c.promote_mz("mz_new", retire_mz_service="mz_old")
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        reused, rebuilt = await_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        assert (
            rebuilt == 0
        ), f"{rebuilt} catalog server dataflows have been replaced, expected all to be reused"

        # A dataflow that came back under other global ids, or on a restarted
        # replica, would hydrate again without counting as replaced.
        promoted = catalog_server_hydration(c, "mz_new")
        changed = sorted(
            name
            for name in hydration.keys() | promoted.keys()
            if name not in hydration
            or name not in promoted
            or hydration[name] != promoted[name]
        )
        assert (
            not changed
        ), f"catalog server dataflows hydrated again after promotion: {changed}"

        new_shards = shard_ids("mz_new")
        for name, old_shard in old_shards.items():
            assert (
                new_shards[name] != old_shard
            ), f"upgrading from {HUGE_CATALOG_FROM_VERSION} keeps the shard of {name}, pin an older release"


def workflow_builtin_views_drop_shards(c: Composition) -> None:
    """
    Verify that a builtin table or materialized view that became a view keeps
    its id across the upgrade and loses its shard.
    """
    # The old generation runs v0.147.0, the oldest release that we still support
    # upgrading from. Some of the current version's builtin views are tables
    # there.
    from_version = "v0.147.0"
    c.down(destroy_volumes=True)
    with c.override(
        Materialized(
            name="mz_old",
            image=mz_image("materialized", from_version),
            sanity_restart=False,
            deploy_generation=0,
            system_parameter_defaults=get_default_system_parameters(
                version=MzVersion.parse_mz(from_version)
            ),
            external_metadata_store=True,
            default_replication_factor=2,
        ),
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            healthcheck=LEADER_STATUS_HEALTHCHECK,
            default_replication_factor=2,
        ),
    ):
        c.up("mz_old")
        c.up("mz_new")
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")

        # Take the views from the list built into the new version.
        views = {
            row[0]
            for row in c.sql_query(
                "SELECT schema_name || '.' || name FROM mz_internal.mz_builtin_views",
                service="mz_new",
                reuse_connection=False,
            )
        }

        # Get the builtin tables and materialized views that were converted into views, with
        # their ids and shards.
        rows = c.sql_query(
            """
            SELECT s.name || '.' || o.name, o.id
            FROM mz_objects o JOIN mz_schemas s ON s.id = o.schema_id
            WHERE o.id LIKE 's%' AND o.type IN ('table', 'materialized-view')
            """,
            service="mz_old",
        )
        converted = {
            name: (item_id, get_persist_shard_id(c, item_id, "mz_old"))
            for name, item_id in rows
            if name in views
        }
        assert (
            converted
        ), f"no builtin table or materialized view of {from_version} is a view now, pick an older pin"

        c.promote_mz("mz_new", retire_mz_service="mz_old")
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        view_ids = dict(
            c.sql_query(
                """
                SELECT s.name || '.' || o.name, o.id
                FROM mz_objects o JOIN mz_schemas s ON s.id = o.schema_id
                WHERE o.id LIKE 's%' AND o.type = 'view'
                """,
                service="mz_new",
                reuse_connection=False,
            )
        )

        # The shards that the durable catalog holds in rows of the given kind.
        def durable_shards(kind: str, field: str) -> set[str]:
            rows = c.sql_query(
                f"""
                SELECT data->'{field}'->>'shard'
                FROM mz_internal.mz_catalog_raw
                WHERE data->>'kind' = '{kind}'
                """,
                service="mz_new",
                user="mz_system",
                port=6877,
                reuse_connection=False,
            )
            return {row[0] for row in rows}

        # A finalized shard only leaves the finalization queue with the next catalog transaction,
        # and nothing has run DDL since the promotion.
        registered = durable_shards("StorageCollectionMetadata", "value")
        unfinalized = durable_shards("UnfinalizedShard", "key")

        # The builtins that have collection metadata under their global id, whatever the shard.
        registered_builtins = {
            row[0]
            for row in c.sql_query(
                """
                SELECT (gm.data->'key'->>'schema_name') || '.' || (gm.data->'key'->>'object_name')
                FROM mz_internal.mz_catalog_raw gm
                JOIN mz_internal.mz_catalog_raw m
                    ON m.data->'key'->'id'->>'System' = gm.data->'value'->>'global_id'
                WHERE gm.data->>'kind' = 'GidMapping'
                    AND m.data->>'kind' = 'StorageCollectionMetadata'
                """,
                service="mz_new",
                user="mz_system",
                port=6877,
                reuse_connection=False,
            )
        }
        assert registered_builtins, "no builtin has collection metadata"

        for name, (item_id, shard) in sorted(converted.items()):
            assert (
                view_ids.get(name) == item_id
            ), f"{name} is not a view with id {item_id}: {view_ids.get(name)}"
            assert shard not in registered, f"{name} kept its shard {shard}"
            assert (
                name not in registered_builtins
            ), f"{name} has collection metadata under its global id"
            assert (
                shard in unfinalized
            ), f"shard {shard} of {name} was not queued for finalization"
            # Each converted view can be read.
            c.sql_query(
                f"SELECT count(*) FROM {name}",
                service="mz_new",
                user="mz_system",
                port=6877,
                reuse_connection=False,
            )

        # The read-only generation hydrated its dataflows on the views, so the leader has
        # nothing to rebuild.
        reused, replaced = await_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        assert (
            replaced == 0
        ), f"{replaced} dataflows have been replaced, expected all to be reused"


def workflow_builtin_schema_migrations_evolution(c: Composition) -> None:
    """
    Verify builtin schema migrations by schema evolution.
    """

    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        "CREATE MATERIALIZED VIEW mv AS SELECT name FROM mz_tables",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    mz_tables_gid = c.sql_query(
        "SELECT id FROM mz_materialized_views WHERE name = 'mz_tables'",
        service="mz_old",
    )[0][0]
    mv_gid = c.sql_query(
        "SELECT id FROM mz_materialized_views WHERE name = 'mv'",
        service="mz_old",
    )[0][0]

    mz_tables_shard_id = get_persist_shard_id(c, mz_tables_gid, "mz_old")
    mv_shard_id = get_persist_shard_id(c, mv_gid, "mz_old")

    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            force_migrations="evolution",
            healthcheck=LEADER_STATUS_HEALTHCHECK,
            default_replication_factor=2,
        ),
    ):
        c.up("mz_new")

        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        c.promote_mz("mz_new", retire_mz_service="mz_old")
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        new_mz_tables_gid = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'mz_tables'",
            service="mz_new",
            reuse_connection=False,
        )[0][0]
        new_mv_gid = c.sql_query(
            "SELECT id FROM mz_materialized_views WHERE name = 'mv'",
            service="mz_new",
            reuse_connection=False,
        )[0][0]
        assert new_mz_tables_gid == mz_tables_gid
        assert new_mv_gid == mv_gid
        new_mz_tables_shard_id = get_persist_shard_id(c, mz_tables_gid, "mz_new")
        new_mv_shard_id = get_persist_shard_id(c, mv_gid, "mz_new")
        assert new_mz_tables_shard_id == mz_tables_shard_id
        assert new_mv_shard_id == mv_shard_id

        reused, replaced = await_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        assert (
            replaced == 0
        ), f"{replaced} dataflows have been replaced, expected all to be reused"


def workflow_materialized_view_correction_pruning(c: Composition) -> None:
    """
    Verify that the MV sink consolidates away the snapshot updates in read-only
    mode.
    """

    c.down(destroy_volumes=True)
    c.up("mz_old")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    c.sql(
        """
         CREATE TABLE t (a int);
         INSERT INTO t SELECT generate_series(1, 1000);
         CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
         SELECT * FROM mv LIMIT 1;
         """,
        service="mz_old",
    )

    c.up("mz_new")
    c.sql("SELECT * FROM mv LIMIT 1", service="mz_new")

    def get_clusterd_internal_http_address():
        logs = c.invoke("logs", "mz_new", capture=True).stdout
        for line in logs.splitlines():
            # quickstart must be u1 since it's the only non-system cluster
            if (
                "cluster-u1-replica-u1-gen-1" in line
                and "mz_clusterd: serving internal HTTP server on" in line
            ):
                return line.split(" ")[-1]

        raise RuntimeError("No HTTP endpoint for quickstart clusterd found in logs")

    def get_correction_metrics():
        address = get_clusterd_internal_http_address()
        resp = c.exec(
            "mz_new",
            "curl",
            "--unix-socket",
            address,
            "http:/prof/metrics",
            capture=True,
        ).stdout

        metrics = {}
        for line in resp.splitlines():
            key, value = line.split(maxsplit=1)
            metrics[key] = value

        insertions = int(metrics["mz_persist_sink_correction_insertions_total"])
        deletions = int(metrics["mz_persist_sink_correction_deletions_total"])
        return (insertions, deletions)

    insertions = None
    deletions = None

    # The correction buffer should stabilize in a state where it has seen at
    # least 1000 insertions (the size of the snapshot) and as many deletions:
    # all snapshot updates are consolidated away on the read-only side, leaving
    # zero records in the correction buffer.
    #
    # Note: the metric counts net length deltas, not raw record insertions, so
    # we don't see 2000 here even though both the desired and the
    # persist-retraction sides flow through the buffer — by the time the
    # second insert's `update_metrics` runs, consolidation has already taken
    # the length back down.
    for _ in range(10):
        time.sleep(1)
        insertions, deletions = get_correction_metrics()
        if insertions >= 1000 and insertions - deletions == 0:
            break
    else:
        raise AssertionError(
            f"unexpected correction metrics: {insertions=}, {deletions=}"
        )


def workflow_materialized_view_read_only_correction_pruning(
    c: Composition,
) -> None:
    """
    Verify that a read-only replica's materialized-view sink consolidates its
    correction buffer instead of retaining one record per write made during the
    read-only window — the memory blow-up of CLU-131 (a factor in the INC-1095
    OOM).

    During a 0dt upgrade the new generation hydrates read-only while the old
    generation keeps writing. A read-only sink mints no batches, so the
    `WriteBatch` path that drives `consolidate_before` forward never runs, and the
    `desired`/`persist` pairs for each forward write are never cancelled: the
    correction buffer grows by roughly one record per written row and stays
    resident for the whole read-only window. The fix re-arms the forced
    consolidation in read-only mode, so the buffer is swept per batch and stays
    near zero. The pre-existing single-INSERT `materialized_view_correction_pruning`
    scenario only exercises the snapshot, which the one-shot consolidation already
    handles, so it cannot catch this; the forward writes below are what expose it.

    The replica is unorchestrated and runs inside the mz_new container.
    environmentd's federated /metrics does not surface it, so we scrape the
    replica's own clusterd internal HTTP socket.
    """

    c.down(destroy_volumes=True)
    c.up("mz_old")

    c.sql(
        "ALTER SYSTEM SET unsafe_enable_unorchestrated_cluster_replicas = true;",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    initial_rows = 1_000
    batch_rows = 10_000
    forward_rows = 300_000
    payload_bytes = 1_024
    memory_growth_bound_bytes = 384 * 1024**2

    c.sql(
        f"""
         CREATE TABLE t (a int, payload text);
         INSERT INTO t
           SELECT g, repeat('x', {payload_bytes})
           FROM generate_series(1, {initial_rows}) AS g;
         CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
         SELECT * FROM mv LIMIT 1;
         """,
        service="mz_old",
    )

    # Boot the new generation read-only and hydrate the MV there. It is never
    # promoted, so it stays read-only for the whole test.
    c.up("mz_new")
    c.sql("SELECT * FROM mv LIMIT 1", service="mz_new")

    def replica_metrics_addr() -> str:
        # The read-only replica is unorchestrated and runs inside the mz_new
        # container; environmentd's federated /metrics does not surface it, so we
        # hit the replica's own clusterd internal HTTP unix socket, whose path it
        # logs at startup. Match any generation and take the latest.
        logs = c.invoke("logs", "mz_new", capture=True).stdout
        addr = None
        for line in logs.splitlines():
            if (
                "cluster-u1-replica-u1-gen-" in line
                and "mz_clusterd: serving internal HTTP server on" in line
            ):
                addr = line.split(" ")[-1]
        if addr is None:
            raise RuntimeError("no clusterd internal HTTP socket found in mz_new logs")
        return addr

    def anon_bytes() -> int:
        # Anonymous (heap) memory of the mz_new container from the cgroup, where
        # the correction buffer lives. cgroup v2 reports `anon`; v1 `total_rss`
        # or `rss`.
        return int(
            c.exec(
                "mz_new",
                "sh",
                "-lc",
                r"""awk '$1=="anon" || $1=="total_rss" || $1=="rss" { print $2; exit }' \
                    /sys/fs/cgroup/memory.stat 2>/dev/null || \
                    awk '$1=="anon" || $1=="total_rss" || $1=="rss" { print $2; exit }' \
                    /sys/fs/cgroup/memory/memory.stat""",
                capture=True,
            ).stdout
        )

    def mib(value: int) -> str:
        return f"{value / 1024**2:.1f} MiB"

    def correction_metrics() -> tuple[int, int]:
        resp = c.exec(
            "mz_new",
            "curl",
            "-s",
            "--unix-socket",
            replica_metrics_addr(),
            "http:/prof/metrics",
            capture=True,
        ).stdout

        insertions = deletions = 0
        for line in resp.splitlines():
            if line.startswith("#"):
                continue
            if line.startswith("mz_persist_sink_correction_insertions_total"):
                insertions += int(float(line.rsplit(maxsplit=1)[-1]))
            elif line.startswith("mz_persist_sink_correction_deletions_total"):
                deletions += int(float(line.rsplit(maxsplit=1)[-1]))
        return (insertions, deletions)

    # Wait for the read-only generation to process and prune the initial snapshot
    # before measuring the memory baseline. The snapshot is small enough not to
    # matter for RSS, but this preserves the older test's signal.
    insertions = deletions = 0
    for _ in range(30):
        insertions, deletions = correction_metrics()
        if insertions >= initial_rows and insertions - deletions == 0:
            break
        time.sleep(1)
    else:
        raise AssertionError(
            f"snapshot correction buffer did not consolidate: {insertions=}, "
            f"{deletions=}, net={insertions - deletions}"
        )

    baseline_anon = anon_bytes()

    # The old generation writes meaningful volume while mz_new stays read-only.
    # Wide payloads make the retained correction buffer visible in anonymous RSS:
    # on an unfixed build the desired and persist halves retain roughly
    # `2 * forward_rows * payload_bytes`, while the fixed build keeps at most a
    # small batch resident before forced consolidation drains it.
    for lo in range(initial_rows + 1, initial_rows + forward_rows + 1, batch_rows):
        hi = min(lo + batch_rows - 1, initial_rows + forward_rows)
        c.sql(
            f"""
            INSERT INTO t
              SELECT g, repeat('x', {payload_bytes})
              FROM generate_series({lo}, {hi}) AS g;
            """,
            service="mz_old",
        )
        _wait_for_mz_count(c, "SELECT count(*) FROM mv", hi, "mz_old")
        time.sleep(1)

    # The read-only sink must consolidate the forward writes away rather than
    # retain one record per written row. With the fix the buffer holds at most a
    # batch or so in flight; before it, `insertions - deletions` stays near
    # `forward_rows` (CLU-131) and the wide rows push mz_new's anonymous memory
    # hundreds of MiB above baseline.
    correction_bound = batch_rows * 4
    memory_ceiling = baseline_anon + memory_growth_bound_bytes
    for _ in range(150):
        insertions, deletions = correction_metrics()
        settled_anon = anon_bytes()
        if (
            insertions >= forward_rows
            and insertions - deletions < correction_bound
            and settled_anon <= memory_ceiling
        ):
            break
        time.sleep(1)

    net = insertions - deletions
    memory_growth = settled_anon - baseline_anon
    if (
        insertions < forward_rows
        or net >= correction_bound
        or settled_anon > memory_ceiling
    ):
        raise AssertionError(
            f"read-only correction buffer did not consolidate: {insertions=}, "
            f"{deletions=}, net={net} (bound {correction_bound}, "
            f"forward_rows {forward_rows}, memory_growth={mib(memory_growth)}, "
            f"memory_bound={mib(memory_growth_bound_bytes)}); CLU-131"
        )


def setup(c: Composition) -> None:
    # Make sure cluster is owned by the system so it doesn't get dropped
    # between testdrive runs.
    c.sql(
        """
        DROP CLUSTER IF EXISTS cluster CASCADE;
        CREATE CLUSTER cluster SIZE 'scale=2,workers=4';
        GRANT ALL ON CLUSTER cluster TO materialize;
        ALTER SYSTEM SET cluster = cluster;
        CREATE CLUSTER cluster_singlereplica SIZE 'scale=1,workers=4', REPLICATION FACTOR 1;
        GRANT ALL ON CLUSTER cluster_singlereplica TO materialize;
        ALTER SYSTEM SET max_sources = 100;
        ALTER SYSTEM SET max_materialized_views = 100;
    """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )


def workflow_upsert_sources(c: Composition) -> None:
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "mz_old",
        Service("testdrive", idle=True),
    )
    num_threads = 50

    setup(c)

    c.testdrive(dedent("""
        > SET CLUSTER = cluster;

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${testdrive.schema-registry-url}';
            """))

    end_time = datetime.now(UTC) + timedelta(seconds=200)
    mz1 = "mz_old"
    mz2 = "mz_new"

    def worker(i: int) -> None:
        c.testdrive(dedent(f"""
            $ kafka-create-topic topic=kafka{i}
            > CREATE SOURCE kafka_source{i}
              IN CLUSTER cluster
              FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka{i}-${{testdrive.seed}}');
            > CREATE TABLE kafka_source_tbl{i} (key1, key2, value1, value2)
              FROM SOURCE kafka_source{i} (REFERENCE "testdrive-kafka{i}-${{testdrive.seed}}")
              KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
              VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
              ENVELOPE UPSERT;

            > CREATE DEFAULT INDEX ON kafka_source_tbl{i}
            > CREATE MATERIALIZED VIEW mv{i} AS SELECT * FROM kafka_source_tbl{i}
                """))

        while datetime.now(UTC) < end_time:
            try:
                c.testdrive(dedent(f"""
                    $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka{i} repeat=10000
                    key1A,key1B:value1A,value1B
                    """))
            except:
                pass

    threads = []
    for i in range(num_threads):
        thread = Thread(name=f"worker_{i}", target=worker, args=(i,))
        threads.append(thread)

    for thread in threads:
        thread.start()

    i = 1
    while datetime.now(UTC) < end_time:
        with c.override(
            Materialized(
                name=mz2,
                sanity_restart=False,
                deploy_generation=i,
                system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
                restart="on-failure",
                external_metadata_store=True,
                default_replication_factor=2,
            ),
            Testdrive(
                materialize_url=f"postgres://materialize@{mz1}:6875",
                materialize_url_internal=f"postgres://materialize@{mz1}:6877",
                mz_service=mz1,
                materialize_params={"cluster": "cluster"},
                no_consistency_checks=True,
                no_reset=True,
                seed=1,
                default_timeout=DEFAULT_TIMEOUT,
            ),
        ):
            c.up(mz2)
            c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, mz2)
            c.promote_mz(mz2, retire_mz_service=mz1)
            c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, mz2)

        i += 1
        mz1, mz2 = mz2, mz1

    for thread in threads:
        thread.join()


def workflow_ddl_forced_catalog_migration(c: Composition) -> None:
    with c.override(_mz_new(force_catalog_migration=True)):
        workflow_ddl(c)


def workflow_ddl(c: Composition) -> None:
    """Verify basic 0dt deployment flow with DDLs running during the 0dt deployment."""
    c.down(destroy_volumes=True)
    c.up(
        "kafka",
        "schema-registry",
        "postgres",
        "mysql",
        "sql-server",
        "mz_old",
        Service("testdrive", idle=True),
    )

    setup(c)
    setup_sql_server_testing(c)

    # Inserts should be reflected when writes are allowed.
    c.testdrive(dedent(f"""
        > SET CLUSTER = cluster;
        > CREATE TABLE t (a int, b int);
        # drop_idx exists only to be dropped while mz_new is in read-only mode.
        # Nothing reads from it, unlike t_idx, which mv reads from.
        > CREATE TABLE drop_t (a int);
        > CREATE INDEX drop_idx ON drop_t (a);

        > CREATE CONNECTION IF NOT EXISTS kafka_conn FOR KAFKA BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL = 'PLAINTEXT';
        > CREATE CONNECTION IF NOT EXISTS csr_conn FOR CONFLUENT SCHEMA REGISTRY URL '${{testdrive.schema-registry-url}}';
        > CREATE SINK kafka_sink
          IN CLUSTER cluster
          FROM t
          INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE DEBEZIUM;

        > INSERT INTO t VALUES (1, 2);
        > CREATE INDEX t_idx ON t (a, b);
        > CREATE MATERIALIZED VIEW mv AS SELECT sum(a) FROM t;
        > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
        > SELECT * FROM mv;
        1
        > SELECT max(b) FROM t;
        2

        $ kafka-create-topic topic=kafka
        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
        key1A,key1B:value1A,value1B
        > CREATE SOURCE kafka_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-${{testdrive.seed}}');

        > CREATE TABLE kafka_source_tbl (key1, key2, value1, value2)
          FROM SOURCE kafka_source (REFERENCE "testdrive-kafka-${{testdrive.seed}}")
          KEY FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          VALUE FORMAT CSV WITH 2 COLUMNS DELIMITED BY ','
          ENVELOPE UPSERT;
        > SELECT * FROM kafka_source_tbl
        key1A key1B value1A value1B

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        CREATE USER postgres1 WITH SUPERUSER PASSWORD 'postgres';
        ALTER USER postgres1 WITH replication;
        DROP PUBLICATION IF EXISTS postgres_source;
        DROP TABLE IF EXISTS postgres_source_table;
        CREATE TABLE postgres_source_table (f1 TEXT, f2 INTEGER);
        ALTER TABLE postgres_source_table REPLICA IDENTITY FULL;
        INSERT INTO postgres_source_table SELECT 'A', 0;
        CREATE PUBLICATION postgres_source FOR ALL TABLES;

        > CREATE SECRET pgpass AS 'postgres';
        > CREATE CONNECTION pg FOR POSTGRES
          HOST 'postgres',
          DATABASE postgres,
          USER postgres1,
          PASSWORD SECRET pgpass;
        > CREATE SOURCE postgres_source
          IN CLUSTER cluster
          FROM POSTGRES CONNECTION pg
          (PUBLICATION 'postgres_source');
        > CREATE TABLE postgres_source_table FROM SOURCE postgres_source (REFERENCE postgres_source_table)
        > SELECT * FROM postgres_source_table;
        A 0

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        # create the database if it does not exist yet but do not drop it
        CREATE DATABASE IF NOT EXISTS public;
        USE public;
        CREATE USER mysql1 IDENTIFIED BY 'mysql';
        GRANT REPLICATION SLAVE ON *.* TO mysql1;
        GRANT ALL ON public.* TO mysql1;
        CREATE TABLE mysql_source_table (f1 VARCHAR(32), f2 INTEGER);
        INSERT INTO mysql_source_table VALUES ('A', 0);

        > CREATE SECRET mysqlpass AS 'mysql';
        > CREATE CONNECTION mysql TO MYSQL (
          HOST 'mysql',
          USER mysql1,
          PASSWORD SECRET mysqlpass);
        > CREATE SOURCE mysql_source1
          IN CLUSTER cluster
          FROM MYSQL CONNECTION mysql;
        > CREATE TABLE mysql_source_table FROM SOURCE mysql_source1 (REFERENCE public.mysql_source_table);
        > SELECT * FROM mysql_source_table;
        A 0

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        CREATE TABLE sql_server_source_table (f1 VARCHAR(32), f2 INTEGER);
        EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'sql_server_source_table', @role_name = 'SA', @supports_net_changes = 0;
        INSERT INTO sql_server_source_table VALUES ('A', 0);

        > CREATE SECRET sqlserverpass AS '{SqlServer.DEFAULT_SA_PASSWORD}';
        > CREATE CONNECTION sqlserver TO SQL SERVER (
          HOST 'sql-server',
          DATABASE test,
          USER {SqlServer.DEFAULT_USER},
          PASSWORD SECRET sqlserverpass);
        > CREATE SOURCE sql_server_source
          IN CLUSTER cluster
          FROM SQL SERVER CONNECTION sqlserver;
        > CREATE TABLE sql_server_source_table FROM SOURCE sql_server_source (REFERENCE sql_server_source_table);
        > SELECT * FROM sql_server_source_table;
        A 0

        $ kafka-verify-topic sink=materialize.public.kafka_sink

        > CREATE SOURCE kafka_sink_source
          IN CLUSTER cluster
          FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-kafka-sink-${{testdrive.seed}}')

        > CREATE TABLE kafka_sink_source_tbl FROM SOURCE kafka_sink_source (REFERENCE "testdrive-kafka-sink-${{testdrive.seed}}")
          FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
          ENVELOPE NONE

        > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
        <null> <null> 1 2

        > CREATE SOURCE webhook_source
          IN CLUSTER cluster_singlereplica
          FROM WEBHOOK BODY FORMAT TEXT

        $ webhook-append database=materialize schema=public name=webhook_source
        AAA
        > SELECT * FROM webhook_source
        AAA

        $ set-max-tries max-tries=1
        $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
        > BEGIN
        > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
        > FETCH ALL c WITH (timeout='5s');
        <TIMESTAMP> 1 1
        > COMMIT
        """))

    # Start new Materialize in a new deploy generation, which will cause
    # Materialize to boot in read-only mode.
    c.up("mz_new")

    # Verify against new Materialize that it is in read-only mode
    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up(Service("testdrive", idle=True))
        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source status=500
            BBB

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key2A,key2B:value2A,value2B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('B', 1);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('B', 1);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('B', 1);

            > SET CLUSTER = cluster;
            > SELECT 1
            1
            ! INSERT INTO t VALUES (3, 4);
            contains: cannot write in read-only mode
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM mv;
            1
            # TODO: Currently hangs
            # > SELECT max(b) FROM t;
            # 2
            > SELECT mz_unsafe.mz_sleep(5)
            <null>
            ! INSERT INTO t VALUES (5, 6);
            contains: cannot write in read-only mode
            > SELECT * FROM mv;
            1
            ! DROP INDEX t_idx
            contains: cannot write in read-only mode
            ! CREATE INDEX t_idx2 ON t (a, b)
            contains: cannot write in read-only mode
            ! CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;
            contains: cannot write in read-only mode

            $ set-regex match=(s\\d+|\\d{{13}}|[ ]{{12}}0|u\\d{{1,3}}|\\(\\d+-\\d\\d-\\d\\d\\s\\d\\d:\\d\\d:\\d\\d\\.\\d\\d\\d\\)) replacement=<>

            > EXPLAIN TIMESTAMP FOR SELECT * FROM mv;
            "                query timestamp: <> <>\\nlargest not in advance of upper: <> <>\\n                          upper:[<> <>]\\n                          since:[<> <>]\\n        can respond immediately: true\\n                       timeline: Some(EpochMilliseconds)\\n              session wall time: <> <>\\n\\nsource materialize.public.mv (<>, storage):\\n                  read frontier:[<> <>]\\n                 write frontier:[<> <>]\\n\\nbinding constraints:\\nlower:\\n  (Storage inputs: [<>]): [<> <>]\\n"

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2

            > SELECT * FROM webhook_source
            AAA

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
            > BEGIN
            ! DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            contains: cannot write in read-only mode
            > ROLLBACK
            # Actual subscribes without a declare still work though
            > SUBSCRIBE (WITH a(x) AS (SELECT 'a') SELECT generate_series(1, 2), x FROM a)
            <TIMESTAMP> 1 1 a
            <TIMESTAMP> 1 2 a
            """))

    # Run DDLs against the old Materialize, which should restart the new one
    c.up(Service("testdrive", idle=True))
    c.testdrive(dedent(f"""
        > CREATE TABLE t1 (a INT);

        $ webhook-append database=materialize schema=public name=webhook_source
        CCC

        $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
        key3A,key3B:value3A,value3B

        $ postgres-execute connection=postgres://postgres:postgres@postgres
        INSERT INTO postgres_source_table VALUES ('C', 2);

        $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
        $ mysql-execute name=mysql
        USE public;
        INSERT INTO mysql_source_table VALUES ('C', 2);

        $ sql-server-connect name=sql-server
        server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

        $ sql-server-execute name=sql-server
        USE test;
        INSERT INTO sql_server_source_table VALUES ('C', 2);

        > CREATE TABLE t2 (a INT);

        > SET CLUSTER = cluster;
        > SELECT 1
        1
        > INSERT INTO t VALUES (3, 4);
        > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
        > SELECT * FROM mv;
        4
        > SELECT max(b) FROM t;
        4
        > SELECT mz_unsafe.mz_sleep(5)
        <null>
        > INSERT INTO t VALUES (5, 6);
        > SELECT * FROM mv;
        9
        > DROP INDEX drop_idx
        # NOTE: This deliberately orphans t_idx, which mv reads from, to cover
        # the first upgrade from a release that allowed it: mz_new has to
        # follow an old leader whose catalog no longer has an index that a
        # running dataflow reads.
        $ postgres-execute connection=mz_system
        ALTER SYSTEM SET enable_drop_in_use_index = true
        > DROP INDEX t_idx
        $ postgres-execute connection=mz_system
        ALTER SYSTEM RESET enable_drop_in_use_index
        > CREATE INDEX t_idx2 ON t (a, b)
        > CREATE MATERIALIZED VIEW mv2 AS SELECT sum(a) FROM t;

        $ set-regex match=(s\\d+|\\d{{13}}|[ ]{{12}}0|u\\d{{1,3}}|\\(\\d+-\\d\\d-\\d\\d\\s\\d\\d:\\d\\d:\\d\\d\\.\\d\\d\\d\\)) replacement=<>

        > EXPLAIN TIMESTAMP FOR SELECT * FROM mv;
        "                query timestamp: <> <>\\nlargest not in advance of upper: <> <>\\n                          upper:[<> <>]\\n                          since:[<> <>]\\n        can respond immediately: true\\n                       timeline: Some(EpochMilliseconds)\\n              session wall time: <> <>\\n\\nsource materialize.public.mv (<>, storage):\\n                  read frontier:[<> <>]\\n                 write frontier:[<> <>]\\n\\nbinding constraints:\\nlower:\\n  (Storage inputs: [<>]): [<> <>]\\n"

        > SELECT * FROM kafka_source_tbl
        key1A key1B value1A value1B
        key2A key2B value2A value2B
        key3A key3B value3A value3B
        > SELECT * FROM postgres_source_table
        A 0
        B 1
        C 2
        > SELECT * FROM mysql_source_table;
        A 0
        B 1
        C 2
        > SELECT * FROM sql_server_source_table;
        A 0
        B 1
        C 2
        > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
        <null> <null> 1 2
        <null> <null> 3 4
        <null> <null> 5 6
        > SELECT * FROM webhook_source
        AAA
        CCC

        > CREATE TABLE t3 (a INT);

        $ set-max-tries max-tries=1
        $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
        > BEGIN
        > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
        > FETCH ALL c WITH (timeout='5s');
        <TIMESTAMP> 1 1
        <TIMESTAMP> 1 3
        <TIMESTAMP> 1 5
        > COMMIT

        > CREATE TABLE t4 (a INT);
        """))

    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "cluster"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up(Service("testdrive", idle=True))
        c.testdrive(dedent("""
            $ webhook-append database=materialize schema=public name=webhook_source status=500
            DDD

            > SET CLUSTER = cluster;
            > SELECT 1
            1
            ! INSERT INTO t VALUES (3, 4);
            contains: cannot write in read-only mode
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM mv;
            9
            > SELECT max(b) FROM t;
            6
            > SELECT * FROM mv;
            9
            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            <null> <null> 3 4
            <null> <null> 5 6
            > SELECT * FROM webhook_source
            AAA
            CCC

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{13,20} replacement=<TIMESTAMP>
            > BEGIN
            ! DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            contains: cannot write in read-only mode
            > ROLLBACK
            # Actual subscribes without a declare still work though
            > SUBSCRIBE (WITH a(x) AS (SELECT 'a') SELECT generate_series(1, 2), x FROM a)
            <TIMESTAMP> 1 1 a
            <TIMESTAMP> 1 2 a
            """))

        # mz_old runs without a restart policy, so its container exits once
        # the fence stops environmentd. The loop below asserts exactly that.
        c.promote_mz("mz_new", retire_mz_service=None)

        # Give some time for Mz to restart after promotion
        for i in range(10):
            try:
                c.sql("SELECT 1", service="mz_old")
            except OperationalError as e:
                assert (
                    "server closed the connection unexpectedly" in str(e)
                    or "Can't create a connection to host" in str(e)
                    or "Connection refused" in str(e)
                    or "the connection is closed" in str(e)
                ), f"Unexpected error: {e}"
            except CommandFailureCausedUIError as e:
                # service "mz_old" is not running
                assert "running docker compose failed" in str(
                    e
                ), f"Unexpected error: {e}"
                break
            time.sleep(1)
        else:
            raise RuntimeError("mz_old didn't stop running within 10 seconds")

        for i in range(10):
            try:
                c.sql("SELECT 1", service="mz_new")
                break
            except CommandFailureCausedUIError:
                pass
            except OperationalError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("mz_new didn't come up within 10 seconds")

        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

        c.testdrive(dedent(f"""
            $ webhook-append database=materialize schema=public name=webhook_source
            EEE
            > SET CLUSTER = cluster;
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > CREATE MATERIALIZED VIEW mv3 AS SELECT sum(a) FROM t;
            > SELECT * FROM mv;
            9
            > SELECT * FROM mv2;
            9
            > SELECT * FROM mv3;
            9
            > SELECT max(b) FROM t;
            6
            > INSERT INTO t VALUES (7, 8);
            > SELECT * FROM mv;
            16
            > SELECT * FROM mv2;
            16
            > SELECT max(b) FROM t;
            8
            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2

            $ kafka-ingest format=bytes key-format=bytes key-terminator=: topic=kafka
            key4A,key4B:value4A,value4B

            $ postgres-execute connection=postgres://postgres:postgres@postgres
            INSERT INTO postgres_source_table VALUES ('D', 3);

            $ mysql-connect name=mysql url=mysql://root@mysql password={MySql.DEFAULT_ROOT_PASSWORD}
            $ mysql-execute name=mysql
            USE public;
            INSERT INTO mysql_source_table VALUES ('D', 3);

            $ sql-server-connect name=sql-server
            server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

            $ sql-server-execute name=sql-server
            USE test;
            INSERT INTO sql_server_source_table VALUES ('D', 3);

            > SELECT * FROM kafka_source_tbl
            key1A key1B value1A value1B
            key2A key2B value2A value2B
            key3A key3B value3A value3B
            key4A key4B value4A value4B
            > SELECT * FROM postgres_source_table
            A 0
            B 1
            C 2
            D 3
            > SELECT * FROM mysql_source_table;
            A 0
            B 1
            C 2
            D 3
            > SELECT * FROM sql_server_source_table;
            A 0
            B 1
            C 2
            D 3
            > SELECT (before).a, (before).b, (after).a, (after).b FROM kafka_sink_source_tbl
            <null> <null> 1 2
            <null> <null> 3 4
            <null> <null> 5 6
            <null> <null> 7 8
            > SELECT * FROM webhook_source
            AAA
            CCC
            EEE

            $ set-max-tries max-tries=1
            $ set-regex match=\\d{{13,20}} replacement=<TIMESTAMP>
            > BEGIN
            > DECLARE c CURSOR FOR SUBSCRIBE (SELECT a FROM t);
            > FETCH ALL c WITH (timeout='5s');
            <TIMESTAMP> 1 1
            <TIMESTAMP> 1 3
            <TIMESTAMP> 1 5
            <TIMESTAMP> 1 7
            > COMMIT
            """))


def workflow_stuck_collection(c: Composition) -> None:
    """Verify that stuck collections don't hold up a 0dt deployment."""

    c.down(destroy_volumes=True)

    c.up("mz_old")

    c.sql(
        "ALTER SYSTEM SET with_0dt_caught_up_check_cutoff = '10s'",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    c.sql(
        """
        CREATE CLUSTER paused SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
        CREATE CLUSTER test SIZE 'scale=1,workers=1';

        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv IN CLUSTER paused AS SELECT * FROM t;
        CREATE INDEX idx IN CLUSTER test ON mv (a);
        """,
        service="mz_old",
    )

    c.up("mz_new")
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


def workflow_unreadable_input_drags_as_of(c: Composition) -> None:
    """Verify that an input without readable data doesn't drag index as-ofs back.

    `mv` never ran, like a builtin MV replaced in an upgrade. `v_idx` can't hydrate before `mv`
    advances, so it must not drag its input `t_idx` back to the since `mv` holds on `t`.
    """
    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        """
        CREATE CLUSTER paused SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
        CREATE CLUSTER test SIZE 'scale=1,workers=1';
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv IN CLUSTER paused AS SELECT * FROM t;
        CREATE INDEX t_idx IN CLUSTER test ON t (a);
        CREATE VIEW v AS SELECT a FROM t JOIN mv USING (a);
        CREATE INDEX v_idx IN CLUSTER test ON v (a);
        """,
        service="mz_old",
    )
    # Ages the since `mv` holds on `t`, which is what `t_idx` would get dragged back to.
    time.sleep(30)

    started = time.time()
    c.up("mz_new")
    as_ofs = []
    for _ in range(60):
        logs = c.invoke("logs", "mz_new", capture=True).stdout
        as_ofs = re.findall(r"dataflow name=\S+\.t_idx .* as_of=\[(\d+)\]", logs)
        if as_ofs:
            break
        time.sleep(1)
    assert as_ofs, "no `creating dataflow` log line for t_idx on mz_new"
    lag = started - int(as_ofs[-1]) / 1000
    assert lag < 15, f"t_idx starts {lag:.0f}s in the past on the read-only deployment"


def workflow_caught_up_stability(c: Composition) -> None:
    """Verify the 0dt caught-up stability gate end-to-end.

    With a non-trivial stability period, a healthy deployment must still reach
    ReadyToPromote (the gate does not deadlock healthy clusters) and can be
    promoted to leader. The gate's reset-on-unhealthy behavior is hard to
    reproduce deterministically here, so it is covered by adapter unit tests
    that drive synthetic replica-health transitions directly.
    """

    c.down(destroy_volumes=True)

    c.up("mz_old")

    # Require clusters to stay caught-up and healthy for a while before we cut
    # over. mz_new reads this from the shared catalog.
    c.sql(
        "ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '20s'",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    c.sql(
        """
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv AS SELECT * FROM t;
        CREATE INDEX mv_idx ON mv (a);
        INSERT INTO t VALUES (1), (2), (3);
        """,
        service="mz_old",
    )

    c.up("mz_new")
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


def _leader_status(c: Composition, mz_service: str) -> str:
    """Reads the current leader-promotion status of *mz_service*."""
    return json.loads(
        c.exec(
            mz_service,
            "curl",
            "-s",
            "localhost:6878/api/leader/status",
            capture=True,
            silent=True,
        ).stdout
    )["status"]


def workflow_caught_up_stability_crash_loop(c: Composition) -> None:
    """Verify the stability gate blocks cutover while a replica crash-loops.

    A cluster with two replicas hosts a materialized view. One of mz_new's
    replicas is repeatedly killed while the other stays healthy, so the cluster
    keeps hydrating and counts as caught-up. Because it is caught-up, a
    point-in-time check would see it ready and cut over into the crashing
    replica. The stability gate must refuse while any replica is unhealthy, and
    report ready only once the killed replica recovers and stays healthy for the
    stability period.
    """

    c.down(destroy_volumes=True)

    c.up("mz_old")

    c.sql(
        "ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '15s'",
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    c.sql(
        """
        CREATE CLUSTER crashy SIZE 'scale=1,workers=1', REPLICATION FACTOR 2;
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv IN CLUSTER crashy AS SELECT * FROM t;
        CREATE INDEX mv_idx IN CLUSTER crashy ON mv (a);
        INSERT INTO t VALUES (1), (2), (3);
        """,
        service="mz_old",
    )

    # Target a single replica of `crashy` so the cluster stays caught-up on the
    # other one. Replica IDs come from the shared catalog, so they match across
    # generations. We kill the matching child process inside mz_new's container.
    replica_id = c.sql_query(
        "SELECT r.id FROM mz_cluster_replicas r JOIN mz_clusters c ON c.id = r.cluster_id "
        "WHERE c.name = 'crashy' ORDER BY r.name LIMIT 1",
        service="mz_old",
    )[0][0]

    c.up("mz_new")

    # SIGKILL the replica's clusterd repeatedly. The process orchestrator
    # relaunches it ~5s later, producing Online/Offline flapping. SIGKILL is not
    # classified as a crash, so it's safe with the default propagate_crashes.
    crash_until = time.time() + 60

    def crash_loop() -> None:
        while time.time() < crash_until:
            c.exec(
                "mz_new",
                "bash",
                "-c",
                f"ps aux | grep -v grep | grep -w 'replica_id={replica_id}' "
                f"| awk '{{print $2}}' | xargs -r kill -9 || true",
            )
            time.sleep(3)

    crasher = Thread(target=crash_loop)
    crasher.start()
    try:
        # While a replica is crash-looping, mz_new must never report ready. The
        # surviving replica hydrates the tiny view within seconds, so the cluster
        # is caught-up almost immediately. Without the gate, mz_new would promote
        # within a check interval. The status endpoint may not answer in the
        # first moments after boot, so we only assert once we read a status.
        deadline = time.time() + 45
        while time.time() < deadline:
            try:
                status = _leader_status(c, "mz_new")
            except Exception:
                time.sleep(2)
                continue
            assert (
                status == DeploymentStatus.INITIALIZING.value
            ), f"mz_new reached status {status} while a replica was crash-looping"
            time.sleep(2)
    finally:
        crasher.join()

    # The replica recovers. After the stability period mz_new becomes ready.
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


def _pids(c: Composition, mz_service: str, command: str) -> set[str]:
    """Returns the PIDs of processes named *command* in *mz_service*."""
    return set(
        c.exec(
            mz_service,
            "bash",
            "-c",
            f"ps -eo pid=,comm= | awk '$2 == \"{command}\" {{ print $1 }}'",
            capture=True,
            silent=True,
        ).stdout.split()
    )


def workflow_caught_up_stability_survives_restart(c: Composition) -> None:
    """A follower restart preserves progress and a new replica gets an age cap."""
    period = 120
    ddl_after = 60

    c.down(destroy_volumes=True)
    c.up("mz_old")

    # Poll for DDL every second, so the restart comes right after the DDL and
    # not at the end of the period.
    c.sql(
        f"""
        ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '{period}s';
        ALTER SYSTEM SET with_0dt_deployment_ddl_check_interval = '1s';
        """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    c.sql(
        """
        CREATE CLUSTER stable SIZE 'scale=1,workers=1';
        CREATE TABLE t (a int);
        CREATE MATERIALIZED VIEW mv IN CLUSTER stable AS SELECT * FROM t;
        CREATE INDEX mv_idx IN CLUSTER stable ON mv (a);
        INSERT INTO t VALUES (1), (2), (3);
        """,
        service="mz_old",
    )

    c.up("mz_new")
    time.sleep(ddl_after)

    def stable_hydration_times() -> list:
        with c.sql_cursor(service="mz_new", reuse_connection=False) as cursor:
            cursor.execute("SET cluster = stable")
            cursor.execute("SET cluster_replica = r1")
            cursor.execute("SET transaction_isolation = serializable")
            cursor.execute(
                "SELECT export_id, worker_id, hydrated_at "
                "FROM mz_introspection.mz_compute_hydration_times_per_worker "
                "WHERE export_id IN (SELECT id FROM mz_indexes WHERE name = 'mv_idx' "
                "UNION ALL SELECT id FROM mz_materialized_views WHERE name = 'mv') "
                "ORDER BY export_id, worker_id"
            )
            return cursor.fetchall()

    hydration_before = stable_hydration_times()
    assert len(hydration_before) == 2 and all(
        row[2] is not None for row in hydration_before
    )
    environmentd = _pids(c, "mz_new", "environmentd")
    replicas = _pids(c, "mz_new", "clusterd")

    created = time.time()
    c.sql("CREATE CLUSTER young SIZE 'scale=1,workers=1'", service="mz_old")
    young_replica = c.sql_query(
        "SELECT r.id FROM mz_cluster_replicas r JOIN mz_clusters c ON c.id = r.cluster_id "
        "WHERE c.name = 'young'",
        service="mz_old",
    )[0][0]

    # Rule out the leader-unhydrated exemption as the reason for early readiness.
    deadline = time.time() + 30
    while not c.sql_query(
        "SELECT count(*) > 0 AND bool_and(time_ns IS NOT NULL) "
        "FROM mz_internal.mz_compute_hydration_times "
        f"WHERE replica_id = '{young_replica}' AND object_id NOT LIKE 't%'",
        service="mz_old",
    )[0][0]:
        assert time.time() < deadline, "young leader replica did not hydrate"
        time.sleep(0.5)

    deadline = time.time() + 60
    while True:
        pids = _pids(c, "mz_new", "environmentd")
        if pids and pids != environmentd:
            break
        assert time.time() < deadline, "the DDL did not restart mz_new"
        time.sleep(0.5)
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    ready_after = time.time() - created

    assert (
        stable_hydration_times() == hydration_before
    ), "stable dataflow rehydrated across the follower restart"

    incoming_replicas = _pids(c, "mz_new", "clusterd")
    assert (
        replicas < incoming_replicas
    ), "existing replicas restarted or the new replica never started"
    assert (
        ready_after < period
    ), f"mz_new became ready {ready_after:.0f}s after replica creation, so a replica waited a full new period"

    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


def _leader_with_hydration_flags() -> Materialized:
    return Materialized(
        name="mz_old",
        sanity_restart=False,
        deploy_generation=0,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        external_metadata_store=True,
        default_replication_factor=2,
        environment_extra=[
            "MZ_LAUNCHDARKLY_SDK_KEY=sdk-mock-key",
            "MZ_LAUNCHDARKLY_BASE_URI=http://hydration-flags:8080",
            "MZ_LAUNCHDARKLY_KEY_MAP=compute_hydration_concurrency=hydration-concurrency",
            "MZ_CONFIG_SYNC_LOOP_INTERVAL=1s",
        ],
    )


def workflow_caught_up_leader_unhydrated_collection(c: Composition) -> None:
    c.down(destroy_volumes=True)
    c.up("hydration-flags")
    with c.override(_leader_with_hydration_flags()):
        c.up("mz_old")
        c.sql(
            "ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '10s'",
            service="mz_old",
            port=6877,
            user="mz_system",
        )
        c.sql(
            """
            CREATE CLUSTER waiting REPLICAS (
                r1 (SIZE 'scale=1,workers=1'), r2 (SIZE 'scale=1,workers=1')
            );
            CREATE TABLE waiting_input (a int);
            INSERT INTO waiting_input VALUES (1);
            """,
            service="mz_old",
        )
        deadline = time.time() + 120
        while not c.sql_query(
            "SELECT count(*) = 2 FROM mz_internal.mz_replica_system_parameters p "
            "JOIN mz_cluster_replicas r ON r.id = p.replica_id "
            "JOIN mz_clusters c ON c.id = r.cluster_id "
            "WHERE c.name = 'waiting' AND p.name = 'compute_hydration_concurrency' AND p.value = '0'",
            service="mz_old",
        )[0][0]:
            assert (
                time.time() < deadline
            ), "replica hydration overrides were not applied"
            time.sleep(0.5)
        c.sql(
            "CREATE INDEX waiting_idx IN CLUSTER waiting ON waiting_input (a)",
            service="mz_old",
        )
        index_id = c.sql_query(
            "SELECT id FROM mz_indexes WHERE name = 'waiting_idx'", service="mz_old"
        )[0][0]
        deadline = time.time() + 120
        while not c.sql_query(
            "SELECT count(*) = 2 AND bool_and(time_ns IS NULL) "
            "FROM mz_internal.mz_compute_hydration_times "
            f"WHERE object_id = '{index_id}'",
            service="mz_old",
        )[0][0]:
            assert (
                time.time() < deadline
            ), "leader did not report both replicas unhydrated"
            time.sleep(0.5)

        c.up("mz_new")
        c.await_mz_deployment_status(
            DeploymentStatus.READY_TO_PROMOTE, "mz_new", timeout=120
        )
        with c.sql_cursor(service="mz_new", reuse_connection=False) as cursor:
            cursor.execute("SET cluster = waiting")
            cursor.execute("SET cluster_replica = r1")
            cursor.execute("SET transaction_isolation = serializable")
            cursor.execute(
                (
                    "SELECT hydrated_at FROM mz_introspection.mz_compute_hydration_times_per_worker "
                    f"WHERE export_id = '{index_id}'"
                ).encode()
            )
            rows = cursor.fetchall()
        assert rows and all(
            row[0] is None for row in rows
        ), "incoming index unexpectedly hydrated"


def workflow_caught_up_leader_unhydrated_replica(c: Composition) -> None:
    c.down(destroy_volumes=True)
    c.up("hydration-flags")
    with c.override(_leader_with_hydration_flags()):
        c.up("mz_old")
        c.sql(
            "ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '10s'",
            service="mz_old",
            port=6877,
            user="mz_system",
        )
        c.sql(
            """
            CREATE CLUSTER mixed REPLICAS (
                r1 (SIZE 'scale=1,workers=1'), r2 (SIZE 'scale=1,workers=1')
            );
            CREATE TABLE mixed_input (a int);
            INSERT INTO mixed_input VALUES (1);
            """,
            service="mz_old",
        )
        deadline = time.time() + 120
        while not c.sql_query(
            "SELECT count(*) = 1 FROM mz_internal.mz_replica_system_parameters p "
            "JOIN mz_cluster_replicas r ON r.id = p.replica_id "
            "JOIN mz_clusters c ON c.id = r.cluster_id "
            "WHERE c.name = 'mixed' AND r.name = 'r2' "
            "AND p.name = 'compute_hydration_concurrency' AND p.value = '0'",
            service="mz_old",
        )[0][0]:
            assert time.time() < deadline, "replica hydration override was not applied"
            time.sleep(0.5)
        c.sql(
            "CREATE INDEX mixed_idx IN CLUSTER mixed ON mixed_input (a)",
            service="mz_old",
        )
        index_id = c.sql_query(
            "SELECT id FROM mz_indexes WHERE name = 'mixed_idx'", service="mz_old"
        )[0][0]
        deadline = time.time() + 120
        while c.sql_query(
            "SELECT r.name, h.time_ns IS NULL FROM mz_internal.mz_compute_hydration_times h "
            "JOIN mz_cluster_replicas r ON r.id = h.replica_id "
            f"WHERE h.object_id = '{index_id}' ORDER BY r.name",
            service="mz_old",
        ) != [("r1", False), ("r2", True)]:
            assert time.time() < deadline, "leader did not report mixed hydration"
            time.sleep(0.5)

        c.up("mz_new")
        c.await_mz_deployment_status(
            DeploymentStatus.READY_TO_PROMOTE, "mz_new", timeout=120
        )
        # A hydrated r1 vetoes the collection waiver. Readiness with this
        # unhydrated r2 therefore requires the separate replica exemption.
        with c.sql_cursor(service="mz_new", reuse_connection=False) as cursor:
            cursor.execute("SET cluster = mixed")
            cursor.execute("SET cluster_replica = r2")
            cursor.execute("SET transaction_isolation = serializable")
            cursor.execute(
                (
                    "SELECT hydrated_at FROM mz_introspection.mz_compute_hydration_times_per_worker "
                    f"WHERE export_id = '{index_id}'"
                ).encode()
            )
            rows = cursor.fetchall()
        assert rows and all(
            row[0] is None for row in rows
        ), "incoming r2 unexpectedly hydrated"


def workflow_caught_up_stability_without_dataflows(c: Composition) -> None:
    """Verify the stability gate does not wait on hydration no replica reports.

    A materialized view past its last refresh has a sealed shard, so mz_new
    never runs a dataflow for it. A materialized view pinned to one replica
    runs only there. Neither may keep any replica of the cluster from counting
    as hydrated.
    """
    c.down(destroy_volumes=True)
    c.up("mz_old")

    c.sql(
        """
        ALTER SYSTEM SET with_0dt_caught_up_check_stability_period = '0s';
        ALTER SYSTEM SET enable_replica_targeted_materialized_views = true;
        """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    c.sql(
        """
        CREATE CLUSTER pinned REPLICAS (
            r1 (SIZE 'scale=1,workers=1'), r2 (SIZE 'scale=1,workers=1')
        );
        CREATE TABLE t (a int);
        INSERT INTO t VALUES (1), (2), (3);
        CREATE MATERIALIZED VIEW sealed IN CLUSTER pinned
            WITH (REFRESH AT mz_now()::string::int8) AS SELECT * FROM t;
        CREATE MATERIALIZED VIEW on_r1 IN CLUSTER pinned REPLICA r1
            AS SELECT count(*) FROM t;
        """,
        service="mz_old",
    )

    # Wait for the refresh to seal `sealed`, so mz_new starts with an empty
    # as_of for it.
    for _ in range(120):
        sealed = c.sql_query(
            """
            SELECT f.write_frontier IS NULL
            FROM mz_internal.mz_frontiers f
            JOIN mz_materialized_views mv ON f.object_id = mv.id
            WHERE mv.name = 'sealed'
            """,
            service="mz_old",
        )
        if sealed and sealed[0][0]:
            break
        time.sleep(1)
    else:
        raise RuntimeError("materialized view `sealed` never sealed its shard")

    c.up("mz_new")
    c.await_mz_deployment_status(
        DeploymentStatus.READY_TO_PROMOTE, "mz_new", timeout=300
    )
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


def workflow_caught_up_leader_stopped_past_cutoff(c: Composition) -> None:
    """Verify promotion after the leader was stopped for longer than the cutoff.

    This is the shape of re-enabling a suspended environment: no leader runs
    during the rollout, and its last frontiers are older than
    `with_0dt_caught_up_check_cutoff`, so the caught-up check ignores every
    compute collection. A replica with only ignored exports has no hydration
    left to report and must not hold up promotion.

    A zero cutoff puts every frozen leader frontier behind 'now' by the first
    check, which stands in for a leader stopped longer than the real cutoff
    without waiting on the wall clock.
    """
    c.down(destroy_volumes=True)
    c.up("mz_old")

    c.sql(
        "ALTER SYSTEM SET with_0dt_caught_up_check_cutoff = '0s'",
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    c.sql(
        """
        CREATE TABLE t (a int);
        INSERT INTO t VALUES (1), (2), (3);
        CREATE MATERIALIZED VIEW mv AS SELECT count(*) AS n FROM t;
        CREATE INDEX mv_idx ON mv (n);
        """,
        service="mz_old",
    )

    # The leader must record a frontier for each new collection on every
    # replica before it stops. A collection without one is compared against the
    # leader's clock instead, with no cutoff, so it would not take the
    # ignored-past-cutoff path this test covers.
    for _ in range(120):
        recorded = c.sql_query(
            """
            SELECT count(*) = 2 * (
                SELECT count(*) FROM mz_cluster_replicas r
                JOIN mz_clusters c ON c.id = r.cluster_id
                WHERE c.name = 'quickstart'
            )
            FROM mz_cluster_replica_frontiers f
            JOIN mz_objects o ON o.id = f.object_id
            WHERE o.name IN ('mv', 'mv_idx') AND f.write_frontier > 0::mz_timestamp
            """,
            service="mz_old",
        )
        if recorded[0][0]:
            break
        time.sleep(1)
    else:
        raise RuntimeError("leader never recorded frontiers for mv and mv_idx")

    c.kill("mz_old")

    c.up("mz_new")
    c.await_mz_deployment_status(
        DeploymentStatus.READY_TO_PROMOTE, "mz_new", timeout=300
    )
    c.promote_mz("mz_new", retire_mz_service=None)
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)
    assert c.sql_query("SELECT n FROM mv", service="mz_new") == [(3,)]


def workflow_ddl_detection_with_id_pool(c: Composition) -> None:
    """Verify that DDL detection works correctly with batch-allocated user IDs.

    When IdPool batch-allocates IDs, the allocator counter jumps ahead by
    the batch size, but items are created with IDs from the pool that are
    far below the counter. DDL detection must use the max existing item ID,
    not the allocator counter, to correctly detect new objects.
    """
    c.down(destroy_volumes=True)
    c.up(
        "mz_old",
    )

    # Use a small pool batch size so we can trigger pool refills predictably.
    c.sql(
        """
        ALTER SYSTEM SET user_id_pool_batch_size = 5;
        ALTER SYSTEM SET cluster = quickstart;
        """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    # Create initial objects to trigger pool allocation. The allocator counter
    # will jump ahead by the batch size (5), but only a few IDs will be used.
    c.sql(
        """
        CREATE TABLE pool_t1 (a INT);
        CREATE TABLE pool_t2 (a INT);
        INSERT INTO pool_t1 VALUES (1);
        INSERT INTO pool_t2 VALUES (2);
        """,
        service="mz_old",
    )

    # Start mz_new in read-only mode (deploy_generation=1).
    c.up("mz_new")

    # Wait briefly for mz_new to boot and take its initial snapshot of IDs.
    time.sleep(5)

    # Create MORE objects on mz_old from the pool. These IDs will be below
    # the allocator counter. Without the fix, mz_new would miss these objects
    # because their IDs are below the initial_next_user_item_id derived from
    # the allocator counter.
    c.sql(
        """
        CREATE TABLE pool_t3 (a INT);
        CREATE TABLE pool_t4 (a INT);
        CREATE MATERIALIZED VIEW pool_mv AS SELECT sum(a) FROM pool_t1;
        INSERT INTO pool_t3 VALUES (3);
        INSERT INTO pool_t4 VALUES (4);
        """,
        service="mz_old",
    )

    # mz_new should detect the DDL changes (new tables/view created after it
    # booted) and restart in read-only mode, eventually reaching READY_TO_PROMOTE.
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")

    # Promote mz_new to leader.
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")

    # Verify ALL objects are visible on mz_new, including those created
    # after mz_new initially booted.
    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_new:6875",
            materialize_url_internal="postgres://materialize@mz_new:6877",
            mz_service="mz_new",
            materialize_params={"cluster": "quickstart"},
            no_reset=True,
            seed=1,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up(Service("testdrive", idle=True))
        c.testdrive(dedent("""
            > SET TRANSACTION_ISOLATION TO 'SERIALIZABLE';
            > SELECT * FROM pool_t1;
            1
            > SELECT * FROM pool_t2;
            2
            > SELECT * FROM pool_t3;
            3
            > SELECT * FROM pool_t4;
            4
            > SELECT * FROM pool_mv;
            1
            """))


def workflow_ddl_detection_drops(c: Composition) -> None:
    """Drop-only DDL must restart the follower and release dropped replicas."""
    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        "ALTER SYSTEM SET with_0dt_deployment_ddl_check_interval = '1s'",
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    c.sql(
        """
        CREATE TABLE dropped_table (a int);
        CREATE CLUSTER dropped_replica REPLICAS (r1 (SIZE 'scale=1,workers=1'));
        """,
        service="mz_old",
    )
    replica_id = c.sql_query(
        "SELECT r.id FROM mz_cluster_replicas r JOIN mz_clusters c ON c.id = r.cluster_id "
        "WHERE c.name = 'dropped_replica' AND r.name = 'r1'",
        service="mz_old",
    )[0][0]

    def replica_process_exists() -> bool:
        return bool(
            c.exec(
                "mz_new",
                "bash",
                "-c",
                f"ps aux | grep -v grep | grep -w 'replica_id={replica_id}' || true",
                capture=True,
            ).stdout.strip()
        )

    # Keep DDL polling active regardless of how quickly the follower catches up.
    with c.override(
        Materialized(
            name="mz_new",
            sanity_restart=False,
            deploy_generation=1,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
            restart="on-failure",
            external_metadata_store=True,
            environment_extra=["FAILPOINTS=0dt_caught_up_check=return"],
            default_replication_factor=2,
        )
    ):
        c.up("mz_new")
        for statement, reason in [
            ("DROP TABLE dropped_table", "Dropped objects:"),
            ("DROP CLUSTER REPLICA dropped_replica.r1", "Dropped replicas:"),
        ]:
            # Wait for the follower to finish its current boot before dropping.
            # A fresh connection each attempt, because the cached one died with
            # the previous boot.
            deadline = time.time() + 120
            while True:
                try:
                    c.sql("SELECT 1", service="mz_new", reuse_connection=False)
                    break
                except (OperationalError, CommandFailureCausedUIError):
                    if time.time() > deadline:
                        raise
                    time.sleep(0.5)
            logs = c.invoke("logs", "mz_new", capture=True).stdout
            boots = logs.count("waiting for deployment to be caught up")
            assert _leader_status(c, "mz_new") == DeploymentStatus.INITIALIZING.value
            assert replica_process_exists(), "follower never started the replica"
            c.sql(statement, service="mz_old")
            deadline = time.time() + 120
            while time.time() < deadline:
                logs = c.invoke("logs", "mz_new", capture=True).stdout
                if (
                    reason in logs
                    and logs.count("waiting for deployment to be caught up") > boots
                ):
                    break
                time.sleep(0.5)
            else:
                raise AssertionError(f"follower did not restart after {statement}")
            c.up("mz_new")
            if reason == "Dropped replicas:":
                deadline = time.time() + 120
                while replica_process_exists():
                    if time.time() > deadline:
                        raise AssertionError("follower retained the dropped replica")
                    time.sleep(0.5)


def workflow_ddl_detection_ephemeral_items(c: Composition) -> None:
    """Verify that temporary items do not count as reactable DDL in preflight.

    Temporary items are durable catalog items tagged with their owning
    session's UUID and draw ids from the normal user-id allocator.
    Ensure that creation of them during 0dt preflight does not halt the
    read-only environment.
    """
    c.down(destroy_volumes=True)
    c.up("mz_old")

    PREFLIGHT_STARTED = "waiting for deployment to be caught up"

    def count_preflight_starts() -> int:
        """Count mz_new boots via the preflight start line in its log."""
        logs = c.invoke("logs", "mz_new", capture=True).stdout
        return sum(PREFLIGHT_STARTED in line for line in logs.splitlines())

    def await_preflight_start() -> None:
        deadline = time.time() + 120
        while time.time() < deadline:
            if count_preflight_starts() >= 1:
                return
            time.sleep(0.5)
        raise RuntimeError("timed out waiting for mz_new preflight to start")

    # The DDL check defaults to every 5 minutes plus once right before
    # ready-to-promote. Tighten it so the temporary items below sit through
    # many checks. Read at mz_new's boot from the catalog.
    c.sql(
        """
        ALTER SYSTEM SET with_0dt_deployment_ddl_check_interval = '1s';
        ALTER SYSTEM SET cluster = quickstart;
        """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )

    # Start mz_new in read-only mode (deploy_generation=1) and wait for it
    # to start the preflight process.
    c.up("mz_new")
    await_preflight_start()

    # A session on the leader creates the temporary items. The connection
    # stays open so the items stay durable.
    conn = c.sql_connection(service="mz_old")
    cur = conn.cursor()
    cur.execute("CREATE TEMPORARY TABLE temp_t (a int)")
    cur.execute("CREATE TEMPORARY VIEW temp_v AS SELECT * FROM temp_t")
    cur.execute("INSERT INTO temp_t VALUES (1)")

    # Prove the temporary items are durable catalog rows on the leader while
    # mz_new's checks tick
    ephemeral = c.sql_query(
        """SELECT count(*) FROM mz_internal.mz_catalog_raw
           WHERE data->>'kind' = 'Item'
             AND data->'value'->>'ephemeral_owner_session' IS NOT NULL""",
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    assert ephemeral == [(2,)], f"temporary items are not durable: {ephemeral}"

    # the temporary items must exist while mz_new is still checking for DDL
    # i.e. before it announces ready. if we're caught up before we've created
    # temporary items, fail loudly.
    deadline = time.time() + 120
    status = None
    while time.time() < deadline:
        try:
            status = _leader_status(c, "mz_new")
            break
        except Exception:
            time.sleep(1)
    assert (
        status == DeploymentStatus.INITIALIZING.value
    ), f"mz_new reached status {status} before the temporary items were created"

    # Sit through several 1s-interval DDL checks with the temporary items in
    # the catalog, then let mz_new run the final check on its way to
    # ready-to-promote. Assert we only see one preflight start throughout
    # promotion which means we never halted.
    time.sleep(5)
    assert (
        count_preflight_starts() == 1
    ), "mz_new rebooted with only temporary items created"
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    assert (
        count_preflight_starts() == 1
    ), "mz_new rebooted on the final DDL check with only temporary items created"

    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)

    # The takeover opened the catalog with write intent, which fences the old
    # leader (killing the session that owned the temporary items) and
    # reclaims every ephemeral item. Only mz_catalog_raw shows whether the
    # durable rows themselves are gone.
    ephemeral = c.sql_query(
        """SELECT count(*) FROM mz_internal.mz_catalog_raw
           WHERE data->>'kind' = 'Item'
             AND data->'value'->>'ephemeral_owner_session' IS NOT NULL""",
        service="mz_new",
        port=6877,
        user="mz_system",
    )
    assert ephemeral == [(0,)], f"ephemeral items survived promotion: {ephemeral}"

    # The old leader died with the session's socket; closing is bookkeeping.
    try:
        conn.close()
    except Exception:
        pass


def workflow_restarted_in_place_after_promotion(c: Composition) -> None:
    """A process restarted in place halts once its generation has been promoted.

    Booting writable instead would fence the promoted leader of its generation.
    """
    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql("CREATE TABLE t (a int); INSERT INTO t VALUES (1);", service="mz_old")

    c.up("mz_new")
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)

    c.up("mz_restarted_in_place", wait=False)
    deadline = time.time() + 300
    while c.is_running("mz_restarted_in_place"):
        assert time.time() < deadline, "mz_restarted_in_place did not halt"
        time.sleep(1)
    exit_code = c.invoke(
        "ps",
        "--all",
        "--format",
        "{{.ExitCode}}",
        "mz_restarted_in_place",
        capture=True,
        silent=True,
    ).stdout.strip()
    assert exit_code == "166", f"mz_restarted_in_place exited with {exit_code}"
    logs = c.invoke("logs", "mz_restarted_in_place", capture=True).stdout
    assert (
        "restarted in place, but deployment generation 1 has been promoted; halting"
        in logs
    ), "mz_restarted_in_place did not halt on the marker"

    c.sql("INSERT INTO t VALUES (2)", service="mz_new")
    assert c.sql_query("SELECT count(*) FROM t", service="mz_new")[0][0] == 2
    assert _leader_status(c, "mz_new") == DeploymentStatus.IS_LEADER.value


def _replica_ids_of_cluster(
    c: Composition, mz_service: str, cluster_id: str
) -> set[str]:
    """Returns the ids of the replica processes of *cluster_id* running in *mz_service*."""
    prefix = "--opentelemetry-resource=replica_id="
    ids = set()
    for line in c.exec(
        mz_service, "ps", "-eo", "args=", capture=True, silent=True
    ).stdout.splitlines():
        args = line.split()
        if f"--opentelemetry-resource=cluster_id={cluster_id}" in args:
            ids.update(
                arg.removeprefix(prefix) for arg in args if arg.startswith(prefix)
            )
    return ids


def workflow_system_replica_id_collision(c: Composition) -> None:
    """A system replica id the leader reuses leaves no orphaned replica behind.

    A controller resize names the leader's mz_catalog_server replica r2, so the
    read-only generation's catalog open creates r1 in memory with the next
    system replica id. The leader then gives that id to an mz_analytics replica,
    and the read-only generation reboots on DDL and gives its r1 a new id. Its
    process for the old id must go.
    """
    new_size = "scale=1,workers=1"
    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        f"""
        ALTER SYSTEM SET with_0dt_deployment_ddl_check_interval = '1s';
        ALTER CLUSTER mz_catalog_server SET (SIZE = '{new_size}');
        """,
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    deadline = time.time() + 120
    while True:
        replicas = c.sql_query(
            "SELECT r.name, r.size FROM mz_cluster_replicas r JOIN mz_clusters c ON c.id = r.cluster_id "
            "WHERE c.name = 'mz_catalog_server'",
            service="mz_old",
        )
        if [size for _name, size in replicas] == [new_size]:
            break
        assert time.time() < deadline, f"the resize did not finish: {replicas}"
        time.sleep(1)
    assert replicas[0][0] != "r1", "the controller named the resized replica r1"

    c.up("mz_new")
    deadline = time.time() + 120
    while not (ids := _replica_ids_of_cluster(c, "mz_new", "s2")):
        assert (
            time.time() < deadline
        ), "mz_new never started an mz_catalog_server replica"
        time.sleep(1)
    assert len(ids) == 1, ids
    (old_id,) = ids

    # The leader allocates the id the read-only generation holds in memory. Only
    # the cluster's owner can alter it, and the controller creates the replica on
    # its next tick.
    c.sql(
        "ALTER CLUSTER mz_analytics SET (REPLICATION FACTOR 1)",
        service="mz_old",
        port=6877,
        user="mz_analytics",
    )
    deadline = time.time() + 60
    while not (
        taken := c.sql_query(
            "SELECT r.id FROM mz_cluster_replicas r JOIN mz_clusters c ON c.id = r.cluster_id "
            "WHERE c.name = 'mz_analytics'",
            service="mz_old",
        )
    ):
        assert (
            time.time() < deadline
        ), "the leader never created an mz_analytics replica"
        time.sleep(1)
    assert taken == [
        (old_id,)
    ], f"leader took {taken}, read-only generation holds {old_id}"

    # The leader's new system replica does not make mz_new reboot, because its DDL
    # check compares user items and user replicas only. User DDL does. Only a
    # reboot gives mz_new's mz_catalog_server replica another id.
    c.sql("CREATE TABLE collision_trigger (a int)", service="mz_old")
    deadline = time.time() + 300
    while True:
        ids = _replica_ids_of_cluster(c, "mz_new", "s2")
        if len(ids) == 1 and old_id not in ids:
            break
        assert (
            time.time() < deadline
        ), f"mz_new runs {ids}, expected one id other than {old_id}"
        time.sleep(1)


def workflow_expression_cache_open_during_leader_writes(c: Composition) -> None:
    """Verify that mz_new opens the expression cache while mz_old keeps writing to it."""
    c.down(destroy_volumes=True)
    c.up("mz_old")
    c.sql(
        "ALTER SYSTEM SET enable_drop_in_use_index = true",
        service="mz_old",
        port=6877,
        user="mz_system",
    )
    # mv's cached plan imports t_idx, so dropping t_idx leaves a stale entry for mz_new's open.
    # Its 200 columns make the entry larger than persist inlines (persist_inline_writes_single_max_bytes),
    # so an open that removed it would write it to blob on every attempt.
    columns = ", ".join(f"a + {i} AS c{i}" for i in range(200))
    c.sql(
        f"""
        CREATE TABLE t (a int);
        CREATE INDEX t_idx ON t (a);
        CREATE MATERIALIZED VIEW mv AS SELECT {columns} FROM t;
        DROP INDEX t_idx;
        """,
        service="mz_old",
    )

    stop = Event()
    writes = [0]
    errors: list[Exception] = []

    def write_expression_cache() -> None:
        try:
            cursor = c.sql_cursor(service="mz_old")
            while not stop.is_set():
                # Replacing a view appends its invalidation to the expression cache shard, an empty
                # one for a temporary view, which advances the shard's upper. Temporary items do not
                # make mz_new restart for DDL.
                cursor.execute(b"CREATE OR REPLACE TEMPORARY VIEW churn AS SELECT 1")
                writes[0] += 1
        except Exception as e:
            errors.append(e)

    writer = Thread(target=write_expression_cache)
    writer.start()
    try:
        with c.override(
            Materialized(
                name="mz_new",
                sanity_restart=False,
                deploy_generation=1,
                system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
                restart="on-failure",
                external_metadata_store=True,
                default_replication_factor=2,
                # Slow blob writes, like S3 PUTs, widen the race for an open that writes: mz_old
                # advances the upper between mz_new reading it and mz_new's compare_and_append.
                environment_extra=["FAILPOINTS=fileblob_set_sync=sleep(500)"],
            )
        ):
            writes_before_boot = writes[0]
            c.up("mz_new", wait=False)
            deadline = time.time() + 180
            while True:
                try:
                    c.sql("SELECT 1", service="mz_new", reuse_connection=False)
                    break
                except (OperationalError, CommandFailureCausedUIError):
                    assert (
                        time.time() < deadline
                    ), "mz_new did not boot while mz_old was writing to the expression cache"
                    time.sleep(1)
            assert (
                writes[0] > writes_before_boot
            ), "mz_old did not write the expression cache during mz_new's boot"
            logs = c.invoke("logs", "mz_new", capture=True).stdout
            assert (
                "Unable to open expression cache" not in logs
            ), "mz_new panicked in a boot"
            assert re.search(
                r"reconciled the expression cache .*read_only=true.*removed_dropped_index_import=[1-9]",
                logs,
            ), "mz_new's read-only open did not see mv's stale entry"
    finally:
        stop.set()
        writer.join()
    assert not errors, f"the writer on mz_old failed: {errors}"
