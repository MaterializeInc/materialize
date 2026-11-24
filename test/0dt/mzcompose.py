# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Explicit deterministic tests for read-only mode and zero downtime deploys.
Deployments use the same version unless a workflow selects a compatible image.
"""

import json
import re
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from textwrap import dedent
from threading import Thread
from typing import Any

import psycopg
import pymysql
from psycopg.errors import OperationalError
from psycopg.sql import SQL, Identifier

from materialize import buildkite
from materialize.mzcompose import (
    DEFAULT_MZ_ENVIRONMENT_ID,
    get_default_system_parameters,
    sanitizer_enabled,
)
from materialize.mzcompose.composition import (
    Composition,
    Service,
    WorkflowArgumentParser,
)
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.materialized import (
    LEADER_STATUS_HEALTHCHECK,
    DeploymentStatus,
    Materialized,
)
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.mz import Mz
from materialize.mzcompose.services.postgres import Postgres
from materialize.mzcompose.services.pubsub import Pubsub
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


def native_mz(
    *,
    options: list[str] | None = None,
    depends_on: list[str] | None = None,
    **kwargs: Any,
) -> Materialized:
    # Every override replaces the whole service definition. Keep all generations
    # on the same relay, including compatible-version image overrides.
    return Materialized(
        options=[
            "--persist-pubsub-external",
            "--persist-pubsub-url=http://pubsub:6879",
            *(options or []),
        ],
        depends_on=["pubsub", *(depends_on or [])],
        **kwargs,
    )


SERVICES = [
    Pubsub(),
    MySql(),
    Postgres(),
    SqlServer(),
    Kafka(),
    SchemaRegistry(),
    Mz(app_password=""),
    native_mz(
        name="mz_old",
        sanity_restart=False,
        deploy_generation=0,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        external_metadata_store=True,
        default_replication_factor=2,
    ),
    native_mz(
        name="mz_new",
        sanity_restart=False,
        deploy_generation=1,
        system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
        restart="on-failure",
        external_metadata_store=True,
        default_replication_factor=2,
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
        if name == "default":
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
        > DROP INDEX t_idx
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


def workflow_subscribe_cursors(c: Composition) -> None:
    """Start and resume subscription cursors through both pgwire protocols."""
    c.down(destroy_volumes=True)
    with c.override(
        Testdrive(
            materialize_url="postgres://materialize@mz_old:6875",
            materialize_url_internal="postgres://materialize@mz_old:6877",
            mz_service="mz_old",
            no_reset=True,
            default_timeout=DEFAULT_TIMEOUT,
        )
    ):
        c.up("mz_old", Service("testdrive", idle=True))
        c.testdrive("> SELECT 1\n1\n")

    # Exercise the production binary's stacks, not the larger debug stacks in
    # the Rust TestHarness. Parameter-free prepare=False uses simple Query,
    # while prepare=True forces the extended protocol.
    for extended in (False, True):
        with (
            c.sql_connection(service="mz_old") as writer,
            c.sql_connection(
                service="mz_old", startup_params={"statement_timeout": "30s"}
            ) as subscriber,
        ):
            writer.execute("CREATE TABLE cursor_input (v int)")
            writer.execute("CREATE DEFAULT INDEX ON cursor_input")
            writer.execute("INSERT INTO cursor_input VALUES (1)")
            subscriber.execute("BEGIN", prepare=extended)
            subscriber.execute(
                "DECLARE probe CURSOR FOR SUBSCRIBE cursor_input", prepare=extended
            )

            def fetch(expected: int) -> None:
                deadline = time.monotonic() + 30
                while True:
                    rows = subscriber.execute(
                        "FETCH ALL probe WITH (timeout='1s')", prepare=extended
                    ).fetchall()
                    if rows:
                        assert [(diff, value) for _, diff, value in rows] == [
                            (1, expected)
                        ], rows
                        return
                    assert time.monotonic() < deadline, (extended, expected)

            fetch(1)
            writer.execute("INSERT INTO cursor_input VALUES (2)")
            fetch(2)
            subscriber.execute("CLOSE probe", prepare=extended)
            subscriber.execute("COMMIT", prepare=extended)
            writer.execute("DROP TABLE cursor_input")


def workflow_subscribe_execution_identity(c: Composition) -> None:
    """Colliding adapter-local subscriptions retain independent public progress."""
    c.down(destroy_volumes=True)
    c.up("mz_old")
    connections = []
    active: dict[str, dict[str, Any]] = {}

    def connect(service: str) -> Any:
        conn = c.sql_connection(
            service=service, startup_params={"statement_timeout": "30s"}
        )
        connections.append(conn)
        return conn

    def pump() -> None:
        # Normal FETCH keeps both transactions alive during allocator alignment
        # and asynchronous publication. Retain data consumed by these keepalives.
        for sub in active.values():
            rows = (
                sub["conn"].execute("FETCH ALL probe WITH (timeout='100ms')").fetchall()
            )
            for timestamp, progress, diff, value in rows:
                if not progress:
                    assert diff == 1 and value not in sub["seen"], rows
                    sub["seen"][value] = int(timestamp)

    def until(check: Callable[[], bool], label: str) -> None:
        deadline = time.monotonic() + 300
        while True:
            pump()
            if check():
                return
            assert time.monotonic() < deadline, label
            time.sleep(0.2)

    try:
        old_writer = connect("mz_old")
        old_writer.execute(
            "CREATE CLUSTER subscription_probe SIZE 'scale=1,workers=1', "
            "REPLICATION FACTOR 2"
        )
        for name in ("old", "new"):
            old_writer.execute(f"CREATE TABLE subscription_{name} (v int)")
            old_writer.execute(
                f"CREATE INDEX subscription_{name}_idx IN CLUSTER subscription_probe "
                f"ON subscription_{name} (v)"
            )
            old_writer.execute(f"INSERT INTO subscription_{name} VALUES (1)")
        c.up("mz_new", wait=False)
        c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
        observers = {service: connect(service) for service in ("mz_old", "mz_new")}
        writers = {"mz_old": old_writer, "mz_new": connect("mz_new")}
        imports = dict(old_writer.execute("""
            SELECT o.name, g.global_id FROM mz_catalog.mz_indexes o
            JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
            WHERE o.name IN ('subscription_old_idx', 'subscription_new_idx')
        """).fetchall())
        assert len(imports) == 2, imports

        def start(service: str) -> None:
            conn = connect(service)
            conn.execute("SET cluster = subscription_probe")
            # mz_session_id() identifies the adapter process, not this SQL
            # session. Resolve the session row using its wire connection ID.
            sessions = conn.execute(
                "SELECT id FROM mz_internal.mz_sessions "
                "WHERE connection_id = pg_backend_pid()"
            ).fetchall()
            assert len(sessions) == 1, sessions
            session = sessions[0][0]
            name = "old" if service == "mz_old" else "new"
            conn.execute("BEGIN")
            conn.execute(
                f"DECLARE probe CURSOR FOR SUBSCRIBE subscription_{name} WITH (PROGRESS)"
            )
            sub = {"conn": conn, "seen": {}, "session": session, "name": name}
            active[service] = sub

            def identified() -> bool:
                rows = (
                    observers[service]
                    .execute(
                        "SELECT id FROM mz_internal.mz_subscriptions WHERE session_id = %s",
                        (session,),
                    )
                    .fetchall()
                )
                if not rows:
                    return False
                assert len(rows) == 1, rows
                sid = rows[0][0]
                match = re.fullmatch(r"t(\d+)@a(\d+)", sid)
                assert match, sid
                sub.update(id=sid, local=int(match[1]), incarnation=match[2])
                return True

            until(identified, f"subscription not published: {service}, {session}")

        def stop(service: str, *, disconnect: bool = False) -> str:
            sub = active.pop(service)
            if not disconnect:
                sub["conn"].execute("CLOSE probe")
                sub["conn"].execute("COMMIT")
            sub["conn"].close()
            return sub["id"]

        def absent(sid: str, service: str, *, logs: bool = True) -> None:
            # A join through mz_subscriptions would hide orphaned rows.
            for observer in observers.values():
                for relation, column in (
                    ("mz_internal.mz_subscriptions", "id"),
                    ("mz_internal.mz_compute_dependencies", "object_id"),
                    ("mz_internal.mz_frontiers", "object_id"),
                    ("mz_catalog.mz_cluster_replica_frontiers", "object_id"),
                ):
                    until(
                        lambda: observer.execute(
                            SQL("SELECT count(*) FROM {} WHERE {} = %s").format(
                                Identifier(*relation.split(".")), Identifier(column)
                            ),
                            (sid,),
                        ).fetchone()
                        == (0,),
                        f"orphaned {relation}: {sid}",
                    )
            with c.sql_connection(
                service=service, user="mz_system", port=6877
            ) as system:
                for relation, column in (
                    ("mz_internal.mz_subscriptions_raw", "id"),
                    ("mz_internal.mz_subscription_frontiers_raw", "object_id"),
                ):
                    until(
                        lambda: system.execute(
                            SQL("SELECT count(*) FROM {} WHERE {} = %s").format(
                                Identifier(*relation.split(".")), Identifier(column)
                            ),
                            (sid,),
                        ).fetchone()
                        == (0,),
                        f"unreclaimed owner rows in {relation}: {sid}",
                    )
            if not logs:
                return
            observer = observers[service]
            observer.execute("SET cluster = subscription_probe")
            replicas = observer.execute("""
                SELECT r.name FROM mz_catalog.mz_cluster_replicas r
                JOIN mz_catalog.mz_clusters c ON c.id = r.cluster_id
                WHERE c.name = 'subscription_probe'
            """).fetchall()
            assert len(replicas) == 2, replicas
            observer.execute("SET auto_route_catalog_queries = false")
            try:
                for (replica,) in replicas:
                    observer.execute(
                        SQL("SET cluster_replica = {}").format(Identifier(replica))
                    )
                    for log in (
                        "exports",
                        "frontiers",
                        "import_frontiers",
                        "hydration_times",
                    ):
                        until(
                            lambda: observer.execute(
                                f"SELECT count(*) FROM mz_introspection.mz_compute_{log}_per_worker "
                                "WHERE export_id = %s",
                                (sid,),
                            ).fetchone()
                            == (0,),
                            f"orphaned {service}/{replica}/{log}: {sid}",
                        )
            finally:
                observer.execute("RESET cluster_replica")
                observer.execute("RESET auto_route_catalog_queries")

        start("mz_old")
        start("mz_new")
        attempts = []
        for _ in range(256):
            old, new = active["mz_old"], active["mz_new"]
            attempts.append((old["id"], new["id"]))
            if old["local"] == new["local"]:
                break
            lagging = "mz_old" if old["local"] < new["local"] else "mz_new"
            if lagging == "mz_old":
                # SELECT/SUBSCRIBE allocate IDs in pairs. Vary one adapter's
                # stride with a real, non-mutating single-index plan so the
                # two sequences need not remain in disjoint residue classes.
                old_writer.execute(
                    "EXPLAIN PHYSICAL PLAN FOR CREATE INDEX subscription_alignment "
                    "IN CLUSTER subscription_probe ON subscription_old (v + 1)"
                ).fetchall()
            stop(lagging)
            start(lagging)
        else:
            raise AssertionError(
                f"Could not align actual local subscription IDs: {attempts}"
            )
        assert old["id"] != new["id"] and old["incarnation"] != new["incarnation"]

        def progress(service: str, value: int) -> None:
            sub = active[service]
            sid = sub["id"]
            until(lambda: value in sub["seen"], f"missing {service} update {value}")
            timestamp = sub["seen"][value]
            dependency = imports[f"subscription_{sub['name']}_idx"]
            for observer in observers.values():

                def visible() -> bool:
                    rows = observer.execute(
                        """
                        SELECT s.session_id, d.dependency_id,
                               f.read_frontier::text::numeric, f.write_frontier::text::numeric
                        FROM mz_internal.mz_subscriptions s
                        JOIN mz_internal.mz_compute_dependencies d ON d.object_id = s.id
                        JOIN mz_internal.mz_frontiers f ON f.object_id = s.id
                        WHERE s.id = %s
                    """,
                        (sid,),
                    ).fetchall()
                    if not rows:
                        return False
                    assert len(rows) == 1, rows
                    session, dep, read, write = rows[0]
                    assert (session, dep) == (sub["session"], dependency), rows
                    return (
                        read is not None
                        and write is not None
                        and read >= timestamp
                        and write > timestamp
                    )

                until(visible, f"merged progress/join: {sid}, {timestamp}")

                def replicas_advanced() -> bool:
                    rows = observer.execute(
                        """
                        SELECT replica_id, write_frontier::text::numeric
                        FROM mz_catalog.mz_cluster_replica_frontiers WHERE object_id = %s
                    """,
                        (sid,),
                    ).fetchall()
                    assert len(rows) <= 2, rows
                    return len({rid for rid, _ in rows}) == 2 and all(
                        frontier is not None and frontier > timestamp
                        for _, frontier in rows
                    )

                until(replicas_advanced, f"per-replica progress: {sid}, {timestamp}")

            observer = observers[service]
            observer.execute("SET cluster = subscription_probe")
            observer.execute("SET auto_route_catalog_queries = false")
            replicas = observer.execute("""
                SELECT r.name FROM mz_catalog.mz_cluster_replicas r
                JOIN mz_catalog.mz_clusters c ON c.id = r.cluster_id
                WHERE c.name = 'subscription_probe'
            """).fetchall()
            assert len(replicas) == 2, replicas
            try:
                for (replica,) in replicas:
                    observer.execute(
                        SQL("SET cluster_replica = {}").format(Identifier(replica))
                    )

                    def logged() -> bool:
                        rows = observer.execute(
                            """
                            SELECT e.worker_id::int8, i.import_id, f.time::text::numeric, i.time::text::numeric,
                                   h.hydrated_at IS NOT NULL
                            FROM mz_introspection.mz_compute_exports_per_worker e
                            JOIN mz_introspection.mz_compute_frontiers_per_worker f
                              USING (export_id, worker_id)
                            JOIN mz_introspection.mz_compute_import_frontiers_per_worker i
                              USING (export_id, worker_id)
                            JOIN mz_introspection.mz_compute_hydration_times_per_worker h
                              USING (export_id, worker_id)
                            WHERE e.export_id = %s
                        """,
                            (sid,),
                        ).fetchall()
                        if not rows:
                            return False
                        assert len(rows) == 1 and rows[0][:2] == (0, dependency), rows
                        return (
                            rows[0][2] > timestamp
                            and rows[0][3] > timestamp
                            and rows[0][4]
                        )

                    until(logged, f"log joins/progress: {service}, {replica}, {sid}")
            finally:
                observer.execute("RESET cluster_replica")
                observer.execute("RESET auto_route_catalog_queries")

        for value in (1, 2):
            for service, writer in writers.items():
                if value != 1:
                    writer.execute(
                        f"INSERT INTO subscription_{active[service]['name']} VALUES ({value})"
                    )
                progress(service, value)

        # CLOSE must not remove the colliding predecessor's rows.
        removed = stop("mz_new")
        absent(removed, "mz_new")
        old_writer.execute("INSERT INTO subscription_old VALUES (3)")
        progress("mz_old", 3)
        start("mz_new")
        removed = stop("mz_new", disconnect=True)
        absent(removed, "mz_new")
        old_writer.execute("INSERT INTO subscription_old VALUES (4)")
        progress("mz_old", 4)

        # Candidate connections may restart. The predecessor remains the same
        # session and execution across promotion, not a recreated subscription.
        observers["mz_new"].close()
        writers["mz_new"].close()
        pump()
        c.promote_mz("mz_new", retire_mz_service=None)
        c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new")
        observers["mz_new"] = connect("mz_new")
        writers["mz_new"] = connect("mz_new")
        start("mz_new")
        writers["mz_new"].execute("INSERT INTO subscription_old VALUES (5)")
        old_writer.execute("INSERT INTO subscription_new VALUES (5)")
        progress("mz_old", 5)
        progress("mz_new", 5)
        removed = stop("mz_old", disconnect=True)
        absent(removed, "mz_old")
        writers["mz_new"].execute("INSERT INTO subscription_new VALUES (6)")
        progress("mz_new", 6)
        # Retire an execution with a live subscription, rather than relying on
        # normal session cleanup to make the retirement case vacuous.
        start("mz_old")
        progress("mz_old", 5)
        retiring = active.pop("mz_old")
        c.retire_mz_deployment("mz_new", 0, environment_id=DEFAULT_MZ_ENVIRONMENT_ID)
        try:
            retiring["conn"].execute("FETCH ALL probe WITH (timeout='1s')")
        except psycopg.Error as error:
            assert isinstance(error, OperationalError) or "has been retired" in str(
                error
            ), error
        else:
            raise AssertionError("retired subscription execution still serves FETCH")
        c.kill_fenced_mz("mz_old")
        observers.pop("mz_old").close()
        # Retired replicas cannot serve log queries. The surviving deployment
        # must reclaim durable owner rows and keep its own subscription intact.
        absent(retiring["id"], "mz_new", logs=False)
        writers["mz_new"].execute("INSERT INTO subscription_new VALUES (7)")
        progress("mz_new", 7)
        removed = stop("mz_new")
        absent(removed, "mz_new")
    finally:
        for conn in reversed(connections):
            conn.close()


def workflow_index_read_protection(
    c: Composition, parser: WorkflowArgumentParser
) -> None:
    """Follow shared index permissions in every candidate replica while both adapters write."""
    parser.add_argument(
        "--index-count",
        type=int,
        default=1,
        help="Stable live cohort including keep (default: 1), plus one live drop index",
    )
    parser.add_argument("--publication-interval-ms", type=int, default=1000)
    args = parser.parse_args()
    if args.index_count < 1 or args.publication_interval_ms < 1:
        parser.error("index count and publication interval must be positive")
    c.down(destroy_volumes=True)
    c.up("mz_old", Service("testdrive", idle=True))
    setup(c)

    def query(
        sql: str, service: str = "mz_old", replica: str | None = None
    ) -> list[tuple]:
        with c.sql_connection(
            service=service,
            port=6877,
            user="mz_system",
            startup_params={
                "statement_timeout": "5s",
                "cluster": "cluster",
                **({"cluster_replica": replica} if replica is not None else {}),
            },
        ) as conn:
            cursor = conn.execute(sql.encode())
            return cursor.fetchall() if cursor.description is not None else []

    query("ALTER SYSTEM SET enable_logical_compaction_window = true")
    query("ALTER SYSTEM SET enable_index_options = true")
    query(f"ALTER SYSTEM SET max_objects_per_schema = {args.index_count + 100}")
    query("ALTER SYSTEM SET unsafe_pause_catalog_read_protection_publication = true")
    unpublished_start = time.monotonic()
    c.testdrive(dedent("""
        > CREATE CLUSTER permission_suspended SIZE 'scale=1,workers=1', REPLICATION FACTOR 0;
        > CREATE TABLE permission_suspended_input (a int);
        > INSERT INTO permission_suspended_input VALUES (1);
        > CREATE TABLE permission_input (a int);
        > INSERT INTO permission_input VALUES (1);
        > CREATE VIEW permission_keep AS SELECT a + 1 AS a FROM permission_input;
        > CREATE VIEW permission_drop AS SELECT a + 2 AS a FROM permission_input;
        > CREATE INDEX permission_keep_idx ON permission_keep (a)
          WITH (RETAIN HISTORY = FOR '1s');
        > CREATE INDEX permission_drop_idx ON permission_drop (a)
          WITH (RETAIN HISTORY = FOR '1s');
        > CREATE INDEX permission_suspended_idx IN CLUSTER permission_suspended
          ON permission_suspended_input (a) WITH (RETAIN HISTORY = FOR '1s');
        > CREATE INDEX permission_bootstrap_drop_idx IN CLUSTER permission_suspended
          ON permission_suspended_input (a) WITH (RETAIN HISTORY = FOR '1s');
    """))
    extra_names = [f"permission_cohort_{i}_idx" for i in range(1, args.index_count)]
    if extra_names:
        c.testdrive(
            "\n".join(
                f"> CREATE INDEX {name} IN CLUSTER cluster ON permission_input (a) "
                "WITH (RETAIN HISTORY = FOR '1s');"
                for name in extra_names
            )
        )
    names = [
        "permission_keep_idx",
        "permission_drop_idx",
        "permission_suspended_idx",
        "permission_bootstrap_drop_idx",
        *extra_names,
    ]
    names_sql = ", ".join(f"'{name}'" for name in names)
    ids = dict(query(f"""
        SELECT o.name, g.global_id FROM mz_objects o
        JOIN mz_internal.mz_object_global_ids g ON g.id = o.id
        WHERE o.name IN ({names_sql})
    """))
    assert set(ids) == set(names), ids
    assert len(set(ids.values())) == len(names), ids
    stable_ids = [ids[name] for name in ["permission_keep_idx", *extra_names]]

    def catalog_bounds(service: str) -> dict:
        # Strict-serializable reads certify this adapter's catalog through the
        # query timestamp, so a returned bound has also been applied locally.
        # Avoid serializing the entire catalog just to observe these permissions.
        rows = query(
            """
            SELECT mz_internal.parse_catalog_id(data->'key'->'id'),
                   (data->'value'->>'frontier')::numeric
            FROM mz_internal.mz_catalog_shared
            WHERE data->>'kind' = 'CollectionCompactionBound'
            """,
            service,
        )
        bounds = {}
        for gid, frontier in rows:
            if gid in ids.values():
                assert gid not in bounds, (gid, rows)
                bounds[gid] = {"elements": [] if frontier is None else [int(frontier)]}
        return bounds

    def permission(bounds: dict, gid: str) -> int:
        elements = bounds[gid]["elements"]
        assert len(elements) == 1, (gid, bounds[gid])
        return elements[0]

    def await_bounds(
        targets: dict[str, int],
        service: str = "mz_new",
        *,
        deadline: float | None = None,
    ) -> None:
        if deadline is None:
            deadline = time.monotonic() + 300
        while True:
            bounds = catalog_bounds(service)
            if all(
                gid in bounds and permission(bounds, gid) >= target
                for gid, target in targets.items()
            ):
                return
            assert time.monotonic() < deadline, (service, targets, bounds)
            time.sleep(0.5)

    def assert_dropped(name: str) -> None:
        deadline = time.monotonic() + 300
        for service in ("mz_old", "mz_new"):
            while True:
                absent = query(
                    f"SELECT count(*) FROM mz_indexes WHERE name = '{name}'", service
                ) == [(0,)]
                if absent and ids[name] not in catalog_bounds(service):
                    break
                assert time.monotonic() < deadline, (service, name)
                time.sleep(0.5)

    def replicas(generation: int, cluster: str = "cluster") -> list[tuple]:
        return query(
            f"""
            SELECT mz_internal.parse_catalog_id(c.data->'key'->'id'),
                   c.data->'value'->>'name'
            FROM mz_internal.mz_catalog_shared c
            JOIN mz_clusters cl ON cl.id = mz_internal.parse_catalog_id(c.data->'value'->'cluster_id')
            WHERE c.data->>'kind' = 'ClusterReplica'
              AND COALESCE((c.data->'key'->>'deployment_generation')::uint8, 0) = {generation}
              AND cl.name = '{cluster}'
        """,
            "mz_new",
        )

    bounds = catalog_bounds("mz_old")
    birth = {gid: permission(bounds, gid) for gid in ids.values()}
    # Either ordering of bootstrap and DROP must work. Neither requires a frozen
    # catalog: candidate adapters and replicas follow subsequent committed DDL.
    c.up("mz_new", wait=False)
    query("DROP INDEX permission_bootstrap_drop_idx")
    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    assert_dropped("permission_bootstrap_drop_idx")
    surviving_birth = {
        gid: value
        for gid, value in birth.items()
        if gid != ids["permission_bootstrap_drop_idx"]
    }
    await_bounds(surviving_birth)
    assert time.monotonic() - unpublished_start < 300
    assert replicas(1, "permission_suspended") == []
    candidate_replicas = replicas(1)
    assert len(candidate_replicas) == 2, candidate_replicas
    replica_ids = {rid for rid, _ in candidate_replicas}
    assert len(replica_ids) == 2, candidate_replicas

    def observations(gids: list[str]) -> dict[tuple[str, str], tuple[int, int]]:
        gids_sql = ", ".join(f"'{gid}'" for gid in gids)
        rows = query(
            f"""
            SELECT o.object_id, o.replica_id,
                   o.read_frontier::text::numeric, o.write_frontier::text::numeric
            FROM mz_internal.mz_replica_frontier_observations o
            WHERE o.object_id IN ({gids_sql}) AND o.deployment_generation = 1
              AND o.read_known AND o.write_known
              AND o.read_frontier IS NOT NULL AND o.write_frontier IS NOT NULL
              AND EXISTS (
                  SELECT 1 FROM mz_internal.mz_catalog_shared c
                  WHERE c.data->>'kind' = 'ClientIncarnation'
                    AND (c.data->'key'->>'id')::uint8 = o.client_incarnation
                    AND COALESCE((c.data->'value'->>'deployment_generation')::uint8, 0) = o.deployment_generation
                    AND mz_internal.parse_catalog_id(c.data->'value'->'realization'->'Replica') = o.replica_id
              )
        """,
            "mz_new",
        )
        result = {(gid, rid): (int(read), int(write)) for gid, rid, read, write in rows}
        assert len(result) == len(rows), rows
        return result

    def expected_pairs(gids: list[str]) -> set[tuple[str, str]]:
        return {(gid, rid) for gid in gids for rid in replica_ids}

    def synchronize_pause() -> None:
        # An indexed read routed to each replica follows the certified post-pause
        # catalog before answering. Do this for both deployments before taking a cap.
        for generation, service in enumerate(("mz_old", "mz_new")):
            members = replicas(generation)
            assert len(members) == 2, members
            assert len({rid for rid, _ in members}) == 2, members
            for _, name in members:
                query("SELECT * FROM permission_keep", service, replica=name)
                plan = query(
                    "EXPLAIN SELECT * FROM permission_keep", service, replica=name
                )[0][0]
                assert "permission_keep_idx" in plan, plan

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
            > SET statement_timeout = '5s';
            > SET TRANSACTION_ISOLATION = 'SERIALIZABLE';
            > SELECT * FROM permission_keep;
            2
            > SELECT * FROM permission_drop;
            3
        """))
        initial_gids = stable_ids + [ids["permission_drop_idx"]]
        deadline = time.monotonic() + 300
        while True:
            observed = observations(initial_gids)
            if all(
                pair in observed and observed[pair][1] > birth[pair[0]]
                for pair in expected_pairs(initial_gids)
            ):
                break
            assert time.monotonic() < deadline, (initial_gids, observed)
            time.sleep(0.5)
        # Startup and grant acquisition must not advance paused permission, even
        # for RF0 indexes. Every installed candidate index must retain that history.
        for service in ("mz_old", "mz_new"):
            bounds = catalog_bounds(service)
            assert all(
                permission(bounds, gid) == initial
                for gid, initial in surviving_birth.items()
            ), (service, surviving_birth, bounds)
        assert all(
            observed[pair][0] <= birth[pair[0]] for pair in expected_pairs(initial_gids)
        ), (birth, observed)
        assert time.monotonic() - unpublished_start < 300
        query(
            "ALTER SYSTEM SET catalog_read_protection_publish_interval = "
            f"'{args.publication_interval_ms}ms'"
        )

        query(
            "ALTER SYSTEM SET unsafe_pause_catalog_read_protection_publication = false"
        )
        # Both adapters write. A peer DROP must not prevent permission delivery
        # to the stable cohort or leave the candidate's catalog frozen.
        for value in (2, 3):
            if value == 3:
                query("DROP INDEX permission_drop_idx")
                assert_dropped("permission_drop_idx")
            query(
                f"INSERT INTO permission_input VALUES ({value})",
                "mz_new" if value == 2 else "mz_old",
            )
            keep = ids["permission_keep_idx"]
            cohort = stable_ids + ([ids["permission_drop_idx"]] if value == 2 else [])
            bounds = catalog_bounds("mz_old")
            baseline = {gid: permission(bounds, gid) for gid in cohort}
            deadline = time.monotonic() + 300
            publication_start = time.monotonic()
            while True:
                writer_request_start = time.monotonic()
                bounds = catalog_bounds("mz_old")
                committed_observed = time.monotonic()
                targets = {gid: permission(bounds, gid) for gid in cohort}
                if all(targets[gid] > baseline[gid] for gid in cohort):
                    break
                assert time.monotonic() < deadline, (baseline, targets)
                time.sleep(0.5)
            committed = targets[keep]
            assert committed > 0
            # Capture one committed target set. Candidate adapter catch-up and
            # replica compaction are separate observations of that permission.
            await_bounds(targets, deadline=deadline)
            follower_requests = 0
            follower_request_seconds = 0.0
            while True:
                follower_request_start = time.monotonic()
                observed = observations(cohort)
                observed_count = sum(
                    all(
                        (gid, rid) in observed
                        and observed[(gid, rid)][0] >= targets[gid]
                        for rid in replica_ids
                    )
                    for gid in cohort
                )
                follower_observed = time.monotonic()
                follower_requests += 1
                follower_request_seconds += follower_observed - follower_request_start
                if observed_count == len(cohort):
                    break
                assert time.monotonic() < deadline, (
                    len(cohort),
                    observed_count,
                    targets,
                )
                time.sleep(0.5)
            c.testdrive(dedent(f"""
                > SET TRANSACTION_ISOLATION = 'SERIALIZABLE';
                > SELECT count(*), sum(a) FROM permission_keep;
                {value} {sum(range(2, value + 2))}
            """))
            print(
                json.dumps(
                    {
                        "workflow": "index-read-protection",
                        "publication_interval_ms": args.publication_interval_ms,
                        "index_count": args.index_count,
                        "initial_live_index_count": len(stable_ids) + 1,
                        "cohort_index_count": len(cohort),
                        "follower_observed_index_count": observed_count,
                        "observer": "certified permission reads on both adapters and generation-qualified current replica observations at 500ms",
                        "measurement_scope": "snapshot observation to all-complete read frontier observation, not isolated subscriber CPU or unobserved commit-to-poll latency",
                        "committed_permission": committed,
                        "writer_permission_observation_seconds": committed_observed
                        - publication_start,
                        "writer_observed_to_follower_frontier_seconds": follower_observed
                        - committed_observed,
                        "max_all_complete_observation_lag_seconds": follower_observed
                        - committed_observed,
                        "writer_snapshot_request_seconds": committed_observed
                        - writer_request_start,
                        "follower_frontier_request_count": follower_requests,
                        "follower_frontier_request_seconds": follower_request_seconds,
                        "follower_final_frontier_request_seconds": follower_observed
                        - follower_request_start,
                        "follower_read_check_seconds": time.monotonic()
                        - follower_observed,
                        "writer_index_dropped": value == 3,
                    },
                    sort_keys=True,
                )
            )
            await_bounds(targets)
            plan = query("EXPLAIN SELECT * FROM permission_keep", "mz_new")[0][0]
            assert "permission_keep_idx" in plan, plan

        query(
            "ALTER SYSTEM SET unsafe_pause_catalog_read_protection_publication = true"
        )
        synchronize_pause()
        capped_start = time.monotonic()
        query("SELECT 1")
        cap = permission(catalog_bounds("mz_old"), keep)
        await_bounds({keep: cap})
        assert permission(catalog_bounds("mz_new"), keep) == cap
        for value in (4, 5, 6):
            previous = observations([keep])
            assert expected_pairs([keep]) <= previous.keys(), previous
            query(f"INSERT INTO permission_input VALUES ({value})")
            deadline = time.monotonic() + 300
            while True:
                observed = observations([keep])
                if all(
                    pair in observed
                    and observed[pair][1] > max(previous[pair][1], cap + 1000)
                    for pair in expected_pairs([keep])
                ):
                    break
                assert time.monotonic() < deadline, (previous, observed, cap)
                time.sleep(0.5)
            assert all(observed[pair][0] <= cap for pair in expected_pairs([keep])), (
                observed,
                cap,
            )
            for service in ("mz_old", "mz_new"):
                assert permission(catalog_bounds(service), keep) == cap
            assert time.monotonic() - capped_start < 300

        query(
            "ALTER SYSTEM SET unsafe_pause_catalog_read_protection_publication = false"
        )
        deadline = time.monotonic() + 300
        await_bounds({keep: cap + 1}, "mz_old", deadline=deadline)
        await_bounds({keep: cap + 1}, deadline=deadline)
        while True:
            observed = observations([keep])
            if all(
                pair in observed and observed[pair][0] > cap
                for pair in expected_pairs([keep])
            ):
                break
            assert time.monotonic() < deadline, (observed, cap)
            time.sleep(0.5)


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

    # Start the original Materialized instance with the failpoint enabled.
    with c.override(
        Materialized(
            name="mz_old",
            sanity_restart=False,
            deploy_generation=0,
            system_parameter_defaults=SYSTEM_PARAMETER_DEFAULTS,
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


def workflow_builtin_schema_migrations_replacement(c: Composition) -> None:
    """
    Verify builtin schema migrations by shard replacement.
    """

    def get_persist_shard_id(item_id: str, service: str) -> str:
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

    mz_tables_shard_id = get_persist_shard_id(mz_tables_gid, "mz_old")
    mv_shard_id = get_persist_shard_id(mv_gid, "mz_old")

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
        new_mz_tables_shard_id = get_persist_shard_id(mz_tables_gid, "mz_new")
        new_mv_shard_id = get_persist_shard_id(mv_gid, "mz_new")
        assert new_mz_tables_shard_id != mz_tables_shard_id
        assert new_mv_shard_id == mv_shard_id

        reused, replaced = fetch_reconciliation_metrics(c, "mz_new")
        assert reused > 0
        assert (
            replaced == 0
        ), f"{replaced} dataflows have been replaced, expected all to be reused"


def workflow_builtin_schema_migrations_evolution(c: Composition) -> None:
    """
    Verify builtin schema migrations by schema evolution.
    """

    def get_persist_shard_id(item_id: str, service: str) -> str:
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

    mz_tables_shard_id = get_persist_shard_id(mz_tables_gid, "mz_old")
    mv_shard_id = get_persist_shard_id(mv_gid, "mz_old")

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
        new_mz_tables_shard_id = get_persist_shard_id(mz_tables_gid, "mz_new")
        new_mv_shard_id = get_persist_shard_id(mv_gid, "mz_new")
        assert new_mz_tables_shard_id == mz_tables_shard_id
        assert new_mv_shard_id == mv_shard_id

        reused, replaced = fetch_reconciliation_metrics(c, "mz_new")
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
        > DROP INDEX t_idx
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
    """Verify a DDL-triggered restart of mz_new keeps its stability progress.

    mz_new's replicas outlive the restart, and the stability gate reads their
    hydration times from the replicas, so the period keeps counting from the
    original hydration. Restarting the period would make mz_new ready no
    earlier than the restart plus a full period.
    """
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
    environmentd = _pids(c, "mz_new", "environmentd")
    replicas = _pids(c, "mz_new", "clusterd")

    # A table has no dataflow, so no replica gets a new export to hydrate.
    c.sql("CREATE TABLE unrelated (a int)", service="mz_old")

    deadline = time.time() + 60
    while True:
        pids = _pids(c, "mz_new", "environmentd")
        if pids and pids != environmentd:
            break
        assert time.time() < deadline, "the DDL did not restart mz_new"
        time.sleep(0.5)
    restarted = time.time()

    c.await_mz_deployment_status(DeploymentStatus.READY_TO_PROMOTE, "mz_new")
    ready_after = time.time() - restarted

    assert (
        _pids(c, "mz_new", "clusterd") == replicas
    ), "mz_new's replicas did not survive its restart"
    assert (
        ready_after < period
    ), f"mz_new became ready {ready_after:.0f}s after its restart, so the restart reset the stability period"

    c.promote_mz("mz_new", retire_mz_service="mz_old")
    c.await_mz_deployment_status(DeploymentStatus.IS_LEADER, "mz_new", sleep_time=None)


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
