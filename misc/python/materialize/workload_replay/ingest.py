# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Data ingestion functions for workload replay.
"""

from __future__ import annotations

import asyncio
import json
import random
import re
import threading
import time
import urllib.parse
from collections.abc import Callable, Generator
from contextlib import ExitStack, contextmanager
from functools import cache
from textwrap import dedent
from typing import Any

import aiohttp
import confluent_kafka
import psycopg
import pymysql
from confluent_kafka import KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
)
from psycopg.sql import SQL, Identifier

from materialize.mzcompose.composition import Composition
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.sql_server import SqlServer
from materialize.workload_replay.column import Column
from materialize.workload_replay.config import SEED_RANGE
from materialize.workload_replay.util import (
    get_kafka_topic,
    get_mysql_reference_db_table,
    get_postgres_reference_db_schema_table,
    get_sql_server_reference_db_schema_table,
)

# Per-row reconnects can overload reference database authentication.
_reference_connections = threading.local()


@contextmanager
def reuse_reference_connections() -> Generator[None]:
    """Reuse reference connections in this thread and close them on exit."""
    previous = getattr(_reference_connections, "scope", None)
    with ExitStack() as stack:
        _reference_connections.scope = (stack, {}, {})
        try:
            yield
        finally:
            _reference_connections.scope = previous


def _reference_port(c: Composition, service: str) -> int:
    # Resolving a port runs docker compose. The upstream containers keep their
    # ports for the lifetime of an ingestion thread, even across a promotion.
    scope = getattr(_reference_connections, "scope", None)
    if scope is None:
        return c.default_port(service)
    _, _, ports = scope
    if service not in ports:
        ports[service] = c.default_port(service)
    return ports[service]


def _connection_open(conn: Any) -> bool:
    return not getattr(conn, "closed", False) and getattr(conn, "open", True)


@contextmanager
def _reference_connection(
    key: tuple[str, int, str], connect: Callable[[], Any]
) -> Generator[Any]:
    with ExitStack() as temporary:
        stack, connections, _ = getattr(_reference_connections, "scope", None) or (
            temporary,
            {},
            {},
        )
        conn = connections.get(key)
        if conn is None or not _connection_open(conn):
            conn = connections[key] = connect()

            def close() -> None:
                # PyMySQL's close raises if a protocol error already closed the socket.
                if _connection_open(conn):
                    conn.close()

            stack.callback(close)
        yield conn


def delivery_report(err: KafkaError | None, msg: Any) -> None:
    """Kafka delivery report callback."""
    assert err is None, f"Delivery failed for user record {msg.key()}: {err}"


@cache
def make_kafka_producer(kafka_addr: str):
    """Create (and cache per address) a confluent_kafka Producer."""
    return confluent_kafka.Producer(
        {
            "bootstrap.servers": kafka_addr,
            "linger.ms": 20,
            "batch.num.messages": 10000,
            "queue.buffering.max.kbytes": 1048576,
            "compression.type": "lz4",
            "acks": "1",
            "retries": 3,
        }
    )


def get_kafka_value_format(create_sql: str) -> str:
    """Return a source's Kafka VALUE format ('json' or 'avro') from its CREATE SQL.

    Captured sources may be `VALUE FORMAT JSON` (or bare `FORMAT JSON`); everything
    else (AVRO, including Debezium envelopes) is produced via the Avro/Confluent path.
    """
    m = re.search(r"VALUE\s+FORMAT\s+(\w+)", create_sql, re.IGNORECASE) or re.search(
        r"\bFORMAT\s+(\w+)", create_sql, re.IGNORECASE
    )
    return "json" if (m and m.group(1).lower() == "json") else "avro"


def _json_bytes(value: Any) -> bytes | None:
    """Encode a generated value as raw UTF-8 bytes for a FORMAT JSON message."""
    if value is None:
        return None
    if isinstance(value, bytes | bytearray):
        return bytes(value)
    return str(value).encode()


def produce_json(producer: Any, topic: str, columns: list[Column], rng, num_rows: int):
    """Produce raw-JSON Kafka messages for a `FORMAT JSON` source.

    MZ's `FORMAT JSON` exposes the message value as a single `data` jsonb column and
    (with `KEY FORMAT JSON`) the key as a `key` jsonb column; `INCLUDE
    PARTITION/OFFSET/TIMESTAMP/HEADERS` columns are Kafka metadata the broker fills
    in, so we don't produce them. The jsonb generator already emits a JSON string,
    so we ship it as-is — no Avro/Confluent framing (which a JSON source can't
    decode, producing the "Failed to decode JSON" errors that propagate downstream).
    """
    names = {c.name: i for i, c in enumerate(columns)}
    data_idx = names.get("data")
    assert (
        data_idx is not None
    ), f"FORMAT JSON source {topic} has no `data` column (cols={list(names)})"
    key_idx = names.get("key")

    producer.poll(0)
    for _ in range(num_rows):
        row = [c.kafka_value(rng) for c in columns]
        while True:
            try:
                producer.produce(
                    topic=topic,
                    key=_json_bytes(row[key_idx]) if key_idx is not None else None,
                    value=_json_bytes(row[data_idx]),
                    on_delivery=delivery_report,
                )
                break
            except BufferError:
                producer.poll(0.01)
        producer.poll(0)
    producer.flush()


async def ingest_webhook(
    c: Composition,
    db: str,
    schema: str,
    name: str,
    source: dict[str, Any],
    num_rows: int,
    print_progress: bool = False,
) -> None:
    """Ingest data into a webhook source via HTTP."""
    url = (
        f"http://{c.host('materialized')}:{c.port('materialized', 6876)}/api/webhook/"
        f"{urllib.parse.quote(db, safe='')}/"
        f"{urllib.parse.quote(schema, safe='')}/"
        f"{urllib.parse.quote(name, safe='')}"
    )

    body_column = None
    headers_column = None
    for column in source["columns"]:
        if column["name"] == "body":
            body_column = Column(
                column["name"],
                column["type"],
                column["nullable"],
                column["default"],
                column.get("data_shape"),
            )
        elif column["name"] == "headers":
            headers_column = Column(
                column["name"],
                column["type"],
                column["nullable"],
                column["default"],
                column.get("data_shape"),
            )
    assert body_column

    concurrency = 500
    connector = aiohttp.TCPConnector(limit=concurrency)
    timeout = aiohttp.ClientTimeout(total=None)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        sem = asyncio.Semaphore(concurrency)

        progress = 0

        async def send_one(seed: int):
            nonlocal progress
            rng = random.Random(seed)
            backoff = 0.01

            while True:
                async with sem:
                    async with session.post(
                        url,
                        data=body_column.kafka_value(rng),
                        headers=(
                            headers_column.kafka_value(rng) if headers_column else None
                        ),
                    ) as resp:
                        if resp.status == 200:
                            progress += 1
                            if print_progress and (
                                progress % 10000 == 0 or progress == num_rows
                            ):
                                print(
                                    f"{progress}/{num_rows} ({progress / num_rows:.1%})",
                                    end="\r",
                                    flush=True,
                                )
                            return
                        elif resp.status == 429:
                            await asyncio.sleep(backoff)
                            backoff = min(backoff * 2, 1.0)
                        else:
                            text = await resp.text()
                            raise RuntimeError(
                                f"Webhook ingestion failed: {resp.status}: {text}"
                            )

        # Process in batches to avoid creating millions of coroutines at once.
        batch_size = concurrency * 4
        for start in range(0, num_rows, batch_size):
            end = min(start + batch_size, num_rows)
            await asyncio.gather(
                *(send_one(random.randrange(SEED_RANGE)) for _ in range(end - start))
            )
        print()


@cache
def get_kafka_objects(
    topic: str,
    columns: tuple,
    debezium: bool,
    registry_addr: str,
    kafka_addr: str,
):
    """
    Build and cache Kafka producer + Avro serializers for a topic/schema combo.
    `columns` MUST be a tuple so this function can be cached.
    """

    registry = SchemaRegistryClient({"url": f"http://{registry_addr}"})

    producer = make_kafka_producer(kafka_addr)

    col_names = [c.name for c in columns]

    if debezium:
        value_record_schema = {
            "type": "record",
            "name": "Value",
            "fields": [
                {
                    "name": c.name,
                    "type": c.avro_type(),
                    **({"default": c.default} if c.default is not None else {}),
                }
                for c in columns
            ],
            "connect.name": f"{topic}.Value",
        }

        envelope_schema = {
            "type": "record",
            "name": "Envelope",
            "namespace": topic,
            "fields": [
                {
                    "name": "before",
                    "type": ["null", value_record_schema],
                    "default": None,
                },
                {"name": "after", "type": ["null", "Value"], "default": None},
                {
                    "name": "source",
                    "type": {
                        "type": "record",
                        "name": "Source",
                        "namespace": "io.debezium.connector.mysql",
                        "fields": [
                            {"name": "version", "type": "string"},
                            {"name": "connector", "type": "string"},
                            {"name": "name", "type": "string"},
                            {"name": "ts_ms", "type": "long"},
                            {
                                "name": "snapshot",
                                "type": ["null", "string"],
                                "default": None,
                            },
                            {"name": "db", "type": "string"},
                            {
                                "name": "sequence",
                                "type": ["null", "string"],
                                "default": None,
                            },
                            {
                                "name": "table",
                                "type": ["null", "string"],
                                "default": None,
                            },
                            {"name": "server_id", "type": "long"},
                            {
                                "name": "gtid",
                                "type": ["null", "string"],
                                "default": None,
                            },
                            {"name": "file", "type": "string"},
                            {"name": "pos", "type": "long"},
                            {"name": "row", "type": "int"},
                            {
                                "name": "thread",
                                "type": ["null", "long"],
                                "default": None,
                            },
                            {
                                "name": "query",
                                "type": ["null", "string"],
                                "default": None,
                            },
                        ],
                        "connect.name": "io.debezium.connector.mysql.Source",
                    },
                },
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": ["null", "long"], "default": None},
                {"name": "transaction", "type": ["null", "string"], "default": None},
            ],
            "connect.name": f"{topic}.Envelope",
        }

        key_schema = {
            "type": "record",
            "name": "Key",
            "namespace": topic,
            "fields": [
                {
                    "name": c.name,
                    "type": c.avro_type(),
                    **({"default": c.default} if c.default is not None else {}),
                }
                for c in columns
            ],
            "connect.name": f"{topic}.Key",
        }

        value_serializer = AvroSerializer(
            registry,
            schema_str=json.dumps(envelope_schema),
            to_dict=lambda d, ctx: d,
        )

        key_serializer = AvroSerializer(
            registry,
            schema_str=json.dumps(key_schema),
            to_dict=lambda d, ctx: d,
        )

    else:
        key_col = columns[0]

        value_schema = {
            "type": "record",
            "name": topic,
            "namespace": "com.materialize",
            "fields": [
                {
                    "name": c.name,
                    "type": c.avro_type(),
                    **({"default": c.default} if c.default is not None else {}),
                }
                for c in columns[1:]
            ],
        }

        key_schema = {
            "type": "record",
            "name": f"{topic}_key",
            "namespace": "com.materialize",
            "fields": [
                {
                    "name": key_col.name,
                    "type": key_col.avro_type(),
                    **(
                        {"default": key_col.default}
                        if key_col.default is not None
                        else {}
                    ),
                }
            ],
        }

        value_serializer = AvroSerializer(
            registry,
            schema_str=json.dumps(value_schema),
            to_dict=lambda d, ctx: d,
        )

        key_serializer = AvroSerializer(
            registry,
            schema_str=json.dumps(key_schema),
            to_dict=lambda d, ctx: d,
        )

    value_ctx = SerializationContext(topic, MessageField.VALUE)
    key_ctx = SerializationContext(topic, MessageField.KEY)

    return producer, value_serializer, key_serializer, value_ctx, key_ctx, col_names


def ingest(
    c: Composition,
    child: dict[str, Any],
    source: dict[str, Any],
    columns: list[Column],
    num_rows: int,
    rng: random.Random,
) -> None:
    """Ingest data into a source (Postgres, MySQL, Kafka, SQL Server)."""
    if source["type"] == "postgres":
        ref_database, ref_schema, ref_table = get_postgres_reference_db_schema_table(
            child
        )
        port = _reference_port(c, "postgres")
        with _reference_connection(
            ("postgres", port, ref_database),
            lambda: psycopg.connect(
                host=c.host("postgres"),
                port=port,
                user="postgres",
                password="postgres",
                dbname=ref_database,
                autocommit=True,
            ),
        ) as conn:
            col_names = [col.name for col in columns]

            with conn.cursor() as cur:
                copy_stmt = SQL("COPY {}.{} ({}) FROM STDIN").format(
                    Identifier(ref_schema),
                    Identifier(ref_table),
                    SQL(", ").join(map(Identifier, col_names)),
                )

                with cur.copy(copy_stmt) as copy:
                    for _ in range(num_rows):
                        row = [col.value(rng, in_query=False) for col in columns]
                        copy.write_row(row)

    elif source["type"] == "mysql":
        ref_database, ref_table = get_mysql_reference_db_table(child)

        port = _reference_port(c, "mysql")
        with _reference_connection(
            ("mysql", port, ref_database),
            lambda: pymysql.connect(
                host="127.0.0.1",
                user="root",
                password=MySql.DEFAULT_ROOT_PASSWORD,
                database=ref_database,
                port=port,
                autocommit=False,
            ),
        ) as conn:
            value_funcs = [col.value for col in columns]
            rows_sql = []
            for _ in range(num_rows):
                row = [fn(rng) for fn in value_funcs]
                rows_sql.append("(" + ", ".join(row) + ")")

            stmt = f"INSERT INTO {ref_table} VALUES " + ", ".join(rows_sql)

            with conn.cursor() as cur:
                cur.execute(stmt)
            # The connection is opened with autocommit=False, so without this commit
            # the implicit InnoDB transaction is discarded on close and no rows are
            # ingested.
            conn.commit()

    elif source["type"] == "kafka":
        topic = get_kafka_topic(source)

        if get_kafka_value_format(child["create_sql"]) == "json":
            produce_json(
                make_kafka_producer(f"{c.host('kafka')}:{_reference_port(c, 'kafka')}"),
                topic,
                columns,
                rng,
                num_rows,
            )
            return

        batch_values_kafka = []
        for _ in range(num_rows):
            row = [col.kafka_value(rng) for col in columns]
            batch_values_kafka.append(row)

        debezium = "ENVELOPE DEBEZIUM" in child["create_sql"]

        (
            producer,
            serializer,
            key_serializer,
            sctx,
            ksctx,
            col_names,
        ) = get_kafka_objects(
            topic,
            tuple(columns),
            debezium,
            f"{c.host('schema-registry')}:{_reference_port(c, 'schema-registry')}",
            f"{c.host('kafka')}:{_reference_port(c, 'kafka')}",
        )
        now_ms = int(time.time() * 1000)
        if debezium:
            source_struct = {
                "version": "0",
                "connector": "mysql",
                "name": "materialize-generator",
                "ts_ms": now_ms,
                "snapshot": None,
                "db": "db",
                "sequence": None,
                "table": topic.split(".")[-1],
                "server_id": 0,
                "gtid": None,
                "file": "binlog.000001",
                "pos": 0,
                "row": 0,
                "thread": None,
                "query": None,
            }
        producer.poll(0)
        for row in batch_values_kafka:
            while True:
                try:
                    if debezium:
                        after_value = dict(zip(col_names, row))

                        envelope_value = {
                            "before": None,
                            "after": after_value,
                            "source": source_struct,
                            "op": "c",
                            "ts_ms": now_ms,
                            "transaction": None,
                        }

                        key_value = after_value

                        producer.produce(
                            topic=topic,
                            key=key_serializer(key_value, ksctx),
                            value=serializer(envelope_value, sctx),
                            on_delivery=delivery_report,
                        )
                    else:
                        key_dict = {col_names[0]: row[0]}
                        value_dict = dict(zip(col_names[1:], row[1:]))

                        producer.produce(
                            topic=topic,
                            key=key_serializer(key_dict, ksctx),
                            value=serializer(value_dict, sctx),
                            on_delivery=delivery_report,
                        )

                    break

                except BufferError:
                    producer.poll(0.01)

        producer.poll(0)
    elif source["type"] == "sql-server":
        batch_values = []
        for _ in range(num_rows):
            row = [col.value(rng) for col in columns]
            batch_values.append(f"({', '.join(row)})")

        ref_database, ref_schema, ref_table = get_sql_server_reference_db_schema_table(
            child
        )
        c.testdrive(
            dedent(f"""
                $ sql-server-connect name=sql-server
                server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

                $ sql-server-execute name=sql-server
                USE {ref_database};
                INSERT INTO {ref_schema}.{ref_table} VALUES {', '.join(batch_values)}
            """),
            quiet=True,
            silent=True,
        )
    elif source["type"] == "load-generator":
        pass
    else:
        raise ValueError(f"Unhandled source type {source['type']}")
