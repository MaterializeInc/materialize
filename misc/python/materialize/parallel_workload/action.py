# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import contextlib
import copy
import datetime
import decimal
import json
import math
import random
import struct
import threading
import time
import urllib.parse
import uuid
import zlib
from collections import Counter
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

import psycopg
import requests
import websocket
from deepdiff import DeepDiff
from pg8000.native import identifier
from psycopg import Connection
from psycopg.errors import OperationalError
from psycopg.types.range import Range

import materialize.parallel_workload.column
from materialize.data_ingest.data_type import (
    DATA_TYPES,
    DATA_TYPES_FOR_COLUMNS,
    NUMBER_TYPES,
    Boolean,
    Char,
    DataType,
    DataValue,
    Date,
    DateRange,
    Double,
    Float,
    Int4Range,
    Int8Range,
    IntArray,
    Interval,
    IntList,
    Jsonb,
    MzTimestamp,
    Numeric383,
    NumRange,
    Text,
    TextTextMap,
    Time,
    Timestamp,
    TimestampTz,
    TsRange,
    TsTzRange,
    VarChar,
)
from materialize.data_ingest.query_error import QueryError
from materialize.mzcompose import get_default_system_parameters
from materialize.mzcompose.composition import Composition
from materialize.mzcompose.services.materialized import (
    LEADER_STATUS_HEALTHCHECK,
    DeploymentStatus,
    Materialized,
)
from materialize.mzcompose.services.minio import minio_blob_uri
from materialize.mzcompose.services.mysql import MySql
from materialize.mzcompose.services.sql_server import SqlServer
from materialize.parallel_workload.database import (
    DB,
    MAX_CLUSTER_REPLICAS,
    MAX_CLUSTERS,
    MAX_COLUMNS,
    MAX_DBS,
    MAX_ICEBERG_SINKS,
    MAX_INDEXES,
    MAX_KAFKA_SINKS,
    MAX_KAFKA_SOURCES,
    MAX_LOADGEN_SOURCES,
    MAX_MYSQL_SOURCES,
    MAX_NETWORK_POLICIES,
    MAX_POSTGRES_SOURCES,
    MAX_ROLES,
    MAX_ROWS,
    MAX_SCHEMAS,
    MAX_SQL_SERVER_SOURCES,
    MAX_TABLES,
    MAX_TYPES,
    MAX_VIEWS,
    MAX_WEBHOOK_SOURCES,
    NO_MINMAX_TYPES,
    OCC_CONTENTION_EXHAUSTED_ERROR,
    WIDENING_CAST,
    Cluster,
    ClusterReplica,
    Column,
    Database,
    DBObject,
    IcebergSink,
    Index,
    KafkaSink,
    KafkaSource,
    LoadGeneratorSource,
    MultiLoadGeneratorSource,
    MySqlSource,
    MzTempSchema,
    NetworkPolicy,
    PostgresSource,
    Role,
    S3Object,
    Schema,
    SqlServerSource,
    Table,
    Type,
    View,
    WebhookSource,
    correctness,
)
from materialize.parallel_workload.executor import Executor, Http
from materialize.parallel_workload.expression import ExprKind, expression
from materialize.parallel_workload.negative_accumulation_errors import (
    NEGATIVE_ACCUMULATION_ERRORS,
)
from materialize.parallel_workload.settings import (
    ADDITIONAL_SYSTEM_PARAMETER_DEFAULTS,
    COCKROACH_SCENARIOS,
    Complexity,
    Scenario,
)
from materialize.sqlsmith import known_errors

if TYPE_CHECKING:
    from materialize.parallel_workload.worker import Worker


def ws_connect(ws: websocket.WebSocket, host, port, user: str) -> tuple[int, int]:
    thread_name = threading.current_thread().name
    ws.connect(f"ws://{host}:{port}/api/experimental/sql", origin=thread_name)
    ws.send(
        json.dumps(
            {
                "user": user,
                "password": "",
                "options": {
                    "application_name": thread_name,
                    "max_query_result_size": "1000000",
                    "cluster": "quickstart",
                    "database": "materialize",
                    "search_path": "public",
                },
            }
        )
    )
    ws_conn_id = -1
    ws_secret_key = -1
    ws_ready = False
    while True:
        result = json.loads(ws.recv())
        result_type = result["type"]
        if result_type == "ParameterStatus":
            continue
        elif result_type == "BackendKeyData":
            ws_conn_id = result["payload"]["conn_id"]
            ws_secret_key = result["payload"]["secret_key"]
        elif result_type == "ReadyForQuery":
            ws_ready = True
        elif result_type == "Notice":
            assert "connected to Materialize" in result["payload"]["message"], result
            break
        else:
            raise RuntimeError(f"Unexpected result type: {result_type} in: {result}")
    assert ws_ready
    return (ws_conn_id, ws_secret_key)


def untrack_dependent_views(exe: Executor, dropped: set[DBObject]) -> None:
    """Untrack the views a CASCADE drop of `dropped` removed, and add them to
    it. Caller must hold exe.db.lock."""
    # Views read views, so the dependents are a fixpoint. A view left
    # tracked here stays pickable for the rest of the run, and an action
    # landing on it every time (CREATE REPLACEMENT for the only eligible
    # materialized view) trips the broken-action check in print_stats.
    while dependents := {
        v
        for v in exe.db.views
        if v not in dropped and (v.base_object in dropped or v.base_object2 in dropped)
    }:
        dropped |= dependents
    exe.db.views[:] = [v for v in exe.db.views if v not in dropped]


def untrack_objects_in_schemas(exe: Executor, schemas: set[Schema]) -> None:
    """Untrack everything a CASCADE drop of the given schemas removed.

    That is every object living in one of them, plus the views and sinks in
    other schemas that (transitively) read from one. Source executor
    connections are closed."""
    with exe.db.lock:
        dropped: set[DBObject] = {
            obj for obj in exe.db.db_objects() if obj.schema in schemas
        }
        untrack_dependent_views(exe, dropped)
        exe.db.tables[:] = [t for t in exe.db.tables if t.schema not in schemas]
        # NOTE: Removed in place, like the lists above. DropIndexAction
        # discards from this set holding only the index's own lock, so
        # rebinding the attribute would resurrect an index that was dropped
        # between building the replacement set and assigning it.
        exe.db.indexes.difference_update(
            {i for i in exe.db.indexes if i.schema in schemas}
        )
        # Close the executor connections of the ingestion sources being
        # untracked so they don't leak.
        connected_sources = (
            exe.db.kafka_sources
            + exe.db.postgres_sources
            + exe.db.mysql_sources
            + exe.db.sql_server_sources
        )
        for src in connected_sources:
            if src.schema in schemas:
                try:
                    src.executor.mz_conn.close()
                except Exception:
                    pass
        exe.db.kafka_sources[:] = [
            s for s in exe.db.kafka_sources if s.schema not in schemas
        ]
        exe.db.postgres_sources[:] = [
            s for s in exe.db.postgres_sources if s.schema not in schemas
        ]
        exe.db.mysql_sources[:] = [
            s for s in exe.db.mysql_sources if s.schema not in schemas
        ]
        exe.db.sql_server_sources[:] = [
            s for s in exe.db.sql_server_sources if s.schema not in schemas
        ]
        exe.db.loadgen_sources[:] = [
            s for s in exe.db.loadgen_sources if s.schema not in schemas
        ]
        exe.db.multi_loadgen_sources[:] = [
            s for s in exe.db.multi_loadgen_sources if s.schema not in schemas
        ]
        exe.db.webhook_sources[:] = [
            s for s in exe.db.webhook_sources if s.schema not in schemas
        ]
        exe.db.kafka_sinks[:] = [
            s
            for s in exe.db.kafka_sinks
            if s.schema not in schemas and s.base_object not in dropped
        ]
        exe.db.iceberg_sinks[:] = [
            s
            for s in exe.db.iceberg_sinks
            if s.schema not in schemas and s.base_object not in dropped
        ]
        exe.db.types[:] = [t for t in exe.db.types if t.schema not in schemas]


# TODO: CASCADE in DROPs, keep track of what will be deleted
class Action:
    rng: random.Random
    composition: Composition | None
    stmt_id: int

    def __init__(self, rng: random.Random, composition: Composition | None):
        self.rng = rng
        self.composition = composition
        self.stmt_id = 0

    def run(self, exe: Executor) -> bool:
        raise NotImplementedError

    def applicable(self, exe: Executor) -> bool:
        """Whether this action can run at all in the current configuration.

        Inapplicable actions (e.g. wrong scenario) are skipped by the worker
        without counting as attempts, which keeps the end-of-run action
        coverage check meaningful."""
        return True

    def insert_batch_size(self, exe: Executor, table: Table) -> int:
        """How many rows the next insert into `table` may add, 0 once the table
        sits at MAX_ROWS."""
        available = MAX_ROWS - table.num_rows
        if available < 1:
            return 0
        # A per-worker share of the budget, not the whole remainder: `num_rows`
        # is read here but only bumped once the statement returns, so every
        # worker would otherwise size a full-budget batch off the same stale
        # counter and the table would overshoot MAX_ROWS by roughly a
        # worker-count factor, which is what kept the cap from binding at all.
        # A share bounds the overshoot at one extra round of concurrent batches.
        # Charging the budget up front instead would bind exactly, but a claim
        # is not given back when the statement's transaction rolls back, so the
        # insert actions would stall against tables that read as full while
        # holding far fewer rows.
        share = max(1, MAX_ROWS // exe.db.num_threads)
        return self.rng.randint(1, min(available, share))

    def view_predicate(self, exe: Executor, table: Table) -> str | None:
        """A predicate over a view, adding a second input to a read-then-write's
        selection.

        The selection's frontier is the minimum over its inputs, and an UPDATE
        or DELETE reads its target too, so the table holds it near the wall
        clock while a REFRESH view is free to sit far ahead. Neither may reach
        the write timestamp, which comes from the timeline's oracle.
        `InsertSelectAction` covers the view-only case. None when no view offers
        a comparable column. Views reaching a source are excluded: the adapter
        refuses such a selection outright, which would make this vacuous."""
        views = [
            view
            for view in exe.db.views
            if view.read_then_write_input
            and (not view.temp or view in exe.temp_objects)
        ]
        self.rng.shuffle(views)
        for view in views:
            pairs = [
                (table_column, view_column)
                for table_column in table.columns
                for view_column in view.columns
                # A map has no equality operator, so it cannot drive an IN.
                if table_column.data_type == view_column.data_type
                and table_column.data_type != TextTextMap
            ]
            if not pairs:
                continue
            table_column, view_column = self.rng.choice(pairs)
            # The alias keeps the inner reference off the outer target, the
            # LIMIT bounds an expensive view body.
            return (
                f"{table_column.name(True)} IN (SELECT rtw_src.{view_column.name(True)}"
                f" FROM {view} AS rtw_src LIMIT 100)"
            )
        return None

    def create_system_connection(
        self, exe: Executor, num_attempts: int = 10
    ) -> Connection:
        try:
            conn = psycopg.connect(
                host=exe.db.host,
                port=exe.db.ports[
                    "mz_system" if exe.mz_service == "materialized" else "mz_system2"
                ],
                user="mz_system",
                dbname="materialize",
            )
            conn.autocommit = True
            return conn
        except:
            if num_attempts == 0:
                raise
            else:
                time.sleep(1)
                return self.create_system_connection(exe, num_attempts - 1)

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = [
            "permission denied for",
            "must be owner of",
            "HTTP read timeout",
            "result exceeds max size of",
            "timestamp out of range",
            "numeric field overflow",
            "division by zero",
            "out of range",
            "is only defined for finite arguments",
            "Window function performance issue",  # TODO: Remove when SQL-858 is fixed
            "unknown cluster 'dont_exist'",  # Set intentionally to find panics
            # A persistent object (sink, non-temp view) referencing a temporary
            # one is correctly rejected. We still let the workload attempt it,
            # a path that wrongly accepts it instead panics the coordinator on
            # catalog apply, which surfaces as an unexpected failure.
            "non-temporary items cannot depend on temporary item",
            # generate_select_query occasionally emits a WITH MUTUALLY
            # RECURSIVE body with ERROR AT RECURSION LIMIT, which errors on
            # purpose when the iteration outruns the limit. Only our generated
            # queries produce this, so ignoring it globally is safe.
            "exceeded the recursion limit",
        ]
        if exe.statement_timeout_set:
            result.append("canceling statement due to statement timeout")
        if exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly):
            result.extend(
                [
                    "query could not complete",
                    "cached plan must not change result type",
                    "violates not-null constraint",
                    "unknown catalog item",  # Expected, see database-issues#6124
                    "was concurrently dropped",  # role was dropped
                    # cluster was dropped. The trailing quote keeps this from
                    # matching "unknown cluster replica size" errors.
                    "unknown cluster '",
                    "unknown schema",  # schema was dropped
                    # The database was dropped concurrently: DropDatabaseAction
                    # can land on an emptied database, and
                    # DropDatabaseCascadeAction (disabled until SQL-518 is
                    # fixed) drops non-empty ones.
                    "unknown database",
                    "invalid database",  # CREATE SCHEMA wording for a vanished database
                    "the transaction's active cluster has been dropped",  # cluster was dropped
                    "was removed",  # dependency was removed, started with moving optimization off main thread, see database-issues#7285
                    "real-time source dropped before ingesting the upstream system's visible frontier",  # Expected, see https://buildkite.com/materialize/nightly/builds/9399#0191be17-1f4c-4321-9b51-edc4b08b71c5
                    "object state changed while transaction was in progress",  # Old error msg, can remove this ignore later
                    "was dropped while executing a statement",
                    "' was dropped",  # ConcurrentDependencyDrop (collection, schema, etc.)
                    "was concurrently modified",  # ConcurrentDependencyMutation (SQL-272)
                    "non-temporary items cannot depend on temporary item",  # TODO(def-): Fix?
                    "is not readable at any timestamp",  # Expected, due to object drops
                ]
            )
        if exe.db.scenario == Scenario.Cancel:
            result.extend(
                [
                    "canceling statement due to user request",
                ]
            )
        if exe.db.scenario == Scenario.ZeroDowntimeDeploy:
            result.extend(
                [
                    "cannot write in read-only mode",
                    "500: internal storage failure! ReadOnly",
                ]
            )
        if exe.db.scenario in (
            Scenario.Kill,
            Scenario.BackupRestore,
            Scenario.ZeroDowntimeDeploy,
        ):
            result.extend(
                [
                    # psycopg
                    "server closed the connection unexpectedly",
                    "Can't create a connection to host",
                    "Connection refused",
                    "Cursor closed",
                    "the connection is lost",
                    # websockets
                    "Connection to remote host was lost.",
                    "socket is already closed.",
                    "Broken pipe",
                    "WS connect",
                    "Connection reset by peer",
                    # http
                    "Remote end closed connection without response",
                    "Connection aborted",
                    "Connection refused",
                    "Connection broken: IncompleteRead",
                ]
            )
        if exe.db.scenario in (
            Scenario.Kill,
            Scenario.ZeroDowntimeDeploy,
            Scenario.BackupRestore,
        ):
            # Expected, see database-issues#6156. For BackupRestore the
            # restore rolls the catalog back to the backup point, so objects
            # created after the backup vanish while still being tracked.
            # "invalid database" is the CREATE SCHEMA wording for a database
            # that vanished the same way (CreateSchemaAction does not lock it).
            # For ZeroDowntimeDeploy the not-yet-promoted environmentd opens
            # the catalog in savepoint mode, a snapshot frozen at its boot
            # time, so a worker that lands on it does not see anything the
            # leader created since. Name resolution runs before the read-only
            # check, so such a statement reports the missing object rather than
            # "cannot write in read-only mode".
            result.extend(
                [
                    "unknown catalog item",
                    "unknown schema",
                    "unknown database",
                    "invalid database",
                    "unknown network policy",
                ]
            )
        if exe.db.scenario == Scenario.Rename:
            result.extend(["unknown schema", "ambiguous reference to schema name"])
        # RepeatRow is the only scenario that deliberately produces negative
        # multiplicities (`repeat_row` with a negative count), and the
        # corruption is observed by any later reader of the affected
        # collection, not just by the statement that created it. So the whole
        # class is tolerated for the entire scenario, not per action. Every
        # other scenario stays strict, a negative-accumulation error there is a
        # genuine finding. The central list lives in
        # `negative_accumulation_errors.py`.
        if exe.db.scenario == Scenario.RepeatRow:
            result.extend(NEGATIVE_ACCUMULATION_ERRORS)
        if materialize.parallel_workload.column.NAUGHTY_IDENTIFIERS:
            result.extend(["identifier length exceeds 255 bytes"])
        return result

    def aggregate_fns(self, column: Column, window: bool = False) -> list[str]:
        """Aggregate function templates valid for the column's type.

        Used both in window position (OVER ..) and in GROUP BY position. The
        collection aggregates (array_agg/list_agg/jsonb_agg/string_agg)
        exercise the "collection" reduce rendering, distinct from the
        accumulable sum/count path. Type exclusions are empirically derived,
        e.g. array_agg rejects char and cannot nest map/list/array.

        TODO: Reenable when CPU-200 is fixed.

        `window` drops the collection aggregates. In GROUP BY position they
        emit one collected value per group, which is linear in the input. In
        window position every row of a partition receives an aggregate over
        the whole partition, so the reduce's output arrangement holds N rows
        of O(N) bytes each and a single partition of N rows costs O(N^2) on
        the replica. Nothing bounds that. `LIMIT` lands in the peek's
        `Finish`, above the dataflow that already built the whole collection,
        and `max_result_size` only measures the final peek result. Views
        whose partition-key column is a literal put every row in one
        partition, and CDC source tables carry up to
        `MySqlSource.prepopulate_rows` rows rather than `MAX_ROWS`, so N
        reaches the tens of thousands. See the `window-collection-aggregate`
        scenario in test/bounded-memory."""
        dt = column.data_type
        fns = ["COUNT({})"]
        if dt in NUMBER_TYPES:
            fns.extend(
                [
                    "SUM({})",
                    "AVG({})",
                    "STDDEV({})",
                    "STDDEV_POP({})",
                    "STDDEV_SAMP({})",
                    "VAR_SAMP({})",
                    "VAR_POP({})",
                ]
            )
        if dt == Boolean:
            fns.extend(["BOOL_AND({})", "BOOL_OR({})"])
        if dt not in NO_MINMAX_TYPES:
            fns.extend(["MAX({})", "MIN({})"])
        if window:
            # TODO: Reenable when CPU-200 is fixed.
            return fns
        # Collection aggregates.
        fns.append("jsonb_agg({})")
        if dt != Char:
            fns.append("list_agg({})")
        if dt not in (Char, TextTextMap, IntList, IntArray):
            fns.append("array_agg({})")
        if dt in (Text, VarChar, Char):
            fns.append("string_agg({}, ',')")
        return fns

    def generate_select_query(self, exe: Executor, expr_kind: ExprKind) -> str:
        objects = exe.db.db_objects()
        if not objects:
            # A concurrent CASCADE drop removed every object. Nothing to query.
            return "SELECT 1"
        obj = self.rng.choice(objects)
        column = self.rng.choice(obj.columns)
        # db_objects_without_views() can momentarily be empty if a CASCADE drop
        # removed the last table/source/MV, leaving only plain views. Fall back
        # to obj (only used for an optional join, which is skipped for views).
        # The list is taken once and reused below: recomputing it can return an
        # empty list even though it was non-empty here, and rng.choice on that
        # raises IndexError, which fails the whole run.
        objs_without_views = exe.db.db_objects_without_views()
        obj2 = self.rng.choice(objs_without_views) if objs_without_views else obj
        obj_name = str(obj)
        obj2_name = str(obj2)
        columns = [
            c
            for c in obj2.columns
            if c.data_type == column.data_type and c.data_type != TextTextMap
        ]

        join = obj_name != obj2_name and obj not in exe.db.views and columns

        all_columns = list(obj.columns) + list(obj2.columns) if join else obj.columns

        # Self-contained iterative dataflow, cross joined with a real object.
        # The iteration bound and the recursion limit are drawn independently,
        # so the limit sometimes fires, exercising the RETURN/ERROR AT paths
        # on purpose ("exceeded the recursion limit" is an expected error).
        if self.rng.random() < 0.05:
            limit_kind = self.rng.choice(["RETURN AT", "ERROR AT"])
            expr = expression(
                self.rng.choice(list(DATA_TYPES)), obj.columns, self.rng, expr_kind
            )
            return (
                f"WITH MUTUALLY RECURSIVE ({limit_kind} RECURSION LIMIT {self.rng.randint(2, 200)}) "
                f"cnt (i int8) AS ("
                f"SELECT 1 UNION ALL SELECT i + 1 FROM cnt WHERE i < {self.rng.randint(1, 100)}"
                f") SELECT i, {expr} FROM cnt, {obj_name}"
                f" LIMIT {self.rng.randint(0, 100)}"
            )

        # Explicit LATERAL derived table correlated on a matching-type column.
        # Exercises correlated-subquery decorrelation.
        if objs_without_views and self.rng.random() < 0.08:
            outer_col = self.rng.choice(obj.columns)
            inner_obj = self.rng.choice(objs_without_views)
            match_cols = [
                c
                for c in inner_obj.columns
                if c.data_type == outer_col.data_type and c.data_type != TextTextMap
            ]
            corr = ""
            if match_cols:
                corr = f" WHERE {self.rng.choice(match_cols)} = {outer_col}"
            expr = expression(
                self.rng.choice(list(DATA_TYPES)), obj.columns, self.rng, expr_kind
            )
            return (
                f"SELECT {expr} FROM {obj_name}, LATERAL ("
                f"SELECT count(*) AS cnt FROM {inner_obj}{corr}"
                f") AS lat LIMIT {self.rng.randint(0, 100)}"
            )

        # Table function in FROM. unnest of a column reference is an
        # implicitly lateral call.
        if self.rng.random() < 0.1:
            int_list_columns = [c for c in obj.columns if c.data_type == IntList]
            if int_list_columns and self.rng.choice([True, False]):
                func = f"unnest({self.rng.choice(int_list_columns)})"
            else:
                func = f"generate_series(1, {self.rng.randint(1, 100)})"
            expr = expression(
                self.rng.choice(list(DATA_TYPES)), obj.columns, self.rng, expr_kind
            )
            if self.rng.choice([True, False]):
                tf = f"{func} WITH ORDINALITY AS tf(x, ord)"
            else:
                tf = f"{func} AS tf(x)"
            return (
                f"SELECT tf.x, {expr} FROM {obj_name}, {tf}"
                f" LIMIT {self.rng.randint(0, 100)}"
            )

        star = self.rng.random() >= 0.9
        exprs: list[tuple[type, str]] = []
        if not star:
            for i in range(self.rng.randint(1, 10)):
                dt = self.rng.choice(list(DATA_TYPES))
                exprs.append((dt, expression(dt, all_columns, self.rng, expr_kind)))

        if join:
            join_kind = self.rng.choice(
                ["JOIN", "JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]
            )
            column2 = self.rng.choice(columns)
            join_clause = f" {join_kind} {obj2_name} ON {column} = {column2}"
            if self.rng.random() < 0.2:
                join_clause += (
                    f" AND {expression(Boolean, all_columns, self.rng, expr_kind)}"
                )
        else:
            join_clause = ""

        def where_clause() -> str:
            parts = []
            if self.rng.choice([True, False]):
                parts.append(expression(Boolean, all_columns, self.rng, expr_kind))
            if objs_without_views and self.rng.random() < 0.2:
                obj3 = self.rng.choice(objs_without_views)
                sub_columns = [
                    c
                    for c in obj3.columns
                    if c.data_type == column.data_type and c.data_type != TextTextMap
                ]
                sub_kind = self.rng.choice(["exists", "not exists", "in", "scalar"])
                if sub_kind in ("exists", "not exists"):
                    cond = expression(Boolean, obj3.columns, self.rng, expr_kind)
                    parts.append(
                        f"{'NOT ' if sub_kind == 'not exists' else ''}EXISTS (SELECT 1 FROM {obj3} WHERE {cond})"
                    )
                elif sub_columns:
                    sub_column = self.rng.choice(sub_columns)
                    if sub_kind == "in":
                        parts.append(f"{column} IN (SELECT {sub_column} FROM {obj3})")
                    else:
                        parts.append(
                            f"{column} = (SELECT {sub_column} FROM {obj3} LIMIT 1)"
                        )
            # Deliberate temporal filter, mz_now() has to be a top-level
            # conjunct for the temporal filter machinery to apply.
            ts_columns = [
                c for c in all_columns if c.data_type in (Timestamp, TimestampTz)
            ]
            if ts_columns and expr_kind != ExprKind.WRITE and self.rng.random() < 0.2:
                ts_column = self.rng.choice(ts_columns)
                op = self.rng.choice(["<=", ">="])
                parts.append(
                    f"mz_now() {op} {ts_column} + INTERVAL '{self.rng.randint(0, 100000)} seconds'"
                )
            if not parts:
                return ""
            # Generated Boolean expressions can contain OR, so parenthesize
            # each part to keep every part as a top-level conjunct.
            return " WHERE " + " AND ".join(f"({part})" for part in parts)

        distinct_on_expr = None
        group_by = bool(exprs) and self.rng.random() < 0.2
        select_types: list[type | None]
        if group_by:
            num_group = self.rng.randint(1, len(exprs))
            select_list = [expr for _, expr in exprs[:num_group]]
            # Only the group keys come from exprs. The aggregates that follow
            # get None, their result type is not exprs[i]'s.
            select_types = [dt for dt, _ in exprs[:num_group]]
            for i in range(self.rng.randint(1, 3)):
                agg_column = self.rng.choice(all_columns)
                fn = self.rng.choice(self.aggregate_fns(agg_column))
                select_list.append(fn.format(agg_column))
                select_types.append(None)
            group_clause = (
                f" GROUP BY {', '.join(str(i + 1) for i in range(num_group))}"
            )
            # Clause order is fixed: HAVING before OPTIONS.
            if self.rng.random() < 0.3:
                group_clause += f" HAVING count(*) >= {self.rng.randint(0, 10)}"
            if self.rng.random() < 0.3:
                group_clause += f" OPTIONS (AGGREGATE INPUT GROUP SIZE = {self.rng.randint(1, 1000)})"
            distinct_clause = ""
        else:
            select_list = [expr for _, expr in exprs] if exprs else ["*"]
            # `*` expands to every column, so the output types are the columns'.
            select_types = (
                [dt for dt, _ in exprs] if exprs else [c.data_type for c in all_columns]
            )
            group_clause = ""
            distinct_clause = ""
            distinct_on_expr = None
            if exprs and self.rng.random() < 0.15:
                if exprs[0][0] == TextTextMap or self.rng.choice([True, False]):
                    distinct_clause = "DISTINCT "
                else:
                    # The DISTINCT ON expressions must be a prefix of the
                    # ORDER BY expressions. The leading ORDER BY item repeats
                    # this expression verbatim (not its ordinal) so the match
                    # holds even for bare literals.
                    distinct_on_expr = exprs[0][1]
                    distinct_clause = f"DISTINCT ON ({distinct_on_expr}) "
            if exprs and self.rng.choice([True, False]):
                column1 = self.rng.choice(all_columns)
                column2 = self.rng.choice(all_columns)
                column3 = self.rng.choice(all_columns)
                window_fn = self.rng.choice(self.aggregate_fns(column1, window=True))
                select_list.append(
                    f"{window_fn.format(column1)} OVER (PARTITION BY {column2} ORDER BY {column3})"
                )
                select_types.append(None)

        expressions = ", ".join(select_list)
        query = f"SELECT {distinct_clause}{expressions} FROM {obj_name}"
        query += join_clause
        query += where_clause()
        query += group_clause

        if not distinct_clause and self.rng.choice([True, False]):
            set_op = self.rng.choice(
                ["UNION ALL"] * 4
                + ["UNION", "INTERSECT", "INTERSECT ALL", "EXCEPT", "EXCEPT ALL"]
            )
            query += f" {set_op} SELECT {expressions} FROM {obj_name}"
            query += join_clause
            query += where_clause()
            query += group_clause

        # Ordinals keep ORDER BY valid across set operations. Map-typed
        # output columns are skipped, same as in the join column selection.
        # NOTE: select_types is indexed by output position, which is not
        # exprs' indexing once a GROUP BY appends aggregates after the keys.
        orderable = [i + 1 for i, dt in enumerate(select_types) if dt != TextTextMap]
        if distinct_on_expr is not None:
            order_by = [distinct_on_expr]
            for i in self.rng.sample(orderable, self.rng.randint(0, len(orderable))):
                if i != 1:
                    order_by.append(str(i))
            query += f" ORDER BY {', '.join(order_by)}"
        elif exprs and orderable and self.rng.random() < 0.3:
            order_by = []
            for i in self.rng.sample(orderable, self.rng.randint(1, len(orderable))):
                direction = self.rng.choice(["", " ASC", " DESC"])
                nulls = self.rng.choice(["", " NULLS FIRST", " NULLS LAST"])
                order_by.append(f"{i}{direction}{nulls}")
            query += f" ORDER BY {', '.join(order_by)}"

        query += f" LIMIT {self.rng.randint(0, 100)}"
        if self.rng.random() < 0.2:
            query += f" OFFSET {self.rng.randint(0, 100)}"

        if self.rng.random() < 0.15:
            query = f"WITH cte0 AS ({query}) SELECT * FROM cte0"
        return query

    def exe_prepared(self, query: str, stmt_name: str, exe: Executor) -> None:
        # TODO: Parameters
        exe.execute(
            f"PREPARE {stmt_name} AS {query}",
            explainable=False,
            http=Http.NO,
            fetch=False,
        )
        exe.execute(
            f"EXECUTE {stmt_name}", explainable=False, http=Http.NO, fetch=False
        )
        exe.execute(
            f"DEALLOCATE {stmt_name}", explainable=False, http=Http.NO, fetch=False
        )


# TODO: Enable once CLU-169 is fixed: a bounded (UP TO) SUBSCRIBE over an
# object whose as_of has advanced to the end of time soft-panics the
# optimizer ("expected until = {} due to as_of = MAX"). The UP TO correctness
# check below (no data at or past the bound, stream terminates) is implemented
# and gated on this.
SUBSCRIBE_UP_TO_ENABLED = False


class FetchAction(Action):
    def __init__(self, rng: random.Random, composition: Composition | None):
        super().__init__(rng, composition)
        self.i = 0

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "cached plan must not change result type",  # Expected, see database-issues#9666
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                    "query could not complete because relation",
                    "query could not complete because cluster",
                    "subscribe has been terminated because underlying relation",
                ]
            )
        return result

    def match_history(
        self,
        exe: Executor,
        table: Table,
        state: "Counter[tuple[Any, ...]]",
        floor: int,
        previous: "Counter[tuple[Any, ...]] | None",
    ) -> int | None:
        """Return the earliest matching version, or None to end verification."""
        with table.lock:
            history = list(table.history)
        oldest = history[0][0]
        closest = None
        for version, candidates in history:
            if version < floor:
                continue
            for candidate in candidates:
                expected = Counter(
                    normalize_rows(candidate, table.columns, tracked=True)
                )
                if state == expected:
                    return version
                extra = state - expected
                missing = expected - state
                distance = extra.total() + missing.total()
                # SQL-457 leaves a previously verified row in the stream after
                # its retraction. An extra copy of a unique key differs from it.
                stale = (
                    previous is not None
                    and bool(extra)
                    and not missing
                    and all(state[row] == previous[row] == 1 for row in extra)
                )
                rank = (distance, not stale)
                if closest is None or rank < closest[0]:
                    closest = (rank, version, extra, missing)
        if oldest > floor:
            exe.log(f"subscribe verify on {table}: history evicted, stopping")
            return None
        assert closest is not None
        (distance, unexpected), version, extra, missing = closest
        if not unexpected:
            exe.log(
                f"SQL-457 on {table}: closest v{version}, stale rows "
                f"{list(extra.elements())[:3]}, stopping subscribe verification"
            )
            return None
        raise AssertionError(
            f"SUBSCRIBE on {table} accumulated a state matching no tracked"
            f" version >= {floor}. Closest is v{version} (symdiff={distance}),"
            f" extra_in_subscribe={list(extra.elements())}"
            f" missing_from_subscribe={list(missing.elements())}"
        )

    def run_subscribe_verify(self, exe: Executor) -> None:
        """Check a table subscription against the sequence of tracked states."""
        # SET TRANSACTION_ISOLATION must be the first statement in its transaction.
        exe.commit(http=Http.NO)
        # The snapshot must then reflect at least the version sampled below.
        exe.set_isolation("STRICT SERIALIZABLE")
        # Close the transaction the SET opened, the SUBSCRIBE must be the
        # first statement of its transaction.
        exe.commit(http=Http.NO)
        tables = [table for table in exe.db.tables if not table.temp]
        if not tables:
            return
        try:
            self.walk_subscription(exe, self.rng.choice(tables))
        except Exception:
            # Preserve the original failure if the connection also died.
            with contextlib.suppress(QueryError):
                exe.rollback(http=Http.NO)
            raise
        # Ending the transaction closes its cursor, including after a skipped check.
        exe.commit(http=Http.NO)

    def walk_subscription(self, exe: Executor, table: Table) -> None:
        columns = table.columns
        projection = correctness_projection(columns)
        self.i += 1
        cursor = f"c{self.i}"
        state: Counter[tuple[Any, ...]] = Counter()
        prefetched: list[Any] | None = None
        up_to = None
        up_to_clause = ""
        if SUBSCRIBE_UP_TO_ENABLED and self.rng.random() < 0.3:
            # Bounded subscribe: no data at or past the bound may appear. The
            # mz_now() read must not open the transaction the SUBSCRIBE has to
            # be first in, so close it again.
            rows = exe.execute(
                "SELECT mz_now()::text", explainable=False, http=Http.NO, fetch=True
            )
            exe.commit(http=Http.NO)
            if rows is not None:
                up_to = int(rows[0][0]) + self.rng.randrange(1, 5000)
                up_to_clause = f" UP TO {up_to}"
        snapshot = self.rng.random() < 0.7
        upsert_envelope = snapshot and self.rng.random() < 0.3
        if not snapshot:
            # The first FETCH fixes the portal's AS OF. Hold the write lock
            # through that fetch to pin the starting state for SNAPSHOT=false.
            with table.lock:
                floor = table.version
                states = table.current_states()
                if len(states) == 1:
                    exe.execute(
                        f"DECLARE {cursor} CURSOR FOR SUBSCRIBE"
                        f" (SELECT {projection} FROM {table})"
                        f" WITH (PROGRESS, SNAPSHOT = false){up_to_clause}",
                        http=Http.NO,
                    )
                    prefetched = exe.execute(
                        f"FETCH ALL {cursor} WITH (timeout='10ms')",
                        http=Http.NO,
                        fetch=True,
                    )
                    state = Counter(normalize_rows(states[0], columns, tracked=True))
                else:
                    snapshot = True
        if snapshot:
            with table.lock:
                floor = table.version
            envelope = (
                f" ENVELOPE UPSERT (KEY ({columns[0].name(True)}))"
                if upsert_envelope
                else ""
            )
            exe.execute(
                f"DECLARE {cursor} CURSOR FOR SUBSCRIBE"
                f" (SELECT {projection} FROM {table}){envelope}"
                f" WITH (PROGRESS){up_to_clause}",
                http=Http.NO,
            )
        last_ts = None
        pending_ts = None
        previous = None if snapshot else state.copy()
        by_key: dict[Any, tuple[Any, ...]] = {}
        changed_keys: set[Any] = set()
        for i in range(self.rng.randint(2, 5)):
            if i == 0 and not snapshot:
                rows = prefetched
            else:
                rows = exe.execute(
                    f"FETCH ALL {cursor} WITH (timeout='2s')", http=Http.NO, fetch=True
                )
            if rows is None:
                # psycopg could not parse a value, give up on this stream.
                return
            for row in rows:
                ts, progressed, update = row[:3]
                if last_ts is None:
                    assert progressed, f"SUBSCRIBE on {table} omitted initial progress"
                    # The first progress row gives AS OF. A later timestamp
                    # closes this snapshot even when no data rows arrived.
                    if snapshot:
                        pending_ts = ts
                elif ts < last_ts:
                    raise AssertionError(
                        f"SUBSCRIBE on {table} moved backwards from {last_ts} to {ts}"
                    )
                last_ts = ts
                if pending_ts is not None and pending_ts < ts:
                    if upsert_envelope:
                        state = Counter(by_key.values())
                        changed_keys.clear()
                    else:
                        for key, count in state.items():
                            assert count >= 0, (
                                f"SUBSCRIBE on {table} produced multiplicity {count}"
                                f" for row {key} at {pending_ts}"
                            )
                        state = +state
                    matched = self.match_history(exe, table, state, floor, previous)
                    if matched is None:
                        return
                    floor = matched
                    previous = state.copy()
                    pending_ts = None
                if progressed:
                    continue
                if up_to is not None and int(ts) >= up_to:
                    raise AssertionError(
                        f"SUBSCRIBE UP TO {up_to} on {table} emitted data at {ts}"
                    )
                pending_ts = ts
                values = tuple(
                    normalize_value(v, col.data_type)
                    for v, col in zip(row[3:], columns)
                )
                if upsert_envelope:
                    key = values[0]
                    if key in changed_keys:
                        raise AssertionError(
                            f"SUBSCRIBE ENVELOPE UPSERT on {table} emitted"
                            f" two events for key {key} at {ts}"
                        )
                    changed_keys.add(key)
                    if update == "upsert":
                        by_key[key] = values
                    elif update == "delete":
                        if key not in by_key:
                            raise AssertionError(
                                f"SUBSCRIBE ENVELOPE UPSERT on {table}"
                                f" deleted absent key {key} at {ts}"
                            )
                        del by_key[key]
                    else:
                        raise AssertionError(
                            f"SUBSCRIBE ENVELOPE UPSERT on {table}"
                            f" reported {update} at {ts}: {row}"
                        )
                else:
                    state[values] += int(update)

    def run(self, exe: Executor) -> bool:
        if correctness():
            self.run_subscribe_verify(exe)
            return True
        self.i += 1
        # Unsupported via this API
        # See https://github.com/MaterializeInc/database-issues/issues/6159
        (
            exe.rollback(http=Http.NO)
            if self.rng.choice([True, False])
            else exe.commit(http=Http.NO)
        )
        # NOTE: A bounded SUBSCRIBE (UP TO) over an object whose as_of has
        # advanced to the end of time (e.g. a finished bounded load generator
        # source) soft-panics the optimizer
        # (https://linear.app/materializeinc/issue/CLU-169). Left out until that
        # is fixed. AS OF AT LEAST 0 below is safe (empty until).
        query = "SUBSCRIBE "
        envelope_used = False
        if self.rng.choice([True, False]):
            obj = self.rng.choice(exe.db.db_objects())
            query += f"{obj}"

            if self.rng.choice([True, False]):
                envelope = "UPSERT" if self.rng.choice([True, False]) else "DEBEZIUM"
                columns = self.rng.sample(obj.columns, len(obj.columns))
                key = ", ".join(column.name(True) for column in columns)
                query += f" ENVELOPE {envelope} (KEY ({key}))"
                envelope_used = True
        else:
            query += f"({self.generate_select_query(exe, ExprKind.MATERIALIZABLE)})"

        options = []
        if self.rng.choice([True, False]):
            options.append("SNAPSHOT = false")
        if not envelope_used and self.rng.random() < 0.3:
            options.append("PROGRESS")
        if options:
            query += f" WITH ({', '.join(options)})"
        if self.rng.random() < 0.2:
            # AT LEAST always plans, no matter how far the since advanced.
            query += " AS OF AT LEAST 0"

        exe.execute(f"DECLARE c{self.i} CURSOR FOR {query}", http=Http.NO)
        while True:
            rows = self.rng.choice(["ALL", self.rng.randrange(1000)])
            timeout = self.rng.randrange(10)
            query = f"FETCH {rows} c{self.i} WITH (timeout='{timeout}s')"

            if self.rng.choice([True, False]):
                self.stmt_id += 1
                self.exe_prepared(query, f"fetch{self.stmt_id}", exe)
            else:
                exe.execute(query, http=Http.NO, fetch=True)
            if self.rng.choice([True, False]):
                break
        (
            exe.rollback(http=Http.NO)
            if self.rng.choice([True, False])
            else exe.commit(http=Http.NO)
        )
        return True


class SelectOneAction(Action):
    def run(self, exe: Executor) -> bool:
        exe.execute("SELECT 1", explainable=True, http=Http.RANDOM, fetch=True)
        return True


# Range element types Materialize treats as discrete: on storage it rewrites the
# bounds to inclusive-lower/exclusive-upper "[)" form and shifts the endpoints by
# one step. Continuous types keep the bounds as written. daterange and tsrange
# have identical generated strings, so canonicalizing needs the column type.
_DISCRETE_RANGE_TYPES = (DateRange, Int4Range, Int8Range)
_RANGE_TYPES = _DISCRETE_RANGE_TYPES + (NumRange, TsRange, TsTzRange)


def _range_endpoint_key(value: Any) -> Any:
    """Format a range endpoint so a value read back from Materialize (a typed
    Python object) and the same value parsed from the generated string compare
    equal."""
    if value is None:
        return None
    if isinstance(value, datetime.datetime):
        # tstzrange comes back tz-aware; the generators only use midnight and the
        # session runs in UTC, so dropping the zone keeps both sides equal.
        return value.replace(tzinfo=None).isoformat()
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        # Materialize strips trailing zeros from numrange endpoints (491688.0
        # reads back as 491688), so normalize before formatting to compare equal.
        return format(value.normalize(), "f")
    return str(value)


def _parse_range_endpoint(raw: str, data_type: type[DataType]) -> Any:
    if raw == "":
        return None
    if data_type is DateRange:
        year, month, day = (int(p) for p in raw.split("-"))
        return datetime.date(year, month, day)
    if data_type in (TsRange, TsTzRange):
        year, month, day = (int(p) for p in raw.split("-"))
        # Range comparisons discard time zones in _range_endpoint_key.
        return datetime.datetime(year, month, day)  # noqa: DTZ001
    if data_type in (Int4Range, Int8Range):
        return int(raw)
    return decimal.Decimal(raw)


def canonicalize_range(value: Any, data_type: type[DataType]) -> Any:
    """Reduce a range to a comparable tuple. Materialize returns ranges as psycopg
    Range objects (already canonicalized), while the generator tracks them as the
    string it inserted, so replicate Materialize's discrete-type canonicalization
    on the tracked string."""
    if isinstance(value, Range):
        if value.isempty:
            return ("range", "empty")
        lower, upper = value.lower, value.upper
        lower_inc, upper_inc = value.lower_inc, value.upper_inc
    else:
        # Tracked as a string, e.g. "(1000-6-24,1037-2-8]" or "(,)".
        lower_inc = value.startswith("[")
        upper_inc = value.endswith("]")
        lower_raw, _, upper_raw = value[1:-1].partition(",")
        lower = _parse_range_endpoint(lower_raw.strip(), data_type)
        upper = _parse_range_endpoint(upper_raw.strip(), data_type)
        if data_type in _DISCRETE_RANGE_TYPES:
            step = datetime.timedelta(days=1) if data_type is DateRange else 1
            if lower is not None and not lower_inc:
                lower += step
                lower_inc = True
            if upper is not None and upper_inc:
                upper += step
                upper_inc = False
            if lower is not None and lower == upper and lower_inc and not upper_inc:
                return ("range", "empty")
    if lower is None:
        lower_inc = False
    if upper is None:
        upper_inc = False
    return (
        "range",
        _range_endpoint_key(lower),
        _range_endpoint_key(upper),
        lower_inc,
        upper_inc,
    )


_TEMPORAL_TYPES = (Date, Time, Timestamp, TimestampTz, MzTimestamp, Interval)


def _days_from_civil(year: int, month: int, day: int) -> int:
    """Days since 1970-01-01 in the proleptic Gregorian calendar, for any year.
    datetime only covers years 1..9999, but the generators go far higher."""
    year -= month <= 2
    era = (year if year >= 0 else year - 399) // 400
    yoe = year - era * 400
    doy = (153 * (month + (-3 if month > 2 else 9)) + 2) // 5 + day - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def canonicalize_temporal(value: Any, data_type: type[DataType]) -> Any:
    """Reduce a temporal value to a comparable tuple. Materialize returns these as
    typed Python objects (or, for mz_timestamp, the epoch-millis digit string),
    while the generator tracks the string it inserted, so parse both to integer
    components. The generators use unpadded fractional seconds and years beyond
    what datetime can hold, hence the manual parsing."""
    if data_type is Interval:
        # Read back via ::text (psycopg's timedelta cannot hold months and
        # overflows), which round-trips losslessly. Both Materialize's text and
        # the generated string parse to the same (months, days, microseconds).
        months = days = micros = 0
        tokens = str(value).split()
        i = 0
        while i < len(tokens):
            token = tokens[i]
            if ":" in token:
                # HH:MM:SS[.ffffff] time part; the hours field may be huge.
                negative = token.startswith("-")
                hours, minutes, secs = token.lstrip("-").split(":")
                sec, _, frac = secs.partition(".")
                part = (int(hours) * 3600 + int(minutes) * 60 + int(sec)) * 1_000_000
                part += int((frac + "000000")[:6]) if frac else 0
                micros += -part if negative else part
                i += 1
            else:
                amount = int(token)
                unit = tokens[i + 1].lower().rstrip("s")
                if unit == "year":
                    months += amount * 12
                elif unit in ("mon", "month"):
                    months += amount
                elif unit == "day":
                    days += amount
                elif unit == "hour":
                    micros += amount * 3_600_000_000
                elif unit == "minute":
                    micros += amount * 60_000_000
                elif unit == "second":
                    micros += amount * 1_000_000
                i += 2
        return ("interval", months, days, micros)
    if data_type is Time:
        if isinstance(value, datetime.time):
            return ("time", value.hour, value.minute, value.second, value.microsecond)
        hour, minute, rest = str(value).split(":")
        second, _, frac = rest.partition(".")
        micros = int((frac + "000000")[:6]) if frac else 0
        return ("time", int(hour), int(minute), int(second), micros)
    if data_type is MzTimestamp:
        text = str(value)
        if "-" in text:
            # Tracked as a "Y-M-D" date, stored as epoch millis at midnight UTC.
            year, month, day = (int(p) for p in text.split("-"))
            return ("mzts", _days_from_civil(year, month, day) * 86400000)
        # Read back as the epoch-millis value.
        return ("mzts", int(text))
    # Date, Timestamp, TimestampTz.
    if isinstance(value, datetime.datetime):
        return (
            "ts",
            value.year,
            value.month,
            value.day,
            value.hour,
            value.minute,
            value.second,
            value.microsecond,
        )
    if isinstance(value, datetime.date):
        return ("ts", value.year, value.month, value.day, 0, 0, 0, 0)
    # Strings: tracked values are date-only "Y-M-D" (the generators only emit
    # midnight), read-back values come in as ::text (psycopg cannot represent
    # years past 9999) in the form "Y-M-D[ H:M:S[.f]][+00]".
    text = str(value)
    date_part, _, time_part = text.partition(" ")
    year, month, day = (int(p) for p in date_part.split("-"))
    hour = minute = second = micros = 0
    if time_part:
        # The session runs in UTC, so a timestamptz offset is always "+00".
        time_part = time_part.split("+")[0]
        hour_str, minute_str, rest = time_part.split(":")
        sec_str, _, frac = rest.partition(".")
        hour, minute, second = int(hour_str), int(minute_str), int(sec_str)
        micros = int((frac + "000000")[:6]) if frac else 0
    return ("ts", year, month, day, hour, minute, second, micros)


def _row_sort_key(row: Any) -> Any:
    """Order rows for the correctness comparison. A nullable column mixes None
    (NULL) with strings/ints/tuples, which Python cannot order directly, so key
    on (is-null, str) per element. The equality check runs on the real tuples,
    so this only affects ordering, not what compares equal."""
    return [(v is None, str(v)) for v in row]


# Types read back as ::text in correctness mode: psycopg cannot represent
# their full value range (years past 9999, intervals with months), while
# Materialize's text form round-trips losslessly.
_TEXT_READBACK_TYPES = (Interval, Date, Timestamp, TimestampTz)


def correctness_projection(columns: list[Column]) -> str:
    return ", ".join(
        (
            f"{col.name(True)}::text"
            if col.data_type in _TEXT_READBACK_TYPES
            else col.name(True)
        )
        for col in columns
    )


def correctness_projection_aliased(columns: list[Column], alias: str) -> str:
    """Like correctness_projection, but with every column qualified by a table
    alias, for queries where the table appears more than once."""
    return ", ".join(
        (
            f"{alias}.{col.name(True)}::text"
            if col.data_type in _TEXT_READBACK_TYPES
            else f"{alias}.{col.name(True)}"
        )
        for col in columns
    )


def _canon_cell(value: Any) -> Any:
    """Make a normalized value hashable and canonical under SQL equality:
    NaNs group together and -0.0 equals 0.0 in SQL grouping/set semantics,
    while Python's float breaks both (NaN != NaN, repr(-0.0) != repr(0.0))."""
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if value == 0:
            return 0.0
    if isinstance(value, tuple):
        return tuple(_canon_cell(v) for v in value)
    return value


def _canon_row(row: Any, columns: list[Column]) -> tuple[Any, ...]:
    return tuple(
        _canon_cell(normalize_value(v, col.data_type)) for v, col in zip(row, columns)
    )


def match_window_keys(
    exe: Executor, table: Table, actual: "Counter[int]", lo: int, what: str
) -> None:
    """Window oracle over the key column only: the key multiset read by a
    separate statement (its own timestamp) must equal the keys of one tracked
    state committed between `lo` and the version sampled here. Sound for the
    same reason as verify_table's window: writers hold table.lock across
    statement and tracking, and the read ran under STRICT SERIALIZABLE."""
    with table.lock:
        hi = table.version
        evicted = table.history[0][0] > lo
        window = [
            (version, states)
            for version, states in table.history
            if lo <= version <= hi
        ]
    if evicted:
        exe.log(f"{what} on {table}: history evicted during read, skipping check")
        return
    for _version, states in window:
        for state in states:
            if Counter(row[0] for row in state) == actual:
                return
    versions = [version for version, _ in window]
    raise AssertionError(
        f"{what} on {table}: key multiset matches no tracked state of versions"
        f" {versions}: got {sorted(actual.elements())}, newest tracked"
        f" {sorted(row[0] for row in window[-1][1][-1])}"
    )


def _json_key(value: Any) -> Any:
    if isinstance(value, dict):
        return ("object", tuple(sorted((k, _json_key(v)) for k, v in value.items())))
    if isinstance(value, list):
        return ("array", tuple(_json_key(v) for v in value))
    if isinstance(value, bool):
        # Python booleans compare equal to the integers 0 and 1.
        return ("boolean", value)
    return value


def normalize_value(value: Any, data_type: Any = None, *, tracked: bool = False) -> Any:
    if value is None:
        return None
    if data_type is Jsonb:
        # The generator stores serialized JSON. Psycopg already decoded the
        # document, so a string received from it is itself a JSON string.
        return _json_key(json.loads(value) if tracked else value)
    if data_type is not None and data_type in _RANGE_TYPES:
        return canonicalize_range(value, data_type)
    if data_type is not None and data_type in _TEMPORAL_TYPES:
        return canonicalize_temporal(value, data_type)
    if isinstance(value, bytes):
        # bytea comes back as bytes but is tracked as the text string.
        return value.decode("utf-8", "replace")
    if isinstance(value, uuid.UUID):
        # uuid comes back as a UUID object but is tracked as its
        # canonical string (the generator also emits UUID objects).
        return str(value)
    if isinstance(value, decimal.Decimal) or isinstance(value, float):
        if data_type is Float:
            # float4/real is lossy: Materialize stores 32 bits and reads back
            # the shortest round-tripping decimal, while the tracked value is
            # the generator's double. Collapse both sides to the same float4,
            # which then compares exactly.
            return struct.unpack("f", struct.pack("f", float(value)))[0]
        if data_type is Double:
            # float8 round-trips exactly: the INSERT sends repr() of the
            # tracked double and the read-back parses to the same double.
            return float(value)
        # numeric: compare at full precision. The tracked value is a Python
        # float whose str() is exactly what the INSERT sent, the read-back is
        # a Decimal of Materialize's text output.
        dec = (
            value if isinstance(value, decimal.Decimal) else decimal.Decimal(str(value))
        )
        if data_type is Numeric383:
            # numeric(38,3) rounds to 3 decimals on storage (half up, as
            # Materialize does), so round the tracked value the same way.
            dec = dec.quantize(decimal.Decimal("0.001"), rounding=decimal.ROUND_HALF_UP)
        if dec == 0:
            # Avoid Decimal("-0") comparing unequal to Decimal("0") in the
            # formatted output.
            return "0"
        # normalize() strips trailing zeros, which Materialize's text output
        # also does. Format without exponent so equal values format equally.
        return format(dec.normalize(), "f")
    if isinstance(value, datetime.date) or type(value) == int:
        return str(value)
    if isinstance(value, datetime.time):
        return value.strftime("%H:%M:%S")
    if isinstance(value, datetime.datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, list):
        # Array. Element order is significant, so preserve it.
        return tuple(normalize_value(v) for v in value)
    if data_type in (IntArray, IntList, TextTextMap) and isinstance(value, str):
        inner = value[1:-1].strip()
        if not inner:
            return ()
        if data_type is TextTextMap:
            # map[text=>text], "{k => v, ...}" as tracked or "{k=>v,...}"
            # as read back. Unordered, so sort by key.
            pairs = []
            for item in inner.split(","):
                key, _, val = item.partition("=>")
                pairs.append((key.strip(), normalize_value(val.strip())))
            return tuple(sorted(pairs))
        # Array/list tracked as "{elem, ...}". Preserve order.
        return tuple(normalize_value(v.strip()) for v in inner.split(","))
    return value


def normalize_rows(
    rows: list[Any], columns: list[Column], *, tracked: bool = False
) -> list[tuple[Any, ...]]:
    """Bring query results or tracked rows into a canonical, comparable form."""
    return sorted(
        (
            tuple(
                normalize_value(v, col.data_type, tracked=tracked)
                for v, col in zip(row, columns)
            )
            for row in rows
        ),
        key=_row_sort_key,
    )


# Errors after which a write has definitely not been applied, so the tracked
# state must not fork into an "applied" candidate. Anything else failing in
# the phase where the server may already have committed (the commit itself,
# or the statement on an autocommit connection) leaves the outcome unknown.
_WRITE_DEFINITELY_FAILED = [
    "does not exist",
    "unknown catalog item",
    "unknown schema",
    "unknown database",
    # FlipFlagsAction poisons sessions with SET cluster = dont_exist.
    "unknown cluster",
    "cannot write in read-only mode",
    "500: internal storage failure! ReadOnly",
    "violates not-null constraint",
    # Evaluation errors abort the transaction, sometimes only at COMMIT.
    "out of range",
    "invalid input syntax",
    "division by zero",
    "numeric field overflow",
    "is only defined for finite arguments",
    "permission denied for",
    "must be owner of",
]


def _write_definitely_failed(e: QueryError) -> bool:
    return any(f in e.msg for f in _WRITE_DEFINITELY_FAILED)


def key_predicate(
    rng: random.Random, table: Table
) -> tuple[str, Callable[[int], bool]]:
    """A random predicate over the harness-managed key column, as SQL and as
    an equivalent Python function to replay it against the tracked states.
    Caller must hold table.lock, this samples the currently tracked keys."""
    key = table.columns[0].name(True)
    kind = rng.randrange(3)
    if kind == 0:
        modulus = rng.randint(1, 5)
        rest = rng.randrange(modulus)
        return f"{key} % {modulus} = {rest}", lambda k: k % modulus == rest
    if kind == 1:
        existing = [row[0] for row in table.current_states()[0]]
        chosen = set(rng.sample(existing, min(len(existing), rng.randint(1, 5))))
        # Also target a key that may not exist (yet).
        chosen.add(table.next_key + rng.randrange(5))
        keys = ", ".join(str(k) for k in sorted(chosen))
        return f"{key} IN ({keys})", lambda k: k in chosen
    lower = rng.randrange(max(table.next_key, 1))
    upper = lower + rng.randrange(11)
    return f"{key} BETWEEN {lower} AND {upper}", lambda k: lower <= k <= upper


def lookup_predicate(
    rng: random.Random, expr: str, typ: str, values: list[int]
) -> tuple[str, Callable[[int | None], bool]]:
    """A random lookup on an integer expression from Table.lookup_exprs, as
    SQL and as an equivalent Python function of the expression's value."""

    def probe() -> int:
        return rng.choice(values or [0]) + rng.choice([0, 0, 0, -1, 1])

    kind = rng.randrange(4)
    if kind == 0:
        v = probe()
        return f"{expr} = {v}", lambda x: x == v
    if kind == 1:
        vs = {probe() for _ in range(rng.randint(1, 5))}
        return f"{expr} IN ({', '.join(map(str, vs))})", lambda x: x in vs
    if kind == 2:
        ors = [[probe() for _ in range(rng.randint(1, 2))] for _ in range(3)]
        sql = " OR ".join(
            "(" + " AND ".join(f"{expr} = {v}" for v in ands) + ")" for ands in ors
        )
        return sql, lambda x: any(all(x == v for v in ands) for ands in ors)
    # Unless a == b the first branch is a contradiction, which literal
    # constraints must also find through the extra cast.
    a, b, c = probe(), probe(), probe()
    return (
        f"({expr} = {a} AND {expr}::{WIDENING_CAST[typ]} = {b}) OR {expr} = {c}",
        lambda x: x == a == b or x == c,
    )


def run_tracked_write(
    exe: Executor,
    table: Table,
    transform: Callable[[list[list[Any]]], list[list[Any]]],
    run_write: Callable[[], Any],
) -> bool:
    """Submit and track one mutation under the table lock."""
    if table.pending_writer is not None:
        return False
    writer = exe.register_writer()
    if writer is None:
        return False
    could_have_committed = exe.autocommit
    try:
        run_write()
        if not exe.autocommit:
            could_have_committed = True
            exe.commit(http=Http.NO)
    except QueryError as e:
        if could_have_committed and not _write_definitely_failed(e):
            table.commit_write(transform, pending_writer=writer)
            # The worker closes this session on reconnect. Until it is gone
            # the server can still apply the write after a successful read.
            exe.reconnect_next = True
            exe.log(f"ambiguous write on {table} from session {writer.id}: {e.msg}")
        raise
    table.commit_write(transform)
    return True


class SelectAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
                "timed out before ingesting the source's visible frontier when real-time-recency query issued",
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def verify_table(
        self, exe: Executor, table: Table, quiesced: bool, serializable: bool = False
    ) -> list[Any] | None:
        """Verify the table and its shadows and return the base rows for this snapshot.

        A strict read must match a version between the two samples. Writers
        hold the table lock through commit and publication, so the first sample
        includes all earlier commits and the second waits for any write the
        read could observe. A SERIALIZABLE read may match an earlier version.

        To resolve an uncertain write, the caller must fence its session and
        hold the table lock through a strict read with `quiesced=True`.
        """
        columns = table.columns
        projection = correctness_projection(columns)
        if quiesced:
            lo = table.version
        else:
            with table.lock:
                lo = table.version

        # All reads run in one transaction, so they share a timestamp: the
        # shadow objects must agree with the table exactly, no matter what
        # commits concurrently. The table read is served from the default
        # index on the quickstart cluster or from persist depending on the
        # session's cluster, the view reads exercise dataflow-maintained
        # persist shards.
        table_rows = exe.execute(
            f"SELECT {projection} FROM {table}",
            explainable=False,
            http=Http.NO,
            fetch=True,
        )
        mv_rows = cnt_rows = nokey_rows = agg_rows = view_rows = refresh_rows = None
        if not table.temp:
            # Temp tables have no shadow objects, materialized views cannot
            # depend on temporary items.
            mv_rows = exe.execute(
                f"SELECT {projection} FROM {table.shadow_mv()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            cnt_rows = exe.execute(
                f"SELECT cnt FROM {table.shadow_cnt_mv()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            nokey_rows = exe.execute(
                f"SELECT {correctness_projection(columns[1:])} FROM {table.shadow_nokey_mv()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            agg_rows = exe.execute(
                f"SELECT cnt, mn, mx, sm FROM {table.shadow_agg_mv()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            view_rows = exe.execute(
                f"SELECT {projection} FROM {table.shadow_view()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            refresh_rows = exe.execute(
                f"SELECT {projection} FROM {table.shadow_refresh_mv()}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )

        if quiesced:
            window = [table.history[-1]]
            evicted = False
        else:
            with table.lock:
                hi = table.version
                min_version = 0 if serializable else lo
                evicted = table.history[0][0] > min_version
                window = [
                    (version, states)
                    for version, states in table.history
                    if min_version <= version <= hi
                ]

        if table_rows is None:
            # execute returns None when psycopg cannot parse a value in the
            # result. Materialize stored it fine, the client just cannot
            # represent it, so skip the comparison rather than fail on a
            # client-side limitation.
            return None
        actual = normalize_rows(table_rows, columns)

        matched_state = None
        for version, states in reversed(window):
            for state in states:
                if normalize_rows(state, columns, tracked=True) == actual:
                    matched_state = state
                    break
            if matched_state is not None:
                break
        if matched_state is None and evicted:
            # Eviction can hide the version the base read observed. The other
            # reads still share its snapshot.
            exe.log(f"{table} matches no retained state, read window incomplete")
        elif matched_state is None:
            newest = normalize_rows(window[-1][1][-1], columns, tracked=True)
            diff = DeepDiff(
                actual,
                newest,
                ignore_order=False,  # already sorted, so keep order stable
                verbose_level=2,  # shows where inside the object things differ
            )
            versions = [version for version, _ in window]
            raise AssertionError(
                f"{table} matches none of the tracked states of versions"
                f" {versions}, diff against the newest one:\n{diff.pretty()}"
            )

        if mv_rows is not None:
            actual_mv = normalize_rows(mv_rows, columns)
            if actual_mv != actual:
                diff = DeepDiff(actual_mv, actual, ignore_order=False, verbose_level=2)
                raise AssertionError(
                    f"{table.shadow_mv()} disagrees with {table} at the same"
                    f" timestamp:\n{diff.pretty()}"
                )
        if cnt_rows is not None:
            assert len(cnt_rows) == 1 and cnt_rows[0][0] == len(
                table_rows
            ), f"{table.shadow_cnt_mv()} returned {cnt_rows}, expected {len(table_rows)} for {table} at the same timestamp"
        if nokey_rows is not None:
            actual_nokey = normalize_rows(nokey_rows, columns[1:])
            expected_nokey = normalize_rows(
                [row[1:] for row in table_rows], columns[1:]
            )
            if actual_nokey != expected_nokey:
                diff = DeepDiff(
                    actual_nokey, expected_nokey, ignore_order=False, verbose_level=2
                )
                raise AssertionError(
                    f"{table.shadow_nokey_mv()} disagrees with {table} at the"
                    f" same timestamp:\n{diff.pretty()}"
                )
        if agg_rows is not None:
            # The reduce operator's output must match the aggregates computed
            # directly from the table read at the same timestamp. The key is a
            # unique bigint, so these are exact. sum(bigint) comes back as
            # numeric (Decimal), the rest as bigint; empty table yields NULLs.
            keys = [r[0] for r in table_rows]
            expected_agg = (
                len(keys),
                min(keys) if keys else None,
                max(keys) if keys else None,
                sum(keys) if keys else None,
            )
            assert len(agg_rows) == 1
            a_cnt, a_mn, a_mx, a_sm = agg_rows[0]
            actual_agg = (a_cnt, a_mn, a_mx, int(a_sm) if a_sm is not None else None)
            assert actual_agg == expected_agg, (
                f"{table.shadow_agg_mv()} returned {actual_agg}, expected"
                f" {expected_agg} for {table} at the same timestamp"
            )
        if view_rows is not None:
            actual_view = normalize_rows(view_rows, columns)
            if actual_view != actual:
                diff = DeepDiff(
                    actual_view, actual, ignore_order=False, verbose_level=2
                )
                raise AssertionError(
                    f"{table.shadow_view()} disagrees with {table} at the same"
                    f" timestamp:\n{diff.pretty()}"
                )
        if refresh_rows is not None:
            # The REFRESH EVERY view serves the table as of its last refresh
            # tick, which must be SOME committed state: match against the
            # whole retained history. No match only proves a bug while the
            # history is complete, the refresh may lag behind eviction.
            actual_refresh = normalize_rows(refresh_rows, columns)
            if quiesced:
                full_history = list(table.history)
            else:
                with table.lock:
                    full_history = list(table.history)
            matched_refresh = any(
                normalize_rows(state, columns, tracked=True) == actual_refresh
                for _version, states in full_history
                for state in states
            )
            if not matched_refresh:
                if full_history[0][0] > 0:
                    exe.log(
                        f"{table.shadow_refresh_mv()} matches no retained"
                        " state, history incomplete, skipping check"
                    )
                else:
                    diff = DeepDiff(
                        actual_refresh,
                        normalize_rows(full_history[-1][1][-1], columns, tracked=True),
                        ignore_order=False,
                        verbose_level=2,
                    )
                    raise AssertionError(
                        f"{table.shadow_refresh_mv()} matches no committed"
                        f" state of {table} (versions"
                        f" {[v for v, _ in full_history]}), diff against the"
                        f" newest one:\n{diff.pretty()}"
                    )

        if quiesced:
            assert matched_state is not None
            table.collapse_to(matched_state)
        return table_rows

    def verify_tlp(self, exe: Executor, table: Table) -> None:
        """Ternary-logic partitioning oracle. For any predicate `p`, every row
        of the table falls in exactly one of `p` TRUE, `p` FALSE, `p` NULL, so
        those three filtered reads must together reconstruct the unfiltered
        read. All four run in one transaction (STRICT SERIALIZABLE), so they
        share a timestamp and the comparison holds regardless of concurrent
        writes. No tracked model is consulted, so this checks the filter and
        index-lookup paths directly.

        `p` is an arbitrary generated boolean expression: if it errors at
        runtime it errors identically in all three filtered reads (the worker
        tolerates the error via errors_to_ignore), so a partial partition can
        never be observed."""
        columns = table.columns
        projection = correctness_projection(columns)
        pred = expression(Boolean, columns, self.rng, kind=ExprKind.ALL)

        def read(where: str) -> list[tuple[Any, ...]] | None:
            rows = exe.execute(
                f"SELECT {projection} FROM {table} WHERE {where}",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            if rows is None:
                return None
            return [
                tuple(normalize_value(v, col.data_type) for v, col in zip(r, columns))
                for r in rows
            ]

        whole = read("true")
        part_true = read(f"({pred}) = true")
        part_false = read(f"({pred}) = false")
        part_null = read(f"({pred}) IS NULL")
        if any(part is None for part in (whole, part_true, part_false, part_null)):
            # A value the client cannot parse; skip rather than fail on a
            # client-side limitation.
            return
        assert whole is not None
        partitioned = Counter(part_true) + Counter(part_false) + Counter(part_null)
        if partitioned != Counter(whole):
            diff = DeepDiff(
                sorted(partitioned.elements(), key=_row_sort_key),
                sorted(whole, key=_row_sort_key),
                ignore_order=False,
                verbose_level=2,
            )
            raise AssertionError(
                f"TLP mismatch on {table}: partitions of predicate `{pred}`"
                f" do not reconstruct the table.\n{diff.pretty()}"
            )

    def verify_query_surface(
        self, exe: Executor, table: Table, table_rows: list[Any]
    ) -> None:
        """Same-timestamp differential oracles over the SQL query surface.

        `table_rows` is the raw base read of `table` from the still-open
        transaction, so every derived query here shares its timestamp and must
        agree with a Python evaluation over the base read, no matter what
        commits concurrently. Each call runs a small random sample of the
        oracles to bound the transaction's lifetime."""
        columns = table.columns
        projection = correctness_projection(columns)
        key = columns[0].name(True)
        keys = [row[0] for row in table_rows]
        keyset = set(keys)
        # The harness assigns unique keys, but stay sound if that ever
        # changes: order/join/window oracles need a total order.
        unique_keys = len(keys) == len(keyset)
        base = Counter(_canon_row(row, columns) for row in table_rows)

        def read_ms(
            query: str, cols: list[Column]
        ) -> "Counter[tuple[Any, ...]] | None":
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return None
            return Counter(_canon_row(row, cols) for row in rows)

        def check_ms(
            what: str,
            query: str,
            expected: "Counter[tuple[Any, ...]]",
            cols: list[Column] = columns,
        ) -> None:
            actual = read_ms(query, cols)
            if actual is None:
                return
            if actual != expected:
                diff = DeepDiff(
                    sorted(actual.elements(), key=_row_sort_key),
                    sorted(expected.elements(), key=_row_sort_key),
                    ignore_order=False,
                    verbose_level=2,
                )
                raise AssertionError(
                    f"{what} oracle mismatch on {table} for `{query}`,"
                    f" diff against expected:\n{diff.pretty()}"
                )

        def oracle_order_limit() -> None:
            desc = self.rng.choice([True, False])
            limit = self.rng.randint(0, len(table_rows) + 2)
            offset = self.rng.randint(0, 3)
            query = (
                f"SELECT {projection} FROM {table} ORDER BY {key}"
                f"{' DESC' if desc else ' ASC'} LIMIT {limit} OFFSET {offset}"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = [_canon_row(row, columns) for row in rows]
            ordered = sorted(table_rows, key=lambda row: row[0], reverse=desc)
            expected = [
                _canon_row(row, columns) for row in ordered[offset : offset + limit]
            ]
            if actual != expected:
                raise AssertionError(
                    f"ORDER BY/LIMIT oracle mismatch on {table} for `{query}`:"
                    f"\ngot      {actual}\nexpected {expected}"
                )

        def oracle_distinct() -> None:
            value_columns = columns[1:]
            query = (
                f"SELECT DISTINCT {correctness_projection(value_columns)}"
                f" FROM {table}"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = [_canon_row(row, value_columns) for row in rows]
            actual_set = set(actual)
            if len(actual) != len(actual_set):
                raise AssertionError(
                    f"DISTINCT oracle on {table}: `{query}` returned"
                    f" duplicate rows: {sorted(actual, key=_row_sort_key)}"
                )
            expected_set = {_canon_row(row[1:], value_columns) for row in table_rows}
            if actual_set != expected_set:
                raise AssertionError(
                    f"DISTINCT oracle mismatch on {table} for `{query}`:"
                    f"\ngot      {sorted(actual_set, key=_row_sort_key)}"
                    f"\nexpected {sorted(expected_set, key=_row_sort_key)}"
                )

        def oracle_group_by() -> None:
            col_index = self.rng.randrange(1, len(columns))
            col = columns[col_index]
            colref = (
                f"{col.name(True)}::text"
                if col.data_type in _TEXT_READBACK_TYPES
                else col.name(True)
            )
            having = self.rng.random() < 0.3
            query = (
                f"SELECT {colref}, count(*), min({key}), max({key}),"
                f" sum({key}) FROM {table} GROUP BY 1"
            )
            if having:
                query += " HAVING count(*) >= 2"
            if self.rng.random() < 0.3:
                # Hints must never change results.
                size = self.rng.choice([1, 16, 256])
                query += f" OPTIONS (AGGREGATE INPUT GROUP SIZE = {size})"
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            groups: dict[Any, list[int]] = {}
            for row in table_rows:
                group = _canon_cell(normalize_value(row[col_index], col.data_type))
                groups.setdefault(group, []).append(row[0])
            expected = {
                group: (len(ks), min(ks), max(ks), sum(ks))
                for group, ks in groups.items()
                if not having or len(ks) >= 2
            }
            actual = {}
            for row in rows:
                group = _canon_cell(normalize_value(row[0], col.data_type))
                if group in actual:
                    raise AssertionError(
                        f"GROUP BY oracle on {table}: `{query}` returned"
                        f" group {group!r} twice"
                    )
                actual[group] = (
                    row[1],
                    row[2],
                    row[3],
                    int(row[4]) if row[4] is not None else None,
                )
            if actual != expected:
                diff = DeepDiff(actual, expected, verbose_level=2)
                raise AssertionError(
                    f"GROUP BY oracle mismatch on {table} for `{query}`,"
                    f" diff against expected:\n{diff.pretty()}"
                )

        def oracle_filter_agg() -> None:
            modulus = self.rng.randint(1, 5)
            rest = self.rng.randrange(modulus)
            pred = f"{key} % {modulus} = {rest}"
            query = (
                f"SELECT count(*), count(*) FILTER (WHERE {pred}),"
                f" sum({key}) FILTER (WHERE {pred}) FROM {table}"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            matching = [k for k in keys if k % modulus == rest]
            expected = (
                len(keys),
                len(matching),
                sum(matching) if matching else None,
            )
            actual = (
                rows[0][0],
                rows[0][1],
                int(rows[0][2]) if rows[0][2] is not None else None,
            )
            if actual != expected:
                raise AssertionError(
                    f"FILTER aggregate oracle mismatch on {table} for"
                    f" `{query}`: got {actual}, expected {expected}"
                )

        def oracle_self_join() -> None:
            join = self.rng.choice(["JOIN", "LEFT JOIN", "FULL JOIN"])
            # Every key matches exactly itself, so any join type returns the
            # base rows (outer joins add nothing, both sides always match).
            query = (
                f"SELECT {correctness_projection_aliased(columns, 'a')}"
                f" FROM {table} AS a {join} {table} AS b ON a.{key} = b.{key}"
            )
            check_ms("self-join", query, base)

        def oracle_mult_join() -> None:
            modulus = self.rng.randint(1, 4)
            query = (
                f"SELECT a.{key}, b.{key} FROM {table} AS a"
                f" JOIN {table} AS b ON a.{key} % {modulus} = b.{key} % {modulus}"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = Counter((row[0], row[1]) for row in rows)
            expected = Counter(
                (k1, k2) for k1 in keys for k2 in keys if k1 % modulus == k2 % modulus
            )
            if actual != expected:
                raise AssertionError(
                    f"join-multiplicity oracle mismatch on {table} for"
                    f" `{query}`: got {sorted(actual.elements())}, expected"
                    f" {sorted(expected.elements())}"
                )

        def oracle_cross_join_series() -> None:
            count = self.rng.randint(1, 3)
            query = (
                f"SELECT {projection}, gs FROM {table},"
                f" generate_series(1, {count}) AS gs"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = Counter(_canon_row(row[:-1], columns) + (row[-1],) for row in rows)
            expected: Counter[tuple[Any, ...]] = Counter()
            for row in table_rows:
                for g in range(1, count + 1):
                    expected[_canon_row(row, columns) + (g,)] += 1
            if actual != expected:
                raise AssertionError(
                    f"CROSS JOIN generate_series oracle mismatch on {table}"
                    f" for `{query}`: got {sorted(actual.elements(), key=_row_sort_key)},"
                    f" expected {sorted(expected.elements(), key=_row_sort_key)}"
                )

        def oracle_set_ops() -> None:
            op = self.rng.choice(
                [
                    "UNION ALL",
                    "UNION",
                    "INTERSECT ALL",
                    "INTERSECT",
                    "EXCEPT ALL",
                    "EXCEPT",
                ]
            )
            query = (
                f"(SELECT {projection} FROM {table}) {op}"
                f" (SELECT {projection} FROM {table})"
            )
            if op == "UNION ALL":
                expected = base + base
            elif op == "INTERSECT ALL":
                expected = base
            elif op in ("UNION", "INTERSECT"):
                expected = Counter(set(base))
            else:  # EXCEPT [ALL]: self-difference is empty
                expected = Counter()
            check_ms(f"set-operation {op}", query, expected)

        def oracle_subquery() -> None:
            variant = self.rng.randrange(3)
            if variant == 0:
                query = (
                    f"SELECT {projection} FROM {table}"
                    f" WHERE {key} IN (SELECT {key} FROM {table})"
                )
            elif variant == 1:
                query = (
                    f"SELECT {correctness_projection_aliased(columns, 'o')}"
                    f" FROM {table} AS o WHERE EXISTS"
                    f" (SELECT 1 FROM {table} AS i WHERE i.{key} = o.{key})"
                )
            else:
                query = (
                    f"SELECT {projection} FROM {table} WHERE {key} NOT IN"
                    f" (SELECT {key} FROM {table} WHERE false)"
                )
            check_ms("subquery", query, base)

        def oracle_cte() -> None:
            query = (
                f"WITH cte AS (SELECT {projection} FROM {table})" f" SELECT * FROM cte"
            )
            check_ms("CTE identity", query, base)

        def oracle_wmr() -> None:
            # Transitive closure of key -> key + 1 starting at the minimum:
            # walks the run of consecutive keys, forcing one fixpoint
            # iteration per step. The Python replay is exact. On an empty
            # table min() is NULL and the closure stays {NULL}.
            query = (
                f"WITH MUTUALLY RECURSIVE reach (k int8) AS ("
                f"(SELECT min({key}) FROM {table})"
                f" UNION (SELECT k + 1 FROM reach"
                f" WHERE k + 1 IN (SELECT {key} FROM {table}))"
                f") SELECT k FROM reach"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = sorted((row[0] for row in rows), key=lambda k: (k is None, k))
            if not keys:
                expected = [None]
            else:
                k = min(keys)
                chain = [k]
                while k + 1 in keyset:
                    k += 1
                    chain.append(k)
                expected = chain
            if actual != expected:
                raise AssertionError(
                    f"WITH MUTUALLY RECURSIVE oracle mismatch on {table} for"
                    f" `{query}`: got {actual}, expected {expected}"
                )

        def oracle_window_fns() -> None:
            query = (
                f"SELECT {key}, row_number() OVER (ORDER BY {key}),"
                f" rank() OVER (ORDER BY {key}),"
                f" lag({key}) OVER (ORDER BY {key}),"
                f" lead({key}) OVER (ORDER BY {key}) FROM {table}"
            )
            rows = exe.execute(query, explainable=False, http=Http.NO, fetch=True)
            if rows is None:
                return
            actual = sorted(tuple(row) for row in rows)
            ordered = sorted(keys)
            expected = sorted(
                (
                    k,
                    i + 1,
                    i + 1,
                    ordered[i - 1] if i > 0 else None,
                    ordered[i + 1] if i + 1 < len(ordered) else None,
                )
                for i, k in enumerate(ordered)
            )
            if actual != expected:
                raise AssertionError(
                    f"window-function oracle mismatch on {table} for"
                    f" `{query}`: got {actual}, expected {expected}"
                )

        def oracle_point_lookup() -> None:
            if keys and self.rng.random() < 0.6:
                probe = self.rng.choice(keys)
            else:
                # Likely-absent key. Racy read of next_key is fine, any
                # bigint gives a valid probe.
                probe = table.next_key + self.rng.randrange(100)
            if self.rng.choice([True, False]):
                where = f"{key} = {probe}"
                pred = lambda k: k == probe
            else:
                span = self.rng.randrange(5)
                where = f"{key} BETWEEN {probe} AND {probe + span}"
                pred = lambda k: probe <= k <= probe + span
            query = f"SELECT {projection} FROM {table} WHERE {where}"
            expected = Counter(
                _canon_row(row, columns) for row in table_rows if pred(row[0])
            )
            check_ms("key lookup", query, expected)

        def oracle_index_lookup() -> None:
            # Prefer the indexed expressions, so the lookup can use an index.
            expr, pos, typ = self.rng.choice(
                table.lookup_indexes or table.lookup_exprs()
            )
            values = [row[pos] for row in table_rows if row[pos] is not None]
            where, pred = lookup_predicate(self.rng, expr, typ, values)
            expected = Counter(
                _canon_row(row, columns) for row in table_rows if pred(row[pos])
            )
            query = f"SELECT {projection} FROM {table} WHERE {where}"
            check_ms("index lookup", query, expected)

        def oracle_table_kw() -> None:
            # TABLE t returns raw (uncast) values; psycopg represents raw
            # intervals as timedelta, which the normalizer cannot compare, so
            # skip tables with interval columns.
            if any(col.data_type is Interval for col in columns):
                return
            check_ms("TABLE keyword", f"TABLE {table}", base)

        def oracle_prepared_bind() -> None:
            modulus = self.rng.randint(1, 5)
            rest = self.rng.randrange(modulus)
            self.stmt_id += 1
            name = f"vq{self.stmt_id}"
            exe.execute(
                f"PREPARE {name} AS SELECT {projection} FROM {table}"
                f" WHERE {key} % $1 = $2",
                explainable=False,
                http=Http.NO,
            )
            rows = exe.execute(
                f"EXECUTE {name} ({modulus}, {rest})",
                explainable=False,
                http=Http.NO,
                fetch=True,
            )
            exe.execute(f"DEALLOCATE {name}", explainable=False, http=Http.NO)
            if rows is None:
                return
            actual = Counter(_canon_row(row, columns) for row in rows)
            expected = Counter(
                _canon_row(row, columns)
                for row in table_rows
                if row[0] % modulus == rest
            )
            if actual != expected:
                raise AssertionError(
                    f"prepared-bind oracle mismatch on {table}"
                    f" (EXECUTE {name}({modulus}, {rest})):"
                    f" got {sorted(actual.elements(), key=_row_sort_key)},"
                    f" expected {sorted(expected.elements(), key=_row_sort_key)}"
                )

        def oracle_repeat_read() -> None:
            # Reads in one transaction share a timestamp, so re-reading the
            # table must reproduce the base read exactly (repeatable reads /
            # no phantoms), independent of any tracking.
            check_ms("repeatable-read", f"SELECT {projection} FROM {table}", base)

        oracles: list[tuple[Callable[[], None], bool]] = [
            (oracle_order_limit, True),
            (oracle_distinct, False),
            (oracle_group_by, False),
            (oracle_filter_agg, False),
            (oracle_self_join, True),
            (oracle_mult_join, False),
            (oracle_cross_join_series, False),
            (oracle_set_ops, False),
            (oracle_subquery, False),
            (oracle_cte, False),
            (oracle_wmr, False),
            (oracle_window_fns, True),
            (oracle_point_lookup, False),
            (oracle_index_lookup, False),
            (oracle_table_kw, False),
            (oracle_prepared_bind, False),
            (oracle_repeat_read, False),
        ]
        candidates = [
            oracle
            for oracle, needs_unique in oracles
            if unique_keys or not needs_unique
        ]
        for oracle in self.rng.sample(candidates, k=min(2, len(candidates))):
            oracle()

    def verify_http_read(self, exe: Executor, table: Table) -> None:
        """Read the key column over the HTTP SQL API (its own session and
        timestamp) and window-check the multiset against the tracked states.
        Covers the HTTP result path end to end."""
        if table.temp:
            return
        key = table.columns[0].name(True)
        with table.lock:
            lo = table.version
        query = f"SELECT {key} FROM {table};"
        try:
            result = requests.post(
                f"http://{exe.db.host}:{exe.db.ports['http' if exe.mz_service == 'materialized' else 'http2']}/api/sql",
                data=json.dumps({"query": query}),
                headers={"content-type": "application/json"},
                timeout=30,
            )
        except requests.exceptions.ReadTimeout:
            return
        except requests.exceptions.ConnectionError:
            if exe.db.scenario in (
                Scenario.Kill,
                Scenario.BackupRestore,
                Scenario.ZeroDowntimeDeploy,
            ):
                return
            raise
        if result.status_code != 200:
            raise QueryError(
                f"{result.status_code}: {result.text}", f"HTTP query: {query}"
            )
        payload = result.json()["results"][0]
        if "error" in payload:
            raise QueryError(
                f"HTTP {payload['error']['code']}: {payload['error']['message']}",
                query,
            )
        actual = Counter(int(row[0]) for row in payload["rows"])
        match_window_keys(exe, table, actual, lo, "HTTP read")

    def run(self, exe: Executor) -> bool:
        if correctness():
            exe.commit()
            table = self.rng.choice(exe.db.tables)

            with table.lock:
                writer = table.pending_writer
            quiesce = writer is not None and exe.writer_finished(writer)
            serializable = writer is None and self.rng.random() < 0.2
            # NOTE: real_time_recency stays off here. It only holds a read
            # back for external sources, and a table and its shadow objects
            # have none, so it would resolve to the minimum timestamp. Being
            # session state, it would also outlive this action and leave every
            # later action on this worker blocking on source ingestion, failing
            # with an RTR timeout that only this action tolerates.
            exe.set_isolation("SERIALIZABLE" if serializable else "STRICT SERIALIZABLE")
            if quiesce:
                with table.lock:
                    # A second reader may already have resolved this writer.
                    quiesce = table.pending_writer == writer
                    if quiesce:
                        table_rows = self.verify_table(exe, table, quiesced=True)
            if not quiesce:
                # Read without the lock so verification races the writers.
                table_rows = self.verify_table(
                    exe, table, quiesced=False, serializable=serializable
                )
                # Ternary-logic partitioning: for a random predicate, the rows
                # where it is true, false, and null must partition the table.
                # Independent of the tracked model and of the row contents, so
                # it catches filter/predicate/index-lookup bugs the row
                # comparison above cannot.
                if self.rng.choice([True, False]):
                    self.verify_tlp(exe, table)
            if table_rows is not None:
                # Still inside the read transaction: derived queries share its
                # timestamp and must agree with the base read.
                self.verify_query_surface(exe, table, table_rows)
            if self.rng.random() < 0.2:
                # Separate HTTP session, window-checked against the tracked
                # states rather than the open transaction.
                self.verify_http_read(exe, table)
        else:
            query = self.generate_select_query(exe, ExprKind.ALL)
            rtr = self.rng.choice([True, False])
            if rtr:
                exe.execute("SET REAL_TIME_RECENCY TO TRUE", explainable=False)
            try:
                # The SET only applies to the pg session, so the RTR query has
                # to run there too (http=Http.NO).
                if self.rng.choice([True, False]):
                    self.stmt_id += 1
                    self.exe_prepared(query, f"select{self.stmt_id}", exe)
                else:
                    exe.execute(
                        query,
                        explainable=True,
                        http=Http.NO if rtr else Http.RANDOM,
                        fetch=True,
                    )
            except QueryError:
                # A transactional session only staged the SET, the worker's
                # rollback discards it. An autocommit session committed it
                # right away, so it has to be reset here or real-time recency
                # stays on for the rest of the session, leaving every later
                # action that reads a source blocking on its ingestion and
                # failing with an RTR timeout that only this action tolerates.
                # The reset can itself fail, e.g. on a killed session, and must
                # not replace the read's error, so it forces a reconnect.
                if rtr and exe.autocommit:
                    try:
                        exe.execute("SET REAL_TIME_RECENCY TO FALSE", explainable=False)
                    except QueryError:
                        exe.reconnect_next = True
                raise
            if rtr:
                exe.execute("SET REAL_TIME_RECENCY TO FALSE", explainable=False)
        return True


class SQLsmithAction(Action):
    composition: Composition  # ty: ignore[incompatible-mutable-override]
    queries: list[str]

    def __init__(self, rng: random.Random, composition: Composition | None):
        super().__init__(rng, composition)
        self.queries = []
        assert self.composition

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(known_errors)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def refill_sqlsmith(self, exe: Executor) -> None:
        self.composition.silent = True
        seed = self.rng.randrange(2**31)
        try:
            result = self.composition.run(
                "sqlsmith",
                "--max-joins=0",
                "--target=host=materialized port=6875 dbname=materialize user=materialize",
                "--read-state",
                "--dry-run",
                "--max-queries=100",
                f"--seed={seed}",
                stdin=exe.db.sqlsmith_state,
                capture=True,
                capture_stderr=True,
                rm=True,
            )
            if result.returncode != 0:
                raise ValueError(
                    f"SQLsmith failed: {result.returncode} (seed {seed})\nStderr: {result.stderr}\nState: {exe.db.sqlsmith_state}"
                )
            try:
                data = json.loads(result.stdout)
                self.queries.extend(data["queries"])
            except:
                print(f"Loading json failed: {result.stdout}")
                # TODO(def-) SQLsmith sporadically fails to output
                # the entire json, I believe this to be a bug in the C++
                # json library used or the interaction with Python reading from
                # it. Ignore for now
                return
        except:
            if exe.db.scenario not in (
                Scenario.Kill,
                Scenario.BackupRestore,
                Scenario.ZeroDowntimeDeploy,
            ):
                raise
        finally:
            self.composition.silent = False

    def run(self, exe: Executor) -> bool:
        while not self.queries:
            self.refill_sqlsmith(exe)
        query = self.queries.pop()
        exe.execute(query, explainable=True, http=Http.RANDOM, fetch=True)
        return True


class CopyToS3Action(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
                "copy has been terminated because underlying relation",
                "Relation contains unimplemented arrow types",
                "Cannot encode the following columns/types",
                "timeout: error trying to connect",
                "cannot represent decimal value",  # parquet limitation
                "Cannot represent special numeric value",  # parquet limitation
                "Arrow interval type MonthDayNano to parquet that is not yet implemented",  # arrow-rs limitation
                "overflow i64 nanoseconds",  # arrow IntervalMonthDayNano limitation
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        db_objs = exe.db.db_objects()
        if not db_objs:
            return False
        obj = self.rng.choice(db_objs)
        obj_name = str(obj)
        with exe.db.lock:
            location = exe.db.s3_path
            exe.db.s3_path += 1
        format = "csv" if self.rng.choice([True, False]) else "parquet"
        s3_obj = None
        if self.rng.random() < 0.9:
            dts = [
                self.rng.choice(list(DATA_TYPES))
                for _ in range(self.rng.randint(1, 10))
            ]
            expressions = ", ".join(
                [expression(dt, obj.columns, self.rng) for dt in dts]
            )
        else:
            expressions = "*"
            # A verbatim dump of a table can later be loaded back into it by
            # CopyFromS3Action: the file's column names and types match the
            # table's exactly. Temp tables are session-scoped, so other
            # workers could not COPY INTO them.
            if isinstance(obj, Table) and not obj.temp:
                s3_obj = S3Object(str(location), "copytos3", format, obj)
        to_query = f"COPY (SELECT {expressions} FROM {obj_name} WHERE {expression(Boolean, obj.columns, self.rng)} LIMIT {self.rng.randint(0, 100)}) TO 's3://copytos3/{location}' WITH (AWS CONNECTION = aws_conn, FORMAT = '{format}')"

        exe.execute(to_query, explainable=False, http=Http.NO, fetch=False)
        if s3_obj is not None:
            with exe.db.lock:
                exe.db.s3_objects.append(s3_obj)
        return True


class CopyFromS3Action(Action):
    def applicable(self, exe: Executor) -> bool:
        # Correctness mode: the S3 file is a point-in-time dump whose exact
        # contents the tracker cannot know (COPY TO ran lock-free), so loading
        # it back is an untrackable write. See FINDINGS.md.
        return not correctness()

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                # CSV cannot distinguish NULL from the empty string, so the
                # roundtrip can produce NULLs for NOT NULL columns.
                "violates not-null constraint",
                "timeout: error trying to connect",
                # COPY TO CSV writes a large-year date that COPY FROM CSV then
                # fails to parse back.
                # See https://linear.app/materializeinc/issue/SS-345
                "expected_dur_like_tokens can only be called with",
                # TODO: Reenable when SS-361 is fixed. A COPY FROM without a
                # column list plans every target column as its DEFAULT, and
                # that projection only acts as identity by accident. Expression
                # memoization collapses two identical default literals, so any
                # table with two same-type nullable columns (their defaults are
                # identical typed nulls) decodes a shifted row. Shifts that are
                # type-incompatible fail here, type-compatible ones are
                # inserted silently.
                "failed to decode Row from a record batch",
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "COPY FROM's target table",
                    "does not exist",
                    # A concurrent drop of the target table or the cluster
                    # retires an in-flight COPY FROM as canceled, see
                    # cancel_pending_copy
                    "canceling statement due to user request",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # Prune entries whose source table was dropped concurrently.
            exe.db.s3_objects[:] = [
                o for o in exe.db.s3_objects if o.table in exe.db.tables
            ]
            candidates = [o for o in exe.db.s3_objects if o.table.num_rows < MAX_ROWS]
            if not candidates:
                return False
            s3_obj = self.rng.choice(candidates)
        table = s3_obj.table
        # TODO: Reenable the implicit column list when SS-361 is fixed:
        # https://linear.app/materializeinc/issue/SS-361
        columns = ", ".join(column.name(True) for column in s3_obj.columns)
        from_query = f"COPY INTO {table} ({columns}) FROM 's3://{s3_obj.bucket}/{s3_obj.key}' (FORMAT {s3_obj.format.upper()}, AWS CONNECTION = aws_conn)"
        exe.execute(from_query, explainable=False, http=Http.NO, fetch=False)
        # We don't know how many rows the file contained, resync the estimate
        # from the table itself.
        exe.execute(f"SELECT count(*) FROM {table}", http=Http.NO)
        table.num_rows = exe.cur.fetchall()[0][0]
        return True


class InsertAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        table = None
        if exe.insert_table is not None:
            for t in exe.db.tables:
                if t.table_id == exe.insert_table:
                    table = t
                    if table.num_rows >= MAX_ROWS:
                        (
                            exe.commit()
                            if self.rng.choice([True, False])
                            else exe.rollback()
                        )
                        table = None
                    break
            else:
                exe.commit() if self.rng.choice([True, False]) else exe.rollback()
        if not table:
            # Temp tables can only be written by their creating session
            tables = [
                table
                for table in exe.db.tables
                if table.num_rows < MAX_ROWS
                and (not table.temp or table in exe.temp_objects)
            ]
            if not tables:
                return False
            table = self.rng.choice(tables)

        num_rows = self.insert_batch_size(exe, table)
        if not num_rows:
            return False

        column_names = ", ".join(column.name(True) for column in table.columns)
        prepared = self.rng.choice([True, False])
        if prepared:
            self.stmt_id += 1
        if correctness():
            # Value columns only, the key is assigned under the lock.
            # Sometimes repeat an earlier row of this statement, so the table
            # holds rows that differ only in the key: projected through the
            # nokey shadow view they become true duplicates.
            value_rows: list[list[DataValue]] = []
            for _ in range(num_rows):
                if value_rows and self.rng.random() < 0.25:
                    value_rows.append(list(self.rng.choice(value_rows)))
                else:
                    value_rows.append(
                        [column.value(self.rng) for column in table.columns[1:]]
                    )

            # Sometimes split the batch over several INSERT statements in one
            # write-only transaction. They commit atomically at one timestamp,
            # so they are tracked as ONE version: a concurrent reader that
            # observes a prefix of the statements fails its window check.
            multi = (
                not exe.autocommit and len(value_rows) >= 2 and self.rng.random() < 0.3
            )
            if multi:
                prepared = False

            def run_write() -> None:
                if prepared:
                    self.exe_prepared(queries[0], f"insert{self.stmt_id}", exe)
                else:
                    # Stay on the main connection so the commit inside
                    # run_tracked_write decides the write's outcome atomically
                    # with the tracking update. An HTTP insert commits on a
                    # separate session.
                    for query in queries:
                        exe.execute(query, http=Http.NO)

            with table.lock:
                rows = []
                for v in value_rows:
                    rows.append([DataValue(table.next_key, str(table.next_key))] + v)
                    table.next_key += 1
                if multi:
                    cut = self.rng.randint(1, len(rows) - 1)
                    chunks = [rows[:cut], rows[cut:]]
                else:
                    chunks = [rows]
                queries = [
                    f"INSERT INTO {table} ({column_names}) VALUES "
                    + ", ".join(f"({', '.join(c.inquery for c in v)})" for v in chunk)
                    for chunk in chunks
                ]
                values = [[c.value for c in v] for v in rows]
                applied = run_tracked_write(
                    exe,
                    table,
                    lambda state: state + [list(v) for v in values],
                    run_write,
                )
            if not applied:
                return False
        else:
            rows = []
            for i in range(num_rows):
                rows.append([column.value(self.rng) for column in table.columns])
            all_rows = ", ".join(f"({', '.join([c.inquery for c in v])})" for v in rows)
            query = f"INSERT INTO {table} ({column_names}) VALUES {all_rows}"
            if prepared:
                self.exe_prepared(query, f"insert{self.stmt_id}", exe)
            else:
                exe.execute(query, http=Http.RANDOM)
            table.num_rows += num_rows
        exe.insert_table = table.table_id
        return True


class InsertSelectAction(Action):
    """INSERT INTO ... SELECT ... FROM ... WHERE ..., the read-dependent INSERT.

    A constant VALUES list is a blind write. Only a source query over a
    persisted collection makes the statement a read-then-write, which is the
    branch this action exists to cover."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "canceling statement due to statement timeout",
                OCC_CONTENTION_EXHAUSTED_ERROR,
                # A random expression can evaluate to NULL (e.g. a map-key
                # miss) even for a NOT NULL column, which is a legitimate
                # rejection. The base list only ignores it for DDL complexity.
                "violates not-null constraint",
            ]
        )
        if exe.db.complexity == Complexity.DDL or exe.db.scenario == Scenario.Rename:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def run_tracked(self, exe: Executor) -> bool:
        """Correctness mode: INSERT .. SELECT with constant value columns and
        sequentially assigned keys. Holding both table locks makes the write
        replayable: the source's tracked state cannot change, so the inserted
        row count is exactly min(LIMIT, source rows)."""
        tables = [
            table
            for table in exe.db.tables
            if not table.temp or table in exe.temp_objects
        ]
        writable = [table for table in tables if table.num_rows < MAX_ROWS]
        if not writable:
            return False
        target = self.rng.choice(writable)
        source = self.rng.choice(tables)
        column_names = ", ".join(column.name(True) for column in target.columns)
        literals = [column.value(self.rng) for column in target.columns[1:]]
        # The statement's read of the source must see exactly the tracked
        # state, so pin linearizability (another action may have weakened the
        # session's isolation).
        exe.set_isolation("STRICT SERIALIZABLE")
        # Deduplicate (self-insert) and order by table_id: every multi-lock
        # acquisition must use the same order or two of these deadlock.
        ordered = sorted(
            {t.table_id: t for t in (target, source)}.values(),
            key=lambda t: t.table_id,
        )
        with contextlib.ExitStack() as stack:
            for t in ordered:
                stack.enter_context(t.lock)
            available = MAX_ROWS - target.num_rows
            if available <= 0:
                return False
            source_states = source.current_states()
            if len(source_states) > 1:
                # An earlier write's outcome is unknown, so the source row
                # count (and thus the insert) is not replayable.
                return False
            limit = self.rng.randint(0, min(10, available))
            num_rows = min(limit, len(source_states[0]))
            key_expr = f"{target.next_key} + row_number() OVER () - 1"
            select_exprs = ", ".join(
                [key_expr]
                + [
                    f"({literal.inquery})::{column.data_type.name()}"
                    for literal, column in zip(literals, target.columns[1:])
                ]
            )
            query = (
                f"INSERT INTO {target} ({column_names})"
                f" SELECT {select_exprs} FROM (SELECT 1 FROM {source} LIMIT {limit}) AS input"
            )
            new_rows = [
                [target.next_key + i] + [literal.value for literal in literals]
                for i in range(num_rows)
            ]
            target.next_key += num_rows

            def run_write() -> None:
                exe.execute(query, http=Http.NO)

            return run_tracked_write(
                exe,
                target,
                lambda state: state + [list(row) for row in new_rows],
                run_write,
            )

    def run(self, exe: Executor) -> bool:
        if correctness():
            return self.run_tracked(exe)
        # Temp tables can only be read and written by their creating session
        tables = [
            table
            for table in exe.db.tables
            if table.num_rows < MAX_ROWS
            and (not table.temp or table in exe.temp_objects)
        ]
        if not tables:
            return False
        table = self.rng.choice(tables)
        # Reading the insert target itself is the most contended shape a
        # read-then-write can have. A view is the opposite: the target is
        # written but not read, so a REFRESH view alone pins the selection's
        # frontier, see `Action.view_predicate`.
        sources = tables + [
            view
            for view in exe.db.views
            if view.read_then_write_input
            and (not view.temp or view in exe.temp_objects)
        ]
        source = table if self.rng.choice([True, False]) else self.rng.choice(sources)

        column_names = ", ".join(column.name(True) for column in table.columns)
        # The cast is an identity cast: `expression` returns the requested type
        # and `Column.create` declares the column with the same type name. It is
        # there so an expression that degenerates to a bare literal projects the
        # column's type rather than an untyped literal the INSERT would have to
        # coerce.
        expressions = ", ".join(
            f"({expression(column.data_type, source.columns, self.rng, kind=ExprKind.WRITE)})::{column.data_type.name()}"
            for column in table.columns
        )
        # The LIMIT keeps a self-insert from doubling the table on every
        # attempt.
        limit = self.insert_batch_size(exe, table)
        if not limit:
            return False
        query = (
            f"INSERT INTO {table} ({column_names}) SELECT {expressions} FROM {source}"
            f" WHERE {expression(Boolean, source.columns, self.rng, kind=ExprKind.WRITE)}"
            f" LIMIT {limit}"
        )
        if self.rng.choice([True, False]):
            self.stmt_id += 1
            self.exe_prepared(query, f"insert_select{self.stmt_id}", exe)
        else:
            exe.execute(query, http=Http.RANDOM)
        # The source query decides how many rows landed, and the statement may
        # have run as a prepared statement or over HTTP/WS, where the cursor's
        # rowcount is meaningless. Resync the estimate from the table. It only
        # gates insert-type actions, so races with concurrent writers are fine.
        exe.execute(f"SELECT count(*) FROM {table}", http=Http.NO)
        table.num_rows = exe.cur.fetchall()[0][0]
        return True


class CopyFromStdinAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "COPY FROM's target table",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        table = None
        if exe.insert_table is not None:
            for t in exe.db.tables:
                if t.table_id == exe.insert_table:
                    table = t
                    if table.num_rows >= MAX_ROWS:
                        (
                            exe.commit()
                            if self.rng.choice([True, False])
                            else exe.rollback()
                        )
                        table = None
                    break
            else:
                exe.commit() if self.rng.choice([True, False]) else exe.rollback()
        if not table:
            # Temp tables can only be written by their creating session
            tables = [
                table
                for table in exe.db.tables
                if table.num_rows < MAX_ROWS
                and (not table.temp or table in exe.temp_objects)
            ]
            if not tables:
                return False
            table = self.rng.choice(tables)

        num_rows = self.insert_batch_size(exe, table)
        if not num_rows:
            return False

        query = f"COPY INTO {table} FROM STDIN"
        if correctness():
            value_rows = []
            for _ in range(num_rows):
                if value_rows and self.rng.random() < 0.25:
                    value_rows.append(list(self.rng.choice(value_rows)))
                else:
                    value_rows.append(
                        [column.value(self.rng).value for column in table.columns[1:]]
                    )
            with table.lock:
                values = []
                for v in value_rows:
                    values.append([table.next_key] + v)
                    table.next_key += 1
                applied = run_tracked_write(
                    exe,
                    table,
                    lambda state: state + [list(v) for v in values],
                    lambda: exe.copy(query, values),
                )
            if not applied:
                return False
        else:
            values = []
            for i in range(num_rows):
                values.append(
                    [column.value(self.rng).value for column in table.columns]
                )
            exe.copy(query, values)
            table.num_rows += num_rows
        exe.insert_table = table.table_id
        return True


class InsertReturningAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        # A constant INSERT is a blind write, but RETURNING takes it off that
        # fast path and makes it a read-then-write.
        result.append(OCC_CONTENTION_EXHAUSTED_ERROR)
        # The RETURNING expressions re-render the fully-qualified table and
        # column names, so a concurrent schema or table rename landing between
        # the INSERT target and the RETURNING clause leaves the two referring to
        # different names and the query fails with "does not exist". Same class
        # as UpdateAction/DeleteAction.
        if exe.db.complexity == Complexity.DDL or exe.db.scenario == Scenario.Rename:
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        table = None
        if exe.insert_table is not None:
            for t in exe.db.tables:
                if t.table_id == exe.insert_table:
                    table = t
                    if table.num_rows >= MAX_ROWS:
                        (
                            exe.commit()
                            if self.rng.choice([True, False])
                            else exe.rollback()
                        )
                        table = None
                    break
            else:
                exe.commit() if self.rng.choice([True, False]) else exe.rollback()
        if not table:
            # Temp tables can only be written by their creating session
            tables = [
                table
                for table in exe.db.tables
                if table.num_rows < MAX_ROWS
                and (not table.temp or table in exe.temp_objects)
            ]
            if not tables:
                return False
            table = self.rng.choice(tables)

        num_rows = self.insert_batch_size(exe, table)
        if not num_rows:
            return False

        column_names = ", ".join(column.name(True) for column in table.columns)
        returning_exprs = []
        if self.rng.random() < 0.5:
            returning_exprs += [
                expression(
                    self.rng.choice(list(DATA_TYPES)),
                    table.columns,
                    self.rng,
                    kind=ExprKind.WRITE,
                )
                for i in range(self.rng.randint(1, 10))
            ]
        elif self.rng.choice([True, False]):
            returning_exprs.append("*")
        returning = (
            f" RETURNING {', '.join(returning_exprs)}" if returning_exprs else ""
        )
        prepared = self.rng.choice([True, False])
        if prepared:
            self.stmt_id += 1
        if correctness():
            value_rows: list[list[DataValue]] = []
            for _ in range(num_rows):
                if value_rows and self.rng.random() < 0.25:
                    value_rows.append(list(self.rng.choice(value_rows)))
                else:
                    value_rows.append(
                        [column.value(self.rng) for column in table.columns[1:]]
                    )

            def run_write() -> None:
                if prepared:
                    self.exe_prepared(query, f"insert_returning{self.stmt_id}", exe)
                else:
                    # Keep the write on the main connection, as in InsertAction.
                    exe.execute(query, http=Http.NO)

            with table.lock:
                rows = []
                for v in value_rows:
                    rows.append([DataValue(table.next_key, str(table.next_key))] + v)
                    table.next_key += 1
                all_column_values = ", ".join(
                    f"({', '.join(c.inquery for c in v)})" for v in rows
                )
                query = (
                    f"INSERT INTO {table} ({column_names})"
                    f" VALUES {all_column_values}{returning}"
                )
                values = [[c.value for c in v] for v in rows]
                applied = run_tracked_write(
                    exe,
                    table,
                    lambda state: state + [list(v) for v in values],
                    run_write,
                )
            if not applied:
                return False
        else:
            rows = []
            for i in range(num_rows):
                rows.append([column.value(self.rng) for column in table.columns])
            all_column_values = ", ".join(
                f"({', '.join(c.inquery for c in v)})" for v in rows
            )
            query = (
                f"INSERT INTO {table} ({column_names})"
                f" VALUES {all_column_values}{returning}"
            )
            if prepared:
                self.exe_prepared(query, f"insert_returning{self.stmt_id}", exe)
            else:
                exe.execute(query, http=Http.RANDOM)
            table.num_rows += num_rows
        exe.insert_table = table.table_id
        return True


class CopyToStdoutAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                # A prior statement in the read transaction routed it to
                # mz_catalog_server, where this COPY of a user object is
                # rejected.
                'is not allowed from the "mz_catalog_server" cluster',
                # BINARY format is deliberately kept in the mix even though
                # some types (e.g. map) have no binary output function.
                "no binary output function available for type",
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        if correctness():
            # Window-check the COPY TO STDOUT encoder path. Only the key
            # column is exported: bigints round-trip through the text and csv
            # encodings without canonicalization pitfalls.
            tables = [
                table
                for table in exe.db.tables
                if not table.temp or table in exe.temp_objects
            ]
            if not tables:
                return False
            table = self.rng.choice(tables)
            key = table.columns[0].name(True)
            # The window below is only sound for a fresh linearizable read:
            # close any open transaction (its timestamp may predate `lo`) and
            # pin the isolation another action may have weakened.
            exe.commit(http=Http.NO)
            exe.set_isolation("STRICT SERIALIZABLE")
            with table.lock:
                lo = table.version
            format = self.rng.choice(["TEXT", "CSV"])
            query = f"COPY (SELECT {key} FROM {table}) TO STDOUT WITH (FORMAT {format})"
            output = bytearray()
            exe.copy_to_stdout(query, output)
            actual = Counter(int(line) for line in output.splitlines())
            match_window_keys(exe, table, actual, lo, f"COPY TO STDOUT ({format})")
            return True
        obj = self.rng.choice(exe.db.db_objects())
        query = f"COPY (SELECT * FROM {obj} LIMIT {self.rng.randint(0, 100)}) TO STDOUT"
        if self.rng.choice([True, False]):
            format = self.rng.choice(["TEXT", "CSV", "BINARY"])
            query += f" WITH (FORMAT {format})"
        exe.copy_to_stdout(query)
        return True


class SourceInsertAction(Action):
    """Feed one workload transaction to a random CDC source's upstream system.

    Unlike the table DML actions this carries no MAX_ROWS gate, because a
    `data_ingest` workload bounds its own upstream table: the upsert workloads
    only ever write key 0, and the delete-at-end-of-day workloads insert
    `Records.SOME` keys and then delete exactly those keys again, so the table
    oscillates and every cycle nets to zero. A gate could only ever misfire.
    `next()` has already consumed a transaction by the time a row count could be
    checked, so refusing to run it would drop one half of an insert/delete pair
    and leave the count drifting away from the upstream table for the rest of the
    run. A workload that grows without bound would need a different mechanism,
    not a row count, since `MySqlSource.prepopulate_rows` already puts up to
    30,000 rows upstream before the source is even created."""

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            sources = (
                exe.db.kafka_sources
                + exe.db.postgres_sources
                + exe.db.mysql_sources
                + exe.db.sql_server_sources
            )
            if not sources:
                return False
            source = self.rng.choice(sources)
        with source.lock:
            if source not in [
                *exe.db.kafka_sources,
                *exe.db.postgres_sources,
                *exe.db.mysql_sources,
                *exe.db.sql_server_sources,
            ]:
                return False

            source.executor.run(next(source.generator), logging_exe=exe)
        return True


class UpdateAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "canceling statement due to statement timeout",
                OCC_CONTENTION_EXHAUSTED_ERROR,
                # A random SET expression can evaluate to NULL (e.g. a map-key
                # miss) even for a NOT NULL column. That is a legitimate
                # rejection, not a bug, and the column type can't be coerced
                # away without breaking bare-literal casts (e.g. text->bytea).
                # The base list ignores this only for DDL complexity, UPDATE
                # can hit it in any complexity.
                "violates not-null constraint",
            ]
        )

        if exe.db.complexity == Complexity.DDL or exe.db.scenario == Scenario.Rename:
            result.extend(
                [
                    "does not exist",
                ]
            )
        return result

    def run(self, exe: Executor) -> bool:
        if correctness():
            table = self.rng.choice(exe.db.tables)
            # Never SET the key column, the tracking relies on its uniqueness.
            col_index = self.rng.randrange(1, len(table.columns))
            column = table.columns[col_index]
            new_value = column.value(self.rng)
            with table.lock:
                # An arbitrary SET expression or WHERE clause cannot be
                # replayed against the tracked rows, so set one column to a
                # literal for the rows matching a replayable key predicate.
                query = f"UPDATE {table} SET {column.name(True)} = {new_value.inquery}"
                if self.rng.random() < 0.8:
                    pred_sql, pred_fn = key_predicate(self.rng, table)
                    query += f" WHERE {pred_sql}"
                else:
                    pred_fn = lambda k: True

                def transform(state: list[list[Any]]) -> list[list[Any]]:
                    for row in state:
                        if pred_fn(row[0]):
                            row[col_index] = new_value.value
                    return state

                applied = run_tracked_write(
                    exe, table, transform, lambda: exe.execute(query, http=Http.NO)
                )
            if not applied:
                return False
        else:
            table = None
            if exe.insert_table is not None:
                for t in exe.db.tables:
                    if t.table_id == exe.insert_table:
                        table = t
                        break
            if not table:
                # Temp tables can only be written by their creating session
                tables = [
                    table
                    for table in exe.db.tables
                    if not table.temp or table in exe.temp_objects
                ]
                if not tables:
                    return False
                table = self.rng.choice(tables)

            set_columns = self.rng.sample(
                table.columns, self.rng.randint(1, len(table.columns))
            )
            set_clause = ", ".join(
                f"{c.name(True)} = {expression(c.data_type, table.columns, self.rng, kind=ExprKind.WRITE)}"
                for c in set_columns
            )
            predicate = expression(
                Boolean, table.columns, self.rng, kind=ExprKind.WRITE
            )
            if self.rng.random() < 0.2:
                view_predicate = self.view_predicate(exe, table)
                if view_predicate:
                    predicate = f"({predicate}) AND {view_predicate}"
            query = f"UPDATE {table} SET {set_clause} WHERE {predicate}"
            if self.rng.choice([True, False]):
                self.stmt_id += 1
                self.exe_prepared(query, f"update{self.stmt_id}", exe)
            else:
                exe.execute(query, http=Http.RANDOM)
            exe.insert_table = table.table_id
        return True


class ReadThenWriteCounterUpdateAction(Action):
    """Increment the dedicated single-row counter with a read-then-write UPDATE.

    Every worker aims at the same row, so these statements contend with each
    other on whichever read-then-write path is enabled. Each attempt's outcome is
    recorded so that the end-of-run check can bound the counter's value, see
    `ReadThenWriteCounter`."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "canceling statement due to statement timeout",
            # Extreme contention on one row is what this action creates, so
            # exhausting the retry budget is an expected outcome here.
            OCC_CONTENTION_EXHAUSTED_ERROR,
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        counter = exe.db.read_then_write_counter
        # pg wire only (http=Http.NO): the oracle needs an unambiguous outcome
        # per attempt, and on the HTTP and WS paths a client-side timeout or a
        # dropped response leaves it undecided far more often.
        try:
            exe.execute(f"UPDATE {counter} SET v = v + 1 WHERE id = 1", http=Http.NO)
        except QueryError as e:
            counter.record_failure(e.msg)
            raise
        except Exception:
            # Not a query error, so there is no error text to classify. Recording
            # it as undecided keeps the tally complete: an unrecorded attempt
            # that did commit would break the upper bound.
            counter.record_unknown()
            raise
        counter.record_committed()
        return True


class DeleteAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = [
            "canceling statement due to statement timeout",
            OCC_CONTENTION_EXHAUSTED_ERROR,
        ] + super().errors_to_ignore(exe)
        # The predicate can name a view, which DDL drops concurrently.
        if exe.db.complexity == Complexity.DDL or exe.db.scenario == Scenario.Rename:
            errors += ["does not exist"]
        return errors

    def run(self, exe: Executor) -> bool:
        if correctness():
            table = self.rng.choice(exe.db.tables)
            with table.lock:
                # An arbitrary WHERE clause cannot be replayed against the
                # tracked rows, so delete either everything or the rows
                # matching a replayable key predicate.
                query = f"DELETE FROM {table}"
                if self.rng.random() < 0.8:
                    pred_sql, pred_fn = key_predicate(self.rng, table)
                    query += f" WHERE {pred_sql}"

                    def transform(state: list[list[Any]]) -> list[list[Any]]:
                        return [row for row in state if not pred_fn(row[0])]

                else:
                    transform = lambda state: []
                applied = run_tracked_write(
                    exe,
                    table,
                    transform,
                    lambda: exe.execute(query, http=Http.NO),
                )
            return applied

        # Temp tables can only be written by their creating session
        tables = [
            table
            for table in exe.db.tables
            if not table.temp or table in exe.temp_objects
        ]
        if not tables:
            return False
        table = self.rng.choice(tables)
        query = f"DELETE FROM {table}"
        using_tables = [
            t
            for t in exe.db.tables
            if t != table and (not t.temp or t in exe.temp_objects)
        ]
        # TODO: Drop the RepeatRow gate once DB-217 is fixed.
        # DELETE .. USING lowers to a semijoin whose DistinctBy can leave the
        # target table with a net-negative row, and every later reader of that
        # table then surfaces the corruption. Tolerating that class outside
        # RepeatRow would blind the DML and DDL complexities to every genuine
        # negative-accumulation finding, so the variant only runs in the one
        # scenario that already expects negative multiplicities.
        if (
            using_tables
            and exe.db.scenario == Scenario.RepeatRow
            and self.rng.random() < 0.2
        ):
            using_table = self.rng.choice(using_tables)
            all_columns = list(table.columns) + list(using_table.columns)
            query += f" USING {using_table}"
            query += f" WHERE {expression(Boolean, all_columns, self.rng, kind=ExprKind.WRITE)}"
        elif self.rng.random() < 0.95:
            predicate = expression(
                Boolean, table.columns, self.rng, kind=ExprKind.WRITE
            )
            if self.rng.random() < 0.2:
                view_predicate = self.view_predicate(exe, table)
                if view_predicate:
                    predicate = f"({predicate}) AND {view_predicate}"
            query += f" WHERE {predicate}"
        if self.rng.choice([True, False]):
            self.stmt_id += 1
            self.exe_prepared(query, f"delete{self.stmt_id}", exe)
        else:
            exe.execute(query, http=Http.RANDOM)
        exe.commit()
        # The DELETE may have run over HTTP/WS or as a prepared statement, in
        # which case the pg cursor's rowcount is meaningless. Resync the row
        # count estimate from the table itself. It only gates insert-type
        # actions, so races with concurrent writers are fine.
        exe.execute(f"SELECT count(*) FROM {table}", http=Http.NO)
        table.num_rows = exe.cur.fetchall()[0][0]
        return True


class CommentAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "unknown role",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        # Only the snapshot needs the global lock. Rendering the candidate
        # names is O(tracked objects) with a naughtify each, and holding the
        # lock across that serializes every other worker behind this action.
        with exe.db.lock:
            tables = list(exe.db.tables)
            views = list(exe.db.views)
            direct_sources = exe.db.kafka_sources + exe.db.webhook_sources
            table_sources = (
                exe.db.postgres_sources
                + exe.db.mysql_sources
                + exe.db.sql_server_sources
            )
            loadgen_sources = list(exe.db.loadgen_sources)
            sinks = exe.db.kafka_sinks + exe.db.iceberg_sinks
            indexes = list(exe.db.indexes)
            schemas = list(exe.db.schemas)
            dbs = list(exe.db.dbs)
            clusters = list(exe.db.clusters)
            roles = list(exe.db.roles)

        candidates: list[tuple[str, str]] = []
        for table in tables:
            candidates.append(("TABLE", str(table)))
            # Columns are only ever appended, never removed, so picking one
            # off the snapshot cannot index past the end.
            candidates.append(("COLUMN", str(self.rng.choice(table.columns))))
        for view in views:
            candidates.append(
                (
                    "MATERIALIZED VIEW" if view.materialized else "VIEW",
                    str(view),
                )
            )
        # Kafka and webhook source objects are readable directly, the
        # others follow the source-table model: str(obj) names the table,
        # the ingestion source is a separate catalog item.
        for source in direct_sources:
            candidates.append(("SOURCE", str(source)))
        for source in table_sources:
            candidates.append(("TABLE", str(source)))
            candidates.append(
                (
                    "SOURCE",
                    f"{source.schema}.{identifier(source.executor.source)}",
                )
            )
        for source in loadgen_sources:
            candidates.append(("TABLE", str(source)))
            candidates.append(
                ("SOURCE", f"{source.schema}.{identifier(source.source_name())}")
            )
        for sink in sinks:
            candidates.append(("SINK", str(sink)))
        for index in indexes:
            candidates.append(("INDEX", str(index)))
        for schema in schemas:
            candidates.append(("SCHEMA", str(schema)))
        for db in dbs:
            candidates.append(("DATABASE", str(db)))
        for cluster in clusters:
            candidates.append(("CLUSTER", str(cluster)))
        for role in roles:
            candidates.append(("ROLE", str(role)))
        candidates.append(("SECRET", "materialize.public.pgpass"))
        candidates.append(("CONNECTION", "materialize.public.kafka_conn"))
        if not candidates:
            return False
        kind, name = self.rng.choice(candidates)

        comment = self.rng.choice([Text.random_value(self.rng).inquery, "NULL"])
        query = f"COMMENT ON {kind} {name} IS {comment}"
        exe.execute(query, http=Http.RANDOM)
        return True


class CreateIndexAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "already exists",  # TODO: Investigate
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        if len(exe.db.indexes) >= MAX_INDEXES:
            return False

        obj = self.rng.choice(exe.db.db_objects())
        columns = self.rng.sample(obj.columns, len(obj.columns))
        columns_str = "_".join(column.name() for column in columns)
        # columns_str may exceed 255 characters, so it is shortened to a
        # number. crc32 rather than hash() so index names are stable across
        # runs with the same seed (hash() of a str is salted per process).
        index = Index(
            f"idx_{obj.name()}_{zlib.crc32(columns_str.encode())}", obj.schema
        )
        index_elems = []
        for column in columns:
            order = self.rng.choice(["ASC", "DESC"])
            index_elems.append(f"{column.name(True)} {order}")
        index_str = ", ".join(index_elems)
        # The index name must be unqualified in CREATE INDEX, the index always
        # lands in the indexed object's schema.
        query = f"CREATE INDEX {identifier(index.name())} ON {obj} ({index_str})"
        exe.execute(query, http=Http.RANDOM)
        with exe.db.lock:
            exe.db.indexes.add(index)
        return True


class DropIndexAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # A materialized view or a newer index may read from it.
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.indexes:
                return False
            index = self.rng.choice(list(exe.db.indexes))
        with index.lock:
            if index not in exe.db.indexes:
                return False

            # The indexed object or its schema may have dropped
            # concurrently, taking the index with it. Thus whether
            # we drop it successfully or find it doesn't exist, we
            # untrack its entry as to not fill up the set and choke
            # off CreateIndexAction. An RBAC error however (in case
            # a non-owner tries this drop) will raise an error and
            # we'll retry the DropIndexAction.
            exe.execute(f"DROP INDEX IF EXISTS {index}", http=Http.RANDOM)
            # Use discard, not remove: a concurrent
            # CASCADE drop's untrack_objects_in_schemas may have already
            # removed it, and remove would raise KeyError.
            exe.db.indexes.discard(index)
            return True


def create_table(
    exe: Executor,
    rng: random.Random,
    *,
    temp: bool = False,
    transactional: bool = False,
) -> bool:
    if correctness() and not temp and not exe.db.cleanup_incomplete_tables(exe):
        return False
    with exe.db.lock:
        if temp:
            if not exe.db.dbs:
                return False
            schema: Schema = MzTempSchema(rng.choice(exe.db.dbs))
        else:
            if (
                not exe.db.schemas
                or sum(not t.temp for t in exe.db.tables) >= MAX_TABLES
            ):
                return False
            schema = rng.choice(exe.db.schemas)
        table_id = exe.db.table_id
        exe.db.table_id += 1

    table = Table(rng, table_id, schema, temp=temp)
    # A correctness-mode retry must find the same table after a schema swap.
    # The single-statement DDL stress path otherwise races schema changes.
    with (
        schema.lock if not transactional or correctness() else contextlib.nullcontext()
    ):
        if not temp and schema not in exe.db.schemas:
            return False
        if not table.try_create(exe, transactional=transactional):
            return False
        with exe.db.lock:
            exe.db.tables.append(table)
        if temp:
            exe.temp_objects.append(table)
    return True


class CreateTableAction(Action):
    def run(self, exe: Executor) -> bool:
        return create_table(exe, self.rng, temp=self.rng.choice([True, False]))


class DropTableAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            tables = [table for table in exe.db.tables if not table.temp]
            if not tables:
                return False
            table = self.rng.choice(tables)
            if (
                not table.temp
                and len([table for table in exe.db.tables if not table.temp]) <= 2
            ):
                return False
        with table.lock:
            # Was dropped while we were acquiring lock
            if table not in exe.db.tables:
                return False
            if len([table for table in exe.db.tables if not table.temp]) <= 2:
                return False

            query = f"DROP TABLE {table}"
            if correctness():
                # The shadow objects depend on the table and must go with it.
                query += " CASCADE"
            exe.execute(query, http=Http.RANDOM)
            dropped: set[DBObject] = {table}
            with exe.db.lock:
                if table in exe.db.tables:
                    exe.db.tables.remove(table)
                if correctness():
                    untrack_dependent_views(exe, dropped)
                dependents = [
                    sink
                    for sink in exe.db.kafka_sinks + exe.db.iceberg_sinks
                    if sink.base_object in dropped
                ]

        # ALTER SINK holds sink.lock before locking its old input. Release
        # table.lock first, then check whether each in-flight ALTER succeeded.
        for sink in dependents:
            with sink.lock, exe.db.lock:
                if sink.base_object in dropped:
                    if isinstance(sink, KafkaSink):
                        if sink in exe.db.kafka_sinks:
                            exe.db.kafka_sinks.remove(sink)
                    elif sink in exe.db.iceberg_sinks:
                        exe.db.iceberg_sinks.remove(sink)
        return True


class RenameTableAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        # Renaming a temporary item referenced by another temporary object is
        # refused as ambiguous: temp references are only 2-part (mz_temp.item),
        # and the item-rename check treats a non-3-part reference as ambiguous.
        return ["potentially used ambiguously"] + super().errors_to_ignore(exe)

    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.tables:
                return False
            table = self.rng.choice(exe.db.tables)
        with table.lock:
            old_name = str(table)
            table.rename += 1
            try:
                exe.execute(
                    f"ALTER TABLE {old_name} RENAME TO {identifier(table.name())}",
                    # http=Http.RANDOM,  # Fails, see https://buildkite.com/materialize/nightly/builds/7362#018ecc56-787f-4cc2-ac54-1c8437af164b
                )
            except:
                table.rename -= 1
                raise
        return True


class AlterTableAddColumnAction(Action):
    def run(self, exe: Executor) -> bool:
        if correctness():
            # NOTE: The shadow materialized view pins SELECT * at creation, so
            # it would not contain the added column and the comparison against
            # the table would break. Skip until the shadow objects are
            # recreated on schema changes.
            return False
        with exe.db.lock:
            if not exe.db.tables:
                return False
            if exe.db.flags.get("enable_alter_table_add_column", "FALSE") != "TRUE":
                return False
            table = self.rng.choice(exe.db.tables)
        with table.lock:
            # Allow adding more a few more columns than the max for additional coverage.
            if len(table.columns) >= MAX_COLUMNS + 3:
                return False

            # TODO(alter_table): Support adding non-nullable columns with a default value.
            new_column = Column(
                self.rng, len(table.columns), self.rng.choice(DATA_TYPES), table
            )
            new_column.raw_name = f"{new_column.raw_name}-altered"
            new_column.nullable = True
            new_column.default = None

            try:
                exe.execute(
                    f"ALTER TABLE {str(table)} ADD COLUMN {new_column.create()}"
                )
            except:
                raise
            table.columns.append(new_column)
        return True


class RenameViewAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        # Renaming a temporary item referenced by another temporary object is
        # refused as ambiguous: temp references are only 2-part (mz_temp.item),
        # and the item-rename check treats a non-3-part reference as ambiguous.
        return ["potentially used ambiguously"] + super().errors_to_ignore(exe)

    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.views:
                return False
            view = self.rng.choice(exe.db.views)
        with view.lock:
            if view not in exe.db.views:
                return False

            old_name = str(view)
            view.rename += 1
            try:
                exe.execute(
                    f"ALTER {'MATERIALIZED VIEW' if view.materialized else 'VIEW'} {old_name} RENAME TO {identifier(view.name())}",
                    # http=Http.RANDOM,  # Fails, see https://buildkite.com/materialize/nightly/builds/7362#018ecc56-787f-4cc2-ac54-1c8437af164b
                )
            except:
                view.rename -= 1
                raise
        return True


class RenameIcebergSinkAction(Action):
    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.iceberg_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.iceberg_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock:
            if sink not in exe.db.iceberg_sinks:
                return False

            old_name = str(sink)
            sink.rename += 1
            try:
                exe.execute(
                    f"ALTER SINK {old_name} RENAME TO {identifier(sink.name())}",
                    # http=Http.RANDOM,  # Fails
                )
            except:
                sink.rename -= 1
                raise
        return True


class RenameKafkaSinkAction(Action):
    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.kafka_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.kafka_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock:
            if sink not in exe.db.kafka_sinks:
                return False

            old_name = str(sink)
            sink.rename += 1
            try:
                exe.execute(
                    f"ALTER SINK {old_name} RENAME TO {identifier(sink.name())}",
                    # http=Http.RANDOM,  # Fails
                )
            except:
                sink.rename -= 1
                raise
        return True


class CreateReplacementMaterializedViewAction(Action):
    """CREATE REPLACEMENT MATERIALIZED VIEW for a random materialized view.

    Deliberately only creates. The replacement stays alive until an
    ApplyReplacementMaterializedViewAction or
    DropReplacementMaterializedViewAction finds it in the catalog, from any
    worker and possibly only after a kill or 0dt deploy. Resolving the
    replacement on the creating connection would tie its lifetime to that
    connection, so it could never span an envd restart. Incident 1136
    (bootstrap loses the replacement collection's primary link to the
    target's shard, a post-restart DROP of the replacement then finalizes the
    target's live shard) lives exactly in that gap.
    """

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = [
            # A concurrent replacement of the same view
            "because it already has a replacement",
            # The target's query constant-folded to a plan without live
            # inputs and completed, which can_seal cannot know. The
            # SealedCollectionCheckAction oracle arbitrates whether a sealed
            # shard is legitimate.
            "is sealed and thus cannot be replaced",
        ] + super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            # The view's rendered SELECT embeds qualified names captured at
            # creation time, renames invalidate them
            errors += ["does not exist"]
        return errors

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # Skip views whose shard is known to seal legitimately. Sealing
            # is transitive: REFRESH AT views seal after their last refresh,
            # repeat_row constant views seal on hydration, and any view that
            # reads from a sealing input seals too (View.can_seal). A sealed
            # target cannot be replaced, so skipping these avoids wasted
            # work. can_seal cannot know about constant-folded queries
            # though, so "is sealed" errors are still ignored and
            # SealedCollectionCheckAction arbitrates damage.
            mvs = [v for v in exe.db.views if v.materialized and not v.can_seal]
            if not mvs:
                return False
            view = self.rng.choice(mvs)

        # Views live in random schemas of random databases, so all names have
        # to be fully qualified. The replacement goes into the same schema as
        # the view it replaces.
        self.stmt_id += 1
        tmp_name = f"{view.name()}_{threading.current_thread().name}_{self.stmt_id}"
        tmp_mv = f"{view.schema}.{identifier(tmp_name)}"
        exe.execute(
            f"CREATE REPLACEMENT MATERIALIZED VIEW {tmp_mv} FOR {view} AS {view.get_select()}",
        )
        return True


class ResolveReplacementMaterializedViewAction(Action):
    """Base for actions resolving live replacements.

    Replacements are picked from the catalog instead of tracked state so that
    replacements created by other workers or left behind by dead connections,
    kills, and 0dt deploys are found too.
    """

    def pick_replacement(self, exe: Executor) -> tuple[str, str, str] | None:
        """A random live replacement as (qualified replacement, qualified
        target, bare replacement item name)."""
        exe.execute(
            "SELECT rd.name, rs.name, r_mv.name, td.name, ts.name, t_mv.name"
            " FROM mz_internal.mz_replacements r"
            " JOIN mz_catalog.mz_materialized_views r_mv ON r_mv.id = r.id"
            " JOIN mz_catalog.mz_schemas rs ON rs.id = r_mv.schema_id"
            " JOIN mz_catalog.mz_databases rd ON rd.id = rs.database_id"
            " JOIN mz_catalog.mz_materialized_views t_mv ON t_mv.id = r.target_id"
            " JOIN mz_catalog.mz_schemas ts ON ts.id = t_mv.schema_id"
            " JOIN mz_catalog.mz_databases td ON td.id = ts.database_id",
            http=Http.NO,
        )
        rows = exe.cur.fetchall()
        if not rows:
            return None
        r_db, r_schema, r_name, t_db, t_schema, t_name = self.rng.choice(rows)
        replacement = f"{identifier(r_db)}.{identifier(r_schema)}.{identifier(r_name)}"
        target = f"{identifier(t_db)}.{identifier(t_schema)}.{identifier(t_name)}"
        return replacement, target, r_name

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # Reading catalog relations inside a txn that already touched
            # user objects crosses timedomains.
            "in the same timedomain",
        ] + super().errors_to_ignore(exe)


class ApplyReplacementMaterializedViewAction(ResolveReplacementMaterializedViewAction):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = [
            # A concurrent apply or drop won the race for this replacement
            "replacement materialized view does not exist",
            # A concurrent CreateOrReplaceReplacementMaterializedViewAction
            # turned the replacement into a plain materialized view
            "cannot replace materialized view",
            # The target's shard sealed, which is legitimate for targets
            # whose query constant-folded to a plan without live inputs.
            # SealedCollectionCheckAction arbitrates whether a sealed shard
            # is damage, so it is not treated as a failure here.
            "is sealed and thus cannot be replaced",
        ] + super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            # The target was renamed between picking and applying
            errors += ["does not exist"]
        return errors

    def run(self, exe: Executor) -> bool:
        picked = self.pick_replacement(exe)
        if picked is None:
            return False
        replacement, target, _ = picked
        # APPLY REPLACEMENT waits for the target's write frontier to catch up
        # to the replacement's. The wait never finishes if the target is
        # concurrently cascade-dropped (database-issues#9820), so bound it
        # with a statement timeout.
        exe.execute("SET statement_timeout = '60s'")
        # A timeout is expected for as long as this one is configured.
        exe.statement_timeout_set = True
        try:
            exe.execute(
                f"ALTER MATERIALIZED VIEW {target} APPLY REPLACEMENT {replacement}"
            )
        finally:
            try:
                exe.execute("RESET statement_timeout")
            except QueryError:
                # The timeout is still configured, so keep tolerating it.
                pass
            else:
                # Back at the default timeout, so a timeout is a genuine
                # finding again. The worker's statements are sequential,
                # nothing from the window above can still be in flight.
                exe.statement_timeout_set = False
        return True


class DropReplacementMaterializedViewAction(ResolveReplacementMaterializedViewAction):
    """Drop a live replacement without applying it.

    This is the incident 1136 trigger statement when it runs after an envd
    restart: bootstrap loses the replacement collection's primary link, so
    the drop wrongly finalizes the target's live shard.
    SealedCollectionCheckAction detects the resulting damage.
    """

    def run(self, exe: Executor) -> bool:
        picked = self.pick_replacement(exe)
        if picked is None:
            return False
        replacement, _, _ = picked
        # IF EXISTS, a concurrent apply or drop may have resolved it already.
        exe.execute(f"DROP MATERIALIZED VIEW IF EXISTS {replacement}")
        return True


class CreateOrReplaceReplacementMaterializedViewAction(
    ResolveReplacementMaterializedViewAction
):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            # The view's rendered SELECT embeds qualified names captured at
            # creation time, renames invalidate them
            errors += ["does not exist"]
        return errors

    def run(self, exe: Executor) -> bool:
        picked = self.pick_replacement(exe)
        if picked is None:
            return False
        replacement, target, replacement_name = picked
        with exe.db.lock:
            views = [v for v in exe.db.views if str(v) == target]
        if not views:
            # The target was renamed or is no longer tracked
            return False
        exe.execute(
            f"CREATE OR REPLACE MATERIALIZED VIEW {replacement} AS {views[0].get_select()}"
        )
        # The replaced item is a plain materialized view that nothing tracks.
        # IF EXISTS, a concurrent CASCADE drop may have removed it already.
        exe.execute(f"DROP MATERIALIZED VIEW IF EXISTS {replacement}")
        return True


def plan_user_input_ids(plan: str) -> list[str]:
    """User collection ids that an `EXPLAIN .. AS JSON` dataflow plan reads.

    Raises on a plan whose shape it cannot read, rather than returning an empty
    list. Constant folding legitimately produces plans that read nothing, so
    "reads nothing" and "no longer understands the plan" are indistinguishable
    to a caller, and treating the second as the first retires whatever the
    caller checks without a trace. Only accepts dataflow (MIR) plans, a
    fast-path peek plan carries its inputs elsewhere and is rejected.
    """
    try:
        parsed = json.loads(plan)
    except json.JSONDecodeError as e:
        raise ValueError(f"EXPLAIN .. AS JSON output does not parse ({e}): {plan}")

    # `Constant` and `Get` are the only leaves of MirRelationExpr, so a plan
    # with neither is not a shape this can read. Global ids outside `Get` are
    # not inputs, e.g. the index an `access_strategy` picked.
    get_ids: list = []
    constant = False

    def walk(node: object) -> None:
        nonlocal constant
        if isinstance(node, dict):
            get = node.get("Get")
            if isinstance(get, dict) and "id" in get:
                get_ids.append(get["id"])
            if "Constant" in node:
                constant = True
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(parsed)
    if not get_ids and not constant:
        raise ValueError(f"plan has no Get or Constant leaf: {plan}")

    user_ids = set()
    for get_id in get_ids:
        match get_id:
            case {"Global": {"User": int(gid)}}:
                user_ids.add(f"u{gid}")
            case {"Local": _} | {
                "Global": {"System": _}
                | {"Transient": _}
                | {"IntrospectionSourceIndex": _}
            }:
                # A Let binding or a non-user namespace, neither is a user
                # collection with a frontier to check.
                pass
            case _:
                raise ValueError(f"unrecognized Get id {get_id!r} in plan: {plan}")
    return sorted(user_ids)


class SealedCollectionCheckAction(Action):
    """Client-side data-loss oracle for wrongly finalized persist shards.

    A shard's upper only becomes empty when the shard is sealed. That is
    legitimate when the writing dataflow completed (a constant plan, inputs
    that all sealed, a REFRESH AT view past its last refresh, a bounded load
    generator that finished) and destructive when shard finalization ran
    against a live collection. Incident 1136 is the known destructive
    trigger: dropping a replacement after an envd restart finalizes the
    target's shard because bootstrap dropped the replacement collection's
    primary link. Tables are covered too because versioned tables
    (ALTER TABLE ADD COLUMN) carry the same primary ownership chain.

    A live user table or materialized view with an empty write frontier and
    at least one live plan input has no legitimate explanation and is
    reported as damage. This oracle is the single arbiter of wrongly sealed
    shards, the replacement actions ignore "is sealed" errors instead of
    treating them as failures.
    """

    def applicable(self, exe: Executor) -> bool:
        # repeat_row constant views seal legitimately on hydration and are
        # indistinguishable from damage in the catalog.
        return exe.db.scenario != Scenario.RepeatRow

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "in the same timedomain",
        ] + super().errors_to_ignore(exe)

    def completed_legitimately(
        self, exe: Executor, database: str, schema: str, name: str
    ) -> bool:
        """Whether a sealed materialized view's dataflow completed on its own.

        A dataflow completes, sealing its shard, once it can never produce
        more output: its optimized plan reads no storage collections at all
        (constant folding, e.g. a join ON false, drops inputs the catalog
        still records as dependencies), or every storage collection it reads
        is itself sealed. Only a sealed view with at least one live plan
        input is damage.
        """
        try:
            exe.execute(
                "EXPLAIN OPTIMIZED PLAN AS JSON FOR MATERIALIZED VIEW"
                f" {identifier(database)}.{identifier(schema)}.{identifier(name)}",
                http=Http.NO,
            )
            plan = "\n".join(str(row[0]) for row in exe.cur.fetchall())
        except QueryError as e:
            if "unknown catalog item" in str(e) or "does not exist" in str(e):
                # Dropped concurrently, so its shard is allowed to seal.
                return True
            raise
        input_ids = plan_user_input_ids(plan)
        if not input_ids:
            return True
        id_list = ", ".join(f"'{i}'" for i in input_ids)
        exe.execute(
            "SELECT count(*) FROM mz_internal.mz_frontiers"
            f" WHERE object_id IN ({id_list}) AND write_frontier IS NOT NULL",
            http=Http.NO,
        )
        return exe.cur.fetchall()[0][0] == 0

    def run(self, exe: Executor) -> bool:
        # Sealing is transitive: a view reading from a REFRESH AT view seals
        # once that input seals, even though its own refresh strategy is not
        # 'at', and likewise for anything reading a bounded load generator's
        # table. Walk the dependency graph up from every REFRESH AT view and
        # every load generator source and exclude everything that transitively
        # depends on one. The COUNTER sources are UP TO bounded and seal when
        # they finish. The multi-subsource generators never seal, so sweeping
        # them in only widens the exclusion, erring toward tolerating. repeat_row
        # constant views also seal transitively but are not marked in the
        # catalog, which is why this oracle is disabled in the RepeatRow
        # scenario, see applicable. Plain user tables never seal and need no
        # exclusions, and source-fed tables are covered by the walk through
        # their source.
        def sealed_collections() -> list:
            exe.execute(
                "WITH MUTUALLY RECURSIVE"
                " sealing(id text) AS ("
                "SELECT rs.materialized_view_id"
                " FROM mz_internal.mz_materialized_view_refresh_strategies rs"
                " WHERE rs.type = 'at'"
                " UNION"
                " SELECT s.id"
                " FROM mz_catalog.mz_sources s"
                " WHERE s.type = 'load-generator'"
                " UNION"
                " SELECT d.object_id"
                " FROM mz_internal.mz_object_dependencies d"
                " JOIN sealing s ON d.referenced_object_id = s.id)"
                " SELECT o.id, d.name, sc.name, o.name, o.type"
                " FROM mz_catalog.mz_objects o"
                " JOIN mz_catalog.mz_schemas sc ON sc.id = o.schema_id"
                " JOIN mz_catalog.mz_databases d ON d.id = sc.database_id"
                " JOIN mz_internal.mz_frontiers f ON f.object_id = o.id"
                " WHERE o.type IN ('materialized-view', 'table')"
                " AND o.id LIKE 'u%'"
                " AND f.write_frontier IS NULL"
                " AND o.id NOT IN (SELECT id FROM sealing)",
                http=Http.NO,
            )
            return exe.cur.fetchall()

        sealed = sealed_collections()
        if not sealed:
            return True
        # The catalog relations and mz_frontiers are not updated atomically,
        # so a query timestamp can land inside a concurrent CREATE or DROP
        # where the object is cataloged but its frontier reads as the empty
        # antichain. A wrongly finalized shard is permanent, so only report
        # objects that are still sealed on a re-check.
        time.sleep(5)
        sealed_ids = {row[0] for row in sealed}
        damaged = [
            row
            for row in sealed_collections()
            if row[0] in sealed_ids
            and not (
                row[4] == "materialized-view"
                and self.completed_legitimately(exe, row[1], row[2], row[3])
            )
        ]
        if damaged:
            raise ValueError(
                "Collections with wrongly sealed persist shards"
                f" (incident 1136 class): {damaged}"
            )
        return True


class AlterIcebergSinkFromAction(Action):
    def applicable(self, exe: Executor) -> bool:
        # Does not work reliably with kills, see database-issues#8421
        return exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.iceberg_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.iceberg_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock, sink.base_object.lock:
            if sink not in exe.db.iceberg_sinks:
                return False

            old_object = sink.base_object
            # Iceberg sinks always have a key, so only allow a conservative
            # case: all names, types, and nullabilities match, which also
            # guarantees the key columns exist in the new object.
            # TODO: Switch back when SS-344 is fixed to make sure it errors
            # instead of causing a stall
            objs = []
            old_cols = {
                c.name(True): (c.data_type, c.nullable) for c in old_object.columns
            }
            for o in exe.db.db_objects_for_sinks():
                if isinstance(old_object, WebhookSource):
                    continue
                if isinstance(o, WebhookSource):
                    continue
                new_cols = {c.name(True): (c.data_type, c.nullable) for c in o.columns}
                if old_cols == new_cols:
                    objs.append(o)
            # ALTER SINK ... SET FROM a temporary object panics the coordinator
            # (uncatchable) because the UpdateItem catalog path skips the
            # temp-dependency check that CREATE enforces. Exclude temp objects.
            objs = [o for o in objs if not getattr(o, "temp", False)]
            if not objs:
                return False
            sink.base_object = self.rng.choice(objs)

            try:
                exe.execute(
                    f"ALTER SINK {sink} SET FROM {sink.base_object}",
                    # http=Http.RANDOM,  # Fails
                )
            except:
                sink.base_object = old_object
                raise
        return True


class AlterKafkaSinkFromAction(Action):
    def applicable(self, exe: Executor) -> bool:
        # Does not work reliably with kills, see database-issues#8421
        return exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.kafka_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.kafka_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock, sink.base_object.lock:
            if sink not in exe.db.kafka_sinks:
                return False

            old_object = sink.base_object
            if sink.key != "":
                # key requires same column names, low chance of even having that
                return False
            elif sink.format in ["FORMAT BYTES", "FORMAT TEXT"]:
                # single column formats
                objs = [
                    o
                    for o in exe.db.db_objects_for_sinks()
                    if len(o.columns) == 1
                    and o.columns[0].data_type == old_object.columns[0].data_type
                ]
            elif sink.format in ["FORMAT JSON"]:
                # We should be able to format all data types as JSON, and they have no
                # particular backwards-compatiblility requirements.
                objs = [o for o in exe.db.db_objects_for_sinks()]
            else:
                # Avro schema migration checking can be quite strict, and we need to be not only
                # compatible with the latest object's schema but all previous schemas.
                # Only allow a conservative case for now: where all names, types,
                # and nullabilities match. Nullability matters because it flips an
                # Avro field between a `["null", T]` union and a bare `T`, which the
                # schema registry rejects as an incompatible change for an existing
                # subject (the topic, hence subject, is unchanged by SET FROM).
                objs = []
                old_cols = {
                    c.name(True): (c.data_type, c.nullable) for c in old_object.columns
                }
                for o in exe.db.db_objects_for_sinks():
                    if isinstance(old_object, WebhookSource):
                        continue
                    if isinstance(o, WebhookSource):
                        continue
                    new_cols = {
                        c.name(True): (c.data_type, c.nullable) for c in o.columns
                    }
                    if old_cols == new_cols:
                        objs.append(o)
            # ALTER SINK ... SET FROM a temporary object panics the coordinator
            # (uncatchable) because the UpdateItem catalog path skips the
            # temp-dependency check that CREATE enforces. Exclude temp objects.
            objs = [o for o in objs if not getattr(o, "temp", False)]
            if not objs:
                return False
            sink.base_object = self.rng.choice(objs)

            try:
                exe.execute(
                    f"ALTER SINK {sink} SET FROM {sink.base_object}",
                    # http=Http.RANDOM,  # Fails
                )
            except:
                sink.base_object = old_object
                raise
        return True


class CreateDatabaseAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.dbs) >= MAX_DBS:
                return False
            db_id = exe.db.db_id
            exe.db.db_id += 1
        db = DB(exe.db.seed, db_id)
        db.create(exe)
        exe.db.dbs.append(db)
        return True


class DropDatabaseAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "cannot be dropped with RESTRICT while it contains schemas",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.dbs) <= 1:
                return False
            try:
                db = self.rng.choice(exe.db.dbs)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with db.lock:
            # Was dropped while we were acquiring lock
            if db not in exe.db.dbs:
                return False
            if len(exe.db.dbs) <= 1:
                return False

            query = f"DROP DATABASE {db} RESTRICT"
            exe.execute(query, http=Http.RANDOM)
            exe.db.dbs.remove(db)
        return True


class CreateSchemaAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.schemas) >= MAX_SCHEMAS:
                return False
            schema_id = exe.db.schema_id
            exe.db.schema_id += 1
        try:
            schema = Schema(self.rng.choice(exe.db.dbs), schema_id)
        except IndexError:
            # We mostly prevent index errors, but we don't want to lock too
            # much since that would reduce our chance of finding race
            # conditions in production code, so ignore the rare case where
            # we accidentally removed all objects.
            return False
        schema.create(exe)
        exe.db.schemas.append(schema)
        return True


class DropSchemaAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "cannot be dropped without CASCADE while it contains objects",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.schemas) <= 1:
                return False
            try:
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock:
            # Was dropped while we were acquiring lock
            if schema not in exe.db.schemas:
                return False
            if len(exe.db.schemas) <= 1:
                return False

            query = f"DROP SCHEMA {schema}"
            exe.execute(query, http=Http.RANDOM)
            exe.db.schemas.remove(schema)
        return True


class RenameSchemaAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "ambiguous reference to schema named"  # see https://github.com/MaterializeInc/materialize/pull/22551#pullrequestreview-1691876923
        ] + super().errors_to_ignore(exe)

    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            try:
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock:
            if schema not in exe.db.schemas:
                return False
            old_name = str(schema)
            schema.rename += 1
            try:
                exe.execute(
                    f"ALTER SCHEMA {old_name} RENAME TO {identifier(schema.name())}",
                    # http=Http.RANDOM,  # Fails
                )
            except:
                schema.rename -= 1
                raise
        return True


class SwapSchemaAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "object state changed while transaction was in progress",
        ] + super().errors_to_ignore(exe)

    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            try:
                db = self.rng.choice(exe.db.dbs)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
            schemas = [
                schema for schema in exe.db.schemas if schema.db.db_id == db.db_id
            ]
            if len(schemas) < 2:
                return False
            schema_ids = sorted(self.rng.sample(range(0, len(schemas)), 2))
            schema1 = schemas[schema_ids[0]]
            schema2 = schemas[schema_ids[1]]
        with schema1.lock, schema2.lock:
            if schema1 not in exe.db.schemas:
                return False
            if schema2 not in exe.db.schemas:
                return False
            if self.rng.choice([True, False]):
                exe.execute(
                    f"ALTER SCHEMA {schema1} SWAP WITH {identifier(schema2.name())}"
                )
            else:
                # Both schemas belong to the same database, the concurrent
                # swap of a disjoint pair uses a different tmp name.
                tmp_name = f"tmp_schema_{schema1.schema_id}_{schema2.schema_id}"
                exe.cur.connection.autocommit = False
                try:
                    exe.execute(
                        f"ALTER SCHEMA {schema1} RENAME TO {identifier(tmp_name)}"
                    )
                    exe.execute(
                        f"ALTER SCHEMA {schema2} RENAME TO {identifier(schema1.name())}"
                    )
                    exe.execute(
                        f"ALTER SCHEMA {schema1.db}.{identifier(tmp_name)} RENAME TO {identifier(schema2.name())}"
                    )
                    exe.commit()
                finally:
                    try:
                        exe.cur.connection.autocommit = True
                    except:
                        exe.reconnect_next = True
            schema1.schema_id, schema2.schema_id = schema2.schema_id, schema1.schema_id
            schema1.rename, schema2.rename = schema2.rename, schema1.rename
        return True


class TransactionIsolationAction(Action):
    def run(self, exe: Executor) -> bool:
        level = self.rng.choice(["SERIALIZABLE", "STRICT SERIALIZABLE"])
        exe.set_isolation(level)
        return True


class ParameterizedQueryAction(Action):
    """PREPARE a query with $1..$n placeholders, then EXECUTE it with values.

    Exercises the parameter-type-inference and bind/assignment-cast path that
    the workload's other prepared statements (no parameters) never reach."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        obj = self.rng.choice(exe.db.db_objects())
        n = self.rng.randint(1, 4)
        # Record and record list are expression-only pseudo types, a
        # parameter cast to them fails with "cannot reference pseudo type".
        param_types = [self.rng.choice(list(DATA_TYPES_FOR_COLUMNS)) for _ in range(n)]
        projection = ", ".join(
            f"${i + 1}::{t.name()}" for i, t in enumerate(param_types)
        )
        self.stmt_id += 1
        name = f"pq{self.stmt_id}"
        query = f"SELECT {projection} FROM {obj} LIMIT {self.rng.randint(0, 10)}"
        # Each argument is cast to its parameter's declared type so the
        # assignment cast on EXECUTE always succeeds (e.g. a bytea parameter
        # rejects a bare text literal).
        values = ", ".join(
            f"({t.random_value(self.rng).inquery})::{t.name()}" for t in param_types
        )
        # Run sequentially, not in a try/finally: if EXECUTE fails it aborts
        # the transaction, and a DEALLOCATE in a finally would then fail with
        # "current transaction is aborted", masking the real error. On failure
        # the statement leaks on the session, which is harmless: statement
        # names are never reused, and the session's prepared statements die
        # with it.
        exe.execute(f"PREPARE {name} AS {query}", http=Http.NO)
        exe.execute(f"EXECUTE {name} ({values})", http=Http.NO, fetch=True)
        exe.execute(f"DEALLOCATE {name}", http=Http.NO)
        return True


class BoundedStalenessReadAction(Action):
    """A read under `bounded staleness` isolation, a distinct timestamp-
    selection path that never blocks and returns 40001 when the freshness
    bound cannot be met. The isolation is set transiently around the read and
    restored afterwards, since bounded staleness is read-only and would break
    writes."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                # The freshness bound could not be met. Bounded staleness
                # never blocks, it errors instead.
                "not been materialized",
                "could not find a valid timestamp for the query",
                "cannot serve query under bounded staleness",
                # A leaked real_time_recency SET on the session (its own reset
                # was discarded on a prior query's error path) conflicts with
                # bounded staleness.
                "cannot be combined with bounded staleness",
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        bound = self.rng.choice(["1s", "5s", "30s"])
        restore = f"SET TRANSACTION_ISOLATION TO '{exe.isolation}'"
        exe.execute(
            f"SET TRANSACTION_ISOLATION TO 'bounded staleness {bound}'",
            explainable=False,
        )
        try:
            query = self.generate_select_query(exe, ExprKind.ALL)
            exe.execute(query, http=Http.NO, fetch=True)
        except QueryError:
            # The restore must not raise on top of the read's error, e.g. on a
            # killed or cancelled session, that error would replace the read's
            # and hide the real failure. A leaked bounded staleness isolation
            # makes later actions fail with errors only this action ignores, so
            # a failed restore forces a reconnect rather than being swallowed.
            try:
                exe.execute(restore, explainable=False)
            except QueryError:
                exe.reconnect_next = True
            raise
        # No error is being masked here, so a failing restore is a genuine
        # failure and propagates.
        exe.execute(restore, explainable=False)
        return True


class ReadOnlyTransactionAction(Action):
    """A multi-statement `BEGIN READ ONLY` transaction. All reads run at one
    pinned timestamp (one timedomain), and holding the read pins compaction
    for the transaction's lifetime."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        isolation = self.rng.choice(
            [
                "",
                " ISOLATION LEVEL SERIALIZABLE",
                " ISOLATION LEVEL STRICT SERIALIZABLE",
            ]
        )
        exe.execute(f"BEGIN{isolation} READ ONLY", http=Http.NO)
        try:
            for _ in range(self.rng.randint(1, 3)):
                query = self.generate_select_query(exe, ExprKind.ALL)
                exe.execute(query, http=Http.NO, fetch=True)
        except QueryError:
            # The transaction still has to end, an open one wedges every later
            # action on this session, but ending it must not raise over the
            # read's error and hide the real failure. COMMIT on a failed
            # transaction is turned into a rollback by the coordinator anyway,
            # so always rolling back here loses no coverage.
            try:
                exe.execute("ROLLBACK", http=Http.NO)
            except QueryError:
                exe.reconnect_next = True
            raise
        # Outside the error path both endings are worth exercising, and a
        # failure of the end statement itself is a genuine one.
        end = "COMMIT" if self.rng.choice([True, False]) else "ROLLBACK"
        exe.execute(end, http=Http.NO)
        return True


class ShadowMvReplaceAction(Action):
    """Correctness mode: CREATE OR REPLACE a table's shadow materialized view
    with the identical definition. The coordinator tears down and rebuilds the
    dataflow while SelectAction keeps comparing the view against the table at
    shared timestamps, racing rehydration against the equality oracle."""

    def applicable(self, exe: Executor) -> bool:
        return correctness() and exe.db.complexity in (
            Complexity.DDL,
            Complexity.DDLOnly,
        )

    def run(self, exe: Executor) -> bool:
        tables = [table for table in exe.db.tables if not table.temp]
        if not tables:
            return False
        table = self.rng.choice(tables)
        exe.execute(
            f"CREATE OR REPLACE MATERIALIZED VIEW {table.shadow_mv()} IN CLUSTER"
            f" quickstart AS SELECT * FROM {table}",
            http=Http.NO,
        )
        return True


class ViewCheckAction(Action):
    """Correctness mode: a materialized view must hold exactly the rows its
    body returns. One statement reads both, so they share a timestamp and the
    comparison holds under any concurrent write, without tracked state."""

    def applicable(self, exe: Executor) -> bool:
        return correctness()

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            'is not allowed from the "mz_catalog_server" cluster',
        ] + super().errors_to_ignore(exe)

    def definition(self, exe: Executor, view: View) -> str | None:
        """The view's body as the catalog stores it, None if the view is gone.
        It follows renames. View.get_select embeds the names from creation
        time and stops resolving after a rename."""
        # A transaction left open by an earlier action pins its timedomain.
        exe.commit(http=Http.NO)
        database, schema, name = (
            n.replace("'", "''")
            for n in (view.schema.db.name(), view.schema.name(), view.name())
        )
        rows = exe.execute(
            "SELECT mv.definition FROM mz_materialized_views mv"
            " JOIN mz_schemas s ON s.id = mv.schema_id"
            " JOIN mz_databases d ON d.id = s.database_id"
            f" WHERE d.name = '{database}' AND s.name = '{schema}'"
            f" AND mv.name = '{name}'",
            http=Http.NO,
            fetch=True,
        )
        exe.commit(http=Http.NO)
        return rows[0][0].rstrip(";") if rows else None

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            views = [view for view in exe.db.views if view.materialized]
        if not views:
            return False
        view = self.rng.choice(views)
        attempts = 3
        while True:
            body = self.definition(exe, view)
            if body is None:
                return False
            try:
                # NOTE: Not EXCEPT ALL. A constant erroring expression on its
                # right side counts its errors negatively (SQL-1006), and the
                # statement then fails with "saw retractions" in place of the
                # evaluation error.
                rows = exe.execute(
                    "SELECT r::text, sum(side) FROM"
                    f" (SELECT r, 1 AS side FROM (SELECT * FROM {view}) AS r"
                    f" UNION ALL SELECT r, -1 FROM ({body}) AS r) AS sides"
                    " GROUP BY r HAVING sum(side) <> 0",
                    http=Http.NO,
                    fetch=True,
                )
            except QueryError as e:
                # The definition names its inputs by id. APPLY REPLACEMENT
                # gives its target the replacement's id and rewrites the
                # definitions reading it, so one applied since `body` was read
                # leaves it naming a dead id. A definition that still does
                # after rereading is a dangling reference in the catalog.
                attempts -= 1
                if "invalid id" not in e.msg or not attempts:
                    raise
                exe.rollback(http=Http.NO)
                continue
            if rows:
                raise AssertionError(
                    f"{view} disagrees with its body at the same timestamp,"
                    f" rows with their surplus in the view: {rows}"
                )
            return True


class DDLTransactionAction(Action):
    """Race concurrent catalog changes against CREATE TABLE deferred until COMMIT."""

    def applicable(self, exe: Executor) -> bool:
        return exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly)

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "unknown schema",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        return create_table(exe, self.rng, transactional=True)


class CommitRollbackAction(Action):
    def run(self, exe: Executor) -> bool:
        if not exe.action_run_since_last_commit_rollback:
            return False

        if self.rng.random() < 0.7:
            exe.commit()
        else:
            exe.rollback()
        exe.action_run_since_last_commit_rollback = False
        return True


class FlipFlagsAction(Action):
    # Shortest gap between two flips, fleet-wide. Every worker's action list
    # carries this action, so weights alone put it at ~30 flips/s, which drove
    # ~43k dyncfg applications per replica and most of a 132 MB services.log.
    # What this action is after is a flag changing under a running dataflow, and
    # one change per second is plenty for that.
    MIN_INTERVAL_SEC = 1.0

    # Guards `last_flip`, which is shared across workers since each holds its
    # own instance of this action.
    interval_lock = threading.Lock()
    last_flip = 0.0

    def __init__(
        self,
        rng: random.Random,
        composition: Composition | None,
    ):
        super().__init__(rng, composition)

        BOOLEAN_FLAG_VALUES = ["TRUE", "FALSE"]

        self.flags_with_values: dict[str, list[str]] = dict()
        self.flags_with_values["persist_blob_target_size"] = (
            # 1 MiB, 16 MiB, 128 MiB
            ["1048576", "16777216", "134217728"]
        )
        for flag in ["catalog", "source", "snapshot", "txn"]:
            self.flags_with_values[f"persist_use_critical_since_{flag}"] = (
                BOOLEAN_FLAG_VALUES
            )
        self.flags_with_values["persist_claim_unclaimed_compactions"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["persist_optimize_ignored_data_fetch"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["persist_source_fetch_concurrency"] = [
            "1",
            "2",
            "8",
            "16",
        ]
        self.flags_with_values["persist_blob_hedged_get_enabled"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["persist_blob_http_pool"] = ["off", "gcs", "on"]
        self.flags_with_values["persist_blob_http_pool_max_in_flight_per_client"] = [
            "1",
            "100",
        ]
        self.flags_with_values["persist_blob_hedged_get_delay"] = [
            "'0s'",
            "'10ms'",
            "'2s'",
        ]
        self.flags_with_values["enable_variadic_left_join_lowering"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_eager_delta_joins"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["kafka_sink_emit_sink_id_header"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["compute_mv_sink_shared_batch_max_bytes"] = [
            # 0 never shares, 64 KiB, 1 MiB, 128 MiB
            "0",
            "65536",
            "1048576",
            "134217728",
        ]
        self.flags_with_values["enable_public_metrics_endpoint"] = BOOLEAN_FLAG_VALUES
        # Applies to replicas provisioned after the flip.
        self.flags_with_values["enable_unified_cluster"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["persist_batch_structured_key_lower_len"] = [
            "0",
            "1",
            "512",
            "1000",
            "50000",
        ]
        self.flags_with_values["persist_batch_max_run_len"] = [
            "2",
            "3",
            "4",
            "16",
            "1000",
        ]
        self.flags_with_values["persist_compaction_memory_bound_bytes"] = [
            # 64 MiB, 1 * 128 MiB, 4 * 128 MiB, 8 * 128 MiB
            "67108864",
            "134217728",
            "536870912",
            "1073741824",
        ]
        self.flags_with_values["persist_source_hydration_frontier_coalesce_bytes"] = [
            # 0 disables; otherwise coalesce frontier downgrades until this
            # many encoded bytes have been emitted (1 MiB, 16 MiB, 128 MiB).
            "0",
            "1048576",
            "16777216",
            "134217728",
        ]
        self.flags_with_values["persist_part_decode_format"] = [
            "row_with_validate",
            "arrow",
        ]
        self.flags_with_values["persist_shard_metrics"] = [
            "none",
            "summary",
            "per_shard",
            "both",
        ]
        # Only has an effect while persist_shard_metrics leaves the per-shard
        # families out. Shard names are GlobalIds, so "^u1" keeps a subset of
        # the user collections.
        self.flags_with_values["persist_per_shard_metrics_enable_regex"] = [
            "''",
            "'^u1'",
            "'.*'",
        ]
        self.flags_with_values["persist_shard_info_metric"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["persist_gc_remove_finalized_rollups"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["persist_part_decode_batch_rows"] = [
            "''",
            "7",
            "16384",
        ]
        self.flags_with_values["persist_encoding_enable_dictionary"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["persist_enable_incremental_compaction"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["persist_fast_path_order"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["persist_stats_audit_percent"] = [
            "0",
            "1",
            "2",
            "10",
            "100",
        ]
        self.flags_with_values["persist_stats_audit_panic"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["persist_state_update_lease_timeout"] = [
            "'0s'",
            "'1s'",
            "'10s'",
        ]
        self.flags_with_values["compute_prometheus_introspection_scrape_interval"] = [
            "'0s'",
            "'1s'",
            "'10s'",
        ]
        self.flags_with_values["arrangement_size_history_collection_interval"] = [
            "'1s'",
            "'10s'",
            "'1h'",
        ]
        self.flags_with_values["arrangement_size_history_retention_period"] = [
            "'1min'",
            "'1h'",
            "'7d'",
        ]
        self.flags_with_values["hydration_history_collection_interval"] = [
            "'0s'",
            "'1s'",
            "'1min'",
        ]
        self.flags_with_values["hydration_history_retention_period"] = [
            "'1min'",
            "'1h'",
            "'30d'",
        ]
        self.flags_with_values["replica_hydration_history_retention_period"] = [
            "'0s'",
            "'1min'",
            "'120d'",
        ]
        # "0s" turns committing a ceiling ahead of a pinned frontier off.
        self.flags_with_values["storage_persist_sink_description_lookahead"] = [
            "'0s'",
            "'1s'",
            "'30s'",
        ]
        # Keep these generous: a tight timeout would abort the oracle's own
        # queries (they are retried, but it adds noise). "0s" leaves it unset.
        self.flags_with_values["pg_timestamp_oracle_statement_timeout"] = [
            "'0s'",
            "'30s'",
            "'60s'",
        ]
        # Note: it's not safe to re-enable this flag after writing with `persist_validate_part_bounds_on_write`,
        # since those new-style parts may fail our old-style validation.
        self.flags_with_values["persist_validate_part_bounds_on_read"] = ["FALSE"]
        self.flags_with_values["persist_validate_part_bounds_on_write"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["group_commit_max_attempts"] = [
            "1",
            "100",
            "1000",
        ]
        self.flags_with_values["user_id_pool_batch_size"] = [
            "1",
            "5",
            "512",
            "1024",
        ]
        self.flags_with_values["compute_apply_column_demands"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["compute_correction_v2_chain_proportionality"] = [
            "2",
            "3",
        ]
        self.flags_with_values["compute_correction_v2_chunk_size"] = [
            "8192",
            "65536",
            "2097152",
        ]
        self.flags_with_values["enable_compute_error_distinct"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_alter_table_add_column"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_arrangement_dictionary_compression_alpha"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_compute_peek_response_stash"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_compute_peek_row_iteration_limit"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["compute_peek_row_iteration_limit"] = ["1000000000"]
        self.flags_with_values["enable_compute_index_peek_offload"] = (
            BOOLEAN_FLAG_VALUES
        )
        # The production default, a value that offloads all but the shortest
        # peeks, and one that keeps every peek inline.
        self.flags_with_values["compute_index_peek_inline_budget"] = [
            "1024",
            "1",
            "1000000000",
        ]
        # The production default, a value that lets one activation serve a
        # single position across all peeks, and one that lifts the aggregate
        # so every pending peek spends its full inline budget in one pass.
        self.flags_with_values["compute_index_peek_activation_budget"] = [
            "8192",
            "1",
            "1000000000",
        ]
        # The production default, a value that checks for cancellation after
        # every position, and one that checks once per walk of any arrangement
        # this workload builds.
        self.flags_with_values["compute_index_peek_yield_granularity"] = [
            "10000",
            "1",
            "100000",
        ]
        # Four permits per worker (the default), a bound that serializes every
        # offloaded walk, and one that never queues. A fraction of the process's
        # worker count, floored at one permit, so any tiny fraction serializes.
        self.flags_with_values["compute_index_peek_permit_fraction"] = [
            "4.0",
            "0.0001",
            "1000.0",
        ]
        self.flags_with_values["compute_peek_response_stash_threshold_bytes"] = [
            "0",  # "force enabled"
            "1048576",  # 1 MiB, an in-between value
            "314572800",  # 300 MiB, the production value
        ]
        # The default, a value that cuts every batch at the threshold, and one
        # that puts any answer this workload stashes into a single batch.
        self.flags_with_values["compute_peek_response_stash_batch_bytes"] = [
            "1048576",
            "0",
            "1073741824",
        ]
        self.flags_with_values["compute_subscribe_snapshot_optimization"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["cluster"] = ["quickstart", "dont_exist"]
        self.flags_with_values["enable_case_literal_transform"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_union_cancellation_after_relation_cse"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_cast_elimination"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_fixed_correlated_cte_lowering"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_upsert_v2"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_coalesce_case_transform"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_any_all_null_array_semantics"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["enable_compute_sync_mv_sink"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_column_paged_batcher"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_columnar_merge_batcher"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_columnar_accumulable_diff"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_column_paged_batcher_spill"] = (
            BOOLEAN_FLAG_VALUES
        )
        # Read once per process, see `apply_pool_config`, so the processes of
        # one replica can differ.
        self.flags_with_values["enable_column_paged_batcher_file_extents"] = (
            BOOLEAN_FLAG_VALUES
        )
        # Fractions of the *cgroup* memory limit, which under mzcompose's
        # process orchestrator is the whole container budget shared by
        # environmentd and every replica, not one replica's allowance. A
        # process-singleton pool at 0.25 is 6 GiB per clusterd on the 24 GiB CI
        # agent, so the values stay small enough that all replicas together
        # cannot claim the budget. Small pools also fill up sooner, which
        # exercises the paging and compression paths more, not less.
        self.flags_with_values["column_paged_batcher_budget_fraction"] = [
            "0.0",
            "0.01",
            "0.02",
        ]
        self.flags_with_values["column_paged_batcher_spill_worker_fraction"] = [
            "0.0",
            "0.125",
            "0.5",
        ]
        self.flags_with_values["column_paged_batcher_eager_backing"] = (
            BOOLEAN_FLAG_VALUES
        )
        # Same shared-budget reasoning as the budget fraction above. Sharing its
        # value set keeps all three orderings against the budget covered: a
        # target of 0 collapses the compressed tier, a target below the budget
        # pages out above it, and a target above the budget pages nothing out.
        self.flags_with_values["column_paged_batcher_pool_rss_target_fraction"] = [
            "0.0",
            "0.01",
            "0.02",
        ]
        self.flags_with_values["column_paged_batcher_adaptive_budget"] = (
            BOOLEAN_FLAG_VALUES
        )
        # A target below the heap pins the floors, a ceiling below the floor
        # keeps it, and the defaults let the pool grow.
        self.flags_with_values["column_paged_batcher_adaptive_target_fraction"] = [
            "0.0",
            "0.95",
        ]
        self.flags_with_values["column_paged_batcher_adaptive_ceiling_fraction"] = [
            "0.0",
            "0.9",
        ]
        self.flags_with_values["column_paged_batcher_adaptive_shed_window"] = [
            "'0s'",
            "'120s'",
        ]
        self.flags_with_values["enable_upsert_paged_spill"] = BOOLEAN_FLAG_VALUES
        self.flags_with_values["enable_compute_correction_v2_spill"] = (
            BOOLEAN_FLAG_VALUES
        )
        self.flags_with_values["column_chunk_compress_min_depth"] = [
            "0",  # compress every spilled body
            "1",  # the default: fresh chunks store uncompressed
            "4",  # exempt several young generations
        ]
        self.flags_with_values["compute_correction_v2_compress_min_depth"] = [
            "0",  # compress every spilled body
            "1",  # the default: fresh chunks store uncompressed
            "255",  # never compress
        ]
        # 0 forces the estimated-size path for every table, the default forces
        # the exact COUNT(*) path for workload-sized tables.
        self.flags_with_values["mysql_source_snapshot_exact_count_max_rows"] = [
            "0",
            "1000000",
        ]
        self.flags_with_values["webhook_max_request_size_bytes"] = [
            # 1 MiB, 5 MiB (default), 10 MiB
            "1048576",
            "5242880",
            "10485760",
        ]
        # The CHECK expressions this workload generates allocate at most a few
        # bytes of temporary storage, well under the 1 MiB floor here, so none of
        # these values can make one fail.
        self.flags_with_values["webhook_validation_memory_budget_bytes"] = [
            # 1 MiB, 20 MiB (default), 100 MiB
            "1048576",
            "20971520",
            "104857600",
        ]
        self.flags_with_values["aws_prefetch_sts_connect_timeout"] = [
            "'3100ms'",
            "'30s'",
            "'60s'",
        ]
        self.flags_with_values["mysql_source_snapshot_parallelism"] = (
            BOOLEAN_FLAG_VALUES
        )
        # 2 exercises PK-prefix splitting on parallel-workload sized tables.
        self.flags_with_values["mysql_source_snapshot_partition_min_rows"] = [
            "2",
            "50000",
        ]
        # 0 will end up as 64 probes internally because that's the floor.
        self.flags_with_values[
            "mysql_source_snapshot_partition_probed_prefixes_per_billion_rows"
        ] = [
            "0",
            "1000",
        ]

        # If you are adding a new config flag in Materialize, consider using it
        # here instead of just marking it as uninteresting to silence the
        # linter. parallel-workload randomly flips the flags in
        # `flags_with_values` while running. If a new flag has interesting
        # behavior, you should add it. Feature flags which turn on/off
        # externally visible features should not be flipped.
        self.uninteresting_flags: list[str] = [
            "persist_blob_hedged_get_budget_ratio",
            "persist_blob_hedged_get_max_concurrent",
            "persist_blob_hedged_get_warm_interval",
            "enable_mz_join_core",
            "enable_compute_correction_v2",
            "linear_join_yielding",
            "enable_lgalloc",
            "enable_lgalloc_eager_reclamation",
            "enable_s3_tables_region_check",
            "lgalloc_background_interval",
            "column_paged_batcher_file_release_interval",
            "column_paged_batcher_file_release_bytes",
            "lgalloc_file_growth_dampener",
            "lgalloc_local_buffer_bytes",
            "lgalloc_slow_clear_bytes",
            "memory_limiter_interval",
            "memory_limiter_usage_bias",
            "memory_limiter_burst_factor",
            "enable_columnation_lgalloc",
            "enable_columnar_lgalloc",
            "catalog_info_metrics_reconcile_interval",
            "compute_server_maintenance_interval",
            "compute_dataflow_max_inflight_bytes",
            "compute_dataflow_max_inflight_bytes_cc",
            "subscribe_max_buffered_bytes",
            "compute_flat_map_fuel",
            "consolidating_vec_growth_dampener",
            "compute_hydration_concurrency",
            "copy_to_s3_parquet_row_group_file_ratio",
            "copy_to_s3_arrow_builder_buffer_ratio",
            "copy_to_s3_multipart_part_size_bytes",
            "enable_compute_prometheus_metrics",
            "enable_compute_replica_expiration",
            "compute_mv_sink_advance_persist_frontiers",
            "compute_replica_expiration_offset",
            "compute_temporal_bucketing_summary",
            "enable_compute_logical_backpressure",
            "enable_replica_targeted_materialized_views",
            "compute_logical_backpressure_max_retained_capabilities",
            "compute_logical_backpressure_inflight_slack",
            "persist_fetch_semaphore_cost_adjustment",
            "persist_fetch_semaphore_permit_adjustment",
            "persist_pg_consensus_read_committed",  # Doesn't work against CRDB
            "persist_pubsub_client_enabled",
            "persist_pubsub_push_diff_enabled",
            "persist_pubsub_same_process_delegate_enabled",
            "persist_pubsub_connect_attempt_timeout",
            "persist_pubsub_request_timeout",
            "persist_pubsub_connect_max_backoff",
            "persist_pubsub_client_sender_channel_size",
            "persist_pubsub_client_receiver_channel_size",
            "persist_pubsub_server_connection_channel_size",
            "persist_pubsub_state_cache_shard_ref_channel_size",
            "persist_pubsub_reconnect_backoff",
            "persist_batch_delete_enabled",
            "persist_encoding_compression_format",
            "persist_batch_max_runs",
            "persist_inline_writes_single_max_bytes",
            "persist_inline_writes_total_max_bytes",
            "persist_write_combine_inline_writes",
            "storage_source_decode_fuel",
            "persist_reader_lease_duration",
            "persist_consensus_connection_pool_max_size",
            "persist_consensus_connection_pool_max_wait",
            "persist_consensus_connection_pool_ttl",
            "persist_consensus_connection_pool_ttl_stagger",
            "persist_use_postgres_tuned_queries",
            "crdb_connect_timeout",
            "crdb_tcp_user_timeout",
            "crdb_keepalives_idle",
            "crdb_keepalives_interval",
            "crdb_keepalives_retries",
            "use_global_txn_cache_source",
            "persist_batch_builder_max_outstanding_parts",
            "persist_compaction_heuristic_min_inputs",
            "persist_compaction_heuristic_min_parts",
            "persist_compaction_heuristic_min_updates",
            "persist_gc_blob_delete_concurrency_limit",
            "persist_state_versions_recent_live_diffs_limit",
            "persist_usage_state_fetch_concurrency_limit",
            "persist_blob_operation_timeout",
            "persist_blob_operation_attempt_timeout",
            "persist_blob_connect_timeout",
            "persist_blob_read_timeout",
            "persist_stats_collection_enabled",
            "persist_stats_filter_enabled",
            "persist_stats_budget_bytes",
            "persist_stats_untrimmable_columns_equals",
            "persist_stats_untrimmable_columns_prefix",
            "persist_stats_untrimmable_columns_suffix",
            "persist_catalog_force_compaction_fuel",
            "persist_catalog_force_compaction_wait",
            "persist_expression_cache_force_compaction_fuel",
            "persist_expression_cache_force_compaction_wait",
            "persist_blob_cache_mem_limit_bytes",
            "persist_blob_cache_scale_with_threads",
            "persist_blob_cache_scale_factor_bytes",
            "persist_claim_compaction_percent",
            "persist_claim_compaction_min_version",
            "persist_next_listen_batch_retryer_fixed_sleep",
            "persist_next_listen_batch_retryer_initial_backoff",
            "persist_next_listen_batch_retryer_multiplier",
            "persist_next_listen_batch_retryer_clamp",
            "persist_rollup_threshold",
            "persist_rollup_fallback_threshold_ms",
            "persist_rollup_use_active_rollup",
            "persist_gc_fallback_threshold_ms",
            "persist_gc_use_active_gc",
            "persist_gc_min_versions",
            "persist_gc_max_versions",
            "persist_compaction_minimum_timeout",
            "persist_compaction_check_process_flag",
            "balancerd_sigterm_connection_wait",
            "balancerd_sigterm_listen_wait",
            "balancerd_inject_proxy_protocol_header_http",
            "balancerd_max_connections",
            "balancerd_connection_high_watermark",
            "balancerd_connection_low_watermark",
            "balancerd_pre_resolved_timeout",
            "balancerd_log_filter",
            "balancerd_opentelemetry_filter",
            "balancerd_log_filter_defaults",
            "balancerd_opentelemetry_filter_defaults",
            "balancerd_sentry_filters",
            "persist_enable_s3_lgalloc_cc_sizes",
            "persist_enable_s3_lgalloc_noncc_sizes",
            "persist_enable_arrow_lgalloc_cc_sizes",
            "persist_enable_arrow_lgalloc_noncc_sizes",
            "controller_past_generation_replica_cleanup_retry_interval",
            "enable_0dt_deployment_sources",
            "enable_0dt_caught_up_replica_status_check",
            "wallclock_lag_recording_interval",
            "wallclock_lag_histogram_period_interval",
            "enable_timely_zero_copy",
            "enable_timely_zero_copy_lgalloc",
            "timely_zero_copy_limit",
            "arrangement_exert_proportionality",
            "txn_wal_apply_ensure_schema_match",
            "persist_txns_data_shard_retryer_initial_backoff",
            "persist_txns_data_shard_retryer_multiplier",
            "persist_txns_data_shard_retryer_clamp",
            "storage_cluster_shutdown_grace_period",
            "storage_dataflow_delay_sources_past_rehydration",
            "storage_dataflow_suspendable_sources",
            "storage_downgrade_since_during_finalization",
            "replica_metrics_history_retention_interval",
            "wallclock_lag_history_retention_interval",
            "wallclock_global_lag_histogram_retention_interval",
            "kafka_client_id_enrichment_rules",
            "kafka_offset_commit_refresh_interval",
            "kafka_poll_max_wait",
            "kafka_default_aws_privatelink_endpoint_identification_algorithm",
            "kafka_buffered_event_resize_threshold_elements",
            "kafka_low_watermark_check",
            "mysql_replication_heartbeat_interval",
            "postgres_fetch_slot_resume_lsn_interval",
            "pg_schema_validation_interval",
            "pg_source_replication_slot_creation_timeout",
            "storage_enforce_external_addresses",
            "storage_upsert_prevent_snapshot_buffering",
            "storage_rocksdb_use_merge_operator",
            "storage_upsert_max_snapshot_batch_buffering",
            "storage_rocksdb_cleanup_tries",
            "storage_suspend_and_restart_delay",
            "storage_reclock_to_latest",
            "storage_use_continual_feedback_upsert",
            "storage_server_maintenance_interval",
            "storage_sink_progress_search",
            "storage_sink_ensure_topic_config",
            "ore_overflowing_behavior",
            "sql_server_max_lsn_wait",
            "sql_server_snapshot_progress_report_interval",
            "sql_server_cdc_cleanup_change_table",
            "sql_server_cdc_cleanup_change_table_max_deletes",
            "default_timestamp_interval",
            "allow_user_sessions",
            "enable_0dt_deployment",
            "with_0dt_deployment_max_wait",
            "with_0dt_deployment_ddl_check_interval",
            "enable_0dt_deployment_panic_after_timeout",
            "enable_0dt_caught_up_check",
            "with_0dt_caught_up_check_allowed_lag",
            "with_0dt_caught_up_check_cutoff",
            "with_0dt_caught_up_check_stability_period",
            "enable_0dt_caught_up_stability_check",
            "enable_0dt_hydrate_migrated_builtin_mvs",
            "enable_statement_lifecycle_logging",
            "enable_introspection_subscribes",
            "plan_insights_notice_fast_path_clusters_optimize_duration",
            "enable_expression_cache",
            "enable_password_auth",
            "enable_mcp_agent",
            "enable_mcp_agent_query_tool",
            "enable_mcp_agent_read_data_product_tool",
            "enable_mcp_developer",
            "enable_mcp_developer_query_tool",
            "enable_mcp_unified",
            "mcp_max_response_size",
            "mcp_request_timeout",
            "mz_metrics_lgalloc_map_refresh_interval",
            "mz_metrics_lgalloc_refresh_interval",
            "mz_metrics_rusage_refresh_interval",
            "mz_metrics_usage_refresh_interval",
            "compute_peek_response_stash_batch_max_runs",
            "compute_peek_response_stash_read_batch_size_bytes",
            "compute_peek_response_stash_read_memory_budget_bytes",
            "storage_statistics_retention_duration",
            "enable_paused_cluster_readhold_downgrade",
            "enable_with_ordinality_legacy_fallback",
            "kafka_retry_backoff",
            "kafka_retry_backoff_max",
            "kafka_reconnect_backoff",
            "kafka_reconnect_backoff_max",
            "kafka_sink_message_max_bytes",
            "kafka_sink_batch_size",
            "kafka_sink_batch_num_messages",
            "kafka_source_fetch_message_max_bytes",
            "kafka_source_receive_message_max_bytes",
            "pg_source_validate_timeline",
            "sql_server_source_validate_restore_history",
            "oidc_issuer",
            "oidc_audience",
            "oidc_authentication_claim",
            "oidc_group_role_sync_enabled",
            "oidc_group_claim",
            "oidc_group_role_sync_strict",
            "console_oidc_client_id",
            "console_oidc_scopes",
            "cluster_controller_tick_interval",
            "enable_background_alter_cluster",
            "default_cluster_reconfiguration_timeout",
            # A safety bound on read-then-write dependency validation. Flipping
            # it low would make ordinary DELETE/UPDATE/INSERT ... SELECT fail,
            # which the workload does not expect.
            "read_then_write_max_dependencies",
            "enable_hydration_burst",
            "default_hydration_burst_linger",
            # The graceful cut-over lag gate. Flipping the gate off or the
            # allowance to an arbitrary value mid-reconfiguration changes when a
            # cut-over fires, which the workload does not model.
            "enable_cluster_reconfiguration_lag_gate",
            "cluster_reconfiguration_allowed_lag",
        ]

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # `EXPERIMENTAL ARRANGEMENT COMPRESSION` is managed-only. The
            # tracked `managed` flag can lag reality (e.g. an in-flight CREATE
            # lost to a kill), so the option can land on a cluster that is
            # unmanaged by the time the ALTER runs. Two code paths reject it:
            # the planner and the sequencer's defense-in-depth check, each with
            # its own message, and which one fires depends on the timing of the
            # desync.
            "EXPERIMENTAL ARRANGEMENT COMPRESSION not supported for unmanaged clusters",
            "Cannot change EXPERIMENTAL ARRANGEMENT COMPRESSION of unmanaged clusters",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with FlipFlagsAction.interval_lock:
            now = time.time()
            if now - FlipFlagsAction.last_flip < FlipFlagsAction.MIN_INTERVAL_SEC:
                return False
            FlipFlagsAction.last_flip = now

        # A tenth of the time set a random cluster's arrangement dictionary
        # compression instead of flipping a global flag. The per-cluster option
        # and the global `enable_arrangement_dictionary_compression_alpha` flag
        # interact: the flag only gates whether a replica honors the configured
        # value at creation time, so exercising both concurrently is what makes
        # this interesting.
        cluster: Cluster | None = None
        flag_name = ""
        flag_value = ""

        if self.rng.random() < 0.1:
            with exe.db.lock:
                # Skip the first cluster: it hosts sources and sinks, and a
                # compression change reprovisions the cluster's replicas.
                # EXPERIMENTAL ARRANGEMENT COMPRESSION is only valid on managed
                # clusters.
                managed = [c for c in exe.db.clusters[1:] if c.managed]
            if not managed:
                return False
            cluster = self.rng.choice(managed)
        else:
            flag_name = self.rng.choice(list(self.flags_with_values.keys()))

            # TODO: Remove when https://linear.app/materializeinc/issue/DB-138 is fixed
            if exe.db.scenario == Scenario.ZeroDowntimeDeploy and flag_name.startswith(
                "persist_use_critical_since_"
            ):
                return False

            # `persist_pg_consensus_read_committed` requires a Postgres consensus
            # backend. The external scenarios run against CockroachDB, where it
            # panics persist, so never flip it on there.
            if (
                flag_name == "persist_pg_consensus_read_committed"
                and exe.db.scenario in COCKROACH_SCENARIOS
            ):
                return False

            flag_value = self.rng.choice(self.flags_with_values[flag_name])

        # Occasionally restore the default instead, a distinct path from
        # SET-to-value.
        reset = self.rng.random() < 0.1

        conn = None

        try:
            conn = self.create_system_connection(exe)
            if cluster is not None:
                self.set_cluster_compression(conn, cluster)
            elif reset:
                self.reset_flag(conn, flag_name)
                # Gates reading exe.db.flags fall back to their conservative
                # default when the key is absent.
                exe.db.flags.pop(flag_name, None)
            else:
                self.flip_flag(conn, flag_name, flag_value)
                exe.db.flags[flag_name] = flag_value
            return True
        except OperationalError:
            # ignore it
            return False
        except Exception as e:
            raise QueryError(str(e), "FlipFlags")
        finally:
            if conn is not None:
                conn.close()

    def flip_flag(self, conn: Connection, flag_name: str, flag_value: str) -> None:
        with conn.cursor() as cur:
            cur.execute(
                f"ALTER SYSTEM SET {flag_name} = {flag_value};".encode(),
            )

    def set_cluster_compression(self, conn: Connection, cluster: Cluster) -> None:
        # Randomly set an explicit value or reset to the default. On a managed
        # cluster this reprovisions the controller-owned replicas, so it
        # exercises the per-cluster and per-replica configuration path.
        if self.rng.choice([True, False]):
            value = self.rng.choice(["TRUE", "FALSE"])
            option = f"SET (EXPERIMENTAL ARRANGEMENT COMPRESSION = {value})"
        else:
            option = "RESET (EXPERIMENTAL ARRANGEMENT COMPRESSION)"
        with conn.cursor() as cur:
            cur.execute(f"ALTER CLUSTER {cluster} {option};".encode())

    def reset_flag(self, conn: Connection, flag_name: str) -> None:
        with conn.cursor() as cur:
            cur.execute(
                f"ALTER SYSTEM RESET {flag_name};".encode(),
            )


class CreateViewAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            # Columns could have been renamed, we don't lock the base objects
            # to get more interesting race conditions
            errors += ["does not exist"]
        errors += [
            "replica-targeted materialized views is not supported",
            "unknown cluster replica",
        ]
        return errors

    def run(self, exe: Executor) -> bool:
        temp = self.rng.choice([True, False])
        with exe.db.lock:
            if len(exe.db.views) >= MAX_VIEWS:
                return False
            view_id = exe.db.view_id
            exe.db.view_id += 1
        # Don't use views for now since LIMIT 1 and statement_timeout are
        # not effective yet at preventing long-running queries and OoMs.
        base_object = self.rng.choice(exe.db.db_objects_without_views())
        base_object2: DBObject | None = self.rng.choice(
            exe.db.db_objects_without_views()
        )
        if self.rng.choice([True, False]) or base_object2 == base_object:
            base_object2 = None
        if temp:
            schema = MzTempSchema(self.rng.choice(exe.db.dbs))
            view = View(
                self.rng,
                view_id,
                base_object,
                base_object2,
                schema,
                scenario=exe.db.scenario,
                temp=True,
            )
            view.create(exe)
        else:
            try:
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
            with schema.lock:
                if schema not in exe.db.schemas:
                    return False
                view = View(
                    self.rng,
                    view_id,
                    base_object,
                    base_object2,
                    schema,
                    scenario=exe.db.scenario,
                )
                # Randomly make materialized views replica-targeted
                if (
                    view.materialized
                    and exe.db.flags.get(
                        "enable_replica_targeted_materialized_views", "FALSE"
                    )
                    == "TRUE"
                    and self.rng.choice([True, False])
                ):
                    clusters_with_replicas = [c for c in exe.db.clusters if c.replicas]
                    if clusters_with_replicas:
                        cluster = self.rng.choice(clusters_with_replicas)
                        view.target_replica = self.rng.choice(cluster.replicas)
                view.create(exe)
        exe.db.views.append(view)
        if temp:
            exe.temp_objects.append(view)
        return True


class DropViewAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            views = [view for view in exe.db.views if not view.temp]
            if not views:
                return False
            view = self.rng.choice(views)
        with view.lock:
            # Was dropped while we were acquiring lock
            if view not in exe.db.views:
                return False

            if view.materialized:
                query = f"DROP MATERIALIZED VIEW {view}"
            else:
                query = f"DROP VIEW {view}"
            exe.execute(query, http=Http.RANDOM)
            # A concurrent CASCADE drop's untrack_objects_in_schemas may have
            # already filtered this view out of the list, tolerate that.
            try:
                exe.db.views.remove(view)
            except ValueError:
                pass
        return True


class CreateOrReplaceViewAction(Action):
    """In-place swap of an existing view's definition via CREATE OR REPLACE.

    The body is unchanged, so dependents stay valid, but the coordinator still
    tears down and rebuilds the item (and the dataflow, for a materialized
    view). Racing that swap against reads and concurrent DDL is the point."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        errors = [
            # A dependent references a column the replacement would drop. The
            # body is unchanged here, but a concurrent replacement may have
            # changed it.
            "still depended upon by",
            "replica-targeted materialized views is not supported",
            "unknown cluster replica",
        ] + super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            # A base object was renamed, invalidating the captured body.
            errors += ["does not exist", "ambiguous reference to schema name"]
        return errors

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # TODO: Reenable materialized views when SQL-521 is fixed
            views = [
                view for view in exe.db.views if not view.temp and not view.materialized
            ]
            if not views:
                return False
            view = self.rng.choice(views)
        with view.lock:
            if view not in exe.db.views:
                return False
            view.create(exe, or_replace=True)
        return True


class CreateRoleAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.roles) >= MAX_ROLES:
                return False
            role_id = exe.db.role_id
            exe.db.role_id += 1
        role = Role(role_id)
        role.create(exe)
        exe.db.roles.append(role)
        return True


class DropRoleAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "cannot be dropped because some objects depend on it",
            "current role cannot be dropped",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
        with role.lock:
            # Was dropped while we were acquiring lock
            if role not in exe.db.roles:
                return False

            query = f"DROP ROLE {role}"
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # expected, see database-issues#6156
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "unknown role" not in e.msg
                ):
                    raise e
            exe.db.roles.remove(role)
        return True


class AlterRoleAction(Action):
    """ALTER ROLE ... SET / RESET a default session variable.

    Exercises the per-role session-default path (applied at session init) and
    role-name resolution on the ALTER path, neither of which CREATE/DROP ROLE
    touch. Part of broadening ALTER coverage (the ALTER paths are where several
    catalog bugs have hidden vs the well-worn CREATE/DROP)."""

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
        with role.lock:
            # Was dropped while we were acquiring the lock.
            if role not in exe.db.roles:
                return False
            var, value = self.rng.choice(
                [
                    ("cluster", "'quickstart'"),
                    ("transaction_isolation", "'serializable'"),
                    ("statement_timeout", "'120s'"),
                    ("search_path", "public"),
                ]
            )
            query = (
                f"ALTER ROLE {role} RESET {var}"
                if self.rng.choice([True, False])
                else f"ALTER ROLE {role} SET {var} = {value}"
            )
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # Concurrent DROP ROLE, expected as with DropRoleAction.
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "unknown role" not in e.msg
                ):
                    raise e
        return True


class CreateClusterAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.clusters) >= MAX_CLUSTERS:
                return False
            cluster_id = exe.db.cluster_id
            exe.db.cluster_id += 1
        cluster = Cluster(
            cluster_id,
            managed=self.rng.choice([True, False]),
            size=self.rng.choice(["scale=1,workers=1", "scale=1,workers=2"]),
            replication_factor=self.rng.choice([1, 2]),
            introspection_interval="1s",
        )
        cluster.create(exe)
        exe.db.clusters.append(cluster)
        return True


class DropClusterAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # cannot drop cluster "..." because other objects depend on it
            "because other objects depend on it",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.clusters) <= 1:
                return False
            # Keep the first cluster with 1 replica for sources/sinks
            cluster = self.rng.choice(exe.db.clusters[1:])
        with cluster.lock:
            # Was dropped while we were acquiring lock
            if cluster not in exe.db.clusters:
                return False

            # Avoid removing all clusters
            if len(exe.db.clusters) <= 1:
                return False

            query = f"DROP CLUSTER {cluster}"
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # expected, see database-issues#6156
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "unknown cluster" not in e.msg
                ):
                    raise e
            exe.db.clusters.remove(cluster)
        return True


class SwapClusterAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "object state changed while transaction was in progress",
        ] + super().errors_to_ignore(exe)

    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario == Scenario.Rename

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.clusters) < 2:
                return False
            cluster_ids = sorted(self.rng.sample(range(0, len(exe.db.clusters)), 2))
            cluster1 = exe.db.clusters[cluster_ids[0]]
            cluster2 = exe.db.clusters[cluster_ids[1]]
        with cluster1.lock, cluster2.lock:
            if cluster1 not in exe.db.clusters:
                return False
            if cluster2 not in exe.db.clusters:
                return False

            if self.rng.choice([True, False]):
                exe.execute(
                    f"ALTER CLUSTER {cluster1} SWAP WITH {identifier(cluster2.name())}",
                    # http=Http.RANDOM,  # Fails, see https://buildkite.com/materialize/nightly/builds/7362#018ecc56-787f-4cc2-ac54-1c8437af164b
                )
            else:
                # A concurrent swap of a disjoint pair uses a different tmp
                # name.
                tmp_name = f"tmp_cluster_{cluster1.cluster_id}_{cluster2.cluster_id}"
                exe.cur.connection.autocommit = False
                try:
                    exe.execute(
                        f"ALTER CLUSTER {cluster1} RENAME TO {identifier(tmp_name)}"
                    )
                    exe.execute(
                        f"ALTER CLUSTER {cluster2} RENAME TO {identifier(cluster1.name())}"
                    )
                    exe.execute(
                        f"ALTER CLUSTER {identifier(tmp_name)} RENAME TO {identifier(cluster2.name())}"
                    )
                    exe.commit()
                finally:
                    try:
                        exe.cur.connection.autocommit = True
                    except:
                        exe.reconnect_next = True
            cluster1.cluster_id, cluster2.cluster_id = (
                cluster2.cluster_id,
                cluster1.cluster_id,
            )
            cluster1.rename, cluster2.rename = cluster2.rename, cluster1.rename
        return True


class SetClusterAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "SET cluster cannot be called in an active transaction",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.clusters:
                return False
            try:
                cluster = self.rng.choice(exe.db.clusters)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        http = self.rng.choice([Http.NO, Http.YES])
        if self.rng.choice([True, False]):
            exe.commit(http=http)
        else:
            exe.rollback(http=http)
        query = f"SET CLUSTER = {cluster}"
        exe.execute(query, http=http)
        return True


class CreateClusterReplicaAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # Keep cluster 0 with 1 replica for sources/sinks. Only unmanaged
            # clusters support CREATE CLUSTER REPLICA. Without the
            # MAX_CLUSTER_REPLICAS cap the replica count random-walks upward
            # (drops skip at <= 1 replica) into max_replicas_per_cluster.
            unmanaged_clusters = [
                c
                for c in exe.db.clusters[1:]
                if not c.managed and len(c.replicas) < MAX_CLUSTER_REPLICAS
            ]
            if not unmanaged_clusters:
                return False
            cluster = self.rng.choice(unmanaged_clusters)
            replica_id = cluster.replica_id
            cluster.replica_id += 1
        with cluster.lock:
            if cluster not in exe.db.clusters or cluster.managed:
                return False

            replica = ClusterReplica(
                replica_id,
                size=self.rng.choice(["scale=1,workers=1", "scale=1,workers=2"]),
                cluster=cluster,
            )
            replica.create(exe)
            cluster.replicas.append(replica)
            return True


class DropClusterReplicaAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # Keep cluster 0 with 1 replica for sources/sinks
            unmanaged_clusters = [c for c in exe.db.clusters[1:] if not c.managed]
            if not unmanaged_clusters:
                return False
            cluster = self.rng.choice(unmanaged_clusters)
            # Avoid "has no replicas available to service request" error
            if len(cluster.replicas) <= 1:
                return False
            replica = self.rng.choice(cluster.replicas)

        with cluster.lock, replica.lock:
            # Was dropped while we were acquiring lock
            if replica not in cluster.replicas:
                return False
            if cluster not in exe.db.clusters:
                return False
            # Avoid "has no replicas available to service request" error
            if len(cluster.replicas) <= 1:
                return False

            query = f"DROP CLUSTER REPLICA {cluster}.{replica}"
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # expected, see database-issues#6156
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "has no CLUSTER REPLICA named" not in e.msg
                ):
                    raise e
            cluster.replicas.remove(replica)
        return True


class ReconfigureClusterAction(Action):
    """Gracefully resize a random managed cluster and watch its record settle.

    The asserted invariant is that a reconfiguration record never sits
    in-progress past its own deadline, whether it cuts over or rolls back.
    Regression coverage for SQL-530: readiness must not wait for
    single-replica sources (Postgres, MySQL, SQL Server) hosted on the
    cluster, which never hydrate on the reconfiguration's target replicas
    and used to wedge the reconfiguration until its deadline rolled it back.
    """

    def applicable(self, exe: Executor) -> bool:
        # Convergence cannot be asserted while environmentd is killed,
        # restored from backup, or fenced out by a 0dt deploy.
        return exe.db.scenario not in (
            Scenario.Kill,
            Scenario.BackupRestore,
            Scenario.ZeroDowntimeDeploy,
        )

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            managed_clusters = [c for c in exe.db.clusters if c.managed]
            if not managed_clusters:
                return False
            cluster = self.rng.choice(managed_clusters)
        # Hold the cluster lock for the whole reconfiguration so no concurrent
        # rename, swap, or drop invalidates the polled name and no concurrent
        # resize folds another size into the in-flight record.
        with cluster.lock:
            if cluster not in exe.db.clusters:
                return False
            new_size = self.rng.choice(
                [
                    s
                    for s in [
                        "scale=1,workers=1",
                        "scale=1,workers=4",
                        "scale=2,workers=2",
                    ]
                    if s != cluster.size
                ]
            )
            alter_started = time.time()
            exe.execute(
                f"ALTER CLUSTER {cluster} SET (SIZE '{new_size}') WITH (WAIT UNTIL READY (TIMEOUT '120s', ON TIMEOUT ROLLBACK))",
                http=Http.RANDOM,
            )
            # With background ALTER CLUSTER the statement returns immediately
            # and the controller converges the durable record, so poll the
            # realized config. A rollback at the deadline (status "timed-out")
            # is a legitimate outcome: readiness can be genuinely unreachable,
            # e.g. when another worker put a REFRESH EVERY materialized view
            # with a far-future refresh on the cluster, which cannot hydrate
            # on the target replicas before its refresh time. What must never
            # happen is a record staying "in-progress" past its own deadline,
            # which is how a wedged readiness check (SQL-530) manifests.
            #
            # `mz_now()` is the timestamp the read itself ran at, and comparing
            # it against the record's `deadline` is what makes that assertion
            # sound. `mz_clusters` is a builtin table and
            # `mz_cluster_reconfigurations` a builtin materialized view
            # maintained by mz_catalog_server, and a SERIALIZABLE read of either
            # takes the freshest timestamp that does not block, so under load it
            # can lag wall clock by minutes. Judging the deadline against the
            # test's wall clock therefore calls a correctly rolled-back record
            # wedged as soon as the read lags. Both sides coming from the same
            # read keeps them in the same frame, stale or not.
            name_literal = cluster.name().replace("'", "''")
            query = (
                "SELECT c.size, r.status, r.deadline::text, mz_now()::text "
                "FROM mz_clusters c "
                "LEFT JOIN mz_internal.mz_cluster_reconfigurations r ON r.cluster_id = c.id "
                f"WHERE c.name = '{name_literal}'"
            )
            # The deadline our own ALTER wrote is `now() + 120s` in the same
            # millisecond epoch `mz_now()` reports, so a read past this is
            # guaranteed to show our record or a later one, never a stale
            # terminal record from an earlier reconfiguration of this cluster.
            our_deadline_ms = int((alter_started + 120) * 1000)
            seen = False
            # Must stay comfortably under the 300s the run gives all workers to
            # join after `end_time` (`parallel_workload.run`). A poll that
            # outlives that budget makes a worker doing its job look wedged, and
            # the run then hard-exits 0 without its final checks.
            poll_until = time.time() + 240
            while time.time() < poll_until:
                exe.execute(query)
                rows = exe.cur.fetchall()
                if not rows:
                    # `mz_clusters` is a builtin table, so the read can lag a
                    # concurrent rename or swap of this cluster and not show
                    # the polled name yet. Keep polling and let the check
                    # below decide, rather than indexing an empty result.
                    time.sleep(1)
                    continue
                seen = True
                size, status, record_deadline, read_ts = rows[0]
                read_ts_ms = int(read_ts)
                if size == new_size:
                    cluster.size = new_size
                    return True
                # 60s of slack over the controller's 5s tick, which is what
                # turns a reached deadline into the terminal status.
                if (
                    status == "in-progress"
                    and read_ts_ms > int(record_deadline) + 60_000
                ):
                    raise ValueError(
                        f"Graceful reconfiguration of cluster {cluster} to size "
                        f"{new_size} sat in-progress {read_ts_ms - int(record_deadline)}ms "
                        f"past its deadline {record_deadline}"
                    )
                # A settled record is retained with its terminal status, so a
                # NULL from the LEFT JOIN means the record this ALTER wrote is
                # gone, which no code path is allowed to do. Every writer of the
                # durable field keeps the record and only moves its status:
                # `reshape_alter_cluster_managed` writes InProgress or, for an
                # ALTER back to the realized shape, Cancelled;
                # `cancel_carried_reconfiguration` mutates the status in place;
                # and the controller's three writes are Finalized, TimedOut and
                # ResourceExhausted. `ReconfigurationWrite.record` is an Option
                # documented as "None to clear it", but nothing constructs that.
                # The relation also drops a cluster that stops being managed, and
                # environmentd's bootstrap is the one place that resets the field
                # outright, hence the scenario carve-outs in `applicable` and no
                # `SET (MANAGED ...)` anywhere in the workload.
                if read_ts_ms > our_deadline_ms and status is None:
                    raise ValueError(
                        f"Reconfiguration record of cluster {cluster} is gone as of "
                        f"{read_ts_ms}, past the deadline {our_deadline_ms} of the "
                        f"reconfiguration to size {new_size} that wrote it"
                    )
                # Any settled record is a legitimate end state, so stop on every
                # status but "in-progress". A rollback at the deadline
                # ("timed-out"), a controller that could not get the replicas
                # ("resource-exhausted"), a concurrent shape-touching ALTER
                # calling the transition off ("cancelled"), or one that
                # retargeted it to a shape that then cut over ("finalized" on a
                # size that is not ours) all mean the reconfiguration settled.
                # FlipFlagsAction alters EXPERIMENTAL ARRANGEMENT COMPRESSION
                # without holding the cluster lock, and that is a shape
                # dimension (`alter_changes_replica_shape`), so it reaches the
                # record this poll is watching. Once ours settles, such an ALTER
                # even starts a fresh record, in-progress with the 24h default
                # deadline, which is why running out of the budget below on an
                # in-progress record is not by itself a failure.
                if read_ts_ms > our_deadline_ms and status != "in-progress":
                    return True
                time.sleep(1)
            if not seen:
                raise ValueError(
                    f"Cluster {cluster} was never observed in mz_clusters under the "
                    f"name the reconfiguration to size {new_size} polled for, so the "
                    f"name the workload holds does not match the catalog"
                )
            return True


class GrantPrivilegesAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
            privilege = self.rng.choice(["SELECT", "INSERT", "UPDATE", "DELETE", "ALL"])
            tables_views: list[DBObject] = [*exe.db.tables, *exe.db.views]
            table = self.rng.choice(tables_views)
        with table.lock, role.lock:
            if table not in [*exe.db.tables, *exe.db.views]:
                return False
            if role not in exe.db.roles:
                return False

            query = f"GRANT {privilege} ON {table} TO {role}"
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # expected, see database-issues#6156
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "unknown role" not in e.msg
                ):
                    raise e
        return True


class RevokePrivilegesAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
            privilege = self.rng.choice(["SELECT", "INSERT", "UPDATE", "DELETE", "ALL"])
            tables_views: list[DBObject] = [*exe.db.tables, *exe.db.views]
            table = self.rng.choice(tables_views)
        with table.lock, role.lock:
            if table not in [*exe.db.tables, *exe.db.views]:
                return False
            if role not in exe.db.roles:
                return False

            query = f"REVOKE {privilege} ON {table} FROM {role}"
            try:
                exe.execute(query, http=Http.RANDOM)
            except QueryError as e:
                # expected, see database-issues#6156
                if (
                    exe.db.scenario not in (Scenario.Kill, Scenario.ZeroDowntimeDeploy)
                    or "unknown role" not in e.msg
                ):
                    raise e
        return True


class GrantRoleAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "unknown role",
            # Concurrent memberships can close a cycle, which is rejected.
            "is a member of role",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.roles) < 2:
                return False
            role1, role2 = self.rng.sample(exe.db.roles, 2)
            # Both locks are held across the round trip below, so take them in
            # a fixed order. Two workers that sampled the same pair in
            # opposite orders would otherwise deadlock. The GRANT operands
            # keep the sampled order, so memberships still form in both
            # directions, including the cycles this action provokes.
            first, second = sorted((role1, role2), key=lambda role: role.role_id)
        with first.lock, second.lock:
            if role1 not in exe.db.roles or role2 not in exe.db.roles:
                return False
            exe.execute(f"GRANT {role1} TO {role2}", http=Http.RANDOM)
        return True


class RevokeRoleAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "unknown role",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.roles) < 2:
                return False
            role1, role2 = self.rng.sample(exe.db.roles, 2)
            # Fixed lock order, as in GrantRoleAction: the sampled order
            # deadlocks two workers that picked the same pair, and the REVOKE
            # operands have to stay in the sampled order.
            first, second = sorted((role1, role2), key=lambda role: role.role_id)
        with first.lock, second.lock:
            if role1 not in exe.db.roles or role2 not in exe.db.roles:
                return False
            exe.execute(f"REVOKE {role1} FROM {role2}", http=Http.RANDOM)
        return True


class AlterOwnerAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = [
            "unknown role",
            "must be a member of",
        ] + super().errors_to_ignore(exe)
        if exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly):
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        # Only the snapshot needs the global lock, see CommentAction.
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
            tables = list(exe.db.tables)
            views = list(exe.db.views)
            direct_sources = exe.db.kafka_sources + exe.db.webhook_sources
            table_sources = (
                exe.db.postgres_sources
                + exe.db.mysql_sources
                + exe.db.sql_server_sources
            )
            loadgen_sources = list(exe.db.loadgen_sources)
            sinks = exe.db.kafka_sinks + exe.db.iceberg_sinks
            schemas = list(exe.db.schemas)
            dbs = list(exe.db.dbs)
            clusters = list(exe.db.clusters)

        candidates: list[tuple[str, str]] = []
        # Temp objects cannot change owner, they die with the session.
        for table in tables:
            if not table.temp:
                candidates.append(("TABLE", str(table)))
        for view in views:
            if not view.temp:
                candidates.append(
                    (
                        "MATERIALIZED VIEW" if view.materialized else "VIEW",
                        str(view),
                    )
                )
        # Kafka and webhook source objects are readable directly, the
        # others follow the source-table model: str(obj) names the table,
        # the ingestion source is a separate catalog item.
        for source in direct_sources:
            candidates.append(("SOURCE", str(source)))
        for source in table_sources:
            candidates.append(("TABLE", str(source)))
            candidates.append(
                (
                    "SOURCE",
                    f"{source.schema}.{identifier(source.executor.source)}",
                )
            )
        for source in loadgen_sources:
            candidates.append(("TABLE", str(source)))
            candidates.append(
                ("SOURCE", f"{source.schema}.{identifier(source.source_name())}")
            )
        for sink in sinks:
            candidates.append(("SINK", str(sink)))
        for schema in schemas:
            candidates.append(("SCHEMA", str(schema)))
        for db in dbs:
            candidates.append(("DATABASE", str(db)))
        for cluster in clusters:
            candidates.append(("CLUSTER", str(cluster)))
        candidates.append(("SECRET", "materialize.public.pgpass"))
        for conn in AlterConnectionAction.SET_CLAUSES:
            candidates.append(("CONNECTION", f"materialize.public.{conn}"))
        kind, name = self.rng.choice(candidates)
        with role.lock:
            if role not in exe.db.roles:
                return False
            exe.execute(f"ALTER {kind} {name} OWNER TO {role}", http=Http.RANDOM)
        return True


class AlterDefaultPrivilegesAction(Action):
    # Privileges per object type. The bool pair is (allows IN SCHEMA, allows IN
    # DATABASE): schema-scoped objects accept both, SCHEMAS only IN DATABASE,
    # DATABASES and CLUSTERS neither. Mixing e.g. ON DATABASES with IN DATABASE
    # is a plan error, not a race, so it is generated out.
    OBJECT_TYPES = {
        "TABLES": (["SELECT", "INSERT", "UPDATE", "DELETE", "ALL"], True, True),
        "TYPES": (["USAGE", "ALL"], True, True),
        "SECRETS": (["USAGE", "ALL"], True, True),
        "CONNECTIONS": (["USAGE", "ALL"], True, True),
        "SCHEMAS": (["USAGE", "CREATE", "ALL"], False, True),
        "DATABASES": (["USAGE", "CREATE", "ALL"], False, False),
        "CLUSTERS": (["USAGE", "CREATE", "ALL"], False, False),
    }

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = [
            "unknown role",
            "unknown schema",
            "unknown database",
            "must be a member of",
            # FOR ALL ROLES and system-adjacent grants require privileges the
            # (possibly reconnected-as-a-random-role) session may lack.
            "permission denied to",
        ] + super().errors_to_ignore(exe)
        return result

    def run(self, exe: Executor) -> bool:
        object_type = self.rng.choice(list(self.OBJECT_TYPES.keys()))
        privileges, allows_in_schema, allows_in_database = self.OBJECT_TYPES[
            object_type
        ]
        privilege = self.rng.choice(privileges)
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
            for_clause = self.rng.choice(
                ["FOR ALL ROLES"] + [f"FOR ROLE {r}" for r in exe.db.roles]
            )
            in_clause = ""
            if allows_in_schema and exe.db.schemas and self.rng.random() < 0.3:
                in_clause = f" IN SCHEMA {self.rng.choice(exe.db.schemas)}"
            elif allows_in_database and exe.db.dbs and self.rng.random() < 0.3:
                in_clause = f" IN DATABASE {self.rng.choice(exe.db.dbs)}"
        with role.lock:
            if role not in exe.db.roles:
                return False
            if self.rng.choice([True, False]):
                query = f"ALTER DEFAULT PRIVILEGES {for_clause}{in_clause} GRANT {privilege} ON {object_type} TO {role}"
            else:
                query = f"ALTER DEFAULT PRIVILEGES {for_clause}{in_clause} REVOKE {privilege} ON {object_type} FROM {role}"
            exe.execute(query, http=Http.RANDOM)
        return True


class BroadPrivilegesAction(Action):
    """GRANT/REVOKE on object classes beyond the tables and views covered by
    Grant/RevokePrivilegesAction."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "unknown role",
            "unknown schema",
            "unknown database",
            "unknown cluster",
            # System privileges require superuser, which a session reconnected
            # as a random role does not have.
            "permission denied to",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.roles:
                return False
            role = self.rng.choice(exe.db.roles)
            targets: list[tuple[str, list[str]]] = [
                ("SYSTEM", ["CREATEDB", "CREATECLUSTER", "CREATEROLE", "ALL"]),
                ("SECRET materialize.public.pgpass", ["USAGE", "ALL"]),
                (
                    f"CONNECTION materialize.public.{self.rng.choice(list(AlterConnectionAction.SET_CLAUSES))}",
                    ["USAGE", "ALL"],
                ),
            ]
            if exe.db.schemas:
                targets.append(
                    (
                        f"SCHEMA {self.rng.choice(exe.db.schemas)}",
                        ["USAGE", "CREATE", "ALL"],
                    )
                )
            if exe.db.dbs:
                targets.append(
                    (
                        f"DATABASE {self.rng.choice(exe.db.dbs)}",
                        ["USAGE", "CREATE", "ALL"],
                    )
                )
            if exe.db.clusters:
                targets.append(
                    (
                        f"CLUSTER {self.rng.choice(exe.db.clusters)}",
                        ["USAGE", "CREATE", "ALL"],
                    )
                )
            target, privileges = self.rng.choice(targets)
            privilege = self.rng.choice(privileges)
        with role.lock:
            if role not in exe.db.roles:
                return False
            if self.rng.choice([True, False]):
                exe.execute(
                    f"GRANT {privilege} ON {target} TO {role}", http=Http.RANDOM
                )
            else:
                exe.execute(
                    f"REVOKE {privilege} ON {target} FROM {role}", http=Http.RANDOM
                )
        return True


class ShowAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                # SHOW CREATE CLUSTER only works for managed clusters. We only
                # target managed ones, this covers a managed->unmanaged race.
                "SHOW CREATE for unmanaged clusters not yet supported",
                # With auto_route_catalog_queries off, SHOW compiles to a
                # catalog query on the active cluster, so it shares the read
                # transaction's timedomain.
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
            ]
        )
        if exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly):
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        if self.rng.choice([True, False]):
            schema_scoped = [
                "SHOW TABLES",
                "SHOW VIEWS",
                "SHOW MATERIALIZED VIEWS",
                "SHOW SOURCES",
                "SHOW SINKS",
                "SHOW INDEXES",
                "SHOW OBJECTS",
                "SHOW SECRETS",
                "SHOW CONNECTIONS",
                "SHOW TYPES",
            ]
            other = [
                "SHOW CLUSTERS",
                "SHOW CLUSTER REPLICAS",
                "SHOW DATABASES",
                "SHOW SCHEMAS",
                "SHOW ROLES",
                "SHOW PRIVILEGES",
                "SHOW DEFAULT PRIVILEGES",
                "SHOW ROLE MEMBERSHIP",
                "SHOW ALL",
            ]
            if self.rng.choice([True, False]):
                query = self.rng.choice(schema_scoped)
                with exe.db.lock:
                    if exe.db.schemas and self.rng.choice([True, False]):
                        query += f" FROM {self.rng.choice(exe.db.schemas)}"
                if self.rng.random() < 0.2:
                    query += " LIKE '%1%'"
            else:
                query = self.rng.choice(other)
        else:
            # Only the snapshot needs the global lock, see CommentAction.
            with exe.db.lock:
                tables = list(exe.db.tables)
                views = list(exe.db.views)
                direct_sources = exe.db.kafka_sources + exe.db.webhook_sources
                table_sources = (
                    exe.db.postgres_sources
                    + exe.db.mysql_sources
                    + exe.db.sql_server_sources
                )
                loadgen_sources = list(exe.db.loadgen_sources)
                sinks = exe.db.kafka_sinks + exe.db.iceberg_sinks
                indexes = list(exe.db.indexes)
                clusters = list(exe.db.clusters)

            candidates: list[tuple[str, str]] = [
                ("CONNECTION", "materialize.public.kafka_conn"),
                ("CONNECTION", "materialize.public.csr_conn"),
            ]
            for table in tables:
                candidates.append(("TABLE", str(table)))
            for view in views:
                candidates.append(
                    (
                        "MATERIALIZED VIEW" if view.materialized else "VIEW",
                        str(view),
                    )
                )
            # Kafka and webhook sources are readable directly. The others
            # follow the source-table model where str() is the table and
            # the ingestion source is a separate catalog item.
            for source in direct_sources:
                candidates.append(("SOURCE", str(source)))
            for source in table_sources:
                candidates.append(("TABLE", str(source)))
                candidates.append(
                    (
                        "SOURCE",
                        f"{source.schema}.{identifier(source.executor.source)}",
                    )
                )
            for source in loadgen_sources:
                candidates.append(("TABLE", str(source)))
                candidates.append(
                    (
                        "SOURCE",
                        f"{source.schema}.{identifier(source.source_name())}",
                    )
                )
            for sink in sinks:
                candidates.append(("SINK", str(sink)))
            for index in indexes:
                candidates.append(("INDEX", str(index)))
            for cluster in clusters:
                # SHOW CREATE CLUSTER is not supported for unmanaged
                # clusters.
                if cluster.managed:
                    candidates.append(("CLUSTER", str(cluster)))
            kind, name = self.rng.choice(candidates)
            # SHOW REDACTED CREATE CLUSTER is not supported
            redacted = (
                "REDACTED "
                if kind != "CLUSTER" and self.rng.choice([True, False])
                else ""
            )
            query = f"SHOW {redacted}CREATE {kind} {name}"
        exe.execute(query, http=Http.RANDOM, fetch=True)
        return True


class SetSessionVariableAction(Action):
    def __init__(self, rng: random.Random, composition: Composition | None):
        super().__init__(rng, composition)
        self.vars_with_values: dict[str, list[str]] = {
            "statement_timeout": ["'30s'", "'60s'", "'0s'"],
            "application_name": ["'parallel-workload'", "''"],
            "client_min_messages": ["debug1", "info", "notice", "warning", "error"],
            "max_query_result_size": ["100000", "1000000", "1000000000"],
            "emit_timestamp_notice": ["true", "false"],
            "emit_execution_time_notice": ["true", "false"],
            "emit_trace_id_notice": ["true", "false"],
            # Only UTC is accepted, the rejection of other time zones is
            # deliberate error path coverage.
            "timezone": ["'UTC'", "'America/New_York'"],
        }

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "invalid value for parameter",
            "cannot have value",
            "unrecognized configuration parameter",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        var = self.rng.choice(list(self.vars_with_values.keys()))
        # statement_timeout is tracked on the executor, and only a statement on
        # the worker's own session can change what that session times out at.
        # Over the HTTP endpoint the SET or RESET lands on a one-shot session
        # instead, leaving the tracking describing a value nothing has.
        http = Http.NO if var == "statement_timeout" else Http.RANDOM
        if self.rng.random() < 0.2:
            exe.execute(f"RESET {var}", http=http)
            if var == "statement_timeout":
                # Back at the default timeout, so a timeout is a genuine
                # finding again.
                exe.statement_timeout_set = False
            return True
        value = self.rng.choice(self.vars_with_values[var])
        local = "LOCAL " if self.rng.random() < 0.1 else ""
        exe.execute(f"SET {local}{var} = {value}", http=http)
        if var == "statement_timeout":
            # A timeout is expected for as long as this one is configured. A
            # SET LOCAL keeps this set past the transaction that discards the
            # value, which only errs towards tolerating more.
            exe.statement_timeout_set = True
        return True


class DiscardAction(Action):
    def run(self, exe: Executor) -> bool:
        # The session's temp objects die with DISCARD, drop them from the
        # tracked state so other workers stop querying them, mirroring
        # ReconnectAction.
        if exe.temp_objects:
            with exe.db.lock:
                exe.db.tables[:] = [
                    t for t in exe.db.tables if t not in exe.temp_objects
                ]
                exe.db.views[:] = [v for v in exe.db.views if v not in exe.temp_objects]
            exe.temp_objects.clear()
        # Only DISCARD TEMP, not DISCARD ALL. DISCARD ALL (like DEALLOCATE ALL)
        # deallocates every prepared statement, including the ones psycopg
        # transparently auto-prepares. psycopg's client-side cache would then
        # be stale and the next reuse of such a statement fails with
        # "prepared statement ... does not exist". DISCARD TEMP still exercises
        # the temp-object teardown, which is the interesting path here.
        exe.execute("DISCARD TEMP", http=Http.NO)
        return True


# A concurrent ALTER SECRET rotation (the workload only rotates a secret to its
# own value) can transiently expose an empty secret, so validating a connection,
# with VALIDATE CONNECTION or a validating ALTER CONNECTION, sends an empty
# password and the upstream system rejects it (secret-rotation atomicity). The
# same race surfaces with each upstream's own wording.
# TODO: Remove when https://linear.app/materializeinc/issue/SS-347 is fixed.
SECRET_ROTATION_VALIDATION_ERRORS = [
    "empty password returned by client",  # Postgres
    "Access denied for user",  # MySQL
    "Login failed for user",  # SQL Server
]


class ValidateConnectionAction(Action):
    # aws_conn is excluded, MinIO's STS support for validation is unclear.
    CONNECTIONS = [
        "kafka_conn",
        "csr_conn",
        "postgres_conn",
        "mysql_conn",
        "sql_server_conn",
        "polaris_conn",
    ]

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return (
            ["timeout: error trying to connect"]
            + SECRET_ROTATION_VALIDATION_ERRORS
            + super().errors_to_ignore(exe)
        )

    def run(self, exe: Executor) -> bool:
        name = self.rng.choice(self.CONNECTIONS)
        exe.execute(f"VALIDATE CONNECTION materialize.public.{name}", http=Http.NO)
        return True


class AlterConnectionAction(Action):
    # The SET clause per connection, setting the option to the value the
    # connection already has. That still restarts dependent sinks without
    # breaking them. Sources skip an unchanged connection.
    # NOTE: BROKER takes no `=` (it is parsed specially), HOST/URL do.
    SET_CLAUSES = {
        "kafka_conn": "BROKER 'kafka:9092'",
        "csr_conn": "URL = 'http://schema-registry:8081'",
        "postgres_conn": "HOST = 'postgres'",
        "mysql_conn": "HOST = 'mysql'",
        "sql_server_conn": "HOST = 'sql-server'",
    }

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return (
            [
                "timeout: error trying to connect",
                # The storage controller can refuse an in-place connection change
                # depending on the connection's current state or dependents.
                "cannot be altered in the requested way",
            ]
            + SECRET_ROTATION_VALIDATION_ERRORS
            + super().errors_to_ignore(exe)
        )

    def run(self, exe: Executor) -> bool:
        name = self.rng.choice(list(self.SET_CLAUSES.keys()))
        set_clause = self.SET_CLAUSES[name]
        query = f"ALTER CONNECTION materialize.public.{name} SET ({set_clause})"
        if self.rng.choice([True, False]):
            validate = self.rng.choice(["true", "false"])
            query += f" WITH (VALIDATE = {validate})"
        exe.execute(query, http=Http.RANDOM)
        return True


class AlterSecretAction(Action):
    def run(self, exe: Executor) -> bool:
        # Rotate to the same value, exercising the rotation path (including
        # dependent connections picking up the new secret version) without
        # breaking the credentials.
        name, value = self.rng.choice(
            [
                ("pgpass", "postgres"),
                ("mypass", MySql.DEFAULT_ROOT_PASSWORD),
                ("sql_server_pass", SqlServer.DEFAULT_SA_PASSWORD),
                ("minio", "minioadmin"),
            ]
        )
        exe.execute(
            f"ALTER SECRET materialize.public.{name} AS '{value}'", http=Http.RANDOM
        )
        return True


# TODO: Should factor this out so can easily use it without action
class ReconnectAction(Action):
    def __init__(
        self,
        rng: random.Random,
        composition: Composition | None,
        random_role: bool = True,
    ):
        super().__init__(rng, composition)
        self.random_role = random_role

    def run(self, exe: Executor) -> bool:
        exe.mz_service = "materialized"
        exe.log("reconnecting")
        # The connection's temp objects die with it, drop them from the
        # tracked state so other workers stop querying them.
        if exe.temp_objects:
            with exe.db.lock:
                exe.db.tables[:] = [
                    t for t in exe.db.tables if t not in exe.temp_objects
                ]
                exe.db.views[:] = [v for v in exe.db.views if v not in exe.temp_objects]
            exe.temp_objects.clear()
        host = exe.db.host

        def pg_port() -> int:
            # System workers (e.g. the Cancel worker) live on the internal
            # port, everyone else on the external one of the current service.
            if exe.user == "mz_system":
                return exe.db.ports[
                    "mz_system" if exe.mz_service == "materialized" else "mz_system2"
                ]
            return exe.db.ports[exe.mz_service]

        with exe.db.lock:
            if self.random_role and exe.db.roles:
                user = self.rng.choice(
                    ["materialize", str(self.rng.choice(exe.db.roles))]
                )
            else:
                # Keep the executor's original user, e.g. the Cancel worker
                # must stay mz_system or its cancels fail with "must be a
                # member of"
                user = exe.user
            conn = exe.cur.connection

        if exe.ws and exe.use_ws:
            try:
                exe.ws.close()
            except:
                pass

        try:
            exe.cur.close()
        except:
            pass
        try:
            conn.close()
        except:
            pass

        NUM_ATTEMPTS = 20
        if exe.ws:
            for i in range(
                NUM_ATTEMPTS
                if exe.db.scenario != Scenario.ZeroDowntimeDeploy
                else 1000000
            ):
                exe.ws = websocket.WebSocket()
                try:
                    ws_conn_id, ws_secret_key = ws_connect(
                        exe.ws,
                        host,
                        exe.db.ports[
                            "http" if exe.mz_service == "materialized" else "http2"
                        ],
                        user,
                    )
                except Exception as e:
                    if exe.db.scenario == Scenario.ZeroDowntimeDeploy:
                        exe.mz_service = (
                            "materialized2"
                            if exe.mz_service == "materialized"
                            else "materialized"
                        )
                        continue
                    if i < NUM_ATTEMPTS - 1:
                        time.sleep(1)
                        continue
                    raise QueryError(str(e), "WS connect")
                if exe.use_ws:
                    exe.pg_pid = ws_conn_id
                break

        for i in range(
            NUM_ATTEMPTS if exe.db.scenario != Scenario.ZeroDowntimeDeploy else 1000000
        ):
            try:
                # Recompute the port each attempt, mz_service flips between
                # the services during zero-downtime deploys.
                conn = psycopg.connect(
                    host=host, port=pg_port(), user=user, dbname="materialize"
                )
                cur = conn.cursor()
                exe.cur = cur
                exe.writer_session = None
                # Reapply the session settings from Worker.run, they don't
                # survive the reconnect. They must be applied in autocommit
                # mode: a value set inside a transaction is only staged, and
                # Materialize discards staged values when that transaction
                # rolls back, which the poisoned-cluster recovery below does.
                conn.autocommit = True
                exe.set_isolation("SERIALIZABLE")
                cur.execute("SET auto_route_catalog_queries TO false")
                conn.autocommit = exe.autocommit
                # A statement_timeout set on the old session died with it, so
                # timeouts are genuine findings again unless a role default
                # carries one over.
                exe.statement_timeout_set = False
                try:
                    cur.execute("SELECT pg_backend_pid()")
                except Exception as e:
                    # FlipFlags may have poisoned the global default cluster to
                    # `dont_exist`. Reconnecting can't fix a missing default, so
                    # pin the session to a live cluster instead of wedging.
                    if "unknown cluster 'dont_exist'" not in str(e):
                        raise
                    self._pin_default_cluster(exe, conn, cur)
                    cur.execute("SELECT pg_backend_pid()")
                if not exe.use_ws:
                    exe.pg_pid = cur.fetchall()[0][0]
            except Exception as e:
                if exe.db.scenario == Scenario.ZeroDowntimeDeploy:
                    exe.mz_service = (
                        "materialized2"
                        if exe.mz_service == "materialized"
                        else "materialized"
                    )
                    continue
                if i < NUM_ATTEMPTS - 1 and (
                    "server closed the connection unexpectedly" in str(e)
                    or "Can't create a connection to host" in str(e)
                    or "Connection refused" in str(e)
                    or "connection timeout expired" in str(e)
                ):
                    time.sleep(1)
                    continue
                raise QueryError(str(e), "connect")
            else:
                break
        return True

    def _pin_default_cluster(
        self, exe: Executor, conn: Connection, cur: psycopg.Cursor
    ) -> None:
        """Pin the reconnected session onto `quickstart` (recreated at setup,
        never dropped) after the global default was poisoned to `dont_exist`.
        The WS session inherits the same poisoned default and must be pinned
        too. `SET cluster` is rejected inside a transaction, so clear the
        aborted probe transaction and run it in autocommit mode."""
        conn.rollback()
        prev_autocommit = conn.autocommit
        conn.autocommit = True
        cur.execute("SET cluster = quickstart")
        conn.autocommit = prev_autocommit
        if exe.use_ws:
            # Best effort: on failure the worker just fails WS queries until
            # FlipFlags resets the default, still better than wedging.
            try:
                exe.ws_query("SET cluster = quickstart;")
            except QueryError:
                pass


class CancelAction(Action):
    workers: list["Worker"]

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "must be a member of",
        ] + super().errors_to_ignore(exe)

    def __init__(
        self,
        rng: random.Random,
        composition: Composition | None,
        workers: list["Worker"],
    ):
        super().__init__(rng, composition)
        self.workers = workers

    def run(self, exe: Executor) -> bool:
        pid = self.rng.choice(
            [
                worker.exe.pg_pid
                for worker in self.workers
                if worker.exe and worker.exe.pg_pid != -1
            ]
        )
        worker = None
        for i in range(len(self.workers)):
            worker_exe = self.workers[i].exe
            if worker_exe and worker_exe.pg_pid == pid:
                worker = f"worker_{i}"
                break
        assert worker
        exe.execute(
            f"SELECT pg_cancel_backend({pid})",
            extra_info=f"Canceling {worker}",
            http=Http.RANDOM,
        )
        time.sleep(self.rng.uniform(0.1, 10))
        return True


class KillAction(Action):
    def __init__(
        self,
        rng: random.Random,
        composition: Composition | None,
        azurite: bool,
        sanity_restart: bool,
        system_param_fn: Callable[[dict[str, str]], dict[str, str]] = lambda x: x,
    ):
        super().__init__(rng, composition)
        self.system_param_fn = system_param_fn
        self.system_parameters = copy.deepcopy(ADDITIONAL_SYSTEM_PARAMETER_DEFAULTS)
        self.azurite = azurite
        self.sanity_restart = sanity_restart

    def run(self, exe: Executor) -> bool:
        assert self.composition
        self.composition.kill("materialized")
        self.system_parameters = self.system_param_fn(self.system_parameters)
        with self.composition.override(
            Materialized(
                restart="on-failure",
                external_blob_store=True,
                blob_store_is_azure=self.azurite,
                external_metadata_store="toxiproxy",
                ports=["6975:6875", "6976:6876", "6977:6877"],
                sanity_restart=self.sanity_restart,
                additional_system_parameter_defaults=self.system_parameters,
                metadata_store="cockroach",
                default_replication_factor=1,
            )
        ):
            self.composition.up("materialized", detach=True)
        time.sleep(self.rng.uniform(60, 120))
        return True


class ZeroDowntimeDeployAction(Action):
    def __init__(
        self,
        rng: random.Random,
        composition: Composition | None,
        azurite: bool,
        sanity_restart: bool,
    ):
        super().__init__(rng, composition)
        self.azurite = azurite
        self.sanity_restart = sanity_restart
        self.deploy_generation = 0

    def run(self, exe: Executor) -> bool:
        assert self.composition

        self.deploy_generation += 1

        if self.deploy_generation % 2 == 0:
            mz_service = "materialized"
            ports = ["6975:6875", "6976:6876", "6977:6877"]
        else:
            mz_service = "materialized2"
            ports = ["7075:6875", "7076:6876", "7077:6877"]

        print(f"Deploying generation {self.deploy_generation} on {mz_service}")

        with self.composition.override(
            Materialized(
                name=mz_service,
                # TODO: Retry with toxiproxy on azurite
                external_blob_store=True,
                blob_store_is_azure=self.azurite,
                external_metadata_store="toxiproxy",
                ports=ports,
                sanity_restart=self.sanity_restart,
                deploy_generation=self.deploy_generation,
                force_catalog_migration=True,
                system_parameter_defaults=get_default_system_parameters(),
                restart="on-failure",
                healthcheck=LEADER_STATUS_HEALTHCHECK,
                metadata_store="cockroach",
                default_replication_factor=1,
                additional_system_parameter_defaults=ADDITIONAL_SYSTEM_PARAMETER_DEFAULTS,
            ),
        ):
            self.composition.up(mz_service, detach=True)
            self.composition.await_mz_deployment_status(
                DeploymentStatus.READY_TO_PROMOTE, mz_service, timeout=1800
            )
            self.composition.promote_mz(
                mz_service,
                retire_mz_service=(
                    "materialized2" if mz_service == "materialized" else "materialized"
                ),
            )
            exe.db.deployment = (self.deploy_generation, mz_service)

        time.sleep(self.rng.uniform(60, 120))
        return True


# TODO: Don't restore immediately, keep copy of Database objects
class BackupRestoreAction(Action):
    composition: Composition  # ty: ignore[incompatible-mutable-override]
    db: Database
    num: int

    def __init__(
        self, rng: random.Random, composition: Composition | None, db: Database
    ):
        super().__init__(rng, composition)
        self.db = db
        self.num = 0
        assert self.composition

    def run(self, exe: Executor) -> bool:
        self.num += 1
        time.sleep(self.rng.uniform(10, 240))

        with self.db.lock:
            # Backup
            self.composition.exec("mc", "mc", "mb", f"persist/crdb-backup{self.num}")
            self.composition.exec(
                "cockroach",
                "cockroach",
                "sql",
                "--insecure",
                "-e",
                f"""
               CREATE EXTERNAL CONNECTION backup_bucket{self.num} AS 's3://persist/crdb-backup{self.num}?AWS_ENDPOINT=http://minio:9000/&AWS_REGION=minio&AWS_ACCESS_KEY_ID=minioadmin&AWS_SECRET_ACCESS_KEY=minioadmin';
               BACKUP INTO 'external://backup_bucket{self.num}';
            """,
            )
            self.composition.kill("materialized")

            # Restore
            self.composition.exec(
                "cockroach",
                "cockroach",
                "sql",
                "--insecure",
                "-e",
                f"""
                DROP DATABASE defaultdb;
                RESTORE DATABASE defaultdb FROM LATEST IN 'external://backup_bucket{self.num}';
                SELECT shard, min(sequence_number), max(sequence_number)
                FROM consensus.consensus GROUP BY 1 ORDER BY 2 DESC, 3 DESC, 1 ASC LIMIT 32;
            """,
            )
            self.composition.run(
                "persistcli",
                "admin",
                "--commit",
                "restore-blob",
                f"--blob-uri={minio_blob_uri()}",
                "--consensus-uri=postgres://root@cockroach:26257?options=--search_path=consensus",
            )
            self.composition.up("materialized")
        return True


class CreateWebhookSourceAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.webhook_sources) >= MAX_WEBHOOK_SOURCES:
                return False
            webhook_source_id = exe.db.webhook_source_id
            exe.db.webhook_source_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            source = WebhookSource(webhook_source_id, cluster, schema, self.rng)
            source.create(exe)
            exe.db.webhook_sources.append(source)
        return True


class DropWebhookSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.webhook_sources:
                return False
            try:
                source = self.rng.choice(exe.db.webhook_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.webhook_sources:
                return False

            query = f"DROP SOURCE {source}"
            exe.execute(query, http=Http.RANDOM)
            exe.db.webhook_sources.remove(source)
        return True


class CreateLoadGeneratorSourceAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.loadgen_sources) >= MAX_LOADGEN_SOURCES:
                return False
            source_id = exe.db.loadgen_source_id
            exe.db.loadgen_source_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            source = LoadGeneratorSource(source_id, cluster, schema, self.rng)
            source.create(exe)
            exe.db.loadgen_sources.append(source)
        return True


class DropLoadGeneratorSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.loadgen_sources:
                return False
            try:
                source = self.rng.choice(exe.db.loadgen_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.loadgen_sources:
                return False

            exe.execute(f"DROP TABLE IF EXISTS {source}")
            exe.execute(
                f"DROP SOURCE {source.schema}.{identifier(source.source_name())} CASCADE",
                http=Http.RANDOM,
            )
            exe.db.loadgen_sources.remove(source)
        return True


class CreateMultiLoadGeneratorSourceAction(Action):
    GENERATORS = ["AUCTION", "TPCH", "MARKETING"]

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        # A rare cross-type subsource-name collision, or a concurrent create of
        # the same generator type.
        return ["already exists"] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            present = {s.generator for s in exe.db.multi_loadgen_sources}
            available = [g for g in self.GENERATORS if g not in present]
            if not available:
                return False
            generator = self.rng.choice(available)
            source_id = exe.db.multi_loadgen_source_id
            exe.db.multi_loadgen_source_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False
            source = MultiLoadGeneratorSource(
                source_id, cluster, schema, generator, self.rng
            )
            source.create(exe)
            # NOTE: No db.lock around the append. Taking it here would nest it
            # inside the schema and cluster locks, inverting the db.lock-first
            # order every other action uses. list.append is atomic, and a
            # concurrent same-generator create is caught server-side ("already
            # exists", tolerated above).
            exe.db.multi_loadgen_sources.append(source)
        return True


class DropMultiLoadGeneratorSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.multi_loadgen_sources:
                return False
            source = self.rng.choice(exe.db.multi_loadgen_sources)
        with source.lock:
            if source not in exe.db.multi_loadgen_sources:
                return False
            exe.execute(f"DROP SOURCE {source} CASCADE", http=Http.RANDOM)
            exe.db.multi_loadgen_sources.remove(source)
        return True


class CreateKafkaSourceAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.kafka_sources) >= MAX_KAFKA_SOURCES:
                return False
            source_id = exe.db.kafka_source_id
            exe.db.kafka_source_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            try:
                source = KafkaSource(
                    source_id,
                    cluster,
                    schema,
                    exe.db.ports,
                    self.rng,
                )
                source.create(exe)
                exe.db.kafka_sources.append(source)
            except:
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.ZeroDowntimeDeploy,
                ):
                    raise
        return True


class DropKafkaSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.kafka_sources:
                return False
            try:
                source = self.rng.choice(exe.db.kafka_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.kafka_sources:
                return False

            query = f"DROP SOURCE {source}"
            exe.execute(query, http=Http.RANDOM)
            exe.db.kafka_sources.remove(source)
            source.executor.mz_conn.close()
        return True


class CreateMySqlSourceAction(Action):
    def applicable(self, exe: Executor) -> bool:
        # See database-issues#6881, not expected to work
        return exe.db.scenario != Scenario.BackupRestore

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.mysql_sources) >= MAX_MYSQL_SOURCES:
                return False
            source_id = exe.db.mysql_source_id
            exe.db.mysql_source_id += 1
            try:
                schema = self.rng.choice(exe.db.schemas)
                cluster = self.rng.choice(exe.db.clusters)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            try:
                source = MySqlSource(
                    source_id,
                    cluster,
                    schema,
                    exe.db.ports,
                    self.rng,
                )
                source.create(exe)
                exe.db.mysql_sources.append(source)
            except:
                # Creation can fail after CREATE CONNECTION but before the
                # source is appended, orphaning the connection (the mypass
                # secret is shared). Best-effort drop by name so it doesn't
                # accumulate toward max_mysql_connections.
                for stmt in (
                    f"DROP SOURCE IF EXISTS {schema}.{identifier(f'mysql_source{source_id}')} CASCADE",
                    f"DROP CONNECTION IF EXISTS mysql{source_id}",
                ):
                    try:
                        exe.execute(stmt, http=Http.NO)
                    except QueryError:
                        pass
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.ZeroDowntimeDeploy,
                ):
                    raise
        return True


class DropMySqlSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.mysql_sources:
                return False
            try:
                source = self.rng.choice(exe.db.mysql_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.mysql_sources:
                return False

            # The source's table (CREATE TABLE ... FROM SOURCE) depends on
            # it, drop the table first, it fails with "still depended upon
            # by" while other objects reference it. The CASCADE only sweeps
            # the source's own progress subsource.
            exe.execute(f"DROP TABLE IF EXISTS {source}", http=Http.RANDOM)
            query = f"DROP SOURCE {source.schema}.{identifier(source.executor.source)} CASCADE"
            exe.execute(query, http=Http.RANDOM)
            exe.db.mysql_sources.remove(source)
            source.executor.mz_conn.close()
            source.executor.mysql_conn.close()
            # The executor's per-source connection would otherwise accumulate
            # in materialize.public until max_objects_per_schema is hit (its
            # secret mypass is shared between sources)
            exe.execute(
                f"DROP CONNECTION IF EXISTS mysql{source.executor.num}",
                http=Http.RANDOM,
            )
        return True


class CreatePostgresSourceAction(Action):
    def applicable(self, exe: Executor) -> bool:
        # See database-issues#6881, not expected to work
        return exe.db.scenario != Scenario.BackupRestore

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.postgres_sources) >= MAX_POSTGRES_SOURCES:
                return False
            source_id = exe.db.postgres_source_id
            exe.db.postgres_source_id += 1
            try:
                schema = self.rng.choice(exe.db.schemas)
                cluster = self.rng.choice(exe.db.clusters)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            try:
                source = PostgresSource(
                    source_id,
                    cluster,
                    schema,
                    exe.db.ports,
                    self.rng,
                )
                source.create(exe)
                exe.db.postgres_sources.append(source)
            except:
                # Creation can fail after CREATE SECRET/CONNECTION but before
                # the source is appended, so DropPostgresSourceAction never
                # reclaims them and they accumulate toward
                # max_postgres_connections / max_objects_per_schema. Best-effort
                # drop what this source id would have created, by name.
                for stmt in (
                    f"DROP SOURCE IF EXISTS {schema}.{identifier(f'postgres_source{source_id}')} CASCADE",
                    f"DROP CONNECTION IF EXISTS pg{source_id}",
                    f"DROP SECRET IF EXISTS pgpass{source_id}",
                ):
                    try:
                        exe.execute(stmt, http=Http.NO)
                    except QueryError:
                        pass
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.ZeroDowntimeDeploy,
                ):
                    raise
        return True


class DropPostgresSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.postgres_sources:
                return False
            try:
                source = self.rng.choice(exe.db.postgres_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.postgres_sources:
                return False

            # The source's table (CREATE TABLE ... FROM SOURCE) depends on
            # it, drop the table first, it fails with "still depended upon
            # by" while other objects reference it. The CASCADE only sweeps
            # the source's own progress subsource.
            exe.execute(f"DROP TABLE IF EXISTS {source}", http=Http.RANDOM)
            query = f"DROP SOURCE {source.schema}.{identifier(source.executor.source)} CASCADE"
            exe.execute(query, http=Http.RANDOM)
            exe.db.postgres_sources.remove(source)
            source.executor.mz_conn.close()
            source.executor.pg_conn.close()
            # The executor's per-source connection and secret would otherwise
            # accumulate in materialize.public until max_objects_per_schema
            # is hit
            exe.execute(
                f"DROP CONNECTION IF EXISTS pg{source.executor.num}",
                http=Http.RANDOM,
            )
            exe.execute(
                f"DROP SECRET IF EXISTS pgpass{source.executor.num}",
                http=Http.RANDOM,
            )
        return True


class CreateSqlServerSourceAction(Action):
    def applicable(self, exe: Executor) -> bool:
        # See database-issues#6881, not expected to work
        return exe.db.scenario != Scenario.BackupRestore

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.sql_server_sources) >= MAX_SQL_SERVER_SOURCES:
                return False
            source_id = exe.db.sql_server_source_id
            exe.db.sql_server_source_id += 1
            try:
                schema = self.rng.choice(exe.db.schemas)
                cluster = self.rng.choice(exe.db.clusters)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            try:
                assert self.composition
                source = SqlServerSource(
                    source_id,
                    cluster,
                    schema,
                    exe.db.ports,
                    self.rng,
                    self.composition,
                )
                source.create(exe)
                exe.db.sql_server_sources.append(source)
            except:
                # Creation can fail after CREATE CONNECTION but before the
                # source is appended, orphaning the connection (the
                # sql_server_pass secret is shared). Best-effort drop by name
                # so it doesn't accumulate toward max_sql_server_connections.
                for stmt in (
                    f"DROP SOURCE IF EXISTS {schema}.{identifier(f'sql_server_source{source_id}')} CASCADE",
                    f"DROP CONNECTION IF EXISTS sql_server{source_id}",
                ):
                    try:
                        exe.execute(stmt, http=Http.NO)
                    except QueryError:
                        pass
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.ZeroDowntimeDeploy,
                ):
                    raise
        return True


class DropSqlServerSourceAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.sql_server_sources:
                return False
            try:
                source = self.rng.choice(exe.db.sql_server_sources)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.sql_server_sources:
                return False

            # The source's table (CREATE TABLE ... FROM SOURCE) depends on
            # it, drop the table first, it fails with "still depended upon
            # by" while other objects reference it. The CASCADE only sweeps
            # the source's own progress subsource.
            exe.execute(f"DROP TABLE IF EXISTS {source}", http=Http.RANDOM)
            query = f"DROP SOURCE {source.schema}.{identifier(source.executor.source)} CASCADE"
            exe.execute(query, http=Http.RANDOM)
            exe.db.sql_server_sources.remove(source)
            source.executor.mz_conn.close()
            # The executor's per-source connection would otherwise accumulate
            # in materialize.public until max_objects_per_schema is hit (its
            # secret sql_server_pass is shared between sources)
            exe.execute(
                f"DROP CONNECTION IF EXISTS sql_server{source.executor.num}",
                http=Http.RANDOM,
            )
        return True


class CreateIcebergSinkAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "BYTES format with non-encodable type",
            "cannot be used as an Iceberg equality delete key",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.iceberg_sinks) >= MAX_ICEBERG_SINKS:
                return False
            sink_id = exe.db.iceberg_sink_id
            exe.db.iceberg_sink_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            sink = IcebergSink(
                sink_id,
                cluster,
                schema,
                self.rng.choice(exe.db.db_objects_for_sinks()),
                self.rng,
            )
            sink.create(exe)
            with exe.db.lock:
                if sink.base_object in exe.db.db_objects_for_sinks():
                    exe.db.iceberg_sinks.append(sink)
        return True


class DropIcebergSinkAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.iceberg_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.iceberg_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock:
            # Was dropped while we were acquiring lock
            if sink not in exe.db.iceberg_sinks:
                return False

            query = f"DROP SINK {sink}"
            exe.execute(query, http=Http.RANDOM)
            with exe.db.lock:
                if sink in exe.db.iceberg_sinks:
                    exe.db.iceberg_sinks.remove(sink)
        return True


class CreateKafkaSinkAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "BYTES format with non-encodable type",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.kafka_sinks) >= MAX_KAFKA_SINKS:
                return False
            sink_id = exe.db.kafka_sink_id
            exe.db.kafka_sink_id += 1
            try:
                cluster = self.rng.choice(exe.db.clusters)
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with schema.lock, cluster.lock:
            if schema not in exe.db.schemas:
                return False
            if cluster not in exe.db.clusters:
                return False

            sink = KafkaSink(
                sink_id,
                cluster,
                schema,
                self.rng.choice(exe.db.db_objects_for_sinks()),
                self.rng,
            )
            sink.create(exe)
            with exe.db.lock:
                if sink.base_object in exe.db.db_objects_for_sinks():
                    exe.db.kafka_sinks.append(sink)
        return True


class DropKafkaSinkAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.kafka_sinks:
                return False
            try:
                sink = self.rng.choice(exe.db.kafka_sinks)
            except IndexError:
                # We mostly prevent index errors, but we don't want to lock too
                # much since that would reduce our chance of finding race
                # conditions in production code, so ignore the rare case where
                # we accidentally removed all objects.
                return False
        with sink.lock:
            # Was dropped while we were acquiring lock
            if sink not in exe.db.kafka_sinks:
                return False

            query = f"DROP SINK {sink}"
            exe.execute(query, http=Http.RANDOM)
            with exe.db.lock:
                if sink in exe.db.kafka_sinks:
                    exe.db.kafka_sinks.remove(sink)
        return True


class HttpPostAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        if exe.db.scenario == Scenario.Rename:
            result.extend(["404: no object was found at the path"])
        # DropSchemaCascadeAction / DropDatabaseCascadeAction can drop a
        # webhook source concurrently without taking its per-object lock, so a
        # POST that already picked the source can 404.
        if exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly):
            result.extend(["404: no object was found at the path"])
        return result

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.webhook_sources:
                return False

            sources = [
                source
                for source in exe.db.webhook_sources
                if source.num_rows < MAX_ROWS
            ]
            if not sources:
                return False
            source = self.rng.choice(sources)
        with source.lock:
            # Was dropped while we were acquiring lock
            if source not in exe.db.webhook_sources:
                return False

            url = f"http://{exe.db.host}:{exe.db.ports['http' if exe.mz_service == 'materialized' else 'http2']}/api/webhook/{urllib.parse.quote(source.schema.db.name(), safe='')}/{urllib.parse.quote(source.schema.name(), safe='')}/{urllib.parse.quote(source.name(), safe='')}"

            payload = source.body_format.to_data_type().random_value(self.rng).value

            # Copy, extending the source's list would grow it on every post.
            header_fields = list(source.explicit_include_headers)
            if source.include_headers:
                header_fields.extend(["x-event-type", "signature", "x-mz-api-key"])

            headers = {
                header: (
                    f"{datetime.datetime.now(datetime.UTC)}"
                    if header == "timestamp"
                    else f'"{Text.random_value(self.rng).value}"'.encode()
                )
                for header in self.rng.sample(header_fields, len(header_fields))
            }

            headers_strs = [f"{key}: {value}" for key, value in headers.items()]
            log = f"POST {url} Headers: {', '.join(headers_strs)} Body: {payload.encode('utf-8')}"
            exe.log(log)
            try:
                result = requests.post(url, data=payload.encode(), headers=headers)
                if result.status_code != 200:
                    raise QueryError(f"{result.status_code}: {result.text}", log)
                # Count after the POST landed. A webhook source is append-only,
                # so its row budget is never released, and counting rejected
                # POSTs retires the source without a single row ever reaching
                # it. A source whose POSTs all 404 (a concurrent cascading drop,
                # a rename) then silently stops being posted to for the rest of
                # the run.
                source.num_rows += 1
            except requests.exceptions.ConnectionError:
                # Expected when Mz is killed
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.BackupRestore,
                    Scenario.ZeroDowntimeDeploy,
                ):
                    raise
            except QueryError as e:
                # expected, see database-issues#6156
                if exe.db.scenario not in (
                    Scenario.Kill,
                    Scenario.ZeroDowntimeDeploy,
                ) or ("404: no object was found at the path" not in e.msg):
                    raise e
        return True


class AlterClusterSetAction(Action):
    """Live reconfigure of a managed cluster (SIZE / REPLICATION FACTOR).

    Resizing or changing the replica count of a cluster hosting indexes, MVs,
    sources, and sinks forces rehydration and replica teardown/spin-up under
    concurrent DDL and DML."""

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            # Cluster 0 stays fixed, it hosts sources and sinks.
            managed = [c for c in exe.db.clusters[1:] if c.managed]
            if not managed:
                return False
            cluster = self.rng.choice(managed)
        with cluster.lock:
            if cluster not in exe.db.clusters or not cluster.managed:
                return False
            choice = self.rng.choice(["size", "replication_factor", "reset_rf"])
            if choice == "size":
                new_size = self.rng.choice(["scale=1,workers=1", "scale=1,workers=2"])
                exe.execute(
                    f"ALTER CLUSTER {cluster} SET (SIZE = '{new_size}')",
                    http=Http.RANDOM,
                )
                cluster.size = new_size
                for replica in cluster.replicas:
                    replica.size = new_size
            elif choice == "replication_factor":
                rf = self.rng.choice([1, 2])
                exe.execute(
                    f"ALTER CLUSTER {cluster} SET (REPLICATION FACTOR = {rf})",
                    http=Http.RANDOM,
                )
                self._resize_replicas(cluster, rf)
            else:
                exe.execute(
                    f"ALTER CLUSTER {cluster} RESET (REPLICATION FACTOR)",
                    http=Http.RANDOM,
                )
                self._resize_replicas(cluster, 1)
        return True

    def _resize_replicas(self, cluster: Cluster, count: int) -> None:
        # Managed cluster replicas are server-named (r1..rN), so the tracked
        # list is rebuilt from scratch to match: the ids are what
        # `ClusterReplica.name()` derives those names from.
        cluster.replicas = [
            ClusterReplica(i, cluster.size, cluster) for i in range(count)
        ]
        cluster.replica_id = count


class DropSchemaCascadeAction(Action):
    """DROP SCHEMA .. CASCADE, an atomic multi-object catalog mutation.

    Only enabled in DDL complexity: actions that picked an object before the
    drop fail with "unknown catalog item" or "unknown schema", which only DDL
    complexity ignores."""

    def applicable(self, exe: Executor) -> bool:
        return exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.schemas) <= 1:
                return False
            schema = self.rng.choice(exe.db.schemas)
            # Keep at least two non-temp tables alive outside the dropped
            # schema. Query generation picks from the non-view objects, and a
            # CASCADE that emptied that set would crash it. This mirrors
            # DropTableAction's minimum.
            if (
                len([t for t in exe.db.tables if not t.temp and t.schema is not schema])
                < 2
            ):
                return False
        with schema.lock:
            if schema not in exe.db.schemas:
                return False
            if len(exe.db.schemas) <= 1:
                return False
            exe.execute(f"DROP SCHEMA {schema} CASCADE", http=Http.RANDOM)
            exe.db.schemas.remove(schema)
        untrack_objects_in_schemas(exe, {schema})
        return True


class DropDatabaseCascadeAction(Action):
    """DROP DATABASE .. CASCADE, an atomic multi-object catalog mutation.

    DDL-complexity only, for the same reason as DropSchemaCascadeAction."""

    def applicable(self, exe: Executor) -> bool:
        return exe.db.complexity in (Complexity.DDL, Complexity.DDLOnly)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.dbs) <= 1:
                return False
            db = self.rng.choice(exe.db.dbs)
            # Keep at least two non-temp tables alive outside the dropped
            # database, so query generation always has a non-view object.
            if (
                len([t for t in exe.db.tables if not t.temp and t.schema.db is not db])
                < 2
            ):
                return False
        with db.lock:
            if db not in exe.db.dbs:
                return False
            if len(exe.db.dbs) <= 1:
                return False
            exe.execute(f"DROP DATABASE {db} CASCADE", http=Http.RANDOM)
            exe.db.dbs.remove(db)
        with exe.db.lock:
            dropped = {s for s in exe.db.schemas if s.db is db}
            exe.db.schemas[:] = [s for s in exe.db.schemas if s.db is not db]
        untrack_objects_in_schemas(exe, dropped)
        return True


class CreateTypeAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.types) >= MAX_TYPES:
                return False
            type_id = exe.db.type_id
            exe.db.type_id += 1
            try:
                schema = self.rng.choice(exe.db.schemas)
            except IndexError:
                return False
        with schema.lock:
            if schema not in exe.db.schemas:
                return False
            typ = Type(type_id, schema, self.rng)
            typ.create(exe)
            exe.db.types.append(typ)
        return True


class DropTypeAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "still depended upon by",
            "cannot be dropped",
            # Another worker (or a CASCADE drop of the schema/database) can
            # drop the type first.
            "does not exist",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.types:
                return False
            typ = self.rng.choice(exe.db.types)
        with typ.lock:
            if typ not in exe.db.types:
                return False
            exe.execute(f"DROP TYPE {typ}", http=Http.RANDOM)
            exe.db.types.remove(typ)
        return True


class CreateNetworkPolicyAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if len(exe.db.network_policies) >= MAX_NETWORK_POLICIES:
                return False
            policy_id = exe.db.network_policy_id
            exe.db.network_policy_id += 1
        policy = NetworkPolicy(policy_id, self.rng)
        policy.create(exe)
        with exe.db.lock:
            exe.db.network_policies.append(policy)
        return True


class AlterNetworkPolicyAction(Action):
    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.network_policies:
                return False
            policy = self.rng.choice(exe.db.network_policies)
        with policy.lock:
            if policy not in exe.db.network_policies:
                return False
            exe.execute(
                f"ALTER NETWORK POLICY {policy} SET ({policy.rules_clause()})",
                http=Http.RANDOM,
            )
            policy.num_rules = self.rng.randint(1, 3)
        return True


class DropNetworkPolicyAction(Action):
    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # The policy is installed as a default somewhere (should not happen,
            # we never install ours, but be safe).
            "cannot be dropped",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            if not exe.db.network_policies:
                return False
            policy = self.rng.choice(exe.db.network_policies)
        with policy.lock:
            if policy not in exe.db.network_policies:
                return False
            exe.execute(f"DROP NETWORK POLICY {policy}", http=Http.RANDOM)
            exe.db.network_policies.remove(policy)
        return True


class SystemCatalogReadAction(Action):
    """Read a random system-catalog / introspection relation while DDL churns.

    Exercises catalog-read-vs-write consistency and the auto-route path.
    Relations that the `materialize` user cannot read (mz_notices,
    mz_recent_activity_log_redacted) are left out."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # An introspection view over many objects can outrun
            # statement_timeout, never a real bug in a stress run.
            "canceling statement due to statement timeout",
            # Reading a system-catalog relation inside a read transaction that
            # already touched user objects crosses timedomains.
            "in the same timedomain",
            'is not allowed from the "mz_catalog_server" cluster',
        ] + super().errors_to_ignore(exe)

    RELATIONS = [
        "mz_catalog.mz_objects",
        "mz_catalog.mz_columns",
        "mz_catalog.mz_indexes",
        "mz_catalog.mz_sources",
        "mz_catalog.mz_sinks",
        "mz_catalog.mz_materialized_views",
        "mz_catalog.mz_views",
        "mz_catalog.mz_tables",
        "mz_catalog.mz_audit_events",
        "mz_catalog.mz_databases",
        "mz_catalog.mz_schemas",
        "mz_catalog.mz_roles",
        "mz_catalog.mz_clusters",
        "mz_catalog.mz_cluster_replicas",
        "mz_internal.mz_frontiers",
        "mz_internal.mz_hydration_statuses",
        "mz_internal.mz_compute_dependencies",
        "mz_internal.mz_source_statuses",
        "mz_internal.mz_sink_statuses",
        "mz_internal.mz_materialization_lag",
        "mz_internal.mz_wallclock_global_lag_recent_history",
        "mz_internal.mz_cluster_replica_statuses",
        "mz_internal.mz_object_dependencies",
        "mz_internal.mz_object_transitive_dependencies",
        "mz_internal.mz_show_all_objects",
        "mz_internal.mz_comments",
    ]

    def run(self, exe: Executor) -> bool:
        relation = self.rng.choice(self.RELATIONS)
        exe.execute(
            f"SELECT * FROM {relation} LIMIT {self.rng.randint(1, 100)}",
            http=Http.RANDOM,
            fetch=True,
        )
        return True


class ExplainAnalyzeAction(Action):
    """EXPLAIN ANALYZE against a live materialized view or index dataflow.

    Runs generated introspection queries on the active cluster. Racing it
    against drop/replace of the target probes the introspection path."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # The active cluster has more than one replica.
            "log source reads must target a replica",
            "does not exist",
            "not been hydrated",
            "not been materialized",
            # A concurrent DROP/reconfigure of the targeted replica retires the
            # introspection query. No panic in services.log, just a race.
            "target replica failed or was dropped",
            # Introspection over a large dataflow can outrun statement_timeout.
            "canceling statement due to statement timeout",
            # The generated introspection queries can cross timedomains or be
            # routed to mz_catalog_server.
            "in the same timedomain",
            'is not allowed from the "mz_catalog_server" cluster',
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        mvs = [v for v in exe.db.views if v.materialized]
        with exe.db.lock:
            indexes = list(exe.db.indexes)
        candidates: list[tuple[str, DBObject | Index]] = []
        for v in mvs:
            candidates.append(("MATERIALIZED VIEW", v))
        for i in indexes:
            candidates.append(("INDEX", i))
        if not candidates:
            return False
        kind, obj = self.rng.choice(candidates)
        analysis = self.rng.choice(
            ["MEMORY", "CPU", "MEMORY WITH SKEW", "CPU WITH SKEW", "HINTS"]
        )
        with obj.lock:
            if kind == "MATERIALIZED VIEW" and obj not in exe.db.views:
                return False
            if kind == "INDEX" and obj not in exe.db.indexes:
                return False
            exe.execute(
                f"EXPLAIN ANALYZE {analysis} FOR {kind} {obj}",
                http=Http.NO,
                fetch=True,
            )
        return True


class ExplainFilterPushdownAction(Action):
    """EXPLAIN FILTER PUSHDOWN, which inspects durable persist state to compute
    which parts a query's filters would read."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        result = super().errors_to_ignore(exe)
        result.extend(
            [
                "in the same timedomain",
                'is not allowed from the "mz_catalog_server" cluster',
                # Scanning persist part stats can outrun statement_timeout.
                "canceling statement due to statement timeout",
                # Under real-time recency the EXPLAIN waits for the source
                # like a SELECT does, and can hit the RTR timeout (SS-303).
                "timed out before ingesting the source's visible frontier when real-time-recency query issued",
            ]
        )
        if exe.db.complexity == Complexity.DDL:
            result.extend(["does not exist"])
        return result

    def run(self, exe: Executor) -> bool:
        mvs = [v for v in exe.db.views if v.materialized]
        if mvs and self.rng.choice([True, False]):
            view = self.rng.choice(mvs)
            with view.lock:
                if view not in exe.db.views:
                    return False
                exe.execute(
                    f"EXPLAIN FILTER PUSHDOWN FOR MATERIALIZED VIEW {view}",
                    http=Http.NO,
                    fetch=True,
                )
        else:
            query = self.generate_select_query(exe, ExprKind.ALL)
            exe.execute(
                f"EXPLAIN FILTER PUSHDOWN FOR {query}", http=Http.NO, fetch=True
            )
        return True


class SourceSinkStallCheckAction(Action):
    def applicable(self, exe: Executor) -> bool:
        return exe.db.scenario not in (
            Scenario.Kill,
            Scenario.ZeroDowntimeDeploy,
            Scenario.BackupRestore,
        )

    def run(self, exe: Executor) -> bool:
        exe.execute(
            "SELECT name, error FROM mz_internal.mz_sink_statuses WHERE status = 'stalled'"
        )
        stalled_sinks = exe.cur.fetchall()
        if stalled_sinks:
            details = "; ".join(f"{name}: {error}" for name, error in stalled_sinks)
            raise ValueError(f"Sinks in stalled state: {details}")

        exe.execute(
            "SELECT name, error FROM mz_internal.mz_source_statuses WHERE status = 'stalled'"
        )
        stalled_sources = exe.cur.fetchall()
        if stalled_sources:
            details = "; ".join(f"{name}: {error}" for name, error in stalled_sources)
            raise ValueError(f"Sources in stalled state: {details}")

        return True


class StatisticsAction(Action):
    def run(self, exe: Executor) -> bool:
        for typ, objs in [
            ("tables", exe.db.tables),
            ("views", exe.db.views),
            ("kafka_sources", exe.db.kafka_sources),
            ("postgres_sources", exe.db.postgres_sources),
            ("mysql_sources", exe.db.mysql_sources),
            ("sql_server_sources", exe.db.sql_server_sources),
            ("loadgen_sources", exe.db.loadgen_sources),
            ("webhook_sources", exe.db.webhook_sources),
        ]:
            counts = []
            for t in objs:
                exe.execute(f"SELECT count(*) FROM {t}")
                counts.append(str(exe.cur.fetchall()[0][0]))
            print(f"{typ}: {' '.join(counts)}")
            time.sleep(10)
        return True


class DependencyConsistencyAction(Action):
    """Client-side catalog dependency oracle: flag any dependency edge whose
    endpoints are not both live objects (a dangling uses/used_by edge).

    PREPARED BUT DISABLED (commented out of read_action_list). This targets the
    SQL-521 class: a sink left pointing at a materialized view that was dropped
    under cancel, i.e. the same MissingUses inconsistency the coordinator's own
    check_consistency asserts on. While SQL-521 is open the workload
    legitimately produces such danglers, so enabling this now would re-detect
    the known corruption rather than find new bugs.
    TODO: enable in read_action_list once SQL-521 is fixed. Verify the
    mz_internal.mz_object_dependencies column names (object_id,
    referenced_object_id) still hold when enabling."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            # Reading a catalog relation inside a read txn that already touched
            # user objects crosses timedomains.
            "in the same timedomain",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        exe.execute(
            "SELECT d.object_id, d.referenced_object_id "
            "FROM mz_internal.mz_object_dependencies d "
            "LEFT JOIN mz_objects o1 ON d.object_id = o1.id "
            "LEFT JOIN mz_objects o2 ON d.referenced_object_id = o2.id "
            "WHERE o1.id IS NULL OR o2.id IS NULL",
            http=Http.NO,
        )
        dangling = exe.cur.fetchall()
        if dangling:
            raise ValueError(
                f"dangling catalog dependency edges (SQL-521 class): {dangling[:5]}"
            )
        return True


class SourceReadHoldSweepAction(Action):
    """Read a source-backed relation to force read-hold acquisition on the
    source's remap shard.

    PREPARED BUT DISABLED (commented out of read_action_list). Intended for the
    kill scenario, where racing envd/clusterd restarts stresses read-hold
    reinstatement. Enabling it now just re-triggers PER-49 (a compute import
    as_of behind the compacted since after ALTER TABLE ADD COLUMN + kill).
    TODO: enable in read_action_list once PER-49 is fixed."""

    def errors_to_ignore(self, exe: Executor) -> list[str]:
        return [
            "in the same timedomain",
        ] + super().errors_to_ignore(exe)

    def run(self, exe: Executor) -> bool:
        with exe.db.lock:
            sources = [
                o
                for o in exe.db.db_objects()
                if isinstance(
                    o,
                    LoadGeneratorSource
                    | KafkaSource
                    | PostgresSource
                    | MySqlSource
                    | SqlServerSource
                    | WebhookSource,
                )
            ]
            if not sources:
                return False
            obj = self.rng.choice(sources)
        exe.execute(f"SELECT count(*) FROM {obj}", http=Http.RANDOM)
        exe.cur.fetchall()
        return True


class ActionList:
    action_classes: list[type[Action]]
    weights: list[float]
    autocommit: bool

    def __init__(
        self, action_classes_weights: list[tuple[type[Action], int]], autocommit: bool
    ):
        self.action_classes = [action[0] for action in action_classes_weights]
        self.weights = [action[1] for action in action_classes_weights]
        self.autocommit = autocommit


read_action_list = ActionList(
    [
        (SelectAction, 100),
        (SelectOneAction, 1),
        (ParameterizedQueryAction, 20),
        # (SQLsmithAction, 30),  # Questionable use
        (
            CopyToS3Action,
            100,
        ),
        (CopyToStdoutAction, 20),
        (ViewCheckAction, 100),
        (ShowAction, 10),
        (SystemCatalogReadAction, 10),
        (ExplainFilterPushdownAction, 5),
        # PREPARED BUT DISABLED (see class docstrings): enabling these now just
        # re-detects known-unfixed coordinator bugs rather than finding new ones.
        # (DependencyConsistencyAction, 5),  # TODO: enable once SQL-521 fixed
        # (SourceReadHoldSweepAction, 5),  # TODO: enable once PER-49 fixed
        (SetClusterAction, 1),
        (CommitRollbackAction, 30),
        (ReconnectAction, 1),
        (FlipFlagsAction, 2),
        (SetSessionVariableAction, 2),
    ],
    autocommit=False,
)

fetch_action_list = ActionList(
    [
        (FetchAction, 30),
        (SetClusterAction, 1),
        (ReconnectAction, 1),
        (FlipFlagsAction, 2),
    ],
    autocommit=False,
)

write_action_list = ActionList(
    [
        (InsertAction, 30),
        (CopyFromStdinAction, 20),
        (SelectOneAction, 1),  # can be mixed with writes
        (SetClusterAction, 1),
        (HttpPostAction, 5),
        (CommitRollbackAction, 10),
        (ReconnectAction, 1),
        (SourceInsertAction, 5),
        (FlipFlagsAction, 2),
    ],
    autocommit=False,
)

dml_nontrans_action_list = ActionList(
    [
        (DeleteAction, 10),
        (UpdateAction, 10),
        (InsertReturningAction, 10),
        (InsertSelectAction, 5),
        # Same weight as the other read-then-write actions: about a sixth of
        # this list, often enough that every worker on it contends on the one
        # counter row, not often enough to starve the rest of the workload.
        (ReadThenWriteCounterUpdateAction, 10),
        # COPY FROM is oneshot ingestion, it can't run inside a transaction
        (CopyFromS3Action, 10),
        (CommentAction, 5),
        (SetClusterAction, 1),
        (ReconnectAction, 1),
        (FlipFlagsAction, 2),
        (SetSessionVariableAction, 2),
        (DiscardAction, 2),
        # TODO: Reenable when SS-325 is fixed
        # (SourceSinkStallCheckAction, 4),
        # (TransactionIsolationAction, 1),
    ],
    autocommit=True,  # deletes can't be inside of transactions
)

ddl_action_list = ActionList(
    [
        (CreateIndexAction, 2),
        (DropIndexAction, 2),
        (CreateTableAction, 2),
        (DropTableAction, 2),
        (CreateViewAction, 8),
        (DropViewAction, 8),
        (CreateOrReplaceViewAction, 4),
        (CreateRoleAction, 2),
        (DropRoleAction, 2),
        (AlterRoleAction, 2),
        (CreateClusterAction, 1),
        (DropClusterAction, 1),
        (AlterClusterSetAction, 3),
        (SwapClusterAction, 10),
        (CreateClusterReplicaAction, 2),
        (DropClusterReplicaAction, 2),
        (ReconfigureClusterAction, 1),
        (SetClusterAction, 1),
        (CreateWebhookSourceAction, 2),
        (DropWebhookSourceAction, 2),
        (CreateKafkaSinkAction, 4),
        (DropKafkaSinkAction, 4),
        (CreateIcebergSinkAction, 4),
        (DropIcebergSinkAction, 4),
        (CreateKafkaSourceAction, 4),
        (DropKafkaSourceAction, 4),
        (CreateLoadGeneratorSourceAction, 4),
        (DropLoadGeneratorSourceAction, 4),
        (CreateMultiLoadGeneratorSourceAction, 2),
        (DropMultiLoadGeneratorSourceAction, 2),
        (CreateMySqlSourceAction, 4),
        (DropMySqlSourceAction, 4),
        (CreatePostgresSourceAction, 4),
        (DropPostgresSourceAction, 4),
        # TODO: Reenable when https://linear.app/materializeinc/issue/SS-290 is fixed
        # (CreateSqlServerSourceAction, 4),
        # (DropSqlServerSourceAction, 4),
        (GrantPrivilegesAction, 4),
        (RevokePrivilegesAction, 1),
        (GrantRoleAction, 2),
        (RevokeRoleAction, 1),
        (AlterOwnerAction, 2),
        (AlterDefaultPrivilegesAction, 2),
        (BroadPrivilegesAction, 2),
        (ShowAction, 4),
        (ValidateConnectionAction, 2),
        (AlterConnectionAction, 2),
        (AlterSecretAction, 2),
        (ReconnectAction, 1),
        (CreateDatabaseAction, 1),
        (DropDatabaseAction, 1),
        # TODO: Reenable once a concurrent DROP DATABASE CASCADE can no longer
        # panic the coordinator. A staged create (e.g. the source executor's
        # CREATE SECRET) whose target database is dropped between staging and
        # finish hits resolve_full_name -> get_database (panicking OrdMap index)
        # in catalog transact_op. Only CASCADE can drop a non-empty database,
        # so this is the precise trigger.
        # See https://linear.app/materializeinc/issue/SQL-518
        # (DropDatabaseCascadeAction, 1),
        (CreateSchemaAction, 1),
        (DropSchemaAction, 1),
        (DropSchemaCascadeAction, 1),
        (CreateTypeAction, 2),
        (DropTypeAction, 2),
        (CreateNetworkPolicyAction, 1),
        (AlterNetworkPolicyAction, 1),
        (DropNetworkPolicyAction, 1),
        (RenameSchemaAction, 10),
        (RenameTableAction, 10),
        (RenameViewAction, 10),
        (RenameKafkaSinkAction, 10),
        (RenameIcebergSinkAction, 10),
        (SwapSchemaAction, 10),
        (CreateReplacementMaterializedViewAction, 10),
        (ApplyReplacementMaterializedViewAction, 5),
        (DropReplacementMaterializedViewAction, 5),
        # TODO: Reenable when SQL-952 is fixed
        # (CreateOrReplaceReplacementMaterializedViewAction, 5),
        (SealedCollectionCheckAction, 2),
        (ShadowMvReplaceAction, 5),
        (TransactionIsolationAction, 1),
        (BoundedStalenessReadAction, 2),
        (ReadOnlyTransactionAction, 3),
        (DDLTransactionAction, 2),
        (SystemCatalogReadAction, 4),
        (ExplainAnalyzeAction, 4),
        (ExplainFilterPushdownAction, 2),
        (FlipFlagsAction, 2),
        # TODO: Reenable when https://linear.app/materializeinc/issue/SQL-405 is fixed.
        # (AlterTableAddColumnAction, 10),
        (AlterIcebergSinkFromAction, 8),
        (AlterKafkaSinkFromAction, 8),
        # (TransactionIsolationAction, 1),
    ],
    autocommit=True,
)

action_lists = [
    read_action_list,
    fetch_action_list,
    write_action_list,
    dml_nontrans_action_list,
    ddl_action_list,
]
