# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
import random
import re
import time
import uuid
from math import ceil, floor
from pathlib import Path
from textwrap import dedent

from parameterized import parameterized_class

import materialize.optbench.sql
from materialize.feature_benchmark.action import Action, Kgen, TdAction
from materialize.feature_benchmark.measurement import MeasurementType
from materialize.feature_benchmark.measurement_source import (
    Lambda,
    MeasurementSource,
    Td,
)
from materialize.feature_benchmark.scenario import (
    BenchmarkingSequence,
    Scenario,
    ScenarioBig,
    ScenarioDisabled,
)
from materialize.feature_benchmark.scenario_version import ScenarioVersion
from materialize.mz_version import MzVersion
from materialize.mzcompose.services.sql_server import SqlServer

# for pdoc ignores
__pdoc__ = {}


class FastPath(Scenario):
    """Feature benchmarks related to the "fast path" in query execution, as described in the
    'Internals of One-off Queries' presentation.
    """


class FastPathFilterNoIndex(FastPath):
    """Measure the time it takes for the fast path to filter our all rows from a materialized view and return"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 (f1, f2) AS SELECT generate_series AS f1, 1 AS f2 FROM generate_series(1, {self.n()});

> CREATE DEFAULT INDEX ON v1;

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        repeated_selects = "\n".join(
            "> SELECT * FROM v1 WHERE f2 < 0;" for _ in range(100)
        )

        return Td(f"""
> SET auto_route_introspection_queries TO false

> BEGIN

> SELECT 1;
  /* A */
1

{repeated_selects}

> SELECT 1
  /* B */
1
""")


class MFPPushdown(Scenario):
    """Test MFP pushdown -- WHERE clause with a suitable condition and no index defined."""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 (f1, f2) AS SELECT generate_series AS f1, 1 AS f2 FROM generate_series(1, {self.n()});

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        repeated_selects = "\n".join(
            "> SELECT * FROM v1 WHERE f2 < 0;" for _ in range(100)
        )

        return Td(f"""
> SET auto_route_introspection_queries TO false

> BEGIN

> SELECT 1;
  /* A */
1

{repeated_selects}

> SELECT 1
  /* B */
1
""")


class FastPathFilterIndex(FastPath):
    """Measure the time it takes for the fast path to filter our all rows from a materialized view using an index and return"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()}

> CREATE DEFAULT INDEX ON v1;

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    # Since an individual query of this particular type being benchmarked takes 1ms to execute, the results are susceptible
    # to a lot of random noise. As we can not make the query any slower by using e.g. a large dataset,
    # we run the query 100 times in a row and measure the total execution time.

    def benchmark(self) -> MeasurementSource:
        hundred_selects = "\n".join(
            "> SELECT * FROM v1 WHERE f1 = 1;\n1\n" for i in range(0, 1000)
        )

        return Td(f"""
> SET auto_route_introspection_queries TO false

> BEGIN

> SELECT 1;
  /* A */
1

{hundred_selects}

> SELECT 1
  /* B */
1
""")


class FastPathOrderByLimit(FastPath):
    """Benchmark the case SELECT * FROM materialized_view ORDER BY <key> LIMIT <i>"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()};

> CREATE DEFAULT INDEX ON v1;

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td("""
> SELECT 1;
  /* A */
1
> SELECT f1 FROM v1 ORDER BY f1 DESC LIMIT 1000
  /* B */
""" + "\n".join([str(x) for x in range(self.n() - 1000, self.n())]))


class FastPathLimit(FastPath):
    """Benchmark the case SELECT * FROM source LIMIT <i> , optimized by materialize#21615"""

    def init(self) -> list[Action]:
        return [
            TdAction(f"""
                > CREATE MATERIALIZED VIEW v1 AS SELECT * FROM generate_series(1, {self.n()})
                """),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(dedent("""
                > SELECT 1;
                  /* A */
                1
                > SELECT * FROM v1 LIMIT 100
                  /* B */
                """) + "\n".join([str(x) for x in range(1, 101)]))


class DML(Scenario):
    """Benchmarks around the performance of DML statements"""

    pass


class Insert(DML):
    """Measure the time it takes for an INSERT statement to return."""

    def init(self) -> Action:
        return self.table_ten()

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET max_result_size = 17179869184;

> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 INTEGER)
  /* A */

> INSERT INTO t1 SELECT {self.unique_values()} FROM {self.join()}
  /* B */
""")


class ManySmallInserts(DML):
    """Measure the time it takes for several small INSERT statements to return."""

    # Pretty slow
    SCALE = 2

    def init(self) -> Action:
        return self.table_ten()

    def benchmark(self) -> MeasurementSource:
        random.seed(self.seed())

        statements = []
        for _ in range(0, self.n()):
            statements.append(f"> INSERT INTO t1 VALUES ({random.randint(0, 100000)})")

        insert_statements_str = "\n".join(statements)

        return Td(f"""
> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 INTEGER)
  /* A */

{insert_statements_str}
  /* B */
""")


class InsertBatch(DML):
    """Measure the time it takes for a batch of INSERT statements to return."""

    SCALE = 3

    def benchmark(self) -> MeasurementSource:
        inserts = "\n".join(
            f"> INSERT INTO t1 VALUES ({i});" for i in range(0, self.n())
        )

        return Td(f"""
> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 INTEGER)
  /* A */

> SET auto_route_introspection_queries TO false

> BEGIN

{inserts}

> COMMIT
  /* B */
""")


class InsertMultiRow(DML):
    """Measure the time it takes for a single multi-row INSERT statement to return.
    When `sequence_insert` calls `constant_optimizer`, it should be able to reach a constant. Otherwise, we run the full
    logical optimizer, which makes this test show a regression.
    """

    SCALE = 4  # FATAL:  request larger than 2.0 MB

    def benchmark(self) -> MeasurementSource:
        values = ", ".join(f"({i})" for i in range(0, self.n()))

        return Td(f"""
> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 INTEGER)
  /* A */

> INSERT INTO t1 VALUES {values}
  /* B */
""")


class Update(DML):
    """Measure the time it takes for an UPDATE statement to return to client"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE TABLE t1 (f1 BIGINT);

> CREATE DEFAULT INDEX ON t1;

> INSERT INTO t1 SELECT {self.unique_values()} FROM {self.join()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> UPDATE t1 SET f1 = f1 + {self.n()}
  /* B */
""")


class ManySmallUpdates(DML):
    """Measure the time it takes for several small UPDATE statements to return to client"""

    SCALE = 2  # runs ~2.5 hours with SCALE = 3

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 2, 0)

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction("""
> CREATE TABLE t1 (f1 INT, f2 INT);

> CREATE DEFAULT INDEX ON t1;

> INSERT INTO t1 SELECT generate_series(1, 10);
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        random.seed(self.seed())

        statements = []
        for _ in range(0, self.n()):
            statements.append(
                f"> UPDATE t1 SET f1 = {random.randint(0, 100000)}, f2 = {random.randint(0, 100000)} WHERE f1 % 10 = {random.randint(0, 10)}"
            )

        update_statements_str = "\n".join(statements)

        return Td(f"""
> SELECT 1
  /* A */
1

{update_statements_str}
  /* B */
""")


class UpdateMultiNoIndex(DML):
    """Measure the time it takes to perform multiple updates over the same records in a non-indexed table. GitHub Issue database-issues#3233"""

    def before(self) -> Action:
        # Due to exterme variability in the results, we have no option but to drop and re-create
        # the table prior to each measurement
        return TdAction(f"""
> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 BIGINT);

> INSERT INTO t1 SELECT * FROM generate_series(0, {self.n()})
""")

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> UPDATE t1 SET f1 = f1 + {self.n()}

> SELECT COUNT(*) FROM t1 WHERE f1 > {self.n()}
  /* B */
{self.n()}
""")


class InsertAndSelect(DML):
    """Measure the time it takes for an INSERT statement to return
    AND for a follow-up SELECT to return data, that is, for the
    dataflow to be completely caught up.
    """

    def init(self) -> Action:
        return self.table_ten()

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET max_result_size = 17179869184;

> DROP TABLE IF EXISTS t1;

> CREATE TABLE t1 (f1 INTEGER)
  /* A */

> INSERT INTO t1 SELECT {self.unique_values()} FROM {self.join()};

> SELECT 1 FROM t1 WHERE f1 = 1
  /* B */
1
""")


class CopyFromStdin(DML):
    """Measure the time it takes for COPY FROM STDIN to insert rows.

    Uses psycopg's COPY protocol to send pre-generated tab-delimited data
    directly to Materialize, exercising the parallel decode + persist pipeline.
    """

    def benchmark(self) -> BenchmarkingSequence:
        n = self.n()
        data = "".join(
            f"{i}\thello world\t{i * 2}\tsome text value here\n" for i in range(n)
        )

        def setup(executor):
            conn = executor._composition.sql_connection()
            conn.execute("DROP TABLE IF EXISTS copy_t")
            conn.execute(
                "CREATE TABLE copy_t (f1 INTEGER, f2 TEXT, f3 INTEGER, f4 TEXT)"
            )
            conn.close()

        def do_copy(executor):
            conn = executor._composition.sql_connection()
            with conn.cursor().copy("COPY copy_t FROM STDIN") as copy:
                copy.write(data)
            conn.close()

        return [Lambda(setup), Lambda(do_copy)]


class CopyFromS3(DML):
    """Measure the time it takes for COPY INTO ... FROM S3 to load rows.

    init() writes n() rows to S3 once via COPY TO. Each benchmark iteration
    then measures a fresh COPY INTO ... FROM S3 into a destination table,
    including the table creation but excluding the S3 upload.
    """

    def __init__(
        self, scale: float, mz_version: MzVersion, default_size: int, seed: int
    ) -> None:
        super().__init__(scale, mz_version, default_size, seed)
        self._s3_path = f"s3://copytos3/benchmark/copy_from_s3/{uuid.uuid4()}"

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 0, 0)

    def init(self) -> Action:
        n = self.n()
        return TdAction(f"""
> CREATE SECRET copy_from_s3_secret AS '${{arg.aws-secret-access-key}}'

> CREATE CONNECTION copy_from_s3_conn TO AWS (
    ACCESS KEY ID = '${{arg.aws-access-key-id}}',
    SECRET ACCESS KEY = SECRET copy_from_s3_secret,
    ENDPOINT = '${{arg.aws-endpoint}}',
    REGION = 'us-east-1'
  )

> CREATE TABLE copy_from_s3_src (f1 INTEGER, f2 TEXT, f3 DOUBLE, f4 BOOLEAN)

> INSERT INTO copy_from_s3_src
  SELECT i, repeat('x', 10), i * 1.5, i % 2 = 0
  FROM generate_series(1, {n}) AS s(i)

> COPY copy_from_s3_src TO '{self._s3_path}'
  WITH (AWS CONNECTION = copy_from_s3_conn, FORMAT = 'csv')
""")

    def benchmark(self) -> MeasurementSource:
        n = self.n()
        return Td(f"""
> DROP TABLE IF EXISTS copy_from_s3_dst

> CREATE TABLE copy_from_s3_dst (f1 INTEGER, f2 TEXT, f3 DOUBLE, f4 BOOLEAN)
  /* A */

> COPY INTO copy_from_s3_dst FROM '{self._s3_path}'
  (FORMAT CSV, AWS CONNECTION = copy_from_s3_conn)

> SELECT COUNT(*) FROM copy_from_s3_dst
  /* B */
{n}
""")


def _envd_metrics(executor) -> dict[str, float]:
    """Unlabeled metric samples from environmentd's internal HTTP endpoint."""
    out = executor._composition.exec(
        "materialized", "curl", "-s", "localhost:6878/metrics", capture=True
    ).stdout
    metrics: dict[str, float] = {}
    for line in out.splitlines():
        if line.startswith("#") or "{" in line:
            continue
        parts = line.split()
        if len(parts) == 2:
            try:
                metrics[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return metrics


def _compactions_in_flight(metrics: dict[str, float]) -> float:
    """Compaction requests that are queued or running."""

    def get(name: str) -> float:
        return metrics[f"mz_persist_compaction_{name}"]

    # Requests that the compaction heuristics skip are never counted as requested.
    return get("requested") - get("dropped") - get("disabled") - get("finished")


class CompactionMemory(ScenarioBig):
    """Compact table batches that COPY INTO ... FROM S3 writes, and report environmentd's peak
    memory during compaction. The low-cardinality text columns are dictionary encoded, so the
    decoded data is much larger than the encoded parts that the compaction memory budget counts.

    The memory that every scenario reports is read after an iteration and misses compaction's
    transient peak. Each iteration appends three copies of the same data to a fresh table, waits
    until environmentd has no compaction in flight, and prints a `COMPACTION-MEMORY` line with
    the cgroup `memory.peak` of the environmentd container, which grows monotonically over the
    container's lifetime. The wallclock covers the copies and the compactions they trigger.

    Run it with `--other-tag=current-source` and the same persist sizing on both sides,
    for example
    `persist_blob_target_size=16777216;persist_compaction_memory_bound_bytes=134217728`,
    so that only the parameters under test differ.
    """

    FIXED_SCALE = True  # The memory effect needs a minimum number of parts per batch.
    COPIES = 3

    def __init__(
        self, scale: float, mz_version: MzVersion, default_size: int, seed: int
    ) -> None:
        super().__init__(scale, mz_version, default_size, seed)
        self._s3_path = f"s3://copytos3/benchmark/compaction_memory/{uuid.uuid4()}"

    @classmethod
    def can_run(cls, version: MzVersion) -> bool:
        # Older versions lack `mz_persist_compaction_finished`.
        return version >= MzVersion.parse_mz("v26.57.0-dev")

    def n(self) -> int:
        return 2_000_000

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 0, 0)

    def init(self) -> Action:
        n = self.n()
        # Generate rows from a cross join of tables, not from a literal generate_series,
        # which the constant optimizer folds in environmentd. f1 is a permutation of 0..n,
        # so rows arrive unsorted.
        digits = " CROSS JOIN ".join(f"compaction_memory_ten AS d{i}" for i in range(6))
        i = " + ".join([f"d{k}.f1 * {10**k}" for k in range(6)] + ["h.f1 * 1000000"])
        return TdAction(f"""
> CREATE SECRET compaction_memory_secret AS '${{arg.aws-secret-access-key}}'

> CREATE CONNECTION compaction_memory_conn TO AWS (
    ACCESS KEY ID = '${{arg.aws-access-key-id}}',
    SECRET ACCESS KEY = SECRET compaction_memory_secret,
    ENDPOINT = '${{arg.aws-endpoint}}',
    REGION = 'us-east-1'
  )

> CREATE TABLE compaction_memory_ten (f1 BIGINT)

> INSERT INTO compaction_memory_ten VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)

> CREATE TABLE compaction_memory_halves (f1 BIGINT)

> INSERT INTO compaction_memory_halves VALUES (0), (1)

> CREATE VIEW compaction_memory_src AS
  SELECT
    (i * 7919) % {n} AS f1,
    'category-' || (i % 16) || '-' || repeat('x', 40) AS f2,
    'status-' || (i % 5) || '-' || repeat('y', 40) AS f3,
    i % 1000 AS f4
  FROM (
    SELECT {i} AS i
    FROM {digits} CROSS JOIN compaction_memory_halves AS h
  )

> COPY (SELECT * FROM compaction_memory_src) TO '{self._s3_path}'
  WITH (AWS CONNECTION = compaction_memory_conn, FORMAT = 'csv')
""")

    def before(self) -> Action:
        return TdAction("""
> DROP TABLE IF EXISTS compaction_memory_t

> CREATE TABLE compaction_memory_t (f1 BIGINT, f2 TEXT, f3 TEXT, f4 INTEGER)
""")

    def benchmark(self) -> BenchmarkingSequence:
        n = self.n()
        copies = "\n".join(f"""
> COPY INTO compaction_memory_t FROM '{self._s3_path}'
  (FORMAT CSV, AWS CONNECTION = compaction_memory_conn)
""" for _ in range(self.COPIES))

        def wait_for_compaction(executor) -> None:
            # Compaction requests follow the appends asynchronously, so require the
            # in-flight count to stay at zero for a few polls.
            deadline = time.time() + 900
            idle_polls = 0
            while idle_polls < 5:
                assert time.time() < deadline, "compaction did not quiesce"
                time.sleep(1)
                metrics = _envd_metrics(executor)
                idle_polls = (
                    idle_polls + 1 if _compactions_in_flight(metrics) == 0 else 0
                )
            peak = executor._composition.exec(
                "materialized", "cat", "/sys/fs/cgroup/memory.peak", capture=True
            ).stdout.strip()
            current = executor._composition.exec(
                "materialized", "cat", "/sys/fs/cgroup/memory.current", capture=True
            ).stdout.strip()
            fields = {
                "memory_peak_bytes": peak,
                "memory_current_bytes": current,
            }
            for name in [
                "mz_persist_compaction_seconds",
                "mz_persist_compaction_applied",
                "mz_persist_compaction_timed_out",
                "mz_persist_compaction_memory_violations",
                "mz_persist_compaction_runs_compacted",
                "mz_persist_compaction_chunks_compacted",
                "mz_persist_compaction_parts_waited",
                "mz_persist_compaction_parts_prefetched",
            ]:
                fields[name] = str(metrics.get(name))
            print(
                "COMPACTION-MEMORY "
                + " ".join(f"{name}={value}" for name, value in fields.items())
            )

        return [
            Td(f"""
> SELECT 1
  /* A */
1
{copies}
> SELECT count(*) FROM compaction_memory_t
{n * self.COPIES}
"""),
            Lambda(wait_for_compaction),
        ]


class Dataflow(Scenario):
    """Benchmark scenarios around individual dataflow patterns/operators"""

    pass


class OrderBy(Dataflow):
    """Benchmark ORDER BY as executed by the dataflow layer,
    in contrast with an ORDER BY executed using a Finish step in the coordinator"""

    def init(self) -> Action:
        # Just to spice things up a bit, we perform individual
        # inserts here so that the rows are assigned separate timestamps
        inserts = "\n\n".join(f"> INSERT INTO ten VALUES ({i})" for i in range(0, 10))

        return TdAction(f"""
> CREATE TABLE ten (f1 INTEGER);

> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()};

{inserts}

> SELECT COUNT(*) = {self.n()} FROM v1;
true
""")

    def benchmark(self) -> MeasurementSource:
        # Explicit LIMIT is needed for the ORDER BY to not be optimized away
        return Td(f"""
> DROP MATERIALIZED VIEW IF EXISTS v2
  /* A */

> CREATE MATERIALIZED VIEW v2 AS SELECT * FROM v1 ORDER BY f1 LIMIT 999999999999

> SELECT COUNT(*) FROM v2
  /* B */
{self.n()}
""")


class CountDistinct(Dataflow):
    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()};

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> SELECT COUNT(DISTINCT f1) AS f1 FROM v1
  /* B */
{self.n()}
""")


class MinMax(Dataflow):
    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()};

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> SELECT MIN(f1), MAX(f1) AS f1 FROM v1
  /* B */
0 {self.n()-1}
""")


class MinMaxMaintained(Dataflow):
    """Benchmark MinMax as an indexed view, which renders a dataflow for incremental
    maintenance, in contrast with one-shot SELECT processing"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()};

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP VIEW IF EXISTS v2
  /* A */

> CREATE VIEW v2 AS SELECT MIN(f1), MAX(f1) AS f1 FROM v1

> CREATE DEFAULT INDEX ON v2

> SELECT * FROM v2
  /* B */
0 {self.n()-1}
""")


class GroupBy(Dataflow):
    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}

> SELECT COUNT(*) = {self.n()} FROM v1
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> SELECT COUNT(*), MIN(f1_min), MAX(f1_max) FROM (SELECT f2, MIN(f1) AS f1_min, MAX(f1) AS f1_max FROM v1 GROUP BY f2)
  /* B */
{self.n()} 0 {self.n()-1}
""")


class GroupByMaintained(Dataflow):
    """Benchmark GroupBy as an indexed view, which renders a dataflow for incremental
    maintenance, in contrast with one-shot SELECT processing"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}

> SELECT COUNT(*) = {self.n()} FROM v1
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP VIEW IF EXISTS v2;
  /* A */

> CREATE VIEW v2 AS SELECT COUNT(*), MIN(f1_min), MAX(f1_max) FROM (SELECT f2, MIN(f1) AS f1_min, MAX(f1) AS f1_max FROM v1 GROUP BY f2)

> CREATE DEFAULT INDEX ON v2

> SELECT * FROM v2
  /* B */
{self.n()} 0 {self.n()-1}
""")


class CrossJoin(Dataflow):
    def init(self) -> Action:
        return self.view_ten()

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP MATERIALIZED VIEW IF EXISTS v1;

> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} FROM {self.join()}
  /* A */

> SELECT COUNT(*) = {self.n()} AS f1 FROM v1;
  /* B */
true
""")


class AccumulateReductions(Dataflow):
    """Benchmark the accumulation of reductions."""

    SCALE = 5

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 1, 0)

    def before(self) -> Action:
        return TdAction(f"""
> DROP TABLE IF EXISTS t CASCADE;
> CREATE TABLE t (a int, b int, c int, d int);

> CREATE MATERIALIZED VIEW data AS
  SELECT a, a AS b FROM generate_series(1, {self.n()}) AS a
  UNION ALL
  SELECT a, b FROM t;

> INSERT INTO t (a, b) VALUES (1, 1);
> INSERT INTO t (a, b) VALUES (0, 0);

> DROP CLUSTER IF EXISTS idx_cluster CASCADE;
> CREATE CLUSTER idx_cluster SIZE 'scale=1,workers=1,mem=8GiB', REPLICATION FACTOR 1;

> CREATE VIEW accumulable AS
  SELECT
    a,
    sum(a) AS sum_a, count(a) as cnt_a,
    sum(b) AS sum_b, count(b) as cnt_b
  FROM data
  GROUP BY a;
""")

    def benchmark(self) -> MeasurementSource:
        sql = f"""
> SELECT 1
  /* A */
1

> CREATE INDEX i_accumulable IN CLUSTER idx_cluster ON accumulable(a);

> SET CLUSTER = idx_cluster;

?[version>=13500] EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT count(*) FROM accumulable;
Explained Query:
  With
    cte l0 =
      Reduce aggregates=[count(*)] // {{ arity: 1 }}
        Project () // {{ arity: 0 }}
          ReadIndex on=accumulable i_accumulable=[*** full scan ***] // {{ arity: 5 }}
  Return // {{ arity: 1 }}
    Union // {{ arity: 1 }}
      Get l0 // {{ arity: 1 }}
      Map (0) // {{ arity: 1 }}
        Union // {{ arity: 0 }}
          Negate // {{ arity: 0 }}
            Project () // {{ arity: 0 }}
              Get l0 // {{ arity: 1 }}
          Constant // {{ arity: 0 }}
            - ()

Used Indexes:
  - materialize.public.i_accumulable (*** full scan ***)

Target cluster: idx_cluster

?[version<13500] EXPLAIN OPTIMIZED PLAN FOR SELECT count(*) FROM accumulable;
Explained Query:
  With
    cte l0 =
      Reduce aggregates=[count(*)] // {{ arity: 1 }}
        Project () // {{ arity: 0 }}
          ReadIndex on=accumulable i_accumulable=[*** full scan ***] // {{ arity: 5 }}
  Return // {{ arity: 1 }}
    Union // {{ arity: 1 }}
      Get l0 // {{ arity: 1 }}
      Map (0) // {{ arity: 1 }}
        Union // {{ arity: 0 }}
          Negate // {{ arity: 0 }}
            Project () // {{ arity: 0 }}
              Get l0 // {{ arity: 1 }}
          Constant // {{ arity: 0 }}
            - ()

Used Indexes:
  - materialize.public.i_accumulable (*** full scan ***)

Target cluster: idx_cluster

> SELECT count(*) FROM accumulable;
  /* B */
{self.n() + 1}

> SET CLUSTER = default;
"""

        return Td(sql)


class Retraction(Dataflow):
    """Benchmark the time it takes to process a very large retraction"""

    def before(self) -> Action:
        return TdAction(f"""
> DROP TABLE IF EXISTS ten CASCADE;

> CREATE TABLE ten (f1 INTEGER);

> INSERT INTO ten VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} FROM {self.join()}

> SELECT COUNT(*) = {self.n()} AS f1 FROM v1;
true
""")

    def benchmark(self) -> MeasurementSource:
        return Td("""
> SELECT 1
  /* A */
1

> DELETE FROM ten;

> SELECT COUNT(*) FROM v1
  /* B */
0
""")


class CreateIndex(Dataflow):
    """Measure the time it takes for CREATE INDEX to return *plus* the time
    it takes for a SELECT query that would use the index to return rows.
    """

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE TABLE t1 (f1 INTEGER, f2 INTEGER);
> INSERT INTO t1 (f1) SELECT {self.unique_values()} FROM {self.join()}

# Make sure the dataflow is fully hydrated
> SELECT 1 FROM t1 WHERE f1 = 0;
1
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td("""
> DROP INDEX IF EXISTS i1;
  /* A */

> CREATE INDEX i1 ON t1(f1);

> SELECT COUNT(*)
  FROM t1 AS a1, t1 AS a2
  WHERE a1.f1 = a2.f1
  AND a1.f1 = 0
  AND a2.f1 = 0
  /* B */
1
""")


class DeltaJoin(Dataflow):
    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1;
  /* A */
1

# Delta joins require 3+ tables
> SELECT COUNT(*) FROM v1 AS a1 , v1 AS a2 , v1 AS a3 WHERE a1.f1 = a2.f1 AND a2.f1 = a3.f1
  /* B */
{self.n()}
""")


class DeltaJoinMaintained(Dataflow):
    """Benchmark DeltaJoin as an indexed view with table-based data initialization, where the
    empty frontier is not emitted, in contrast with one-shot SELECT processing based on data
    initialized as a constant view"""

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1 FROM {self.join()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP VIEW IF EXISTS v2;
  /* A */

# Delta joins require 3+ tables
> CREATE VIEW v2 AS SELECT COUNT(*) FROM v1 AS a1 , v1 AS a2 , v1 AS a3 WHERE a1.f1 = a2.f1 AND a2.f1 = a3.f1

> CREATE DEFAULT INDEX ON v2

> SELECT * FROM v2
  /* B */
{self.n()}
""")


class DifferentialJoin(Dataflow):
    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1;
  /* A */
1


> SELECT COUNT(*) FROM v1 AS a1 JOIN v1 AS a2 USING (f1)
  /* B */
{self.n()}
""")


class DifferentialJoinColumnPaged(Dataflow):
    """Same shape as `DifferentialJoin`, but with the column-paged merge
    batcher enabled for the linear-join arrange stage.

    Compare against `DifferentialJoin` to gauge the steady-state overhead of
    the paged path (resident chunks plus byte-budget bookkeeping) when no
    pressure forces spill. To measure spill cost, see
    `DifferentialJoinHydrationFile`.
    """

    @classmethod
    def can_run(cls, version: MzVersion) -> bool:
        # Requires `enable_column_paged_batcher`, introduced in the merge
        # batcher rework that lands in 26.28.0. Skips on both sides while
        # we're still on `26.28.0-dev.0` because `MzVersion` strips the git
        # hash and can't distinguish dev builds with the dyncfg from dev
        # builds without it.
        return version > MzVersion.create(26, 28, 0)

    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET enable_column_paged_batcher = true;

> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1;
  /* A */
1


> SELECT COUNT(*) FROM v1 AS a1 JOIN v1 AS a2 USING (f1)
  /* B */
{self.n()}
""")


class DifferentialJoinHydration(Dataflow):
    """Non-leaf parent for the linear-join hydration benchmark family.

    Holds the shared `init` / `benchmark` so Baseline and File variants only
    need to override `dyncfgs()` with the settings they want applied. Has
    subclasses, so the feature-benchmark runner treats it as non-leaf and
    never executes it directly — pick one of the leaf classes via
    `--root-scenario`.

    Each iteration drops and re-creates a materialized view over a self-join
    of `v1`, timing the rebuild of the join arrangement from persist. The
    dataflow runs on the default cluster, which in the feature-benchmark
    composition is `cluster_default` on the external `clusterd` container —
    so the MEMORY_CLUSTERD measurement reflects the join arrangement rather
    than sharing a container with environmentd. Only `v2` is dropped between
    iterations; `v1` stays hydrated throughout.
    """

    SCALE = 6

    @classmethod
    def can_run(cls, version: MzVersion) -> bool:
        # Both leaf variants set `enable_column_paged_batcher` (baseline =
        # false, file = true), so gate on the dyncfg's introduction in
        # 26.28.0. Comment in `DifferentialJoinColumnPaged.can_run` explains
        # why dev versions can't distinguish the dyncfg's presence.
        return version > MzVersion.create(26, 28, 0)

    def dyncfgs(self) -> str:
        """`ALTER SYSTEM SET` statements that distinguish the leaf variants.

        Applied from `init()`, which runs against both the `this` and `other`
        instances under measurement. These are per-replica settings, so they
        must not go in `shared()`: that hook runs only against `this`, which
        would leave the baseline instance on the defaults and turn every run
        into a spurious spill-vs-no-spill comparison.
        """
        raise NotImplementedError

    def init(self) -> list[Action]:
        return [
            TdAction(f"""
$ postgres-execute connection=mz_system
{self.dyncfgs()}
"""),
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1
  AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}
> SELECT COUNT(*) FROM v1
{self.n()}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP MATERIALIZED VIEW IF EXISTS v2

> SELECT 1
  /* A */
1

> CREATE MATERIALIZED VIEW v2
  AS SELECT COUNT(*) FROM v1 AS a1 JOIN v1 AS a2 USING (f1)

> SELECT * FROM v2
  /* B */
{self.n()}
""")


class DifferentialJoinHydrationBaseline(DifferentialJoinHydration):
    """Hydration measurement with the paged batcher disabled (current
    production path). Compare against `DifferentialJoinHydrationFile` for
    the wallclock cost and memory savings of file-backed spill relative to
    the all-in-memory path.
    """

    def dyncfgs(self) -> str:
        return "ALTER SYSTEM SET enable_column_paged_batcher = false;"


class DifferentialJoinHydrationFile(DifferentialJoinHydration):
    """Hydration time with the column-paged batcher on, file backend, and
    a tight budget fraction so the merge-batcher transient spills rather
    than competing with the spine for RAM.

    `budget_fraction = 0.01` is 1% of the announced memory limit. The
    clusterd container runs uncapped, so that's 1% of host RAM — on small
    hosts the derivation's clamp floors (per-worker 16 MiB, shared
    128 MiB) kick in. Either way it's far below the SCALE=8 batcher
    transient, so the bulk of the input spills.
    """

    def dyncfgs(self) -> str:
        return """ALTER SYSTEM SET enable_column_paged_batcher = true;
ALTER SYSTEM SET enable_column_paged_batcher_spill = true;
ALTER SYSTEM SET column_paged_batcher_budget_fraction = 0.01;"""


class FullOuterJoin(Dataflow):
    def benchmark(self) -> BenchmarkingSequence:
        columns_select = ", ".join(
            [f"a{i+1}.f1 AS f{i+1}" for i in range(0, floor(self.scale()))]
        )
        columns_using = ", ".join([f"f{i+1}" for i in range(0, floor(self.scale()))])
        inserts = "\n".join([f"> INSERT INTO ten VALUES ({i+1})" for i in range(0, 10)])

        return [Td(f"""
> DROP MATERIALIZED VIEW IF EXISTS v2 CASCADE;

> DROP MATERIALIZED VIEW IF EXISTS v1 CASCADE;

> DROP TABLE IF EXISTS ten;

> CREATE TABLE ten (f1 INTEGER);

> CREATE MATERIALIZED VIEW v1 AS SELECT {columns_select} FROM {self.join()}
> SELECT 1;
  /* A */
1

> CREATE MATERIALIZED VIEW v2 AS
  SELECT COUNT(a1.f1) AS c1, COUNT(a2.f1) AS c2
  FROM v1 AS a1
  FULL OUTER JOIN v1 AS a2 USING ({columns_using});

{inserts}

> SELECT * FROM v2;
  /* B */
{self.n()} {self.n()}
""")]


class Finish(Scenario):
    """Benchmarks around te Finish stage of query processing"""


class FinishOrderByLimit(Finish):
    """Benchmark ORDER BY + LIMIT without the benefit of an index"""

    def init(self) -> list[Action]:
        return [
            self.view_ten(),
            TdAction(f"""
> CREATE MATERIALIZED VIEW v1 AS SELECT {self.unique_values()} AS f1, {self.unique_values()} AS f2 FROM {self.join()}

> SELECT COUNT(*) = {self.n()} FROM v1;
true
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> SELECT 1
  /* A */
1

> SELECT f2 FROM v1 ORDER BY 1 DESC LIMIT 1
  /* B */
{self.n()-1}
""")


class Kafka(Scenario):
    pass


class KafkaEnvelopeNoneBytes(Kafka):
    def shared(self) -> Action:
        data = "a" * 512
        return TdAction(f"""
$ kafka-create-topic topic=kafka-envelope-none-bytes

$ kafka-ingest format=bytes topic=kafka-envelope-none-bytes repeat={self.n()}
{data}
""")

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP CONNECTION IF EXISTS s1_kafka_conn CASCADE
> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-kafka-envelope-none-bytes-${{testdrive.seed}}')

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-kafka-envelope-none-bytes-${{testdrive.seed}}")
  FORMAT BYTES
  ENVELOPE NONE
  /* A */

> SELECT COUNT(*) = {self.n()} FROM s1_tbl
  /* B */
true
""")


class KafkaUpsert(Kafka):
    def shared(self) -> Action:
        return TdAction(self.keyschema() + self.schema() + f"""
$ kafka-create-topic topic=kafka-upsert

$ kafka-ingest format=avro topic=kafka-upsert key-format=avro key-schema=${{keyschema}} schema=${{schema}} repeat={self.n()}
{{"f1": 1}} {{"f2": ${{kafka-ingest.iteration}} }}

$ kafka-ingest format=avro topic=kafka-upsert key-format=avro key-schema=${{keyschema}} schema=${{schema}}
{{"f1": 2}} {{"f2": 2}}
""")

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP CONNECTION IF EXISTS s1_kafka_conn CASCADE
> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS csr_conn TO CONFLUENT SCHEMA REGISTRY (
    URL '${{testdrive.schema-registry-url}}'
  );

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-kafka-upsert-${{testdrive.seed}}')

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-kafka-upsert-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE UPSERT
  /* A */

> SELECT f1 FROM s1_tbl
  /* B */
1
2
""")


class KafkaUpsertUnique(Kafka):
    def shared(self) -> Action:
        return TdAction(self.keyschema() + self.schema() + f"""
$ kafka-create-topic topic=upsert-unique partitions=16

$ kafka-ingest format=avro topic=upsert-unique key-format=avro key-schema=${{keyschema}} schema=${{schema}} repeat={self.n()}
{{"f1": ${{kafka-ingest.iteration}} }} {{"f2": ${{kafka-ingest.iteration}} }}
""")

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP CONNECTION IF EXISTS s1_kafka_conn CASCADE
> DROP CONNECTION IF EXISTS s1_csr_conn CASCADE
> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS s1_csr_conn
  TO CONFLUENT SCHEMA REGISTRY (URL '${{testdrive.schema-registry-url}}');
  /* A */

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-upsert-unique-${{testdrive.seed}}')

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-upsert-unique-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION s1_csr_conn
  ENVELOPE UPSERT

> SELECT COUNT(*) FROM s1_tbl;
  /* B */
{self.n()}
""")


class KafkaRestart(ScenarioDisabled):
    """This scenario dates from the pre-persistence era where the entire topic was re-ingested from scratch.
    With presistence however, no reingestion takes place and the scenario exhibits extreme variability.
    Instead of re-ingestion, we are measuring mostly the speed of COUNT(*), further obscured by
    the one second timestamp granularity
    """

    def shared(self) -> Action:
        return TdAction(self.keyschema() + self.schema() + f"""
$ kafka-create-topic topic=kafka-recovery partitions=8

$ kafka-ingest format=avro topic=kafka-recovery key-format=avro key-schema=${{keyschema}} schema=${{schema}} repeat={self.n()}
{{"f1": ${{kafka-ingest.iteration}} }} {{"f2": ${{kafka-ingest.iteration}} }}
""")

    def init(self) -> Action:
        return TdAction(f"""
> DROP CONNECTION IF EXISTS s1_kafka_conn CASCADE
> DROP CONNECTION IF EXISTS s1_csr_conn CASCADE
> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS s1_csr_conn
  TO CONFLUENT SCHEMA REGISTRY (URL '${{testdrive.schema-registry-url}}');

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-kafka-recovery-${{testdrive.seed}}');

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-kafka-recovery-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION s1_csr_conn
  ENVELOPE UPSERT;

# Make sure we are fully caught up before continuing
> SELECT COUNT(*) FROM s1_tbl;
{self.n()}

# Give time for any background tasks (e.g. compaction) to settle down
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration="10s"
""")

    def benchmark(self) -> BenchmarkingSequence:
        return [
            Lambda(lambda e: e.RestartMzClusterd()),
            Td(f"""
> SELECT COUNT(*) /* {self.n()} */ FROM s1_tbl;
  /* B */
{self.n()}
"""),
        ]


class KafkaRestartBig(ScenarioBig):
    """Ingest 100M records without constructing
    a dataflow that would keep all of them in memory. For the purpose, we
    emit a bunch of "EOF" records after the primary ingestion is complete
    and consider that the source has caught up when all the EOF records have
    been seen.
    """

    SCALE = 8

    def shared(self) -> list[Action]:
        return [
            TdAction("$ kafka-create-topic topic=kafka-recovery-big partitions=8"),
            # Ingest 10 ** SCALE records
            Kgen(
                topic="kafka-recovery-big",
                args=[
                    "--keys=random",
                    f"--num-records={self.n()}",
                    "--values=bytes",
                    "--max-message-size=32",
                    "--min-message-size=32",
                    "--key-min=256",
                    f"--key-max={256+(self.n()**2)}",
                ],
            ),
            # Add 256 EOF markers with key values <= 256.
            # This high number is chosen as to guarantee that there will be an EOF marker
            # in each partition, even if the number of partitions is increased in the future.
            Kgen(
                topic="kafka-recovery-big",
                args=[
                    "--keys=sequential",
                    "--num-records=256",
                    "--values=bytes",
                    "--min-message-size=32",
                    "--max-message-size=32",
                ],
            ),
        ]

    def init(self) -> Action:
        return TdAction(f"""
> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> DROP CLUSTER IF EXISTS source_cluster CASCADE
> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-kafka-recovery-big-${{testdrive.seed}}');

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-kafka-recovery-big-${{testdrive.seed}}")
  KEY FORMAT BYTES
  VALUE FORMAT BYTES
  ENVELOPE UPSERT;

# Confirm that all the EOF markers generated above have been processed
> CREATE MATERIALIZED VIEW s1_is_complete AS SELECT COUNT(*) = 256 FROM s1_tbl WHERE key <= '\\x00000000000000ff'

> SELECT * FROM s1_is_complete;
true
""")

    def benchmark(self) -> BenchmarkingSequence:
        return [
            Lambda(lambda e: e.RestartMzClusterd()),
            Td("""
> SELECT * FROM s1_is_complete
  /* B */
true
"""),
        ]


for i in [5, 6, 7, 8, 9]:
    __pdoc__[f"KafkaEnvelopeNoneBytesScalability_scale_{i}"] = False


@parameterized_class(
    [{"SCALE": i} for i in [5, 6, 7, 8, 9]], class_name_func=Scenario.name_with_scale
)
class KafkaEnvelopeNoneBytesScalability(ScenarioBig):
    """Run the same scenario across different scales. Do not materialize the entire
    source but rather just a non-memory-consuming view on top of it.
    """

    def shared(self) -> list[Action]:
        return [
            TdAction("""
$ kafka-create-topic topic=kafka-scalability partitions=8
"""),
            Kgen(
                topic="kafka-scalability",
                args=[
                    "--keys=sequential",
                    f"--num-records={self.n()}",
                    "--values=bytes",
                    "--max-message-size=100",
                    "--min-message-size=100",
                ],
            ),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> DROP CONNECTION IF EXISTS s1_kafka_conn CASCADE
> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-kafka-scalability-${{testdrive.seed}}')

> CREATE TABLE s1_tbl FROM SOURCE s1 (REFERENCE "testdrive-kafka-scalability-${{testdrive.seed}}")
  KEY FORMAT BYTES
  VALUE FORMAT BYTES
  ENVELOPE NONE
  /* A */

> CREATE MATERIALIZED VIEW v1 AS SELECT COUNT(*) AS c FROM s1_tbl;

> SELECT c = {self.n()} FROM v1
  /* B */
true
""")


class Sink(Scenario):
    pass


class ExactlyOnce(Sink):
    """Measure the time it takes to emit 1M records to a reuse_topic=true sink. As we have limited
    means to figure out when the complete output has been emited, we have no option but to re-ingest
    the data to determine completion.
    """

    FIXED_SCALE = True  # TODO: Remove when database-issues#8705 is fixed

    def __init__(
        self, scale: float, mz_version: MzVersion, default_size: int, seed: int
    ) -> None:
        super().__init__(scale, mz_version, default_size, seed)
        self._instance_id = uuid.uuid4().hex[:8]
        self._benchmark_iter = 0

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 2, 0)

    def shared(self) -> Action:
        return TdAction(self.keyschema() + self.schema() + f"""
$ kafka-create-topic topic=sink-input partitions=16

$ kafka-ingest format=avro topic=sink-input key-format=avro key-schema=${{keyschema}} schema=${{schema}} repeat={self.n()}
{{"f1": ${{kafka-ingest.iteration}} }} {{"f2": ${{kafka-ingest.iteration}} }}
""")

    def init(self) -> Action:
        return TdAction(f"""
> CREATE CONNECTION IF NOT EXISTS kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> DROP CLUSTER IF EXISTS source_cluster CASCADE

> CREATE CONNECTION IF NOT EXISTS csr_conn
  FOR CONFLUENT SCHEMA REGISTRY
  URL '${{testdrive.schema-registry-url}}';

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE source1
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-sink-input-${{testdrive.seed}}');

> CREATE TABLE source1_tbl FROM SOURCE source1 (REFERENCE "testdrive-sink-input-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE UPSERT;

> SELECT COUNT(*) FROM source1_tbl;
{self.n()}
""")

    def before(self) -> Action:
        self._benchmark_iter += 1
        self._topic = f"sink-output-{self._instance_id}-{self._benchmark_iter}"
        return TdAction(f"""
> DROP SINK IF EXISTS sink1;
> DROP SOURCE IF EXISTS sink1_check CASCADE;
> DROP CLUSTER IF EXISTS sink_cluster CASCADE;

> CREATE CLUSTER sink_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

$ kafka-create-topic topic={self._topic}
""")

    def benchmark(self) -> MeasurementSource:
        topic = self._topic
        return Td(f"""
> SELECT 1
  /* A */
1

> CREATE SINK sink1
  IN CLUSTER sink_cluster
  FROM source1_tbl
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-{topic}-${{testdrive.seed}}')
  KEY (f1)
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

$ kafka-verify-topic sink=materialize.public.sink1 await-value-schema=true await-key-schema=true

# Wait until all the records have been emited from the sink, as observed by the sink1_check source

> CREATE SOURCE sink1_check
  IN CLUSTER source_cluster
  FROM KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-{topic}-${{testdrive.seed}}');

> CREATE TABLE sink1_check_tbl FROM SOURCE sink1_check (REFERENCE "testdrive-{topic}-${{testdrive.seed}}")
  KEY FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  VALUE FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE UPSERT;

> CREATE MATERIALIZED VIEW sink1_check_v AS SELECT COUNT(*) FROM sink1_check_tbl;

> SELECT * FROM sink1_check_v
  /* B */
""" + str(self.n()))


class IcebergSink(Sink):
    """Measure time to emit 1M records to an Iceberg sink.
    Measures only the data streaming time, excluding sink creation overhead.
    Verification via DuckDB querying the Iceberg table from S3.
    """

    FIXED_SCALE = True

    def __init__(
        self, scale: float, mz_version: MzVersion, default_size: int, seed: int
    ) -> None:
        super().__init__(scale, mz_version, default_size, seed)
        self._run_counter = 0
        self._invocation_id = uuid.uuid4()
        self._current_table_name: str | None = None
        self._current_source_name: str | None = None

    @classmethod
    def can_run(cls, version: MzVersion) -> bool:
        return version > MzVersion.create(26, 9, 0)

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 1, 0)

    def init(self) -> Action:
        # Enable feature flag and set up connections
        return TdAction(f"""
> CREATE SECRET iceberg_secret AS '${{arg.s3-access-key}}';

> CREATE CONNECTION aws_conn TO AWS (
    ACCESS KEY ID = 'tduser',
    SECRET ACCESS KEY = SECRET iceberg_secret,
    ENDPOINT = '${{arg.aws-iceberg-endpoint}}',
    REGION = 'us-east-1'
  );

> CREATE CONNECTION polaris_conn TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> DROP CLUSTER IF EXISTS sink_cluster CASCADE

> CREATE CLUSTER sink_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;
""")

    def before(self) -> Action:
        # Create a fresh source table and sink for each run.
        # Using a unique source table per run avoids race conditions where the sink's
        # as_of could be set before a DELETE, causing it to see old data.
        self._run_counter += 1
        version_str = f"v{self._mz_version.major}_{self._mz_version.minor}_{self._mz_version.patch}"
        self._current_table_name = f"benchmark_${{testdrive.seed}}_{self._invocation_id}_{version_str}_{self._run_counter}"
        invocation_id_safe = str(self._invocation_id).replace("-", "_")
        self._current_source_name = (
            f"iceberg_source_{invocation_id_safe}_{self._run_counter}"
        )
        table_name = self._current_table_name
        source_name = self._current_source_name
        return TdAction(f"""
> DROP SINK IF EXISTS iceberg_sink;

> CREATE TABLE {source_name} (pk BIGINT, data BIGINT);

> INSERT INTO {source_name} VALUES (0, 0);

> CREATE SINK iceberg_sink
  IN CLUSTER sink_cluster
  FROM {source_name}
  INTO ICEBERG CATALOG CONNECTION polaris_conn (
    NAMESPACE 'default_namespace',
    TABLE '{table_name}'
  )
  USING AWS CONNECTION aws_conn
  KEY (pk) NOT ENFORCED
  MODE UPSERT
  WITH (COMMIT INTERVAL '1s');

> SELECT status
  FROM mz_internal.mz_sink_statuses
  WHERE name = 'iceberg_sink';
running

> SELECT messages_committed >= 1
  FROM mz_internal.mz_sink_statistics
  JOIN mz_sinks ON mz_sink_statistics.id = mz_sinks.id
  WHERE mz_sinks.name = 'iceberg_sink';
true
""")

    def benchmark(self) -> MeasurementSource:
        # Measure only the time to stream data through the already-running sink.
        # The Iceberg table was created in before() with a seed row (pk=0).
        # Here we insert pk=1..n, so total rows = n+1.
        table_name = self._current_table_name
        source_name = self._current_source_name
        return Td(f"""
> INSERT INTO {source_name} SELECT x, x * 2 FROM generate_series(1, {self.n()}) AS x;
  /* A */

> SELECT messages_committed >= {self.n() + 1}
  FROM mz_internal.mz_sink_statistics
  JOIN mz_sinks ON mz_sink_statistics.id = mz_sinks.id
  WHERE mz_sinks.name = 'iceberg_sink';
  /* B */
true

$ duckdb-execute name=iceberg
CREATE SECRET s3_secret (TYPE S3, KEY_ID '${{arg.s3-access-user}}', SECRET '${{arg.s3-access-key}}', ENDPOINT '${{arg.aws-iceberg-endpoint}}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=iceberg
SELECT COUNT(*) FROM iceberg_scan('s3://test-bucket/default_namespace/{table_name}')
{self.n() + 1}

> DROP SINK iceberg_sink;
""")


class IcebergSnapshot(Sink):
    """Measure time for a freshly-created Iceberg sink to snapshot 1M pre-existing records.

    Mirrors ExactlyOnce's shape: data pre-exists in a source table; `benchmark()` then
    creates a brand-new sink that must emit the whole snapshot from as_of. This
    exercises the sink's snapshot path (arrangement build, batch emission) rather
    than the steady-state streaming path that IcebergSink measures.
    """

    FIXED_SCALE = True

    def __init__(
        self, scale: float, mz_version: MzVersion, default_size: int, seed: int
    ) -> None:
        super().__init__(scale, mz_version, default_size, seed)
        self._run_counter = 0
        self._invocation_id = uuid.uuid4()
        self._current_table_name: str | None = None

    @classmethod
    def can_run(cls, version: MzVersion) -> bool:
        return version > MzVersion.create(26, 9, 0)

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 0, 0)

    def init(self) -> Action:
        # Set up connections, a dedicated sink cluster, and a source table
        # pre-populated with the records the sink will snapshot on each
        # iteration. Population happens once — `benchmark()` only measures sink
        # creation + snapshot emission.
        return TdAction(f"""
> CREATE SECRET iceberg_secret AS '${{arg.s3-access-key}}';

> CREATE CONNECTION aws_conn TO AWS (
    ACCESS KEY ID = 'tduser',
    SECRET ACCESS KEY = SECRET iceberg_secret,
    ENDPOINT = '${{arg.aws-iceberg-endpoint}}',
    REGION = 'us-east-1'
  );

> CREATE CONNECTION polaris_conn TO ICEBERG CATALOG (
    CATALOG TYPE = 'REST',
    URL = 'http://polaris:8181/api/catalog',
    CREDENTIAL = 'root:root',
    WAREHOUSE = 'default_catalog',
    SCOPE = 'PRINCIPAL_ROLE:ALL'
  );

> DROP CLUSTER IF EXISTS sink_cluster CASCADE

> CREATE CLUSTER sink_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> DROP TABLE IF EXISTS snapshot_source_tbl CASCADE

> CREATE TABLE snapshot_source_tbl (pk BIGINT, data BIGINT);

> INSERT INTO snapshot_source_tbl SELECT x, x * 2 FROM generate_series(1, {self.n()}) AS x;

> SELECT COUNT(*) FROM snapshot_source_tbl;
{self.n()}
""")

    def before(self) -> Action:
        # Use a unique Iceberg table name per run so that each snapshot writes
        # to a fresh destination — no catalog conflicts, no lingering state
        # from previous iterations.
        self._run_counter += 1
        version_str = f"v{self._mz_version.major}_{self._mz_version.minor}_{self._mz_version.patch}"
        self._current_table_name = f"snapshot_${{testdrive.seed}}_{self._invocation_id}_{version_str}_{self._run_counter}"
        return TdAction("""
> DROP SINK IF EXISTS iceberg_sink;
""")

    def benchmark(self) -> MeasurementSource:
        # Measure creation of a fresh sink and completion of its snapshot emission.
        # Total rows the sink must emit = n (pre-populated at init()).
        table_name = self._current_table_name
        n = self.n()
        return Td(f"""
> SELECT 1;
  /* A */
1

> CREATE SINK iceberg_sink
  IN CLUSTER sink_cluster
  FROM snapshot_source_tbl
  INTO ICEBERG CATALOG CONNECTION polaris_conn (
    NAMESPACE 'default_namespace',
    TABLE '{table_name}'
  )
  USING AWS CONNECTION aws_conn
  KEY (pk) NOT ENFORCED
  MODE UPSERT
  WITH (COMMIT INTERVAL '1s');

> SELECT messages_committed >= {n}
  FROM mz_internal.mz_sink_statistics
  JOIN mz_sinks ON mz_sink_statistics.id = mz_sinks.id
  WHERE mz_sinks.name = 'iceberg_sink';
  /* B */
true

$ duckdb-execute name=iceberg
CREATE SECRET s3_secret (TYPE S3, KEY_ID '${{arg.s3-access-user}}', SECRET '${{arg.s3-access-key}}', ENDPOINT '${{arg.aws-iceberg-endpoint}}', URL_STYLE 'path', USE_SSL false, REGION 'minio');
SET unsafe_enable_version_guessing = true;

$ duckdb-query name=iceberg
SELECT COUNT(*) FROM iceberg_scan('s3://test-bucket/default_namespace/{table_name}')
{n}
""")


class ManyKafkaSourcesOnSameCluster(Scenario):
    """Measure the time it takes to ingest data from many Kafka sources"""

    # Runs ~2 hours with 300 sources
    SCALE = 1.4  # 25 sources
    FIXED_SCALE = True
    # clusterd memory keeps growing and is only lazily collected, so not useful
    RELATIVE_THRESHOLD: dict[MeasurementType, float] = {
        **Scenario.RELATIVE_THRESHOLD,
        MeasurementType.MEMORY_CLUSTERD: 100.0,
    }

    COUNT_SOURCE_ENTRIES = 100000

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 2, 0)

    def shared(self) -> Action:
        create_topics = "\n".join(f"""
$ kafka-create-topic topic=many-kafka-sources-{i}

$ kafka-ingest format=avro topic=many-kafka-sources-{i} schema=${{schema}} repeat={self.COUNT_SOURCE_ENTRIES}
{{"f2": ${{kafka-ingest.iteration}}}}
""" for i in range(0, self.n()))

        return TdAction(self.schema() + create_topics)

    def init(self) -> Action:
        return TdAction(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET max_sources = {self.n() * 4};
ALTER SYSTEM SET max_tables = {self.n() * 4};

> DROP OWNED BY materialize CASCADE;

> CREATE CONNECTION IF NOT EXISTS s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS s1_csr_conn
  FOR CONFLUENT SCHEMA REGISTRY
  URL '${{testdrive.schema-registry-url}}';

> DROP CLUSTER IF EXISTS kafka_source_cluster CASCADE;
> CREATE CLUSTER kafka_source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;
""")

    def benchmark(self) -> BenchmarkingSequence:
        drop_sources = "\n".join(f"""
> DROP SOURCE IF EXISTS kafka_source{i} CASCADE;
""" for i in range(0, self.n()))

        create_sources = "\n".join(f"""
> CREATE SOURCE kafka_source{i}
  IN CLUSTER kafka_source_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-many-kafka-sources-{i}-${{testdrive.seed}}');

> CREATE TABLE kafka_source{i}_tbl FROM SOURCE kafka_source{i} (REFERENCE "testdrive-many-kafka-sources-{i}-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION s1_csr_conn
  ENVELOPE NONE;
""" for i in range(0, self.n()))

        check_sources = "\n".join(
            f"> SELECT COUNT(*) = {self.COUNT_SOURCE_ENTRIES} FROM kafka_source{i}_tbl;\ntrue"
            for i in range(0, self.n())
        )

        return [
            Td(self.schema() + f"""
{drop_sources}

> SELECT 1;
  /* A */
1

{create_sources}
{check_sources}

> SELECT 1;
  /* B */
1
"""),
        ]


class PgCdc(Scenario):
    pass


class PgCdcInitialLoad(PgCdc):
    """Measure the time it takes to read 2M existing records from Postgres
    when creating a materialized source"""

    def shared(self) -> Action:
        return TdAction(f"""
$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;

DROP PUBLICATION IF EXISTS mz_source;
CREATE PUBLICATION mz_source FOR ALL TABLES;

CREATE TABLE pk_table (pk BIGINT PRIMARY KEY, f2 BIGINT);
INSERT INTO pk_table SELECT x, x*2 FROM generate_series(1, {2 * self.n()}) as x;
ALTER TABLE pk_table REPLICA IDENTITY FULL;
-- Ensure pg_class.relpages is up to date so that Materialize's ctid-based
-- parallel snapshot uses all workers from the first iteration. Without this,
-- relpages stays at 0 until Postgres autovacuum/autoanalyze runs, causing
-- the first several iterations to use a single worker and appear slower.
ANALYZE pk_table;
""")

    def before(self) -> Action:
        return TdAction("""
> DROP SOURCE IF EXISTS mz_source_pgcdc CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE
            """)

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> CREATE SECRET IF NOT EXISTS pgpass AS 'postgres'

> CREATE CONNECTION IF NOT EXISTS pg_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE mz_source_pgcdc
  IN CLUSTER source_cluster
  FROM POSTGRES CONNECTION pg_conn (PUBLICATION 'mz_source');

> CREATE TABLE pk_table FROM SOURCE mz_source_pgcdc (REFERENCE pk_table);
  /* A */

> SELECT count(*) FROM pk_table
  /* B */
{2 * self.n()}
            """)


class PgCdcStreaming(PgCdc):
    """Measure the time it takes to ingest records from Postgres post-snapshot"""

    SCALE = 5

    def shared(self) -> Action:
        return TdAction("""
$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;

DROP PUBLICATION IF EXISTS p1;
CREATE PUBLICATION p1 FOR ALL TABLES;
""")

    def before(self) -> Action:
        return TdAction(f"""
> DROP SOURCE IF EXISTS s1 CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE;

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (pk SERIAL PRIMARY KEY, f2 BIGINT);
ALTER TABLE t1 REPLICA IDENTITY FULL;

> CREATE SECRET IF NOT EXISTS pgpass AS 'postgres'

> CREATE CONNECTION IF NOT EXISTS pg_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM POSTGRES CONNECTION pg_conn (PUBLICATION 'p1');

> CREATE TABLE t1 FROM SOURCE s1 (REFERENCE t1);
            """)

    def benchmark(self) -> MeasurementSource:
        insertions = "\n".join(
            [
                f"INSERT INTO t1 (f2) SELECT x FROM generate_series(1, {self.n()/1000}) as x;\nCOMMIT;"
                for i in range(0, 1000)
            ]
        )

        return Td(f"""
> SELECT 1;
  /* A */
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
{insertions}

> SELECT count(*) FROM t1
  /* B */
{self.n()}
            """)


class MySqlCdc(Scenario):
    pass


class MySqlInitialLoad(MySqlCdc):
    """Measure the time it takes to read 1M existing records from MySQL
    when creating a materialized source"""

    FIXED_SCALE = True  # TODO: Remove when database-issues#7556 is fixed

    def shared(self) -> Action:
        return TdAction(f"""
$ mysql-connect name=mysql url=mysql://root@mysql password=${{arg.mysql-root-password}}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;

SET @i:=0;
CREATE TABLE pk_table (pk BIGINT PRIMARY KEY, f2 BIGINT);
INSERT INTO pk_table SELECT @i:=@i+1, @i*@i FROM mysql.time_zone t1, mysql.time_zone t2 LIMIT {self.n()};
""")

    def before(self) -> Action:
        return TdAction("""
> DROP SOURCE IF EXISTS mz_source_mysqlcdc CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE
            """)

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> CREATE SECRET IF NOT EXISTS mysqlpass AS '${{arg.mysql-root-password}}'
> CREATE CONNECTION IF NOT EXISTS mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE mz_source_mysqlcdc
  IN CLUSTER source_cluster
  FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE pk_table FROM SOURCE mz_source_mysqlcdc (REFERENCE public.pk_table);
  /* A */

> SELECT count(*) FROM pk_table
  /* B */
{self.n()}
            """)


class MySqlInitialLoadMultiWorkerSampled(MySqlCdc):
    """Measure an 8-worker snapshot across 20 tables with a single-column
    non-integer primary key (a CHAR(26) ULID-like key)."""

    # Cap scale so each per-table load fits one mysql.time_zone self-join
    # (~3M rows), so a single INSERT per table suffices.
    MAX_SCALE = 6

    # Number of tables to snapshot. Their row counts sum to n() (spread across the
    # tables, not n() each) so total snapshot volume stays at n().
    TABLES = 20

    def rows_per_table(self) -> list[int]:
        """Per-table row counts, one entry per table, summing to exactly n().
        Any remainder from an uneven split lands in the last table."""
        base = self.n() // self.TABLES
        counts = [base] * self.TABLES
        counts[-1] += self.n() - base * self.TABLES
        return counts

    def shared(self) -> Action:
        row_values = "LPAD(CONV(@i := @i + 1, 10, 36), 26, '0'), @i"
        row_counts = self.rows_per_table()
        table_blocks = []
        for i in range(self.TABLES):
            table = f"pk_table{i + 1}"
            table_blocks.append(
                f"CREATE TABLE {table} (pk CHAR(26) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY, f2 BIGINT);\n"
                f"SET @i := 0;\n"
                f"INSERT INTO {table} SELECT {row_values} "
                f"FROM mysql.time_zone t1, mysql.time_zone t2 LIMIT {row_counts[i]};"
            )
        load = "\n".join(table_blocks)
        return TdAction(f"""
$ mysql-connect name=mysql url=mysql://root@mysql password=${{arg.mysql-root-password}}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;

{load}
""")

    def before(self) -> Action:
        return TdAction("""
> DROP SOURCE IF EXISTS mz_source_mysqlcdc CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE
            """)

    def benchmark(self) -> MeasurementSource:
        # The first CREATE TABLE carries the /* A */ start marker and the last
        # count carries /* B */, so the measured window spans creating every
        # subsource and hydrating all the tables' snapshots.
        creates = []
        for i in range(self.TABLES):
            table = f"pk_table{i + 1}"
            stmt = (
                f"> CREATE TABLE {table} FROM SOURCE mz_source_mysqlcdc "
                f"(REFERENCE public.{table});"
            )
            if i == 0:
                stmt += "\n  /* A */"
            creates.append(stmt)
        row_counts = self.rows_per_table()
        counts = []
        for i in range(self.TABLES):
            table = f"pk_table{i + 1}"
            marker = "  /* B */\n" if i == self.TABLES - 1 else ""
            counts.append(f"> SELECT count(*) FROM {table}\n{marker}{row_counts[i]}")
        create_stmts = "\n".join(creates)
        count_stmts = "\n".join(counts)
        return Td(f"""
> CREATE SECRET IF NOT EXISTS mysqlpass AS '${{arg.mysql-root-password}}'
> CREATE CONNECTION IF NOT EXISTS mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale=1,workers=8', REPLICATION FACTOR 1;

> CREATE SOURCE mz_source_mysqlcdc
  IN CLUSTER source_cluster
  FROM MYSQL CONNECTION mysql_conn;

{create_stmts}

{count_stmts}
            """)


class MySqlInitialLoadMultiWorkerSingleTable(MySqlCdc):
    """Measure an 8-worker snapshot of a single table of n() rows with a
    single-column non-integer primary key (a CHAR(26) ULID-like key). The
    single-table companion to MySqlInitialLoadMultiWorkerSampled."""

    # Cap scale so the load fits one mysql.time_zone self-join (~3M rows), so a
    # single INSERT suffices.
    MAX_SCALE = 6

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 1, 0)

    def shared(self) -> Action:
        # The PK is a CHAR(26) holding the base-36 sequence value, left-padded to a
        # fixed width so the keys sort lexicographically.
        return TdAction(f"""
$ mysql-connect name=mysql url=mysql://root@mysql password=${{arg.mysql-root-password}}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;

CREATE TABLE pk_table (pk CHAR(26) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin PRIMARY KEY, f2 BIGINT);
SET @i := 0;
INSERT INTO pk_table SELECT LPAD(CONV(@i := @i + 1, 10, 36), 26, '0'), @i FROM mysql.time_zone t1, mysql.time_zone t2 LIMIT {self.n()};
""")

    def before(self) -> Action:
        return TdAction("""
> DROP SOURCE IF EXISTS mz_source_mysqlcdc CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE
            """)

    def benchmark(self) -> MeasurementSource:
        # Once the read timestamp reaches the batch upper, persist can answer
        # count(*) from metadata. Also count the nullable f2 column so each
        # iteration loads the snapshot into clusterd's blob cache.
        return Td(f"""
> CREATE SECRET IF NOT EXISTS mysqlpass AS '${{arg.mysql-root-password}}'
> CREATE CONNECTION IF NOT EXISTS mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale=1,workers=8', REPLICATION FACTOR 1;

> CREATE SOURCE mz_source_mysqlcdc
  IN CLUSTER source_cluster
  FROM MYSQL CONNECTION mysql_conn;
> CREATE TABLE pk_table FROM SOURCE mz_source_mysqlcdc (REFERENCE public.pk_table);
  /* A */

> SELECT count(*), count(f2) FROM pk_table
  /* B */
{self.n()} {self.n()}
            """)


class MySqlStreaming(MySqlCdc):
    """Measure the time it takes to ingest records from MySQL post-snapshot"""

    SCALE = 5

    def shared(self) -> Action:
        return TdAction("""
$ mysql-connect name=mysql url=mysql://root@mysql password=${arg.mysql-root-password}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
""")

    def before(self) -> Action:
        return TdAction(f"""
> DROP SOURCE IF EXISTS s1 CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE;

$ mysql-connect name=mysql url=mysql://root@mysql password=${{arg.mysql-root-password}}

$ mysql-execute name=mysql
DROP DATABASE IF EXISTS public;
CREATE DATABASE public;
USE public;
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (pk SERIAL PRIMARY KEY, f2 BIGINT);

> CREATE SECRET IF NOT EXISTS mysqlpass AS '${{arg.mysql-root-password}}'
> CREATE CONNECTION IF NOT EXISTS mysql_conn TO MYSQL (
    HOST mysql,
    USER root,
    PASSWORD SECRET mysqlpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM MYSQL CONNECTION mysql_conn;

> CREATE TABLE t1 FROM SOURCE s1 (REFERENCE public.t1);
            """)

    def benchmark(self) -> MeasurementSource:
        insertions = "\n".join([dedent(f"""
                    SET @i:=0;
                    INSERT INTO t1 (f2) SELECT @i:=@i+1 FROM mysql.time_zone t1, mysql.time_zone t2 LIMIT {round(self.n()/1000)};
                    COMMIT;
                    """) for i in range(0, 1000)])

        return Td(f"""
> SELECT 1;
  /* A */
1

$ mysql-connect name=mysql url=mysql://root@mysql password=${{arg.mysql-root-password}}

$ mysql-execute name=mysql
USE public;
{insertions}

> SELECT count(*) FROM t1
  /* B */
{self.n()}
            """)


class SqlServerCdc(Scenario):
    pass


class SqlServerInitialLoad(SqlServerCdc):
    """Measure the time it takes to read 1M existing records from SQL Server
    when creating a materialized source"""

    FIXED_SCALE = True  # TODO: Remove when database-issues#7556 is fixed
    # clusterd memory keeps growing and is only lazily collected, so not useful
    RELATIVE_THRESHOLD: dict[MeasurementType, float] = {
        **Scenario.RELATIVE_THRESHOLD,
        MeasurementType.MEMORY_CLUSTERD: 100.0,
    }

    def shared(self) -> Action:
        return TdAction(f"""
$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

$ sql-server-execute name=sql-server
USE test;
IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = 'dbo_pk_table') BEGIN EXEC sys.sp_cdc_disable_table @source_schema = 'dbo', @source_name = 'pk_table', @capture_instance = 'dbo_pk_table'; END
DROP TABLE IF EXISTS pk_table;
CREATE TABLE pk_table (pk BIGINT PRIMARY KEY, f2 BIGINT);
EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 'pk_table', @role_name = 'SA', @supports_net_changes = 0;

WITH Numbers AS (SELECT TOP (1000000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM master.dbo.spt_values t1 CROSS JOIN master.dbo.spt_values t2) INSERT INTO pk_table (pk, f2) SELECT n, CAST(n AS bigint) * n FROM Numbers;
""")

    def before(self) -> Action:
        return TdAction("""
> DROP SOURCE IF EXISTS mz_source_sqlservercdc CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE
            """)

    def benchmark(self) -> MeasurementSource:
        return Td(f"""
> CREATE SECRET IF NOT EXISTS sqlserverpass AS '${{arg.sql-server-sa-password}}'
> CREATE CONNECTION IF NOT EXISTS sql_server_conn TO SQL SERVER (
    HOST 'sql-server',
    DATABASE test,
    USER {SqlServer.DEFAULT_USER},
    PASSWORD SECRET sqlserverpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE mz_source_sqlservercdc
  IN CLUSTER source_cluster
  FROM SQL SERVER CONNECTION sql_server_conn;
> CREATE TABLE pk_table FROM SOURCE mz_source_sqlservercdc (REFERENCE pk_table);
  /* A */

> SELECT count(*) FROM pk_table
  /* B */
{self.n()}
            """)


class SqlServerStreaming(SqlServerCdc):
    """Measure the time it takes to ingest records from SQL Server post-snapshot"""

    SCALE = 5

    def shared(self) -> Action:
        return TdAction(f"""
$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

$ sql-server-execute name=sql-server
USE test;
""")

    def before(self) -> Action:
        return TdAction(f"""
> DROP SOURCE IF EXISTS s1 CASCADE;
> DROP CLUSTER IF EXISTS source_cluster CASCADE;

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

$ sql-server-execute name=sql-server
USE test;
IF EXISTS (SELECT 1 FROM cdc.change_tables WHERE capture_instance = 'dbo_t1') BEGIN EXEC sys.sp_cdc_disable_table @source_schema = 'dbo', @source_name = 't1', @capture_instance = 'dbo_t1'; END
DROP TABLE IF EXISTS t1;
CREATE TABLE t1 (pk BIGINT IDENTITY(1,1) PRIMARY KEY, f2 BIGINT);
EXEC sys.sp_cdc_enable_table @source_schema = 'dbo', @source_name = 't1', @role_name = 'SA', @supports_net_changes = 0;

> CREATE SECRET IF NOT EXISTS sqlserverpass AS '${{arg.sql-server-sa-password}}'
> CREATE CONNECTION IF NOT EXISTS sql_server_conn TO SQL SERVER (
    HOST 'sql-server',
    DATABASE test,
    USER {SqlServer.DEFAULT_USER},
    PASSWORD SECRET sqlserverpass
  )

> CREATE CLUSTER source_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE s1
  IN CLUSTER source_cluster
  FROM SQL SERVER CONNECTION sql_server_conn;

> CREATE TABLE t1 FROM SOURCE s1 (REFERENCE t1);
            """)

    def benchmark(self) -> MeasurementSource:
        insertions = "\n".join(
            [
                f"INSERT INTO t1 (f2) SELECT TOP ({round(self.n()/1000)}) n FROM (SELECT ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS n FROM sys.objects AS o1 CROSS JOIN sys.objects AS o2) AS numbers;"
                for i in range(0, 1000)
            ]
        )

        return Td(f"""
> SELECT 1;
  /* A */
1

$ sql-server-connect name=sql-server
server=tcp:sql-server,1433;IntegratedSecurity=true;TrustServerCertificate=true;User ID={SqlServer.DEFAULT_USER};Password={SqlServer.DEFAULT_SA_PASSWORD}

$ sql-server-execute name=sql-server
USE test;
{insertions}

> SELECT count(*) FROM t1
  /* B */
{self.n()}
            """)


class Coordinator(Scenario):
    """Feature benchmarks pertaining to the coordinator."""


class QueryLatency(Coordinator):
    SCALE = 3
    """Measure the time it takes to run SELECT 1 queries"""

    def benchmark(self) -> MeasurementSource:
        selects = "\n".join("> SELECT 1\n1\n" for i in range(0, self.n()))

        return Td(f"""
> SET auto_route_introspection_queries TO false

> BEGIN

> SELECT 1;
  /* A */
1

{selects}

> SELECT 1;
  /* B */
1
""")


class ConnectionLatency(Coordinator):
    """Measure the time it takes to establish connections to Mz"""

    SCALE = 2  # Many connections * many measurements = TCP port exhaustion

    def benchmark(self) -> MeasurementSource:
        connections = "\n".join("""
$ postgres-execute connection=postgres://materialize:materialize@${testdrive.materialize-sql-addr}
SELECT 1;
""" for i in range(0, 2 * self.n()))

        return Td(f"""
> SET auto_route_introspection_queries TO false

> BEGIN

> SELECT 1;
  /* A */
1

{connections}

> SELECT 1;
  /* B */
1
""")


class Startup(Scenario):
    pass


class StartupEmpty(Startup):
    """Measure the time it takes to restart an empty Mz instance."""

    def benchmark(self) -> BenchmarkingSequence:
        return [
            Lambda(lambda e: e.RestartMzClusterd()),
            Td("""
> SELECT 1;
  /* B */
1
"""),
        ]


class StartupLoaded(Scenario):
    """Measure the time it takes to restart a populated Mz instance and have all the dataflows be ready to return something"""

    SCALE = 1  # 10 objects of each kind
    # Can not scale to 100s of objects
    MAX_SCALE = 1.5
    # The measured span is only ~0.5-1.5s and starts when `docker compose up`
    # observes the restarted containers healthy, on a 1s healthcheck interval.
    # That start-anchor jitter plus docker exec overhead makes the per-cycle
    # minimum swing by 30%+ for identical binaries, so a 10% wallclock
    # threshold mostly detects noise (nightly 17404).
    RELATIVE_THRESHOLD: dict[MeasurementType, float] = {
        **Scenario.RELATIVE_THRESHOLD,
        MeasurementType.WALLCLOCK: 0.30,
    }

    def shared(self) -> Action:
        return TdAction(self.schema() + """
$ kafka-create-topic topic=startup-time

$ kafka-ingest format=avro topic=startup-time schema=${schema} repeat=1
{"f2": 1}
""")

    def init(self) -> Action:
        create_tables = "\n".join(
            f"> CREATE TABLE t{i} (f1 INTEGER);\n> INSERT INTO t{i} DEFAULT VALUES;"
            for i in range(0, self.n())
        )
        create_sources = "\n".join(f"""
> DROP CLUSTER IF EXISTS source{i}_cluster CASCADE;
> CREATE CLUSTER source{i}_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;

> CREATE SOURCE source{i}
  IN CLUSTER source{i}_cluster
  FROM KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-startup-time-${{testdrive.seed}}')

> CREATE TABLE source{i}_tbl FROM SOURCE source{i} (REFERENCE "testdrive-startup-time-${{testdrive.seed}}")
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION s1_csr_conn
  ENVELOPE NONE
""" for i in range(0, self.n()))
        join = " ".join(
            f"LEFT JOIN source{i}_tbl USING (f2)"
            for i in range(1, (ceil(self.scale())))
        )

        create_views = "\n".join(
            f"> CREATE MATERIALIZED VIEW v{i} AS SELECT * FROM source{i}_tbl AS s {join} LIMIT {i+1}"
            for i in range(0, self.n())
        )

        create_sinks = "\n".join(f"""
> DROP CLUSTER IF EXISTS sink{i}_cluster;
> CREATE CLUSTER sink{i}_cluster SIZE 'scale={self._default_size},workers=1', REPLICATION FACTOR 1;
> CREATE SINK sink{i}
  IN CLUSTER sink{i}_cluster
  FROM source{i}_tbl
  INTO KAFKA CONNECTION s1_kafka_conn (TOPIC 'testdrive-sink-output-${{testdrive.seed}}')
  KEY (f2)
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION s1_csr_conn
  ENVELOPE DEBEZIUM
""" for i in range(0, self.n()))

        return TdAction(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET max_objects_per_schema = {self.n() * 10};
ALTER SYSTEM SET max_materialized_views = {self.n() * 2};
ALTER SYSTEM SET max_sources = {self.n() * 2};
ALTER SYSTEM SET max_sinks = {self.n() * 2};
ALTER SYSTEM SET max_tables = {self.n() * 2};
ALTER SYSTEM SET max_clusters = {self.n() * 6};

> DROP OWNED BY materialize CASCADE;

> CREATE CONNECTION IF NOT EXISTS s1_kafka_conn TO KAFKA (BROKER '${{testdrive.kafka-addr}}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION IF NOT EXISTS s1_csr_conn
  FOR CONFLUENT SCHEMA REGISTRY
  URL '${{testdrive.schema-registry-url}}';

{create_tables}
{create_sources}
{create_views}
{create_sinks}
""")

    def benchmark(self) -> BenchmarkingSequence:
        check_tables = "\n".join(
            f"> SELECT COUNT(*) >= 0 FROM t{i}\ntrue" for i in range(0, self.n())
        )
        check_sources = "\n".join(
            f"> SELECT COUNT(*) > 0 FROM source{i}\ntrue" for i in range(0, self.n())
        )
        check_views = "\n".join(
            f"> SELECT COUNT(*) > 0 FROM v{i}\ntrue" for i in range(0, self.n())
        )

        return [
            Lambda(lambda e: e.RestartMzClusterd()),
            Td(f"""
{check_views}
{check_sources}
{check_tables}
> SELECT 1;
  /* B */
1
"""),
        ]


class StartupTpch(Scenario):
    """Measure the time it takes to restart a Mz instance populated with TPC-H and have all the dataflows be ready to return something"""

    # Runs ~3 hours with SCALE = 1.2
    SCALE = 0.1  # 1 object of each kind

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 1, 0)

    def init(self) -> Action:
        # We need to massage the SQL statements so that Testdrive doesn't get confused.
        comment = re.compile(r"--.*?\n", re.IGNORECASE)
        newline = re.compile(r"\n", re.IGNORECASE)

        create_tables = "\n".join(
            f"""
> {newline.sub(" ", comment.sub("", ddl))}
"""
            for ddl in materialize.optbench.sql.parse_from_file(
                Path("misc/python/materialize/optbench/schema/tpch.sql")
            )
        )

        queries = [
            newline.sub(" ", comment.sub("", query))
            for query in materialize.optbench.sql.parse_from_file(
                Path("misc/python/materialize/optbench/workload/tpch.sql")
            )
        ]

        create_views = "\n".join(f"""
> CREATE VIEW v_{q}_{i} AS {query}
""" for q, query in enumerate(queries) for i in range(0, self.n()))

        create_indexes = "\n".join(f"""
> CREATE DEFAULT INDEX ON v_{q}_{i};
""" for q in range(0, len(queries)) for i in range(0, self.n()))

        create_materialized_views = "\n".join(f"""
> CREATE MATERIALIZED VIEW mv_{q}_{i} AS {query}
""" for q, query in enumerate(queries) for i in range(0, self.n()))

        return TdAction(f"""
$ postgres-execute connection=mz_system
ALTER SYSTEM SET max_objects_per_schema = {self.n() * 100};
ALTER SYSTEM SET max_materialized_views = {self.n() * 100};
ALTER SYSTEM SET max_tables = {self.n() * 100};

> DROP OWNED BY materialize CASCADE;

{create_tables}
{create_views}
{create_indexes}
{create_materialized_views}
""")

    def benchmark(self) -> BenchmarkingSequence:
        num_queries = len(
            materialize.optbench.sql.parse_from_file(
                Path("misc/python/materialize/optbench/workload/tpch.sql")
            )
        )
        check_views = "\n".join(
            f"> SELECT COUNT(*) >= 0 FROM v_{q}_{i}\ntrue"
            for q in range(0, num_queries)
            for i in range(0, self.n())
        )
        check_materialized_views = "\n".join(
            f"> SELECT COUNT(*) >= 0 FROM mv_{q}_{i}\ntrue"
            for q in range(0, num_queries)
            for i in range(0, self.n())
        )

        return [
            Lambda(lambda e: e.RestartMzClusterd()),
            Td(f"""
{check_materialized_views}
{check_views}
> SELECT 1;
  /* B */
1
"""),
        ]


class HydrateIndex(Scenario):
    """Measure the time it takes for an index to hydrate when a cluster comes online."""

    SCALE = 5

    def init(self) -> list[Action]:
        return [
            self.table_ten(),
            TdAction("""
> CREATE CLUSTER idx_cluster SIZE 'scale=1,workers=16', REPLICATION FACTOR 1
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        sql = f"""
> DROP TABLE IF EXISTS t1 CASCADE
> CREATE TABLE t1 (f1 INTEGER, f2 INTEGER)
> ALTER CLUSTER idx_cluster SET (REPLICATION FACTOR 0)
> CREATE INDEX i1 IN CLUSTER idx_cluster ON t1(f1)
> INSERT INTO t1 (f1) SELECT {self.unique_values()} FROM {self.join()}
> UPDATE t1 SET f1 = f1 + 100000
> UPDATE t1 SET f1 = f1 + 1000000
> UPDATE t1 SET f1 = f1 + 10000000
> UPDATE t1 SET f1 = f1 + 100000000
> UPDATE t1 SET f1 = f1 + 1000000000
> SELECT 1
  /* A */
1
> ALTER CLUSTER idx_cluster SET (REPLICATION FACTOR 1)
> SET CLUSTER = idx_cluster
?[version>=13500] EXPLAIN OPTIMIZED PLAN AS VERBOSE TEXT FOR SELECT COUNT(*) FROM t1
Explained Query:
  With
    cte l0 =
      Reduce aggregates=[count(*)] // {{ arity: 1 }}
        Project () // {{ arity: 0 }}
          ReadIndex on=t1 i1=[*** full scan ***] // {{ arity: 2 }}
  Return // {{ arity: 1 }}
    Union // {{ arity: 1 }}
      Get l0 // {{ arity: 1 }}
      Map (0) // {{ arity: 1 }}
        Union // {{ arity: 0 }}
          Negate // {{ arity: 0 }}
            Project () // {{ arity: 0 }}
              Get l0 // {{ arity: 1 }}
          Constant // {{ arity: 0 }}
            - ()

Used Indexes:
  - materialize.public.i1 (*** full scan ***)

Target cluster: idx_cluster

?[version<13500] EXPLAIN OPTIMIZED PLAN FOR SELECT COUNT(*) FROM t1
Explained Query:
  With
    cte l0 =
      Reduce aggregates=[count(*)] // {{ arity: 1 }}
        Project () // {{ arity: 0 }}
          ReadIndex on=t1 i1=[*** full scan ***] // {{ arity: 2 }}
  Return // {{ arity: 1 }}
    Union // {{ arity: 1 }}
      Get l0 // {{ arity: 1 }}
      Map (0) // {{ arity: 1 }}
        Union // {{ arity: 0 }}
          Negate // {{ arity: 0 }}
            Project () // {{ arity: 0 }}
              Get l0 // {{ arity: 1 }}
          Constant // {{ arity: 0 }}
            - ()

Used Indexes:
  - materialize.public.i1 (*** full scan ***)

Target cluster: idx_cluster

> SELECT COUNT(*) FROM t1
  /* B */
{self._n}
> SET CLUSTER = default
"""

        return Td(sql)


def remove_target_cluster_from_explain(sql: str) -> str:
    return re.sub(r"\n\s*Target cluster: \w+\n", "", sql)


class SwapSchema(Scenario):
    SCALE = 2
    FIXED_SCALE = True

    def init(self) -> list[Action]:
        blue_views_on_table = "\n".join(
            f"> CREATE VIEW blue.v{i} AS SELECT * FROM blue.t1;"
            for i in range(0, self.n())
        )

        green_views_on_table = "\n".join(
            f"> CREATE VIEW green.v{i} AS SELECT * FROM green.t1;"
            for i in range(0, self.n())
        )

        noise_views_on_blue_view = "\n".join(
            f"> CREATE VIEW noise.v{i} AS SELECT * FROM blue.v0;"
            for i in range(0, self.n())
        )

        noise_views_on_noise_view = "\n".join(
            f"> CREATE VIEW noise.extra_v{i} AS SELECT * FROM noise.v0;"
            for i in range(0, self.n())
        )

        return [
            TdAction(f"""
> CREATE SCHEMA blue;
> CREATE SCHEMA green;
> CREATE SCHEMA noise;

> CREATE TABLE blue.t1 (a int, b text);
> CREATE TABLE green.t1 (a int, b text);

{blue_views_on_table}
{green_views_on_table}
{noise_views_on_blue_view}
{noise_views_on_noise_view}
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(dedent("""
                > SELECT 1;
                  /* A */
                1

                > ALTER SCHEMA blue SWAP WITH green;

                > SELECT 1;
                  /* B */
                1
                """))


class DdlTransactionBatch(Coordinator):
    """Measure the time it takes to execute a batch of DDL statements in a single transaction.

    This catches O(n^2) regressions in the DDL transaction dry-run path
    (catalog_transact_with_ddl_transaction / transact_incremental_dry_run).
    With the incremental optimization, per-statement cost is O(1) and total is O(n).
    Without it, each statement replays all prior ops, making total cost O(n^2).
    """

    SCALE = 2.477  # ~300 renames in one transaction
    FIXED_SCALE = True

    def init(self) -> list[Action]:
        creates = "\n".join(
            f"> CREATE TABLE ddl_batch_t{i} (x INT);" for i in range(self.n())
        )
        return [TdAction(f"""
$ postgres-execute connection=postgres://mz_system:materialize@${{testdrive.materialize-internal-sql-addr}}
ALTER SYSTEM SET max_tables = {self.n() + 200};

{creates}
""")]

    def benchmark(self) -> MeasurementSource:
        renames_forward = "\n".join(
            f"> ALTER TABLE ddl_batch_t{i} RENAME TO ddl_batch_t{i}_tmp;"
            for i in range(self.n())
        )
        renames_back = "\n".join(
            f"> ALTER TABLE ddl_batch_t{i}_tmp RENAME TO ddl_batch_t{i};"
            for i in range(self.n())
        )

        return Td(f"""
> SELECT 1;
  /* A */
1

> BEGIN;

{renames_forward}

> COMMIT;

> BEGIN;

{renames_back}

> COMMIT;

> SELECT 1;
  /* B */
1
""")


class ReplicaExpiration(Scenario):
    # Causes "tried to kill container, but did not receive an exit event" errors when killing container afterwards
    SCALE = 5
    # Too slow with larger scale
    FIXED_SCALE = True

    def version(self) -> ScenarioVersion:
        return ScenarioVersion.create(1, 1, 0)

    def init(self) -> list[Action]:
        return [
            TdAction("""
> CREATE TABLE events_scale (
    scale INT NOT NULL,
    event_ts TIMESTAMP NOT NULL
  );
> CREATE VIEW events AS
    SELECT concat('somelongstringthatdoesntmattermuchatallbutrequiresmemorytostoreXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX', x::text) AS content, (SELECT event_ts FROM events_scale LIMIT 1) AS event_ts FROM generate_series(1, (SELECT scale FROM events_scale LIMIT 1)) x;

> CREATE MATERIALIZED VIEW last_30_days AS
  SELECT event_ts, content
  FROM events
  WHERE mz_now() <= event_ts + INTERVAL '30 days';

> CREATE DEFAULT INDEX ON last_30_days
"""),
        ]

    def benchmark(self) -> MeasurementSource:
        return Td(dedent(f"""
                > DELETE FROM events_scale;

                > SELECT COUNT(*) FROM last_30_days
                0

                > SELECT 1;
                  /* A */
                1

                > INSERT INTO events_scale VALUES ({self.n()}, now());

                > SELECT COUNT(*) FROM last_30_days
                {self.n()}

                > SELECT 1;
                  /* B */
                1
                """))
