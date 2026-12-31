# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import queue
import random
import sqlite3
import threading
import time
from collections import defaultdict
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from functools import partial
from textwrap import dedent

import psycopg

from materialize.mzcompose.composition import Composition
from materialize.util import PgConnInfo

DB_FILE = "parallel-benchmark.db"


class Measurement:
    duration: float
    timestamp: float

    def __init__(self, duration: float, timestamp: float):
        self.duration = duration
        self.timestamp = timestamp

    def __str__(self) -> str:
        return f"{self.timestamp} {self.duration}"


class MeasurementsStore:
    def add(self, action: str, measurement: Measurement) -> None:
        raise NotImplementedError

    def actions(self) -> list[str]:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def get_data(
        self, action: str, start_time: float, end_time: float
    ) -> tuple[list[float], list[float]]:
        raise NotImplementedError


class MemoryStore(MeasurementsStore):
    def __init__(self):
        self.data: defaultdict[str, list[Measurement]] = defaultdict(list)

    def add(self, action: str, measurement: Measurement) -> None:
        self.data[action].append(measurement)

    def actions(self) -> list[str]:
        return list(self.data.keys())

    def close(self) -> None:
        pass

    def get_data(
        self, action: str, start_time: float, end_time: float
    ) -> tuple[list[float], list[float]]:
        times: list[float] = [x.timestamp - start_time for x in self.data[action]]
        durations: list[float] = [x.duration * 1000 for x in self.data[action]]
        return (times, durations)


class SQLiteStore(MeasurementsStore):
    def __init__(self, scenario: str):
        self.scenario = scenario
        self.lock = threading.Lock()
        self.conn = sqlite3.connect(
            DB_FILE, check_same_thread=False, isolation_level=None
        )
        cursor = self.conn.cursor()
        cursor.execute("PRAGMA journal_mode=WAL;")
        cursor.execute("PRAGMA synchronous=OFF;")
        cursor.execute("PRAGMA cache_size=-64000;")  # 64 MB
        cursor.execute("PRAGMA locking_mode=EXCLUSIVE;")
        self.conn.commit()
        cursor.execute(
            "CREATE TABLE IF NOT EXISTS measurements (scenario TEXT NOT NULL, action TEXT NOT NULL, duration FLOAT NOT NULL, timestamp FLOAT NOT NULL);"
        )
        cursor.execute("DELETE FROM measurements WHERE scenario = ?", (self.scenario,))
        cursor.close()

    def add(self, action: str, measurement: Measurement) -> None:
        with self.lock:
            cursor = self.conn.cursor()
            try:
                cursor.execute(
                    "INSERT INTO measurements VALUES (?, ?, ?, ?)",
                    (
                        self.scenario,
                        action,
                        measurement.duration * 1000,
                        measurement.timestamp,
                    ),
                )
            except Exception as e:
                print(
                    f"Caught exception {str(e)} with values: {self.scenario}, {action}, {measurement.duration}, {measurement.timestamp}"
                )
                raise
            cursor.close()

    def actions(self) -> list[str]:
        with self.lock:
            cursor = self.conn.cursor()
            cursor.execute(
                "SELECT DISTINCT action FROM measurements WHERE scenario = ?",
                (self.scenario,),
            )
            result = [row[0] for row in cursor.fetchall()]
            cursor.close()
        return result

    def close(self) -> None:
        with self.lock:
            self.conn.close()

    def get_data(
        self, action: str, start_time: float, end_time: float
    ) -> tuple[list[float], list[float]]:
        with self.lock:
            cursor = self.conn.cursor()
            cursor.execute(
                "SELECT duration, timestamp FROM measurements WHERE scenario = ? AND action = ? AND timestamp BETWEEN ? AND ?",
                (self.scenario, action, start_time, end_time),
            )
            times: list[float] = []
            durations: list[float] = []
            for row in cursor:
                durations.append(row[0])
                times.append(row[1] - start_time)
            return (times, durations)


@dataclass
class State:
    measurements: MeasurementsStore
    load_phase_duration: int | None
    periodic_dists: dict[str, int]
    load_start: float | None = None
    load_deadline: float = 0


def connect_for_benchmark(
    conn_info: PgConnInfo, setup: Sequence[str] = ()
) -> psycopg.Connection:
    """Open an autocommit connection and apply the benchmark's session setup."""
    conn = conn_info.connect()
    try:
        conn.autocommit = True
        # Auto-prepare adds a round trip to the sixth execution on each
        # connection, inflating tail latency across the pool.
        conn.prepare_threshold = None
        for statement in setup:
            with conn.cursor() as cur:
                cur.execute(statement.encode())
    except Exception:
        conn.close()
        raise
    return conn


def execute_query(cur: psycopg.Cursor, query: str) -> None:
    while True:
        try:
            cur.execute(query.encode())
            break
        except Exception as e:
            if "deadlock detected" in str(e):
                print(f"Deadlock detected, retrying: {query}")
            elif (
                "timed out before ingesting the source's visible frontier when real-time-recency query issued"
                in str(e)
            ):
                print("RTR timeout, ignoring")
                break
            else:
                raise


class Action:
    def run(self, conns: queue.Queue, state: State):
        start_time = time.monotonic()
        self._run(conns)
        duration = time.monotonic() - start_time
        state.measurements.add(str(self), Measurement(duration, start_time))

    def _run(self, conns: queue.Queue):
        raise NotImplementedError


class TdAction(Action):
    def __init__(self, td: str, c: Composition):
        self.td = dedent(td)
        self.c = c

    def _run(self, conns: queue.Queue):
        self.c.testdrive(self.td, quiet=True)

    def __str__(self) -> str:
        return "testdrive"


class StandaloneQuery(Action):
    def __init__(
        self,
        query: str,
        conn_info: PgConnInfo,
        strict_serializable: bool = True,
    ):
        self.query = query
        self.conn_info = conn_info
        self.strict_serializable = strict_serializable

    def _run(self, conns: queue.Queue):
        conn = connect_for_benchmark(self.conn_info)
        with conn.cursor() as cur:
            if not self.strict_serializable:
                cur.execute("SET TRANSACTION_ISOLATION TO 'SERIALIZABLE'")
            execute_query(cur, self.query)
        conn.close()

    def __str__(self) -> str:
        return f"{self.query} (standalone)"


class ReuseConnQuery(Action):
    def __init__(
        self,
        query: str,
        conn_info: PgConnInfo,
        strict_serializable: bool = True,
    ):
        self.query = query
        self.conn_info = conn_info
        self.strict_serializable = strict_serializable
        # An OpenLoop dispatches a single shared action instance to the worker
        # pool, so under backlog several threads can call _run concurrently.
        # psycopg forbids concurrent use of one cursor/connection, so serialize
        # access to the reused connection.
        self.lock = threading.Lock()
        self._reconnect()

    def _reconnect(self) -> None:
        self.conn = connect_for_benchmark(self.conn_info)
        self.cur = self.conn.cursor()
        self.cur.execute(
            f"SET TRANSACTION_ISOLATION TO '{'STRICT SERIALIZABLE' if self.strict_serializable else 'SERIALIZABLE'}'"
        )

    def _run(self, conns: queue.Queue):
        with self.lock:
            if self.conn.closed:
                self._reconnect()
            execute_query(self.cur, self.query)

    def __str__(self) -> str:
        return f"{self.query} (reuse connection)"


class PooledConn:
    """A connection from the pool, together with the session setup it was built
    with.

    The setup travels with the connection because `PooledQuery` reopens one that
    failed. Reopening without it would leave that connection on the server
    defaults for the rest of the run, which changes what the affected queries
    measure without changing anything visible in the output.
    """

    def __init__(self, conn_info: PgConnInfo, setup: list[str]):
        self.conn_info = conn_info
        self.setup = setup
        self.conn = connect_for_benchmark(conn_info, setup)

    def reconnect(self) -> None:
        # Built before the old one is discarded, so a failure here leaves this
        # slot holding a working connection rather than a closed one. The
        # caller returns the slot to the pool however this ends.
        conn = connect_for_benchmark(self.conn_info, self.setup)
        self.conn.close()
        self.conn = conn

    def close(self) -> None:
        self.conn.close()


class PooledQuery(Action):
    """Runs `query` on a connection from the scenario's pool.

    Takes no `PgConnInfo`: the pool is built from the scenario's connection
    info, and reconnecting a failed slot is the pool's own business.
    """

    def __init__(self, query: str):
        self.query = query

    def _run(self, conns: queue.Queue):
        pooled = conns.get()
        try:
            try:
                with pooled.conn.cursor() as cur:
                    execute_query(cur, self.query)
            except psycopg.OperationalError as e:
                print(f"Connection failed on query '{self.query}', reconnecting: {e}")
                pooled.reconnect()
                with pooled.conn.cursor() as cur:
                    execute_query(cur, self.query)
        finally:
            # Always return a slot to the pool, even if the retry also failed.
            # Otherwise repeated failures drain the pool and pooled actions
            # block forever on conns.get().
            conns.task_done()
            conns.put(pooled)

    def __str__(self) -> str:
        return f"{self.query} (pooled)"


def sleep_until(timestamp: float) -> None:
    time_to_sleep = timestamp - time.monotonic()
    if time_to_sleep > 0:
        time.sleep(time_to_sleep)


class Distribution:
    def generate(self, action_name: str, state: State) -> Iterator[None]:
        raise NotImplementedError


class Periodic(Distribution):
    """Dispatch at a fixed rate, skipping missed intervals."""

    def __init__(self, per_second: float):
        self.per_second = per_second

    def generate(self, action_name: str, state: State) -> Iterator[None]:
        per_second = state.periodic_dists.get(action_name) or self.per_second
        if per_second <= 0:
            return
        start = time.monotonic()
        tick = 0
        while (now := time.monotonic()) < state.load_deadline:
            yield
            # Keep the original cadence across small wakeup delays, but never
            # replay missed ticks in a burst after a dispatcher stall.
            tick = max(tick, int((now - start) * per_second)) + 1
            sleep_until(min(start + tick / per_second, state.load_deadline))


class Gaussian(Distribution):
    """Run the action with a sleep time between actions drawn from a Gaussian distribution"""

    def __init__(self, mean: float, stddev: float):
        self.mean = mean
        self.stddev = stddev

    def generate(self, action_name: str, state: State) -> Iterator[None]:
        while (now := time.monotonic()) < state.load_deadline:
            yield
            delay = max(0, random.gauss(self.mean, self.stddev))
            sleep_until(min(now + delay, state.load_deadline))


class PhaseAction:
    report_regressions: bool
    action: Action

    def run(self, jobs: queue.Queue, conns: queue.Queue, state: State) -> None:
        raise NotImplementedError


class OpenLoop(PhaseAction):
    def __init__(
        self, action: Action, dist: Distribution, report_regressions: bool = True
    ):
        self.action = action
        self.dist = dist
        self.report_regressions = report_regressions

    def run(self, jobs: queue.Queue, conns: queue.Queue, state: State) -> None:
        job = partial(self.action.run, conns, state)
        for _ in self.dist.generate(str(self.action), state):
            jobs.put(job)


class ClosedLoop(PhaseAction):
    def __init__(self, action: Action, report_regressions: bool = True):
        self.action = action
        self.report_regressions = report_regressions

    def run(self, jobs: queue.Queue, conns: queue.Queue, state: State) -> None:
        while time.monotonic() < state.load_deadline:
            try:
                self.action.run(conns, state)
            except Exception as e:
                # Losing a worker changes the load for every other action.
                print(f"Action {self.action} failed, continuing: {e}")
                time.sleep(0.1)


class Phase:
    def run(
        self,
        c: Composition,
        jobs: queue.Queue,
        conns: queue.Queue,
        state: State,
    ) -> None:
        raise NotImplementedError


class TdPhase(Phase):
    def __init__(self, td: str):
        self.td = dedent(td)

    def run(
        self,
        c: Composition,
        jobs: queue.Queue,
        conns: queue.Queue,
        state: State,
    ) -> None:
        c.testdrive(self.td, quiet=True)


class LoadPhase(Phase):
    duration: int
    phase_actions: Sequence[PhaseAction]

    def __init__(self, duration: int, actions: Sequence[PhaseAction]):
        self.duration = duration
        self.phase_actions = actions

    def run(
        self,
        c: Composition,
        jobs: queue.Queue,
        conns: queue.Queue,
        state: State,
    ) -> None:
        duration = state.load_phase_duration or self.duration
        print(f"Load phase for {duration}s")
        threads = [
            threading.Thread(target=phase_action.run, args=(jobs, conns, state))
            for phase_action in self.phase_actions
        ]
        now = time.monotonic()
        if state.load_start is None:
            state.load_start = now
        state.load_deadline = now + duration
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        # Open loops can still have outstanding queries when cleanup starts.
        jobs.join()


def run_job(jobs: queue.Queue) -> None:
    while True:
        job = jobs.get()
        try:
            if not job:
                return
            job()
        except Exception as e:
            # Keep the worker alive on action failures. A dying worker would
            # never consume its teardown() sentinel, so jobs.join() would
            # deadlock and hang the run instead of failing fast.
            print(f"Job failed, continuing: {e}")
        finally:
            jobs.task_done()


class Scenario:
    # Has to be set for the class already, not just in the constructor, so that
    # we can change the value for the entire class in the decorator
    enabled: bool = True
    phases: list[Phase]
    thread_pool_size: int
    conn_pool_size: int
    conn_pool_setup: list[str]
    guarantees: dict[str, dict[str, float]]
    regression_thresholds: dict[str, dict[str, float]]
    jobs: queue.Queue
    conns: queue.Queue
    thread_pool: list[threading.Thread]
    version: str = "1.0.0"

    def __init__(self, c: Composition, conn_infos: dict[str, PgConnInfo]):
        raise NotImplementedError

    @classmethod
    def name(cls) -> str:
        return cls.__name__

    def init(
        self,
        phases: list[Phase],
        thread_pool_size: int = 5000,
        conn_pool_size: int = 0,
        conn_pool_setup: list[str] = [],
        guarantees: dict[str, dict[str, float]] = {},
        regression_thresholds: dict[str, dict[str, float]] = {},
    ):
        self.phases = phases
        self.thread_pool_size = thread_pool_size
        self.conn_pool_size = conn_pool_size
        self.conn_pool_setup = conn_pool_setup
        self.guarantees = guarantees
        self.regression_thresholds = regression_thresholds
        self.jobs = queue.Queue()
        self.conns = queue.Queue()

    def setup(self, c: Composition, conn_infos: dict[str, PgConnInfo]) -> None:
        conn_info = conn_infos["materialized"]
        self.thread_pool = [
            threading.Thread(target=run_job, args=(self.jobs,))
            for i in range(self.thread_pool_size)
        ]
        for thread in self.thread_pool:
            thread.start()
        # Start threads and have them wait for work from a queue. The session
        # setup runs once per connection here rather than in `PooledQuery._run`,
        # where it would put a round trip inside every measured duration.
        for i in range(self.conn_pool_size):
            self.conns.put(PooledConn(conn_info, self.conn_pool_setup))
        # A pool that came up short silently narrows the concurrency every
        # pooled action gets, which shows up as latency rather than as an
        # error, so state the count rather than discovering it in the numbers.
        assert (
            self.conns.qsize() == self.conn_pool_size
        ), f"pool has {self.conns.qsize()} of {self.conn_pool_size} connections"

    def run(
        self,
        c: Composition,
        state: State,
    ) -> None:
        for phase in self.phases:
            phase.run(c, self.jobs, self.conns, state)

    def teardown(self) -> None:
        while not self.conns.empty():
            pooled = self.conns.get()
            pooled.close()
            self.conns.task_done()
        for i in range(len(self.thread_pool)):
            # Indicate to every thread to stop working
            self.jobs.put(None)
        for thread in self.thread_pool:
            thread.join()
        self.jobs.join()


def disabled(ignore_reason: str):
    def decorator(cls):
        cls.enabled = False
        return cls

    return decorator
