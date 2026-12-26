# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The parallel workload's random SQL, run beside the driver's rules.

Its workers create, alter and drop objects in databases, schemas and clusters
of their own and read and write them, while the faults, pod deletions and
rollouts go on. The workload ignores the errors that its own races explain,
and under `Scenario.Kill` the connection errors that faults cause. Any other
error of a statement is a bug, as is an exception of the workload itself.

Only the actions that need nothing but Materialize run: the harness offers no
upstream system in the shape the workload expects."""

import contextlib
import random
import threading
import time
import traceback

import psycopg
import websocket
from antithesis.assertions import sometimes, unreachable
from antithesis.random import AntithesisRandom

from materialize.data_ingest.query_error import QueryError
from materialize.parallel_workload.action import ActionList
from materialize.parallel_workload.database import Database
from materialize.parallel_workload.executor import Executor, initialize_logging
from materialize.parallel_workload.parallel_workload import (
    assign_action_lists,
    prepare_system,
)
from materialize.parallel_workload.settings import Complexity, Scenario
from materialize.parallel_workload.worker import Worker

THREADS = 5
"""One per action list, so that each list has a worker."""

PORTS = {"materialized": 6875, "http": 6876, "mz_system": 6877}

FAULTS = (
    psycopg.OperationalError,
    psycopg.InterfaceError,
    OSError,
    websocket.WebSocketException,
)
"""What a fault makes a connection raise. psycopg raises OperationalError for
the SQLSTATE classes of connection failures and server shutdowns, and requests
raises subclasses of OSError."""

lock = threading.Lock()
workers: list[Worker] = []
stopped = threading.Event()


def connect(host: str, user: str) -> psycopg.Connection:
    port = PORTS["mz_system" if user == "mz_system" else "materialized"]
    return psycopg.connect(
        host=host, port=port, user=user, dbname="materialize", autocommit=True
    )


def create(host: str, rnd: random.Random) -> Database:
    """Creates the workload's objects. Setup runs before faults start, so a
    connection failure is one of starting up and the whole creation is
    retried. Any other error raises."""
    # The workload's log of every statement, in the driver's working directory.
    # An Executor cannot run a statement before this.
    initialize_logging()
    database = Database(
        rnd,
        seed="0",
        host=host,
        ports=PORTS,
        complexity=Complexity.DDL,
        scenario=Scenario.Kill,
        naughty_identifiers=False,
        num_threads=THREADS,
        upstreams=frozenset(),
    )
    while True:
        try:
            with connect(host, "mz_system") as conn:
                prepare_system(Executor(rnd, conn.cursor(), None, database), THREADS)
            with connect(host, "materialize") as conn:
                database.create(Executor(rnd, conn.cursor(), None, database), None)
            return database
        except (QueryError, *FAULTS) as e:
            if isinstance(e, QueryError) and not isinstance(e.__context__, FAULTS):
                raise
            error = e.msg if isinstance(e, QueryError) else repr(e)
            print(f"driver: waiting for the parallel workload's objects: {error}")
            time.sleep(2)


def start(database: Database) -> list[threading.Thread]:
    """Starts one thread per worker. They run until `stop`."""
    threads = [
        threading.Thread(target=work, args=(database, rng, actions), daemon=True)
        for rng, actions in assign_action_lists(
            AntithesisRandom(), Complexity.DDL, THREADS, AntithesisRandom
        )
    ]
    for thread in threads:
        thread.start()
    return threads


def stop() -> None:
    stopped.set()
    with lock:
        for worker in workers:
            worker.end_time = 0


def work(database: Database, rng: random.Random, actions: ActionList) -> None:
    while True:
        with lock:
            if stopped.is_set():
                return
            worker = Worker(
                rng,
                [action(rng, None) for action in actions.action_classes],
                actions.weights,
                float("inf"),
                actions.autocommit,
                system=False,
                composition=None,
                action_list=actions,
            )
            workers.append(worker)
        try:
            worker.run(
                database.host,
                PORTS["materialized"],
                PORTS["http"],
                "materialize",
                database,
            )
            succeeded = sum(worker.num_successes.values())
            sometimes(
                succeeded > 0,
                "a parallel workload worker runs actions until faults stop",
                {"succeeded": succeeded},
            )
            return
        except QueryError as e:
            # Executor raises the QueryError while it handles the client
            # library's exception, which becomes the context.
            if not isinstance(e.__context__, FAULTS):
                unreachable(
                    "a parallel workload statement fails only with an expected error",
                    {"query": e.query, "error": e.msg},
                )
        except FAULTS:
            pass
        except Exception as e:
            unreachable(
                "the parallel workload raises no unexpected exception",
                {"error": repr(e), "trace": traceback.format_exc()},
            )
        # A worker leaves its sessions behind when it raises.
        if worker.exe is not None:
            worker.exe.cur.connection.close()
            if worker.exe.ws:
                with contextlib.suppress(*FAULTS):
                    worker.exe.ws.close()
        with lock:
            workers.remove(worker)
        time.sleep(1)
