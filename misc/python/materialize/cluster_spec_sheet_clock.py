# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Client/server wall-clock bounds for DDL phase attribution.

Offsets are server minus client seconds. Applying them between calibrations
assumes a constant offset. Samples cannot rule out intervening clock steps or
drift, and do not establish clock correctness on either host.
"""

import json
import math
import time
from collections.abc import Callable
from typing import TextIO

import psycopg
from psycopg.pq import TransactionStatus

CLOCK_QUERY = "SELECT EXTRACT(EPOCH FROM CURRENT_TIMESTAMP)::text"


def offset_bounds(
    client_start: float, client_end: float, elapsed: float, server_epoch: float
) -> tuple[float, float]:
    """Bound server minus client offset, assuming no clock step during the query."""
    if not all(
        math.isfinite(v) for v in (client_start, client_end, elapsed, server_epoch)
    ):
        raise ValueError("nonfinite clock sample")
    if client_end < client_start or elapsed < 0:
        raise ValueError("backward clock sample")
    if abs(client_end - client_start - elapsed) > 0.001:
        raise ValueError("clock step during query")
    # The coordinator's transaction wall clock has millisecond resolution.
    lower, upper = (
        server_epoch - client_end - 0.001,
        server_epoch - client_start + 0.001,
    )
    if not math.isfinite(lower) or not math.isfinite(upper):
        raise ValueError("nonfinite clock offset")
    return lower, upper


def calibrate_clock(
    new_connection: Callable[[], psycopg.Connection],
    output: TextIO,
    *,
    padding: str,
    catalog_objects: int | float,
    boundary: str,
    kind: str | None = None,
    concurrency: int | None = None,
) -> None:
    """Flush three sequential samples on a new, dedicated autocommit connection.

    The factory must return a fresh connection, never a workload connection.
    IDLE checks ensure CURRENT_TIMESTAMP is evaluated in a fresh transaction
    for every query. Failures are recorded without exception payloads, then raised.
    """
    context = {
        "schema_version": 1,
        "padding": padding,
        "catalog_objects": catalog_objects,
        "boundary": boundary,
        "kind": kind,
        "concurrency": concurrency,
    }

    def emit(record: dict) -> None:
        output.write(json.dumps({**context, **record}, allow_nan=False) + "\n")
        output.flush()

    conn = None
    sample = 0
    try:
        conn = new_connection()
        if conn.info.transaction_status != TransactionStatus.IDLE:
            raise ValueError("clock connection is not idle")
        conn.autocommit = True
        for sample in range(3):
            if (
                not conn.autocommit
                or conn.info.transaction_status != TransactionStatus.IDLE
            ):
                raise ValueError("clock query requires idle autocommit")
            start = time.time()
            monotonic_start = time.perf_counter()
            with conn.execute(CLOCK_QUERY) as cursor:
                rows = cursor.fetchall()
            elapsed = time.perf_counter() - monotonic_start
            end = time.time()
            if conn.info.transaction_status != TransactionStatus.IDLE:
                raise ValueError("clock query left a transaction open")
            if len(rows) != 1 or len(rows[0]) != 1 or not isinstance(rows[0][0], str):
                raise ValueError("malformed clock response")
            try:
                server_epoch = float(rows[0][0])
            except ValueError:
                raise ValueError("malformed clock response") from None
            lower, upper = offset_bounds(start, end, elapsed, server_epoch)
            emit(
                {
                    "status": "ok",
                    "sample": sample,
                    "client_start_unix": start,
                    "client_end_unix": end,
                    "elapsed_seconds": elapsed,
                    "server_epoch_seconds": server_epoch,
                    "offset_lower_seconds": lower,
                    "offset_upper_seconds": upper,
                }
            )
    except Exception:
        emit({"status": "error", "sample": sample})
        raise
    finally:
        if conn is not None:
            conn.close()
