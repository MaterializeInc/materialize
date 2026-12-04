# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Simulates a logistics operation by writing to the operational Postgres.

Creates shipments, records tracker scans and temperature readings, delivers
shipments, and now and then injects an exception.
"""

import random
import time

import psycopg
from common import PG_URL, connect

CITIES = ["Chicago", "Dallas", "Atlanta", "Denver", "Seattle", "Newark", "Phoenix"]
TICK_SECONDS = 2
EXCEPTION_EVERY_TICKS = 6


def create_shipment(conn: psycopg.Connection) -> None:
    origin, destination = random.sample(CITIES, 2)
    cold = random.random() < 0.3
    hours = random.randint(2, 8)
    conn.execute(
        """
        INSERT INTO shipments (customer_id, carrier_id, origin, destination,
            promised_by, current_eta, requires_cold_chain, temp_c)
        VALUES (%s, %s, %s, %s,
            now() + make_interval(hours => %s),
            now() + make_interval(hours => %s) - interval '30 minutes',
            %s, %s)
        """,
        (
            random.randint(1, 5),
            random.randint(1, 4),
            origin,
            destination,
            hours,
            hours,
            cold,
            4.0 if cold else None,
        ),
    )


def inject_exception(conn: psycopg.Connection, kind: str | None = None) -> str | None:
    """Breaks one random in-transit shipment. Returns the exception injected."""
    kind = kind or random.choice(["late", "cold_chain_breach", "missed_scan"])
    if kind == "late":
        sql = """UPDATE shipments SET current_eta = promised_by + interval '45 minutes'
                 WHERE shipment_id = (SELECT shipment_id FROM shipments
                     WHERE status = 'in_transit' AND current_eta <= promised_by
                     ORDER BY random() LIMIT 1)"""
    elif kind == "cold_chain_breach":
        sql = """UPDATE shipments SET temp_c = 11.5
                 WHERE shipment_id = (SELECT shipment_id FROM shipments
                     WHERE status = 'in_transit' AND requires_cold_chain AND temp_c <= 8
                     ORDER BY random() LIMIT 1)"""
    elif kind == "missed_scan":
        sql = """UPDATE shipments SET tracker_online = false
                 WHERE shipment_id = (SELECT shipment_id FROM shipments
                     WHERE status = 'in_transit' AND tracker_online
                     ORDER BY random() LIMIT 1)"""
    else:
        raise ValueError(f"unknown exception type {kind}")
    return kind if conn.execute(sql).rowcount else None


def tick(conn: psycopg.Connection, n: int) -> None:
    if n % 2 == 0:
        create_shipment(conn)
    # Online trackers report every tick. Offline trackers go quiet, which
    # Materialize turns into a missed_scan exception after 90 seconds.
    conn.execute(
        "UPDATE shipments SET last_scan_at = now() "
        "WHERE status = 'in_transit' AND tracker_online"
    )
    # Deliver healthy shipments after a few minutes to keep the demo small.
    conn.execute("""UPDATE shipments SET status = 'delivered'
           WHERE status = 'in_transit' AND created_at < now() - interval '4 minutes'
             AND current_eta <= promised_by AND tracker_online
             AND coalesce(temp_c, 0) <= 8""")
    if n % EXCEPTION_EVERY_TICKS == 0:
        kind = inject_exception(conn)
        if kind:
            print(f"injected {kind}", flush=True)


def main() -> None:
    conn = connect(PG_URL)
    n = 0
    while True:
        n += 1
        tick(conn, n)
        time.sleep(TICK_SECONDS)


if __name__ == "__main__":
    main()
