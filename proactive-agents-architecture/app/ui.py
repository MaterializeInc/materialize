# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Serves a dashboard of open exceptions and agent actions on port 8080.

Reads come from Materialize. The buttons write to Postgres, the system of
record, exactly as the simulator and agent do.
"""

import json
import threading
from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from common import MZ_URL, PG_URL, connect
from psycopg.rows import dict_row
from simulator import inject_exception

INDEX = Path(__file__).parent / "static" / "index.html"
LOCK = threading.Lock()
MZ = connect(MZ_URL)
PG = connect(PG_URL)

QUERIES = {
    "stats": """
        SELECT
            (SELECT count(*) FROM shipments WHERE status = 'in_transit') AS in_transit,
            (SELECT count(*) FROM shipment_exceptions) AS open_exceptions,
            (SELECT count(*) FROM agent_actions) AS actions_taken,
            (SELECT round(avg(extract(epoch FROM created_at)
                    - trigger_mz_ts / 1000.0)::numeric, 2)
             FROM agent_actions) AS avg_reaction_seconds
    """,
    "exceptions": """
        SELECT e.exception_type, c.shipment_id, c.customer_name, c.customer_tier,
               c.carrier_name, c.origin, c.destination
        FROM shipment_exceptions e
        JOIN shipment_context c USING (shipment_id)
        ORDER BY c.shipment_id DESC
        LIMIT 50
    """,
    "actions": """
        SELECT action_id, shipment_id, exception_type, action, rationale, decided_by,
               round((extract(epoch FROM created_at) - trigger_mz_ts / 1000.0)::numeric, 2)
                   AS reaction_seconds,
               created_at
        FROM agent_actions
        ORDER BY action_id DESC
        LIMIT 25
    """,
}


def to_json(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def state() -> dict[str, Any]:
    out: dict[str, Any] = {}
    with LOCK, MZ.cursor(row_factory=dict_row) as cur:
        for name, sql in QUERIES.items():
            cur.execute(sql.encode())
            out[name] = [{k: to_json(v) for k, v in r.items()} for r in cur.fetchall()]
        enabled = PG.execute("SELECT enabled FROM agent_control").fetchone()
    out["stats"] = out["stats"][0]
    out["agent_enabled"] = bool(enabled and enabled[0])
    return out


class Handler(BaseHTTPRequestHandler):
    def send(self, status: int, body: bytes, content_type: str) -> None:
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/":
            self.send(200, INDEX.read_bytes(), "text/html")
        elif self.path == "/api/state":
            self.send(200, json.dumps(state()).encode(), "application/json")
        else:
            self.send(404, b"not found", "text/plain")

    def do_POST(self) -> None:
        url = urlparse(self.path)
        params = parse_qs(url.query)
        with LOCK:
            if url.path == "/api/inject":
                kind = inject_exception(PG, params.get("type", [""])[0])
                body = {"injected": kind}
            elif url.path == "/api/agent":
                enabled = params.get("enabled", ["true"])[0] == "true"
                PG.execute("UPDATE agent_control SET enabled = %s", (enabled,))
                body = {"agent_enabled": enabled}
            else:
                self.send(404, b"not found", "text/plain")
                return
        self.send(200, json.dumps(body).encode(), "application/json")

    def log_message(self, format: str, *args: Any) -> None:
        pass


if __name__ == "__main__":
    print("UI on http://localhost:8080", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
