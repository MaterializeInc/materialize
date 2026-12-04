# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""A proactive agent that responds to shipment exceptions.

The loop:
1. Consume an exception event from the Kafka topic Materialize sinks to.
2. Read the shipment's context from Materialize as of the event's timestamp,
   so the context is never older than the event.
3. Decide on an action, with Claude when ANTHROPIC_API_KEY is set and with
   fixed rules otherwise.
4. Act in the system of record (Postgres). Materialize sees the change through
   CDC, the exception clears, and the sink emits a tombstone for it.
"""

import importlib
import json
import os
import signal
import sys
from typing import Any

import psycopg
from common import EXCEPTIONS_TOPIC, KAFKA_BROKER, MZ_URL, PG_URL, connect
from confluent_kafka import Consumer, Message
from psycopg.rows import dict_row

MODEL = "claude-opus-5-5"

# The actions the agent may take for each exception type. The LLM chooses from
# this list, so it can never write anything the rules could not.
ACTIONS = {
    "late": {
        "switch_carrier": "Move the shipment to the alternative carrier and expedite it.",
        "notify_customer": "Tell the customer the new ETA and reset the promise to it.",
    },
    "cold_chain_breach": {
        "quarantine": "Hold the shipment at the next facility for inspection.",
    },
    "missed_scan": {
        "reset_tracker": "Ask the carrier to rescan and reset the tracker.",
    },
}


def mz_timestamp(msg: Message) -> int:
    """Returns the Materialize timestamp Materialize adds to each message."""
    for key, value in msg.headers() or []:
        if key == "materialize-timestamp" and value is not None:
            return int(value.decode())
    raise ValueError("message has no materialize-timestamp header")


def read_context(
    mz: psycopg.Connection, shipment_id: int, exception_type: str, ts: int
) -> dict[str, Any] | None:
    """Returns the shipment context if the exception is open at ts, or at the
    earliest timestamp Materialize can still serve if it has compacted ts.

    A query without AS OF can pick a timestamp earlier than the event and miss
    the exception the event announced.
    """
    query = """
        SELECT c.*
        FROM shipment_exceptions e
        JOIN shipment_context c USING (shipment_id)
        WHERE e.shipment_id = %s AND e.exception_type = %s
    """
    with mz.cursor(row_factory=dict_row) as cur:
        try:
            cur.execute(f"{query} AS OF {int(ts)}", (shipment_id, exception_type))
        except psycopg.errors.DataException as e:
            if e.sqlstate != "22000":
                raise
            # Materialize has compacted ts, for example after the agent was
            # paused. Every timestamp it can still serve is later than ts.
            print(f"ts {ts} compacted, reading the latest context", flush=True)
            cur.execute(query, (shipment_id, exception_type))
        return cur.fetchone()


def decide_with_rules(exception_type: str, ctx: dict[str, Any]) -> tuple[str, str]:
    if exception_type == "late":
        if ctx["customer_tier"] == "premium" and ctx["alt_carrier_id"] is not None:
            return (
                "switch_carrier",
                f"Premium customer; {ctx['alt_carrier_name']} has a higher "
                f"on-time rate ({ctx['alt_carrier_on_time_rate']}).",
            )
        return "notify_customer", "Standard customer; reset the promise to the new ETA."
    if exception_type == "cold_chain_breach":
        return (
            "quarantine",
            f"Temperature reached {ctx['temp_c']} C, above the 8 C limit.",
        )
    return "reset_tracker", "No scan for 90 seconds."


def decide_with_llm(exception_type: str, ctx: dict[str, Any]) -> tuple[str, str]:
    anthropic = importlib.import_module("anthropic")
    actions = ACTIONS[exception_type]
    schema = {
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": list(actions)},
            "rationale": {"type": "string"},
        },
        "required": ["action", "rationale"],
        "additionalProperties": False,
    }
    response = anthropic.Anthropic().messages.create(
        model=MODEL,
        max_tokens=1024,
        output_config={
            "effort": "low",
            "format": {"type": "json_schema", "schema": schema},
        },
        system=(
            "You are an operations agent for a logistics company. Pick one "
            "action for the shipment exception. Give a one-sentence rationale "
            "that cites the context."
        ),
        messages=[
            {
                "role": "user",
                "content": json.dumps(
                    {
                        "exception_type": exception_type,
                        "allowed_actions": actions,
                        "shipment_context": ctx,
                    },
                    default=str,
                ),
            }
        ],
    )
    if response.stop_reason != "end_turn":
        raise RuntimeError(f"model stopped with {response.stop_reason}")
    text = next(b.text for b in response.content if b.type == "text")
    decision = json.loads(text)
    return decision["action"], decision["rationale"]


def decide(exception_type: str, ctx: dict[str, Any]) -> tuple[str, str, str]:
    if os.environ.get("ANTHROPIC_API_KEY"):
        try:
            return (*decide_with_llm(exception_type, ctx), MODEL)
        except Exception as e:
            print(f"LLM decision failed, using rules: {e}", flush=True)
    return (*decide_with_rules(exception_type, ctx), "rules")


def act(
    pg: psycopg.Connection,
    ctx: dict[str, Any],
    exception_type: str,
    action: str,
    rationale: str,
    decided_by: str,
    ts: int,
) -> None:
    """Writes the action to the system of record in one transaction."""
    updates = {
        "switch_carrier": (
            "UPDATE shipments SET carrier_id = %s, "
            "current_eta = promised_by - interval '1 hour' WHERE shipment_id = %s",
            (ctx["alt_carrier_id"], ctx["shipment_id"]),
        ),
        "notify_customer": (
            "UPDATE shipments SET promised_by = current_eta WHERE shipment_id = %s",
            (ctx["shipment_id"],),
        ),
        "quarantine": (
            "UPDATE shipments SET status = 'quarantined' WHERE shipment_id = %s",
            (ctx["shipment_id"],),
        ),
        "reset_tracker": (
            "UPDATE shipments SET tracker_online = true, last_scan_at = now() "
            "WHERE shipment_id = %s",
            (ctx["shipment_id"],),
        ),
    }
    sql, params = updates[action]
    with pg.transaction():
        pg.execute(sql.encode(), params)
        pg.execute(
            """INSERT INTO agent_actions (shipment_id, exception_type, action,
                   rationale, decided_by, trigger_mz_ts)
               VALUES (%s, %s, %s, %s, %s, %s)""",
            (ctx["shipment_id"], exception_type, action, rationale, decided_by, ts),
        )


def agent_enabled(pg: psycopg.Connection) -> bool:
    row = pg.execute("SELECT enabled FROM agent_control WHERE id = 1").fetchone()
    return bool(row and row[0])


def handle(msg: Message, mz: psycopg.Connection, pg: psycopg.Connection) -> None:
    key = json.loads(msg.key() or b"{}")
    shipment_id, exception_type = key["shipment_id"], key["exception_type"]
    if msg.value() is None:
        # A tombstone: the exception no longer holds.
        print(f"resolved   {exception_type:<18} shipment {shipment_id}", flush=True)
        return
    ts = mz_timestamp(msg)
    ctx = read_context(mz, shipment_id, exception_type, ts)
    if ctx is None:
        # Resolved since the event was emitted, for example on replay.
        return
    action, rationale, decided_by = decide(exception_type, ctx)
    act(pg, ctx, exception_type, action, rationale, decided_by, ts)
    print(
        f"acted      {exception_type:<18} shipment {shipment_id}: {action} ({decided_by})",
        flush=True,
    )


def main() -> None:
    mz = connect(MZ_URL)
    pg = connect(PG_URL)
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": "exception-agent",
            "auto.offset.reset": "earliest",
            # Commit only after acting, so a crash replays the event instead of
            # losing it. read_context skips events that are already resolved.
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([EXCEPTIONS_TOPIC])
    print("agent listening for exceptions", flush=True)
    # Docker stops containers with SIGTERM. Closing the consumer leaves the
    # group at once, so a restarted agent is not blocked for the 45s session
    # timeout while the broker waits for the old member.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    try:
        while True:
            # Keep polling while paused, or the broker evicts the consumer from its
            # group after max.poll.interval.ms.
            if agent_enabled(pg):
                consumer.resume(consumer.assignment())
            else:
                consumer.pause(consumer.assignment())
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"kafka error: {msg.error()}", flush=True)
                continue
            handle(msg, mz, pg)
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
