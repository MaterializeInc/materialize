---
title: "Proactive Agents"
description: "Trigger AI agents from live business conditions: define exceptions as materialized views, sink them to Kafka, and let agents act on fresh context."
menu:
  main:
    parent: architecture-patterns
    name: "Proactive agents"
    weight: 10
    identifier: 'architecture-patterns-proactive-agents'
---

Most agents are reactive: they sit idle until a person asks them something. A
**proactive agent** starts work on its own the moment something in the business
needs attention, such as a late shipment, a failed payment, or a stockout.

Materialize turns the condition into the trigger. You define the condition as a
materialized view, and Materialize keeps it up to date as your source systems
change. A [Kafka sink](/sql/create-sink/kafka/) pushes every change to that view
to a topic, and your agent consumes the topic. Nothing polls.

This page walks through the pattern using a logistics company that responds to
shipment exceptions.

## Get started

{{< tabs >}}
{{< tab "Agent prompt" >}}

Copy this prompt into your coding agent.

```text
Build a proactive agent on Materialize. Fetch
https://materialize.com/docs/markdown-docs/fundamentals/architecture-patterns/proactive-agents/index.md
and follow it. Start by asking me which source systems I use and which
business exceptions the agent should respond to.
```

{{< /tab >}}
{{< tab "Reference repo" >}}

Run the complete example locally with Docker. It lives in the `proactive-agents`
directory of the
[Materialize reference architectures](https://github.com/MaterializeInc/materialize-reference-architectures)
repository, and includes Postgres, Redpanda, the Materialize Emulator, a
shipment simulator, the agent, and a dashboard at `http://localhost:8080`.

```bash
git clone https://github.com/MaterializeInc/materialize-reference-architectures
cd materialize-reference-architectures/proactive-agents
docker compose up --build
```

{{< /tab >}}
{{< /tabs >}}

## Architecture

```
 system of record              Materialize                        Kafka            agent
┌──────────────┐  CDC   ┌───────────────────────────┐   sink   ┌──────────┐  consume  ┌─────────┐
│  Postgres    │──────► │ shipment_context (index)  │          │ shipment-│ ────────► │ decide  │
│  shipments   │        │ shipment_exceptions (MV)  │ ───────► │exceptions│           │         │
│  customers   │        └─────────────▲─────────────┘          └──────────┘           └────┬────┘
│  carriers    │                      └────── read context AS OF AT LEAST <ts> ────────────┤
└──────▲───────┘                                                                           │
       └──────────────────────────────── act: write to the system of record ──────────────┘
```

1. Materialize ingests your operational data with change data capture.
1. Views model the context an agent needs, and a materialized view defines the
   exceptions that should wake the agent up.
1. A Kafka sink emits a message when an exception opens and a tombstone when it
   clears.
1. The agent reads the full context from Materialize, decides, and acts in the
   system of record.
1. Materialize sees the agent's write, the exception clears, and the sink emits
   a tombstone. The agent observes the outcome of its own action.

## Ingest operational data

Connect Materialize to the system of record. This example uses a
[PostgreSQL source](/ingest-data/postgres/):

```mzsql
CREATE SECRET pg_password AS '<password>';

CREATE CONNECTION pg_conn TO POSTGRES (
    HOST 'postgres', PORT 5432, USER 'postgres',
    PASSWORD SECRET pg_password, DATABASE 'logistics'
);

CREATE SOURCE ops FROM POSTGRES CONNECTION pg_conn (PUBLICATION 'mz_source');

CREATE TABLE customers FROM SOURCE ops (REFERENCE public.customers);
CREATE TABLE carriers  FROM SOURCE ops (REFERENCE public.carriers);
CREATE TABLE shipments FROM SOURCE ops (REFERENCE public.shipments);
```

## Model the agent's context

Define a view with everything the agent reads before it acts. Here, that is the
customer's tier, the carrier, and the best alternative carrier. Index it so the
agent's lookups are fast. For more on modeling context, see
[Live context graph](/fundamentals/architecture-patterns/live-context-graph/).

```mzsql
CREATE VIEW shipment_context AS
SELECT s.shipment_id, s.status, s.promised_by, s.current_eta, s.temp_c,
       c.name AS customer_name, c.tier AS customer_tier,
       k.name AS carrier_name, k.on_time_rate AS carrier_on_time_rate,
       alt.carrier_id AS alt_carrier_id, alt.name AS alt_carrier_name
FROM shipments s
JOIN customers c ON c.customer_id = s.customer_id
JOIN carriers  k ON k.carrier_id = s.carrier_id
LEFT JOIN LATERAL (
    SELECT carrier_id, name FROM carriers
    WHERE carrier_id <> s.carrier_id
    ORDER BY on_time_rate DESC LIMIT 1
) alt ON true;

CREATE INDEX shipment_context_idx ON shipment_context (shipment_id);
```

## Define the exceptions

A row in `shipment_exceptions` means a shipment needs an agent. A row
disappears when the condition no longer holds.

```mzsql
CREATE MATERIALIZED VIEW shipment_exceptions AS
SELECT DISTINCT shipment_id, exception_type FROM (
    SELECT shipment_id, 'late' AS exception_type
    FROM shipments
    WHERE status = 'in_transit' AND current_eta > promised_by
    UNION ALL
    SELECT shipment_id, 'cold_chain_breach'
    FROM shipments
    WHERE status = 'in_transit' AND requires_cold_chain AND temp_c > 8
    UNION ALL
    SELECT shipment_id, 'missed_scan'
    FROM shipments
    WHERE status = 'in_transit'
      AND mz_now() >= last_scan_at + INTERVAL '90 seconds'
) AS e;
```

Keep this view narrow. An upsert sink emits a message every time a row's value
changes, so a column like `current_eta` would wake the agent on every ETA
update. Put only the columns that identify the exception in the trigger view,
and let the agent read the rest from the context view.

The `missed_scan` branch uses a [temporal filter](/transform-data/patterns/temporal-filters/).
The exception opens 90 seconds after the last scan, even though nothing was
written upstream.

`SELECT DISTINCT` lets Materialize prove that `(shipment_id, exception_type)`
is unique, which the sink key requires.

## Sink exceptions to Kafka

```mzsql
CREATE CONNECTION kafka_conn TO KAFKA (BROKER '<broker>');

CREATE SINK shipment_exceptions_sink
    FROM shipment_exceptions
    INTO KAFKA CONNECTION kafka_conn (TOPIC 'shipment-exceptions')
    KEY (shipment_id, exception_type)
    FORMAT JSON
    ENVELOPE UPSERT;
```

With `ENVELOPE UPSERT`, an exception that opens produces a message with a value,
and an exception that clears produces a tombstone, a message with a null value.
Each message carries a `materialize-timestamp` header with the logical time of
the change. See [Kafka sink headers](/sql/create-sink/kafka/#headers).

## Act on each exception

For each message, the agent:

1. Reads the `materialize-timestamp` header.
1. Reads the context with `AS OF AT LEAST` that timestamp.
1. Decides on an action, with an LLM or with rules.
1. Writes the action to the system of record.

```mzsql
SELECT c.*
FROM shipment_exceptions e
JOIN shipment_context c USING (shipment_id)
WHERE e.shipment_id = $1 AND e.exception_type = $2
AS OF AT LEAST <materialize-timestamp>;
```

`AS OF AT LEAST` is required for correctness. A sink can emit a change at a
timestamp later than the one Materialize picks for a query issued right after
it, even under [strict serializable](/serve-results/isolation-level/)
isolation. A query without it can miss the exception the message announced.
`AS OF AT LEAST` waits until Materialize has caught up to the message's
timestamp, and allows a later one if the exact time has been compacted.

Joining with `shipment_exceptions` also skips exceptions that have already
cleared, for example when the consumer replays messages after a restart.

The agent acts in the system of record, not in Materialize. In the example, it
switches carriers for a late shipment to a premium customer, quarantines a
shipment whose temperature exceeded its limit, and resets an offline tracker.
Materialize ingests the write, the exception no longer holds, and the sink
emits a tombstone for it.

## Production considerations

- **Delivery is at least once.** Commit Kafka offsets after the action
  succeeds, and make actions idempotent. Rechecking the exception before acting
  handles most replays.
- **Constrain the LLM.** Give the model a fixed list of actions per exception
  type and enforce it with [structured outputs](https://platform.claude.com/docs/en/build-with-claude/structured-outputs).
  Fall back to rules if the model call fails.
- **Isolate the workloads.** Run the sink and the indexed context view on
  separate [clusters](/clusters/) so that agent queries and sink
  output don't compete for resources.
- **Use real-time recency when there is no message.** If the agent starts work
  without a Kafka message, for example from a chat request, use
  [real-time recency](/serve-results/isolation-level/#real-time-recency) to
  read everything Materialize has seen upstream.

## Learn more

- [Live context graph](/fundamentals/architecture-patterns/live-context-graph/):
  model the context your agents read.
- [`CREATE SINK`: Kafka](/sql/create-sink/kafka/): sink options, envelopes,
  and headers.
- [Temporal filters](/transform-data/patterns/temporal-filters/): exceptions
  that open with the passage of time.
- [MCP server](/developer-tools/mcp-server/): let agents query the context
  graph directly.
