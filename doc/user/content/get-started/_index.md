---
title: "Getting started with Materialize"
linkTitle: "Getting started"
description: "Build your first live data product in Materialize, with your coding agent or step by step."
aliases:
  - /get-started/quickstart/
  - /katacoda/
  - /quickstarts/
  - /install/
---

{{% include-headless "/headless/materialize-intro/intro" %}}

In this quickstart, you build a live data product from simulated data: a view
of every sensor's health that stays up to date as new readings arrive.
Specifically, you:

- Simulate live data that updates every second.
- Create a [materialized view](/fundamentals/concepts/views/#materialized-views)
  that joins the data into the metric you care about. Materialize keeps it up to
  date incrementally as the data changes.
- Subscribe to the view to watch its results change.
- Index the view and look up one row, the way an agent or app would.

You can have your coding agent do all of this for you, or build it yourself step
by step.

## Use your coding agent

To set up Materialize with your coding agent (such as Claude Code, Codex, or
Cursor), you need [Docker](https://www.docker.com/get-started/) running on your
machine. Copy this prompt into your agent:

{{< agent-setup-prompt >}}

The agent works through the same steps as [Build it
yourself](#build-it-yourself), on data that looks like yours:

1. It installs the [Materialize agent
   skills](/developer-tools/mcp-server/coding-agent-skills/) and starts the
   [Materialize Emulator](/developer-tools/install-materialize-emulator/) in
   Docker.
1. It asks what you want to build. You can pick one of its suggestions or
   describe your own data in a sentence.
1. It proposes live, simulated data in plain language and builds it once you
   agree.
1. It creates a materialized view that joins the data into the metric you care
   about most.
1. It subscribes to the view to show you results changing.
1. It indexes the view and runs a point lookup served from memory.
1. It asks whether you want to connect your real data.

## Build it yourself

### Before you begin

You need a Materialize account. If you don't have one, [sign up for a free
trial](https://materialize.com/register/?utm_campaign=General&utm_source=documentation).
Then sign in to the [Materialize Console](/developer-tools/console/) and open the
**SQL Shell** from the left-hand menu.

Alternatively:

- [Download and run the Materialize
  Emulator](/developer-tools/install-materialize-emulator/), then open the
  Materialize Console at [http://localhost:6874](http://localhost:6874). The
  Materialize Emulator does not provide the full experience of using
  Materialize.

- Use your [Self-Managed Materialize](/self-managed-deployments/) deployment's
  Materialize Console.

Run each step's SQL in the SQL Shell. By default, the SQL Shell uses the
`quickstart` [cluster](/fundamentals/concepts/clusters/), an isolated pool of
compute resources for your workloads.

### Step 1. Create a schema

Create a schema for this quickstart:

```mzsql
CREATE SCHEMA iot;
```

Then select `materialize.iot` from the namespace dropdown at the top of the SQL
Shell, so that the objects you create in the next steps land in this schema.

### Step 2. Simulate live sensor data

In production, your data arrives through
[sources](/fundamentals/concepts/sources/) that continuously ingest changes
from your databases and event streams. For this quickstart, you simulate that
data in SQL: a fleet of 128 sensors across 16 sites, each reporting 8 readings
every second, with an hour of history.

Run the following SQL. The first views produce a one-hour window of
timestamps, one per second, that slides forward with
[`mz_now()`](/sql/functions/now_and_mz_now/). The last two create the data
you work with:

- `devices`: one row per sensor, with its site, sensor type, and alert
  threshold.
- `readings`: a materialized view of sensor readings that gains new rows every
  second and drops rows older than an hour. About 2% of readings spike above
  normal levels.

```mzsql
-- A one-hour window of timestamps, one per second, that slides forward with
-- mz_now(). The empty table stops the optimizer from computing the whole
-- range of years up front.
CREATE TABLE empty (e TIMESTAMP);

CREATE VIEW years AS
SELECT *
FROM generate_series(
    '1970-01-01 00:00:00+00',
    '2099-01-01 00:00:00+00',
    '1 year') year
WHERE mz_now() BETWEEN year AND year + '1 year' + '1 hour'::interval;

CREATE VIEW days AS
SELECT * FROM (
    SELECT generate_series(year, year + '1 year' - '1 day'::interval, '1 day') AS day
    FROM years
    UNION ALL SELECT * FROM empty
)
WHERE mz_now() BETWEEN day AND day + '1 day' + '1 hour'::interval;

CREATE VIEW hours AS
SELECT * FROM (
    SELECT generate_series(day, day + '1 day' - '1 hour'::interval, '1 hour') AS hour
    FROM days
    UNION ALL SELECT * FROM empty
)
WHERE mz_now() BETWEEN hour AND hour + '1 hour' + '1 hour'::interval;

CREATE VIEW minutes AS
SELECT * FROM (
    SELECT generate_series(hour, hour + '1 hour' - '1 minute'::interval, '1 minute') AS minute
    FROM hours
    UNION ALL SELECT * FROM empty
)
WHERE mz_now() BETWEEN minute AND minute + '1 minute' + '1 hour'::interval;

CREATE VIEW seconds AS
SELECT * FROM (
    SELECT generate_series(minute, minute + '1 minute' - '1 second'::interval, '1 second') AS second
    FROM minutes
    UNION ALL SELECT * FROM empty
)
WHERE mz_now() BETWEEN second AND second + '1 second' + '1 hour'::interval;

CREATE DEFAULT INDEX ON years;
CREATE DEFAULT INDEX ON days;
CREATE DEFAULT INDEX ON hours;
CREATE DEFAULT INDEX ON minutes;
CREATE DEFAULT INDEX ON seconds;

-- Each second gets 16 pseudorandom bytes to derive readings from.
CREATE VIEW moments AS
SELECT second AS moment, digest(second::text, 'md5') AS random
FROM seconds
WHERE mz_now() >= second
  AND mz_now() < second + '1 hour'::interval;

-- 128 sensors across 16 sites, each with its own alert threshold.
CREATE VIEW devices AS
SELECT
    id::int AS id,
    'dev-' || lpad(id::text, 4, '0') AS device_name,
    (ARRAY['temperature', 'pressure', 'humidity', 'vibration'])[1 + mod(id, 4)] AS sensor_type,
    'site-' || lpad(mod(id, 16)::text, 2, '0') AS site,
    150 + mod(id * 7, 100) AS threshold
FROM generate_series(0, 127) AS id;

CREATE DEFAULT INDEX ON devices;

-- 8 readings per second, each assigned to a sensor. About 2% of readings
-- spike by 100.
CREATE MATERIALIZED VIEW readings AS
WITH expanded AS (
    SELECT
        moment,
        digest(random::text || generate_series(1, 8)::text, 'md5') AS random
    FROM moments
)
SELECT
    moment AS observed_at,
    mod(get_byte(random, 0), 128) AS device_id,
    (2500
        + (get_byte(random, 1) + get_byte(random, 2) * 256) * 15000 / 65536
        + CASE WHEN get_byte(random, 3) < 5 THEN 10000 ELSE 0 END
    )::numeric / 100.0 AS value
FROM expanded;
```

To check that data is flowing, count the readings:

```mzsql
SELECT count(*) FROM readings;
```

With an hour of history at 8 readings per second, the count stays at `28800`
as new readings arrive and readings older than an hour drop out.

### Step 3. Create a materialized view

Now build the data product: one row per sensor that joins `devices` and
`readings` into the sensor's health over the last hour. Use [`CREATE
MATERIALIZED VIEW`](/sql/create-materialized-view/):

```mzsql
CREATE MATERIALIZED VIEW device_health AS
SELECT
    d.device_name,
    d.site,
    d.sensor_type,
    d.threshold,
    COUNT(*) AS readings,
    MAX(r.observed_at) AS last_reading_at,
    ROUND(AVG(r.value), 2) AS avg_value,
    MAX(r.value) AS max_value,
    COUNT(*) FILTER (WHERE r.value > d.threshold) AS alerts
FROM devices AS d
JOIN readings AS r ON r.device_id = d.id
GROUP BY d.device_name, d.site, d.sensor_type, d.threshold;
```

Materialize computes the results once, then updates them **incrementally** as
readings arrive and expire, instead of recomputing the join and aggregates from
scratch. Query the sensors at one site:

```mzsql
SELECT * FROM device_health
WHERE site = 'site-03'
ORDER BY device_name;
```

The output should resemble the following (your results will differ):

```nofmt
 device_name |  site   | sensor_type | threshold | readings |    last_reading_at     | avg_value | max_value | alerts
-------------+---------+-------------+-----------+----------+------------------------+-----------+-----------+--------
 dev-0003    | site-03 | vibration   |       171 |      243 | 2026-12-04 18:00:46+00 |     103.4 |    269.65 |     11
 dev-0019    | site-03 | vibration   |       183 |      202 | 2026-12-04 18:01:13+00 |    105.16 |     243.1 |      3
 dev-0035    | site-03 | vibration   |       195 |      230 | 2026-12-04 18:01:18+00 |    104.01 |    263.82 |      2
 ...
```

### Step 4. Subscribe to see results change

[`SUBSCRIBE`](/sql/subscribe/) streams changes to a query's results as they
happen, so an agent or app can react to them instead of polling. Subscribe to
the sensors at one site:

```mzsql
SUBSCRIBE TO (
    SELECT device_name, readings, alerts, max_value
    FROM device_health
    WHERE site = 'site-03'
);
```

Toggle **Show diffs** to see each change as a retraction of the old row (`-1`)
and an insertion of the new row (`+1`). The `readings` count changes every
second as new readings arrive and readings older than an hour drop out. When
a reading spikes above a sensor's threshold, its `alerts` count goes up.

To stop the subscription, click **Stop Streaming**.

### Step 5. Index the view for fast lookups

Agents and apps typically look up one row at a time, such as the health of one
sensor. An [index](/fundamentals/concepts/indexes/) keeps a view's results in
memory, in the cluster that serves your queries, and keeps them up to date
incrementally. Use [`CREATE INDEX`](/sql/create-index/) to index
`device_health` on its lookup key:

```mzsql
CREATE INDEX device_health_by_name ON device_health (device_name);
```

Then run the query an agent or app would send:

```mzsql
SELECT * FROM device_health WHERE device_name = 'dev-0042';
```

To check that the index serves this query, use
[`EXPLAIN`](/sql/explain-plan/):

```mzsql
EXPLAIN SELECT * FROM device_health WHERE device_name = 'dev-0042';
```

The plan shows an index lookup on the fast path. Materialize reads the
already up-to-date row from memory, without recomputing anything:

```nofmt
Explained Query (fast path):
  →Map/Filter/Project
    Project: #0..=#8
    →Index Lookup on materialize.iot.device_health (using materialize.iot.device_health_by_name)
      Lookup values: ("dev-0042")

Used Indexes:
  - materialize.iot.device_health_by_name (lookup)

Target cluster: quickstart
```

## Summary

In this quickstart, you built a live data product on simulated data:

- A materialized view, `device_health`, that joins two inputs and stays up to
  date incrementally as data arrives and expires.
- A subscription that streams changes to the view as they happen.
- An index that serves point lookups on the view from memory.

Both [materialized views](/fundamentals/concepts/views/#materialized-views) and
[indexes](/fundamentals/concepts/indexes/) update results incrementally.
Materialized views persist results in durable storage, where any cluster can
read them. Indexes keep results in memory within one cluster. Before creating
an index, consider its memory usage and [compute
cost](/materialize-cloud/billing/#compute). For guidance, see [index best
practices](/fundamentals/concepts/indexes/#best-practices).

## Next steps

- Connect your real data. Materialize ingests changes continuously from
  [PostgreSQL](/ingest-data/postgres/), [MySQL](/ingest-data/mysql/), [SQL
  Server](/ingest-data/sql-server/), [Kafka](/ingest-data/kafka/), and
  [webhooks](/ingest-data/webhooks/webhook-quickstart/). In the [Materialize
  Console](/developer-tools/console/), navigate to **Data** > **Sources** >
  **New source** to create your first source.

- To have your coding agent (such as Claude Code, Codex, or Cursor) write more
  accurate Materialize SQL, install the [Materialize agent
  skills](/developer-tools/mcp-server/coding-agent-skills/). The skills give your
  agent access to Materialize documentation and reference material. If you used
  the agent prompt, your agent already has them.

  {{< tabs >}}
  {{< tab "Claude Code" >}}
  ```
  /plugin marketplace add MaterializeInc/agent-skills
  /plugin install materialize@materialize
  ```
  {{< /tab >}}
  {{< tab "Codex" >}}
  ```bash
  codex plugin marketplace add MaterializeInc/agent-skills
  codex plugin add materialize@materialize
  ```
  {{< /tab >}}
  {{< tab "Other agents" >}}
  ```bash
  npx skills add MaterializeInc/agent-skills
  ```
  {{< /tab >}}
  {{< /tabs >}}

- To let your agent query your data and inspect your deployment, connect it to
  Materialize's built-in [MCP servers](/developer-tools/mcp-server/):

  - [MCP Server for agents](/developer-tools/mcp-server/mcp-agent/) to discover
    and query your data products.

  - [MCP Server for developers](/developer-tools/mcp-server/mcp-developer/) to
    troubleshoot and observe your deployment through the `mz_*` system catalog
    tables, and to run queries on your objects.

- To query your data products from your apps, see [client
  libraries](/serve-results/client-libraries/).

- For help getting started with your data or other questions about Materialize,
  you can schedule a [free guided
  trial](https://materialize.com/demo/?utm_campaign=General&utm_source=documentation).
