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

In this quickstart, you build live data products on simulated data. Your
coding agent can build them for you, or you can [build them
yourself](#build-it-yourself) step by step.

## Use your coding agent

To set up Materialize with your coding agent (such as Claude Code, Codex, or
Cursor), you need [Docker](https://www.docker.com/get-started/) running on your
machine. Copy this prompt into your agent:

{{< agent-setup-prompt >}}

The agent works through the same steps as [Build it
yourself](#build-it-yourself), on simulated data that looks like yours:

1. It installs the [Materialize agent
   skills](/developer-tools/mcp-server/coding-agent-skills/) and starts the
   [Materialize Emulator](/developer-tools/install-materialize-emulator/) in
   Docker.
1. It asks what you want to build. You can pick one of its suggestions or
   describe your own data in a sentence.
1. It proposes live, simulated sources in plain language and builds them once
   you agree.
1. It creates a materialized view that joins the sources into the metric you
   care about most.
1. It subscribes to the view to show you results changing.
1. It indexes the view and runs a point lookup served from memory.
1. It builds a second materialized view on top of the first, the way another
   team would reuse it, and shows a change flowing through both.
1. It asks whether you want to connect your real data.

## Build it yourself

In this walkthrough, you build two live data products on simulated data from
three source systems. A reliability team joins the sources into the health of
every sensor. An operations team then reuses that view to track each site.
Specifically, you:

- Simulate live data from three sources that update every second.
- Create a [materialized view](/fundamentals/concepts/views/#materialized-views)
  that joins the sources. Materialize keeps it up to date incrementally as the
  data changes.
- Subscribe to the view to watch its results change.
- Index the view and look up one row, the way an agent or app would.
- Build a second materialized view on top of the first, the way another team
  reuses a data product, and check that the two views stay consistent.

{{< highlight-diagram src="images/quickstart_architecture.svg" >}}

### Before you begin

You need a Materialize account. If you don't have one, [sign up for a free
trial](https://materialize.com/register/?utm_campaign=General&utm_source=documentation).
Then sign in to the [Materialize Console](/developer-tools/console/) and open the
**SQL Shell** from the left-hand menu.

Alternatively:

- [Download and run the Materialize
  Emulator](/developer-tools/install-materialize-emulator/), then open the
  Materialize Console at [http://localhost:6874](http://localhost:6874). The
  emulator runs locally and has the same functionality as Materialize Cloud and
  Self-Managed Materialize. Its performance isn't comparable to those
  offerings, so expect better performance in real-world use.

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

### Step 2. Simulate three live sources

{{< highlight-diagram src="images/quickstart_architecture.svg" highlight="sources" caption="This step creates the sources." >}}

In production, your data arrives through
[sources](/fundamentals/concepts/sources/) that continuously ingest changes
from your databases and event streams. Each system owns part of the picture.
For this quickstart, you simulate three of them in SQL:

| Object | Stands in for | Contents |
| --- | --- | --- |
| `readings` | Sensor telemetry in a Kafka topic | 8 readings every second from 128 sensors, with an hour of history. About 2% of readings spike above normal levels. |
| `devices` | A device registry in PostgreSQL | One row per sensor, with its type, site, and alert threshold. |
| `sites` | A site directory in MySQL | One row per site, with its region. |

First, create `readings`. The first views produce a one-hour window of
timestamps, one per second, that slides forward with
[`mz_now()`](/sql/functions/now_and_mz_now/). `readings` is a materialized view
that gains new rows every second and drops rows older than an hour:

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

Then create `devices` and `sites` as tables, so that you can change them later:

```mzsql
-- 16 sites across 4 regions.
CREATE TABLE sites (site text, region text);

INSERT INTO sites
SELECT
    'site-' || lpad(id::text, 2, '0'),
    (ARRAY['us-east', 'us-west', 'eu-central', 'ap-south'])[1 + mod(id, 4)]
FROM generate_series(0, 15) AS id;

-- 128 sensors, 8 per site, each with its own alert threshold.
CREATE TABLE devices (
    id int,
    device_name text,
    sensor_type text,
    site text,
    threshold numeric
);

INSERT INTO devices
SELECT
    id,
    'dev-' || lpad(id::text, 4, '0'),
    (ARRAY['temperature', 'pressure', 'humidity', 'vibration'])[1 + mod(id, 4)],
    'site-' || lpad(mod(id, 16)::text, 2, '0'),
    150 + mod(id * 7, 100)
FROM generate_series(0, 127) AS id;
```

To check that data is flowing, count the readings:

```mzsql
SELECT count(*) FROM readings;
```

With an hour of history at 8 readings per second, the count stays at `28800`
as new readings arrive and readings older than an hour drop out.

### Step 3. Join the sources in a materialized view

{{< highlight-diagram src="images/quickstart_architecture.svg" highlight="mv" caption="This step creates the `device_health` data product." >}}

Now build the first data product, as the reliability team: one row per sensor
with its health over the last hour. It joins all three sources, so it needs
data that no single source system has. Use [`CREATE MATERIALIZED
VIEW`](/sql/create-materialized-view/):

```mzsql
CREATE MATERIALIZED VIEW device_health AS
SELECT
    d.device_name,
    d.sensor_type,
    d.site,
    s.region,
    d.threshold,
    COUNT(*) AS readings,
    MAX(r.observed_at) AS last_reading_at,
    MAX(r.value) AS max_value,
    COUNT(*) FILTER (WHERE r.value > d.threshold) AS alerts
FROM readings AS r
JOIN devices AS d ON d.id = r.device_id
JOIN sites AS s ON s.site = d.site
GROUP BY d.device_name, d.sensor_type, d.site, s.region, d.threshold;
```

Materialize computes the results once, then updates them **incrementally** as
any of the three sources changes, instead of recomputing the joins and
aggregates from scratch. Query the sensors at one site:

```mzsql
SELECT * FROM device_health
WHERE site = 'site-03'
ORDER BY device_name;
```

The output should resemble the following (your results will differ):

```nofmt
 device_name | sensor_type |  site   |  region  | threshold | readings |    last_reading_at     | max_value | alerts
-------------+-------------+---------+----------+-----------+----------+------------------------+-----------+--------
 dev-0003    | vibration   | site-03 | ap-south |       171 |      213 | 2026-12-06 18:23:39+00 |    274.11 |     10
 dev-0019    | vibration   | site-03 | ap-south |       183 |      225 | 2026-12-06 18:23:36+00 |    251.55 |      3
 dev-0035    | vibration   | site-03 | ap-south |       195 |      211 | 2026-12-06 18:23:42+00 |    273.32 |      2
 ...
```

### Step 4. Subscribe to see results change

{{< highlight-diagram src="images/quickstart_architecture.svg" highlight="subscribe" caption="This step streams changes to `device_health`." >}}

[`SUBSCRIBE`](/sql/subscribe/) streams changes to a query's results as they
happen, so an agent or app can react to them instead of polling. Subscribe to
the sensors at one site:

```mzsql
SUBSCRIBE TO (
    SELECT device_name, readings, alerts
    FROM device_health
    WHERE site = 'site-03'
);
```

Toggle **Show diffs** to see each change as a retraction of the old row (`-1`)
and an insertion of the new row (`+1`). A sensor's `readings` count changes
whenever a reading arrives or drops out of the last hour, so expect a change
every second or two. The output should resemble the following (your results
will differ):

```nofmt
 mz_timestamp  | mz_diff | device_name | readings | alerts
---------------+---------+-------------+----------+--------
 1796664245478 |       1 | dev-0003    |      263 |      9
 1796664245478 |       1 | dev-0019    |      231 |      2
 ...
 1796664246000 |      -1 | dev-0035    |      218 |      2
 1796664246000 |       1 | dev-0035    |      217 |      2
 1796664247000 |      -1 | dev-0019    |      231 |      2
 1796664247000 |       1 | dev-0019    |      230 |      2
```

The first rows, all at the same `mz_timestamp`, are the current results. Each
later pair replaces one sensor's row.

To stop the subscription, click **Stop Streaming**.

### Step 5. Index the view for fast lookups

{{< highlight-diagram src="images/quickstart_architecture.svg" highlight="index" caption="This step indexes `device_health` and serves a point lookup." >}}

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

### Step 6. Reuse the data product

{{< highlight-diagram src="images/quickstart_architecture.svg" highlight="reuse" caption="This step creates the `site_status` data product on top of `device_health`." >}}

The operations team needs a view of each site, not each sensor. Instead of
joining the sources again, they build on the reliability team's
`device_health`. A sensor with 10 or more alerts in the last hour counts as at
risk:

```mzsql
CREATE MATERIALIZED VIEW site_status AS
SELECT
    site,
    region,
    COUNT(*) AS devices,
    COUNT(*) FILTER (WHERE alerts >= 10) AS devices_at_risk,
    SUM(alerts) AS alerts
FROM device_health
GROUP BY site, region;
```

The two views stay consistent with each other, even as readings arrive and
expire every second. Materialize reads every view in a query at the same
point in time (see [isolation level](/serve-results/isolation-level/)), so a
site's alerts in `site_status` always match the sum of its sensors' alerts in
`device_health`:

```mzsql
SELECT
    s.site,
    s.devices_at_risk,
    s.alerts AS site_status_alerts,
    SUM(d.alerts) AS device_health_alerts
FROM site_status AS s
JOIN device_health AS d ON d.site = s.site
WHERE s.site = 'site-03'
GROUP BY s.site, s.devices_at_risk, s.alerts;
```

The output should resemble the following (your results will differ). The two
alert columns always match:

```nofmt
  site   | devices_at_risk | site_status_alerts | device_health_alerts
---------+-----------------+--------------------+----------------------
 site-03 |               1 |                 59 |                   59
```

To see a change flow through both views, lower one sensor's threshold in the
device registry:

```mzsql
UPDATE devices SET threshold = 100 WHERE device_name = 'dev-0083';
```

Then run the previous query again. `dev-0083` now counts more of its readings
as alerts. The change flows through `device_health` into `site_status`, so both
columns rise together, and `devices_at_risk` goes up by one:

```nofmt
  site   | devices_at_risk | site_status_alerts | device_health_alerts
---------+-----------------+--------------------+----------------------
 site-03 |               2 |                184 |                  184
```

## Summary

In this quickstart, you built two live data products on simulated data:

- A materialized view, `device_health`, that joins three sources and stays up
  to date incrementally as data arrives, changes, and expires.
- A subscription that streams changes to the view as they happen.
- An index that serves point lookups on the view from memory.
- A second materialized view, `site_status`, that reuses `device_health`
  instead of joining the sources again, and stays consistent with it.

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
