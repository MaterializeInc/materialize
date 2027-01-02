// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

export const QUICKSTART_VERSION = "2";
// Each hop illustrates a dependency, not measured latency.
export const HOP_MS = 340;

export type DiagramStage = "sources" | "view" | "index" | "live";

export interface QuickstartStep {
  key: "sources" | "view" | "query" | "index" | "live";
  hint: string;
  label: string;
  title: string;
  body: string;
  stage: DiagramStage;
  action: string;
  sql: string;
  live?: {
    source: number;
    options: Connection[];
    sqlForDelay: (minutes: number) => string;
  };
}

export interface QuickstartScenario {
  key: string;
  name: string;
  sources: readonly [SourceNode, SourceNode, SourceNode];
  view: string;
  app: string;
  steps: readonly QuickstartStep[];
  example: {
    name: string;
    inbound: string;
    outbound: string;
    arrival: string;
    departure: string;
    minutes: number;
  };
  summary: string;
}

interface SourceNode {
  name: string;
  standsInFor: string;
}

const scheduledArrival = 10 * 60 + 10;
const departure = 10 * 60 + 45;
const threshold = 30;
const clock = (minutes: number) =>
  `${Math.floor(minutes / 60)}:${String(minutes % 60).padStart(2, "0")}`;

export interface Connection {
  delay: number;
  warning: boolean;
  buffer: { minutes: number; threshold: number; scheduled: number };
  note: string;
}

function connectionAt(delay: number): Connection {
  const arrival = scheduledArrival + delay;
  const minutes = departure - arrival;
  const warning = minutes < threshold;
  const result = warning
    ? "Ada needs 30 minutes."
    : minutes === threshold
      ? "Exactly 30 minutes is enough."
      : `Ada has ${minutes - threshold} minutes to spare.`;
  return {
    delay,
    buffer: { minutes, threshold, scheduled: departure - scheduledArrival },
    warning,
    note: `AX 101 arrives at ${clock(arrival)}. ${result}`,
  };
}

const connection = connectionAt(0);
const delayed = connectionAt(20);
const updateSql = (
  delay: number,
) => `-- Session 2: update the flight while session 1 listens.
UPDATE console_quickstart.flight_status
SET delay = INTERVAL '${delay} minutes'
WHERE flight = 'AX 101';`;

const lookup =
  "SELECT * FROM console_quickstart.connection_risk WHERE traveler = 'Ada Park';";

export const AIRLINE_SCENARIO: QuickstartScenario = {
  key: "airline",
  name: "Airline connections",
  sources: [
    { name: "schedules", standsInFor: "Postgres" },
    { name: "flight_status", standsInFor: "Kafka" },
    { name: "bookings", standsInFor: "Webhook" },
  ],
  view: "connection_risk",
  app: "Gate agent app",
  example: {
    name: "Ada Park",
    inbound: "AX 101",
    outbound: "AX 512",
    arrival: clock(scheduledArrival),
    departure: clock(departure),
    minutes: connection.buffer.minutes,
  },
  summary:
    "In this example, the same view answered a question about Ada’s flights and kept the gate agent’s alert list up to date.",
  steps: [
    {
      key: "sources",
      hint: "In your own project, tables appear under Data.",
      label: "Sources",
      title: "Will Ada make her connection?",
      body: "Ada needs 30 minutes to change planes. Follow her journey in five short steps to see how Materialize keeps the answer up to date.",
      stage: "sources",
      action: "Load sample data",
      sql: `CREATE SCHEMA console_quickstart;
CREATE TABLE console_quickstart.schedules (
  flight text, arrives_at timestamp,
  departs_at timestamp
);
CREATE TABLE console_quickstart.flight_status (
  flight text, delay interval
);
CREATE TABLE console_quickstart.bookings (
  traveler text, inbound text, outbound text
);

INSERT INTO console_quickstart.schedules VALUES
  ('AX 101', '2026-06-01 ${clock(scheduledArrival)}', NULL),
  ('AX 512', NULL, '2026-06-01 ${clock(departure)}');
INSERT INTO console_quickstart.flight_status VALUES
  ('AX 101', INTERVAL '0 minutes');
INSERT INTO console_quickstart.bookings VALUES
  ('Ada Park', 'AX 101', 'AX 512');`,
    },
    {
      key: "view",
      hint: "In your own project, views appear under Data.",
      label: "View",
      title: "Calculate each connection",
      body: "Join the three tables in a view. Subtract each traveler’s updated arrival time from their next departure.",
      stage: "view",
      action: "Create view",
      sql: `CREATE VIEW console_quickstart.connection_risk AS
SELECT b.traveler, b.inbound, b.outbound,
  o.departs_at - (i.arrives_at + s.delay)
    AS time_to_connect
FROM console_quickstart.bookings b
JOIN console_quickstart.schedules i
  ON i.flight = b.inbound
JOIN console_quickstart.schedules o
  ON o.flight = b.outbound
JOIN console_quickstart.flight_status s
  ON s.flight = b.inbound;`,
    },
    {
      key: "query",
      hint: "Run your own SELECT in the SQL Shell.",
      label: "Query",
      title: "Look up Ada’s flights",
      body: "Use SELECT to find Ada’s row. Without an index, the cluster computes the join when you ask.",
      stage: "view",
      action: "Run sample query",
      sql: lookup,
    },
    {
      key: "index",
      hint: "In your own project, open a view under Data to see its indexes.",
      label: "Index",
      title: "Keep the answer ready",
      body: "Index the view by traveler. This cluster keeps the results current in memory so it can look up Ada by name.",
      stage: "index",
      action: "Create index",
      sql: `CREATE INDEX connection_risk_idx
ON console_quickstart.connection_risk (traveler);

${lookup}`,
    },
    {
      key: "live",
      hint: "Try SUBSCRIBE in the SQL Shell.",
      label: "Live updates",
      title: "What if the flight is late?",
      body: "The gate app uses SUBSCRIBE to track connections under 30 minutes in the same view.",
      stage: "live",
      action: `Delay AX 101 by ${delayed.delay} min`,
      live: {
        source: 1,
        options: [connection, connectionAt(5), delayed],
        sqlForDelay: updateSql,
      },
      sql: `-- Session 1: leave open, then cancel when done.
SUBSCRIBE (
  SELECT * FROM console_quickstart.connection_risk
  WHERE time_to_connect < INTERVAL '${threshold} minutes'
);`,
    },
  ],
};

export const DEFAULT_SCENARIO = AIRLINE_SCENARIO;
