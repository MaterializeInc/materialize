// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * The SQL the quickstart runs. Statements are built twice from the same text:
 * fully qualified to run, since the console's HTTP session has a system search
 * path, and unqualified to show, since that is what a person would type.
 */

import { sql } from "kysely";

import {
  AT_RISK_BELOW_MINUTES,
  BACKGROUND_BOOKINGS,
  BACKGROUND_FLIGHTS,
  Booking,
  BOOKINGS,
  FEED_BOOKINGS_PER_TICK,
  FLIGHTS,
  INBOUND_FLIGHTS,
  INITIAL_DELAYS,
  LIVE_BOOKINGS,
  LIVE_VIEW_INDEX_NAME,
  LIVE_VIEW_NAME,
  NAMED_TRAVELERS,
  OPTIONS_VIEW_INDEX_NAME,
  OPTIONS_VIEW_NAME,
  QUICKSTART_CLUSTER,
  QUICKSTART_DATABASE,
  QUICKSTART_SCHEMA,
  SCHEDULE_DATE,
  SourceId,
  STATUS_INDEX_NAME,
  Tier,
} from "./constants";

export const QUALIFIED_SCHEMA = `${QUICKSTART_DATABASE}.${QUICKSTART_SCHEMA}`;

export interface StatementOptions {
  /** Qualifies object names and makes the statement safe to run twice. */
  forExecution: boolean;
}

const namespace = ({ forExecution }: StatementOptions) =>
  forExecution ? `${QUALIFIED_SCHEMA}.` : "";

const ifNotExists = ({ forExecution }: StatementOptions) =>
  forExecution ? "IF NOT EXISTS " : "";

/** Quotes a string as a SQL literal. */
export const literal = (value: string) => `'${value.replaceAll("'", "''")}'`;

const nullable = (value: string | undefined) =>
  value === undefined ? "NULL" : literal(value);

/** Joins statements the way they would be typed into a SQL client. */
export function formatStatements(statements: string[]) {
  return statements.map((statement) => `${statement};`).join("\n");
}

/** Leaves the cluster as it is if the environment already has one by this name. */
export function createClusterStatement(size: string) {
  return `CREATE CLUSTER IF NOT EXISTS ${QUICKSTART_CLUSTER}\n  (SIZE = ${literal(size)})`;
}

/**
 * What connecting the three systems looks like with real data. Shown only:
 * the tour has no such systems to reach, so it runs
 * {@link createTableStatements} and writes the rows from the browser.
 */
export function displaySourceStatements() {
  return formatStatements([
    "CREATE SOURCE ops FROM POSTGRES CONNECTION pg\n  (PUBLICATION 'mz_source') FOR TABLES (schedules)",
    "CREATE SOURCE flight_status FROM KAFKA CONNECTION kafka\n  (TOPIC 'flight-status') FORMAT JSON",
    "CREATE SOURCE bookings FROM WEBHOOK BODY FORMAT JSON",
  ]);
}

const TABLE_COLUMNS: Record<SourceId, string> = {
  schedules:
    "(flight text, route text, destination text,\n   departs_at timestamp, arrives_at timestamp)",
  flight_status: "(flight text, delay_min int, seats_left int)",
  bookings: "(traveler text, tier text, inbound text, outbound text)",
};

/** One CREATE TABLE per demo source. */
export function createTableStatements(options: StatementOptions) {
  return (Object.keys(TABLE_COLUMNS) as SourceId[]).map(
    (table) =>
      `CREATE TABLE ${ifNotExists(options)}${namespace(options)}${table}\n  ${TABLE_COLUMNS[table]}`,
  );
}

/**
 * Drops the demo tables, and with them anything built on an earlier copy, so
 * that connecting the sources always starts from empty tables.
 */
export function dropTableStatements() {
  return (Object.keys(TABLE_COLUMNS) as SourceId[]).map(
    (table) => `DROP TABLE IF EXISTS ${QUALIFIED_SCHEMA}.${table} CASCADE`,
  );
}

export function createSchemaStatement() {
  return `CREATE SCHEMA IF NOT EXISTS ${QUALIFIED_SCHEMA}`;
}

const timestamp = (time: string | undefined) =>
  nullable(time && `${SCHEDULE_DATE} ${time}`);

const bookingValues = (b: Booking) =>
  `(${literal(b.traveler)}, ${literal(b.tier)}, ${literal(b.inbound)}, ${literal(b.outbound)})`;

export function cancelBookingStatement(traveler: string) {
  return `DELETE FROM ${QUALIFIED_SCHEMA}.bookings WHERE traveler = ${literal(traveler)}`;
}

/**
 * Cancels whatever the travelers who book during the tour still hold. Run
 * before the feed starts, so that a loop cut short does not book them twice.
 */
export function cancelLiveBookingsStatement() {
  return `DELETE FROM ${QUALIFIED_SCHEMA}.bookings WHERE traveler IN (${LIVE_BOOKINGS.map((b) => literal(b.traveler)).join(", ")})`;
}

/** Books one of the named travelers. */
export function addBookingStatement(booking: Booking) {
  return `INSERT INTO ${QUALIFIED_SCHEMA}.bookings VALUES ${bookingValues(booking)}`;
}

/** Writes the scenario's named flights and travelers into the empty tables. */
export function seedStatements() {
  const rows: Record<SourceId, string[]> = {
    schedules: FLIGHTS.map(
      (f) =>
        `(${literal(f.flight)}, ${literal(f.route)}, ${literal(f.destination)}, ${timestamp(f.departsAt)}, ${timestamp(f.arrivesAt)})`,
    ),
    flight_status: FLIGHTS.map(
      (f) =>
        `(${literal(f.flight)}, ${INITIAL_DELAYS[f.flight] ?? 0}, ${f.seatsLeft})`,
    ),
    bookings: BOOKINGS.map(bookingValues),
  };
  return (Object.keys(rows) as SourceId[]).map(
    (table) =>
      `INSERT INTO ${QUALIFIED_SCHEMA}.${table} VALUES ${rows[table].join(", ")}`,
  );
}

const arrayPick = (values: readonly string[]) =>
  `(ARRAY[${values.map(literal).join(", ")}])[g % ${values.length} + 1]`;
const airport = arrayPick([
  "ORD",
  "ATL",
  "DFW",
  "LAX",
  "PHX",
  "MSP",
  "SLC",
  "PDX",
]);
/**
 * Where the evening flights go: nowhere a booked flight goes, so that they
 * are nobody's rebooking option and a seat sold on one changes one row.
 */
const eveningAirport = arrayPick(["HNL", "ANC", "BOI", "ABQ"]);

/**
 * Background flight numbers: AX 1001 and up fly in, AX 2001 and up fly out,
 * and AX 3001 and up leave in the evening with nobody booked on them yet.
 */
const INBOUND_BASE = 1000;
const OUTBOUND_BASE = 2000;
const EVENING_BASE = 3000;

/**
 * The flights the background bookings connect between. Inbound ones land
 * before noon and outbound ones leave after 15:00, so none of these
 * connections is ever at risk, and none flies where a named traveler is
 * going, so none shows up as a rebooking option.
 */
export function backgroundFlightStatements() {
  const series = `generate_series(1, ${BACKGROUND_FLIGHTS}) g`;
  return [
    `INSERT INTO ${QUALIFIED_SCHEMA}.schedules
SELECT 'AX ' || ${INBOUND_BASE} + g, ${airport} || '→DEN', 'DEN', NULL::timestamp,
  timestamp '${SCHEDULE_DATE} 11:00' + g * interval '1 minute'
FROM ${series}`,
    `INSERT INTO ${QUALIFIED_SCHEMA}.schedules
SELECT 'AX ' || ${OUTBOUND_BASE} + g, 'DEN→' || ${airport}, ${airport},
  timestamp '${SCHEDULE_DATE} 15:00' + g * interval '2 minutes', NULL::timestamp
FROM ${series}`,
    `INSERT INTO ${QUALIFIED_SCHEMA}.schedules
SELECT 'AX ' || ${EVENING_BASE} + g, 'DEN→' || ${eveningAirport}, ${eveningAirport},
  timestamp '${SCHEDULE_DATE} 19:00' + g * interval '2 minutes', NULL::timestamp
FROM ${series}`,
    `INSERT INTO ${QUALIFIED_SCHEMA}.flight_status
SELECT 'AX ' || base + g, 0, 20 + g
FROM ${series}, (VALUES (${INBOUND_BASE}), (${OUTBOUND_BASE}), (${EVENING_BASE})) b (base)`,
  ];
}

const FIRST_NAMES = [
  "Ana",
  "Ben",
  "Chloe",
  "Dev",
  "Emma",
  "Farid",
  "Grace",
  "Hiro",
  "Ines",
  "Jonas",
  "Kira",
  "Leo",
  "Maya",
  "Nico",
  "Olga",
  "Pablo",
  "Quinn",
  "Rosa",
  "Sam",
  "Tara",
  "Umar",
  "Vera",
  "Wade",
  "Xena",
  "Yusuf",
  "Zoe",
  "Amir",
  "Bea",
  "Cruz",
  "Dana",
  "Eli",
  "Faye",
  "Gus",
  "Hana",
  "Ivan",
  "Jade",
  "Kofi",
  "Lena",
  "Milo",
  "Nora",
  "Omar",
  "Pia",
  "Reza",
  "Sana",
  "Theo",
  "Uma",
  "Vik",
];
const LAST_NAMES = [
  "Abe",
  "Bauer",
  "Costa",
  "Diaz",
  "Evans",
  "Fischer",
  "Garcia",
  "Haddad",
  "Ito",
  "Jensen",
  "Kowalski",
  "Lopez",
  "Mbeki",
  "Nguyen",
  "Okafor",
  "Patel",
  "Quist",
  "Reyes",
  "Sato",
  "Tanaka",
  "Ueda",
  "Volkov",
  "Wong",
  "Xu",
  "Yilmaz",
  "Zhang",
  "Adler",
  "Brandt",
  "Cohen",
  "Dubois",
  "Eze",
  "Fontana",
  "Greene",
  "Horvat",
  "Iyer",
  "Jung",
  "Klein",
  "Larsen",
  "Moreau",
  "Novak",
  "Ortiz",
  "Pereira",
  "Rahman",
  "Silva",
  "Tran",
  "Usman",
  "Vargas",
  "Weber",
  "Yamada",
  "Zapata",
  "Ahn",
  "Bianchi",
  "Cruz",
];
const TIERS: Tier[] = ["Basic", "Basic", "Basic", "Gold", "Platinum"];

const pick = (values: readonly string[], index: string) =>
  `(ARRAY[${values.map(literal).join(", ")}])[${index} % ${values.length} + 1]`;

/**
 * Background bookings numbered `first` to `last`, generated by Materialize
 * rather than sent from the browser. The three parts of a name cycle at
 * lengths with no common factor, so names take a long time to repeat.
 */
export function backgroundBookingsStatement(first: number, last: number) {
  return `INSERT INTO ${QUALIFIED_SCHEMA}.bookings
SELECT ${pick(FIRST_NAMES, "g")} || ' ' || chr(65 + g % 26) || '. ' || ${pick(LAST_NAMES, "g")},
  ${pick(TIERS, "g")},
  'AX ' || ${INBOUND_BASE} + g % ${BACKGROUND_FLIGHTS} + 1,
  'AX ' || ${OUTBOUND_BASE} + g / ${BACKGROUND_FLIGHTS} % ${BACKGROUND_FLIGHTS} + 1
FROM generate_series(${Math.trunc(first)}, ${Math.trunc(last)}) g`;
}

/** The background bookings in batches, each with the number loaded after it. */
export function backgroundSeedBatches(batchSize: number) {
  const batches: Array<{ statement: string; loaded: number }> = [];
  for (let first = 1; first <= BACKGROUND_BOOKINGS; first += batchSize) {
    const last = Math.min(first + batchSize - 1, BACKGROUND_BOOKINGS);
    batches.push({
      statement: backgroundBookingsStatement(first, last),
      loaded: last,
    });
  }
  return batches;
}

/**
 * What the live feed writes on each tick besides its named events: a batch of
 * new bookings, and seats selling on some of the evening flights. Those have
 * no bookings, so a seat sold there is one changed row and not a change to
 * every connection that joins the flight.
 */
export function churnStatements(tick: number) {
  const first = BACKGROUND_BOOKINGS + tick * FEED_BOOKINGS_PER_TICK + 1;
  const digits = [tick % 10, (tick + 5) % 10].map((d) => literal(String(d)));
  return [
    backgroundBookingsStatement(first, first + FEED_BOOKINGS_PER_TICK - 1),
    `UPDATE ${QUALIFIED_SCHEMA}.flight_status SET seats_left = seats_left % 99 + 1 WHERE flight LIKE 'AX ${EVENING_BASE / 1000}___' AND right(flight, 1) IN (${digits.join(", ")})`,
  ];
}

export function createViewStatement(options: StatementOptions) {
  const ns = namespace(options);
  return `CREATE VIEW ${ifNotExists(options)}${ns}${LIVE_VIEW_NAME} AS
WITH c AS (
  SELECT b.traveler, b.tier, b.inbound, b.outbound,
    -- Scheduled layover in minutes, moved by the
    -- current delay on each of the two flights.
    EXTRACT(EPOCH FROM
      o.departs_at - i.arrives_at)::int / 60
      + coalesce(od.delay_min, 0)
      - coalesce(id.delay_min, 0) AS layover_min
  FROM ${ns}bookings b
  -- Each booking's two flights, from the schedule.
  JOIN ${ns}schedules i ON i.flight = b.inbound
  JOIN ${ns}schedules o ON o.flight = b.outbound
  -- Their live delays. A flight with no status
  -- row yet counts as on time.
  LEFT JOIN ${ns}flight_status id ON id.flight = b.inbound
  LEFT JOIN ${ns}flight_status od ON od.flight = b.outbound
)
-- Turn the layover into an answer.
SELECT *, CASE
    WHEN layover_min < 0 THEN 'will miss'
    WHEN layover_min < ${AT_RISK_BELOW_MINUTES} THEN 'at risk'
    ELSE 'on track' END AS status
FROM c`;
}

/**
 * Builds on the first view: for each traveler who is not on track, the later
 * flights to the same place that they could make and that still have seats.
 */
export function createOptionsViewStatement(options: StatementOptions) {
  const ns = namespace(options);
  return `CREATE VIEW ${ifNotExists(options)}${ns}${OPTIONS_VIEW_NAME} AS
WITH alt AS (
  SELECT r.traveler, a.flight,
    to_char(a.departs_at, 'HH24:MI') AS departs,
    -- Time to make the later flight, after the
    -- inbound flight's delay.
    EXTRACT(EPOCH FROM
      a.departs_at - i.arrives_at)::int / 60
      - coalesce(id.delay_min, 0) AS layover_min,
    s.seats_left
  -- Builds on the first view.
  FROM ${ns}${LIVE_VIEW_NAME} r
  JOIN ${ns}schedules i ON i.flight = r.inbound
  JOIN ${ns}schedules o ON o.flight = r.outbound
  -- Later flights to the same destination.
  JOIN ${ns}schedules a ON a.destination = o.destination
    AND a.departs_at > o.departs_at
  JOIN ${ns}flight_status s ON s.flight = a.flight
  LEFT JOIN ${ns}flight_status id ON id.flight = r.inbound
  -- Only for travelers in trouble, and only
  -- flights that still have seats.
  WHERE r.status <> 'on track' AND s.seats_left > 0
)
-- Keep the options with a safe layover.
SELECT * FROM alt WHERE layover_min >= ${AT_RISK_BELOW_MINUTES}`;
}

const OPTIONS_VIEW_COMMENT =
  "For each traveler whose connection is at risk or will be missed: the later flights to the same destination that still have seats, with the departure time, the layover in minutes and the seats left.";

export function optionsCommentStatement() {
  return `COMMENT ON VIEW ${QUALIFIED_SCHEMA}.${OPTIONS_VIEW_NAME} IS ${literal(OPTIONS_VIEW_COMMENT)}`;
}

const LIVE_VIEW_COMMENT =
  "One row per traveler with a connection: their inbound and outbound flights, the layover in minutes after current delays, and whether they will make it.";

/** Describes the view to agents, which see it as a data product. */
export function commentStatement() {
  return `COMMENT ON VIEW ${QUALIFIED_SCHEMA}.${LIVE_VIEW_NAME} IS ${literal(LIVE_VIEW_COMMENT)}`;
}

/**
 * Indexes keyed by what the views are looked up by: a traveler's name in
 * both, and in the first also the status, to find everyone in trouble.
 */
export function createIndexStatements(
  cluster: string,
  options: StatementOptions,
) {
  return [
    [LIVE_VIEW_INDEX_NAME, LIVE_VIEW_NAME, "traveler"],
    [STATUS_INDEX_NAME, LIVE_VIEW_NAME, "status"],
    [OPTIONS_VIEW_INDEX_NAME, OPTIONS_VIEW_NAME, "traveler"],
  ].map(
    ([index, view, column]) =>
      `CREATE INDEX ${ifNotExists(options)}${index}
  IN CLUSTER ${cluster} ON ${namespace(options)}${view} (${column})`,
  );
}

export function updateSeatsStatement(flight: string, seatsLeft: number) {
  return `UPDATE ${QUALIFIED_SCHEMA}.flight_status SET seats_left = ${Math.max(0, Math.trunc(seatsLeft))} WHERE flight = ${literal(flight)}`;
}

export function updateDelayStatement(
  flight: string,
  minutes: number,
  options: StatementOptions,
) {
  return `UPDATE ${namespace(options)}flight_status SET delay_min = ${Math.trunc(minutes)} WHERE flight = ${literal(flight)}`;
}

/**
 * Drops only what the quickstart created. The schema comes last and is
 * dropped without CASCADE, so it survives if the user put something in it.
 */
export function cleanupStatements({ dropCluster }: { dropCluster: boolean }) {
  return [
    `DROP VIEW IF EXISTS ${QUALIFIED_SCHEMA}.${OPTIONS_VIEW_NAME}`,
    `DROP VIEW IF EXISTS ${QUALIFIED_SCHEMA}.${LIVE_VIEW_NAME}`,
    `DROP TABLE IF EXISTS ${QUALIFIED_SCHEMA}.schedules`,
    `DROP TABLE IF EXISTS ${QUALIFIED_SCHEMA}.flight_status`,
    `DROP TABLE IF EXISTS ${QUALIFIED_SCHEMA}.bookings`,
    ...(dropCluster ? [`DROP CLUSTER IF EXISTS ${QUICKSTART_CLUSTER}`] : []),
    `DROP SCHEMA IF EXISTS ${QUALIFIED_SCHEMA}`,
  ];
}

/** The cleanup as shown to the user. */
export function displayCleanup({ dropCluster }: { dropCluster: boolean }) {
  return formatStatements([
    ...(dropCluster ? [`DROP CLUSTER ${QUICKSTART_CLUSTER} CASCADE`] : []),
    "DROP TABLE schedules, flight_status,\n  bookings CASCADE",
  ]);
}

export type ConnectionStatus = "will miss" | "at risk" | "on track";

export interface ConnectionRiskRow {
  traveler: string;
  tier: Tier;
  inbound: string;
  outbound: string;
  /** Minutes between arriving and departing, after delays. Negative if missed. */
  layoverMin: number;
  status: ConnectionStatus;
}

/** The live view's columns, in the order `SELECT *` returns them. */
export const CONNECTION_RISK_COLUMNS = [
  "traveler",
  "tier",
  "inbound",
  "outbound",
  "layover_min",
  "status",
] as const;

type RawConnectionRisk = Record<
  (typeof CONNECTION_RISK_COLUMNS)[number],
  unknown
>;

export function toConnectionRiskRow(row: RawConnectionRisk): ConnectionRiskRow {
  return {
    traveler: String(row.traveler),
    tier: String(row.tier) as Tier,
    inbound: String(row.inbound),
    outbound: String(row.outbound),
    layoverMin: Number(row.layover_min),
    status: String(row.status) as ConnectionStatus,
  };
}

const VIEW = `${QUALIFIED_SCHEMA}.${LIVE_VIEW_NAME}`;
const WATCHED_INBOUND = INBOUND_FLIGHTS.map(literal).join(", ");

/**
 * The travelers the tour follows, looked up by name. The view holds every
 * booking; these are the rows that fit on screen. Once the view is indexed
 * by traveler this is a handful of lookups instead of a join of everything.
 */
export const connectionRiskQuery = sql<RawConnectionRisk>`SELECT ${sql.raw(
  CONNECTION_RISK_COLUMNS.join(", "),
)} FROM ${sql.raw(VIEW)} WHERE traveler IN (${sql.raw(NAMED_TRAVELERS.map(literal).join(", "))})`;

/** A row count with a constant key, so that it can be subscribed to. */
export interface CountRow {
  k: unknown;
  n: unknown;
}

export const connectionRiskCountQuery = sql<CountRow>`SELECT 1 AS k, count(*) AS n FROM ${sql.raw(VIEW)}`;

/**
 * What the connection desk reads to answer a question, as plain SQL. Each
 * query filters on a column the views are indexed by.
 */
export const agentSql = {
  statusCounts: () => `SELECT status, count(*) FROM ${VIEW} GROUP BY status`,
  /** Everyone who is not on track. */
  troubled: () =>
    `SELECT ${CONNECTION_RISK_COLUMNS.join(", ")} FROM ${VIEW} WHERE status IN ('will miss', 'at risk') LIMIT 50`,
  /** The travelers with one of these exact names. */
  named: (names: string[]) =>
    `SELECT ${CONNECTION_RISK_COLUMNS.join(", ")} FROM ${VIEW} WHERE traveler IN (${names.map(literal).join(", ")}) LIMIT 20`,
  options: () =>
    `SELECT ${OPTIONS_COLUMNS.join(", ")} FROM ${QUALIFIED_SCHEMA}.${OPTIONS_VIEW_NAME} LIMIT 200`,
};

/** A later flight a traveler in trouble could be moved to. */
export interface OptionRow {
  traveler: string;
  flight: string;
  /** Scheduled departure as HH:MM. */
  departs: string;
  /** Minutes the traveler would have to make it, after delays. */
  layoverMin: number;
  seatsLeft: number;
}

/** The options view's columns, in the order `SELECT *` returns them. */
export const OPTIONS_COLUMNS = [
  "traveler",
  "flight",
  "departs",
  "layover_min",
  "seats_left",
] as const;

type RawOption = Record<(typeof OPTIONS_COLUMNS)[number], unknown>;

export function toOptionRow(row: RawOption): OptionRow {
  return {
    traveler: String(row.traveler),
    flight: String(row.flight),
    departs: String(row.departs),
    layoverMin: Number(row.layover_min),
    seatsLeft: Number(row.seats_left),
  };
}

/** The named travelers' bookings: those on the three watched inbound flights. */
export const bookingsQuery = sql<{
  traveler: string;
  inbound: string;
  outbound: string;
}>`SELECT traveler, inbound, outbound FROM ${sql.raw(`${QUALIFIED_SCHEMA}.bookings`)} WHERE inbound IN (${sql.raw(WATCHED_INBOUND)})`;

export const bookingsCountQuery = sql<CountRow>`SELECT 1 AS k, count(*) AS n FROM ${sql.raw(`${QUALIFIED_SCHEMA}.bookings`)}`;

export const flightStatusQuery = sql<{
  flight: string;
  delay_min: unknown;
  seats_left: unknown;
}>`SELECT flight, delay_min, seats_left FROM ${sql.raw(`${QUALIFIED_SCHEMA}.flight_status`)}`;
