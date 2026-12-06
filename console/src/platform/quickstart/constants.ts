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
 * The quickstart's scenario: an airline hub where travelers connect between
 * flights. Schedules, delays and bookings live in three systems, and the tour
 * joins them into one view that says who will miss their connection.
 */

/** Sent with every analytics event, so that funnels can be compared across redesigns. */
export const QUICKSTART_VERSION = "3.0.0";

export const QUICKSTART_DATABASE = "materialize";
export const QUICKSTART_SCHEMA = "console_quickstart";
export const LIVE_VIEW_NAME = "connection_risk";
export const LIVE_VIEW_INDEX_NAME = "connection_risk_idx";
/** A second index on the same view, for finding everyone with a given status. */
export const STATUS_INDEX_NAME = "connection_risk_status_idx";
/** The second view: later flights with seats, for travelers in trouble. */
export const OPTIONS_VIEW_NAME = "rebooking_options";
export const OPTIONS_VIEW_INDEX_NAME = "rebooking_options_idx";

/** The cluster a new environment comes with, and the name the tour creates otherwise. */
export const QUICKSTART_CLUSTER = "quickstart";

export type SourceId = "schedules" | "flight_status" | "bookings";

export interface DemoSource {
  id: SourceId;
  /** The kind of system this table stands in for. */
  standsInFor: string;
}

export const DEMO_SOURCES: readonly DemoSource[] = [
  { id: "schedules", standsInFor: "Postgres" },
  { id: "flight_status", standsInFor: "Kafka" },
  { id: "bookings", standsInFor: "Webhook" },
];

export interface Flight {
  flight: string;
  route: string;
  /** The airport the flight lands at. */
  destination: string;
  /** Scheduled arrival at the hub as HH:MM, for inbound flights. */
  arrivesAt?: string;
  /** Scheduled departure from the hub as HH:MM, for outbound flights. */
  departsAt?: string;
  /** Seats still open when the tour starts. */
  seatsLeft: number;
}

export const FLIGHTS: readonly Flight[] = [
  {
    flight: "AX 101",
    route: "SFO→DEN",
    destination: "DEN",
    arrivesAt: "14:05",
    seatsLeft: 0,
  },
  {
    flight: "AX 230",
    route: "BOS→DEN",
    destination: "DEN",
    arrivesAt: "14:20",
    seatsLeft: 0,
  },
  {
    flight: "AX 377",
    route: "SEA→DEN",
    destination: "DEN",
    arrivesAt: "14:40",
    seatsLeft: 0,
  },
  {
    flight: "AX 512",
    route: "DEN→JFK",
    destination: "JFK",
    departsAt: "15:10",
    seatsLeft: 4,
  },
  {
    flight: "AX 640",
    route: "DEN→MIA",
    destination: "MIA",
    departsAt: "15:30",
    seatsLeft: 6,
  },
  {
    flight: "AX 718",
    route: "DEN→LHR",
    destination: "LHR",
    departsAt: "16:00",
    seatsLeft: 9,
  },
  {
    flight: "AX 514",
    route: "DEN→JFK",
    destination: "JFK",
    departsAt: "16:40",
    seatsLeft: 3,
  },
  {
    flight: "AX 642",
    route: "DEN→MIA",
    destination: "MIA",
    departsAt: "17:05",
    seatsLeft: 2,
  },
  {
    flight: "AX 516",
    route: "DEN→JFK",
    destination: "JFK",
    departsAt: "18:15",
    seatsLeft: 12,
  },
  {
    flight: "AX 720",
    route: "DEN→LHR",
    destination: "LHR",
    departsAt: "19:30",
    seatsLeft: 6,
  },
];

/** The later departures a traveler can be moved to. Their seats sell live. */
export const LATER_FLIGHTS = ["AX 514", "AX 642", "AX 516", "AX 720"];

/** The flights whose delays change during the tour. */
export const INBOUND_FLIGHTS = FLIGHTS.filter((f) => f.arrivesAt).map(
  (f) => f.flight,
);

/**
 * Bookings loaded on top of the named ones, so that the views have enough
 * rows for the difference an index makes to be visible.
 */
export const BACKGROUND_BOOKINGS = 500_000;
/** How many of them one INSERT writes. Each batch moves the progress bar. */
export const SEED_BATCH_SIZE = 50_000;
/**
 * The flights the background bookings connect between, in each direction.
 * They land hours before they leave, so every one of them stays on track.
 */
export const BACKGROUND_FLIGHTS = 60;
/** New background bookings written on each tick of the live feed. */
export const FEED_BOOKINGS_PER_TICK = 40;

/** The day the demo schedule is set on. Only the times of day matter. */
export const SCHEDULE_DATE = "2026-01-01";

export type Tier = "Platinum" | "Gold" | "Basic";

export interface Booking {
  traveler: string;
  tier: Tier;
  inbound: string;
  outbound: string;
}

export const BOOKINGS: readonly Booking[] = [
  {
    traveler: "Priya Shah",
    tier: "Gold",
    inbound: "AX 101",
    outbound: "AX 718",
  },
  {
    traveler: "Marcus Lee",
    tier: "Basic",
    inbound: "AX 230",
    outbound: "AX 512",
  },
  {
    traveler: "Elena Ruiz",
    tier: "Platinum",
    inbound: "AX 377",
    outbound: "AX 640",
  },
  {
    traveler: "Tom Becker",
    tier: "Basic",
    inbound: "AX 101",
    outbound: "AX 512",
  },
  {
    traveler: "Aisha Khan",
    tier: "Gold",
    inbound: "AX 230",
    outbound: "AX 718",
  },
];

/** The delay each inbound flight starts with, in minutes. */
export const INITIAL_DELAYS: Readonly<Record<string, number>> = {
  "AX 101": 0,
  "AX 230": 5,
  "AX 377": 0,
};

/** Travelers who book and cancel while the tour runs. */
export const LIVE_BOOKINGS: readonly Booking[] = [
  { traveler: "Noah Kim", tier: "Gold", inbound: "AX 230", outbound: "AX 640" },
  {
    traveler: "Sofia Rossi",
    tier: "Platinum",
    inbound: "AX 101",
    outbound: "AX 640",
  },
  {
    traveler: "Liam Chen",
    tier: "Basic",
    inbound: "AX 377",
    outbound: "AX 512",
  },
];

/** Every traveler the tour names: the ones its table follows. */
export const NAMED_TRAVELERS = [...BOOKINGS, ...LIVE_BOOKINGS].map(
  (b) => b.traveler,
);

export type FeedEvent =
  | { kind: "delay"; flight: string; minutes: number }
  | { kind: "seats"; flight: string; seatsLeft: number }
  | { kind: "book"; booking: Booking }
  | { kind: "cancel"; traveler: string };

const [NOAH, SOFIA, LIAM] = LIVE_BOOKINGS;

/**
 * The changes the browser plays in a loop, standing in for two streams:
 * flight status (delays and seats sold) and bookings. The delays stay small enough that nobody misses
 * a connection until the user delays a flight themselves, and every traveler
 * who books has cancelled again, and every seat count is back where it began,
 * by the end of the loop.
 */
export const LIVE_FEED: readonly FeedEvent[] = [
  { kind: "delay", flight: "AX 377", minutes: 10 },
  { kind: "seats", flight: "AX 514", seatsLeft: 2 },
  { kind: "book", booking: NOAH },
  { kind: "delay", flight: "AX 101", minutes: 15 },
  { kind: "book", booking: SOFIA },
  { kind: "seats", flight: "AX 642", seatsLeft: 1 },
  { kind: "delay", flight: "AX 230", minutes: 20 },
  { kind: "cancel", traveler: NOAH.traveler },
  { kind: "delay", flight: "AX 377", minutes: 15 },
  { kind: "seats", flight: "AX 514", seatsLeft: 1 },
  { kind: "book", booking: LIAM },
  { kind: "delay", flight: "AX 101", minutes: 10 },
  { kind: "cancel", traveler: SOFIA.traveler },
  { kind: "delay", flight: "AX 230", minutes: 15 },
  { kind: "seats", flight: "AX 642", seatsLeft: 2 },
  { kind: "cancel", traveler: LIAM.traveler },
  { kind: "seats", flight: "AX 514", seatsLeft: 3 },
];

/** The most named travelers booked at any one moment of the feed's loop. */
export const MAX_NAMED_TRAVELERS = LIVE_FEED.reduce(
  ({ booked, most }, event) => {
    const now =
      event.kind === "book"
        ? booked + 1
        : event.kind === "cancel"
          ? booked - 1
          : booked;
    return { booked: now, most: Math.max(most, now) };
  },
  { booked: BOOKINGS.length, most: BOOKINGS.length },
).most;

export const LIVE_FEED_INTERVAL_MS = 2000;
/** The feed stops by itself after this long, in case the tour is left open. */
export const LIVE_FEED_MAX_RUNTIME_MS = 15 * 60 * 1000;

/** The delays the user can send in the last step, in minutes. */
export const DELAY_CHOICES = [30, 60, 90] as const;

/** A layover shorter than this many minutes is at risk, and too short to rebook onto. */
export const AT_RISK_BELOW_MINUTES = 45;

export interface QuickstartStep {
  title: string;
  /** The short form shown in the list on the first screen. */
  summary: string;
  body: string;
}

/** The tour's steps, in order. Step numbers shown to the user start at 1. */
export const QUICKSTART_STEPS: readonly QuickstartStep[] = [
  {
    title: "Create a cluster",
    summary: "Create a cluster",
    body: "A cluster is the compute that runs everything you build: it ingests sources and keeps views up to date. It is isolated, so this work never slows down anything else in your environment.",
  },
  {
    title: "Connect three sources",
    summary: "Connect three sources",
    body: "Schedules sit in an operational database, delay updates stream in on Kafka, and bookings arrive through a webhook from the booking site. Three systems, changing at very different speeds.",
  },
  {
    title: "Join them into live answers",
    summary: "Join them into views",
    body: "Join all three into one view: for every traveler, their connection, how long the layover is after delays, and whether they will make it. A second view builds on the first: for anyone in trouble, the later flights that still have seats.",
  },
  {
    title: "Index them to keep them live",
    summary: "Index them to keep them live",
    body: "A view on its own is computed when you query it: every query joins all the bookings again, and the answer is stale as soon as it returns. Indexing the views keeps their results in memory, updated incrementally as each source changes.",
  },
  {
    title: "Delay a flight, then help a traveler rebook",
    summary: "Change a source and serve the answer",
    body: "Push a delay onto an inbound flight. It flows through both views at once, so whoever asks gets the current answer and current options.",
  },
];

export const STEP_COUNT = QUICKSTART_STEPS.length;
/** The screen after the last step, where the user picks what to do next. */
export const NEXT_STEPS_SCREEN = STEP_COUNT + 1;
