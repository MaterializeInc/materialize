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
 * The numbers the tour shows next to its live data: how fast each source is
 * changing, how long a change takes to reach the indexed view, and how long
 * reads take. All of them are measured in the browser from real traffic.
 */

import { atom } from "jotai";

import { SourceId } from "./constants";

/** Changes per second seen on each source, averaged over the window. */
export type SourceRates = Record<SourceId, number>;

export const SOURCE_RATE_WINDOW_MS = 10_000;

export interface BookingRow {
  traveler: string;
  inbound: string;
  outbound: string;
}

export interface SourceData {
  /** Each inbound flight's delay in minutes. */
  delays: Record<string, number>;
  /** Each flight's open seats. */
  seats: Record<string, number>;
  /** The named travelers' bookings. */
  bookings: BookingRow[];
  /** How many rows the bookings table has, once counted. */
  bookingCount: number | undefined;
}

/** The live contents of the changing sources, while the tour watches them. */
export const sourceDataAtom = atom<SourceData | undefined>(undefined);
export const sourceRatesAtom = atom<SourceRates | undefined>(undefined);

/**
 * How long the last source change took to show up in the indexed view, in
 * milliseconds: from the browser sending the write to the view's subscription
 * delivering the new result.
 */
export const changeLatencyAtom = atom<number | undefined>(undefined);

/**
 * How long the last query of the view took before it was indexed, in
 * milliseconds, kept to set beside the same query once it is.
 */
export const unindexedQueryMsAtom = atom<number | undefined>(undefined);

/** How long the agent's last read through the MCP server took, in milliseconds. */
export const agentReadMsAtom = atom<number | undefined>(undefined);

let lastWriteAt: number | undefined;
let discardTimer: ReturnType<typeof setTimeout> | undefined;

/** How long after a write returns its change may still arrive and be timed. */
const SETTLE_MS = 1500;

/** Call just before writing to a source, to time the change end to end. */
export function markSourceWrite() {
  clearTimeout(discardTimer);
  lastWriteAt = performance.now();
}

/**
 * Call when the write has returned. A write that changed nothing produces no
 * new result, so its timing is dropped rather than charged to a later change.
 */
export function settleSourceWrite() {
  const settled = lastWriteAt;
  clearTimeout(discardTimer);
  discardTimer = setTimeout(() => {
    if (lastWriteAt === settled) lastWriteAt = undefined;
  }, SETTLE_MS);
}

/**
 * Call when the view's result changes. Returns the time since the write that
 * caused it, or undefined if no write is being timed.
 */
export function takeWriteLatency(): number | undefined {
  if (lastWriteAt === undefined) return undefined;
  const elapsed = performance.now() - lastWriteAt;
  lastWriteAt = undefined;
  return elapsed;
}

/** How many keys were added, removed or given a new value. */
export function countChanges(
  previous: ReadonlyMap<string, string>,
  next: ReadonlyMap<string, string>,
) {
  let changes = 0;
  for (const [key, value] of next) {
    if (previous.get(key) !== value) changes += 1;
  }
  for (const key of previous.keys()) {
    if (!next.has(key)) changes += 1;
  }
  return changes;
}

/** The rate of the events that fall inside the window ending at `now`. */
export function ratePerSecond(
  eventTimes: readonly number[],
  now: number,
  windowMs = SOURCE_RATE_WINDOW_MS,
) {
  const recent = eventTimes.filter((time) => now - time <= windowMs).length;
  return recent / (windowMs / 1000);
}

export function formatRate(rate: number) {
  const shown =
    rate === 0 ? "0" : rate < 10 ? rate.toFixed(1) : String(Math.round(rate));
  return `${shown} rows/s`;
}

export function formatCount(count: number) {
  return count.toLocaleString("en-US");
}

export function formatMs(ms: number) {
  return ms < 1000
    ? `${Math.max(1, Math.round(ms))} ms`
    : `${(ms / 1000).toFixed(1)} s`;
}
