// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useSetAtom } from "jotai";
import React from "react";

import {
  countChanges,
  ratePerSecond,
  SOURCE_RATE_WINDOW_MS,
  sourceDataAtom,
  sourceRatesAtom,
} from "./liveStats";
import { useBookingCount, useBookings, useFlightStatus } from "./queries";

/** Counts the changes between successive results of one subscription. */
function useChangeTimes(
  entries: ReadonlyMap<string, string>,
  isSnapshotComplete: boolean,
) {
  const times = React.useRef<number[]>([]);
  const previous = React.useRef<ReadonlyMap<string, string>>();

  React.useEffect(() => {
    if (!isSnapshotComplete) return;
    // The first result is what was already there, not a change.
    if (previous.current) {
      const now = performance.now();
      const changes = countChanges(previous.current, entries);
      times.current = [
        ...times.current.filter((t) => now - t <= SOURCE_RATE_WINDOW_MS),
        ...Array<number>(changes).fill(now),
      ];
    }
    previous.current = entries;
  }, [entries, isSnapshotComplete]);

  return times;
}

/** Counts how many rows a table gained or lost between successive counts. */
function useCountChangeTimes(count: number | undefined) {
  const times = React.useRef<number[]>([]);
  const previous = React.useRef<number>();

  React.useEffect(() => {
    if (count === undefined) return;
    if (previous.current !== undefined) {
      const now = performance.now();
      times.current = [
        ...times.current.filter((t) => now - t <= SOURCE_RATE_WINDOW_MS),
        ...Array<number>(Math.abs(count - previous.current)).fill(now),
      ];
    }
    previous.current = count;
  }, [count]);

  return times;
}

/**
 * Watches the two changing demo tables while the tour is open, and publishes
 * their contents and how fast they are changing. Renders nothing.
 */
export const SourceMonitor = () => {
  const setData = useSetAtom(sourceDataAtom);
  const setRates = useSetAtom(sourceRatesAtom);
  const flightStatus = useFlightStatus();
  const bookings = useBookings();

  const delayEntries = React.useMemo(
    () =>
      new Map(
        Object.entries(flightStatus.delays).map(([flight, minutes]) => [
          flight,
          `${minutes}/${flightStatus.seats[flight]}`,
        ]),
      ),
    [flightStatus.delays, flightStatus.seats],
  );
  const bookingCount = useBookingCount();

  const delayTimes = useChangeTimes(
    delayEntries,
    flightStatus.snapshotComplete,
  );
  const bookingTimes = useCountChangeTimes(bookingCount);

  React.useEffect(() => {
    if (!bookings.snapshotComplete) return;
    setData({
      delays: flightStatus.delays,
      seats: flightStatus.seats,
      bookings: bookings.data,
      bookingCount,
    });
  }, [
    setData,
    flightStatus.delays,
    flightStatus.seats,
    bookings.data,
    bookings.snapshotComplete,
    bookingCount,
  ]);

  React.useEffect(() => {
    const publish = () => {
      const now = performance.now();
      setRates({
        // Reference data: it does not change during the tour.
        schedules: 0,
        flight_status: ratePerSecond(delayTimes.current, now),
        bookings: ratePerSecond(bookingTimes.current, now),
      });
    };
    publish();
    const interval = setInterval(publish, 1000);
    return () => {
      clearInterval(interval);
      setRates(undefined);
      setData(undefined);
    };
  }, [setRates, setData, delayTimes, bookingTimes]);

  return null;
};
