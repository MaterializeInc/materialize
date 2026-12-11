// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { applyChurn, applyFeedEvent, resetFeed } from "./api";
import {
  LIVE_FEED,
  LIVE_FEED_INTERVAL_MS,
  LIVE_FEED_MAX_RUNTIME_MS,
} from "./constants";
import { markSourceWrite, settleSourceWrite } from "./liveStats";
import { quickstartQueryKeys } from "./queries";

export interface LiveFeed {
  /** Set when a write fails. The feed stops until it is enabled again. */
  error: string | undefined;
}

/**
 * Plays a loop of delay updates and bookings into the demo tables from the
 * browser, standing in for two streams. Each tick also adds a batch of
 * background bookings and sells some seats, so the sources have real volume. It runs only while `enabled`, pauses
 * while the tab is hidden, and stops by itself if the tour is left open.
 *
 * With `delays` off it plays only the bookings, so that a delay the user sent
 * is not overwritten.
 */
export function useLiveFeed({
  enabled,
  delays,
}: {
  enabled: boolean;
  delays: boolean;
}): LiveFeed {
  const [error, setError] = React.useState<string>();
  const playsDelays = React.useRef(delays);
  playsDelays.current = delays;

  React.useEffect(() => {
    if (!enabled) return;
    setError(undefined);

    const startedAt = Date.now();
    let tick = 0;
    let isStopped = false;
    // The loop books travelers and cancels them later. Start from nobody
    // booked, in case an earlier loop was cut short, and write nothing else
    // until that is done.
    let isWriting = true;
    resetFeed({ queryKey: quickstartQueryKeys.updateDelay() })
      .catch(() => undefined)
      .finally(() => {
        isWriting = false;
      });

    const interval = setInterval(async () => {
      if (isWriting || document.hidden) return;
      if (Date.now() - startedAt > LIVE_FEED_MAX_RUNTIME_MS) {
        clearInterval(interval);
        return;
      }
      const event = LIVE_FEED[tick % LIVE_FEED.length];
      const queryKey = quickstartQueryKeys.updateDelay();
      isWriting = true;
      try {
        await applyChurn({ tick, queryKey });
        tick += 1;
        if (event.kind === "delay" && !playsDelays.current) return;
        // A cancellation has to search every booking for its row, which is
        // not the time the view takes to follow, so it is not timed.
        if (event.kind !== "cancel") markSourceWrite();
        await applyFeedEvent({ event, queryKey });
      } catch (e) {
        clearInterval(interval);
        if (!isStopped) {
          setError(e instanceof Error ? e.message : "An error occurred");
        }
      } finally {
        settleSourceWrite();
        isWriting = false;
      }
    }, LIVE_FEED_INTERVAL_MS);

    return () => {
      isStopped = true;
      clearInterval(interval);
    };
  }, [enabled]);

  return { error };
}
