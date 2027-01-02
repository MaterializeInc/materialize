// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { useSegment } from "~/analytics/segment";

export type TrackOnce = (
  eventName: string,
  properties?: Record<string, string>,
) => void;

/**
 * Like `track`, but sends each event and properties pair once for as long as
 * the calling component is mounted. For events sent from effects, since `track`
 * can change between renders. Sends nothing while `isPaused`.
 */
export const useTrackOnce = ({
  isPaused = false,
}: { isPaused?: boolean } = {}): TrackOnce => {
  const { track } = useSegment();
  const sent = React.useRef(new Set<string>());
  return React.useCallback(
    (eventName, properties) => {
      if (isPaused) return;
      const key = JSON.stringify([eventName, properties]);
      if (sent.current.has(key)) return;
      sent.current.add(key);
      track(eventName, properties);
    },
    [isPaused, track],
  );
};
