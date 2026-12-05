// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { atom, useAtom, useSetAtom } from "jotai";
import { atomWithStorage } from "jotai/utils";
import React from "react";

import { useSegment } from "~/analytics/segment";

import { QUICKSTART_VERSION, STEP_COUNT } from "./constants";

/** Whether the quickstart modal is open. */
export const quickstartOpenAtom = atom(false);

export interface QuickstartProgress {
  /**
   * The screen last shown: 0 is the start-or-skip gate, 1 to STEP_COUNT are
   * the steps, and NEXT_STEPS_SCREEN follows the last step.
   */
  step: number;
  /** The user confirmed the cluster in step 1. */
  clusterReady: boolean;
  /** The tour created the cluster, so cleaning up drops it. */
  createdCluster: boolean;
  /** The user sent a delay of their own in the last step. */
  sentDelay: boolean;
  finished: boolean;
  /**
   * The user skipped the demo at the gate. They go straight to the next
   * steps, with nothing to clean up.
   */
  skipped: boolean;
  /** The user dropped the demo's objects from the next-steps screen. */
  cleanedUp: boolean;
}

export const INITIAL_PROGRESS: QuickstartProgress = {
  step: 0,
  clusterReady: false,
  createdCluster: false,
  sentDelay: false,
  finished: false,
  skipped: false,
  cleanedUp: false,
};

export const quickstartProgressAtom = atomWithStorage<QuickstartProgress>(
  "mz-quickstart-progress",
  INITIAL_PROGRESS,
  undefined,
  { getOnInit: true },
);

export function useQuickstartProgress() {
  const [stored, setProgress] = useAtom(quickstartProgressAtom);
  // Progress saved by an earlier version of the tour may lack fields.
  const progress = React.useMemo(
    () => ({ ...INITIAL_PROGRESS, ...stored }),
    [stored],
  );
  const update = React.useCallback(
    (changes: Partial<QuickstartProgress>) =>
      setProgress((previous) => ({
        ...INITIAL_PROGRESS,
        ...previous,
        ...changes,
      })),
    [setProgress],
  );
  return [progress, update] as const;
}

export function useOpenQuickstart() {
  const setOpen = useSetAtom(quickstartOpenAtom);
  return React.useCallback(() => setOpen(true), [setOpen]);
}

export type QuickstartAction =
  | "create_cluster"
  | "connect_sources"
  | "create_view"
  | "query_view"
  | "create_index"
  | "send_delay"
  | "ask_agent"
  | "clean_up";

/** Analytics for the quickstart. Every event carries the quickstart version. */
export function useQuickstartTracking() {
  const { track } = useSegment();
  return React.useMemo(() => {
    const send = (event: string, properties: Record<string, unknown> = {}) =>
      track(event, { quickstartVersion: QUICKSTART_VERSION, ...properties });
    return {
      opened: (source: string) => send("Quickstart Opened", { source }),
      started: () => send("Quickstart Start"),
      skipped: () => send("Quickstart Skipped"),
      closed: (step: number) => send("Quickstart Closed", { step }),
      stepCompleted: (step: number) =>
        send("Quickstart Step Completed", { step }),
      action: (
        action: QuickstartAction,
        outcome: { success: boolean; detail?: string },
      ) => send("Quickstart Action", { action, ...outcome }),
      finished: () => send("Quickstart End"),
    };
  }, [track]);
}

/** A short note on how far along the tour is, e.g. "2 of 5". */
export function progressLabel(progress: QuickstartProgress) {
  if (progress.finished) return undefined;
  if (progress.step === 0 || progress.skipped) return "Start";
  return `${Math.min(progress.step, STEP_COUNT)} of ${STEP_COUNT}`;
}
