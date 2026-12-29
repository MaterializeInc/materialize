// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { QUICKSTART_VERSION } from "./scenario";

export interface QuickstartProgress {
  /** Index of the step last shown. */
  step: number;
  completed: number[];
  delay?: number;
}

export interface ProgressScope {
  userId: string;
  organizationId: string;
  regionId: string;
  scenarioKey: string;
}

const START: QuickstartProgress = { step: 0, completed: [] };

export function progressKey(scope: ProgressScope) {
  return [
    "mz-quickstart",
    QUICKSTART_VERSION,
    scope.organizationId,
    scope.userId,
    scope.regionId,
    scope.scenarioKey,
  ].join(":");
}

/** Storage can be unavailable or hold something else: both read as a fresh start. */
export function readProgress(
  key: string,
  stepCount: number,
): QuickstartProgress {
  try {
    const stored = JSON.parse(window.localStorage.getItem(key) ?? "null");
    const step = stored?.step;
    if (Number.isInteger(step) && step >= 0 && step < stepCount) {
      // Older previews allowed out-of-order jumps. Restore only the contiguous steps.
      const last = stepCount - 1;
      const completed: number[] = [];
      while (
        completed.length < last &&
        Array.isArray(stored.completed) &&
        stored.completed.includes(completed.length)
      ) {
        completed.push(completed.length);
      }
      return {
        step: step === last ? last : Math.min(step, completed.length),
        completed,
        delay:
          completed.length === last && typeof stored.delay === "number"
            ? stored.delay
            : undefined,
      };
    }
  } catch {
    // Falls through to a fresh start.
  }
  return START;
}

function writeProgress(key: string, progress: QuickstartProgress) {
  try {
    window.localStorage.setItem(key, JSON.stringify(progress));
  } catch {
    // Progress is a convenience. The tour works without it.
  }
}

/** Where someone is in the tour. Only the step and simulated choices are saved. */
export function useQuickstartProgress(scope: ProgressScope, stepCount: number) {
  const key = progressKey(scope);
  const [state, setState] = React.useState(() => ({
    key,
    progress: readProgress(key, stepCount),
  }));
  // Another region, user or scenario has its own progress.
  const current =
    state.key === key ? state : { key, progress: readProgress(key, stepCount) };
  if (current !== state) setState(current);

  const save = React.useCallback(
    (progress: QuickstartProgress) => {
      writeProgress(key, progress);
      setState({ key, progress });
    },
    [key],
  );
  return [current.progress, save] as const;
}
