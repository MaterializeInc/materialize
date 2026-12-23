// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Environment } from "~/store/environments";

export type SetupStage = "creating" | "starting" | "connecting" | "ready";

/** Past this, the page says the wait is longer than usual. */
export const SLOW_SETUP_SECONDS = 60;

/**
 * The stage each phase the region API reports belongs to, and the most the
 * progress bar shows while in it. The API may add phases, so one that is not
 * here is treated like no phase at all.
 */
const PHASES: Partial<Record<string, { stage: SetupStage; ceiling: number }>> =
  {
    provisioning: { stage: "creating", ceiling: 40 },
    starting: { stage: "starting", ceiling: 80 },
    promoting: { stage: "starting", ceiling: 88 },
    "configuring-network": { stage: "connecting", ceiling: 95 },
    // The API is done once the address resolves. The console still has to
    // reach the environment before it calls it ready.
    ready: { stage: "connecting", ceiling: 95 },
  };

/** The phase the region API reports for this environment, if it does. */
export function getDeploymentPhase(environment: Environment) {
  return "deploymentPhase" in environment
    ? environment.deploymentPhase
    : undefined;
}

export function getSetupStage(environment: Environment): SetupStage {
  // An upgrade goes through the phases too, with the environment still up, so
  // a healthy environment is ready whatever phase it reports.
  if (
    environment.state === "enabled" &&
    environment.status.health === "healthy"
  ) {
    return "ready";
  }
  const phase = getDeploymentPhase(environment);
  const reported = phase && PHASES[phase];
  if (reported) return reported.stage;
  // No phase: go by what the console can tell itself.
  return environment.state === "enabled" ? "starting" : "creating";
}

/**
 * How full the progress bar is, from 0 to 100. Within a stage this is an
 * estimate from the elapsed time: it slows down as it fills and only reaches
 * 100 when the environment is ready. When the API reports a phase, the bar
 * does not run ahead of it.
 */
export function getSetupProgress(
  stage: SetupStage,
  elapsedSeconds: number,
  phase?: string,
) {
  if (stage === "ready") return 100;
  const estimate = 95 * (1 - Math.exp(-Math.max(0, elapsedSeconds) / 12));
  const ceiling = (phase && PHASES[phase]?.ceiling) || 95;
  return Math.max(5, Math.min(estimate, ceiling));
}
