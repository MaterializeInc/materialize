// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { millisecondsInHour, millisecondsInMinute } from "date-fns/constants";

import { ByocStack, Region } from "~/api/cloudGlobalApi";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";

/**
 * How long a new stack can provision before setup says it's taking longer
 * than expected. Cloud's BYOC e2e test waits 7200 s for a stack to be Ready.
 */
export const STACK_PROVISIONING_EXPECTED_MS = 2 * millisecondsInHour;

/**
 * How often a view re-derives stack statuses from the clock. A refetch
 * re-renders only when a stack changes, so without it a stack never turns
 * "slow" while the view stays open.
 */
export const STATUS_CLOCK_MS = millisecondsInMinute;

/** The cloud a stack runs in, and the project or account that holds it. */
export function stackLocation(stack: ByocStack) {
  return "gcp" in stack.cloud
    ? { cloud: "GCP", noun: "project", id: stack.cloud.gcp.projectId }
    : { cloud: "AWS", noun: "account", id: stack.cloud.aws.accountId };
}

/** Whether a stack request failed because the stack doesn't exist. */
export function isStackNotFound(error: unknown) {
  return error instanceof OpenApiFetchError && error.status === 404;
}

/** The setup screens' message for a stack that failed to load. */
export function stackLoadErrorMessage(error: unknown) {
  return isStackNotFound(error)
    ? "This stack doesn't exist."
    : "There was an error loading this stack.";
}

export type ByocStackStatus =
  | "awaitingGrant"
  | "provisioning"
  | "slow"
  | "updating"
  | "retrying"
  | "ready"
  | "deleting"
  | "unknown";

export type ByocEnvironmentStatus =
  "notCreated" | "pending" | "ready" | "deleting";

/**
 * The stack status the setup screens show. It never carries the stack's
 * `failureMessage`, which is raw terraform output that must not reach
 * customers.
 */
export function deriveByocStackStatus(
  stack: ByocStack,
  now: Date,
): ByocStackStatus {
  switch (stack.phase) {
    case "Ready":
      return "ready";
    case "Deleting":
      return "deleting";
    case "Applying":
      break;
    default:
      return "unknown";
  }
  if ("gcp" in stack.cloud && stack.cloud.gcp.awaitingGrant) {
    return "awaitingGrant";
  }
  // `createdAt` dates first-time provisioning only. An update has no start
  // time in the response, so it is never reported as slow.
  // NOTE: slow wins over retrying. The stack-deployer stops a terraform job
  // after 2 hours and retries it, so a stuck first deploy has a
  // `failureMessage` from then on.
  const createdAt = stack.createdAt ? Date.parse(stack.createdAt) : NaN;
  if (
    !stack.appliedCommit &&
    now.getTime() - createdAt > STACK_PROVISIONING_EXPECTED_MS
  ) {
    return "slow";
  }
  // The stack-deployer keeps retrying a failed apply without leaving Applying.
  if (stack.failureMessage) return "retrying";
  if (stack.appliedCommit) return "updating";
  return "provisioning";
}

export function deriveByocEnvironmentStatus(
  environment: Region,
): ByocEnvironmentStatus {
  switch (environment.regionState) {
    case "enabled":
      // A BYOC environment is enabled as soon as its assignment exists.
      // `upToDate` turns True once the environment has applied.
      return environment.regionInfo?.upToDate === "True" ? "ready" : "pending";
    case "enablement-pending":
      return "pending";
    case "disabled":
      return "notCreated";
    case "deletion-pending":
    case "soft-deleted":
      return "deleting";
  }
}
