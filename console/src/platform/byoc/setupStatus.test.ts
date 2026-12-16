// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { millisecondsInMinute } from "date-fns/constants";

import { ByocStack, Region, RegionInfo } from "~/api/cloudGlobalApi";

import {
  ByocEnvironmentStatus,
  ByocStackStatus,
  deriveByocEnvironmentStatus,
  deriveByocStackStatus,
  STACK_PROVISIONING_EXPECTED_MS,
} from "./setupStatus";

const NOW = new Date("2026-11-10T12:00:00Z");
const RECENTLY = new Date(NOW.getTime() - millisecondsInMinute).toISOString();
const LONG_AGO = new Date(
  NOW.getTime() - STACK_PROVISIONING_EXPECTED_MS - millisecondsInMinute,
).toISOString();

const regionInfo = (upToDate: RegionInfo["upToDate"]): RegionInfo => ({
  resolvable: false,
  upToDate,
  enabledAt: NOW.toISOString(),
});

const stack = (overrides: Partial<ByocStack>): ByocStack => ({
  name: "byoc-1",
  phase: "Applying",
  region: "us-central1",
  namePrefix: "analytics",
  cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
  deploymentMode: "Byoc",
  createdAt: RECENTLY,
  externalId: "4f8e2c1a-9b3d-4e6f-8a2b-1c3d5e7f9a0b",
  oidcProviders: [],
  ...overrides,
});

describe("deriveByocStackStatus", () => {
  it.each<[string, ByocStackStatus, Partial<ByocStack>]>([
    [
      "a GCP stack waiting for its grant, however old it is",
      "awaitingGrant",
      {
        cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: true } },
        createdAt: LONG_AGO,
      },
    ],
    ["a new stack applying", "provisioning", {}],
    [
      "a failing first deploy",
      "retrying",
      { failureMessage: "terraform error" },
    ],
    [
      "a failing first deploy past the expected time",
      "slow",
      { failureMessage: "terraform error", createdAt: LONG_AGO },
    ],
    [
      "a failing update, however old it is",
      "retrying",
      {
        failureMessage: "terraform error",
        appliedCommit: "abc123",
        createdAt: LONG_AGO,
      },
    ],
    [
      "a new stack applying past the expected time",
      "slow",
      { createdAt: LONG_AGO },
    ],
    [
      "an applied stack applying again, however old it is",
      "updating",
      { appliedCommit: "abc123", createdAt: LONG_AGO },
    ],
    ["a stack with no creation time", "provisioning", { createdAt: null }],
    ["a Ready stack", "ready", { phase: "Ready", appliedCommit: "abc123" }],
    ["a stack being deleted", "deleting", { phase: "Deleting" }],
    ["a phase this console doesn't know", "unknown", { phase: "Paused" }],
  ])("reports %s as %s", (_, expected, overrides) => {
    expect(deriveByocStackStatus(stack(overrides), NOW)).toBe(expected);
  });
});

describe("deriveByocEnvironmentStatus", () => {
  it.each<[string, ByocEnvironmentStatus, Region]>([
    ["not created", "notCreated", { regionState: "disabled" }],
    ["pending", "pending", { regionState: "enablement-pending" }],
    [
      "enabled but still applying",
      "pending",
      { regionState: "enabled", regionInfo: regionInfo("Unknown") },
    ],
    [
      "enabled with a failed apply",
      "pending",
      { regionState: "enabled", regionInfo: regionInfo("False") },
    ],
    [
      "enabled and applied",
      "ready",
      { regionState: "enabled", regionInfo: regionInfo("True") },
    ],
    ["being deleted", "deleting", { regionState: "deletion-pending" }],
    ["soft-deleted", "deleting", { regionState: "soft-deleted" }],
  ])("reports an environment that is %s as %s", (_, expected, environment) => {
    expect(deriveByocEnvironmentStatus(environment)).toBe(expected);
  });
});
