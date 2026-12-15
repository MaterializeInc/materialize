// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import StatusPill, { StatusPillProps } from "~/components/StatusPill";

import { ByocEnvironmentStatus, ByocStackStatus } from "./setupStatus";

type Pill = { label: string; colorScheme: StatusPillProps["colorScheme"] };

const STACK_PILLS: Record<ByocStackStatus, Pill> = {
  awaitingGrant: {
    label: "Waiting for access grant",
    colorScheme: "lightBlue",
  },
  provisioning: { label: "Provisioning", colorScheme: "blue" },
  slow: { label: "Taking longer than expected", colorScheme: "yellow" },
  updating: { label: "Updating", colorScheme: "blue" },
  retrying: { label: "Retrying", colorScheme: "yellow" },
  ready: { label: "Ready", colorScheme: "green" },
  deleting: { label: "Deleting", colorScheme: "gray" },
  unknown: { label: "Unknown", colorScheme: "gray" },
};

/** `queued`: the environment is pending, but its stack isn't Ready yet. */
export type ByocEnvironmentPillStatus = ByocEnvironmentStatus | "queued";

const ENVIRONMENT_PILLS: Record<ByocEnvironmentPillStatus, Pill> = {
  notCreated: { label: "Not created", colorScheme: "gray" },
  queued: { label: "Queued", colorScheme: "gray" },
  pending: { label: "Provisioning", colorScheme: "blue" },
  ready: { label: "Running", colorScheme: "green" },
  deleting: { label: "Deleting", colorScheme: "gray" },
};

export interface ByocStackStatusPillProps {
  status: ByocStackStatus;
}

export const ByocStackStatusPill = ({ status }: ByocStackStatusPillProps) => (
  <StatusPill
    status={STACK_PILLS[status].label}
    colorScheme={STACK_PILLS[status].colorScheme}
  />
);

export interface ByocEnvironmentStatusPillProps {
  status: ByocEnvironmentPillStatus;
}

export const ByocEnvironmentStatusPill = ({
  status,
}: ByocEnvironmentStatusPillProps) => (
  <StatusPill
    status={ENVIRONMENT_PILLS[status].label}
    colorScheme={ENVIRONMENT_PILLS[status].colorScheme}
  />
);
