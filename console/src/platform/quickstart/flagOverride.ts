// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { getConsoleEnvironment } from "~/config/consoleEnvironment";

/**
 * Temporary, until the quickstart has a LaunchDarkly flag: on for preview
 * deployments, and in local development when asked for. Never on staging or
 * production, which is also what impersonation counts as.
 */
export function isQuickstartForcedOn({
  hostname,
  isImpersonating,
  requestedLocally,
}: {
  hostname: string;
  isImpersonating: boolean;
  requestedLocally: boolean;
}) {
  const environment = getConsoleEnvironment({ hostname, isImpersonating });
  return (
    environment === "preview" ||
    (environment === "development" && requestedLocally)
  );
}
