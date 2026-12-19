// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useSuspenseQuery } from "@tanstack/react-query";
import { useAtomValue } from "jotai";

import {
  fetchCurrentOrganization,
  isOrganizationFetchEnabled,
  queryKeys as authQueryKeys,
} from "~/api/auth";
import { useAppConfig } from "~/config/useAppConfig";

import { currentEnvironmentState } from "./environments";

const BLOCKED_ORGANIZATION_POLL_INTERVAL_MS = 5_000;

/**
 * Whether the current organization, or its current environment, is blocked.
 * Suspends until the organization has loaded, and polls it while it is
 * blocked so an unblock shows up without a reload.
 */
export function useIsCurrentOrganizationBlocked(): boolean {
  const appConfig = useAppConfig();
  // Self-managed and impersonation sessions are never blocked.
  const shouldFetch =
    isOrganizationFetchEnabled(appConfig) &&
    !(appConfig.mode === "cloud" && appConfig.isImpersonating);

  // useSuspenseQuery can't be disabled, so the no-fetch case resolves a
  // separate key to null instead of writing a stub into the organization key.
  const { data: organization } = useSuspenseQuery({
    queryKey: shouldFetch
      ? authQueryKeys.currentOrganization()
      : ["organization-not-fetched"],
    queryFn: shouldFetch ? fetchCurrentOrganization : async () => null,
    refetchInterval: (query) =>
      query.state.data?.blocked ? BLOCKED_ORGANIZATION_POLL_INTERVAL_MS : false,
  });
  const currentEnvironment = useAtomValue(currentEnvironmentState);

  if (organization?.blocked) return true;
  return (
    currentEnvironment?.state === "enabled" &&
    currentEnvironment.status.health === "blocked"
  );
}
