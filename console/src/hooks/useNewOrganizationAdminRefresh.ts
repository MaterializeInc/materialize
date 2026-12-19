// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";
import React from "react";

import { hasEnvironmentWritePermission } from "~/api/auth";
import {
  type ITenantsResponse,
  useAuth,
  useAuthActions,
  type User,
} from "~/external-library-wrappers/frontegg";

/**
 * How long after its creation an organization counts as new. The sync server
 * uses the same window when it decides whether to assign the role.
 */
export const NEW_ORGANIZATION_WINDOW_MS = 60 * 60 * 1000;

/**
 * The wait before each token refresh, in order. After the last, give up.
 *
 * The fast attempts cover the usual case, where the sync server assigns the
 * role within seconds of the sign-up. The slow tail, every 15 seconds for five
 * more minutes, covers a retried webhook or a slow sync server. The hook only
 * runs for a user who cannot enable a region in a new organization, so the
 * extra refreshes are cheap.
 */
export const REFRESH_DELAYS_MS = [
  1_000,
  2_000,
  3_000,
  5_000,
  10_000,
  ...Array<number>(20).fill(15_000),
];

/**
 * Whether the user may be the first user of a new organization whose token
 * predates their Organization Admin role: they cannot enable a region, and
 * their organization was created within `NEW_ORGANIZATION_WINDOW_MS`.
 */
export function isAwaitingFirstUserAdmin(
  user: User,
  tenants: Pick<ITenantsResponse, "tenantId" | "createdAt">[],
  nowMs: number,
): boolean {
  if (hasEnvironmentWritePermission(user)) return false;
  const tenant = tenants.find((t) => t.tenantId === user.tenantId);
  if (!tenant?.createdAt) return false;
  // Frontegg types this as a Date but sends a string.
  const createdAtMs = new Date(tenant.createdAt).getTime();
  // False when the time does not parse, because NaN compares false.
  return nowMs - createdAtMs < NEW_ORGANIZATION_WINDOW_MS;
}

/**
 * Refreshes the user's token until it carries the Organization Admin role,
 * for the first user of a new organization.
 *
 * Frontegg issues a sign-up's first token before the sync server gets the
 * "user signed up" webhook, and the sync server assigns the role from that
 * webhook when Frontegg has not. Without a refresh the user could not enable a
 * region until the token expired or they reloaded the page.
 *
 * A member invited to an organization in its first hour also matches. For
 * them the refreshes change nothing and stop after `REFRESH_DELAYS_MS`. When
 * the refreshes run out without the role, a warning goes to Sentry.
 */
export function useNewOrganizationAdminRefresh({ user }: { user: User }) {
  const { tenantsState } = useAuth();
  const { requestAuthorize } = useAuthActions();
  const [attempt, setAttempt] = React.useState(0);

  const awaiting = isAwaitingFirstUserAdmin(
    user,
    tenantsState.tenants,
    Date.now(),
  );
  const delayMs = awaiting ? REFRESH_DELAYS_MS[attempt] : undefined;
  const gaveUp = awaiting && attempt >= REFRESH_DELAYS_MS.length;

  React.useEffect(() => {
    if (!gaveUp) return;
    // Either the sync server never assigned the role, or this is a member
    // invited in the organization's first hour, who is not meant to get it.
    Sentry.captureMessage(
      "New organization user still cannot enable a region after token refreshes",
      { level: "warning", extra: { tenantId: user.tenantId } },
    );
  }, [gaveUp, user.tenantId]);

  React.useEffect(() => {
    if (delayMs === undefined) return;
    let cancelled = false;
    const id = setTimeout(() => {
      // A failed refresh is retried by the next attempt.
      requestAuthorize()
        .catch(() => undefined)
        .finally(() => {
          if (!cancelled) setAttempt((a) => a + 1);
        });
    }, delayMs);
    return () => {
      cancelled = true;
      clearTimeout(id);
    };
  }, [attempt, delayMs, requestAuthorize]);
}
