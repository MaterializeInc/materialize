// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";
import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
  type ITeamUserPermission,
  useAuth,
  useAuthActions,
  type User,
} from "~/external-library-wrappers/frontegg";

import { dummyValidUser } from "../external-library-wrappers/__mocks__/frontegg";
import {
  isAwaitingFirstUserAdmin,
  NEW_ORGANIZATION_WINDOW_MS,
  REFRESH_DELAYS_MS,
  useNewOrganizationAdminRefresh,
} from "./useNewOrganizationAdminRefresh";

vi.mock("@sentry/react");

const NOW_MS = 1_793_000_000_000;

const admin: User = dummyValidUser;
const member: User = {
  ...dummyValidUser,
  permissions: [
    { key: "materialize.environment.read" },
  ] as ITeamUserPermission[],
};

function tenantCreated(msAgo: number) {
  return [
    { tenantId: "tenant-id", createdAt: new Date(NOW_MS - msAgo) },
    { tenantId: "another-tenant", createdAt: new Date(NOW_MS) },
  ];
}

describe("isAwaitingFirstUserAdmin", () => {
  it("is true for a user who cannot enable a region in a new organization", () => {
    expect(isAwaitingFirstUserAdmin(member, tenantCreated(5_000), NOW_MS)).toBe(
      true,
    );
  });

  it("is false for a user who can already enable a region", () => {
    expect(isAwaitingFirstUserAdmin(admin, tenantCreated(5_000), NOW_MS)).toBe(
      false,
    );
  });

  it("is false once the organization is no longer new", () => {
    expect(
      isAwaitingFirstUserAdmin(
        member,
        tenantCreated(NEW_ORGANIZATION_WINDOW_MS),
        NOW_MS,
      ),
    ).toBe(false);
  });

  it("reads a creation time that Frontegg sends as a string", () => {
    const tenants = [
      {
        tenantId: "tenant-id",
        createdAt: new Date(NOW_MS - 5_000).toISOString() as unknown as Date,
      },
    ];
    expect(isAwaitingFirstUserAdmin(member, tenants, NOW_MS)).toBe(true);
  });

  it("is false when the user's organization is not listed or has no usable creation time", () => {
    expect(isAwaitingFirstUserAdmin(member, [], NOW_MS)).toBe(false);
    expect(
      isAwaitingFirstUserAdmin(
        member,
        [{ tenantId: "tenant-id", createdAt: "nonsense" as unknown as Date }],
        NOW_MS,
      ),
    ).toBe(false);
  });
});

describe("useNewOrganizationAdminRefresh", () => {
  const requestAuthorize = vi.fn(() => Promise.resolve());

  function mockTenantCreated(msAgo: number) {
    vi.mocked(useAuth).mockReturnValue({
      tenantsState: { tenants: tenantCreated(msAgo) },
    } as unknown as ReturnType<typeof useAuth>);
  }

  beforeEach(() => {
    // The project default leaves `setTimeout` real.
    vi.useFakeTimers({ toFake: ["Date", "setTimeout", "clearTimeout"] });
    vi.setSystemTime(NOW_MS);
    requestAuthorize.mockClear();
    vi.mocked(Sentry.captureMessage).mockClear();
    vi.mocked(useAuthActions).mockReturnValue({
      requestAuthorize,
    } as unknown as ReturnType<typeof useAuthActions>);
    mockTenantCreated(5_000);
  });

  afterEach(() => {
    vi.useRealTimers();
  });

  it("refreshes the token until the user can enable a region", async () => {
    const { rerender } = renderHook(
      ({ user }) => useNewOrganizationAdminRefresh({ user }),
      { initialProps: { user: member } },
    );
    expect(requestAuthorize).not.toHaveBeenCalled();

    await act(() => vi.advanceTimersByTimeAsync(REFRESH_DELAYS_MS[0]));
    expect(requestAuthorize).toHaveBeenCalledTimes(1);

    // The first refresh came back without the role, so it tries again.
    await act(() => vi.advanceTimersByTimeAsync(REFRESH_DELAYS_MS[1]));
    expect(requestAuthorize).toHaveBeenCalledTimes(2);

    // The second refresh brought the role.
    rerender({ user: admin });
    await act(() => vi.advanceTimersByTimeAsync(10 * 60_000));
    expect(requestAuthorize).toHaveBeenCalledTimes(2);
    expect(Sentry.captureMessage).not.toHaveBeenCalled();
  });

  it("keeps refreshing for several minutes before giving up", () => {
    const totalMs = REFRESH_DELAYS_MS.reduce((a, b) => a + b, 0);
    expect(totalMs).toBeGreaterThanOrEqual(5 * 60_000);
  });

  it("gives up after the last delay and reports it once", async () => {
    renderHook(() => useNewOrganizationAdminRefresh({ user: member }));
    // One `act` per refresh: React schedules the next wait only once the
    // `act` that ran the previous refresh has returned.
    for (const delayMs of REFRESH_DELAYS_MS) {
      await act(() => vi.advanceTimersByTimeAsync(delayMs));
    }
    expect(requestAuthorize).toHaveBeenCalledTimes(REFRESH_DELAYS_MS.length);

    await act(() => vi.advanceTimersByTimeAsync(10 * 60_000));
    expect(requestAuthorize).toHaveBeenCalledTimes(REFRESH_DELAYS_MS.length);
    expect(Sentry.captureMessage).toHaveBeenCalledTimes(1);
  });

  it("keeps going when a refresh fails", async () => {
    requestAuthorize.mockRejectedValueOnce(new Error("offline"));
    renderHook(() => useNewOrganizationAdminRefresh({ user: member }));
    await act(() => vi.advanceTimersByTimeAsync(REFRESH_DELAYS_MS[0]));
    await act(() => vi.advanceTimersByTimeAsync(REFRESH_DELAYS_MS[1]));
    expect(requestAuthorize).toHaveBeenCalledTimes(2);
  });

  it("does not refresh for a user who can already enable a region", async () => {
    renderHook(() => useNewOrganizationAdminRefresh({ user: admin }));
    await act(() => vi.advanceTimersByTimeAsync(10 * 60_000));
    expect(requestAuthorize).not.toHaveBeenCalled();
  });

  it("does not refresh for a member of an organization that is not new", async () => {
    mockTenantCreated(NEW_ORGANIZATION_WINDOW_MS + 1);
    renderHook(() => useNewOrganizationAdminRefresh({ user: member }));
    await act(() => vi.advanceTimersByTimeAsync(10 * 60_000));
    expect(requestAuthorize).not.toHaveBeenCalled();
  });
});
