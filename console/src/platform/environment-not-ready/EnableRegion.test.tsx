// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { http, HttpResponse } from "msw";
import React from "react";

import server from "~/api/mocks/server";
import { dummyValidUser } from "~/external-library-wrappers/__mocks__/frontegg";
import {
  type ITeamUserPermission,
  User,
} from "~/external-library-wrappers/frontegg";
import { getStore } from "~/jotai";
import { type Environment, environmentsWithHealth } from "~/store/environments";
import {
  disabledEnvironment,
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

import EnableRegion from "./EnableRegion";

const { mockTrack, mockFlags } = vi.hoisted(() => ({
  mockTrack: vi.fn(),
  mockFlags: {} as Record<string, number>,
}));
vi.mock("~/analytics/segment", () => ({
  // Like the real one, `track` can change between renders.
  useSegment: () => ({ track: (...args: unknown[]) => mockTrack(...args) }),
}));
vi.mock("~/hooks/useFlags", () => ({
  useFlags: () => mockFlags,
}));

const REGION_ID = "aws/us-east-1";
const OTHER_REGION_ID = "aws/eu-west-1";
const unknownEnvironment: Environment = { state: "unknown", errors: [] };

const memberUser: User = {
  ...dummyValidUser,
  permissions: [
    { key: "materialize.environment.read" },
    { key: "materialize.database.access" },
  ] as ITeamUserPermission[],
};

const noDatabaseAccessUser: User = {
  ...dummyValidUser,
  permissions: [
    { key: "materialize.environment.read" },
  ] as ITeamUserPermission[],
};

const withOtherRegion = (other: Environment) =>
  new Map<string, Environment>([
    [REGION_ID, disabledEnvironment],
    [OTHER_REGION_ID, other],
  ]);

const renderEnableRegion = (
  user: User = dummyValidUser,
  otherRegion?: Environment,
  path = "/environment-not-ready/enable-region",
) =>
  renderComponent(<EnableRegion user={user} />, {
    initialRouterEntries: [path],
    initializeState: async ({ set }) => {
      await setFakeEnvironment(set, REGION_ID, disabledEnvironment);
      if (otherRegion) {
        set(environmentsWithHealth, withOtherRegion(otherRegion));
      }
    },
  });

const trackedCalls = (eventName: string) =>
  mockTrack.mock.calls.filter(([event]) => event === eventName);

const findButton = () =>
  screen.findByRole("button", { name: "Get started with Materialize" });

const respondToEnableRegion = (status: number) => {
  let requests = 0;
  server.use(
    http.patch("*/api/region/:cloudProvider/:region", () => {
      requests += 1;
      return HttpResponse.json({}, { status });
    }),
  );
  return () => requests;
};

const enableRegion = async () => {
  const user = userEvent.setup();
  await renderEnableRegion();
  await user.click(await screen.findByLabelText(REGION_ID));
  await user.click(await findButton());
};

describe("EnableRegion", () => {
  afterEach(() => {
    vi.restoreAllMocks();
    mockTrack.mockClear();
    delete mockFlags["max-environments"];
  });

  it("asks for a region until one is selected", async () => {
    const user = userEvent.setup();
    await renderEnableRegion();

    const button = await findButton();
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription("Select a region to continue.");
    expect(screen.getByText("Select a region to continue.")).toBeVisible();
    expect(mockTrack.mock.calls).toEqual([["Enable Region Viewed", undefined]]);

    await user.click(screen.getByLabelText(REGION_ID));

    expect(button).toBeEnabled();
    expect(
      screen.queryByText("Select a region to continue."),
    ).not.toBeInTheDocument();
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Viewed", undefined],
      ["Enable Region Selected", { regionId: REGION_ID }],
    ]);
  });

  it("tells a member why they can't enable a region, and tracks it once", async () => {
    const user = userEvent.setup();
    await renderEnableRegion(memberUser);

    expect(await findButton()).toBeDisabled();
    expect(
      screen.getByText("Only admins can enable new regions."),
    ).toBeVisible();

    await user.click(screen.getByLabelText(REGION_ID));

    expect(await findButton()).toBeDisabled();
    expect(trackedCalls("Enable Region Unavailable")).toEqual([
      ["Enable Region Unavailable", { reason: "not_admin" }],
    ]);
  });

  it("tracks a member once when another region's status loads late", async () => {
    await renderEnableRegion(memberUser, unknownEnvironment);
    expect(await screen.findByText(`${REGION_ID} disabled`)).toBeVisible();

    act(() =>
      getStore().set(
        environmentsWithHealth,
        withOtherRegion(disabledEnvironment),
      ),
    );

    expect(await screen.findByText("Welcome to Materialize")).toBeVisible();
    // The view comes second here, because the picker appeared second.
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Unavailable", { reason: "not_admin" }],
      ["Enable Region Viewed", undefined],
    ]);
  });

  it("tracks a user without database access, who can't see the picker", async () => {
    await renderEnableRegion(noDatabaseAccessUser);

    expect(
      await screen.findByText("You don't have database access"),
    ).toBeVisible();
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Unavailable", { reason: "no_database_access" }],
    ]);
  });

  it("tells the user when the region limit is reached", async () => {
    mockFlags["max-environments"] = 0;
    await renderEnableRegion();

    expect(await findButton()).toBeDisabled();
    expect(
      screen.getByText("maximum allowed number of regions", { exact: false }),
    ).toBeVisible();
    expect(mockTrack).toHaveBeenCalledWith("Enable Region Unavailable", {
      reason: "max_environments",
    });
  });

  it.each([
    ["an admin", dummyValidUser, undefined],
    ["a member", memberUser, undefined],
    ["the region limit", dummyValidUser, 0],
  ])(
    "does not track %s while a region is being set up",
    async (_, user, maxEnvironments) => {
      if (maxEnvironments !== undefined) {
        mockFlags["max-environments"] = maxEnvironments;
      }
      await renderEnableRegion(
        user,
        undefined,
        "/environment-not-ready/creating-environment",
      );

      expect(await findButton()).toBeDisabled();
      expect(mockTrack).not.toHaveBeenCalled();
    },
  );

  it("gives the admin reason first when the region limit is also reached", async () => {
    mockFlags["max-environments"] = 0;
    await renderEnableRegion(memberUser);

    expect(await findButton()).toHaveAccessibleDescription(
      "Only admins can enable new regions.",
    );
    expect(trackedCalls("Enable Region Unavailable")).toEqual([
      ["Enable Region Unavailable", { reason: "not_admin" }],
    ]);
  });

  it.each([
    ["a member", memberUser, undefined, "not_admin"],
    ["the region limit", dummyValidUser, 0, "max_environments"],
  ])(
    "tracks the view before the reason for %s",
    async (_, user, maxEnvironments, reason) => {
      if (maxEnvironments !== undefined) {
        mockFlags["max-environments"] = maxEnvironments;
      }
      await renderEnableRegion(user);

      expect(await findButton()).toBeDisabled();
      expect(mockTrack.mock.calls).toEqual([
        ["Enable Region Viewed", undefined],
        ["Enable Region Unavailable", { reason }],
      ]);
    },
  );

  it("doesn't claim the region limit is reached until every status is known", async () => {
    mockFlags["max-environments"] = 1;
    await renderEnableRegion(dummyValidUser, unknownEnvironment);

    const button = await findButton();
    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription(
      /couldn't check the status of your other regions/,
    );
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Unavailable", { reason: "region_status_unknown" }],
    ]);

    act(() =>
      getStore().set(
        environmentsWithHealth,
        withOtherRegion(healthyEnvironment),
      ),
    );

    expect(button).toBeDisabled();
    expect(button).toHaveAccessibleDescription(/maximum allowed number/);
    // Once per reason, so the one that was found later isn't lost.
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Unavailable", { reason: "region_status_unknown" }],
      ["Enable Region Unavailable", { reason: "max_environments" }],
    ]);
  });

  it("asks for confirmation before enabling an additional region", async () => {
    const user = userEvent.setup();
    const requestCount = respondToEnableRegion(200);
    await renderEnableRegion(dummyValidUser, healthyEnvironment);

    await user.click(await findButton());

    const dialog = await screen.findByRole("dialog");
    expect(requestCount()).toBe(0);
    expect(mockTrack.mock.calls).toEqual([
      ["Enable Region Clicked", { regionId: REGION_ID, isFirstRegion: false }],
    ]);

    await user.click(
      within(dialog).getByRole("button", { name: "Enable region" }),
    );

    await waitFor(() =>
      expect(trackedCalls("Enable Region Succeeded")).toHaveLength(1),
    );
    expect(requestCount()).toBe(1);
  });

  it("leaves out isFirstRegion while another region's status is unknown", async () => {
    const user = userEvent.setup();
    await renderEnableRegion(dummyValidUser, unknownEnvironment);

    await user.click(await findButton());

    // Still asks for confirmation, since the other region may be enabled.
    expect(await screen.findByRole("dialog")).toBeVisible();
    expect(trackedCalls("Enable Region Clicked")).toEqual([
      [
        "Enable Region Clicked",
        { regionId: REGION_ID, isFirstRegion: undefined },
      ],
    ]);
  });

  it("tracks the click and the successful request", async () => {
    const request = Promise.withResolvers<void>();
    const response = Promise.withResolvers<void>();
    server.use(
      http.patch("*/api/region/:cloudProvider/:region", async () => {
        request.resolve();
        await response.promise;
        return HttpResponse.json({});
      }),
    );
    await enableRegion();

    await request.promise;
    expect(mockTrack).toHaveBeenCalledWith("Enable Region Clicked", {
      regionId: REGION_ID,
      isFirstRegion: true,
    });
    expect(trackedCalls("Enable Region Succeeded")).toEqual([]);

    response.resolve();
    await waitFor(() =>
      expect(trackedCalls("Enable Region Succeeded")).toEqual([
        ["Enable Region Succeeded", { regionId: REGION_ID }],
      ]),
    );
    expect(mockTrack).not.toHaveBeenCalledWith(
      "Enable Region Failed",
      expect.anything(),
    );
  });

  it("tracks one failure once every retry has failed", async () => {
    vi.spyOn(console, "error").mockImplementation(() => {});
    const requestCount = respondToEnableRegion(500);
    await enableRegion();

    expect(await screen.findByText("Failed to enable region.")).toBeVisible();
    expect(requestCount()).toBe(5);
    expect(trackedCalls("Enable Region Failed")).toEqual([
      ["Enable Region Failed", { regionId: REGION_ID, status: 500 }],
    ]);
    expect(await findButton()).toBeEnabled();
  });
});
