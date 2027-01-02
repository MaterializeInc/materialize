// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useAtomValue } from "jotai";
import { http, HttpResponse } from "msw";
import React from "react";

import { buildCloudOrganizationsResponse } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { CloudAppConfig, SelfManagedAppConfig } from "~/config/AppConfig";
import { appConfigAtom } from "~/config/store";
import { dummyValidUser } from "~/external-library-wrappers/__mocks__/frontegg";
import {
  type ITeamUserPermission,
  useAuthUser,
} from "~/external-library-wrappers/frontegg";
import EnvironmentSelect from "~/layouts/EnvironmentSelect";
import {
  currentRegionIdAtom,
  environmentsWithHealth,
} from "~/store/environments";
import {
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

import { AuthenticatedRoutes } from "./AuthenticatedRoutes";

// The app shell and the page itself each fetch data this test doesn't cover,
// so stub them rather than mocking every endpoint they need.
vi.mock("~/components/AppInitializer", () => ({
  AppInitializer: () => null,
}));
vi.mock("~/layouts/BaseLayout", () => ({
  BaseLayout: ({ children }: React.PropsWithChildren) => children,
}));
// A region page that suspends forever in `mockSlowRegion.id`, so a test can
// see what stays on screen while a newly selected region loads.
const mockSlowRegion = vi.hoisted(() => ({
  id: undefined as string | undefined,
  promise: new Promise<never>(() => {}),
}));
vi.mock("~/platform/query-history/QueryHistoryRoutes", () => {
  const RegionPage = () => {
    const regionId = useAtomValue(currentRegionIdAtom);
    if (regionId === mockSlowRegion.id) throw mockSlowRegion.promise;
    return (
      <>
        <div>Query History</div>
        <div>Showing {regionId as string}</div>
      </>
    );
  };
  return {
    default: () => (
      <React.Suspense fallback={<div>Loading region page</div>}>
        <RegionPage />
      </React.Suspense>
    ),
  };
});
vi.mock("~/platform/support/SupportPage", () => ({
  default: () => <div>Support page</div>,
}));
vi.mock("~/platform/billing/UsageRoutes", () => ({
  default: () => <div>Usage page</div>,
}));
vi.mock("~/platform/byoc/ByocRoutes", () => ({
  ByocRoutes: () => <div>BYOC page</div>,
}));
const mockFlags = vi.hoisted((): Record<string, boolean> => ({}));
vi.mock("~/hooks/useFlags", () => ({
  useFlags: () => mockFlags,
}));

const mockTrack = vi.hoisted(() => vi.fn());
vi.mock("~/analytics/segment", () => ({
  // Like the real one, `track` can change between renders.
  useSegment: () => ({ track: (...args: unknown[]) => mockTrack(...args) }),
}));

const SELF_MANAGED_REGION_ID = "local/flexible-deployment";
const SELF_MANAGED_REGION_SLUG = "local-flexible-deployment";

const BILLING_ADMIN_PERMISSIONS = [
  "materialize.invoice.read",
  "materialize.billing.write",
];

describe("AuthenticatedRoutes", () => {
  beforeEach(() => {
    Object.assign(mockFlags, {
      "support-page-cns-147": true,
      "byoc-setup-cdx-22": true,
    });
  });

  afterEach(() => {
    vi.mocked(useAuthUser).mockReset();
    mockTrack.mockClear();
  });

  const renderHomeWithPermissions = (keys: string[]) => {
    vi.mocked(useAuthUser).mockReturnValue({
      ...dummyValidUser,
      permissions: keys.map((key) => ({ key })) as ITeamUserPermission[],
      roles: [],
    });
    return renderComponent(<AuthenticatedRoutes />, {
      initialRouterEntries: ["/"],
      initializeState: async ({ set }) => {
        set(appConfigAtom, new CloudAppConfig());
        await setFakeEnvironment(set, "aws/us-east-1", {
          state: "disabled",
          errors: [],
        });
      },
    });
  };

  it("sends a Billing Admin without environment access to usage", async () => {
    await renderHomeWithPermissions(BILLING_ADMIN_PERMISSIONS);

    expect(await screen.findByText("Usage page")).toBeVisible();
  });

  it("tells a user with neither database access nor invoice read that they lack access", async () => {
    await renderHomeWithPermissions([]);

    expect(
      await screen.findByText("You don't have database access"),
    ).toBeVisible();
  });

  it("shows a Billing Admin the blocked notice for a blocked organization", async () => {
    server.use(
      buildCloudOrganizationsResponse({
        payload: {
          id: "org_id",
          name: "Test Organization",
          blocked: true,
          onboarded: true,
          trialExpiresAt: null,
          subscription: { type: "capacity", marketplace: "direct" },
        },
      }),
    );
    await renderHomeWithPermissions(BILLING_ADMIN_PERMISSIONS);

    expect(
      await screen.findByText(
        "Your Materialize plan has lapsed or is upgrading",
      ),
    ).toBeVisible();
    expect(screen.queryByText("Usage page")).not.toBeInTheDocument();
    expect(mockTrack).not.toHaveBeenCalled();
  });

  it("leaves the blocked notice for Enable region once the organization is unblocked", async () => {
    const organization = {
      id: "org_id",
      name: "Test Organization",
      blocked: true,
      onboarded: true,
      trialExpiresAt: null,
      subscription: { type: "on-demand", marketplace: "direct" },
    } as const;
    server.use(buildCloudOrganizationsResponse({ payload: organization }));
    vi.useFakeTimers({
      shouldAdvanceTime: true,
      toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"],
    });
    try {
      await renderHomeWithPermissions(["materialize.database.access"]);
      expect(
        await screen.findByText(
          "Your Materialize plan has lapsed or is upgrading",
        ),
      ).toBeVisible();
      // NOTE: The notice's own organization query refetches on mount. Staying
      // blocked through a full interval keeps that refetch from passing the
      // test without a poll.
      await act(() => vi.advanceTimersByTimeAsync(5_000));
      expect(
        screen.getByText("Your Materialize plan has lapsed or is upgrading"),
      ).toBeVisible();
      expect(mockTrack.mock.calls).toEqual([
        ["Enable Region Unavailable", { reason: "organization_blocked" }],
      ]);

      server.use(
        buildCloudOrganizationsResponse({
          payload: { ...organization, blocked: false },
        }),
      );
      await act(() => vi.advanceTimersByTimeAsync(5_000));

      expect(
        await screen.findByText(
          "Where would you like to run your Materialize environment?",
        ),
      ).toBeVisible();
      expect(
        screen.queryByText("Your Materialize plan has lapsed or is upgrading"),
      ).not.toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("does not poll the organization while it is unblocked", async () => {
    let organizationRequests = 0;
    server.use(
      http.get("*/api/organization", () => {
        organizationRequests += 1;
        return HttpResponse.json({
          id: "org_id",
          name: "Test Organization",
          blocked: false,
          onboarded: true,
          trialExpiresAt: null,
          subscription: { type: "on-demand", marketplace: "direct" },
        });
      }),
    );
    vi.useFakeTimers({
      shouldAdvanceTime: true,
      toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval"],
    });
    try {
      await renderHomeWithPermissions(["materialize.database.access"]);
      expect(
        await screen.findByText(
          "Where would you like to run your Materialize environment?",
        ),
      ).toBeVisible();
      const requestsAfterLoad = organizationRequests;

      await act(() => vi.advanceTimersByTimeAsync(15_000));

      expect(organizationRequests).toBe(requestsAfterLoad);
    } finally {
      vi.useRealTimers();
    }
  });

  it("renders query history in self-managed deployments", async () => {
    await renderComponent(<AuthenticatedRoutes />, {
      initialRouterEntries: [
        `/regions/${SELF_MANAGED_REGION_SLUG}/query-history`,
      ],
      initializeState: async ({ set }) => {
        set(appConfigAtom, new SelfManagedAppConfig());
        await setFakeEnvironment(
          set,
          SELF_MANAGED_REGION_ID,
          healthyEnvironment,
        );
      },
    });

    expect(await screen.findByText("Query History")).toBeVisible();
  });

  it("replaces the previous region's page while the newly selected region loads", async () => {
    mockSlowRegion.id = "aws/eu-west-1";
    vi.mocked(useAuthUser).mockReturnValue(dummyValidUser);
    const startPath = "/regions/aws-us-east-1/query-history";
    // NOTE: EnvironmentSelect builds the new path from window.location, which
    // the test's memory router doesn't update.
    window.history.replaceState({}, "", startPath);
    const user = userEvent.setup();
    try {
      await renderComponent(
        <>
          <EnvironmentSelect user={dummyValidUser} />
          <AuthenticatedRoutes />
        </>,
        {
          initialRouterEntries: [startPath],
          initializeState: ({ set }) => {
            set(appConfigAtom, new CloudAppConfig());
            set(currentRegionIdAtom, "aws/us-east-1");
            set(
              environmentsWithHealth,
              new Map([
                ["aws/us-east-1", healthyEnvironment],
                ["aws/eu-west-1", healthyEnvironment],
              ]),
            );
          },
        },
      );
      expect(await screen.findByText("Showing aws/us-east-1")).toBeVisible();

      await user.click(screen.getByLabelText("Environment"));
      await user.click(await screen.findByText("aws/eu-west-1"));

      expect(await screen.findByText("Loading region page")).toBeVisible();
      expect(
        screen.queryByText("Showing aws/us-east-1"),
      ).not.toBeInTheDocument();
    } finally {
      mockSlowRegion.id = undefined;
    }
  });

  it("renders the support page in Cloud", async () => {
    await renderComponent(<AuthenticatedRoutes />, {
      initialRouterEntries: ["/support"],
      initializeState: async ({ set }) => {
        set(appConfigAtom, new CloudAppConfig());
        await setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment);
      },
    });

    expect(await screen.findByText("Support page")).toBeVisible();
  });

  it("keeps impersonation off the support page", async () => {
    // Impersonation sends every global API request as a GET, so opening a
    // ticket would look like it worked.
    const appConfig = new CloudAppConfig();
    appConfig.isImpersonating = true;
    await renderComponent(<AuthenticatedRoutes />, {
      initialRouterEntries: ["/support"],
      initializeState: async ({ set }) => {
        set(appConfigAtom, appConfig);
        await setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment);
      },
    });

    // The page renders synchronously when it's allowed, as the Cloud test
    // above shows, so it's absent from the first render here.
    expect(screen.queryByText("Support page")).not.toBeInTheDocument();
  });

  const renderCloudRoute = (path: string, appConfig = new CloudAppConfig()) =>
    renderComponent(<AuthenticatedRoutes />, {
      initialRouterEntries: [path],
      initializeState: async ({ set }) => {
        set(appConfigAtom, appConfig);
        await setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment);
      },
    });

  it("renders the BYOC page in Cloud", async () => {
    await renderCloudRoute("/byoc");

    expect(await screen.findByText("BYOC page")).toBeVisible();
  });

  it("keeps the BYOC page off while its flag is off", async () => {
    mockFlags["byoc-setup-cdx-22"] = false;
    await renderCloudRoute("/byoc");

    // The page renders synchronously when it's allowed, as the Cloud test
    // above shows, so it's absent from the first render here.
    expect(screen.queryByText("BYOC page")).not.toBeInTheDocument();
  });

  it("keeps impersonation off the BYOC page", async () => {
    const appConfig = new CloudAppConfig();
    appConfig.isImpersonating = true;
    await renderCloudRoute("/byoc", appConfig);

    expect(screen.queryByText("BYOC page")).not.toBeInTheDocument();
  });
});
