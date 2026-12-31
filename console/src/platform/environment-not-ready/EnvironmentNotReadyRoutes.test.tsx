// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import server from "~/api/mocks/server";
import { dummyValidUser } from "~/external-library-wrappers/__mocks__/frontegg";
import {
  type ITeamUserPermission,
  User,
} from "~/external-library-wrappers/frontegg";
import {
  creatingEnvironment,
  disabledEnvironment,
  healthyEnvironment,
  InitializeStateFn,
  renderComponent,
  RenderWithPathname,
  setFakeEnvironment,
} from "~/test/utils";

import { EnvironmentNotReadyRoutes } from "./EnvironmentNotReadyRoutes";

const mockFlags = vi.hoisted((): Record<string, boolean> => ({}));
vi.mock("~/hooks/useFlags", () => ({
  useFlags: () => mockFlags,
}));

const renderRoutes = (
  initialRouterEntries: string[],
  initializeState: InitializeStateFn = ({ set }) =>
    setFakeEnvironment(set, "aws/us-east-1", disabledEnvironment),
  user: User = dummyValidUser,
) => {
  return renderComponent(
    <RenderWithPathname>
      <EnvironmentNotReadyRoutes user={user} />
    </RenderWithPathname>,
    { initializeState, initialRouterEntries },
  );
};

describe("EnvironmentNotReadyRoutes", () => {
  afterEach(() => {
    server.resetHandlers();
    vi.clearAllMocks();
    delete mockFlags["byoc-setup-cdx-22"];
  });

  it("shows the region selector on the enable-region route", async () => {
    await renderRoutes(["/enable-region"]);
    expect(
      await screen.findByText(
        "Where would you like to run your Materialize environment?",
      ),
    ).toBeVisible();
    expect(screen.getByText("Privacy Policy")).toBeInTheDocument();
  });

  it("hides region setup from a region admin without database access", async () => {
    await renderRoutes(["/enable-region"], undefined, {
      ...dummyValidUser,
      permissions: [
        { key: "materialize.environment.read" },
        { key: "materialize.environment.write" },
      ] as ITeamUserPermission[],
    });
    expect(
      await screen.findByText("You don't have database access"),
    ).toBeVisible();
  });

  it("explains what a region is and its baseline cost", async () => {
    await renderRoutes(["/enable-region"]);
    expect(
      await screen.findByText(
        "A region is a dedicated Materialize environment",
        { exact: false },
      ),
    ).toBeVisible();
    const quickstartText = screen.getByText(
      "Every new region starts with a default",
      { exact: false },
    );
    expect(quickstartText).toBeVisible();
    expect(quickstartText).toHaveTextContent(
      "default M.1-pico quickstart cluster",
    );
    expect(screen.getByRole("link", { name: "baseline cost" })).toHaveAttribute(
      "href",
      expect.stringContaining("billing"),
    );
  });

  it("offers Bring Your Own Cloud next to the region selector", async () => {
    mockFlags["byoc-setup-cdx-22"] = true;
    await renderRoutes(["/enable-region"]);

    expect(
      await screen.findByRole("link", { name: "Bring Your Own Cloud" }),
    ).toHaveAttribute("href", "/byoc");
  });

  it("leaves Bring Your Own Cloud out while its flag is off", async () => {
    await renderRoutes(["/enable-region"]);

    expect(
      await screen.findByText(
        "Where would you like to run your Materialize environment?",
      ),
    ).toBeVisible();
    expect(
      screen.queryByRole("link", { name: "Bring Your Own Cloud" }),
    ).not.toBeInTheDocument();
  });

  it("redirects the root path directly to enable-region", async () => {
    await renderRoutes(["/"]);
    await waitFor(() => {
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        "/enable-region",
      );
    });
    expect(
      await screen.findByText(
        "Where would you like to run your Materialize environment?",
      ),
    ).toBeVisible();
  });

  it("redirects the removed onboarding-survey route to enable-region", async () => {
    await renderRoutes(["/onboarding-survey"]);
    await waitFor(() => {
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        "/enable-region",
      );
    });
  });

  it("shows account-level navigation without an enabled environment", async () => {
    await renderRoutes(["/enable-region"]);
    // Admin items are account-scoped and must stay reachable while no
    // environment is enabled.
    expect(await screen.findByText("Admin")).toBeInTheDocument();
    expect(screen.getByText("App Passwords")).toBeInTheDocument();
    expect(screen.getByText("Usage & Billing")).toBeInTheDocument();
    // Region-scoped items and object creation are hidden in this flow.
    expect(screen.queryByText("Clusters")).not.toBeInTheDocument();
    expect(screen.queryByText("SQL Shell")).not.toBeInTheDocument();
    expect(screen.queryByText("Create New")).not.toBeInTheDocument();
  });

  it("shows setup in a dialog over the region page, with the profile menu in it", async () => {
    await renderRoutes(["/creating-environment"], ({ set }) =>
      setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment),
    );
    const dialog = await screen.findByRole("dialog");
    expect(
      within(dialog).getByText("Your environment is ready."),
    ).toBeVisible();
    expect(
      within(dialog).getByRole("button", { name: "Profile" }),
    ).toBeInTheDocument();
    expect(
      within(dialog).getByRole("link", { name: "app password" }),
    ).toHaveAttribute("href", "/access/app-passwords");
    // The page behind is the one the region was enabled from. It is still
    // drawn, and out of reach while the dialog is open.
    const page = screen.getByTestId("enable-region");
    expect(page).toHaveTextContent("Welcome to Materialize");
    expect(page.closest("[aria-hidden=true]")).not.toBeNull();
    expect(screen.queryByText("Clusters")).not.toBeInTheDocument();
    expect(screen.queryByTestId("connect-menu-button")).not.toBeInTheDocument();
  });

  it("stays open: Escape does not close the setup dialog", async () => {
    const user = userEvent.setup();
    await renderRoutes(["/creating-environment"], ({ set }) =>
      setFakeEnvironment(set, "aws/us-east-1", creatingEnvironment),
    );
    const dialog = await screen.findByRole("dialog");
    await user.keyboard("{Escape}");
    expect(dialog).toBeInTheDocument();
  });

  it("does not show the welcome dialog when a region becomes ready", async () => {
    // The dialog would cover the flow's own region-ready affordances (the
    // toast and the "Open console" button).
    await renderRoutes(["/creating-environment"], ({ set }) =>
      setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment),
    );
    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
    // The dialog mounts asynchronously, so poll for it rather than checking
    // synchronously, which would pass before it had a chance to appear. The
    // explicit timeout overrides the suite-wide asyncUtilTimeout, which would
    // otherwise spend its full budget proving this negative.
    await expect(
      screen.findByTestId("welcome-dialog-close-button", undefined, {
        timeout: 2_000,
      }),
    ).rejects.toThrow();
  });
});
