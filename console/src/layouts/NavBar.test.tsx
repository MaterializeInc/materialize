// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen } from "@testing-library/react";
import React from "react";

import { buildCloudOrganizationsResponse } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { CloudAppConfig } from "~/config/AppConfig";
import { appConfigAtom } from "~/config/store";
import { LoadedEnvironment } from "~/store/environments";
import {
  disabledEnvironment,
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

import { NavBar } from "./NavBar";

const renderNavBar = (environment: LoadedEnvironment = healthyEnvironment) =>
  renderComponent(<NavBar isCollapsed={false} />, {
    initializeState: async ({ set }) => {
      set(appConfigAtom, new CloudAppConfig());
      await setFakeEnvironment(set, "aws/us-east-1", environment);
    },
  });

describe("NavBar", () => {
  afterEach(() => {
    server.resetHandlers();
  });

  it("shows Create New when the environment is ready", async () => {
    await renderNavBar();
    expect(
      await screen.findByRole("button", { name: "Create New" }),
    ).toBeVisible();
  });

  it("hides Create New when the organization is blocked", async () => {
    server.use(
      buildCloudOrganizationsResponse({
        payload: {
          id: "org_id",
          name: "Test Organization",
          blocked: true,
          onboarded: true,
          trialExpiresAt: null,
          subscription: { type: "on-demand", marketplace: "direct" },
        },
      }),
    );
    await renderNavBar();
    expect(await screen.findByText("Usage & Billing")).toBeVisible();
    expect(
      screen.queryByRole("button", { name: "Create New" }),
    ).not.toBeInTheDocument();
  });

  it("hides Create New when the region has no environment", async () => {
    await renderNavBar(disabledEnvironment);
    expect(await screen.findByText("Usage & Billing")).toBeVisible();
    expect(
      screen.queryByRole("button", { name: "Create New" }),
    ).not.toBeInTheDocument();
  });
});
