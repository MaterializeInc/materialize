// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen, within } from "@testing-library/react";
import { http, HttpResponse } from "msw";
import React from "react";

import { ByocStack } from "~/api/cloudGlobalApi";
import { buildByocStackApi } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { renderComponent } from "~/test/utils";

import { ByocStacksPage } from "./ByocStacksPage";

const buildStack = (overrides: Partial<ByocStack>): ByocStack => ({
  name: "byoc-1",
  phase: "Applying",
  region: "us-central1",
  namePrefix: "analytics",
  cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
  deploymentMode: "Byoc",
  createdAt: new Date().toISOString(),
  externalId: "4f8e2c1a-9b3d-4e6f-8a2b-1c3d5e7f9a0b",
  ...overrides,
});

const renderPage = (stacks: ByocStack[]) => {
  server.use(...buildByocStackApi({ stacks }).handlers);
  return renderComponent(<ByocStacksPage />);
};

describe("ByocStacksPage", () => {
  it("lists each stack with its setup status", async () => {
    await renderPage([
      buildStack({
        name: "byoc-1",
        displayName: "Analytics",
        cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: true } },
      }),
      buildStack({ name: "byoc-2", phase: "Ready" }),
    ]);

    const waiting = await screen.findByRole("row", { name: /Analytics/ });
    expect(within(waiting).getByText("byoc-1")).toBeVisible();
    expect(within(waiting).getByText("GCP")).toBeVisible();
    expect(within(waiting).getByText("Waiting for access grant")).toBeVisible();
    const ready = screen.getByRole("row", { name: /byoc-2/ });
    expect(within(ready).getByText("Ready")).toBeVisible();
  });

  it("says when the organization has no stacks", async () => {
    await renderPage([]);

    expect(await screen.findByText("No stacks yet")).toBeVisible();
    expect(screen.getByRole("link", { name: "Create stack" })).toHaveAttribute(
      "href",
      "/byoc/new",
    );
  });

  it("shows an error when the stacks fail to load", async () => {
    server.use(
      http.get("*/api/stack", () => new HttpResponse(null, { status: 500 })),
    );
    await renderComponent(<ByocStacksPage />);

    expect(
      await screen.findByText("There was an error loading your stacks."),
    ).toBeVisible();
  });
});
