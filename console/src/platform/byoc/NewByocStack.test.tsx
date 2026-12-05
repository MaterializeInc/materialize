// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import { Route, Routes } from "react-router-dom";

import { listByocStacks } from "~/api/cloudGlobalApi";
import { buildByocStackApi } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { renderComponent, RenderWithPathname } from "~/test/utils";

import { ByocRoutes } from "./ByocRoutes";

const renderWizard = async (
  options: Parameters<typeof buildByocStackApi>[0] = {},
) => {
  server.use(...buildByocStackApi(options).handlers);
  const result = await renderComponent(
    <RenderWithPathname>
      <Routes>
        <Route path="byoc/*" element={<ByocRoutes />} />
      </Routes>
    </RenderWithPathname>,
    { initialRouterEntries: ["/byoc/new"] },
  );
  const user = userEvent.setup();
  await user.click(await screen.findByRole("button", { name: /Continue/ }));
  return { ...result, user };
};

const fillConfiguration = async (user: ReturnType<typeof userEvent.setup>) => {
  await user.type(screen.getByLabelText(/Display name/), "Analytics");
  await user.type(screen.getByLabelText(/Name prefix/), "analytics");
  await user.type(screen.getByLabelText(/GCP project ID/), "analytics-byoc");
  await user.type(screen.getByLabelText(/Region/), "us-central1");
};

describe("NewByocStack", () => {
  it("creates a GCP stack and returns to the stack list", async () => {
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(screen.getByRole("button", { name: /Create stack/ }));

    await waitFor(() =>
      expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc$/),
    );
    const { data } = await listByocStacks();
    expect(data.data).toEqual([
      expect.objectContaining({
        displayName: "Analytics",
        namePrefix: "analytics",
        region: "us-central1",
        cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: true } },
      }),
    ]);
  });

  it("explains an invalid name prefix before submitting", async () => {
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.clear(screen.getByLabelText(/Name prefix/));
    await user.type(screen.getByLabelText(/Name prefix/), "Analytics_1");
    await user.tab();

    expect(
      await screen.findByText(/Use 2 to 15 lowercase letters/),
    ).toBeVisible();
    expect(screen.getByRole("button", { name: /Create stack/ })).toBeDisabled();
  });

  it("flags overlapping network ranges until the other range is fixed", async () => {
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(screen.getByLabelText(/Custom network ranges/));
    await user.type(screen.getByLabelText(/Subnet range/), "10.0.0.0/16");
    await user.type(screen.getByLabelText(/Pods range/), "10.0.1.0/24");
    await user.tab();

    expect(await screen.findByText("Overlaps the subnet range.")).toBeVisible();
    expect(screen.getByRole("button", { name: /Create stack/ })).toBeDisabled();

    await user.clear(screen.getByLabelText(/Subnet range/));
    await user.type(screen.getByLabelText(/Subnet range/), "172.16.0.0/20");
    await user.tab();

    await waitFor(() =>
      expect(screen.queryByText(/^Overlaps the/)).not.toBeInTheDocument(),
    );
    expect(screen.getByRole("button", { name: /Create stack/ })).toBeEnabled();
  });

  it("says why the stack couldn't be created", async () => {
    const { user } = await renderWizard({ internalUser: false });

    await fillConfiguration(user);
    await user.click(screen.getByRole("button", { name: /Create stack/ }));

    expect(
      await screen.findByText("Your account can't create stacks yet."),
    ).toBeVisible();
    expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc\/new$/);
  });
});
