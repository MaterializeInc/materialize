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
import React from "react";

import { dummyValidUser } from "~/external-library-wrappers/__mocks__/frontegg";
import { getStore } from "~/jotai";
import {
  currentRegionIdAtom,
  environmentsWithHealth,
  mergeEnvironmentsWithHealth,
} from "~/store/environments";
import {
  creatingEnvironment,
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

// The page leaves the preview bar out of the tests, so this loads the page as
// a build would.
const renderPageWithPreviewBar = async () => {
  vi.stubEnv("MODE", "development");
  vi.resetModules();
  const { CreatingEnvironment } = await import("./CreatingEnvironment");
  await renderComponent(<CreatingEnvironment user={dummyValidUser} />, {
    initializeState: ({ set }) =>
      setFakeEnvironment(set, "aws/us-east-1", healthyEnvironment),
  });
  return userEvent.setup();
};

const activeStage = () =>
  within(screen.getByRole("list", { name: "Environment setup stages" }))
    .getAllByRole("listitem")
    .find((item) => item.getAttribute("aria-current") === "step");

const previewNetwork = async (user: ReturnType<typeof userEvent.setup>) => {
  await user.click(await screen.findByRole("button", { name: "Network" }));
  await waitFor(() => expect(activeStage()).toHaveTextContent("Network"));
  expect(screen.getByRole("button", { name: "Copy prompt" })).toBeEnabled();
};

const expectRealProvisioning = async (regionId: string) => {
  await waitFor(() =>
    expect(screen.queryByRole("toolbar")).not.toBeInTheDocument(),
  );
  expect(activeStage()).toHaveTextContent(`Provisioning in ${regionId}`);
  expect(screen.getByRole("button", { name: "Copy prompt" })).toBeDisabled();
};

describe("CreatingEnvironment, leaving a preview", () => {
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it("drops the previewed state when the region changes", async () => {
    const user = await renderPageWithPreviewBar();
    await previewNetwork(user);

    await act(() => {
      const store = getStore();
      store.set(
        environmentsWithHealth,
        new Map(store.get(environmentsWithHealth)).set(
          "aws/eu-west-1",
          creatingEnvironment,
        ),
      );
      store.set(currentRegionIdAtom, "aws/eu-west-1");
    });
    await expectRealProvisioning("aws/eu-west-1");
  });

  it("drops the previewed state when the real environment sets up again", async () => {
    const user = await renderPageWithPreviewBar();
    await previewNetwork(user);

    await act(() =>
      getStore().set(
        mergeEnvironmentsWithHealth,
        new Map([["aws/us-east-1", creatingEnvironment]]),
      ),
    );
    await expectRealProvisioning("aws/us-east-1");
  });
});
