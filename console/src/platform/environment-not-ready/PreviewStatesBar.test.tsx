// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import { getStore } from "~/jotai";
import {
  environmentsWithHealth,
  LoadedEnvironment,
} from "~/store/environments";
import {
  creatingEnvironment,
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

import PreviewStatesBar from "./PreviewStatesBar";

const renderBar = async (
  environment: LoadedEnvironment = healthyEnvironment,
) => {
  const onPreview = vi.fn();
  const onRestart = vi.fn();
  const rendered = await renderComponent(
    <PreviewStatesBar onPreview={onPreview} onRestart={onRestart} />,
    {
      initializeState: ({ set }) =>
        setFakeEnvironment(set, "aws/us-east-1", environment),
    },
  );
  return { onPreview, onRestart, rendered };
};

describe("PreviewStatesBar", () => {
  it("hands the page a state to draw and leaves the store alone", async () => {
    const user = userEvent.setup();
    const { onPreview, onRestart } = await renderBar();
    const before = getStore().get(environmentsWithHealth);

    await user.click(await screen.findByRole("button", { name: "Starting" }));
    expect(onPreview).toHaveBeenLastCalledWith(
      expect.objectContaining({
        state: "enabled",
        deploymentPhase: "starting",
        status: { health: "booting", errors: [] },
      }),
    );
    expect(onRestart).toHaveBeenCalledTimes(1);
    expect(screen.getByRole("button", { name: "Starting" })).toHaveAttribute(
      "aria-pressed",
      "true",
    );

    await user.click(screen.getByRole("button", { name: "Creating" }));
    expect(onPreview).toHaveBeenLastCalledWith({
      state: "creating",
      deploymentPhase: "provisioning",
      errors: [],
    });
    expect(getStore().get(environmentsWithHealth)).toBe(before);
  });

  it("goes back to the real environment on Ready, on close and on leaving", async () => {
    const user = userEvent.setup();
    const { onPreview, rendered } = await renderBar();

    await user.click(await screen.findByRole("button", { name: "Slow" }));
    await user.click(screen.getByRole("button", { name: "Ready" }));
    expect(onPreview).toHaveBeenLastCalledWith(undefined);

    await user.click(screen.getByRole("button", { name: "Network" }));
    await user.click(
      screen.getByRole("button", { name: "Close preview states" }),
    );
    expect(onPreview).toHaveBeenLastCalledWith(undefined);
    expect(screen.queryByRole("toolbar")).not.toBeInTheDocument();

    onPreview.mockClear();
    rendered.unmount();
    expect(onPreview).toHaveBeenLastCalledWith(undefined);
  });

  it("stays out of the way while a real environment is being created", async () => {
    await renderBar(creatingEnvironment);
    expect(screen.queryByRole("toolbar")).not.toBeInTheDocument();
  });
});
