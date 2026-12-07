// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { fireEvent, screen, waitFor } from "@testing-library/react";
import React from "react";

import { renderComponent } from "~/test/utils";

import QuakeConsole from "./QuakeConsole";

vi.mock("./Shell", () => ({
  default: ({ rendersSharedOverlays }: { rendersSharedOverlays: boolean }) => (
    <textarea
      data-testid="shell-stub"
      data-renders-shared-overlays={rendersSharedOverlays}
    />
  ),
}));

const pressHotkey = () =>
  fireEvent.keyDown(window, { code: "Backquote", ctrlKey: true });

describe("QuakeConsole", () => {
  it("drops down on the hotkey and closes on the hotkey or Escape", async () => {
    await renderComponent(<QuakeConsole />, {
      initialRouterEntries: ["/regions/aws-us-east-1/clusters"],
    });
    expect(screen.queryByTestId("quake-console")).not.toBeInTheDocument();

    pressHotkey();
    expect(await screen.findByTestId("quake-console")).toBeVisible();

    pressHotkey();
    await waitFor(() =>
      expect(screen.queryByTestId("quake-console")).not.toBeInTheDocument(),
    );

    pressHotkey();
    fireEvent.keyDown(await screen.findByTestId("shell-stub"), {
      key: "Escape",
    });
    await waitFor(() =>
      expect(screen.queryByTestId("quake-console")).not.toBeInTheDocument(),
    );
  });

  it("closes on Escape when nothing is focused, as while a command runs", async () => {
    await renderComponent(<QuakeConsole />, {
      initialRouterEntries: ["/regions/aws-us-east-1/clusters"],
    });
    pressHotkey();
    await screen.findByTestId("quake-console");

    fireEvent.keyDown(document.body, { key: "Escape" });
    await waitFor(() =>
      expect(screen.queryByTestId("quake-console")).not.toBeInTheDocument(),
    );
  });

  it("drops down on the Shell page too, leaving the shared overlays to the page's shell", async () => {
    await renderComponent(<QuakeConsole />, {
      initialRouterEntries: ["/regions/aws-us-east-1/shell"],
    });
    pressHotkey();
    expect(await screen.findByTestId("quake-console")).toBeVisible();
    expect(screen.getByTestId("shell-stub")).toHaveAttribute(
      "data-renders-shared-overlays",
      "false",
    );
  });

  it("renders the shared overlays itself on other pages", async () => {
    await renderComponent(<QuakeConsole />, {
      initialRouterEntries: ["/regions/aws-us-east-1/clusters"],
    });
    pressHotkey();
    expect(await screen.findByTestId("shell-stub")).toHaveAttribute(
      "data-renders-shared-overlays",
      "true",
    );
  });
});
