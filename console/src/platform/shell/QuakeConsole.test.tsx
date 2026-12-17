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
import { onTestFinished } from "vitest";

import { AppErrorBoundary } from "~/components/AppErrorBoundary";
import { renderComponent } from "~/test/utils";

import QuakeConsole from "./QuakeConsole";
import Shell from "./Shell";

vi.mock("./Shell", () => ({
  default: vi.fn(() => <textarea data-testid="shell-stub" />),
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

  it("keeps the page mounted when the shell fails to render", async () => {
    await renderComponent(
      <AppErrorBoundary>
        <main>Clusters</main>
        <QuakeConsole />
      </AppErrorBoundary>,
    );
    const page = screen.getByRole("main");

    const error = new Error("Failed to render a result");
    const ignoreExpectedError = (event: ErrorEvent) => {
      if (event.error === error) event.preventDefault();
    };
    window.addEventListener("error", ignoreExpectedError);
    onTestFinished(() =>
      window.removeEventListener("error", ignoreExpectedError),
    );

    await vi.mocked(Shell).withImplementation(
      () => {
        throw error;
      },
      async () => {
        pressHotkey();
        await screen.findByText(error.message);
      },
    );

    expect(page).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Try again" }));
    expect(await screen.findByTestId("shell-stub")).toBeVisible();
  });

  it("focuses the page's prompt on the Shell page", async () => {
    await renderComponent(
      <>
        <div data-testid="shell">
          <div
            className="cm-content"
            contentEditable
            data-testid="page-prompt"
          />
        </div>
        <QuakeConsole />
      </>,
      { initialRouterEntries: ["/regions/aws-us-east-1/shell"] },
    );
    pressHotkey();
    expect(screen.getByTestId("page-prompt")).toHaveFocus();
    expect(screen.queryByTestId("quake-console")).not.toBeInTheDocument();
  });
});
