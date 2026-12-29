// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ColorModeProvider } from "@chakra-ui/react";
import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";
import { useLocation } from "react-router-dom";

import { renderComponent } from "~/test/utils";

import { progressKey, readProgress } from "./progress";
import { QuickstartModal } from "./QuickstartModal";
import { AIRLINE_SCENARIO } from "./scenario";

const scope = {
  userId: "user-1",
  organizationId: "org-1",
  regionId: "aws/us-east-1",
};

const key = progressKey({ ...scope, scenarioKey: AIRLINE_SCENARIO.key });
const resumeAt = (step: number) => {
  window.localStorage.setItem(
    key,
    JSON.stringify({
      step,
      completed: Array.from({ length: step }, (_, i) => i),
    }),
  );
};
const CurrentPath = () => <output>{useLocation().pathname}</output>;

const renderModal = async (
  overrides: Partial<typeof scope> = {},
  canCreate = true,
  path = "/",
) => {
  const onClose = vi.fn();
  const rendered = await renderComponent(
    <ColorModeProvider
      options={{ initialColorMode: "light", useSystemColorMode: false }}
    >
      <CurrentPath />
      <QuickstartModal
        isOpen
        onClose={onClose}
        scenario={AIRLINE_SCENARIO}
        canCreate={canCreate}
        promptDetails={{
          user: "user@example.com",
          sqlAddress: "demo.example.com:6875",
          httpAddress: "demo.example.com:443",
        }}
        scope={{ ...scope, ...overrides }}
      />
    </ColorModeProvider>,
    { initialRouterEntries: [path] },
  );
  await waitFor(() => expect(screen.getByRole("dialog")).toBeVisible());
  return { ...rendered, onClose };
};

const currentStep = () =>
  within(screen.getByRole("list", { name: "Quickstart steps" }))
    .getAllByRole("button")
    .find((button) => button.getAttribute("aria-current") === "step");

describe("QuickstartModal", () => {
  beforeEach(() => window.localStorage.clear());

  it("walks through all five simulations, then opens the SQL Shell", async () => {
    const user = userEvent.setup();
    const { onClose } = await renderModal();
    const results = [
      "3 tables loaded",
      "= 35 min",
      "35 min",
      "Key lookup",
      "1 alert",
    ];
    for (const [i, step] of AIRLINE_SCENARIO.steps.entries()) {
      expect(
        await screen.findByRole("heading", { name: step.title }),
      ).toBeVisible();
      expect(currentStep()).toHaveAccessibleName(`${i + 1}. ${step.label}`);
      await user.click(screen.getByRole("button", { name: step.action }));
      expect(currentStep()).toHaveAccessibleName(/completed/);
      expect(await screen.findByText(results[i])).toBeVisible();
      await user.click(
        screen.getByRole("button", { name: /^(Continue|Finish)$/ }),
      );
    }
    expect(
      screen.getByRole("heading", { name: "That’s a live context layer." }),
    ).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Open SQL Shell" }));
    expect(onClose).toHaveBeenCalledTimes(1);
    expect(
      screen.getByText("/regions/aws-us-east-1/shell"),
    ).toBeInTheDocument();
    expect(readProgress(key, 6)).toMatchObject({
      step: 5,
      completed: [0, 1, 2, 3, 4],
    });
  });

  it("unlocks only the next step and allows revisiting completed steps", async () => {
    const user = userEvent.setup();
    await renderModal();
    const view = screen.getByRole("button", { name: "2. View" });
    expect(view).toBeDisabled();
    expect(
      screen.getByRole("button", { name: "5. Live updates" }),
    ).toBeDisabled();
    await user.click(screen.getByRole("button", { name: "Load sample data" }));
    expect(screen.getByText(/Arrive 10:10/)).toBeVisible();
    expect(view).toBeEnabled();
    await user.click(view);
    expect(screen.getByRole("button", { name: "3. Query" })).toBeDisabled();
    await user.click(
      screen.getByRole("button", { name: "1. Sources, completed" }),
    );
    expect(currentStep()).toHaveAccessibleName("1. Sources, completed");
  });

  it("labels the simulation and copies the exact SQL for the selected step", async () => {
    const user = userEvent.setup();
    resumeAt(2);
    await renderModal();
    expect(await screen.findByText(/Simulation only/)).toBeVisible();
    expect(
      screen.queryByRole("button", { name: "View SQL" }),
    ).not.toBeInTheDocument();
    expect(
      await screen.findByRole("region", { name: "SQL preview" }),
    ).toBeVisible();
    expect(await screen.findByText("SELECT")).toBeVisible();
    expect(screen.getByRole("img")).toHaveAccessibleName(
      /SELECT reads connection_risk/,
    );
    await user.click(screen.getByRole("button", { name: "Copy SQL" }));
    expect(await navigator.clipboard.readText()).toBe(
      AIRLINE_SCENARIO.steps[2].sql,
    );
    await user.click(screen.getByRole("button", { name: "Run sample query" }));
    const row = screen.getByRole("table", { name: "Query result" });
    expect(within(row).getByText("Ada Park")).toBeVisible();
    expect(within(row).getByText("35 min")).toBeVisible();
  });

  it("reports clipboard failure without marking the step complete", async () => {
    const user = userEvent.setup();
    const write = vi
      .spyOn(navigator.clipboard, "writeText")
      .mockRejectedValueOnce(new Error("denied"));
    try {
      await renderModal();
      await user.click(await screen.findByRole("button", { name: "View SQL" }));
      await user.click(screen.getByRole("button", { name: "Copy SQL" }));
      expect(await screen.findByText("Copy failed. Try again")).toBeVisible();
      expect(currentStep()).toHaveAccessibleName("1. Sources");
    } finally {
      write.mockRestore();
    }
  });

  it("keeps skipped steps unchecked, including after going back", async () => {
    const user = userEvent.setup();
    await renderModal();
    await user.click(await screen.findByRole("button", { name: "Skip" }));
    expect(currentStep()).toHaveAccessibleName("6. Next steps");
    expect(
      screen.queryByRole("button", { name: /completed/ }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByRole("heading", { name: "Where would you like to start?" }),
    ).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Back" }));
    expect(currentStep()).toHaveAccessibleName("1. Sources");
  });

  it("offers the region's source page and the existing agent prompt after Skip", async () => {
    const user = userEvent.setup();
    const { onClose } = await renderModal();
    await user.click(screen.getByRole("button", { name: "Skip" }));
    await user.click(
      screen.getByRole("button", { name: "Set up your coding agent" }),
    );
    await waitFor(() =>
      expect(
        screen.getByRole("heading", { name: "Agent prompt" }),
      ).toBeVisible(),
    );
    expect(screen.getAllByText(/demo.example.com/).length).toBeGreaterThan(0);
    await user.keyboard("{Escape}");
    await waitFor(() =>
      expect(
        screen.queryByRole("heading", { name: "Agent prompt" }),
      ).not.toBeInTheDocument(),
    );
    expect(onClose).not.toHaveBeenCalled();
    await user.click(
      screen.getByRole("button", { name: "Connect your own data" }),
    );
    expect(onClose).toHaveBeenCalledOnce();
    expect(
      screen.getByText("/regions/aws-us-east-1/sources/new"),
    ).toBeInTheDocument();
  });

  it("leads with the SQL Shell without permission to create sources", async () => {
    const user = userEvent.setup();
    const { onClose } = await renderModal({}, false);
    await user.click(screen.getByRole("button", { name: "Skip" }));
    expect(
      screen.queryByRole("button", { name: "Connect your own data" }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByText(/you need permission to create sources/),
    ).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Open SQL Shell" }));
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("returns to the SQL Shell when the tour was opened there", async () => {
    const user = userEvent.setup();
    const { onClose } = await renderModal(
      {},
      true,
      "/regions/aws-us-east-1/shell",
    );
    await user.click(screen.getByRole("button", { name: "Skip" }));
    await user.click(
      screen.getByRole("button", { name: "Return to SQL Shell" }),
    );
    expect(onClose).toHaveBeenCalledOnce();
  });

  it("hides the Intercom launcher only while the tour is open", async () => {
    const intercom = vi.fn();
    vi.stubGlobal("Intercom", intercom);
    try {
      const { unmount } = await renderModal();
      expect(intercom).toHaveBeenLastCalledWith("update", {
        hide_default_launcher: true,
      });
      unmount();
      expect(intercom).toHaveBeenLastCalledWith("update", {
        hide_default_launcher: false,
      });
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("only flags Ada after a delay and can replay the change", async () => {
    const user = userEvent.setup();
    resumeAt(4);
    await renderModal();
    expect(
      screen.queryByRole("button", { name: "+20 min" }),
    ).not.toBeInTheDocument();
    expect(screen.getByText("No travelers at risk")).toBeVisible();
    expect(screen.getByText("35 min")).toBeVisible();
    expect(screen.getByText("30 min")).toBeVisible();
    expect(
      screen.getByRole("img", {
        name: /indexed. Gate agent app receives live updates/,
      }),
    ).toBeVisible();
    await user.click(
      screen.getByRole("button", { name: "Delay AX 101 by 20 min" }),
    );
    expect(await screen.findByText("15 min")).toBeVisible();
    const alerts = screen.getByRole("list", { name: "At-risk travelers" });
    expect(within(alerts).getByText(/Ada Park/)).toBeVisible();
    expect(
      screen.queryByRole("button", { name: "Delay AX 101 by 20 min" }),
    ).not.toBeInTheDocument();
    expect(screen.getByText("1 alert")).toBeVisible();
    expect(screen.getByRole("button", { name: "Finish" })).toHaveFocus();
    await user.click(screen.getByRole("button", { name: "+5 min" }));
    expect(await screen.findByText(/Exactly 30 minutes/)).toBeVisible();
    expect(within(alerts).queryByText(/Ada Park/)).not.toBeInTheDocument();
    expect(screen.getByText("No alerts")).toBeVisible();
    expect(screen.getByText("30 min left")).toBeVisible();
    await user.click(screen.getByRole("button", { name: "On time" }));
    expect(await screen.findByText("35 min")).toBeVisible();
    expect(screen.getByText("No alerts")).toBeVisible();
    await user.click(screen.getByRole("button", { name: "+20 min" }));
    expect(await screen.findByText("1 alert")).toBeVisible();
    expect(currentStep()).toHaveAccessibleName("5. Live updates, completed");
  });

  it("keeps the subscription separate from the selected delay update on resume", async () => {
    const user = userEvent.setup();
    resumeAt(4);
    const first = await renderModal();
    await user.click(
      screen.getByRole("button", { name: "Delay AX 101 by 20 min" }),
    );
    await screen.findByText("1 alert");
    await user.click(screen.getByRole("button", { name: "+5 min" }));
    first.unmount();
    await renderModal();
    expect(screen.getByText("30 min left")).toBeVisible();
    expect(screen.getByText("No alerts")).toBeVisible();
    await user.click(screen.getByRole("button", { name: "View SQL" }));
    await user.click(screen.getByRole("button", { name: "Copy SQL" }));
    const watch = await navigator.clipboard.readText();
    expect(watch).toContain("SUBSCRIBE");
    expect(watch).toContain("time_to_connect < INTERVAL '30 minutes'");
    expect(watch).not.toContain("UPDATE");
    await user.click(screen.getByRole("button", { name: "2. Update" }));
    await user.click(screen.getByRole("button", { name: "Copy SQL" }));
    const update = await navigator.clipboard.readText();
    expect(update).toContain("SET delay = INTERVAL '5 minutes'");
    expect(update).not.toContain("SUBSCRIBE");
  });

  it("shows the result immediately with reduced motion", async () => {
    const user = userEvent.setup();
    const media = window.matchMedia("");
    await vi.mocked(window.matchMedia).withImplementation(
      (query) => ({
        ...media,
        media: query,
        matches: query.includes("prefers-reduced-motion"),
      }),
      async () => {
        resumeAt(4);
        await renderModal();
        await user.click(
          screen.getByRole("button", { name: "Delay AX 101 by 20 min" }),
        );
        expect(screen.getByText("15 min")).toBeVisible();
        expect(screen.getByRole("button", { name: "Finish" })).toBeEnabled();
      },
    );
  });

  it("resumes completed actions per region and clears them on restart", async () => {
    const user = userEvent.setup();
    resumeAt(3);
    const first = await renderModal();
    await user.click(screen.getByRole("button", { name: "Create index" }));
    first.unmount();
    const other = await renderModal({ regionId: "aws/eu-west-1" });
    expect(
      await screen.findByRole("heading", {
        name: "Will Ada make her connection?",
      }),
    ).toBeVisible();
    other.unmount();
    await renderModal();
    expect(screen.getByText("Key lookup")).toBeVisible();
    expect(currentStep()).toHaveAccessibleName("4. Index, completed");
    await user.click(screen.getByRole("button", { name: "Skip" }));
    await user.click(screen.getByRole("button", { name: "Start again" }));
    expect(currentStep()).toHaveAccessibleName("1. Sources");
    expect(
      screen.queryByRole("button", { name: /completed/ }),
    ).not.toBeInTheDocument();
    expect(screen.getByRole("img", { name: /No view yet/ })).toBeVisible();
  });
});
