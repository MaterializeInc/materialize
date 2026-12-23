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
  EnabledEnvironment,
  Environment,
  EnvironmentStatus,
  LoadedEnvironment,
  mergeEnvironmentsWithHealth,
} from "~/store/environments";
import {
  creatingEnvironment,
  disabledEnvironment,
  healthyEnvironment,
  renderComponent,
  RenderWithPathname,
  setFakeEnvironment,
} from "~/test/utils";

import { EnvironmentNotReadyRoutes } from "./EnvironmentNotReadyRoutes";
import { getSetupProgress, getSetupStage } from "./setupProgress";

const enabledWith = (
  status: EnvironmentStatus,
  secondsAgo = 5,
): EnabledEnvironment => ({
  ...healthyEnvironment,
  enabledAt: new Date(Date.now() - secondsAgo * 1_000).toISOString(),
  status,
});
const booting: EnvironmentStatus = { health: "booting", errors: [] };

const renderPage = (
  environment: LoadedEnvironment,
  path = "/creating-environment",
) =>
  renderComponent(
    <RenderWithPathname>
      <EnvironmentNotReadyRoutes user={dummyValidUser} />
    </RenderWithPathname>,
    {
      initializeState: ({ set }) =>
        setFakeEnvironment(set, "aws/us-east-1", environment),
      initialRouterEntries: [path],
    },
  );

/** Feeds the screen what a poll of the region would. */
const pollReturns = (environment: Environment) =>
  act(() =>
    getStore().set(
      mergeEnvironmentsWithHealth,
      new Map([["aws/us-east-1", environment]]),
    ),
  );

const activeStage = () =>
  within(screen.getByRole("list", { name: "Environment setup stages" }))
    .getAllByRole("listitem")
    .find((item) => item.getAttribute("aria-current") === "step");

describe("CreatingEnvironment", () => {
  it("shows the environment being created", async () => {
    await renderPage(creatingEnvironment);

    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(activeStage()).toHaveTextContent("Provisioning in aws/us-east-1");
    expect(
      screen.getByRole("button", { name: /Setting up your environment/ }),
    ).toBeDisabled();
    expect(
      screen.queryByRole("link", { name: /Open console/ }),
    ).not.toBeInTheDocument();
    expect(document.title).not.toMatch(/ready/i);
  });

  it("moves to starting Materialize once the region is enabled", async () => {
    await renderPage(enabledWith(booting));

    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(activeStage()).toHaveTextContent(/^Starting$/);
  });

  it("says so when the wait is longer than usual", async () => {
    await renderPage(enabledWith(booting, 120));

    expect(
      await screen.findByText("Taking longer than usual.", { exact: false }),
    ).toBeVisible();
  });

  it("leads with opening the console once the environment is ready", async () => {
    await renderPage(healthyEnvironment);

    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
    // One way into the console, not two.
    expect(screen.getByRole("link", { name: /Open console/ })).toHaveAttribute(
      "href",
      "/regions/aws-us-east-1",
    );
    // The bar stays, full, with every stage done.
    expect(screen.getByRole("progressbar")).toHaveAttribute(
      "aria-valuenow",
      "100",
    );
    expect(activeStage()).toBeUndefined();
    // It opened on a running environment, so it cannot say how long it took.
    expect(screen.getByRole("status")).toHaveTextContent(
      /^Materialize is running in aws\/us-east-1\.$/,
    );
    expect(
      screen.getByRole("list", { name: "Environment setup stages" }),
    ).not.toHaveTextContent("aws/us-east-1");
    expect(
      screen.queryByRole("button", { name: /Setting up your environment/ }),
    ).not.toBeInTheDocument();
    // The page says it already.
    expect(
      screen.queryByText("aws/us-east-1 is ready!"),
    ).not.toBeInTheDocument();
  });

  it("says it is ready in the tab title, until the page is left", async () => {
    const titleBefore = document.title;
    const { unmount } = await renderPage(healthyEnvironment);

    await waitFor(() => expect(document.title).toMatch(/^Environment ready/));
    unmount();
    expect(document.title).toBe(titleBefore);
  });

  it("uses the device width only while the setup page is open", async () => {
    const { unmount } = await renderPage(creatingEnvironment);
    const viewport = document.head.querySelector('meta[name="viewport"]');
    expect(viewport).toHaveAttribute(
      "content",
      expect.stringContaining("width=device-width"),
    );
    unmount();
    expect(viewport).not.toBeInTheDocument();
  });

  it("links back from the slides", async () => {
    await renderPage(creatingEnvironment, "/incremental-updates");

    expect(
      await screen.findByRole("link", { name: /Back to environment setup/ }),
    ).toHaveAttribute("href", "/creating-environment");
  });

  it("goes back to choosing a region when none is being created", async () => {
    await renderPage(disabledEnvironment);

    await waitFor(() =>
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        "/enable-region",
      ),
    );
  });

  it("leaves for the console when the environment never came up", async () => {
    await renderPage(enabledWith({ health: "crashed", errors: [] }));

    await waitFor(() =>
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        "/regions/aws-us-east-1",
      ),
    );
  });
});

describe("CreatingEnvironment, choosing how to start", () => {
  it("says what opening the console does, before and after it can", async () => {
    await renderPage(creatingEnvironment);
    expect(
      await screen.findByText("You can open the console when setup finishes."),
    ).toBeVisible();

    await pollReturns(healthyEnvironment);
    expect(
      await screen.findByText("Start with the SQL Shell quickstart."),
    ).toBeVisible();
  });
});

describe("CreatingEnvironment, as polling reports progress", () => {
  it("starts a second setup from the beginning", async () => {
    const bar = () =>
      Number(screen.getByRole("progressbar").getAttribute("aria-valuenow"));
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");

    // 25 seconds in, the bar is most of the way along. Then it is ready.
    const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 25_000);
    await waitFor(() => expect(bar()).toBeGreaterThan(60), { timeout: 3_000 });
    await pollReturns(healthyEnvironment);
    await screen.findByText("Your environment is ready.");

    await pollReturns(creatingEnvironment);
    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(bar()).toBeLessThan(20);
    clock.mockRestore();
  });

  it("times a setup that starts again from then, not from when the page opened", async () => {
    await renderPage(healthyEnvironment);
    await screen.findByText("Your environment is ready.");

    // A minute and a half later, the environment is being set up again.
    const clock = vi.spyOn(Date, "now").mockReturnValue(Date.now() + 90_000);
    await pollReturns(creatingEnvironment);
    clock.mockRestore();

    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(screen.getByText("Choose an example while you wait.")).toBeVisible();
    expect(
      Number(screen.getByRole("progressbar").getAttribute("aria-valuenow")),
    ).toBeLessThan(20);
  });

  it("follows an environment from creating to ready without a reload", async () => {
    await renderPage(creatingEnvironment);
    expect(
      await screen.findByRole("heading", {
        name: "Creating your environment.",
      }),
    ).toBeVisible();
    expect(activeStage()).toHaveTextContent("Provisioning in aws/us-east-1");

    await pollReturns(enabledWith(booting));
    expect(activeStage()).toHaveTextContent(/^Starting$/);
    expect(
      screen.getByRole("button", { name: /Setting up your environment/ }),
    ).toBeDisabled();

    await pollReturns(enabledWith({ ...healthyEnvironment.status }));
    expect(
      await screen.findByRole("heading", {
        name: "Your environment is ready.",
      }),
    ).toBeVisible();
    expect(screen.getByRole("link", { name: /Open console/ })).toBeVisible();
    expect(activeStage()).toBeUndefined();
    expect(screen.getByRole("progressbar")).toHaveAttribute(
      "aria-valuenow",
      "100",
    );
    // It watched the environment come up, so it says how long that took.
    expect(screen.getByRole("status")).toHaveTextContent(
      /^Started in \d+ seconds?\.$/,
    );
    const stages = within(
      screen.getByRole("list", { name: "Environment setup stages" }),
    ).getAllByRole("listitem");
    expect(stages[0]).toHaveTextContent("✓ Provisioning in aws/us-east-1");
    expect(stages[1]).toHaveTextContent("✓ Starting");
    expect(stages[2]).toHaveTextContent("✓ Network");
    expect(stages[3]).toHaveTextContent("✓ Ready");
    expect(document.title).toMatch(/^Environment ready/);
  });

  it("goes straight to ready when booting falls between two polls", async () => {
    await renderPage(creatingEnvironment);
    expect(await screen.findByText("Creating your environment.")).toBeVisible();

    await pollReturns(enabledWith(healthyEnvironment.status));
    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
    expect(screen.getByRole("progressbar")).toHaveAttribute(
      "aria-valuenow",
      "100",
    );
    expect(screen.getByRole("status")).toHaveTextContent(
      /^Started in \d+ seconds?\.$/,
    );
  });

  it("keeps the region in the status without a duration after a slow setup", async () => {
    await renderPage(enabledWith(booting, 120));
    await pollReturns(enabledWith(healthyEnvironment.status, 120));
    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
    expect(screen.getByRole("status")).toHaveTextContent(
      /^Materialize is running in aws\/us-east-1\.$/,
    );
  });

  it("keeps its place through a failed poll, then finishes", async () => {
    await renderPage(creatingEnvironment);
    expect(await screen.findByText("Creating your environment.")).toBeVisible();

    await pollReturns({
      state: "unknown",
      errors: [{ message: "Network error" }],
    });
    expect(screen.getByText("Creating your environment.")).toBeVisible();
    expect(screen.getByTestId("pathname")).toHaveTextContent(
      "/creating-environment",
    );

    await pollReturns(healthyEnvironment);
    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
  });

  it("picks up where it was after a reload", async () => {
    await renderPage(enabledWith(booting, 15));

    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(activeStage()).toHaveTextContent(/^Starting$/);
    // The bar starts from the time already waited, not from empty.
    expect(
      Number(screen.getByRole("progressbar").getAttribute("aria-valuenow")),
    ).toBeGreaterThan(65);
  });

  it("tells someone reading the slides that it is ready", async () => {
    await renderPage(creatingEnvironment, "/incremental-updates");
    expect(await screen.findByText("Incremental updates")).toBeVisible();

    await pollReturns(healthyEnvironment);
    expect(await screen.findByText("aws/us-east-1 is ready!")).toBeVisible();
    expect(
      screen.getByRole("link", { name: /Navigate to Console/ }),
    ).toHaveAttribute("href", "/regions/aws-us-east-1");
  });
});

describe("the slides offered while waiting", () => {
  it("can be read from start to finish, ending at the console", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment, "/incremental-updates");

    const slides = [
      ["Incremental updates", /The Materialize ecosystem/],
      ["Standard SQL support", /Learn about incremental updates/],
      ["Strong consistency guarantees", /Integrate with your data stack/],
    ] as const;
    for (const [title, next] of slides) {
      expect(await screen.findByRole("heading", { name: title })).toBeVisible();
      await user.click(screen.getByRole("link", { name: next }));
    }
    expect(
      await screen.findByRole("heading", {
        name: "Integrate with your data stack",
      }),
    ).toBeVisible();
    expect(screen.getByRole("button", { name: /Open Console/ })).toBeDisabled();

    await pollReturns(healthyEnvironment);
    expect(
      await screen.findByRole("link", { name: /Open console/ }),
    ).toHaveAttribute("href", "/regions/aws-us-east-1");
  });
});

describe("getSetupProgress", () => {
  it("never goes backwards or fills up before the environment is ready", () => {
    const values = [
      ...[0, 5, 20, 90].map((s) => getSetupProgress("creating", s)),
      ...[90, 600].map((s) => getSetupProgress("starting", s)),
    ];
    expect(values).toEqual([...values].sort((a, b) => a - b));
    expect(values.at(-1)).toBeLessThan(100);
    expect(getSetupProgress("ready", 1)).toBe(100);
  });

  it("does not run ahead of the phase the region API reports", () => {
    const late = 600;
    const provisioning = getSetupProgress("creating", late, "provisioning");
    const starting = getSetupProgress("starting", late, "starting");
    const promoting = getSetupProgress("starting", late, "promoting");
    const network = getSetupProgress("connecting", late, "configuring-network");
    expect(provisioning).toBeLessThan(starting);
    expect(starting).toBeLessThan(promoting);
    expect(promoting).toBeLessThan(network);
    expect(network).toBeLessThan(100);
    // Early on, the phase holds nothing back.
    expect(getSetupProgress("creating", 2, "provisioning")).toBe(
      getSetupProgress("creating", 2),
    );
    // A phase it does not know is treated like no phase.
    expect(getSetupProgress("starting", late, "something-new")).toBe(
      getSetupProgress("starting", late),
    );
  });

  it("keeps moving through the first seconds of starting", () => {
    // Environments reach this stage within a second or two and spend most of
    // the wait in it, so a floor here leaves the bar still.
    const values = [0, 2, 5, 10].map((s) => getSetupProgress("starting", s));
    for (let i = 1; i < values.length; i++) {
      expect(values[i]).toBeGreaterThan(values[i - 1] + 5);
    }
    expect(values[0]).toBeLessThan(10);
  });
});

describe("getSetupStage", () => {
  it("follows the phase the region API reports", () => {
    expect(
      getSetupStage({
        ...creatingEnvironment,
        deploymentPhase: "provisioning",
      }),
    ).toBe("creating");
    expect(
      getSetupStage({ ...creatingEnvironment, deploymentPhase: "starting" }),
    ).toBe("starting");
    expect(
      getSetupStage({ ...enabledWith(booting), deploymentPhase: "promoting" }),
    ).toBe("starting");
    expect(
      getSetupStage({
        ...enabledWith(booting),
        deploymentPhase: "configuring-network",
      }),
    ).toBe("connecting");
    // The API is done, but the console has not reached the environment yet.
    expect(
      getSetupStage({ ...enabledWith(booting), deploymentPhase: "ready" }),
    ).toBe("connecting");
  });

  it("calls a healthy environment ready whatever its phase, as in an upgrade", () => {
    expect(
      getSetupStage({ ...healthyEnvironment, deploymentPhase: "starting" }),
    ).toBe("ready");
  });

  it("goes by what the console knows when there is no phase, or a new one", () => {
    expect(getSetupStage(creatingEnvironment)).toBe("creating");
    expect(getSetupStage(enabledWith(booting))).toBe("starting");
    expect(
      getSetupStage({
        ...enabledWith(booting),
        deploymentPhase: "something-new" as "starting",
      }),
    ).toBe("starting");
  });
});
