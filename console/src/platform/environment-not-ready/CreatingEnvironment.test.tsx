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
  EnabledEnvironment,
  Environment,
  EnvironmentStatus,
  environmentsWithHealth,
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

import { buildAgentPrompt } from "./agentPrompt";
import { EnvironmentNotReadyRoutes } from "./EnvironmentNotReadyRoutes";
import { getSetupProgress, getSetupStage } from "./setupProgress";
import { getWorkload, WORKLOADS } from "./workloads";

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

/**
 * The drawing beside the card. It is rendered at two sizes and the window's
 * width shows one of them, so this takes whichever comes first.
 */
const diagram = (name: RegExp) =>
  screen.getAllByRole("img", { name, hidden: true })[0];

/**
 * What the prompt's dialog says. It opens the dialog, reads it and closes it
 * again, because the page behind an open dialog is hidden from queries.
 */
const prompt = async (user: ReturnType<typeof userEvent.setup>) => {
  await user.click(screen.getByRole("button", { name: "Show prompt" }));
  const dialog = await screen.findByRole("dialog", { name: "Agent prompt" });
  const text = dialog.textContent ?? "";
  await user.keyboard("{Escape}");
  await waitFor(() =>
    expect(
      screen.queryByRole("dialog", { name: "Agent prompt" }),
    ).not.toBeInTheDocument(),
  );
  return text;
};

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

  it("links to a region that works while this one is set up", async () => {
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");
    expect(
      screen.queryByRole("link", { name: /^Go to/ }),
    ).not.toBeInTheDocument();
    const regions = (other: Environment) =>
      act(() =>
        getStore().set(
          mergeEnvironmentsWithHealth,
          new Map([
            ["aws/us-east-1", creatingEnvironment as Environment],
            ["aws/eu-west-1", other],
          ]),
        ),
      );
    await regions(enabledWith(booting));
    expect(
      screen.queryByRole("link", { name: /^Go to/ }),
    ).not.toBeInTheDocument();
    await regions(healthyEnvironment as Environment);
    expect(
      await screen.findByRole("link", { name: "Go to aws/eu-west-1" }),
    ).toHaveAttribute("href", "/regions/aws-eu-west-1");
  });

  it("lets go of the focus while Account settings are open", async () => {
    // As Frontegg draws it, next to the app.
    const host = document.createElement("div");
    host.id = "frontegg-admin-portal-container-default";
    const root = host.attachShadow({ mode: "open" });
    root.innerHTML = '<div class="frontegg-root-content"></div>';
    document.body.append(host);
    try {
      await renderPage(creatingEnvironment);
      await screen.findByText("Creating your environment.");
      await waitFor(() => expect(host).toHaveAttribute("aria-hidden", "true"));
      const settings = root.firstElementChild!;
      settings.innerHTML = '<div role="dialog"><input /></div>';
      await waitFor(() => expect(host).not.toHaveAttribute("aria-hidden"));
      const input = root.querySelector("input")!;
      input.focus();
      await new Promise((resolve) => setTimeout(resolve, 50));
      expect(root.activeElement).toBe(input);
      settings.replaceChildren();
      await waitFor(() => expect(host).toHaveAttribute("aria-hidden", "true"));
    } finally {
      host.remove();
    }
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
    await screen.findByText("Creating your environment.");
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
  it("shows the quickstart hint only when ready", async () => {
    await renderPage(creatingEnvironment);
    expect(
      await screen.findByText("Pick an example to personalize your prompt."),
    ).toBeVisible();
    expect(
      screen.queryByText("Start with the SQL Shell quickstart."),
    ).not.toBeInTheDocument();

    await pollReturns(healthyEnvironment);
    expect(
      await screen.findByText("Start with the SQL Shell quickstart."),
    ).toBeVisible();
  });

  it("draws the example of what is being built, or a general one", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");

    expect(
      diagram(/A database, an event stream and a webhook feed one view/),
    ).toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Gaming" }));
    expect(
      diagram(
        /players, matches and purchases feed one view, player_leaderboard/,
      ),
    ).toBeInTheDocument();
    expect(
      diagram(
        /player support agent queries the view over MCP.*live leaderboard receives updates over SUBSCRIBE/,
      ),
    ).toBeInTheDocument();
    expect(screen.getByText("Using simulated gaming data.")).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Something else" }));
    expect(
      diagram(/A database, an event stream and a webhook feed one view/),
    ).toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Replay example" })).toBeNull();
  });

  it("replays just the selected example and replaces it when the workload changes", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    const commerce = await screen.findByRole("button", { name: "E-commerce" });
    await user.click(commerce);
    const inventory = /New order \(orders\).*12 in stock to 11 in stock/;
    const original = diagram(inventory);
    // The numbers are made up, and the label over them says so.
    expect(screen.getByText("Simulated example · E-commerce")).toBeVisible();
    expect(screen.queryByText("What you can build")).toBeNull();
    expect(within(original).getAllByText("11 in stock")).toHaveLength(3);
    const replay = screen.getByRole("button", { name: "Replay example" });
    await user.click(replay);
    expect(diagram(inventory)).not.toBe(original);
    expect(replay).toHaveFocus();
    expect(commerce).toHaveAttribute("aria-pressed", "true");

    await user.click(
      screen.getByRole("button", { name: "Travel and logistics" }),
    );
    const flight = diagram(/Gate change \(gate_events\).*Gate B4 to Gate C7/);
    expect(screen.queryByText("11 in stock")).toBeNull();
    await pollReturns(healthyEnvironment);
    expect(diagram(/Gate change/)).toBe(flight);
  });

  it("switches the preview heading for each workload and restores it on deselection", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    const generic = "Many sources. One live view.";
    expect(await screen.findByRole("heading", { name: generic })).toBeVisible();
    for (const [workload, heading] of [
      ["Travel and logistics", "A live departures board."],
      ["Gaming", "A live player leaderboard."],
      ["Finance", "A live portfolio view."],
      ["E-commerce", "Live inventory for your store."],
      ["Manufacturing", "Machine health at a glance."],
      ["Something else", generic],
    ]) {
      const chip = screen.getByRole("button", { name: workload });
      await user.click(chip);
      expect(screen.getByRole("heading", { name: heading })).toBeVisible();
      await user.click(chip);
      expect(screen.getByRole("heading", { name: generic })).toBeVisible();
    }
  });

  it("keeps the selected example and prompt open when setup completes", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    await user.click(await screen.findByRole("button", { name: "Gaming" }));
    await user.click(screen.getByRole("button", { name: "Show prompt" }));
    const dialog = await screen.findByRole("dialog", { name: "Agent prompt" });
    expect(within(dialog).getByText("Gaming")).toBeVisible();
    expect(screen.getByRole("button", { name: "Copy prompt" })).toHaveAttribute(
      "aria-live",
      "polite",
    );
    expect(
      within(dialog).getByRole("link", { name: "app password" }),
    ).toHaveAttribute("href", "/access/app-passwords");
    expect(dialog).toHaveTextContent("gaming.player_leaderboard");

    await pollReturns(healthyEnvironment);
    // The page behind the open dialog is hidden from queries by role.
    expect(
      await screen.findByRole("link", { name: /Open console/, hidden: true }),
    ).toBeInTheDocument();
    expect(
      screen.getByRole("heading", {
        name: "A live player leaderboard.",
        hidden: true,
      }),
    ).toBeInTheDocument();
    expect(screen.getByRole("dialog", { name: "Agent prompt" })).toBe(dialog);
    expect(dialog).toHaveTextContent("gaming.player_leaderboard");
  });

  it("shapes the agent prompt by what is being built, or not at all", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");

    expect(await prompt(user)).toContain("Ask me what I'm building.");

    const gaming = screen.getByRole("button", { name: "Gaming" });
    await user.click(gaming);
    expect(gaming).toHaveAttribute("aria-pressed", "true");
    const gamingPrompt = await prompt(user);
    expect(gamingPrompt).toContain("for this gaming workload");
    // The same names as the diagram beside it.
    expect(gamingPrompt).toContain(
      "sources: gaming.players, gaming.matches, gaming.purchases",
    );
    expect(gamingPrompt).toContain("view:    gaming.player_leaderboard");

    await user.click(gaming);
    expect(gaming).toHaveAttribute("aria-pressed", "false");
    expect(await prompt(user)).toContain("Ask me what I'm building.");
  });

  it("fills in the environment's addresses once it has them", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");
    expect(await prompt(user)).toContain(
      "postgres://user%40example.com@[YOUR HOST]:6875/materialize",
    );

    await pollReturns(enabledWith(booting));
    const text = await prompt(user);
    expect(text).toContain(
      "postgres://user%40example.com@8zpze6ltqnsjok9vvf2i99st5.us-east-1.aws.example.com:6875/materialize?sslmode=require",
    );
    expect(text).toContain(
      "https://8zpze6ltqnsjok9vvf2i99st5.us-east-1.aws.example.com/api/mcp/developer",
    );
  });

  it("says the prompt was copied", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => true);
    await renderPage(enabledWith(booting));

    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    expect(await screen.findByRole("button", { name: "Copied" })).toBeVisible();
    expect(
      screen.getByText("Your agent can start now.", { exact: false }),
    ).toBeVisible();
  });

  it("does not say so when the copy failed", async () => {
    const user = userEvent.setup();
    const refuse = vi.fn(() => false);
    document.execCommand = refuse;
    await renderPage(enabledWith(booting));

    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    await waitFor(() => expect(refuse).toHaveBeenCalled());
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeVisible();
    expect(
      screen.queryByText("Your agent can start now.", { exact: false }),
    ).not.toBeInTheDocument();
    expect(
      screen.getByText("Paste into Claude Code, Cursor or Codex.", {
        exact: false,
      }),
    ).toBeVisible();
  });

  it("offers the exact prompt for manual copying and clears the error on retry", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => false);
    await renderPage(healthyEnvironment);
    await user.click(await screen.findByRole("button", { name: "Gaming" }));
    await user.click(screen.getByRole("button", { name: "Copy prompt" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(
      "Open the prompt",
    );
    await user.click(screen.getByRole("button", { name: "Show prompt" }));
    const dialog = within(
      await screen.findByRole("dialog", { name: "Agent prompt" }),
    );
    expect(dialog.getByRole("textbox")).toHaveValue(
      buildAgentPrompt({
        workload: "gaming",
        user: dummyValidUser.email,
        sqlAddress: healthyEnvironment.sqlAddress,
        httpAddress: healthyEnvironment.httpAddress,
      }),
    );
    document.execCommand = vi.fn(() => true);
    await user.click(dialog.getByRole("button", { name: "Copy prompt" }));
    expect(
      await dialog.findByRole("button", { name: "Copied" }),
    ).toHaveTextContent("✓ Copied");
    expect(dialog.queryByRole("alert")).not.toBeInTheDocument();
    expect(dialog.queryByRole("textbox")).not.toBeInTheDocument();
  });

  it("clears a clipboard error when the workload changes", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => false);
    await renderPage(healthyEnvironment);
    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    expect(await screen.findByRole("alert")).toBeVisible();
    await user.click(screen.getByRole("button", { name: "Gaming" }));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  });

  it("does not take a failed copy for the one before it", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => true);
    await renderPage(enabledWith(booting));

    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    expect(await screen.findByRole("button", { name: "Copied" })).toBeVisible();

    // Straight away, another prompt, and this time nothing can be copied.
    await user.click(screen.getByRole("button", { name: "Finance" }));
    const refuse = vi.fn(() => false);
    document.execCommand = refuse;
    await user.click(screen.getByRole("button", { name: "Copy prompt" }));
    await waitFor(() => expect(refuse).toHaveBeenCalled());
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeVisible();
    expect(
      screen.queryByText("Your agent can start now.", { exact: false }),
    ).not.toBeInTheDocument();
  });

  it("keeps the app password link after the prompt is copied", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => true);
    await renderPage(enabledWith(booting));

    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    await screen.findByText("Your agent can start now.", { exact: false });
    expect(screen.getByRole("link", { name: "app password" })).toHaveAttribute(
      "href",
      "/access/app-passwords",
    );
  });

  it("stops saying so once the prompt is a different one", async () => {
    const user = userEvent.setup();
    document.execCommand = vi.fn(() => true);
    await renderPage(enabledWith(booting));

    await user.click(
      await screen.findByRole("button", { name: "Copy prompt" }),
    );
    expect(await screen.findByRole("button", { name: "Copied" })).toBeVisible();

    await user.click(screen.getByRole("button", { name: "Finance" }));
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeVisible();
    expect(
      screen.queryByText("Your agent can start now.", { exact: false }),
    ).not.toBeInTheDocument();
  });

  it("holds copying until the prompt has the environment's addresses", async () => {
    const user = userEvent.setup();
    await renderPage(creatingEnvironment);
    await screen.findByText("Creating your environment.");

    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeDisabled();
    expect(
      screen.getByText("You can copy it once your environment has an address."),
    ).toBeVisible();
    // It can still be read.
    expect(await prompt(user)).toContain("[YOUR HOST]");

    await pollReturns(enabledWith(booting));
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeEnabled();
    expect(await prompt(user)).not.toContain("[YOUR HOST]");
  });
});

describe("buildAgentPrompt", () => {
  it("never carries a password", () => {
    const text = buildAgentPrompt({
      workload: "finance",
      user: "user@example.com",
      sqlAddress: "host.example.com:6875",
      httpAddress: "host.example.com:443",
    });
    expect(text).toContain(
      "postgres://user%40example.com@host.example.com:6875/",
    );
    expect(text).toContain("It needs an app password");
    expect(text).toContain("Don't ask me to");
    expect(text).not.toMatch(/user%40example\.com:/);
  });

  it("names the sources and the view of every workload's example", () => {
    for (const { key } of WORKLOADS) {
      const text = buildAgentPrompt({ workload: key });
      const example = getWorkload(key)?.example;
      if (!example) {
        expect(text).toContain("Ask me what I'm building.");
        continue;
      }
      for (const source of example.sources) {
        expect(text).toContain(`${example.schema}.${source}`);
      }
      expect(text).toContain(`${example.schema}.${example.view}`);
    }
  });

  it("bounds the SUBSCRIBE and shortens the skill's history", () => {
    for (const { key } of WORKLOADS) {
      const text = buildAgentPrompt({ workload: key });
      expect(text).toContain("SUBSCRIBE to the view for about 10 seconds");
      expect(text).toContain("an hour of history instead of its default day");
    }
  });

  it("uses the quickstart cluster instead of always creating one", () => {
    expect(buildAgentPrompt({})).toContain(
      "Use the quickstart cluster if it exists",
    );
  });

  it("keeps an example's data out of the skill's default schema", () => {
    for (const { key } of WORKLOADS) {
      const text = buildAgentPrompt({ workload: key });
      const schema = getWorkload(key)?.example?.schema;
      if (!schema) {
        expect(text).not.toContain("materialize_demo");
        continue;
      }
      expect(text).toContain(
        `in the ${schema} schema instead of the skill's default (materialize_demo)`,
      );
    }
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

  it("carries nothing over to another region", async () => {
    await renderPage({
      ...enabledWith(booting),
      deploymentPhase: "configuring-network",
    });
    await screen.findByText("Creating your environment.");
    expect(activeStage()).toHaveTextContent("Network");
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeEnabled();

    // The other region is only being provisioned and has no address yet.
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
    expect(activeStage()).toHaveTextContent("Provisioning in aws/eu-west-1");
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeDisabled();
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

describe("CreatingEnvironment, with phases from the region API", () => {
  it("moves through the stages as the phases are reported", async () => {
    await renderPage({
      ...creatingEnvironment,
      deploymentPhase: "provisioning",
    });
    expect(await screen.findByText("Creating your environment.")).toBeVisible();
    expect(activeStage()).toHaveTextContent("Provisioning in aws/us-east-1");

    await pollReturns({ ...creatingEnvironment, deploymentPhase: "starting" });
    expect(activeStage()).toHaveTextContent(/^Starting$/);

    await pollReturns({
      ...enabledWith(booting),
      deploymentPhase: "configuring-network",
    });
    expect(activeStage()).toHaveTextContent("Network");

    // A poll that reports no phase moves neither the stage nor the bar back.
    const bar = () =>
      Number(screen.getByRole("progressbar").getAttribute("aria-valuenow"));
    const before = bar();
    await pollReturns(creatingEnvironment);
    expect(activeStage()).toHaveTextContent("Network");
    expect(bar()).toBeGreaterThanOrEqual(before);
    // What could be copied a moment ago still can be.
    expect(screen.getByRole("button", { name: "Copy prompt" })).toBeEnabled();

    await pollReturns({ ...healthyEnvironment, deploymentPhase: "ready" });
    expect(await screen.findByText("Your environment is ready.")).toBeVisible();
    expect(screen.getByRole("progressbar")).toHaveAttribute(
      "aria-valuenow",
      "100",
    );
  });
});
