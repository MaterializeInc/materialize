// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import {
  millisecondsInHour,
  millisecondsInMinute,
  millisecondsInSecond,
} from "date-fns/constants";
import React from "react";
import { Route, Routes } from "react-router-dom";

import { ByocStack, UpdateByocStackRequest } from "~/api/cloudGlobalApi";
import {
  buildByocStack,
  buildByocStackResponse,
  buildUpdateByocStackResponse,
} from "~/api/mocks/cloudGlobalApiHandlers";
import {
  buildCreateRegionResponse,
  buildEnabledRegionReponse,
  buildPendingRegionResponse,
} from "~/api/mocks/cloudRegionApiHandlers";
import server from "~/api/mocks/server";
import { SUPPORT_URL } from "~/externalUrls";
import { renderComponent } from "~/test/utils";

import { ByocRoutes } from "./ByocRoutes";
import { STACK_PROVISIONING_EXPECTED_MS } from "./setupStatus";

const FAILURE_MESSAGE =
  "Error: creating GKE cluster: googleapi: Error 403: permission denied";

const buildStack = (overrides: Partial<ByocStack> = {}) =>
  buildByocStack({
    cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
    ...overrides,
  });

const renderStackPage = async (
  stack: ByocStack,
  { environment }: { environment?: "pending" | "enabled" } = {},
) => {
  server.use(buildByocStackResponse({ payload: stack }));
  if (environment === "pending") {
    server.use(buildPendingRegionResponse("enablement-pending"));
  }
  if (environment === "enabled") server.use(buildEnabledRegionReponse());
  await renderComponent(
    <Routes>
      <Route path="byoc/*" element={<ByocRoutes />} />
    </Routes>,
    { initialRouterEntries: [`/byoc/${stack.name}`] },
  );
};

const card = (name: string) => screen.getByRole("region", { name });

const useStatusTimers = () =>
  vi.useFakeTimers({
    shouldAdvanceTime: true,
    // The config fakes only Date and timeouts. Polling and `useNow` run on
    // intervals.
    toFake: [
      "Date",
      "setTimeout",
      "clearTimeout",
      "setInterval",
      "clearInterval",
    ],
  });

describe("ByocStackDetail", () => {
  it("shows a provisioning stack with its environment queued behind it", async () => {
    await renderStackPage(buildStack(), { environment: "pending" });

    expect(await screen.findByText("Deploying your stack")).toBeVisible();
    expect(within(card("Stack")).getByText("Provisioning")).toBeVisible();
    expect(within(card("Stack")).getByText("analytics-byoc")).toBeVisible();
    expect(
      await within(card("Environment")).findByText("Queued"),
    ).toBeVisible();
    expect(screen.getByText(/Nothing else is needed from you/)).toBeVisible();
    expect(screen.getByText("Safe to close this page")).toBeVisible();
    expect(
      screen.queryByRole("link", { name: "Contact support" }),
    ).not.toBeInTheDocument();
  });

  it("asks for an environment while a stack without one deploys", async () => {
    await renderStackPage(buildStack());

    expect(
      await screen.findByText(/Create its environment below/),
    ).toBeVisible();
    expect(
      screen.queryByText(/Nothing else is needed from you/),
    ).not.toBeInTheDocument();
  });

  it("explains a retrying stack without showing its failure message", async () => {
    await renderStackPage(buildStack({ failureMessage: FAILURE_MESSAGE }), {
      environment: "enabled",
    });

    expect(await screen.findByText("Deployment is retrying")).toBeVisible();
    expect(screen.getByText(/access grant is still applied/)).toBeVisible();
    expect(document.body).not.toHaveTextContent(/googleapi/);
    // The API calls the environment enabled before the stack ever applied.
    expect(
      await within(card("Environment")).findByText("Queued"),
    ).toBeVisible();
    expect(
      screen.getByRole("link", { name: "Contact support" }),
    ).toHaveAttribute("href", SUPPORT_URL);
  });

  it("offers support once provisioning takes longer than expected", async () => {
    await renderStackPage(
      buildStack({
        createdAt: new Date(
          Date.now() - STACK_PROVISIONING_EXPECTED_MS - millisecondsInHour,
        ).toISOString(),
      }),
    );

    expect(
      await screen.findByText("Taking longer than expected"),
    ).toBeVisible();
    expect(screen.getByRole("link", { name: "Contact support" })).toBeVisible();
  });

  it("turns slow while the page stays open", async () => {
    useStatusTimers();
    try {
      await renderStackPage(
        buildStack({
          createdAt: new Date(
            Date.now() - STACK_PROVISIONING_EXPECTED_MS + millisecondsInMinute,
          ).toISOString(),
        }),
      );
      expect(
        await within(
          await screen.findByRole("region", { name: "Stack" }),
        ).findByText("Provisioning"),
      ).toBeVisible();

      await act(() => vi.advanceTimersByTimeAsync(2 * millisecondsInMinute));

      expect(
        within(card("Stack")).getByText("Taking longer than expected"),
      ).toBeVisible();
    } finally {
      vi.useRealTimers();
    }
  });

  it("keeps a slow first deploy slow while it retries", async () => {
    await renderStackPage(
      buildStack({
        failureMessage: FAILURE_MESSAGE,
        createdAt: new Date(
          Date.now() - STACK_PROVISIONING_EXPECTED_MS - millisecondsInHour,
        ).toISOString(),
      }),
    );

    expect(await screen.findByText("Deployment is retrying")).toBeVisible();
    expect(
      within(card("Stack")).getByText("Taking longer than expected"),
    ).toBeVisible();
    expect(screen.getByRole("link", { name: "Contact support" })).toBeVisible();
  });

  it("shows the environment provisioning until it has applied", async () => {
    server.use(buildEnabledRegionReponse({ upToDate: "Unknown" }));
    await renderStackPage(buildStack({ phase: "Ready" }));

    expect(await screen.findByText("Your stack is live")).toBeVisible();
    expect(
      await within(card("Environment")).findByText("Provisioning"),
    ).toBeVisible();
  });

  it("lands on a live stack once its environment is running", async () => {
    await renderStackPage(buildStack({ phase: "Ready" }), {
      environment: "enabled",
    });

    expect(await screen.findByText("Your stack is live")).toBeVisible();
    expect(
      await within(card("Environment")).findByText("Running"),
    ).toBeVisible();
    expect(
      screen.getByText(/Connection details appear here once networking/),
    ).toBeVisible();
    expect(
      screen.queryByText("Safe to close this page"),
    ).not.toBeInTheDocument();
  });

  it("creates a missing environment", async () => {
    server.use(buildCreateRegionResponse());
    await renderStackPage(buildStack());
    const user = userEvent.setup();
    const createButton = await screen.findByRole("button", {
      name: "Create environment",
    });
    server.use(buildPendingRegionResponse("enablement-pending"));

    await user.click(createButton);

    expect(
      await within(card("Environment")).findByText("Queued"),
    ).toBeVisible();
  });

  it("doesn't offer an environment for a stack being deleted", async () => {
    await renderStackPage(buildStack({ phase: "Deleting" }));

    expect(await screen.findByText("Deleting your stack")).toBeVisible();
    expect(
      await within(card("Environment")).findByText("Not created"),
    ).toBeVisible();
    expect(
      screen.queryByRole("button", { name: "Create environment" }),
    ).not.toBeInTheDocument();
  });

  it("says a stack deleted while the page is open is gone", async () => {
    useStatusTimers();
    try {
      await renderStackPage(buildStack({ phase: "Deleting" }));
      expect(await screen.findByText("Deleting your stack")).toBeVisible();

      server.use(buildByocStackResponse({ status: 404 }));
      await act(() => vi.advanceTimersByTimeAsync(15 * millisecondsInSecond));

      expect(
        await screen.findByText("This stack doesn't exist."),
      ).toBeVisible();
      expect(screen.queryByText("Deleting your stack")).not.toBeInTheDocument();
    } finally {
      vi.useRealTimers();
    }
  });

  it("sends a stack waiting for its grant back to setup", async () => {
    await renderStackPage(
      buildStack({
        cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: true } },
      }),
    );

    expect(
      await screen.findByText("Finish setting up your stack"),
    ).toBeVisible();
    expect(
      screen.getByRole("link", { name: "Continue setup" }),
    ).toHaveAttribute("href", "/byoc/new?stack=byoc-1");
  });

  it("says when the environment couldn't be created", async () => {
    server.use(buildCreateRegionResponse("enablement-pending", 500));
    await renderStackPage(buildStack());
    const user = userEvent.setup();

    await user.click(
      await screen.findByRole("button", { name: "Create environment" }),
    );

    expect(
      await screen.findByText(
        "The environment couldn't be created. Try again.",
      ),
    ).toBeInTheDocument();
  });

  it("says when the stack doesn't exist", async () => {
    server.use(buildByocStackResponse({ status: 404 }));
    await renderComponent(
      <Routes>
        <Route path="byoc/*" element={<ByocRoutes />} />
      </Routes>,
      { initialRouterEntries: ["/byoc/byoc-404"] },
    );

    expect(await screen.findByText("This stack doesn't exist.")).toBeVisible();
  });
});

describe("ByocStackDetail single sign-on", () => {
  const CORP = {
    id: "corp",
    label: "Corp SSO",
    clientId: "corp-client",
    issuerUrl: "https://idp.example.com",
    allowedEmailDomains: ["example.com"],
  };

  const readyStack = () =>
    buildStack({
      phase: "Ready",
      appliedCommit: "abc123",
      oidcProviders: [CORP],
    });

  it("adds a provider and keeps the existing one with its stored secret", async () => {
    const requests: UpdateByocStackRequest[] = [];
    const stack = readyStack();
    server.use(
      buildUpdateByocStackResponse({
        stack,
        onRequest: (body) => requests.push(body),
      }),
    );
    await renderStackPage(stack, { environment: "enabled" });
    const user = userEvent.setup();
    const signIn = await screen.findByRole("region", {
      name: "Single sign-on",
    });
    expect(within(signIn).getByText("Corp SSO")).toBeVisible();

    await user.click(
      within(signIn).getByRole("button", { name: "Add identity provider" }),
    );
    const dialog = await screen.findByRole("dialog");
    await user.type(within(dialog).getByLabelText(/^ID/), "partner");
    await user.type(
      within(dialog).getByLabelText(/^Issuer URL/),
      "https://login.example.org",
    );
    await user.type(within(dialog).getByLabelText(/^Client ID/), "partner-id");
    await user.type(within(dialog).getByLabelText(/^Client secret/), "s3cret");
    await user.type(
      within(dialog).getByLabelText(/^Allowed email domains/),
      "example.org",
    );
    await user.click(
      within(dialog).getByRole("button", { name: "Add provider" }),
    );

    expect(await within(signIn).findByText("partner")).toBeVisible();
    expect(requests).toHaveLength(1);
    const [existing, added] = requests[0].oidcProviders ?? [];
    expect(existing).toMatchObject({ id: "corp", clientId: "corp-client" });
    expect(existing).not.toHaveProperty("clientSecret");
    expect(added).toMatchObject({
      id: "partner",
      clientId: "partner-id",
      clientSecret: "s3cret",
      issuerUrl: "https://login.example.org",
      allowedEmailDomains: ["example.org"],
    });
  });

  it("checks the form before sending anything", async () => {
    const requests: UpdateByocStackRequest[] = [];
    server.use(
      buildUpdateByocStackResponse({
        onRequest: (body) => requests.push(body),
      }),
    );
    await renderStackPage(readyStack(), { environment: "enabled" });
    const user = userEvent.setup();

    await user.click(
      await screen.findByRole("button", { name: "Add identity provider" }),
    );
    const dialog = await screen.findByRole("dialog");
    await user.type(within(dialog).getByLabelText(/^ID/), "corp");
    await user.type(
      within(dialog).getByLabelText(/^Issuer URL/),
      "http://idp.example.com",
    );
    await user.click(
      within(dialog).getByRole("button", { name: "Add provider" }),
    );

    expect(
      await within(dialog).findByText(
        "This stack already has a provider with this ID.",
      ),
    ).toBeVisible();
    expect(
      within(dialog).getByText("The issuer URL must start with https://."),
    ).toBeVisible();
    expect(requests).toHaveLength(0);
  });

  it("says when Materialize rejects the settings", async () => {
    server.use(buildUpdateByocStackResponse({ status: 400 }));
    await renderStackPage(readyStack(), { environment: "enabled" });
    const user = userEvent.setup();

    await user.click(await screen.findByRole("button", { name: "Edit" }));
    const dialog = await screen.findByRole("dialog");
    expect(within(dialog).getByLabelText(/^ID/)).toBeDisabled();
    await user.click(within(dialog).getByRole("button", { name: "Save" }));

    expect(
      await within(dialog).findByText(/Materialize rejected these settings/),
    ).toBeVisible();
  });
});
