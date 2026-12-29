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
import { http, HttpResponse } from "msw";
import React from "react";
import { Route, Routes, useNavigate } from "react-router-dom";

import { ByocStackGrant, CreateByocStackRequest } from "~/api/cloudGlobalApi";
import {
  buildByocStack,
  buildByocStackResponse,
  buildByocStacksResponse,
  buildCreateByocStackResponse,
  buildGrantByocStackResponse,
} from "~/api/mocks/cloudGlobalApiHandlers";
import { buildCreateRegionResponse } from "~/api/mocks/cloudRegionApiHandlers";
import server from "~/api/mocks/server";
import { renderComponent, RenderWithPathname } from "~/test/utils";

import { ByocRoutes } from "./ByocRoutes";

const GRANT: ByocStackGrant = {
  deployerServiceAccountEmail:
    "analytics-deployer@analytics-byoc.iam.gserviceaccount.com",
  workloadIdentityProvider:
    "projects/123/locations/global/workloadIdentityPools/analytics-materialize/providers/analytics-deployer",
};

const GRANTED = buildByocStack({
  cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
});

const renderAt = async (path: string) => {
  await renderComponent(
    <RenderWithPathname>
      <Routes>
        <Route path="byoc/*" element={<ByocRoutes />} />
      </Routes>
    </RenderWithPathname>,
    { initialRouterEntries: [path] },
  );
  return userEvent.setup();
};

const renderWizard = async () => {
  const user = await renderAt("/byoc/new");
  await user.click(await screen.findByRole("button", { name: /Continue/ }));
  return { user };
};

/** Configure creates the stack, so its button is the one that advances. */
const createStackButton = () =>
  screen.getByRole("button", { name: /Continue/ });

/** Stands in for the browser's Back button. */
const HistoryBack = () => {
  const navigate = useNavigate();
  return <button onClick={() => navigate(-1)}>History back</button>;
};

const fillConfiguration = async (user: ReturnType<typeof userEvent.setup>) => {
  await user.type(screen.getByLabelText(/Display name/), "Analytics");
  await user.type(screen.getByLabelText(/Name prefix/), "analytics");
  await user.type(screen.getByLabelText(/GCP project ID/), "analytics-byoc");
  await user.type(screen.getByLabelText("Select region"), "us-central1{Enter}");
};

const fillGrant = async (
  user: ReturnType<typeof userEvent.setup>,
  grant: ByocStackGrant,
) => {
  await user.type(
    await screen.findByLabelText(/Deployer service account/),
    grant.deployerServiceAccountEmail,
  );
  await user.type(
    screen.getByLabelText(/Workload identity provider/),
    grant.workloadIdentityProvider,
  );
  await user.click(screen.getByRole("button", { name: /Grant access/ }));
};

describe("NewByocStack", () => {
  beforeEach(() => {
    server.use(
      buildByocStacksResponse(),
      buildByocStackResponse(),
      buildCreateByocStackResponse(),
      buildGrantByocStackResponse(),
      buildCreateRegionResponse(),
    );
  });

  it("creates a stack, grants access and starts its environment", async () => {
    let created: CreateByocStackRequest | undefined;
    server.use(
      http.post("*/api/stack", async ({ request }) => {
        created = (await request.json()) as CreateByocStackRequest;
        return HttpResponse.json(buildByocStack(), { status: 201 });
      }),
    );
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(createStackButton());

    expect(await screen.findByText("Apply the access grant")).toBeVisible();
    expect(created).toEqual({
      displayName: "Analytics",
      namePrefix: "analytics",
      region: "us-central1",
      cloud: { gcp: { projectId: "analytics-byoc" } },
    });
    expect(document.body).toHaveTextContent(
      `external_id = "${buildByocStack().externalId}"`,
    );

    server.use(buildByocStackResponse({ payload: GRANTED }));
    await fillGrant(user, GRANT);

    await waitFor(() =>
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        /^\/byoc\/byoc-1$/,
      ),
    );
    expect(
      await screen.findByText(
        "Access granted. Materialize is deploying your stack.",
      ),
    ).toBeInTheDocument();
    expect(await screen.findByText("Deploying your stack")).toBeVisible();
  });

  it("resumes at the grant step for a stack waiting for its grant", async () => {
    await renderAt("/byoc/new?stack=byoc-1");

    expect(await screen.findByText("Apply the access grant")).toBeVisible();
    expect(document.body).toHaveTextContent('project_id = "analytics-byoc"');
  });

  it("explains a deployer service account from another project", async () => {
    const user = await renderAt("/byoc/new?stack=byoc-1");

    await user.type(
      await screen.findByLabelText(/Deployer service account/),
      "analytics-deployer@other-project.iam.gserviceaccount.com",
    );
    await user.tab();

    expect(
      await screen.findByText(/a service account in project analytics-byoc/),
    ).toBeVisible();
    expect(screen.getByRole("button", { name: /Grant access/ })).toBeDisabled();
  });

  it("goes back to the stack list from the grant step", async () => {
    const user = await renderAt("/byoc/new?stack=byoc-1");

    await user.click(await screen.findByRole("button", { name: "Back" }));

    expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc$/);
  });

  it("doesn't ask for a grant a stack already has", async () => {
    server.use(
      buildByocStackResponse({
        payload: buildByocStack({
          cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
        }),
      }),
    );
    await renderAt("/byoc/new?stack=byoc-1");

    expect(
      await screen.findByText("This stack isn't waiting for an access grant."),
    ).toBeVisible();
    expect(screen.getByRole("button", { name: /Grant access/ })).toBeDisabled();
  });

  it("doesn't ask for a grant for a stack being deleted", async () => {
    server.use(
      buildByocStackResponse({
        payload: buildByocStack({ phase: "Deleting" }),
      }),
    );
    await renderAt("/byoc/new?stack=byoc-1");

    expect(
      await screen.findByText("This stack isn't waiting for an access grant."),
    ).toBeVisible();
  });

  it("says when the stack to grant doesn't exist", async () => {
    server.use(buildByocStackResponse({ status: 404 }));
    await renderAt("/byoc/new?stack=byoc-404");

    expect(await screen.findByText("This stack doesn't exist.")).toBeVisible();
  });

  it("trims outputs pasted with trailing whitespace", async () => {
    let granted: ByocStackGrant | undefined;
    server.use(
      http.post("*/api/stack/:name/grant", async ({ request }) => {
        granted = (await request.json()) as ByocStackGrant;
        return HttpResponse.json(buildByocStack());
      }),
    );
    const user = await renderAt("/byoc/new?stack=byoc-1");

    await fillGrant(user, {
      deployerServiceAccountEmail: `${GRANT.deployerServiceAccountEmail}  `,
      workloadIdentityProvider: `${GRANT.workloadIdentityProvider} `,
    });

    await waitFor(() => expect(granted).toEqual(GRANT));
  });

  it("moves on to the stack page when its environment can't be created", async () => {
    server.use(buildCreateRegionResponse("enablement-pending", 500));
    const user = await renderAt("/byoc/new?stack=byoc-1");
    await screen.findByLabelText(/Deployer service account/);
    server.use(buildByocStackResponse({ payload: GRANTED }));

    await fillGrant(user, GRANT);

    await waitFor(() =>
      expect(screen.getByTestId("pathname")).toHaveTextContent(
        /^\/byoc\/byoc-1$/,
      ),
    );
    expect(
      await screen.findByText(/environment couldn't be created/),
    ).toBeInTheDocument();
    expect(
      await screen.findByRole("button", { name: "Create environment" }),
    ).toBeVisible();
  });

  it("doesn't return to the create form on browser Back", async () => {
    await renderComponent(
      <RenderWithPathname>
        <Routes>
          <Route path="byoc/*" element={<ByocRoutes />} />
        </Routes>
        <HistoryBack />
      </RenderWithPathname>,
      { initialRouterEntries: ["/byoc", "/byoc/new"] },
    );
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: /Continue/ }));
    await fillConfiguration(user);
    await user.click(createStackButton());
    expect(await screen.findByText("Apply the access grant")).toBeVisible();

    // The wizard's modal hides everything outside it from the a11y tree.
    await user.click(
      screen.getByRole("button", { name: "History back", hidden: true }),
    );

    expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc$/);
  });

  it("doesn't create the stack on returning from the prerequisites", async () => {
    const { user } = await renderWizard();
    await fillConfiguration(user);
    await user.click(screen.getByRole("button", { name: /Back/ }));
    const continueButton = screen.getByRole<HTMLButtonElement>("button", {
      name: /Continue/,
    });
    let submitted = false;
    continueButton.form?.addEventListener("submit", () => {
      submitted = true;
    });

    await user.click(continueButton);
    // A browser runs the click's activation step after React commits the
    // click's update. jsdom runs it before, so run it again here.
    if (
      continueButton.isConnected &&
      continueButton.type === "submit" &&
      !continueButton.disabled
    ) {
      continueButton.form?.requestSubmit(continueButton);
    }

    expect(submitted).toBe(false);
    expect(createStackButton()).toBeEnabled();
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
    expect(createStackButton()).toBeDisabled();
  });

  it("flags overlapping network ranges until the other range is fixed", async () => {
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(screen.getByLabelText(/Custom network ranges/));
    await user.type(screen.getByLabelText(/Services range/), "10.8.0.0/20");
    await user.type(screen.getByLabelText(/Subnet range/), "10.0.0.0/16");
    await user.type(screen.getByLabelText(/Pods range/), "10.0.1.0/24");
    await user.tab();

    expect(await screen.findByText("Overlaps the subnet range.")).toBeVisible();
    expect(createStackButton()).toBeDisabled();

    await user.clear(screen.getByLabelText(/Subnet range/));
    await user.type(screen.getByLabelText(/Subnet range/), "172.16.0.0/20");
    await user.tab();

    await waitFor(() =>
      expect(screen.queryByText(/^Overlaps the/)).not.toBeInTheDocument(),
    );
    expect(createStackButton()).toBeEnabled();
  });

  it("requires every range once custom ranges are on", async () => {
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(screen.getByLabelText(/Custom network ranges/));
    await user.type(screen.getByLabelText(/Subnet range/), "172.16.0.0/20");
    await user.tab();

    expect(createStackButton()).toBeDisabled();
    expect(
      screen.queryByText("Pods range is required."),
    ).not.toBeInTheDocument();

    await user.tab();

    expect(await screen.findByText("Pods range is required.")).toBeVisible();
  });

  it("says why the stack couldn't be created", async () => {
    server.use(buildCreateByocStackResponse({ status: 403 }));
    const { user } = await renderWizard();

    await fillConfiguration(user);
    await user.click(createStackButton());

    expect(
      await screen.findByText("Your account can't create stacks yet."),
    ).toBeVisible();
    expect(screen.getByTestId("pathname")).toHaveTextContent(/^\/byoc\/new$/);
  });
});
