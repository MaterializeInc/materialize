// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import { queryKeys as authQueryKeys } from "~/api/auth";
import { buildCloudOrganizationsResponse } from "~/api/mocks/cloudGlobalApiHandlers";
import server from "~/api/mocks/server";
import { useFlags } from "~/hooks/useFlags";
import { getQueryClient } from "~/queryClient";
import { LoadedEnvironment } from "~/store/environments";
import {
  creatingEnvironment,
  healthyEnvironment,
  renderComponent,
  setFakeEnvironment,
} from "~/test/utils";

import { QuickstartNavItem, QuickstartProvider } from "./QuickstartNavItem";

vi.mock("~/hooks/useFlags", () => ({ useFlags: vi.fn() }));

const MobileMenu = () => {
  const [open, setOpen] = React.useState(true);
  return open ? <QuickstartNavItem closeMenu={() => setOpen(false)} /> : null;
};

const renderItem = (
  enabled: boolean,
  environment: LoadedEnvironment,
  mobile = false,
) => {
  vi.mocked(useFlags).mockReturnValue({
    "quickstart-guide": enabled,
  } as ReturnType<typeof useFlags>);
  return renderComponent(
    <QuickstartProvider canCreate>
      {mobile ? <MobileMenu /> : <QuickstartNavItem />}
    </QuickstartProvider>,
    {
      initializeState: ({ set }) =>
        setFakeEnvironment(set, "aws/us-east-1", environment),
    },
  );
};

/** Long enough for the organization to load, which the item waits for. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 300));

describe("QuickstartNavItem", () => {
  beforeEach(() => window.localStorage.clear());

  it("opens the tour from a healthy environment", async () => {
    const user = userEvent.setup();
    await renderItem(true, healthyEnvironment);
    await user.click(await screen.findByRole("button", { name: "Quickstart" }));
    expect(
      await screen.findByRole("heading", {
        name: "Will Ada make her connection?",
      }),
    ).toBeVisible();
  });

  it("keeps the dialog open when selecting Quickstart unmounts the mobile menu", async () => {
    const user = userEvent.setup();
    await renderItem(true, healthyEnvironment, true);
    const item = await screen.findByRole("button", { name: "Quickstart" });
    await user.click(item);
    expect(item).not.toBeInTheDocument();
    await waitFor(() => expect(screen.getByRole("dialog")).toBeVisible());
    await user.keyboard("{Escape}");
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
  });

  it("is not offered without the flag", async () => {
    await renderItem(false, healthyEnvironment);
    await settle();
    expect(
      screen.queryByRole("button", { name: "Quickstart" }),
    ).not.toBeInTheDocument();
  });

  it("is not offered while the environment is not healthy", async () => {
    const crashed: LoadedEnvironment = {
      ...healthyEnvironment,
      status: { health: "crashed", errors: [] },
    };
    for (const environment of [crashed, creatingEnvironment]) {
      const { unmount } = await renderItem(true, environment);
      await settle();
      await waitFor(() =>
        expect(
          screen.queryByRole("button", { name: "Quickstart" }),
        ).not.toBeInTheDocument(),
      );
      unmount();
    }
  });

  it("goes and comes back with a block, without a reload", async () => {
    const respond = (blocked: boolean) =>
      server.use(
        buildCloudOrganizationsResponse({
          payload: {
            id: "org_id",
            name: "Test Organization",
            blocked,
            onboarded: true,
            trialExpiresAt: null,
            subscription: { type: "on-demand", marketplace: "direct" },
          },
        }),
      );
    const refetch = () =>
      act(() =>
        getQueryClient().refetchQueries({
          queryKey: authQueryKeys.currentOrganization(),
        }),
      );
    const item = () => screen.queryByRole("button", { name: "Quickstart" });

    respond(false);
    await renderItem(true, healthyEnvironment);
    await waitFor(() => expect(item()).toBeVisible());
    respond(true);
    await refetch();
    await waitFor(() => expect(item()).not.toBeInTheDocument());
    respond(false);
    await refetch();
    await waitFor(() => expect(item()).toBeVisible());
  });
});
