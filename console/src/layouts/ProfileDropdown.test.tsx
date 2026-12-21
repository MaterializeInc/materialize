// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Menu, MenuList } from "@chakra-ui/react";
import { createEvent, fireEvent, screen } from "@testing-library/react";
import React from "react";

import { renderComponent } from "~/test/utils";

import ProfileDropdown, { ProfileMenuItems } from "./ProfileDropdown";

const mockFlags = vi.hoisted((): Record<string, boolean> => ({}));
vi.mock("~/hooks/useFlags", () => ({
  useFlags: () => mockFlags,
}));

const endIntercomUserSession = vi.hoisted(() => vi.fn());
vi.mock("~/hooks/useIntercom", async (importOriginal) => ({
  ...(await importOriginal<typeof import("~/hooks/useIntercom")>()),
  endIntercomUserSession,
}));

const renderMenuItems = () =>
  renderComponent(
    <Menu isOpen>
      <MenuList>
        <ProfileMenuItems />
      </MenuList>
    </Menu>,
  );

describe("ProfileMenuItems", () => {
  afterEach(() => {
    delete mockFlags["byoc-setup-cdx-22"];
  });

  it("links to Bring Your Own Cloud while its flag is on", async () => {
    mockFlags["byoc-setup-cdx-22"] = true;
    await renderMenuItems();

    expect(
      await screen.findByRole("menuitem", { name: "Bring Your Own Cloud" }),
    ).toHaveAttribute("href", "/byoc");
  });

  it("leaves Bring Your Own Cloud out while its flag is off", async () => {
    await renderMenuItems();

    expect(
      await screen.findByRole("menuitem", { name: "Account settings" }),
    ).toBeVisible();
    expect(
      screen.queryByRole("menuitem", { name: "Bring Your Own Cloud" }),
    ).not.toBeInTheDocument();
  });
});

describe("ProfileDropdown", () => {
  it("signs out with a full page load and ends the Messenger session", async () => {
    await renderComponent(<ProfileDropdown isCollapsed={false} />);
    fireEvent.click(await screen.findByRole("button", { name: "Profile" }));

    const signOut = await screen.findByRole("menuitem", { name: "Sign out" });
    expect(signOut).toHaveAttribute("href", "/account/logout");

    // A router link would prevent the browser's own navigation.
    const click = createEvent.click(signOut);
    fireEvent(signOut, click);
    expect(click.defaultPrevented).toBe(false);
    expect(endIntercomUserSession).toHaveBeenCalledTimes(1);
  });
});
