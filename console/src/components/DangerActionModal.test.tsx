// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import { renderComponent } from "~/test/utils";

import DangerActionModal from "./DangerActionModal";

describe("DangerActionModal", () => {
  const renderModal = async (onConfirm = vi.fn(async () => {})) => {
    const user = userEvent.setup();
    await renderComponent(
      <DangerActionModal
        title="Remove item"
        confirmText="item"
        actionText="Remove"
        colorScheme="red"
        size="sm"
        onConfirm={onConfirm}
      >
        This removes the item.
      </DangerActionModal>,
    );
    const open = async () => {
      await user.click(screen.getByRole("button", { name: "Remove" }));
      return within(await screen.findByRole("dialog"));
    };
    return { user, open, onConfirm };
  };

  it("requires a fresh confirmation after cancel", async () => {
    const { user, open, onConfirm } = await renderModal();
    const dialog = await open();
    await user.type(dialog.getByRole("textbox"), "item");
    await user.click(dialog.getByRole("button", { name: "Cancel" }));
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    const reopened = await open();
    expect(reopened.getByRole("textbox")).toHaveValue("");
    expect(reopened.getByRole("button", { name: "Remove" })).toBeDisabled();
    await user.type(reopened.getByRole("textbox"), "{Enter}");
    expect(onConfirm).not.toHaveBeenCalled();
  });

  it("ignores repeated submission while the action is pending", async () => {
    const pending = Promise.withResolvers<void>();
    const { user, open, onConfirm } = await renderModal(
      vi.fn(() => pending.promise),
    );
    const dialog = await open();
    await user.type(dialog.getByRole("textbox"), "item{Enter}{Enter}");
    expect(dialog.getByRole("button", { name: /Remove/ })).toBeDisabled();
    pending.resolve();
    await waitFor(() =>
      expect(screen.queryByRole("dialog")).not.toBeInTheDocument(),
    );
    expect(onConfirm).toHaveBeenCalledTimes(1);
  });
});
