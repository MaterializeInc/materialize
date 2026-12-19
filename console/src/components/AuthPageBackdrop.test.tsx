// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { render, waitFor } from "@testing-library/react";
import React from "react";

import { AuthPageBackdrop } from "./AuthPageBackdrop";

vi.mock("./AuthBackdropLayers", () => {
  throw new Error("chunk failed to load");
});

// Stands in for the app's error boundary, which would replace the auth box.
class Boundary extends React.Component<
  { onError: (error: Error) => void; children: React.ReactNode },
  { failed: boolean }
> {
  state = { failed: false };

  static getDerivedStateFromError() {
    return { failed: true };
  }

  componentDidCatch(error: Error) {
    this.props.onError(error);
  }

  render() {
    return this.state.failed ? null : this.props.children;
  }
}

describe("AuthPageBackdrop", () => {
  it("leaves the auth box in place when the background fails to load", async () => {
    const onError = vi.fn();
    const { container } = render(
      <Boundary onError={onError}>
        <AuthPageBackdrop animated />
        <p>auth box</p>
      </Boundary>,
    );

    await expect(import("./AuthBackdropLayers")).rejects.toThrow();
    // Give React a moment to settle the lazy component.
    await new Promise((resolve) => setTimeout(resolve, 50));
    await waitFor(() => expect(container.textContent).toBe("auth box"));
    expect(onError).not.toHaveBeenCalled();
  });
});
