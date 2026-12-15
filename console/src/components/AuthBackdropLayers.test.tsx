// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { render } from "@testing-library/react";
import React from "react";

import { authPageBackground } from "~/theme/authBackground";

import AuthBackdropLayers from "./AuthBackdropLayers";

describe("AuthBackdropLayers", () => {
  it("draws the still page alone when nothing moves", () => {
    const { container } = render(<AuthBackdropLayers animated={false} />);

    expect(container.querySelectorAll(".mz-auth-backdrop")).toHaveLength(1);
    expect(container.querySelector(".mz-auth-moving")).toBeNull();
  });

  it("keeps the still page beside the moving one, for a reader who asks for less motion", () => {
    const { container } = render(<AuthBackdropLayers animated />);

    expect(container.querySelector(".mz-auth-still")).not.toBeNull();
    expect(container.querySelectorAll(".mz-auth-moving")).toHaveLength(
      1 + authPageBackground.pieces.length,
    );
    expect(container.querySelector("style")?.textContent).toContain(
      "prefers-reduced-motion: reduce",
    );
  });

  it("writes the keyframes that pieces share once", () => {
    const { container } = render(<AuthBackdropLayers animated />);
    const sheet = container.querySelector("style")?.textContent ?? "";
    const shared = new Set(
      authPageBackground.pieces.map(({ keyframes }) => keyframes),
    );

    expect(shared.size).toBeLessThan(authPageBackground.pieces.length);
    expect(sheet.match(/@keyframes /g)).toHaveLength(shared.size);
  });

  it.each([false, true])(
    "hides every layer in forced colours (animated: %s)",
    (animated) => {
      const { container } = render(<AuthBackdropLayers animated={animated} />);
      const layers = container.querySelectorAll("div[aria-hidden]");

      expect(layers.length).toBeGreaterThan(0);
      for (const layer of layers) {
        expect(layer.classList.contains("mz-auth-backdrop")).toBe(true);
      }
      // The hiding rule is the sheet's last, so it wins over the others.
      expect(container.querySelector("style")?.textContent).toMatch(
        /@media \(forced-colors: active\) \{ \.mz-auth-backdrop \{ display: none; \} \}$/,
      );
    },
  );
});
