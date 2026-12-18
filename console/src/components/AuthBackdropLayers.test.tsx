// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { act, render } from "@testing-library/react";
import React from "react";

import { authPageBackground } from "~/theme/authBackground";
import { hasGraphicsAcceleration } from "~/utils/graphicsAcceleration";

import AuthBackdropLayers from "./AuthBackdropLayers";

vi.mock("~/utils/graphicsAcceleration", () => ({
  hasGraphicsAcceleration: vi.fn(),
}));

describe("AuthBackdropLayers", () => {
  beforeEach(() => {
    vi.mocked(hasGraphicsAcceleration).mockClear().mockReturnValue(true);
  });

  it("draws the still page alone when nothing moves", () => {
    const { container } = render(<AuthBackdropLayers animated={false} />);

    expect(container.querySelectorAll(".mz-auth-backdrop")).toHaveLength(1);
    expect(container.querySelector(".mz-auth-moving")).toBeNull();
  });

  it("keeps the still page beside the moving one, for a reader who asks for less motion", () => {
    const { container } = render(<AuthBackdropLayers animated />);

    expect(container.querySelector(".mz-auth-still")).not.toBeNull();
    expect(container.querySelectorAll(".mz-auth-moving")).toHaveLength(1);
    expect(
      container.querySelectorAll(".mz-auth-moving .mz-auth-piece"),
    ).toHaveLength(authPageBackground.pieces.length);
    expect(container.querySelector("style")?.textContent).toContain(
      "prefers-reduced-motion: reduce",
    );
  });

  it("writes each piece's keyframes once", () => {
    const { container } = render(<AuthBackdropLayers animated />);
    const sheet = container.querySelector("style")?.textContent ?? "";
    const shared = new Set(
      authPageBackground.pieces.map(({ keyframes = "" }) => keyframes),
    );

    for (const keyframes of shared) {
      expect(sheet.split(keyframes)).toHaveLength(2);
    }
  });

  it("draws the turning dots under the globe's other pieces", () => {
    const { container } = render(<AuthBackdropLayers animated />);
    const globe = [
      ...(container.querySelector(".mz-auth-globe")?.children ?? []),
    ];
    const dots = authPageBackground.pieces.findIndex(
      ({ layer }) => layer === "dots",
    );

    expect(globe[0].classList).not.toContain("mz-auth-piece");
    expect(globe[1].classList).toContain(`mz-auth-motion-${dots}`);
    expect(globe.slice(2).length).toBeGreaterThan(0);
    for (const piece of globe.slice(2)) {
      expect(piece.classList).toContain("mz-auth-piece");
    }
  });

  it("stays still in a browser that draws without a graphics card", () => {
    vi.mocked(hasGraphicsAcceleration).mockReturnValue(false);
    const { container } = render(<AuthBackdropLayers animated />);

    expect(container.querySelectorAll(".mz-auth-backdrop")).toHaveLength(1);
    expect(container.querySelector(".mz-auth-moving")).toBeNull();
    expect(container.querySelector(".mz-auth-still")).toBeNull();
  });

  it("does not ask about the graphics card on a page that does not move", () => {
    render(<AuthBackdropLayers animated={false} />);

    expect(hasGraphicsAcceleration).not.toHaveBeenCalled();
  });

  describe("after a while", () => {
    // Frames are handed out by hand: `frames(n, ms)` runs the next `n`, each
    // `ms` after the one before.
    let waiting: FrameRequestCallback[];
    let now: number;
    const frames = (count: number, apart: number) => {
      for (let i = 0; i < count; i++) {
        now += apart;
        const callbacks = waiting;
        waiting = [];
        act(() => {
          for (const callback of callbacks) callback(now);
        });
      }
    };

    beforeEach(() => {
      vi.useFakeTimers();
      waiting = [];
      now = 0;
      vi.spyOn(window, "requestAnimationFrame").mockImplementation((callback) =>
        waiting.push(callback),
      );
      vi.spyOn(window, "cancelAnimationFrame").mockImplementation(() => {
        waiting = [];
      });
    });

    afterEach(() => {
      vi.useRealTimers();
      vi.restoreAllMocks();
    });

    it("gives way to the still page once the story has been told", () => {
      const { container } = render(<AuthBackdropLayers animated />);
      const run = authPageBackground.settlesAfter * 1000;

      act(() => {
        vi.advanceTimersByTime(run - 1);
      });
      expect(container.querySelector(".mz-auth-settling")).toBeNull();

      // The moving page fades out over the still one, which now shows.
      act(() => {
        vi.advanceTimersByTime(1);
      });
      expect(container.querySelector(".mz-auth-settling")).not.toBeNull();
      expect(container.querySelector(".mz-auth-still")).toBeNull();
      expect(container.querySelectorAll(".mz-auth-backdrop")).toHaveLength(2);

      // Then the moving page goes.
      act(() => {
        vi.advanceTimersByTime(5000);
      });
      expect(container.querySelector(".mz-auth-moving")).toBeNull();
      expect(container.querySelectorAll(".mz-auth-backdrop")).toHaveLength(1);
    });

    it("gives way sooner when the browser keeps missing frames", () => {
      const { container } = render(<AuthBackdropLayers animated />);
      // The count starts once the page has arrived.
      act(() => {
        vi.advanceTimersByTime(3000);
      });

      // One slow stretch is not enough: 25 frames a second for 1.6 seconds.
      frames(41, 40);
      expect(container.querySelector(".mz-auth-settling")).toBeNull();

      frames(41, 40);
      expect(container.querySelector(".mz-auth-settling")).not.toBeNull();
    });

    it("keeps moving at a full frame rate, and after a slow stretch that passes", () => {
      const { container } = render(<AuthBackdropLayers animated />);
      act(() => {
        vi.advanceTimersByTime(3000);
      });

      // Slow, then fast, then slow: never two slow stretches in a row, and
      // after four stretches the count stops.
      frames(41, 40);
      frames(100, 1000 / 60);
      frames(41, 40);
      frames(400, 1000 / 60);

      expect(container.querySelector(".mz-auth-settling")).toBeNull();
      expect(waiting).toHaveLength(0);
    });

    it("does not count the time a tab spends in the background as slow", () => {
      const { container } = render(<AuthBackdropLayers animated />);
      act(() => {
        vi.advanceTimersByTime(3000);
      });

      // A frame every two seconds is a tab in the background, not a slow
      // computer.
      frames(6, 2000);

      expect(container.querySelector(".mz-auth-settling")).toBeNull();
    });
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
