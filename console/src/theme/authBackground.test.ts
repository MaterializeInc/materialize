// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { authPageBackground } from "./authBackground";
import { AUTH_COLORS } from "./authPage";

describe("authPageBackground", () => {
  it.each([
    ["the still page", authPageBackground.still],
    ["the page without what moves", authPageBackground.withoutPieces],
    ...authPageBackground.pieces.flatMap(({ css, keyframes }, index) => [
      [`moving piece ${index}`, css],
      ...(keyframes ? [[`moving piece ${index}'s keyframes`, keyframes]] : []),
    ]),
  ])("builds %s without gaps", (_, value) => {
    expect(value).not.toMatch(/undefined|NaN|null|\[object Object\]/);
  });

  it("ends in the page colour, so the page is never transparent", () => {
    const surface = `linear-gradient(${AUTH_COLORS.surface}, ${AUTH_COLORS.surface})`;
    expect(authPageBackground.still.endsWith(surface)).toBe(true);
    expect(authPageBackground.withoutPieces.endsWith(surface)).toBe(true);
  });

  it("shows a view on the globe, not a write to the upstream database", () => {
    // The text drawn in the background's SVGs, without their markup or their
    // style sheets, which carry the inlined font.
    const text = [
      ...authPageBackground.still.matchAll(
        /url\("data:image\/svg\+xml,([^"]*)"\)/g,
      ),
    ]
      .map(([, svg]) =>
        decodeURIComponent(svg)
          .replace(/<style>[\s\S]*?<\/style>/g, "")
          .replace(/<[^>]*>/g, ""),
      )
      .join(" ");
    expect(text).not.toContain("base64");
    expect(text).toMatch(/CREATE VIEW\s+order_stats\s+AS/);
    expect(text).not.toContain("UPDATE");
  });

  it("leaves what moves out of the moving page and draws each thing on its own", () => {
    expect(authPageBackground.withoutPieces).not.toEqual(
      authPageBackground.still,
    );
    expect(authPageBackground.pieces.length).toBeGreaterThan(0);
    // The tiles and the symbols are one image on the still page, and pieces
    // on the moving one.
    const images = (background: string) =>
      background.match(/url\("data:image\/svg\+xml,/g)?.length;
    expect(images(authPageBackground.still)).toBe(2);
    expect(images(authPageBackground.withoutPieces)).toBe(1);
  });

  it("moves each piece by its transform or its opacity alone, which a browser does without drawing again", () => {
    for (const { css, keyframes = "" } of authPageBackground.pieces) {
      const [, name] = css.match(/animation:(mz-auth-[a-z]+) /) ?? [];
      expect(keyframes).toContain(`@keyframes ${name}{`);
      const animated = [...keyframes.matchAll(/[{;]([a-z-]+):/g)].map(
        ([, property]) => property,
      );
      expect(animated.length).toBeGreaterThan(0);
      for (const property of animated) {
        expect(["transform", "opacity"]).toContain(property);
      }
    }
  });
});
