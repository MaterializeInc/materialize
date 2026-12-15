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
    ["the page under what moves", authPageBackground.under],
    ["what lies over the turning dots", authPageBackground.over],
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
    expect(authPageBackground.under.endsWith(surface)).toBe(true);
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
    expect(authPageBackground.under).not.toEqual(authPageBackground.still);
    expect(authPageBackground.pieces.length).toBeGreaterThan(0);
    // The tiles and the symbols are one image on the still page, and pieces
    // on the moving one. The globe is one image on the still page, and two
    // on the moving one, with its turning dots between them.
    const images = (background: string) =>
      background.match(/url\("data:image\/svg\+xml,/g)?.length;
    expect(images(authPageBackground.still)).toBe(2);
    expect(images(authPageBackground.under)).toBe(1);
    expect(images(authPageBackground.over)).toBe(1);
  });

  it("draws the SQL and the panels over the turning dots, not under them", () => {
    const drawn = (background: string) =>
      [...background.matchAll(/url\("data:image\/svg\+xml,([^"]*)"\)/g)]
        .map(([, svg]) => decodeURIComponent(svg))
        .join(" ");
    expect(drawn(authPageBackground.over)).toContain("<textPath");
    expect(drawn(authPageBackground.under)).not.toContain("<textPath");
    expect(
      authPageBackground.pieces.filter(({ layer }) => layer === "dots"),
    ).toHaveLength(1);
  });

  it("keeps every piece of the story in step: one length, one start", () => {
    // A piece of the story waits for the page to arrive, looking as it does
    // when the story starts. Nothing else does.
    const story = authPageBackground.pieces.flatMap(({ css }) => {
      const [, timing] =
        css.match(/animation:mz-auth-[a-z]+ ([^;,]*) infinite backwards/) ?? [];
      return timing ? [timing.replace(/ (linear|ease-[a-z-]+)/, "")] : [];
    });
    expect(story.length).toBeGreaterThan(5);
    expect(new Set(story).size).toBe(1);
  });

  it("settles when the story has just ended, not part of the way through it", () => {
    // How long the story is and how long it waits before it starts, from
    // the animation of one of its pieces.
    const [, seconds, startsAfter] =
      authPageBackground.pieces
        .map(({ css }) =>
          css.match(
            /animation:mz-auth-[a-z]+ ([\d.]+)s [a-z-]+ ([\d.]+)s infinite backwards/,
          ),
        )
        .find(Boolean) ?? [];
    const rounds =
      (authPageBackground.settlesAfter - Number(startsAfter)) / Number(seconds);

    expect(rounds).toBeGreaterThanOrEqual(1);
    expect(Number.isInteger(rounds)).toBe(true);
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
