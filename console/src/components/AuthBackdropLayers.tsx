// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { authPageBackground } from "~/theme/authBackground";

// A page-wide layer of the background. It is fixed to the window and sits
// over the plain colour Frontegg draws and under everything else on the page.
const layerStyle: React.CSSProperties = {
  position: "fixed",
  inset: 0,
  zIndex: -1,
  pointerEvents: "none",
};

// Where each moving piece is and how it moves, and the windows too small for
// it: a piece goes with what it moves on. Pieces of a kind share their
// keyframes, which are written out once. For a reader who asks for less
// motion, at any moment, the still page shows in place of the moving one.
const MOTION_STYLES = [
  ".mz-auth-still { display: none; }",
  "@media (prefers-reduced-motion: reduce) { .mz-auth-still { display: block; } .mz-auth-moving { display: none; } }",
  ...new Set(authPageBackground.pieces.map(({ keyframes = "" }) => keyframes)),
  ...authPageBackground.pieces.map(({ css, minHeight, minWidth }, index) =>
    [
      `.mz-auth-motion-${index} { ${css}; }`,
      minHeight
        ? `@media (max-height: ${minHeight - 1}px) { .mz-auth-motion-${index} { display: none; } }`
        : "",
      minWidth
        ? `@media (max-width: ${minWidth - 1}px) { .mz-auth-motion-${index} { display: none; } }`
        : "",
    ].join("\n"),
  ),
].join("\n");

// In forced colours, as with Windows' high-contrast themes, the browser
// repaints the auth box in the system's colours but keeps background images,
// so the dark drawing would sit under a light page. It is decoration, so it
// goes. This rule comes last, so it wins over the ones above.
const FORCED_COLORS_STYLES =
  "@media (forced-colors: active) { .mz-auth-backdrop { display: none; } }";

export interface AuthBackdropLayersProps {
  /** Whether the background moves. Only the sign-in page animates. */
  animated: boolean;
}

/**
 * The background of an auth page, fixed to the window behind the auth box.
 * On sign-in a few things in it move, slowly; everywhere else, and for a
 * reader who has asked for less motion, nothing moves.
 *
 * Loaded lazily by `AuthPageBackdrop`, so the console only builds these images
 * on the auth pages.
 */
const AuthBackdropLayers = ({ animated }: AuthBackdropLayersProps) => {
  const still = (
    <div
      aria-hidden="true"
      className={`mz-auth-backdrop${animated ? " mz-auth-still" : ""}`}
      style={{ ...layerStyle, backgroundImage: authPageBackground.still }}
    />
  );
  if (!animated) {
    return (
      <>
        <style>{FORCED_COLORS_STYLES}</style>
        {still}
      </>
    );
  }
  // The page without the things that move, and each of those in a small box
  // of its own, so the browser never draws the page again as they move.
  return (
    <>
      <style>{`${MOTION_STYLES}\n${FORCED_COLORS_STYLES}`}</style>
      {still}
      <div
        aria-hidden="true"
        className="mz-auth-backdrop mz-auth-moving"
        style={{
          ...layerStyle,
          backgroundImage: authPageBackground.withoutPieces,
        }}
      />
      {authPageBackground.pieces.map((_, index) => (
        <div
          key={index}
          aria-hidden="true"
          className={`mz-auth-backdrop mz-auth-moving mz-auth-motion-${index}`}
          style={{ ...layerStyle, inset: undefined }}
        />
      ))}
    </>
  );
};

export default AuthBackdropLayers;
