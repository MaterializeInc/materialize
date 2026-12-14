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

// Where each moving piece is and what moves in it, and the windows too small
// for it: a piece goes with the panel it moves on. For a reader who asks for
// less motion, at any moment, the still page shows in place of the moving one.
const MOTION_STYLES = [
  ".mz-auth-still { display: none; }",
  "@media (prefers-reduced-motion: reduce) { .mz-auth-still { display: block; } .mz-auth-moving { display: none; } }",
  ...authPageBackground.pieces.map(
    ({ css, keyframes = "", minHeight, minWidth }, index) =>
      [
        `.mz-auth-motion-${index} { ${css}; }`,
        keyframes,
        minHeight
          ? `@media (max-height: ${minHeight - 1}px) { .mz-auth-motion-${index} { display: none; } }`
          : "",
        minWidth
          ? `@media (max-width: ${minWidth - 1}px) { .mz-auth-motion-${index} { display: none; } }`
          : "",
      ].join("\n"),
  ),
].join("\n");

export interface AuthBackdropLayersProps {
  /** Whether the mark beside LIVE breathes. Only the sign-in page animates. */
  animated: boolean;
}

/**
 * The background of an auth page, fixed to the window behind the auth box.
 * On sign-in the mark beside LIVE on the view breathes; everywhere else, and
 * for a reader who has asked for less motion, nothing moves.
 *
 * Loaded lazily by `AuthPageBackdrop`, so the console only builds these images
 * on the auth pages.
 */
const AuthBackdropLayers = ({ animated }: AuthBackdropLayersProps) => {
  const still = (
    <div
      aria-hidden="true"
      className={animated ? "mz-auth-still" : undefined}
      style={{ ...layerStyle, backgroundImage: authPageBackground.still }}
    />
  );
  if (!animated) return still;
  // The page without the mark, and the mark in a thin band of its own, so
  // the browser only redraws that band as it breathes.
  return (
    <>
      <style>{MOTION_STYLES}</style>
      {still}
      <div
        aria-hidden="true"
        className="mz-auth-moving"
        style={{
          ...layerStyle,
          backgroundImage: authPageBackground.withoutLiveDot,
        }}
      />
      {authPageBackground.pieces.map((_, index) => (
        <div
          key={index}
          aria-hidden="true"
          className={`mz-auth-moving mz-auth-motion-${index}`}
          style={{ ...layerStyle, inset: undefined }}
        />
      ))}
    </>
  );
};

export default AuthBackdropLayers;
