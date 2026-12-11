// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { authCentredSignIn } from "~/theme/authBackground";

// A page-wide layer of the background. It is fixed to the window and sits
// over the background Frontegg draws and under everything else on the page.
const layerStyle: React.CSSProperties = {
  position: "fixed",
  inset: 0,
  zIndex: -1,
  pointerEvents: "none",
};

// Where each moving piece is and what moves in it, and the windows too small
// for it: a piece goes with the panel it moves on.
const MOTION_STYLES = authCentredSignIn.pieces
  .map(({ css, keyframes = "", minHeight, minWidth }, index) =>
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
  )
  .join("\n");

const prefersReducedMotion = () =>
  typeof window !== "undefined" &&
  typeof window.matchMedia === "function" &&
  window.matchMedia("(prefers-reduced-motion: reduce)").matches;

/**
 * The background of the sign-in page, drawn over the still one Frontegg has
 * for every auth page, because one thing in it moves: the mark beside LIVE
 * on the view breathes, see `authCentredSignIn`. A reader who has asked for
 * less motion gets the same page with nothing moving.
 */
export const AuthSignInBackdrop = () => {
  const reducedMotion = React.useMemo(prefersReducedMotion, []);

  if (reducedMotion) {
    return (
      <div
        aria-hidden="true"
        style={{ ...layerStyle, backgroundImage: authCentredSignIn.still }}
      />
    );
  }
  // The page without the mark, and the mark in a thin band of its own, so
  // the browser only redraws that band as it breathes.
  return (
    <>
      <style>{MOTION_STYLES}</style>
      <div
        aria-hidden="true"
        style={{
          ...layerStyle,
          backgroundImage: authCentredSignIn.withoutLiveDot,
        }}
      />
      {authCentredSignIn.pieces.map((_, index) => (
        <div
          key={index}
          aria-hidden="true"
          className={`mz-auth-motion-${index}`}
          style={{ ...layerStyle, inset: undefined }}
        />
      ))}
    </>
  );
};
