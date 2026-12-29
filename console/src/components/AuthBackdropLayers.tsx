// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import {
  type AuthMotionLayer,
  authPageBackground,
} from "~/theme/authBackground";
import { hasGraphicsAcceleration } from "~/utils/graphicsAcceleration";

// A page-wide layer of the background. It is fixed to the window and sits
// over the plain colour Frontegg draws and under everything else on the page.
const layerStyle: React.CSSProperties = {
  position: "fixed",
  inset: 0,
  zIndex: -1,
  pointerEvents: "none",
};
// Inside the moving page, a layer that fills it, and a moving piece, which
// its own rules place.
const fillStyle: React.CSSProperties = { position: "absolute", inset: 0 };
const pieceStyle: React.CSSProperties = { position: "absolute" };

// As the page arrives it fades in, and the globe rises this far into place.
const ARRIVAL_RISE_PX = 14;

// The page does not move for ever. Putting a moving page together costs
// something on every frame, and on a computer that draws without a graphics
// card it can keep a whole processor core busy. So the page moves long
// enough to tell its story a few times and then gives way to the still page,
// fading out over this many seconds.
const SETTLE_FADE_SECONDS = 1.2;
// It gives way sooner on a computer that cannot keep up. Once the page has
// arrived, frames are counted over a few stretches of time, each this long,
// and two slow stretches in a row settle the page. A stretch is slow below
// this many frames a second, which also catches a browser that is saving
// energy by drawing fewer.
const FRAME_WATCH = {
  afterSeconds: 2.5,
  stretchSeconds: 1.5,
  stretches: 4,
  slowStretches: 2,
  minFramesASecond: 50,
  // A gap this long between two frames means the tab was in the background,
  // not that the computer is slow, and the stretch starts again.
  pauseSeconds: 0.25,
};

// Where each moving piece is and how it moves, and the screens too coarse for
// it. Pieces of a kind share their keyframes, which are written out once. For a reader who asks for less
// motion, at any moment, the still page shows in place of the moving one.
const MOTION_STYLES = [
  ".mz-auth-still { display: none; }",
  "@media (prefers-reduced-motion: reduce) { .mz-auth-still { display: block; } .mz-auth-moving { display: none; } }",
  "@keyframes mz-auth-arrive { from { opacity: 0; } }",
  `@keyframes mz-auth-rise { from { transform: translateY(${ARRIVAL_RISE_PX}px); } }`,
  ".mz-auth-moving { animation: mz-auth-arrive 0.9s ease-out backwards; }",
  // As the page settles, the moving page fades out over the still one.
  `.mz-auth-settling { opacity: 0; transition: opacity ${SETTLE_FADE_SECONDS}s ease-in-out; }`,
  ".mz-auth-globe { animation: mz-auth-rise 1.2s cubic-bezier(0.2, 0.8, 0.2, 1) backwards; }",
  ...new Set(authPageBackground.pieces.map(({ keyframes = "" }) => keyframes)),
  ...authPageBackground.pieces.map(({ css, minDensity }, index) =>
    [
      `.mz-auth-motion-${index} { ${css}; }`,
      minDensity
        ? `@media not (min-resolution: ${minDensity}dppx) { .mz-auth-motion-${index} { animation: none; } }`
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

// The moving pieces of one layer, each with the place it has among all the
// pieces, which names its rules.
const piecesOf = (layer: AuthMotionLayer) =>
  authPageBackground.pieces.flatMap((piece, index) =>
    piece.layer === layer
      ? [
          <div
            key={index}
            className={`mz-auth-piece mz-auth-motion-${index}`}
            style={pieceStyle}
          />,
        ]
      : [],
  );

// Whether the page is moving, settling to the still page, or still.
type Motion = "moving" | "settling" | "still";
/**
 * Whether the page moves. It starts out moving where it is asked to and the
 * browser draws with a graphics card, and settles when its time is up, or
 * sooner if the browser keeps missing frames.
 */
const useMotion = (animated: boolean): Motion => {
  const [motion, setMotion] = React.useState<Motion>(() =>
    animated && hasGraphicsAcceleration() ? "moving" : "still",
  );

  React.useEffect(() => {
    if (motion !== "moving") return;
    const settle = () => setMotion("settling");
    const runsOut = window.setTimeout(
      settle,
      authPageBackground.settlesAfter * 1000,
    );

    // Counts frames a stretch at a time, see `FRAME_WATCH`.
    let frame = 0;
    let stretch = 0;
    let slow = 0;
    let startedAt = 0;
    let lastAt = 0;
    let frames = 0;
    const count = (now: number) => {
      if (now - lastAt > FRAME_WATCH.pauseSeconds * 1000) {
        startedAt = now;
        frames = 0;
      }
      lastAt = now;
      frames++;
      const seconds = (now - startedAt) / 1000;
      if (seconds >= FRAME_WATCH.stretchSeconds) {
        const isSlow = (frames - 1) / seconds < FRAME_WATCH.minFramesASecond;
        slow = isSlow ? slow + 1 : 0;
        stretch++;
        if (slow >= FRAME_WATCH.slowStretches) {
          settle();
          return;
        }
        if (stretch >= FRAME_WATCH.stretches) return;
        startedAt = now;
        frames = 1;
      }
      frame = window.requestAnimationFrame(count);
    };
    const watch = window.setTimeout(() => {
      frame = window.requestAnimationFrame(count);
    }, FRAME_WATCH.afterSeconds * 1000);

    return () => {
      window.clearTimeout(runsOut);
      window.clearTimeout(watch);
      window.cancelAnimationFrame(frame);
    };
  }, [motion]);

  // Once the moving page has faded out, it goes.
  React.useEffect(() => {
    if (motion !== "settling") return;
    const gone = window.setTimeout(
      () => setMotion("still"),
      SETTLE_FADE_SECONDS * 1000,
    );
    return () => window.clearTimeout(gone);
  }, [motion]);

  return motion;
};

export interface AuthBackdropLayersProps {
  /** Whether the background moves. Only the sign-in page animates. */
  animated?: boolean;
}

/**
 * The background of an auth page, fixed to the window behind the auth box.
 * On sign-in it moves, for a while, see `useMotion`; everywhere else, and for
 * a reader who has asked for less motion, nothing moves.
 *
 * Loaded lazily by `AuthPageBackdrop`, so the console only builds these images
 * on the auth pages.
 */
const AuthBackdropLayers = ({ animated = false }: AuthBackdropLayersProps) => {
  const motion = useMotion(animated);

  // While the page moves, the still page is kept beside it for a reader who
  // asks for less motion. As the page settles, the still page shows under
  // the moving one.
  const still = (
    <div
      aria-hidden="true"
      className={`mz-auth-backdrop${motion === "moving" ? " mz-auth-still" : ""}`}
      style={{ ...layerStyle, backgroundImage: authPageBackground.still }}
    />
  );
  if (motion === "still") {
    return (
      <>
        <style>{FORCED_COLORS_STYLES}</style>
        {still}
      </>
    );
  }
  // The page without the things that move, and each of those in a box of its
  // own, so the browser never draws the page again as they move: the globe,
  // its turning rings of dots, and its other pieces over them.
  return (
    <>
      <style>{`${MOTION_STYLES}\n${FORCED_COLORS_STYLES}`}</style>
      {still}
      <div
        aria-hidden="true"
        className={`mz-auth-backdrop mz-auth-moving${motion === "settling" ? " mz-auth-settling" : ""}`}
        style={layerStyle}
      >
        <div className="mz-auth-globe" style={fillStyle}>
          <div
            style={{ ...fillStyle, backgroundImage: authPageBackground.under }}
          />
          {piecesOf("dots")}
          {piecesOf("globe")}
        </div>
      </div>
    </>
  );
};

export default AuthBackdropLayers;
