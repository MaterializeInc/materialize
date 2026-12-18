// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * The faces on the auth pages: DM Sans for all the text, headings and body
 * alike, and DM Mono for labels: the closest open faces to the commercial
 * ones materialize.com uses. Inter is only the fallback while the face loads.
 */
export const AUTH_FONTS = {
  display: "'DM Sans', Inter, sans-serif",
  mono: "'DM Mono', 'Roboto Mono', monospace",
  body: "'DM Sans', Inter, ui-sans-serif, system-ui, -apple-system, sans-serif",
};

/**
 * materialize.com's dark-theme colours, as that site defines them, so the auth
 * pages match it exactly instead of the console's nearest shades. The one
 * exception is `surface`: it keeps that site's hue but is darker, close to
 * black, so the lines in the page background read cleanly.
 */
const AUTH_TEXT_BASE = "oklch(0.9552 0.0245 298.61";
export const AUTH_COLORS = {
  surface: "oklch(0.1 0.022 289.97)",
  text: `${AUTH_TEXT_BASE})`,
  textFoot: `${AUTH_TEXT_BASE} / 0.8)`,
  textMuted: `${AUTH_TEXT_BASE} / 0.72)`,
  textSubtle: `${AUTH_TEXT_BASE} / 0.62)`,
  textFaint: `${AUTH_TEXT_BASE} / 0.55)`,
  placeholder: "oklch(0.7834 0.0285 297.18)",
  line: "rgba(255, 255, 255, 0.16)",
  lineHover: "rgba(255, 255, 255, 0.28)",
  submitLineHover: "rgba(255, 255, 255, 0.3)",
  hairline: "rgba(255, 255, 255, 0.09)",
  // The card: charcoal, a shade lighter at the top.
  cardTop: "#18181C",
  cardBottom: "#111113",
  // The light on the card: a violet glow and a white sheen from the top, its
  // 1px edge, brightest along the top, its shadow and the dashed frame around
  // it.
  cardGlow: "rgba(160, 130, 255, 0.12)",
  cardSheen: "rgba(255, 255, 255, 0.05)",
  cardEdgeTop: "rgba(255, 255, 255, 0.22)",
  cardEdgeMiddle: "rgba(255, 255, 255, 0.06)",
  cardEdgeFoot: "rgba(255, 255, 255, 0.04)",
  cardShadow: "rgba(0, 0, 0, 0.7)",
  cardFrame: "rgba(255, 255, 255, 0.12)",
  // The Google button's glow, at rest and under the pointer.
  googleGlow: "rgba(124, 82, 255, 0.6)",
  googleGlowHover: "rgba(124, 82, 255, 0.8)",
  // Where the title's white fades to at its foot.
  titleFoot: "#A9A9B3",
  inputBackground: "#0C0C0E",
  buttonBackground: "#1F1F24",
  // A charcoal button under the pointer, and pressed.
  buttonBackgroundHover: "#2B2B32",
  buttonBackgroundPressed: "#19191D",
  // The outlined button under the pointer, and pressed.
  submitHover: "rgba(255, 255, 255, 0.07)",
  submitPressed: "rgba(255, 255, 255, 0.03)",
  // A wrong field and the message under it: a soft coral, not a full red.
  // NOTE: hex, because this is also Frontegg's palette error colour and MUI
  // throws on a palette colour it cannot parse, such as `oklch()`.
  error: "#F98F87",
  // The fill of an error note, such as "Incorrect email or password".
  errorBackground: "#3D0909",
  // A link under the pointer.
  purple100: "oklch(0.87 0.08 300)",
  purple200: "oklch(0.7791 0.1321 299.85)",
  purple400: "oklch(0.5826 0.245663 289.134)",
  purple500: "oklch(0.5098 0.2669 284.47)",
  white: "#FFFFFF",
};

/**
 * The console smooths text with `antialiased`, which draws lighter strokes on
 * macOS. materialize.com uses the browser default, so the auth pages do too,
 * or the same fonts look thinner here.
 */
export const AUTH_TEXT_RENDERING = {
  WebkitFontSmoothing: "auto",
  MozOsxFontSmoothing: "auto",
  textRendering: "auto",
  fontSynthesis: "style",
} as const;

/** The plain page colour, as a CSS image, under every auth page's drawing. */
export const AUTH_SURFACE_IMAGE = `linear-gradient(${AUTH_COLORS.surface}, ${AUTH_COLORS.surface})`;

/** A link on the card, at rest and under the pointer. */
export const AUTH_LINK_STYLE = {
  base: {
    color: AUTH_COLORS.purple200,
    transition: "color 0.15s ease",
  },
  hover: {
    color: AUTH_COLORS.purple100,
    textDecoration: "underline",
    textUnderlineOffset: "3px",
  },
};
