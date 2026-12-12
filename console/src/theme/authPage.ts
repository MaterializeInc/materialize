// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * materialize.com's faces, used on the auth pages: FAIRE Sprig Sans for all
 * the text, headings and body alike, and its mono for labels. Inter is only
 * the fallback while the face loads.
 */
export const AUTH_FONTS = {
  display: "'FAIRE Sprig Sans', Inter, sans-serif",
  mono: "'FAIRE Sprig Sans Mono', 'Roboto Mono', monospace",
  body: "'FAIRE Sprig Sans', Inter, ui-sans-serif, system-ui, -apple-system, sans-serif",
};

/**
 * Below this window width the panels and the SQL on the globe under the auth
 * box are not drawn: there is no room for them beside the box.
 */
export const AUTH_WIDE_MIN_WIDTH_PX = 1001;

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
  inputBackground: "#0C0C0E",
  buttonBackground: "#1F1F24",
  // A charcoal button under the pointer, and pressed.
  buttonBackgroundHover: "#2B2B32",
  buttonBackgroundPressed: "#19191D",
  // The outlined button under the pointer, and pressed.
  submitHover: "rgba(255, 255, 255, 0.07)",
  submitPressed: "rgba(255, 255, 255, 0.03)",
  // A wrong field and the message under it: a soft coral, not a full red.
  error: "oklch(0.76 0.13 25)",
  // A link under the pointer.
  purple100: "oklch(0.87 0.08 300)",
  purple200: "oklch(0.7791 0.1321 299.85)",
  purple300: "oklch(0.6541 0.2052 293.72)",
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
