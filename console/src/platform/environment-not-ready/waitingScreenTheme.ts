// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { AUTH_COLORS } from "~/theme/authPage";

// Each pair holds the dark and light values for a dialog CSS variable.
const INK = "29 25 48";
const PALETTE = {
  ink: ["255 255 255", INK],
  colorScheme: ["dark", "light"],
  surface: [AUTH_COLORS.surface, "#FAF9FD"],
  surfaceGlow: ["#171421", "#F0ECFF"],
  text: [AUTH_COLORS.text, `rgb(${INK})`],
  textMuted: [AUTH_COLORS.textMuted, `rgb(${INK} / 0.78)`],
  textSubtle: [AUTH_COLORS.textSubtle, `rgb(${INK} / 0.7)`],
  textFaint: [AUTH_COLORS.textFaint, `rgb(${INK} / 0.64)`],
  titleTop: [AUTH_COLORS.white, `rgb(${INK})`],
  titleFoot: [AUTH_COLORS.titleFoot, "#4A4560"],
  line: [AUTH_COLORS.line, `rgb(${INK} / 0.18)`],
  lineHover: [AUTH_COLORS.lineHover, `rgb(${INK} / 0.32)`],
  submitLineHover: [AUTH_COLORS.submitLineHover, `rgb(${INK} / 0.34)`],
  hairline: [AUTH_COLORS.hairline, `rgb(${INK} / 0.1)`],
  cardTop: ["#1E1D25", "#FFFFFF"],
  cardBottom: ["#15151A", "#FFFFFF"],
  cardGlow: [AUTH_COLORS.cardGlow, "transparent"],
  cardSheen: [AUTH_COLORS.cardSheen, "rgba(255, 255, 255, 0)"],
  cardEdgeTop: [AUTH_COLORS.cardEdgeTop, `rgb(${INK} / 0.1)`],
  cardEdgeMiddle: [AUTH_COLORS.cardEdgeMiddle, `rgb(${INK} / 0.13)`],
  cardEdgeFoot: [AUTH_COLORS.cardEdgeFoot, `rgb(${INK} / 0.17)`],
  cardShadow: ["rgba(0, 0, 0, 0.6)", "rgba(48, 33, 90, 0.2)"],
  cardFrame: ["rgba(255, 255, 255, 0.1)", `rgb(${INK} / 0.12)`],
  shadow: ["rgba(0, 0, 0, 0.5)", `rgb(${INK} / 0.18)`],
  insetShadow: ["rgba(0, 0, 0, 0.45)", `rgb(${INK} / 0.12)`],
  inputBackground: [AUTH_COLORS.inputBackground, "#F5F4F9"],
  buttonBackground: [AUTH_COLORS.buttonBackground, "#F1F0F6"],
  chip: ["#2B2935", "#FFFFFF"],
  chipHover: ["#37324B", "#F6F3FF"],
  chipSelected: ["#403065", "#EFEAFF"],
  buttonText: [AUTH_COLORS.white, `rgb(${INK})`],
  submitHover: [AUTH_COLORS.submitHover, `rgb(${INK} / 0.05)`],
  nodeTop: ["#26252E", "#FFFFFF"],
  nodeBottom: ["#1A1921", "#FCFBFF"],
  viewTop: ["#342B47", "#F1ECFF"],
  viewBottom: ["#1D192A", "#E5DDFF"],
  rail: ["rgba(183, 172, 216, 0.55)", `rgb(${INK} / 0.38)`],
  // The accent, as text and as a line: lavender on dark, purple on light.
  purple100: [AUTH_COLORS.purple100, "oklch(0.42 0.24 285)"],
  purple200: [AUTH_COLORS.purple200, AUTH_COLORS.purple500],
  // The main button's fill, with white text on it in both modes.
  purple400: [AUTH_COLORS.purple400, AUTH_COLORS.purple400],
  purple500: [AUTH_COLORS.purple500, AUTH_COLORS.purple500],
  primaryText: [AUTH_COLORS.white, AUTH_COLORS.white],
  green: ["#4FCB94", "#1A7F53"],
  codeText: ["#ABB2BF", "#383A42"],
  codeKeyword: ["#61AFEF", "#2F5FD0"],
  codeBuiltIn: ["#E6C07B", "#8A5D00"],
  codeAttribute: ["#D19A66", "#8F5A00"],
  codeString: ["#98C379", "#2F7A2E"],
} as const;

type Name = keyof typeof PALETTE;
const names = Object.keys(PALETTE) as Name[];
const variable = (name: Name) => `--ws-${name}`;
const values = (mode: 0 | 1) =>
  Object.fromEntries(
    names.map((name) => [variable(name), PALETTE[name][mode]]),
  );

/** Each colour, as a reference to its variable. */
export const WS = Object.fromEntries(
  names.map((name) => [name, `var(${variable(name)})`]),
) as Record<Name, string>;

/** White on dark and ink on light, at an opacity: for lines and tracks. */
export const ink = (opacity: number) => `rgb(${WS.ink} / ${opacity})`;

/** Sets the variables. Goes on each dialog, since a dialog is its own tree. */
export const WS_VARIABLES = {
  ...values(1),
  colorScheme: WS.colorScheme,
  ".chakra-ui-dark &": values(0),
};
