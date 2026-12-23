// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { AUTH_COLORS, AUTH_FONTS } from "~/theme/authPage";

// The waiting screen has three layouts. They go by the window's width, so the
// card and the story beside it change together.
/** A small laptop: both columns stay, narrower, and the diagram is compact. */
export const COMPACT = "@media (max-width: 1139px)";
/** Narrower than that: the story goes under the card. */
export const STACKED = "@media (max-width: 999px)";
/** A phone. */
export const PHONE = "@media (max-width: 560px)";
/** Too narrow for the diagram, which is then left out. */
export const NO_DIAGRAM = "@media (max-width: 440px)";

export const NO_MOTION = {
  "@media (prefers-reduced-motion: reduce)": {
    animation: "none",
    transition: "none",
  },
};

/** A small label in capitals, as on the sign-in card's fields. */
export const MONO_LABEL = {
  fontFamily: AUTH_FONTS.mono,
  fontSize: "12px",
  fontWeight: "400",
  lineHeight: "18px",
  letterSpacing: "0.1em",
  textTransform: "uppercase",
  color: AUTH_COLORS.textSubtle,
} as const;
