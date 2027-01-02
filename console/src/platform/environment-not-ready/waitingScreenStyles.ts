// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { AUTH_FONTS, AUTH_LINK_STYLE } from "~/theme/authPage";

import { WS } from "./waitingScreenTheme";

// The setup dialog has three layouts. They go by the window's width, so the
// card and the story beside it change together.
/** A small laptop: both columns stay, narrower, and the diagram is compact. */
export const COMPACT = "@media (max-width: 1279px)";
/** Narrower than that: the story goes under the card. */
export const STACKED = "@media (max-width: 1023px)";
/** A phone. */
export const PHONE = "@media (max-width: 560px)";
/** Too narrow for the diagram, which is then left out. */
export const NO_DIAGRAM = "@media (max-width: 440px)";

// The overlays are siblings of the dialogs, outside their CSS variables.
export const overlayStyle = (nested = false) => ({
  backdropFilter: "blur(4px)",
  background: `rgb(29 25 48 / ${nested ? 0.38 : 0.28})`,
  ".chakra-ui-dark &": {
    background: `rgb(5 4 10 / ${nested ? 0.56 : 0.42})`,
  },
});

export const PRIMARY_FILL = `linear-gradient(180deg, ${WS.purple400}, color-mix(in oklch, ${WS.purple400} 55%, ${WS.purple500})) border-box`;
export const PRIMARY_FILL_HOVER = `linear-gradient(180deg, ${WS.purple400}, ${WS.purple400}) border-box`;

/** The sign-in page's links, in this screen's two color modes. */
export const LINK_COLORS = {
  color: WS.purple200,
  _hover: { ...AUTH_LINK_STYLE.hover, color: WS.purple100 },
  _focusVisible: {
    outline: `2px solid ${WS.purple200}`,
    outlineOffset: "2px",
    boxShadow: "none",
  },
};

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
  color: WS.textSubtle,
} as const;

/**
 * Where the screen's dialogs are drawn. Chakra's default place for a dialog is
 * made again whenever the page around it is suspended, which starts the
 * dialog's contents over. A given place is kept.
 */
export const DIALOG_CONTAINER = { current: document.body };
