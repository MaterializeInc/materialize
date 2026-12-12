// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * Theme configuration.
 *
 * NOTE(benesch): this configuration was thrown together quickly to make the few
 * UI elements in use match the "Open Beta" Figma. Over time, we should make
 * the Chakra UI theme the source of truth and ensure it is comprehensive enough
 * to cover the full set of UI elements. Frontegg makes this a bit complicated,
 * because the important colors need to be plumbed through both Chakra and
 * Frontegg.
 */

import {
  ChakraTheme,
  extendTheme,
  SystemStyleInterpolation,
} from "@chakra-ui/react";
import { mode, StyleFunctionProps } from "@chakra-ui/theme-tools";
import React from "react";
import { GroupBase, mergeStyles, StylesConfig } from "react-select";

import { AuthSignInBackdrop } from "~/components/AuthSignInBackdrop";
import { type FronteggThemeOptions } from "~/external-library-wrappers/frontegg";
import { SUPPORT_URL } from "~/externalUrls";
import materializeLogo from "~/img/materialize-logo-white.svg";
import { SELECT_MENU_Z_INDEX } from "~/layouts/zIndex";
import { authFormPageBackground } from "~/theme/authBackground";
import { AUTH_COLORS, AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";
import colors from "~/theme/colors";
import * as components from "~/theme/components";

import { darkColors, darkShadows } from "./dark";
import { lightColors, lightShadows } from "./light";
import type { TextStyles } from "./typography";
import { typographySystem } from "./typography";

export interface BasePalette {
  accent: {
    purple: string;
    brightPurple: string;
    green: string;
    darkGreen: string;
    darkYellow: string;
    indigo: string;
    orange: string;
    red: string;
    blue: string;
  };
  foreground: {
    primary: string;
    secondary: string;
    tertiary: string;
    inverse: string;
    primaryButtonLabel: string;
  };
  background: {
    accent: string;
    primary: string;
    secondary: string;
    tertiary: string;
    shellTutorial: string;
    error: string;
    info: string;
    warn: string;
    inverse: string;
  };
  border: {
    primary: string;
    secondary: string;
    error: string;
    info: string;
    warn: string;
  };
  lineGraph: string[];
}

export type ComponentOverrides = {
  card: {
    background: string;
  };
};

export interface ThemeColors extends BasePalette {
  components: ComponentOverrides;
}

export interface ThemeShadows {
  levelInset1: string;
  level1: string;
  level2: string;
  level3: string;
  level4: string;
  input: {
    error: string;
    focus: string;
  };
}

const fontDefault = "Inter, Arial, sans-serif";

export const initialColorMode = "system";
export const config: ChakraTheme["config"] = {
  cssVarPrefix: "ck",
  initialColorMode,
  useSystemColorMode: true,
};

export interface MaterializeTheme extends ChakraTheme {
  // Because we don't use Chakra's built in dark / light handling, and because
  // the shell forces dark mode, useColorMode doesn't work as we would expect.
  // Instead, we can get the current theme and look at this value.
  colorMode: "light" | "dark";
  colors: ChakraTheme["colors"] & ThemeColors & typeof colors;
  textStyles: ChakraTheme["textStyles"] & TextStyles;
  fonts: {
    heading: string;
    body: string;
    mono: string;
  };
  shadows: ChakraTheme["shadows"] & ThemeShadows;
  radii: ChakraTheme["radii"] & {
    none: "0";
    sm: "0.125rem"; // 2px
    base: "0.25rem"; // 4px
    md: "0.375rem"; // 6px
    lg: "0.5rem"; // 8px
    xl: "0.75rem"; // 12px
    "2xl": "1rem"; // 16px
    "3xl": "1.5rem"; // 24px
    full: "9999px";
  };
  space: {
    px: "1px";
    0.5: "0.125rem";
    1: "0.25rem";
    1.5: "0.375rem";
    2: "0.5rem";
    2.5: "0.625rem";
    3: "0.75rem";
    3.5: "0.875rem";
    4: "1rem";
    5: "1.25rem";
    6: "1.5rem";
    7: "1.75rem";
    8: "2rem";
    9: "2.25rem";
    10: "2.5rem";
    12: "3rem";
    14: "3.5rem";
    16: "4rem";
    20: "5rem";
    24: "6rem";
    28: "7rem";
    32: "8rem";
    36: "9rem";
    40: "10rem";
    44: "11rem";
    48: "12rem";
    52: "13rem";
    56: "14rem";
    60: "15rem";
    64: "16rem";
    72: "18rem";
    80: "20rem";
    96: "24rem";
  };
}

/**
 * Removes the ugly and unconfigurable dropdown from input components with type "time" .
 *
 * Source: https://stackoverflow.com/questions/70881842/disable-datepicker-for-html-5-input-type-date
 */
const removeTimePickerGlobalStyles: SystemStyleInterpolation = {
  'input[type="time"]::-webkit-calendar-picker-indicator': {
    display: "none",
  },
};

const collapseOverflowOverrides: SystemStyleInterpolation = {
  '.chakra-collapse[style*="height: auto"]': {
    overflow: "initial !important",
  },
};

const devtoolOverrides: SystemStyleInterpolation = {
  // React query devtools button
  ".tsqd-open-btn-container": {
    height: "64px",
    width: "64px",
  },
};

export const baseTheme: Partial<ChakraTheme> = {
  breakpoints: {
    sm: "30em", // 480px
    md: "48em", // 768px
    lg: "62em", // 992px
    xl: "80em", // 1280px
    "2xl": "96em", // 1536px
    "3xl": "120em", // 1920px
    "4xl": "160em", // 2560px
  },
  textStyles: typographySystem,
  components: {
    // Something about the ESM module format breaks Chakra styles unless we use the spread operator here.
    // The spread operator removes the __esModule property among other things, which makes this work.
    ...components,
  },
  colors: {
    ...colors,
    teal: colors.turquoise,
    pink: colors.orchid,
    // our "blue" is closer to cyan, and we have "cobalt" also, hence remapping
    cyan: colors.blue,
    blue: colors.cobalt,
    // nb: style guide color palettes without a standard chakra equivalent: indigo, lavender
  },
  fonts: {
    heading: fontDefault,
    body: fontDefault,
    mono: "'Roboto Mono', Menlo, monospace",
  },
  styles: {
    global: (props: StyleFunctionProps) => ({
      html: {
        /**
         * Fix base font size to 16px to prevent different browser font size preferences
         * breaking layout based on rem units.
         */
        fontSize: "16px",
      },
      body: {
        bg: mode(colors.white, colors.gray[900])(props),
        // Prevents menu content from blowing out the body and showing a scrollbar
        overflow: "hidden",
        ...typographySystem["text-base"],
      },
      "*": {
        fontVariantLigatures: "none",
      },
      iframe: {
        // Prevents background color issue with statuspage.io iframes
        colorScheme: "light",
      },
      ...removeTimePickerGlobalStyles,
      ...collapseOverflowOverrides,
      ...devtoolOverrides,
    }),
  },
  radii: {
    none: "0",
    sm: "0.125rem", // 2px
    base: "0.25rem", // 4px
    md: "0.375rem", // 6px
    lg: "0.5rem", // 8px
    xl: "0.75rem", // 12px
    "2xl": "1rem", // 16px
    "3xl": "1.5rem", // 24px
    full: "9999px",
  } as MaterializeTheme["radii"],
  config,
};

export const darkTheme = extendTheme(baseTheme, {
  colorMode: "dark",
  colors: darkColors,
  semanticTokens: {
    colors: {
      "chakra-placeholder-color": darkColors.foreground.secondary,
      "chakra-body-text": darkColors.foreground.primary,
    },
  },
  shadows: darkShadows,
}) as MaterializeTheme;

export const lightTheme = extendTheme(baseTheme, {
  colorMode: "light",
  colors: lightColors,
  semanticTokens: {
    colors: {
      "chakra-placeholder-color": lightColors.foreground.secondary,
      "chakra-body-text": lightColors.foreground.primary,
    },
  },
  shadows: lightShadows,
}) as MaterializeTheme;

// The background of every auth page: faint tiles and symbols either side of
// the auth box, and a globe rising from the bottom of the window. Frontegg
// takes it as one CSS `background-image` value. The sign-in page covers it
// with the same page, in which one thing moves, see `AuthSignInBackdrop`.
export const fronteggAuthPageBackground = authFormPageBackground;
// The auth box follows the sign-up card on materialize.com/register: a
// charcoal card lit from the top, pill buttons, and Google as the one
// obvious next click. It is a size larger than that card, because here it
// stands alone in the middle of the page. Frontegg renders it, so everything
// here goes through its theme options.
// materialize.com asks for weight 500 on these links but only ships Inter 400
// and 600, so they render at 400 there. The console has Inter 500, so 400 is
// what matches on screen.
const authBoxLinkStyle: React.CSSProperties = {
  fontWeight: 400,
};
// The links we render ourselves take this class. Its colours are in the style
// sheet that goes out with the logo, see `renderAuthBoxLogo`, because an
// inline style cannot say what a link looks like under the pointer.
const AUTH_LINK_CLASS = "mz-auth-link";
// Frontegg's own links (forgot password, back to sign-in) get the same states
// through its theme.
const authLinkHover = {
  color: AUTH_COLORS.purple100,
  textDecoration: "underline",
  textUnderlineOffset: "3px",
};

// What every button on the card does under the pointer, when pressed and when
// it has the keyboard's focus. Colours change over a moment, not at once.
const AUTH_BUTTON_TRANSITION =
  "background-color 0.15s ease, border-color 0.15s ease, box-shadow 0.15s ease, filter 0.15s ease, transform 0.1s ease";
const authFocusRing = `0 0 0 3px color-mix(in srgb, ${AUTH_COLORS.purple200} 40%, transparent)`;
const authButtonPressed = { transform: "scale(0.985)" };
// A button with the focus. Frontegg outlines it in white, and fills one that
// got the focus from the keyboard with its own primary colour, so both are
// set back: `background` is the button's own fill. The ring is only for focus
// from the keyboard, not for a button that was just clicked. `shadow` is any
// shadow the button has of its own, kept under the ring.
const authButtonFocus = (background: string, shadow?: string) => ({
  outline: "none",
  background,
  "&:focus-visible": {
    borderColor: AUTH_COLORS.purple200,
    boxShadow: shadow ? `${authFocusRing}, ${shadow}` : authFocusRing,
  },
});

// Frontegg wraps button labels in a span that takes the body font, so the
// display face has to be set on the span as well.
const authButtonLabelFont = { "& span": { fontFamily: AUTH_FONTS.display } };

const authPillButtonBase = {
  ...authButtonLabelFont,
  width: "100%",
  height: "52px",
  padding: "0 16px",
  alignItems: "center",
  border: `1px solid ${AUTH_COLORS.line}`,
  borderRadius: "999px",
  background: AUTH_COLORS.buttonBackground,
  color: AUTH_COLORS.white,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  fontWeight: 500,
  lineHeight: "24px",
  boxShadow: "none",
  transition: AUTH_BUTTON_TRANSITION,
};

// The charcoal buttons lift a shade under the pointer and sink a shade when
// pressed.
const authSocialButtonStyle = {
  base: authPillButtonBase,
  hover: {
    background: AUTH_COLORS.buttonBackgroundHover,
    borderColor: AUTH_COLORS.lineHover,
  },
  active: {
    ...authButtonPressed,
    background: AUTH_COLORS.buttonBackgroundPressed,
    borderColor: AUTH_COLORS.line,
  },
  focus: authButtonFocus(AUTH_COLORS.buttonBackground),
};

// White text stays above 4.5:1 across the whole gradient.
const authGoogleButtonFill = `linear-gradient(180deg, ${AUTH_COLORS.purple400}, color-mix(in oklch, ${AUTH_COLORS.purple400} 55%, ${AUTH_COLORS.purple500})) border-box`;
const authGoogleButtonGlow = "0 8px 28px -8px rgba(124, 82, 255, 0.6)";
const authGoogleButtonStyle = {
  base: {
    ...authPillButtonBase,
    borderColor: "transparent",
    background: authGoogleButtonFill,
    boxShadow: authGoogleButtonGlow,
  },
  // A gradient cannot change over a moment, so the fill stays and the button
  // is drawn brighter, with more of its glow.
  hover: {
    borderColor: "transparent",
    background: authGoogleButtonFill,
    filter: "brightness(1.12)",
    boxShadow: "0 12px 36px -8px rgba(124, 82, 255, 0.8)",
  },
  active: {
    ...authButtonPressed,
    borderColor: "transparent",
    background: authGoogleButtonFill,
    filter: "brightness(0.94)",
    boxShadow: "0 4px 18px -8px rgba(124, 82, 255, 0.6)",
  },
  focus: authButtonFocus(authGoogleButtonFill, authGoogleButtonGlow),
};

const authSubmitButtonBase = {
  ...authButtonLabelFont,
  height: "52px",
  border: `1px solid ${AUTH_COLORS.line}`,
  borderRadius: "999px",
  background: "transparent",
  color: AUTH_COLORS.white,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  fontWeight: 500,
  lineHeight: "24px",
  boxShadow: "none",
  transition: AUTH_BUTTON_TRANSITION,
};

const authSocialColumnStyle = {
  display: "flex",
  flexDirection: "column" as const,
  gap: "12px",
  width: "100%",
};

// A white chip keeps Google's multicolour mark legible on the purple button.
const renderAuthGoogleIcon = () => (
  <span
    style={{
      display: "grid",
      placeItems: "center",
      width: "24px",
      height: "24px",
      borderRadius: "50%",
      background: colors.white,
    }}
  >
    <svg width="14" height="14" viewBox="0 0 18 18" aria-hidden="true">
      <path
        fill="#4285F4"
        d="M17.64 9.2c0-.637-.057-1.251-.164-1.84H9v3.481h4.844a4.14 4.14 0 0 1-1.796 2.716v2.259h2.908c1.702-1.567 2.684-3.875 2.684-6.615z"
      />
      <path
        fill="#34A853"
        d="M9 18c2.43 0 4.467-.806 5.956-2.18l-2.908-2.259c-.806.54-1.837.86-3.048.86-2.344 0-4.328-1.584-5.036-3.711H.957v2.332A8.997 8.997 0 0 0 9 18z"
      />
      <path
        fill="#FBBC05"
        d="M3.964 10.71A5.41 5.41 0 0 1 3.682 9c0-.593.102-1.17.282-1.71V4.958H.957A8.996 8.996 0 0 0 0 9c0 1.452.348 2.827.957 4.042l3.007-2.332z"
      />
      <path
        fill="#EA4335"
        d="M9 3.58c1.321 0 2.508.454 3.44 1.345l2.582-2.58C13.463.891 11.426 0 9 0A8.997 8.997 0 0 0 .957 4.958L3.964 7.29C4.672 5.163 6.656 3.58 9 3.58z"
      />
    </svg>
  </span>
);

// Frontegg's own GitHub and Microsoft icons sit in a wrapper taller than the
// icon, which pushes them off the text's centre line. Block-level icons of our
// own stay centred.
const authSocialIconStyle: React.CSSProperties = {
  display: "block",
  width: "18px",
  height: "18px",
};

const renderAuthGithubIcon = () => (
  <svg style={authSocialIconStyle} viewBox="0 0 16 16" aria-hidden="true">
    <path
      fill={colors.white}
      d="M8 0C3.58 0 0 3.58 0 8c0 3.54 2.29 6.53 5.47 7.59.4.07.55-.17.55-.38 0-.19-.01-.82-.01-1.49-2.01.37-2.53-.49-2.69-.94-.09-.23-.48-.94-.82-1.13-.28-.15-.68-.52-.01-.53.63-.01 1.08.58 1.23.82.72 1.21 1.87.87 2.33.66.07-.52.28-.87.51-1.07-1.78-.2-3.64-.89-3.64-3.95 0-.87.31-1.59.82-2.15-.08-.2-.36-1.02.08-2.12 0 0 .67-.21 2.2.82.64-.18 1.32-.27 2-.27.68 0 1.36.09 2 .27 1.53-1.04 2.2-.82 2.2-.82.44 1.1.16 1.92.08 2.12.51.56.82 1.27.82 2.15 0 3.07-1.87 3.75-3.65 3.95.29.25.54.73.54 1.48 0 1.07-.01 1.93-.01 2.2 0 .21.15.46.55.38A8.013 8.013 0 0 0 16 8c0-4.42-3.58-8-8-8z"
    />
  </svg>
);

const renderAuthMicrosoftIcon = () => (
  <svg style={authSocialIconStyle} viewBox="0 0 21 21" aria-hidden="true">
    <rect x="1" y="1" width="9" height="9" fill="#F25022" />
    <rect x="11" y="1" width="9" height="9" fill="#7FBA00" />
    <rect x="1" y="11" width="9" height="9" fill="#00A4EF" />
    <rect x="11" y="11" width="9" height="9" fill="#FFB900" />
  </svg>
);

const renderAuthSocialDivider = () => {
  const line = (
    <span
      style={{ flex: 1, height: "1px", background: AUTH_COLORS.hairline }}
    />
  );
  return (
    <div
      style={{
        display: "flex",
        alignItems: "center",
        gap: "14px",
        // 24px under the last button and 20px above the label, as on the
        // register card, with the top margin collapsing into Frontegg's own.
        margin: "24px 0 20px",
        fontFamily: AUTH_FONTS.body,
        fontSize: "13px",
        lineHeight: "19.5px",
        color: AUTH_COLORS.textSubtle,
        whiteSpace: "nowrap",
      }}
    >
      {line}
      or use your work email
      {line}
    </div>
  );
};

// The logo, centred over the box at the top of its slot. With it goes the
// style sheet for the links on the card, and on the sign-in page its
// background, because Frontegg gives a page no other place to draw: what is
// passed in is fixed to the window, so it does not move the logo.
const renderAuthBoxLogo = (backdrop?: React.ReactNode) => (
  <div className="mz-auth-box-logo">
    <style>{`
      .mz-auth-box-logo { display: flex; justify-content: center; align-items: flex-start; width: 100%; height: 100%; }
      .mz-auth-box-logo img { display: block; height: 26px; }
      .${AUTH_LINK_CLASS} { color: ${AUTH_COLORS.purple200}; text-decoration: none; border-radius: 3px; transition: color 0.15s ease; }
      .${AUTH_LINK_CLASS}:hover { color: ${AUTH_COLORS.purple100}; text-decoration: underline; text-underline-offset: 3px; }
      .${AUTH_LINK_CLASS}:focus-visible { outline: 2px solid ${AUTH_COLORS.purple200}; outline-offset: 2px; }
    `}</style>
    <img src={materializeLogo} alt="Materialize" />
    {backdrop}
  </div>
);

const buildFronteggTheme: ({
  requiresExternalRegistration,
}: {
  requiresExternalRegistration: boolean;
}) => FronteggThemeOptions = ({ requiresExternalRegistration }) => ({
  loginBox: {
    // Frontegg's dark theme is the base, so text on its other pages (reset
    // password, MFA, activation) stays readable on the charcoal card.
    themeName: "dark",
    // What Frontegg draws in its error colour on the card: the message under
    // a wrong field, and its error notes. The console's red stays as it is
    // everywhere else.
    palette: { error: { main: AUTH_COLORS.error } },
    // The message under a wrong field, a size up from Frontegg's and with a
    // little more room over it. Frontegg sets its size again for an error,
    // from the form around it, so these need !important to win.
    components: {
      MuiFormHelperText: {
        styleOverrides: {
          root: {
            "&.Mui-error": {
              marginTop: "7px !important",
              fontSize: "13px !important",
              lineHeight: "18px !important",
            },
          },
        },
      },
    },
    typographyStyleOptions: {
      fontFamily: AUTH_FONTS.body,
      ...AUTH_TEXT_RENDERING,
    },
    // Frontegg's theme has no option to drop its "Powered by" badge, only to
    // place and colour it, so it is moved out of the card and made invisible.
    poweredByPlacement: "page",
    poweredByColor: "transparent",
    // The card's foot: a full-width strip under a hairline, like the register
    // card's "Already have an account?" row.
    boxFooter: () => (
      <div
        style={{
          margin: "24px -36px -36px",
          padding: "18px 36px",
          borderTop: `1px solid ${AUTH_COLORS.hairline}`,
          textAlign: "center",
          color: AUTH_COLORS.textFoot,
          fontFamily: AUTH_FONTS.body,
          fontSize: "14px",
          lineHeight: "21px",
        }}
      >
        Need help?{" "}
        <a
          target="_blank"
          rel="noreferrer"
          href={SUPPORT_URL}
          className={AUTH_LINK_CLASS}
          style={authBoxLinkStyle}
        >
          Contact support
        </a>
        .
      </div>
    ),
    boxStyle: {
      // The card's fill sits inside a 1px border that is brightest along the
      // top and fades down the sides.
      background: [
        "radial-gradient(90% 45% at 50% 0%, rgba(160, 130, 255, 0.12), transparent 70%) padding-box",
        "radial-gradient(120% 60% at 50% 0%, rgba(255, 255, 255, 0.05), transparent 60%) padding-box",
        "linear-gradient(180deg, #18181C, #111113) padding-box",
        "linear-gradient(180deg, rgba(255, 255, 255, 0.22), rgba(255, 255, 255, 0.06) 45%, rgba(255, 255, 255, 0.04)) border-box",
      ].join(", "),
      ...AUTH_TEXT_RENDERING,
      boxSizing: "border-box",
      // Frontegg sets its own width, padding and margins on the box, so
      // these need !important to win.
      width: "468px !important",
      maxWidth: "100%",
      padding: "36px !important",
      // Frontegg puts the box 32px under the logo's slot, which is 50px
      // tall with 32px under it. This brings the box up close under the
      // logo. Frontegg centres the logo and the box in the window.
      marginTop: "-14px !important",
      border: "1px solid transparent",
      borderRadius: "18px",
      boxShadow: "0 30px 60px -30px rgba(0, 0, 0, 0.7)",
      // A dashed ghost frame around the solid card.
      outline: "1px dashed rgba(255, 255, 255, 0.12)",
      outlineOffset: "10px",
    },
    boxTitleStyle: {
      backgroundImage: "linear-gradient(180deg, #FFFFFF 20%, #A9A9B3 100%)",
      WebkitBackgroundClip: "text",
      backgroundClip: "text",
      color: "transparent",
      fontFamily: AUTH_FONTS.display,
      fontSize: "34px !important",
      fontWeight: 400,
      lineHeight: 1.15,
      letterSpacing: "-0.03em",
      margin: "0 0 8px !important",
    },
    boxMessageStyle: {
      color: AUTH_COLORS.textMuted,
      fontSize: "15px",
      lineHeight: 1.5,
    },
    inputTheme: {
      label: {
        // The label keeps its colour when the field is wrong: the field's
        // edge and the message under it say so.
        color: `${AUTH_COLORS.textSubtle} !important`,
        "& span": { color: `${AUTH_COLORS.textSubtle} !important` },
        fontFamily: AUTH_FONTS.mono,
        fontSize: "12px",
        fontWeight: 400,
        lineHeight: "18px",
        letterSpacing: "0.1em",
        textTransform: "uppercase",
        marginBottom: "0",
      },
      base: {
        height: "50px",
        "& input": { padding: "0 14px", borderRadius: "10px" },
        // A browser paints a filled-in field in its own pale colour. This
        // keeps the field dark and its text light.
        "& input:-webkit-autofill": {
          WebkitBoxShadow: `0 0 0 100px ${AUTH_COLORS.inputBackground} inset`,
          WebkitTextFillColor: AUTH_COLORS.text,
          caretColor: AUTH_COLORS.text,
        },
        transition: "border-color 0.15s ease, box-shadow 0.15s ease",
        backgroundColor: AUTH_COLORS.inputBackground,
        border: `1px solid ${AUTH_COLORS.line}`,
        borderRadius: "10px",
        color: AUTH_COLORS.text,
        fontFamily: AUTH_FONTS.body,
        fontSize: "16px",
        placeholderColor: AUTH_COLORS.placeholder,
      },
      hover: {
        borderColor: AUTH_COLORS.lineHover,
      },
      focus: {
        borderColor: AUTH_COLORS.purple200,
        boxShadow: `0 0 0 3px color-mix(in srgb, ${AUTH_COLORS.purple200} 18%, transparent)`,
      },
      // A wrong value: a soft coral edge and ring in place of the lavender
      // ones. Frontegg's own red is far brighter than anything else here.
      error: {
        borderColor: `${AUTH_COLORS.error} !important`,
        boxShadow: `0 0 0 3px color-mix(in srgb, ${AUTH_COLORS.error} 16%, transparent)`,
      },
    },
    // With a social button above it, the email button is the secondary
    // action, so it is an outlined pill.
    submitButtonTheme: {
      base: authSubmitButtonBase,
      // The outline fills in a little under the pointer.
      hover: {
        background: AUTH_COLORS.submitHover,
        borderColor: AUTH_COLORS.submitLineHover,
        boxShadow: "none",
      },
      active: {
        ...authButtonPressed,
        background: AUTH_COLORS.submitPressed,
        borderColor: AUTH_COLORS.line,
      },
      focus: authButtonFocus("transparent"),
      // While the form is being sent the button is disabled. Frontegg drops
      // the base style from a disabled button, so it is given again here,
      // fainter: the button keeps its shape.
      disabled: {
        ...authSubmitButtonBase,
        borderColor: AUTH_COLORS.hairline,
        color: AUTH_COLORS.textFaint,
      },
    },
    linkButtonTheme: {
      base: {
        color: AUTH_COLORS.purple200,
        transition: "color 0.15s ease",
      },
      hover: { ...authLinkHover, background: "transparent" },
    },
    forgotPasswordButton: {
      color: AUTH_COLORS.purple200,
      transition: "color 0.15s ease",
      "&:hover": authLinkHover,
    },
    backToLoginStyle: {
      color: AUTH_COLORS.purple200,
      transition: "color 0.15s ease",
      "&:hover": authLinkHover,
    },
    // Social sign-in comes first, Google on top, one button per row.
    socialLogins: {
      containerStyle: authSocialColumnStyle,
      buttonStyle: authSocialButtonStyle,
      googleButtonStyle: authGoogleButtonStyle,
      googleIcon: renderAuthGoogleIcon,
      githubIcon: renderAuthGithubIcon,
      microsoftIcon: renderAuthMicrosoftIcon,
      divider: renderAuthSocialDivider,
      socialLoginsLayout: {
        mode: "stack",
        placement: "top",
        mainButton: "google",
        mainButtonStyle: authGoogleButtonStyle,
        showStackedButtonsWithText: true,
        stackedContainerStyle: authSocialColumnStyle,
        stackedButtonsStyle: authSocialButtonStyle,
      },
    },
    login: {
      // The form alone, centred, like every other auth page. Its background
      // is the one page where things move, so the page draws its own over
      // Frontegg's.
      logo: {
        image: () => renderAuthBoxLogo(<AuthSignInBackdrop />),
        placement: "page",
      },
      // One component for every stack, so the line under the title is styled
      // the same everywhere. Production sends people to the marketing site's
      // sign-up page. Other stacks use Frontegg's own sign-up form.
      signupMessage: (props?: { goToSignup?: () => void }) => (
        <p
          style={{
            margin: 0,
            textAlign: "center",
            color: AUTH_COLORS.textMuted,
            fontFamily: AUTH_FONTS.body,
            fontSize: "14px",
            lineHeight: "21px",
          }}
        >
          Don&apos;t have an account?{" "}
          {requiresExternalRegistration ? (
            <a
              href="https://materialize.com/register"
              className={AUTH_LINK_CLASS}
              style={authBoxLinkStyle}
            >
              Sign up
            </a>
          ) : (
            <a
              href="/account/sign-up"
              onClick={(event) => {
                if (!props?.goToSignup) return;
                event.preventDefault();
                props.goToSignup();
              }}
              className={AUTH_LINK_CLASS}
              style={authBoxLinkStyle}
            >
              Sign up
            </a>
          )}
          .
        </p>
      ),
    },
    signup: {
      // This is a bit of a hack to redirect to the external registration form
      // when Frontegg tries to render the stock registration form. It's not a
      // big deal, though, since the only way the user could trigger this is
      // by directly navigating to /account/sign-up, which shouldn't be linked
      // to from anywhere.
      loginMessage: requiresExternalRegistration
        ? () => {
            window.location.href = "https://materialize.com/register";
          }
        : undefined,
      hideSignUpForm: requiresExternalRegistration,
    },
    // The logo above the box, on every auth page but sign-in.
    logo: { image: () => renderAuthBoxLogo(), placement: "page" },
  },
});

export const buildReactSelectFilterStyles = <
  Option = unknown,
  IsMulti extends boolean = boolean,
  Group extends GroupBase<Option> = GroupBase<Option>,
>(
  {
    colors: themeColors,
    shadows,
  }: {
    colors: ThemeColors;
    shadows: ThemeShadows;
  },
  overrides: StylesConfig<Option, IsMulti, Group> = {},
): StylesConfig<Option, IsMulti, Group> => {
  return mergeStyles(
    {
      menu: (base) => ({
        ...base,
        position: "absolute",
        marginTop: "2px",
        minWidth: "240px",
        width: "fit-content",
        background: themeColors.background.primary,
        border: "1px solid",
        borderColor: themeColors.border.primary,
        shadow: shadows.level2,
        borderRadius: "8px",
        overflow: "hidden",
        zIndex: SELECT_MENU_Z_INDEX,
      }),
      control: (base, state) => ({
        ...base,
        cursor: "pointer",
        fontSize: "14px",
        lineHeight: "16px",
        minHeight: "32px",
        padding: "0px",
        borderRadius: "8px",
        overflow: "hidden",
        borderWidth: "0",
        background: state.isFocused
          ? themeColors.background.secondary
          : themeColors.background.primary,
        "&:hover": {
          // disable the default hover style
        },
        '&[aria-disabled="true"]': {
          opacity: 0.4,
          cursor: "not-allowed",
        },
      }),
      dropdownIndicator: (base) => ({
        ...base,
        color: themeColors.foreground.secondary,
      }),
      groupHeading: (base) => ({
        ...base,
        color: themeColors.foreground.tertiary,
        fontSize: "14px",
        fontWeight: "500",
        lineHeight: "16px",
        overflow: "hidden",
        padding: "0px 8px",
        marginBottom: "8px",
        textTransform: "none",
      }),
      option: (base) => ({
        ...base,
        userSelect: "none",
        cursor: "pointer",
      }),
      input: (base) => ({
        ...base,
        color: themeColors.foreground.primary,
      }),
      indicatorSeparator: (base) => ({
        ...base,
        display: "none",
      }),
      valueContainer: (base) => ({
        ...base,
        paddingRight: "2px",
      }),
      singleValue: (base) => ({
        ...base,
        padding: 0,
        color: themeColors.foreground.primary,
      }),
    },
    overrides,
  );
};

export const getFronteggTheme = ({
  requiresExternalRegistration,
}: {
  requiresExternalRegistration: boolean;
}): FronteggThemeOptions => ({
  ...buildFronteggTheme({ requiresExternalRegistration }),
  palette: {
    error: {
      main: colors.red[500],
    },
    primary: {
      main: colors.purple[600],
      light: colors.purple[200],
      active: colors.purple[800],
      hover: colors.purple[800],
    },
    background: {
      default: colors.white,
    },
  },
});
