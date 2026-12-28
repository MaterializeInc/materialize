// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import React from "react";

import { AuthPageBackdrop } from "~/components/AuthPageBackdrop";
import {
  AuthBoxFooter,
  AuthBoxLogo,
  AuthGithubIcon,
  AuthGoogleIcon,
  AuthMicrosoftIcon,
  AuthSignupMessage,
  AuthSocialDivider,
} from "~/components/authPageComponents";
import { type FronteggThemeOptions } from "~/external-library-wrappers/frontegg";
import { REGISTER_URL } from "~/externalUrls";
import dmFontsStylesheetUrl from "~/font/dm-fonts.css?url";
import {
  AUTH_COLORS,
  AUTH_FONTS,
  AUTH_LINK_STYLE,
  AUTH_SURFACE_IMAGE,
  AUTH_TEXT_RENDERING,
} from "~/theme/authPage";
import colors from "~/theme/colors";

// What Frontegg draws behind every auth page: the plain page colour. The
// drawn background (a globe rising from the bottom of the window) goes over
// it, see `AuthPageBackdrop`. It is not passed to Frontegg here because
// Frontegg's options are built for every console user, signed in or not, and
// the drawn background is large.
export const fronteggAuthPageBackground = AUTH_SURFACE_IMAGE;
// The auth box follows the sign-up card on materialize.com/register: a
// charcoal card lit from the top, pill buttons, and Google as the one
// obvious next click. It is a size larger than that card, because here it
// stands alone in the middle of the page. Frontegg renders it, so everything
// here goes through its theme options.
// What every button on the card does under the pointer, when pressed and when
// it has the keyboard's focus. Colours change over a moment, not at once.
const AUTH_BUTTON_TRANSITION =
  "background-color 0.15s ease, border-color 0.15s ease, box-shadow 0.15s ease, filter 0.15s ease, transform 0.1s ease";
// A 3px ring around a button or a field, in a share of `color`.
const authRing = (color: string, percent: number) =>
  `0 0 0 3px color-mix(in srgb, ${color} ${percent}%, transparent)`;
const authFocusRing = authRing(AUTH_COLORS.purple200, 40);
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
  // In forced colours the browser drops the ring (a shadow), so the focus is
  // an outline in the system's highlight colour instead.
  "@media (forced-colors: active)": {
    "&:focus-visible": { outline: "2px solid Highlight", outlineOffset: "2px" },
  },
});

// Frontegg wraps button labels in a span that takes the body font, so the
// display face has to be set on the span as well.
const authButtonLabelFont = { "& span": { fontFamily: AUTH_FONTS.display } };

// What the social buttons and the email button share: a pill with a hairline
// edge.
const authButtonBase = {
  ...authButtonLabelFont,
  height: "52px",
  border: `1px solid ${AUTH_COLORS.line}`,
  borderRadius: "999px",
  color: AUTH_COLORS.white,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  // materialize.com asks for 500 here, but only ships the face at 400, which
  // is what both sites show.
  fontWeight: 400,
  lineHeight: "24px",
  boxShadow: "none",
  transition: AUTH_BUTTON_TRANSITION,
};

const authPillButtonBase = {
  ...authButtonBase,
  width: "100%",
  padding: "0 16px",
  alignItems: "center",
  background: AUTH_COLORS.buttonBackground,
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

// The Google button's fill: purple400 at the top, darkening towards purple500
// at the foot by `foot`, the share of purple400 left there. White text is
// 4.7:1 on purple400, so no fill may be lighter than it anywhere.
const authGoogleFill = (foot: number) =>
  `linear-gradient(180deg, ${AUTH_COLORS.purple400}, color-mix(in oklch, ${AUTH_COLORS.purple400} ${foot}%, ${AUTH_COLORS.purple500})) border-box`;
const authGoogleButtonFill = authGoogleFill(55);
const authGoogleButtonGlow = `0 8px 28px -8px ${AUTH_COLORS.googleGlow}`;
const authGoogleButtonStyle = {
  base: {
    ...authPillButtonBase,
    borderColor: "transparent",
    background: authGoogleButtonFill,
    boxShadow: authGoogleButtonGlow,
  },
  // Under the pointer the fill lifts to purple400 all the way down, and the
  // glow grows. Nothing is lighter than purple400: brightening the whole
  // button would take the text under 4.5:1.
  hover: {
    borderColor: "transparent",
    background: authGoogleFill(100),
    boxShadow: `0 12px 36px -8px ${AUTH_COLORS.googleGlowHover}`,
  },
  active: {
    ...authButtonPressed,
    borderColor: "transparent",
    background: authGoogleButtonFill,
    filter: "brightness(0.94)",
    boxShadow: `0 4px 18px -8px ${AUTH_COLORS.googleGlow}`,
  },
  focus: authButtonFocus(authGoogleButtonFill, authGoogleButtonGlow),
};

const authSubmitButtonBase = {
  ...authButtonBase,
  background: "transparent",
};

const authSocialColumnStyle = {
  display: "flex",
  flexDirection: "column" as const,
  gap: "12px",
  width: "100%",
};

// The card's text rules, inside an alert. One class more than those rules, so
// it outranks them.
export const AUTH_ALERT_TEXT = ["subtitle2", "body1", "body1Bold"]
  .map((variant) => `& .MuiAlert-root .MuiTypography-${variant}`)
  .join(", ");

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
    palette: {
      error: { main: AUTH_COLORS.error, light: AUTH_COLORS.errorBackground },
    },
    // The message under a wrong field, a size up from Frontegg's and with a
    // little more room over it. Frontegg sets its size again for an error,
    // from the form around it; the doubled class outranks that.
    components: {
      MuiFormHelperText: {
        styleOverrides: {
          root: {
            "&&.Mui-error": {
              marginTop: "7px",
              fontSize: "13px",
              lineHeight: "18px",
            },
          },
        },
      },
    },
    typographyStyleOptions: {
      fontFamily: AUTH_FONTS.body,
      ...AUTH_TEXT_RENDERING,
    },
    // Frontegg loads a style sheet for the font family, by default from
    // Google Fonts by name, which fails for a stack of names. Ours has the
    // faces, so they are only fetched on the auth pages.
    externalAssets: { fontCdnUrl: dmFontsStylesheetUrl },
    // Frontegg's "Powered by" badge is not shown. The theme can only place
    // and colour it, so it stays under the card, where it was, and is hidden
    // there: not seen, not reached with Tab, and not read out. It keeps its
    // room, so the card and the background stay where they are.
    poweredByPlacement: "page",
    pageStyle: {
      "& a[aria-label='powered by frontegg']": { visibility: "hidden" },
    },
    boxFooter: AuthBoxFooter,
    boxStyle: {
      // The card's fill sits inside a 1px border that is brightest along the
      // top and fades down the sides.
      background: [
        `radial-gradient(90% 45% at 50% 0%, ${AUTH_COLORS.cardGlow}, transparent 70%) padding-box`,
        `radial-gradient(120% 60% at 50% 0%, ${AUTH_COLORS.cardSheen}, transparent 60%) padding-box`,
        `linear-gradient(180deg, ${AUTH_COLORS.cardTop}, ${AUTH_COLORS.cardBottom}) padding-box`,
        `linear-gradient(180deg, ${AUTH_COLORS.cardEdgeTop}, ${AUTH_COLORS.cardEdgeMiddle} 45%, ${AUTH_COLORS.cardEdgeFoot}) border-box`,
      ].join(", "),
      ...AUTH_TEXT_RENDERING,
      boxSizing: "border-box",
      // Frontegg sets its own width, padding and margins on the box. The
      // doubled class outranks them.
      "&&": {
        width: "468px",
        padding: "36px",
        // Frontegg puts the box 32px under the logo's slot, which is 50px
        // tall with 32px under it. This brings the box up close under the
        // logo. Frontegg centres the logo and the box in the window.
        marginTop: "-14px",
      },
      // The frame is drawn 10px outside the card, so a card as wide as the
      // window clips it. 16px of page stays on each side. A container
      // already narrower than that, as on sign-in, keeps its own width.
      maxWidth: "min(100%, calc(100vw - 32px))",
      border: "1px solid transparent",
      borderRadius: "18px",
      boxShadow: `0 30px 60px -30px ${AUTH_COLORS.cardShadow}`,
      // The line under the title of a failed page (reset password,
      // activation, invite, unlock). Frontegg sets its own grey on it, about
      // 4.4:1 on this card. Its palette, typography and per-page message
      // styles don't reach that line, so it is set from the card.
      "& .MuiTypography-subtitle2": { color: AUTH_COLORS.textMuted },
      // Frontegg's dark body text, as on the MFA "Don't ask again on this
      // device" option, is about 2:1 on this card.
      "& .MuiTypography-body1, & .MuiTypography-body1Bold": {
        color: AUTH_COLORS.textMuted,
      },
      // An alert keeps its own text colour. Frontegg's warning and info alerts
      // are light, as around the MFA recovery code, and the muted text does
      // not show on them.
      [AUTH_ALERT_TEXT]: { color: "inherit" },
      // Frontegg's own text colour on those two is about 2.5:1 and 3.2:1.
      "& .MuiAlert-standardWarning, & .MuiAlert-standardInfo": {
        color: AUTH_COLORS.cardTop,
      },
      // A dashed ghost frame around the solid card.
      outline: `1px dashed ${AUTH_COLORS.cardFrame}`,
      outlineOffset: "10px",
    },
    boxTitleStyle: {
      backgroundImage: `linear-gradient(180deg, ${AUTH_COLORS.white} 20%, ${AUTH_COLORS.titleFoot} 100%)`,
      WebkitBackgroundClip: "text",
      backgroundClip: "text",
      color: "transparent",
      fontFamily: AUTH_FONTS.display,
      fontWeight: 400,
      lineHeight: 1.15,
      letterSpacing: "-0.03em",
      "&&": { fontSize: "34px", margin: "0 0 8px" },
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
        "&&, && span": { color: AUTH_COLORS.textSubtle },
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
        boxShadow: authRing(AUTH_COLORS.purple200, 18),
      },
      // A wrong value: a soft coral edge and ring in place of the lavender
      // ones. Frontegg's own red is far brighter than anything else here.
      error: {
        "&&": { borderColor: AUTH_COLORS.error },
        boxShadow: authRing(AUTH_COLORS.error, 16),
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
      base: AUTH_LINK_STYLE.base,
      hover: { ...AUTH_LINK_STYLE.hover, background: "transparent" },
    },
    forgotPasswordButton: {
      ...AUTH_LINK_STYLE.base,
      "&:hover": AUTH_LINK_STYLE.hover,
    },
    backToLoginStyle: {
      ...AUTH_LINK_STYLE.base,
      "&:hover": AUTH_LINK_STYLE.hover,
    },
    // Social sign-in comes first, Google on top, one button per row.
    socialLogins: {
      containerStyle: authSocialColumnStyle,
      buttonStyle: authSocialButtonStyle,
      googleButtonStyle: authGoogleButtonStyle,
      googleIcon: AuthGoogleIcon,
      githubIcon: AuthGithubIcon,
      microsoftIcon: AuthMicrosoftIcon,
      divider: AuthSocialDivider,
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
      // is the one where something moves.
      logo: {
        image: () => (
          <AuthBoxLogo>
            <AuthPageBackdrop animated />
          </AuthBoxLogo>
        ),
        placement: "page",
      },
      signupMessage: (props?: { goToSignup?: () => void }) => (
        <AuthSignupMessage
          requiresExternalRegistration={requiresExternalRegistration}
          goToSignup={props?.goToSignup}
        />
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
            window.location.href = REGISTER_URL;
          }
        : undefined,
      hideSignUpForm: requiresExternalRegistration,
    },
    // The logo above the box and the page's background, on every auth page
    // but sign-in.
    logo: {
      image: () => (
        <AuthBoxLogo>
          <AuthPageBackdrop />
        </AuthBoxLogo>
      ),
      placement: "page",
    },
  },
});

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
