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
import { type FronteggThemeOptions } from "~/external-library-wrappers/frontegg";
import { REGISTER_URL, SUPPORT_URL } from "~/externalUrls";
import materializeLogo from "~/img/materialize-logo-white.svg";
import { AUTH_COLORS, AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

// What Frontegg draws behind every auth page: the plain page colour. The
// drawn background (tiles and symbols either side of the auth box, and a
// globe rising from the bottom of the window) goes over it, see
// `AuthPageBackdrop`. It is not passed to Frontegg here because Frontegg's
// options are built for every console user, signed in or not, and the drawn
// background is large.
export const fronteggAuthPageBackground = `linear-gradient(${AUTH_COLORS.surface}, ${AUTH_COLORS.surface})`;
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
const authLinkBase = {
  color: AUTH_COLORS.purple200,
  transition: "color 0.15s ease",
};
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
  // In forced colours the browser drops the ring (a shadow), so the focus is
  // an outline in the system's highlight colour instead.
  "@media (forced-colors: active)": {
    "&:focus-visible": { outline: "2px solid Highlight", outlineOffset: "2px" },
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
  // materialize.com asks for 500 here, but only ships the face at 400, which
  // is what both sites show.
  fontWeight: 400,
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
  ...authButtonLabelFont,
  height: "52px",
  border: `1px solid ${AUTH_COLORS.line}`,
  borderRadius: "999px",
  background: "transparent",
  color: AUTH_COLORS.white,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  fontWeight: 400,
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
      background: AUTH_COLORS.white,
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
      fill={AUTH_COLORS.white}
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

// The logo, centred over the box at the top of its slot. With it go the
// style sheet for the links on the card and the page's background, because
// Frontegg gives a page no other place to draw. The background is fixed to
// the window, so it does not move the logo. It relies on nothing between the
// logo and the page creating a stacking context; check the auth pages after a
// Frontegg upgrade.
const renderAuthBoxLogo = (backdrop: React.ReactNode) => (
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

export const buildFronteggTheme: ({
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
    // Frontegg's "Powered by" badge is not shown. The theme can only place
    // and colour it, so it stays under the card, where it was, and is hidden
    // there: not seen, not reached with Tab, and not read out. It keeps its
    // room, so the card and the background stay where they are.
    poweredByPlacement: "page",
    pageStyle: {
      "& a[aria-label='powered by frontegg']": { visibility: "hidden" },
    },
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
        boxShadow: `0 0 0 3px color-mix(in srgb, ${AUTH_COLORS.purple200} 18%, transparent)`,
      },
      // A wrong value: a soft coral edge and ring in place of the lavender
      // ones. Frontegg's own red is far brighter than anything else here.
      error: {
        "&&": { borderColor: AUTH_COLORS.error },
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
      base: authLinkBase,
      hover: { ...authLinkHover, background: "transparent" },
    },
    forgotPasswordButton: { ...authLinkBase, "&:hover": authLinkHover },
    backToLoginStyle: { ...authLinkBase, "&:hover": authLinkHover },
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
      // is the one where something moves.
      logo: {
        image: () => renderAuthBoxLogo(<AuthPageBackdrop animated />),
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
          <a
            href={
              requiresExternalRegistration ? REGISTER_URL : "/account/sign-up"
            }
            onClick={(event) => {
              if (requiresExternalRegistration || !props?.goToSignup) return;
              event.preventDefault();
              props.goToSignup();
            }}
            className={AUTH_LINK_CLASS}
            style={authBoxLinkStyle}
          >
            Sign up
          </a>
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
            window.location.href = REGISTER_URL;
          }
        : undefined,
      hideSignUpForm: requiresExternalRegistration,
    },
    // The logo above the box and the page's background, on every auth page
    // but sign-in.
    logo: {
      image: () => renderAuthBoxLogo(<AuthPageBackdrop />),
      placement: "page",
    },
  },
});
