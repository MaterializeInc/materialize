// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Box,
  Center,
  chakra,
  Flex,
  type LinkProps,
  Text,
} from "@chakra-ui/react";
import React from "react";

import TextLink from "~/components/TextLink";
import { REGISTER_URL, SUPPORT_URL } from "~/externalUrls";
import { SIGN_UP_PATH } from "~/fronteggRoutes";
import materializeLogo from "~/img/materialize-logo-white.svg";
import { GithubLogoIcon } from "~/svg/GithubLogoIcon";
import { GoogleLogoIcon } from "~/svg/GoogleLogoIcon";
import { MsftLogoIcon } from "~/svg/MsftLogoIcon";
import { AUTH_COLORS, AUTH_FONTS, AUTH_LINK_STYLE } from "~/theme/authPage";

// The pieces of the auth pages that the console renders itself, in the slots
// of Frontegg's login box. They take their colours from `AUTH_COLORS`, not the
// console's theme, so they look the same in both console colour modes.

// materialize.com asks for weight 500 on these links but only ships Inter 400
// and 600, so they render at 400 there. The console has Inter 500, so 400 is
// what matches on screen.
export const AuthLink = (props: LinkProps) => (
  <TextLink
    {...AUTH_LINK_STYLE.base}
    fontWeight="400"
    borderRadius="3px"
    _hover={AUTH_LINK_STYLE.hover}
    _focusVisible={{
      outline: `2px solid ${AUTH_COLORS.purple200}`,
      outlineOffset: "2px",
      boxShadow: "none",
    }}
    {...props}
  />
);

// The small centred lines of text on the card: its foot, and the line under
// the sign-in title.
const authNoteProps = {
  textAlign: "center",
  fontFamily: AUTH_FONTS.body,
  fontSize: "14px",
  lineHeight: "21px",
} as const;

/**
 * The logo, centred over the box at the top of its slot. Its children are the
 * page's background, because Frontegg gives a page no other place to draw.
 * The background is fixed to the window, so it does not move the logo. It
 * relies on nothing between the logo and the page creating a stacking
 * context; check the auth pages after a Frontegg upgrade.
 */
export const AuthBoxLogo = ({ children }: React.PropsWithChildren) => (
  <Flex
    justifyContent="center"
    alignItems="flex-start"
    width="100%"
    height="100%"
  >
    <chakra.img
      src={materializeLogo}
      alt="Materialize"
      display="block"
      height="26px"
      // In forced colours the page is the system's canvas. On a light one
      // the white logo is turned dark.
      sx={{
        "@media (forced-colors: active) and (prefers-color-scheme: light)": {
          filter: "invert(1)",
        },
      }}
    />
    {children}
  </Flex>
);

/** A white chip keeps Google's multicolour mark legible on the purple button. */
export const AuthGoogleIcon = () => (
  <Center boxSize="24px" borderRadius="full" background={AUTH_COLORS.white}>
    <GoogleLogoIcon boxSize="14px" />
  </Center>
);

// Frontegg's own GitHub and Microsoft icons sit in a wrapper taller than the
// icon, which pushes them off the text's centre line. Block-level icons of our
// own stay centred.
export const AuthGithubIcon = () => (
  <GithubLogoIcon display="block" boxSize="18px" />
);

export const AuthMicrosoftIcon = () => (
  <MsftLogoIcon display="block" boxSize="18px" />
);

export const AuthSocialDivider = () => {
  const line = <Box flex="1" height="1px" background={AUTH_COLORS.hairline} />;
  return (
    <Flex
      alignItems="center"
      gap="14px"
      // 24px under the last button and 20px above the label, as on the
      // register card, with the top margin collapsing into Frontegg's own.
      margin="24px 0 20px"
      fontFamily={AUTH_FONTS.body}
      fontSize="13px"
      lineHeight="19.5px"
      color={AUTH_COLORS.textSubtle}
      whiteSpace="nowrap"
    >
      {line}
      or use your work email
      {line}
    </Flex>
  );
};

/**
 * The card's foot: a full-width strip under a hairline, like the register
 * card's "Already have an account?" row.
 */
export const AuthBoxFooter = () => (
  <Box
    {...authNoteProps}
    margin="24px -36px -36px"
    padding="18px 36px"
    borderTop={`1px solid ${AUTH_COLORS.hairline}`}
    color={AUTH_COLORS.textFoot}
  >
    Need help?{" "}
    <AuthLink target="_blank" rel="noreferrer" href={SUPPORT_URL}>
      Contact support
    </AuthLink>
    .
  </Box>
);

export interface AuthSignupMessageProps {
  /** Production sends people to the marketing site's sign-up page. */
  requiresExternalRegistration: boolean;
  /** Opens Frontegg's own sign-up form, which other stacks use. */
  goToSignup?: () => void;
}

/** The line under the sign-in title, styled the same on every stack. */
export const AuthSignupMessage = ({
  requiresExternalRegistration,
  goToSignup,
}: AuthSignupMessageProps) => (
  <Text {...authNoteProps} margin="0" color={AUTH_COLORS.textMuted}>
    Don&apos;t have an account?{" "}
    <AuthLink
      href={requiresExternalRegistration ? REGISTER_URL : SIGN_UP_PATH}
      onClick={(event) => {
        if (requiresExternalRegistration || !goToSignup) return;
        event.preventDefault();
        goToSignup();
      }}
    >
      Sign up
    </AuthLink>
    .
  </Text>
);
