// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ThemeProvider } from "@chakra-ui/react";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import React from "react";

import { REGISTER_URL } from "~/externalUrls";
import { SIGN_UP_PATH } from "~/fronteggRoutes";

import { getFronteggTheme } from "./fronteggTheme";
import { lightTheme } from "./index";

type SignupMessage = (props?: { goToSignup?: () => void }) => React.ReactNode;

const renderSignupMessage = (
  requiresExternalRegistration: boolean,
  goToSignup?: () => void,
) => {
  const signupMessage = getFronteggTheme({ requiresExternalRegistration })
    .loginBox?.login?.signupMessage as SignupMessage;
  render(
    <ThemeProvider theme={lightTheme}>
      {signupMessage({ goToSignup })}
    </ThemeProvider>,
  );
  return screen.getByRole("link", { name: "Sign up" });
};

describe("getFronteggTheme sign-up link", () => {
  it("sends production users to the marketing site's sign-up page", async () => {
    const goToSignup = vi.fn();
    const link = renderSignupMessage(true, goToSignup);

    expect(link).toHaveAttribute("href", REGISTER_URL);
    await userEvent.click(link);
    expect(goToSignup).not.toHaveBeenCalled();
  });

  it("opens Frontegg's own sign-up form on other stacks", async () => {
    const goToSignup = vi.fn();
    const link = renderSignupMessage(false, goToSignup);

    expect(link).toHaveAttribute("href", SIGN_UP_PATH);
    await userEvent.click(link);
    expect(goToSignup).toHaveBeenCalledOnce();
  });
});

describe("getFronteggTheme badge", () => {
  it("hides Frontegg's badge without moving the card", () => {
    const { loginBox } = getFronteggTheme({
      requiresExternalRegistration: true,
    });

    // Hidden, not removed: it is not seen, reached with Tab or read out, and
    // it keeps its room under the card.
    expect(loginBox?.poweredByPlacement).toBe("page");
    expect(loginBox?.pageStyle).toEqual({
      "& a[aria-label='powered by frontegg']": { visibility: "hidden" },
    });
  });
});

describe("getFronteggTheme palette", () => {
  // MUI parses every palette colour to build an alert's styles, and throws on
  // a format it does not know, which unmounts the auth box.
  const MUI_COLOR = /^(#[0-9a-f]{3,8}|(rgb|rgba|hsl|hsla|color)\(.+\))$/i;

  it("only uses colour formats that MUI can parse", () => {
    const theme = getFronteggTheme({ requiresExternalRegistration: true });
    const shades = [theme.palette, theme.loginBox?.palette].flatMap((palette) =>
      Object.values(palette ?? {}).flatMap((entry) =>
        typeof entry === "string" ? [entry] : Object.values(entry ?? {}),
      ),
    );

    expect(shades.length).toBeGreaterThan(0);
    for (const shade of shades) {
      expect(shade).toMatch(MUI_COLOR);
    }
  });
});
