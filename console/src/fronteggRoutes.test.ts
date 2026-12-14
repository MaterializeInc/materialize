// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { describe, expect, it } from "vitest";

import {
  getLoginUrlForSignedOutVisitor,
  isFronteggAuthRoutePrefix,
} from "./fronteggRoutes";

// The auth routes in the Console's Frontegg store on staging (Frontegg
// 7.138.0).
const FRONTEGG_ROUTES = {
  authenticatedUrl: "/",
  loginUrl: "/account/login",
  stepUpUrl: "/account/step-up",
  logoutUrl: "/account/logout",
  activateUrl: "/account/activate",
  impersonationUrl: "/account/impersonate",
  acceptInvitationUrl: "/account/invitation/accept",
  forgetPasswordUrl: "/account/forget-password",
  resetPhoneNumberUrl: "/account/reset-phone-number",
  resetPasswordUrl: "/account/reset-password",
  socialLoginCallbackUrl: "/account/social/success",
  signUpUrl: "/account/sign-up",
  oidcRedirectUrl: "/account/oidc/callback",
  samlCallbackUrl: "/account/saml/callback",
  magicLinkCallbackUrl: "/account/login/magic-link",
  hostedLoginRedirectUrl: "/oauth/callback",
  openAppUrl: "/account/redirect",
  unlockAccountUrl: "/account/unlock",
  activateWithOTCUrl: "/account/activate/code",
  acceptInvitationWithOTCUrl: "/account/invitation/code",
  approvalFlowUrl: "/account/approval-flow",
  mfaMobileAuthenticator: "/account/mfa-mobile-authenticator",
};

const location = (pathname: string, search = "", hash = "") => ({
  pathname,
  search,
  hash,
});

describe("isFronteggAuthRoutePrefix", () => {
  it.each(["/a", "/acc", "/account", "/account/s", "/o"])(
    "matches %s, a prefix of an auth route",
    (pathname) => {
      expect(isFronteggAuthRoutePrefix(pathname, FRONTEGG_ROUTES)).toBe(true);
    },
  );

  it("matches auth routes themselves", () => {
    expect(isFronteggAuthRoutePrefix("/account/login", FRONTEGG_ROUTES)).toBe(
      true,
    );
    expect(isFronteggAuthRoutePrefix("/oauth/callback", FRONTEGG_ROUTES)).toBe(
      true,
    );
  });

  it.each([
    "/b",
    "/access",
    "/access/app-passwords",
    "/regions/aws-us-east-1/shell",
    "/support",
    "/account/login/extra",
  ])("doesn't match %s, a Console or other unknown path", (pathname) => {
    expect(isFronteggAuthRoutePrefix(pathname, FRONTEGG_ROUTES)).toBe(false);
  });

  it("doesn't match the root", () => {
    expect(isFronteggAuthRoutePrefix("/", FRONTEGG_ROUTES)).toBe(false);
  });

  it("ignores the routes the login box leaves out", () => {
    // Only a prefix of stepUpUrl, which the login box doesn't check.
    expect(isFronteggAuthRoutePrefix("/account/st", FRONTEGG_ROUTES)).toBe(
      false,
    );
    expect(
      isFronteggAuthRoutePrefix("/welcome", {
        signUpSuccessUrl: "/welcome",
        customLoginAuthenticatedUrl: "/welcome/custom",
      }),
    ).toBe(false);
  });

  it("uses the routes it's given", () => {
    expect(isFronteggAuthRoutePrefix("/s", { loginUrl: "/sign-in" })).toBe(
      true,
    );
    expect(isFronteggAuthRoutePrefix("/a", { loginUrl: "/sign-in" })).toBe(
      false,
    );
  });
});

describe("getLoginUrlForSignedOutVisitor", () => {
  it("passes the full path as redirectUrl", () => {
    expect(
      getLoginUrlForSignedOutVisitor(
        location(
          "/regions/aws-us-east-1/shell",
          "?cluster=quickstart",
          "#results",
        ),
        FRONTEGG_ROUTES,
      ),
    ).toBe(
      "/account/login?redirectUrl=%2Fregions%2Faws-us-east-1%2Fshell%3Fcluster%3Dquickstart%23results",
    );
  });

  it("passes unknown paths that aren't auth route prefixes", () => {
    expect(
      getLoginUrlForSignedOutVisitor(location("/b"), FRONTEGG_ROUTES),
    ).toBe("/account/login?redirectUrl=%2Fb");
  });

  it("leaves out redirectUrl for prefixes of auth routes", () => {
    expect(
      getLoginUrlForSignedOutVisitor(location("/a"), FRONTEGG_ROUTES),
    ).toBe("/account/login");
    expect(
      getLoginUrlForSignedOutVisitor(
        location("/acc", "?x=1", "#y"),
        FRONTEGG_ROUTES,
      ),
    ).toBe("/account/login");
  });

  it("leaves out redirectUrl for auth routes themselves", () => {
    expect(
      getLoginUrlForSignedOutVisitor(
        location("/account/login"),
        FRONTEGG_ROUTES,
      ),
    ).toBe("/account/login");
    expect(
      getLoginUrlForSignedOutVisitor(
        location("/oauth/callback"),
        FRONTEGG_ROUTES,
      ),
    ).toBe("/account/login");
  });
});
