// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

export const AUTH_ROUTES = {
  loginPath: "/account/login",
  logoutPath: "/account/logout",
};

/** Frontegg's own sign-up page, its default path. */
export const SIGN_UP_PATH = "/account/sign-up";

const AUTH_ROUTES_LIST = Object.values(AUTH_ROUTES);
export function getIsFronteggRoute(pathname: string) {
  return AUTH_ROUTES_LIST.includes(pathname);
}

// Where the login box finishes a social sign-in and keeps its PKCE verifier.
// These mirror Frontegg 7.138.0.
export const SOCIAL_LOGIN_SUCCESS_PATH = "/account/social/success";
export const CODE_VERIFIER_STORAGE_KEY = "FRONTEGG_CODE_VERIFIER";

/**
 * The login page URL for a signed-out visitor at `location`, with their path
 * as `redirectUrl` so sign-in returns them to it.
 */
export function getLoginUrlForSignedOutVisitor(
  location: Readonly<Pick<Location, "pathname" | "search" | "hash">>,
): string {
  const fullPath = location.pathname + location.search + location.hash;
  return `${AUTH_ROUTES.loginPath}?redirectUrl=${encodeURIComponent(fullPath)}`;
}
