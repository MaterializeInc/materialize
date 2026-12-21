// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { type AuthPageRoutes } from "~/external-library-wrappers/frontegg";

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

/**
 * Routes that Frontegg's login box leaves out when it decides whether a
 * post-sign-in redirect is to one of its own pages.
 *
 * This mirrors the login box's `onRedirectTo` as of Frontegg 7.138.0. That
 * code isn't in any npm package: `@frontegg/js` loads it at runtime from
 * `assets.frontegg.com/admin-box/<version>/login-box/`. Re-check this list
 * and `isFronteggAuthRoutePrefix` when upgrading Frontegg.
 */
const ROUTES_SKIPPED_BY_LOGIN_BOX: ReadonlySet<string> = new Set([
  "authenticatedUrl",
  "signUpSuccessUrl",
  "customLoginAuthenticatedUrl",
  "stepUpUrl",
]);

// Where the login box finishes a social sign-in and keeps its PKCE verifier.
// These mirror Frontegg 7.138.0 too.
export const SOCIAL_LOGIN_SUCCESS_PATH = "/account/social/success";
export const CODE_VERIFIER_STORAGE_KEY = "FRONTEGG_CODE_VERIFIER";

/**
 * True when Frontegg's login box would treat `pathname` as one of its own
 * pages after sign-in.
 *
 * After sign-in, the login box checks whether any of its auth routes
 * `startsWith` the `redirectUrl`. On a match it calls `history.pushState`
 * itself instead of our redirect handler, so React Router never sees the
 * navigation and the page renders empty. Because it matches prefixes, paths
 * like `/a` (a prefix of `/account/login`) are affected too (CNS-240).
 *
 * The login box compares the whole `redirectUrl`, query and hash included.
 * Checking only the pathname matches a superset of those cases. None of the
 * Console's routes is a prefix of an auth route, so this only matches paths
 * that have no Console page.
 */
export function isFronteggAuthRoutePrefix(
  pathname: string,
  fronteggRoutes: Readonly<Partial<AuthPageRoutes>>,
): boolean {
  // The login box never treats the root as one of its pages.
  if (pathname === "/") {
    return false;
  }
  return Object.entries(fronteggRoutes).some(
    ([name, route]) =>
      !ROUTES_SKIPPED_BY_LOGIN_BOX.has(name) &&
      typeof route === "string" &&
      route.startsWith(pathname),
  );
}

/**
 * The login page URL for a signed-out visitor at `location`.
 *
 * It passes the visitor's path as `redirectUrl` so sign-in returns them to
 * it, unless Frontegg's login box would mishandle that path (see
 * `isFronteggAuthRoutePrefix`). Without `redirectUrl`, sign-in falls back to
 * Frontegg's `authenticatedUrl` (`/`), where `RedirectToHome` takes over.
 */
export function getLoginUrlForSignedOutVisitor(
  location: Readonly<Pick<Location, "pathname" | "search" | "hash">>,
  fronteggRoutes: Readonly<Partial<AuthPageRoutes>>,
): string {
  if (isFronteggAuthRoutePrefix(location.pathname, fronteggRoutes)) {
    return AUTH_ROUTES.loginPath;
  }
  const fullPath = location.pathname + location.search + location.hash;
  return `${AUTH_ROUTES.loginPath}?redirectUrl=${encodeURIComponent(fullPath)}`;
}
