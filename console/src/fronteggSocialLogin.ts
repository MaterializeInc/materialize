// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * Where Frontegg's login box keeps the PKCE code verifier for a social
 * sign-in, and the page it finishes the sign-in on.
 *
 * This mirrors the login box as of Frontegg 7.138.0. That code isn't in any
 * npm package: `@frontegg/js` loads it at runtime from
 * `assets.frontegg.com/admin-box/<version>/login-box/`. Re-check both when
 * upgrading Frontegg.
 */
export const CODE_VERIFIER_STORAGE_KEY = "FRONTEGG_CODE_VERIFIER";
export const SOCIAL_LOGIN_SUCCESS_PATH = "/account/social/success";

// The characters and lengths RFC 7636 allows in a code verifier.
const CODE_VERIFIER_PATTERN = /^[A-Za-z0-9\-._~]{43,128}$/;

/**
 * Hands Frontegg's login box the PKCE code verifier of a Microsoft sign-in
 * that started on materialize.com.
 *
 * The register page on materialize.com sends people to Microsoft itself, and
 * Microsoft sends them back here. Frontegg's sign-in with Microsoft needs a
 * PKCE code verifier, and on this page the login box reads it from this
 * origin's localStorage, where it saves it when the sign-in starts on the
 * Console. materialize.com can't write to that, so it puts the verifier in
 * the OAuth `state` instead, and this copies it into localStorage before the
 * login box reads it.
 *
 * The verifier is not a secret in this flow: when the sign-in starts on the
 * Console, the login box puts the verifier itself in Microsoft's URL as the
 * `code_challenge`, without a `code_challenge_method`, which Microsoft reads
 * as the "plain" method.
 *
 * It only does this when Microsoft sent back a `code`, which is when the
 * login box reads and removes the verifier. A sign-in that was cancelled
 * comes back with no `code`, and must not replace the verifier that a
 * sign-in in another tab is waiting on.
 *
 * Runs before the app renders, so before the login box loads.
 */
export function restoreMicrosoftCodeVerifier(
  location: Pick<Location, "pathname" | "search"> = window.location,
  storage?: Pick<Storage, "setItem">,
) {
  if (location.pathname !== SOCIAL_LOGIN_SUCCESS_PATH) {
    return;
  }
  const params = new URLSearchParams(location.search);
  const state = params.get("state");
  if (!params.get("code") || !state) {
    return;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(state);
  } catch {
    return;
  }
  if (typeof parsed !== "object" || parsed === null) {
    return;
  }
  const { provider, codeVerifier } = parsed as Record<string, unknown>;
  if (
    provider !== "microsoft" ||
    typeof codeVerifier !== "string" ||
    !CODE_VERIFIER_PATTERN.test(codeVerifier)
  ) {
    return;
  }
  try {
    // Even reading `window.localStorage` throws when the browser blocks
    // site data, so it is read here, inside the `try`.
    (storage ?? window.localStorage).setItem(
      CODE_VERIFIER_STORAGE_KEY,
      codeVerifier,
    );
  } catch {
    // The sign-in then fails as it would have without this.
  }
}
