// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  CODE_VERIFIER_STORAGE_KEY,
  SOCIAL_LOGIN_SUCCESS_PATH,
} from "~/fronteggRoutes";

// The characters and lengths RFC 7636 allows in a code verifier.
const CODE_VERIFIER_PATTERN = /^[A-Za-z0-9\-._~]{43,128}$/;

/**
 * Saves the PKCE verifier that materialize.com passes in a Microsoft sign-in's
 * `state` where Frontegg's login box reads it.
 *
 * Only when Microsoft returned a `code`: a cancelled sign-in has none, and must
 * not replace a verifier that another tab is waiting on.
 */
export function restoreMicrosoftCodeVerifier(
  location: Pick<Location, "pathname" | "search"> = window.location,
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
    window.localStorage.setItem(CODE_VERIFIER_STORAGE_KEY, codeVerifier);
  } catch {
    // The browser blocks site data. The sign-in then fails as it would have.
  }
}
