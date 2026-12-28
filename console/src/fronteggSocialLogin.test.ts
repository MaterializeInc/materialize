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

import { restoreMicrosoftCodeVerifier } from "./fronteggSocialLogin";

// A verifier the way materialize.com makes one: 32 random bytes, base64url.
const VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
// One a sign-in in another tab is waiting on.
const OTHER_VERIFIER = "another-tab-verifier-0123456789abcdefghijklmnop";

const successPage = (
  state: object | string,
  pathname = SOCIAL_LOGIN_SUCCESS_PATH,
  code: string | null = "the-code",
) => {
  const search = new URLSearchParams({
    ...(code === null ? {} : { code }),
    state: typeof state === "string" ? state : JSON.stringify(state),
  });
  return { pathname, search: `?${search}` };
};

describe("restoreMicrosoftCodeVerifier", () => {
  beforeEach(() => {
    window.localStorage.clear();
  });

  afterEach(() => {
    vi.restoreAllMocks();
    window.localStorage.clear();
  });

  it("saves the verifier from a Microsoft sign-in's state where the login box reads it", () => {
    restoreMicrosoftCodeVerifier(
      successPage({
        oauthState: btoa("{}"),
        provider: "microsoft",
        action: "login",
        codeVerifier: VERIFIER,
      }),
    );

    expect(window.localStorage.getItem(CODE_VERIFIER_STORAGE_KEY)).toBe(
      VERIFIER,
    );
  });

  it.each([
    [
      "another page",
      successPage(
        { provider: "microsoft", codeVerifier: VERIFIER },
        "/account/login",
      ),
    ],
    [
      "another provider",
      successPage({ provider: "google", codeVerifier: VERIFIER }),
    ],
    [
      "a sign-in that started on the Console, with no verifier in its state",
      successPage({ oauthState: btoa("{}"), provider: "microsoft" }),
    ],
    [
      "a verifier RFC 7636 doesn't allow",
      successPage({ provider: "microsoft", codeVerifier: "too-short" }),
    ],
    [
      "a sign-in that was cancelled, with no code",
      successPage(
        { provider: "microsoft", codeVerifier: VERIFIER },
        SOCIAL_LOGIN_SUCCESS_PATH,
        null,
      ),
    ],
    ["a state that isn't JSON", successPage("not json")],
    ["no state", { pathname: SOCIAL_LOGIN_SUCCESS_PATH, search: "?code=x" }],
  ])("leaves the stored verifier alone for %s", (_, location) => {
    window.localStorage.setItem(CODE_VERIFIER_STORAGE_KEY, OTHER_VERIFIER);

    restoreMicrosoftCodeVerifier(location);

    expect(window.localStorage.getItem(CODE_VERIFIER_STORAGE_KEY)).toBe(
      OTHER_VERIFIER,
    );
  });

  it("doesn't throw when writing to storage fails", () => {
    const setItem = vi
      .spyOn(window.localStorage, "setItem")
      .mockImplementation(() => {
        throw new DOMException("Quota exceeded", "QuotaExceededError");
      });

    expect(() =>
      restoreMicrosoftCodeVerifier(
        successPage({ provider: "microsoft", codeVerifier: VERIFIER }),
      ),
    ).not.toThrow();
    expect(setItem).toHaveBeenCalled();
  });

  describe("when the browser blocks site data", () => {
    // Reading `window.localStorage` itself throws then.
    beforeEach(() => {
      vi.spyOn(window, "localStorage", "get").mockImplementation(() => {
        throw new DOMException("Access is denied", "SecurityError");
      });
    });

    it.each([
      ["on another page", { pathname: "/account/login", search: "" }],
      [
        "on the success page of a Microsoft sign-in",
        successPage({ provider: "microsoft", codeVerifier: VERIFIER }),
      ],
    ])("doesn't throw %s", (_, location) => {
      expect(() => restoreMicrosoftCodeVerifier(location)).not.toThrow();
    });
  });
});
