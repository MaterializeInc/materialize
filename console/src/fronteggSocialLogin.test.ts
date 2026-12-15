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
  restoreMicrosoftCodeVerifier,
  SOCIAL_LOGIN_SUCCESS_PATH,
} from "./fronteggSocialLogin";

// A verifier the way materialize.com makes one: 32 random bytes, base64url.
const VERIFIER = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";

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
  it("saves the verifier from a Microsoft sign-in's state where the login box reads it", () => {
    const storage = { setItem: vi.fn() };

    restoreMicrosoftCodeVerifier(
      successPage({
        oauthState: btoa("{}"),
        provider: "microsoft",
        action: "login",
        codeVerifier: VERIFIER,
      }),
      storage,
    );

    expect(storage.setItem).toHaveBeenCalledWith(
      CODE_VERIFIER_STORAGE_KEY,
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
  ])("leaves storage alone for %s", (_, location) => {
    const storage = { setItem: vi.fn() };

    restoreMicrosoftCodeVerifier(location, storage);

    expect(storage.setItem).not.toHaveBeenCalled();
  });

  it("doesn't throw when writing to storage fails", () => {
    const storage = {
      setItem: vi.fn(() => {
        throw new Error("SecurityError");
      }),
    };

    expect(() =>
      restoreMicrosoftCodeVerifier(
        successPage({ provider: "microsoft", codeVerifier: VERIFIER }),
        storage,
      ),
    ).not.toThrow();
  });

  describe("when the browser blocks site data", () => {
    // Reading `window.localStorage` itself throws then.
    beforeEach(() => {
      vi.spyOn(window, "localStorage", "get").mockImplementation(() => {
        throw new DOMException("Access is denied", "SecurityError");
      });
    });

    afterEach(() => {
      vi.restoreAllMocks();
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
