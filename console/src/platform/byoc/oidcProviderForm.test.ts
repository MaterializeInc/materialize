// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ByocOidcProvider } from "~/api/cloudGlobalApi";

import {
  formToRequest,
  isEmailDomain,
  isHttpsUrl,
  isOidcProviderId,
  OidcProviderFormState,
  parseEmailDomains,
  withoutProvider,
  withProvider,
} from "./oidcProviderForm";

const CORP: ByocOidcProvider = {
  id: "corp",
  label: "Corp SSO",
  clientId: "corp-client",
  issuerUrl: "https://idp.example.com",
  scope: ["openid", "email", "profile", "groups"],
  allowedEmailDomains: ["example.com"],
  allowedGroups: null,
  groupPrefix: "mz-",
  requireEmailVerified: null,
};

const PARTNER: ByocOidcProvider = {
  id: "partner",
  clientId: "partner-client",
  issuerUrl: "https://login.example.org/tenant/v2.0",
  allowedEmailDomains: ["example.org"],
  requireEmailVerified: false,
};

const FORM: OidcProviderFormState = {
  id: "corp",
  label: "Corp",
  issuerUrl: "https://idp.example.com",
  clientId: "new-client",
  clientSecret: "",
  allowedEmailDomains: "example.com, eu.example.com",
  groupPrefix: "",
  requireEmailVerified: true,
};

describe("oidcProviderForm checks", () => {
  it.each([
    ["corp", true],
    ["corp-sso-2", true],
    ["Corp", false],
    ["-corp", false],
    ["corp_sso", false],
    ["a".repeat(64), false],
  ])("checks %s as a provider ID", (value, expected) => {
    expect(isOidcProviderId(value)).toBe(expected);
  });

  it.each([
    ["https://idp.example.com", true],
    ["http://idp.example.com", false],
    ["https://", false],
  ])("checks %s as an issuer URL", (value, expected) => {
    expect(isHttpsUrl(value)).toBe(expected);
  });

  it.each([
    ["example.com", true],
    ["eu.example.com", true],
    ["example", false],
    ["Example.com", false],
  ])("checks %s as an email domain", (value, expected) => {
    expect(isEmailDomain(value)).toBe(expected);
  });

  it("splits email domains on commas and spaces", () => {
    expect(
      parseEmailDomains(" example.com,eu.example.com  example.org "),
    ).toEqual(["example.com", "eu.example.com", "example.org"]);
  });
});

describe("formToRequest", () => {
  it("keeps the settings the form doesn't show, and the stored secret", () => {
    expect(formToRequest(FORM, CORP)).toEqual({
      id: "corp",
      label: "Corp",
      clientId: "new-client",
      clientSecret: undefined,
      issuerUrl: "https://idp.example.com",
      scope: ["openid", "email", "profile", "groups"],
      allowedEmailDomains: ["example.com", "eu.example.com"],
      allowedGroups: null,
      groupPrefix: undefined,
      requireEmailVerified: undefined,
    });
  });

  it("sends a new secret, and false only when verification is off", () => {
    const request = formToRequest({
      ...FORM,
      clientSecret: "s3cret",
      requireEmailVerified: false,
    });
    expect(request.clientSecret).toBe("s3cret");
    expect(request.requireEmailVerified).toBe(false);
  });
});

describe("provider lists", () => {
  it("replaces a provider by ID and sends the others without secrets", () => {
    const edited = formToRequest({ ...FORM, clientSecret: "s3cret" }, CORP);
    const list = withProvider([CORP, PARTNER], edited);
    expect(list.map((p) => p.id)).toEqual(["corp", "partner"]);
    expect(list[0]).toBe(edited);
    expect(list[1]).not.toHaveProperty("clientSecret");
  });

  it("adds a new provider at the end", () => {
    const added = formToRequest({ ...FORM, id: "new", clientSecret: "x" });
    expect(withProvider([CORP], added).map((p) => p.id)).toEqual([
      "corp",
      "new",
    ]);
  });

  it("removes a provider", () => {
    expect(withoutProvider([CORP, PARTNER], "corp").map((p) => p.id)).toEqual([
      "partner",
    ]);
  });
});
