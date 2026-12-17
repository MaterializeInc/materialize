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
    ["corp-sso-2", true],
    ["Corp", false],
    ["-corp", false],
    ["a".repeat(64), false],
  ])("checks %s as a provider ID", (value, expected) => {
    expect(isOidcProviderId(value)).toBe(expected);
  });

  it.each([
    ["https://idp.example.com", true],
    ["http://idp.example.com", false],
    ["https://", false],
    ["https://invalid host", false],
    ["https:///missing-host", false],
    ["https://idp.example.com?client=1", false],
    ["https://idp.example.com#fragment", false],
    ["https://user@idp.example.com", false],
    ["https://example.com:invalid", false],
    ["https://idp.example.com/tenant", true],
  ])("checks %s as an issuer URL", (value, expected) => {
    expect(isHttpsUrl(value)).toBe(expected);
  });

  it.each([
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
  it("keeps read-only settings and the stored secret", () => {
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
      requireEmailVerified: true,
    });
  });
});
