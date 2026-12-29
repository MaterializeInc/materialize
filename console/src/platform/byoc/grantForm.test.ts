// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { buildByocStack } from "~/api/mocks/cloudGlobalApiHandlers";

import {
  buildGrantSnippet,
  isDeployerServiceAccount,
  isWorkloadIdentityProvider,
} from "./grantForm";

const STACK = buildByocStack();

describe("buildGrantSnippet", () => {
  it("fills in the stack's values and the organization once it's numeric", () => {
    const snippet = buildGrantSnippet(STACK, "analytics-byoc", "123456789012");

    expect(snippet).toMatch(/project_id\s+= "analytics-byoc"/);
    expect(snippet).toMatch(/name_prefix\s+= "analytics-"/);
    expect(snippet).toMatch(
      /external_id\s+= "4f8e2c1a-9b3d-4e6f-8a2b-1c3d5e7f9a0b"/,
    );
    expect(snippet).toMatch(/organization_id\s+= "123456789012"/);
  });

  it("leaves placeholders for the values the console doesn't have", () => {
    const snippet = buildGrantSnippet(STACK, "analytics-byoc", "my-org");

    expect(snippet).toMatch(/organization_id\s+= "<your GCP organization ID>"/);
    expect(snippet).toMatch(/source = "<module source from Materialize>"/);
    expect(snippet).toMatch(
      /materialize_oidc_issuer_url = "<issuer URL from Materialize>"/,
    );
  });
});

describe("grant output checks", () => {
  it.each([
    [
      "the deployer in the stack's project",
      "analytics-deployer@analytics-byoc.iam.gserviceaccount.com",
      true,
    ],
    [
      "a service account in another project",
      "analytics-deployer@other-project.iam.gserviceaccount.com",
      false,
    ],
    ["a user, not a service account", "someone@example.com", false],
  ])("checks %s as the deployer", (_, email, expected) => {
    expect(isDeployerServiceAccount(email, "analytics-byoc")).toBe(expected);
  });

  it.each([
    [
      "the full resource name",
      "projects/123/locations/global/workloadIdentityPools/pool/providers/deployer",
      true,
    ],
    ["the short provider name", "deployer", false],
    [
      "a project ID instead of its number",
      "projects/analytics-byoc/locations/global/workloadIdentityPools/pool/providers/deployer",
      false,
    ],
  ])("checks %s as the provider", (_, value, expected) => {
    expect(isWorkloadIdentityProvider(value)).toBe(expected);
  });
});
