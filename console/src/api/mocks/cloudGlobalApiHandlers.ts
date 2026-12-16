// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { http, HttpResponse } from "msw";

import {
  AvailableRegion,
  AvailableRegions,
  ByocStack,
  ByocStacks,
  CreditBlock,
  DailyCostBreakdown,
  Invoice,
  Organization,
  UpdateByocStackRequest,
} from "~/api/cloudGlobalApi";

export const buildCloudRegionsReponse = (
  options: {
    regions?: AvailableRegion[];
    status?: number;
  } = {},
) =>
  http.get("*/api/cloud-regions", () => {
    const response: AvailableRegions = {
      data: options.regions ?? [
        {
          id: "aws/eu-west-1",
          name: "eu-west-1",
          cloudProvider: "aws",
        },
        {
          id: "aws/us-east-1",
          name: "us-east-1",
          cloudProvider: "aws",
        },
      ],
    };
    return HttpResponse.json(response, { status: options.status ?? 200 });
  });

export const buildDailyCostBreakdownResponse = (
  options: { payload?: DailyCostBreakdown; status?: number } = {},
) =>
  http.get("*/api/costs/breakdown/daily", () => {
    const payload: DailyCostBreakdown = options.payload ?? { days: [] };
    return HttpResponse.json(payload, { status: options.status ?? 200 });
  });

export const buildInvoicesResponse = (
  options: { invoices?: Invoice[]; status?: number } = {},
) =>
  http.get("*/api/invoices", () => {
    const response = {
      data: options.invoices ?? [],
      nextCursor: null,
    };
    return HttpResponse.json(response, { status: options.status ?? 200 });
  });

export const buildCreditsResponse = (
  options: { payload?: CreditBlock[]; status?: number } = {},
) =>
  http.get("*/api/credits", () => {
    let payload = options.payload;
    if (!payload) {
      payload = [
        {
          balance: 10,
          perUnitCostBasis: "1.00",
        },
      ];
    }
    return HttpResponse.json(payload, { status: options.status ?? 200 });
  });

export const buildCloudOrganizationsResponse = (
  options: { payload?: Organization; status?: number } = {},
) =>
  http.get("*/api/organization", () => {
    let payload = options.payload;
    if (!payload) {
      payload = {
        id: "org_id",
        subscription: { type: "capacity", marketplace: "direct" },
        name: "Test Organization",
        blocked: false,
        onboarded: true,
        trialExpiresAt: null,
      };
    }
    return HttpResponse.json(payload, { status: options.status ?? 200 });
  });

export const buildByocStack = (
  overrides: Partial<ByocStack> = {},
): ByocStack => ({
  name: "byoc-1",
  displayName: "Analytics",
  phase: "Applying",
  region: "us-central1",
  namePrefix: "analytics",
  cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: true } },
  deploymentMode: "Byoc",
  createdAt: new Date().toISOString(),
  externalId: "4f8e2c1a-9b3d-4e6f-8a2b-1c3d5e7f9a0b",
  oidcProviders: [],
  ...overrides,
});

export const buildByocStacksResponse = (
  options: { stacks?: ByocStack[]; status?: number } = {},
) =>
  http.get("*/api/stack", () => {
    const response: ByocStacks = {
      data: options.stacks ?? [],
      nextCursor: null,
    };
    return HttpResponse.json(response, { status: options.status ?? 200 });
  });

export const buildByocStackResponse = (
  options: { payload?: ByocStack; status?: number } = {},
) =>
  http.get("*/api/stack/:name", () =>
    HttpResponse.json(options.payload ?? buildByocStack(), {
      status: options.status ?? 200,
    }),
  );

export const buildCreateByocStackResponse = (
  options: { payload?: ByocStack; status?: number } = {},
) =>
  http.post("*/api/stack", () =>
    HttpResponse.json(options.payload ?? buildByocStack(), {
      status: options.status ?? 201,
    }),
  );

export const buildGrantByocStackResponse = (
  options: { payload?: ByocStack; status?: number } = {},
) =>
  http.post("*/api/stack/:name/grant", () =>
    HttpResponse.json(
      options.payload ??
        buildByocStack({
          cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
        }),
      { status: options.status ?? 200 },
    ),
  );

/**
 * Answers `PATCH /api/stack/:name` with the stack the request produces, and
 * passes each request body to `onRequest`.
 */
export const buildUpdateByocStackResponse = (
  options: {
    stack?: ByocStack;
    status?: number;
    onRequest?: (body: UpdateByocStackRequest) => void;
  } = {},
) =>
  http.patch("*/api/stack/:name", async ({ request }) => {
    const body = (await request.json()) as UpdateByocStackRequest;
    options.onRequest?.(body);
    const status = options.status ?? 200;
    if (status >= 400) {
      return new HttpResponse("rejected", { status });
    }
    const stack =
      options.stack ??
      buildByocStack({
        cloud: { gcp: { projectId: "analytics-byoc", awaitingGrant: false } },
      });
    const oidcProviders =
      body.oidcProviders?.map(
        ({ clientSecret: _clientSecret, ...provider }) => provider,
      ) ?? stack.oidcProviders;
    return HttpResponse.json({ ...stack, oidcProviders }, { status });
  });

export default [buildCloudRegionsReponse(), buildCloudOrganizationsResponse()];
