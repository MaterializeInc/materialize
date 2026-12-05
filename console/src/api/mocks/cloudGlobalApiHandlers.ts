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
  ByocStackGrant,
  ByocStacks,
  CreateByocStackRequest,
  CreditBlock,
  DailyCostBreakdown,
  Invoice,
  Organization,
  Region,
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

/** The most stacks cloud lets one organization have. */
const BYOC_STACK_LIMIT = 100;

const GCP_ID = /^[a-z0-9-]+$/;
const WORKLOAD_IDENTITY_PROVIDER =
  /^projects\/\d+\/locations\/global\/workloadIdentityPools\/[a-z0-9-]+\/providers\/[a-z0-9-]+$/;

/** Cloud's check that a grant is the GCP grant module's output for a project. */
const isGrantFor = (projectId: string, grant: ByocStackGrant) => {
  const suffix = `@${projectId}.iam.gserviceaccount.com`;
  const email = grant.deployerServiceAccountEmail;
  return (
    email.endsWith(suffix) &&
    GCP_ID.test(email.slice(0, -suffix.length)) &&
    WORKLOAD_IDENTITY_PROVIDER.test(grant.workloadIdentityProvider)
  );
};

/**
 * An in-memory stack API that answers like cloud's: stack names and external
 * IDs are server-generated, a new GCP stack waits for its grant, only
 * internal users can create stacks, grant them, or create their environments,
 * an organization has at most 100 stacks, and BYOC environments have no
 * connection addresses. A stack has one environment, so creating it again
 * updates it in place.
 */
export const buildByocStackApi = (
  options: { internalUser?: boolean; stacks?: ByocStack[] } = {},
) => {
  const internalUser = options.internalUser ?? true;
  const stacks = new Map(
    (options.stacks ?? []).map((stack) => [stack.name, stack]),
  );
  const environments = new Map<string, Region>();
  const forbidden = () => new HttpResponse(null, { status: 403 });

  return {
    handlers: [
      http.get("*/api/stack", () =>
        HttpResponse.json<ByocStacks>({
          data: [...stacks.values()],
          nextCursor: null,
        }),
      ),
      http.get("*/api/stack/:name", ({ params }) => {
        const stack = stacks.get(params.name as string);
        return stack
          ? HttpResponse.json(stack)
          : new HttpResponse(null, { status: 404 });
      }),
      http.post("*/api/stack", async ({ request }) => {
        if (!internalUser) return forbidden();
        if (stacks.size >= BYOC_STACK_LIMIT) {
          return new HttpResponse(null, { status: 409 });
        }
        const body = (await request.json()) as CreateByocStackRequest;
        const stack: ByocStack = {
          name: `byoc-${crypto.randomUUID()}`,
          displayName: body.displayName,
          phase: "Applying",
          region: body.region,
          namePrefix: body.namePrefix,
          cloud:
            "gcp" in body.cloud
              ? {
                  gcp: {
                    projectId: body.cloud.gcp.projectId,
                    awaitingGrant: true,
                  },
                }
              : {
                  aws: {
                    accountId: body.cloud.aws.accountId,
                    infrastructureManagementRoleArn:
                      body.cloud.aws.infrastructureManagementRoleArn,
                  },
                },
          deploymentMode: "Byoc",
          createdAt: new Date().toISOString(),
          externalId: crypto.randomUUID(),
        };
        stacks.set(stack.name, stack);
        return HttpResponse.json(stack, { status: 201 });
      }),
      http.post("*/api/stack/:name/grant", async ({ params, request }) => {
        if (!internalUser) return forbidden();
        const stack = stacks.get(params.name as string);
        if (!stack) return new HttpResponse(null, { status: 404 });
        if (!("gcp" in stack.cloud)) {
          return HttpResponse.text("stack is not a GCP stack", {
            status: 409,
          });
        }
        const grant = (await request.json()) as ByocStackGrant;
        if (!isGrantFor(stack.cloud.gcp.projectId, grant)) {
          return HttpResponse.text("grant is not the module's output", {
            status: 400,
          });
        }
        const granted: ByocStack = {
          ...stack,
          cloud: { gcp: { ...stack.cloud.gcp, awaitingGrant: false } },
        };
        stacks.set(granted.name, granted);
        return HttpResponse.json(granted);
      }),
      http.get("*/api/region/byoc/:stackName", ({ params }) => {
        const environment = environments.get(params.stackName as string);
        if (!environment) return new HttpResponse(null, { status: 204 });
        return HttpResponse.json(environment, {
          status: environment.regionState === "enabled" ? 200 : 202,
        });
      }),
      http.patch("*/api/region/byoc/:stackName", ({ params }) => {
        if (!internalUser) return forbidden();
        const stackName = params.stackName as string;
        if (!stacks.has(stackName)) {
          return HttpResponse.text(`Stack ${stackName} not found`, {
            status: 400,
          });
        }
        const environment = environments.get(stackName) ?? {
          regionState: "enablement-pending",
        };
        environments.set(stackName, environment);
        return HttpResponse.json(environment, {
          status: environment.regionState === "enabled" ? 200 : 202,
        });
      }),
    ],
    /** Changes a stack as the stack-deployer would. */
    updateStack: (name: string, update: Partial<ByocStack>) => {
      const stack = stacks.get(name);
      if (!stack) throw new Error(`no stack ${name}`);
      stacks.set(name, { ...stack, ...update });
    },
    /** Finishes provisioning a stack's environment. */
    enableEnvironment: (stackName: string) => {
      environments.set(stackName, {
        regionState: "enabled",
        regionInfo: {
          resolvable: false,
          upToDate: "True",
          enabledAt: new Date().toISOString(),
        },
      });
    },
  };
};

export default [buildCloudRegionsReponse(), buildCloudOrganizationsResponse()];
