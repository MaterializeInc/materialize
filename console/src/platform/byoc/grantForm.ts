// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useForm } from "react-hook-form";

import { ByocStack, ByocStackGrant } from "~/api/cloudGlobalApi";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";

export type GrantFormState = ByocStackGrant & { organizationId: string };

const GCP_ORGANIZATION_ID_REGEX = /^\d+$/;

/** Cloud's grant check: the module's provider output, never its short name. */
const WORKLOAD_IDENTITY_PROVIDER_REGEX =
  /^projects\/\d+\/locations\/global\/workloadIdentityPools\/[a-z0-9-]+\/providers\/[a-z0-9-]+$/;

/** Cloud's grant check: the module creates the deployer in the stack's project. */
export function isDeployerServiceAccount(email: string, projectId: string) {
  const suffix = `@${projectId}.iam.gserviceaccount.com`;
  return (
    email.endsWith(suffix) &&
    /^[a-z0-9-]+$/.test(email.slice(0, -suffix.length))
  );
}

export function isWorkloadIdentityProvider(value: string) {
  return WORKLOAD_IDENTITY_PROVIDER_REGEX.test(value);
}

export function isGcpOrganizationId(value: string) {
  return GCP_ORGANIZATION_ID_REGEX.test(value);
}

/**
 * The grant module call for a stack. Cloud doesn't serve the module's source
 * or its issuer URL yet, so those stay marked placeholders.
 */
export function buildGrantSnippet(
  stack: ByocStack,
  projectId: string,
  organizationId: string,
) {
  const organization = isGcpOrganizationId(organizationId)
    ? organizationId
    : "<your GCP organization ID>";
  return `module "materialize_byoc" {
  source = "<module source from Materialize>"

  project_id                  = "${projectId}"
  name_prefix                 = "${stack.namePrefix}-"
  external_id                 = "${stack.externalId}"
  organization_id             = "${organization}"
  materialize_oidc_issuer_url = "<issuer URL from Materialize>"
}

output "deployer_service_account_email" {
  value = module.materialize_byoc.deployer_service_account_email
}

output "workload_identity_provider" {
  value = module.materialize_byoc.workload_identity_provider
}`;
}

export function grantErrorMessage(error: unknown) {
  if (error instanceof OpenApiFetchError) {
    switch (error.status) {
      case 400:
        return "Materialize rejected these values. Paste the outputs of the module you applied for this stack.";
      case 403:
        return "Your account can't grant access to stacks yet.";
      case 404:
        return "This stack no longer exists.";
    }
  }
  return "There was an error granting access.";
}

export function useGrantForm() {
  return useForm<GrantFormState>({
    defaultValues: {
      organizationId: "",
      deployerServiceAccountEmail: "",
      workloadIdentityProvider: "",
    },
    mode: "onTouched",
  });
}
