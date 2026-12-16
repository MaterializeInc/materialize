// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  ByocOidcProvider,
  ByocOidcProviderRequest,
} from "~/api/cloudGlobalApi";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";

export interface OidcProviderFormState {
  id: string;
  label: string;
  issuerUrl: string;
  clientId: string;
  /** Empty keeps the stored secret of an existing provider. */
  clientSecret: string;
  /** Separated by commas or spaces. */
  allowedEmailDomains: string;
  groupPrefix: string;
  requireEmailVerified: boolean;
}

/** Cloud's check for a provider id and for each label of an email domain. */
const DNS_LABEL_REGEX = /^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$/;

const HTTPS_PREFIX = "https://";

export function isOidcProviderId(value: string) {
  return DNS_LABEL_REGEX.test(value);
}

/** Cloud's issuer check: https with something after the scheme. */
export function isHttpsUrl(value: string) {
  return value.startsWith(HTTPS_PREFIX) && value.length > HTTPS_PREFIX.length;
}

export function parseEmailDomains(value: string) {
  return value.split(/[\s,]+/).filter((domain) => domain !== "");
}

/** Cloud's domain check: lowercase, with at least two labels. */
export function isEmailDomain(domain: string) {
  const labels = domain.split(".");
  return (
    labels.length >= 2 && labels.every((label) => DNS_LABEL_REGEX.test(label))
  );
}

/** A provider on the stack, sent back as is. Its stored client secret stays. */
export function providerToRequest(
  provider: ByocOidcProvider,
): ByocOidcProviderRequest {
  return {
    id: provider.id,
    label: provider.label,
    clientId: provider.clientId,
    issuerUrl: provider.issuerUrl,
    scope: provider.scope,
    allowedEmailDomains: provider.allowedEmailDomains,
    allowedGroups: provider.allowedGroups,
    groupPrefix: provider.groupPrefix,
    requireEmailVerified: provider.requireEmailVerified,
  };
}

/** The provider a form sets. Settings the form doesn't show keep their values. */
export function formToRequest(
  state: OidcProviderFormState,
  existing?: ByocOidcProvider,
): ByocOidcProviderRequest {
  return {
    id: state.id,
    label: state.label || undefined,
    clientId: state.clientId,
    clientSecret: state.clientSecret || undefined,
    issuerUrl: state.issuerUrl,
    scope: existing?.scope,
    allowedEmailDomains: parseEmailDomains(state.allowedEmailDomains),
    allowedGroups: existing?.allowedGroups,
    groupPrefix: state.groupPrefix || undefined,
    requireEmailVerified: state.requireEmailVerified,
  };
}

/** `providers` with `provider` added, or replacing the one with its id. */
export function withProvider(
  providers: ByocOidcProvider[],
  provider: ByocOidcProviderRequest,
) {
  const requests = providers.map(providerToRequest);
  return requests.some((p) => p.id === provider.id)
    ? requests.map((p) => (p.id === provider.id ? provider : p))
    : [...requests, provider];
}

export function withoutProvider(providers: ByocOidcProvider[], id: string) {
  return providers.filter((p) => p.id !== id).map(providerToRequest);
}

export function oidcProviderErrorMessage(error: unknown) {
  if (error instanceof OpenApiFetchError) {
    switch (error.status) {
      case 400:
        return "Materialize rejected these settings. Check the issuer URL, the client ID and secret, and the email domains.";
      case 403:
        return "Your account can't change this stack's sign-in settings yet.";
    }
  }
  return "There was an error saving the identity providers.";
}
