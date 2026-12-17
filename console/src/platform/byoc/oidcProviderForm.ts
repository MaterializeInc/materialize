// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import deepEqual from "fast-deep-equal";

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

class ProviderConflictError extends Error {}

export function isOidcProviderId(value: string) {
  return DNS_LABEL_REGEX.test(value);
}

export function isHttpsUrl(value: string) {
  if (!/^https:\/\/[^/]/.test(value) || /[\s\\?#]/.test(value)) return false;
  try {
    const url = new URL(value);
    return !!url.hostname && !url.username && !url.password;
  } catch {
    return false;
  }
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
function providerToRequest(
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

/** Preserve scopes and group restrictions that the form displays as read-only. */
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

/** An add expects an unused ID. Edits and removals require the version the user saw. */
export function changeProvider(
  providers: ByocOidcProvider[] | undefined,
  change:
    | {
        action: "save";
        form: OidcProviderFormState;
        original?: ByocOidcProvider;
      }
    | { action: "remove"; original: ByocOidcProvider },
) {
  const id = change.action === "save" ? change.form.id : change.original.id;
  const current = providers?.find((provider) => provider.id === id);
  if (!providers || !deepEqual(current, change.original)) {
    throw new ProviderConflictError();
  }
  if (change.action === "remove") {
    return providers.filter((p) => p.id !== id).map(providerToRequest);
  }
  const saved = formToRequest(change.form, current);
  if (!current) return [...providers.map(providerToRequest), saved];
  return providers.map((p) => (p.id === id ? saved : providerToRequest(p)));
}

export function oidcProviderErrorMessage(error: unknown) {
  if (
    error instanceof ProviderConflictError ||
    (error instanceof OpenApiFetchError && error.status === 409)
  ) {
    return "The stack changed. Refresh the page and review the current identity providers before trying again.";
  }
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
