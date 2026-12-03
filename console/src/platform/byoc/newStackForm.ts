// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { RegisterOptions, useForm } from "react-hook-form";

import { CreateByocStackRequest } from "~/api/cloudGlobalApi";
import { OpenApiFetchError } from "~/api/OpenApiFetchError";

/**
 * The Stack CR's `namePrefix` pattern, capped at 15 characters: the grant
 * module's `name_prefix` is this prefix plus a dash, and the module allows 16.
 */
export const NAME_PREFIX_REGEX = /^[a-z][a-z0-9-]{0,13}[a-z0-9]$/;

/** The grant module's `project_id` check. */
export const GCP_PROJECT_ID_REGEX = /^[a-z][a-z0-9-]{4,28}[a-z0-9]$/;

/** GCP region names, such as `us-central1` or `northamerica-northeast1`. */
export const GCP_REGION_REGEX = /^[a-z]+-[a-z]+[0-9]+$/;

const IPV4_CIDR_REGEX =
  /^(\d{1,3})\.(\d{1,3})\.(\d{1,3})\.(\d{1,3})\/(\d{1,2})$/;

export type NewByocStackFormState = {
  displayName: string;
  namePrefix: string;
  projectId: string;
  region: string;
  customNetworkRanges: boolean;
  subnetCidr: string;
  podsCidr: string;
  servicesCidr: string;
};

export type NetworkRangeField = "subnetCidr" | "podsCidr" | "servicesCidr";

const NETWORK_RANGE_NAMES: Record<NetworkRangeField, string> = {
  subnetCidr: "subnet",
  podsCidr: "pods",
  servicesCidr: "services",
};

/** An IPv4 CIDR block as its first address and its size. */
function parseIpv4Cidr(value: string) {
  const match = IPV4_CIDR_REGEX.exec(value);
  if (!match) return undefined;
  const [, ...parts] = match;
  const octets = parts.slice(0, 4).map((part) => parseInt(part, 10));
  const prefixLength = parseInt(parts[4], 10);
  if (octets.some((octet) => octet > 255) || prefixLength > 32) {
    return undefined;
  }
  const address = octets.reduce((total, octet) => total * 256 + octet, 0);
  const size = 2 ** (32 - prefixLength);
  return { start: Math.floor(address / size) * size, size };
}

export function isIpv4Cidr(value: string) {
  return parseIpv4Cidr(value) !== undefined;
}

export function ipv4CidrsOverlap(a: string, b: string) {
  const first = parseIpv4Cidr(a);
  const second = parseIpv4Cidr(b);
  if (!first || !second) return false;
  return (
    first.start < second.start + second.size &&
    second.start < first.start + first.size
  );
}

/**
 * Validates a custom network range. Empty means cloud's default, whose value
 * the console doesn't know, so overlaps are only checked between ranges the
 * user entered.
 */
export function networkRangeRules(
  field: NetworkRangeField,
): RegisterOptions<NewByocStackFormState, NetworkRangeField> {
  const others = (
    Object.keys(NETWORK_RANGE_NAMES) as NetworkRangeField[]
  ).filter((other) => other !== field);
  return {
    deps: others,
    validate: (value, values) => {
      if (!values.customNetworkRanges || value === "") return true;
      if (!isIpv4Cidr(value)) return "Enter an IPv4 range in CIDR notation.";
      const overlapping = others.find((other) =>
        ipv4CidrsOverlap(value, values[other]),
      );
      return overlapping
        ? `Overlaps the ${NETWORK_RANGE_NAMES[overlapping]} range.`
        : true;
    },
  };
}

export function buildCreateStackRequest(
  state: NewByocStackFormState,
): CreateByocStackRequest {
  // Cloud fills in its default for every range left out.
  const range = (value: string) =>
    state.customNetworkRanges && value !== "" ? value : undefined;
  return {
    displayName: state.displayName.trim(),
    namePrefix: state.namePrefix,
    region: state.region,
    cloud: {
      gcp: {
        projectId: state.projectId,
        subnetCidr: range(state.subnetCidr),
        podsCidr: range(state.podsCidr),
        servicesCidr: range(state.servicesCidr),
      },
    },
  };
}

export function createStackErrorMessage(error: unknown) {
  if (error instanceof OpenApiFetchError) {
    if (error.status === 403) {
      return "Your account can't create stacks yet.";
    }
    if (error.status === 409) {
      return "Your organization has reached its limit of stacks.";
    }
  }
  return "There was an error creating the stack.";
}

export function useNewByocStackForm() {
  return useForm<NewByocStackFormState>({
    defaultValues: {
      displayName: "",
      namePrefix: "",
      projectId: "",
      region: "",
      customNetworkRanges: false,
      subnetCidr: "",
      podsCidr: "",
      servicesCidr: "",
    },
    mode: "onTouched",
  });
}
