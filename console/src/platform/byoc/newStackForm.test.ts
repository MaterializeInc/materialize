// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  buildCreateStackRequest,
  ipv4CidrsOverlap,
  NewByocStackFormState,
} from "./newStackForm";

const STATE: NewByocStackFormState = {
  displayName: " Analytics ",
  namePrefix: "analytics",
  projectId: "analytics-byoc",
  region: "us-central1",
  customNetworkRanges: true,
  subnetCidr: "172.16.0.0/20",
  podsCidr: "172.20.0.0/14",
  servicesCidr: "172.24.0.0/20",
};

describe("buildCreateStackRequest", () => {
  it("sends the custom network ranges", () => {
    expect(buildCreateStackRequest(STATE)).toEqual({
      displayName: "Analytics",
      namePrefix: "analytics",
      region: "us-central1",
      cloud: {
        gcp: {
          projectId: "analytics-byoc",
          subnetCidr: "172.16.0.0/20",
          podsCidr: "172.20.0.0/14",
          servicesCidr: "172.24.0.0/20",
        },
      },
    });
  });

  it("sends no network ranges while custom ranges are off", () => {
    const request = buildCreateStackRequest({
      ...STATE,
      customNetworkRanges: false,
    });

    expect(request.cloud).toEqual({ gcp: { projectId: "analytics-byoc" } });
  });
});

describe("ipv4CidrsOverlap", () => {
  it.each([
    ["a range inside another", "10.0.0.0/16", "10.0.1.0/24", true],
    ["the same range", "10.0.0.0/20", "10.0.0.0/20", true],
    ["adjacent ranges", "10.0.0.0/20", "10.0.16.0/20", false],
    ["an invalid range", "10.0.0.0/33", "10.0.0.0/8", false],
  ])("reports %s as %s", (_, a, b, expected) => {
    expect(ipv4CidrsOverlap(a, b)).toBe(expected);
    expect(ipv4CidrsOverlap(b, a)).toBe(expected);
  });
});
