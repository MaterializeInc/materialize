// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { isQuickstartForcedOn } from "./flagOverride";
import { progressKey, readProgress } from "./progress";

const scope = {
  userId: "user-1",
  organizationId: "org-1",
  regionId: "aws/us-east-1",
  scenarioKey: "airline",
};

describe("quickstart progress", () => {
  it("keeps a key per user, organization, region and scenario", () => {
    const keys = [
      progressKey(scope),
      progressKey({ ...scope, userId: "user-2" }),
      progressKey({ ...scope, organizationId: "org-2" }),
      progressKey({ ...scope, regionId: "aws/eu-west-1" }),
      progressKey({ ...scope, scenarioKey: "gaming" }),
    ];
    expect(new Set(keys).size).toBe(keys.length);
  });

  it("starts over when what is stored is not a step of this tour", () => {
    const key = progressKey(scope);
    for (const stored of [
      "not json",
      '{"step":"2"}',
      '{"step":-1}',
      '{"step":9}',
    ]) {
      window.localStorage.setItem(key, stored);
      expect(readProgress(key, 6)).toEqual({ step: 0, completed: [] });
    }
    window.localStorage.setItem(key, '{"step":3}');
    expect(readProgress(key, 6)).toEqual({ step: 0, completed: [] });
    window.localStorage.setItem(
      key,
      JSON.stringify({ step: 4, completed: [0, 1, 3, 4], delay: 20 }),
    );
    expect(readProgress(key, 6)).toEqual({ step: 2, completed: [0, 1] });
  });
});

describe("the temporary quickstart flag", () => {
  const on = (
    hostname: string,
    requestedLocally = false,
    isImpersonating = false,
  ) => isQuickstartForcedOn({ hostname, isImpersonating, requestedLocally });

  it("is on for preview deployments, and locally only when asked for", () => {
    expect(on("console-git-x.preview.console.materialize.com")).toBe(true);
    expect(on("localhost", true)).toBe(true);
    expect(on("localhost")).toBe(false);
  });

  it("is never on for staging, production or impersonation", () => {
    expect(on("staging.console.materialize.com", true)).toBe(false);
    expect(on("console.materialize.com", true)).toBe(false);
    expect(
      on("console-git-x.preview.console.materialize.com", true, true),
    ).toBe(false);
  });
});
