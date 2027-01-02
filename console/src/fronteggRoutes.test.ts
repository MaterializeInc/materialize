// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { describe, expect, it } from "vitest";

import { getLoginUrlForSignedOutVisitor } from "./fronteggRoutes";

describe("getLoginUrlForSignedOutVisitor", () => {
  it("passes the full path as redirectUrl", () => {
    expect(
      getLoginUrlForSignedOutVisitor({
        pathname: "/regions/aws-us-east-1/shell",
        search: "?cluster=quickstart",
        hash: "#results",
      }),
    ).toBe(
      "/account/login?redirectUrl=%2Fregions%2Faws-us-east-1%2Fshell%3Fcluster%3Dquickstart%23results",
    );
  });

  it("passes paths that are a prefix of an auth route", () => {
    expect(
      getLoginUrlForSignedOutVisitor({ pathname: "/a", search: "", hash: "" }),
    ).toBe("/account/login?redirectUrl=%2Fa");
  });
});
