// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { currentIngestionLag } from "./utils";

describe("currentIngestionLag", () => {
  it("returns the current lag, including null", () => {
    expect(currentIngestionLag({ offsetDelta: 7 }, false)).toBe(7);
    expect(currentIngestionLag({ offsetDelta: null }, false)).toBeNull();
  });

  it("returns undefined when there are no current statistics", () => {
    expect(currentIngestionLag(undefined, false)).toBeUndefined();
  });

  it("returns undefined when the latest refresh failed", () => {
    expect(currentIngestionLag({ offsetDelta: 0 }, true)).toBeUndefined();
  });
});
