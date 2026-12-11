// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { describe, expect, it } from "vitest";

import { NEXT_STEPS_SCREEN } from "./constants";
import { INITIAL_PROGRESS, progressLabel } from "./store";

describe("progressLabel", () => {
  it("invites a start before the tour has begun", () => {
    expect(progressLabel(INITIAL_PROGRESS)).toBe("Start");
  });

  it("counts steps, and stays at the last one on the next-steps screen", () => {
    expect(progressLabel({ ...INITIAL_PROGRESS, step: 2 })).toBe("2 of 5");
    expect(
      progressLabel({ ...INITIAL_PROGRESS, step: NEXT_STEPS_SCREEN }),
    ).toBe("5 of 5");
  });

  it("still invites a start after the demo was skipped", () => {
    expect(
      progressLabel({
        ...INITIAL_PROGRESS,
        step: NEXT_STEPS_SCREEN,
        skipped: true,
      }),
    ).toBe("Start");
  });

  it("shows nothing once the tour is finished", () => {
    expect(
      progressLabel({ ...INITIAL_PROGRESS, step: 3, finished: true }),
    ).toBeUndefined();
  });
});
