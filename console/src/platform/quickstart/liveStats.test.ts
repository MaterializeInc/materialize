// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
import { describe, expect, it } from "vitest";

import {
  countChanges,
  formatMs,
  formatRate,
  markSourceWrite,
  ratePerSecond,
  takeWriteLatency,
} from "./liveStats";

describe("countChanges", () => {
  it("counts rows added, removed and given a new value", () => {
    const previous = new Map([
      ["AX 101", "0"],
      ["AX 230", "5"],
      ["AX 377", "0"],
    ]);
    const next = new Map([
      ["AX 101", "0"],
      ["AX 230", "20"],
      ["AX 512", "0"],
    ]);
    expect(countChanges(previous, next)).toBe(3);
    expect(countChanges(previous, previous)).toBe(0);
  });
});

describe("ratePerSecond", () => {
  it("averages only the events inside the window", () => {
    expect(ratePerSecond([0, 9_000, 14_000, 15_000], 15_000, 10_000)).toBe(0.3);
    expect(ratePerSecond([], 15_000)).toBe(0);
  });
});

describe("formatting", () => {
  it("shows a rate to one decimal place, and zero plainly", () => {
    expect(formatRate(0)).toBe("0 rows/s");
    expect(formatRate(0.4)).toBe("0.4 rows/s");
  });

  it("switches from milliseconds to seconds", () => {
    expect(formatMs(0.2)).toBe("1 ms");
    expect(formatMs(142.6)).toBe("143 ms");
    expect(formatMs(1250)).toBe("1.3 s");
  });
});

describe("write latency", () => {
  it("times a write once, and nothing when no write is pending", () => {
    expect(takeWriteLatency()).toBeUndefined();
    markSourceWrite();
    expect(takeWriteLatency()).toBeGreaterThanOrEqual(0);
    expect(takeWriteLatency()).toBeUndefined();
  });
});
