// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Bag, Counts, WeightedRows } from "./bag";
import { wasm } from "./module";

it("consolidates signed SQL rows across progress boundaries without converting SQL values", () => {
  const rows = new Bag(wasm);
  const a = ["9223372036854775807", null, "雪"];
  const b = [null, 3];
  expect(
    rows.apply([
      [a, 2],
      [b, 1],
    ]),
  ).toBe(true);
  expect(rows.snapshot()).toEqual([a, a, b]);
  expect(
    rows.apply([
      [a, -1],
      [b, -1],
      [b, 1],
    ]),
  ).toBe(true);
  expect(rows.snapshot()).toEqual([a, b]);
  expect(
    rows.apply([
      [a, -1],
      [a, 1],
    ]),
  ).toBe(false);
  rows.apply([
    [a, -1],
    [b, -1],
  ]);
  expect(rows.snapshot()).toEqual([]);
});

it("sends only changed handles across the worker boundary after the first frontier", () => {
  const counts = new Counts(wasm);
  const mirror = new WeightedRows();
  const first = Array.from({ length: 1000 }, (_, i): [unknown[], number] => [
    [i],
    1,
  ]);
  mirror.applyUpdates(counts.advance(first));
  const before = mirror.snapshot();
  const changed = counts.advance([
    [[11], -1],
    [[12], 2],
    [[1000], 1],
    [[1001], 1],
    [[1001], -1],
  ]);
  expect(changed).toEqual([
    [12, 0],
    [13, 3],
    [1001, 1, [1000]],
  ]);
  mirror.applyUpdates(changed);
  const after = mirror.snapshot();
  expect(after).toHaveLength(1002);
  expect(after[0]).toBe(before[0]);
  expect(after[11]).toBe(before[12]);
  expect(after[13]).toBe(before[12]);
  expect(after.at(-1)).toEqual([1000]);
  mirror.applyUpdates(
    counts.advance([
      [[11], 1],
      [[1001], 1],
    ]),
  );
  expect(mirror.snapshot().slice(-2)).toEqual([[11], [1001]]);
});
