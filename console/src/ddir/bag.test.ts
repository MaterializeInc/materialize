// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Bag } from "./bag";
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
