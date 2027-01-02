// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Keyed } from "./relations";

it("chooses the last write in each closed batch and retracts deleted keys", () => {
  const table = new Keyed<number>();
  table.apply([
    ["x", 0],
    ["y", 1],
    ["x", 2],
  ]);
  expect(Object.fromEntries(table.rows)).toEqual({ x: 2, y: 1 });
  table.apply([
    ["x", undefined],
    ["y", 3],
    ["z", 4],
    ["z", undefined],
  ]);
  expect([...table.rows]).toEqual([["y", 3]]);
  table.apply([["x", 5]]);
  expect([...table.rows]).toEqual([
    ["y", 3],
    ["x", 5],
  ]);
});
