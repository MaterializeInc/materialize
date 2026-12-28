// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import bag from "./bag.ddp?raw";
import { Runtime } from "./runtime";

export type Delta = [unknown[], number];
export class Bag {
  private runtime: Runtime;
  private ids = new Map<string, number>();
  private rows = new Map<number, unknown[]>();
  private weights = new Map<number, number>();
  private next = 0;
  constructor(module: WebAssembly.Module) {
    this.runtime = new Runtime(module, bag);
  }
  apply(batch: Delta[]) {
    const touched = new Set<number>();
    const changes = this.runtime.advance(
      batch.map(([row, weight]) => {
        if (!Number.isSafeInteger(weight))
          throw Error("Invalid differential weight");
        const key = JSON.stringify(row);
        let id = this.ids.get(key);
        if (id === undefined) {
          id = ++this.next;
          this.ids.set(key, id);
          this.rows.set(id, row);
        }
        touched.add(id);
        return ["change", id + " val=0", weight];
      }),
    );
    for (const [, id, n, diff] of changes) {
      if (diff > 0) this.weights.set(id, n);
      else this.weights.delete(id);
    }
    for (const id of touched) {
      if (!this.weights.has(id)) {
        this.ids.delete(JSON.stringify(this.rows.get(id)));
        this.rows.delete(id);
      }
    }
    return changes.length > 0;
  }
  snapshot() {
    const rows: unknown[][] = [];
    for (const [id, row] of this.rows) {
      const weight = this.weights.get(id)!;
      for (let i = 0; i < weight; i++) rows.push(row);
    }
    return rows;
  }
}
