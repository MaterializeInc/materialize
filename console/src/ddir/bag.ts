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
// A single update carries the final count after a sealed batch. Only the
// first appearance of an ID needs to copy its SQL payload across the worker.
export type RowUpdate = [id: number, count: number, row?: unknown[]];

export class Counts {
  private runtime: Runtime;
  private ids = new Map<string, number>();
  private next = 0;
  constructor(module: WebAssembly.Module) {
    this.runtime = new Runtime(module, bag);
  }
  advance(batch: Delta[]): RowUpdate[] {
    if (!batch.length) return [];
    const oldMax = this.next;
    const touched = new Map<number, { key: string; row: unknown[] }>();
    const changes = this.runtime.advance(
      batch.map(([row, weight]) => {
        if (!Number.isSafeInteger(weight))
          throw Error("Invalid differential weight");
        const key = JSON.stringify(row);
        let id = this.ids.get(key);
        if (id === undefined) {
          id = ++this.next;
          this.ids.set(key, id);
        }
        touched.set(id, { key, row });
        return ["change", id + " val=0", weight];
      }),
    );
    const counts = new Map<number, number>();
    for (const [, id, n, diff] of changes) counts.set(id, diff > 0 ? n : 0);
    const updates: RowUpdate[] = [];
    for (const [id, { key, row }] of touched) {
      const count = counts.get(id);
      if (count === undefined) {
        if (id > oldMax) this.ids.delete(key);
        continue;
      }
      if (!count) this.ids.delete(key);
      updates.push(id > oldMax ? [id, count, row] : [id, count]);
    }
    return updates;
  }
}

export class WeightedRows {
  private entries = new Map<number, { row: unknown[]; count: number }>();
  applyUpdates(updates: RowUpdate[]) {
    for (const [id, count, row] of updates) {
      if (!count) this.entries.delete(id);
      else if (row) this.entries.set(id, { row, count });
      else this.entries.get(id)!.count = count;
    }
  }
  row(id: number) {
    return this.entries.get(id)?.row;
  }
  snapshot(project?: (row: unknown[], id: number) => unknown[]) {
    const rows: unknown[][] = [];
    for (const [id, { row, count }] of this.entries) {
      const value = project ? project(row, id) : row;
      for (let i = 0; i < count; i++) rows.push(value);
    }
    return rows;
  }
}

export class Bag extends WeightedRows {
  private counts: Counts;
  constructor(module: WebAssembly.Module) {
    super();
    this.counts = new Counts(module);
  }
  apply(batch: Delta[]) {
    const updates = this.counts.advance(batch);
    this.applyUpdates(updates);
    return updates.length > 0;
  }
}
