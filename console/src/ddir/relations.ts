// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { wasm } from "./module";
import { Runtime } from "./runtime";
import upsert from "./upsert.ddp?raw";

export type Inputs = Parameters<Runtime["advance"]>[0];
const encoder = new TextEncoder();
export const bytes = (s: string) => `list(${encoder.encode(s)})`;
export const pair = (key: number, value: number | string) =>
  `${key} val=${value}`;

export function routeSegments(pathname: string) {
  const path = pathname.replace(/\/+$/, "") || "/";
  const segments = [pair(0, bytes(path))];
  for (
    let end = path.lastIndexOf("/");
    end > 0;
    end = path.lastIndexOf("/", end - 1)
  ) {
    segments.push(pair(segments.length, bytes(path.slice(0, end))));
  }
  return segments;
}

/** Holds opaque host values while the dataflow chooses their current row handles. */
export class Keyed<T> {
  private engine = new Runtime(wasm, upsert);
  private serial = 0;
  private ids = new Map<string, number>();
  private names = new Map<number, string>();
  private previous: string[] = [];
  readonly rows = new Map<string, T>();

  apply(writes: Iterable<[string, T | undefined]>) {
    const inputs: Inputs = this.previous.map((row) => ["write", row, -1]);
    const pulse: string[] = [];
    const removed = new Set<number>();
    const payloads = new Map<number, T>();
    for (const [key, value] of writes) {
      let id = this.ids.get(key);
      if (id === undefined) {
        if (value === undefined) continue;
        id = ++this.serial;
        this.ids.set(key, id);
        this.names.set(id, key);
      }
      if (value === undefined) removed.add(id);
      else removed.delete(id);
      const ref = ++this.serial;
      if (value !== undefined) payloads.set(ref, value);
      pulse.push(pair(id, `tuple(${ref},${value === undefined ? 0 : ref})`));
    }
    if (!pulse.length) return false;
    for (const row of pulse) inputs.push(["write", row, 1]);
    const changes = this.engine.advance(inputs);
    this.previous = pulse;
    for (const [, id, ref, diff] of changes) {
      if (diff < 0) removed.add(id);
      else {
        removed.delete(id);
        this.rows.set(this.names.get(id)!, payloads.get(ref)!);
      }
    }
    for (const id of removed) {
      const key = this.names.get(id)!;
      this.rows.delete(key);
      this.names.delete(id);
      this.ids.delete(key);
    }
    return !!changes.length;
  }
}

/** Incremental set inputs for views backed by snapshot APIs. Outputs are integer pairs. */
export class Relations {
  private engine: Runtime;
  private inputs = new InputSets();
  private outputs = new Map<string, Map<string, [number, number]>>();
  private symbols = new Map<string, number>();
  private labels = [""];
  constructor(program: string) {
    this.engine = new Runtime(wasm, program);
  }
  id = (s: string | null | undefined) => {
    if (s == null) return 0;
    let id = this.symbols.get(s);
    if (id === undefined) {
      id = this.labels.push(s) - 1;
      this.symbols.set(s, id);
    }
    return id;
  };
  label = (id: number) => this.labels[id];
  read(name: string) {
    return this.outputs.get(name)?.values() ?? [];
  }
  update(input: Record<string, Iterable<string>>) {
    return this.advance(this.inputs.diff(input));
  }
  /** Supply signed changes only for input names that are never passed to update. */
  advance(inputs: Inputs) {
    const changed = new Set<string>();
    if (!inputs.length) return changed;
    for (const [name, k, v, diff] of this.engine.advance(inputs)) {
      let table = this.outputs.get(name);
      if (!table) {
        table = new Map();
        this.outputs.set(name, table);
      }
      const key = k + " " + v;
      if (diff < 0) table.delete(key);
      else table.set(key, [k, v]);
      changed.add(name);
    }
    return changed;
  }
}

export class InputSets {
  private inputs = new Map<string, Set<string>>();
  diff(input: Record<string, Iterable<string>>) {
    const inputs: Inputs = [];
    for (const [name, rows] of Object.entries(input)) {
      const before = this.inputs.get(name) ?? new Set();
      const next = new Set(rows);
      for (const row of before)
        if (!next.has(row)) inputs.push([name, row, -1]);
      for (const row of next) if (!before.has(row)) inputs.push([name, row, 1]);
      this.inputs.set(name, next);
    }
    return inputs;
  }
}
