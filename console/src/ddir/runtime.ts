// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

interface Ddir {
  memory: WebAssembly.Memory;
  input: (length: number) => number;
  reply: () => number;
  reply_len: () => number;
  load: (width: number) => number;
  release: () => number;
  run: () => number;
}

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const CHANGE = /^app\t(\w+)\t(-?\d+) val=(\S+) time=\d+(?: diff=(-?\d+))?$/;

export class Runtime {
  private wasm: Ddir;
  private time = 0;
  constructor(module: WebAssembly.Module, program: string) {
    this.wasm = new WebAssembly.Instance(module, {}).exports as unknown as Ddir;
    const outputs = this.call("load", "app\n" + program);

    for (const line of outputs.trim().split("\n")) {
      const [kind, name, key, value] = line.split("\t");
      if (kind !== "output") continue;
      if (key !== "Int" || (value !== "Int" && name !== "html"))
        throw Error("Expected integer pairs");
      this.call("release", "app::" + name);
    }
  }
  private call(command: "load" | "release" | "run", text: string) {
    const data = encoder.encode(text);
    const at = this.wasm.input(data.length);
    new Uint8Array(this.wasm.memory.buffer, at, data.length).set(data);
    const reply = () =>
      decoder.decode(
        new Uint8Array(
          this.wasm.memory.buffer,
          this.wasm.reply(),
          this.wasm.reply_len(),
        ),
      );
    try {
      if (!this.wasm[command](1)) return reply();
    } catch (error) {
      throw Error(reply() || String(error));
    }
    throw Error(reply());
  }

  changes(inputs: [string, string, number][]) {
    const now = ++this.time;
    const lines = [
      String(now),
      ...inputs.map(
        ([name, row, diff]) => `app\t${name}\t${now}\t${row} diff=${diff}`,
      ),
    ];
    const reply = this.call("run", lines.join("\n"));
    const sums = new Map<string, number>();
    for (const line of reply.split("\n")) {
      if (!line) continue;
      const match = CHANGE.exec(line);
      if (!match) throw Error("Unexpected DDIR update");
      const [, name, key, value, diff] = match;
      const tuple = [name, key, value].join(" ");
      sums.set(tuple, (sums.get(tuple) ?? 0) + Number(diff ?? 1));
    }

    const changes: [string, number, string, number][] = [];
    for (const [tuple, diff] of sums) {
      if (!diff) continue;
      if (Math.abs(diff) !== 1) throw Error("Expected a set");
      const [name, k, value] = tuple.split(" ");
      changes.push([name, Number(k), value, diff]);
    }
    return changes.sort((a, b) => a[3] - b[3]);
  }

  advance(
    inputs: [string, string, number][],
  ): [string, number, number, number][] {
    return this.changes(inputs).map(([name, k, value, diff]) => [
      name,
      k,
      Number(value),
      diff,
    ]);
  }
}
