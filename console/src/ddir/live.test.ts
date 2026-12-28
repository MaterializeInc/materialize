// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { QueryClient, QueryObserver } from "@tanstack/react-query";

import { Bag, Delta } from "./bag";
import { startReads, subscribeRead } from "./live";
import { wasm } from "./module";

const send = vi.fn();
const disconnect = vi.fn();
const sockets: TestSocket[] = [];
class TestSocket extends EventTarget {
  constructor() {
    super();
    sockets.push(this);
  }
  receive(type: string, payload: unknown) {
    this.dispatchEvent(
      new MessageEvent("message", { data: JSON.stringify({ type, payload }) }),
    );
  }
  send = send;
  close = disconnect;
}

class TestWorker {
  bags = new Map<number, Bag>();
  onmessage?: (msg: { data: unknown }) => void;
  postMessage({ id, batch }: { id: number; batch?: Delta[] }) {
    if (!batch) return this.bags.delete(id);
    const bag = this.bags.get(id) ?? new Bag(wasm);
    this.bags.set(id, bag);
    if (batch.length) bag.apply(batch);
    this.onmessage?.({ data: { id, rows: bag.snapshot() } });
  }
  terminate() {
    this.bags.clear();
  }
}

it("shares subscriptions across query labels and releases after the last observer", async () => {
  vi.stubGlobal("Worker", TestWorker);
  vi.stubGlobal("WebSocket", TestSocket);
  const client = new QueryClient();
  const stop = startReads(client, () => () => {});
  const observe = (label: string) => {
    const queryKey = [label];
    return new QueryObserver(client, {
      queryKey,
      queryFn: async () => {
        const value = await subscribeRead({
          queryKey,
          statement: { query: `select 1\n/*console_query='${label}'*/` },
          sessionVariables: {},
          timeout: 5000,
          httpAddress: "localhost",
        });
        return value?.rows ?? [];
      },
    });
  };
  try {
    const a = observe("one"),
      b = observe("two");
    const offA = a.subscribe(() => {}),
      offB = b.subscribe(() => {});
    expect(sockets).toHaveLength(1);
    sockets[0].receive("ReadyForQuery", "I");
    expect(send).toHaveBeenCalledTimes(1);
    expect(JSON.parse(send.mock.calls[0][0]).queries[0].query).toContain(
      "SUBSCRIBE (select 1",
    );
    const row = (...payload: unknown[]) => sockets[0].receive("Row", payload);
    row("10", true, null, null);
    row("10", false, "2", "x");
    expect(a.getCurrentResult().data).toBeUndefined();
    row("11", true, null, null);
    await vi.waitFor(() =>
      expect(b.getCurrentResult().data).toEqual([["x"], ["x"]]),
    );
    offA();
    expect(disconnect).not.toHaveBeenCalled();
    row("11", "f", "-2", "x");
    row("11", "f", "1", "y");
    row("12", "t", null, null);
    await vi.waitFor(() => expect(b.getCurrentResult().data).toEqual([["y"]]));
    expect(send).toHaveBeenCalledTimes(1);
    offB();
    expect(disconnect).toHaveBeenCalledTimes(1);
  } finally {
    stop();
    client.clear();
    vi.unstubAllGlobals();
  }
});

it.each(["release", "error"])(
  "handles a pending snapshot on %s",
  async (reason) => {
    vi.stubGlobal("Worker", TestWorker);
    vi.stubGlobal("WebSocket", TestSocket);
    const client = new QueryClient();
    const stop = startReads(client, () => () => {});
    try {
      const queryKey = ["pending"];
      client.setQueryData(queryKey, []);
      const pending = subscribeRead({
        queryKey,
        statement: { query: "select 1" },
        sessionVariables: {},
        timeout: 5000,
        httpAddress: "localhost",
      });
      if (reason === "release") {
        stop();
        await expect(pending).rejects.toMatchObject({ name: "AbortError" });
      } else {
        sockets.at(-1)!.receive("Error", { message: "unsupported" });
        await expect(pending).resolves.toBeUndefined();
      }
    } finally {
      stop();
      client.clear();
      vi.unstubAllGlobals();
    }
  },
);
