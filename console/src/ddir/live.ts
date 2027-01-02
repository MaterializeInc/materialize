// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import type { Query, QueryClient, QueryKey } from "@tanstack/react-query";

import { MaterializeWebsocket } from "~/api/materialize/MaterializeWebsocket";
import type {
  Column,
  ExtendedRequestItem,
  SessionVariables,
  TabularSqlResult,
} from "~/api/materialize/types";

import { type Delta, type RowUpdate, WeightedRows } from "./bag";
import ownership from "./ownership.ddp?raw";
import { type Inputs, pair, Relations } from "./relations";

type Read = {
  queryKey: QueryKey;
  httpAddress: string;
  statement: ExtendedRequestItem;
  sessionVariables: SessionVariables;
  timeout: number;
};

type Feed = {
  id: number;
  key: string;
  owners: Set<Query>;
  publish: (updates: RowUpdate[]) => void;
  close: () => void;
  fail: () => void;
  snapshot: () => Promise<TabularSqlResult | undefined>;
};

let active: Reads | undefined;
let boot: Promise<void> | undefined;
let started: (() => void) | undefined;

// A suspense query can begin before the authenticated layout commits.
export function prepareReads() {
  boot = new Promise((resolve) => {
    started = resolve;
  });
}

type ObserveOwners = (listener: (ids: string[]) => void) => () => void;
export function startReads(client: QueryClient, observeOwners: ObserveOwners) {
  const reads = new Reads(client, observeOwners);
  active = reads;
  started?.();
  boot = undefined;
  return () => {
    if (active === reads) active = undefined;
    reads.destroy();
  };
}

export async function subscribeRead(request: Read) {
  if (boot) {
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([
      boot,
      new Promise<void>((done) => {
        timer = setTimeout(done, 1000);
      }),
    ]);
    clearTimeout(timer);
  }
  return active?.read(request);
}

export const isLiveRead = (query: { queryHash: string }) =>
  active?.has(query.queryHash);
export function pollUnlessLive(ms: number) {
  return (query: { queryHash: string }) => (isLiveRead(query) ? false : ms);
}

class Reads {
  private serial = 0;
  private worker?: Worker;
  private feeds = new Map<string, Feed>();
  private byId = new Map<number, Feed>();
  private owners = new Map<string, Feed>();
  private unsupported = new WeakSet<Query>();
  private dirty = new Set<Query>();
  private unsubscribe: () => void;

  constructor(
    private client: QueryClient,
    private observeOwners: ObserveOwners,
  ) {
    this.unsubscribe = client.getQueryCache().subscribe(({ type, query }) => {
      if (
        type === "removed" ||
        (type === "observerRemoved" && !query.getObserversCount())
      ) {
        this.release(query);
      } else if (type === "updated" || type === "observerAdded") {
        if (
          this.dirty.has(query) &&
          query.state.fetchStatus === "idle" &&
          query.isActive()
        ) {
          this.refresh(query);
        }
      }
    });
  }

  has(hash: string) {
    return this.owners.has(hash);
  }

  private refresh(query: Query) {
    // Refetch runs the original typed projections over the new local snapshot.
    // An in-flight projection must finish before another one can consume a tick.
    if (query.state.fetchStatus !== "idle" || !query.isActive()) {
      this.dirty.add(query);
      return;
    }
    this.dirty.delete(query);
    void this.client.invalidateQueries(
      { queryKey: query.queryKey, exact: true },
      { cancelRefetch: false },
    );
  }

  private release(query: Query) {
    const feed = this.owners.get(query.queryHash);
    this.dirty.delete(query);
    if (!feed) return;
    this.owners.delete(query.queryHash);
    feed.owners.delete(query);
    if (!feed.owners.size) feed.close();
    query.invalidate();
  }

  destroy() {
    this.unsubscribe();
    for (const feed of this.feeds.values()) feed.close();
    this.worker?.terminate();
    this.dirty.clear();
  }

  read(request: Read) {
    const { queryKey, httpAddress, statement, sessionVariables } = request;
    const query = this.client.getQueryCache().find({ queryKey, exact: true });
    if (!query || this.unsupported.has(query)) return;
    const key = JSON.stringify([
      httpAddress,
      sessionVariables,
      statement.query.replace(/\n\/\*console_query='[\w.-]*'\*\/$/, ""),
      statement.params,
    ]);
    const existing = this.owners.get(query.queryHash);
    if (existing && existing.key !== key) this.release(query);
    const feed = this.feeds.get(key) ?? this.open(key, request);
    feed.owners.add(query);
    this.owners.set(query.queryHash, feed);
    return feed.snapshot();
  }

  private startWorker() {
    const worker = new Worker(new URL("./reads.worker.ts", import.meta.url), {
      type: "module",
    });
    worker.onmessage = ({ data }) => {
      if (data.failure) {
        worker.onerror?.(new ErrorEvent("error"));
        return;
      }
      if (data.updates) this.byId.get(data.id)?.publish(data.updates);
    };
    worker.onerror = () => {
      for (const feed of this.feeds.values()) feed.fail();
      worker.terminate();
      this.worker = undefined;
    };
    return worker;
  }

  private open(
    key: string,
    { statement, httpAddress, sessionVariables, timeout }: Read,
  ): Feed {
    const worker = (this.worker ??= this.startWorker());
    const id = ++this.serial;
    let current: TabularSqlResult | undefined;
    let resolve!: (result: TabularSqlResult | undefined) => void;
    let abort!: () => void;
    const ready = new Promise<TabularSqlResult | undefined>((done, reject) => {
      abort = () =>
        reject(new DOMException("Subscription released", "AbortError"));
      resolve = done;
    });
    const owners = new Set<Query>();
    let columns: Column[] = [];
    let buffer: Delta[] = [];
    let sent = false;
    let progress = 0;
    let unsubscribeOwners: (() => void) | undefined;
    let join: Relations | undefined;
    let ownerColumn = -1;
    const mirror = new WeightedRows();
    function annotate() {
      if (!join) return;
      const owned = new Set(Array.from(join.read("owned"), ([rowId]) => rowId));
      const field = columns.findIndex((c) => c.name === "isOwner");
      publish(
        mirror.snapshot((row, rowId) => {
          const result = row.filter((_, j) => j !== ownerColumn);
          result[field] = owned.has(rowId);
          return result;
        }),
      );
    }
    const publish = (rows: unknown[][]) => {
      const first = !current;
      current = {
        rows,
        tag: "SELECT " + rows.length,
        desc: { columns },
        notices: [],
      };
      if (first) {
        clearTimeout(timer);
        resolve(current);
        // A suspense fetch can precede its observer or never mount at all.
        orphanTimer = setTimeout(() => {
          for (const owner of owners)
            if (!owner.getObserversCount()) this.release(owner);
        }, 5000);
      } else for (const owner of owners) this.refresh(owner);
    };
    const socket = new MaterializeWebsocket({
      httpAddress,
      sessionVariables,
      onReadyForQuery: () => {
        if (sent) return feed.fail();
        sent = true;
        socket.send({
          queries: [
            {
              ...statement,
              query: "SUBSCRIBE (" + statement.query + "\n) WITH (PROGRESS)",
            },
          ],
        });
      },
      onMessage: (message) => {
        if (message.type === "Error") return feed.fail();
        if (message.type === "Rows") {
          columns = message.payload.columns.slice(3);
          ownerColumn = columns.findIndex((c) => c.name === "__ddir_owner");
          if (ownerColumn >= 0) {
            columns.splice(ownerColumn, 1);
            const plan = (join = new Relations(ownership));
            unsubscribeOwners = this.observeOwners((ids) => {
              if (
                plan
                  .update({ allowed: ids.map((k) => pair(plan.id(k), 1)) })
                  .has("owned")
              )
                annotate();
            });
          }
        }
        if (message.type !== "Row") return;
        const [, advanced, diff, ...row] = message.payload;
        if (advanced === true || advanced === "t" || advanced === "true") {
          // PROGRESS starts with the as-of. The next frontier seals the snapshot.
          if (++progress === 2 || (progress > 2 && buffer.length)) {
            worker.postMessage({ id, batch: buffer });
            buffer = [];
          }
        } else buffer.push([row, Number(diff)]);
      },
      onClose: () => {
        if (!current) return feed.fail();
        const queries = [...owners];
        feed.close();
        for (const owner of queries) this.refresh(owner);
      },
    });
    const timer = setTimeout(() => feed.fail(), timeout);
    let orphanTimer: ReturnType<typeof setTimeout> | undefined;
    const feed: Feed = {
      id,
      key,
      owners,
      snapshot: () => (current ? Promise.resolve(current) : ready),
      publish: (updates) => {
        if (join) {
          const inputs: Inputs = [];
          for (const [rowId, count, inserted] of updates) {
            const row = inserted ?? (!count && mirror.row(rowId));
            if (row)
              inputs.push([
                "rows",
                pair(rowId, join.id(String(row[ownerColumn]))),
                count ? 1 : -1,
              ]);
          }
          join.advance(inputs);
        }
        mirror.applyUpdates(updates);
        if (join) annotate();
        else publish(mirror.snapshot());
      },
      close: () => {
        clearTimeout(timer);
        clearTimeout(orphanTimer);
        unsubscribeOwners?.();
        socket.disconnect();
        worker.postMessage({ id });
        this.feeds.delete(key);
        this.byId.delete(id);
        for (const owner of owners) {
          this.owners.delete(owner.queryHash);
          this.dirty.delete(owner);
        }
        abort();
      },
      fail: () => {
        // Only failed subscriptions should fall back to HTTP. A released
        // subscription may belong to a previous identity or environment.
        resolve(undefined);
        for (const owner of owners) this.unsupported.add(owner);
        feed.close();
        if (current) for (const owner of owners) this.refresh(owner);
      },
    };
    this.feeds.set(key, feed);
    this.byId.set(id, feed);
    socket.connect();
    return feed;
  }
}
