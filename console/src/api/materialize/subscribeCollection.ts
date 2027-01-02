// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { atom, PrimitiveAtom } from "jotai";
import { useSyncExternalStore } from "react";

import { getStore } from "~/jotai";
import storageAvailable from "~/utils/storageAvailable";

import {
  SUBSCRIBE_ERROR_CODE,
  SubscribeError,
  SubscribeState,
} from "./SubscribeManager";

/** Trailing-throttle window for persisting the collection to localStorage. */
const PERSIST_THROTTLE_MS = 1000;

/** localStorage key prefix shared by all sync-engine collection caches. */
const PERSIST_PREFIX = "mz-console:sync-engine:";
/** Bump when a collection's cached row shape changes, to invalidate old caches. */
const PERSIST_VERSION = 1;

/**
 * Cache key for one collection under one auth/region scope, e.g.
 * `mz-console:sync-engine:all-objects|<organizationId>|<regionId>|v1`. Scoping by
 * `scope` keeps one tenant's catalog from seeding another tenant's session on a
 * shared origin.
 */
export function syncEngineCacheKey(name: string, scope: string): string {
  return `${PERSIST_PREFIX}${name}|${scope}|v${PERSIST_VERSION}`;
}

function readPersistedRows<T>(key: string): T[] {
  if (!storageAvailable("localStorage")) return [];
  try {
    const raw = localStorage.getItem(key);
    return raw ? (JSON.parse(raw) as T[]) : [];
  } catch {
    return [];
  }
}

function writePersistedRows<T>(key: string, rows: T[]) {
  if (!storageAvailable("localStorage")) return;
  try {
    localStorage.setItem(key, JSON.stringify(rows));
  } catch {
    // Ignore quota / serialization errors; the cache is best-effort.
  }
}

/** The non-data part of a SubscribeState, mirrored into a jotai atom so consumers
 * keep the existing error/loading semantics while data lives in the collection. */
export interface SubscribeCollectionStatus {
  error: SubscribeError | undefined;
  snapshotComplete: boolean;
  /** Rows from an earlier snapshot are served, and no running subscribe has
   * delivered a newer one yet. */
  isRefreshing: boolean;
}

const IDLE_STATUS: SubscribeCollectionStatus = {
  error: undefined,
  snapshotComplete: false,
  isRefreshing: false,
};

/** The status of a collection that nothing has fed, for a consumer whose
 * collection is not known yet. */
export const idleCollectionStatusAtom = atom(() => IDLE_STATUS);

export interface SubscribeCollection<T extends object> {
  collection: Pick<ReadonlyMap<string, T>, "get" | "has" | "size">;
  subscribe: (notify: () => void) => () => void;
  statusAtom: PrimitiveAtom<SubscribeCollectionStatus>;
  applySnapshot: (state: SubscribeState<T>) => void;
  /** The latest applied rows, including while the collection is paused
   * between subscribers. */
  getRows: () => T[];
  /** Seed the collection from the localStorage cache scoped to `scope`
   * (`organizationId|regionId`) and route future writes to that scoped key.
   * Deferred and scoped on purpose: a constant module-level key would seed one
   * tenant's catalog into another's session after an org or region switch. Only
   * the first call per scope seeds; later calls for the same scope no-op. */
  hydrate: (scope: string) => void;
  /** Drop all rows and pending persistence and return to the loading state,
   * for when the held rows belong to another region's catalog. A later
   * hydrate may still seed the new scope from its cache. */
  reset: () => void;
  /** Stop persisting until a scope resolves again. Scope resolution failing
   * must fail closed: writes aimed at a previous scope's key would store one
   * tenant's rows under another's cache. */
  suspendPersistence: () => void;
}

const idleSubscribe = () => () => {};
const idleRows = () => undefined;
export function useRows<T extends object>(
  source: Pick<SubscribeCollection<T>, "subscribe" | "getRows"> | undefined,
) {
  return useSyncExternalStore(
    source?.subscribe ?? idleSubscribe,
    source?.getRows ?? idleRows,
  );
}

/** Retains a scoped, warm snapshot of a DDIR output across route changes. */
export function createSubscribeCollection<T extends object>(options: {
  id: string;
  getKey: (row: T) => string;
  /** Collection-name segment of the localStorage cache key, e.g. "all-objects".
   * The full key is completed with the auth/region scope in `hydrate`; without a
   * `persistName` the collection is not persisted. */
  persistName?: string;
}): SubscribeCollection<T> {
  const { getKey, persistName } = options;

  // Latest desired full set, keyed. Seeded lazily from the scoped cache in
  // `hydrate`, then kept current by `applySnapshot`.
  let desired = new Map<string, T>();

  const statusAtom = atom<SubscribeCollectionStatus>(IDLE_STATUS);

  let lastSnapshotComplete = false;

  // Full scoped cache key, set on first hydrate; persistence routes here.
  let persistKey: string | undefined;
  // Scope already hydrated, so repeat hydrations for the same scope no-op.
  let hydratedScope: string | undefined;
  // A live SUBSCRIBE snapshot has arrived, so the cache must not overwrite it.
  let liveSnapshotApplied = false;

  const listeners = new Set<() => void>();
  let snapshot: T[] = [];
  const materialize = () => {
    snapshot = Array.from(desired.values());
    for (const notify of listeners) notify();
  };
  const collection = {
    get size() {
      return desired.size;
    },
    get: (key: string) => desired.get(key),
    has: (key: string) => desired.has(key),
  };

  let persistTimer: ReturnType<typeof setTimeout> | undefined;
  const schedulePersist = () => {
    if (!persistKey || persistTimer) return;
    const key = persistKey;
    persistTimer = setTimeout(() => {
      persistTimer = undefined;
      writePersistedRows(key, Array.from(desired.values()));
    }, PERSIST_THROTTLE_MS);
  };

  const writeStatus = (next: SubscribeCollectionStatus) => {
    const store = getStore();
    const current = store.get(statusAtom);
    if (
      current.error !== next.error ||
      current.snapshotComplete !== next.snapshotComplete ||
      current.isRefreshing !== next.isRefreshing
    ) {
      store.set(statusAtom, next);
    }
  };

  const applySnapshot = (state: SubscribeState<T>) => {
    // An empty pre-snapshot carries no data: don't clear cache-seeded state or
    // count it as live (that would block the later, async-scoped hydrate). It
    // does clear a stale error so a reconnect falls back to loading. A socket
    // that closes before its snapshot carries no data either, only its error.
    const isEmptyPreload =
      !state.snapshotComplete &&
      state.data.length === 0 &&
      (!state.error ||
        state.error.code === SUBSCRIBE_ERROR_CODE.CONNECTION_CLOSED);
    if (isEmptyPreload) {
      writeStatus({
        error: state.error,
        snapshotComplete: lastSnapshotComplete,
        isRefreshing: lastSnapshotComplete,
      });
      return;
    }

    liveSnapshotApplied = true;
    desired = new Map(state.data.map((row) => [getKey(row), row]));
    lastSnapshotComplete = state.snapshotComplete;
    materialize();
    // Only cache a complete snapshot, so we never seed from partial state.
    if (state.snapshotComplete) schedulePersist();
    writeStatus({
      error: state.error,
      snapshotComplete: state.snapshotComplete,
      isRefreshing: Boolean(state.resubscribing),
    });
  };

  // Drop this collection's cache entries for every scope but the current one, so
  // a previous tenant's catalog does not linger at rest after a switch.
  const pruneOtherScopes = (currentKey: string) => {
    if (!persistName || !storageAvailable("localStorage")) return;
    const prefix = `${PERSIST_PREFIX}${persistName}|`;
    try {
      const stale: string[] = [];
      for (let i = 0; i < localStorage.length; i++) {
        const key = localStorage.key(i);
        if (key && key.startsWith(prefix) && key !== currentKey)
          stale.push(key);
      }
      stale.forEach((key) => localStorage.removeItem(key));
    } catch {
      // Best-effort cleanup.
    }
  };

  const hydrate = (scope: string) => {
    if (!persistName || hydratedScope === scope) return;
    const scopeChanged = hydratedScope !== undefined;
    hydratedScope = scope;
    persistKey = syncEngineCacheKey(persistName, scope);
    pruneOtherScopes(persistKey);
    if (scopeChanged) {
      // The rows in memory belong to the previous scope: drop them and the
      // pending persist (its timer reads `desired` at fire time).
      if (persistTimer) {
        clearTimeout(persistTimer);
        persistTimer = undefined;
      }
      desired = new Map();
      liveSnapshotApplied = false;
      lastSnapshotComplete = false;
    }
    if (liveSnapshotApplied) {
      // Live data already arrived; don't overwrite it with the cache, but do
      // persist it now that the scoped key is known.
      if (lastSnapshotComplete) schedulePersist();
      return;
    }
    const cached = readPersistedRows<T>(persistKey);
    if (cached.length) {
      desired = new Map(cached.map((row) => [getKey(row), row]));
      // A cached full snapshot counts as complete for the loading gate; the
      // live snapshot refreshes it once it arrives.
      lastSnapshotComplete = true;
    } else if (!scopeChanged) {
      return;
    }
    // On a scope change this also flushes the emptied set, so the collection
    // stops serving the previous scope's rows while the new snapshot loads.
    materialize();
    // Cached rows stand in until the live snapshot arrives.
    writeStatus({
      error: undefined,
      snapshotComplete: lastSnapshotComplete,
      isRefreshing: lastSnapshotComplete,
    });
  };

  const clearPendingPersist = () => {
    if (persistTimer) {
      clearTimeout(persistTimer);
      persistTimer = undefined;
    }
  };

  const reset = () => {
    clearPendingPersist();
    desired = new Map();
    lastSnapshotComplete = false;
    liveSnapshotApplied = false;
    materialize();
    writeStatus({
      error: undefined,
      snapshotComplete: false,
      isRefreshing: false,
    });
  };

  const suspendPersistence = () => {
    clearPendingPersist();
    persistKey = undefined;
    // Allow a later successful resolution to hydrate again, even for the
    // scope whose resolution just failed.
    hydratedScope = undefined;
  };

  return {
    collection,
    statusAtom,
    applySnapshot,
    getRows: () => snapshot,
    subscribe(notify) {
      listeners.add(notify);
      return () => {
        listeners.delete(notify);
      };
    },
    hydrate,
    reset,
    suspendPersistence,
  };
}

export interface ScopedSubscribeCollections<T extends object> {
  /** The collection for `key` under `scope`, created on first use. */
  get: (scope: string, key: string) => SubscribeCollection<T>;
  getKey: (row: T) => string;
}

/**
 * In-memory collections, one per tenant scope (`organizationId|regionId`) and
 * key, such as a cluster id. Keys repeat across environments, so a collection
 * never serves another scope's rows. Rows stay in memory until the scope
 * changes, which makes returning to a page instant. They are not persisted,
 * since an entry per key would have no bound in localStorage.
 */
export function createScopedSubscribeCollections<T extends object>(options: {
  /** Prefix of each collection's id. */
  id: string;
  getKey: (row: T) => string;
}): ScopedSubscribeCollections<T> {
  const { id, getKey } = options;
  const byKey = new Map<string, SubscribeCollection<T>>();
  let currentScope: string | undefined;
  return {
    get: (scope, key) => {
      if (scope !== currentScope) {
        // A return to an earlier scope gets fresh collections, so the dropped
        // ones are never served again.
        byKey.clear();
        currentScope = scope;
      }
      let collection = byKey.get(key);
      if (!collection) {
        collection = createSubscribeCollection<T>({
          id: `${id}|${scope}|${key}`,
          getKey,
        });
        byKey.set(key, collection);
      }
      return collection;
    },
    getKey,
  };
}
