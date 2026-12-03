// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Atom, atom, createStore } from "jotai";
import { unwrap } from "jotai/utils";

type Loadable<Value> =
  | { state: "loading" }
  | { state: "hasError"; error: unknown }
  | { state: "hasData"; data: Awaited<Value> };

const LOADING: Loadable<unknown> = { state: "loading" };

/**
 * Wraps an async atom so reads return its loading, error or data state.
 *
 * NOTE: The first read of a promise returns loading even if it has settled.
 * The data follows a tick later.
 */
export function loadable<Value>(anAtom: Atom<Value>): Atom<Loadable<Value>> {
  const unwrappedAtom = unwrap(anAtom, () => LOADING);
  return atom((get) => {
    try {
      const data = get(unwrappedAtom);
      if (data === LOADING) return LOADING as Loadable<Value>;
      return { state: "hasData", data: data as Awaited<Value> };
    } catch (error) {
      return { state: "hasError", error };
    }
  });
}

let store = createStore();

/**
 * Returns the current Jotai store. Note that it's not safe to subscribe directly to the
 * store, since we create a new store instance when you switch organization.
 */
export function getStore() {
  return store;
}

/**
 * Creates a new Jotai store in module scope, resetting all global state.
 * This function won't actually change the value used by the provider, you probably want
 * ResetStoreContext instead.
 */
export function resetStore() {
  store = createStore();
}
