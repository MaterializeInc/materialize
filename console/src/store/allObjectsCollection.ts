// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtomValue, useStore } from "jotai";
import React from "react";

import { DatabaseObject } from "~/api/materialize/objects";
import {
  createSubscribeCollection,
  useRows,
} from "~/api/materialize/subscribeCollection";
import { createAtomFedCollectionSession } from "~/api/materialize/subscribeSession";
import catalog from "~/ddir/catalog.ddp?raw";
import { pair, Relations } from "~/ddir/relations";
import { allObjects } from "~/store/allObjects";
import { syncEngineCacheScopeLoadableAtom } from "~/store/syncEngineCache";

export const allObjectsCollection = createSubscribeCollection<DatabaseObject>({
  id: "all-objects",
  getKey: (object) => object.id,
  persistName: "all-objects",
});

export function useSubscribeToAllObjectsCollection() {
  const store = useStore();
  React.useEffect(() => {
    const session = createAtomFedCollectionSession({
      store,
      sourceAtom: allObjects,
      target: allObjectsCollection,
      scopeAtom: syncEngineCacheScopeLoadableAtom,
    });
    return session.destroy;
  }, [store]);
}

/**
 * Drop-in replacement for `useAllObjects`, returning the same
 * `{ data, snapshotComplete, isError }` shape sourced from the collection.
 */
export function useAllObjectsLive() {
  const data = useRows(allObjectsCollection);
  const status = useAtomValue(allObjectsCollection.statusAtom);
  return React.useMemo(
    () => ({
      data: data ?? [],
      snapshotComplete: status.snapshotComplete,
      error: status.error,
      isError: Boolean(status.error),
    }),
    [data, status],
  );
}

export function useClusterObjectsLive(
  clusterId: string,
  objectTypes: readonly string[],
) {
  const objects = useRows(allObjectsCollection);
  const project = React.useMemo(() => {
    const plan = new Relations(catalog);
    const { id } = plan;
    let previous: DatabaseObject[] = [];
    return (
      rows: DatabaseObject[],
      cluster: string,
      kinds: readonly string[],
    ) => {
      plan.update({
        objects: rows.map((o, i) =>
          pair(id(o.id), `tuple(${id(o.clusterId)},${id(o.objectType)},${i})`),
        ),
        cluster: [pair(id(cluster), 1)],
        kinds: kinds.map((k) => pair(id(k), 1)),
      });
      const next = Array.from(plan.read("members"), ([, i]) => rows[i]);
      if (JSON.stringify(previous) !== JSON.stringify(next)) previous = next;
      return previous;
    };
  }, []);
  const data = React.useMemo(
    () => project(objects ?? [], clusterId, objectTypes),
    [objects, clusterId, objectTypes, project],
  );
  const status = useAtomValue(allObjectsCollection.statusAtom);
  return {
    data,
    snapshotComplete: status.snapshotComplete,
    isError: Boolean(status.error),
  };
}
