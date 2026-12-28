// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useMemo } from "react";

import type {
  LiveObjectHydration,
  ReplicaObjectHydrationState,
} from "~/api/materialize/cluster/hydrationHistory";
import type { ReplicaObjectSize } from "~/api/materialize/cluster/largestMaintainedQueries";
import { useRows } from "~/api/materialize/subscribeCollection";
import { allObjectsCollection } from "~/store/allObjectsCollection";

import hydration from "./hydration.ddp?raw";
import { bytes, pair, Relations } from "./relations";
import replicas from "./replicas.ddp?raw";

export function useHydrationCounts(
  rows: ReplicaObjectHydrationState[] | undefined,
  keys: string,
) {
  const plan = useMemo(() => new Relations(hydration), []);
  return useMemo(() => {
    const ids = keys.split(",").filter(Boolean);
    const { id, label } = plan;
    plan.update({
      replicas: ids.map((r) => pair(id(r), 1)),
      state: (rows ?? []).map((r) =>
        pair(
          id(r.replicaId),
          `tuple(${id(r.objectId)},${Number(r.isHydrated)})`,
        ),
      ),
    });
    const totals = new Map(plan.read("totals"));
    const finished = new Map(plan.read("finished"));
    const result = new Map(
      ids.map((r) => [
        r,
        {
          objectCount: totals.get(id(r)) ?? 0,
          hydratedCount: finished.get(id(r)) ?? 0,
          unhydratedObjectIds: [] as string[],
        },
      ]),
    );
    for (const [r, o] of plan.read("pending"))
      result.get(label(r))!.unhydratedObjectIds.push(label(o));
    return result;
  }, [keys, rows, plan]);
}

export function useReplicaNames(
  sizes?: ReplicaObjectSize[],
  hydrations?: LiveObjectHydration[],
) {
  const objects = useRows(allObjectsCollection);
  const plan = useMemo(() => new Relations(replicas), []);
  return useMemo(() => {
    const { id } = plan;
    const lookup = new Map<number, ReplicaObjectSize>();
    plan.update({
      catalog: (objects ?? []).map((o, i) => pair(id(o.id), i + 1)),
      dataflows: (hydrations ?? []).map((h, i) => pair(i, id(h.objectId))),
      sizes: (sizes ?? []).map((s) => {
        const key = id(s.objectId);
        lookup.set(key, s);
        return pair(
          key,
          `tuple(${Number(s.size === null)},${s.size ?? 0},${bytes(s.objectId)})`,
        );
      }),
    });
    const joined = Array.from(plan.read("names"), ([key, ref]) => ({
      key,
      object: objects?.[ref - 1],
    }));
    return {
      sizes: sizes
        ? joined
            .map(({ key, object }) => ({ size: lookup.get(key)!, object }))
            .sort(
              (a, b) =>
                (b.size.size ?? -1) - (a.size.size ?? -1) ||
                a.size.objectId.localeCompare(b.size.objectId),
            )
        : [],
      hydrations: hydrations
        ? joined
            .map(({ key, object }) => ({ hydration: hydrations[key], object }))
            .sort(
              (a, b) =>
                a.hydration.installedAt.valueOf() -
                  b.hydration.installedAt.valueOf() ||
                a.hydration.globalId.localeCompare(b.hydration.globalId),
            )
        : [],
    };
  }, [objects, plan, sizes, hydrations]);
}
