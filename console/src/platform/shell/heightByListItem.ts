// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

export type HeightCache = Map<number, number>;

const mountedCaches = new Set<HeightCache>();
// Heights left behind by the last list to unmount.
let lastHeights: HeightCache = new Map();

/**
 * Heights for a list that is about to mount, copied from another list of the
 * same history. Each list owns its copy, because two lists mounted at different
 * widths wrap rows differently.
 *
 * Starting from measured heights matters: an unmeasured row counts as 0px, so
 * an empty cache makes the virtualized list render the entire history at once.
 */
export function seedHeightCache(): HeightCache {
  const [mounted] = mountedCaches;
  return new Map(mounted ?? lastHeights);
}

/** Tracks `cache` for `clearListItemHeights` until the returned cleanup runs. */
export function registerHeightCache(cache: HeightCache) {
  mountedCaches.add(cache);
  return () => {
    mountedCaches.delete(cache);
    lastHeights = cache;
  };
}

export function getTotalHeight(heightCache: HeightCache) {
  let sum = 0;
  for (const [_, height] of heightCache) {
    sum += height;
  }

  return sum;
}

export function clearListItemHeights() {
  lastHeights = new Map();
  for (const cache of mountedCaches) {
    cache.clear();
  }
}
