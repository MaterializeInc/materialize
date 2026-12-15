// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";

// Optional chunks being loaded now, by the name of the file each is built
// from, with how many loads of it are in flight. Their importers handle a
// failure to load them, so such a failure must not reload the page: if the
// chunk keeps failing, every reload would fail again.
const optionalLoads = new Map<string, number>();

/**
 * Loads a chunk the page works without, named by the file it is built from
 * (`AuthBackdropLayers` for `AuthBackdropLayers.tsx`). If it fails to load,
 * the returned promise rejects and the page is not reloaded; the caller must
 * handle the failure.
 */
export async function loadOptionalChunk<T>(
  name: string,
  load: () => Promise<T>,
): Promise<T> {
  optionalLoads.set(name, (optionalLoads.get(name) ?? 0) + 1);
  try {
    return await load();
  } finally {
    const count = (optionalLoads.get(name) ?? 1) - 1;
    if (count > 0) optionalLoads.set(name, count);
    else optionalLoads.delete(name);
  }
}

// Whether a failure belongs to an optional chunk being loaded. Chrome and
// Firefox name the file they could not fetch, and Vite names a built chunk
// `<name>-<hash>.js`. Safari names no file; then the failure is taken to be
// the optional chunk's while one is loading, unless it names another script.
const isOptionalChunkError = (error: unknown) => {
  if (optionalLoads.size === 0) return false;
  const message = error instanceof Error ? error.message : String(error);
  const names = [...optionalLoads.keys()];
  if (names.some((name) => message.includes(`/${name}-`))) return true;
  return !/\.(js|css)\b/.test(message);
};

export function addChunkLoadErrorListener() {
  // Vite triggers this event if it fails to load a chunk, which can happen when we deploy
  // during a user's session,then they try to load a chunk that no longer exists in the
  // current deployment.
  // https://vitejs.dev/guide/build.html#load-error-handling
  window.addEventListener("vite:preloadError", (event) => {
    // The event is not cancelled, so the import still fails and its
    // importer's fallback takes over.
    if (isOptionalChunkError(event.payload)) return;
    Sentry.captureException(event.payload);
    window.location.reload();
  });
}
