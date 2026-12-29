// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";

// Errors from optional chunks that failed to load. Their importers handle
// such a failure, so it must not reload the page: if the chunk keeps failing,
// every reload would fail again.
const optionalChunkErrors = new WeakSet<object>();

/**
 * Loads a chunk the page works without. If it fails to load, the returned
 * promise rejects and the page is not reloaded; the caller must handle the
 * failure.
 */
export async function loadOptionalChunk<T>(load: () => Promise<T>): Promise<T> {
  try {
    return await load();
  } catch (error) {
    if (error instanceof Object) optionalChunkErrors.add(error);
    throw error;
  }
}

export function addChunkLoadErrorListener() {
  // Vite triggers this event if it fails to load a chunk, which can happen when we deploy
  // during a user's session,then they try to load a chunk that no longer exists in the
  // current deployment.
  // https://vitejs.dev/guide/build.html#load-error-handling
  window.addEventListener("vite:preloadError", (event) => {
    const error: unknown = event.payload;
    // Vite rejects the import with this same error right after the event.
    // An optional chunk's loader sees that rejection before the next task, so
    // the decision waits a task, and is skipped only for that loader's own
    // error. The event is not cancelled, so the import still fails and its
    // importer's fallback takes over.
    setTimeout(() => {
      if (error instanceof Object && optionalChunkErrors.has(error)) return;
      Sentry.captureException(error);
      window.location.reload();
    });
  });
}
