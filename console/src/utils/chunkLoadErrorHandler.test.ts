// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  addChunkLoadErrorListener,
  loadOptionalChunk,
} from "./chunkLoadErrorHandler";

type PreloadErrorEvent = Event & { payload: Error };

// Vite's loader dispatches this event for a failed import, then rejects the
// import with the same error.
const failToLoad = (error: Error): PreloadErrorEvent => {
  const event = new Event("vite:preloadError", {
    cancelable: true,
  }) as PreloadErrorEvent;
  event.payload = error;
  window.dispatchEvent(event);
  return event;
};

// Safari names no file, so failures can only be told apart by their objects.
const safariError = () => new TypeError("Importing a module script failed.");

// The handler decides a task after the event.
const nextTask = () => new Promise((resolve) => setTimeout(resolve));

describe("addChunkLoadErrorListener", () => {
  const reload = vi.fn();

  beforeAll(() => {
    vi.stubGlobal("location", { ...window.location, reload });
    addChunkLoadErrorListener();
  });

  afterAll(() => {
    vi.unstubAllGlobals();
  });

  beforeEach(() => {
    reload.mockClear();
  });

  it("reloads the page when a chunk fails to load", async () => {
    failToLoad(safariError());
    await nextTask();

    expect(reload).toHaveBeenCalledOnce();
  });

  it("leaves an optional chunk's failure to its importer", async () => {
    let event: PreloadErrorEvent | undefined;
    await loadOptionalChunk(async () => {
      event = failToLoad(safariError());
      throw event.payload;
    }).catch(() => undefined);
    await nextTask();

    expect(reload).not.toHaveBeenCalled();
    // Not cancelled, so the import still rejects and the fallback runs.
    expect(event?.defaultPrevented).toBe(false);
  });

  it("still reloads for another chunk while an optional one loads", async () => {
    let finishOptional = () => {};
    const optional = loadOptionalChunk(
      () =>
        new Promise<void>((resolve) => {
          finishOptional = resolve;
        }),
    );
    failToLoad(safariError());
    await nextTask();
    finishOptional();
    await optional;

    expect(reload).toHaveBeenCalledOnce();
  });
});
