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

// Vite's loader dispatches this event for a failed import, then rejects it.
type PreloadErrorEvent = Event & { payload: Error };

const failToLoad = (message: string): PreloadErrorEvent => {
  const event = new Event("vite:preloadError", {
    cancelable: true,
  }) as PreloadErrorEvent;
  event.payload = new TypeError(message);
  window.dispatchEvent(event);
  return event;
};

const CHROME_OPTIONAL =
  "Failed to fetch dynamically imported module: https://console.materialize.com/assets/AuthBackdropLayers-D4JFTPC3.js";
const CHROME_OTHER =
  "Failed to fetch dynamically imported module: https://console.materialize.com/assets/ShellPage-a1B2c3.js";
const SAFARI = "Importing a module script failed.";

// Fails while the optional chunk's load is in flight, as Vite's loader does.
const failWhileLoadingOptional = async (message: string) => {
  let event: PreloadErrorEvent | undefined;
  await loadOptionalChunk("AuthBackdropLayers", async () => {
    event = failToLoad(message);
    throw event.payload;
  }).catch(() => undefined);
  return event;
};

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

  it("reloads the page when a chunk fails to load", () => {
    failToLoad(CHROME_OTHER);
    expect(reload).toHaveBeenCalledOnce();
  });

  it.each([
    ["a browser that names the file", CHROME_OPTIONAL],
    ["Safari, which names no file", SAFARI],
  ])(
    "leaves an optional chunk's failure to its importer in %s",
    async (_, message) => {
      const event = await failWhileLoadingOptional(message);

      expect(reload).not.toHaveBeenCalled();
      // Not cancelled, so the import still rejects and the fallback runs.
      expect(event?.defaultPrevented).toBe(false);
    },
  );

  it("still reloads for another chunk while an optional one loads", async () => {
    await failWhileLoadingOptional(CHROME_OTHER);
    expect(reload).toHaveBeenCalledOnce();
  });

  it("reloads again once the optional chunk has loaded", async () => {
    await loadOptionalChunk("AuthBackdropLayers", async () => "loaded");
    failToLoad(SAFARI);
    expect(reload).toHaveBeenCalledOnce();
  });
});
