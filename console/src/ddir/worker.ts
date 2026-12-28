// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import wasmUrl from "./ddir.wasm?url";

export function serve<T>(
  start: (module: WebAssembly.Module) => { advance: (data: T) => unknown },
) {
  const engine = fetch(wasmUrl).then(async (response) => {
    if (!response.ok) throw Error("DDIR asset unavailable");
    return start(await WebAssembly.compile(await response.arrayBuffer()));
  });
  let failed = false;
  self.onmessage = async ({ data }: MessageEvent<T>) => {
    try {
      const instance = await engine;
      if (!failed) self.postMessage(instance.advance(data));
    } catch (error) {
      if (!failed) self.postMessage({ changes: [], failure: String(error) });
      failed = true;
    }
  };
}
