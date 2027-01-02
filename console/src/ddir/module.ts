// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import url from "./ddir.wasm?url";

const response = await fetch(url);
if (!response.ok) throw Error("DDIR asset unavailable");
export const wasm = await WebAssembly.compile(await response.arrayBuffer());
