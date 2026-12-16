// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { isQuakeConsoleHotkey } from "./quakeConsoleHotkey";

const key = (overrides: Partial<KeyboardEventInit>) =>
  new KeyboardEvent("keydown", { code: "Backquote", ...overrides });

describe("isQuakeConsoleHotkey", () => {
  it("matches backquote with ctrl or cmd", () => {
    expect(isQuakeConsoleHotkey(key({ ctrlKey: true }))).toBe(true);
    expect(isQuakeConsoleHotkey(key({ metaKey: true }))).toBe(true);
  });

  it("ignores a bare backquote, other keys, and extra modifiers", () => {
    expect(isQuakeConsoleHotkey(key({}))).toBe(false);
    expect(isQuakeConsoleHotkey(key({ ctrlKey: true, code: "KeyK" }))).toBe(
      false,
    );
    expect(isQuakeConsoleHotkey(key({ ctrlKey: true, shiftKey: true }))).toBe(
      false,
    );
    expect(isQuakeConsoleHotkey(key({ ctrlKey: true, altKey: true }))).toBe(
      false,
    );
    expect(isQuakeConsoleHotkey(key({ ctrlKey: true, metaKey: true }))).toBe(
      false,
    );
  });
});
