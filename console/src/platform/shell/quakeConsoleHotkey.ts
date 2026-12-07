// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * Ctrl+` on every platform, plus Cmd+` where it gets through.
 *
 * NOTE: Ctrl is the primary key on macOS too. Cmd+` was observed not to reach
 * the page in a macOS browser, where the system binds it to cycling windows.
 */
export function isQuakeConsoleHotkey(
  event: Pick<
    KeyboardEvent,
    "code" | "metaKey" | "ctrlKey" | "altKey" | "shiftKey"
  >,
) {
  return (
    event.code === "Backquote" &&
    event.metaKey !== event.ctrlKey &&
    !event.altKey &&
    !event.shiftKey
  );
}
