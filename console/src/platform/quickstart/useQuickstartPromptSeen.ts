// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtom } from "jotai";
import { atomWithStorage } from "jotai/utils";

/**
 * Whether this browser has already been offered the quickstart.
 *
 * The storage key predates the quickstart: it belonged to the welcome dialog
 * the quickstart replaced. It is kept so that people who dismissed that
 * dialog are not prompted again.
 */
const quickstartPromptSeenAtom = atomWithStorage(
  "welcomeDialogSeen",
  false,
  undefined,
  {
    getOnInit: true,
  },
);

export const useQuickstartPromptSeen = () => {
  return useAtom(quickstartPromptSeenAtom);
};
