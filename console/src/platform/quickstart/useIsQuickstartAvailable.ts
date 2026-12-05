// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtomValue } from "jotai";

import {
  currentEnvironmentState,
  isEnvironmentReady,
} from "~/store/environments";
import { isCurrentOrganizationBlockedAtom } from "~/store/organization";

/** Whether the current environment can run the quickstart. */
export function useIsQuickstartAvailable() {
  const environment = useAtomValue(currentEnvironmentState);
  const isOrganizationBlocked = useAtomValue(isCurrentOrganizationBlockedAtom);
  return isEnvironmentReady(environment) && !isOrganizationBlocked;
}
