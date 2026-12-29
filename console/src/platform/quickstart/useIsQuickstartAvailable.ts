// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { useAtomValue } from "jotai";

import { useFlags } from "~/hooks/useFlags";
import { loadable } from "~/jotai";
import { currentEnvironmentState } from "~/store/environments";
import { isCurrentOrganizationBlockedAtom } from "~/store/organization";

const organizationBlocked = loadable(isCurrentOrganizationBlockedAtom);

/**
 * Whether to offer the tour: flag on, a healthy environment and an
 * organization that is not blocked. A crashed environment does not count.
 */
export function useIsQuickstartAvailable() {
  const flags = useFlags();
  const environment = useAtomValue(currentEnvironmentState);
  const blocked = useAtomValue(organizationBlocked);
  return (
    Boolean(flags["quickstart-guide"]) &&
    environment?.state === "enabled" &&
    environment.status.health === "healthy" &&
    blocked.state === "hasData" &&
    blocked.data === false
  );
}
