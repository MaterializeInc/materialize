// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { MenuItem } from "@chakra-ui/react";
import React from "react";

import { AppConfigSwitch } from "~/config/AppConfigSwitch";

import { useOpenQuickstart, useQuickstartTracking } from "./store";
import { useIsQuickstartAvailable } from "./useIsQuickstartAvailable";

const QuickstartMenuButton = () => {
  const tracking = useQuickstartTracking();
  const isAvailable = useIsQuickstartAvailable();
  const openQuickstart = useOpenQuickstart();

  if (!isAvailable) return null;

  return (
    <MenuItem
      fontWeight="medium"
      onClick={() => {
        tracking.opened("profile_menu");
        openQuickstart();
      }}
      data-testid="quickstart-menu-item"
    >
      Quickstart
    </MenuItem>
  );
};

/**
 * The quickstart's entry in the profile menu. It is always there, so the tour
 * can be reopened after its navigation bar item has gone.
 */
export const QuickstartMenuItem = () => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? null : <QuickstartMenuButton />
      }
      selfManagedConfigElement={<QuickstartMenuButton />}
    />
  );
};
