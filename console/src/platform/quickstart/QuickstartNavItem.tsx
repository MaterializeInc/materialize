// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Box, Button, Text, Tooltip, useTheme } from "@chakra-ui/react";
import React from "react";

import { AppConfigSwitch } from "~/config/AppConfigSwitch";
import { CheckmarkIcon, SparklesIcon } from "~/icons";
import { MaterializeTheme } from "~/theme";

import {
  progressLabel,
  useOpenQuickstart,
  useQuickstartProgress,
  useQuickstartTracking,
} from "./store";
import { useIsQuickstartAvailable } from "./useIsQuickstartAvailable";

export interface QuickstartNavItemProps {
  isCollapsed?: boolean;
}

const QuickstartNavButton = ({ isCollapsed }: QuickstartNavItemProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const tracking = useQuickstartTracking();
  const isAvailable = useIsQuickstartAvailable();
  const openQuickstart = useOpenQuickstart();
  const [progress] = useQuickstartProgress();

  if (!isAvailable) return null;

  const label = progressLabel(progress);
  const open = () => {
    tracking.opened("navbar");
    openQuickstart();
  };

  if (isCollapsed) {
    return (
      <Tooltip label="Quickstart">
        <Button
          aria-label="Open the quickstart"
          variant="ghost"
          size="sm"
          px="2"
          mb="2"
          alignSelf="center"
          color={colors.accent.brightPurple}
          onClick={open}
        >
          <SparklesIcon />
        </Button>
      </Tooltip>
    );
  }

  return (
    <Box px="4" mb="4">
      <Button
        width="100%"
        height="auto"
        justifyContent="flex-start"
        gap="2"
        px="3"
        py="2.5"
        borderWidth="1px"
        borderColor={colors.accent.brightPurple}
        borderRadius="lg"
        bg={colors.background.accent}
        color={colors.foreground.primary}
        _hover={{ bg: colors.background.accent, filter: "brightness(0.96)" }}
        variant="unstyled"
        display="flex"
        onClick={open}
        data-testid="quickstart-nav-item"
      >
        <Box color={colors.accent.brightPurple} display="flex" flexShrink={0}>
          <SparklesIcon />
        </Box>
        <Text textStyle="text-ui-med" flex="1" textAlign="left">
          Quickstart
        </Text>
        {label ? (
          <Text
            textStyle="text-small-heavy"
            color={colors.accent.brightPurple}
            sx={{ fontVariantNumeric: "tabular-nums" }}
          >
            {label}
          </Text>
        ) : (
          <Box
            color={colors.accent.green}
            display="flex"
            aria-label="Completed"
          >
            <CheckmarkIcon boxSize="4" color="currentColor" />
          </Box>
        )}
      </Button>
    </Box>
  );
};

/**
 * The quickstart's entry in the navigation bar. It sits above the other
 * items and shows how far along the tour is.
 */
export const QuickstartNavItem = (props: QuickstartNavItemProps) => {
  return (
    <AppConfigSwitch
      cloudConfigElement={({ runtimeConfig }) =>
        runtimeConfig.isImpersonating ? null : (
          <QuickstartNavButton {...props} />
        )
      }
      selfManagedConfigElement={<QuickstartNavButton {...props} />}
    />
  );
};
