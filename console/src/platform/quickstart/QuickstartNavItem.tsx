// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  chakra,
  HStack,
  Icon,
  Text,
  useDisclosure,
  useTheme,
} from "@chakra-ui/react";
import { useAtomValue } from "jotai";
import React from "react";

import { AppConfigSwitch } from "~/config/AppConfigSwitch";
import { User } from "~/external-library-wrappers/frontegg";
import { NAV_HOVER_STYLES } from "~/layouts/constants";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
} from "~/store/environments";
import { MaterializeTheme } from "~/theme";

import { QuickstartModal } from "./QuickstartModal";
import { DEFAULT_SCENARIO } from "./scenario";
import { useIsQuickstartAvailable } from "./useIsQuickstartAvailable";

const OpenQuickstart = React.createContext<(() => void) | undefined>(undefined);

interface QuickstartProviderProps {
  canCreate: boolean;
  returnFocusRef?: React.RefObject<HTMLButtonElement>;
}

const CloudQuickstart = ({
  user,
  returnFocusRef,
  canCreate,
  children,
}: React.PropsWithChildren<QuickstartProviderProps & { user: User }>) => {
  const regionId = useAtomValue(currentRegionIdAtom);
  const environment = useAtomValue(currentEnvironmentState);
  const available = useIsQuickstartAvailable();
  const { isOpen, onOpen, onClose } = useDisclosure();
  const enabled = available && environment?.state === "enabled";
  return (
    <OpenQuickstart.Provider value={enabled ? onOpen : undefined}>
      {children}
      {enabled && (
        <QuickstartModal
          key={JSON.stringify([user.tenantId, user.id, regionId])}
          finalFocusRef={returnFocusRef}
          isOpen={isOpen}
          onClose={onClose}
          scenario={DEFAULT_SCENARIO}
          scope={{ userId: user.id, organizationId: user.tenantId, regionId }}
          canCreate={canCreate}
          promptDetails={{
            user: user.email,
            sqlAddress: environment.sqlAddress,
            httpAddress: environment.httpAddress,
          }}
        />
      )}
    </OpenQuickstart.Provider>
  );
};

// The menu can disappear on click or resize. Keep the dialog in the navigation bar.
export const QuickstartProvider = ({
  children,
  ...props
}: React.PropsWithChildren<QuickstartProviderProps>) => (
  <AppConfigSwitch
    cloudConfigElement={({ runtimeConfig }) =>
      runtimeConfig.isImpersonating ? (
        children
      ) : (
        <CloudQuickstart user={runtimeConfig.user} {...props}>
          {children}
        </CloudQuickstart>
      )
    }
    selfManagedConfigElement={children}
  />
);

export const QuickstartNavItem = ({
  isCollapsed,
  closeMenu,
  buttonRef,
}: {
  buttonRef?: React.RefObject<HTMLButtonElement>;
  isCollapsed?: boolean;
  closeMenu?: () => void;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  const onOpen = React.useContext(OpenQuickstart);
  if (!onOpen) return null;
  return (
    <chakra.button
      ref={buttonRef}
      type="button"
      aria-label={isCollapsed ? "Quickstart" : undefined}
      aria-haspopup="dialog"
      onClick={() => {
        closeMenu?.();
        onOpen();
      }}
      mx="2"
      width={isCollapsed ? undefined : "calc(100% - 16px)"}
      textAlign="left"
      borderRadius="lg"
      color={colors.foreground.primary}
      transition="all 0.2s"
      _hover={NAV_HOVER_STYLES}
    >
      <HStack spacing="2" px="2" py="1">
        <Icon
          viewBox="0 0 16 16"
          boxSize="4"
          fill="none"
          color={colors.foreground.tertiary}
        >
          <path
            d="M3 13.5V2.5m0 1h8.5L9.8 6l1.7 2.5H3"
            stroke="currentColor"
            strokeWidth="1.33"
            strokeLinecap="round"
            strokeLinejoin="round"
          />
        </Icon>
        {!isCollapsed && <Text textStyle="text-ui-med">Quickstart</Text>}
      </HStack>
    </chakra.button>
  );
};
