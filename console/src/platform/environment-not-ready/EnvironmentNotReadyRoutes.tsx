// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Text, useLatestRef, VStack } from "@chakra-ui/react";
import { useAtomValue } from "jotai";
import React from "react";
import { Link, Navigate, Route } from "react-router-dom";

import TextLink from "~/components/TextLink";
import { User } from "~/external-library-wrappers/frontegg";
import { useToast } from "~/hooks/useToast";
import { BaseLayout } from "~/layouts/BaseLayout";
import { regionPath } from "~/platform/routeHelpers";
import { SentryRoutes } from "~/sentry";
import {
  currentRegionIdAtom,
  useEnvironmentsWithHealth,
  useRegionSlug,
} from "~/store/environments";

import { CreatingEnvironment } from "./CreatingEnvironment";
import EnableRegion from "./EnableRegion";
import { OnboardingSteps } from "./OnboardingSteps";

const REGION_READY_TOAST_ID = "region-ready-toast";

const RegionReadyToastBody = (props: {
  currentRegionId: string;
  regionPath: string;
}) => {
  return (
    <VStack>
      <Text textStyle="text-ui-med">{props.currentRegionId} is ready!</Text>
      <TextLink textStyle="text-small" as={Link} to={props.regionPath}>
        Go to Materialize Console &rarr;
      </TextLink>
    </VStack>
  );
};

/**
 * Pops a toast when the current region becomes healthy while the user is
 * still in the environment-not-ready flow. Renders nothing.
 */
const RegionReadyToast = () => {
  const toast = useToast();
  const regionSlug = useRegionSlug();
  const environments = useEnvironmentsWithHealth();
  const currentRegionId = useAtomValue(currentRegionIdAtom);
  const currentEnvironment = environments.get(currentRegionId);

  // The toast reference isn't stable, so the unmount cleanup reads it through
  // a ref instead of depending on it directly.
  const toastRef = useLatestRef(toast);

  React.useEffect(() => {
    if (
      currentEnvironment &&
      currentEnvironment.state === "enabled" &&
      currentEnvironment.status.health === "healthy" &&
      !toast.isActive(REGION_READY_TOAST_ID)
    ) {
      toast({
        id: REGION_READY_TOAST_ID,
        duration: null, // keep it open
        position: "top-right",
        description: (
          <RegionReadyToastBody
            currentRegionId={currentRegionId}
            regionPath={regionPath(regionSlug)}
          />
        ),
      });
    }
  }, [currentEnvironment, currentRegionId, regionSlug, toast]);

  React.useEffect(() => {
    // Any toast instance can close the toast, since they share Chakra's
    // global toast store.
    const closeToast = toastRef.current.close;
    return () => {
      // Close the toast when this component unmounts
      closeToast(REGION_READY_TOAST_ID);
    };
  }, [toastRef]);

  return null;
};

const NoNavBar = () => null;

const WithAccountNav = (props: { children: React.ReactNode }) => (
  // The welcome dialog is suppressed here because this flow has its own
  // region-ready affordances (the toast and the "Open console" button), which
  // the dialog would cover.
  <BaseLayout hideWelcomeDialog accountOnlyNav>
    {props.children}
  </BaseLayout>
);

export const EnvironmentNotReadyRoutes = ({ user }: { user: User }) => {
  return (
    <SentryRoutes>
      <Route
        path="enable-region"
        element={
          <WithAccountNav>
            <EnableRegion user={user} />
          </WithAccountNav>
        }
      />
      <Route
        path="creating-environment"
        element={
          // Full window, with no nav or footer: the profile menu is on the
          // page itself.
          <BaseLayout hideWelcomeDialog hideFooter navBarOverride={NoNavBar}>
            <CreatingEnvironment user={user} />
          </BaseLayout>
        }
      />
      <Route
        path=":step"
        element={
          <WithAccountNav>
            <RegionReadyToast />
            <OnboardingSteps />
          </WithAccountNav>
        }
      />
      <Route path="*" element={<Navigate to="../enable-region" replace />} />
    </SentryRoutes>
  );
};
