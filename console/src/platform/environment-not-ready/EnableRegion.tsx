// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { HStack, Spinner, Text, useTheme, VStack } from "@chakra-ui/react";
import { useAtom } from "jotai";
import React from "react";
import { Link, Navigate, useMatch } from "react-router-dom";

import { useSegment } from "~/analytics/segment";
import { useTrackOnce } from "~/analytics/useTrackOnce";
import { hasDatabaseAccessPermission } from "~/api/auth";
import ErrorBox from "~/components/ErrorBox";
import { RegionSelectorForm } from "~/components/RegionSelectorForm";
import TextLink from "~/components/TextLink";
import { User } from "~/external-library-wrappers/frontegg";
import { useFlags } from "~/hooks/useFlags";
import docUrls from "~/mz-doc-urls.json";
import CreateEnvironmentButton from "~/platform/environment-not-ready/CreateEnvironmentButton";
import useCreateEnvironment from "~/platform/environment-not-ready/useCreateEnvironment";
import {
  BYOC_PATH,
  environmentNotReadyPath,
  homePagePath,
} from "~/platform/routeHelpers";
import { cloudRegionsSelector, regionIdToSlug } from "~/store/cloudRegions";
import {
  currentRegionIdAtom,
  useEnvironmentsWithHealth,
} from "~/store/environments";
import { MaterializeTheme } from "~/theme";

import ContactSalesCta from "./ContactSalesCta";
import CreateEnvironmentWarning from "./CreateEnvironmentWarning";

const LoadingState = () => (
  <HStack width="100%" justifyContent="center">
    <Spinner />
  </HStack>
);

const EnableRegionContent = ({ user }: { user: User }) => {
  const { colors } = useTheme<MaterializeTheme>();
  const environments = useEnvironmentsWithHealth();
  const { creatingRegionId, createRegion } = useCreateEnvironment();
  const [currentRegionId] = useAtom(currentRegionIdAtom);
  const [cloudRegions] = useAtom(cloudRegionsSelector);
  const flags = useFlags();
  const { track } = useSegment();
  // Behind the setup dialog, nobody is viewing this page or being stopped here.
  const isSettingUp = !!useMatch(
    `${environmentNotReadyPath}/creating-environment`,
  );
  const trackOnce = useTrackOnce({ isPaused: isSettingUp });

  const availableRegions = Array.from(cloudRegions.keys());

  const [selectedRegion, setSelectedRegion] = React.useState<string | null>(
    null,
  );

  const canAccessDatabase = hasDatabaseAccessPermission(user);
  const showsRegionPicker =
    canAccessDatabase &&
    Array.from(environments.values()).every((e) => e.state === "disabled");

  // A layout effect, so that it's sent before the button's events.
  React.useLayoutEffect(() => {
    if (!canAccessDatabase) {
      trackOnce("Enable Region Unavailable", { reason: "no_database_access" });
    } else if (showsRegionPicker) {
      trackOnce("Enable Region Viewed");
    }
  }, [canAccessDatabase, showsRegionPicker, trackOnce]);

  if (!canAccessDatabase) {
    return (
      <VStack spacing={4} align="flex-start" maxWidth="500px">
        <Text as="h1" textStyle="heading-lg">
          You don&apos;t have database access
        </Text>
        <Text
          textStyle="text-base"
          fontSize="16px"
          color={colors.foreground.secondary}
        >
          Ask an organization admin to grant you access.
        </Text>
      </VStack>
    );
  }

  if (showsRegionPicker) {
    return (
      <VStack
        spacing={10}
        alignItems="flex-start"
        width={{ sm: "80%", md: "500px" }}
      >
        <VStack spacing={4} align="flex-start">
          <Text as="h1" textStyle="heading-lg">
            Welcome to Materialize
          </Text>
          <Text
            textStyle="text-base"
            fontSize="16px"
            color={colors.foreground.secondary}
          >
            To get started, enable a region. A region is a dedicated Materialize
            environment that runs in the cloud provider region you choose.
          </Text>
          <Text
            textStyle="text-base"
            fontSize="16px"
            color={colors.foreground.secondary}
          >
            Every new region starts with a default <code>M.1-pico</code>{" "}
            quickstart cluster for trying out Materialize. This cluster accrues
            a{" "}
            <TextLink
              href={docUrls["/docs/administration/billing/"]}
              target="_blank"
              rel="noopener"
            >
              baseline cost
            </TextLink>{" "}
            from the moment the region is enabled, until you drop it.
          </Text>
          <Text
            as="h4"
            textStyle="text-base"
            fontSize="16px"
            color={colors.foreground.secondary}
          >
            Where would you like to run your Materialize environment?
          </Text>
        </VStack>
        <VStack spacing={8} alignItems="flex-start" width="100%">
          <RegionSelectorForm
            options={availableRegions}
            onChange={(regionId) => {
              setSelectedRegion(regionId);
              track("Enable Region Selected", { regionId });
            }}
          />
          <HStack
            alignItems="flex-end"
            justifyContent="space-between"
            width="100%"
          >
            <ContactSalesCta />
            <CreateEnvironmentButton
              regionId={selectedRegion}
              createRegion={createRegion}
              creatingRegionId={creatingRegionId}
              trackOnce={trackOnce}
              size="md"
              variant="primary"
              user={user}
            />
          </HStack>
          {flags["byoc-setup-cdx-22"] && (
            <Text textStyle="text-base" color={colors.foreground.secondary}>
              Want to run Materialize in your own cloud account?{" "}
              <TextLink as={Link} to={BYOC_PATH}>
                Bring Your Own Cloud
              </TextLink>
            </Text>
          )}
        </VStack>
      </VStack>
    );
  } else {
    const currentEnvironment = environments.get(currentRegionId)!;

    switch (currentEnvironment.state) {
      case "unknown":
        return (
          <ErrorBox message="We are having trouble connecting to your Materialize region" />
        );
      case "creating":
        return <Navigate to="../creating-environment" />;
      case "enabled":
        switch (currentEnvironment.status.health) {
          case "pending":
            return <LoadingState />;
          case "booting":
            return <Navigate to="../creating-environment" />;
          case "blocked":
          case "crashed":
          case "healthy":
            return (
              <Navigate
                to={homePagePath(regionIdToSlug(currentRegionId))}
                replace
              />
            );
          default:
            return <LoadingState />;
        }
      case "disabled":
        return (
          <VStack spacing={4} align="flex-start" maxWidth="500px">
            <Text as="h1" textStyle="heading-lg">
              {currentRegionId} disabled
            </Text>
            <Text
              as="h4"
              textStyle="text-base"
              fontSize="16px"
              color={colors.foreground.secondary}
            >
              Your {currentRegionId} region is currently disabled. Would you
              like to enable it?
            </Text>
            <CreateEnvironmentWarning />
            <CreateEnvironmentButton
              regionId={currentRegionId}
              createRegion={createRegion}
              creatingRegionId={creatingRegionId}
              trackOnce={trackOnce}
              size="lg"
              user={user}
            />
          </VStack>
        );
    }
  }
};

const EnableRegion = ({ user }: { user: User }) => {
  return (
    <VStack
      spacing={6}
      h="full"
      w="full"
      alignItems="center"
      justifyContent="center"
      data-testid="enable-region"
    >
      <EnableRegionContent user={user} />
    </VStack>
  );
};

export default EnableRegion;
