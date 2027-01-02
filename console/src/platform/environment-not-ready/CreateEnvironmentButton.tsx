// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Button,
  ButtonProps,
  ModalBody,
  ModalCloseButton,
  ModalContent,
  ModalFooter,
  ModalHeader,
  ModalOverlay,
  Spinner,
  Text,
  useDisclosure,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { useAtom, useAtomValue } from "jotai";
import React from "react";

import { useSegment } from "~/analytics/segment";
import { type TrackOnce } from "~/analytics/useTrackOnce";
import { hasEnvironmentWritePermission } from "~/api/auth";
import { Modal } from "~/components/Modal";
import { User } from "~/external-library-wrappers/__mocks__/frontegg";
import { useFlags } from "~/hooks/useFlags";
import { CreateRegion } from "~/platform/environment-not-ready/useCreateEnvironment";
import {
  environmentsWithHealth,
  numTotalEnvironmentsState,
} from "~/store/environments";
import { MaterializeTheme } from "~/theme";

import CreateEnvironmentWarning from "./CreateEnvironmentWarning";

interface Props extends ButtonProps {
  regionId: string | null;
  createRegion: CreateRegion;
  creatingRegionId?: string;
  // Comes from the page, because this button remounts when the layout changes.
  trackOnce: TrackOnce;
  user: User;
}

const CreateEnvironmentModal = ({
  regionId,
  createRegion,
  onClose,
}: {
  regionId: string | null;
  createRegion: CreateRegion;
  onClose: () => void;
}) => {
  const { shadows, colors } = useTheme<MaterializeTheme>();

  const onClick = () => {
    createRegion(regionId!);
    onClose();
  };

  return (
    <Modal isOpen onClose={onClose}>
      <ModalOverlay />
      <ModalContent shadow={shadows.level4}>
        <ModalHeader p="4" borderBottom={`1px solid ${colors.border.primary}`}>
          Enable {regionId} region
        </ModalHeader>
        <ModalCloseButton />
        <ModalBody>
          <VStack spacing="4">
            <Text
              textStyle="text-base"
              color={colors.foreground.primary}
              lineHeight="20px"
            >
              Are you sure you want to enable your <strong>{regionId}</strong>{" "}
              region?
            </Text>
            <CreateEnvironmentWarning />
          </VStack>
        </ModalBody>
        <ModalFooter>
          <Button type="submit" variant="primary" size="sm" onClick={onClick}>
            Enable region
          </Button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
};

type DisabledReason =
  | "not_admin"
  | "max_environments"
  | "region_status_unknown"
  | "no_region_selected";

const DISABLED_MESSAGES: Record<DisabledReason, string> = {
  not_admin: "Only admins can enable new regions.",
  max_environments:
    "You have already enabled the maximum allowed number of regions for your account. Contact support to raise your limit.",
  region_status_unknown:
    "We couldn't check the status of your other regions. Try again in a few minutes.",
  no_region_selected: "Select a region to continue.",
};

/*
 * Button that creates an environment for given region.
 * Creation is handled by the useCreateEnvironment hook,
 * createRegion and creatingRegionId should be passed down from there.
 * Has some default button styling but you can override it with whatever.
 */
const CreateEnvironmentButton = (props: Props) => {
  const flags = useFlags();
  const { colors } = useTheme<MaterializeTheme>();
  const { track } = useSegment();
  const messageId = React.useId();
  const canWriteEnvironments = hasEnvironmentWritePermission(props.user);
  const [numTotalEnvironments] = useAtom(numTotalEnvironmentsState);
  const {
    isOpen: isConfirmOpen,
    onOpen: onConfirmOpen,
    onClose: onConfirmClose,
  } = useDisclosure();
  const {
    regionId: selectedRegionId,
    creatingRegionId,
    createRegion,
    trackOnce,
    ...buttonProps
  } = props;

  const creatingThisRegion = creatingRegionId === selectedRegionId;
  const exceededMaxEnvironments =
    numTotalEnvironments !== undefined &&
    numTotalEnvironments >= flags["max-environments"];
  // Regions with an unknown status count toward the limit, but may be disabled.
  const environments = useAtomValue(environmentsWithHealth);
  const numUnknownEnvironments = Array.from(
    environments?.values() ?? [],
  ).filter((environment) => environment.state === "unknown").length;
  const isLimitConfirmed =
    numTotalEnvironments !== undefined &&
    numTotalEnvironments - numUnknownEnvironments >= flags["max-environments"];

  let disabledReason: DisabledReason | undefined;
  if (creatingThisRegion) disabledReason = undefined;
  else if (!canWriteEnvironments) disabledReason = "not_admin";
  else if (isLimitConfirmed) disabledReason = "max_environments";
  else if (exceededMaxEnvironments) disabledReason = "region_status_unknown";
  else if (selectedRegionId === null) disabledReason = "no_region_selected";

  React.useEffect(() => {
    // Every visit starts with no region selected, so that isn't worth an event.
    if (!disabledReason || disabledReason === "no_region_selected") return;
    trackOnce("Enable Region Unavailable", { reason: disabledReason });
  }, [disabledReason, trackOnce]);

  const isFirstRegion = numTotalEnvironments === 0;

  const onClick = () => {
    track("Enable Region Clicked", {
      regionId: selectedRegionId,
      // Left out if the only other regions have an unknown status.
      isFirstRegion:
        isFirstRegion ||
        (numTotalEnvironments === numUnknownEnvironments ? undefined : false),
    });
    // Unless this is the first region for the organization, ask for additional
    // confirmation that the user intends to enable the region, to minimize the
    // chance of a user accidentally accruing charges for an unnecessary region.
    if (isFirstRegion) {
      createRegion(selectedRegionId!);
    } else {
      onConfirmOpen();
    }
  };

  return (
    <>
      <VStack alignSelf="flex-end" alignItems="flex-start" spacing="2">
        {/* Keeps its line when empty, so the button doesn't move on selection. */}
        <Text
          id={messageId}
          textStyle="text-small"
          color={colors.foreground.secondary}
          // Wraps to the width of the button.
          width="min-content"
          minWidth="100%"
          minHeight="4"
        >
          {disabledReason && DISABLED_MESSAGES[disabledReason]}
        </Text>
        <Button
          {...buttonProps}
          isLoading={creatingThisRegion}
          spinner={<Spinner size="sm" />}
          variant="primary"
          isDisabled={!!disabledReason || creatingThisRegion}
          onClick={onClick}
          title={disabledReason ? undefined : `Enable ${selectedRegionId}`}
          aria-describedby={disabledReason ? messageId : undefined}
        >
          Get started with Materialize
        </Button>
      </VStack>
      {isConfirmOpen && (
        <CreateEnvironmentModal
          regionId={selectedRegionId}
          createRegion={createRegion}
          onClose={onConfirmClose}
        />
      )}
    </>
  );
};

export default CreateEnvironmentButton;
