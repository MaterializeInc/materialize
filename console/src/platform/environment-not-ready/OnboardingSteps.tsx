// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  Box,
  Button,
  Flex,
  HStack,
  Spinner,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { useAtomValue } from "jotai";
import React from "react";
import { Link, Navigate, useParams } from "react-router-dom";

import TextLink from "~/components/TextLink";
import { regionPath } from "~/platform/routeHelpers";
import { currentEnvironmentState, useRegionSlug } from "~/store/environments";
import { MaterializeTheme } from "~/theme";
import { assert } from "~/util";

import { TUTORIAL_KEYS, TUTORIAL_SLIDES } from "./constants";
import ContactSalesCta from "./ContactSalesCta";
import { TutorialKey } from "./types";
import { onboardingPath } from "./utils";

export const OnboardingSteps = () => {
  const { colors } = useTheme<MaterializeTheme>();
  const environment = useAtomValue(currentEnvironmentState);
  const { step } = useParams<{ step: TutorialKey }>();
  const regionSlug = useRegionSlug();
  assert(step);

  const tutorialIndex = TUTORIAL_KEYS.findIndex((k) => step === k);
  if (tutorialIndex === -1) {
    // React Router ignores `navigate` calls made during the first render.
    return <Navigate to=".." />;
  }
  const lastStep = tutorialIndex === TUTORIAL_KEYS.length - 1;
  const slide = TUTORIAL_SLIDES[step];
  const nextSlide = TUTORIAL_KEYS[tutorialIndex + 1];
  const environmentReady =
    environment?.state === "enabled" && environment.status.health === "healthy";
  return (
    <Flex
      width="100%"
      minHeight="100%"
      flexShrink="0"
      alignItems="center"
      justifyContent="center"
      overflowX="clip"
    >
      <Flex
        alignItems="center"
        flexDir={{ base: "column-reverse", xl: "row" }}
        gap={{ base: 8, xl: 24 }}
        justifyContent={{
          base: "center",
          xl: "space-between",
        }}
        px={{ base: 8, xl: 16 }}
        width="100%"
        maxWidth="1500px"
      >
        <VStack
          alignItems="flex-start"
          justifyContent="space-between"
          px={{ base: 8, xl: 0 }}
          width="100%"
          spacing="0"
        >
          <TextLink as={Link} to="../creating-environment" mb="6">
            &larr; Back to environment setup
          </TextLink>
          <Box minW="300px" height="280px">
            <Flex gap="2" marginBottom="10" h="2">
              {TUTORIAL_KEYS.map((key, i) => {
                const isActive = tutorialIndex === i;
                return (
                  <Box
                    key={key}
                    as={Link}
                    to={onboardingPath(TUTORIAL_KEYS[i])}
                    h="2"
                    w="2"
                    rounded="full"
                    background={
                      isActive
                        ? colors.accent.brightPurple
                        : colors.background.tertiary
                    }
                    transition="all .2s"
                  />
                );
              })}
            </Flex>
            <Text as="h2" textStyle="heading-lg">
              {slide.title}
            </Text>
            <Text
              my="4"
              fontSize="16px"
              lineHeight="28px"
              textStyle="text-base"
            >
              {slide.text}
            </Text>
          </Box>
          <Text fontSize="xs" color="foreground.secondary" mb="2">
            Next:
          </Text>
          <HStack spacing="4" alignItems="center">
            <NextButton
              buttonText={slide.buttonText}
              lastStep={lastStep}
              environmentReady={environmentReady}
              nextSlideKey={nextSlide}
            />
            {environmentReady && !lastStep && (
              <Button
                as={Link}
                to={regionPath(regionSlug)}
                variant="primary"
                size="md"
              >
                Navigate to Console &rarr;
              </Button>
            )}
          </HStack>
          <ContactSalesCta mt="6" />
        </VStack>
        <Box
          as="img"
          src={slide.image.src}
          alt={slide.image.src}
          height="auto"
          maxHeight={{ base: "auto", lg: "400px", xl: "540px" }}
          px={{ base: "8", xl: "0" }}
          width={{ base: "100%", lg: "auto", xl: "auto" }}
          maxWidth={{ xl: "55%" }}
        />
      </Flex>
    </Flex>
  );
};

const NextButton = (props: {
  buttonText: string;
  lastStep: boolean;
  environmentReady: boolean;
  nextSlideKey: TutorialKey;
}) => {
  const regionSlug = useRegionSlug();

  if (!props.lastStep) {
    return (
      <Button
        variant="primary"
        as={Link}
        to={onboardingPath(props.nextSlideKey)}
      >
        {props.buttonText} &rarr;
      </Button>
    );
  }
  if (props.environmentReady) {
    return (
      <Button as={Link} to={regionPath(regionSlug)} variant="primary">
        Open console &rarr;
      </Button>
    );
  }

  return (
    <Button variant="primary" isDisabled>
      <Spinner mr="2" size="sm" /> Open Console &rarr;
    </Button>
  );
};
