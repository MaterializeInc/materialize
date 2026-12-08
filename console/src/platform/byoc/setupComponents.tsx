// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

// The BYOC setup design's layout. It lives here, not in `formComponentsV2`,
// so the other wizards keep their current look.

import {
  Box,
  Circle,
  Flex,
  FormControl,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  Input,
  InputProps,
  StackDivider,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import React, { forwardRef, PropsWithChildren } from "react";

import { MaterializeTheme } from "~/theme";

export const SetupContainer = ({ children }: PropsWithChildren) => (
  <VStack align="stretch" spacing={6} px={4} my={10}>
    {children}
  </VStack>
);

export const SetupSteps = ({ children }: PropsWithChildren) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack
      align="stretch"
      spacing={6}
      divider={<StackDivider borderColor={colors.border.primary} />}
    >
      {children}
    </VStack>
  );
};

export interface SetupStepProps {
  number: number;
  title: string;
  description?: React.ReactNode;
}

export const SetupStep = ({
  number,
  title,
  description,
  children,
}: PropsWithChildren<SetupStepProps>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Flex gap={3} align="flex-start">
      <Circle
        size={6}
        flexShrink={0}
        bg={colors.background.tertiary}
        color={colors.foreground.secondary}
        textStyle="text-small-heavy"
      >
        {number}
      </Circle>
      <VStack align="stretch" spacing={4} flex={1} minW={0}>
        <Box>
          <Text as="h2" textStyle="heading-xs">
            {title}
          </Text>
          {description && (
            <Text
              mt={1}
              textStyle="text-base"
              color={colors.foreground.secondary}
            >
              {description}
            </Text>
          )}
        </Box>
        {children}
      </VStack>
    </Flex>
  );
};

export interface SetupFieldProps {
  label: string;
  /** Shown under the input. An error replaces it. */
  message?: React.ReactNode;
  error?: string;
  isRequired?: boolean;
}

export const SetupField = ({
  label,
  message,
  error,
  isRequired,
  children,
}: PropsWithChildren<SetupFieldProps>) => (
  <FormControl isInvalid={!!error} isRequired={isRequired}>
    <Flex direction="column" gap={1.5}>
      <FormLabel m={0} textStyle="text-ui-med">
        {label}
      </FormLabel>
      {children}
      {error ? (
        <FormErrorMessage mt={0}>{error}</FormErrorMessage>
      ) : (
        message && <FormHelperText mt={0}>{message}</FormHelperText>
      )}
    </Flex>
  </FormControl>
);

/** An input for an identifier, range or other value the user copies in. */
export const MonoInput = forwardRef<HTMLInputElement, InputProps>(
  (props, ref) => <Input ref={ref} textStyle="monospace" {...props} />,
);
