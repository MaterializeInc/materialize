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
  BoxProps,
  Flex,
  FormErrorMessage,
  FormHelperText,
  FormLabel,
  Grid,
  GridProps,
  Text,
  useTheme,
} from "@chakra-ui/react";
import React from "react";

import { MaterializeTheme } from "~/theme";

const FORM_COLUMN_GAP = 60;

export interface FormSectionProps extends BoxProps {
  title: string;
  variant?: "narrow" | "full-page";
}

export const FormSection = ({
  title,
  children,
  ...props
}: React.PropsWithChildren<FormSectionProps>) => {
  const { colors } = useTheme<MaterializeTheme>();
  const variant = props.variant ?? "full-page";

  return (
    <Box mb={variant === "full-page" ? "10" : "2"} {...props}>
      <Text
        as="legend"
        textStyle="heading-xs"
        color={colors.foreground.tertiary}
        mb={variant === "full-page" ? "6" : "4"}
      >
        {title}
      </Text>
      {children}
    </Box>
  );
};

export const GutterContainer = ({ children }: React.PropsWithChildren) => {
  return (
    <Flex
      justifyContent="center"
      position="absolute"
      right={`-${FORM_COLUMN_GAP}px`}
      width={`${FORM_COLUMN_GAP}px`}
      height={`${FORM_COLUMN_GAP}px`}
      p="0"
    >
      {children}
    </Flex>
  );
};

export interface InlineLabeledInputProps {
  error?: string;
  label: string;
  message?: React.ReactNode;
  required?: boolean;
}

export const InlineInputContainer = (props: GridProps) => {
  return (
    <Grid
      templateColumns="min-content minmax(auto, 320px)"
      columnGap="6"
      justifyContent="space-between"
      alignItems="start"
      width="100%"
      position="relative"
      {...props}
    />
  );
};

export const InlineLabeledInput = ({
  children,
  error,
  label,
  message,
  required,
}: React.PropsWithChildren<InlineLabeledInputProps>) => {
  return (
    <InlineInputContainer>
      <FormLabel variant="inline" mt="2" lineHeight="16px">
        {label}
        {required ? "*" : ""}
      </FormLabel>
      {children}
      <Box gridColumn="2">
        {message && <FormHelperText>{message}</FormHelperText>}
        <FormErrorMessage>{error}</FormErrorMessage>
      </Box>
    </InlineInputContainer>
  );
};
