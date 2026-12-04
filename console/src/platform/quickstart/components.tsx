// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * Small presentational pieces shared by the quickstart's screens.
 */

import {
  Box,
  BoxProps,
  HStack,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { keyframes } from "@emotion/react";
import React from "react";

import { CheckmarkIcon } from "~/icons";
import SyntaxHighlightedBlock from "~/platform/shell/SyntaxHighlightedBlock";
import { MaterializeTheme } from "~/theme";

const pulse = keyframes`
  0%, 100% { opacity: 1; }
  50% { opacity: 0.35; }
`;

const REDUCED_MOTION = "@media (prefers-reduced-motion: reduce)";

/** A green dot that pulses, for something that is updating by itself. */
export const LiveDot = (props: BoxProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Box
      aria-hidden
      flexShrink={0}
      width="2"
      height="2"
      borderRadius="full"
      bg={colors.accent.green}
      animation={`${pulse} 1.6s ease-in-out infinite`}
      sx={{ [REDUCED_MOTION]: { animation: "none" } }}
      {...props}
    />
  );
};

/** A short green label with a pulsing dot, e.g. "Streaming". */
export const LiveLabel = ({ children }: React.PropsWithChildren) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <HStack spacing="1.5" flexShrink={0}>
      <LiveDot />
      <Text textStyle="text-small-heavy" color={colors.accent.darkGreen}>
        {children}
      </Text>
    </HStack>
  );
};

export interface FlashProps extends BoxProps {
  /** The element flashes whenever this changes after the first render. */
  value: unknown;
  /** Also flashes when it first appears, for a row that just arrived. */
  flashOnMount?: boolean;
}

/** Briefly tints its background when `value` changes, to draw the eye to a live update. */
export const Flash = ({
  value,
  flashOnMount = false,
  children,
  ...props
}: FlashProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const [generation, setGeneration] = React.useState(flashOnMount ? 1 : 0);
  const isFirstRender = React.useRef(true);

  React.useEffect(() => {
    if (isFirstRender.current) {
      isFirstRender.current = false;
      return;
    }
    setGeneration((g) => g + 1);
  }, [value]);

  const flash = React.useMemo(
    () => keyframes`
      from { background-color: color-mix(in srgb, ${colors.accent.brightPurple} 16%, transparent); }
      to { background-color: transparent; }
    `,
    [colors],
  );

  return (
    <Box
      // A new key restarts the animation.
      key={generation}
      animation={generation > 0 ? `${flash} 1.4s ease-out` : undefined}
      sx={{ [REDUCED_MOTION]: { animation: "none" } }}
      {...props}
    >
      {children}
    </Box>
  );
};

/**
 * A SQL statement, highlighted the way the SQL shell highlights it.
 */
export const SqlBlock = ({ children }: { children: string }) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Box
      px="4"
      py="3"
      borderWidth="1px"
      borderColor={colors.border.primary}
      borderRadius="lg"
      bg={colors.background.secondary}
      overflowX="auto"
      // Lets keyboard users scroll the statement.
      tabIndex={0}
      data-testid="quickstart-sql"
    >
      <SyntaxHighlightedBlock
        value={children}
        containerProps={{
          display: "block",
          bg: "transparent",
          p: "0",
          fontSize: "xs",
        }}
      />
    </Box>
  );
};

/** A green check with a line of text, shown once a step's statement has run. */
export const DoneNote = ({ children }: React.PropsWithChildren) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <HStack spacing="2" color={colors.accent.darkGreen} role="status">
      <CheckmarkIcon aria-hidden boxSize="4" color="currentColor" />
      <Text textStyle="text-ui-med">{children}</Text>
    </HStack>
  );
};

/** A dashed placeholder for a result that does not exist yet. */
export const EmptyPanel = ({
  title,
  children,
}: React.PropsWithChildren<{ title: string }>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack
      alignItems="flex-start"
      spacing="2"
      p="6"
      borderWidth="1px"
      borderStyle="dashed"
      borderColor={colors.border.secondary}
      borderRadius="xl"
    >
      <Text textStyle="text-ui-med">{title}</Text>
      <Text textStyle="text-base" color={colors.foreground.secondary}>
        {children}
      </Text>
    </VStack>
  );
};
