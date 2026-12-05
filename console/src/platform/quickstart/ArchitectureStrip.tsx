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
  HStack,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import React from "react";

import { ArrowRightIcon } from "~/icons";
import { MaterializeTheme } from "~/theme";

import { DEMO_SOURCES, LIVE_VIEW_NAME, QUICKSTART_CLUSTER } from "./constants";
import { formatMs, formatRate, SourceRates } from "./liveStats";

/** Where a piece of the architecture stands: not built, built, or being built now. */
export type NodeState = "pending" | "built" | "current";

export interface ArchitectureStripProps {
  sources: NodeState;
  cluster: NodeState;
  view: NodeState;
  index: NodeState;
  consumers: NodeState;
  /** Changes per second on each source, once they are being watched. */
  sourceRates?: SourceRates;
  /** How long the agent's last read took, in milliseconds. */
  agentReadMs?: number;
}

const STATE_LABEL: Record<NodeState, string> = {
  pending: "not built yet",
  built: "built",
  current: "this step",
};

const useNodeStyle = (state: NodeState): BoxProps => {
  const { colors } = useTheme<MaterializeTheme>();
  switch (state) {
    case "current":
      return {
        borderWidth: "2px",
        borderColor: colors.accent.brightPurple,
        bg: colors.background.accent,
        color: colors.foreground.primary,
      };
    case "built":
      return {
        borderWidth: "1px",
        borderColor: colors.border.secondary,
        bg: colors.background.primary,
        color: colors.foreground.primary,
      };
    case "pending":
      return {
        borderWidth: "1px",
        borderStyle: "dashed",
        borderColor: colors.border.secondary,
        bg: colors.background.primary,
        color: colors.foreground.tertiary,
      };
  }
};

const Node = ({
  state,
  name,
  detail,
  metric,
  stacked = false,
  ...props
}: BoxProps & {
  state: NodeState;
  name: string;
  detail: string;
  /** A live measurement shown at the node's right edge. */
  metric?: string;
  /** Puts the detail on its own line. */
  stacked?: boolean;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  const style = useNodeStyle(state);
  return (
    <Box
      px="2.5"
      py={stacked ? "1.5" : "1"}
      borderRadius="lg"
      textStyle="text-small"
      whiteSpace="nowrap"
      {...style}
      {...props}
    >
      {metric && (
        <Text
          as="span"
          float="right"
          ml="3"
          color={colors.foreground.secondary}
          sx={{ fontVariantNumeric: "tabular-nums" }}
        >
          {metric}
        </Text>
      )}
      <Text as="span" fontWeight="600">
        {name}
      </Text>
      {stacked ? (
        <Text
          textStyle="text-small"
          color={
            state === "pending"
              ? colors.foreground.tertiary
              : colors.foreground.secondary
          }
        >
          {detail}
        </Text>
      ) : (
        ` · ${detail}`
      )}
      <Text as="span" srOnly>
        , {STATE_LABEL[state]}
      </Text>
    </Box>
  );
};

const GroupLabel = ({ children }: React.PropsWithChildren) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Text
      fontSize="11px"
      fontWeight="600"
      letterSpacing="0.06em"
      textTransform="uppercase"
      color={colors.foreground.secondary}
    >
      {children}
    </Text>
  );
};

const Arrow = () => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <ArrowRightIcon
      aria-hidden
      boxSize="5"
      flexShrink={0}
      color={colors.foreground.tertiary}
      display={{ base: "none", lg: "block" }}
    />
  );
};

/**
 * The architecture the tour builds, drawn from left to right. Each piece is
 * dashed until its step has run, and outlined while its step is open.
 */
export const ArchitectureStrip = ({
  sources,
  cluster,
  view,
  index,
  consumers,
  sourceRates,
  agentReadMs,
}: ArchitectureStripProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const clusterStyle = useNodeStyle(cluster);
  return (
    <Flex
      as="section"
      aria-label="What you've built so far"
      mx={{ base: "5", md: "8" }}
      px="5"
      py="3"
      gap="3"
      flexWrap="wrap"
      alignItems="center"
      flexShrink={0}
      borderWidth="1px"
      borderColor={colors.border.primary}
      borderRadius="xl"
      bg={colors.background.secondary}
      data-testid="quickstart-architecture"
    >
      <VStack alignItems="stretch" spacing="1.5" minWidth="250px">
        <GroupLabel>Sources</GroupLabel>
        {DEMO_SOURCES.map((source) => (
          <Node
            key={source.id}
            state={sources}
            name={source.id}
            detail={source.standsInFor}
            metric={sourceRates && formatRate(sourceRates[source.id])}
          />
        ))}
      </VStack>
      <Arrow />
      <VStack
        alignItems="stretch"
        spacing="2"
        flex="1 1 300px"
        px="3"
        pt="2.5"
        pb="3"
        borderRadius="xl"
        {...clusterStyle}
      >
        <GroupLabel>
          Cluster · {QUICKSTART_CLUSTER}
          <Text as="span" srOnly>
            , {STATE_LABEL[cluster]}
          </Text>
        </GroupLabel>
        <HStack spacing="2" flexWrap="wrap">
          <Node
            state={view}
            name={LIVE_VIEW_NAME}
            detail="+ rebooking_options · views"
            stacked
          />
          <Arrow />
          <Node
            state={index}
            name="indexes"
            detail="kept up to date in memory"
            stacked
          />
        </HStack>
      </VStack>
      <Arrow />
      <VStack alignItems="stretch" spacing="1.5" minWidth="190px">
        <GroupLabel>Consumers</GroupLabel>
        <Node
          state={consumers}
          name="AI agent"
          detail="MCP"
          metric={agentReadMs === undefined ? undefined : formatMs(agentReadMs)}
        />
        <Node state={consumers} name="Your app" detail="SQL" />
      </VStack>
    </Flex>
  );
};
