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
  chakra,
  Flex,
  type SystemStyleObject,
  Text,
} from "@chakra-ui/react";
import { keyframes } from "@emotion/react";
import React from "react";

import {
  NodeIcon,
  SourceIcon,
} from "~/platform/environment-not-ready/NodeIcon";
import {
  MONO_LABEL,
  NO_MOTION,
} from "~/platform/environment-not-ready/waitingScreenStyles";
import { ink, WS } from "~/platform/environment-not-ready/waitingScreenTheme";
import { AUTH_FONTS } from "~/theme/authPage";

import { LIGHT_EMPHASIS } from "./quickstartStyles";
import {
  Connection,
  DiagramStage,
  HOP_MS,
  QuickstartScenario,
  QuickstartStep,
} from "./scenario";

const STAGES: DiagramStage[] = ["sources", "view", "index", "live"];
const TABLET = "@media (max-width: 900px)";
const COMPACT = "@media (max-width: 700px)";
const travel = keyframes`
  from { transform: translateX(0%); opacity: 0 }
  15%, 85% { opacity: 1 }
  to { transform: translateX(100%); opacity: 0 }
`;
const flash = keyframes`
  0%, 100% { opacity: 0 }
  35%, 60% { opacity: 1 }
`;
const pulse = (delay: number) => ({
  "&::after": {
    content: '""',
    position: "absolute",
    inset: 0,
    borderRadius: "inherit",
    pointerEvents: "none",
    boxShadow: `inset 0 0 0 1px ${WS.purple200}, 0 0 18px ${WS.cardGlow}`,
    opacity: 0,
    animation: `${flash} ${HOP_MS}ms ease-out ${delay}ms`,
    ...NO_MOTION,
  },
});
const tile = (built: boolean, view = false) => ({
  position: "relative" as const,
  borderRadius: "11px",
  color: built ? WS.text : WS.textSubtle,
  background: built
    ? view
      ? `linear-gradient(${WS.viewTop}, ${WS.viewBottom})`
      : `linear-gradient(${WS.nodeTop}, ${WS.nodeBottom})`
    : "transparent",
  border: built
    ? `1px solid ${view ? `color-mix(in srgb, ${WS.purple200} 48%, transparent)` : ink(0.13)}`
    : `1px dashed ${ink(0.26)}`,
  boxShadow: built
    ? `inset 0 1px 0 #ffffff10, 0 5px 12px -7px ${WS.shadow}`
    : "none",
  _light: built
    ? {
        ...(!view && { background: "white" }),
        boxShadow:
          "0 1px 2px rgb(0 0 0 / 0.06), 0 4px 8px -4px rgb(0 0 0 / 0.12)",
      }
    : {},
});

const Rail = ({
  merge,
  built,
  delay,
}: {
  merge?: boolean;
  built: boolean;
  delay?: number;
}) => (
  <Box
    position="relative"
    aria-hidden
    width="100%"
    height="100%"
    minW={0}
    sx={{ maxHeight: "162px", [COMPACT]: { maxHeight: "111px" } }}
  >
    <chakra.svg
      width="100%"
      height="100%"
      minWidth="0"
      viewBox="0 0 100 162"
      preserveAspectRatio="none"
      fill="none"
      stroke={WS.rail}
      _light={{ stroke: built ? "#858991" : "#B5B8BF" }}
      strokeDasharray={built ? undefined : "4 4"}
    >
      {merge && (
        <path
          vectorEffect="non-scaling-stroke"
          d="M0 23 H39 Q46 23 46 33 V81 M0 139 H39 Q46 139 46 129 V81"
        />
      )}
      <path vectorEffect="non-scaling-stroke" d="M0 81 H100" />
    </chakra.svg>
    {built && (
      <Box
        position="absolute"
        top="50%"
        right="-3px"
        zIndex={1}
        boxSize="6px"
        mt="-3px"
        borderRadius="full"
        bg={WS.purple200}
      />
    )}
    {delay !== undefined && (
      <Box
        position="absolute"
        top="50%"
        width="100%"
        opacity={0}
        animation={`${travel} ${HOP_MS}ms linear ${delay}ms`}
        sx={NO_MOTION}
      >
        <Box
          boxSize="7px"
          mt="-3.5px"
          ml="-3.5px"
          bg={WS.purple200}
          borderRadius="full"
          boxShadow={`0 0 0 4px ${WS.chipSelected}`}
        />
      </Box>
    )}
  </Box>
);

const IconChip = ({ children }: React.PropsWithChildren) => (
  <Flex
    flex="none"
    align="center"
    justify="center"
    boxSize="28px"
    borderRadius="8px"
    bg={ink(0.06)}
    sx={{ [COMPACT]: { display: "none" } }}
  >
    {children}
  </Flex>
);

const ObjectName = ({ name }: { name: string }) => (
  <Text
    fontFamily={AUTH_FONTS.mono}
    fontSize="13px"
    sx={{
      [COMPACT]: {
        lineHeight: "14px",
        fontSize: "11px",
        overflowWrap: "anywhere",
        textAlign: "center",
      },
    }}
  >
    {name.replaceAll("_", "_\u200b")}
  </Text>
);

const Node = ({
  icon,
  label,
  value,
  valueColor = WS.purple200,
  sx,
  children,
}: React.PropsWithChildren<{
  icon: "view" | "liveUi";
  label: string;
  value?: string;
  valueColor?: string;
  sx: SystemStyleObject;
}>) => (
  <Flex
    align="center"
    gap="12px"
    minH="88px"
    px="14px"
    minW={0}
    sx={{
      ...sx,
      [COMPACT]: { minHeight: "80px", px: "4px", justifyContent: "center" },
    }}
  >
    <Box sx={{ [TABLET]: { display: "none" } }}>
      <IconChip>
        <NodeIcon icon={icon} />
      </IconChip>
    </Box>
    <Box minW={0} sx={{ [COMPACT]: { textAlign: "center" } }}>
      <Text {...MONO_LABEL} fontSize="10px" lineHeight="16px">
        {label}
      </Text>
      {children}
      {value && (
        <Text
          mt="3px"
          color={valueColor}
          fontSize="12px"
          fontWeight="500"
          _light={LIGHT_EMPHASIS}
        >
          {value}
        </Text>
      )}
    </Box>
  </Flex>
);

export interface QuickstartDiagramProps {
  scenario: QuickstartScenario;
  stage?: DiagramStage;
  focus?: QuickstartStep["key"];
  live?: {
    source: number;
    selected: Connection;
    view: Connection;
    app: Connection;
    traveling: boolean;
    changed: boolean;
  };
}

export const QuickstartDiagram = ({
  scenario,
  stage,
  focus,
  live,
}: QuickstartDiagramProps) => {
  const built = (at: DiagramStage) =>
    stage !== undefined && STAGES.indexOf(at) <= STAGES.indexOf(stage);
  const active = (...targets: QuickstartStep["key"][]) =>
    focus && targets.includes(focus)
      ? {
          borderColor: `color-mix(in srgb, ${WS.purple200} 70%, transparent)`,
        }
      : {};
  const sources = scenario.sources.map((source) => source.name).join(", ");
  const delay = live?.selected.delay;
  const delayLabel = delay ? `+${delay} min` : "On time";
  const viewLabel = `${live?.view.buffer.minutes} min left`;
  const appLabel =
    live?.app !== live?.view
      ? "Updating…"
      : live?.app.warning
        ? "1 alert"
        : "No alerts";
  const label = [
    `Sources: ${sources}.`,
    built("view")
      ? `View ${scenario.view}${built("index") ? ", indexed" : ""}.`
      : "No view yet.",
    focus === "query" ? `SELECT reads ${scenario.view}.` : "",
    built("live")
      ? `${scenario.app} receives live updates.`
      : `${scenario.app} is not connected yet.`,
    live
      ? `${scenario.example.inbound}: ${delayLabel}. ${viewLabel}. ${appLabel}.`
      : "",
  ].join(" ");
  return (
    <Box
      role="img"
      aria-label={label}
      _light={{ fontVariantNumeric: "tabular-nums" }}
      display="grid"
      alignItems="center"
      width="100%"
      gridTemplateColumns="minmax(222px, 1.25fr) 13% 1fr 13% 1fr"
      sx={{
        [TABLET]: {
          gridTemplateColumns: "minmax(228px, 1.25fr) 7% 1fr 7% 1fr",
        },
        [COMPACT]: { gridTemplateColumns: "1.1fr 5% 1fr 5% 1fr" },
      }}
    >
      <Flex
        direction="column"
        gap="12px"
        minW={0}
        _light={{ "& svg": { strokeWidth: 1.75 } }}
        sx={{ [COMPACT]: { gap: "6px" } }}
      >
        {scenario.sources.map((source, i) => (
          <Flex
            key={source.name}
            align="center"
            gap="10px"
            pl="9px"
            pr="14px"
            height="46px"
            sx={{
              ...tile(built("sources")),
              ...active("sources"),
              ...(live?.traveling && live.source === i && pulse(0)),
              [COMPACT]: {
                height: "33px",
                px: "2px",
                justifyContent: "center",
              },
            }}
          >
            <IconChip>
              <SourceIcon index={i} />
            </IconChip>
            <ObjectName name={source.name} />
            <Text
              ml="auto"
              fontSize="12px"
              whiteSpace="nowrap"
              color={WS.textSubtle}
              sx={{ [COMPACT]: { display: "none" } }}
            >
              {live?.source === i ? delayLabel : source.standsInFor}
            </Text>
          </Flex>
        ))}
      </Flex>
      <Rail
        merge
        built={built("view")}
        delay={live?.traveling ? 0 : undefined}
      />
      <Node
        icon="view"
        label={
          focus === "query"
            ? "SELECT · View"
            : built("index")
              ? "Indexed view"
              : "View"
        }
        value={live && viewLabel}
        sx={{
          ...tile(built("view"), true),
          ...active("view", "query", "index"),
          ...(live?.traveling && pulse(HOP_MS)),
        }}
      >
        <ObjectName name={scenario.view} />
      </Node>
      <Rail
        built={built("live")}
        delay={live?.traveling && live.changed ? HOP_MS : undefined}
      />
      <Node
        icon="liveUi"
        label={built("live") ? "Subscribe" : "App"}
        value={live && appLabel}
        valueColor={live?.app.warning ? WS.codeAttribute : WS.textSubtle}
        sx={{ ...tile(built("live")), ...active("live") }}
      >
        <Text fontSize="14px" sx={{ [COMPACT]: { fontSize: "12px" } }}>
          {scenario.app}
        </Text>
      </Node>
    </Box>
  );
};
