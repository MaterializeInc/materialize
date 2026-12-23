// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
import { RepeatIcon } from "@chakra-ui/icons";
import {
  Box,
  chakra,
  Flex,
  type SystemStyleObject,
  Text,
} from "@chakra-ui/react";
import { keyframes } from "@emotion/react";
import React from "react";

import { AUTH_COLORS, AUTH_FONTS } from "~/theme/authPage";

import {
  COMPACT,
  MONO_LABEL,
  NO_DIAGRAM,
  NO_MOTION,
  PHONE,
  STACKED,
} from "./waitingScreenStyles";
import { getWorkload, WorkloadExample, WorkloadKey } from "./workloads";

const NODE_SHADOW =
  "inset 0 1px 0 rgba(255, 255, 255, 0.08), 0 5px 12px -5px rgba(0, 0, 0, 0.5)";
const NODE = {
  fill: "linear-gradient(180deg, #1F1F25, #16161A)",
  edge: `inset 0 0 0 1px rgba(255, 255, 255, 0.09), ${NODE_SHADOW}`,
  rail: "rgba(171, 162, 197, 0.4)",
};

/** What the diagram shows until a workload with an example is picked. */
const GENERIC: Omit<WorkloadExample, "schema" | "change"> = {
  sources: ["Database", "Event stream", "Webhook"],
  view: "Joined and indexed",
  heading: "Many sources. One live view.",
  summary:
    "Join data from different systems in SQL. Agents and apps see the result as the data changes.",
  liveUi: "Live UI",
  agent: "Your agent",
};

const swapIn = keyframes`
  from { opacity: 0; }
`;
const SWAP = { animation: `${swapIn} 0.2s ease-out`, ...NO_MOTION };

// All times are relative to the same mount, and the whole example is over in
// three seconds. The app has the change 200ms after the view does, so it never
// looks stale. The agent asks for the value on its own, later.
const EVENT_AT = 600;
const VIEW_AT = 1100;
const APP_AT = 1300;
const QUERY_AT = 2000;
const ANSWER_AT = 2800;
const TO_VIEW = 450;
const TO_APP = APP_AT - VIEW_AT;
const TO_AGENT = (ANSWER_AT - QUERY_AT) / 2;

const travel = keyframes`
  from { stroke-dashoffset: 36; opacity: 0; }
  20%, 80% { opacity: 1; }
  to { stroke-dashoffset: -100; opacity: 0; }
`;
// The ring around the source that changed is drawn once and only fades.
const highlightSource = keyframes`
  35%, 65% { opacity: 1; }
`;
const SOURCE_RING = {
  "&::after": {
    content: '""',
    position: "absolute",
    inset: "0",
    borderRadius: "inherit",
    pointerEvents: "none",
    boxShadow: `inset 0 0 0 1px ${AUTH_COLORS.purple200}, 0 0 18px rgba(163, 125, 255, 0.24)`,
    opacity: 0,
    animation: `${highlightSource} 600ms ease-out ${EVENT_AT}ms`,
    ...NO_MOTION,
  },
};
const fadeOut = keyframes`
  from { opacity: 1; }
  to { opacity: 0; }
`;
const querying = keyframes`
  0%, 100% { opacity: 0; }
  18%, 85% { opacity: 1; }
`;

const Pulse = ({
  path,
  arriveAt,
  duration,
  reverse = false,
}: {
  path: string;
  arriveAt: number;
  duration: number;
  reverse?: boolean;
}) => (
  <chakra.path
    d={path}
    pathLength={100}
    fill="none"
    stroke={AUTH_COLORS.purple100}
    strokeWidth="2"
    strokeLinecap="round"
    strokeDasharray="36 100"
    opacity={0}
    animation={`${travel} ${duration}ms ease-in-out ${arriveAt - duration}ms ${reverse ? "reverse" : "normal"}`}
    sx={NO_MOTION}
  />
);

// Stack the values so the tile never resizes. Without animation only the
// final result is visible.
const DemoValue = ({
  change,
  node,
}: {
  change: WorkloadExample["change"];
  node: "view" | "liveUi" | "agent";
}) => {
  const isAgent = node === "agent";
  const updateAt = isAgent ? ANSWER_AT : node === "view" ? VIEW_AT : APP_AT;
  return (
    <Box
      display="grid"
      marginTop="4px"
      fontSize="13px"
      lineHeight="18px"
      sx={{ fontVariantNumeric: "tabular-nums" }}
      color={AUTH_COLORS.purple100}
    >
      <chakra.span
        gridArea="1 / 1"
        opacity={0}
        color={AUTH_COLORS.textMuted}
        animation={`${fadeOut} 150ms ease-out ${(isAgent ? QUERY_AT : updateAt) - 100}ms backwards`}
        sx={NO_MOTION}
      >
        {isAgent ? "On demand" : change.before}
      </chakra.span>
      {isAgent && (
        <chakra.span
          gridArea="1 / 1"
          opacity={0}
          animation={`${querying} ${ANSWER_AT - QUERY_AT}ms ease ${QUERY_AT}ms`}
          sx={NO_MOTION}
        >
          Querying…
        </chakra.span>
      )}
      <chakra.span
        gridArea="1 / 1"
        animation={`${swapIn} 200ms ease-out ${updateAt}ms backwards`}
        sx={NO_MOTION}
      >
        {change.after}
      </chakra.span>
    </Box>
  );
};

/**
 * Where the tiles sit, in pixels. The lines between them are drawn from the
 * same numbers, and every tile is centred on its `y`, so a name that wraps
 * makes its tile taller without moving a line.
 */
interface Geometry {
  width: number;
  height: number;
  hasIcons: boolean;
  sourceWidth: number;
  sourceY: readonly [number, number, number];
  viewX: number;
  viewWidth: number;
  outX: number;
  outWidth: number;
  outY: readonly [number, number];
}

const REGULAR: Geometry = {
  width: 480,
  height: 372,
  hasIcons: true,
  sourceWidth: 150,
  sourceY: [40, 186, 332],
  viewX: 179,
  viewWidth: 116,
  outX: 324,
  outWidth: 156,
  outY: [116, 256],
};

const SMALL: Geometry = {
  width: 400,
  height: 348,
  hasIcons: false,
  sourceWidth: 122,
  sourceY: [38, 174, 310],
  viewX: 146,
  viewWidth: 108,
  outX: 276,
  outWidth: 124,
  outY: [106, 242],
};

function railPaths(g: Geometry) {
  const middle = g.height / 2;
  const sourceEnd = g.sourceWidth;
  const viewStart = g.viewX;
  const viewEnd = g.viewX + g.viewWidth;
  const inX = (sourceEnd + viewStart) / 2;
  const outX = (viewEnd + g.outX) / 2;
  const inR = Math.min(8, (viewStart - sourceEnd) / 2 - 1);
  const outR = Math.min(8, (g.outX - viewEnd) / 2 - 1);
  const [top, , bottom] = g.sourceY;
  const [upper, lower] = g.outY;
  const incoming = [
    `M${sourceEnd} ${top} H${inX - inR} Q${inX} ${top} ${inX} ${top + inR}
     V${middle - inR} Q${inX} ${middle} ${inX + inR} ${middle} H${viewStart}`,
    `M${sourceEnd} ${middle} H${viewStart}`,
    `M${sourceEnd} ${bottom} H${inX - inR} Q${inX} ${bottom} ${inX} ${bottom - inR}
     V${middle + inR} Q${inX} ${middle} ${inX + inR} ${middle} H${viewStart}`,
  ];
  const outgoing = [
    `M${viewEnd} ${middle} H${outX - outR} Q${outX} ${middle} ${outX} ${middle - outR}
     V${upper + outR} Q${outX} ${upper} ${outX + outR} ${upper} H${g.outX}`,
    `M${viewEnd} ${middle} H${outX - outR} Q${outX} ${middle} ${outX} ${middle + outR}
     V${lower - outR} Q${outX} ${lower} ${outX + outR} ${lower} H${g.outX}`,
  ];
  return { incoming, outgoing };
}

const ICONS = {
  database: (
    <>
      <ellipse cx="12" cy="6" rx="7" ry="3" />
      <path d="M5 6v12c0 1.7 3.1 3 7 3s7-1.3 7-3V6M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3" />
    </>
  ),
  stream: <path d="M3 8.5c3-3 6 3 9 0s6-3 9 0M3 15.5c3-3 6 3 9 0s6-3 9 0" />,
  webhook: (
    <>
      <path d="M3 12h10M9.5 8l4 4-4 4" />
      <circle cx="18" cy="12" r="3" />
    </>
  ),
  view: (
    <>
      <rect x="4" y="5" width="16" height="14" rx="2.5" />
      <path d="M4 10h16M10 10v9" />
    </>
  ),
  liveUi: (
    <>
      <rect x="3" y="5" width="18" height="14" rx="2.5" />
      <path d="M3 9.5h18M7 14h6" />
    </>
  ),
  agent: (
    <>
      <path d="M11 4.5l1.7 4.6 4.6 1.7-4.6 1.7L11 17.1l-1.7-4.6-4.6-1.7 4.6-1.7z" />
      <path d="M18.5 15.5v4M16.5 17.5h4" />
    </>
  ),
} as const;

const SOURCE_ICONS = ["database", "stream", "webhook"] as const;

const NodeIcon = ({ icon }: { icon: keyof typeof ICONS }) => (
  <chakra.svg
    aria-hidden
    flex="none"
    boxSize="18px"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    color={icon === "view" ? AUTH_COLORS.purple200 : AUTH_COLORS.white}
    strokeWidth="1.5"
    strokeLinecap="round"
    strokeLinejoin="round"
  >
    {ICONS[icon]}
  </chakra.svg>
);

/** An object's name, set in mono, which may wrap after an underscore. */
const ObjectName = ({ name }: { name: string }) => (
  <>
    {name.split("_").map((part, index, parts) => (
      <React.Fragment key={index}>
        {part}
        {index < parts.length - 1 && (
          <>
            _<wbr />
          </>
        )}
      </React.Fragment>
    ))}
  </>
);

const NodeLabel = ({ children }: { children: React.ReactNode }) => (
  <Text {...MONO_LABEL} fontSize="10.5px" lineHeight="1.5">
    {children}
  </Text>
);

const NodeName = ({ name, isObject }: { name: string; isObject?: boolean }) => (
  <Text
    color={AUTH_COLORS.text}
    overflowWrap="anywhere"
    sx={SWAP}
    {...(isObject
      ? { fontFamily: AUTH_FONTS.mono, fontSize: "12.5px", lineHeight: "1.36" }
      : { fontSize: "14px", lineHeight: "1.3" })}
  >
    {isObject ? <ObjectName name={name} /> : name}
  </Text>
);

const NodeTag = ({ children }: { children: React.ReactNode }) => (
  <Text
    fontFamily={AUTH_FONTS.mono}
    fontSize="11px"
    lineHeight="1.5"
    letterSpacing="0.04em"
    color={AUTH_COLORS.textSubtle}
  >
    {children}
  </Text>
);

const nodeStyle = {
  position: "absolute",
  transform: "translateY(-50%)",
  alignItems: "center",
  gap: "10px",
  borderRadius: "12px",
  background: NODE.fill,
  boxShadow: NODE.edge,
} as const;

const Diagram = ({
  geometry: g,
  example,
  label,
  sx,
}: {
  geometry: Geometry;
  example?: WorkloadExample;
  label: string;
  sx: SystemStyleObject;
}) => {
  const names = example ?? GENERIC;
  const change = example?.change;
  const middle = g.height / 2;
  const railId = React.useId();
  const { incoming, outgoing } = railPaths(g);
  const [agentPath, appPath] = outgoing;
  const padding = g.hasIcons ? "9px 10px" : "9px 12px";
  return (
    <Box
      role="img"
      aria-label={label}
      position="relative"
      flex="none"
      width={`${g.width}px`}
      height={`${g.height}px`}
      marginTop="22px"
      background="radial-gradient(ellipse 48% 49%, rgba(153, 118, 255, 0.13), transparent)"
      fontFamily={AUTH_FONTS.body}
      sx={sx}
    >
      <chakra.svg
        aria-hidden
        position="absolute"
        inset="0"
        width="100%"
        height="100%"
        overflow="visible"
        viewBox={`0 0 ${g.width} ${g.height}`}
      >
        <defs>
          <radialGradient
            id={railId}
            gradientUnits="userSpaceOnUse"
            cx={g.viewX + g.viewWidth / 2}
            cy={middle}
            r={g.height / 2}
          >
            <stop
              offset="30%"
              stopColor={AUTH_COLORS.purple200}
              stopOpacity="0.72"
            />
            <stop offset="100%" stopColor={NODE.rail} />
          </radialGradient>
        </defs>
        <path
          d={[...incoming, ...outgoing].join(" ")}
          fill="none"
          stroke={`url(#${railId})`}
        />
        {change && (
          <>
            <Pulse
              path={incoming[change.source]}
              arriveAt={VIEW_AT}
              duration={TO_VIEW}
            />
            <Pulse path={appPath} arriveAt={APP_AT} duration={TO_APP} />
            <Pulse
              path={agentPath}
              arriveAt={QUERY_AT + TO_AGENT}
              duration={TO_AGENT}
              reverse
            />
            <Pulse path={agentPath} arriveAt={ANSWER_AT} duration={TO_AGENT} />
          </>
        )}
        {[
          [g.viewX, middle],
          [g.outX, g.outY[0]],
          [g.outX, g.outY[1]],
        ].map(([cx, cy]) => (
          <circle
            key={`${cx}-${cy}`}
            cx={cx}
            cy={cy}
            r="3"
            fill={AUTH_COLORS.purple200}
            style={{ filter: "drop-shadow(0 0 3px rgba(178, 142, 255, 0.65))" }}
          />
        ))}
      </chakra.svg>
      {names.sources.map((source, index) => (
        <Flex
          key={index}
          {...nodeStyle}
          left="0"
          top={`${g.sourceY[index]}px`}
          width={`${g.sourceWidth}px`}
          minHeight="60px"
          padding={padding}
          sx={index === change?.source ? SOURCE_RING : undefined}
        >
          {g.hasIcons && <NodeIcon icon={SOURCE_ICONS[index]} />}
          <Box minWidth="0">
            <NodeLabel>Source</NodeLabel>
            <NodeName name={source} isObject={Boolean(example)} />
            {index === change?.source && (
              <Text
                marginTop="4px"
                fontSize="13px"
                lineHeight="18px"
                color={AUTH_COLORS.purple100}
                animation={`${swapIn} 200ms ease-out ${EVENT_AT}ms backwards`}
                sx={NO_MOTION}
              >
                {change.event}
              </Text>
            )}
          </Box>
        </Flex>
      ))}
      <Flex
        {...nodeStyle}
        direction="column"
        alignItems="flex-start"
        gap="8px"
        left={`${g.viewX}px`}
        top={`${middle}px`}
        width={`${g.viewWidth}px`}
        padding="12px"
        background="linear-gradient(180deg, #342B47, #1D192A)"
        boxShadow={`inset 0 0 0 1px color-mix(in srgb, ${AUTH_COLORS.purple200} 55%, transparent), ${NODE_SHADOW}`}
      >
        {g.hasIcons && <NodeIcon icon="view" />}
        <Box minWidth="0">
          <NodeLabel>View</NodeLabel>
          <NodeName name={names.view} isObject={Boolean(example)} />
          {change && <DemoValue change={change} node="view" />}
        </Box>
      </Flex>
      {(
        [
          ["agent", "Agent", names.agent, "MCP"],
          ["liveUi", "App", names.liveUi, "SUBSCRIBE"],
        ] as const
      ).map(([icon, kind, name, tag], index) => (
        <Flex
          key={icon}
          {...nodeStyle}
          left={`${g.outX}px`}
          top={`${g.outY[index]}px`}
          width={`${g.outWidth}px`}
          minHeight="88px"
          padding={padding}
        >
          {g.hasIcons && <NodeIcon icon={icon} />}
          <Box minWidth="0">
            <NodeLabel>{kind}</NodeLabel>
            <NodeName name={name} />
            <NodeTag>{tag}</NodeTag>
            {change && <DemoValue change={change} node={icon} />}
          </Box>
        </Flex>
      ))}
    </Box>
  );
};

/** The story beside the card. A picked workload's example replaces the generic one. */
export const WhatYouWillBuild = ({
  workload,
}: {
  workload: WorkloadKey | undefined;
}) => {
  const picked = getWorkload(workload);
  const example = picked?.example;
  const [replay, setReplay] = React.useState(0);
  const names = example ?? GENERIC;
  const [first, second, third] = names.sources;
  const label = example
    ? [
        `${first}, ${second} and ${third} feed one view, ${names.view}.`,
        `${example.change.event} (${names.sources[example.change.source]}).`,
        `The result changes from ${example.change.before} to ${example.change.after}.`,
        `The ${names.agent.toLowerCase()} queries the view over MCP.`,
        `The ${names.liveUi.toLowerCase()} receives updates over SUBSCRIBE.`,
      ].join(" ")
    : "A database, an event stream and a webhook feed one view, joined and indexed, which serves your agent over MCP and a live UI over SUBSCRIBE.";

  return (
    <Flex
      as="aside"
      aria-label="What you can build"
      position="relative"
      direction="column"
      alignItems="flex-start"
      flex="none"
      order={1}
      width="480px"
      paddingTop="31px"
      fontFamily={AUTH_FONTS.body}
      sx={{
        [COMPACT]: { width: "400px" },
        [STACKED]: {
          order: 2,
          width: "480px",
          maxWidth: "100%",
          paddingTop: "0",
        },
        [PHONE]: { width: "400px" },
      }}
    >
      <Text {...MONO_LABEL} color={AUTH_COLORS.purple200}>
        {example && picked
          ? `Simulated example · ${picked.name}`
          : "What you can build"}
      </Text>
      <Text
        as="h2"
        key={names.heading}
        margin="12px 0"
        fontFamily={AUTH_FONTS.display}
        fontSize="clamp(26px, 2.45vw, 34px)"
        fontWeight="400"
        lineHeight="1.15"
        letterSpacing="-0.04em"
        color={AUTH_COLORS.text}
        sx={{ ...SWAP, [PHONE]: { fontSize: "24px" } }}
      >
        {names.heading}
      </Text>
      <Text
        key={workload ?? "none"}
        maxWidth="46ch"
        // Room for its longest text, so the diagram never moves.
        minHeight="48px"
        fontSize="15px"
        lineHeight="1.6"
        color={AUTH_COLORS.textMuted}
        sx={{
          ...SWAP,
          [COMPACT]: { minHeight: "72px" },
          [STACKED]: { minHeight: "48px" },
          [PHONE]: { minHeight: "72px" },
          [NO_DIAGRAM]: { minHeight: "0" },
        }}
      >
        {names.summary}
      </Text>
      <Diagram
        key={`regular-${workload}-${replay}`}
        geometry={REGULAR}
        example={example}
        label={label}
        sx={{
          "@media (min-width: 1300px) and (min-height: 760px)": {
            transformOrigin: "top left",
            transform: "scale(1.05)",
            marginTop: "30px",
            marginBottom: "19px",
          },
          [COMPACT]: { display: "none" },
          [STACKED]: { display: "block" },
          [PHONE]: { display: "none" },
        }}
      />
      <Diagram
        key={`small-${workload}-${replay}`}
        geometry={SMALL}
        example={example}
        label={label}
        sx={{
          display: "none",
          [COMPACT]: { display: "block" },
          [STACKED]: { display: "none" },
          [PHONE]: { display: "block" },
          [NO_DIAGRAM]: { display: "none" },
        }}
      />
      {example && (
        <chakra.button
          type="button"
          aria-label="Replay example"
          onClick={() => setReplay((count) => count + 1)}
          position="absolute"
          bottom="0"
          right="0"
          display="flex"
          alignItems="center"
          gap="6px"
          height="40px"
          paddingX="8px"
          fontSize="13px"
          color={AUTH_COLORS.textMuted}
          borderRadius="8px"
          _hover={{ color: AUTH_COLORS.purple100 }}
          _focusVisible={{ outline: `2px solid ${AUTH_COLORS.purple200}` }}
          sx={{
            [NO_DIAGRAM]: { display: "none" },
            "@media (prefers-reduced-motion: reduce)": { display: "none" },
          }}
        >
          <RepeatIcon aria-hidden />
          Replay
        </chakra.button>
      )}
    </Flex>
  );
};
