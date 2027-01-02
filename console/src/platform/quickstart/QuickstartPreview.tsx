// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Box, chakra, Flex, Text } from "@chakra-ui/react";
import { keyframes } from "@emotion/react";
import React from "react";

import {
  LINK_COLORS,
  MONO_LABEL,
  NO_MOTION,
  PHONE,
} from "~/platform/environment-not-ready/waitingScreenStyles";
import { WS } from "~/platform/environment-not-ready/waitingScreenTheme";
import { AUTH_FONTS } from "~/theme/authPage";

import { LIGHT_EMPHASIS, LIGHT_RESULT_CARD } from "./quickstartStyles";
import { Connection, QuickstartScenario, QuickstartStep } from "./scenario";

const QuickstartSql = React.lazy(() => import("./QuickstartSql"));
const reveal = keyframes`
  from { opacity: 0.55; transform: translateY(3px); }
`;

const SqlPreview = ({
  sql,
  updateSql,
}: {
  sql: string;
  updateSql?: string;
}) => {
  const [showUpdate, setShowUpdate] = React.useState(false);
  const statement = showUpdate && updateSql ? updateSql : sql;
  const [copy, setCopy] = React.useState("Copy SQL");
  const copySql = async () => {
    try {
      await navigator.clipboard.writeText(statement);
      setCopy("Copied");
    } catch {
      setCopy("Copy failed. Try again");
    }
  };
  return (
    <>
      <Flex
        align="center"
        justify="space-between"
        px="16px"
        minHeight="44px"
        borderBottom={`1px solid ${WS.hairline}`}
      >
        {updateSql ? (
          <Flex gap="12px" role="group" aria-label="SQL sessions">
            {["1. Watch", "2. Update"].map((label, i) => {
              const active = showUpdate === (i === 1);
              return (
                <chakra.button
                  type="button"
                  key={label}
                  aria-pressed={active}
                  minH="44px"
                  fontSize="13px"
                  {...LINK_COLORS}
                  color={active ? WS.purple200 : WS.textMuted}
                  boxShadow={
                    active ? `inset 0 -2px ${WS.purple200}` : undefined
                  }
                  onClick={() => {
                    setShowUpdate(i === 1);
                    setCopy("Copy SQL");
                  }}
                >
                  {label}
                </chakra.button>
              );
            })}
          </Flex>
        ) : (
          <Text {...MONO_LABEL} fontSize="11px">
            SQL preview
          </Text>
        )}
        <chakra.button
          type="button"
          onClick={copySql}
          aria-live="polite"
          fontSize="13px"
          minH="44px"
          {...LINK_COLORS}
        >
          {copy}
        </chakra.button>
      </Flex>
      <Box
        key={statement}
        tabIndex={0}
        aria-label="SQL preview"
        role="region"
        overflow="auto"
        maxH="174px"
        sx={{ [PHONE]: { maxH: "134px" } }}
        px="16px"
        py="12px"
        _focusVisible={{
          outline: `2px solid ${WS.purple200}`,
          outlineOffset: "-2px",
        }}
      >
        <React.Suspense
          fallback={
            <Box as="code" whiteSpace="pre-wrap" wordBreak="break-word">
              {statement}
            </Box>
          }
        >
          <QuickstartSql sql={statement} />
        </React.Suspense>
      </Box>
    </>
  );
};

type Example = QuickstartScenario["example"];

const label = { ...MONO_LABEL, fontSize: "10.5px", letterSpacing: "0.06em" };
const divider = `1px dashed ${WS.line}`;

const SourceRecords = ({
  example,
  done,
}: {
  example: Example;
  done: boolean;
}) => {
  const records = [
    [
      "Booking",
      "Traveler and flights",
      `${example.name} · ${example.inbound} → ${example.outbound}`,
    ],
    [
      "Schedule",
      "Arrival and departure",
      `Arrive ${example.arrival} · Depart ${example.departure}`,
    ],
    ["Flight status", "Current delay", `${example.inbound} · On time`],
  ];
  return (
    <>
      <Flex align="center" justify="space-between">
        <Text fontWeight="500">Sample data</Text>
        <Text fontSize="13px" color={done ? WS.green : WS.textMuted}>
          {done ? "3 tables loaded" : "3 tables"}
        </Text>
      </Flex>
      <Box as="dl">
        {records.map(([name, description, value]) => (
          <Flex
            key={name}
            align="baseline"
            justify="space-between"
            gap="10px"
            py={{ base: "6px", md: "8px" }}
            borderTop={divider}
          >
            <Text as="dt" fontSize="13px" color={WS.textMuted}>
              {name}
            </Text>
            <Text
              as="dd"
              textAlign="right"
              fontSize="13px"
              fontWeight="500"
              color={done ? WS.text : WS.textSubtle}
            >
              {done ? value : description}
            </Text>
          </Flex>
        ))}
      </Box>
      <Text color={WS.textMuted} fontSize="13px">
        These tables stand in for three live sources.
      </Text>
    </>
  );
};

const LookupRow = ({ example }: { example: Example }) => (
  <chakra.table
    aria-label="Query result"
    width="100%"
    textAlign="left"
    fontSize="13px"
    sx={{
      "& th": {
        fontWeight: "400",
        color: WS.textMuted,
        fontSize: "12px",
        pb: "6px",
      },
      "& td": { borderTop: divider, pt: "8px" },
      "& td:last-child": { _light: LIGHT_EMPHASIS },
      "& tr > :last-child": { textAlign: "right" },
    }}
  >
    <thead>
      <tr>
        <th>Traveler</th>
        <th>In</th>
        <th>Out</th>
        <th>Time left</th>
      </tr>
    </thead>
    <tbody>
      <tr>
        <td>{example.name}</td>
        <td>{example.inbound}</td>
        <td>{example.outbound}</td>
        <td>{example.minutes} min</td>
      </tr>
    </tbody>
  </chakra.table>
);

const Alerts = ({
  connection,
  example,
}: {
  connection: Connection;
  example: Example;
}) => (
  <>
    <Flex align="center" justify="space-between" gap="12px">
      <Text fontWeight="500">Gate agent’s alerts</Text>
      <Text color={WS.textSubtle} fontSize="13px">
        Under {connection.buffer.threshold} min
      </Text>
    </Flex>
    <Box
      borderY={divider}
      py={{ base: "6px", md: "9px" }}
      fontSize="14px"
      _light={{
        px: "10px",
        mx: "-10px",
        ...(connection.warning && {
          background: "#FFF6E5",
          borderColor: "#EAD2A4",
        }),
      }}
    >
      <Box as="ul" aria-label="At-risk travelers" listStyleType="none">
        {connection.warning && (
          <Flex as="li" justify="space-between">
            <Text>
              {example.name} · {example.inbound}
            </Text>
            <Text color={WS.codeAttribute} fontWeight="500">
              At risk
            </Text>
          </Flex>
        )}
      </Box>
      {!connection.warning && (
        <Text color={WS.textMuted}>No travelers at risk</Text>
      )}
    </Box>
    <Flex align="center" gap="14px">
      <Text
        key={connection.delay}
        fontFamily={AUTH_FONTS.display}
        fontSize="22px"
        lineHeight="1.3"
        whiteSpace="nowrap"
        _light={{
          ...LIGHT_EMPHASIS,
          fontSize: "24px",
          letterSpacing: "-0.03em",
        }}
        sx={{ animation: `${reveal} 220ms ease-out`, ...NO_MOTION }}
      >
        {connection.buffer.minutes} min
      </Text>
      <Box flex="1" pt="14px">
        <Box
          aria-hidden
          position="relative"
          h="6px"
          borderRadius="full"
          bg={WS.line}
        >
          <Box
            h="100%"
            bg={connection.warning ? WS.codeAttribute : WS.green}
            borderRadius="full"
            transformOrigin="left"
            transform={`scaleX(${connection.buffer.minutes / connection.buffer.scheduled})`}
            transition="transform 280ms ease-out"
            sx={NO_MOTION}
          />
          <Box
            position="absolute"
            left={`${(connection.buffer.threshold / connection.buffer.scheduled) * 100}%`}
            top="-4px"
            h="14px"
            w="2px"
            borderRadius="full"
            bg={WS.text}
            transform="translateX(-50%)"
          >
            <Text
              position="absolute"
              bottom="100%"
              left="50%"
              transform="translateX(-50%)"
              whiteSpace="nowrap"
              color={WS.textSubtle}
              fontSize="11px"
              lineHeight="16px"
            >
              {connection.buffer.threshold} min
            </Text>
          </Box>
        </Box>
      </Box>
    </Flex>
    <Text color={WS.textMuted} fontSize="13px" lineHeight="1.4">
      {connection.note}
    </Text>
  </>
);

export interface QuickstartPreviewProps {
  example: Example;
  step: QuickstartStep;
  done: boolean;
  connection?: Connection;
  showSql: boolean;
  updateSql?: string;
}

export const QuickstartPreview = ({
  example,
  step,
  done,
  connection,
  showSql,
  updateSql,
}: QuickstartPreviewProps) => (
  <Box
    position="relative"
    borderRadius="15px"
    _light={LIGHT_RESULT_CARD}
    border={`1px solid ${WS.cardEdgeMiddle}`}
    background={`linear-gradient(170deg, ${WS.cardTop}, ${WS.cardBottom})`}
    boxShadow={`inset 0 1px 0 ${WS.cardSheen}, 0 14px 32px -18px ${WS.cardShadow}`}
    minH={{ base: "166px", md: "218px" }}
    minW={0}
    _before={{
      content: '""',
      position: "absolute",
      inset: "-7px",
      borderRadius: "21px",
      border: `1px dashed ${WS.cardFrame}`,
      pointerEvents: "none",
    }}
  >
    {(showSql || step.key === "query") && (
      <SqlPreview sql={step.sql} updateSql={updateSql} />
    )}
    {!showSql && (
      <Flex
        minH={step.key === "query" ? undefined : { base: "166px", md: "218px" }}
        direction="column"
        justify="space-between"
        borderTop={step.key === "query" ? divider : undefined}
        px={{ base: "14px", md: "20px" }}
        py={{ base: "12px", md: "16px" }}
        gap={{ base: "6px", md: "12px" }}
      >
        {step.key === "sources" && (
          <SourceRecords example={example} done={done} />
        )}
        {step.key === "view" && (
          <>
            <Text fontWeight="500">
              {example.name} · {example.inbound} → {example.outbound}
            </Text>
            <Box borderTop={divider} pt="14px">
              <Text {...label}>Departure − updated arrival</Text>
              <Text
                fontFamily={AUTH_FONTS.mono}
                fontSize={{ base: "14px", md: "16px" }}
                mt="6px"
              >
                {example.departure} − ({example.arrival} + 0 min delay)
              </Text>
              <Text
                color={WS.purple200}
                fontFamily={AUTH_FONTS.display}
                fontSize="26px"
                _light={{
                  ...LIGHT_EMPHASIS,
                  color: WS.text,
                  letterSpacing: "-0.03em",
                }}
              >
                = {done ? `${example.minutes} min` : "?"}
              </Text>
            </Box>
            <Text fontSize="13px" color={WS.textMuted}>
              {done
                ? "The view defines this calculation for every traveler."
                : "Create the view to define the connection time."}
            </Text>
          </>
        )}
        {step.key === "query" &&
          (done ? (
            <LookupRow example={example} />
          ) : (
            <Text fontSize="14px" color={WS.textMuted}>
              Run the sample query to see Ada’s row.
            </Text>
          ))}
        {step.key === "index" && (
          <>
            <Flex align="center" justify="space-between">
              <Text fontWeight="500">Lookup by traveler</Text>
              <Text fontSize="13px" color={done ? WS.green : WS.textMuted}>
                {done ? "Key lookup" : "Join on read"}
              </Text>
            </Flex>
            <LookupRow example={example} />
            <Text fontSize="13px" color={WS.textMuted}>
              {done
                ? "Same row. The cluster can now use the index on traveler."
                : "The cluster joins the tables for each lookup."}
            </Text>
          </>
        )}
        {step.key === "live" && connection && (
          <Alerts example={example} connection={connection} />
        )}
      </Flex>
    )}
  </Box>
);
