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
 * The live panels on the right of each step: the three sources, the view's
 * result, and the ops agent that reads it.
 */

import {
  Box,
  Button,
  Code,
  FormControl,
  FormLabel,
  HStack,
  Input,
  Select,
  SimpleGrid,
  Table,
  Tbody,
  Td,
  Text,
  Textarea,
  Th,
  Thead,
  Tr,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { useAtomValue, useSetAtom } from "jotai";
import React from "react";

import { MaterializeTheme } from "~/theme";

import {
  Audience,
  AUDIENCES,
  INSTRUCTION_PRESETS,
  nameCandidates,
  scriptedAnswer,
} from "./agent";
import { Flash, LiveLabel } from "./components";
import {
  BACKGROUND_FLIGHTS,
  BOOKINGS,
  DELAY_CHOICES,
  FLIGHTS,
  INBOUND_FLIGHTS,
  INITIAL_DELAYS,
  LATER_FLIGHTS,
  LIVE_VIEW_NAME,
  MAX_NAMED_TRAVELERS,
} from "./constants";
import {
  agentReadMsAtom,
  formatCount,
  formatMs,
  sourceDataAtom,
} from "./liveStats";
import {
  askLocalModel,
  buildPrompt,
  MAX_INSTRUCTIONS_LENGTH,
  MAX_QUESTION_LENGTH,
  useLocalModel,
} from "./localModel";
import { useReadAsAgent } from "./queries";
import {
  ConnectionRiskRow,
  ConnectionStatus,
  updateDelayStatement,
} from "./sql";
import { useQuickstartTracking } from "./store";

const SourceCard = ({
  name,
  footer,
  children,
}: React.PropsWithChildren<{
  name: string;
  /** Says how much more the table holds than the rows shown. */
  footer: string;
}>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Box
      px="2.5"
      py="2"
      borderWidth="1px"
      borderColor={colors.border.primary}
      borderRadius="lg"
      bg={colors.background.primary}
      minWidth="0"
    >
      <Text textStyle="text-small" fontFamily="mono" fontWeight="500" mb="1.5">
        {name}
      </Text>
      {children}
      <Text
        pt="1.5"
        borderTopWidth="1px"
        borderColor={colors.border.primary}
        fontSize="xs"
        color={colors.foreground.secondary}
        sx={{ fontVariantNumeric: "tabular-nums" }}
      >
        {footer}
      </Text>
    </Box>
  );
};

const SourceRow = ({
  primary,
  secondary,
  flashValue,
  flashOnMount,
}: {
  primary: string;
  secondary: string;
  flashValue?: unknown;
  flashOnMount?: boolean;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <Flash
      value={flashValue}
      flashOnMount={flashOnMount}
      py="1"
      borderTopWidth="1px"
      borderColor={colors.border.primary}
      textStyle="text-small"
      whiteSpace="nowrap"
      overflow="hidden"
      textOverflow="ellipsis"
    >
      {primary}{" "}
      <Text as="span" color={colors.foreground.secondary}>
        · {secondary}
      </Text>
    </Flash>
  );
};

const seededSeats = (flight: string) =>
  FLIGHTS.find((f) => f.flight === flight)?.seatsLeft ?? 0;

/** Seeded travelers keep their order, and travelers who book later follow. */
const seededRank = (traveler: string) => {
  const rank = BOOKINGS.findIndex((b) => b.traveler === traveler);
  return rank === -1 ? BOOKINGS.length : rank;
};

/** The three demo tables side by side, with delays changing as they stream in. */
export const SourcesPanel = () => {
  const live = useAtomValue(sourceDataAtom);
  // Until the subscriptions deliver, show the rows the tour seeded.
  const isLive = live !== undefined;
  const delays = live?.delays ?? INITIAL_DELAYS;
  const bookings = React.useMemo(
    () =>
      live
        ? [...live.bookings].sort(
            (a, b) => seededRank(a.traveler) - seededRank(b.traveler),
          )
        : BOOKINGS,
    [live],
  );
  return (
    <VStack alignItems="stretch" spacing="3" data-testid="quickstart-sources">
      <HStack justifyContent="space-between">
        <Text textStyle="text-ui-med">Three sources, three shapes of data</Text>
        <LiveLabel>Streaming</LiveLabel>
      </HStack>
      <SimpleGrid
        templateColumns={{
          base: "minmax(0, 1fr)",
          md: "minmax(0, 1fr) minmax(0, 1.05fr) minmax(0, 1.2fr)",
        }}
        spacing="2.5"
      >
        <SourceCard
          name="schedules"
          footer={`+ ${BACKGROUND_FLIGHTS * 3} more flights`}
        >
          {FLIGHTS.map((f) => (
            <SourceRow
              key={f.flight}
              primary={f.flight}
              secondary={
                f.arrivesAt ? `arr ${f.arrivesAt}` : `dep ${f.departsAt}`
              }
            />
          ))}
        </SourceCard>
        <SourceCard
          name="flight_status"
          footer={`+ ${BACKGROUND_FLIGHTS * 3} more flights`}
        >
          {INBOUND_FLIGHTS.map((flight) => (
            <SourceRow
              key={flight}
              primary={flight}
              secondary={delays[flight] ? `+${delays[flight]} min` : "on time"}
              flashValue={delays[flight]}
            />
          ))}
          {LATER_FLIGHTS.map((flight) => {
            const seats = live?.seats[flight] ?? seededSeats(flight);
            return (
              <SourceRow
                key={flight}
                primary={flight}
                secondary={`${seats} ${seats === 1 ? "seat" : "seats"}`}
                flashValue={seats}
              />
            );
          })}
        </SourceCard>
        <SourceCard
          name="bookings"
          footer={
            live?.bookingCount === undefined
              ? "counting bookings…"
              : `${formatCount(live.bookingCount)} bookings in all`
          }
        >
          {bookings.map((b) => (
            <SourceRow
              key={b.traveler}
              primary={b.traveler}
              secondary={`${b.inbound.slice(3)}→${b.outbound.slice(3)}`}
              flashValue={b.traveler}
              flashOnMount={isLive}
            />
          ))}
        </SourceCard>
      </SimpleGrid>
    </VStack>
  );
};

const StatusPill = ({ status }: { status: ConnectionStatus }) => {
  const { colors } = useTheme<MaterializeTheme>();
  const style = {
    "will miss": { bg: colors.background.error, color: colors.accent.red },
    "at risk": {
      bg: colors.background.warn,
      color: colors.foreground.primary,
    },
    "on track": {
      bg: `color-mix(in srgb, ${colors.accent.green} 14%, transparent)`,
      color: colors.accent.darkGreen,
    },
  }[status];
  return (
    <Box
      as="span"
      px="2"
      py="0.5"
      borderRadius="full"
      fontSize="xs"
      fontWeight="600"
      whiteSpace="nowrap"
      {...style}
    >
      {status}
    </Box>
  );
};

export interface ConnectionRiskTableProps {
  rows: ConnectionRiskRow[];
  /** Shown at the right of the header, e.g. "Live" or when the snapshot was taken. */
  freshness: React.ReactNode;
  /** A finding to draw attention to, shown right under the table. */
  highlight?: string;
  /** How many rows the whole view has. The table shows only a few of them. */
  total?: number;
  note?: string;
  /** Controls for the table, shown between its title and its rows. */
  children?: React.ReactNode;
}

const STATUS_ORDER: Record<ConnectionStatus, number> = {
  "will miss": 0,
  "at risk": 1,
  "on track": 2,
};

const TABLE_ROW_HEIGHT_PX = 30;
/**
 * Room for as many travelers as the tour ever shows at once, so that a
 * booking or a cancellation never moves what sits under the table.
 */
const TABLE_HEIGHT_PX = (MAX_NAMED_TRAVELERS + 1) * TABLE_ROW_HEIGHT_PX;

/** The view's result: one row per traveler with a connection. */
export const ConnectionRiskTable = ({
  rows,
  freshness,
  highlight,
  total,
  note,
  children,
}: ConnectionRiskTableProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  // Travelers in trouble come first, so they are never pushed out of sight.
  const sorted = React.useMemo(
    () =>
      [...rows].sort(
        (a, b) =>
          STATUS_ORDER[a.status] - STATUS_ORDER[b.status] ||
          a.traveler.localeCompare(b.traveler),
      ),
    [rows],
  );
  // Rows that arrive after the first result flash, to show a new booking.
  const [hadRows, setHadRows] = React.useState(false);
  const hasRows = rows.length > 0;
  React.useEffect(() => {
    if (hasRows) setHadRows(true);
  }, [hasRows]);
  const header = {
    px: "1.5",
    py: "1.5",
    textTransform: "none",
    letterSpacing: "normal",
    fontWeight: "500",
    fontSize: "xs",
    color: colors.foreground.secondary,
  } as const;
  return (
    <VStack alignItems="stretch" spacing="2.5" data-testid="quickstart-view">
      <HStack justifyContent="space-between" spacing="2">
        <Text textStyle="text-ui-med" fontFamily="mono">
          {LIVE_VIEW_NAME}
        </Text>
        {freshness}
      </HStack>
      {/* Above the rows, so that nothing the table does can move them. */}
      {children}
      <Box overflow="auto" height={`${TABLE_HEIGHT_PX}px`} flexShrink={0}>
        <Table
          variant="unstyled"
          size="sm"
          sx={{
            "th, td": { fontSize: "13px", lineHeight: "1.4" },
            tr: { height: `${TABLE_ROW_HEIGHT_PX}px` },
          }}
        >
          <Thead>
            <Tr>
              <Th {...header}>traveler</Th>
              <Th {...header}>tier</Th>
              <Th {...header}>connection</Th>
              <Th {...header} isNumeric>
                layover
              </Th>
              <Th {...header}>status</Th>
            </Tr>
          </Thead>
          <Tbody>
            {sorted.map((row) => (
              <Tr
                key={row.traveler}
                borderTopWidth="1px"
                borderColor={colors.border.primary}
              >
                <Td px="1.5" py="1" fontWeight="500" whiteSpace="nowrap">
                  {row.traveler}
                </Td>
                <Td px="1.5" py="1" color={colors.foreground.secondary}>
                  {row.tier}
                </Td>
                <Td
                  px="1.5"
                  py="1"
                  color={colors.foreground.secondary}
                  whiteSpace="nowrap"
                >
                  {row.inbound} → {row.outbound}
                </Td>
                <Td p="0" isNumeric whiteSpace="nowrap">
                  <Flash
                    value={row.layoverMin}
                    flashOnMount={hadRows}
                    px="1.5"
                    py="1"
                    sx={{ fontVariantNumeric: "tabular-nums" }}
                  >
                    {row.layoverMin < 0
                      ? `misses by ${-row.layoverMin} min`
                      : `${row.layoverMin} min`}
                  </Flash>
                </Td>
                <Td px="1.5" py="1">
                  <StatusPill status={row.status} />
                </Td>
              </Tr>
            ))}
          </Tbody>
        </Table>
      </Box>
      {highlight && (
        <Text textStyle="text-ui-med" data-testid="quickstart-view-highlight">
          {highlight}
        </Text>
      )}
      {total !== undefined && (
        <Text
          fontSize="xs"
          color={colors.foreground.secondary}
          sx={{ fontVariantNumeric: "tabular-nums" }}
          data-testid="quickstart-view-total"
        >
          The {rows.length} travelers this demo follows, out of{" "}
          {formatCount(total)} connections in the view.
        </Text>
      )}
      {note && (
        <Text textStyle="text-small" color={colors.foreground.secondary}>
          {note}
        </Text>
      )}
    </VStack>
  );
};

export interface DelayFormProps {
  onSend: (flight: string, minutes: number) => void;
  isSending: boolean;
}

/** Lets the user push a delay of their own onto an inbound flight. */
export const DelayForm = ({ onSend, isSending }: DelayFormProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const [flight, setFlight] = React.useState(INBOUND_FLIGHTS[1]);
  const [minutes, setMinutes] = React.useState<number>(DELAY_CHOICES[1]);
  return (
    <VStack
      as="form"
      alignItems="stretch"
      spacing="2"
      p="3"
      borderWidth="1px"
      borderColor={colors.border.secondary}
      borderRadius="xl"
      bg={colors.background.secondary}
      onSubmit={(e: React.FormEvent) => {
        e.preventDefault();
        onSend(flight, minutes);
      }}
    >
      <HStack alignItems="flex-end" spacing="2.5" flexWrap="wrap">
        <FormControl width="auto">
          <FormLabel htmlFor="quickstart-flight" textStyle="text-small" mb="1">
            Inbound flight
          </FormLabel>
          <Select
            id="quickstart-flight"
            bg={colors.background.primary}
            fontSize="14px"
            value={flight}
            onChange={(e) => setFlight(e.target.value)}
          >
            {INBOUND_FLIGHTS.map((f) => (
              <option key={f}>{f}</option>
            ))}
          </Select>
        </FormControl>
        <FormControl width="auto">
          <FormLabel htmlFor="quickstart-delay" textStyle="text-small" mb="1">
            Delay
          </FormLabel>
          <Select
            id="quickstart-delay"
            bg={colors.background.primary}
            fontSize="14px"
            value={minutes}
            onChange={(e) => setMinutes(Number(e.target.value))}
          >
            {DELAY_CHOICES.map((m) => (
              <option key={m} value={m}>
                {m} min
              </option>
            ))}
          </Select>
        </FormControl>
        <Button
          type="submit"
          variant="primary"
          isLoading={isSending}
          loadingText="Sending"
          data-testid="quickstart-send-delay"
        >
          Send delay
        </Button>
      </HStack>
      <Code
        bg="transparent"
        p="0"
        fontSize="11px"
        color={colors.foreground.secondary}
        whiteSpace="pre-wrap"
      >
        {updateDelayStatement(flight, minutes, { forExecution: false })};
      </Code>
    </VStack>
  );
};

/** A delay the user sent, which the desk reacts to. */
export interface SentDelay {
  /** Goes up with every delay sent, so the same delay sent twice counts twice. */
  id: number;
  flight: string;
  minutes: number;
}

interface ShownAnswer {
  question: string;
  text: string;
  status?: ConnectionStatus;
  /** Whether the browser's model wrote the text. */
  byModel: boolean;
  via?: "mcp" | "sql";
  readMs?: number;
}

const SUGGESTIONS: Record<Audience, string[]> = {
  agent: ["Who needs help?", "Can Marcus Lee make it?"],
  guest: ["I'm Marcus Lee, will I make it?", "I'm Aisha Khan, any options?"],
};

const FIRST_QUESTION = "Who needs help right now?";

export interface AgentPanelProps {
  /** The last delay the user sent. The desk answers again when it changes. */
  sentDelay: SentDelay | undefined;
}

/**
 * The connection desk: ask in your own words whether a traveler will make
 * their connection and what their options are. Each question reads both live
 * views through the environment's MCP server, so the answer is current as of
 * the moment it was asked. The answer then stays put until the next question
 * or the next delay the user sends; the live feed never rewrites it.
 */
export const AgentPanel = ({ sentDelay }: AgentPanelProps) => {
  const { colors } = useTheme<MaterializeTheme>();
  const tracking = useQuickstartTracking();
  const model = useLocalModel();
  const hasModel = model.status === "ready";
  const [audience, setAudience] = React.useState<Audience>("agent");
  const [instructions, setInstructions] = React.useState(
    INSTRUCTION_PRESETS.agent,
  );
  const [isEditingInstructions, setIsEditingInstructions] =
    React.useState(false);
  const [draft, setDraft] = React.useState("");
  const [answer, setAnswer] = React.useState<ShownAnswer>();
  const [isPending, setIsPending] = React.useState(false);
  const latestAsk = React.useRef(0);
  const subject = React.useRef<string>();
  const { mutateAsync: read } = useReadAsAgent();
  const setAgentReadMs = useSetAtom(agentReadMsAtom);

  const isWarm = React.useRef(false);

  const ask = async (question: string, kind: "typed" | "auto") => {
    const id = ++latestAsk.current;
    setIsPending(true);
    try {
      // The very first read sets up the connection and is far slower than
      // any after it. Do it once unseen, so the time shown is a typical one.
      if (!isWarm.current) {
        await read([]).catch(() => undefined);
        isWarm.current = true;
      }
      const data = await read([
        ...nameCandidates(question),
        ...(subject.current ? [subject.current] : []),
      ]);
      if (data.via === "mcp") setAgentReadMs(data.elapsedMs);
      const scripted = scriptedAnswer({
        ...data,
        question,
        audience,
        subject: subject.current,
      });
      let text = scripted.text;
      let byModel = false;
      // The desk's own questions get the exact wording straight away. What
      // the user types goes to the model, where the browser has one.
      if (kind === "typed" && hasModel) {
        try {
          text = await askLocalModel(
            buildPrompt(question, {
              ...data,
              instructions,
              subject: scripted.subject,
            }),
          );
          byModel = true;
        } catch {
          // Keep the scripted answer.
        }
      }
      tracking.action("ask_agent", { success: true, detail: kind });
      if (id !== latestAsk.current) return;
      subject.current = scripted.subject;
      setAnswer({
        question,
        text,
        status: scripted.status,
        byModel,
        via: data.via,
        readMs: data.elapsedMs,
      });
    } catch {
      tracking.action("ask_agent", { success: false, detail: kind });
      if (id !== latestAsk.current) return;
      setAnswer({
        question,
        text: "The desk could not read the views just now.",
        byModel: false,
      });
    } finally {
      if (id === latestAsk.current) setIsPending(false);
    }
  };
  const askRef = React.useRef(ask);
  askRef.current = ask;

  // Answer once when the desk opens, and again for each delay the user sends.
  const delayId = sentDelay?.id;
  React.useEffect(() => {
    askRef.current(
      sentDelay
        ? `Who is affected by the ${sentDelay.minutes} min delay to ${sentDelay.flight}?`
        : FIRST_QUESTION,
      "auto",
    );
    // Only a new delay asks again, not a new object for the same one.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [delayId]);

  // Says why answers are scripted, where they are.
  const modelNote = hasModel
    ? undefined
    : model.status === "failed"
      ? `Chrome's built-in model could not start${model.error ? ` (${model.error})` : ""}, so answers are scripted.`
      : model.status === "starting" || model.status === "downloading"
        ? "Chrome's built-in model is still loading. Answers are scripted until it is ready."
        : undefined;

  return (
    <VStack
      alignItems="stretch"
      spacing="2"
      px="3.5"
      py="2.5"
      borderRadius="lg"
      bg={
        answer?.status === "will miss"
          ? colors.background.error
          : colors.background.secondary
      }
      transition="background-color 0.3s"
      data-testid="quickstart-agent"
    >
      <HStack spacing="2.5">
        <Text
          fontSize="11px"
          fontWeight="600"
          letterSpacing="0.06em"
          textTransform="uppercase"
          color={colors.foreground.secondary}
          whiteSpace="nowrap"
        >
          Connection desk
        </Text>
        <HStack spacing="0" role="group" aria-label="Answer for">
          {AUDIENCES.map(({ id, label }, i) => (
            <Button
              key={id}
              size="xs"
              variant="secondary"
              fontSize="12px"
              fontWeight="500"
              borderLeftRadius={i === 0 ? "md" : "0"}
              borderRightRadius={i === AUDIENCES.length - 1 ? "md" : "0"}
              ml={i === 0 ? "0" : "-1px"}
              aria-pressed={audience === id}
              borderColor={
                audience === id ? colors.accent.brightPurple : undefined
              }
              zIndex={audience === id ? 1 : 0}
              title={`Answer for ${id === "guest" ? "the traveler themselves" : "a support agent"}`}
              onClick={() => {
                setAudience(id);
                setInstructions(INSTRUCTION_PRESETS[id]);
              }}
              data-testid={`quickstart-agent-as-${id}`}
            >
              {label}
            </Button>
          ))}
        </HStack>
        <Text
          ml="auto"
          fontSize="xs"
          color={colors.foreground.secondary}
          textAlign="right"
          title={`Each question reads both views with the same tool call a connected MCP client makes. ${
            hasModel
              ? "A small model built into your browser words the answers to what you type, and nothing leaves your machine."
              : "This browser has no built-in model ready, so the wording is scripted. In Chrome with its built-in model, a model writes the answers and follows instructions you can edit."
          }`}
          data-testid="quickstart-agent-source"
        >
          {isPending
            ? "Reading the views…"
            : answer?.readMs === undefined
              ? ""
              : `${answer.byModel ? "Browser model" : "Scripted"} · ${answer.via === "mcp" ? "MCP" : "SQL"} read ${formatMs(answer.readMs)}`}
        </Text>
      </HStack>
      <Box
        minHeight="62px"
        opacity={isPending && answer ? 0.55 : 1}
        transition="opacity 0.2s"
        role="status"
        data-status={answer?.status}
        data-testid="quickstart-agent-answer"
      >
        {answer && (
          <>
            <Text fontSize="xs" color={colors.foreground.secondary} mb="0.5">
              {answer.question}
            </Text>
            <Text textStyle="text-ui-reg" lineHeight="1.5">
              {answer.text}
            </Text>
          </>
        )}
      </Box>
      <HStack
        as="form"
        spacing="1.5"
        onSubmit={(e: React.FormEvent) => {
          e.preventDefault();
          const text = draft.trim();
          if (!text) return;
          setDraft("");
          ask(text, "typed");
        }}
      >
        <Input
          size="sm"
          borderRadius="md"
          bg={colors.background.primary}
          value={draft}
          maxLength={MAX_QUESTION_LENGTH}
          onChange={(e) => setDraft(e.target.value)}
          placeholder={
            audience === "guest"
              ? "Say who you are and ask about your trip"
              : "Ask about a traveler or about everyone"
          }
          aria-label="Ask the connection desk"
          data-testid="quickstart-agent-input"
        />
        <Button type="submit" size="sm" variant="primary" flexShrink={0}>
          Ask
        </Button>
      </HStack>
      <HStack spacing="1.5" flexWrap="wrap">
        {SUGGESTIONS[audience].map((suggestion) => (
          <Button
            key={suggestion}
            size="xs"
            variant="secondary"
            fontSize="12px"
            fontWeight="400"
            onClick={() => ask(suggestion, "typed")}
            data-testid="quickstart-agent-suggestion"
          >
            {suggestion}
          </Button>
        ))}
        {hasModel && (
          <Button
            ml="auto"
            size="xs"
            variant="link"
            fontSize="12px"
            fontWeight="400"
            onClick={() => setIsEditingInstructions((open) => !open)}
            aria-expanded={isEditingInstructions}
            data-testid="quickstart-agent-edit-instructions"
          >
            {isEditingInstructions ? "Hide instructions" : "Edit instructions"}
          </Button>
        )}
      </HStack>
      {modelNote && (
        <Text
          fontSize="xs"
          color={colors.foreground.secondary}
          data-testid="quickstart-agent-model-note"
        >
          {modelNote}
        </Text>
      )}
      {hasModel && isEditingInstructions && (
        <Textarea
          size="sm"
          rows={2}
          fontSize="13px"
          borderRadius="md"
          bg={colors.background.primary}
          value={instructions}
          maxLength={MAX_INSTRUCTIONS_LENGTH}
          onChange={(e) => setInstructions(e.target.value)}
          aria-label="How the desk should answer"
          data-testid="quickstart-agent-instructions"
        />
      )}
    </VStack>
  );
};
