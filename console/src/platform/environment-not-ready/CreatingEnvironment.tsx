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
import copyToClipboard from "copy-to-clipboard";
import { useAtomValue } from "jotai";
import React from "react";
import { createPortal } from "react-dom";
import { Link, Navigate } from "react-router-dom";

import { useSegment } from "~/analytics/segment";
import { AuthLink } from "~/components/authPageComponents";
import { useAppConfig } from "~/config/useAppConfig";
import { User } from "~/external-library-wrappers/frontegg";
import { SUPPORT_CHAT_URL } from "~/externalUrls";
import dmFontsStylesheetUrl from "~/font/dm-fonts.css?url";
import materializeLogo from "~/img/materialize-logo-white.svg";
import ProfileDropdown from "~/layouts/ProfileDropdown";
import docUrls from "~/mz-doc-urls.json";
import { regionPath } from "~/platform/routeHelpers";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
  Environment,
  useRegionSlug,
} from "~/store/environments";
import { AUTH_COLORS, AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

import {
  AgentPromptParts,
  buildAgentPrompt,
  buildAgentPromptParts,
  hasConnectionDetails,
} from "./agentPrompt";
import { AgentPromptModal } from "./AgentPromptModal";
import {
  getDeploymentPhase,
  getSetupProgress,
  getSetupStage,
  SetupStage,
  SLOW_SETUP_SECONDS,
} from "./setupProgress";
import {
  COMPACT,
  MONO_LABEL,
  NO_MOTION,
  PHONE,
  STACKED,
} from "./waitingScreenStyles";
import { WhatYouWillBuild } from "./WhatYouWillBuild";
import { getWorkload, WorkloadKey, WORKLOADS } from "./workloads";

const READY_TITLE = "Environment ready · Materialize Console";
const SCHEDULE_DEMO_URL = "https://materialize.com/demo/";

const PAGE_BACKGROUND = [
  "radial-gradient(ellipse 38% 49% at 24% 55%, rgba(105, 76, 202, 0.06), transparent 98%)",
  "radial-gradient(ellipse 60% 50% at 54% -10%, #171421, transparent 93%)",
  AUTH_COLORS.surface,
].join(", ");

/** A window too short for the card at its full size: everything tightens. */
const SHORT = "@media (max-height: 830px)";

const GREEN = "#4FCB94";

const CARD_BACKGROUND = [
  `radial-gradient(90% 45% at 50% 0%, ${AUTH_COLORS.cardGlow}, transparent 70%) padding-box`,
  `radial-gradient(120% 60% at 50% 0%, ${AUTH_COLORS.cardSheen}, transparent 60%) padding-box`,
  `linear-gradient(180deg, ${AUTH_COLORS.cardTop}, ${AUTH_COLORS.cardBottom}) padding-box`,
  `linear-gradient(180deg, ${AUTH_COLORS.cardEdgeTop}, ${AUTH_COLORS.cardEdgeMiddle} 45%, ${AUTH_COLORS.cardEdgeFoot}) border-box`,
].join(", ");

const PRIMARY_FILL = `linear-gradient(180deg, ${AUTH_COLORS.purple400}, color-mix(in oklch, ${AUTH_COLORS.purple400} 55%, ${AUTH_COLORS.purple500})) border-box`;
const PRIMARY_FILL_HOVER = `linear-gradient(180deg, ${AUTH_COLORS.purple400}, ${AUTH_COLORS.purple400}) border-box`;
const FOCUS_RING = `0 0 0 3px color-mix(in srgb, ${AUTH_COLORS.purple200} 40%, transparent)`;
const BUTTON_TRANSITION =
  "background-color 0.15s ease, border-color 0.15s ease, box-shadow 0.15s ease, transform 0.1s ease";

const pillStyle = {
  display: "flex",
  alignItems: "center",
  justifyContent: "center",
  gap: "10px",
  width: "100%",
  height: "52px",
  border: `1px solid ${AUTH_COLORS.line}`,
  borderRadius: "999px",
  background: AUTH_COLORS.buttonBackground,
  color: AUTH_COLORS.white,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  fontWeight: "400",
  lineHeight: "24px",
  textDecoration: "none",
  transition: BUTTON_TRANSITION,
  "&:focus-visible": {
    outline: "none",
    borderColor: AUTH_COLORS.purple200,
    boxShadow: FOCUS_RING,
  },
  "@media (forced-colors: active)": {
    "&:focus-visible": { outline: "2px solid Highlight", outlineOffset: "2px" },
  },
  [SHORT]: { height: "48px" },
  ...NO_MOTION,
};

const helpStyle = {
  fontSize: "13px",
  lineHeight: "19.5px",
  color: AUTH_COLORS.textSubtle,
} as const;

const spin = keyframes`
  to { transform: rotate(360deg); }
`;
const pop = keyframes`
  from { transform: scale(0.5); opacity: 0; }
`;
const ring = keyframes`
  from { transform: scale(1); opacity: 0.55; }
  to { transform: scale(1.9); opacity: 0; }
`;
const readyLight = keyframes`
  0%, 100% { opacity: 0; }
  35% { opacity: 1; }
`;
const illuminate = keyframes`
  from { filter: brightness(0.72) saturate(0.65); }
  to { filter: brightness(1) saturate(1); }
`;

/** Seconds since `enabledAt`, or since this page opened until that is known. */
function useElapsedSeconds(enabledAt: string | undefined, isRunning: boolean) {
  const [openedAt, setOpenedAt] = React.useState(() => Date.now());
  const [now, setNow] = React.useState(openedAt);
  const [wasRunning, setWasRunning] = React.useState(isRunning);

  // A wait that starts again, after the environment was ready, is timed from
  // then and not from when the page opened.
  if (isRunning !== wasRunning) {
    setWasRunning(isRunning);
    if (isRunning) {
      const startsAt = Date.now();
      setOpenedAt(startsAt);
      setNow(startsAt);
    }
  }

  React.useEffect(() => {
    if (!isRunning) return;
    const interval = setInterval(() => setNow(Date.now()), 1_000);
    return () => clearInterval(interval);
  }, [isRunning]);

  const startedAt = enabledAt
    ? Math.min(openedAt, new Date(enabledAt).getTime())
    : openedAt;
  return (now - startedAt) / 1_000;
}

/**
 * How many seconds setup took, once it is done. Only known when this page was
 * open to see it finish, and only said when it was quick.
 */
function useSetupSeconds(enabledAt: string | undefined, isReady: boolean) {
  const [openedAt, setOpenedAt] = React.useState(() => Date.now());
  const [wasReady, setWasReady] = React.useState(isReady);
  const [finishedAt, setFinishedAt] = React.useState<number>();

  // Noted while rendering, not in an effect, so the ready state says how long
  // setup took from its first paint. A setup that starts again is timed from
  // then.
  if (isReady !== wasReady) {
    setWasReady(isReady);
    if (isReady) setFinishedAt(Date.now());
    else setOpenedAt(Date.now());
  }

  if (!isReady || finishedAt === undefined) return undefined;
  const startedAt = enabledAt
    ? Math.min(openedAt, new Date(enabledAt).getTime())
    : openedAt;
  const seconds = Math.max(1, Math.round((finishedAt - startedAt) / 1_000));
  return seconds <= SLOW_SETUP_SECONDS ? seconds : undefined;
}

const STAGE_ORDER: SetupStage[] = [
  "creating",
  "starting",
  "connecting",
  "ready",
];

interface Addresses {
  sqlAddress: string;
  httpAddress: string;
}

/**
 * The furthest this setup has got: its stage, its bar and the environment's
 * addresses. A later report that is behind an earlier one, such as a poll
 * with no phase, takes none of them back, so the stage, the bar and what can
 * be copied always agree.
 */
function useFurthest(
  stage: SetupStage,
  progress: number,
  addresses: Addresses | undefined,
) {
  const [furthest, setFurthest] = React.useState({
    stage,
    progress,
    addresses,
  });
  // A ready environment that is setting up again is a new attempt.
  const startsOver = furthest.stage === "ready" && stage !== "ready";
  const isAhead =
    STAGE_ORDER.indexOf(stage) > STAGE_ORDER.indexOf(furthest.stage);
  // Its bar starts from nothing: the progress handed in on this pass was
  // still worked out from the last attempt's clock.
  const next = startsOver
    ? { stage, progress: 0, addresses }
    : {
        stage: isAhead ? stage : furthest.stage,
        progress: Math.max(progress, furthest.progress),
        addresses: addresses ?? furthest.addresses,
      };
  if (
    next.stage !== furthest.stage ||
    next.progress !== furthest.progress ||
    next.addresses?.sqlAddress !== furthest.addresses?.sqlAddress ||
    next.addresses?.httpAddress !== furthest.addresses?.httpAddress
  ) {
    setFurthest(next);
  }
  return next;
}

/** Says so in the tab title, for people who switched tabs while waiting. */
function useReadyTitle(isReady: boolean) {
  React.useEffect(() => {
    if (!isReady) return;
    const previousTitle = document.title;
    document.title = READY_TITLE;
    return () => {
      document.title = previousTitle;
    };
  }, [isReady]);
}

const Divider = () => (
  <Box
    height="1px"
    marginX="calc(-1 * var(--card-pad))"
    marginY="18px"
    background={AUTH_COLORS.hairline}
    sx={{ [SHORT]: { marginY: "14px" } }}
  />
);

const StepLabel = ({ isReady }: { isReady: boolean }) => {
  const segment = {
    width: "26px",
    borderTop: "2px solid rgba(255, 255, 255, 0.42)",
    borderRadius: "2px",
  };
  const current = { ...segment, borderTopColor: AUTH_COLORS.purple200 };
  const upcoming = {
    ...segment,
    borderTop: "2px dashed rgba(255, 255, 255, 0.22)",
  };
  return (
    <Flex alignItems="center" gap="12px">
      <Text {...MONO_LABEL}>
        {isReady ? "Step 4 of 4 · Build" : "Step 3 of 4 · Create environment"}
      </Text>
      <Flex
        aria-hidden
        gap="5px"
        marginLeft="auto"
        sx={{ [PHONE]: { display: "none" } }}
      >
        <Box sx={segment} />
        <Box sx={segment} />
        <Box sx={isReady ? segment : current} />
        <Box sx={isReady ? current : upcoming} />
      </Flex>
    </Flex>
  );
};

const ReadyCheck = () => (
  <Flex
    as="span"
    aria-hidden
    position="relative"
    flex="none"
    alignItems="center"
    justifyContent="center"
    boxSize="28px"
    borderRadius="full"
    background={`color-mix(in srgb, ${GREEN} 16%, transparent)`}
    boxShadow={`inset 0 0 0 1px color-mix(in srgb, ${GREEN} 50%, transparent)`}
    animation={`${pop} 0.42s cubic-bezier(0.2, 0.8, 0.3, 1.25) both`}
    sx={{
      "&::after": {
        content: '""',
        position: "absolute",
        inset: "0",
        borderRadius: "50%",
        border: `1px solid ${GREEN}`,
        opacity: 0,
        animation: `${ring} 0.6s ease-out`,
      },
      "@media (prefers-reduced-motion: reduce)": {
        animation: "none",
        "&::after": { animation: "none" },
      },
    }}
  >
    <chakra.svg
      viewBox="0 0 24 24"
      boxSize="16px"
      fill="none"
      stroke={GREEN}
      strokeWidth="2.2"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <path d="M6.5 12.6l3.7 3.7 7.3-8.1" />
    </chakra.svg>
  </Flex>
);

const SetupStatus = ({
  stage,
  progress,
  regionId,
  isSlow,
  hasCopiedPrompt,
  setupSeconds,
}: {
  stage: SetupStage;
  progress: number;
  regionId: string;
  isSlow: boolean;
  hasCopiedPrompt: boolean;
  /** How long setup took, when this page saw it and it was quick. */
  setupSeconds: number | undefined;
}) => {
  const isReady = stage === "ready";
  const regionInStatus =
    isReady && !hasCopiedPrompt && setupSeconds === undefined;
  // Four stages have to fit on one line, so their names are short.
  const stages: { key: SetupStage; label: string }[] = [
    {
      key: "creating",
      label: regionInStatus ? "Provisioning" : `Provisioning in ${regionId}`,
    },
    { key: "starting", label: "Starting" },
    { key: "connecting", label: "Network" },
    { key: "ready", label: "Ready" },
  ];
  const stageIndex = stages.findIndex(({ key }) => key === stage);

  // The bar and the stages stay when the environment is ready, full and
  // ticked, so nothing in the card moves at that moment.
  return (
    <Flex direction="column">
      <Text
        as="h1"
        display="grid"
        fontFamily={AUTH_FONTS.display}
        fontSize="34px"
        fontWeight="400"
        lineHeight="1.15"
        letterSpacing="-0.03em"
        margin="12px 0 8px"
        sx={{
          [SHORT]: { fontSize: "31px", margin: "10px 0 6px" },
          [PHONE]: { fontSize: "29px" },
          // Both titles size the same grid cell even when only one wraps.
          "& > span": {
            gridArea: "1 / 1",
            display: "flex",
            alignItems: "center",
            textWrap: "balance",
            gap: "12px",
            color: "transparent",
            backgroundImage: `linear-gradient(180deg, ${AUTH_COLORS.white} 20%, ${AUTH_COLORS.titleFoot} 100%)`,
            backgroundClip: "text",
            transition: "opacity 180ms ease-out 100ms, visibility 0s",
            "&[aria-hidden=true]": {
              opacity: 0,
              visibility: "hidden",
              transitionDelay: "0s, 180ms",
            },
            ...NO_MOTION,
            "@media (forced-colors: active)": {
              color: "CanvasText",
              backgroundImage: "none",
            },
          },
        }}
      >
        <span aria-hidden={isReady}>Creating your environment.</span>
        <span aria-hidden={!isReady}>
          Your environment is ready.
          <Box as="span" flex="none" boxSize="28px">
            {isReady && <ReadyCheck />}
          </Box>
        </span>
      </Text>
      {/* Read out when it changes, which is how a screen reader hears that the
          environment is ready. */}
      <Text role="status" fontSize="15px" color={AUTH_COLORS.textMuted}>
        {isReady
          ? hasCopiedPrompt
            ? "Your agent can connect now, or open the console."
            : setupSeconds !== undefined
              ? `Started in ${setupSeconds} ${setupSeconds === 1 ? "second" : "seconds"}.`
              : `Materialize is running in ${regionId}.`
          : isSlow
            ? "Taking longer than usual. Keep this page open."
            : "Choose an example while you wait."}
      </Text>
      <>
        <Box
          role="progressbar"
          aria-label="Environment setup"
          aria-valuemin={0}
          aria-valuemax={100}
          aria-valuenow={Math.round(progress)}
          height="4px"
          marginTop="16px"
          borderRadius="4px"
          overflow="hidden"
          background="rgba(255, 255, 255, 0.09)"
          boxShadow="inset 0 1px 2px rgba(0, 0, 0, 0.45)"
          sx={{ [SHORT]: { marginTop: "14px" } }}
        >
          <Box
            height="100%"
            transform={`translateX(${progress - 100}%)`}
            borderRadius="4px"
            backgroundColor={isReady ? GREEN : AUTH_COLORS.purple200}
            boxShadow={
              isReady
                ? "none"
                : "inset -10px 0 8px -6px rgba(255, 255, 255, 0.65)"
            }
            transition={
              isReady
                ? "transform 420ms ease-out, background-color 300ms ease-out, box-shadow 300ms ease-out"
                : "transform 1s linear"
            }
            sx={NO_MOTION}
          />
        </Box>
        <Flex
          as="ol"
          aria-label="Environment setup stages"
          listStyleType="none"
          wrap="wrap"
          columnGap="18px"
          rowGap="4px"
          marginTop="10px"
          fontSize="13px"
        >
          {stages.map(({ key, label }, i) => {
            const isDone = isReady || i < stageIndex;
            const isCurrent = i === stageIndex;
            const color = isCurrent
              ? isReady
                ? GREEN
                : AUTH_COLORS.text
              : isDone
                ? AUTH_COLORS.textMuted
                : AUTH_COLORS.textFaint;
            return (
              <Text
                as="li"
                key={key}
                aria-current={isCurrent && !isDone ? "step" : undefined}
                sx={{
                  [PHONE]: { display: isCurrent ? "block" : "none" },
                  ...NO_MOTION,
                }}
                color={color}
                textShadow={isCurrent ? "0.25px 0 currentColor" : undefined}
                transition="color 220ms ease-out"
              >
                {isDone && <chakra.span color={GREEN}>✓ </chakra.span>}
                {label}
                {isReady && isCurrent && !regionInStatus && (
                  <chakra.span
                    display="none"
                    color={AUTH_COLORS.textMuted}
                    sx={{ [PHONE]: { display: "inline" } }}
                  >
                    {" · "}
                    {regionId}
                  </chakra.span>
                )}
              </Text>
            );
          })}
        </Flex>
      </>
    </Flex>
  );
};

const WorkloadPicker = ({
  workload,
  onChange,
}: {
  workload: WorkloadKey | undefined;
  onChange: (workload: WorkloadKey | undefined) => void;
}) => {
  const picked = getWorkload(workload);
  return (
    <>
      <Text {...MONO_LABEL}>What are you building?</Text>
      <Flex
        wrap="wrap"
        gap="8px"
        marginTop="10px"
        role="group"
        aria-label="What are you building?"
      >
        {WORKLOADS.map(({ key, name }) => {
          const isPicked = key === workload;
          return (
            <chakra.button
              key={key}
              type="button"
              aria-pressed={isPicked}
              onClick={() => onChange(isPicked ? undefined : key)}
              height="32px"
              paddingX="13px"
              border="1px solid"
              borderColor={isPicked ? AUTH_COLORS.purple200 : AUTH_COLORS.line}
              borderRadius="999px"
              // The pick is an outline and a tint, so the purple button below
              // stays the one obvious next click.
              background={
                isPicked
                  ? `color-mix(in oklch, ${AUTH_COLORS.purple400} 26%, ${AUTH_COLORS.buttonBackground})`
                  : AUTH_COLORS.buttonBackground
              }
              boxShadow={
                isPicked
                  ? "inset 0 1px 0 rgba(255, 255, 255, 0.15), inset 0 0 8px rgba(175, 145, 255, 0.12)"
                  : "inset 0 1px 0 rgba(255, 255, 255, 0.06)"
              }
              color={AUTH_COLORS.text}
              fontFamily={AUTH_FONTS.display}
              fontSize="14px"
              lineHeight="1"
              transition={BUTTON_TRANSITION}
              _hover={{
                background: isPicked
                  ? undefined
                  : AUTH_COLORS.buttonBackgroundHover,
                borderColor: isPicked
                  ? AUTH_COLORS.purple100
                  : AUTH_COLORS.submitLineHover,
              }}
              _active={{ boxShadow: "inset 0 2px 4px rgba(0, 0, 0, 0.3)" }}
              _focusVisible={{
                outline: `2px solid ${AUTH_COLORS.purple200}`,
                outlineOffset: "2px",
              }}
              sx={{
                [COMPACT]: { paddingX: "11px", fontSize: "13.5px" },
                "@media (prefers-reduced-motion: no-preference)": {
                  "&:active": { transform: "scale(0.975)" },
                },
                ...NO_MOTION,
              }}
            >
              {name}
            </chakra.button>
          );
        })}
      </Flex>
      <Text
        {...helpStyle}
        marginTop="10px"
        sx={{ [SHORT]: { marginTop: "8px" } }}
      >
        {!picked
          ? "Optional. Changes the preview and agent prompt."
          : !picked.example
            ? "Your agent will ask what you’re building before it writes any SQL."
            : `Your agent prompt now uses simulated ${picked.name.toLowerCase()} data.`}
      </Text>
    </>
  );
};

const ConsoleAction = ({
  isReady,
  consolePath,
}: {
  isReady: boolean;
  consolePath: string;
}) => (
  <>
    {isReady ? (
      <Box
        as={Link}
        to={consolePath}
        sx={{
          ...pillStyle,
          borderColor: "transparent",
          background: PRIMARY_FILL,
          animation: `${illuminate} 420ms ease-out 160ms backwards`,
          ...NO_MOTION,
          boxShadow:
            "inset 0 1px 0 rgba(255, 255, 255, 0.18), inset 0 -1px 0 rgba(0, 0, 0, 0.16), 0 6px 16px -9px rgba(124, 82, 255, 0.42)",
          "&:hover": {
            background: PRIMARY_FILL_HOVER,
          },
          "@media (prefers-reduced-motion: no-preference)": {
            "&:active": { transform: "scale(0.985)" },
          },
        }}
      >
        Open console &rarr;
      </Box>
    ) : (
      // In the same place and at the same size as the link it becomes, so
      // nothing moves when the environment is ready.
      <chakra.button
        type="button"
        disabled
        sx={{
          ...pillStyle,
          color: AUTH_COLORS.textMuted,
          cursor: "default",
        }}
      >
        <Box
          aria-hidden
          boxSize="14px"
          borderRadius="50%"
          border="1.5px solid rgba(255, 255, 255, 0.25)"
          borderTopColor={AUTH_COLORS.purple200}
          animation={`${spin} 0.9s linear infinite`}
          sx={NO_MOTION}
        />
        Setting up your environment…
      </chakra.button>
    )}
    <Text
      {...helpStyle}
      marginTop="10px"
      textAlign="center"
      sx={{ [SHORT]: { marginTop: "8px" } }}
    >
      {isReady
        ? "Start with the SQL Shell quickstart."
        : "You can open the console when setup finishes."}
    </Text>
  </>
);

const AgentAction = ({
  prompt,
  parts,
  canCopy,
  isReady,
  hasCopied,
  onCopied,
}: {
  prompt: string;
  parts: AgentPromptParts;
  /** Not until the prompt has the environment's addresses in it. */
  canCopy: boolean;
  isReady: boolean;
  /** Whether the prompt as it is now is the one that was copied. */
  hasCopied: boolean;
  onCopied: (prompt: string) => void;
}) => {
  const [isOpen, setIsOpen] = React.useState(false);
  // The prompt whose copy just worked, for two seconds. Each copy answers for
  // itself, so one that fails is never taken for the one before it.
  const [justCopied, setJustCopied] = React.useState<string>();
  React.useEffect(() => {
    if (justCopied === undefined) return;
    const timeout = setTimeout(() => setJustCopied(undefined), 2_000);
    return () => clearTimeout(timeout);
  }, [justCopied]);
  const copy = async () => {
    const worked = await copyToClipboard(prompt).catch(() => false);
    if (!worked) return;
    setJustCopied(prompt);
    onCopied(prompt);
  };
  const isCopied = justCopied === prompt && hasCopied;
  const line = <Box flex="1" height="1px" background={AUTH_COLORS.hairline} />;
  return (
    <Box as="section" aria-labelledby="agent-title">
      <Flex
        alignItems="center"
        gap="14px"
        margin="18px 0 12px"
        whiteSpace="nowrap"
        sx={{ [SHORT]: { margin: "14px 0 10px" } }}
      >
        {line}
        <Text as="h2" id="agent-title" {...helpStyle} fontWeight="400">
          or set it up with your coding agent
        </Text>
        {line}
      </Flex>
      <Flex
        alignItems="center"
        gap="12px"
        sx={{ [PHONE]: { flexDirection: "column", alignItems: "stretch" } }}
      >
        <chakra.button
          type="button"
          disabled={!canCopy}
          onClick={copy}
          sx={{
            ...pillStyle,
            flex: "1",
            height: "44px",
            background: "transparent",
            fontSize: "15px",
            "&:hover:not(:disabled)": {
              background: AUTH_COLORS.submitHover,
              borderColor: AUTH_COLORS.submitLineHover,
            },
            "@media (prefers-reduced-motion: no-preference)": {
              "&:active:not(:disabled)": { transform: "scale(0.985)" },
            },
            "&:disabled": {
              color: AUTH_COLORS.textFaint,
              cursor: "default",
            },
            [SHORT]: { height: "42px" },
            // In a column, `flex: 1` would squash it to the height of its text.
            // A phone keeps the full height to tap, however short its screen.
            [PHONE]: { flex: "none", height: "44px" },
          }}
        >
          {isCopied ? "Copied" : "Copy prompt"}
        </chakra.button>
        <chakra.button
          type="button"
          aria-haspopup="dialog"
          onClick={() => setIsOpen(true)}
          flex="none"
          alignSelf="center"
          borderRadius="3px"
          color={AUTH_COLORS.purple200}
          fontFamily={AUTH_FONTS.body}
          fontSize="14px"
          whiteSpace="nowrap"
          transition="color 0.15s ease"
          _hover={{
            color: AUTH_COLORS.purple100,
            textDecoration: "underline",
            textUnderlineOffset: "3px",
          }}
          _focusVisible={{
            outline: `2px solid ${AUTH_COLORS.purple200}`,
            outlineOffset: "2px",
          }}
        >
          Show prompt
        </chakra.button>
      </Flex>
      <AgentPromptModal
        isOpen={isOpen}
        onClose={() => setIsOpen(false)}
        parts={parts}
        canCopy={canCopy}
        isCopied={isCopied}
        onCopy={copy}
      />
      <Text
        {...helpStyle}
        marginTop="10px"
        sx={{ [SHORT]: { marginTop: "8px" } }}
      >
        {!canCopy ? (
          "You can copy it once your environment has an address."
        ) : (
          <>
            {!hasCopied
              ? "Paste into Claude Code, Cursor or Codex."
              : isReady
                ? "Your environment is ready for your agent."
                : "Your agent can start now."}{" "}
            {/* Stays after the copy, which is when the password is needed. */}
            You&rsquo;ll need an{" "}
            <AuthLink href="/access/app-passwords" isExternal>
              app password
            </AuthLink>
            .
          </>
        )}
      </Text>
    </Box>
  );
};

const FooterLinks = () => {
  const { track } = useSegment();
  return (
    <Flex
      justifyContent="center"
      wrap="wrap"
      columnGap="16px"
      rowGap="8px"
      marginTop="18px"
      marginX="calc(-1 * var(--card-pad))"
      padding="13px var(--card-pad)"
      borderTop={`1px solid ${AUTH_COLORS.hairline}`}
      fontSize="14px"
      lineHeight="21px"
      sx={{
        "& a:not(:hover)": { color: AUTH_COLORS.textMuted },
        [SHORT]: { marginTop: "14px", paddingY: "11px" },
      }}
    >
      <AuthLink
        href={docUrls["/docs/"]}
        isExternal
        onClick={() =>
          track("Link Click", {
            label: "Onboarding Docs CTA",
            href: docUrls["/docs/"],
          })
        }
      >
        Read the docs
      </AuthLink>
      <AuthLink
        href={SUPPORT_CHAT_URL}
        isExternal
        onClick={() =>
          track("Link Click", {
            label: "Community Slack",
            href: SUPPORT_CHAT_URL,
          })
        }
      >
        Join our Slack community
      </AuthLink>
      <AuthLink href={SCHEDULE_DEMO_URL} isExternal>
        Talk to our team
      </AuthLink>
    </Flex>
  );
};

const CreatingEnvironmentPage = ({
  user,
  previewEnvironment,
}: {
  user: User;
  /** An environment to draw in place of the real one, from the preview bar. */
  previewEnvironment?: Environment;
}) => {
  const realEnvironment = useAtomValue(currentEnvironmentState);
  const environment = previewEnvironment ?? realEnvironment;
  const regionId = useAtomValue(currentRegionIdAtom);
  const regionSlug = useRegionSlug();
  const enabled = environment?.state === "enabled" ? environment : undefined;
  const stage = environment && getSetupStage(environment);
  const elapsedSeconds = useElapsedSeconds(
    enabled?.enabledAt,
    stage !== "ready",
  );
  useReadyTitle(stage === "ready");
  const setupSeconds = useSetupSeconds(enabled?.enabledAt, stage === "ready");
  const shown = useFurthest(
    stage ?? "creating",
    environment && stage
      ? getSetupProgress(stage, elapsedSeconds, getDeploymentPhase(environment))
      : 0,
    enabled && {
      sqlAddress: enabled.sqlAddress,
      httpAddress: enabled.httpAddress,
    },
  );
  const [workload, setWorkload] = React.useState<WorkloadKey>();
  // The prompt that was copied, so the note about it goes away as soon as the
  // prompt on the page is a different one.
  const [copiedPrompt, setCopiedPrompt] = React.useState<string>();

  if (
    !environment ||
    !stage ||
    environment.state === "disabled" ||
    environment.state === "unknown"
  ) {
    return <Navigate to="../enable-region" replace />;
  }
  if (
    enabled &&
    (enabled.status.health === "crashed" || enabled.status.health === "blocked")
  ) {
    // The console explains both of these.
    return <Navigate to={regionPath(regionSlug)} replace />;
  }

  const isReady = stage === "ready";
  const consolePath = regionPath(regionSlug);
  const promptDetails = {
    workload,
    user: user.email,
    sqlAddress: shown.addresses?.sqlAddress,
    httpAddress: shown.addresses?.httpAddress,
  };
  const prompt = buildAgentPrompt(promptDetails);
  const hasCopiedPrompt = copiedPrompt === prompt;

  return (
    <Flex
      position="relative"
      flex="1 0 auto"
      alignItems="center"
      justifyContent="center"
      width="100%"
      padding="14px 16px 22px"
      background={PAGE_BACKGROUND}
      color={AUTH_COLORS.text}
      fontFamily={AUTH_FONTS.body}
      fontSize="15px"
      lineHeight="1.5"
      sx={{
        ...AUTH_TEXT_RENDERING,
        // Contain the profile menu while its popup is being positioned.
        contain: "paint",
        "--card-pad": "36px",
        [COMPACT]: { "--card-pad": "30px" },
        [SHORT]: { padding: "10px 16px 14px" },
        [STACKED]: { alignItems: "flex-start", padding: "22px 16px 40px" },
        [PHONE]: { "--card-pad": "22px" },
      }}
    >
      <link rel="stylesheet" href={dmFontsStylesheetUrl} />
      <Box
        position="absolute"
        top="18px"
        right="24px"
        zIndex="1"
        sx={{ [SHORT]: { top: "10px" }, [PHONE]: { right: "12px" } }}
      >
        <ProfileDropdown isCollapsed />
      </Box>
      <Flex
        direction="column"
        alignItems="flex-start"
        maxWidth="100%"
        sx={{ [STACKED]: { alignItems: "center" } }}
      >
        <chakra.img
          src={materializeLogo}
          alt="Materialize"
          display="block"
          height="26px"
          marginBottom="22px"
          sx={{
            [SHORT]: { marginBottom: "16px" },
            "@media (forced-colors: active) and (prefers-color-scheme: light)":
              { filter: "invert(1)" },
          }}
        />
        <Flex
          alignItems="flex-start"
          // Keep 24px side margins near each breakpoint, then let the
          // columns spread out on larger screens.
          gap="min(100vw - 1088px, clamp(72px, 20vw - 160px, 144px))"
          maxWidth="100%"
          sx={{
            [COMPACT]: { gap: "clamp(32px, 100vw - 968px, 80px)" },
            [STACKED]: {
              flexDirection: "column",
              alignItems: "center",
              gap: "44px",
            },
          }}
        >
          {/* First in the page for the keyboard and for screen readers, and
              second on screen: the story sits to its left. */}
          <Box
            position="relative"
            flex="none"
            order={2}
            width="560px"
            maxWidth="100%"
            padding="30px var(--card-pad) 0"
            border="1px solid transparent"
            borderRadius="18px"
            background={CARD_BACKGROUND}
            boxShadow={`0 24px 64px -28px ${AUTH_COLORS.cardShadow}`}
            outline={`1px dashed ${AUTH_COLORS.cardFrame}`}
            outlineOffset="10px"
            sx={{
              "&::before": {
                content: '""',
                position: "absolute",
                zIndex: -1,
                pointerEvents: "none",
                inset: "-120px -135px auto",
                height: "min(680px, 115%)",
                background:
                  "radial-gradient(ellipse closest-side, rgba(144, 111, 255, 0.14), transparent)",
              },
              "&::after": {
                content: '""',
                position: "absolute",
                pointerEvents: "none",
                inset: "0 0 auto",
                height: "190px",
                borderRadius: "inherit",
                background: `radial-gradient(ellipse at 50% 0%, color-mix(in srgb, ${GREEN} 10%, transparent), transparent 70%)`,
                opacity: 0,
                animation: isReady ? `${readyLight} 650ms ease-out` : undefined,
                ...NO_MOTION,
              },
              [COMPACT]: { width: "520px" },
              [SHORT]: { paddingTop: "24px" },
              [STACKED]: { order: 1, width: "560px" },
            }}
          >
            <StepLabel isReady={isReady} />
            <SetupStatus
              stage={shown.stage}
              progress={shown.progress}
              regionId={regionId}
              isSlow={elapsedSeconds > SLOW_SETUP_SECONDS}
              hasCopiedPrompt={hasCopiedPrompt}
              setupSeconds={setupSeconds}
            />
            <Divider />
            <WorkloadPicker workload={workload} onChange={setWorkload} />
            <Box height="16px" sx={{ [SHORT]: { height: "12px" } }} />
            <ConsoleAction isReady={isReady} consolePath={consolePath} />
            <AgentAction
              prompt={prompt}
              parts={buildAgentPromptParts(promptDetails)}
              canCopy={hasConnectionDetails(promptDetails)}
              isReady={isReady}
              hasCopied={hasCopiedPrompt}
              onCopied={setCopiedPrompt}
            />
            <FooterLinks />
          </Box>
          <WhatYouWillBuild workload={workload} />
        </Flex>
      </Flex>
    </Flex>
  );
};

// Loaded only where the stack switcher is on, so never on the production
// console. The tests leave it out.
const PreviewStatesBar =
  import.meta.env.MODE !== "test"
    ? React.lazy(() => import("./PreviewStatesBar"))
    : undefined;

export const CreatingEnvironment = ({ user }: { user: User }) => {
  // A new key starts the page over. Only the preview bar asks for one.
  const [run, setRun] = React.useState(0);
  const regionId = useAtomValue(currentRegionIdAtom);
  // What the preview bar asks the page to draw. The store is left alone.
  const [preview, setPreview] = React.useState<Environment>();
  const appConfig = useAppConfig();
  const showsPreviewBar =
    appConfig.mode === "cloud" && appConfig.stackSwitcherEnabled;
  const shownPreview = showsPreviewBar ? preview : undefined;
  return (
    <>
      {/* Scope the mobile viewport to this route so the rest of Console keeps its layout. */}
      {createPortal(
        <meta name="viewport" content="width=device-width, initial-scale=1" />,
        document.head,
      )}
      <CreatingEnvironmentPage
        // Another region is another setup, and so is leaving a preview:
        // nothing carries over, least of all its addresses.
        key={`${regionId}:${run}:${Boolean(shownPreview)}`}
        user={user}
        previewEnvironment={shownPreview}
      />
      {PreviewStatesBar && showsPreviewBar && (
        <React.Suspense fallback={null}>
          <PreviewStatesBar
            onPreview={setPreview}
            onRestart={() => setRun((n) => n + 1)}
          />
        </React.Suspense>
      )}
    </>
  );
};
