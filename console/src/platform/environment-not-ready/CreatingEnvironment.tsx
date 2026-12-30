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
  ModalContent,
  ModalOverlay,
  Text,
} from "@chakra-ui/react";
import { keyframes } from "@emotion/react";
import copyToClipboard from "copy-to-clipboard";
import { useAtomValue } from "jotai";
import React from "react";
import { createPortal } from "react-dom";
import { Link, Navigate } from "react-router-dom";

import { useSegment } from "~/analytics/segment";
import { AuthLink } from "~/components/authPageComponents";
import { MaterializeLogo } from "~/components/MaterializeLogo";
import { Modal } from "~/components/Modal";
import { useAppConfig } from "~/config/useAppConfig";
import { User } from "~/external-library-wrappers/frontegg";
import { SUPPORT_CHAT_URL } from "~/externalUrls";
import dmFontsStylesheetUrl from "~/font/dm-fonts.css?url";
import { useIsAccountSettingsOpen } from "~/hooks/useIsAccountSettingsOpen";
import ProfileDropdown from "~/layouts/ProfileDropdown";
import docUrls from "~/mz-doc-urls.json";
import { regionPath } from "~/platform/routeHelpers";
import { regionIdToSlug } from "~/store/cloudRegions";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
  Environment,
  environmentsWithHealth,
  useRegionSlug,
} from "~/store/environments";
import { AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

import {
  AgentPromptParts,
  buildAgentPrompt,
  buildAgentPromptParts,
  hasConnectionDetails,
} from "./agentPrompt";
import {
  AgentPromptModal,
  AppPasswordLink,
  CopyPromptLabel,
} from "./AgentPromptModal";
import {
  getDeploymentPhase,
  getSetupProgress,
  getSetupStage,
  SetupStage,
  SLOW_SETUP_SECONDS,
} from "./setupProgress";
import {
  COMPACT,
  DIALOG_CONTAINER,
  LINK_COLORS,
  MONO_LABEL,
  NO_MOTION,
  overlayStyle,
  PHONE,
  PRIMARY_FILL,
  PRIMARY_FILL_HOVER,
  STACKED,
} from "./waitingScreenStyles";
import { ink, WS, WS_VARIABLES } from "./waitingScreenTheme";
import { WhatYouWillBuild } from "./WhatYouWillBuild";
import { getWorkload, WorkloadKey, WORKLOADS } from "./workloads";

const READY_TITLE = "Environment ready · Materialize Console";
const SETUP_TITLE_ID = "environment-setup-title";
const SCHEDULE_DEMO_URL = "https://materialize.com/demo/";

const PAGE_BACKGROUND = [
  "radial-gradient(ellipse 38% 49% at 24% 55%, rgba(105, 76, 202, 0.06), transparent 98%)",
  `radial-gradient(ellipse 60% 50% at 54% -10%, ${WS.surfaceGlow}, transparent 93%)`,
  WS.surface,
].join(", ");

/** A window too short for the card at its full size: everything tightens. */
const SHORT = "@media (max-height: 830px)";

const GREEN = WS.green;

const CARD_BACKGROUND = [
  `radial-gradient(90% 45% at 50% 0%, ${WS.cardGlow}, transparent 70%) padding-box`,
  `radial-gradient(120% 60% at 50% 0%, ${WS.cardSheen}, transparent 60%) padding-box`,
  `linear-gradient(180deg, ${WS.cardTop}, ${WS.cardBottom}) padding-box`,
  `linear-gradient(180deg, ${WS.cardEdgeTop}, ${WS.cardEdgeMiddle} 45%, ${WS.cardEdgeFoot}) border-box`,
].join(", ");

/**
 * The dialog clips the menu, and is never shorter than its card. This fits
 * below the button in both the card and the window.
 */
const PROFILE_MENU_HEIGHT = "min(600px, calc(100dvh - 80px))";
/** Below Frontegg's Account settings, which are at 1300. */
const BELOW_ACCOUNT_SETTINGS = 1200;

const FOCUS_RING = `0 0 0 3px color-mix(in srgb, ${WS.purple200} 40%, transparent)`;
const BUTTON_TRANSITION =
  "background-color 0.15s ease, border-color 0.15s ease, box-shadow 0.15s ease, transform 0.1s ease";

const pillStyle = {
  display: "flex",
  alignItems: "center",
  justifyContent: "center",
  gap: "10px",
  width: "100%",
  height: "52px",
  border: `1px solid ${WS.line}`,
  borderRadius: "999px",
  background: WS.buttonBackground,
  color: WS.buttonText,
  fontFamily: AUTH_FONTS.display,
  fontSize: "17px",
  fontWeight: "400",
  lineHeight: "24px",
  textDecoration: "none",
  transition: BUTTON_TRANSITION,
  "&:focus-visible": {
    outline: "none",
    borderColor: WS.purple200,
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
  color: WS.textSubtle,
} as const;

const spin = keyframes`
  to { transform: rotate(360deg); }
`;
const drawCheck = keyframes`
  from { stroke-dashoffset: 1; }
  to { stroke-dashoffset: 0; }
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
function useSetupTiming(enabledAt: string | undefined, isReady: boolean) {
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

  if (!isReady || finishedAt === undefined) {
    return { completedHere: false, setupSeconds: undefined };
  }
  const startedAt = enabledAt
    ? Math.min(openedAt, new Date(enabledAt).getTime())
    : openedAt;
  const seconds = Math.max(1, Math.round((finishedAt - startedAt) / 1_000));
  return {
    completedHere: true,
    setupSeconds: seconds <= SLOW_SETUP_SECONDS ? seconds : undefined,
  };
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
    background={WS.hairline}
    sx={{ [SHORT]: { marginY: "14px" } }}
  />
);

const ReadyCheck = ({ animate }: { animate: boolean }) => (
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
      <chakra.path
        d="M6.5 12.6l3.7 3.7 7.3-8.1"
        pathLength={1}
        strokeDasharray="1 1"
        animation={animate ? `${drawCheck} 300ms ease-out` : undefined}
        sx={NO_MOTION}
      />
    </chakra.svg>
  </Flex>
);

const SetupStatus = ({
  stage,
  progress,
  regionId,
  isSlow,
  hasCopiedPrompt,
  completedHere,
  setupSeconds,
}: {
  stage: SetupStage;
  progress: number;
  regionId: string;
  isSlow: boolean;
  hasCopiedPrompt: boolean;
  completedHere: boolean;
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
        id={SETUP_TITLE_ID}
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
            backgroundImage: `linear-gradient(180deg, ${WS.titleTop} 20%, ${WS.titleFoot} 100%)`,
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
            {isReady && <ReadyCheck animate={completedHere} />}
          </Box>
        </span>
      </Text>
      {/* Read out when it changes, which is how a screen reader hears that the
          environment is ready. */}
      <Text role="status" fontSize="15px" color={WS.textMuted}>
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
          background={ink(0.09)}
          boxShadow={`inset 0 1px 2px ${WS.insetShadow}`}
          sx={{ [SHORT]: { marginTop: "14px" } }}
        >
          <Box
            height="100%"
            transform={`translateX(${progress - 100}%)`}
            borderRadius="4px"
            backgroundColor={isReady ? GREEN : WS.purple200}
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
                : WS.text
              : isDone
                ? WS.textMuted
                : WS.textFaint;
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
                    color={WS.textMuted}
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
              position="relative"
              height="32px"
              paddingX="14px"
              border="1px solid"
              borderColor={isPicked ? WS.purple200 : WS.line}
              borderRadius="999px"
              // The pick is an outline and a tint, so the purple button below
              // stays the one obvious next click.
              background={isPicked ? WS.chipSelected : WS.chip}
              color={isPicked ? WS.purple100 : WS.text}
              fontFamily={AUTH_FONTS.display}
              fontSize="14px"
              lineHeight="1"
              transition={BUTTON_TRANSITION}
              _hover={{
                background: isPicked ? undefined : WS.chipHover,
                borderColor: isPicked ? WS.purple100 : WS.submitLineHover,
              }}
              _active={{ boxShadow: "inset 0 2px 4px rgba(0, 0, 0, 0.3)" }}
              _focusVisible={{
                outline: `2px solid ${WS.purple200}`,
                outlineOffset: "2px",
              }}
              sx={{
                [COMPACT]: { paddingX: "13px", fontSize: "13.5px" },
                [PHONE]: { height: "40px" },
                "@media (prefers-reduced-motion: no-preference)": {
                  "&:active": { transform: "scale(0.975)" },
                },
                ...NO_MOTION,
              }}
            >
              {isPicked && (
                <Box
                  as="span"
                  aria-hidden
                  position="absolute"
                  left="6px"
                  fontSize="12px"
                >
                  ✓
                </Box>
              )}
              <Box
                as="span"
                display="inline-block"
                transform={isPicked ? "translateX(6px)" : undefined}
              >
                {name}
              </Box>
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
          ? "Pick an example to personalize your prompt."
          : !picked.example
            ? "Your agent will ask what you’re building before it writes any SQL."
            : `Using simulated ${picked.name.toLowerCase()} data.`}
      </Text>
    </>
  );
};

const ConsoleAction = ({
  isReady,
  consolePath,
  completedHere,
  otherRegionId,
}: {
  isReady: boolean;
  consolePath: string;
  completedHere: boolean;
  /** One that works already, to go back to while this one is set up. */
  otherRegionId: string | undefined;
}) => (
  <>
    {isReady ? (
      <Box
        as={Link}
        to={consolePath}
        sx={{
          ...pillStyle,
          borderColor: "transparent",
          color: WS.primaryText,
          background: PRIMARY_FILL,
          animation: completedHere
            ? `${illuminate} 420ms ease-out 160ms backwards`
            : undefined,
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
          color: WS.textMuted,
          cursor: "default",
        }}
      >
        <Box
          aria-hidden
          boxSize="14px"
          borderRadius="50%"
          border={`1.5px solid ${ink(0.25)}`}
          borderTopColor={WS.purple200}
          animation={`${spin} 0.9s linear infinite`}
          sx={NO_MOTION}
        />
        Setting up your environment…
      </chakra.button>
    )}
    <Text
      {...helpStyle}
      minHeight={helpStyle.lineHeight}
      marginTop="10px"
      textAlign="center"
      sx={{ [SHORT]: { marginTop: "8px" } }}
    >
      {isReady
        ? "Start with the SQL Shell quickstart."
        : otherRegionId && (
            <Box
              as={Link}
              // Selects that region too.
              to={regionPath(regionIdToSlug(otherRegionId))}
              display="inline-block"
              // Easier to tap, without taking more room.
              padding="12px"
              margin="-12px"
              {...LINK_COLORS}
            >
              Go to {otherRegionId}
            </Box>
          )}
    </Text>
  </>
);

const AgentAction = ({
  prompt,
  workloadName,
  parts,
  canCopy,
  isReady,
  hasCopied,
  onCopied,
}: {
  prompt: string;
  workloadName?: string;
  parts: AgentPromptParts;
  /** Not until the prompt has the environment's addresses in it. */
  canCopy: boolean;
  isReady: boolean;
  /** Whether the prompt as it is now is the one that was copied. */
  hasCopied: boolean;
  onCopied: (prompt: string) => void;
}) => {
  const [isOpen, setIsOpen] = React.useState(false);
  const [result, setResult] = React.useState<{
    prompt: string;
    worked: boolean;
  }>();
  React.useEffect(() => {
    if (!result) return;
    if (result.prompt !== prompt) {
      setResult(undefined);
      return;
    }
    if (!result.worked) return;
    const timeout = setTimeout(() => setResult(undefined), 2_000);
    return () => clearTimeout(timeout);
  }, [prompt, result]);
  const copy = async () => {
    const worked = await copyToClipboard(prompt).catch(() => false);
    setResult({ prompt, worked });
    if (worked) onCopied(prompt);
  };
  const isCopied = result?.prompt === prompt && result.worked;
  const failed = result?.prompt === prompt && !result.worked;
  const line = <Box flex="1" height="1px" background={WS.hairline} />;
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
          or use your coding agent
        </Text>
        {line}
      </Flex>
      <Flex
        alignItems="center"
        gap="12px"
        sx={{
          [PHONE]: {
            flexDirection: "column",
            alignItems: "stretch",
            gap: "2px",
          },
        }}
      >
        <chakra.button
          type="button"
          disabled={!canCopy}
          onClick={copy}
          // An active live region would keep the background button exposed to screen readers.
          aria-live={isOpen ? undefined : "polite"}
          sx={{
            ...pillStyle,
            flex: "1",
            height: "44px",
            background: "transparent",
            fontSize: "15px",
            "&:hover:not(:disabled)": {
              background: WS.submitHover,
              borderColor: WS.submitLineHover,
            },
            "@media (prefers-reduced-motion: no-preference)": {
              "&:active:not(:disabled)": { transform: "scale(0.985)" },
            },
            "&:disabled": {
              color: WS.textFaint,
              cursor: "default",
            },
            [SHORT]: { height: "42px" },
            // In a column, `flex: 1` would squash it to the height of its text.
            // A phone keeps the full height to tap, however short its screen.
            [PHONE]: { flex: "none", height: "44px" },
          }}
        >
          <CopyPromptLabel isCopied={isCopied} />
        </chakra.button>
        <chakra.button
          type="button"
          aria-haspopup="dialog"
          sx={{ [PHONE]: { minHeight: "44px", paddingX: "12px" } }}
          onClick={() => setIsOpen(true)}
          flex="none"
          alignSelf="center"
          borderRadius="3px"
          color={WS.purple200}
          fontFamily={AUTH_FONTS.body}
          fontSize="14px"
          whiteSpace="nowrap"
          transition="color 0.15s ease"
          _hover={{
            color: WS.purple100,
            textDecoration: "underline",
            textUnderlineOffset: "3px",
          }}
          _focusVisible={{
            outline: `2px solid ${WS.purple200}`,
            outlineOffset: "2px",
          }}
        >
          Show prompt
        </chakra.button>
      </Flex>
      {failed && !isOpen && (
        <Text {...helpStyle} role="alert" color={WS.text} marginTop="8px">
          Couldn’t copy. Open the prompt to copy it manually.
        </Text>
      )}
      <AgentPromptModal
        isOpen={isOpen}
        onClose={() => setIsOpen(false)}
        parts={parts}
        workloadName={workloadName}
        manualPrompt={failed ? prompt : undefined}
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
            You&rsquo;ll need an <AppPasswordLink />.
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
      borderTop={`1px solid ${WS.hairline}`}
      fontSize="14px"
      lineHeight="21px"
      sx={{
        "& a:not(:hover)": { color: WS.textMuted },
        [SHORT]: { marginTop: "14px", paddingY: "11px" },
      }}
    >
      <AuthLink
        {...LINK_COLORS}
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
        {...LINK_COLORS}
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
      <AuthLink {...LINK_COLORS} href={SCHEDULE_DEMO_URL} isExternal>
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
  const otherRegionId = [...(useAtomValue(environmentsWithHealth) ?? [])].find(
    ([id, other]) =>
      id !== regionId &&
      other.state === "enabled" &&
      other.status.health === "healthy",
  )?.[0];
  const enabled = environment?.state === "enabled" ? environment : undefined;
  const stage = environment && getSetupStage(environment);
  const elapsedSeconds = useElapsedSeconds(
    enabled?.enabledAt,
    stage !== "ready",
  );
  useReadyTitle(stage === "ready");
  const { completedHere, setupSeconds } = useSetupTiming(
    enabled?.enabledAt,
    stage === "ready",
  );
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
      padding="30px 48px 44px"
      borderRadius="inherit"
      fontSize="15px"
      lineHeight="1.5"
      sx={{
        // Contain the profile menu while its popup is being positioned.
        contain: "paint",
        "--card-pad": "36px",
        [COMPACT]: {
          padding: "26px clamp(14px, 50vw - 498px, 24px) 36px",
          "--card-pad": "30px",
        },
        [SHORT]: { paddingTop: "20px", paddingBottom: "30px" },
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
        <ProfileDropdown isCollapsed menuMaxHeight={PROFILE_MENU_HEIGHT} />
      </Box>
      <Flex
        direction="column"
        alignItems="flex-start"
        maxWidth="100%"
        sx={{ [STACKED]: { alignItems: "center" } }}
      >
        <MaterializeLogo
          display="block"
          height="26px"
          marginBottom="22px"
          sx={{ [SHORT]: { marginBottom: "16px" } }}
        />
        <Flex
          alignItems="flex-start"
          gap="clamp(48px, 100vw - 1240px, 88px)"
          maxWidth="100%"
          sx={{
            [COMPACT]: { gap: "32px" },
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
            boxShadow={`0 24px 64px -28px ${WS.cardShadow}`}
            outline={`1px dashed ${WS.cardFrame}`}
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
                animation: completedHere
                  ? `${readyLight} 650ms ease-out`
                  : undefined,
                ...NO_MOTION,
              },
              [COMPACT]: { width: "520px" },
              [SHORT]: { paddingTop: "24px" },
              [STACKED]: { order: 1, width: "560px" },
            }}
          >
            <Text {...MONO_LABEL}>
              {isReady
                ? "Step 4 of 4 · Build"
                : "Step 3 of 4 · Create environment"}
            </Text>
            <SetupStatus
              stage={shown.stage}
              progress={shown.progress}
              regionId={regionId}
              isSlow={elapsedSeconds > SLOW_SETUP_SECONDS}
              hasCopiedPrompt={hasCopiedPrompt}
              completedHere={completedHere}
              setupSeconds={setupSeconds}
            />
            <Divider />
            <WorkloadPicker workload={workload} onChange={setWorkload} />
            <Box height="16px" sx={{ [SHORT]: { height: "12px" } }} />
            <ConsoleAction
              isReady={isReady}
              consolePath={consolePath}
              otherRegionId={otherRegionId}
              completedHere={completedHere}
            />
            <AgentAction
              prompt={prompt}
              workloadName={getWorkload(workload)?.name}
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
  // They open on top of this dialog, which would take the focus back.
  const isInBackground = useIsAccountSettingsOpen();
  const zIndex = isInBackground ? BELOW_ACCOUNT_SETTINGS : undefined;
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
      {/* Stays open until the environment is ready: there is nothing behind
          it to go back to. The profile menu is inside it. */}
      <Modal
        isOpen
        onClose={() => undefined}
        closeOnEsc={false}
        closeOnOverlayClick={false}
        autoFocus={false}
        trapFocus={!isInBackground}
        useInert={!isInBackground}
        {...(isInBackground && { blockScrollOnMount: false })}
        motionPreset="none"
        portalProps={{ containerRef: DIALOG_CONTAINER }}
      >
        <ModalOverlay sx={overlayStyle()} zIndex={zIndex} />
        <ModalContent
          aria-labelledby={SETUP_TITLE_ID}
          containerProps={{ paddingY: { lg: "16px" }, zIndex }}
          marginY={{ base: "0", lg: "auto" }}
          width={{ base: "100%", lg: "fit-content" }}
          maxWidth={{ base: "100vw", lg: "calc(100% - 24px)" }}
          border={{ lg: `1px solid ${WS.line}` }}
          borderRadius={{ base: "0", lg: "22px" }}
          background={PAGE_BACKGROUND}
          boxShadow={`0 40px 80px -40px ${WS.cardShadow}`}
          color={WS.text}
          fontFamily={AUTH_FONTS.body}
          sx={{ ...AUTH_TEXT_RENDERING, ...WS_VARIABLES }}
        >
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
        </ModalContent>
      </Modal>
    </>
  );
};
