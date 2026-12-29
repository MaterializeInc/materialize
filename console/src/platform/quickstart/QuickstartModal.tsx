// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ArrowForwardIcon, CheckIcon } from "@chakra-ui/icons";
import {
  Box,
  chakra,
  Flex,
  ModalBody,
  ModalCloseButton,
  ModalContent,
  ModalFooter,
  ModalOverlay,
  Text,
  usePrefersReducedMotion,
} from "@chakra-ui/react";
import copyToClipboard from "copy-to-clipboard";
import React from "react";
import { useLocation, useNavigate } from "react-router-dom";

import { Modal } from "~/components/Modal";
import dmFontsStylesheetUrl from "~/font/dm-fonts.css?url";
import { useHideIntercomLauncher } from "~/hooks/useIntercom";
import {
  AgentPromptDetails,
  buildAgentPrompt,
  buildAgentPromptParts,
  hasConnectionDetails,
} from "~/platform/environment-not-ready/agentPrompt";
import { AgentPromptModal } from "~/platform/environment-not-ready/AgentPromptModal";
import {
  DIALOG_CONTAINER,
  LINK_COLORS,
  MONO_LABEL,
  NO_MOTION,
  overlayStyle,
  PHONE,
  PRIMARY_FILL,
  PRIMARY_FILL_HOVER,
} from "~/platform/environment-not-ready/waitingScreenStyles";
import {
  WS,
  WS_VARIABLES,
} from "~/platform/environment-not-ready/waitingScreenTheme";
import { regionPath, shellPath } from "~/platform/routeHelpers";
import { regionIdToSlug } from "~/store/cloudRegions";
import { AUTH_FONTS, AUTH_TEXT_RENDERING } from "~/theme/authPage";

import { ProgressScope, useQuickstartProgress } from "./progress";
import { QuickstartDiagram } from "./QuickstartDiagram";
import { QuickstartPreview } from "./QuickstartPreview";
import { LIGHT_RESULT_CARD } from "./quickstartStyles";
import { Connection, HOP_MS, QuickstartScenario } from "./scenario";

const FOCUS = {
  outline: `2px solid ${WS.purple200}`,
  outlineOffset: "2px",
  boxShadow: "none",
};

const pillBase = {
  display: "inline-flex",
  alignItems: "center",
  justifyContent: "center",
  height: "44px",
  paddingX: "22px",
  border: `1px solid ${WS.line}`,
  borderRadius: "999px",
  fontFamily: AUTH_FONTS.display,
  fontSize: "15px",
  transition: "background-color 0.15s ease, border-color 0.15s ease",
  "&:focus-visible": FOCUS,
  [PHONE]: { paddingX: "11px", fontSize: "13px" },
  ...NO_MOTION,
};

const pill = {
  ...pillBase,
  background: WS.cardTop,
  color: WS.buttonText,
  "&:not([aria-pressed=true]):hover": {
    background: WS.submitHover,
    borderColor: WS.submitLineHover,
  },
  _light: {
    "&:not([aria-pressed=true])": {
      borderColor: "#C9CBD0",
      "&:hover": { background: "#EFF0F2", borderColor: "#A9ACB4" },
    },
  },
};

const primaryPill = {
  ...pillBase,
  borderColor: "transparent",
  background: PRIMARY_FILL,
  color: WS.primaryText,
  "&:hover": { background: PRIMARY_FILL_HOVER },
};

const NARROW = "@media (max-width: 795px)";
const SMALL_TABLET = "@media (max-width: 760px)";
const StepList = ({
  steps,
  current,
  completed,
  onSelect,
}: {
  steps: readonly { key: string; label: string }[];
  current: number;
  completed: number[];
  onSelect: (step: number) => void;
}) => (
  <Flex
    as="ol"
    aria-label="Quickstart steps"
    align="center"
    listStyleType="none"
    width="100%"
  >
    {steps.map(({ key, label }, i) => {
      const done = completed.includes(i);
      const active = i === current;
      const color = active ? WS.purple200 : done ? WS.green : WS.textFaint;
      return (
        <Flex
          as="li"
          key={key}
          flex={i === steps.length - 1 ? "none" : "1"}
          align="center"
          minW={0}
        >
          <chakra.button
            type="button"
            aria-label={`${i + 1}. ${label}${done ? ", completed" : ""}`}
            aria-current={active ? "step" : undefined}
            disabled={!active && i > completed.length}
            _disabled={{ cursor: "not-allowed", color: WS.textFaint }}
            onClick={() => onSelect(i)}
            display="flex"
            alignItems="center"
            gap="7px"
            minHeight="42px"
            color={active ? WS.purple200 : done ? WS.text : WS.textSubtle}
            fontSize="13px"
            fontWeight={active ? "500" : "400"}
            _light={active ? { color: WS.text } : undefined}
            borderRadius="6px"
            _focusVisible={FOCUS}
            _hover={{ color: WS.purple200 }}
          >
            <Flex
              align="center"
              justify="center"
              boxSize="23px"
              borderRadius="full"
              border={`1px solid ${active || done ? color : WS.line}`}
              bg={active ? WS.chipSelected : undefined}
              _light={
                active
                  ? { background: WS.purple200, color: WS.primaryText }
                  : undefined
              }
              color={color}
              fontSize="12px"
              sx={{ [NARROW]: { boxSize: "30px" } }}
            >
              {done ? <CheckIcon boxSize="10px" /> : i + 1}
            </Flex>
            <Text as="span" sx={{ [NARROW]: { display: "none" } }}>
              {label}
            </Text>
          </chakra.button>
          {i < steps.length - 1 && (
            <Box
              aria-hidden
              flex="1"
              mx="clamp(4px, 1.1vw, 16px)"
              h="1px"
              bg={done ? WS.green : WS.line}
              _light={{ opacity: done ? 0.55 : 1 }}
            />
          )}
        </Flex>
      );
    })}
  </Flex>
);

const NextSteps = ({
  promptDetails,
  canCreate,
  shellAction,
}: {
  promptDetails: AgentPromptDetails;
  canCreate: boolean;
  shellAction: { label: string; onClick: () => void };
}) => {
  const [open, setOpen] = React.useState(false);
  const [result, setResult] = React.useState<"copied" | "failed">();
  const prompt = buildAgentPrompt(promptDetails);
  const canCopy = hasConnectionDetails(promptDetails);
  return (
    <Flex
      direction="column"
      gap="12px"
      p="18px"
      border={`1px solid ${WS.cardEdgeMiddle}`}
      borderRadius="15px"
      background={`linear-gradient(170deg, ${WS.cardTop}, ${WS.cardBottom})`}
      outline={`1px dashed ${WS.cardFrame}`}
      outlineOffset="6px"
      _light={LIGHT_RESULT_CARD}
    >
      <Text {...MONO_LABEL} fontSize="11px">
        What’s next
      </Text>
      <chakra.button
        type="button"
        sx={pill}
        aria-haspopup="dialog"
        onClick={() => setOpen(true)}
      >
        Set up your coding agent
      </chakra.button>
      <Text fontSize="13px" color={WS.textMuted}>
        Copy a prompt to plan a demo with your coding agent.
      </Text>
      {canCreate ? (
        <chakra.button type="button" sx={pill} onClick={shellAction.onClick}>
          {shellAction.label}
        </chakra.button>
      ) : (
        <Text fontSize="13px" color={WS.textMuted}>
          To connect your own data, you need permission to create sources.
        </Text>
      )}
      <AgentPromptModal
        isOpen={open}
        onClose={() => {
          setOpen(false);
          setResult(undefined);
        }}
        parts={buildAgentPromptParts(promptDetails)}
        canCopy={canCopy}
        manualPrompt={result === "failed" ? prompt : undefined}
        isCopied={result === "copied"}
        onCopy={async () => {
          const copied = await copyToClipboard(prompt).catch(() => false);
          setResult(copied ? "copied" : "failed");
        }}
      />
    </Flex>
  );
};

const FINISH = { key: "finish", label: "Next steps" };
export interface QuickstartModalProps {
  finalFocusRef?: React.RefObject<HTMLButtonElement>;
  isOpen: boolean;
  onClose: () => void;
  scenario: QuickstartScenario;
  promptDetails: AgentPromptDetails;
  canCreate: boolean;
  scope: Omit<ProgressScope, "scenarioKey">;
}

export const QuickstartModal = ({
  finalFocusRef,
  isOpen,
  onClose,
  scenario,
  scope,
  promptDetails,
  canCreate,
}: QuickstartModalProps) => {
  // The launcher floats over the footer's buttons on a phone.
  useHideIntercomLauncher(isOpen);
  const steps = [...scenario.steps, FINISH];
  const [progress, save] = useQuickstartProgress(
    { ...scope, scenarioKey: scenario.key },
    steps.length,
  );
  const { step: index, completed } = progress;
  const last = scenario.steps.length;
  const step = scenario.steps.at(index);
  const done = completed.includes(index);
  const finished = scenario.steps.every((_, i) => completed.includes(i));
  const [showSql, setShowSql] = React.useState(false);
  const reducedMotion = usePrefersReducedMotion();
  const latest = scenario.steps[completed.length - 1];
  const live = (step ?? latest)?.live;
  const selected =
    live?.options.find(({ delay }) => delay === progress.delay) ??
    live?.options.at(done || !step ? -1 : 0);
  const [previous, setPrevious] = React.useState<Connection>();
  const [atView, setAtView] = React.useState(false);
  const traveling = !!previous && !reducedMotion && isOpen;
  const changed = traveling && previous.warning !== selected?.warning;
  const view = traveling && !atView ? previous : selected;
  const app = traveling ? previous : selected;
  React.useEffect(() => {
    if (!traveling) return;
    const updateView = window.setTimeout(() => setAtView(true), HOP_MS);
    const settle = window.setTimeout(
      () => setPrevious(undefined),
      changed ? 2 * HOP_MS : HOP_MS,
    );
    return () => {
      window.clearTimeout(updateView);
      window.clearTimeout(settle);
    };
  }, [traveling, changed]);
  const preview = React.useRef<HTMLDivElement>(null);
  const revealPreview = () => {
    preview.current?.scrollIntoView?.({ block: "nearest" });
  };
  const body = React.useRef<HTMLDivElement>(null);
  const navigate = useNavigate();
  const location = useLocation();
  const slug = regionIdToSlug(scope.regionId);
  const shell = shellPath(slug);
  const go = (target: number, restart = false) => {
    setShowSql(false);
    setPrevious(undefined);
    save(restart ? { step: 0, completed: [] } : { ...progress, step: target });
    if (body.current) body.current.scrollTop = 0;
  };
  const run = (option?: Connection) => {
    setShowSql(false);
    if (option && !reducedMotion) {
      setAtView(false);
      setPrevious(selected);
    }
    revealPreview();
    save({
      ...progress,
      completed: done ? completed : [...completed, index],
      delay: option?.delay ?? progress.delay,
    });
  };
  const startOver = () => go(0, true);
  const openShell = () => {
    onClose();
    if (location.pathname !== shell) navigate(shell);
  };
  const connect = () => {
    onClose();
    navigate(`${regionPath(slug)}/sources/new`, {
      state: { previousPage: location.pathname },
    });
  };
  const title =
    step?.title ??
    (finished
      ? "That’s a live context layer."
      : "Where would you like to start?");
  const description =
    step?.body ??
    (finished
      ? scenario.summary
      : "You can return to Quickstart from the sidebar. Your progress is saved in this browser.");
  // What has been built stays built when an earlier step is opened again.
  const stage = (step?.live ? step : latest)?.stage;
  const update = done ? selected : live?.options.at(-1);
  const shellAction = {
    label:
      location.pathname === shell ? "Return to SQL Shell" : "Open SQL Shell",
    onClick: openShell,
  };
  const primaryAction = !step
    ? canCreate
      ? { label: "Connect your own data", onClick: connect }
      : shellAction
    : done
      ? {
          label: index === last - 1 ? "Finish" : "Continue",
          onClick: () => go(index + 1),
        }
      : { label: step.action, onClick: () => run(live?.options.at(-1)) };
  const padX = { base: "18px", md: "32px" };
  return (
    <Modal
      finalFocusRef={finalFocusRef}
      isOpen={isOpen}
      onClose={() => {
        setShowSql(false);
        setPrevious(undefined);
        onClose();
      }}
      isCentered
      size="5xl"
      scrollBehavior="inside"
      portalProps={{ containerRef: DIALOG_CONTAINER }}
    >
      <ModalOverlay sx={overlayStyle()} />
      <ModalContent
        aria-label={`Quickstart: ${scenario.name}`}
        border={`1px solid ${WS.line}`}
        minH={{ base: "100dvh", md: "auto" }}
        borderRadius={{ base: 0, md: "22px" }}
        _light={{
          background: "#F8F9FA",
          borderColor: "#DCDEE2",
          boxShadow:
            "inset 0 1px 0 white, 0 4px 12px -4px rgb(0 0 0 / 0.09), 0 24px 64px -20px rgb(0 0 0 / 0.22)",
          "--ws-hairline": "#DCDEE2",
        }}
        backgroundImage={`radial-gradient(ellipse 60% 50% at 54% -10%, ${WS.surfaceGlow}, transparent 93%)`}
        boxShadow={`inset 0 1px 0 ${WS.cardSheen}, 0 30px 60px -30px ${WS.cardShadow}`}
        color={WS.text}
        fontFamily={AUTH_FONTS.body}
        my={{ base: 0, md: "16px" }}
        maxHeight={{ base: "100dvh", md: "calc(100dvh - 32px)" }}
        width={{ base: "100%", md: "96vw", lg: "min(1024px, 95vw)" }}
        sx={{ ...AUTH_TEXT_RENDERING, ...WS_VARIABLES }}
      >
        <link rel="stylesheet" href={dmFontsStylesheetUrl} />
        <Box
          px={padX}
          pt="22px"
          pb="8px"
          sx={{ [PHONE]: { pt: "14px", pb: 0 } }}
        >
          <Flex
            align="center"
            gap="12px"
            mb={{ base: "4px", md: "10px" }}
            pr="32px"
          >
            <Text
              {...MONO_LABEL}
              fontSize="11px"
              _light={{ color: WS.textFaint }}
            >
              Quickstart · {scenario.name}
            </Text>
          </Flex>
          <StepList
            steps={steps}
            current={index}
            completed={completed}
            onSelect={go}
          />
        </Box>
        <ModalCloseButton
          top={{ base: "8px", md: "15px" }}
          right="16px"
          color={WS.textMuted}
          _hover={{ background: WS.submitHover, color: WS.text }}
          _focusVisible={FOCUS}
        />
        <ModalBody
          ref={body}
          px={padX}
          pt="8px"
          pb="24px"
          sx={{ [PHONE]: { pt: 0, pb: "4px" } }}
        >
          <Box
            py="18px"
            sx={{
              "@media (max-height: 740px)": { py: "8px" },
              [PHONE]: { py: "6px" },
            }}
          >
            <QuickstartDiagram
              scenario={scenario}
              stage={stage}
              focus={step?.key}
              live={
                live && selected && view && app
                  ? {
                      source: live.source,
                      selected,
                      view,
                      app,
                      traveling,
                      changed,
                    }
                  : undefined
              }
            />
          </Box>
          <Box
            mt="16px"
            pt="30px"
            pb="8px"
            borderTop={`1px solid ${WS.hairline}`}
            display="grid"
            gridTemplateColumns="1fr 1.06fr"
            alignItems="center"
            gap="44px"
            minH="264px"
            sx={{
              [SMALL_TABLET]: {
                gridTemplateColumns: "minmax(0,1fr)",
                gap: "13px",
                pt: "12px",
                mt: "6px",
              },
            }}
          >
            <Box position="relative">
              <Box
                mb="8px"
                sx={{ display: "none", [NARROW]: { display: "block" } }}
              >
                <Text
                  {...MONO_LABEL}
                  color={WS.purple200}
                  fontSize="11px"
                  _light={{ color: WS.textSubtle }}
                >
                  Step {index + 1}
                  <chakra.span
                    sx={{ "@media (max-width: 354px)": { display: "none" } }}
                  >
                    {" "}
                    of {steps.length}
                  </chakra.span>{" "}
                  · {steps[index].label}
                </Text>
              </Box>
              <Text
                as="h2"
                aria-live="polite"
                fontFamily={AUTH_FONTS.display}
                fontSize="clamp(25px, 2.5vw, 32px)"
                lineHeight="1.13"
                letterSpacing="-0.035em"
                fontWeight="500"
                sx={{ textWrap: "balance" }}
              >
                {title}
              </Text>
              <Text
                color={WS.textMuted}
                mt={{ base: "8px", md: "12px" }}
                fontSize={{ base: "14px", md: "15px" }}
                lineHeight="1.5"
                sx={{ textWrap: "pretty" }}
              >
                {description}
              </Text>
              {step?.live && done && (
                <Flex
                  role="group"
                  aria-label={`${scenario.example.inbound} delay`}
                  align="center"
                  flexWrap="wrap"
                  gap="6px"
                  mt="10px"
                >
                  <Text
                    fontSize="13px"
                    color={WS.textMuted}
                    mr="4px"
                    sx={{ "@media (max-width: 354px)": { display: "none" } }}
                  >
                    {scenario.example.inbound}
                  </Text>
                  {step.live.options.map((option) => {
                    const active = selected === option;
                    return (
                      <chakra.button
                        key={option.delay}
                        type="button"
                        aria-pressed={active}
                        aria-disabled={traveling}
                        onClick={() => {
                          if (!active && !traveling) run(option);
                        }}
                        sx={{
                          ...pill,
                          px: "13px",
                          fontSize: "13px",
                          ...(active && {
                            color: WS.purple200,
                            background: WS.chipSelected,
                            borderColor: WS.purple200,
                          }),
                        }}
                      >
                        {option.delay ? `+${option.delay} min` : "On time"}
                      </chakra.button>
                    );
                  })}
                </Flex>
              )}
              {step && (
                <Flex
                  align="center"
                  justify="space-between"
                  gap="10px"
                  mt="8px"
                >
                  <Text color={WS.textSubtle} fontSize="13px" lineHeight="1.4">
                    {step.hint}
                  </Text>
                  {step.key !== "query" && (
                    <chakra.button
                      type="button"
                      sx={{
                        [NARROW]: {
                          position: "absolute",
                          right: 0,
                          top: "-13px",
                        },
                      }}
                      aria-expanded={showSql}
                      whiteSpace="nowrap"
                      minH="44px"
                      flexShrink={0}
                      fontSize="14px"
                      onClick={() => {
                        setShowSql(!showSql);
                        revealPreview();
                      }}
                      {...LINK_COLORS}
                    >
                      {showSql ? "Show result" : "View SQL"}
                    </chakra.button>
                  )}
                </Flex>
              )}
            </Box>
            <Box
              ref={preview}
              aria-live="polite"
              aria-atomic="true"
              minW={0}
              mx="6px"
              scrollMargin="10px"
            >
              {step ? (
                <QuickstartPreview
                  key={step.key}
                  example={scenario.example}
                  step={step}
                  done={done}
                  connection={app}
                  showSql={showSql}
                  updateSql={update && step.live?.sqlForDelay(update.delay)}
                />
              ) : (
                <NextSteps
                  promptDetails={promptDetails}
                  canCreate={canCreate}
                  shellAction={shellAction}
                />
              )}
            </Box>
          </Box>
        </ModalBody>
        <ModalFooter
          px={padX}
          gap="10px"
          py="16px"
          borderTop={`1px solid ${WS.hairline}`}
          flexWrap="wrap"
          sx={{
            [PHONE]: { gap: "6px", py: "8px", justifyContent: "space-between" },
            "@media (max-width: 355px)": {
              "& button": { fontSize: "12px", px: "8px" },
            },
          }}
        >
          <Text
            color={WS.textSubtle}
            mr="auto"
            fontSize="13px"
            sx={{
              [NARROW]: {
                width: "100%",
                textAlign: "center",
                fontSize: "12px",
              },
            }}
          >
            Simulation only. No SQL runs.
          </Text>
          {!(index === last - 1 && done) && (
            <chakra.button
              type="button"
              minH="44px"
              fontSize="14px"
              mr={{ base: 0, md: "6px" }}
              onClick={step ? () => go(last) : startOver}
              {...LINK_COLORS}
            >
              {step ? "Skip" : "Start again"}
            </chakra.button>
          )}
          {index > 0 && (
            <chakra.button
              type="button"
              onClick={() => go(Math.min(index - 1, completed.length))}
              sx={pill}
            >
              Back
            </chakra.button>
          )}
          <chakra.button
            type="button"
            aria-disabled={traveling}
            onClick={traveling ? undefined : primaryAction.onClick}
            sx={primaryPill}
          >
            {primaryAction.label}
            {(!step || done) && <ArrowForwardIcon ml="8px" />}
          </chakra.button>
        </ModalFooter>
      </ModalContent>
    </Modal>
  );
};
