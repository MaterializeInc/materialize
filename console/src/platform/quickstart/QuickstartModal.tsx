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
  Button,
  Center,
  FormControl,
  FormLabel,
  Grid,
  HStack,
  Link,
  ListItem,
  ModalCloseButton,
  ModalContent,
  ModalOverlay,
  OrderedList,
  Progress,
  Spinner,
  Switch,
  Text,
  useTheme,
  VStack,
} from "@chakra-ui/react";
import { useAtom, useAtomValue } from "jotai";
import React from "react";
import { Link as RouterLink } from "react-router-dom";

import Alert from "~/components/Alert";
import { Modal } from "~/components/Modal";
import docUrls from "~/mz-doc-urls.json";
import { newConnectionPath } from "~/platform/routeHelpers";
import { useRegionSlug } from "~/store/environments";
import { MaterializeTheme } from "~/theme";

import { QuickstartState, SeedProgress } from "./api";
import { ArchitectureStrip, NodeState } from "./ArchitectureStrip";
import {
  DoneNote,
  EmptyPanel,
  LiveDot,
  LiveLabel,
  SqlBlock,
} from "./components";
import {
  BACKGROUND_BOOKINGS,
  NEXT_STEPS_SCREEN,
  QUICKSTART_CLUSTER,
  QUICKSTART_STEPS,
  STEP_COUNT,
} from "./constants";
import {
  agentReadMsAtom,
  changeLatencyAtom,
  formatCount,
  formatMs,
  markSourceWrite,
  sourceRatesAtom,
  takeWriteLatency,
  unindexedQueryMsAtom,
} from "./liveStats";
import { prepareLocalModel, useLocalModel } from "./localModel";
import {
  AgentPanel,
  ConnectionRiskTable,
  DelayForm,
  SentDelay,
  SourcesPanel,
} from "./panels";
import {
  useConnectionRisk,
  useConnectionRiskCount,
  useConnectionRiskSnapshot,
  useCreateCluster,
  useCreateIndex,
  useCreateView,
  useQuickstartState,
  useRemoveDemo,
  useSetupSources,
  useUpdateDelay,
} from "./queries";
import { SourceMonitor } from "./SourceMonitor";
import {
  createClusterStatement,
  createIndexStatements,
  createOptionsViewStatement,
  createViewStatement,
  displayCleanup,
  displaySourceStatements,
  formatStatements,
} from "./sql";
import {
  INITIAL_PROGRESS,
  QuickstartAction,
  useQuickstartProgress,
  useQuickstartTracking,
} from "./store";
import { useLiveFeed } from "./useLiveFeed";

const Gate = ({
  onStart,
  onSkip,
}: {
  onStart: () => void;
  onSkip: () => void;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack
      alignItems="flex-start"
      spacing="5"
      maxWidth="680px"
      px={{ base: "6", md: "14" }}
      py={{ base: "8", md: "12" }}
      overflowY="auto"
      data-testid="quickstart-gate"
    >
      <HStack spacing="2">
        <LiveDot />
        <Text textStyle="text-small-heavy" color={colors.accent.darkGreen}>
          Your environment is ready
        </Text>
      </HStack>
      <Text as="h2" id="quickstart-title" textStyle="heading-xl">
        Build live context for an airline ops agent
      </Text>
      <Text textStyle="text-base" color={colors.foreground.secondary}>
        Flight schedules, a live stream of delays and passenger bookings live in
        three different systems. In five steps you&apos;ll stand up compute,
        connect all three, join them, and give an AI agent an answer that
        changes the moment a flight slips: who is about to miss their
        connection. You&apos;ll see each piece of the architecture as you build
        it.
      </Text>
      <OrderedList spacing="1.5" pl="1" textStyle="text-base">
        {QUICKSTART_STEPS.map((step) => (
          <ListItem key={step.summary}>{step.summary}</ListItem>
        ))}
      </OrderedList>
      <HStack spacing="3" flexWrap="wrap" pt="2">
        <Button
          variant="primary"
          size="lg"
          onClick={onStart}
          data-testid="quickstart-start"
        >
          Start building
        </Button>
        <Button
          variant="secondary"
          size="lg"
          fontSize="14px"
          onClick={onSkip}
          data-testid="quickstart-skip"
        >
          Skip demo
        </Button>
      </HStack>
      <Text textStyle="text-small" color={colors.foreground.secondary}>
        About 5 minutes. You can reopen the tour from Quickstart in the sidebar
        at any time.
      </Text>
    </VStack>
  );
};

const ProgressDots = ({ step }: { step: number }) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <HStack spacing="1.5" aria-hidden>
      {QUICKSTART_STEPS.map((_, i) => (
        <Box
          key={i}
          width="22px"
          height="1"
          borderRadius="full"
          bg={i < step ? colors.accent.brightPurple : colors.border.primary}
        />
      ))}
    </HStack>
  );
};

/**
 * Says how far along the browser's own model is. Shows nothing in a browser
 * without one, where the agent's answers are scripted.
 */
const ModelPill = () => {
  const { colors } = useTheme<MaterializeTheme>();
  const { status, progress } = useLocalModel();
  if (status !== "downloading" && status !== "starting" && status !== "ready") {
    return null;
  }
  const isReady = status === "ready";
  return (
    <HStack
      spacing="1.5"
      px="2.5"
      py="0.5"
      borderRadius="full"
      bg={colors.background.secondary}
      color={isReady ? colors.accent.darkGreen : colors.foreground.secondary}
      title="A small model built into your browser answers questions in the last step. It downloads in the background while you build."
      data-testid="quickstart-model-pill"
    >
      <Text fontSize="xs" fontWeight="500">
        {isReady
          ? "Local agent ready"
          : status === "starting"
            ? "Local agent starting"
            : `Local agent loading ${Math.round(progress * 100)}%`}
      </Text>
    </HStack>
  );
};

/** What a step shows on its left: the explanation, the statement, and Run it. */
const StepAction = ({
  body,
  sql,
  isDone,
  doneText,
  runLabel = "Run it",
  onRun,
  isRunning,
  children,
}: React.PropsWithChildren<{
  body: string;
  sql?: string;
  isDone: boolean;
  doneText: string;
  runLabel?: string;
  onRun: () => void;
  isRunning: boolean;
}>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <>
      <Text
        textStyle="text-ui-reg"
        lineHeight="1.55"
        color={colors.foreground.secondary}
      >
        {body}
      </Text>
      {/* The button sits above the statement, so a long one never hides it. */}
      {isDone ? (
        <DoneNote>{doneText}</DoneNote>
      ) : (
        <Button
          variant="primary"
          alignSelf="flex-start"
          onClick={onRun}
          isLoading={isRunning}
          loadingText="Running"
          data-testid="quickstart-run"
        >
          {runLabel}
        </Button>
      )}
      {sql && <SqlBlock>{sql}</SqlBlock>}
      {children}
    </>
  );
};

/** Flips the view panel between querying on demand and subscribing. */
const SubscribeSwitch = ({
  isLive,
  onChange,
}: {
  isLive: boolean;
  onChange: (isLive: boolean) => void;
}) => (
  <FormControl display="flex" alignItems="center" width="auto" ml="auto">
    <FormLabel
      htmlFor="quickstart-subscribe"
      mb="0"
      mr="2"
      textStyle="text-small"
      fontWeight="400"
    >
      Subscribe for live data
    </FormLabel>
    <Switch
      id="quickstart-subscribe"
      size="sm"
      isChecked={isLive}
      onChange={(e) => onChange(e.target.checked)}
      data-testid="quickstart-subscribe-switch"
    />
  </FormControl>
);

const formatTime = (time: Date) =>
  time.toLocaleTimeString("en-US", {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });

interface ViewModeProps {
  /** Whether the view has its indexes yet. */
  indexed: boolean;
  /** The switch to the other mode, shown under the table. */
  modeSwitch: React.ReactNode;
}

/**
 * The view queried on demand: it shows when it was fetched and how long the
 * query took, and only changes when the user queries it again.
 */
const QueriedView = ({ indexed, modeSwitch }: ViewModeProps) => {
  const tracking = useQuickstartTracking();
  const snapshot = useConnectionRiskSnapshot({ enabled: true, indexed });
  const { colors } = useTheme<MaterializeTheme>();
  // The time before the index is remembered, to set beside the time after.
  const [unindexedMs, setUnindexedMs] = useAtom(unindexedQueryMsAtom);
  const elapsedMs = snapshot.data?.elapsedMs;
  React.useEffect(() => {
    if (!indexed && elapsedMs !== undefined) setUnindexedMs(elapsedMs);
  }, [indexed, elapsedMs, setUnindexedMs]);
  if (!snapshot.data) {
    return snapshot.isError ? (
      <Alert variant="error" minWidth="0" message={snapshot.error.message} />
    ) : (
      <Center minHeight="200px">
        <Spinner aria-label="Querying the view" />
      </Center>
    );
  }
  return (
    <ConnectionRiskTable
      rows={snapshot.data.rows}
      total={snapshot.data.total}
      freshness={
        <Text
          textStyle="text-small-heavy"
          color={indexed ? colors.foreground.secondary : colors.accent.orange}
          sx={{ fontVariantNumeric: "tabular-nums" }}
          data-testid="quickstart-freshness"
        >
          Fetched {formatTime(snapshot.data.takenAt)} · query took{" "}
          {formatMs(snapshot.data.elapsedMs)}
        </Text>
      }
      highlight={
        indexed && unindexedMs !== undefined
          ? `The same query now takes ${formatMs(snapshot.data.elapsedMs)}, down from ${formatMs(unindexedMs)} before the index.`
          : undefined
      }
      note={
        indexed
          ? undefined
          : "Each query joins every booking again, and may be stale already."
      }
    >
      <HStack spacing="3">
        <Button
          variant="secondary"
          size="sm"
          onClick={() => {
            tracking.action("query_view", { success: true });
            snapshot.refetch();
          }}
          isLoading={snapshot.isRefetching}
          data-testid="quickstart-query-again"
        >
          Query again
        </Button>
        {modeSwitch}
      </HStack>
    </ConnectionRiskTable>
  );
};

/** The view subscribed to, with rows pushed as they change. */
const SubscribedView = ({ indexed, modeSwitch }: ViewModeProps) => {
  const view = useConnectionRisk();
  const total = useConnectionRiskCount();

  // Time each source change from the write to the moment the view's new
  // result arrives here.
  const [latency, setLatency] = useAtom(changeLatencyAtom);
  const version = view.data
    .map((row) => `${row.traveler}:${row.layoverMin}`)
    .sort()
    .join("|");
  const isFirstResult = React.useRef(true);
  React.useEffect(() => {
    if (!view.snapshotComplete) return;
    if (isFirstResult.current) {
      isFirstResult.current = false;
      takeWriteLatency();
      return;
    }
    const elapsed = takeWriteLatency();
    if (elapsed !== undefined) setLatency(elapsed);
  }, [version, view.snapshotComplete, setLatency]);

  if (!view.snapshotComplete && !view.isError) {
    return (
      <Center minHeight="200px">
        <Spinner aria-label="Subscribing to the view" />
      </Center>
    );
  }
  return (
    <>
      <ConnectionRiskTable
        rows={view.data}
        total={total}
        freshness={
          <LiveLabel>
            {latency === undefined
              ? "Live · updated as sources change"
              : `Live · updated ${formatMs(latency)} after the source changed`}
          </LiveLabel>
        }
        note={
          indexed
            ? undefined
            : "Without an index, this subscription computes the whole view just for you, and every other reader pays for it again."
        }
      >
        <HStack spacing="3">{modeSwitch}</HStack>
      </ConnectionRiskTable>
      {view.isError && (
        <Alert variant="error" minWidth="0" message={view.error?.message} />
      )}
    </>
  );
};

/**
 * The view's result, either queried on demand or subscribed to. A switch
 * under the table flips between the two.
 */
const ViewPanel = ({
  indexed,
  defaultLive,
}: {
  indexed: boolean;
  /** Whether the panel starts out subscribed. */
  defaultLive: boolean;
}) => {
  const tracking = useQuickstartTracking();
  const [isLive, setIsLive] = React.useState(defaultLive);
  const modeSwitch = (
    <SubscribeSwitch
      isLive={isLive}
      onChange={(live) => {
        tracking.action("query_view", {
          success: true,
          detail: live ? "subscribe" : "query",
        });
        setIsLive(live);
      }}
    />
  );
  return isLive ? (
    <SubscribedView indexed={indexed} modeSwitch={modeSwitch} />
  ) : (
    <QueriedView indexed={indexed} modeSwitch={modeSwitch} />
  );
};

/** Shown while the demo's rows are being written. */
const SeedingPanel = ({ progress }: { progress: SeedProgress | undefined }) => {
  const { colors } = useTheme<MaterializeTheme>();
  const total = progress?.total ?? BACKGROUND_BOOKINGS;
  const loaded = progress?.loaded ?? 0;
  return (
    <VStack
      alignItems="stretch"
      spacing="3"
      p="5"
      borderWidth="1px"
      borderColor={colors.border.primary}
      borderRadius="xl"
      data-testid="quickstart-seeding"
    >
      <Text textStyle="text-ui-med">Populating with data</Text>
      <Progress
        value={(loaded / total) * 100}
        size="sm"
        borderRadius="full"
        colorScheme="purple"
        aria-label="Bookings loaded"
      />
      <Text
        textStyle="text-small"
        color={colors.foreground.secondary}
        sx={{ fontVariantNumeric: "tabular-nums" }}
      >
        {formatCount(loaded)} of {formatCount(total)} bookings loaded
      </Text>
    </VStack>
  );
};

const NextStepCard = ({
  eyebrow,
  title,
  description,
  isHighlighted = false,
  children,
}: React.PropsWithChildren<{
  eyebrow: string;
  title: string;
  description: string;
  isHighlighted?: boolean;
}>) => {
  const { colors } = useTheme<MaterializeTheme>();
  return (
    <VStack
      alignItems="stretch"
      spacing="2.5"
      p="5"
      borderWidth={isHighlighted ? "2px" : "1px"}
      borderColor={
        isHighlighted ? colors.accent.brightPurple : colors.border.primary
      }
      borderRadius="xl"
      bg={isHighlighted ? colors.background.accent : undefined}
    >
      <Text
        fontSize="xs"
        fontWeight="600"
        letterSpacing="0.06em"
        textTransform="uppercase"
        color={
          isHighlighted
            ? colors.accent.brightPurple
            : colors.foreground.secondary
        }
      >
        {eyebrow}
      </Text>
      <Text as="h3" textStyle="heading-sm">
        {title}
      </Text>
      <Text
        textStyle="text-ui-reg"
        lineHeight="1.5"
        color={colors.foreground.secondary}
      >
        {description}
      </Text>
      {children}
    </VStack>
  );
};

type CleanupChoice = "dropped" | "kept";

const NextSteps = ({
  showCleanup,
  dropCluster,
  cleanup,
  onCleanup,
  onKeep,
  isCleaningUp,
  onLeave,
}: {
  /** Whether there is a demo to clean up. There is none after a skip. */
  showCleanup: boolean;
  dropCluster: boolean;
  cleanup: CleanupChoice | undefined;
  onCleanup: () => void;
  onKeep: () => void;
  isCleaningUp: boolean;
  /** Closes the tour when the user follows a link into the console. */
  onLeave: () => void;
}) => {
  const regionSlug = useRegionSlug();
  return (
    <Grid
      templateColumns={{
        base: "minmax(0, 1fr)",
        lg: `repeat(${showCleanup ? 3 : 2}, minmax(0, 1fr))`,
      }}
      gap="4"
      px={{ base: "5", md: "8" }}
      pt="5"
      pb="6"
      data-testid="quickstart-next-steps"
    >
      {showCleanup && (
        <NextStepCard
          eyebrow="First"
          title="Clean up the demo"
          description={
            dropCluster
              ? "Drop the tour's cluster, tables, view and index so they stop using credits. Or keep them to keep exploring."
              : "Drop the tour's tables, view and index. Your quickstart cluster was here before the tour, so it stays. Or keep everything to keep exploring."
          }
        >
          <SqlBlock>{displayCleanup({ dropCluster })}</SqlBlock>
          <Box mt="auto" pt="1">
            {cleanup ? (
              <DoneNote>
                {cleanup === "dropped"
                  ? "Demo objects dropped"
                  : "Kept. Clean up any time from here."}
              </DoneNote>
            ) : (
              <HStack spacing="2" flexWrap="wrap">
                <Button
                  variant="primary"
                  onClick={onCleanup}
                  isLoading={isCleaningUp}
                  loadingText="Cleaning up"
                  data-testid="quickstart-clean-up"
                >
                  Clean up
                </Button>
                <Button
                  variant="secondary"
                  fontSize="14px"
                  onClick={onKeep}
                  isDisabled={isCleaningUp}
                >
                  Keep it for now
                </Button>
              </HStack>
            )}
          </Box>
        </NextStepCard>
      )}
      <NextStepCard
        isHighlighted
        eyebrow={showCleanup ? "Then, either" : "Either"}
        title="Load your own data"
        description="Connect a real Postgres, MySQL, SQL Server, Kafka or webhook source. The console walks you through the connection and writes the SQL for you."
      >
        <VStack alignItems="stretch" spacing="2" mt="auto" pt="1">
          <Button
            as={RouterLink}
            to={newConnectionPath(regionSlug)}
            variant="primary"
            onClick={onLeave}
          >
            Connect a source
          </Button>
          <Link
            href={docUrls["/docs/ingest-data/"]}
            isExternal
            textStyle="text-small"
            textAlign="center"
          >
            Or read the source docs
          </Link>
        </VStack>
      </NextStepCard>
      <NextStepCard
        isHighlighted
        eyebrow="Or"
        title="Connect your own agent"
        description={
          showCleanup
            ? "Point Claude, Cursor or another MCP client at this environment. It discovers indexed views like the one you built and reads them live."
            : "Point Claude, Cursor or another MCP client at this environment. It discovers your indexed views and reads them live."
        }
      >
        <VStack alignItems="stretch" spacing="2" mt="auto" pt="1">
          <Button
            as={Link}
            href={docUrls["/docs/integrations/mcp-server/"]}
            isExternal
            variant="primary"
            _hover={{ textDecoration: "none" }}
          >
            Set up the MCP server
          </Button>
          <Link
            href={docUrls["/docs/integrations/client-libraries/"]}
            isExternal
            textStyle="text-small"
            textAlign="center"
          >
            Or query it from your app
          </Link>
        </VStack>
      </NextStepCard>
    </Grid>
  );
};

const Tour = ({
  state,
  onClose,
}: {
  state: QuickstartState;
  onClose: () => void;
}) => {
  const { colors } = useTheme<MaterializeTheme>();
  const tracking = useQuickstartTracking();
  const [progress, updateProgress] = useQuickstartProgress();
  const [sentDelay, setSentDelay] = React.useState<SentDelay>();
  const [seedProgress, setSeedProgress] = React.useState<SeedProgress>();
  const sourceRates = useAtomValue(sourceRatesAtom);
  const agentReadMs = useAtomValue(agentReadMsAtom);
  const [cleanup, setCleanup] = React.useState<CleanupChoice>();

  const createCluster = useCreateCluster();
  const setupSources = useSetupSources();
  const createView = useCreateView();
  const createIndex = useCreateIndex();
  const updateDelay = useUpdateDelay();
  const removeDemo = useRemoveDemo();

  const hasCluster = state.clusterSize !== undefined;
  const done = [
    progress.clusterReady && hasCluster,
    state.hasTables,
    state.hasView,
    state.hasIndex,
    progress.sentDelay,
  ];
  // Something the tour built may have been dropped since the last visit. Go
  // back to the first step that needs running again.
  const firstUndone = done.slice(0, 4).findIndex((isDone) => !isDone) + 1;
  // After a skip or a cleanup there is no demo to go back to, so the next
  // steps stay up until the user starts the demo again.
  const hasNoDemo = progress.skipped || progress.cleanedUp;
  const step = hasNoDemo
    ? NEXT_STEPS_SCREEN
    : Math.min(progress.step, firstUndone || NEXT_STEPS_SCREEN);
  const isNextSteps = step === NEXT_STEPS_SCREEN;
  const isDone = done[step - 1] ?? false;

  const isLive = state.hasTables && step >= 2 && step <= STEP_COUNT;
  const feed = useLiveFeed({
    enabled: isLive,
    // A delay the user sent stays as they set it.
    delays: !progress.sentDelay,
  });

  const run = <T,>(
    action: QuickstartAction,
    mutation: {
      mutate: (
        variables: T,
        options: { onSuccess: () => void; onError: (e: Error) => void },
      ) => void;
    },
    variables: T,
    onSuccess?: () => void,
  ) => {
    // Every button press is a chance to start the model's download.
    prepareLocalModel();
    mutation.mutate(variables, {
      onSuccess: () => {
        tracking.action(action, { success: true });
        onSuccess?.();
      },
      onError: (error) =>
        tracking.action(action, { success: false, detail: error.message }),
    });
  };

  const goTo = (target: number) => updateProgress({ step: target });
  const startDemo = () => {
    tracking.started();
    prepareLocalModel();
    setCleanup(undefined);
    updateProgress({
      ...INITIAL_PROGRESS,
      step: 1,
      finished: progress.finished,
    });
  };
  const next = () => {
    prepareLocalModel();
    if (isNextSteps) {
      onClose();
      return;
    }
    tracking.stepCompleted(step);
    if (step === STEP_COUNT && !progress.finished) tracking.finished();
    updateProgress({
      step: step + 1,
      finished: progress.finished || step === STEP_COUNT,
    });
  };

  const nodeState = (n: number): NodeState =>
    step === n ? "current" : done[n - 1] ? "built" : "pending";

  const stepDefinition = QUICKSTART_STEPS[step - 1];
  const error =
    feed.error ??
    [
      createCluster,
      setupSources,
      createView,
      createIndex,
      updateDelay,
      removeDemo,
    ]
      .map((mutation) => mutation.error?.message)
      .find(Boolean);

  const clusterSize = state.clusterSize ?? state.smallestClusterSize;

  return (
    <>
      {isLive && <SourceMonitor />}
      <VStack
        as="header"
        alignItems="flex-start"
        spacing="1.5"
        px={{ base: "5", md: "8" }}
        pt="5"
        pb="4"
        pr="16"
        flexShrink={0}
      >
        <HStack spacing="3">
          <Text
            textStyle="text-small-heavy"
            color={colors.accent.brightPurple}
            data-testid="quickstart-step-label"
          >
            {progress.skipped
              ? "Demo skipped"
              : isNextSteps
                ? "Tour complete"
                : `Step ${step} of ${STEP_COUNT}`}
          </Text>
          {!progress.skipped && <ProgressDots step={step} />}
          <ModelPill />
        </HStack>
        <Text as="h2" id="quickstart-title" textStyle="heading-md">
          {progress.skipped
            ? "Start with your own data, or your own agent"
            : isNextSteps
              ? "You built a live context graph. What next?"
              : stepDefinition.title}
        </Text>
      </VStack>

      {!progress.skipped && (
        <ArchitectureStrip
          cluster={nodeState(1)}
          sources={nodeState(2)}
          view={nodeState(3)}
          index={nodeState(4)}
          sourceRates={sourceRates}
          agentReadMs={step === STEP_COUNT ? agentReadMs : undefined}
          consumers={
            step === STEP_COUNT ? "current" : isNextSteps ? "built" : "pending"
          }
        />
      )}

      <Box flex="1" minHeight="0" overflowY="auto">
        {error && (
          <Box px={{ base: "5", md: "8" }} pt="4">
            <Alert
              variant="error"
              minWidth="0"
              message={error}
              data-testid="quickstart-error"
            />
          </Box>
        )}

        {isNextSteps ? (
          <NextSteps
            showCleanup={!progress.skipped}
            dropCluster={progress.createdCluster}
            cleanup={progress.cleanedUp ? "dropped" : cleanup}
            isCleaningUp={removeDemo.isPending}
            onKeep={() => setCleanup("kept")}
            onCleanup={() =>
              run("clean_up", removeDemo, progress.createdCluster, () =>
                // The next steps stay up, now and when the tour is reopened.
                updateProgress({ cleanedUp: true, finished: true }),
              )
            }
            onLeave={onClose}
          />
        ) : (
          <Grid
            templateColumns={{
              base: "minmax(0, 1fr)",
              lg: "repeat(2, minmax(0, 1fr))",
            }}
            mt="2"
            data-testid={`quickstart-step-${step}`}
          >
            <VStack
              alignItems="stretch"
              spacing="2.5"
              px={{ base: "5", md: "8" }}
              pt="3"
              pb="3"
              minWidth="0"
              borderRightWidth={{ base: "0", lg: "1px" }}
              borderColor={colors.border.primary}
            >
              {step === 1 && (
                <StepAction
                  body={stepDefinition.body}
                  sql={
                    clusterSize &&
                    formatStatements([createClusterStatement(clusterSize)])
                  }
                  isDone={isDone}
                  doneText={`Cluster ${QUICKSTART_CLUSTER} is running`}
                  isRunning={createCluster.isPending}
                  onRun={() => {
                    if (state.smallestClusterSize) {
                      run(
                        "create_cluster",
                        createCluster,
                        state.smallestClusterSize,
                        () =>
                          updateProgress({
                            clusterReady: true,
                            // Only a cluster the tour made is dropped on cleanup.
                            createdCluster: !hasCluster,
                          }),
                      );
                    }
                  }}
                >
                  {hasCluster && !isDone && (
                    <Text
                      textStyle="text-small"
                      color={colors.foreground.secondary}
                    >
                      Your environment already has this cluster, so the
                      statement leaves it as it is, and cleaning up keeps it.
                    </Text>
                  )}
                </StepAction>
              )}
              {step === 2 && (
                <StepAction
                  body={stepDefinition.body}
                  sql={displaySourceStatements()}
                  isDone={isDone}
                  doneText={`Sources connected, ${formatCount(BACKGROUND_BOOKINGS)} bookings loaded`}
                  isRunning={setupSources.isPending}
                  onRun={() => {
                    setSeedProgress(undefined);
                    run("connect_sources", setupSources, setSeedProgress);
                  }}
                >
                  <Text
                    textStyle="text-small"
                    color={colors.foreground.secondary}
                  >
                    This is what you would run against real systems. The demo
                    has none to connect to, so it creates three tables with
                    these names instead, loads{" "}
                    {formatCount(BACKGROUND_BOOKINGS)} bookings into them, and
                    your browser keeps pushing changes in.
                  </Text>
                </StepAction>
              )}
              {step === 3 && (
                <StepAction
                  body={stepDefinition.body}
                  sql={formatStatements([
                    createViewStatement({ forExecution: false }),
                    createOptionsViewStatement({ forExecution: false }),
                  ])}
                  isDone={isDone}
                  doneText="Views created"
                  isRunning={createView.isPending}
                  onRun={() => run("create_view", createView, undefined)}
                />
              )}
              {step === 4 && (
                <StepAction
                  body={stepDefinition.body}
                  sql={formatStatements(
                    createIndexStatements(QUICKSTART_CLUSTER, {
                      forExecution: false,
                    }),
                  )}
                  isDone={isDone}
                  doneText="Indexes built and hydrated"
                  isRunning={createIndex.isPending}
                  onRun={() => run("create_index", createIndex, undefined)}
                />
              )}
              {step === 5 && (
                <>
                  <Text
                    textStyle="text-ui-reg"
                    lineHeight="1.55"
                    color={colors.foreground.secondary}
                  >
                    {stepDefinition.body}
                  </Text>
                  <DelayForm
                    isSending={updateDelay.isPending}
                    onSend={(flight, minutes) => {
                      markSourceWrite();
                      run(
                        "send_delay",
                        updateDelay,
                        { flight, minutes },
                        () => {
                          updateProgress({ sentDelay: true });
                          setSentDelay((last) => ({
                            id: (last?.id ?? 0) + 1,
                            flight,
                            minutes,
                          }));
                        },
                      );
                    }}
                  />
                  <AgentPanel sentDelay={sentDelay} />
                </>
              )}
            </VStack>

            <VStack
              alignItems="stretch"
              spacing="3"
              px={{ base: "5", md: "8" }}
              pt="4"
              pb="4"
              minWidth="0"
            >
              {step === 1 && (
                <EmptyPanel
                  title={isDone ? "Compute is ready" : "Nothing built yet"}
                >
                  Everything you build next runs on this cluster. Watch the
                  diagram above fill in as you go.
                </EmptyPanel>
              )}
              {step === 2 &&
                !isDone &&
                (setupSources.isPending ? (
                  <SeedingPanel progress={seedProgress} />
                ) : (
                  <EmptyPanel title="No data yet">
                    Run the statement to connect the sources, load the bookings
                    and start delays streaming in.
                  </EmptyPanel>
                ))}
              {((step === 2 && isDone) || (step === 3 && !isDone)) && (
                <SourcesPanel />
              )}
              {(step === 3 || step === 4) && state.hasView && (
                <ViewPanel
                  // Indexing starts the panel over, with a fresh query.
                  key={String(state.hasIndex)}
                  indexed={state.hasIndex}
                  defaultLive={false}
                />
              )}
              {step === 5 && <ViewPanel indexed defaultLive />}
            </VStack>
          </Grid>
        )}
      </Box>

      <HStack
        as="footer"
        justifyContent="space-between"
        spacing="3"
        flexWrap="wrap"
        px={{ base: "5", md: "8" }}
        py="3.5"
        flexShrink={0}
        borderTopWidth="1px"
        borderColor={colors.border.primary}
      >
        {hasNoDemo ? (
          <Button
            variant="secondary"
            fontSize="14px"
            onClick={startDemo}
            data-testid="quickstart-start-demo"
          >
            {progress.skipped ? "Take the demo" : "Run the demo again"}
          </Button>
        ) : (
          <Button
            variant="secondary"
            fontSize="14px"
            onClick={() => goTo(step - 1)}
            isDisabled={step <= 1}
          >
            Back
          </Button>
        )}
        <HStack spacing="3.5" flexWrap="wrap">
          {!isNextSteps && !isDone && (
            <Text
              textStyle="text-small"
              color={colors.foreground.secondary}
              data-testid="quickstart-hint"
            >
              {step === STEP_COUNT
                ? "Send a delay to continue"
                : "Run the statement to continue"}
            </Text>
          )}
          <Button
            variant="primary"
            onClick={next}
            isDisabled={!isNextSteps && !isDone}
            data-testid="quickstart-next"
          >
            {isNextSteps ? "Close" : "Next"}
          </Button>
        </HStack>
      </HStack>
    </>
  );
};

const QuickstartContent = ({ onClose }: { onClose: () => void }) => {
  const tracking = useQuickstartTracking();
  const [progress, updateProgress] = useQuickstartProgress();
  const state = useQuickstartState();

  if (progress.step === 0) {
    return (
      <Gate
        onStart={() => {
          tracking.started();
          // Starts the browser's model downloading, where there is one, so
          // that it is ready by the last step.
          prepareLocalModel();
          updateProgress({ ...INITIAL_PROGRESS, step: 1 });
        }}
        onSkip={() => {
          tracking.skipped();
          // Skipping the demo still leads to its next steps.
          updateProgress({ step: NEXT_STEPS_SCREEN, skipped: true });
        }}
      />
    );
  }

  if (state.isPending) {
    return (
      <Center minHeight="320px">
        <Spinner aria-label="Loading the quickstart" />
      </Center>
    );
  }

  if (state.isError) {
    return (
      <Center minHeight="320px" p="10">
        <Alert
          variant="error"
          minWidth="0"
          label="Couldn't load the quickstart"
          message={state.error.message}
          showButton
          buttonText="Try again"
          buttonProps={{ onClick: () => state.refetch() }}
        />
      </Center>
    );
  }

  return <Tour state={state.data} onClose={onClose} />;
};

export interface QuickstartModalProps {
  isOpen: boolean;
  onClose: () => void;
}

/**
 * The guided quickstart. In five steps the user creates a cluster, three demo
 * tables that the browser writes to, a view that joins them and an index that
 * keeps it live, then changes the data and watches an agent's answer follow.
 */
export const QuickstartModal = ({ isOpen, onClose }: QuickstartModalProps) => {
  const { shadows } = useTheme<MaterializeTheme>();
  return (
    <Modal
      isOpen={isOpen}
      onClose={onClose}
      scrollBehavior="inside"
      // The tour is easy to lose with a stray click, and it holds state the
      // user is in the middle of.
      closeOnOverlayClick={false}
      autoFocus={false}
    >
      <ModalOverlay bg="blackAlpha.700" />
      <ModalContent
        aria-labelledby="quickstart-title"
        maxWidth={{ base: "100vw", lg: "min(1100px, calc(100vw - 48px))" }}
        maxHeight={{ base: "100dvh", lg: "calc(100vh - 80px)" }}
        my={{ base: "0", lg: "10" }}
        overflow="hidden"
        display="flex"
        flexDirection="column"
        shadow={shadows.level4}
        data-testid="quickstart-modal"
      >
        <ModalCloseButton
          zIndex={1}
          top="4"
          right="4"
          aria-label="Close the tour"
          data-testid="quickstart-close-button"
        />
        <QuickstartContent onClose={onClose} />
      </ModalContent>
    </Modal>
  );
};
