// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
import { chakra, Flex, Text } from "@chakra-ui/react";
import { useAtomValue } from "jotai";
import React from "react";

import { DeploymentPhase } from "~/api/cloudGlobalApi";
import {
  currentEnvironmentState,
  currentRegionIdAtom,
  EnabledEnvironment,
  Environment,
} from "~/store/environments";

import { WS } from "./waitingScreenTheme";

// A bar to step through the waiting screen's states without creating an
// environment. It hands the page an environment to draw and never writes the
// app's store. It starts from the real environment, so it only shows once
// that one is healthy.

type Kind = "play" | "creating" | "starting" | "network" | "slow" | "ready";

const PreviewStatesBar = ({
  onPreview,
  onRestart,
}: {
  /** The environment for the page to draw, or none for the real one. */
  onPreview: (environment: Environment | undefined) => void;
  /** Starts the page over, so its timer and its bar begin again. */
  onRestart: () => void;
}) => {
  const regionId = useAtomValue(currentRegionIdAtom);
  const environment = useAtomValue(currentEnvironmentState);
  const real: EnabledEnvironment | undefined =
    environment?.state === "enabled" && environment.status.health === "healthy"
      ? environment
      : undefined;
  const [active, setActive] = React.useState<Kind>("ready");
  const [isClosed, setIsClosed] = React.useState(false);
  const timers = React.useRef<ReturnType<typeof setTimeout>[]>([]);

  // A preview belongs to the region it started from. Changing region, the
  // real environment no longer being healthy and leaving the page all end it.
  const isAvailable = Boolean(real);
  React.useEffect(
    () => () => {
      timers.current.forEach(clearTimeout);
      timers.current = [];
      setActive("ready");
      onPreview(undefined);
    },
    [regionId, isAvailable, onPreview],
  );

  if (!real || isClosed) return null;

  // The phases are the ones the region API reports during a rollout.
  const provisioning: Environment = {
    state: "creating",
    deploymentPhase: "provisioning",
    errors: [],
  };
  const booting = (
    secondsAgo: number,
    deploymentPhase: DeploymentPhase,
  ): EnabledEnvironment => ({
    ...real,
    enabledAt: new Date(Date.now() - secondsAgo * 1_000).toISOString(),
    status: { health: "booting", errors: [] },
    deploymentPhase,
  });

  const show = (kind: Kind, next: Environment | undefined, restart = false) => {
    timers.current.forEach(clearTimeout);
    timers.current = [];
    setActive(kind);
    onPreview(next);
    if (restart) onRestart();
  };

  // Provisioning, starting after 3 seconds, the network after 9 and ready
  // after 13. The ready state it ends on keeps the time this run was enabled,
  // so the page can say how long it took.
  const play = () => {
    show("play", provisioning, true);
    const after = (seconds: number, step: () => void) =>
      timers.current.push(setTimeout(step, seconds * 1_000));
    after(3, () => {
      const enabled = booting(0, "starting");
      onPreview(enabled);
      after(6, () =>
        onPreview({ ...enabled, deploymentPhase: "configuring-network" }),
      );
      after(10, () => onPreview({ ...real, enabledAt: enabled.enabledAt }));
    });
  };

  const buttons: { kind: Kind; label: string; onClick: () => void }[] = [
    { kind: "play", label: "▶ Play a whole creation", onClick: play },
    {
      kind: "creating",
      label: "Creating",
      onClick: () => show("creating", provisioning, true),
    },
    {
      kind: "starting",
      label: "Starting",
      onClick: () => show("starting", booting(0, "starting"), true),
    },
    {
      kind: "network",
      label: "Network",
      onClick: () => show("network", booting(0, "configuring-network"), true),
    },
    {
      kind: "slow",
      label: "Slow",
      onClick: () => show("slow", booting(120, "starting"), true),
    },
    { kind: "ready", label: "Ready", onClick: () => show("ready", undefined) },
  ];

  const buttonStyle = {
    padding: "4px 9px",
    border: "1px solid",
    borderRadius: "6px",
    background: WS.chip,
    color: WS.text,
    _focusVisible: {
      outline: `2px solid ${WS.purple200}`,
      outlineOffset: "2px",
    },
  };

  return (
    <Flex
      role="toolbar"
      aria-label="Preview states"
      // Under the dialog, and inside it so the keyboard can reach it.
      position="absolute"
      left="50%"
      top="calc(100% + 12px)"
      transform="translateX(-50%)"
      alignItems="center"
      gap="6px"
      maxWidth="calc(100vw - 24px)"
      padding="8px 10px"
      border={`1px dashed ${WS.lineHover}`}
      borderRadius="10px"
      background={WS.cardTop}
      color={WS.textMuted}
      fontSize="12px"
      lineHeight="1.4"
      whiteSpace="nowrap"
      overflowX="auto"
    >
      <Text fontWeight="600" color={WS.text} marginRight="4px">
        Preview states
      </Text>
      {buttons.map(({ kind, label, onClick }) => (
        <chakra.button
          key={kind}
          type="button"
          aria-pressed={kind === active}
          onClick={onClick}
          borderColor={kind === active ? WS.purple200 : WS.line}
          {...buttonStyle}
        >
          {label}
        </chakra.button>
      ))}
      <chakra.button
        type="button"
        aria-label="Close preview states"
        onClick={() => {
          show("ready", undefined);
          setIsClosed(true);
        }}
        borderColor="transparent"
        {...buttonStyle}
        background="transparent"
      >
        ✕
      </chakra.button>
    </Flex>
  );
};

export default PreviewStatesBar;
