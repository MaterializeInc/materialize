// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { Box, Flex, Image, Slide, Text } from "@chakra-ui/react";
import { useAtom } from "jotai";
import React, { useCallback, useEffect, useRef, useState } from "react";
import { useMatch } from "react-router-dom";

import { AppErrorBoundary } from "~/components/AppErrorBoundary";
import { CodeMirrorProvider } from "~/components/CommandBlock";
import pixelMark from "~/img/materialize-mark-8bit.png";
import { QUAKE_CONSOLE_Z_INDEX } from "~/layouts/zIndex";
import { SHELL_SLUG } from "~/platform/routeHelpers";
import { currentRegionIdAtom } from "~/store/environments";

import { isQuakeConsoleHotkey } from "./quakeConsoleHotkey";
import { ScopedDarkTheme } from "./scopedTheme";
import Shell from "./Shell";
import { ShellVirtualizedListProvider } from "./ShellVirtualizedList";

const SLIDE_TRANSITION = {
  type: "tween",
  duration: 0.18,
  ease: "linear",
} as const;

// The Shell page's prompt is its only editable CodeMirror editor.
const SHELL_PAGE_PROMPT_SELECTOR =
  '[data-testid="shell"] .cm-content[contenteditable="true"]';

/**
 * A SQL shell that drops down over any page, in the style of the Quake console.
 * It shares its session and history with the Shell page. On that page the
 * hotkey focuses the page's own prompt, so only one shell is ever mounted.
 */
const QuakeConsole = () => {
  const [isOpen, setIsOpen] = useState(false);
  const [currentRegionId] = useAtom(currentRegionIdAtom);
  const isOnShellPage =
    useMatch(`/regions/:regionSlug/${SHELL_SLUG}/*`) !== null;
  const panelRef = useRef<HTMLDivElement | null>(null);
  const returnFocusRef = useRef<HTMLElement | null>(null);

  const toggle = useCallback(() => {
    if (isOnShellPage) {
      document.querySelector<HTMLElement>(SHELL_PAGE_PROMPT_SELECTOR)?.focus();
      return;
    }
    if (isOpen) {
      returnFocusRef.current?.focus();
    } else {
      returnFocusRef.current =
        document.activeElement instanceof HTMLElement
          ? document.activeElement
          : null;
    }
    setIsOpen(!isOpen);
  }, [isOpen, isOnShellPage]);

  useEffect(() => {
    // Bubble phase, so the editor gets Escape first and can spend it on
    // closing a completion popup.
    const onKeyDown = (event: KeyboardEvent) => {
      // While a command runs the prompt is unmounted and focus falls back to
      // <body>, so Escape has to close from there too. Escape pressed in one
      // of the shell's modals targets the modal, which is neither.
      const isEscapeForPanel =
        isOpen &&
        event.key === "Escape" &&
        !event.defaultPrevented &&
        event.target instanceof Node &&
        (event.target === document.body ||
          panelRef.current?.contains(event.target));
      if (isQuakeConsoleHotkey(event) || isEscapeForPanel) {
        event.preventDefault();
        toggle();
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [isOpen, toggle]);

  // Navigating to the Shell page with the panel open closes it.
  if (isOnShellPage && isOpen) {
    setIsOpen(false);
  }
  // NOTE: No exit animation here. The panel's shell has to be gone before the
  // page's shell mounts, because they share module-level state.
  if (isOnShellPage) {
    return null;
  }

  return (
    <Slide
      direction="top"
      in={isOpen}
      unmountOnExit
      style={{ zIndex: QUAKE_CONSOLE_Z_INDEX }}
      transition={{ enter: SLIDE_TRANSITION, exit: SLIDE_TRANSITION }}
    >
      <Box ref={panelRef} data-testid="quake-console">
        <ScopedDarkTheme
          position="relative"
          display="flex"
          flexDirection="column"
          height="55vh"
          minHeight="320px"
          color="foreground.primary"
          background="rgba(26, 15, 8, 0.88)"
          backdropFilter="blur(2px)"
          borderBottom="4px solid"
          borderBottomColor="purple.400"
          boxShadow="0 12px 32px rgba(0, 0, 0, 0.5)"
        >
          {/*
            NOTE: An <img>, not a CSS background. Production builds inline this
            small PNG as a data URI, and the logo was observed missing there
            when the URI went through a `backgroundImage` style.
          */}
          <Image
            src={pixelMark}
            alt=""
            aria-hidden
            position="absolute"
            top="50%"
            left="50%"
            transform="translate(-50%, -50%)"
            height="70%"
            opacity={0.28}
            pointerEvents="none"
            sx={{ imageRendering: "pixelated" }}
          />
          <Flex flex="1" minHeight="0" position="relative">
            {/* Remount when the region changes to clear any local state */}
            <AppErrorBoundary key={currentRegionId}>
              <ShellVirtualizedListProvider>
                <CodeMirrorProvider>
                  <Shell variant="dropdown" />
                </CodeMirrorProvider>
              </ShellVirtualizedListProvider>
            </AppErrorBoundary>
          </Flex>
          <Flex
            position="relative"
            justifyContent="space-between"
            px="3"
            py="1"
            background="rgba(74, 42, 18, 0.85)"
            color="#E8B26A"
            fontFamily="mono"
            fontSize="11px"
            letterSpacing="0.08em"
            textTransform="uppercase"
            userSelect="none"
          >
            <Text>ctrl + ` or esc to close</Text>
            <Text>Materialize</Text>
          </Flex>
          {/* Scanlines */}
          <Box
            aria-hidden
            position="absolute"
            inset="0"
            pointerEvents="none"
            background="repeating-linear-gradient(to bottom, transparent 0 2px, rgba(0, 0, 0, 0.22) 2px 3px)"
          />
        </ScopedDarkTheme>
      </Box>
    </Slide>
  );
};

export default QuakeConsole;
