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
  BoxProps,
  ColorMode,
  DarkMode,
  LightMode,
  toCSSVar,
  useColorMode,
  useTheme,
} from "@chakra-ui/react";
import { ThemeProvider } from "@emotion/react";
import React, { createContext, PropsWithChildren, useContext } from "react";

import { darkTheme, MaterializeTheme } from "~/theme";

const scopedDarkTheme = toCSSVar(darkTheme);

// NOTE: `DarkMode` stamps `data-theme` on every Chakra element below it, and
// Chakra's global `[data-theme]` rule then resets that element to the page's
// variables. The descendant selector outranks that rule.
const SCOPED_CSS_VARS = { "&, & [data-theme]": scopedDarkTheme.__cssVars };

const PageThemeContext = createContext<{
  theme: MaterializeTheme;
  colorMode: ColorMode;
} | null>(null);

/**
 * Renders its children in the dark theme whatever the page's color mode is.
 */
export const ScopedDarkTheme = ({ children, ...boxProps }: BoxProps) => {
  const theme = useTheme<MaterializeTheme>();
  const { colorMode } = useColorMode();
  return (
    <PageThemeContext.Provider value={{ theme, colorMode }}>
      <DarkMode>
        {/*
          NOTE: Chakra's own ThemeProvider can't be nested here. It writes the
          theme's CSS variables to a global `[data-theme]` rule, which matches
          <html> and would turn the whole page dark. Emotion's provider only
          swaps the theme object, and SCOPED_CSS_VARS scopes the variables.
        */}
        <ThemeProvider theme={scopedDarkTheme}>
          <Box sx={SCOPED_CSS_VARS} {...boxProps}>
            {children}
          </Box>
        </ThemeProvider>
      </DarkMode>
    </PageThemeContext.Provider>
  );
};

/**
 * Restores the page's theme under a `ScopedDarkTheme`. Wrap anything that
 * portals out of the scoped Box, such as modals and drawers. The CSS variables
 * don't follow a portal, so its content would otherwise mix both themes.
 */
export const PageTheme = ({ children }: PropsWithChildren) => {
  const page = useContext(PageThemeContext);
  if (!page) return <>{children}</>;
  const Mode = page.colorMode === "dark" ? DarkMode : LightMode;
  return (
    <Mode>
      <ThemeProvider theme={page.theme}>{children}</ThemeProvider>
    </Mode>
  );
};
