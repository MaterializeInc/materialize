// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { captureException } from "@sentry/react";
import React from "react";

import { loadOptionalChunk } from "~/utils/chunkLoadErrorHandler";

import type { AuthBackdropLayersProps } from "./AuthBackdropLayers";

// The images are large and built from code, so they are loaded only when an
// auth page renders, not for every console user. If they fail to load or to
// build, the page keeps its plain colour: the auth box must still render, and
// an error here would otherwise reach the app's error boundary and replace it.
// For the same reason it is loaded as an optional chunk: the app's
// chunk-error handler would otherwise reload the page, which would fail again
// and reload again.
const AuthBackdropLayers = React.lazy<
  React.ComponentType<AuthBackdropLayersProps>
>(() =>
  loadOptionalChunk(
    "AuthBackdropLayers",
    () => import("./AuthBackdropLayers"),
  ).catch((error: unknown) => {
    captureException(error);
    return { default: () => null };
  }),
);

/**
 * The background of an auth page. Until it has loaded, the page shows the
 * plain colour Frontegg draws, see `fronteggAuthPageBackground` in
 * `~/theme/fronteggTheme`.
 */
export interface AuthPageBackdropProps {
  /** Whether the mark beside LIVE breathes. Only the sign-in page animates. */
  animated?: boolean;
}

export const AuthPageBackdrop = ({
  animated = false,
}: AuthPageBackdropProps) => (
  <React.Suspense fallback={null}>
    <AuthBackdropLayers animated={animated} />
  </React.Suspense>
);
