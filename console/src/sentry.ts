// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import * as Sentry from "@sentry/react";
import { useEffect } from "react";
import {
  createRoutesFromChildren,
  matchRoutes,
  Routes,
  useLocation,
  useNavigationType,
} from "react-router-dom";

import { buildConstants } from "~/config/buildConstants";
import { User } from "~/external-library-wrappers/frontegg";

import { appConfig } from "./config/AppConfig";
import { isMzInternalEmail } from "./util";

export type SentryConfig = {
  dsn: Sentry.BrowserOptions["dsn"];
  environment: Sentry.BrowserOptions["environment"];
  release: Sentry.BrowserOptions["release"];
};

/** Parts of header and query parameter names the SDK left out before version 11. */
const PII_HEADER_SNIPPETS = ["forwarded", "-ip", "remote-", "via", "-user"];

// We have to initialize Sentry before calling withSentryReactRouterV7Routing
// which prevents us from putting this in a function.

if (appConfig.mode === "cloud") {
  const { sentryConfig } = appConfig;
  Sentry.init({
    dsn: sentryConfig.dsn,
    // SENTRY_ENABLED is true on production and staging builds, and false in
    // unit tests and `yarn start`. With it on, unit tests send their jsdom
    // page loads under the production DSN and use up the trace quota.
    enabled: buildConstants.sentryEnabled,
    environment: sentryConfig.environment,
    release: sentryConfig.release,
    // NOTE: `beforeSendTransaction` only runs with the "static" lifecycle.
    traceLifecycle: "static",
    // The SDK's defaults before version 11, so that it collects nothing new.
    attachStacktrace: false,
    dataCollection: {
      userInfo: false,
      cookies: false,
      httpHeaders: {
        request: { deny: PII_HEADER_SNIPPETS },
        response: { deny: PII_HEADER_SNIPPETS },
      },
      httpBodies: [],
      urlQueryParams: { deny: PII_HEADER_SNIPPETS },
      genAI: { inputs: false, outputs: false },
      databaseQueryData: false,
      queues: false,
      graphQL: { document: false, variables: false },
    },
    beforeSend: (event) => {
      if (sentryConfig !== null) return event;

      // If sentry is disabled, log events to the console
      if (event.exception?.values) {
        for (const e of event.exception.values) {
          console.error(e);
        }
      } else {
        console.debug("Sentry event", event);
      }

      return event;
    },
    beforeSendTransaction: (txEvent) => {
      // If an e2e user, do not log any transactions. We've seen our e2e tests
      // spam Sentry, bleeding quota.
      if (
        isMzInternalEmail(txEvent.user?.email) &&
        txEvent.user?.email?.startsWith("infra+cloud-integration-tests")
      ) {
        return null;
      }
      return txEvent;
    },
    integrations: [
      Sentry.reactRouterV7BrowserTracingIntegration({
        useLocation,
        useNavigationType,
        createRoutesFromChildren,
        matchRoutes,
        instrumentBfcacheRestore: false,
      }),
      // What the SDK did by default before version 11.
      Sentry.browserSessionIntegration({ lifecycle: "route" }),
      Sentry.userTimingIntegration(),
    ],
    normalizeDepth: 8,
    tracesSampler: (samplingContext) => {
      if (samplingContext.attributes?.polled) {
        return 0.001;
      } else {
        return 0.05;
      }
    },
  });
}

export const useSentryIdentifyOrganization = ({ user }: { user: User }) => {
  useEffect(() => {
    Sentry.setUser({
      id: user.id,
      email: user.email,
    });
  }, [user]);
};

/** React router <Routes /> component wrapped with Sentry tracing */
export const SentryRoutes =
  appConfig.mode === "cloud"
    ? Sentry.withSentryReactRouterV7Routing(Routes)
    : Routes;
