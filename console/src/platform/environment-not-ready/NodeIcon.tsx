// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.
import { chakra } from "@chakra-ui/react";
import React from "react";

import { WS } from "./waitingScreenTheme";

const ICONS = {
  database: (
    <>
      <ellipse cx="12" cy="6" rx="7" ry="3" />
      <path d="M5 6v12c0 1.7 3.1 3 7 3s7-1.3 7-3V6M5 12c0 1.7 3.1 3 7 3s7-1.3 7-3" />
    </>
  ),
  stream: <path d="M3 8.5c3-3 6 3 9 0s6-3 9 0M3 15.5c3-3 6 3 9 0s6-3 9 0" />,
  webhook: (
    <>
      <path d="M3 12h10M9.5 8l4 4-4 4" />
      <circle cx="18" cy="12" r="3" />
    </>
  ),
  view: (
    <>
      <rect x="4" y="5" width="16" height="14" rx="2.5" />
      <path d="M4 10h16M10 10v9" />
    </>
  ),
  liveUi: (
    <>
      <rect x="3" y="5" width="18" height="14" rx="2.5" />
      <path d="M3 9.5h18M7 14h6" />
    </>
  ),
  agent: (
    <>
      <path d="M11 4.5l1.7 4.6 4.6 1.7-4.6 1.7L11 17.1l-1.7-4.6-4.6-1.7 4.6-1.7z" />
      <path d="M18.5 15.5v4M16.5 17.5h4" />
    </>
  ),
} as const;

const SOURCE_ICONS = ["database", "stream", "webhook"] as const;

export const NodeIcon = ({ icon }: { icon: keyof typeof ICONS }) => (
  <chakra.svg
    aria-hidden
    flex="none"
    boxSize="18px"
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    color={icon === "view" ? WS.purple200 : WS.text}
    strokeWidth="1.5"
    strokeLinecap="round"
    strokeLinejoin="round"
  >
    {ICONS[icon]}
  </chakra.svg>
);

export const SourceIcon = ({ index }: { index: number }) => (
  <NodeIcon icon={SOURCE_ICONS[index]} />
);
