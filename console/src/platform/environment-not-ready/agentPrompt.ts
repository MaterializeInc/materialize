// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { getWorkload, WorkloadKey } from "./workloads";

export interface AgentPromptDetails {
  workload?: WorkloadKey;
  user?: string;
  /** Known once the region is enabled. */
  sqlAddress?: string;
  httpAddress?: string;
}

/**
 * A piece of a step: words for the agent, or commands and names it should use
 * exactly as written. Each line is one line of the prompt as it is copied.
 */
export type AgentPromptBlock =
  { kind: "text"; lines: string[] } | { kind: "code"; lines: string[] };

/**
 * The prompt in parts, so the page can show it laid out and copy it as plain
 * text from the same source.
 */
export interface AgentPromptParts {
  intro: string[];
  steps: AgentPromptBlock[][];
}

const USER_PLACEHOLDER = "[YOUR USER]";
const HOST_PLACEHOLDER = "[YOUR HOST]";

const text = (...lines: string[]): AgentPromptBlock => ({
  kind: "text",
  lines,
});
const code = (...lines: string[]): AgentPromptBlock => ({
  kind: "code",
  lines,
});

/**
 * A workload with an example names its sources and view, the same ones the
 * waiting screen draws. Without one, the agent asks first.
 */
function workloadStep(workload: WorkloadKey | undefined): AgentPromptBlock[] {
  const picked = getWorkload(workload);
  if (!picked?.example) {
    return [
      text(
        "Ask me what I'm building. Then propose three live sources and one view",
        "that joins them, and wait for my OK before writing any SQL.",
      ),
    ];
  }
  const { schema, sources, view } = picked.example;
  const names = sources.map((source) => `${schema}.${source}`).join(", ");
  return [
    text(
      `Plan three live sources for this ${picked.name.toLowerCase()} workload and one view`,
      `that joins them, in a new schema called ${schema}. Use exactly these names:`,
    ),
    code(`sources: ${names}`, `view:    ${schema}.${view}`),
    text("Show me the plan before writing any SQL."),
  ];
}

/**
 * The skill that generates the data has its own default schema and keeps a
 * day of history, so the prompt overrides both.
 */
function dataStep(workload: WorkloadKey | undefined): AgentPromptBlock[] {
  const schema = getWorkload(workload)?.example?.schema;
  return [
    text(
      "Use the quickstart cluster if it exists (check with SHOW CLUSTERS), or",
      "create one. Generate the simulated data with the mz-demo-data skill,",
      ...(schema
        ? [
            `in the ${schema} schema instead of the skill's default (materialize_demo),`,
          ]
        : []),
      "with an hour of history instead of its default day. Then create the view and",
      "index it.",
    ),
  ];
}

/**
 * The prompt never carries a password, and it tells the agent not to have one
 * pasted into the chat.
 */
export function buildAgentPromptParts({
  workload,
  user,
  sqlAddress,
  httpAddress,
}: AgentPromptDetails): AgentPromptParts {
  const sqlUser = user ? encodeURIComponent(user) : USER_PLACEHOLDER;
  const sqlHost = sqlAddress ?? `${HOST_PLACEHOLDER}:6875`;
  const mcpHost = httpAddress?.split(":")[0] ?? HOST_PLACEHOLDER;

  return {
    intro: [
      "Set up a live Materialize demo for me, on simulated data that looks like mine.",
      "Work through these steps in order, and stop to ask me if one fails.",
    ],
    steps: [
      [
        text("Install Materialize's agent skills:"),
        code("npx -y skills add MaterializeInc/agent-skills --skill '*' -y"),
        text(
          "(Claude Code can use the plugin instead: /plugin marketplace add",
          "MaterializeInc/agent-skills, then /plugin install materialize@materialize.)",
          "If the skills only load after a restart, tell me.",
        ),
      ],
      [
        text(
          "Connect to my Materialize environment and check it with SELECT mz_version();",
        ),
        code(
          `psql "postgres://${sqlUser}@${sqlHost}/materialize?sslmode=require"`,
        ),
        text(
          "It needs an app password, which I create in the console. Don't ask me to",
          "paste it into this chat: have me save it where psql reads it (PGPASSWORD or",
          "~/.pgpass) and tell you when it is there.",
          "If it doesn't answer yet, the environment is still starting: wait and retry.",
        ),
      ],
      workloadStep(workload),
      dataStep(workload),
      [
        text(
          "Query the index, then SUBSCRIBE to the view for about 10 seconds and show me",
          "the changes that arrive. A SUBSCRIBE runs until it is stopped, so bound it,",
          "for example with timeout -s INT 10 psql.",
        ),
      ],
      [
        text(
          "Connect yourself to my environment's MCP server so you can query the view",
          "directly:",
        ),
        code(`https://${mcpHost}/api/mcp/developer`),
      ],
    ],
  };
}

/** The prompt as plain text, which is what gets copied. */
export function buildAgentPrompt(details: AgentPromptDetails) {
  const { intro, steps } = buildAgentPromptParts(details);
  const lines = steps.flatMap((blocks, stepIndex) =>
    blocks.flatMap((block, blockIndex) =>
      block.lines.map((line, lineIndex) => {
        if (block.kind === "code") return `     ${line}`;
        const startsStep = blockIndex === 0 && lineIndex === 0;
        return startsStep ? `${stepIndex + 1}. ${line}` : `   ${line}`;
      }),
    ),
  );
  return [...intro, "", ...lines].join("\n");
}

/** Whether the prompt has the environment's own addresses in it yet. */
export function hasConnectionDetails({
  sqlAddress,
  httpAddress,
}: AgentPromptDetails) {
  return Boolean(sqlAddress && httpAddress);
}
