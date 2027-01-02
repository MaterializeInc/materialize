// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { AgentPromptDetails, buildAgentPromptParts } from "./agentPrompt";
import { tokenizePromptCode } from "./promptSyntax";
import { WORKLOADS } from "./workloads";

const kinds = (line: string) =>
  tokenizePromptCode(line)
    .filter((token) => token.kind)
    .map((token) => [token.kind, token.text]);

describe("tokenizePromptCode", () => {
  it("never changes the text of any line of code in the prompt", () => {
    const addresses: Partial<AgentPromptDetails>[] = [
      {},
      {
        user: "ada@example.com",
        sqlAddress: "abc.lb.us-east-1.aws.materialize.cloud:6875",
        httpAddress: "abc.lb.us-east-1.aws.materialize.cloud:443",
      },
    ];
    const workloads = [undefined, ...WORKLOADS.map(({ key }) => key)];
    for (const workload of workloads) {
      for (const address of addresses) {
        const { steps } = buildAgentPromptParts({ workload, ...address });
        const lines = steps
          .flat()
          .filter((block) => block.kind === "code")
          .flatMap((block) => block.lines);
        expect(lines.length).toBeGreaterThan(0);
        for (const line of lines) {
          const joined = tokenizePromptCode(line)
            .map((token) => token.text)
            .join("");
          expect(joined).toBe(line);
        }
      }
    }
  });

  it("marks a command, its options and its quoted strings", () => {
    expect(
      kinds("npx -y skills add MaterializeInc/agent-skills --skill '*' -y"),
    ).toEqual([
      ["command", "npx"],
      ["option", "-y"],
      ["option", "--skill"],
      ["string", "'*'"],
      ["option", "-y"],
    ]);
  });

  it("marks what is still to fill in inside a string or a URL", () => {
    expect(
      kinds('psql "postgres://[YOUR USER]@[YOUR HOST]:6875/materialize"'),
    ).toEqual([
      ["command", "psql"],
      ["string", '"postgres://'],
      ["placeholder", "[YOUR USER]"],
      ["string", "@"],
      ["placeholder", "[YOUR HOST]"],
      ["string", ':6875/materialize"'],
    ]);
    expect(kinds("https://[YOUR HOST]/api/mcp/developer")).toEqual([
      ["string", "https://"],
      ["placeholder", "[YOUR HOST]"],
      ["string", "/api/mcp/developer"],
    ]);
  });

  it("marks labels and the names they list", () => {
    expect(kinds("sources: gaming.players, gaming.matches")).toEqual([
      ["label", "sources:"],
      ["name", "gaming.players"],
      ["name", "gaming.matches"],
    ]);
    expect(kinds("view:    gaming.leaderboard")).toEqual([
      ["label", "view:"],
      ["name", "gaming.leaderboard"],
    ]);
  });
});
