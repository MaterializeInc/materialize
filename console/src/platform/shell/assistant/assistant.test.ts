// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { ErrorCode } from "~/api/materialize/types";

import {
  askForSql,
  AssistantDeps,
  AssistantStep,
  buildSystemPrompt,
  cleanStatement,
  explainError,
  isCheckable,
  MAX_REPAIRS,
  parseReply,
} from "./assistant";
import { SYSTEM_ENTITIES_QUERY, USER_OBJECTS_QUERY } from "./context";

const reply = (sql: string, explanation = "Because.") =>
  JSON.stringify({ sql, explanation });

function buildDeps(overrides: Partial<AssistantDeps> = {}) {
  const deps = {
    prompt: vi.fn<AssistantDeps["prompt"]>(async () =>
      reply("SELECT count(*) FROM materialize.public.orders"),
    ),
    readCatalog: vi.fn<AssistantDeps["readCatalog"]>(async (sql) => {
      if (sql === USER_OBJECTS_QUERY) {
        return [["u1", "materialize", "public", "orders", "table"]];
      }
      if (sql === SYSTEM_ENTITIES_QUERY) return [];
      return [["u1", "id", "integer"]];
    }),
    check: vi.fn<AssistantDeps["check"]>(async () => undefined),
    instructions: vi.fn<AssistantDeps["instructions"]>(
      async () => "Use last_status_change_at.",
    ),
    ...overrides,
  };
  return deps;
}

const session = {
  cluster: "quickstart",
  database: "materialize",
  schema: "public",
};

describe("parseReply", () => {
  it("reads JSON, with or without text around it", () => {
    expect(
      parseReply('Sure: {"sql": "SELECT 1;", "explanation": " One. "}'),
    ).toEqual({
      sql: "SELECT 1",
      explanation: "One.",
    });
  });

  it("keeps a reply that is not JSON as the explanation", () => {
    expect(parseReply("I cannot answer that.")).toEqual({
      sql: "",
      explanation: "I cannot answer that.",
    });
  });
});

describe("cleanStatement", () => {
  it("strips code fences and trailing semicolons", () => {
    expect(cleanStatement("```sql\nSELECT 1;\n```")).toEqual("SELECT 1");
  });
});

describe("isCheckable", () => {
  it.each([
    ["SELECT 1", true],
    ["  with a AS (SELECT 1) SELECT * FROM a", true],
    ["CREATE MATERIALIZED VIEW v AS SELECT 1", true],
    ["CREATE INDEX i ON t (a)", true],
    ["DROP TABLE t", false],
    ["INSERT INTO t VALUES (1)", false],
    ["SHOW CLUSTERS", false],
  ])("%s -> %s", (statement, expected) => {
    expect(isCheckable(statement)).toBe(expected);
  });
});

describe("buildSystemPrompt", () => {
  it("includes the server's instructions when there are any", () => {
    expect(buildSystemPrompt("Use last_status_change_at.")).toContain(
      "Use last_status_change_at.",
    );
    expect(buildSystemPrompt(undefined)).not.toContain("MCP");
  });
});

describe("askForSql", () => {
  it("gives the model the matching catalog entries and checks its statement", async () => {
    const deps = buildDeps();
    const steps: AssistantStep[] = [];
    const answer = await askForSql({
      question: "how many orders are there",
      session,
      deps,
      onStep: (step) => steps.push(step),
    });

    expect(answer).toEqual({
      explanation: "Because.",
      sql: "SELECT count(*) FROM materialize.public.orders",
      check: "passed",
    });
    expect(steps).toEqual(["reading", "writing", "checking"]);
    const request = vi.mocked(deps.prompt).mock.calls[0][0];
    expect(request.system).toContain("Use last_status_change_at.");
    expect(request.prompt).toContain(
      "- materialize.public.orders (table): id integer",
    );
    expect(request.prompt).toContain("how many orders are there");
    expect(deps.check).toHaveBeenCalledWith(
      "SELECT count(*) FROM materialize.public.orders",
      "quickstart",
    );
  });

  it("sends a rejected statement back with the error", async () => {
    const deps = buildDeps({
      prompt: vi
        .fn<AssistantDeps["prompt"]>()
        .mockResolvedValueOnce(
          reply("SELECT total FROM materialize.public.orders"),
        )
        .mockResolvedValueOnce(
          reply("SELECT id FROM materialize.public.orders"),
        ),
      check: vi
        .fn<AssistantDeps["check"]>()
        .mockResolvedValueOnce('column "total" does not exist')
        .mockResolvedValueOnce(undefined),
    });
    const answer = await askForSql({ question: "order totals", session, deps });

    expect(answer.sql).toEqual("SELECT id FROM materialize.public.orders");
    expect(answer.check).toEqual("passed");
    const repair = vi.mocked(deps.prompt).mock.calls[1][0].prompt;
    expect(repair).toContain("SELECT total FROM materialize.public.orders");
    expect(repair).toContain('column "total" does not exist');
  });

  it("stops repairing and reports the last error", async () => {
    const deps = buildDeps({
      check: vi.fn<AssistantDeps["check"]>(async () => "still wrong"),
    });
    const answer = await askForSql({ question: "orders", session, deps });

    expect(deps.prompt).toHaveBeenCalledTimes(MAX_REPAIRS + 1);
    expect(answer.check).toEqual("failed");
    expect(answer.checkError).toEqual("still wrong");
  });

  it("offers the statement unchecked when the check cannot be made", async () => {
    const deps = buildDeps({
      check: vi.fn<AssistantDeps["check"]>(async () => {
        throw new Error("503");
      }),
    });
    const answer = await askForSql({ question: "orders", session, deps });

    expect(answer.check).toEqual("skipped");
    expect(deps.prompt).toHaveBeenCalledTimes(1);
  });

  it("does not check a statement that cannot be planned on its own", async () => {
    const deps = buildDeps({
      prompt: vi.fn<AssistantDeps["prompt"]>(async () =>
        reply("DROP TABLE materialize.public.orders"),
      ),
    });
    const answer = await askForSql({ question: "drop orders", session, deps });

    expect(answer.check).toEqual("skipped");
    expect(deps.check).not.toHaveBeenCalled();
  });

  it("returns only the explanation when the model writes no statement", async () => {
    const deps = buildDeps({
      prompt: vi.fn<AssistantDeps["prompt"]>(async () =>
        reply("", "Nothing listed holds that."),
      ),
    });
    expect(await askForSql({ question: "weather", session, deps })).toEqual({
      explanation: "Nothing listed holds that.",
      check: "skipped",
    });
  });
});

describe("explainError", () => {
  it("gives the model the statement, the error and the relation it names", async () => {
    const deps = buildDeps({
      prompt: vi.fn<AssistantDeps["prompt"]>(async () =>
        reply("SELECT id FROM materialize.public.orders", "No such column."),
      ),
    });
    const answer = await explainError({
      command: "SELECT idd FROM orders;",
      error: {
        message: 'column "idd" does not exist',
        code: ErrorCode.INTERNAL_ERROR,
        hint: "Did you mean id?",
      },
      session,
      deps,
    });

    expect(answer).toEqual({
      explanation: "No such column.",
      sql: "SELECT id FROM materialize.public.orders",
      check: "passed",
    });
    const request = vi.mocked(deps.prompt).mock.calls[0][0].prompt;
    expect(request).toContain("SELECT idd FROM orders;");
    expect(request).toContain(
      'column "idd" does not exist Hint: Did you mean id?',
    );
    expect(request).toContain("materialize.public.orders (table)");
  });
});
