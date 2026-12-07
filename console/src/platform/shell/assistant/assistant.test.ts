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
  describeRows,
  explainError,
  isCheckable,
  isReadOnly,
  MAX_REPAIRS,
  MAX_TURNS,
  parseReply,
} from "./assistant";
import { SYSTEM_ENTITIES_QUERY, USER_OBJECTS_QUERY } from "./context";
import { McpToolError } from "./mcp";

const query = (sql: string) =>
  JSON.stringify({ action: "query", sql, explanation: "" });
const answer = (explanation: string, sql = "") =>
  JSON.stringify({ action: "answer", sql, explanation });

/** A model that gives the listed replies in order. */
const replies = (...all: string[]) => {
  const prompt = vi.fn<AssistantDeps["prompt"]>();
  for (const one of all) prompt.mockResolvedValueOnce(one);
  return prompt;
};

function buildDeps(overrides: Partial<AssistantDeps> = {}): AssistantDeps {
  return {
    prompt: replies(answer("Done.")),
    readCatalog: vi.fn<AssistantDeps["readCatalog"]>(async (sql) => {
      if (sql === USER_OBJECTS_QUERY) {
        return [["u1", "materialize", "public", "orders", "table"]];
      }
      if (sql === SYSTEM_ENTITIES_QUERY) return [];
      return [["u1", "id", "integer"]];
    }),
    runQuery: vi.fn<AssistantDeps["runQuery"]>(async () => [[42]]),
    instructions: vi.fn<AssistantDeps["instructions"]>(
      async () => "Use last_status_change_at.",
    ),
    ...overrides,
  };
}

const promptOf = (deps: AssistantDeps, call: number) =>
  vi.mocked(deps.prompt).mock.calls[call][0];

const session = {
  cluster: "quickstart",
  database: "materialize",
  schema: "public",
};

const COUNT_ORDERS = "SELECT count(*) FROM materialize.public.orders";

describe("parseReply", () => {
  it("reads JSON, with or without text around it", () => {
    expect(
      parseReply(
        'Sure: {"action": "query", "sql": "SELECT 1;", "explanation": " One. "}',
      ),
    ).toEqual({ action: "query", sql: "SELECT 1", explanation: "One." });
  });

  it("keeps a reply that is not JSON as the answer", () => {
    expect(parseReply("I cannot answer that.")).toEqual({
      action: "answer",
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

describe("isReadOnly", () => {
  it.each([
    ["SELECT 1", true],
    ["SHOW CLUSTERS", true],
    ["EXPLAIN SELECT 1", true],
    ["DROP TABLE t", false],
    ["INSERT INTO t VALUES (1)", false],
    ["SELECT 1; DROP TABLE t", false],
  ])("%s -> %s", (statement, expected) => {
    expect(isReadOnly(statement)).toBe(expected);
  });
});

describe("isCheckable", () => {
  it.each([
    ["SELECT 1", true],
    ["  with a AS (SELECT 1) SELECT * FROM a", true],
    ["CREATE MATERIALIZED VIEW v AS SELECT 1", true],
    ["CREATE INDEX i ON t (a)", true],
    ["DROP TABLE t", false],
    ["SHOW CLUSTERS", false],
  ])("%s -> %s", (statement, expected) => {
    expect(isCheckable(statement)).toBe(expected);
  });
});

describe("describeRows", () => {
  it("cuts a long result short and still says how many rows there were", () => {
    const rows = Array.from({ length: 500 }, (_, i) => [i, "x".repeat(20)]);
    const described = describeRows(rows);
    expect(described).toMatch(/^500 rows, cut short: /);
    expect(described.length).toBeLessThan(1300);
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
  it("runs the query the model asks for and gives it the result", async () => {
    const deps = buildDeps({
      prompt: replies(query(COUNT_ORDERS), answer("There are 42 orders.")),
    });
    const steps: AssistantStep[] = [];
    const result = await askForSql({
      question: "how many orders are there",
      session,
      deps,
      onStep: (step) => steps.push(step),
    });

    expect(result).toEqual({
      explanation: "There are 42 orders.",
      check: "skipped",
      lookups: [{ sql: COUNT_ORDERS, rowCount: 1 }],
    });
    expect(steps).toEqual(["reading", "thinking", "querying", "thinking"]);
    expect(deps.runQuery).toHaveBeenCalledWith(COUNT_ORDERS, "quickstart");

    const first = promptOf(deps, 0);
    expect(first.system).toContain("Use last_status_change_at.");
    expect(first.prompt).toContain(
      "- materialize.public.orders (table): id integer",
    );
    expect(first.prompt).toContain("how many orders are there");
    const second = promptOf(deps, 1).prompt;
    expect(second).toContain(`You ran: ${COUNT_ORDERS}`);
    expect(second).toContain("Result: 1 row: [[42]]");
  });

  it("never sends a statement that is not read-only", async () => {
    const deps = buildDeps({
      prompt: replies(
        query("DROP TABLE materialize.public.orders"),
        answer("I can only read."),
      ),
    });
    const result = await askForSql({ question: "drop orders", session, deps });

    expect(deps.runQuery).not.toHaveBeenCalled();
    expect(result.lookups[0].error).toMatch(/Only a single SELECT/);
    expect(promptOf(deps, 1).prompt).toContain("Only a single SELECT");
  });

  it("tells the model when Materialize rejects its query", async () => {
    const deps = buildDeps({
      prompt: replies(
        query("SELECT total FROM materialize.public.orders"),
        answer("There is no total column."),
      ),
      runQuery: vi.fn<AssistantDeps["runQuery"]>(async () => {
        throw new McpToolError('column "total" does not exist');
      }),
    });
    const result = await askForSql({ question: "order totals", session, deps });

    expect(result.lookups).toEqual([
      {
        sql: "SELECT total FROM materialize.public.orders",
        error: 'column "total" does not exist',
      },
    ]);
    expect(promptOf(deps, 1).prompt).toContain(
      'Materialize rejected it with: column "total" does not exist',
    );
  });

  it("stops asking for queries when they cannot be sent", async () => {
    const deps = buildDeps({
      prompt: replies(query(COUNT_ORDERS), answer("Run this.", COUNT_ORDERS)),
      runQuery: vi.fn<AssistantDeps["runQuery"]>(async () => {
        throw new Error("403");
      }),
    });
    const result = await askForSql({ question: "orders", session, deps });

    expect(promptOf(deps, 1).prompt).toContain("Queries cannot be run");
    // The proposal is offered unchecked: the check would need a query too.
    expect(result.sql).toEqual(COUNT_ORDERS);
    expect(result.check).toEqual("skipped");
    expect(deps.runQuery).toHaveBeenCalledTimes(1);
  });

  it("makes the model answer on its last turn", async () => {
    const prompt = vi.fn<AssistantDeps["prompt"]>(async () =>
      query("SELECT 1"),
    );
    const deps = buildDeps({ prompt });
    const result = await askForSql({ question: "orders", session, deps });

    expect(prompt).toHaveBeenCalledTimes(MAX_TURNS);
    expect(result.lookups).toHaveLength(MAX_TURNS - 1);
    expect(promptOf(deps, MAX_TURNS - 1).prompt).toContain("last turn");
    // What it would have run is offered as a statement.
    expect(result.sql).toEqual("SELECT 1");
  });

  it("plans a proposed statement and sends a rejected one back", async () => {
    const deps = buildDeps({
      prompt: replies(
        answer("Try this.", "SELECT total FROM materialize.public.orders"),
        answer("Try this.", "SELECT id FROM materialize.public.orders"),
      ),
      runQuery: vi
        .fn<AssistantDeps["runQuery"]>()
        .mockRejectedValueOnce(
          new McpToolError('column "total" does not exist'),
        )
        .mockResolvedValueOnce([["plan"]]),
    });
    const result = await askForSql({ question: "order totals", session, deps });

    expect(result.sql).toEqual("SELECT id FROM materialize.public.orders");
    expect(result.check).toEqual("passed");
    expect(deps.runQuery).toHaveBeenLastCalledWith(
      "EXPLAIN SELECT id FROM materialize.public.orders",
      "quickstart",
    );
    expect(promptOf(deps, 1).prompt).toContain(
      "You proposed: SELECT total FROM materialize.public.orders",
    );
  });

  it("stops repairing and reports the last error", async () => {
    const prompt = vi.fn<AssistantDeps["prompt"]>(async () =>
      answer("Try this.", COUNT_ORDERS),
    );
    const deps = buildDeps({
      prompt,
      runQuery: vi.fn<AssistantDeps["runQuery"]>(async () => {
        throw new McpToolError("still wrong");
      }),
    });
    const result = await askForSql({ question: "orders", session, deps });

    expect(prompt).toHaveBeenCalledTimes(MAX_REPAIRS + 1);
    expect(result.check).toEqual("failed");
    expect(result.checkError).toEqual("still wrong");
  });

  it("asks once for the statement when a rewrite is only described", async () => {
    const deps = buildDeps({
      prompt: replies(
        answer("Use a join instead."),
        answer("Use a join instead.", COUNT_ORDERS),
      ),
    });
    const result = await askForSql({
      question: "optimize this query: SELECT 1",
      session,
      deps,
    });

    expect(result.sql).toEqual(COUNT_ORDERS);
    expect(promptOf(deps, 1).prompt).toContain(
      "You answered without a statement: Use a join instead.",
    );
  });

  it("accepts an answer without a statement when none was asked for", async () => {
    const prompt = replies(answer("There are 42."));
    const deps = buildDeps({ prompt });
    await askForSql({ question: "how many orders", session, deps });

    expect(prompt).toHaveBeenCalledTimes(1);
  });

  it("does not plan a proposal that cannot be planned on its own", async () => {
    const deps = buildDeps({
      prompt: replies(
        answer("Run this.", "DROP TABLE materialize.public.orders"),
      ),
    });
    const result = await askForSql({ question: "drop orders", session, deps });

    expect(result.check).toEqual("skipped");
    expect(deps.runQuery).not.toHaveBeenCalled();
  });
});

describe("explainError", () => {
  it("asks for the corrected statement when the fix is only described", async () => {
    const deps = buildDeps({
      prompt: replies(
        answer("Use id."),
        answer("Use id.", "SELECT id FROM materialize.public.orders"),
      ),
    });
    const result = await explainError({
      command: "SELECT idd FROM orders;",
      error: { message: "no such column", code: ErrorCode.INTERNAL_ERROR },
      session,
      deps,
    });

    expect(result.sql).toEqual("SELECT id FROM materialize.public.orders");
    expect(result.check).toEqual("passed");
  });

  it("gives the model the statement, the error and the relation it names", async () => {
    const deps = buildDeps({
      prompt: replies(
        answer("No such column.", "SELECT id FROM materialize.public.orders"),
      ),
    });
    const result = await explainError({
      command: "SELECT idd FROM orders;",
      error: {
        message: 'column "idd" does not exist',
        code: ErrorCode.INTERNAL_ERROR,
        hint: "Did you mean id?",
      },
      session,
      deps,
    });

    expect(result).toEqual({
      explanation: "No such column.",
      sql: "SELECT id FROM materialize.public.orders",
      check: "passed",
      lookups: [],
    });
    const request = promptOf(deps, 0).prompt;
    expect(request).toContain("SELECT idd FROM orders;");
    expect(request).toContain(
      'column "idd" does not exist Hint: Did you mean id?',
    );
    expect(request).toContain("materialize.public.orders (table)");
  });
});
