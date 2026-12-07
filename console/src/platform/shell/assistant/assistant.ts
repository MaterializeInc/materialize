// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * @module
 * The Shell's assistant: answers a question, or explains why a statement
 * failed, with the model built into the browser.
 *
 * The browser's model has no tool calling, so the agent loop is run from
 * here. Each turn the model replies with either a read-only query to run or
 * its answer. The Shell runs the query through the environment's MCP server
 * and gives the result back, until the model answers or runs out of turns.
 *
 * NOTE: everything the model writes reaches Materialize only through the MCP
 * server's tools, which reject anything but a single read-only statement.
 * None of it goes to the console's own SQL connection, which would run
 * whatever followed a semicolon. A statement the model proposes for the user
 * is planned with EXPLAIN and offered for the prompt, never run.
 */

import { sql } from "kysely";

import { executeSqlV2 } from "~/api/materialize";
import { queryBuilder } from "~/api/materialize/db";
import { Error as MaterializeError } from "~/api/materialize/types";

import { buildCatalogContext, CatalogReader } from "./context";
import { promptLocalModel } from "./localModel";
import {
  callMcpTool,
  fetchMcpInstructions,
  McpToolError,
  McpUnavailableError,
  parseRows,
} from "./mcp";

/** How many times the model is prompted for one request. */
export const MAX_TURNS = 6;
/** How many times a rejected proposal goes back to the model. */
export const MAX_REPAIRS = 2;
/** The longest question passed to the model. */
export const MAX_QUESTION_LENGTH = 400;
/** The longest failed statement passed to the model. */
const MAX_STATEMENT_LENGTH = 2000;
/** The most of the server's instructions that go into the system prompt. */
const MAX_INSTRUCTIONS_LENGTH = 3000;
/**
 * The most of one query's result the model sees. The model's context window
 * is small, and the result is repeated in every later turn.
 */
const MAX_RESULT_LENGTH = 1200;
/** How many earlier lookups are repeated to the model each turn. */
const MAX_LOOKUPS_SHOWN = 4;

export interface AssistantSession {
  cluster?: string;
  database?: string;
  /** The first schema on the search path. */
  schema?: string;
}

export interface AssistantDeps {
  prompt(request: {
    system: string;
    prompt: string;
    responseConstraint: object;
    signal?: AbortSignal;
  }): Promise<string>;
  /** Runs one of the fixed catalog lookups in `context.ts`. */
  readCatalog: CatalogReader;
  /**
   * Runs a read-only statement the model wrote and resolves to its rows.
   * Throws {@link McpToolError} when Materialize rejects it, and anything
   * else when it could not be sent.
   */
  runQuery(
    statement: string,
    cluster: string | undefined,
  ): Promise<unknown[][]>;
  /** The MCP server's guidance for agents, if it could be read. */
  instructions(): Promise<string | undefined>;
}

export type AssistantStep = "reading" | "thinking" | "querying" | "checking";

/** A query the model had the Shell run. */
export interface AssistantLookup {
  sql: string;
  /** How many rows came back, when it ran. */
  rowCount?: number;
  /** Why it did not run. */
  error?: string;
}

export interface AssistantAnswer {
  explanation: string;
  /** A statement for the user to run, without a trailing semicolon. */
  sql?: string;
  /**
   * Whether Materialize planned `sql`. `skipped` when there was no way to
   * ask: the statement is not one that can be planned on its own, or the MCP
   * endpoint is out of reach.
   */
  check: "passed" | "failed" | "skipped";
  /** What Materialize said about `sql`, when the check failed. */
  checkError?: string;
  /** The queries that were run to get here, in order. */
  lookups: AssistantLookup[];
}

const RESPONSE_SCHEMA = {
  type: "object",
  properties: {
    action: { type: "string", enum: ["query", "answer"] },
    sql: { type: "string" },
    explanation: { type: "string" },
  },
  required: ["action", "sql", "explanation"],
  additionalProperties: false,
};

const BASE_SYSTEM_PROMPT = `You help a user of the Materialize SQL shell. Materialize speaks PostgreSQL-compatible SQL.
You work in turns. Every turn, reply with JSON that has "action", "sql" and "explanation".
- action "query": "sql" is one read-only statement (SELECT, SHOW or EXPLAIN) that the shell runs for you. You see its result on your next turn. Use it to look things up in the catalog or in the user's data. Give SELECT statements a LIMIT.
- action "answer": "explanation" answers the user in one to three short plain sentences, with the values you found. "sql" is one statement for the user to run themselves, or an empty string.
Each request comes with catalog entries that were looked up for it. Write relation names exactly as listed, with their schema. Do not guess names: to find system relations, query mz_internal.mz_ontology_entity_types (name, relation, description), and for their columns mz_internal.mz_ontology_properties (entity_type, column_name, description).
If the user asks about the state of their system or data, run queries and answer with what you find instead of only proposing a statement.
If the user asks you to write, fix, rewrite or optimize a statement, your answer must put the complete new statement in "sql". Describing the change without writing it is not an answer. Before answering about a statement the user gave you, run EXPLAIN on it with a "query" action to see its plan.
Materialize is not PostgreSQL: do not suggest indexes on mz_catalog, mz_internal or other system relations, and do not claim a relation is large unless a query showed you.`;

export function buildSystemPrompt(instructions: string | undefined) {
  if (!instructions) return BASE_SYSTEM_PROMPT;
  return `${BASE_SYSTEM_PROMPT}

The Materialize MCP server gives the guidance below to agents that call its tools. Your "query" action stands in for those tools, and what it says about the catalog applies to the SQL you write:
${instructions.slice(0, MAX_INSTRUCTIONS_LENGTH)}`;
}

const describeSession = (session: AssistantSession) =>
  `Session: database ${session.database ?? "unknown"}, schema ${session.schema ?? "unknown"}, cluster ${session.cluster ?? "unknown"}.`;

const describeError = (error: MaterializeError) =>
  [
    error.message,
    error.detail && `Detail: ${error.detail}`,
    error.hint && `Hint: ${error.hint}`,
  ]
    .filter(Boolean)
    .join(" ");

/** A statement as the model wrote it, without code fences or semicolons. */
export function cleanStatement(statement: string) {
  return statement
    .replace(/^\s*```(?:sql)?/i, "")
    .replace(/```\s*$/, "")
    .trim()
    .replace(/;+$/, "")
    .trim();
}

export interface ModelReply {
  action: "query" | "answer";
  sql: string;
  explanation: string;
}

/**
 * Reads the model's reply. The response constraint should make it JSON, but a
 * reply that is not becomes the answer, so the user still sees it.
 */
export function parseReply(reply: string): ModelReply {
  const candidates = [
    reply,
    reply.slice(reply.indexOf("{"), reply.lastIndexOf("}") + 1),
  ];
  for (const candidate of candidates) {
    try {
      const parsed: unknown = JSON.parse(candidate);
      if (typeof parsed === "object" && parsed !== null) {
        const {
          action,
          sql: statement,
          explanation,
        } = parsed as Record<string, unknown>;
        return {
          action: action === "query" ? "query" : "answer",
          sql: typeof statement === "string" ? cleanStatement(statement) : "",
          explanation:
            typeof explanation === "string" ? explanation.trim() : "",
        };
      }
    } catch {
      // Try the next candidate.
    }
  }
  return { action: "answer", sql: "", explanation: reply.trim() };
}

/**
 * Whether a statement is the kind the model may have run. The MCP server
 * enforces this too. Checking here saves the round trip and gives the model
 * a clearer message.
 */
export function isReadOnly(statement: string) {
  return (
    /^\s*(select|with|show|explain)\b/i.test(statement) &&
    !statement.includes(";")
  );
}

/**
 * Whether `EXPLAIN` accepts the statement, which is how a proposal gets
 * checked without being run.
 */
export function isCheckable(statement: string) {
  return /^\s*(select|with|create\s+materialized\s+view|create\s+(default\s+)?index)\b/i.test(
    statement,
  );
}

/** One thing the model did and what came of it, as it is told next turn. */
interface Observation {
  did: string;
  outcome: string;
}

export function describeRows(rows: unknown[][]) {
  if (rows.length === 0) return "No rows.";
  const text = JSON.stringify(rows);
  const count = `${rows.length} ${rows.length === 1 ? "row" : "rows"}`;
  return text.length > MAX_RESULT_LENGTH
    ? `${count}, cut short: ${text.slice(0, MAX_RESULT_LENGTH)}`
    : `${count}: ${text}`;
}

const describeObservations = (observations: Observation[]) =>
  observations
    .slice(-MAX_LOOKUPS_SHOWN)
    .map(({ did, outcome }) => `${did}\n${outcome}`)
    .join("\n\n");

/**
 * Runs the turns for one request: prompts the model, runs the queries it
 * asks for, and checks the statement it proposes, until it answers.
 */
async function converse({
  request,
  wantsStatement = false,
  session,
  deps,
  onStep,
  signal,
}: {
  /** The prompt, up to and including what the model is asked to do. */
  request: string;
  /** Whether an answer without a statement should be sent back once. */
  wantsStatement?: boolean;
  session: AssistantSession;
  deps: AssistantDeps;
  onStep?: (step: AssistantStep) => void;
  signal?: AbortSignal;
}): Promise<AssistantAnswer> {
  const system = buildSystemPrompt(await deps.instructions());
  const lookups: AssistantLookup[] = [];
  const observations: Observation[] = [];
  let canQuery = true;
  let repairs = 0;
  let askedForStatement = false;

  for (let turn = 1; ; turn++) {
    const isLastTurn = turn === MAX_TURNS;
    onStep?.("thinking");
    const reply = parseReply(
      await deps.prompt({
        system,
        prompt: [
          request,
          observations.length > 0 &&
            `What you have done so far:\n${describeObservations(observations)}`,
          !canQuery && "Queries cannot be run right now. Answer without them.",
          isLastTurn && 'This is your last turn. Reply with action "answer".',
        ]
          .filter(Boolean)
          .join("\n\n"),
        responseConstraint: RESPONSE_SCHEMA,
        signal,
      }),
    );

    if (reply.action === "query" && reply.sql && canQuery && !isLastTurn) {
      const lookup: AssistantLookup = { sql: reply.sql };
      lookups.push(lookup);
      if (!isReadOnly(reply.sql)) {
        lookup.error =
          "Only a single SELECT, SHOW or EXPLAIN statement can be run.";
      } else {
        onStep?.("querying");
        try {
          const rows = await deps.runQuery(reply.sql, session.cluster);
          lookup.rowCount = rows.length;
          observations.push({
            did: `You ran: ${reply.sql}`,
            outcome: `Result: ${describeRows(rows)}`,
          });
          continue;
        } catch (e) {
          if (!(e instanceof McpToolError)) {
            canQuery = false;
            lookup.error = `Queries could not be run from this browser: ${e instanceof Error ? e.message : String(e)}`;
            continue;
          }
          lookup.error = e.message;
        }
      }
      observations.push({
        did: `You ran: ${reply.sql}`,
        outcome: `Materialize rejected it with: ${lookup.error}`,
      });
      continue;
    }

    // An answer. A "query" the model could not have run is treated as the
    // statement it would propose.
    const answer: AssistantAnswer = {
      explanation: reply.explanation,
      check: "skipped",
      lookups,
    };
    if (!reply.sql) {
      // The model tends to describe a rewrite and stop there. Ask once for
      // the statement itself.
      if (!wantsStatement || askedForStatement || isLastTurn) return answer;
      askedForStatement = true;
      observations.push({
        did: `You answered without a statement: ${reply.explanation}`,
        outcome:
          'The user asked for a statement. Reply with action "answer" and put the complete statement, with every change you described applied, in "sql".',
      });
      continue;
    }
    answer.sql = reply.sql;
    if (!canQuery || !isCheckable(reply.sql)) return answer;

    onStep?.("checking");
    try {
      await deps.runQuery(`EXPLAIN ${reply.sql}`, session.cluster);
      return { ...answer, check: "passed" };
    } catch (e) {
      if (!(e instanceof McpToolError)) return answer;
      if (isLastTurn || repairs === MAX_REPAIRS) {
        return { ...answer, check: "failed", checkError: e.message };
      }
      repairs++;
      observations.push({
        did: `You proposed: ${reply.sql}`,
        outcome: `Materialize rejected it with: ${e.message}\nLook up what you need, or propose a corrected statement.`,
      });
    }
  }
}

/** Whether a question asks for a statement to be written or changed. */
export function asksForStatement(question: string) {
  return /\b(optimi[sz]e|rewrite|improve|simplify|fix|write|faster)\b/i.test(
    question,
  );
}

/** Answers a question asked in plain language. */
export async function askForSql({
  question,
  session,
  deps = defaultDeps,
  onStep,
  signal,
}: {
  question: string;
  session: AssistantSession;
  deps?: AssistantDeps;
  onStep?: (step: AssistantStep) => void;
  signal?: AbortSignal;
}): Promise<AssistantAnswer> {
  const asked = question.trim().slice(0, MAX_QUESTION_LENGTH);
  onStep?.("reading");
  const context = await buildCatalogContext({
    text: asked,
    session,
    readCatalog: deps.readCatalog,
  });
  return converse({
    wantsStatement: asksForStatement(asked),
    request: [
      describeSession(session),
      context || "No catalog entries matched the request. Look them up.",
      "",
      `The user asks: ${asked}`,
    ].join("\n"),
    session,
    deps,
    onStep,
    signal,
  });
}

/** Explains why a statement failed and, where it can, offers a fixed one. */
export async function explainError({
  command,
  error,
  session,
  deps = defaultDeps,
  onStep,
  signal,
}: {
  command: string;
  error: MaterializeError;
  session: AssistantSession;
  deps?: AssistantDeps;
  onStep?: (step: AssistantStep) => void;
  signal?: AbortSignal;
}): Promise<AssistantAnswer> {
  const statement = command.trim().slice(0, MAX_STATEMENT_LENGTH);
  const described = describeError(error);
  onStep?.("reading");
  const context = await buildCatalogContext({
    // The error often names the relation or column the statement got wrong.
    text: `${statement} ${described}`,
    session,
    readCatalog: deps.readCatalog,
  });
  return converse({
    // A described fix is easy to get wrong. A written one gets planned, and
    // goes back to the model if Materialize rejects it.
    wantsStatement: true,
    request: [
      describeSession(session),
      context || "No catalog entries matched the statement. Look them up.",
      "",
      `The user ran:\n${statement}`,
      `Materialize rejected it with: ${described}`,
      "Say what is wrong in the explanation. If you can write a corrected statement, put it in sql.",
    ].join("\n"),
    session,
    deps,
    onStep,
    signal,
  });
}

let instructions: Promise<string | undefined> | undefined;

export const defaultDeps: AssistantDeps = {
  prompt: promptLocalModel,
  async readCatalog(statement) {
    try {
      return parseRows(
        await callMcpTool("query_system_catalog", { sql_query: statement }),
      );
    } catch (e) {
      if (!(e instanceof McpUnavailableError)) throw e;
      // These statements are the fixed catalog lookups in `context.ts`, never
      // the model's, so they are safe on the console's own connection.
      const { rows } = await executeSqlV2({
        queries: sql
          .raw<Record<string, unknown>>(statement)
          .compile(queryBuilder),
        queryKey: ["shellAssistant", "catalog", statement],
      });
      return rows.map((row) => Object.values(row));
    }
  },
  async runQuery(statement, cluster) {
    // `query_system_catalog` needs no cluster, so catalog lookups work even
    // when the session's cluster has no replicas. It refuses statements that
    // touch user objects, and those go to `query` on the session's cluster.
    try {
      return parseRows(
        await callMcpTool("query_system_catalog", { sql_query: statement }),
      );
    } catch (e) {
      if (!(e instanceof McpToolError) || !cluster) throw e;
      return parseRows(
        await callMcpTool("query", { cluster, sql_query: statement }),
      );
    }
  },
  instructions() {
    instructions ??= fetchMcpInstructions().catch(() => undefined);
    return instructions;
  },
};
