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
 * The Shell's assistant: turns a question into a SQL statement, or explains
 * why a statement failed, with the model built into the browser.
 *
 * The model is small and cannot call tools, so the loop an MCP agent would
 * run is driven from here. The Shell looks up the catalog, the model writes
 * one statement, the Shell has Materialize plan it, and a rejected statement
 * goes back to the model with the error. Nothing the model writes is run for
 * the user: the statement is offered for the prompt, and the planning check
 * goes through an MCP tool that only accepts read-only statements.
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

/** How many times a rejected statement goes back to the model. */
export const MAX_REPAIRS = 2;
/** The longest question passed to the model. */
export const MAX_QUESTION_LENGTH = 400;
/** The longest failed statement passed to the model. */
const MAX_STATEMENT_LENGTH = 2000;
/** The most of the server's instructions that go into the system prompt. */
const MAX_INSTRUCTIONS_LENGTH = 3000;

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
  readCatalog: CatalogReader;
  /**
   * Has Materialize plan a statement without running it. Resolves to the
   * error if it was rejected, and to undefined if it plans. Throws when the
   * check itself could not be made.
   */
  check(
    statement: string,
    cluster: string | undefined,
  ): Promise<string | undefined>;
  /** The MCP server's guidance for agents, if it could be read. */
  instructions(): Promise<string | undefined>;
}

export type AssistantStep = "reading" | "writing" | "checking" | "repairing";

export interface AssistantAnswer {
  explanation: string;
  /** One statement, without a trailing semicolon. */
  sql?: string;
  /**
   * Whether Materialize planned `sql`. `skipped` when there was no way to
   * ask: the statement is not one that can be planned on its own, or the MCP
   * endpoint is out of reach.
   */
  check: "passed" | "failed" | "skipped";
  /** What Materialize said about `sql`, when the check failed. */
  checkError?: string;
}

const RESPONSE_SCHEMA = {
  type: "object",
  properties: {
    sql: { type: "string" },
    explanation: { type: "string" },
  },
  required: ["sql", "explanation"],
  additionalProperties: false,
};

const BASE_SYSTEM_PROMPT = `You help a user of the Materialize SQL shell. Materialize speaks PostgreSQL-compatible SQL.
You cannot run statements or look anything up. Each request comes with the catalog entries that were looked up for it. Use only the relations and columns listed there, and write relation names exactly as listed, with their database and schema. If they are not enough for the request, say so in the explanation and leave sql empty.
Reply with JSON. "sql" is a single SQL statement, or an empty string. "explanation" is one to three short plain sentences for the user.`;

export function buildSystemPrompt(instructions: string | undefined) {
  if (!instructions) return BASE_SYSTEM_PROMPT;
  return `${BASE_SYSTEM_PROMPT}

The Materialize MCP server gives the guidance below to agents that can call its tools. You cannot call tools, but what it says about the catalog applies to the SQL you write:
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

const repairSection = (statement: string, error: string) =>
  `Your previous statement was:\n${statement}\nMaterialize rejected it with: ${error}\nWrite a corrected statement.`;

/** A statement as the model wrote it, without code fences or semicolons. */
export function cleanStatement(statement: string) {
  return statement
    .replace(/^\s*```(?:sql)?/i, "")
    .replace(/```\s*$/, "")
    .trim()
    .replace(/;+$/, "")
    .trim();
}

/**
 * Reads the model's reply. The response constraint should make it JSON, but a
 * reply that is not becomes the explanation, so the user still sees it.
 */
export function parseReply(reply: string): {
  sql: string;
  explanation: string;
} {
  const candidates = [
    reply,
    reply.slice(reply.indexOf("{"), reply.lastIndexOf("}") + 1),
  ];
  for (const candidate of candidates) {
    try {
      const parsed: unknown = JSON.parse(candidate);
      if (typeof parsed === "object" && parsed !== null) {
        const { sql: statement, explanation } = parsed as Record<
          string,
          unknown
        >;
        return {
          sql: typeof statement === "string" ? cleanStatement(statement) : "",
          explanation:
            typeof explanation === "string" ? explanation.trim() : "",
        };
      }
    } catch {
      // Try the next candidate.
    }
  }
  return { sql: "", explanation: reply.trim() };
}

/**
 * Whether `EXPLAIN` accepts the statement, which is how it gets checked
 * without being run.
 */
export function isCheckable(statement: string) {
  return /^\s*(select|with|create\s+materialized\s+view|create\s+(default\s+)?index)\b/i.test(
    statement,
  );
}

async function checkStatement(
  statement: string,
  session: AssistantSession,
  deps: AssistantDeps,
): Promise<Pick<AssistantAnswer, "check" | "checkError">> {
  if (!isCheckable(statement)) return { check: "skipped" };
  try {
    const error = await deps.check(statement, session.cluster);
    return error === undefined
      ? { check: "passed" }
      : { check: "failed", checkError: error };
  } catch {
    return { check: "skipped" };
  }
}

/**
 * Prompts the model, then checks what it wrote and sends a rejected statement
 * back with the error, up to {@link MAX_REPAIRS} times.
 */
async function writeAndCheck({
  request,
  session,
  deps,
  onStep,
  signal,
}: {
  /** The prompt, up to and including what the model is asked to do. */
  request: string;
  session: AssistantSession;
  deps: AssistantDeps;
  onStep?: (step: AssistantStep) => void;
  signal?: AbortSignal;
}): Promise<AssistantAnswer> {
  const system = buildSystemPrompt(await deps.instructions());
  let prompt = request;
  for (let attempt = 0; ; attempt++) {
    onStep?.(attempt === 0 ? "writing" : "repairing");
    const { sql: statement, explanation } = parseReply(
      await deps.prompt({
        system,
        prompt,
        responseConstraint: RESPONSE_SCHEMA,
        signal,
      }),
    );
    if (!statement) return { explanation, check: "skipped" };
    onStep?.("checking");
    const checked = await checkStatement(statement, session, deps);
    if (checked.check !== "failed" || attempt === MAX_REPAIRS) {
      return { explanation, sql: statement, ...checked };
    }
    prompt = `${request}\n\n${repairSection(statement, checked.checkError ?? "")}`;
  }
}

/** Writes a SQL statement for a question asked in plain language. */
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
  return writeAndCheck({
    request: [
      describeSession(session),
      context || "No relations in the catalog match the request.",
      "",
      `Write one SQL statement for this request: ${asked}`,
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
  return writeAndCheck({
    request: [
      describeSession(session),
      context || "No relations in the catalog match the statement.",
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
  async check(statement, cluster) {
    // NOTE: the model's statement only ever goes to the MCP `query` tool,
    // which rejects anything but a single read-only statement. There is no
    // fallback to the console's SQL connection, which would run whatever
    // followed a semicolon.
    try {
      await callMcpTool("query", {
        cluster: cluster ?? "quickstart",
        sql_query: `EXPLAIN ${statement}`,
      });
      return undefined;
    } catch (e) {
      if (e instanceof McpToolError) return e.message;
      throw e;
    }
  },
  instructions() {
    instructions ??= fetchMcpInstructions().catch(() => undefined);
    return instructions;
  },
};
