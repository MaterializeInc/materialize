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
 * A minimal client for the environment's developer MCP endpoint. The Shell's
 * assistant uses it the way a connected agent would: it reads the server's
 * instructions, looks things up in the system catalog, and runs read-only
 * statements.
 */

import { apiClient } from "~/api/apiClient";
import { getStore } from "~/jotai";
import { currentEnvironmentState } from "~/store/environments";
import { assert } from "~/util";

export const DEVELOPER_MCP_PATH = "/api/mcp/developer";

const MCP_PROTOCOL_VERSION = "2025-11-25";
const REQUEST_TIMEOUT_MS = 15_000;

/** The endpoint could not be reached, or refused the request outright. */
export class McpUnavailableError extends Error {}

/** The endpoint ran the tool and the tool failed, for example a SQL error. */
export class McpToolError extends Error {}

async function rpc(method: string, params: object): Promise<unknown> {
  let body;
  try {
    const environment = await getStore().get(currentEnvironmentState);
    assert(environment && environment.state === "enabled");
    const response = await apiClient.mzApiFetch(
      `${apiClient.mzHttpUrlScheme}://${environment.httpAddress}${DEVELOPER_MCP_PATH}`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      },
    );
    assert(
      response.ok,
      `the MCP endpoint at ${DEVELOPER_MCP_PATH} answered ${response.status}`,
    );
    body = await response.json();
  } catch (e) {
    // A request the browser blocked, for example by CORS, only says
    // "Failed to fetch". Name the endpoint so the cause can be found.
    const reason = e instanceof Error ? e.message : String(e);
    throw new McpUnavailableError(
      reason.includes(DEVELOPER_MCP_PATH)
        ? reason
        : `the request to ${DEVELOPER_MCP_PATH} failed (${reason})`,
    );
  }
  if (body?.error) {
    throw new McpToolError(String(body.error.message ?? "Unknown MCP error"));
  }
  return body?.result;
}

/**
 * Calls a tool and returns the text it answered with. Throws
 * {@link McpToolError} when the tool itself failed, so a caller can tell a
 * rejected statement from an unreachable server.
 */
export async function callMcpTool(
  name: string,
  args: Record<string, unknown>,
): Promise<string> {
  const result = (await rpc("tools/call", { name, arguments: args })) as
    { isError?: boolean; content?: Array<{ text?: string }> } | undefined;
  const text = result?.content?.[0]?.text;
  if (result?.isError) {
    throw new McpToolError(text ?? "The tool failed.");
  }
  if (typeof text !== "string") {
    throw new McpUnavailableError("The MCP endpoint answered without content.");
  }
  return text;
}

/**
 * The guidance the server gives every agent that connects: how the system
 * catalog is laid out and which mistakes to avoid. Read from the server so
 * the Shell's assistant follows the same rules as any other MCP client.
 */
export async function fetchMcpInstructions(): Promise<string | undefined> {
  const result = (await rpc("initialize", {
    protocolVersion: MCP_PROTOCOL_VERSION,
    capabilities: {},
    clientInfo: { name: "materialize-console-shell", version: "0" },
  })) as { instructions?: string } | undefined;
  return result?.instructions;
}

/** Rows from a tool that returns them: one array of values per row. */
export function parseRows(text: string): unknown[][] {
  const rows: unknown = JSON.parse(text);
  assert(Array.isArray(rows));
  return rows;
}
