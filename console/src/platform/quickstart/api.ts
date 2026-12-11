// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { QueryKey } from "@tanstack/react-query";
import { sql } from "kysely";

import { apiClient } from "~/api/apiClient";
import { extractEnvironmentVersion } from "~/api/buildQueryKeySchema";
import { queryBuilder } from "~/api/materialize";
import {
  buildAllowedClusterReplicaSizesQuery,
  DISABLED_REPLICA_SIZES_MIN_VERSION,
} from "~/api/materialize/cluster/availableClusterSizes";
import { executeSqlV2 } from "~/api/materialize/executeSqlV2";
import { semverParseGte } from "~/api/materialize/versioning";
import { getStore } from "~/jotai";
import { currentEnvironmentState } from "~/store/environments";
import { assert } from "~/util";

import {
  BACKGROUND_BOOKINGS,
  FeedEvent,
  LIVE_VIEW_INDEX_NAME,
  LIVE_VIEW_NAME,
  OPTIONS_VIEW_INDEX_NAME,
  OPTIONS_VIEW_NAME,
  QUICKSTART_CLUSTER,
  QUICKSTART_DATABASE,
  QUICKSTART_SCHEMA,
  SEED_BATCH_SIZE,
  STATUS_INDEX_NAME,
} from "./constants";
import {
  addBookingStatement,
  agentSql,
  backgroundFlightStatements,
  backgroundSeedBatches,
  cancelBookingStatement,
  cancelLiveBookingsStatement,
  churnStatements,
  cleanupStatements,
  commentStatement,
  CONNECTION_RISK_COLUMNS,
  connectionRiskCountQuery,
  connectionRiskQuery,
  ConnectionRiskRow,
  ConnectionStatus,
  createClusterStatement,
  createIndexStatements,
  createOptionsViewStatement,
  createSchemaStatement,
  createTableStatements,
  createViewStatement,
  dropTableStatements,
  OptionRow,
  OPTIONS_COLUMNS,
  optionsCommentStatement,
  seedStatements,
  toConnectionRiskRow,
  toOptionRow,
  updateDelayStatement,
  updateSeatsStatement,
} from "./sql";

export interface QuickstartState {
  /** The size of the `quickstart` cluster, if it exists and has a replica. */
  clusterSize: string | undefined;
  /** The smallest size a new cluster can have here. */
  smallestClusterSize: string | undefined;
  hasTables: boolean;
  hasView: boolean;
  hasIndex: boolean;
}

/** Compiles a statement that takes no input from the user. */
const compileStatic = (statement: string) =>
  sql.raw(statement).compile(queryBuilder);

/**
 * Runs statements in order. Materialize runs DDL one statement at a time, so
 * each goes in its own request. Statements that read or write the demo tables
 * need `onDemoCluster`, since the console's own cluster only serves the catalog.
 */
async function runEach(
  statements: string[],
  queryKey: QueryKey,
  { onDemoCluster = false }: { onDemoCluster?: boolean } = {},
) {
  for (const statement of statements) {
    await executeSqlV2({
      queries: compileStatic(statement),
      queryKey,
      sessionVariables: onDemoCluster
        ? { cluster: QUICKSTART_CLUSTER }
        : undefined,
    });
  }
}

/** Reads how much of the demo exists in the current environment. */
export async function fetchQuickstartState({
  queryKey,
  requestOptions,
}: {
  queryKey: QueryKey;
  requestOptions?: RequestInit;
}): Promise<QuickstartState> {
  const objectsQuery = queryBuilder
    .selectFrom("mz_objects as o")
    .innerJoin("mz_schemas as s", "s.id", "o.schema_id")
    .innerJoin("mz_databases as d", "d.id", "s.database_id")
    .where("d.name", "=", QUICKSTART_DATABASE)
    .where("s.name", "=", QUICKSTART_SCHEMA)
    .select(["o.name", "o.type"])
    .compile();
  const clusterQuery = queryBuilder
    .selectFrom("mz_clusters as c")
    .innerJoin("mz_cluster_replicas as r", "r.cluster_id", "c.id")
    .where("c.name", "=", QUICKSTART_CLUSTER)
    .select("r.size")
    .limit(1)
    .compile();
  // The catalog also lists sizes that can't be used: disabled ones, and ones
  // this environment isn't allowed. Environments from before the `disabled`
  // column mark neither, so there a size that costs nothing is left out.
  const environmentVersion = extractEnvironmentVersion(queryKey);
  const hasDisabledColumn =
    environmentVersion !== undefined &&
    semverParseGte(environmentVersion, DISABLED_REPLICA_SIZES_MIN_VERSION);
  const sizesQuery = queryBuilder
    .selectFrom("mz_cluster_replica_sizes")
    .select("size")
    .where("size", "not like", "mz_%")
    .$if(hasDisabledColumn, (qb) => qb.where("disabled", "=", false))
    .$if(!hasDisabledColumn, (qb) => qb.where("credits_per_hour", ">", "0"))
    .orderBy("credits_per_hour")
    .orderBy("size")
    .compile();
  const allowedSizesQuery =
    buildAllowedClusterReplicaSizesQuery().compile(queryBuilder);

  const [objects, cluster, sizes, allowed] = await executeSqlV2({
    queries: [
      objectsQuery,
      clusterQuery,
      sizesQuery,
      allowedSizesQuery,
    ] as const,
    queryKey,
    requestOptions,
  });

  // An empty list allows every size, as on self-managed environments.
  const allowedSizes = (allowed.rows[0]?.allowed_cluster_replica_sizes ?? "")
    .split(",")
    .map((size) => size.replaceAll('"', "").trim())
    .filter((size) => size !== "");
  const smallestClusterSize = sizes.rows.find(
    ({ size }) => allowedSizes.length === 0 || allowedSizes.includes(size),
  )?.size;

  const names = new Set(objects.rows.map((o) => `${o.type}:${o.name}`));
  return {
    clusterSize: cluster.rows[0]?.size ?? undefined,
    smallestClusterSize,
    hasTables: ["schedules", "flight_status", "bookings"].every((table) =>
      names.has(`table:${table}`),
    ),
    hasView: [LIVE_VIEW_NAME, OPTIONS_VIEW_NAME].every((view) =>
      names.has(`view:${view}`),
    ),
    hasIndex: [
      LIVE_VIEW_INDEX_NAME,
      STATUS_INDEX_NAME,
      OPTIONS_VIEW_INDEX_NAME,
    ].every((index) => names.has(`index:${index}`)),
  };
}

export function createCluster({
  size,
  queryKey,
}: {
  size: string;
  queryKey: QueryKey;
}) {
  return runEach([createClusterStatement(size)], queryKey);
}

/** How many of the bookings being loaded are in, for the progress bar. */
export interface SeedProgress {
  loaded: number;
  total: number;
}

/**
 * Creates the three demo tables and fills them: the scenario's named rows
 * first, then the background bookings in batches, reporting after each.
 */
export async function setupSources({
  queryKey,
  onProgress,
}: {
  queryKey: QueryKey;
  onProgress?: (progress: SeedProgress) => void;
}) {
  const total = BACKGROUND_BOOKINGS;
  onProgress?.({ loaded: 0, total });
  await runEach(
    [
      createSchemaStatement(),
      ...dropTableStatements(),
      ...createTableStatements({ forExecution: true }),
    ],
    queryKey,
  );
  try {
    await runEach(
      [...seedStatements(), ...backgroundFlightStatements()],
      queryKey,
      { onDemoCluster: true },
    );
    for (const { statement, loaded } of backgroundSeedBatches(
      SEED_BATCH_SIZE,
    )) {
      await runEach([statement], queryKey, { onDemoCluster: true });
      onProgress?.({ loaded, total });
    }
  } catch (e) {
    // Half-filled tables would look like a finished step. Take them away so
    // the step can be run again.
    await removeDemo({ dropCluster: false, queryKey }).catch(() => undefined);
    throw e;
  }
}

export function createView({ queryKey }: { queryKey: QueryKey }) {
  return runEach(
    [
      createViewStatement({ forExecution: true }),
      commentStatement(),
      createOptionsViewStatement({ forExecution: true }),
      optionsCommentStatement(),
    ],
    queryKey,
  );
}

export function createIndex({ queryKey }: { queryKey: QueryKey }) {
  return runEach(
    createIndexStatements(QUICKSTART_CLUSTER, { forExecution: true }),
    queryKey,
  );
}

export function updateDelay({
  flight,
  minutes,
  queryKey,
}: {
  flight: string;
  minutes: number;
  queryKey: QueryKey;
}) {
  return runEach(
    [updateDelayStatement(flight, minutes, { forExecution: true })],
    queryKey,
    { onDemoCluster: true },
  );
}

/** Plays one change from the live feed into the demo tables. */
export function applyFeedEvent({
  event,
  queryKey,
}: {
  event: FeedEvent;
  queryKey: QueryKey;
}) {
  switch (event.kind) {
    case "delay":
      return updateDelay({ ...event, queryKey });
    case "seats":
      return runEach(
        [updateSeatsStatement(event.flight, event.seatsLeft)],
        queryKey,
        { onDemoCluster: true },
      );
    case "book":
      return runEach([addBookingStatement(event.booking)], queryKey, {
        onDemoCluster: true,
      });
    case "cancel":
      return runEach([cancelBookingStatement(event.traveler)], queryKey, {
        onDemoCluster: true,
      });
  }
}

/** Gets the tables ready for the feed's loop to start from its beginning. */
export function resetFeed({ queryKey }: { queryKey: QueryKey }) {
  return runEach([cancelLiveBookingsStatement()], queryKey, {
    onDemoCluster: true,
  });
}

/** Writes one tick of background traffic: new bookings and seats selling. */
export function applyChurn({
  tick,
  queryKey,
}: {
  tick: number;
  queryKey: QueryKey;
}) {
  return runEach(churnStatements(tick), queryKey, { onDemoCluster: true });
}

/** Drops the demo objects, and the cluster too if the tour created it. */
export async function removeDemo({
  dropCluster,
  queryKey,
}: {
  dropCluster: boolean;
  queryKey: QueryKey;
}) {
  const statements = cleanupStatements({ dropCluster });
  const dropSchema = statements.pop();
  assert(dropSchema);
  await runEach(statements, queryKey);
  try {
    await runEach([dropSchema], queryKey);
  } catch {
    // The schema holds something the quickstart did not create. Leave both.
  }
}

export interface ConnectionRiskResult {
  /** The travelers the tour follows. */
  rows: ConnectionRiskRow[];
  /** How many rows the whole view has. */
  total: number;
  /** Round trip from the browser for the rows alone, in milliseconds. */
  elapsedMs: number;
}

/** Queries the view once, the way a client without a subscription would. */
export async function fetchConnectionRisk({
  queryKey,
}: {
  queryKey: QueryKey;
}): Promise<ConnectionRiskResult> {
  const sessionVariables = { cluster: QUICKSTART_CLUSTER };
  const start = performance.now();
  const watched = await executeSqlV2({
    queries: connectionRiskQuery.compile(queryBuilder),
    queryKey,
    sessionVariables,
  });
  const elapsedMs = performance.now() - start;
  // Counted apart, so that the time above is the time of the lookup.
  const count = await executeSqlV2({
    queries: connectionRiskCountQuery.compile(queryBuilder),
    queryKey,
    sessionVariables,
  });
  return {
    rows: watched.rows.map(toConnectionRiskRow),
    total: Number(count.rows[0]?.n ?? 0),
    elapsedMs,
  };
}

export const AGENT_MCP_PATH = "/api/mcp/agent";

/**
 * Runs a query through the MCP server's `query` tool, the call a connected
 * agent makes. The tool returns each row as an array of values in column order.
 */
async function queryOverMcp(statement: string): Promise<unknown[][]> {
  const environment = await getStore().get(currentEnvironmentState);
  assert(environment && environment.state === "enabled");
  const response = await apiClient.mzApiFetch(
    `${apiClient.mzHttpUrlScheme}://${environment.httpAddress}${AGENT_MCP_PATH}`,
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "tools/call",
        params: {
          name: "query",
          arguments: { cluster: QUICKSTART_CLUSTER, sql_query: statement },
        },
      }),
      signal: AbortSignal.timeout(15_000),
    },
  );
  assert(response.ok, "The MCP server did not accept the request.");
  const body = await response.json();
  const text = body?.result?.content?.[0]?.text;
  assert(
    !body?.error && !body?.result?.isError && typeof text === "string",
    "The MCP server returned an error.",
  );
  const rows: unknown = JSON.parse(text);
  assert(Array.isArray(rows));
  return rows;
}

/** Runs the same query over the console's own SQL connection. */
async function queryOverSql(
  statement: string,
  queryKey: QueryKey,
): Promise<unknown[][]> {
  const { rows } = await executeSqlV2({
    queries: sql.raw<Record<string, unknown>>(statement).compile(queryBuilder),
    queryKey,
    sessionVariables: { cluster: QUICKSTART_CLUSTER },
  });
  return rows.map((row) => Object.values(row));
}

const keyed = <Column extends string>(
  columns: readonly Column[],
  rows: unknown[][],
) =>
  rows.map(
    (values) =>
      Object.fromEntries(
        columns.map((column, i) => [column, values[i]]),
      ) as Record<Column, unknown>,
  );

export type StatusCounts = Record<ConnectionStatus, number>;

export interface AgentRead {
  /** How many travelers have each status, across the whole view. */
  counts: StatusCounts;
  /** Everyone not on track, then anyone else named in the question. */
  rows: ConnectionRiskRow[];
  /** Later flights for the travelers who are not on track. */
  options: OptionRow[];
  /** How the rows were read. */
  via: "mcp" | "sql";
  /** Round trip from the browser for all three reads, in milliseconds. */
  elapsedMs: number;
}

/**
 * Reads what the connection desk needs to answer a question, the way an agent
 * does: three queries through the environment's built-in MCP server. Where
 * the console cannot reach that server directly, it runs the same queries
 * over SQL instead.
 *
 * `names` are the names the question might mention. Only travelers with one
 * of them, or in trouble, come back, never the whole view.
 */
export async function readAsAgent({
  names,
  queryKey,
}: {
  names: string[];
  queryKey: QueryKey;
}): Promise<AgentRead> {
  const read = async (
    via: AgentRead["via"],
    query: (statement: string) => Promise<unknown[][]>,
  ): Promise<AgentRead> => {
    const start = performance.now();
    const [counts, troubled, named, options] = await Promise.all([
      query(agentSql.statusCounts()),
      query(agentSql.troubled()),
      names.length > 0 ? query(agentSql.named(names)) : [],
      query(agentSql.options()),
    ]);
    const rows = keyed(CONNECTION_RISK_COLUMNS, [...troubled, ...named]).map(
      toConnectionRiskRow,
    );
    const byStatus: StatusCounts = {
      "will miss": 0,
      "at risk": 0,
      "on track": 0,
    };
    for (const [status, count] of counts) {
      byStatus[String(status) as ConnectionStatus] = Number(count);
    }
    return {
      counts: byStatus,
      // A traveler both in trouble and named was read twice.
      rows: rows.filter(
        (row, i) => rows.findIndex((r) => r.traveler === row.traveler) === i,
      ),
      options: keyed(OPTIONS_COLUMNS, options).map(toOptionRow),
      via,
      elapsedMs: performance.now() - start,
    };
  };
  try {
    return await read("mcp", queryOverMcp);
  } catch {
    return read("sql", (statement) => queryOverSql(statement, queryKey));
  }
}
