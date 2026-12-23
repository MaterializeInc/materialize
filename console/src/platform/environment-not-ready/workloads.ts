// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

/**
 * The example a workload shows on the waiting screen. The diagram and the
 * agent prompt both read it, so they always name the same sources and view.
 */
export interface WorkloadExample {
  /** The schema the simulated data goes in. */
  schema: string;
  /** The three live sources, as names in that schema. */
  sources: readonly [string, string, string];
  /** The one view that joins them. */
  view: string;
  heading: string;
  /** What that view answers, as one sentence. */
  summary: string;
  /** The application that reads the view over SUBSCRIBE. */
  liveUi: string;
  /** The agent that reads the view over MCP. */
  agent: string;
  /** An illustrative event at one of the three source positions. */
  change: {
    source: 0 | 1 | 2;
    event: string;
    before: string;
    after: string;
  };
}

export interface Workload {
  key: string;
  name: string;
  /** Left out where the agent asks what is being built instead. */
  example?: WorkloadExample;
}

export const WORKLOADS = [
  {
    key: "travel",
    name: "Travel and logistics",
    // TODO: confirm these names with product. The docs' agent prompt has no
    // travel example to follow.
    example: {
      schema: "travel",
      sources: ["flights", "bookings", "gate_events"],
      view: "flight_status",
      heading: "A live departures board.",
      summary:
        "The departures board stays current as bookings and gate events come in.",
      liveUi: "Departures board",
      agent: "Rebooking agent",
      change: {
        source: 2,
        event: "Gate change",
        before: "Gate B4",
        after: "Gate C7",
      },
    },
  },
  {
    key: "gaming",
    name: "Gaming",
    example: {
      schema: "gaming",
      sources: ["players", "matches", "purchases"],
      view: "player_leaderboard",
      heading: "A live player leaderboard.",
      summary:
        "Rankings and store revenue stay current as players finish matches and make purchases.",
      liveUi: "Live leaderboard",
      agent: "Player support agent",
      change: {
        source: 1,
        event: "Match ended",
        before: "Rank 3",
        after: "Rank 2",
      },
    },
  },
  {
    key: "finance",
    name: "Finance",
    example: {
      schema: "finance",
      sources: ["accounts", "prices", "trades"],
      view: "portfolio_pnl",
      heading: "A live portfolio view.",
      summary:
        "Portfolio gains and losses stay current with every trade and price update.",
      liveUi: "Trading dashboard",
      agent: "Compliance agent",
      change: {
        source: 1,
        event: "New price",
        before: "P&L +2.1%",
        after: "P&L +2.4%",
      },
    },
  },
  {
    key: "commerce",
    name: "E-commerce",
    // TODO: confirm these names with product. The docs' agent prompt has no
    // e-commerce example to follow.
    example: {
      schema: "commerce",
      sources: ["products", "orders", "inventory_events"],
      view: "live_inventory",
      heading: "Live inventory for your store.",
      summary:
        "Stock levels stay current as orders and inventory changes come in.",
      liveUi: "Storefront",
      agent: "Shopping agent",
      change: {
        source: 1,
        event: "New order",
        before: "12 in stock",
        after: "11 in stock",
      },
    },
  },
  {
    key: "manufacturing",
    name: "Manufacturing",
    example: {
      schema: "manufacturing",
      sources: ["machines", "sensor_readings", "work_orders"],
      view: "machine_health",
      heading: "Machine health at a glance.",
      summary:
        "Machine health stays current as new sensor readings and work orders arrive.",
      liveUi: "Line health dashboard",
      agent: "Maintenance agent",
      change: {
        source: 1,
        event: "New reading",
        before: "Normal",
        after: "Warning",
      },
    },
  },
  { key: "other", name: "Something else" },
] as const satisfies readonly Workload[];

export type WorkloadKey = (typeof WORKLOADS)[number]["key"];

export function getWorkload(
  key: WorkloadKey | undefined,
): Workload | undefined {
  return WORKLOADS.find((workload) => workload.key === key);
}
