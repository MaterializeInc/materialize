// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { describe, expect, it } from "vitest";

import {
  BACKGROUND_BOOKINGS,
  BOOKINGS,
  FEED_BOOKINGS_PER_TICK,
  FLIGHTS,
  INBOUND_FLIGHTS,
  LIVE_BOOKINGS,
  LIVE_FEED,
  SEED_BATCH_SIZE,
} from "./constants";
import {
  addBookingStatement,
  agentSql,
  backgroundBookingsStatement,
  backgroundFlightStatements,
  backgroundSeedBatches,
  cancelBookingStatement,
  cancelLiveBookingsStatement,
  churnStatements,
  cleanupStatements,
  createClusterStatement,
  createIndexStatements,
  createOptionsViewStatement,
  createTableStatements,
  createViewStatement,
  displayCleanup,
  displaySourceStatements,
  dropTableStatements,
  formatStatements,
  literal,
  seedStatements,
  toConnectionRiskRow,
  updateDelayStatement,
} from "./sql";

describe("literal", () => {
  it("escapes single quotes", () => {
    expect(literal("O'Hare")).toBe("'O''Hare'");
  });
});

describe("statements", () => {
  it("qualifies names and tolerates reruns only when built to execute", () => {
    for (const build of [
      createTableStatements,
      (o: { forExecution: boolean }) => [createViewStatement(o)],
      (o: { forExecution: boolean }) => createIndexStatements("quickstart", o),
      (o: { forExecution: boolean }) => [createOptionsViewStatement(o)],
    ]) {
      for (const statement of build({ forExecution: true })) {
        expect(statement).toContain("IF NOT EXISTS");
        expect(statement).toContain("materialize.console_quickstart.");
      }
      for (const statement of build({ forExecution: false })) {
        expect(statement).not.toContain("IF NOT EXISTS");
        expect(statement).not.toContain("console_quickstart");
      }
    }
  });

  it("qualifies every table the view reads", () => {
    const view = createViewStatement({ forExecution: true });
    expect(view.match(/materialize\.console_quickstart\./g)).toHaveLength(6);
  });

  it("seeds the named rows into each table", () => {
    const statements = seedStatements();
    expect(statements).toHaveLength(3);
    statements.forEach((statement) =>
      expect(statement).toMatch(/^INSERT INTO/),
    );
    const [schedules, , bookings] = statements;
    for (const { flight } of FLIGHTS) expect(schedules).toContain(flight);
    for (const { traveler } of BOOKINGS) expect(bookings).toContain(traveler);
    // Inbound flights have no departure from the hub, and the reverse.
    expect(schedules).toContain("NULL, '2026-01-01 14:05'");
    expect(schedules).toContain("'2026-01-01 15:10', NULL");
  });

  it("starts from empty tables", () => {
    const drops = dropTableStatements();
    expect(drops).toHaveLength(3);
    drops.forEach((statement) =>
      expect(statement).toMatch(
        /^DROP TABLE IF EXISTS materialize\.console_quickstart\.\w+ CASCADE$/,
      ),
    );
  });

  it("loads the background bookings in batches that cover each one once", () => {
    const batches = backgroundSeedBatches(SEED_BATCH_SIZE);
    expect(batches).toHaveLength(BACKGROUND_BOOKINGS / SEED_BATCH_SIZE);
    expect(batches[0].statement).toContain(
      `generate_series(1, ${SEED_BATCH_SIZE})`,
    );
    expect(batches[1].statement).toContain(
      `generate_series(${SEED_BATCH_SIZE + 1}, ${SEED_BATCH_SIZE * 2})`,
    );
    expect(batches.at(-1)?.loaded).toBe(BACKGROUND_BOOKINGS);
  });

  it("keeps background travelers off the flights whose delays change", () => {
    const statement = backgroundBookingsStatement(1, 10);
    for (const flight of INBOUND_FLIGHTS) {
      expect(statement).not.toContain(flight);
    }
    expect(backgroundFlightStatements().join("\n")).not.toMatch(/JFK|MIA|LHR/);
  });

  it("writes the delay as a whole number and quotes the flight", () => {
    expect(updateDelayStatement("AX 230", 60.7, { forExecution: false })).toBe(
      "UPDATE flight_status SET delay_min = 60 WHERE flight = 'AX 230'",
    );
    expect(
      updateDelayStatement("x' OR '1'='1", 5, { forExecution: true }),
    ).toContain("flight = 'x'' OR ''1''=''1'");
  });

  it("terminates each displayed statement", () => {
    expect(formatStatements(["SELECT 1", "SELECT 2"])).toBe(
      "SELECT 1;\nSELECT 2;",
    );
  });
});

describe("cluster and sources", () => {
  it("creates the cluster only if it is missing", () => {
    expect(createClusterStatement("25cc")).toBe(
      "CREATE CLUSTER IF NOT EXISTS quickstart\n  (SIZE = '25cc')",
    );
  });

  it("shows one CREATE SOURCE per system", () => {
    const shown = displaySourceStatements();
    expect(shown.match(/CREATE SOURCE/g)).toHaveLength(3);
    for (const kind of ["POSTGRES", "KAFKA", "WEBHOOK"]) {
      expect(shown).toContain(`FROM ${kind}`);
    }
  });
});

describe("live feed", () => {
  it("cancels every traveler it books, so a loop leaves nothing behind", () => {
    const booked = new Set<string>();
    for (const event of LIVE_FEED) {
      if (event.kind === "book") booked.add(event.booking.traveler);
      if (event.kind === "cancel") {
        expect(booked.delete(event.traveler)).toBe(true);
      }
    }
    expect(booked.size).toBe(0);
  });

  it("books a named traveler with one insert", () => {
    expect(addBookingStatement(LIVE_BOOKINGS[0])).toContain(
      "('Noah Kim', 'Gold', 'AX 230', 'AX 640')",
    );
    expect(cancelBookingStatement("Noah Kim")).toMatch(
      /^DELETE FROM .*bookings WHERE traveler = 'Noah Kim'$/,
    );
  });

  it("adds new bookings after the loaded ones on every tick", () => {
    const [first] = churnStatements(0);
    const [second, seats] = churnStatements(1);
    expect(first).toContain(
      `generate_series(${BACKGROUND_BOOKINGS + 1}, ${BACKGROUND_BOOKINGS + FEED_BOOKINGS_PER_TICK})`,
    );
    expect(second).toContain(
      `generate_series(${BACKGROUND_BOOKINGS + FEED_BOOKINGS_PER_TICK + 1},`,
    );
    // Only the evening flights, which nobody is booked on, sell seats here.
    expect(seats).toContain("LIKE 'AX 3___'");
    expect(backgroundBookingsStatement(1, 10)).not.toContain("3000");
  });
});

describe("what the desk reads", () => {
  it("filters on the columns the view is indexed by", () => {
    const indexed = createIndexStatements("quickstart", {
      forExecution: false,
    });
    expect(indexed).toHaveLength(3);
    expect(indexed[0]).toContain("ON connection_risk (traveler)");
    expect(indexed[1]).toContain("ON connection_risk (status)");
    expect(agentSql.troubled()).toContain(
      "WHERE status IN ('will miss', 'at risk')",
    );
    expect(agentSql.named(["Marcus Lee", "O'Neil X"])).toContain(
      "WHERE traveler IN ('Marcus Lee', 'O''Neil X')",
    );
  });

  it("clears the travelers the feed books before it starts over", () => {
    const statement = cancelLiveBookingsStatement();
    for (const { traveler } of LIVE_BOOKINGS) {
      expect(statement).toContain(`'${traveler}'`);
    }
  });
});

describe("cleanup", () => {
  it("drops the cluster only when the tour created it", () => {
    expect(cleanupStatements({ dropCluster: false }).join("\n")).not.toContain(
      "CLUSTER",
    );
    expect(cleanupStatements({ dropCluster: true })).toContain(
      "DROP CLUSTER IF EXISTS quickstart",
    );
    expect(displayCleanup({ dropCluster: false })).not.toContain("CLUSTER");
    expect(displayCleanup({ dropCluster: true })).toContain("DROP CLUSTER");
  });

  it("drops the schema last and without CASCADE", () => {
    for (const dropCluster of [true, false]) {
      const statements = cleanupStatements({ dropCluster });
      expect(statements.at(-1)).toBe(
        "DROP SCHEMA IF EXISTS materialize.console_quickstart",
      );
      expect(statements.join("\n")).not.toContain("CASCADE");
    }
  });
});

describe("toConnectionRiskRow", () => {
  it("converts the numeric layover, which can arrive as a string", () => {
    expect(
      toConnectionRiskRow({
        traveler: "Marcus Lee",
        tier: "Basic",
        inbound: "AX 230",
        outbound: "AX 512",
        layover_min: "-10",
        status: "will miss",
      }),
    ).toEqual({
      traveler: "Marcus Lee",
      tier: "Basic",
      inbound: "AX 230",
      outbound: "AX 512",
      layoverMin: -10,
      status: "will miss",
    });
  });
});
