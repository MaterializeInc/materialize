// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { queryBuilder } from "~/api/materialize";
import { executeSqlHttp } from "~/test/sql/materializeSqlClient";
import { testdrive } from "~/test/sql/mzcompose";

import { buildSourceFedTableIdsQuery } from "./sourceFedTables";

describe("buildSourceFedTableIdsQuery", () => {
  it("lists a source-fed table, and not one written with INSERT or by a webhook", async () => {
    await testdrive(`
      > CREATE SOURCE auction FROM LOAD GENERATOR AUCTION;
      > CREATE TABLE bids FROM SOURCE auction (REFERENCE bids);
      > CREATE TABLE notes (body text);
      > CREATE TABLE events FROM WEBHOOK BODY FORMAT TEXT;
    `);

    const { rows: tables } = await executeSqlHttp(
      queryBuilder
        .selectFrom("mz_tables")
        .where("name", "in", ["bids", "notes", "events"])
        .select(["id", "name"])
        .compile(),
    );
    const idOf = (name: string) => tables.find((t) => t.name === name)?.id;

    const { rows } = await executeSqlHttp(
      buildSourceFedTableIdsQuery().compile(),
    );

    expect(rows).toEqual([{ id: idOf("bids") }]);
    // Guards the assertion above against a lookup that found nothing.
    expect(idOf("notes")).toBeDefined();
    expect(idOf("events")).toBeDefined();
  });
});
