// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  executeSqlHttp,
  getMaterializeClient,
  QUICKSTART_CLUSTER,
} from "~/test/sql/materializeSqlClient";
import { testdrive } from "~/test/sql/mzcompose";
import { waitFor } from "~/test/sql/waitFor";

import { buildArrangmentMemoryUsageQuery } from "./arrangementMemory";

describe("buildArrangmentMemoryUsageQuery", () => {
  it("returns one row for each of 400 ids that names an arrangement", async () => {
    await testdrive(`
      > CREATE TABLE materialize.public.t (a int);
      > CREATE INDEX t_idx IN CLUSTER quickstart ON materialize.public.t (a);
    `);
    const client = await getMaterializeClient();
    const {
      rows: [index],
    } = await client.query("SELECT id FROM mz_indexes WHERE name = 't_idx'");
    const query = buildArrangmentMemoryUsageQuery({
      arrangmentIds: [
        index.id,
        // Repeated and unknown ids add no rows.
        index.id,
        ...Array.from({ length: 400 }, (_, i) => `u${1_000_000 + i}`),
      ],
      replicaHeapLimit: 1024,
    }).compile();

    // Introspection sources report a new dataflow a moment after it is created.
    await waitFor(async () => {
      const { rows } = await executeSqlHttp(query, {
        sessionVariables: {
          cluster: QUICKSTART_CLUSTER,
          cluster_replica: "r1",
        },
      });
      expect(rows.map(({ id }) => id)).toEqual([index.id]);
    });
  });
});
