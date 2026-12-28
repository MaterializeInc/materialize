// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { explainOnCatalogServer } from "~/test/sql/materializeSqlClient";

import { buildNonRunningSourcesQuery } from "./nonRunningSources";

describe("buildNonRunningSourcesQuery plan", () => {
  it("reads upstream dependencies by key, with no cross join, for 400 ids", async () => {
    const query = buildNonRunningSourcesQuery({
      objectIds: Array.from({ length: 400 }, (_, i) => `u${i + 1}`),
    });

    const plan = await explainOnCatalogServer(query.compile());
    expect(plan).toContain(
      "mz_internal.mz_object_transitive_dependencies_ind (differential join)",
    );
    expect(plan).not.toContain("Cross Join");
  });
});
