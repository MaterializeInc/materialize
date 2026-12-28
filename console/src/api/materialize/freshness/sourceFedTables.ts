// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import { QueryKey } from "@tanstack/react-query";

import { executeSqlV2, queryBuilder } from "~/api/materialize";

/**
 * The IDs of the tables a source feeds.
 *
 * NOTE: kept out of the all-objects subscribe on purpose. Joining `mz_tables`
 * there made `mz_catalog_server` keep an arrangement entry for every object in
 * every open Console tab: 725 KiB to 910 KiB on a 1,343-object catalog, and
 * 5.1 MiB more per tab at 20,000 objects.
 */
export function buildSourceFedTableIdsQuery() {
  return queryBuilder
    .selectFrom("mz_tables")
    .where("source_id", "is not", null)
    .select("id");
}

export async function fetchSourceFedTableIds({
  queryKey,
  requestOptions,
}: {
  queryKey: QueryKey;
  requestOptions?: RequestInit;
}) {
  return executeSqlV2({
    live: true,
    queries: buildSourceFedTableIdsQuery().compile(),
    queryKey,
    requestOptions,
  });
}
