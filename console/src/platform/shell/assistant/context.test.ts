// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

import {
  buildCatalogContext,
  CatalogObject,
  keywords,
  qualifiedName,
  rankObjects,
  rankSystemEntities,
  SYSTEM_ENTITIES_QUERY,
  USER_OBJECTS_QUERY,
} from "./context";

const object = (
  id: string,
  name: string,
  schema = "public",
): CatalogObject => ({
  id,
  database: "materialize",
  schema,
  name,
  type: "table",
});

describe("keywords", () => {
  it("splits identifiers and drops plurals and filler words", () => {
    expect([...keywords("How many mz_cluster_replicas are there?")]).toEqual([
      "cluster",
      "replica",
      "there",
    ]);
  });
});

describe("rankObjects", () => {
  const objects = [
    object("u1", "customers"),
    object("u2", "orders"),
    object("u3", "order_items"),
    object("u4", "events", "analytics"),
  ];

  it("puts the objects a question names first", () => {
    expect(
      rankObjects("total order items per customer", objects, {}).map(
        (o) => o.name,
      ),
    ).toEqual(["order_items", "customers", "orders"]);
  });

  it("falls back to the session's schema when nothing matches", () => {
    expect(
      rankObjects("what is in here", objects, {
        database: "materialize",
        schema: "analytics",
      }).map((o) => o.name),
    ).toEqual(["events"]);
  });
});

describe("rankSystemEntities", () => {
  it("only returns entities the text mentions", () => {
    const entities = [
      {
        name: "cluster",
        relation: "mz_catalog.mz_clusters",
        description: "A pool of compute.",
      },
      {
        name: "source_status",
        relation: "mz_internal.mz_source_statuses",
        description: "Whether each source is running.",
      },
    ];
    expect(
      rankSystemEntities("which sources are not running", entities).map(
        (e) => e.name,
      ),
    ).toEqual(["source_status"]);
  });
});

describe("qualifiedName", () => {
  it("quotes only the parts that need it", () => {
    expect(qualifiedName(object("u1", "Order Items"))).toEqual(
      'materialize.public."Order Items"',
    );
  });
});

describe("buildCatalogContext", () => {
  it("describes the matching relations with their columns", async () => {
    const readCatalog = vi.fn(async (sql: string) => {
      if (sql === USER_OBJECTS_QUERY) {
        return [
          ["u1", "materialize", "public", "orders", "table"],
          ["u2", "materialize", "public", "customers", "table"],
        ];
      }
      if (sql === SYSTEM_ENTITIES_QUERY) {
        return [["cluster", "mz_catalog.mz_clusters", "A pool of compute."]];
      }
      if (sql.includes("mz_columns")) {
        expect(sql).toContain("IN ('u1')");
        return [
          ["u1", "id", "integer"],
          ["u1", "placed at", "timestamp with time zone"],
        ];
      }
      throw new Error(`unexpected query: ${sql}`);
    });
    expect(
      await buildCatalogContext({
        text: "orders placed today",
        session: {},
        readCatalog,
      }),
    ).toEqual(
      [
        "The user's relations and their columns:",
        '- materialize.public.orders (table): id integer, "placed at" timestamp with time zone',
      ].join("\n"),
    );
  });

  it("still describes user objects when the ontology cannot be read", async () => {
    const readCatalog = async (sql: string) => {
      if (sql === USER_OBJECTS_QUERY) {
        return [["u1", "materialize", "public", "orders", "table"]];
      }
      if (sql === SYSTEM_ENTITIES_QUERY)
        throw new Error("unknown catalog item");
      return [["u1", "id", "integer"]];
    };
    expect(
      await buildCatalogContext({ text: "orders", session: {}, readCatalog }),
    ).toContain("materialize.public.orders (table): id integer");
  });
});

describe("catalog terms", () => {
  it("finds lag relations for a question about freshness", () => {
    const entities = [
      {
        name: "wallclock_global_lag",
        relation: "mz_internal.mz_wallclock_global_lag",
        description: "Current wallclock lag aggregated across replicas",
      },
      {
        name: "cluster",
        relation: "mz_catalog.mz_clusters",
        description: "A pool of compute.",
      },
    ];
    expect(
      rankSystemEntities("what is my freshness?", entities).map((e) => e.name),
    ).toEqual(["wallclock_global_lag"]);
  });
});
