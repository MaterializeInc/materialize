# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Expose Materialize data products as views in an Aurora PostgreSQL gateway.

Lists the data products (indexed views and materialized views) in one
Materialize schema that the gateway's Materialize login can read. In the
gateway database, it imports them as foreign tables into the private schema
mz_fdw, puts one plain view per data product in the schema context, copies
the Materialize comments onto the views and their columns, and grants the
read-only login SELECT on the views. The whole rebuild runs in one
transaction, so readers never see a half-synced schema.

Rerun it whenever the data products change.

Usage:
  export MZ_URL=postgres://<user>:<password>@<host>:6875/<db>?sslmode=require
  export GATEWAY_URL=postgres://<owner>:<password>@<aurora>:5432/gateway
  python sync_gateway.py --schema core.public --reader context_reader
"""

import argparse
import os
import sys

import psycopg
from psycopg import sql

p = argparse.ArgumentParser()
p.add_argument(
    "--schema",
    required=True,
    help="Materialize database.schema to expose, e.g. core.public. The "
    "database must match the dbname of the gateway's foreign server.",
)
p.add_argument(
    "--reader",
    default="context_reader",
    help="Gateway login that AWS Context reads as",
)
p.add_argument("--server", default="materialize", help="Gateway foreign server name")
args = p.parse_args()
database, schema = args.schema.split(".")

with psycopg.connect(os.environ["MZ_URL"], autocommit=True) as mz:
    rows = mz.execute(
        "SELECT object_name, description, schema"
        " FROM mz_internal.mz_mcp_data_product_details"
        " WHERE object_name LIKE %s",
        (f'"{database}"."{schema}".%',),
    ).fetchall()

# A view indexed on several clusters appears once per cluster.
products = {}
for object_name, description, json_schema in rows:
    name = object_name.split('"."')[-1].rstrip('"')
    products.setdefault(name, (description, json_schema["properties"]))
if not products:
    sys.exit(f"no data products in {args.schema} that this login can read")

with psycopg.connect(os.environ["GATEWAY_URL"]) as gw, gw.transaction():
    gw.execute("DROP SCHEMA IF EXISTS context CASCADE")
    gw.execute("DROP SCHEMA IF EXISTS mz_fdw CASCADE")
    gw.execute("CREATE SCHEMA mz_fdw")
    gw.execute("CREATE SCHEMA context")
    gw.execute(
        sql.SQL(
            "IMPORT FOREIGN SCHEMA {} LIMIT TO ({}) FROM SERVER {} INTO mz_fdw"
        ).format(
            sql.Identifier(schema),
            sql.SQL(", ").join(map(sql.Identifier, sorted(products))),
            sql.Identifier(args.server),
        )
    )
    for name, (description, columns) in sorted(products.items()):
        view = sql.Identifier("context", name)
        gw.execute(
            sql.SQL("CREATE VIEW {} AS SELECT * FROM {}").format(
                view, sql.Identifier("mz_fdw", name)
            )
        )
        if description:
            gw.execute(
                sql.SQL("COMMENT ON VIEW {} IS {}").format(
                    view, sql.Literal(description)
                )
            )
        for column, spec in columns.items():
            if spec.get("description"):
                gw.execute(
                    sql.SQL("COMMENT ON COLUMN {} IS {}").format(
                        sql.Identifier("context", name, column),
                        sql.Literal(spec["description"]),
                    )
                )
        print(f"  context.{name}: {len(columns)} columns")
    reader = sql.Identifier(args.reader)
    gw.execute(sql.SQL("GRANT USAGE ON SCHEMA context TO {}").format(reader))
    gw.execute(
        sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA context TO {}").format(reader)
    )
print(f"{len(products)} views synced")
