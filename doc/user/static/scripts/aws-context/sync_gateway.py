# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Expose Materialize views in an Aurora PostgreSQL gateway.

Lists the indexed views and materialized views in one Materialize schema that
the gateway's Materialize login can read. In the gateway database, it imports
them as foreign tables into the private schema mz_fdw, puts one plain view
per Materialize view in the schema context, copies
the Materialize comments onto the views and their columns, and grants the
read-only login SELECT on the views. The whole rebuild runs in one
transaction, so readers never see a half-synced schema.

Rerun it whenever the Materialize views change.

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
    # Unindexed views are left out: every read of one recomputes it.
    rows = mz.execute(
        """
        SELECT o.name, oc.comment, c.name, cc.comment
        FROM mz_catalog.mz_objects o
        JOIN mz_catalog.mz_schemas s ON s.id = o.schema_id
        JOIN mz_catalog.mz_databases d ON d.id = s.database_id
        JOIN mz_catalog.mz_columns c ON c.id = o.id
        LEFT JOIN mz_internal.mz_comments oc
          ON oc.id = o.id AND oc.object_sub_id IS NULL
        LEFT JOIN mz_internal.mz_comments cc
          ON cc.id = o.id AND cc.object_sub_id = c.position
        WHERE d.name = %s AND s.name = %s
          AND (o.type = 'materialized-view' OR (o.type = 'view' AND EXISTS (
            SELECT 1 FROM mz_catalog.mz_indexes i WHERE i.on_id = o.id)))
          AND has_table_privilege(o.oid, 'SELECT')
        ORDER BY o.name, c.position
        """,
        (database, schema),
    ).fetchall()

views = {}
for name, description, column, column_comment in rows:
    views.setdefault(name, (description, {}))[1][column] = column_comment
if not views:
    sys.exit(f"no indexed or materialized views in {args.schema} to read")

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
            sql.SQL(", ").join(map(sql.Identifier, sorted(views))),
            sql.Identifier(args.server),
        )
    )
    for name, (description, columns) in sorted(views.items()):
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
        for column, comment in columns.items():
            if comment:
                gw.execute(
                    sql.SQL("COMMENT ON COLUMN {} IS {}").format(
                        sql.Identifier("context", name, column),
                        sql.Literal(comment),
                    )
                )
        print(f"  context.{name}: {len(columns)} columns")
    reader = sql.Identifier(args.reader)
    gw.execute(sql.SQL("GRANT USAGE ON SCHEMA context TO {}").format(reader))
    gw.execute(
        sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA context TO {}").format(reader)
    )
print(f"{len(views)} views synced")
