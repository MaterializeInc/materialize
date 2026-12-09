# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Import a data dictionary and verified queries into an AWS Context agent
context.

Glue discovery brings the gateway's views into AWS Context without their
comments. This script builds a Markdown data dictionary from the gateway's
catalog, with the comments sync_gateway.py copied from Materialize, and
imports it with StartTask. It also imports any verified-query files given.
AWS Context refuses a dictionary for tables it has not discovered yet, so run
it after discovery.

Usage:
  export GATEWAY_URL=postgres://<user>:<password>@<aurora>:5432/gateway
  python import_context_docs.py --agent-context-id ac-... \
    [--verified-queries queries.sql ...]
"""

import argparse
import os
import sys
import time
from pathlib import Path

import boto3
import psycopg

p = argparse.ArgumentParser()
p.add_argument("--agent-context-id", required=True)
p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
p.add_argument(
    "--verified-queries",
    nargs="*",
    default=[],
    type=Path,
    help="SQL files of verified queries, each preceded by a comment that "
    "states the question it answers",
)
args = p.parse_args()

with psycopg.connect(os.environ["GATEWAY_URL"], autocommit=True) as gw:
    database = gw.info.dbname
    rows = gw.execute("""
        SELECT c.relname, obj_description(c.oid, 'pg_class'), a.attname,
               format_type(a.atttypid, a.atttypmod),
               col_description(c.oid, a.attnum)
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_attribute a ON a.attrelid = c.oid
        WHERE n.nspname = 'context' AND c.relkind = 'v'
          AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY c.relname, a.attnum
        """).fetchall()
if not rows:
    sys.exit("no views in the gateway's context schema")

lines = [f"# Data dictionary: {database}.context"]
current = None
for view, view_comment, column, column_type, column_comment in rows:
    if view != current:
        current = view
        lines += [
            "",
            f"## context.{view}",
            "",
            view_comment or "",
            "",
            "| Column | Type | Description |",
            "|---|---|---|",
        ]
    description = (column_comment or "").replace("|", "\\|")
    lines.append(f"| {column} | {column_type} | {description} |")
dictionary = "\n".join(lines) + "\n"

ctx = boto3.client("context", region_name=args.region)


def run(kind, documents):
    task = ctx.start_task(
        agentContextId=args.agent_context_id,
        inputConfiguration={kind: {"documents": documents}},
    )
    while True:
        task = ctx.get_task(agentContextId=args.agent_context_id, taskId=task["id"])
        if task["status"] in ("COMPLETED", "FAILED", "CANCELLED"):
            break
        time.sleep(10)
    print(f"{kind}: {task['status']} {task.get('statusMessage', '')}")
    return task["status"] == "COMPLETED"


ok = run(
    "importDataDictionary",
    [
        {
            "name": "materialize.md",
            "contentType": "MARKDOWN",
            "content": dictionary.encode(),
        }
    ],
)
if args.verified_queries:
    ok &= run(
        "importVerifiedQueries",
        [
            {"name": f.name, "contentType": "SQL", "content": f.read_bytes()}
            for f in args.verified_queries
        ],
    )
sys.exit(0 if ok else 1)
