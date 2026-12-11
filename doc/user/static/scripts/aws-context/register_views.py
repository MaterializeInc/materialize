# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Register Materialize data products in an AWS Context agent context.

Reads the data products (indexed views and materialized views) from the
Materialize agent MCP server, and writes one table entity per view, plus one
column entity per column, into an AWS Context agent context with
CreateChangeSet. Each table entity says to query it through the Materialize
MCP server.

Run it again after views change: puts overwrite existing entities.

Usage:
  export MZ_MCP_URL=https://<host>/api/mcp/agent
  export MZ_MCP_TOKEN=<base64 of user:app-password>
  python register_views.py \
    --agent-context-id ac-... \
    --glue-database materialize \
    --schema core.public \
    [--approve] [--start-at N]
"""

import argparse
import json
import os
import sys
import time
import urllib.parse
import urllib.request

import boto3

p = argparse.ArgumentParser()
p.add_argument("--agent-context-id", required=True)
p.add_argument(
    "--glue-database",
    required=True,
    help="Glue database the AWS Context connection is scoped to",
)
p.add_argument(
    "--schema",
    required=True,
    help="Materialize database.schema to register, e.g. core.public",
)
p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
p.add_argument(
    "--start-at",
    type=int,
    default=0,
    help="Operation offset to resume from, as printed by an earlier run",
)
p.add_argument(
    "--approve",
    action="store_true",
    help="Approve the change set if a curation policy holds it",
)
args = p.parse_args()

ctx = boto3.client("context", region_name=args.region)
account = boto3.client("sts").get_caller_identity()["Account"]


def mz_tool(name, arguments):
    body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
    ).encode()
    req = urllib.request.Request(
        os.environ["MZ_MCP_URL"],
        data=body,
        headers={
            "Authorization": "Basic " + os.environ["MZ_MCP_TOKEN"],
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        },
    )
    with urllib.request.urlopen(req, timeout=60) as r:
        res = json.loads(r.read())["result"]
    if res.get("isError"):
        sys.exit(f"{name} failed: {res['content'][0]['text']}")
    return json.loads(res["content"][0]["text"])


def S(value):
    return {"stringValue": str(value)}


def put_node(node_id, node_type, **props):
    properties = {"nodeType": S(node_type)}
    properties.update({key: S(value) for key, value in props.items()})
    return {"put": {"entity": {"nodeId": node_id}, "properties": properties}}


def put_edge(src, dst, edge_type):
    return {
        "put": {
            "entity": {"edgeId": {"from": src, "to": dst}},
            "properties": {"edgeType": S(edge_type)},
        }
    }


db, schema = args.schema.split(".")
prefix = f'"{db}"."{schema}".'
# A view indexed on several clusters is listed once per cluster.
rows = mz_tool("get_data_products", {})
products = sorted({row[0] for row in rows if row[0].startswith(prefix)})
if not products:
    sys.exit(
        f"No data products in {args.schema}. Views must be indexed "
        "or be materialized views to be listed."
    )

views = [q[len(prefix) :].strip('"') for q in products]
skill_key = f"materialize-live-query-{db}-{schema}"
# AWS Context stores a skill under contextSkill:<skillId>. Under any other node
# ID, the skill that search returns has no APPLIES_TO edges to traverse.
skill_id = f"contextSkill:{skill_key}"
ops = [
    put_node(
        skill_id,
        "AWS::CONTEXT::SKILL",
        skillId=skill_key,
        name=f"Query {args.schema} live in Materialize",
        whenToUse=(
            f"When a question needs current data from any {args.schema} "
            f"table: {', '.join(views)}."
        ),
        description=(
            f"The {args.schema} tables are live views in Materialize, "
            "current to within seconds. Query them through the Materialize "
            "MCP server (materialize-agent) with their fully qualified name, "
            f"for example SELECT ... FROM {db}.{schema}.{views[0]}. Use the "
            "query tool for joins and aggregates, and compute totals in SQL. "
            "There is no data in S3: don't use ExecuteSql or Athena on these "
            "tables."
        ),
        uri=os.environ["MZ_MCP_URL"],
        verificationStatus="VERIFIED",
    )
]

for quoted, view in zip(products, views):
    details = mz_tool("get_data_product_details", {"name": quoted})
    _, cluster, description, schema_json = details[0][:4]
    fq = f"{db}.{schema}.{view}"
    # The table segment is the fully qualified name, so that views of the
    # same name in different schemas get different node IDs.
    table_path = f"{args.glue_database}/{fq}"
    arn = f"arn:aws:glue:{args.region}:{account}:table/{table_path}"
    enc = urllib.parse.quote(arn, safe="")
    table_id = f"glueTable:{enc}"
    cols = schema_json.get("properties", {})

    ops.append(
        put_node(
            table_id,
            "AWS::CONTEXT::TABLE",
            vendor="GLUE",
            name=fq,
            catalogName=db,
            schemaName=schema,
            tableName=view,
            tableKind="VIEW",
            tableArn=arn,
            databaseName=args.glue_database,
            catalogId=account,
            description=(
                f"{description or ''} Live in Materialize: query {fq} through "
                "the Materialize MCP server"
                # A null cluster means the role lacks USAGE on it. The query
                # tool then runs on the session's default cluster.
                + (f" on cluster {cluster}" if cluster else "")
                + ". See the linked skill."
            ).strip(),
        )
    )
    ops.append(put_edge(skill_id, table_id, "AWS::CONTEXT::APPLIES_TO"))

    for col, spec in cols.items():
        # Node IDs allow only [\w\-.#:@/%~], so the column name is encoded
        # like the table ARN.
        col_id = f"glueColumn:{enc}:{urllib.parse.quote(col, safe='')}"
        ops.append(
            put_node(
                col_id,
                "AWS::CONTEXT::COLUMN",
                vendor="GLUE",
                name=col,
                dataType=spec.get("type", ""),
                description=spec.get("description") or col,
                tableNodeId=table_id,
            )
        )
        ops.append(put_edge(table_id, col_id, "AWS::CONTEXT::HAS_COLUMN"))

    print(f"  {fq}: {len(cols)} columns")

print(f"{len(products)} views, {len(ops)} operations")

for i in range(args.start_at, len(ops), 1000):
    cs = ctx.create_change_set(
        agentContextId=args.agent_context_id,
        operations=ops[i : i + 1000],
    )
    print(f"change set {cs['id']}: {cs['status']}")
    if cs["status"] != "PENDING":
        continue
    if not args.approve:
        if i + 1000 < len(ops):
            sys.exit(
                f"change set {cs['id']} is held for review. Approve it, "
                f"then rerun with --start-at {i + 1000}."
            )
        continue

    for _ in range(10):
        pending = ctx.list_curation_proposals(
            agentContextId=args.agent_context_id,
            status="PENDING_REVIEW",
        )["items"]
        props = [x for x in pending if x["changeSetId"] == cs["id"]]
        if props:
            break
        time.sleep(3)
    else:
        sys.exit(f"no curation proposal found for change set {cs['id']}")

    ctx.accept_curation_proposal(
        agentContextId=args.agent_context_id,
        curationProposalId=props[0]["id"],
        revisionId=props[0]["revisionId"],
    )
    status = ctx.get_change_set(
        agentContextId=args.agent_context_id,
        changeSetId=cs["id"],
    )["status"]
    print(f"approved proposal {props[0]['id']}: change set {status}")
