# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""A Claude agent on Amazon Bedrock that finds data in AWS Context and
queries it live in Materialize.

Tools:
  - context_search, context_traverse: AWS Context
    (SearchAgentContext, TraverseAgentContext)
  - materialize_*: every tool of the Materialize agent MCP server,
    proxied as-is

Usage:
  export MZ_MCP_URL=https://<host>/api/mcp/agent
  export MZ_MCP_TOKEN=<base64 of user:app-password>
  python agent.py --agent-context-id ac-... \
    "Which orders are at risk of missing delivery right now?"
"""

import argparse
import json
import os
import time
import urllib.request

import boto3

p = argparse.ArgumentParser()
p.add_argument("--agent-context-id", required=True)
p.add_argument("--region", default=os.environ.get("AWS_REGION", "us-east-1"))
p.add_argument("--model", default="us.anthropic.claude-sonnet-5-5")
p.add_argument("question")
args = p.parse_args()

ctx = boto3.client("context", region_name=args.region)
bedrock = boto3.client("bedrock-runtime", region_name=args.region)


def mz_rpc(method, params=None):
    body = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "method": method,
            "params": params or {},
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
        return json.loads(r.read())


def clip(obj, n=6000):
    s = json.dumps(obj, default=str)
    return s if len(s) <= n else s[:n] + "...(truncated)"


def context_search(query):
    r = ctx.search_agent_context(
        agentContextId=args.agent_context_id,
        query=query,
        searchType="AUTO",
        maxResults=10,
    )
    return clip(r["items"])


def context_traverse(node_id):
    r = ctx.traverse_agent_context(
        agentContextId=args.agent_context_id,
        nodeId=node_id,
        traversalStrategy={"direction": "BOTH", "maxDepth": 1},
        maxResults=50,
    )
    return clip(r.get("items", []))


def tool_spec(name, description, input_schema):
    return {
        "toolSpec": {
            "name": name,
            "description": description,
            "inputSchema": {"json": input_schema},
        }
    }


def string_args(*names):
    return {
        "type": "object",
        "properties": {n: {"type": "string"} for n in names},
        "required": list(names),
    }


LOCAL = {
    "context_search": context_search,
    "context_traverse": context_traverse,
}
tools = [
    tool_spec(
        "context_search",
        "Search the company's AWS Context knowledge graph for data assets "
        "(tables, columns) and business terms.",
        string_args("query"),
    ),
    tool_spec(
        "context_traverse",
        "List the entities related to an AWS Context node, "
        "such as a table's columns.",
        string_args("node_id"),
    ),
]
for t in mz_rpc("tools/list")["result"]["tools"]:
    tools.append(
        tool_spec(
            "materialize_" + t["name"],
            "[Materialize MCP server] " + (t.get("description") or ""),
            t["inputSchema"],
        )
    )


def call(name, tool_input):
    if name in LOCAL:
        return LOCAL[name](**tool_input)
    r = mz_rpc(
        "tools/call",
        {
            "name": name.removeprefix("materialize_"),
            "arguments": tool_input,
        },
    )
    return clip(r.get("result") or r.get("error"))


SYSTEM = (
    "You are a data assistant. Use AWS Context to find the right data "
    "assets for the question, and follow the guidance on the assets you "
    "find about where and how to query them. Compute totals in SQL, not "
    "by hand. Answer concisely and say which data you used and how fresh "
    "it is."
)

messages = [{"role": "user", "content": [{"text": args.question}]}]
for _ in range(20):
    r = bedrock.converse(
        modelId=args.model,
        system=[{"text": SYSTEM}],
        messages=messages,
        toolConfig={"tools": tools},
        inferenceConfig={"maxTokens": 2000},
    )
    msg = r["output"]["message"]
    messages.append(msg)

    results = []
    for block in msg["content"]:
        if block.get("text", "").strip():
            print(block["text"].strip() + "\n")
        if "toolUse" not in block:
            continue
        tu = block["toolUse"]
        print(f"> {tu['name']} {json.dumps(tu['input'])}")
        t0 = time.time()
        try:
            out = call(tu["name"], tu["input"])
        except Exception as e:
            out = f"ERROR: {e}"
        print(f"  ({len(out)} chars, {time.time() - t0:.1f}s)\n")
        results.append(
            {
                "toolResult": {
                    "toolUseId": tu["toolUseId"],
                    "content": [{"text": out}],
                }
            }
        )

    if r["stopReason"] != "tool_use":
        break
    messages.append({"role": "user", "content": results})
else:
    print("Stopped after 20 turns without a final answer.")
