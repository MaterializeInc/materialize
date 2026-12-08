---
title: "AWS Context"
description: "Let an agent on Amazon Bedrock find Materialize views through AWS Context and query them live through the materialize-agent MCP server."
mermaid: true
aliases:
  - /developer-tools/mcp-server/mcp-agent-aws-context/
menu:
  main:
    parent: "agent-platforms"
    name: "AWS Context"
    weight: 10
---

[AWS Context](https://docs.aws.amazon.com/context/latest/userguide/what-is-service.html)
gives agents a searchable graph of a company's data assets and business terms.
This guide registers your Materialize views in an AWS Context agent context, so
that an agent on [Amazon
Bedrock](https://docs.aws.amazon.com/bedrock/latest/userguide/what-is-bedrock.html)
can find the right view through AWS Context and answer from live data through
the [`materialize-agent` MCP server](/developer-tools/mcp-server/mcp-agent/).

## How it works

AWS Context holds the description of each Materialize view, and Materialize
holds the data. The agent searches AWS Context to find the right view, reads
there that it is a live Materialize view, and queries it through the
`materialize-agent` MCP server.

```mermaid
flowchart LR
    Agent["Agent on Amazon Bedrock"]
    subgraph aws["AWS Context"]
        AC["Agent context<br/>(view names, comments, columns)"]
    end
    subgraph mz["Materialize"]
        MCP["materialize-agent<br/>MCP server"]
        Views[("Indexed views and<br/>materialized views")]
    end
    Script["register_views.py"]

    Agent -- "1. search and traverse" --> AC
    Agent -- "2. query" --> MCP
    MCP --> Views
    Script -- "reads metadata" --> MCP
    Script -- "writes change set" --> AC
```

## Before you begin

| Item | Detail |
|---|---|
| AWS region | A region where AWS Context and your Bedrock model are both available. Tested in `us-east-1`. |
| Bedrock model access | A Claude model with tool use, for example the inference profile `us.anthropic.claude-sonnet-5-5`. |
| Materialize | Materialize Cloud with the `materialize-agent` MCP server enabled (it is by default), and the views you want agents to use. |
| Materialize service account | An app password for a dedicated agent role. Only an Organization admin can create one. |
| Python | Python 3.11 or later with `boto3` 1.44.19 or later. |
| AWS CLI | Version 2, for the IAM and Glue commands. |

The AWS identity that runs the setup needs these permissions:

- `iam:CreateRole`, `iam:PutRolePolicy` and `iam:PassRole` for the ingestion
  role.
- `glue:CreateDatabase`.
- `context:CreateConnection`, `context:CreateAgentContext`,
  `context:GetAgentContext`, `context:CreateChangeSet`,
  `context:GetChangeSet`, `context:ListCurationProposals`,
  `context:AcceptCurationProposal`, `context:SearchAgentContext` and
  `context:TraverseAgentContext`.

The identity that runs the agent needs `context:SearchAgentContext`,
`context:TraverseAgentContext`, and `bedrock:InvokeModel` on the model.

## Step 1: Prepare Materialize

Put the views agents should use in one schema, make each one a data product,
and create a service account for the agent to connect as. The examples use the
`core.public` schema and the `serving` cluster. Substitute your own. For more
detail on each step, see [Set up the agent query environment and data
products](/developer-tools/mcp-server/mcp-agent/#set-up-the-agent-query-environment-and-data-products).

1. Make each view a data product. The MCP server lists only materialized views
   and indexed views. Index each view on the cluster that serves agents, and
   add comments. The setup script copies the comments into AWS Context, so they
   are what agents search on.

   ```mzsql
   CREATE INDEX delivery_risk_idx IN CLUSTER serving
     ON core.public.delivery_risk (order_id);

   COMMENT ON VIEW core.public.delivery_risk IS
     'One row per paid order stalled at a warehouse '
     '(picked, no scan for 3 hours, not rerouted).';

   COMMENT ON COLUMN core.public.delivery_risk.risk_level IS
     'recoverable: a reroute can still meet the promise. '
     'unrecoverable: the reroute deadline passed.';
   ```

   Write the comments for an agent: what one row is, and when to use the view.
   A comment on an index replaces the view comment, so put comments on the
   view.

1. Create the agent role and grant it access. Run as an admin:

   ```mzsql
   CREATE ROLE mcp_agent;
   GRANT USAGE ON CLUSTER serving TO mcp_agent;
   GRANT USAGE ON DATABASE core TO mcp_agent;
   GRANT USAGE ON SCHEMA core.public TO mcp_agent;
   GRANT SELECT ON core.public.delivery_risk TO mcp_agent;
   ```

   Grant `SELECT` on each data product, not on the whole schema. A
   schema-wide grant also exposes the schema's base tables to the [`query`
   tool](/developer-tools/mcp-server/mcp-agent-tools/#query), and it does not
   cover views created later.

1. Create the [service
   account](/security/cloud/users-service-accounts/create-service-accounts/).
   In the [Materialize Console](https://console.materialize.com/), choose
   **+ Create New**, then **App Password**, with **Type** set to Service,
   **Name** set to `MCP`, **User** set to `bedrock_agent`, and **Roles** set to
   Organization Member. Save the **MCP Token** it shows. It is the Base64
   encoding of `user:password` and is not shown again.

   Then grant the role and set the defaults on the service account. Role
   configurations are not inherited, so set them on the service account
   itself:

   ```mzsql
   -- Skip if the role already exists.
   CREATE ROLE bedrock_agent;
   GRANT mcp_agent TO bedrock_agent;
   ALTER ROLE bedrock_agent SET cluster TO serving;

   -- Run as a superuser (an Organization Admin on Cloud).
   ALTER ROLE bedrock_agent SET restrict_to_user_objects = true;
   ```

   `restrict_to_user_objects` stops the `query` tool from reading the system
   catalog. See [Restrict `query` tool access to user
   objects](/developer-tools/mcp-server/mcp-agent-tools/#restrict-to-user-objects).

1. Check the MCP server. On Cloud, the URL has the form
   `https://<region-id>.materialize.cloud/api/mcp/agent`. To copy it from the
   Console, click **Connect**, then the **MCP Server** tab, then **Agent**.

   ```bash
   export MZ_MCP_URL=https://<region-id>.materialize.cloud/api/mcp/agent
   export MZ_MCP_TOKEN=<MCP token from the previous step>

   curl -s -X POST "$MZ_MCP_URL" \
     -H "Authorization: Basic $MZ_MCP_TOKEN" \
     -H 'Content-Type: application/json' \
     -H 'Accept: application/json, text/event-stream' \
     -d '{
       "jsonrpc": "2.0",
       "id": 1,
       "method": "tools/call",
       "params": {"name": "get_data_products", "arguments": {}}
     }'
   ```

   The response lists your views by fully qualified name, with their clusters.
   If a view is missing, it has no index, the role lacks `SELECT` on it, or
   the role lacks `USAGE` on the cluster that hosts its index.

## Step 2: Create the AWS Context connection and agent context

An agent context needs at least one connection. The connection brings in AWS
Context's built-in Data ontology, which defines the table, column and skill
types used in [Step 3](#step-3-register-the-materialize-views-in-aws-context).
Create an empty Glue database for the connection to point at. Nothing is ever
written to it.

1. Set variables:

   ```bash
   export AWS_REGION=us-east-1
   export ACCOUNT_ID=$(
     aws sts get-caller-identity --query Account --output text
   )
   export GLUE_DB=materialize
   ```

1. Create the Glue database:

   ```bash
   aws glue create-database --region "$AWS_REGION" --database-input "{
     \"Name\": \"${GLUE_DB}\",
     \"Description\": \"Materialize views registered in AWS Context\"
   }"
   ```

1. Create the ingestion role. AWS Context requires one on every Glue Data
   Catalog connection.

   ```bash
   CATALOG_ARN="arn:aws:glue:${AWS_REGION}:${ACCOUNT_ID}:catalog*"

   cat > trust.json <<EOF
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Service": "glue.amazonaws.com"},
       "Action": "sts:AssumeRole",
       "Condition": {
         "StringEquals": {"aws:SourceAccount": "${ACCOUNT_ID}"},
         "ArnLike": {"aws:SourceArn": "${CATALOG_ARN}"}
       }
     }]
   }
   EOF

   cat > ingest.json <<EOF
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Action": "context:IngestContextGraph",
       "Resource": "*",
       "Condition": {
         "ArnLike": {"context:SourceArn": "${CATALOG_ARN}"}
       }
     }]
   }
   EOF

   aws iam create-role \
     --role-name materialize-context-ingestion \
     --assume-role-policy-document file://trust.json

   aws iam put-role-policy \
     --role-name materialize-context-ingestion \
     --policy-name ContextIngest \
     --policy-document file://ingest.json
   ```

1. Create the connection and the agent context. Wait about ten seconds after
   creating the role so that IAM can propagate it. Then save the following as
   `create_context.py` and run it with `python create_context.py`:

   ```python
   import os, time, boto3

   region, account, glue_db = (
       os.environ["AWS_REGION"],
       os.environ["ACCOUNT_ID"],
       os.environ["GLUE_DB"],
   )
   ctx = boto3.client("context", region_name=region)
   role = "materialize-context-ingestion"

   conn = ctx.create_connection(
       name="materialize-views",
       dataSource={
           "type": "GLUE_DATA_CATALOG",
           "location": {"arn": f"arn:aws:glue:{region}:{account}:catalog"},
       },
       scope={
           "selectors": [{"path": [{"level": "glueDatabase", "id": glue_db}]}]
       },
       ingestionConfig={"roleArn": f"arn:aws:iam::{account}:role/{role}"},
   )

   ac = ctx.create_agent_context(
       name="materialize-live-data",
       description="Materialize views, queried live through its MCP server",
       connectionMappings=[
           {
               "connectionId": conn["arn"],
               "type": "GLUE_DATA_CATALOG",
               "ontologyMappings": [
                   {"ontologyId": f"arn:aws:context:{region}::ontology/data"}
               ],
           }
       ],
   )
   while ctx.get_agent_context(agentContextId=ac["id"])["status"] != "ACTIVE":
       time.sleep(10)
   print("AGENT_CONTEXT_ID=" + ac["id"])
   ```

   The agent context takes about a minute to become `ACTIVE`. Both calls
   accept a `tags` map if your account requires tags. Export the printed ID
   for the next steps:

   ```bash
   export AGENT_CONTEXT_ID=<printed AGENT_CONTEXT_ID>
   ```

## Step 3: Register the Materialize views in AWS Context

The [`register_views.py`](/scripts/aws-context/register_views.py) script reads
every data product in a schema from the `materialize-agent` MCP server and
writes it into the agent context with `CreateChangeSet`. AWS Context does not
crawl Materialize, so this script is how the views get in. It reads
`MZ_MCP_URL` and `MZ_MCP_TOKEN` from the environment and uses AWS credentials
from the default chain.

Download the script and run it:

```bash
curl -fsSLO https://materialize.com/docs/scripts/aws-context/register_views.py
pip install 'boto3>=1.44.19'
python register_views.py --agent-context-id "$AGENT_CONTEXT_ID" \
  --glue-database "$GLUE_DB" --schema core.public --approve
```

The script prints one line per view, then the change set:

```nofmt
  core.public.delivery_risk: 9 columns
  core.public.orders: 28 columns
  ...
13 views, 261 operations
change set cs-3099a40710b675adce35eb69e0ae0dbc: PUBLISHED
```

It writes the following entities:

| Entity | Type | Carries |
|---|---|---|
| One per view | `AWS::CONTEXT::TABLE` | The view comment, plus an instruction to query `core.public.<view>` through the Materialize MCP server on the view's cluster. |
| One per column | `AWS::CONTEXT::COLUMN` | The column comment and JSON Schema type (for example `number` or `string`), linked to its table by `HAS_COLUMN`. |
| One skill | `AWS::CONTEXT::SKILL` | When to use these tables and how to query them, linked to every table by `APPLIES_TO`. Its `uri` is the MCP server URL. |

AWS Context enforces the Data ontology's rules on every write, and the entities
follow them:

- Tables and columns use `vendor` = `GLUE`, so they need `tableArn`,
  `databaseName` and `catalogId`. The ARN points into the Glue database from
  Step 2, with the view's fully qualified name as the table name, so views of
  the same name in different schemas stay distinct. No Glue table has to
  exist.
- Table IDs must be `glueTable:<URL-encoded table ARN>` and column IDs
  `glueColumn:<URL-encoded table ARN>:<column>`. AWS Context rejects or
  rewrites other IDs, and the links between tables and columns then break.

The change set is `PUBLISHED` when it applies at once. It is `PENDING` when a
curation policy on the agent context holds it for review, and `--approve` then
accepts the matching curation proposal. Leave `--approve` off if someone else
should review changes, and approve them in the AWS Context console. The script
writes at most 1000 operations per change set. Without `--approve`, it stops
after the first change set that is held for review, because later change sets
link to entities in it, and prints the offset to resume from. Approve the change
set, then rerun the script with `--start-at <offset>` to write the rest. The
offset holds only if the views have not changed between the two runs.

New entities show up in search within a minute or so. To check that the views
are searchable:

```python
import os, boto3

ctx = boto3.client("context", region_name=os.environ["AWS_REGION"])
items = ctx.search_agent_context(
    agentContextId=os.environ["AGENT_CONTEXT_ID"],
    query="orders at risk of late delivery",
    searchType="AUTO",
    maxResults=5,
)["items"]
for i in items:
    print(
        i["properties"]["nodeType"]["stringValue"],
        i["properties"]["name"]["stringValue"],
    )
```

Use `searchType="AUTO"`. `KEYWORD` search can return no results for these
entities, even when they exist.

## Step 4: Run the Bedrock agent

The [`agent.py`](/scripts/aws-context/agent.py) script runs a Claude model
through the [Bedrock
Converse
API](https://docs.aws.amazon.com/bedrock/latest/userguide/conversation-inference.html)
with two sets of tools:

- `context_search` and `context_traverse`, which call AWS Context's
  `SearchAgentContext` and `TraverseAgentContext`.
- Every tool of the `materialize-agent` MCP server (`get_data_products`,
  `get_data_product_details`, `read_data_product` and `query`), loaded from
  the server's `tools/list` and passed through as `materialize_*`.

Its system prompt never mentions Materialize. It tells the model to find data
in AWS Context and follow the guidance it finds there, so the routing comes
from what Step 3 registered.

Download the script and run it:

```bash
curl -fsSLO https://materialize.com/docs/scripts/aws-context/agent.py
python agent.py --agent-context-id "$AGENT_CONTEXT_ID" \
  "Which orders are at risk of missing delivery right now, \
and which warehouse are they stuck at?"
```

Add `--model <inference profile ID>` to use another model. For this question,
the agent:

1. Searches AWS Context and finds the `delivery_risk` table and its columns.
1. Lists the Materialize data products and reads the details of
   `core.public.delivery_risk`.
1. Queries `core.public.delivery_risk` through the `query` tool, joins it to
   `core.public.warehouses` for city names, and groups by warehouse in SQL.
1. Answers with the stalled orders split by warehouse and by recoverable or
   unrecoverable, citing the Materialize views as current to within seconds.

If the agent searches AWS Context but never calls a `materialize_*` tool,
check that the table descriptions in AWS Context name the Materialize views,
and rerun Step 3.

## Operate the integration

### Keep the agent context current

Rerun `register_views.py` after every deploy that adds, renames or
re-comments views. Its writes overwrite the existing entities. A new view must
be a data product, with an index or as a materialized view, and `mcp_agent`
needs `SELECT` on it before the script can see it.

The script does not remove views that were dropped. To remove one, delete its
table and column entities. The following script finds the columns by following
the table's `HAS_COLUMN` edges in AWS Context. Save it as `remove_view.py` and
run it with the view's fully qualified name, for example
`python remove_view.py core.public.delivery_risk`:

```python
import os, sys, urllib.parse, boto3

region, account = os.environ["AWS_REGION"], os.environ["ACCOUNT_ID"]
agent_context_id = os.environ["AGENT_CONTEXT_ID"]
view = sys.argv[1]
ctx = boto3.client("context", region_name=region)

arn = f"arn:aws:glue:{region}:{account}:table/{os.environ['GLUE_DB']}/{view}"
enc = urllib.parse.quote(arn, safe="")
table_id = f"glueTable:{enc}"

node_ids = [table_id]
kwargs = {}
while True:
    r = ctx.traverse_agent_context(
        agentContextId=agent_context_id,
        nodeId=table_id,
        traversalStrategy={
            "direction": "OUTGOING",
            "maxDepth": 1,
            "edgeTypes": ["AWS::CONTEXT::HAS_COLUMN"],
        },
        maxResults=100,
        **kwargs,
    )
    node_ids += [item["nodeId"] for item in r.get("items", [])]
    if not r.get("nextToken"):
        break
    kwargs = {"nextToken": r["nextToken"]}

cs = ctx.create_change_set(
    agentContextId=agent_context_id,
    operations=[{"delete": {"entity": {"nodeId": n}}} for n in node_ids],
)
print(f"change set {cs['id']} deletes {view} and {len(node_ids) - 1} columns")
print(f"status: {cs['status']}")
```

Under a curation policy the delete change set is `PENDING`, and the view stays
in the agent context until someone approves it in the AWS Context console.

### Use other MCP clients

Any MCP client can follow the same pattern with both servers configured. For
example, in Claude Code:

```bash
claude mcp add agent-context \
  --env AWS_PROFILE=my-profile \
  --env AWS_REGION=us-east-1 \
  -- uvx mcp-proxy-for-aws https://context-mcp.us-east-1.api.aws/mcp \
    --service context-mcp \
    --region us-east-1

claude mcp add --transport http materialize-agent "$MZ_MCP_URL" \
  --header "Authorization: Basic $MZ_MCP_TOKEN"
```

Tell the agent which agent context ID to use, in the prompt or in its
instructions.

### Considerations

- AWS Context only describes these views. Its own query features,
  `ExecuteSql` and agentic retrieval, cannot read them, so the agent must
  query through the `materialize-agent` MCP server. The table descriptions and
  the skill say so.
- Materialize controls data access, through the grants on the service
  account. AWS Context controls metadata access: anyone who can read the agent
  context sees every registered view's name, comments and columns.
- Each agent identity reads Materialize as one role. To show different agents
  different rows, give each its own service account and its own filtered
  views.
- Ask the agent to compute totals in SQL. Models sometimes add up result rows
  by hand and get the sum wrong.

## Related pages

- [MCP server for agents](/developer-tools/mcp-server/mcp-agent/)
- [`materialize-agent` MCP server available
  tools](/developer-tools/mcp-server/mcp-agent-tools/)
- [`materialize-agent` MCP server
  configuration](/developer-tools/mcp-server/mcp-agent-config/)
- [COMMENT ON](/sql/comment-on)
- [CREATE INDEX](/sql/create-index)
- [CREATE ROLE](/sql/create-role)
- [GRANT PRIVILEGE](/sql/grant-privilege)
- [AWS Context User
  Guide](https://docs.aws.amazon.com/context/latest/userguide/what-is-service.html)
- [Amazon Bedrock User
  Guide](https://docs.aws.amazon.com/bedrock/latest/userguide/what-is-bedrock.html)
- [Bedrock Converse
  API](https://docs.aws.amazon.com/bedrock/latest/userguide/conversation-inference.html)
