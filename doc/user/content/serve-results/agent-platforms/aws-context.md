---
title: "AWS Context"
description: "Let AWS Context answer questions from live Materialize data through an Aurora PostgreSQL gateway that reads Materialize with postgres_fdw."
mermaid: true
menu:
  main:
    parent: "agent-platforms"
    name: "AWS Context"
    weight: 10
---

[AWS Context](https://docs.aws.amazon.com/context/latest/userguide/what-is-service.html)
gives agents a searchable graph of a company's data assets and business terms,
and answers questions from them with agentic retrieval. AWS Context does not
connect to Materialize directly, but it can query Aurora PostgreSQL. This guide
puts a small Aurora PostgreSQL database in front of Materialize as a gateway.
The gateway's views read Materialize through
[`postgres_fdw`](https://www.postgresql.org/docs/current/postgres-fdw.html), so
AWS Context answers from live Materialize data.

## How it works

The gateway holds no data. Each of its views wraps a foreign table that reads a
Materialize view, so a query against the gateway runs in Materialize, on the
cluster that holds the view's index. Glue discovery copies the gateway's views
into AWS Context, and a data dictionary adds the Materialize comments that
discovery leaves out.

```mermaid
flowchart LR
    Agent["Agent"]
    subgraph aws["AWS"]
        AC["AWS Context<br/>agent context"]
        Glue["Glue connection<br/>and discovery"]
        Aurora[("Aurora PostgreSQL<br/>gateway views")]
    end
    subgraph mz["Materialize"]
        Views[("Indexed views and<br/>materialized views")]
    end

    Agent -- "question" --> AC
    AC -- "SQL" --> Glue
    Glue --> Aurora
    Aurora -- "postgres_fdw" --> Views
```

When AWS Context answers a question, it plans SQL against the gateway's views
and runs it through the Glue connection. Aurora sends filters, `GROUP BY` and
aggregates to Materialize as remote SQL, and Materialize answers from the
indexes in memory.

## Before you begin

| Item | Detail |
|---|---|
| AWS region | A region where AWS Context is available. |
| Materialize | Materialize Cloud, and the views you want AWS Context to answer from. |
| Materialize service account | An app password for a dedicated gateway role. Only an Organization admin can create one. |
| Aurora PostgreSQL | An Aurora PostgreSQL 16 Serverless v2 cluster with a database named `gateway`. Set the maximum capacity at least 4 ACUs above the minimum, for example 0.5 to 8 ACUs. AWS Context collects metadata only when the database has that much spare capacity. |
| Network | A private subnet for the Glue connection, with a security group that allows all TCP traffic from itself. The Aurora security group must allow port 5432 from that group, and Aurora needs outbound access to Materialize on port 6875, for example through a NAT gateway. If you use [network policies](/security/cloud/manage-network-policies/), allow the NAT gateway's address. |
| Python | Python 3.11 or later with `boto3` 1.44.19 or later and `psycopg` 3. |
| AWS CLI | Version 2, for the IAM and Secrets Manager commands. |

The AWS identity that runs the setup needs these permissions:

- `iam:CreateRole`, `iam:PutRolePolicy`, `iam:AttachRolePolicy` and
  `iam:PassRole` for the Glue connection role and the ingestion role.
- `secretsmanager:CreateSecret`.
- `glue:PutCatalogDiscovery` and `glue:CreateConnection`.
- `context:CreateConnection`, `context:CreateAgentContext`,
  `context:GetAgentContext`, `context:SearchAgentContext`,
  `context:StartTask` and `context:GetTask`.

The identity that asks questions needs `context:AgenticRetrieve`.

## Step 1: Prepare Materialize

Put the views AWS Context should answer from in one schema, index them, and
create a service account for the gateway to connect as. The
examples use the `core.public` schema and the `serving` cluster. Substitute
your own.

1. Index each view on the cluster that serves the gateway, or make it a
   materialized view. Every read of an unindexed view recomputes it. Add
   comments. The data dictionary in Step 5 carries them into AWS Context.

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

   A comment on an index replaces the view comment, so put comments on the
   view.

1. Create the gateway role and grant it access. Run as an admin:

   ```mzsql
   CREATE ROLE gateway_reader;
   GRANT USAGE ON CLUSTER serving TO gateway_reader;
   GRANT USAGE ON DATABASE core TO gateway_reader;
   GRANT USAGE ON SCHEMA core.public TO gateway_reader;
   GRANT SELECT ON core.public.delivery_risk TO gateway_reader;
   ```

   Grant `SELECT` on each view, not on the whole schema. A schema-wide grant
   also exposes the schema's base tables to the gateway.

1. Create the [service
   account](/security/cloud/users-service-accounts/create-service-accounts/).
   In the [Materialize Console](https://console.materialize.com/), choose
   **+ Create New**, then **App Password**, with **Type** set to Service,
   **Name** set to `AWS Context gateway`, **User** set to `aws_gateway`, and
   **Roles** set to Organization Member. Save the password. It is not shown
   again.

   Then grant the role and set the default cluster on the service account.
   Role configurations are not inherited, so set it on the service account
   itself. Without it, gateway queries run on another cluster and do not use
   the indexes.

   ```mzsql
   -- Skip if the role already exists.
   CREATE ROLE aws_gateway;
   GRANT gateway_reader TO aws_gateway;
   ALTER ROLE aws_gateway SET cluster TO serving;
   ```

1. Copy the SQL host. In the Console, click **Connect** and copy the **Host**
   of the external tool connection details.

## Step 2: Set up the Aurora gateway

The gateway keeps the foreign tables in a private schema, `mz_fdw`, and puts
plain views over them in the schema `context`. AWS Context reads only the
views, as a read-only login. Postgres inlines the views, so filters and
aggregates still reach Materialize.

1. Connect to the `gateway` database as the cluster's master user, and create
   the foreign server, the user mapping and the read-only login:

   ```sql
   CREATE EXTENSION postgres_fdw;

   CREATE SERVER materialize FOREIGN DATA WRAPPER postgres_fdw
     OPTIONS (
       host '<Materialize SQL host>',
       port '6875',
       dbname 'core',
       sslmode 'require',
       fetch_size '10000'
     );

   CREATE USER MAPPING FOR CURRENT_USER SERVER materialize
     OPTIONS (user 'aws_gateway', password '<app password>');

   CREATE ROLE context_reader LOGIN PASSWORD '<reader password>';
   ```

   Set `dbname` to the Materialize database that holds your views. The user
   mapping belongs to the master user, who owns the gateway's views, so
   `context_reader` reads through the views without ever holding the
   Materialize password.

1. Import the Materialize views as foreign tables, and wrap each one in a
   view that `context_reader` can read. List every view in `LIMIT TO`, and
   create one view in `context` for each:

   ```sql
   CREATE SCHEMA mz_fdw;
   IMPORT FOREIGN SCHEMA public LIMIT TO (delivery_risk)
     FROM SERVER materialize INTO mz_fdw;

   CREATE SCHEMA context;
   CREATE VIEW context.delivery_risk AS
     SELECT * FROM mz_fdw.delivery_risk;

   GRANT USAGE ON SCHEMA context TO context_reader;
   GRANT SELECT ON ALL TABLES IN SCHEMA context TO context_reader;
   ```

   `public` is the Materialize schema, in the database named by the server's
   `dbname`. `context_reader` has no access to `mz_fdw`, so it can read the
   views but not the foreign tables behind them.

1. Check the gateway. As `context_reader`, query a view:

   ```sql
   SELECT risk_level, count(*)
   FROM context.delivery_risk
   GROUP BY risk_level;
   ```

   The result is Materialize's current answer. If the query fails with a
   connection error, check that Aurora can reach Materialize on port 6875.

## Step 3: Connect Glue to the gateway

AWS Context reaches Aurora through a Glue connection, and learns the gateway's
tables through Glue discovery.

1. Set variables:

   ```bash
   export AWS_REGION=us-east-1
   export ACCOUNT_ID=$(
     aws sts get-caller-identity --query Account --output text
   )
   ```

1. Store the `context_reader` login in Secrets Manager:

   ```bash
   export SECRET_ARN=$(
     aws secretsmanager create-secret \
       --name materialize-gateway-reader \
       --secret-string '{
         "username": "context_reader",
         "password": "<reader password>"
       }' \
       --query ARN --output text
   )
   ```

1. Create the role that the Glue connection uses. It needs Glue's standard
   service permissions, to reach the private subnet, and read access to the
   secret:

   ```bash
   cat > glue-trust.json <<EOF
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": {"Service": "glue.amazonaws.com"},
       "Action": "sts:AssumeRole",
       "Condition": {
         "StringEquals": {"aws:SourceAccount": "${ACCOUNT_ID}"}
       }
     }]
   }
   EOF

   cat > glue-secret.json <<EOF
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Action": "secretsmanager:GetSecretValue",
       "Resource": "${SECRET_ARN}"
     }]
   }
   EOF

   aws iam create-role \
     --role-name materialize-gateway-connection \
     --assume-role-policy-document file://glue-trust.json

   aws iam attach-role-policy \
     --role-name materialize-gateway-connection \
     --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole

   aws iam put-role-policy \
     --role-name materialize-gateway-connection \
     --policy-name ReadGatewaySecret \
     --policy-document file://glue-secret.json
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

## Step 4: Create the AWS Context connection and agent context

1. Set the gateway's network details:

   ```bash
   export AURORA_CLUSTER_ARN=<Aurora cluster ARN>
   export AURORA_ENDPOINT=<Aurora cluster endpoint>
   export SUBNET_ID=<private subnet ID>
   export SUBNET_AZ=<availability zone of the subnet>
   export GLUE_SG=<Glue connection security group ID>
   ```

   The Glue connection must use the cluster endpoint, not a reader or custom
   endpoint.

1. Wait about ten seconds after creating the roles so that IAM can propagate
   them. Then save the following as `create_context.py` and run it with
   `python create_context.py`. It turns on Glue discovery, creates the Glue
   connection to the gateway, and creates an AWS Context connection and agent
   context over it.

   ```python
   import os, time, boto3

   env = os.environ
   region, account = env["AWS_REGION"], env["ACCOUNT_ID"]
   role = f"arn:aws:iam::{account}:role"
   glue = boto3.client("glue", region_name=region)
   ctx = boto3.client("context", region_name=region)

   glue.put_catalog_discovery(Mode="OPTED_IN")
   glue.create_connection(
       ConnectionInput={
           "Name": "materialize-gateway",
           "ConnectionType": "POSTGRESQL",
           "ConnectionProperties": {
               "HOST": env["AURORA_ENDPOINT"],
               "PORT": "5432",
               "DATABASE": "gateway",
               "ROLE_ARN": f"{role}/materialize-gateway-connection",
           },
           "AuthenticationConfiguration": {
               "AuthenticationType": "BASIC",
               "SecretArn": env["SECRET_ARN"],
           },
           "PhysicalConnectionRequirements": {
               "SubnetId": env["SUBNET_ID"],
               "AvailabilityZone": env["SUBNET_AZ"],
               "SecurityGroupIdList": [env["GLUE_SG"]],
           },
           "ValidateCredentials": True,
       }
   )

   path = [
       {"level": "rdsInstance", "id": env["AURORA_CLUSTER_ARN"]},
       {"level": "rdsDatabase", "id": "gateway"},
   ]
   glue_conn = f"arn:aws:glue:{region}:{account}:connection"
   conn = ctx.create_connection(
       name="materialize-gateway",
       dataSource={
           "type": "GLUE_DATA_CATALOG",
           "location": {"arn": f"arn:aws:glue:{region}:{account}:catalog"},
       },
       scope={"selectors": [{"path": path}]},
       glueConnectionMappings=[
           {
               "path": path,
               "glueConnectionArn": f"{glue_conn}/materialize-gateway",
           }
       ],
       ingestionConfig={
           "roleArn": f"{role}/materialize-context-ingestion"
       },
   )

   ac = ctx.create_agent_context(
       name="materialize-live-data",
       description="Live Materialize views, through an Aurora gateway",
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

   `ValidateCredentials` makes Glue connect to the gateway as
   `context_reader`, so a network or password problem fails here. The calls
   that create resources accept a `tags` map if your account requires tags.
   Export the printed ID for the next steps:

   ```bash
   export AGENT_CONTEXT_ID=<printed AGENT_CONTEXT_ID>
   ```

## Step 5: Import the data dictionary and verified queries

Glue discovery copies the gateway's views into the agent context as tables.
It can take up to 24 hours, and runs only while Aurora has spare capacity.
The views appear without their comments, and the foreign tables in `mz_fdw`
stay hidden, because `context_reader` cannot read them.

1. Wait until discovery has run. This search returns the gateway's views once
   it has:

   ```python
   import os, boto3

   ctx = boto3.client("context", region_name=os.environ["AWS_REGION"])
   items = ctx.search_agent_context(
       agentContextId=os.environ["AGENT_CONTEXT_ID"],
       query="delivery_risk",
       searchType="AUTO",
       maxResults=5,
   )["items"]
   for i in items:
       print(
           i["properties"]["nodeType"]["stringValue"],
           i["properties"]["name"]["stringValue"],
       )
   ```

1. Write verified queries for the questions that matter. A verified query is
   SQL against the gateway's views, preceded by a comment that states the
   question it answers. Save them in a file such as `queries.sql`:

   ```sql
   -- Question: Which orders are at risk of missing delivery right now,
   -- and which warehouse are they stuck at?
   SELECT warehouse_id, risk_level, count(*) AS orders
   FROM context.delivery_risk
   GROUP BY warehouse_id, risk_level;
   ```

1. Import a data dictionary and the verified queries. Save the following as
   `import_docs.py`. It builds the dictionary from the Materialize catalog,
   with each view's columns, types and comments, and imports it and
   `queries.sql` into the agent context. List the views you put in the
   gateway in `VIEWS`.

   ```python
   import os, time, boto3, psycopg

   VIEWS = {"delivery_risk"}
   COLUMNS = """
   SELECT o.name, oc.comment, c.name, c.type, cc.comment
   FROM mz_objects o
   JOIN mz_schemas s ON s.id = o.schema_id
   JOIN mz_databases d ON d.id = s.database_id
   JOIN mz_columns c ON c.id = o.id
   LEFT JOIN mz_internal.mz_comments oc
     ON oc.id = o.id AND oc.object_sub_id IS NULL
   LEFT JOIN mz_internal.mz_comments cc
     ON cc.id = o.id AND cc.object_sub_id = c.position
   WHERE d.name = 'core' AND s.name = 'public'
   ORDER BY o.name, c.position
   """

   with psycopg.connect(os.environ["MZ_URL"]) as mz:
       rows = mz.execute(COLUMNS).fetchall()

   lines, current = ["# Data dictionary: gateway.context"], None
   for view, view_comment, column, type_, comment in rows:
       if view not in VIEWS:
           continue
       if view != current:
           current = view
           lines += ["", f"## context.{view}", "", view_comment or ""]
           lines += ["", "| Column | Type | Description |", "|---|---|---|"]
       desc = (comment or "").replace("|", "\\|")
       lines.append(f"| {column} | {type_} | {desc} |")

   ctx = boto3.client("context", region_name=os.environ["AWS_REGION"])
   ac_id = os.environ["AGENT_CONTEXT_ID"]
   imports = {
       "importDataDictionary": (
           "dictionary.md",
           "MARKDOWN",
           "\n".join(lines).encode(),
       ),
       "importVerifiedQueries": (
           "queries.sql",
           "SQL",
           open("queries.sql", "rb").read(),
       ),
   }
   for kind, (name, content_type, content) in imports.items():
       doc = {"name": name, "contentType": content_type, "content": content}
       task = ctx.start_task(
           agentContextId=ac_id,
           inputConfiguration={kind: {"documents": [doc]}},
       )
       while task["status"] not in ("COMPLETED", "FAILED", "CANCELLED"):
           time.sleep(10)
           task = ctx.get_task(agentContextId=ac_id, taskId=task["id"])
       print(kind, task["status"], task.get("statusMessage", ""))
   ```

   Run it with the gateway's Materialize login:

   ```bash
   pip install 'boto3>=1.44.19' 'psycopg[binary]>=3'
   export PGSSLMODE=require
   MZ_HOST=<Materialize SQL host>
   export MZ_URL="postgres://aws_gateway:<app password>@${MZ_HOST}:6875/core"
   python import_docs.py
   ```

   It prints the result of each import task:

   ```nofmt
   importDataDictionary COMPLETED
   importVerifiedQueries COMPLETED
   ```

   AWS Context refuses a data dictionary for tables it has not discovered
   yet, so run it only after the search above returns the views.

## Step 6: Ask questions

AWS Context answers with `AgenticRetrieve`. It searches the agent context,
plans SQL against the gateway, runs it, and returns the answer with the rows
it used:

```python
import os, boto3

ctx = boto3.client("context", region_name=os.environ["AWS_REGION"])
resp = ctx.agentic_retrieve(
    agentContextId=os.environ["AGENT_CONTEXT_ID"],
    messages=[
        {
            "role": "USER",
            "content": "Which orders are at risk of missing delivery "
            "right now, and which warehouse are they stuck at?",
        }
    ],
)
print(resp.get("answer"))
```

Agents can also reach the same agent context through the AWS Context MCP
server. For example, in Claude Code:

```bash
claude mcp add agent-context \
  --env AWS_PROFILE=my-profile \
  --env AWS_REGION=us-east-1 \
  -- uvx mcp-proxy-for-aws https://context-mcp.us-east-1.api.aws/mcp \
    --service context-mcp \
    --region us-east-1
```

Tell the agent which agent context ID to use, in the prompt or in its
instructions.

## Operate the integration

### Keep the gateway current

After every deploy that adds, renames or re-comments views:

1. Grant `gateway_reader` `SELECT` on any new view.
1. In the gateway, import and wrap each new view, as in Step 2. For a view
   whose columns changed, drop and recreate its gateway view and foreign
   table, because a foreign table keeps the columns it was imported with:

   ```sql
   DROP VIEW context.delivery_risk;
   DROP FOREIGN TABLE mz_fdw.delivery_risk;
   IMPORT FOREIGN SCHEMA public LIMIT TO (delivery_risk)
     FROM SERVER materialize INTO mz_fdw;
   CREATE VIEW context.delivery_risk AS
     SELECT * FROM mz_fdw.delivery_risk;
   GRANT SELECT ON context.delivery_risk TO context_reader;
   ```

1. Wait for Glue discovery to pick up the changes.
1. Add new views to `VIEWS` and rerun `import_docs.py`.

Changes to the data in Materialize need none of this. The gateway reads it
live.

### Considerations

- Aurora runs the gateway's queries in a `REPEATABLE READ` transaction, which
  Materialize serves at
  [serializable](/serve-results/isolation-level/#serializable) isolation.
  Answers are consistent and typically lag a source write by about a second.
- `postgres_fdw` sends filters, `GROUP BY` and aggregates to Materialize, but
  not `ORDER BY ... LIMIT`. Aurora fetches every matching row to sort it, so
  publish rankings and top-N lists as Materialize views. Do not run `ANALYZE`
  on the foreign tables. It fails against Materialize.
- AWS Context returns at most 50 rows or 20,000 characters per answer. Its
  `ExecuteSql` operation does not reach Aurora sources.
- Every query reaches Materialize as `aws_gateway`. The identity of the person
  or agent who asked does not pass through, so anyone who can query the agent
  context sees every view the gateway exposes. To show different agents
  different rows, give each its own gateway, service account and filtered
  views.
- Size the gateway for the query rate. Aurora runs the `postgres_fdw` work
  and any sorting, and Serverless v2 scales only up to its maximum capacity.

## Related pages

- [`postgres_fdw`](https://www.postgresql.org/docs/current/postgres-fdw.html)
- [COMMENT ON](/sql/comment-on)
- [CREATE INDEX](/sql/create-index)
- [CREATE ROLE](/sql/create-role)
- [GRANT PRIVILEGE](/sql/grant-privilege)
- [AWS Context User
  Guide](https://docs.aws.amazon.com/context/latest/userguide/what-is-service.html)
