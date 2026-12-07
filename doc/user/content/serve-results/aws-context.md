---
title: "Connect AWS Context"
description: "Make live Materialize results available to agents in AWS Context through Amazon Aurora PostgreSQL and postgres_fdw."
menu:
  main:
    parent: serve-results
    identifier: 'serve-results-aws-context'
    weight: 21
---

[AWS Context](https://docs.aws.amazon.com/context/latest/userguide/) connects
agents to AWS-managed databases. To give its agents live Materialize results,
put an Amazon Aurora PostgreSQL cluster in front of Materialize:

1. Aurora exposes Materialize views as [`postgres_fdw`](/serve-results/fdw/)
   foreign tables.
1. AWS Context connects to Aurora as a standard data source, through an AWS
   Glue connection.
1. When an agent asks a question, AWS Context sends one read-only SQL query to
   Aurora, and Aurora passes it through to Materialize.

Aurora stores no data. Every answer reads the current results that Materialize
maintains.

## Before you begin

- A Materialize region and an [Organization
  Admin](/security/cloud/users-service-accounts/) who can create a service
  account and grant privileges.
- An AWS account in a [Region where AWS Context is
  available](https://docs.aws.amazon.com/context/latest/userguide/what-is-supported-regions.html).
- [AWS Glue auto-discovery](https://docs.aws.amazon.com/glue/latest/dg/catalog-auto-discovery.html)
  turned on for that account and Region. Without it, AWS Context receives no
  metadata from Aurora.

## Step 1. Prepare Materialize

1. Put every object you want agents to query in one dedicated schema, for
   example `agent`. Use [indexed views](/fundamentals/concepts/indexes/) on a
   serving cluster or [materialized
   views](/fundamentals/concepts/views/#materialized-views).

   ```mzsql
   CREATE SCHEMA agent;
   CREATE MATERIALIZED VIEW agent.order_totals AS
     SELECT customer_id, sum(amount) AS total, count(*) AS order_count
     FROM orders
     GROUP BY customer_id;
   ```

   `postgres_fdw` runs each Aurora query in one Materialize transaction. A
   query that reads foreign tables from two Materialize schemas can fail with
   a [same timedomain error](/sql/begin/#same-timedomain-error).

1. [Create a service account](/security/cloud/users-service-accounts/create-service-accounts/)
   named `aws_context_svc` as an **Organization Member**, and connect with it
   once to finish creating it. Keep its host and app password for Step 2.

1. Give the service account a default cluster and read-only access to the
   schema:

   ```mzsql
   ALTER ROLE aws_context_svc SET CLUSTER = <serving_cluster>;
   GRANT USAGE ON CLUSTER <serving_cluster> TO aws_context_svc;
   GRANT USAGE ON DATABASE materialize TO aws_context_svc;
   GRANT USAGE ON SCHEMA materialize.agent TO aws_context_svc;
   GRANT SELECT ON ALL TABLES IN SCHEMA materialize.agent TO aws_context_svc;
   ALTER DEFAULT PRIVILEGES IN SCHEMA materialize.agent
     GRANT SELECT ON TABLES TO aws_context_svc;
   ```

   `GRANT SELECT ON ALL TABLES` covers tables, views, and materialized views in
   the schema. `ALTER DEFAULT PRIVILEGES` covers objects you create later.

1. If a [network policy](/security/cloud/manage-network-policies/) restricts
   access to your region, allow the Elastic IP of the NAT gateway you create
   in Step 2.

## Step 2. Create the Aurora cluster

1. [Create an Aurora PostgreSQL DB
   cluster](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/CHAP_GettingStartedAurora.CreatingConnecting.AuroraPostgreSQL.html),
   version 13 or later, in the same account and Region as AWS Context.
   [Aurora Serverless
   v2](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2.html)
   works. Set its maximum capacity at least 4 ACUs above its minimum, or RDS
   skips [schema metadata
   collection](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.GlueDataCatalog.html).

1. Place the cluster in private subnets whose route table sends outbound
   traffic through a [NAT
   gateway](https://docs.aws.amazon.com/vpc/latest/userguide/vpc-nat-gateway.html).
   Aurora reaches Materialize on port `6875` through it.

1. Connect to Aurora as the cluster's master user, and create the foreign
   server, user mapping, and foreign tables. Use the host and app password of
   `aws_context_svc`.

   ```sql
   CREATE EXTENSION postgres_fdw;

   CREATE SERVER materialize
     FOREIGN DATA WRAPPER postgres_fdw
     OPTIONS (
       host '<materialize_host>',
       port '6875',
       dbname 'materialize',
       sslmode 'require',
       updatable 'false'
     );

   CREATE USER MAPPING FOR PUBLIC
     SERVER materialize
     OPTIONS (user 'aws_context_svc', password '<app_password>');

   CREATE SCHEMA mz;
   IMPORT FOREIGN SCHEMA agent FROM SERVER materialize INTO mz;
   ```

   `updatable 'false'` makes Aurora refuse writes to the foreign tables.
   `IMPORT FOREIGN SCHEMA` imports tables, views, and materialized views.
   Materialize reports `numeric` columns with precision 39, so a
   `numeric(12,2)` column imports as `numeric(39,2)`. To control types or
   names, use [`CREATE FOREIGN
   TABLE`](/serve-results/fdw/#setup-fdw-in-postgresql) instead.

1. Add descriptions for agents. RDS reads table and column comments when it
   collects schema metadata.

   ```sql
   COMMENT ON FOREIGN TABLE mz.order_totals IS
     'Live order total and order count per customer.';
   COMMENT ON COLUMN mz.order_totals.total IS
     'Sum of order amounts in USD.';
   ```

1. Create the database user that AWS Context connects as, and give it read
   access to the foreign tables:

   ```sql
   CREATE USER context_reader WITH PASSWORD '<password>';
   GRANT USAGE ON SCHEMA mz TO context_reader;
   GRANT SELECT ON ALL TABLES IN SCHEMA mz TO context_reader;
   ```

   Store `context_reader`'s credentials in AWS Secrets Manager as `username`
   and `password`. To use IAM database authentication instead, see [Amazon
   Aurora PostgreSQL sources](https://docs.aws.amazon.com/context/latest/userguide/aurora-redshift-rds-source.html).

1. Check that the foreign tables return live data:

   ```sql
   SELECT * FROM mz.order_totals ORDER BY customer_id LIMIT 5;
   ```

## Step 3. Create the AWS Glue connection

AWS Context reaches Aurora through an AWS Glue connection of type
`POSTGRESQL`. This connection is unrelated to the AWS Glue Schema Registry
used with Kafka.

1. Set up the network:

   - Create a security group for the Glue connection, with an inbound rule
     that allows TCP 443 from itself.
   - In the Aurora security group, allow TCP 5432 from the Glue connection's
     security group, by group ID.

1. Create the IAM role the Glue connection uses. See [Amazon Aurora PostgreSQL
   sources](https://docs.aws.amazon.com/context/latest/userguide/aurora-redshift-rds-source.html)
   for its trust policy and permissions.

1. Create the connection. `HOST` must be the Aurora cluster endpoint, not a
   custom DNS name. `DATABASE` must match the database name exactly, including
   case.

   ```bash
   aws glue create-connection --connection-input '{
     "Name": "aurora-materialize",
     "ConnectionType": "POSTGRESQL",
     "ConnectionProperties": {
       "HOST": "<cluster>.cluster-<id>.<region>.rds.amazonaws.com",
       "PORT": "5432",
       "DATABASE": "<aurora_database>",
       "ENFORCE_SSL": "true",
       "ROLE_ARN": "arn:aws:iam::<account>:role/<glue_connection_role>"
     },
     "AuthenticationConfiguration": {
       "AuthenticationType": "BASIC",
       "SecretArn": "<secret_arn>"
     },
     "PhysicalConnectionRequirements": {
       "SubnetId": "<private_subnet_id>",
       "SecurityGroupIdList": ["<glue_security_group_id>"],
       "AvailabilityZone": "<availability_zone>"
     }
   }'
   ```

1. Wait until the connection is ready. The command must return `2` and
   `"READY"`.

   ```bash
   aws glue get-connection --name aurora-materialize \
     --query 'Connection.[ConnectionSchemaVersion,Status]'
   ```

## Step 4. Connect AWS Context

1. Create an AWS Context connection that maps the Aurora database to the Glue
   connection. In the AWS Context console, choose **Connections** > **Create
   connection** > **Aurora and RDS**, select the database, and choose
   `aurora-materialize` as its AWS Glue connection. With the CLI, the mapping
   path is the cluster ARN, then the database:

   ```json
   "glueConnectionMappings": [{
     "path": [
       {"level": "rdsInstance", "id": "arn:aws:rds:<region>:<account>:cluster:<cluster>"},
       {"level": "rdsDatabase", "id": "<aurora_database>"}
     ],
     "glueConnectionArn": "arn:aws:glue:<region>:<account>:connection/aurora-materialize"
   }]
   ```

   For the full request and the ingestion and data access roles, see [Amazon
   Aurora PostgreSQL
   sources](https://docs.aws.amazon.com/context/latest/userguide/aurora-redshift-rds-source.html).

1. [Add the connection to an Agent
   Context](https://docs.aws.amazon.com/context/latest/userguide/create-a-data-mapping.html)
   with the `data` ontology.

1. Wait for the foreign tables to appear in the Agent Context. Schema metadata
   can take up to 24 hours to arrive, and the Agent Context is empty until it
   does.

## Step 5. Verify

1. Ask a question through **Chat with context** in the console, the
   [AWS Context MCP
   server](https://docs.aws.amazon.com/context/latest/userguide/mcp-server.html),
   or `AgenticRetrieve`:

   ```bash
   aws context agentic-retrieve --agent-context-id <agent_context_id> \
     --messages '[{"role":"USER","content":"What is the order total for customer 100?"}]'
   ```

1. Compare the answer with Materialize:

   ```mzsql
   SELECT total FROM agent.order_totals WHERE customer_id = 100;
   ```

1. Insert a new order for that customer in your upstream system, and ask
   again. The answer changes without any refresh in Aurora or AWS Context.

## Considerations

- **Schema changes.** Agents can query only the tables and columns in the
  Agent Context. After you add a foreign table or column in Aurora, it can take
  up to 24 hours to become queryable. If you add an object to Materialize, run
  `IMPORT FOREIGN SCHEMA` again with `LIMIT TO (<new_view>)`.
- **Filtering.** `postgres_fdw` pushes simple filters, joins, and aggregates
  down to Materialize, but not every expression, for example `now()`. Shape
  the results in Materialize views so that agent queries read small, indexed
  results.
- **Unsupported options.** Don't set `use_remote_estimate` or run `ANALYZE` on
  the foreign tables. Both fail against Materialize.
- **Freshness.** `postgres_fdw` reads at [serializable](/serve-results/isolation-level/)
  isolation, so a result can lag the latest write by up to about a second.
- **Cost.** AWS Context bills agentic operations. Aurora bills compute (ACUs
  for Serverless v2) while it serves queries and collects metadata, and the
  NAT gateway bills per hour and per GB. See [AWS Context
  pricing](https://aws.amazon.com/data/context/pricing/).
- **Preview.** Aurora schema metadata collection is in preview and available
  in a subset of Regions. See [Aurora schema metadata in the Data
  Catalog](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.GlueDataCatalog.html).
