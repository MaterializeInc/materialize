---
title: "Live business objects for context layers"
description: "Turn data siloed across microservices into business objects, such as a customer or an order, that Materialize keeps fresh and serves to agents and apps."
menu:
  main:
    parent: architecture-patterns
    name: "Live business objects for context layers"
    weight: 5
    identifier: 'architecture-patterns-live-business-objects'
aliases:
  - /concepts/live-data-products/
  - /architecture-patterns/live-context-graph/
  - /fundamentals/architecture-patterns/live-context-graph/
---

Agents act on business objects: a customer, an order, a shipment. In a
microservices architecture, no single database holds one. Accounts, orders,
shipping, and support each own a piece, so every agent or app that needs the
whole customer calls several services and stitches the answers together on
every read.

A context layer has two halves. The ontology says what each object means and
how objects relate. The objects are what agents actually read. **Live business
objects** are the second half. You define each object once as a SQL view over
the services' databases. Materialize ingests those databases with change data
capture and keeps the view's results fresh as the services change. Agents read
the objects through the [MCP server](/developer-tools/mcp-server/), and apps
read them through SQL.

This page walks through the pattern with four services and a support agent that
needs to know which customers to contact first.

## Get started

{{< tabs >}}
{{< tab "Agent prompt" >}}

Copy this prompt into your coding agent.

{{< agent-setup-prompt self="true" task="Build live business objects for my agents with Materialize." then="Start by asking me which services and databases hold the data behind the business object my agents need most." >}}

{{< /tab >}}
{{< tab "Reference repo" >}}

Run the complete example locally with Docker. It lives in the
`live-business-objects` directory of the
[Materialize reference architectures](https://github.com/MaterializeInc/materialize-reference-architectures)
repository, and includes four service databases in Postgres, the Materialize
Emulator, a simulator that writes to the services, and a dashboard at
`http://localhost:8080` that shows the customer object and what an agent sees
through the MCP server.

```bash
git clone https://github.com/MaterializeInc/materialize-reference-architectures
cd materialize-reference-architectures/live-business-objects
docker compose up --build
```

{{< /tab >}}
{{< /tabs >}}

## When to use this pattern

Use this pattern when:

- The data behind one business object is siloed across microservices, each
  with its own database.
- Agents or apps need the whole object, fresh, to decide what to do next.
- Several teams or agents need the same definition of the object.

## Architecture

![Live business objects architecture: four services each write to their own database. Their tables flow through CDC into Materialize source tables on an ingest cluster. Views join them into customers and orders business objects, indexed on a serving cluster, and a third object composes the two. Comments and a relationship registry describe them. Agents read the objects through the MCP server and apps through SQL, and agents act by writing to the services.](/images/live_business_objects_architecture.svg)

1. Each service writes to its own database, as before.
1. Materialize ingests every database with change data capture.
1. A view per business object joins the services, and an index on a serving
   cluster keeps its results in memory, up to date as changes arrive.
1. Views over existing business objects define new ones, with no new source.
1. Comments and a relationship registry tell agents what each object means
   and how the objects join.
1. Agents read through the MCP server and apps through SQL. Agents act by
   writing to the services, and see the effect in the objects.

## Ingest each service

First configure each service database for change data capture: enable
logical replication, create a publication named `mz_source` for the service's
tables, set their replica identity to `FULL`, and create a user with the
`REPLICATION` attribute. See the
[integration guide for your PostgreSQL provider](/ingest-data/postgres/#integration-guides).

Create one [PostgreSQL source](/ingest-data/postgres/) per service database,
in a schema named after the service. Run ingestion and serving on separate
[clusters](/clusters/), so that agent and app reads never compete with
ingestion.

```mzsql
CREATE CLUSTER ingest (SIZE = '100cc');
CREATE CLUSTER serving (SIZE = '100cc');

CREATE SECRET pg_password AS '<password>';

CREATE SCHEMA accounts;
CREATE CONNECTION accounts.pg TO POSTGRES (
    HOST '<host>', PORT 5432, USER '<user>',
    PASSWORD SECRET pg_password, DATABASE 'accounts'
);
CREATE SOURCE accounts.cdc IN CLUSTER ingest
    FROM POSTGRES CONNECTION accounts.pg (PUBLICATION 'mz_source');
CREATE TABLE accounts.customers
    FROM SOURCE accounts.cdc (REFERENCE public.customers);
```

Repeat for each service: `orders.orders`, `shipping.shipments`, and
`support.tickets` in the example. Services on Kafka, MySQL, or SQL Server work
the same way. See [Ingest data](/ingest-data/).

## Define each business object as a view

Write one view per business object. The view joins the pieces each service
owns into one row per object.

Start with the order, which joins all four services:

```mzsql
CREATE SCHEMA objects;

CREATE VIEW objects.orders AS
SELECT o.order_id,
       o.customer_id,
       c.name AS customer_name,
       o.status AS order_status,
       o.total_cents,
       o.placed_at,
       s.carrier,
       s.status AS shipment_status,
       s.updated_at AS shipment_updated_at,
       t.open_tickets
FROM orders.orders o
JOIN accounts.customers c USING (customer_id)
LEFT JOIN shipping.shipments s USING (order_id)
LEFT JOIN (
    SELECT order_id, count(*) AS open_tickets
    FROM support.tickets
    WHERE status = 'open'
    GROUP BY order_id
) t USING (order_id);
```

The customer rolls up orders, shipments, and tickets per customer:

```mzsql
CREATE VIEW objects.customers AS
SELECT c.customer_id,
       c.name,
       c.email,
       c.tier,
       coalesce(o.lifetime_orders, 0) AS lifetime_orders,
       coalesce(o.lifetime_value_cents, 0) AS lifetime_value_cents,
       coalesce(o.open_orders, 0) AS open_orders,
       coalesce(o.delayed_shipments, 0) AS delayed_shipments,
       coalesce(t.open_tickets, 0) AS open_tickets,
       t.last_ticket_at
FROM accounts.customers c
LEFT JOIN (
    SELECT o.customer_id,
           count(*) AS lifetime_orders,
           sum(o.total_cents) AS lifetime_value_cents,
           count(*) FILTER (WHERE o.status <> 'fulfilled') AS open_orders,
           count(*) FILTER (WHERE s.status = 'delayed') AS delayed_shipments
    FROM orders.orders o
    LEFT JOIN shipping.shipments s USING (order_id)
    GROUP BY o.customer_id
) o USING (customer_id)
LEFT JOIN (
    SELECT customer_id,
           count(*) FILTER (WHERE status = 'open') AS open_tickets,
           max(opened_at) AS last_ticket_at
    FROM support.tickets
    GROUP BY customer_id
) t USING (customer_id);
```

## Compose business objects

A view over existing business objects is a new business object. It needs no
new source and no new integration:

```mzsql
CREATE VIEW objects.customers_needing_attention AS
SELECT c.customer_id,
       c.name,
       c.tier,
       o.order_id,
       o.carrier,
       o.open_tickets
FROM objects.customers c
JOIN objects.orders o USING (customer_id)
WHERE o.shipment_status = 'delayed'
  AND o.open_tickets > 0;
```

No service holds this list. It changes whenever a carrier reports a delay or a
customer opens or closes a ticket.

## Index the business objects

Index each object in the serving cluster on the key agents and apps look it up
by. The index computes the results once and updates them incrementally as
changes arrive.

```mzsql
CREATE INDEX customers_customer_id_idx
    IN CLUSTER serving ON objects.customers (customer_id);
CREATE INDEX orders_order_id_idx
    IN CLUSTER serving ON objects.orders (order_id);
CREATE INDEX customers_needing_attention_customer_id_idx
    IN CLUSTER serving ON objects.customers_needing_attention (customer_id);
```

Check that a lookup reads the index directly:

```mzsql
SET cluster = serving;
EXPLAIN SELECT * FROM objects.customers WHERE customer_id = 30;
```

```nofmt
Explained Query (fast path):
  →Map/Filter/Project
    Project: #0..=#9
    →Index Lookup on materialize.objects.customers (using materialize.objects.customers_customer_id_idx)
      Lookup values: (30)

Used Indexes:
  - materialize.objects.customers_customer_id_idx (lookup)

Target cluster: serving
```

## Describe the objects for agents

Agents choose which object to read from its description. Add a
[comment](/sql/comment-on/) to each object and to columns whose meaning isn't
obvious. The MCP server returns these comments with each data product.

```mzsql
COMMENT ON VIEW objects.customers IS
    'One row per customer, assembled from the accounts, orders, shipping, and support services. Look up a customer by customer_id before acting on their account.';
COMMENT ON COLUMN objects.customers.delayed_shipments IS
    'Shipments for this customer that the carrier reports as delayed.';
COMMENT ON VIEW objects.customers_needing_attention IS
    'Customers with a delayed shipment and an open support ticket about the same order. Start here to decide whom to contact first.';
```

Record how the objects join in a relationship registry, so that agents use the
right keys when they write their own joins. See
[Use an ontology table](/transform-data/patterns/ontology/).

```mzsql
CREATE TABLE objects.relationships (
    table_name         text   NOT NULL,
    columns            text[] NOT NULL,
    referenced_table   text   NOT NULL,
    referenced_columns text[] NOT NULL
);
COMMENT ON TABLE objects.relationships IS
    'Join relationships between business objects. Each row says that columns in table_name reference referenced_columns in referenced_table. Query this table before joining business objects, and use the keys as written.';
CREATE INDEX relationships_table_name_idx
    IN CLUSTER serving ON objects.relationships (table_name);

INSERT INTO objects.relationships VALUES
    ('objects.orders', ARRAY['customer_id'], 'objects.customers', ARRAY['customer_id']),
    ('objects.customers_needing_attention', ARRAY['customer_id'], 'objects.customers', ARRAY['customer_id']),
    ('objects.customers_needing_attention', ARRAY['order_id'], 'objects.orders', ARRAY['order_id']);
```

## Connect agents

Give agents a role that can read the business objects and nothing else:

```mzsql
CREATE ROLE support_agent;
GRANT USAGE ON CLUSTER serving TO support_agent;
GRANT USAGE ON SCHEMA objects TO support_agent;
GRANT SELECT ON ALL TABLES IN SCHEMA objects TO support_agent;
ALTER ROLE support_agent SET cluster TO serving;
ALTER ROLE support_agent SET search_path TO objects;
```

Keep the agent's `query` tool out of the system catalog. Run this as a
superuser (an Organization Admin in Cloud):

```mzsql
ALTER ROLE support_agent SET restrict_to_user_objects = true;
```

Point the agent's MCP client at the `materialize-agent` MCP server, at
`<baseURL>/api/mcp/agent`. The `get_data_products` tool lists each indexed
view with its comment, and the `query` tool runs SQL against the objects.

For the agent to connect as `support_agent`, use token authentication. In
Cloud, click **+ Create New**, select **App Password**, and create a service
account of type **Service** whose user is `support_agent`. Connect with its MCP
token. If the
service account has another name, grant it `support_agent` and run the
`ALTER ROLE` statements on that role too, because role configuration isn't
inherited. With OAuth, the agent connects as your own user, and this role
doesn't apply. See
[MCP server for agents](/developer-tools/mcp-server/mcp-agent/#method-2-token-based-authentication).

Apps connect over the PostgreSQL wire protocol and read the same objects:

```sql
SELECT * FROM objects.customers WHERE customer_id = $1;
```

## Close the loop

Agents act in the services, not in Materialize. A support agent that expedites
a shipment writes to the shipping service, and closes the ticket in the support
service. Materialize ingests both changes, and the customer drops out of
`objects.customers_needing_attention`. The agent reads the object again to
confirm its action took effect before it moves on.

In the reference repo, on the Materialize Emulator, a write to a service
database shows up in `objects.customers` about 2 seconds after the service
commits it. Your numbers depend on your sources and cluster sizes. See
[Reaction time, freshness, and query latency](/fundamentals/concepts/reaction-time/).

## Consistency

Every query reads all business objects at one consistent timestamp, so an
agent never sees a shipment marked delayed in `objects.orders` while
`objects.customers` still counts it as on time. A transaction a service commits
shows up whole. See [Isolation levels](/serve-results/isolation-level/) and
[Ingest data from PostgreSQL](/ingest-data/postgres/).

## Production considerations

- **Expose objects, not source tables.** Grant agents access to the `objects`
  schema only. Keep the services' raw tables private, so that you can change a
  service's schema without breaking agents.
- **Grant access to new objects.** `GRANT SELECT ON ALL TABLES` covers only
  objects that exist when it runs. Grant `SELECT` on each new business object,
  or set [default privileges](/sql/alter-default-privileges/) on the schema.
- **Size the serving cluster for the indexes.** Each index holds every row of
  its object in memory. See [Clusters](/clusters/).
- **Add replicas for availability.** A cluster with two replicas keeps serving
  if one fails.
- **Change objects with blue/green deployments.** Agents depend on the
  objects' columns and meaning. Roll out changes without downtime. See
  [Blue/green deployments](/developer-tools/dbt/blue-green-deployments/).

## Learn more

- [Query offload](/fundamentals/architecture-patterns/query-offload/): serve an
  app's expensive reads from the same ingested data.
- [MCP server for agents](/developer-tools/mcp-server/mcp-agent/): connect
  agents to the business objects.
- [Use an ontology table](/transform-data/patterns/ontology/): help agents
  write correct joins.
- [Indexes](/fundamentals/concepts/indexes/): how indexes keep results in
  memory.
