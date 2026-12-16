---
title: "Materialize Docs"
htmltitle: "Home"
disable_list: true
disable_h1: true
weight: 1
aliases:
  - /self-managed/v25.1/
---

# Materialize documentation

{{% include-headless "/headless/materialize-intro/intro" %}}

## Build a live context layer in minutes

{{< agent-setup-prompt >}}

## Use cases

Enterprises including Notion, Bilt Rewards, General Mills, Mercari and Crane Worldwide Logistics use
Materialize to handle:

{{< cards >}}
{{< card title="Live business objects for context layers" href="/fundamentals/architecture-patterns/live-context-graph/" >}}
Turn the data siloed across your microservices into business objects that
agents and apps can use, kept up to date as the data changes.
{{< /card >}}
{{< card title="Proactive agents" href="/fundamentals/architecture-patterns/proactive-agents/" >}}
Define business events in SQL. Materialize pushes each one the moment it
happens, so agents wake up when the business needs them instead of polling.
{{< /card >}}
{{< card title="Vector search pipelines" href="/fundamentals/architecture-patterns/search-index/" >}}
Keep search and vector indexes current as operational data changes, without
rebuilding them.
{{< /card >}}
{{< card title="Query offload" href="/fundamentals/architecture-patterns/query-offload/" >}}
Move the heavy, joined queries that agents and apps run off the databases that
run your business.
{{< /card >}}
{{< /cards >}}

## Why Materialize?

### Fresh results, served fast

{{< proof name="bilt" >}}
Materialize is built on [incremental view
maintenance](/fundamentals/concepts/views/). It updates results as data is
written, instead of recomputing them on every read. Even complex joins stay
fresh, up to the second, so your agents react to changes as they happen. [Indexed](/fundamentals/concepts/indexes/) point lookups return in [under 10
ms](https://materialize.com/whitepapers/serving-performance/).
{{< /proof >}}

### Strong consistency

{{< proof name="vontive" >}}
Materialize is [strict serializable](/serve-results/isolation-level/) by
default. Every query reads all of your views at one point in time, and a
transaction committed upstream shows up whole, never half applied. Every answer matches what really happened in the business, so you can trust it
for workloads where correctness matters.
{{< /proof >}}

### Reuse your data products

{{< proof name="zepz" >}}
Materialized views stack. Building a medallion architecture, or
reusing another team's work, is a few lines of SQL on top of existing views, not another pipeline. Stacked views are maintained incrementally too, so the more you reuse, the
lower your incremental costs.
{{< /proof >}}

## Features

{{< cards >}}
{{< card title="Ingest data" href="/ingest-data/" >}}
Ingest from your operational databases and Kafka, or load files from object
storage.
{{< /card >}}
{{< card title="Build data products" href="/transform-data/" >}}
Compose materialized views that Materialize keeps fresh incrementally.
{{< /card >}}
{{< card title="Serve queries" href="/serve-results/" >}}
Connect and query like you would with PostgreSQL, from the clients and drivers
you already use.
{{< /card >}}
{{< card title="Sink results" href="/export-data/" >}}
Push changes to Kafka for event-driven workflows, or to Iceberg tables in your
lakehouse for analytics over history.
{{< /card >}}
{{< card title="Develop with agents" href="/developer-tools/mcp-server/" >}}
Let your coding agents build on Materialize with the MCP server and agent
skills.
{{< /card >}}
{{< card title="Deploy" href="/materialize-cloud/" >}}
Run on Materialize Cloud, deploy Self-Managed in your own environment, or
develop locally with the Materialize Emulator.
{{< /card >}}
{{< card title="Secure access" href="/security/" >}}
Configure single sign-on with OIDC and SAML, and automate user provisioning with
SCIM and role mapping.
{{< /card >}}
{{< card title="Monitor in production" href="/observability/" >}}
Be confident in production by connecting to your observability stack and using
our recommended alerts.
{{< /card >}}
{{< /cards >}}
