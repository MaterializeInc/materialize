---
title: Tools and integrations
description: "Get details about third-party tools and integrations supported by Materialize"
make_table_row_headers_searchable: true
disable_list: true
aliases:
  - /third-party/supported-tools/
  - /third-party/
  - /third-party/postgres-cloud/
  - /guides/postgres-cloud/
  - /guides/
  - /self-managed/v25.2/integrations/mz-debug/
  - /self-managed/v25.2/integrations/mz-debug/self-managed/
  - /self-managed/v25.2/integrations/mz-debug/emulator/
  - /self-managed/v25.2/integrations/http-api/
  - /self-managed/v25.2/integrations/websocket-api/
  - /self-managed/v25.2/integrations/llm/
  - /integrations/
---


## Agent skills and MCP servers

For Materialize's open-source agent skills and built-in Model Context Protocol
(MCP) servers, see [AI & agents](/developer-tools/mcp-server/).

## SQL clients/client libraries

Materialize is **wire-compatible** with PostgreSQL and can integrate with many
SQL clients and other tools that support PostgreSQL. To help you connect to
Materialize using various clients and tools, the following references are
available:

- [SQL clients](/serve-results/sql-clients/)
- [Client Libraries](/serve-results/client-libraries/)
- [ADBC (Arrow Database Connectivity)](/serve-results/adbc/)

See also the following integration guides for BI tools:

- [Deepnote](/serve-results/bi-tools/deepnote/)
- [Excel](/serve-results/bi-tools/excel/)
- [Hex](/serve-results/bi-tools/hex/)
- [Metabase](/serve-results/bi-tools/metabase/)
- [Power BI](/serve-results/bi-tools/power-bi/)
- [Tableau](/serve-results/bi-tools/tableau/)
- [Looker](/serve-results/bi-tools/looker/)

See also the following integration guides for AI agent platforms:

- [AWS Context](/serve-results/agent-platforms/aws-context/)

## HTTP and WebSocket

- [Connect to Materialize via HTTP](/serve-results/http-api/)
- [Connect to Materialize via WebSocket](/serve-results/websocket-api/)


## Foreign data wrapper

- [Foreign data wrapper](/serve-results/fdw-setup/)

## Data sources

- Kafka: [Amazon MSK](/ingest-data/kafka/amazon-msk/),
  [Confluent Cloud](/ingest-data/kafka/confluent-cloud/),
  [Redpanda](/ingest-data/redpanda/),
  [WarpStream](/ingest-data/kafka/warpstream/),
  [Self-hosted Kafka](/ingest-data/kafka/kafka-self-hosted/)
- PostgreSQL: [Amazon RDS](/ingest-data/postgres/amazon-rds/),
  [Amazon Aurora](/ingest-data/postgres/amazon-aurora/),
  [Neon](/ingest-data/postgres/neon/),
  [Self-hosted PostgreSQL](/ingest-data/postgres/self-hosted/)
- MySQL: [Amazon RDS](/ingest-data/mysql/amazon-rds/),
  [Amazon Aurora](/ingest-data/mysql/amazon-aurora/),
  [Azure DB](/ingest-data/mysql/azure-db/),
  [Google Cloud SQL](/ingest-data/mysql/google-cloud-sql/),
  [Self-hosted MySQL](/ingest-data/mysql/self-hosted/)
- Webhooks: [Segment](/ingest-data/webhooks/segment/),
  [RudderStack](/ingest-data/webhooks/rudderstack/),
  [Webhook sources](/sql/create-source/webhook/)

For the full list of sources, see [Ingest data](/ingest-data/).

## Data sinks

- [Kafka and Redpanda](/export-data/kafka/)
- [Census](/export-data/census/)

For the full list of sinks, see [Export data](/export-data/).

## Network security

- [AWS PrivateLink](/ingest-data/network-security/privatelink/)
- [SSH tunnels](/ingest-data/network-security/ssh-tunnel/)

## Monitoring

- [Grafana](/observability/cloud/grafana/)
- [Datadog](/observability/cloud/datadog/)

## Developer tools

- [dbt](/developer-tools/dbt/)
- [Terraform](/developer-tools/terraform/)
- [VS Code extension](/developer-tools/vs-code/)

## Materialize Tools

- [mz-debug (Debug tool)](/developer-tools/mz-debug/)
