---
title: Developer endpoint configuration
description: "Configuration for /api/mcp/developer endpoint."
make_table_row_headers_searchable: true
menu:
  main:
    parent: "mcp-server-developer"
    weight: 20
    identifier: "developer-endpoint-configuration"
    name: "Endpoint configuration"
aliases:
  - /integrations/mcp-server/mcp-developer-config/
---

## Available configuration parameters

The following configurations are available for the `/api/mcp/developer`
endpoint:

| Parameter | Default | Description |
|-----------|---------|-------------|
| `enable_mcp_developer` | `true` | Enable or disable the `/api/mcp/developer` endpoint. When the endpoint is disabled, requests return HTTP 503 (Service Unavailable). |
| `enable_mcp_developer_query_tool` | `true` | Available starting in v26.30. Enable or disable the `query` tool on the developer endpoint. When disabled, the tool is hidden from `tools/list` and calls return an error. `query_system_catalog` remains available. |
| `mcp_max_response_size` | `1000000` | Maximum response size in bytes. Queries exceeding this limit return an error. |

## Disabling the endpoint

The developer endpoint is enabled by default. To disable it:

{{< tabs >}}

{{< tab "Cloud" >}}

Contact [Materialize support](https://materialize.com/support/) to
disable the MCP developer endpoint for your environment.

{{< /tab >}}

{{< tab "Self-Managed" >}}

{{< include-headless-with file="/headless/mcp-disable-endpoint-self-managed" parameter="enable_mcp_developer" >}}

{{< /tab >}}

{{< /tabs >}}
