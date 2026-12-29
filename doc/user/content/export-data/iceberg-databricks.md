---
title: "Databricks Unity Catalog"
description: "How to export results from Materialize to Apache Iceberg tables registered in Databricks Unity Catalog on AWS or Azure."
menu:
    main:
        parent: sink-iceberg
        name: "Databricks Unity Catalog"
        weight: 30
aliases:
    - /serve-results/sink/iceberg-databricks/
---

_Available starting in v26.40. Databricks on Azure is available starting in
v26.43._

This guide walks you through the steps required to set up Iceberg sinks in
Materialize Cloud against [Databricks Unity
Catalog](https://docs.databricks.com/aws/en/data-governance/unity-catalog/).
Materialize reaches Unity Catalog through its [Iceberg REST catalog
endpoint](https://docs.databricks.com/aws/en/external-access/iceberg),
authenticating with the OAuth2 credentials of a Databricks service principal.

The setup is the same on both clouds apart from your workspace URL, the storage
your catalog writes to, and one connection option. Steps that differ are shown
in **Databricks on AWS** and **Databricks on Azure** tabs. Databricks on Google
Cloud is not yet covered.

{{< tabs >}}
{{< tab "Databricks on AWS" >}}
Workspace URLs have the form `https://<workspace>.cloud.databricks.com`, and
catalogs store their data in Amazon S3.
{{</ tab >}}
{{< tab "Databricks on Azure" >}}
Workspace URLs have the form
`https://adb-<workspace_id>.<region_id>.azuredatabricks.net`, and catalogs store
their data in Azure Data Lake Storage Gen2.
{{</ tab >}}
{{</ tabs >}}

## Prerequisites

### Allow network access from Materialize

In Materialize Cloud, Materialize reaches Unity Catalog and the storage behind
it over the public internet. Iceberg catalog connections do not support
tunneling through [AWS PrivateLink](/sql/create-connection/#aws-privatelink) or
[SSH bastion hosts](/sql/create-connection/#ssh-tunnel). If your workspace
restricts access by IP, allow traffic from the [static egress IP
addresses](/ingest-data/network-security/static-ips/) associated with your
Materialize region.

In self-managed Materialize, these connections originate from your own network
and resolve the workspace and storage hostnames through your environment's DNS,
so private connectivity that preserves those hostnames needs no
Materialize-specific configuration. For example, on Azure the sink can reach
the workspace through [front-end Private
Link](https://learn.microsoft.com/en-us/azure/databricks/security/network/classic/private-link)
and the storage account through a [private
endpoint](https://learn.microsoft.com/en-us/azure/storage/common/storage-private-endpoints),
with their private DNS zones resolving the public hostnames to private
addresses; on AWS, likewise through [Databricks front-end
PrivateLink](https://docs.databricks.com/aws/en/security/network/classic/privatelink).

### A Unity Catalog metastore with external data access enabled

Your Databricks workspace must be attached to a Unity Catalog metastore, and
that metastore must have **External data access** enabled. Unity Catalog rejects
every Iceberg REST request until it is, including the ones Materialize makes to
discover the table.

The toggle is in **Catalog Explorer** on the metastore's **Details** tab, listed
as **External data access**. Editing metastore details requires an account
administrator, who can also set it from the account console. See [Databricks:
Enable external data access to Unity
Catalog](https://docs.databricks.com/aws/en/external-access/admin).

### A catalog and a schema to write into

Materialize creates the Iceberg _table_ a sink writes to, but it does not create
the catalog or the schema containing it. Both must exist first.

In a Databricks SQL editor or notebook:

{{< tabs >}}
{{< tab "Databricks on AWS" >}}

```sql
CREATE CATALOG <catalog_name> MANAGED LOCATION '<s3 bucket URI plus optional path>';
CREATE SCHEMA <catalog_name>.<schema_name>;
```

{{</ tab >}}
{{< tab "Databricks on Azure" >}}

```sql
CREATE CATALOG <catalog_name>
  MANAGED LOCATION 'abfss://<container>@<storage_account>.dfs.core.windows.net/<path>';
CREATE SCHEMA <catalog_name>.<schema_name>;
```

The managed location must be an ADLS Gen2 container on a storage account with
[hierarchical
namespace](https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-namespace)
enabled.
{{</ tab >}}
{{</ tabs >}}

The two names map onto the Materialize objects you create below:

- The catalog name becomes the connection's `WAREHOUSE`. For Unity Catalog this
  is the name of a catalog, not a storage location.
- The schema name becomes the sink's `NAMESPACE`.

Materialize can only sink into Unity Catalog **managed** tables, so use a
standard catalog with managed storage. Foreign catalogs and Delta tables are
read-only through the Iceberg REST catalog.

Additionally, Materialize currently only supports sinking to Unity Catalog catalogs/schemas using external storage locations rather than Databricks default storage.

### A service principal with credentials and privileges

Materialize authenticates as a [Databricks service
principal](https://docs.databricks.com/aws/en/admin/users-groups/service-principals).

1. Create the service principal at the account level, and assign it to the
   workspace whose URL you use for the connection. Materialize exchanges its
   credentials at that workspace's token endpoint, so a service principal
   without access to the workspace cannot authenticate.

2. Generate an **OAuth secret** for the service principal. This gives you a
   client ID (its application ID) and a client secret. Record the secret when it
   is shown; Databricks does not display it again.

3. Grant the service principal `READ METADATA` **on the metastore**. In
   **Catalog Explorer**, open the metastore, go to its **Permissions** tab, and
   grant `READ METADATA`, which lets Materialize read the metadata of the tables
   the sink commits against.

    This is a metastore-level grant, separate from the catalog and schema grants
    below. Materialize needs `READ METADATA` at both levels.

4. Grant the service principal the privileges Materialize needs **on the catalog
   and schema**. In a Databricks SQL editor, using the service principal's
   application ID as the grantee:

    ```sql
    GRANT USE CATALOG, READ METADATA ON CATALOG <catalog_name>
      TO `<application_id>`;

    GRANT USE SCHEMA, CREATE TABLE, MODIFY, SELECT, EXTERNAL USE SCHEMA
      ON SCHEMA <catalog_name>.<schema_name> TO `<application_id>`;
    ```

    | Privilege                   | Why Materialize needs it                                                                                       |
    | --------------------------- | -------------------------------------------------------------------------------------------------------------- |
    | `USE CATALOG`, `USE SCHEMA` | Allows access to the catalog and schema.                                                                       |
    | `READ METADATA`             | Read the metadata of the tables the sink commits against.                                                      |
    | `EXTERNAL USE SCHEMA`       | Read and write the schema's tables from an Iceberg REST client. Without it, every catalog request is rejected. |
    | `CREATE TABLE`              | Create the Iceberg table the first time the sink runs.                                                         |
    | `MODIFY`                    | Commit new snapshots as data changes.                                                                          |
    | `SELECT`                    | Read the table the sink writes to.                                                                             |

    Databricks restricts who may grant `EXTERNAL USE SCHEMA`. If the grant is
    rejected, ask the catalog owner or a metastore admin to run it. See
    [Databricks: Access Databricks tables from Apache Iceberg
    clients](https://docs.databricks.com/aws/en/external-access/iceberg).

5. If the catalog or schema stores its managed tables in an [external
   location](https://docs.databricks.com/aws/en/connect/unity-catalog/cloud-storage/external-locations),
   grant the service principal `EXTERNAL USE LOCATION` on that location as well:

    ```sql
    GRANT EXTERNAL USE LOCATION ON EXTERNAL LOCATION <location_name>
      TO `<application_id>`;
    ```

    Without it, Unity Catalog refuses to vend storage credentials for the
    table's data files, and the sink fails even though every catalog request
    succeeds. Catalogs using the metastore's own managed storage need no such
    grant. Like `EXTERNAL USE SCHEMA`, this grant is restricted to the location
    owner and metastore admins.

    The external location itself is backed by a Unity Catalog storage
    credential that Databricks, not Materialize, uses to reach your data: an
    IAM role on AWS, or an [Azure managed
    identity](https://learn.microsoft.com/azure/databricks/connect/unity-catalog/cloud-storage/azure-managed-identities)
    on a Databricks access connector on Azure. Materialize never holds it, so a
    sink to an Azure workspace needs no Azure credentials of its own.

## Create the Iceberg catalog connection in Materialize

{{< tabs >}}
{{< tab "Databricks on AWS" >}}
{{% include-example file="examples/create_connection"
example="example-iceberg-catalog-databricks-connection" %}}

Fill in the syntax elements as follows:

| Syntax element      | Value for Unity Catalog                                                                                           |
| ------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `URL`               | `https://<workspace>.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest`                                     |
| `WAREHOUSE`         | The name of the Unity Catalog catalog holding your tables. Unlike other catalogs, this is not a storage location. |
| `CREDENTIAL`        | A secret holding the service principal's `<client_id>:<client_secret>`.                                           |
| `OAUTH2 SERVER URL` | `https://<workspace>.cloud.databricks.com/oidc/v1/token`                                                          |
| `SCOPE`             | `all-apis`                                                                                                        |
| `ACCESS DELEGATION` | `'vended-credentials'`                                                                                            |
| `STORAGE PROVIDER`  | `'s3'`                                                                                                            |

{{</ tab >}}
{{< tab "Databricks on Azure" >}}
{{% include-example file="examples/create_connection"
example="example-iceberg-catalog-databricks-azure-connection" %}}

Fill in the syntax elements as follows:

| Syntax element      | Value for Unity Catalog                                                                                           |
| ------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `URL`               | `https://adb-<workspace_id>.<region_id>.azuredatabricks.net/api/2.1/unity-catalog/iceberg-rest`                   |
| `WAREHOUSE`         | The name of the Unity Catalog catalog holding your tables. Unlike other catalogs, this is not a storage location. |
| `CREDENTIAL`        | A secret holding the service principal's `<client_id>:<client_secret>`.                                           |
| `OAUTH2 SERVER URL` | `https://adb-<workspace_id>.<region_id>.azuredatabricks.net/oidc/v1/token`                                        |
| `SCOPE`             | `all-apis`                                                                                                        |
| `ACCESS DELEGATION` | `'vended-credentials'`                                                                                            |
| `STORAGE PROVIDER`  | `'adls'`                                                                                                          |

{{</ tab >}}
{{</ tabs >}}

`OAUTH2 SERVER URL`, `SCOPE`, and `ACCESS DELEGATION` are all required for Unity
Catalog. It serves its token endpoint on a path unrelated to the catalog URL,
does not grant the specification's `catalog` scope, and manages the storage
behind its tables without handing out long-lived credentials for it. See
[Storage access
delegation](/sql/create-connection/#iceberg-catalog-access-delegation) for what
`ACCESS DELEGATION` changes.

For the full syntax reference, see [`CREATE CONNECTION`: Iceberg
catalog](/sql/create-connection/#iceberg-catalog).

## Create the Iceberg sink in Materialize

Set the sink's `NAMESPACE` to the Unity Catalog schema you granted privileges
on.

{{% include-example file="examples/create_sink_iceberg" example="tutorial-create-sink-intro" %}}

### Append-only sinks {#append-only-sinks}

Unity Catalog tables accept only `MODE APPEND`, so the sink appends a row per
change rather than updating rows in place: `_mz_diff` is `+1` for an insertion
and `-1` for a deletion, and an update arrives as both. To recover the current
contents of the relation, group by the data columns and keep the groups whose
`_mz_diff` sums above zero. See [Append
mode](/sql/create-sink/iceberg/#append-mode) for the full change encoding.

{{% include-example file="examples/create_sink_iceberg" example="tutorial-create-sink-append-mode" %}}

## Considerations

### Commit interval tradeoffs {#commit-interval-tradeoffs}

{{% include-headless "/headless/iceberg-sinks/commit-interval-tradeoffs" %}}

### Exactly-once delivery

{{< include-from-yaml data="examples/create_sink_iceberg"
name="exactly-once-delivery" >}}

### Credential refresh

The OAuth2 token Materialize exchanges its credentials for is short-lived, as
are the storage credentials Unity Catalog vends. Materialize refreshes both while
the sink runs, so a long-running sink needs no intervention. Rotating the service
principal's OAuth secret in Databricks does require updating the Materialize
secret:

```mzsql
ALTER SECRET databricks_oauth AS '<client_id>:<new_client_secret>';
```

### Type mapping

{{% include-headless
  "/headless/iceberg-sinks/type-mapping" %}}

### Limitations

- Materialize does not create schemas. The Unity Catalog schema named by the
  sink's `NAMESPACE` must already exist.

- Materialize can only sink into _managed_ Iceberg tables. Foreign Iceberg
  tables and Delta tables are read-only through the Iceberg REST catalog.

- Only `MODE APPEND` sinks are supported. `MODE UPSERT` expresses retractions as
  Iceberg equality delete files, which Unity Catalog managed tables do not
  accept.

{{% include-headless "/headless/iceberg-sinks/limitations-list" %}}

## Troubleshooting

If the sink reports an error, start with the sink's own status:

```mzsql
SELECT name, error FROM mz_internal.mz_sink_statuses WHERE name = '<sink_name>';
```

| Error                                                                       | Cause                                                                                                                                                                                                                                           |
| --------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Token exchange failures                                                     | `OAUTH2 SERVER URL` or `SCOPE` does not match what the workspace expects, the service principal is not assigned to the workspace, or its OAuth secret has been rotated or revoked.                                                              |
| Authentication failures on every catalog request                            | External data access is not enabled on the metastore, or the service principal is missing `READ METADATA` on the metastore or `EXTERNAL USE SCHEMA` on the schema.                                                                              |
| A namespace-not-found error when the sink starts                            | The schema named by `NAMESPACE` does not exist, or the service principal cannot see it.                                                                                                                                                         |
| Storage errors once the sink is running                                     | `ACCESS DELEGATION = 'vended-credentials'` is not set on the connection, or the catalog uses an external location the service principal lacks `EXTERNAL USE LOCATION` on. Unity Catalog vends credentials as the only way to reach its storage. |
| Storage errors on an Azure workspace, with every catalog request succeeding | `STORAGE PROVIDER = 'adls'` is missing from the connection, so Materialize is addressing ADLS as though it were S3.                                                                                                                             |

{{% include-headless "/headless/iceberg-sinks/troubleshooting" %}}

## Related pages

- [`CREATE SINK`](/sql/create-sink/iceberg)
- [`CREATE CONNECTION`](/sql/create-connection)
- [Storage access delegation](/sql/create-connection/#iceberg-catalog-access-delegation)
- [Databricks: Access Databricks tables from Apache Iceberg clients](https://docs.databricks.com/aws/en/external-access/iceberg)
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
