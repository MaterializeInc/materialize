---
title: "CREATE SOURCE: Spanner"
description: "Connecting Materialize to a Spanner database for Change Data Capture (CDC)."
pagerank: 40
menu:
  main:
    parent: 'create-source'
    identifier: cs_spanner
    name: Spanner
    weight: 35
---

{{< private-preview />}}

`CREATE SOURCE` connects Materialize to a Spanner database and reads a [change
stream](https://docs.cloud.google.com/spanner/docs/change-streams) of it. After
the source is created, you create a table in Materialize for each upstream
table to ingest with [`CREATE TABLE FROM SOURCE`](/sql/create-table/).

## Prerequisites

- The database uses the GoogleSQL dialect.
- The database has a change stream that watches the tables to ingest. The
  change stream must set `value_capture_type = 'NEW_ROW_AND_OLD_VALUES'` and
  must not set `exclude_insert`, `exclude_update`, `exclude_delete`,
  `exclude_ttl_deletes` or `allow_txn_exclusion`:

  ```sql
  CREATE CHANGE STREAM materialize_stream
  FOR orders, customers
  OPTIONS (value_capture_type = 'NEW_ROW_AND_OLD_VALUES');
  ```

- The identity of the [Spanner connection](/sql/create-connection/#spanner) can
  read the database and the change stream, for example through the Cloud
  Spanner Database Reader role (`roles/spanner.databaseReader`).

## Syntax

{{% include-syntax file="examples/create_source_spanner" example="syntax" %}}

## Ingesting data

A source ingests no data by itself. Create a table for each upstream table,
and reference the upstream table by name:

```mzsql
CREATE TABLE orders FROM SOURCE spanner_source (REFERENCE orders);
```

An upstream table in a named schema is referenced as `<schema>.<table>`. You
can create several tables that reference the same upstream table.

Materialize first reads a snapshot of the table and then applies the changes
from the change stream. Each transaction in Spanner is applied atomically.
The snapshot of a table must finish within the
[`version_retention_period`](https://docs.cloud.google.com/spanner/docs/pitr)
of the database, which defaults to one hour.

A column that the change stream does not watch is left out of the table.

### Supported types

| Spanner type | Materialize type |
|--------------|------------------|
| `BOOL` | [`boolean`](/sql/types/boolean/) |
| `INT64`, `ENUM` | [`bigint`](/sql/types/integer/) |
| `FLOAT32` | [`real`](/sql/types/float/) |
| `FLOAT64` | [`double precision`](/sql/types/float/) |
| `NUMERIC` | [`numeric`](/sql/types/numeric/) |
| `STRING` | [`text`](/sql/types/text/) |
| `BYTES`, `PROTO` | [`bytea`](/sql/types/bytea/) |
| `DATE` | [`date`](/sql/types/date/) |
| `TIMESTAMP` | [`timestamp with time zone`](/sql/types/timestamp/), truncated to microseconds |
| `JSON` | [`jsonb`](/sql/types/jsonb/) |
| `UUID` | [`uuid`](/sql/types/uuid/) |
| `ARRAY<T>` | [array](/sql/types/array/) of the type of `T` |

To ingest a column of a type that has a text form as
[`text`](/sql/types/text/), name it in the `TEXT COLUMNS` option. To leave a
column out, name it in the `EXCLUDE COLUMNS` option:

```mzsql
CREATE TABLE orders FROM SOURCE spanner_source (REFERENCE orders)
WITH (TEXT COLUMNS (details), EXCLUDE COLUMNS (internal_note));
```

### Monitoring source progress

The source itself is a relation that reports **ingestion progress**:

Field                     | Type                           | Details
--------------------------|--------------------------------|--------------
`commit_timestamp_micros` | [`uint8`](/sql/types/uint/)    | The commit timestamp up to which the source has read the change stream, in microseconds since the Unix epoch.

```mzsql
SELECT commit_timestamp_micros FROM <src_name>;
```

The source reports progress once it has at least one table.

## Handling upstream operations

Spanner does not announce schema changes in a change stream. Materialize
detects a change from the first row written after it.

- A column added to an upstream table is ignored. To ingest it, create a new
  table from the source.
- If a column that a table ingests is dropped or changes its type, the table
  goes into an error state. Other tables of the source are not affected. To
  recover, drop the table and create it again.
- If the change stream stops watching a table or a column that Materialize
  ingests, Materialize no longer receives its changes.

If the source is down for longer than the `retention_period` of the change
stream, which defaults to one day, the changes it missed are gone. The tables
of the source go into an error state, and the source must be created again.

## Example

```mzsql
CREATE CONNECTION gcp_connection TO GCP (
    WORKLOAD IDENTITY PROVIDER = 'projects/123456789012/locations/global/workloadIdentityPools/materialize/providers/aws'
);

CREATE CONNECTION spanner_connection TO SPANNER (
    PROJECT 'my-project',
    INSTANCE 'my-instance',
    DATABASE 'my-database',
    GCP CONNECTION gcp_connection
);

CREATE SOURCE spanner_source
    FROM SPANNER CONNECTION spanner_connection (CHANGE STREAM 'materialize_stream');

CREATE TABLE orders FROM SOURCE spanner_source (REFERENCE orders);
```

## Related pages

- [`CREATE CONNECTION`](/sql/create-connection/#spanner)
- [`CREATE TABLE`](/sql/create-table/)
- [`CREATE SOURCE`](../)
