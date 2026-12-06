---
headless: true
# Generated from the spanner connector's option specs by
# `REWRITE=1 cargo test -p mz-source-connectors --test option_docs`. Do not edit.
---

Options of `CREATE CONNECTION ... TO spanner`:

| Option | Type | Default | Description |
|---|---|---|---|
| `PROJECT` | text | Required | The ID of the Google Cloud project that contains the Spanner instance. |
| `INSTANCE` | text | Required | The ID of the Spanner instance. |
| `DATABASE` | text | Required | The ID of the Spanner database. GoogleSQL and PostgreSQL dialect databases are both supported. |
| `CREDENTIALS` | secret |  | A secret containing a Google Cloud service account key in JSON format. The service account needs read access to the database, for example through the `roles/spanner.databaseReader` role. To detect tables that are dropped and recreated upstream, it also needs the `spanner.databaseOperations.list` permission on the instance, for example through the `roles/spanner.viewer` role. Create the secret with `decode('<base64 of the key file>', 'base64')`: the key as a string literal fails with "could not evaluate secret value". Set exactly one of `CREDENTIALS` and `EMULATOR HOST`. |

Options of `CREATE SOURCE ... FROM spanner`:

| Option | Type | Default | Description |
|---|---|---|---|
| `CHANGE STREAM` | text | Required | The change stream to read. Materialize can ingest only the tables and columns it tracks. It must use `value_capture_type = 'NEW_ROW'` or `'NEW_ROW_AND_OLD_VALUES'`, must not exclude inserts, updates, deletes or TTL deletes, and must not set `allow_txn_exclusion`. Its `retention_period` bounds how long the source can be down or fall behind before it must be recreated. |
