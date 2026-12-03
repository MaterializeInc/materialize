---
headless: true
# Generated from the grpc connector's option specs by
# `REWRITE=1 cargo test -p mz-source-connectors --test option_docs`. Do not edit.
---

Options of `CREATE CONNECTION ... TO grpc`:

| Option | Type | Default | Description |
|---|---|---|---|
| `TOKEN` | secret |  | A secret containing a token that Materialize sends to the connector server as `authorization: Bearer <token>` with every call. |

Options of `CREATE SOURCE ... FROM grpc`:

| Option | Type | Default | Description |
|---|---|---|---|
| `CONFIG` | text |  | JSON that Materialize passes to the connector server unchanged, as the `CONFIG` option of the source. |
