---
headless: true
---

The setting takes effect on the next connection. Once it is active:

- Queries that reference system catalog objects fail with a permission error,
  for example `access to system object mz_clusters is restricted`. This
  includes objects in `mz_catalog`, `mz_internal`, `mz_introspection`,
  `pg_catalog`, and `information_schema`.
- `SHOW` commands that list objects, such as `SHOW CLUSTERS`, also fail,
  because they read the system catalog.
- Built-in functions that read the system catalog also fail, for example
  `pg_has_role`. Views that filter rows by the session's roles should use
  `mz_session_role_memberships()` instead. See [Fine-grained access
  control](/security/fine-grained-access-control/#resolve-the-sessions-roles).
- Data product discovery (__TOOLS__) continues to work. The `query` tool still
  reads the user objects that the role has privileges on.
- Only a superuser can set or remove the setting. The role cannot turn it off
  for itself, and neither can a query that an agent writes. In Cloud, an
  Organization Admin is a superuser.
