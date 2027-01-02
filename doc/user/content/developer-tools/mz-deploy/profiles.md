---
title: "Profiles"
description: "Configure multiple environments with profiles, variables, and file overrides."
menu:
  main:
    parent: manage-mz-deploy
    weight: 60
    identifier: "mz-deploy-profiles"
    name: "Profiles"
aliases:
  - /manage/mz-deploy/profiles/
---

Profiles let you target different Materialize environments (staging, production)
from the same project. Each profile defines connection details and can customize
cluster sizes, connection hosts, and secret resolution.

## Multiple profiles

Define profiles in `profiles.toml`. Each section header is a profile name:

```toml
[default]
host = "localhost"
port = 6875
username = "materialize"

[staging]
host = "staging.example.com"
username = "deploy_bot"
password = "${STAGING_PASSWORD}"

[production]
host = "production.example.com"
username = "deploy_bot"
password = "${PROD_PASSWORD}"
```

The active profile is resolved in this order:

1. The `--profile` flag on the command line.
2. The `MZ_DEPLOY_PROFILE` environment variable.
3. The per-checkout default recorded by `mz-deploy profile set`.

Each developer on a team sets their own default without touching shared
configuration:

```bash
mz-deploy profile list         # show every profile and which one is active
mz-deploy profile set staging  # record `staging` as the default for this checkout
mz-deploy profile current      # confirm what will be used and where it came from
```

## Built-in emulator profile

A profile named `emulator` is always available, even before you write a
`profiles.toml`. It connects to a local Materialize emulator on `localhost:6875`
as user `materialize`, so you can deploy against the emulator with no
configuration:

```bash
mz-deploy stage --profile emulator
```

Defining your own `emulator` profile in `profiles.toml` overrides the built-in.

## Password resolution

The `password` field in `profiles.toml` supports `${VAR_NAME}` substitution.
Variables are expanded at connection time, so you never need to store secrets in
the file itself.

You can also override the password for any profile with the environment variable
`MZ_PROFILE_<NAME>_PASSWORD`, where the profile name is uppercased. This takes
precedence over the value in `profiles.toml`.

```bash
export MZ_PROFILE_STAGING_PASSWORD="my-secret"
```

If authentication is turned off on a self-managed deployment, omit `password`
from the profile.

## TLS

Two optional fields control TLS: `sslmode` and `sslrootcert`.

`sslmode` accepts the following values, which behave as they do in
[libpq](https://www.postgresql.org/docs/current/libpq-ssl.html#LIBPQ-SSL-PROTECTION):

| Value         | Encrypt    | Verify certificate chain | Verify hostname |
|---------------|------------|--------------------------|-----------------|
| `disable`     | No         | No                       | No              |
| `prefer`      | If offered | No                       | No              |
| `require`     | Yes        | No                       | No              |
| `verify-ca`   | Yes        | Yes                      | No              |
| `verify-full` | Yes        | Yes                      | Yes             |

If you don't set `sslmode`, mz-deploy uses `prefer` for loopback hosts
(`localhost`, `127.0.0.0/8`, `::1`) and `require` for every other host.

{{< note >}}
If your self-managed deployment has TLS turned off and you connect to it through
a non-loopback host, set `sslmode = "disable"`. Otherwise, the default
`require` fails to connect.

```toml
[default]
host = "10.0.28.138"
port = 31798
username = "materialize"
sslmode = "disable"
```
{{< /note >}}

`sslrootcert` is an optional path to a CA bundle in PEM format, used only by
`verify-ca` and `verify-full`. When set, it is the only trusted CA. When unset,
`verify-full` uses the platform's root certificates, and `verify-ca` fails.

```toml
[staging]
host = "mz.internal.example.com"
username = "deploy_bot"
password = "${STAGING_PASSWORD}"
sslmode = "verify-full"
sslrootcert = "/etc/ssl/internal-ca.pem"
```

`mz-deploy sql` passes the same settings to `psql`.

## Profile suffixes

Set `profile_suffix` in `project.toml` to rename databases and clusters when
deploying with a particular profile:

```toml
[profiles.staging]
profile_suffix = "_staging"
```

With this configuration, `materialize` becomes `materialize_staging` and `orders`
becomes `orders_staging`. The suffix also rewrites `IN CLUSTER` references in
views, sources, sinks, and indexes.

Note that the suffix includes the delimiter — write `"_staging"`, not
`"staging"`.

When you combine a profile suffix with the staging deploy suffix, the names
stack: `foo` becomes `foo_staging`, then `foo_staging_a1b2c3d`.

## SQL variables

Variables parameterize values in your SQL files. Define them in `project.toml`.
The top-level `[variables]` section applies to every profile, and a profile can
override its values or add more:

```toml
[variables]
compute_cluster = "compute"
currency = "USD"

[staging.variables]
compute_cluster = "staging_compute"
```

Here `staging` uses its own `compute_cluster` and the shared `currency`.

Reference variables in SQL using psql-compatible syntax:

```sql
-- models/materialize/public/order_summary.sql
CREATE MATERIALIZED VIEW order_summary
    IN CLUSTER :"compute_cluster" AS
SELECT ...;
```

Three substitution forms are available:

- `:var` — raw value, inserted as-is.
- `:'var'` — single-quoted string with escaping.
- `:"var"` — double-quoted identifier with escaping.

Variables resolve before SQL parsing. If a SQL file references a variable that is
defined neither in `[variables]` nor for the active profile, compilation fails with an error.

## Per-profile file overrides

For objects that differ structurally across environments, use file overrides.
Name the variant file `name#<profile>.sql`.

```nofmt
models/materialize/public/pg_conn.sql
models/materialize/public/pg_conn#staging.sql
```

```sql
-- models/materialize/public/pg_conn.sql (production)
CREATE CONNECTION pg_conn TO POSTGRES (
    HOST 'prod-replica.internal',
    DATABASE 'app',
    USER SECRET pg_user,
    PASSWORD SECRET pg_password,
    SSL MODE 'require'
);
```

```sql
-- models/materialize/public/pg_conn#staging.sql
CREATE CONNECTION pg_conn TO POSTGRES (
    HOST 'staging-replica.internal',
    DATABASE 'app',
    USER SECRET pg_user,
    PASSWORD SECRET pg_password,
    SSL MODE 'require'
);
```

Resolution rules:

- When the active profile matches a variant, that variant wins. Otherwise
  `mz-deploy` uses the default file.
- The variant replaces the entire file, including indexes, grants, comments,
  and unit tests.
- All variants must share the same primary statement type.
- If no variant matches and there is no default file, the object does not exist
  in that profile.

File overrides apply to every object in `models/`, and to `clusters/`, `roles/`,
and `network-policies/`.

### Views with different logic per region

Views and materialized views can have overrides too. Use them when the business
rules behind an object differ by region but its consumers expect the same
columns everywhere.

[`mz-deploy compile`](/developer-tools/mz-deploy/local-development/#compile-and-validate)
checks every profile and fails if the variants of an object differ in column names,
types, or order. If a region lacks a column, select a typed `NULL` for it.

## Per-profile secret configuration

You can configure which AWS profile is used when resolving `aws_secret()`
providers:

```toml
[profiles.production.security]
aws_profile = "prod-account"

[profiles.staging.security]
aws_profile = "staging-account"
```

The `aws_profile` setting controls which AWS profile is used at secret-resolution
time. Different environments can pull secrets from different AWS accounts.
