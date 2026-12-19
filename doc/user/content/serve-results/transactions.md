---
title: "Avoid unnecessary transaction blocks"
description: "When you need a transaction block in Materialize, what queries in a transaction block cost, how to turn on autocommit, and how to choose a cluster without a transaction block."
menu:
  main:
    name: "Avoid unnecessary transaction blocks"
    parent: serve-results
    identifier: 'serve-results-transactions'
    weight: 17
---

Use a transaction block (`BEGIN ... COMMIT`) only where you need one: in
Materialize, queries in a transaction block have
[costs](#what-queries-in-a-transaction-block-cost) that a query sent on its own
doesn't have. Such a query runs as its own transaction, so it needs no `BEGIN`
and `COMMIT`. Statements that you send together in one query string also run as
one transaction, with most of the costs of a transaction block.

## When you need a transaction block

- To run several queries as of the same timestamp, for example to read several
  indexes consistently. See [Read-only
  transactions](/sql/begin/#read-only-transactions).
- To read a [`SUBSCRIBE`](/sql/subscribe/#subscribing-with-fetch) through a
  cursor. `DECLARE ... CURSOR FOR SUBSCRIBE` and the `FETCH` statements that
  read the cursor must run in a transaction block.
- To run certain DDL statements together, for example to create several tables
  from a source in one transaction. See [DDL-only
  transactions](/sql/begin/#ddl-only-transactions).

You don't need a transaction block to run a query on a specific cluster. See
[Choose a cluster without a transaction
block](#choose-a-cluster-without-a-transaction-block).

## What queries in a transaction block cost

Queries in a transaction block have the following costs:

- **Lower throughput.** Running queries in transaction blocks lowers the maximum
  number of queries per second that Materialize can answer.
- **Blocking during source stalls.** A transaction that reads data from a
  stalled source can block, even under the `serializable` isolation level. See
  [Avoid explicit
  transactions](/serve-results/source-stalls/#avoid-explicit-transactions).
- **Results as of the first query.** The first query determines the
  transaction's timestamp, and every query in the transaction returns results as
  of that timestamp, even after the data has changed.
- **Fewer objects to query.** The first query also determines the objects that
  the transaction can read: all objects in the schemas that the first query
  references, plus some system catalog objects. Queries that read other objects
  fail with a [same timedomain error](/sql/begin/#same-timedomain-error). To
  read several schemas, reference all of them in the first query.
- **Higher memory usage.** Materialize holds back compaction of all objects that
  the transaction can read until the transaction ends. In a long-running
  transaction, holding back compaction can increase memory usage.
- **Closed when idle.** Materialize closes a session that stays idle in a
  transaction for longer than the value of the
  `idle_in_transaction_session_timeout` [configuration
  parameter](/sql/show/#other-configuration-parameters) (2 minutes by default).

A transaction that reads a `SUBSCRIBE` through a cursor has none of these costs,
except the idle timeout: its session is closed when the session stays idle
between `FETCH` statements for longer than the timeout. During a source stall,
such a transaction behaves like any `SUBSCRIBE`. See [Behavior by query shape
and isolation
level](/serve-results/source-stalls/#behavior-by-query-shape-and-isolation-level).

## Turn on autocommit

Turn on autocommit in your client library. With autocommit on, the library
doesn't wrap what you execute in `BEGIN` and `COMMIT`. For example, these
settings turn on autocommit in Python:

- `psycopg2`: `conn.autocommit = True`.
- `psycopg3`: `psycopg.connect(dsn, autocommit=True)`.
- SQLAlchemy: `create_engine(url, isolation_level="AUTOCOMMIT")`.

For complete examples, see the [Python
cheatsheet](/serve-results/client-libraries/python/#connect). For other client
libraries and tools, check the documentation of their autocommit setting.

With autocommit off, some client libraries send `BEGIN` before your first
statement and keep the transaction block open until you commit or roll back. All
later queries on that connection then run in that transaction block, with the
costs above. Committing after each query keeps the transaction blocks short, but
every query then runs in its own transaction block, which lowers throughput and
can block during source stalls.

### Find transaction blocks in the activity log

To find which applications run transaction blocks, count the statements in
[`mz_recent_activity_log`](/sql/system-catalog/mz_internal/#mz_recent_activity_log)
that start a transaction block:

```mzsql
SELECT application_name, count(*) AS transaction_blocks
FROM mz_internal.mz_recent_activity_log
WHERE statement_type = 'start_transaction'
    AND began_at > now() - INTERVAL '1 hour'
GROUP BY application_name
ORDER BY transaction_blocks DESC;
```

```nofmt
 application_name | transaction_blocks
------------------+--------------------
 my_app           |                  3
```

Read the result as a signal of which applications run transaction blocks, not as
exact numbers or a complete list:

- The activity log may contain only a sample of the statements. For how the log
  is sampled and who can query it, see
  [`mz_recent_activity_log`](/sql/system-catalog/mz_internal/#mz_recent_activity_log).
- Query strings with several statements and no `BEGIN` don't show up at all,
  because the query counts only the statements that start a transaction block.

The query groups the statements by `application_name`, so give each application
its own name.

## Choose a cluster without a transaction block

To run queries on a specific cluster, set the cluster once for each connection,
when the connection opens. (If your application uses several clusters, use one
pool of connections per cluster.) You can set the cluster in these ways:

- As the default of the role that your application connects as, with
  [`ALTER ROLE`](/sql/alter-role/): `ALTER ROLE <role> SET cluster = <cluster>`.
  A role default needs no change in the application. (Connections that are
  already open keep their cluster, so the default takes effect as your
  connection pool opens new connections.)
- In the connection string, with the `options` parameter:
  `options=--cluster=<cluster>` (in a URL, `options=--cluster%3D<cluster>`). See
  [Runtime connection
  parameters](/serve-results/sql-clients/#runtime-connection-parameters).
- In client libraries that let you pass extra connection parameters, as a
  `cluster` parameter. For example, in
  [postgres.js](https://github.com/porsager/postgres): `postgres(url, {
  connection: { cluster: '<cluster>' } })`. Libraries based on libpq, such as
  `psycopg2`, reject a `cluster` parameter, so use `options` there.
- With `SET cluster = <cluster>` sent on its own right after a connection opens,
  before the connection runs any queries.

Don't choose the cluster by running `SET cluster` together with each query,
either in a transaction block (`BEGIN; SET cluster = ...; SELECT ...; COMMIT`)
or in one query string (`SET cluster = ...; SELECT ...`). With either form,
every query runs in a transaction together with `SET cluster`, which lowers
throughput and can block during source stalls. This pattern often comes from
client libraries that keep a pool of connections: the pool can run each query on
a different connection, so a `SET cluster` sent on its own before a query
doesn't reliably apply to that query.

If you connect through PgBouncer, see [Choose a cluster through
PgBouncer](/serve-results/connection-pooling/#choose-a-cluster-through-pgbouncer).

## Related pages

- [`BEGIN`](/sql/begin/)
- [Isolation levels](/serve-results/isolation-level/)
- [Serve results during source stalls](/serve-results/source-stalls/)
- [Connection pooling](/serve-results/connection-pooling/)
- [Python cheatsheet](/serve-results/client-libraries/python/)
