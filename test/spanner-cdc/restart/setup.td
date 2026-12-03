# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# The source for the restart workflows, in the cluster named by --var=cluster.
# Every transfer moves money between two accounts and appends to the ledger,
# so the views below must stay empty at every timestamp, whatever restarts in
# between.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enabled_source_connectors = 'spanner'
ALTER SYSTEM SET enable_logical_compaction_window = true

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Accounts (id INT64 NOT NULL, balance INT64 NOT NULL) PRIMARY KEY (id)
CREATE TABLE Ledger (seq INT64 NOT NULL, from_id INT64 NOT NULL, to_id INT64 NOT NULL, amount INT64 NOT NULL) PRIMARY KEY (seq)
CREATE TABLE Counter (id INT64 NOT NULL, n INT64 NOT NULL) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Accounts (id, balance) SELECT x, 100 FROM UNNEST(GENERATE_ARRAY(0, 9)) AS x
INSERT INTO Counter (id, n) VALUES (0, 0)

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src IN CLUSTER ${arg.cluster} FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE accounts FROM SOURCE spanner_src (REFERENCE "Accounts") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE ledger FROM SOURCE spanner_src (REFERENCE "Ledger") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE counter FROM SOURCE spanner_src (REFERENCE "Counter") WITH (RETAIN HISTORY = FOR '1h')

> CREATE VIEW ledger_flow AS
  SELECT id, sum(delta) AS delta FROM (
    SELECT from_id AS id, -amount AS delta FROM ledger
    UNION ALL
    SELECT to_id AS id, amount AS delta FROM ledger
  ) GROUP BY id

> CREATE VIEW violations AS
  SELECT 'balance' AS kind, a.id AS detail
    FROM accounts a LEFT JOIN ledger_flow f ON a.id = f.id
    WHERE a.balance <> 100 + coalesce(f.delta, 0)
  UNION ALL
  SELECT 'counter', c.n FROM counter c, (SELECT count(*) AS n FROM ledger) l WHERE c.n <> l.n
  UNION ALL
  SELECT 'gap', max(seq) FROM ledger HAVING max(seq) <> count(*)
  UNION ALL
  SELECT 'total', sum(balance) FROM accounts HAVING sum(balance) <> 1000

> SELECT count(*), sum(balance) FROM accounts
10 1000
