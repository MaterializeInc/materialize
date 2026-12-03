# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# A steady write load for over a minute, long enough for change stream
# partitions to end and hand over to their children while transactions keep
# committing. No transaction may be lost, repeated or split across the
# handover.
#
# NOTE: This relies on the emulator retiring partition tokens every 20 to 40
# seconds. The `partition-churn` workflow shortens that further with
# --override_change_stream_partition_token_alive_seconds. Real Spanner splits
# and merges partitions with load instead, and only rarely at this scale.

$ set-sql-timeout duration=300s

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

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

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

> SELECT count(*) FROM accounts
10

# 700 transfers 100ms apart take at least 70 seconds.
$ spanner-execute name=spanner repeat=700 interval=100ms
UPDATE Counter SET n = n + 1 WHERE id = 0
UPDATE Accounts SET balance = balance - (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n, 10) FROM Counter WHERE id = 0)
UPDATE Accounts SET balance = balance + (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n * 7 + 3, 10) FROM Counter WHERE id = 0)
INSERT INTO Ledger (seq, from_id, to_id, amount) SELECT n, MOD(n, 10), MOD(n * 7 + 3, 10), MOD(n, 7) + 1 FROM Counter WHERE id = 0

> SELECT n FROM counter
700

> SELECT count(*), count(DISTINCT seq), min(seq), max(seq), sum(amount) FROM ledger
700 700 1 700 2800

> SELECT sum(balance) FROM accounts
1000

> SELECT * FROM violations

$ set-max-tries max-tries=1

> BEGIN

> DECLARE history CURSOR FOR SUBSCRIBE (SELECT * FROM violations) AS OF AT LEAST 0

> FETCH ALL history WITH (timeout = '10s')

> COMMIT

$ set-max-tries max-tries=18446744073709551615
