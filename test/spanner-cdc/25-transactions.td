# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Upstream transactions become visible atomically, across tables and at
# thousands of rows.
#
# The tables retain history, and the end of the file subscribes to views of
# invariant violations from the earliest retained time, so an intermediate
# state that was visible at any Materialize timestamp fails the test, not just
# the final one.
#
# NOTE: On the emulator every transaction lands in one change stream partition
# (number_of_partitions_in_transaction is always 1), so transactions that span
# partitions need real Spanner.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db recreate=true

$ spanner-ddl name=spanner
CREATE TABLE Accounts (id INT64 NOT NULL, balance INT64 NOT NULL) PRIMARY KEY (id)
CREATE TABLE Ledger (seq INT64 NOT NULL, from_id INT64 NOT NULL, to_id INT64 NOT NULL, amount INT64 NOT NULL) PRIMARY KEY (seq)
CREATE TABLE Counter (id INT64 NOT NULL, n INT64 NOT NULL) PRIMARY KEY (id)
CREATE TABLE BigA (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE TABLE BigB (id INT64 NOT NULL, v STRING(MAX)) PRIMARY KEY (id)
CREATE CHANGE STREAM mz_stream FOR ALL OPTIONS (value_capture_type = 'NEW_ROW')

$ spanner-execute name=spanner
INSERT INTO Accounts (id, balance) SELECT x, 100 FROM UNNEST(GENERATE_ARRAY(0, 9)) AS x
INSERT INTO Counter (id, n) VALUES (0, 0)

> CREATE CONNECTION spanner_conn TO SPANNER (PROJECT = 'test-project', INSTANCE = 'test-instance', DATABASE = 'test-db', EMULATOR HOST = '${testdrive.spanner-emulator-host}')

> CREATE SOURCE spanner_src FROM SPANNER CONNECTION spanner_conn (CHANGE STREAM = 'mz_stream')

> CREATE TABLE accounts FROM SOURCE spanner_src (REFERENCE "Accounts") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE ledger FROM SOURCE spanner_src (REFERENCE "Ledger") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE counter FROM SOURCE spanner_src (REFERENCE "Counter") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE big_a FROM SOURCE spanner_src (REFERENCE "BigA") WITH (RETAIN HISTORY = FOR '1h')
> CREATE TABLE big_b FROM SOURCE spanner_src (REFERENCE "BigB") WITH (RETAIN HISTORY = FOR '1h')

# Every transfer moves money between two accounts and appends to the ledger,
# so each balance must equal 100 plus its ledger flow, and the counter must
# equal the ledger's length, at every timestamp.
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
  SELECT 'total', sum(balance) FROM accounts HAVING sum(balance) <> 1000

# BigA and BigB always change together, all rows at once.
> CREATE VIEW big_violations AS
  SELECT 'sizes' AS kind, a.n AS detail
    FROM (SELECT count(*) AS n FROM big_a) a, (SELECT count(*) AS n FROM big_b) b
    WHERE a.n <> b.n OR a.n NOT IN (0, 5000)
  UNION ALL
  SELECT 'mixed a', count(DISTINCT v) FROM big_a HAVING count(DISTINCT v) > 1
  UNION ALL
  SELECT 'mixed b', count(DISTINCT v) FROM big_b HAVING count(DISTINCT v) > 1
  UNION ALL
  SELECT 'a and b differ', a.id FROM big_a a JOIN big_b b ON a.id = b.id WHERE a.v <> b.v

> SELECT count(*), sum(balance) FROM accounts
10 1000

$ spanner-execute name=spanner repeat=50
UPDATE Counter SET n = n + 1 WHERE id = 0
UPDATE Accounts SET balance = balance - (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n, 10) FROM Counter WHERE id = 0)
UPDATE Accounts SET balance = balance + (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n * 7 + 3, 10) FROM Counter WHERE id = 0)
INSERT INTO Ledger (seq, from_id, to_id, amount) SELECT n, MOD(n, 10), MOD(n * 7 + 3, 10), MOD(n, 7) + 1 FROM Counter WHERE id = 0

> SELECT n FROM counter
50

> SELECT count(*), count(DISTINCT seq), min(seq), max(seq) FROM ledger
50 50 1 50

> SELECT sum(balance) FROM accounts
1000

> SELECT * FROM violations

# 5,000 rows in each of two tables, then every row updated, then every row
# deleted, each in one transaction.
$ spanner-execute name=spanner
INSERT INTO BigA (id, v) SELECT x, 'v1' FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS x
INSERT INTO BigB (id, v) SELECT x, 'v1' FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS x

> SELECT count(*), count(DISTINCT id) FROM big_a
5000 5000

$ spanner-execute name=spanner
UPDATE BigA SET v = 'v2' WHERE true
UPDATE BigB SET v = 'v2' WHERE true

> SELECT v, count(*) FROM big_b GROUP BY v
v2 5000

$ spanner-execute name=spanner
DELETE FROM BigA WHERE true
DELETE FROM BigB WHERE true

> SELECT count(*) FROM big_a
0

$ spanner-execute name=spanner
INSERT INTO BigA (id, v) SELECT x, 'v3' FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS x
INSERT INTO BigB (id, v) SELECT x, 'v3' FROM UNNEST(GENERATE_ARRAY(1, 5000)) AS x

> SELECT count(*) FROM big_b WHERE v = 'v3'
5000

# Replay the retained history: no violation may ever have been visible. A
# retry would read further along the cursor and could hide a violation, so
# this must pass on the first try.
$ set-max-tries max-tries=1

> BEGIN

> DECLARE history CURSOR FOR SUBSCRIBE (SELECT * FROM violations UNION ALL SELECT * FROM big_violations) AS OF AT LEAST 0

> FETCH ALL history WITH (timeout = '10s')

> COMMIT

$ set-max-tries max-tries=18446744073709551615
