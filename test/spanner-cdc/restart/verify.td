# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Every transfer of workload.td arrived exactly once, and no intermediate
# state that broke an invariant was ever visible.

$ set-sql-timeout duration=300s

> SELECT n FROM counter
600

> SELECT count(*), count(DISTINCT seq), min(seq), max(seq), sum(amount) FROM ledger
600 600 1 600 2400

> SELECT sum(balance) FROM accounts
1000

> SELECT * FROM violations

> SELECT status FROM mz_internal.mz_source_statuses WHERE name = 'spanner_src'
running

# A retry would read further along the cursor and could hide a violation.
$ set-max-tries max-tries=1

> BEGIN

> DECLARE history CURSOR FOR SUBSCRIBE (SELECT * FROM violations) AS OF AT LEAST 0

> FETCH ALL history WITH (timeout = '10s')

> COMMIT

$ set-max-tries max-tries=18446744073709551615

# The source keeps ingesting after the restarts.
$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db

$ spanner-execute name=spanner
UPDATE Counter SET n = n + 1 WHERE id = 0
UPDATE Accounts SET balance = balance - (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n, 10) FROM Counter WHERE id = 0)
UPDATE Accounts SET balance = balance + (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n * 7 + 3, 10) FROM Counter WHERE id = 0)
INSERT INTO Ledger (seq, from_id, to_id, amount) SELECT n, MOD(n, 10), MOD(n * 7 + 3, 10), MOD(n, 7) + 1 FROM Counter WHERE id = 0

> SELECT n FROM counter
601

> SELECT * FROM violations
