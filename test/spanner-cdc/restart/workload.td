# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# 600 transfers 100ms apart, so at least a minute of commits while the
# workflow restarts Materialize underneath. This file runs only Spanner
# commands, so it keeps going while Materialize is down.

$ spanner-connect name=spanner project=test-project instance=test-instance database=test-db

$ spanner-execute name=spanner repeat=600 interval=100ms
UPDATE Counter SET n = n + 1 WHERE id = 0
UPDATE Accounts SET balance = balance - (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n, 10) FROM Counter WHERE id = 0)
UPDATE Accounts SET balance = balance + (SELECT MOD(n, 7) + 1 FROM Counter WHERE id = 0) WHERE id = (SELECT MOD(n * 7 + 3, 10) FROM Counter WHERE id = 0)
INSERT INTO Ledger (seq, from_id, to_id, amount) SELECT n, MOD(n, 10), MOD(n * 7 + 3, 10), MOD(n, 7) + 1 FROM Counter WHERE id = 0
