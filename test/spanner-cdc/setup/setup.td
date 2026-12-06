# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Runs before every file. Testdrive runs ALTER SYSTEM RESET ALL at the start
# of every file, so the connector gate must be a default environmentd started
# with (mzcompose.py and run-local.sh say how). Fail fast if it is not.

$ set-max-tries max-tries=1

> CREATE CONNECTION gate_check TO SPANNER (PROJECT = 'p', INSTANCE = 'i', DATABASE = 'd', EMULATOR HOST = 'localhost:1') WITH (VALIDATE = false)

> DROP CONNECTION gate_check
