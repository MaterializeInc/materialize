# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Runs before every file. mzcompose and `bin/environmentd --all-features`
# already enable the generic features, but a native run started without them
# needs these too.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enabled_source_connectors = 'spanner'
ALTER SYSTEM SET enable_logical_compaction_window = true
