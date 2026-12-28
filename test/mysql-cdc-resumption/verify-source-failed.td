# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Ensure definite error is set for the source
> SELECT COUNT(*) > 0 FROM mz_internal.mz_source_statuses WHERE status = 'stalled' AND error LIKE '%source must be dropped and recreated due to failure%';
true

# NOTE: Do not read at SERIALIZABLE here. The error seals the table, which leaves
# it with an empty upper. A SERIALIZABLE read then picks the maximum timestamp.
# That is past the replica expiration, so the read returns no rows and no error.
! SELECT * FROM t1;
contains:Source error
