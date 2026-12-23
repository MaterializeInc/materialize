# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> CREATE CLUSTER REPLICA storage.r1 SIZE = 'scale=1,workers=2';

! SELECT * FROM t1;
contains:replication slot has been invalidated because it was inactive for longer than idle_replication_slot_timeout
