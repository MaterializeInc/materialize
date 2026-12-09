# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> SELECT messages_committed
  FROM mz_internal.mz_sink_statistics
  JOIN mz_sinks USING (id)
  WHERE name = 'coalesce_sink'
31

> DROP SINK coalesce_sink CASCADE;

> DROP CONNECTION coalesce_kafka_conn;

> DROP TABLE coalesce_t CASCADE;
