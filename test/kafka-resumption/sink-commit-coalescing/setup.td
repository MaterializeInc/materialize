# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> CREATE TABLE coalesce_t (c1 INT);

# NOTE: The workflow ends with this sink inside a commit, and the open transaction
# stalls every sink that shares the connection's progress topic.
> CREATE CONNECTION coalesce_kafka_conn TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

> CREATE SINK coalesce_sink
  IN CLUSTER quickstart
  FROM coalesce_t
  INTO KAFKA CONNECTION coalesce_kafka_conn (TOPIC 'coalesce-sink-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM

> INSERT INTO coalesce_t VALUES (0);

> SELECT messages_committed
  FROM mz_internal.mz_sink_statistics
  JOIN mz_sinks USING (id)
  WHERE name = 'coalesce_sink'
1
