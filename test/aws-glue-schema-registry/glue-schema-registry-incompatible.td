# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# An `ALTER SINK` onto a relation whose schema Glue rejects as incompatible
# stalls the sink once, without restarting it.
#
# Runs only against real AWS Glue. moto marks every schema version available.
#
# `glue_conn` and `kafka_conn` are created by glue-schema-registry.td, which
# runs before this file in the same testdrive invocation.

> CREATE TABLE incompatible_v1 (a int NOT NULL)

> INSERT INTO incompatible_v1 VALUES (1)

> CREATE SINK incompatible_sink
  IN CLUSTER quickstart
  FROM incompatible_v1
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-glue-incompatible-sink-${testdrive.seed}')
  FORMAT AVRO USING AWS GLUE SCHEMA REGISTRY CONNECTION glue_conn
  ENVELOPE DEBEZIUM

$ kafka-verify-data format=avro sink=materialize.public.incompatible_sink glue=true sort-messages=true
{"before": null, "after": {"row": {"a": 1}}}

# A new schema defaults to BACKWARD, which rejects a required field with no default.
> CREATE TABLE incompatible_v2 (a int NOT NULL, b text NOT NULL)

> ALTER SINK incompatible_sink SET FROM incompatible_v2

# Glue checks compatibility asynchronously and the sink polls for the result.
$ set-sql-timeout duration=90s

> SELECT st.status, st.error LIKE '%failed its compatibility check%'
  FROM mz_sinks s JOIN mz_internal.mz_sink_statuses st ON s.id = st.id
  WHERE s.name = 'incompatible_sink'
stalled true

$ set-sql-timeout duration=default

# Long enough for a restarting sink to stall more than once.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=15s

> SELECT count(*)
  FROM mz_internal.mz_sink_status_history h JOIN mz_sinks s ON s.id = h.sink_id
  WHERE s.name = 'incompatible_sink' AND h.status = 'stalled'
1

> DROP SINK incompatible_sink

> DROP TABLE incompatible_v1

> DROP TABLE incompatible_v2
