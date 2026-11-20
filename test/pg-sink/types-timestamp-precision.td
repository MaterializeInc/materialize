# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Timestamps declared with a precision. The target column carries the same
# precision, written where PostgreSQL expects it: `timestamp(3) without time
# zone`, with the precision inside the type name and not after it.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_ts CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_ts;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE ts_precision (
    id int NOT NULL,
    ts0 timestamp(0),
    ts3 timestamp(3),
    ts6 timestamp(6),
    tz0 timestamptz(0),
    tz3 timestamptz(3),
    tz6 timestamptz(6)
  )

> INSERT INTO ts_precision VALUES
  (1, '2024-02-29 12:34:56.4', '2024-02-29 12:34:56.1234', '2024-02-29 12:34:56.123456', '2024-02-29 12:34:56.4+00', '2024-02-29 12:34:56.1234+00', '2024-02-29 12:34:56.123456+00'),
  (2, '1969-12-31 23:59:59', '1969-12-31 23:59:59.999', '1969-12-31 23:59:59.999999', '1969-12-31 23:59:59+00', '1969-12-31 23:59:59.999+00', '1969-12-31 23:59:59.999999+00'),
  (3, NULL, NULL, NULL, NULL, NULL, NULL)

# What Materialize holds after rounding to each precision.

> SELECT id, ts0::text, ts3::text, ts6::text, tz0::text, tz3::text, tz6::text FROM ts_precision
1 "2024-02-29 12:34:56" "2024-02-29 12:34:56.123" "2024-02-29 12:34:56.123456" "2024-02-29 12:34:56+00" "2024-02-29 12:34:56.123+00" "2024-02-29 12:34:56.123456+00"
2 "1969-12-31 23:59:59" "1969-12-31 23:59:59.999" "1969-12-31 23:59:59.999999" "1969-12-31 23:59:59+00" "1969-12-31 23:59:59.999+00" "1969-12-31 23:59:59.999999+00"
3 <null> <null> <null> <null> <null> <null>

> CREATE SINK ts_precision_keyed
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ts_precision
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ts', TABLE = 'keyed')
  KEY (id) NOT ENFORCED

> CREATE SINK ts_precision_keyless
  IN CLUSTER ${arg.single-replica-cluster}
  FROM ts_precision
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_ts', TABLE = 'keyless')

# Each sink either commits its snapshot or halts. This lists both with the
# error they halted on, and fails if either did.

> SELECT s.name, coalesce((SELECT max(h.error) FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled'), 'ok')
  FROM mz_sinks s
  WHERE s.name LIKE 'ts_precision_%'
    AND (
      EXISTS (SELECT 1 FROM mz_internal.mz_sink_statistics st WHERE st.id = s.id AND st.messages_committed > 0)
      OR EXISTS (SELECT 1 FROM mz_internal.mz_sink_status_history h WHERE h.sink_id = s.id AND h.status = 'stalled')
    )
ts_precision_keyed ok
ts_precision_keyless ok

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT c.relname::text, a.attname::text, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid WHERE c.oid IN ('pgsink_ts.keyed'::regclass, 'pgsink_ts.keyless'::regclass) AND a.attnum > 1
keyed ts0 "timestamp(0) without time zone"
keyed ts3 "timestamp(3) without time zone"
keyed ts6 "timestamp(6) without time zone"
keyed tz0 "timestamp(0) with time zone"
keyed tz3 "timestamp(3) with time zone"
keyed tz6 "timestamp(6) with time zone"
keyless ts0 "timestamp(0) without time zone"
keyless ts3 "timestamp(3) without time zone"
keyless ts6 "timestamp(6) without time zone"
keyless tz0 "timestamp(0) with time zone"
keyless tz3 "timestamp(3) with time zone"
keyless tz6 "timestamp(6) with time zone"

$ postgres-query connection=postgres://postgres:postgres@postgres
SELECT 'keyed', id, ts0::text, ts3::text, ts6::text, (tz0 AT TIME ZONE 'UTC')::text, (tz3 AT TIME ZONE 'UTC')::text, (tz6 AT TIME ZONE 'UTC')::text FROM pgsink_ts.keyed UNION ALL SELECT 'keyless', id, ts0::text, ts3::text, ts6::text, (tz0 AT TIME ZONE 'UTC')::text, (tz3 AT TIME ZONE 'UTC')::text, (tz6 AT TIME ZONE 'UTC')::text FROM pgsink_ts.keyless
keyed 1 "2024-02-29 12:34:56" "2024-02-29 12:34:56.123" "2024-02-29 12:34:56.123456" "2024-02-29 12:34:56" "2024-02-29 12:34:56.123" "2024-02-29 12:34:56.123456"
keyed 2 "1969-12-31 23:59:59" "1969-12-31 23:59:59.999" "1969-12-31 23:59:59.999999" "1969-12-31 23:59:59" "1969-12-31 23:59:59.999" "1969-12-31 23:59:59.999999"
keyed 3 <null> <null> <null> <null> <null> <null>
keyless 1 "2024-02-29 12:34:56" "2024-02-29 12:34:56.123" "2024-02-29 12:34:56.123456" "2024-02-29 12:34:56" "2024-02-29 12:34:56.123" "2024-02-29 12:34:56.123456"
keyless 2 "1969-12-31 23:59:59" "1969-12-31 23:59:59.999" "1969-12-31 23:59:59.999999" "1969-12-31 23:59:59" "1969-12-31 23:59:59.999" "1969-12-31 23:59:59.999999"
keyless 3 <null> <null> <null> <null> <null> <null>
