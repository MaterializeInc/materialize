# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# `bytes_committed` counts the bytes of the messages a sink has committed, as
# `bytes_staged` counts those it has staged. Once everything staged is
# committed, the two agree.

$ set-arg-default single-replica-cluster=quickstart

$ postgres-execute connection=mz_system
ALTER SYSTEM SET storage_statistics_collection_interval = 1000
ALTER SYSTEM SET storage_statistics_interval = 2000

$ postgres-execute connection=postgres://postgres:postgres@postgres
DROP SCHEMA IF EXISTS pgsink_bytes CASCADE;
DROP SCHEMA IF EXISTS materialize CASCADE;
CREATE SCHEMA pgsink_bytes;

> CREATE SECRET pgsink_pass AS 'postgres'

> CREATE CONNECTION pgsink_conn TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgsink_pass
  )

> CREATE TABLE bytes_t (a int NOT NULL, b text)

> INSERT INTO bytes_t VALUES (1, 'one'), (2, 'two'), (3, 'three')

> CREATE SINK bytes_snk
  IN CLUSTER ${arg.single-replica-cluster}
  FROM bytes_t
  INTO POSTGRES CONNECTION pgsink_conn (SCHEMA = 'pgsink_bytes', TABLE = 'target')
  KEY (a) NOT ENFORCED

> SELECT messages_staged, messages_committed
  FROM mz_internal.mz_sink_statistics st JOIN mz_sinks s ON s.id = st.id WHERE s.name = 'bytes_snk'
3 3

> SELECT bytes_staged > 0, bytes_committed = bytes_staged
  FROM mz_internal.mz_sink_statistics st JOIN mz_sinks s ON s.id = st.id WHERE s.name = 'bytes_snk'
true true

$ postgres-execute connection=mz_system
ALTER SYSTEM RESET storage_statistics_collection_interval
ALTER SYSTEM RESET storage_statistics_interval
