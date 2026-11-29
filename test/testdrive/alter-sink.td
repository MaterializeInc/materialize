# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ set-arg-default single-replica-cluster=quickstart

> CREATE CONNECTION kafka_conn
  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

> CREATE CONNECTION csr_conn TO CONFLUENT SCHEMA REGISTRY (
    URL '${testdrive.schema-registry-url}'
  );

> CREATE TABLE pre_alter (pre_name string NOT NULL);
> INSERT INTO pre_alter VALUES ('fish');

> CREATE TABLE post_alter (post_name string, post_value int);
# This value should be ignored by the sink because the alter will happen after
# this record has been inserted and we don't re-emit a snapshot of the new
# collection when it changes.
> INSERT INTO post_alter VALUES ('ignored', 0);

! CREATE SINK sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM mz_tables
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-alter-sink-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM;
contains: creating a sink directly on a catalog object not yet supported

> CREATE SINK sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM pre_alter
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-alter-sink-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM;

! ALTER SINK sink SET FROM mz_tables;
contains: creating a sink directly on a catalog object not yet supported

$ kafka-verify-data format=json sink=materialize.public.sink key=false
{"before": null, "after": {"pre_name": "fish"}}

> ALTER SINK sink SET FROM post_alter;

# The sink will start sinking updates from `post_alter` at the timestamp that
# the previous dataflow happens to stop. This happens pretty quickly but we
# wait a few seconds more for good measure to avoid flaking.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=4s

> INSERT INTO post_alter VALUES ('chips', 42);

$ kafka-verify-data format=json sink=materialize.public.sink key=false
{"before": null, "after": {"post_name": "chips", "post_value": 42}}


# Test that backward incompatible schema changes lead to an error

> CREATE CONNECTION IF NOT EXISTS csr_conn TO CONFLUENT SCHEMA REGISTRY (
    URL '${testdrive.schema-registry-url}'
  );

> CREATE TABLE post_alter_incompatible (post_value int NOT NULL);

> CREATE SINK incompatible_sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM pre_alter
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-alter-sink-incompatible-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn
  ENVELOPE DEBEZIUM

$ kafka-verify-data format=avro sink=materialize.public.incompatible_sink sort-messages=true
{"before": null, "after": {"row": {"pre_name": "fish"}}}

> ALTER SINK incompatible_sink SET FROM post_alter_incompatible;

> SELECT st.error ILIKE '%schema being registered is incompatible with an earlier schema%'
  FROM mz_sinks s JOIN mz_internal.mz_sink_statuses st ON s.id = st.id
  WHERE s.name = 'incompatible_sink';
true

# Create a cluster with no replicas so sources can't make progress. This will ensure `ALTER SINK` hangs forever until we cancel it.
> CREATE CLUSTER no_replicas REPLICAS ()

> CREATE SOURCE counter
  IN CLUSTER no_replicas
  FROM LOAD GENERATOR COUNTER (UP TO 100);

> CREATE SINK wedged_sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM counter
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-alter-sink-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM;

$ set-from-sql var=backend-pid
SELECT CAST(pg_backend_pid() AS text);

$ postgres-execute background=true connection=postgres://materialize:materialize@${testdrive.materialize-sql-addr}
SELECT mz_unsafe.mz_sleep(3);
SELECT pg_cancel_backend(CAST(${backend-pid} AS int4));

! ALTER SINK wedged_sink SET FROM post_alter;
contains:canceling statement due to user request

# With the source still unable to advance, DROP must wake the frontier wait.
# Like the cancellation case above, the delay gives the foreground ALTER time
# to install its wait. Testdrive has no barrier for observing that installation.
$ postgres-execute background=true connection=postgres://materialize:materialize@${testdrive.materialize-sql-addr}
SELECT mz_unsafe.mz_sleep(3);
DROP SINK wedged_sink;

! ALTER SINK wedged_sink SET FROM post_alter;
contains:unknown catalog item 'wedged_sink'

> CREATE SINK dropped_if_exists_sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM counter
  INTO KAFKA CONNECTION kafka_conn (TOPIC 'testdrive-alter-sink-drop-if-exists-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM;

$ postgres-execute background=true connection=postgres://materialize:materialize@${testdrive.materialize-sql-addr}
SELECT mz_unsafe.mz_sleep(3);
DROP SINK dropped_if_exists_sink;

> ALTER SINK IF EXISTS dropped_if_exists_sink SET FROM post_alter;

> SELECT count(*) FROM mz_sinks WHERE name IN ('wedged_sink', 'dropped_if_exists_sink');
0

# The connections are owned by another role so their owner privileges cannot
# mask a missing USAGE grant. Neither connection is named in ALTER SINK, but
# both remain dependencies of its final definition.
$ postgres-execute connection=mz_system
ALTER SYSTEM SET enable_rbac_checks TO true;
CREATE CONNECTION alter_auth_kafka TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);
CREATE CONNECTION alter_auth_csr TO CONFLUENT SCHEMA REGISTRY (URL '${testdrive.schema-registry-url}');
GRANT USAGE ON CONNECTION alter_auth_kafka, alter_auth_csr TO materialize;

# The source needs a data export to advance once its replica starts.
> CREATE TABLE alter_auth_counter FROM SOURCE counter (REFERENCE "counter");

> CREATE TABLE alter_auth_input (a int);

> CREATE SINK alter_auth_sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM alter_auth_counter
  INTO KAFKA CONNECTION alter_auth_kafka (TOPIC 'testdrive-alter-sink-auth-${testdrive.seed}')
  FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION alter_auth_csr
  ENVELOPE DEBEZIUM;

$ postgres-execute connection=mz_system
REVOKE USAGE ON CONNECTION alter_auth_kafka FROM materialize;

! ALTER SINK alter_auth_sink SET FROM alter_auth_input;
contains:permission denied for CONNECTION "materialize.public.alter_auth_kafka"

$ postgres-execute connection=mz_system
GRANT USAGE ON CONNECTION alter_auth_kafka TO materialize;
REVOKE USAGE ON CONNECTION alter_auth_csr FROM materialize;

! ALTER SINK alter_auth_sink SET FROM alter_auth_input;
contains:permission denied for CONNECTION "materialize.public.alter_auth_csr"

$ postgres-execute connection=mz_system
GRANT USAGE ON CONNECTION alter_auth_csr TO materialize;

# Revoke after the ALTER has had time to start, then let the source advance.
# Resuming the candidate must check the retained connection's current grants.
$ postgres-execute background=true connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
SELECT mz_unsafe.mz_sleep(3);
REVOKE USAGE ON CONNECTION alter_auth_kafka FROM materialize;
CREATE CLUSTER REPLICA no_replicas.r1 SIZE 'scale=1,workers=1';

! ALTER SINK alter_auth_sink SET FROM alter_auth_input;
contains:permission denied for CONNECTION "materialize.public.alter_auth_kafka"

# A rejected alteration must leave the input unchanged.
> SELECT r.name
  FROM mz_internal.mz_object_dependencies d
  JOIN mz_sinks s ON s.id = d.object_id
  JOIN mz_relations r ON r.id = d.referenced_object_id
  WHERE s.name = 'alter_auth_sink' AND r.name IN ('alter_auth_counter', 'alter_auth_input');
alter_auth_counter

$ postgres-execute connection=mz_system
GRANT USAGE ON CONNECTION alter_auth_kafka TO materialize;

> ALTER SINK alter_auth_sink SET FROM alter_auth_input;

> SELECT r.name
  FROM mz_internal.mz_object_dependencies d
  JOIN mz_sinks s ON s.id = d.object_id
  JOIN mz_relations r ON r.id = d.referenced_object_id
  WHERE s.name = 'alter_auth_sink' AND r.name IN ('alter_auth_counter', 'alter_auth_input');
alter_auth_input

> DROP SINK alter_auth_sink;

# There is a meaningful difference in having an object created after the sink
# already exists, see incident-131:
> CREATE TABLE created_post_alter (created_post_name string, created_post_value int);

> ALTER SINK sink SET FROM created_post_alter;

# The sink will start sinking updates from `post_alter` at the timestamp that
# the previous dataflow happens to stop. This happens pretty quickly but we
# wait a few seconds more for good measure to avoid flaking.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=10s

> INSERT INTO created_post_alter VALUES ('hundred', 99);

$ kafka-verify-data format=json sink=materialize.public.sink key=false
{"before": null, "after": {"created_post_name": "hundred", "created_post_value": 99}}

# Regression test for SQL-517: a catalog change to a connection, for example a
# GRANT, re-alters all dependent sinks, which must work off each sink's current
# definition after ALTER SINK ... SET FROM.
> CREATE ROLE conn_grant_role;

> GRANT USAGE ON CONNECTION kafka_conn TO conn_grant_role;

> INSERT INTO created_post_alter VALUES ('after-grant', 1);

$ kafka-verify-data format=json sink=materialize.public.sink key=false
{"before": null, "after": {"created_post_name": "after-grant", "created_post_value": 1}}

# A SET FROM a relation of the same shape leaves the connection compatible, so
# the GRANT below re-alters the sink without an error. It must restart the sink
# with its current input and version, not the pre-ALTER ones, which would fence
# the sink off. The sink has its own connection, so the GRANT re-alters only this
# sink and the case does not depend on the sinks above.
> CREATE CONNECTION same_shape_conn
  TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

> CREATE TABLE same_shape_a (a int);
> CREATE TABLE same_shape_b (a int);

> CREATE SINK same_shape_sink
  IN CLUSTER ${arg.single-replica-cluster}
  FROM same_shape_a
  INTO KAFKA CONNECTION same_shape_conn (TOPIC 'testdrive-alter-sink-same-shape-${testdrive.seed}')
  FORMAT JSON
  ENVELOPE DEBEZIUM;

> INSERT INTO same_shape_a VALUES (1);

$ kafka-verify-data format=json sink=materialize.public.same_shape_sink key=false
{"before": null, "after": {"a": 1}}

> ALTER SINK same_shape_sink SET FROM same_shape_b;

# Wait for the altered sink to take effect, like the ALTER SINK above.
$ sleep-is-probably-flaky-i-have-justified-my-need-with-a-comment duration=10s

> INSERT INTO same_shape_b VALUES (2);

$ kafka-verify-data format=json sink=materialize.public.same_shape_sink key=false
{"before": null, "after": {"a": 2}}

> GRANT USAGE ON CONNECTION same_shape_conn TO conn_grant_role;

> INSERT INTO same_shape_b VALUES (3);
> INSERT INTO same_shape_a VALUES (99);

$ kafka-verify-data format=json sink=materialize.public.same_shape_sink key=false
{"before": null, "after": {"a": 3}}

# Renaming an altered sink preserves its current input and version.
> ALTER SINK same_shape_sink RENAME TO renamed_shape_sink;

> INSERT INTO same_shape_b VALUES (4);
> INSERT INTO same_shape_a VALUES (100);

$ kafka-verify-data format=json sink=materialize.public.renamed_shape_sink key=false
{"before": null, "after": {"a": 4}}

# COMMIT INTERVAL only applies to Iceberg sinks.
! ALTER SINK sink SET (COMMIT INTERVAL = '1s');
contains: COMMIT INTERVAL option is not supported with KAFKA sinks

! ALTER SINK sink RESET (COMMIT INTERVAL);
contains: cannot RESET COMMIT INTERVAL: option is not set

# Other sink options are not alterable.
! ALTER SINK sink SET (SNAPSHOT = false);
contains: ALTER SINK ... SET (SNAPSHOT) not yet supported

! ALTER SINK sink RESET (SNAPSHOT);
contains: ALTER SINK ... RESET (SNAPSHOT) not yet supported
