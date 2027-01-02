# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Run on a development environment whose clusterd replica has
# MZ_KAFKA_IO_ENDPOINT set. Kafka address must match the worker allowlist.

$ kafka-create-topic topic=io-prototype partitions=2

$ kafka-ingest format=bytes topic=io-prototype repeat=1000
abc

> CREATE CONNECTION io_conn TO KAFKA (BROKER '${testdrive.kafka-addr}', SECURITY PROTOCOL PLAINTEXT);

> BEGIN
> CREATE SOURCE io_src IN CLUSTER quickstart FROM KAFKA CONNECTION io_conn (TOPIC 'testdrive-io-prototype-${testdrive.seed}');
> CREATE TABLE io_tbl FROM SOURCE io_src (REFERENCE "testdrive-io-prototype-${testdrive.seed}")
  FORMAT BYTES ENVELOPE NONE;
> COMMIT

> SELECT count(*) FROM io_tbl
1000

$ kafka-ingest format=bytes topic=io-prototype repeat=1000
def

> SELECT count(*) FROM io_tbl
2000
