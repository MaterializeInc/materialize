# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# `mzcompose.py` runs this file against a Materialize started with
# `--additional-trust-bundle` set to the CA that signs the broker's certificate.
# `test-kafka-ssl.td` checks that the same connections fail without it.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_default_connection_validation = true
ALTER SYSTEM SET enable_connection_validation_syntax = true

$ set-from-file ca-selective-crt=/share/secrets/ca-selective.crt

$ kafka-create-topic topic=text-data
$ kafka-ingest topic=text-data format=bytes
banana

# A connection's own CA replaces the trusted CAs, bundle included.
! CREATE CONNECTION kafka_invalid TO KAFKA (
    BROKER 'kafka:9093',
    SSL CERTIFICATE AUTHORITY = '${ca-selective-crt}'
  )
contains:Invalid CA certificate

# Validation runs in environmentd and ingestion in clusterd, so this checks
# that both trust the bundle.
> CREATE CONNECTION kafka TO KAFKA (
    BROKER 'kafka:9093'
  )

> CREATE SOURCE text_data FROM KAFKA CONNECTION kafka (
    TOPIC 'testdrive-text-data-${testdrive.seed}'
  )

> CREATE TABLE text_data_tbl (a)
  FROM SOURCE text_data (REFERENCE "testdrive-text-data-${testdrive.seed}")
  FORMAT TEXT

> SELECT * FROM text_data_tbl
banana
