# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> CREATE SECRET pgpass AS 'postgres'
> CREATE CONNECTION pg TO POSTGRES (
    HOST postgres,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass
  )

$ postgres-execute connection=postgres://postgres:postgres@postgres
ALTER USER postgres WITH replication;
DROP SCHEMA IF EXISTS public CASCADE;
CREATE SCHEMA public;
DROP PUBLICATION IF EXISTS mz_source;

CREATE TABLE t_sealed (f1 INTEGER);
ALTER TABLE t_sealed REPLICA IDENTITY FULL;
INSERT INTO t_sealed VALUES (1);

CREATE TABLE t_live (f1 INTEGER);
ALTER TABLE t_live REPLICA IDENTITY FULL;
INSERT INTO t_live VALUES (1);

CREATE PUBLICATION mz_source FOR ALL TABLES;

> BEGIN
> CREATE SOURCE mz_source FROM POSTGRES CONNECTION pg (PUBLICATION 'mz_source');
> CREATE TABLE t_sealed FROM SOURCE mz_source (REFERENCE t_sealed);
> CREATE TABLE t_live FROM SOURCE mz_source (REFERENCE t_live);
> COMMIT

> SELECT * FROM t_sealed;
1

> SELECT * FROM t_live;
1

$ postgres-execute connection=postgres://postgres:postgres@postgres
TRUNCATE TABLE t_sealed;
