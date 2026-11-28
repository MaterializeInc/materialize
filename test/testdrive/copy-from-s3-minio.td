# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Tests for COPY FROM expr.

# COPY FROM expressions should immediately succeed or fail on their first runs
$ set-max-tries max-tries=1

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
# Prepare the table we want to COPY INTO.
> CREATE TABLE t1 (a text, b text);
> CREATE TABLE t1_num (a text, b numeric);
> CREATE TABLE t1_bad_cast (a jsonb, b int);
> CREATE TABLE t1_single_col (a text);
> CREATE TABLE t1_not_null (a text, b int, c float NOT NULL);
> CREATE TABLE t1_not_nullable (a text NOT NULL, b int NOT NULL);
> CREATE TABLE t1_fun_house (y int, z text, c float NOT NULL DEFAULT 1.11, d bigint);

$ s3-file-upload bucket=copytos3 key=csv/1.csv repeat=2
none,100

$ s3-set-presigned-url bucket=copytos3 key=csv/1.csv var-name=1_csv_url

# everything imports as text
> COPY INTO t1 FROM '${1_csv_url}' (FORMAT CSV);
> SELECT * FROM t1;
none 100
none 100

# columns can be cast to types
> COPY INTO t1_num FROM '${1_csv_url}' (FORMAT CSV);
> SELECT *, pg_typeof(b) FROM t1_num;
none 100 numeric
none 100 numeric

# FYI: casting a number to json/jsonb, e.g. '1'::jsonb, is valid, casting alphabetic string is not
! COPY INTO t1_bad_cast FROM '${1_csv_url}' (FORMAT CSV);
contains:failed to decode Row

! COPY INTO t1_single_col FROM '${1_csv_url}' (FORMAT CSV);
contains:wrong number of columns

# Cannot perform this COPY because column c is NOT NULL, has no default value, and is not being copied into.
! COPY INTO t1_not_null (a, b) FROM '${1_csv_url}' (FORMAT CSV);
contains:did not match desc

> COPY INTO t1_not_nullable FROM '${1_csv_url}' (FORMAT CSV);
> SELECT * FROM t1_not_nullable;
none 100
none 100

# The last row of this csv contains a NULL value in the third column
$ s3-file-upload bucket=copytos3 key=csv2/nulls.csv repeat=1
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,1.0
foo,100,

$ s3-set-presigned-url bucket=copytos3 key=csv2/nulls.csv var-name=nulls_csv_url

# The final row with the null value in "column c" should cause an error as c is NOT NULL
! COPY INTO t1_not_null (a, b, c) FROM '${nulls_csv_url}' (FORMAT CSV);
contains:did not match desc

# Make sure that the entire transaction is rejected
> SELECT COUNT(*) FROM t1_not_null;
0

> COPY INTO t1_fun_house (z, y) FROM '${1_csv_url}' (FORMAT CSV);
> SELECT * from t1_fun_house;
100 none 1.11 <null>
100 none 1.11 <null>

# COPY FROM <url>/S3 only supports CSV and Parquet: TEXT — including the
# implicit default when no FORMAT is given — must be rejected at planning
# rather than soft-panicking in the coordinator.
! COPY INTO t1 FROM '${1_csv_url}';
contains:COPY FROM <expr> requires a FORMAT option

! COPY INTO t1 FROM '${1_csv_url}' WITH (FORMAT = 'text');
contains:FORMAT TEXT not yet supported

# gzip Compression.

$ s3-file-upload bucket=copytos3 key=csv/2.csv.gz repeat=2 compression=gzip
gzip,200

$ s3-set-presigned-url bucket=copytos3 key=csv/2.csv.gz var-name=2_csv_url

> COPY INTO t1 FROM '${2_csv_url}' (FORMAT CSV);

> SELECT * FROM t1;
gzip 200
gzip 200
none 100
none 100

# bzip2 Compression.

$ s3-file-upload bucket=copytos3 key=csv/3.csv.bz2 repeat=2 compression=bzip2
bzip2,300

$ s3-set-presigned-url bucket=copytos3 key=csv/3.csv.bz2 var-name=3_csv_url

> COPY INTO t1 FROM '${3_csv_url}' (FORMAT CSV);

> SELECT * FROM t1;
bzip2 300
bzip2 300
gzip 200
gzip 200
none 100
none 100

# xz Compression.

$ s3-file-upload bucket=copytos3 key=csv/4.csv.xz repeat=2 compression=xz
xz,400

$ s3-set-presigned-url bucket=copytos3 key=csv/4.csv.xz var-name=4_csv_url

> COPY INTO t1 FROM '${4_csv_url}' (FORMAT CSV);

> SELECT * FROM t1;
bzip2 300
bzip2 300
gzip 200
gzip 200
none 100
none 100
xz 400
xz 400

# zstd Compression.

$ s3-file-upload bucket=copytos3 key=csv/5.csv.zst repeat=2 compression=zstd
zstd,500

$ s3-set-presigned-url bucket=copytos3 key=csv/5.csv.zst var-name=5_csv_url

> COPY INTO t1 FROM '${5_csv_url}' (FORMAT CSV);

> SELECT * FROM t1;
bzip2 300
bzip2 300
gzip 200
gzip 200
none 100
none 100
xz 400
xz 400
zstd 500
zstd 500

# Map and Project.

> CREATE TABLE t2 (a text DEFAULT 'hello', b text, c text);

$ s3-file-upload bucket=copytos3 key=default_vals.csv repeat=5
world

$ s3-set-presigned-url bucket=copytos3 key=default_vals.csv var-name=default_vals_csv_url

> COPY INTO t2 (b) FROM '${default_vals_csv_url}' (FORMAT CSV);

> SELECT * FROM t2;
hello world <null>
hello world <null>
hello world <null>
hello world <null>
hello world <null>

# A default is evaluated only for a column that the data does not supply.

> CREATE TABLE t2_failing_default (a text, b int DEFAULT 1/0, c text);

$ s3-file-upload bucket=copytos3 key=failing_default.csv repeat=2
hello,42,world

$ s3-set-presigned-url bucket=copytos3 key=failing_default.csv var-name=failing_default_csv_url

> COPY INTO t2_failing_default FROM '${failing_default_csv_url}' (FORMAT CSV);

> COPY INTO t2_failing_default (c, b, a) FROM '${failing_default_csv_url}' (FORMAT CSV);

! COPY INTO t2_failing_default (a, c) FROM '${1_csv_url}' (FORMAT CSV);
contains:division by zero

> SELECT * FROM t2_failing_default;
hello 42 world
hello 42 world
world 42 hello
world 42 hello

# Two columns with the same type and default must not move the columns that the data supplies.

> CREATE TABLE t2_same_defaults (a char(1) DEFAULT '6', b char(1) DEFAULT '6', c bigint);

$ s3-file-upload bucket=copytos3 key=same_defaults.csv repeat=1
R,3,7

$ s3-set-presigned-url bucket=copytos3 key=same_defaults.csv var-name=same_defaults_csv_url

> COPY INTO t2_same_defaults FROM '${same_defaults_csv_url}' (FORMAT CSV);

> SELECT * FROM t2_same_defaults;
R 3 7

# Test the AWS Source.

> CREATE SECRET aws_secret AS '${arg.aws-secret-access-key}'

> CREATE CONNECTION aws_conn
  TO AWS (
    ACCESS KEY ID = '${arg.aws-access-key-id}',
    SECRET ACCESS KEY = SECRET aws_secret,
    ENDPOINT = '${arg.aws-endpoint}',
    REGION = 'us-east-1'
  );

# As for `t2_same_defaults` above, but from a Parquet file that COPY TO writes.

> COPY (SELECT * FROM t2_same_defaults) TO 's3://copytos3/parquet_same_defaults'
  WITH (AWS CONNECTION = aws_conn, FORMAT = 'parquet');

> COPY INTO t2_same_defaults FROM 's3://copytos3/parquet_same_defaults' (FORMAT PARQUET, AWS CONNECTION = aws_conn);

> SELECT * FROM t2_same_defaults;
R 3 7
R 3 7

# Test glob patterns.

> CREATE TABLE t3 (a text, b text);

> COPY INTO t3 FROM 's3://copytos3' (FORMAT CSV, AWS CONNECTION = aws_conn, PATTERN = "csv/**");

> SELECT * FROM t3;
bzip2 300
bzip2 300
gzip 200
gzip 200
none 100
none 100
xz 400
xz 400
zstd 500
zstd 500

# Test explicit file lists.

> CREATE TABLE t4 (a text, b text);

> COPY INTO t4 FROM 's3://copytos3/csv' (FORMAT CSV, AWS CONNECTION = aws_conn, FILES = ["csv/1.csv"]);

> SELECT * FROM t4;
none 100
none 100

# The S3 source must reject TEXT at planning time too.
! COPY INTO t4 FROM 's3://copytos3/csv' (FORMAT = 'text', AWS CONNECTION = aws_conn, FILES = ["csv/1.csv"]);
contains:FORMAT TEXT not yet supported

# Test pagination: upload >1000 objects to force multiple ListObjectsV2 pages.

$ s3-file-upload bucket=copytos3 key-prefix=pagination/ key-suffix=.csv count=1001
data,value

> CREATE TABLE t_pagination (a text, b text);

> COPY INTO t_pagination FROM 's3://copytos3/pagination' (FORMAT CSV, AWS CONNECTION = aws_conn);

> SELECT COUNT(*) FROM t_pagination;
1001

# Test atomicity across multiple files.
#
# A single COPY that spans multiple files must be all-or-nothing: if any one
# file fails, none of the other files in the same COPY may be committed to the
# target table, even the ones that would have imported cleanly on their own.

> CREATE CLUSTER copy_from_atomic SIZE 'scale=1,workers=2';

> SET CLUSTER = copy_from_atomic;

> CREATE TABLE t_atomic (a text, b text);

# Three well-formed files, under their own prefix so we can also COPY them on
# their own as a positive control below. Each file has 3,000 rows, 9,000 in
# total. This exceeds the maximum record capacity of a pipeline container.
$ s3-file-upload bucket=copytos3 key=atomic/good/good1.csv repeat=3000
foo,100

$ s3-file-upload bucket=copytos3 key=atomic/good/good2.csv repeat=3000
bar,200

$ s3-file-upload bucket=copytos3 key=atomic/good/good3.csv repeat=3000
baz,300

# One malformed file, sitting alongside the good ones under the atomic/ prefix.
# Its name sorts after the good files, so a successful batch reaches staging
# before its three-column rows are rejected by the CSV decoder.
$ s3-file-upload bucket=copytos3 key=atomic/zz-bad.csv repeat=100
qux,400,extra

# The COPY reads all four files under atomic/ and must fail on the malformed
# file after staging valid rows. Atomicity requires that the whole COPY roll
# back.
! COPY INTO t_atomic FROM 's3://copytos3' (FORMAT CSV, AWS CONNECTION = aws_conn, PATTERN = "atomic/**");
contains:wrong number of columns

# Atomicity: none of the good files' rows may have been committed.
> SELECT COUNT(*) FROM t_atomic;
0

# Positive control: the three good files, copied on their own (without the
# malformed file), do import cleanly. This proves the 0 count above is due to
# the rollback and not because the good files were themselves unreadable.
> COPY INTO t_atomic FROM 's3://copytos3' (FORMAT CSV, AWS CONNECTION = aws_conn, PATTERN = "atomic/good/**");

> SELECT COUNT(*) FROM t_atomic;
9000

> RESET CLUSTER;

> DROP CLUSTER copy_from_atomic;
