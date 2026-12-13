# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# `$ postgres-query` takes its expected output in the format `>` takes. Each
# case runs one query through both, against the same Materialize instance,
# with the same expected block.

> CREATE TABLE postgres_query_t (a int, b text)

> INSERT INTO postgres_query_t VALUES
  (1, 'one'),
  (2, 'two words'),
  (3, NULL),
  (4, ''),
  (5, 'tab' || chr(9) || 'nl' || chr(10) || 'quote"bs\')

# Quoting, escapes, the empty string and NULL. The rows are listed out of
# order, because both commands sort before comparing.

> SELECT a, b FROM postgres_query_t
5 "tab\tnl\nquote\"bs\\"
4 ""
3 <null>
2 "two words"
1 one

$ postgres-query connection=materialize
SELECT a, b FROM postgres_query_t
5 "tab\tnl\nquote\"bs\\"
4 ""
3 <null>
2 "two words"
1 one

# A header of column names.

> SELECT a AS id, b AS "the text" FROM postgres_query_t WHERE a < 3
id "the text"
-------------
1 one
2 "two words"

$ postgres-query connection=materialize
SELECT a AS id, b AS "the text" FROM postgres_query_t WHERE a < 3
id "the text"
-------------
1 one
2 "two words"

# A hash of the result.

> SELECT a, b FROM postgres_query_t WHERE a = 1
1 values hashing to f66feacc8ba811af61589a423163326f

$ postgres-query connection=materialize
SELECT a, b FROM postgres_query_t WHERE a = 1
1 values hashing to f66feacc8ba811af61589a423163326f

# No expected rows means an empty result.

> SELECT a, b FROM postgres_query_t WHERE a > 100

$ postgres-query connection=materialize
SELECT a, b FROM postgres_query_t WHERE a > 100

# A query continued over indented lines.

> SELECT a
  FROM postgres_query_t
  WHERE a = 1
1

$ postgres-query connection=materialize
SELECT a
  FROM postgres_query_t
  WHERE a = 1
1

# A variable is substituted into the field it appears in. Its value holds a
# space and is still one field.

$ set-from-sql var=spaced
SELECT 'two words'

> SELECT a, b FROM postgres_query_t WHERE b = '${spaced}'
2 ${spaced}

$ postgres-query connection=materialize
SELECT a, b FROM postgres_query_t WHERE b = '${spaced}'
2 ${spaced}

# `set-regex` replaces matches in the result.

$ set-regex match=two replacement=2

> SELECT a, b FROM postgres_query_t WHERE a = 2
2 "2 words"

$ postgres-query connection=materialize
SELECT a, b FROM postgres_query_t WHERE a = 2
2 "2 words"

$ unset-regex

# The query is retried until its result matches.

$ postgres-execute connection=postgres://materialize:materialize@${testdrive.materialize-sql-addr} background=true
SELECT mz_unsafe.mz_sleep(2);
INSERT INTO postgres_query_t VALUES (6, 'late');

$ postgres-query connection=materialize
SELECT b FROM postgres_query_t WHERE a = 6
late
