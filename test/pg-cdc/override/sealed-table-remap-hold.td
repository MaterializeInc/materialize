# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

> SELECT write_frontier IS NULL
  FROM mz_internal.mz_frontiers
  JOIN mz_tables ON id = object_id
  WHERE name = 't_sealed'
true

# Taken after the table was sealed, so the source's read frontier only gets
# past it if the sealed table no longer holds it back.
$ set-from-sql var=after-seal
SELECT mz_now()::text

> SELECT read_frontier > '${after-seal}'::mz_timestamp
  FROM mz_internal.mz_frontiers
  JOIN mz_sources ON id = object_id
  WHERE name = 'mz_source'
true

! SELECT * FROM t_sealed;
contains:table was truncated
