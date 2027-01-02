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
  JOIN mz_sources ON id = object_id
  WHERE name = 't_sealed'
true

# Taken after the subsource was sealed, so the progress collection's read
# frontier only gets past it if the sealed subsource no longer holds it back.
$ set-from-sql var=after-seal
SELECT mz_now()::text

> SELECT read_frontier > '${after-seal}'::mz_timestamp
  FROM mz_internal.mz_frontiers
  JOIN mz_sources ON id = object_id
  WHERE name = 'mz_source_progress'
true

! SELECT * FROM t_sealed;
contains:table was truncated
