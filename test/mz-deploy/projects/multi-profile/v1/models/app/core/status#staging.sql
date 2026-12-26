-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

CREATE MATERIALIZED VIEW status
    IN CLUSTER compute
    AS
    WITH active AS (
        SELECT id FROM app.public.my_table WHERE label <> 'closed'
    )
    SELECT id, 'open-' || :'env_label' AS status FROM active;

CREATE INDEX status_staging_idx IN CLUSTER compute ON status (id);

EXECUTE UNIT TEST status_skips_closed
FOR app.core.status
MOCK public.my_table(id integer, label text) AS (
    SELECT * FROM (VALUES (1, 'a'), (2, 'closed'))
)
EXPECTED(id integer, status text) AS (
    SELECT * FROM (VALUES (1, 'open-staging'))
);
