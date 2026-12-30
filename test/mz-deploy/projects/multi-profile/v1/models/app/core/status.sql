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
    SELECT id, 'open' AS status FROM app.public.my_table;

EXECUTE UNIT TEST status_is_open
FOR app.core.status
MOCK public.my_table(id integer, label text) AS (
    SELECT * FROM (VALUES (1, 'a'), (2, 'closed'))
)
EXPECTED(id integer, status text) AS (
    SELECT * FROM (VALUES (1, 'open'), (2, 'open'))
);
