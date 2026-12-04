-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file at the root of this repository.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- 1. Ingest the operational database with change data capture.

CREATE SECRET IF NOT EXISTS pg_password AS 'postgres';

CREATE CONNECTION IF NOT EXISTS pg_conn TO POSTGRES (
    HOST 'postgres',
    PORT 5432,
    USER 'postgres',
    PASSWORD SECRET pg_password,
    DATABASE 'logistics'
);

CREATE SOURCE IF NOT EXISTS ops
    FROM POSTGRES CONNECTION pg_conn (PUBLICATION 'mz_source');

CREATE TABLE IF NOT EXISTS customers FROM SOURCE ops (REFERENCE public.customers);
CREATE TABLE IF NOT EXISTS carriers FROM SOURCE ops (REFERENCE public.carriers);
CREATE TABLE IF NOT EXISTS shipments FROM SOURCE ops (REFERENCE public.shipments);
CREATE TABLE IF NOT EXISTS agent_actions FROM SOURCE ops (REFERENCE public.agent_actions);

-- 2. Model the context an agent needs to decide what to do about a shipment.

-- Live in-transit load and lateness per carrier.
CREATE VIEW IF NOT EXISTS carrier_health AS
SELECT
    k.carrier_id,
    k.name,
    k.on_time_rate,
    count(s.shipment_id) AS in_transit,
    count(s.shipment_id) FILTER (WHERE s.current_eta > s.promised_by) AS late_in_transit
FROM carriers k
LEFT JOIN shipments s ON s.carrier_id = k.carrier_id AND s.status = 'in_transit'
GROUP BY k.carrier_id, k.name, k.on_time_rate;

-- One row per shipment with everything the agent reads before acting: the
-- customer, the current carrier and its health, and the best alternative
-- carrier.
CREATE VIEW IF NOT EXISTS shipment_context AS
SELECT
    s.shipment_id,
    s.status,
    s.origin,
    s.destination,
    s.promised_by,
    s.current_eta,
    s.requires_cold_chain,
    s.temp_c,
    s.tracker_online,
    s.last_scan_at,
    c.customer_id,
    c.name AS customer_name,
    c.tier AS customer_tier,
    h.carrier_id,
    h.name AS carrier_name,
    h.on_time_rate AS carrier_on_time_rate,
    h.late_in_transit AS carrier_late_in_transit,
    alt.carrier_id AS alt_carrier_id,
    alt.name AS alt_carrier_name,
    alt.on_time_rate AS alt_carrier_on_time_rate
FROM shipments s
JOIN customers c ON c.customer_id = s.customer_id
JOIN carrier_health h ON h.carrier_id = s.carrier_id
LEFT JOIN LATERAL (
    SELECT carrier_id, name, on_time_rate
    FROM carriers
    WHERE carrier_id <> s.carrier_id
    ORDER BY on_time_rate DESC
    LIMIT 1
) alt ON true;

CREATE INDEX IF NOT EXISTS shipment_context_idx ON shipment_context (shipment_id);

-- 3. Define the exceptions that should wake an agent up. Keep the columns
-- narrow: the sink emits a message whenever a row changes, so only columns
-- that should trigger the agent belong here. The agent reads everything else
-- from shipment_context.

CREATE MATERIALIZED VIEW IF NOT EXISTS shipment_exceptions AS
-- DISTINCT lets Materialize prove that (shipment_id, exception_type) is unique,
-- which the upsert sink key below requires.
SELECT DISTINCT shipment_id, exception_type FROM (
SELECT shipment_id, 'late' AS exception_type
FROM shipments
WHERE status = 'in_transit' AND current_eta > promised_by
UNION ALL
SELECT shipment_id, 'cold_chain_breach' AS exception_type
FROM shipments
WHERE status = 'in_transit' AND requires_cold_chain AND temp_c > 8
UNION ALL
-- A temporal filter: the row appears 90 seconds after the last scan, without
-- any new write upstream.
SELECT shipment_id, 'missed_scan' AS exception_type
FROM shipments
WHERE status = 'in_transit' AND mz_now() >= last_scan_at + INTERVAL '90 seconds'
) AS e;

-- 4. Push each exception to Kafka. With ENVELOPE UPSERT, a new exception is a
-- message with a value, and a resolved exception is a tombstone.

CREATE CONNECTION IF NOT EXISTS kafka_conn TO KAFKA (
    BROKER 'redpanda:9092',
    SECURITY PROTOCOL PLAINTEXT
);

CREATE SINK IF NOT EXISTS shipment_exceptions_sink
    FROM shipment_exceptions
    INTO KAFKA CONNECTION kafka_conn (TOPIC 'shipment-exceptions')
    KEY (shipment_id, exception_type)
    FORMAT JSON
    ENVELOPE UPSERT;
