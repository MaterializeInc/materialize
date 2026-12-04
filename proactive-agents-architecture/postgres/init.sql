-- Copyright Materialize, Inc. and contributors. All rights reserved.
--
-- Use of this software is governed by the Business Source License
-- included in the LICENSE file at the root of this repository.
--
-- As of the Change Date specified in that file, in accordance with
-- the Business Source License, use of this software will be governed
-- by the Apache License, Version 2.0.

-- The operational database of a logistics company. This is the system of
-- record: the simulator writes shipment updates here, and the agent writes its
-- actions here. Materialize reads it through change data capture.

CREATE TABLE customers (
    customer_id integer PRIMARY KEY,
    name        text NOT NULL,
    tier        text NOT NULL CHECK (tier IN ('standard', 'premium'))
);

CREATE TABLE carriers (
    carrier_id   integer PRIMARY KEY,
    name         text NOT NULL,
    on_time_rate numeric(4, 3) NOT NULL
);

CREATE TABLE shipments (
    shipment_id         serial PRIMARY KEY,
    customer_id         integer NOT NULL REFERENCES customers,
    carrier_id          integer NOT NULL REFERENCES carriers,
    origin              text NOT NULL,
    destination         text NOT NULL,
    status              text NOT NULL DEFAULT 'in_transit'
                        CHECK (status IN ('in_transit', 'delivered', 'quarantined')),
    promised_by         timestamptz NOT NULL,
    current_eta         timestamptz NOT NULL,
    requires_cold_chain boolean NOT NULL DEFAULT false,
    temp_c              numeric(4, 1),
    tracker_online      boolean NOT NULL DEFAULT true,
    last_scan_at        timestamptz NOT NULL DEFAULT now(),
    created_at          timestamptz NOT NULL DEFAULT now()
);

-- Every action the agent takes, with the Materialize timestamp of the event
-- that triggered it.
CREATE TABLE agent_actions (
    action_id      serial PRIMARY KEY,
    shipment_id    integer NOT NULL REFERENCES shipments,
    exception_type text NOT NULL,
    action         text NOT NULL,
    rationale      text NOT NULL,
    decided_by     text NOT NULL,
    trigger_mz_ts  bigint NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);

-- Lets the UI pause the agent to show exceptions piling up.
CREATE TABLE agent_control (
    id      integer PRIMARY KEY CHECK (id = 1),
    enabled boolean NOT NULL
);
INSERT INTO agent_control VALUES (1, true);

INSERT INTO customers VALUES
    (1, 'Northwind Pharma', 'premium'),
    (2, 'Blue Harbor Foods', 'premium'),
    (3, 'Summit Outdoor', 'standard'),
    (4, 'Cedar Home Goods', 'standard'),
    (5, 'Atlas Electronics', 'standard');

INSERT INTO carriers VALUES
    (1, 'Swift Freight', 0.940),
    (2, 'Coastal Express', 0.870),
    (3, 'Ridgeline Logistics', 0.910),
    (4, 'Metro Haul', 0.820);

-- Materialize needs the full old row on updates and deletes.
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE carriers REPLICA IDENTITY FULL;
ALTER TABLE shipments REPLICA IDENTITY FULL;
ALTER TABLE agent_actions REPLICA IDENTITY FULL;

CREATE PUBLICATION mz_source FOR TABLE customers, carriers, shipments, agent_actions;
