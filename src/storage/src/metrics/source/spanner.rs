// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Metrics for Spanner sources. Each worker of a source holds its own set,
//! labeled by source and worker, which deregisters on drop.

use mz_ore::metric;
use mz_ore::metrics::{
    DeregisterOnDropCounter, DeregisterOnDropGauge, DeregisterOnDropVec, MetricsRegistry, raw,
};
use mz_repr::GlobalId;
use prometheus::core::AtomicU64;

#[derive(Clone, Debug)]
pub(crate) struct SpannerSourceMetricDefs {
    ignored_messages: DeregisterOnDropVec<raw::IntCounterVec>,
    insert_messages: DeregisterOnDropVec<raw::IntCounterVec>,
    update_messages: DeregisterOnDropVec<raw::IntCounterVec>,
    delete_messages: DeregisterOnDropVec<raw::IntCounterVec>,
    snapshot_table_count: DeregisterOnDropVec<raw::UIntGaugeVec>,
    partitions: DeregisterOnDropVec<raw::UIntGaugeVec>,
}

impl SpannerSourceMetricDefs {
    pub(crate) fn register_with(registry: &MetricsRegistry) -> Self {
        Self {
            ignored_messages: registry.register(metric!(
                name: "mz_spanner_per_source_ignored_messages",
                help: "The number of row changes ignored because no table of the source ingests them",
                var_labels: ["source_id", "worker_id"],
            )),
            insert_messages: registry.register(metric!(
                name: "mz_spanner_per_source_inserts",
                help: "The number of inserts for all tables in this source",
                var_labels: ["source_id", "worker_id"],
            )),
            update_messages: registry.register(metric!(
                name: "mz_spanner_per_source_updates",
                help: "The number of updates for all tables in this source",
                var_labels: ["source_id", "worker_id"],
            )),
            delete_messages: registry.register(metric!(
                name: "mz_spanner_per_source_deletes",
                help: "The number of deletes for all tables in this source",
                var_labels: ["source_id", "worker_id"],
            )),
            snapshot_table_count: registry.register(metric!(
                name: "mz_spanner_snapshot_table_count",
                help: "The number of tables that the source still needs to snapshot",
                var_labels: ["source_id", "worker_id"],
            )),
            partitions: registry.register(metric!(
                name: "mz_spanner_per_source_partitions",
                help: "The number of change stream partitions the source is reading",
                var_labels: ["source_id", "worker_id"],
            )),
        }
    }
}

#[derive(Clone)]
pub(crate) struct SpannerSourceMetrics {
    pub(crate) inserts: DeregisterOnDropCounter<AtomicU64>,
    pub(crate) updates: DeregisterOnDropCounter<AtomicU64>,
    pub(crate) deletes: DeregisterOnDropCounter<AtomicU64>,
    pub(crate) ignored: DeregisterOnDropCounter<AtomicU64>,
    pub(crate) snapshot_table_count: DeregisterOnDropGauge<AtomicU64>,
    pub(crate) partitions: DeregisterOnDropGauge<AtomicU64>,
}

impl SpannerSourceMetrics {
    pub(crate) fn new(
        defs: &SpannerSourceMetricDefs,
        source_id: GlobalId,
        worker_id: usize,
    ) -> Self {
        let labels = vec![source_id.to_string(), worker_id.to_string()];
        Self {
            inserts: defs
                .insert_messages
                .get_deregister_on_drop_metric(labels.clone()),
            updates: defs
                .update_messages
                .get_deregister_on_drop_metric(labels.clone()),
            deletes: defs
                .delete_messages
                .get_deregister_on_drop_metric(labels.clone()),
            ignored: defs
                .ignored_messages
                .get_deregister_on_drop_metric(labels.clone()),
            snapshot_table_count: defs
                .snapshot_table_count
                .get_deregister_on_drop_metric(labels.clone()),
            partitions: defs.partitions.get_deregister_on_drop_metric(labels),
        }
    }
}
