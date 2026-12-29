// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;
use std::pin::Pin;

use mysql_async::BinlogStream;
use timely::dataflow::operators::CapabilitySet;
use timely::progress::{Antichain, Timestamp};
use tracing::trace;

use mz_mysql_util::Config;
use mz_storage_types::sources::mysql::{GtidPartition, GtidState};

use crate::metrics::source::mysql::MySqlSourceMetrics;
use crate::source::RawSourceCreationConfig;
use crate::source::mysql::{
    DataOutputs, DefiniteError, MySqlTableName, RewindRequest, SourceOutputInfo, seal_output,
};

/// A container to hold various context information for the replication process, used when
/// processing events from the binlog stream.
pub(super) struct ReplContext<'a> {
    pub(super) config: &'a RawSourceCreationConfig,
    pub(super) connection_config: &'a Config,
    pub(super) stream: Pin<&'a mut futures::stream::Peekable<BinlogStream>>,
    pub(super) table_info: &'a BTreeMap<MySqlTableName, Vec<SourceOutputInfo>>,
    pub(super) metrics: &'a MySqlSourceMetrics,
    pub(super) data_outputs: &'a mut DataOutputs,
    pub(super) data_cap_sets: &'a mut [CapabilitySet<GtidPartition>],
    // Owned values:
    pub(super) rewinds: BTreeMap<usize, RewindRequest>,
    /// Whether ports without a pending rewind advance on their own instead of in lockstep.
    concurrent_replication: bool,
    data_upper: Antichain<GtidPartition>,
    /// Whether `data_upper` moved since the last downgrade of the data capability sets.
    data_upper_stale: bool,
}

impl<'a> ReplContext<'a> {
    pub(super) fn new(
        config: &'a RawSourceCreationConfig,
        connection_config: &'a Config,
        stream: Pin<&'a mut futures::stream::Peekable<BinlogStream>>,
        table_info: &'a BTreeMap<MySqlTableName, Vec<SourceOutputInfo>>,
        metrics: &'a MySqlSourceMetrics,
        data_outputs: &'a mut DataOutputs,
        data_cap_sets: &'a mut [CapabilitySet<GtidPartition>],
        rewinds: BTreeMap<usize, RewindRequest>,
        concurrent_replication: bool,
    ) -> Self {
        Self {
            config,
            connection_config,
            stream,
            table_info,
            metrics,
            data_outputs,
            data_cap_sets,
            rewinds,
            concurrent_replication,
            data_upper: Antichain::from_elem(GtidPartition::minimum()),
            data_upper_stale: false,
        }
    }

    /// Returns the outputs of `table` that are not sealed.
    pub(super) fn unsealed_outputs(&self, table: &MySqlTableName) -> Vec<&'a SourceOutputInfo> {
        let table_info = self.table_info;
        table_info
            .get(table)
            .into_iter()
            .flatten()
            .filter(|output| !self.data_cap_sets[output.output_index].is_empty())
            .collect()
    }

    /// Ends ingestion of the output at `output_index` with `error` at `gtid`.
    pub(super) async fn seal(
        &mut self,
        output_index: usize,
        error: DefiniteError,
        gtid: &GtidPartition,
    ) {
        seal_output(
            self.data_outputs,
            self.data_cap_sets,
            output_index,
            error,
            gtid,
        )
        .await;
    }

    /// Records `new_upper` as the data frontier. The data capability sets advance to it at the
    /// next [`Self::downgrade_data_cap_sets`].
    pub(super) fn advance_data_upper(&mut self, reason: &str, new_upper: Antichain<GtidPartition>) {
        if new_upper == self.data_upper {
            return;
        }
        let (id, worker_id) = (self.config.id, self.config.worker_id);

        trace!(%id, "timely-{worker_id} [{reason}] advancing data frontier to {new_upper:?}");

        self.metrics.gtid_txids.set(
            new_upper
                .iter()
                .filter_map(|part| match part.timestamp() {
                    GtidState::Absent => None,
                    GtidState::Active(tx_id) => Some(tx_id.get()),
                })
                .sum(),
        );
        self.data_upper = new_upper;
        self.data_upper_stale = true;
    }

    /// Drops the rewind requests that the recorded data frontier has passed, then advances the
    /// data capability sets to it. A port with a pending rewind stays at the minimum. Without
    /// concurrent replication every port stays there until no rewind is pending.
    pub(super) fn downgrade_data_cap_sets(&mut self) {
        if !std::mem::take(&mut self.data_upper_stale) {
            return;
        }
        let (id, worker_id) = (self.config.id, self.config.worker_id);
        let new_upper = &self.data_upper;

        self.rewinds.retain(|_, req| {
            // We need to retain the rewind requests whose snapshot_upper
            // has at least one timestamp such that new_upper is less than
            // that timestamp
            let res = req.snapshot_upper.iter().any(|ts| new_upper.less_than(ts));
            if !res {
                trace!(%id, "timely-{worker_id} removing rewind request {req:?}");
            }
            res
        });

        let unsealed = self
            .data_cap_sets
            .iter_mut()
            .enumerate()
            .filter(|(_, cap_set)| !cap_set.is_empty());

        // A pending rewind emits negated snapshot data at the minimum timestamp. Its port has to
        // keep the minimum capability until the rewind resolves.
        if self.concurrent_replication {
            for (output_index, cap_set) in unsealed {
                if !self.rewinds.contains_key(&output_index) {
                    cap_set.downgrade(new_upper.elements());
                }
            }
        } else if self.rewinds.is_empty() {
            for (_, cap_set) in unsealed {
                cap_set.downgrade(new_upper.elements());
            }
        }
    }
}
