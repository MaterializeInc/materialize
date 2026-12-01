// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.

//! Replica-owned compute frontier observations, independent of query connections.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use anyhow::Context;
use mz_catalog::catalog::Catalog;
use mz_compute_client::protocol::response::FrontiersResponse;
use mz_controller_types::ReplicaId;
use mz_ore::task::AbortOnDropHandle;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{Datum, Diff, GlobalId, RelationDesc, Row, Timestamp};
use mz_storage_client::client::TimestamplessUpdate;
use mz_storage_client::collection_writer::monotonic_append;
use tokio::sync::mpsc;

/// One incarnation publishes its aggregated compute observations independently
/// of query connections. Catalog ownership filters superseded incarnations.
pub(super) struct Frontiers {
    tx: mpsc::UnboundedSender<(GlobalId, Option<Row>)>,
    replica: ReplicaId,
    deployment: u64,
    incarnation: u64,
    _task: AbortOnDropHandle<()>,
}

impl Frontiers {
    pub fn new(
        catalog: &Catalog,
        persist: PersistClient,
        replica: ReplicaId,
        deployment: u64,
        incarnation: u64,
    ) -> anyhow::Result<Self> {
        let builtin = &*mz_catalog::builtin::MZ_REPLICA_FRONTIER_OBSERVATIONS;
        let item = catalog.resolve_builtin_storage_collection(builtin);
        let id = catalog.get_entry(&item).latest_global_id();
        let shard = catalog
            .state()
            .storage_metadata()
            .get_collection_shard(id)
            .context("frontier observations require committed storage metadata")?;
        let desc = builtin.desc.clone();
        let now = catalog.config().now.clone();
        Ok(Self::spawn(
            persist,
            (id, shard, desc),
            now,
            replica,
            deployment,
            incarnation,
        ))
    }

    fn spawn(
        persist: PersistClient,
        (id, shard, desc): (GlobalId, ShardId, RelationDesc),
        now: mz_ore::now::NowFn,
        replica: ReplicaId,
        deployment: u64,
        incarnation: u64,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<(GlobalId, Option<Row>)>();
        let task = mz_ore::task::spawn(|| "replica-frontier-observations", async move {
            let mut writer = persist
                .open_writer(
                    shard,
                    Arc::new(desc),
                    Arc::new(UnitSchema),
                    Diagnostics {
                        shard_name: id.to_string(),
                        handle_purpose: "replica frontier observations".into(),
                    },
                )
                .await
                .expect("frontier observation schema matches catalog");
            let mut current = BTreeMap::new();
            // Retirement is final within this incarnation. MV replacement and
            // metric-plan replacement allocate distinct execution GlobalIds, and
            // plan revision changes do not retire installed executions. A late
            // predecessor report must never restore its row.
            let mut retired = BTreeSet::new();
            let mut events = Vec::new();
            while rx.recv_many(&mut events, 1024).await != 0 {
                let mut updates = Vec::new();
                for (id, row) in events.drain(..) {
                    if row.is_none() {
                        retired.insert(id);
                    } else if retired.contains(&id) {
                        continue;
                    }
                    if current.get(&id) == row.as_ref() {
                        continue;
                    }
                    if let Some(previous) = current.remove(&id) {
                        updates.push(TimestamplessUpdate {
                            row: previous,
                            diff: -Diff::ONE,
                        });
                    }
                    if let Some(row) = row {
                        current.insert(id, row.clone());
                        updates.push(TimestamplessUpdate {
                            row,
                            diff: Diff::ONE,
                        });
                    }
                }
                if !updates.is_empty() {
                    monotonic_append(&mut writer, updates, Timestamp::from(now())).await;
                }
            }
            writer.expire().await;
        })
        .abort_on_drop();
        Self {
            tx,
            replica,
            deployment,
            incarnation,
            _task: task,
        }
    }

    /// Called after partition aggregation, only for a live installed collection.
    /// The execution owner orders updates and retirement on this same queue.
    pub fn record(&self, id: GlobalId, progress: &FrontiersResponse) {
        let id_string = id.to_string();
        let replica_string = self.replica.to_string();
        let row = Row::pack_slice(&[
            Datum::String(&id_string),
            Datum::String(&replica_string),
            Datum::UInt64(self.deployment),
            Datum::UInt64(self.incarnation),
            Datum::from(progress.read_frontier.is_some()),
            progress
                .read_frontier
                .as_ref()
                .and_then(|f| f.as_option())
                .map(|t| Datum::MzTimestamp(*t))
                .unwrap_or(Datum::Null),
            Datum::from(progress.write_frontier.is_some()),
            progress
                .write_frontier
                .as_ref()
                .and_then(|f| f.as_option())
                .map(|t| Datum::MzTimestamp(*t))
                .unwrap_or(Datum::Null),
        ]);
        self.tx
            .send((id, Some(row)))
            .expect("frontier publisher remains alive");
    }

    pub fn retire(&self, id: GlobalId) {
        self.tx
            .send((id, None))
            .expect("frontier publisher remains alive");
    }
}
