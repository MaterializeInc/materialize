// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Table writes and registration through the transaction WAL.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

use futures::StreamExt;
use mz_ore::tracing::OpenTelemetryContext;
use mz_persist_client::write::WriteHandle;
use mz_persist_client::{Diagnostics, PersistClient, ShardId};
use mz_persist_types::codec_impls::UnitSchema;
use mz_repr::{GlobalId, RelationDesc, Timestamp};
use mz_storage_client::client::TableData;
use mz_storage_types::StorageDiff;
use mz_storage_types::controller::{InvalidUpper, StorageError, TxnsCodecRow};
use mz_storage_types::sources::SourceData;
use mz_txn_wal::txns::{Tidy, TxnsHandle};
use timely::progress::Antichain;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::oneshot;
use tracing::{Instrument, Span, debug, info_span};

/// Metadata required to register a table with the txns shard.
#[derive(Debug, Clone)]
pub(crate) struct TableRegistration {
    pub id: GlobalId,
    pub data_shard: ShardId,
    pub relation_desc: RelationDesc,
}

/// Queues txns-shard operations on the table worker.
///
/// Each adapter queues runtime operations through its group committer, preserving
/// local FIFO order. Other actors may use the same tables and txn-WAL. On
/// [`StorageError::InvalidUppers`], the worker restores its bookkeeping and the
/// caller must retry at a fresh timestamp.
pub(crate) trait TableWriteHandle: Debug + Send + Sync {
    /// Encodes rows without writing the WAL or choosing a commit timestamp.
    /// Missing nonempty targets reject the whole preparation. The result retains
    /// its original timestamps and may be reused after definitive upper conflicts.
    fn prepare(
        &self,
        commands: Vec<(GlobalId, Vec<TableData>)>,
    ) -> oneshot::Receiver<Result<Vec<(GlobalId, Vec<TableData>)>, StorageError>>;

    /// Appends `commands` at `write_ts` and advances all registered tables to `advance_to`.
    /// `IdentifierMissing(id)` definitively rejects the entire append without
    /// committing any updates. The ID belongs to a nonempty entry in `commands`.
    fn append(
        &self,
        write_ts: Timestamp,
        advance_to: Timestamp,
        commands: Vec<(GlobalId, Vec<TableData>)>,
    ) -> oneshot::Receiver<Result<(), StorageError>>;

    /// Opens and adopts schemas without changing shared WAL membership or local routes.
    /// Call once before allocating a registration timestamp. FIFO ordering keeps
    /// later appends behind the completed registration.
    fn prepare_registration(
        &self,
        tables: Vec<TableRegistration>,
    ) -> oneshot::Receiver<Result<(), StorageError>>;

    /// Registers previously prepared, catalog-certified `tables` at `register_ts`.
    fn register(
        &self,
        register_ts: Timestamp,
        tables: Vec<TableRegistration>,
    ) -> oneshot::Receiver<Result<(), StorageError>>;

    /// Detaches local ID routes without changing shared txn-WAL membership.
    fn detach(&self, ids: Vec<GlobalId>) -> oneshot::Receiver<Result<(), StorageError>>;

    /// Retires catalog-certified unreferenced physical shards from the shared WAL.
    fn forget(
        &self,
        forget_ts: Timestamp,
        shards: BTreeSet<ShardId>,
    ) -> oneshot::Receiver<Result<(), StorageError>>;
}

/// Adopts a completed WAL prefix without repeating shared initialization.
pub(crate) fn from_infrastructure(
    infrastructure: mz_catalog::catalog::TableInfrastructure,
    persist_client: PersistClient,
) -> Arc<dyn TableWriteHandle> {
    let mz_catalog::catalog::TableInfrastructure {
        txns,
        routes,
        tidy,
        completed_at: _,
    } = infrastructure;
    Arc::new(PersistTableWriteWorker::from_worker(TxnsTableWorker {
        txns,
        persist_client,
        write_handles: routes,
        tidy,
    }))
}

#[derive(Debug, Clone)]
struct PersistTableWriteWorker {
    inner: Arc<PersistTableWriteWorkerInner>,
}

/// Commands for [PersistTableWriteWorker].
#[derive(Debug)]
enum PersistTableWriteCmd {
    PrepareRegistration {
        tables: Vec<TableRegistration>,
        tx: oneshot::Sender<Result<(), StorageError>>,
    },
    Prepare {
        updates: Vec<(GlobalId, Vec<TableData>)>,
        tx: oneshot::Sender<Result<Vec<(GlobalId, Vec<TableData>)>, StorageError>>,
    },
    Register(
        Timestamp,
        Vec<TableRegistration>,
        tokio::sync::oneshot::Sender<Result<(), StorageError>>,
    ),
    Detach {
        ids: Vec<GlobalId>,
        tx: oneshot::Sender<Result<(), StorageError>>,
    },
    Forget {
        forget_ts: Timestamp,
        shards: BTreeSet<ShardId>,
        tx: oneshot::Sender<Result<(), StorageError>>,
    },
    Append {
        write_ts: Timestamp,
        advance_to: Timestamp,
        updates: Vec<(GlobalId, Vec<TableData>)>,
        tx: tokio::sync::oneshot::Sender<Result<(), StorageError>>,
    },
    Shutdown,
}

impl PersistTableWriteCmd {
    fn name(&self) -> &'static str {
        match self {
            PersistTableWriteCmd::PrepareRegistration { .. } => {
                "PersistTableWriteCmd::PrepareRegistration"
            }
            PersistTableWriteCmd::Prepare { .. } => "PersistTableWriteCmd::Prepare",
            PersistTableWriteCmd::Register(_, _, _) => "PersistTableWriteCmd::Register",
            PersistTableWriteCmd::Detach { .. } => "PersistTableWriteCmd::Detach",
            PersistTableWriteCmd::Forget { .. } => "PersistTableWriteCmd::Forget",
            PersistTableWriteCmd::Append { .. } => "PersistTableWriteCmd::Append",
            PersistTableWriteCmd::Shutdown => "PersistTableWriteCmd::Shutdown",
        }
    }
}

/// Opens fresh table write handles concurrently.
///
/// Adopt these before allocating a timestamp so definitive conflicts can reuse them.
async fn open_table_write_handles(
    persist_client: &PersistClient,
    tables: Vec<TableRegistration>,
) -> Vec<(
    GlobalId,
    WriteHandle<SourceData, (), Timestamp, StorageDiff>,
)> {
    futures::stream::iter(tables)
        .map(|table| async move {
            let mut write = persist_client
                .open_writer(
                    table.data_shard,
                    Arc::new(table.relation_desc),
                    Arc::new(UnitSchema),
                    Diagnostics {
                        shard_name: table.id.to_string(),
                        handle_purpose: format!("table write worker data for {}", table.id),
                    },
                )
                .await
                .expect("invalid persist usage");
            // Fetch the most recent upper: a freshly opened handle may otherwise report an upper
            // behind the shard's since.
            write.fetch_recent_upper().await;
            // A queued target can already be finalized by a peer. Defer authority
            // to post-allocation catalog certification rather than failing here.
            // An admitted target still requires an adopted schema at registration.
            if write.try_register_schema().await.is_none() {
                write.expire().await;
                return None;
            }
            Some((table.id, write))
        })
        .buffer_unordered(50)
        .filter_map(|handle| async move { handle })
        .collect()
        .await
}

impl PersistTableWriteWorker {
    fn from_worker(mut worker: TxnsTableWorker) -> Self {
        let (tx, rx) =
            tokio::sync::mpsc::unbounded_channel::<(tracing::Span, PersistTableWriteCmd)>();
        mz_ore::task::spawn(
            || "PersistTableWriteWorker",
            async move { worker.run(rx).await },
        );
        Self {
            inner: Arc::new(PersistTableWriteWorkerInner::new(tx)),
        }
    }

    fn send(&self, cmd: PersistTableWriteCmd) {
        self.inner.send(cmd);
    }
}

impl TableWriteHandle for PersistTableWriteWorker {
    fn prepare_registration(
        &self,
        tables: Vec<TableRegistration>,
    ) -> oneshot::Receiver<Result<(), StorageError>> {
        let (tx, rx) = oneshot::channel();
        self.send(PersistTableWriteCmd::PrepareRegistration { tables, tx });
        rx
    }

    fn prepare(
        &self,
        updates: Vec<(GlobalId, Vec<TableData>)>,
    ) -> oneshot::Receiver<Result<Vec<(GlobalId, Vec<TableData>)>, StorageError>> {
        let (tx, rx) = oneshot::channel();
        self.send(PersistTableWriteCmd::Prepare { updates, tx });
        rx
    }

    fn register(
        &self,
        register_ts: Timestamp,
        tables: Vec<TableRegistration>,
    ) -> tokio::sync::oneshot::Receiver<Result<(), StorageError>> {
        // We expect this to be awaited, so keep the span connected.
        let span = info_span!("PersistTableWriteCmd::Register");
        let (tx, rx) = tokio::sync::oneshot::channel();
        let cmd = PersistTableWriteCmd::Register(register_ts, tables, tx);
        self.inner.send_with_span(span, cmd);
        rx
    }

    fn append(
        &self,
        write_ts: Timestamp,
        advance_to: Timestamp,
        updates: Vec<(GlobalId, Vec<TableData>)>,
    ) -> tokio::sync::oneshot::Receiver<Result<(), StorageError>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Always send the append command to the txn-wal layer, even for empty
        // updates. The txn-wal commit advances the logical upper of ALL
        // registered data shards, which is needed for periodic group commits
        // that have no actual data writes.
        self.send(PersistTableWriteCmd::Append {
            write_ts,
            advance_to,
            updates,
            tx,
        });
        rx
    }

    fn detach(&self, ids: Vec<GlobalId>) -> oneshot::Receiver<Result<(), StorageError>> {
        let (tx, rx) = oneshot::channel();
        self.send(PersistTableWriteCmd::Detach { ids, tx });
        rx
    }

    fn forget(
        &self,
        forget_ts: Timestamp,
        shards: BTreeSet<ShardId>,
    ) -> oneshot::Receiver<Result<(), StorageError>> {
        let (tx, rx) = oneshot::channel();
        self.send(PersistTableWriteCmd::Forget {
            forget_ts,
            shards,
            tx,
        });
        rx
    }
}

struct TxnsTableWorker {
    txns: TxnsHandle<SourceData, (), Timestamp, StorageDiff, TxnsCodecRow>,
    persist_client: PersistClient,
    write_handles: BTreeMap<GlobalId, ShardId>,
    tidy: Tidy,
}

impl TxnsTableWorker {
    async fn run(
        &mut self,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<(Span, PersistTableWriteCmd)>,
    ) {
        while let Some((span, command)) = rx.recv().await {
            match command {
                PersistTableWriteCmd::PrepareRegistration { tables, tx } => {
                    self.prepare_registration(tables).instrument(span).await;
                    let _ = tx.send(Ok(()));
                }
                PersistTableWriteCmd::Prepare { updates, tx } => {
                    let result = self.prepare(updates).instrument(span).await;
                    let _ = tx.send(result);
                }
                PersistTableWriteCmd::Register(register_ts, tables, tx) => {
                    let res = self.register(register_ts, tables).instrument(span).await;
                    // We don't care if our waiter has gone away.
                    let _ = tx.send(res);
                }
                PersistTableWriteCmd::Detach { ids, tx } => {
                    for id in ids {
                        self.write_handles.remove(&id);
                    }
                    let _ = tx.send(Ok(()));
                }
                PersistTableWriteCmd::Forget {
                    forget_ts,
                    shards,
                    tx,
                } => {
                    let res = self.forget(shards, forget_ts).instrument(span).await;
                    // We don't care if our waiter has gone away.
                    let _ = tx.send(res);
                }
                PersistTableWriteCmd::Append {
                    write_ts,
                    advance_to,
                    updates,
                    tx,
                } => {
                    self.append(write_ts, advance_to, updates, tx)
                        .instrument(span)
                        .await
                }
                PersistTableWriteCmd::Shutdown => {
                    tracing::info!("PersistTableWriteWorker shutting down via command");
                    return;
                }
            }
        }

        tracing::info!("PersistTableWriteWorker shutting down via input exhaustion");
    }

    async fn prepare_registration(&mut self, tables: Vec<TableRegistration>) {
        let mut ids_handles = open_table_write_handles(&self.persist_client, tables).await;
        // As tables evolve (e.g. columns are added) we treat the older versions as
        // "views" on the later versions. While it's not required, it's easier to reason
        // about table registration if we do it in GlobalId order.
        ids_handles.sort_unstable_by_key(|(gid, _handle)| *gid);

        self.txns
            .adopt(ids_handles.into_iter().map(|(_, handle)| handle));
    }

    async fn register(
        &mut self,
        register_ts: Timestamp,
        tables: Vec<TableRegistration>,
    ) -> Result<(), StorageError> {
        // The caller certifies these bindings after timestamp allocation. Adopted
        // handles alone never authorize restoring membership after DROP/Forget.
        // Even existing membership needs completed WAL time before acknowledging
        // CREATE/ALTER, so retain the empty registration advancement.
        let shards = tables
            .iter()
            .map(|table| table.data_shard)
            .collect::<BTreeSet<_>>();
        match self.txns.register_adopted(register_ts, shards).await {
            Ok(tidy) => {
                self.tidy.merge(tidy);
                for table in tables {
                    debug!(
                        "tables register {} {:.9}",
                        table.id,
                        table.data_shard.to_string()
                    );
                    let previous = self.write_handles.insert(table.id, table.data_shard);
                    if previous.is_some() {
                        panic!(
                            "already registered a WriteHandle for collection {:?}",
                            table.id
                        );
                    }
                }
                // Preparation may include targets removed by catalog certification.
                // Keep handles for every surviving alias, while application handles
                // remain owned by txn-WAL independently of commit preparation.
                self.txns
                    .retain_adopted(&self.write_handles.values().copied().collect());
                Ok(())
            }
            Err(current) => Err(StorageError::InvalidUppers(
                tables
                    .into_iter()
                    .map(|table| InvalidUpper {
                        id: table.id,
                        current_upper: Antichain::from_elem(current),
                    })
                    .collect(),
            )),
        }
    }

    async fn forget(
        &mut self,
        shards: BTreeSet<ShardId>,
        forget_ts: Timestamp,
    ) -> Result<(), StorageError> {
        // Shared retirement is independent of which routes this actor installed.
        // In particular, detaching one schema alias must not retire its shard.
        match self.txns.forget(forget_ts, shards.iter().copied()).await {
            Ok(tidy) => {
                self.tidy.merge(tidy);
                // A finalizer can request retirement before the coordinator sends
                // local detachment. Retire every alias here as well: shared
                // retirement applies to the physical shard, not an actor's routes.
                self.write_handles
                    .retain(|_, shard| !shards.contains(shard));
                Ok(())
            }
            Err(current) => Err(StorageError::InvalidUppers(
                self.write_handles
                    .iter()
                    .filter(|(_, shard)| shards.contains(shard))
                    .map(|(id, _)| InvalidUpper {
                        id: *id,
                        current_upper: Antichain::from_elem(current),
                    })
                    .collect(),
            )),
        }
    }

    async fn prepare(
        &self,
        updates: Vec<(GlobalId, Vec<TableData>)>,
    ) -> Result<Vec<(GlobalId, Vec<TableData>)>, StorageError> {
        // Validate every route before uploading anything. Preparation does not
        // authorize a write: commit_at still checks peer Forget at its CAS prefix.
        for (id, data) in &updates {
            if !self.write_handles.contains_key(id) && data.iter().any(|d| !d.is_empty()) {
                return Err(StorageError::IdentifierMissing(*id));
            }
        }
        Ok(futures::stream::iter(updates)
            .map(|(id, data)| async move {
                let mut prepared = Vec::with_capacity(data.len());
                for item in data {
                    match item {
                        TableData::Rows(rows) if !rows.is_empty() => {
                            let batch = self
                                .txns
                                .stage_batch(
                                    &self.write_handles[&id],
                                    rows.into_iter()
                                        .map(|(row, diff)| {
                                            (SourceData(Ok(row)), (), diff.into_inner())
                                        })
                                        .collect(),
                                )
                                .await;
                            prepared.push(TableData::Batches(std::iter::once(batch).collect()));
                        }
                        item => prepared.push(item),
                    }
                }
                (id, prepared)
            })
            .buffered(50)
            .collect()
            .await)
    }

    async fn append(
        &mut self,
        write_ts: Timestamp,
        advance_to: Timestamp,
        updates: Vec<(GlobalId, Vec<TableData>)>,
        tx: tokio::sync::oneshot::Sender<Result<(), StorageError>>,
    ) {
        debug!(
            "tables append timestamp={:?} advance_to={:?} len={} ids={:?}{}",
            write_ts,
            advance_to,
            updates.iter().flat_map(|(_, x)| x).count(),
            updates
                .iter()
                .map(|(x, _)| x.to_string())
                .collect::<BTreeSet<_>>(),
            // Metadata enablement does not guarantee that a tracing consumer
            // accepts the event. Defer payload formatting until one renders it.
            mz_ore::str::closure_to_display(|f| {
                for (k, v) in updates.iter().filter(|(_, v)| !v.is_empty()) {
                    write!(f, "\n  {}: {:?}", k, v.first())?;
                }
                Ok(())
            })
        );
        // TODO: txn-wal doesn't take an advance_to yet, it uses
        // timestamp.step_forward. This is the same in all cases, so just assert that
        // for now. Note that this uses the _persist_ StepForward, not the
        // TimestampManipulation one (the impls are the same) because that's what
        // txn-wal uses.
        assert_eq!(
            advance_to,
            mz_persist_types::StepForward::step_forward(&write_ts)
        );

        let mut txn = self.txns.begin();
        let mut targets = BTreeMap::new();
        for (id, updates) in updates {
            let Some(data_id) = self.write_handles.get(&id) else {
                // HACK: When creating a table we get an append that includes it
                // before it's been registered. When this happens there are no
                // updates, so it's ~fine to ignore it.
                if updates.iter().any(|update| !update.is_empty()) {
                    let _ = tx.send(Err(StorageError::IdentifierMissing(id)));
                    return;
                }
                continue;
            };
            if updates.iter().any(|update| !update.is_empty()) {
                targets.entry(*data_id).or_insert(id);
            }
            for update in updates {
                match update {
                    TableData::Rows(updates) => {
                        for (row, diff) in updates {
                            let () = txn
                                .write(data_id, SourceData(Ok(row)), (), diff.into_inner())
                                .await;
                        }
                    }
                    TableData::Batches(batches) => {
                        for batch in batches {
                            let () = txn.write_batch(data_id, batch);
                        }
                    }
                }
            }
        }
        // Sneak in any txns shard tidying from previous commits.
        txn.tidy(std::mem::take(&mut self.tidy));
        let txn_res = txn.commit_at(&mut self.txns, write_ts).await;
        let response = match txn_res {
            Ok(apply) => {
                // TODO: Do the applying in a background task. This will be a
                // significant INSERT latency performance win.
                debug!("applying {:?}", apply);
                let tidy = apply.apply(&mut self.txns).await;
                self.tidy.merge(tidy);

                // We don't serve any reads out of this TxnsHandle, so go ahead
                // and compact as aggressively as we can (i.e. to the time we
                // just wrote).
                let () = self.txns.compact_to(write_ts).await;

                Ok(())
            }
            Err(mz_txn_wal::txn_write::CommitError::ShardNotRegistered(shard)) => {
                self.tidy.merge(txn.take_tidy());
                let id = targets[&shard];
                self.write_handles.retain(|_, data_id| *data_id != shard);
                Err(StorageError::IdentifierMissing(id))
            }
            Err(mz_txn_wal::txn_write::CommitError::UpperMismatch(current)) => {
                self.tidy.merge(txn.take_tidy());
                debug!(
                    "unable to commit txn at {:?} current={:?}",
                    write_ts, current
                );
                Err(StorageError::InvalidUppers(
                    self.write_handles
                        .keys()
                        .copied()
                        .map(|id| InvalidUpper {
                            id,
                            current_upper: Antichain::from_elem(current),
                        })
                        .collect(),
                ))
            }
        };
        // It is not an error for the other end to hang up.
        let _ = tx.send(response);
    }
}

/// Contains the components necessary for sending commands to a `PersistTableWriteWorker`.
///
/// When `Drop`-ed sends a shutdown command, as such this should _never_ implement `Clone` because
/// if one clone is dropped, the other clones will be unable to send commands. If you need this
/// to be `Clone`-able, wrap it in an `Arc` or `Rc` first.
///
/// #[derive(Clone)] <-- do not do this.
///
#[derive(Debug)]
struct PersistTableWriteWorkerInner {
    /// Sending side of a channel that we can use to send commands.
    tx: UnboundedSender<(tracing::Span, PersistTableWriteCmd)>,
}

impl Drop for PersistTableWriteWorkerInner {
    fn drop(&mut self) {
        self.send(PersistTableWriteCmd::Shutdown);
        // TODO: Can't easily block on shutdown occurring.
    }
}

impl PersistTableWriteWorkerInner {
    fn new(tx: UnboundedSender<(tracing::Span, PersistTableWriteCmd)>) -> Self {
        PersistTableWriteWorkerInner { tx }
    }

    fn send(&self, cmd: PersistTableWriteCmd) {
        let span =
            info_span!(parent: None, "PersistTableWriteWorkerInner::send", otel.name = cmd.name());
        OpenTelemetryContext::obtain().attach_as_parent_to(&span);
        self.send_with_span(span, cmd)
    }

    fn send_with_span(&self, span: Span, cmd: PersistTableWriteCmd) {
        match self.tx.send((span, cmd)) {
            Ok(()) => (), // All good!
            Err(e) => {
                tracing::trace!("could not forward command: {:?}", e);
            }
        }
    }
}
