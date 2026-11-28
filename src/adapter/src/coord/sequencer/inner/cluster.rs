// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_catalog::memory::objects::{
    Cluster, ClusterVariant, DataSourceDesc, ReconfigurationState, ReconfigurationStatus,
    ReconfigurationTarget,
};
use mz_controller_types::ClusterId;
use mz_ore::cast::CastFrom;
use mz_sql::catalog::ObjectType;
use mz_sql::names::FullItemName;
use mz_sql::plan::AlterSetClusterPlan;
use mz_storage_types::sources::SourceConnection;
use tracing::{Instrument, Span};

use crate::coord::{
    AlterClusterAwaitReconfiguration, ClusterStage, Coordinator, Message, PlanValidity,
    StageResult, Staged,
};
use crate::{AdapterError, AdapterNotice, ExecuteContext, ExecuteResponse, session::Session};

impl Staged for ClusterStage {
    type Ctx = ExecuteContext;

    fn validity(&mut self) -> &mut PlanValidity {
        match self {
            Self::AwaitReconfiguration(stage) => &mut stage.validity,
        }
    }

    async fn stage(
        self,
        coord: &mut Coordinator,
        _ctx: &mut ExecuteContext,
    ) -> Result<StageResult<Box<Self>>, crate::AdapterError> {
        match self {
            Self::AwaitReconfiguration(stage) => {
                coord.await_reconfiguration_stage(stage.validity, stage.cluster_id, stage.target)
            }
        }
    }

    fn message(self, ctx: ExecuteContext, span: tracing::Span) -> Message {
        Message::ClusterStageReady {
            ctx,
            span,
            stage: self,
        }
    }

    fn cancel_enabled(&self) -> bool {
        true
    }
}

impl Coordinator {
    /// Polls the durable `reconfiguration` record for the foreground wait-shim.
    ///
    /// The controller owns deadline handling. This stage reports success only once
    /// the realized config reaches `target`, and otherwise keeps polling while
    /// the record is in progress.
    fn await_reconfiguration_stage(
        &self,
        validity: PlanValidity,
        cluster_id: ClusterId,
        target: ReconfigurationTarget,
    ) -> Result<StageResult<Box<ClusterStage>>, AdapterError> {
        let Some(cluster) = self.catalog().try_get_cluster(cluster_id) else {
            // The cluster was dropped out from under the reconfiguration.
            // There is nothing to wait on.
            return Ok(StageResult::Response(ExecuteResponse::AlteredObject(
                ObjectType::Cluster,
            )));
        };
        let record = match &cluster.config.variant {
            ClusterVariant::Managed(managed) => managed.reconfiguration.clone(),
            ClusterVariant::Unmanaged => None,
        };

        let realized_matches_target = match &cluster.config.variant {
            ClusterVariant::Managed(managed) => target.matches_realized_config(managed),
            ClusterVariant::Unmanaged => false,
        };

        match reconfiguration_wait_result(record.as_ref(), &target, realized_matches_target) {
            Some(result) => {
                result?;
                Ok(StageResult::Response(ExecuteResponse::AlteredObject(
                    ObjectType::Cluster,
                )))
            }
            None => {
                // Still in progress. Re-poll after the configured interval and
                // wait for the controller to resolve the record. We deliberately
                // do not consult the deadline here: erroring while the record is
                // in progress can race the controller and misreport an `ON
                // TIMEOUT COMMIT` cut-over as a timeout.
                //
                // NOTE: If the controller stops resolving a record while it is
                // in progress, the shim waits indefinitely. Cancelling the session
                // only stops waiting. It does not abort the durable reconfiguration.
                let poll_duration = self
                    .catalog
                    .system_config()
                    .cluster_alter_check_ready_interval();
                let span = Span::current();
                Ok(StageResult::Handle(mz_ore::task::spawn(
                    || "Await Cluster Reconfiguration",
                    async move {
                        tokio::time::sleep(poll_duration).await;
                        Ok(Box::new(ClusterStage::AwaitReconfiguration(
                            AlterClusterAwaitReconfiguration {
                                validity,
                                cluster_id,
                                target,
                            },
                        )))
                    }
                    .instrument(span),
                )))
            }
        }
    }

    /// Returns the full names of all sources bound to `cluster` whose
    /// connections prefer to run on a single replica, so additional replicas
    /// do not make them more fault tolerant or increase their throughput.
    fn single_replica_source_names(&self, cluster: &Cluster) -> Vec<String> {
        cluster
            .bound_objects
            .iter()
            .filter_map(|id| {
                let entry = self.catalog().get_entry(id);
                let single_replica =
                    entry
                        .source()
                        .is_some_and(|source| match &source.data_source {
                            DataSourceDesc::Ingestion { desc, .. }
                            | DataSourceDesc::OldSyntaxIngestion { desc, .. } => {
                                desc.connection.prefers_single_replica()
                            }
                            _ => false,
                        });
                single_replica.then(|| {
                    self.catalog()
                        .resolve_full_name(entry.name(), None)
                        .to_string()
                })
            })
            .collect()
    }

    /// The number of replicas `cluster` aims to run, for deciding whether to
    /// emit the single-replica-sources notice.
    ///
    /// For a managed cluster this is the replication factor, taking the target
    /// of an in-progress reconfiguration over the realized one, plus any
    /// INTERNAL or BILLED AS replicas, which are manually managed outside the
    /// replication-factor domain. Replicas belonging to a reconfiguration's
    /// hydrate-overlap are deliberately not counted: they replace the serving
    /// set at cut-over rather than adding to it. Counting the replication
    /// factor instead of replicas excludes the ordinary replicas the cluster
    /// controller creates for the target shape.
    fn notice_relevant_replica_count(&self, cluster: &Cluster) -> usize {
        match &cluster.config.variant {
            ClusterVariant::Managed(managed) => {
                let replication_factor = managed
                    .reconfiguration
                    .as_ref()
                    .filter(|record| record.is_in_progress())
                    .map_or(managed.replication_factor, |record| {
                        record.target.replication_factor
                    });
                let manual_replicas = cluster
                    .replicas()
                    .filter(|r| {
                        r.config.location.internal() || r.config.location.billed_as().is_some()
                    })
                    .count();
                usize::cast_from(replication_factor) + manual_replicas
            }
            ClusterVariant::Unmanaged => cluster.replicas().count(),
        }
    }

    /// Emits a notice if `cluster` aims to run more than one replica while
    /// containing sources that run on only one replica. Call after a command
    /// that added a replica or such a source.
    ///
    /// `creating_source` names a source the current command is creating in
    /// `cluster`. It is included in the notice even when it is not yet visible
    /// in the catalog, which happens when the creation is staged in a DDL
    /// transaction that commits later.
    pub(crate) fn notify_single_replica_sources(
        &self,
        session: &Session,
        cluster: &Cluster,
        creating_source: Option<&FullItemName>,
    ) {
        if self.notice_relevant_replica_count(cluster) <= 1 {
            return;
        }
        let mut sources = self.single_replica_source_names(cluster);
        if let Some(name) = creating_source {
            let full_name = name.to_string();
            if !sources.contains(&full_name) {
                sources.push(full_name);
            }
        }
        if !sources.is_empty() {
            session.add_notice(AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster {
                cluster: cluster.name.clone(),
                sources,
            });
        }
    }

    /// Convert a [`AlterSetClusterPlan`] to a sequence of catalog operators and adjust state.
    pub(crate) async fn sequence_alter_set_cluster(
        &self,
        _session: &Session,
        AlterSetClusterPlan { id, set_cluster: _ }: AlterSetClusterPlan,
    ) -> Result<ExecuteResponse, AdapterError> {
        // TODO: This function needs to be implemented.

        // Satisfy Clippy that this is an async func.
        async {}.await;
        let entry = self.catalog().get_entry(&id);
        match entry.item().typ() {
            _ => {
                // Unexpected; planner permitted unsupported plan.
                Err(AdapterError::Unsupported("ALTER SET CLUSTER"))
            }
        }
    }
}

/// Returns the foreground result, or `None` while the awaited target is pending.
///
/// Records are overwritten by later ALTERs, so success is defined by realized
/// state rather than record identity. A waiter follows a record only while that
/// record still carries its target.
fn reconfiguration_wait_result(
    record: Option<&ReconfigurationState>,
    awaited_target: &ReconfigurationTarget,
    realized_matches_target: bool,
) -> Option<Result<(), AdapterError>> {
    if realized_matches_target {
        return Some(Ok(()));
    }
    let Some(record) = record.filter(|record| record.target == *awaited_target) else {
        return Some(Err(AdapterError::AlterClusterSuperseded));
    };
    match record.status {
        ReconfigurationStatus::InProgress => None,
        ReconfigurationStatus::ResourceExhausted => {
            Some(Err(AdapterError::AlterClusterResourceExhausted))
        }
        ReconfigurationStatus::TimedOut => Some(Err(AdapterError::AlterClusterTimeout)),
        ReconfigurationStatus::Finalized | ReconfigurationStatus::Cancelled => {
            Some(Err(AdapterError::AlterClusterSuperseded))
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_controller::clusters::ReplicaLogging;
    use mz_controller_types::DEFAULT_REPLICA_LOGGING_INTERVAL;

    use super::*;
    use mz_repr::Timestamp;
    use mz_sql::plan::OnTimeoutAction;

    fn target(size: &str, rf: u32, azs: &[&str], log_logging: bool) -> ReconfigurationTarget {
        ReconfigurationTarget {
            size: size.to_string(),
            replication_factor: rf,
            availability_zones: azs.iter().map(|s| s.to_string()).collect(),
            logging: ReplicaLogging {
                log_logging,
                interval: Some(DEFAULT_REPLICA_LOGGING_INTERVAL),
            },
            arrangement_compression: false,
        }
    }

    #[mz_ore::test]
    fn foreground_wait_succeeds_when_target_is_realized() {
        let awaited = target("200cc", 1, &[], false);
        let record = ReconfigurationState {
            target: target("300cc", 1, &[], false),
            deadline: Timestamp::from(0),
            on_timeout: OnTimeoutAction::Rollback,
            status: ReconfigurationStatus::InProgress,
        };

        assert!(matches!(
            reconfiguration_wait_result(Some(&record), &awaited, true),
            Some(Ok(()))
        ));
    }

    #[mz_ore::test]
    fn foreground_wait_follows_matching_target() {
        let awaited = target("200cc", 1, &[], false);
        let mut record = ReconfigurationState {
            target: awaited.clone(),
            deadline: Timestamp::from(0),
            on_timeout: OnTimeoutAction::Rollback,
            status: ReconfigurationStatus::InProgress,
        };

        assert!(reconfiguration_wait_result(Some(&record), &awaited, false).is_none());

        record.status = ReconfigurationStatus::ResourceExhausted;
        assert!(matches!(
            reconfiguration_wait_result(Some(&record), &awaited, false),
            Some(Err(AdapterError::AlterClusterResourceExhausted))
        ));

        record.status = ReconfigurationStatus::TimedOut;
        assert!(matches!(
            reconfiguration_wait_result(Some(&record), &awaited, false),
            Some(Err(AdapterError::AlterClusterTimeout))
        ));
    }

    #[mz_ore::test]
    fn foreground_wait_reports_superseded_target() {
        let awaited = target("200cc", 1, &[], false);
        let record = ReconfigurationState {
            target: target("300cc", 1, &[], false),
            deadline: Timestamp::from(0),
            on_timeout: OnTimeoutAction::Rollback,
            status: ReconfigurationStatus::InProgress,
        };

        assert!(matches!(
            reconfiguration_wait_result(Some(&record), &awaited, false),
            Some(Err(AdapterError::AlterClusterSuperseded))
        ));
        assert!(matches!(
            reconfiguration_wait_result(None, &awaited, false),
            Some(Err(AdapterError::AlterClusterSuperseded))
        ));
    }
}
