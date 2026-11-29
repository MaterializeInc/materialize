// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Cluster creation compiled against the commit candidate before allocating replica IDs.

pub(crate) mod alter;

use std::sync::Arc;

use itertools::Itertools;

use mz_catalog::builtin::BUILTINS;
use mz_catalog::memory::objects::{ClusterConfig, ClusterVariant, ClusterVariantManaged};
use mz_compute_types::config::ComputeReplicaConfig;
use mz_controller::clusters::{ReplicaConfig, ReplicaLocation, ReplicaLogging};
use mz_controller_types::{ClusterId, ReplicaId};
use mz_repr::role_id::RoleId;
use mz_sql::ast::{Raw, Statement};
use mz_sql::catalog::CatalogCluster;
use mz_sql::plan::{CreateClusterPlan, CreateClusterReplicaPlan, CreateClusterVariant};
use mz_sql::plan::{Params, Plan, PlanNotice};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::vars::{MAX_REPLICAS_PER_CLUSTER, SystemVars, Var};

use crate::catalog::{
    CatalogState, CommandExecutionError, CommandWork, Op, ReplicaCreateDropReason,
};
use crate::session::SessionMeta;
use crate::{AdapterError, AdapterNotice};

use super::{CommandExecution, ExecutionOutcome};

#[derive(Clone, Debug)]
pub struct ClusterStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    cluster_id: Option<ClusterId>,
    // A replay can resolve a replica target in the other ID namespace. Retain
    // each namespace's slots so later retries do not reallocate compatible IDs.
    user_replica_ids: Vec<ReplicaId>,
    system_replica_ids: Vec<ReplicaId>,
    notices: Vec<PlanNotice>,
    skipped_notice: Option<AdapterNotice>,
    replica_cluster: Option<ClusterId>,
}

impl ClusterStatement {
    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            cluster_id: None,
            user_replica_ids: Vec::new(),
            system_replica_ids: Vec::new(),
            notices: Vec::new(),
            skipped_notice: None,
            replica_cluster: None,
        }
    }

    pub(crate) fn plan(&mut self, state: &CatalogState) -> Result<Plan, AdapterError> {
        let (result, notices) =
            super::plan_command_with_notices(state, &self.statement, &self.params, &self.session);
        self.notices = notices;
        let (plan, _) = result?;
        match plan {
            Plan::CreateCluster(_) | Plan::CreateClusterReplica(_) => Ok(plan),
            _ => Err(AdapterError::Unsupported("non-cluster creation intent")),
        }
    }

    pub(crate) fn allocate_cluster(&mut self, id: ClusterId) {
        assert!(
            self.cluster_id.replace(id).is_none(),
            "cluster identity allocated once"
        );
    }

    pub(crate) fn record_replica_ids(&mut self, cluster_id: ClusterId, ids: Vec<ReplicaId>) {
        assert!(
            ids.iter()
                .all(|id| id.is_system() == cluster_id.is_system())
        );
        let slots = if cluster_id.is_system() {
            &mut self.system_replica_ids
        } else {
            &mut self.user_replica_ids
        };
        slots.extend(ids);
    }

    pub(super) fn compile(
        &mut self,
        state: &CatalogState,
        index: usize,
    ) -> Result<CommandExecution<'_>, CommandExecutionError> {
        self.notices.clear();
        self.skipped_notice = None;
        self.replica_cluster = None;
        let plan = self.plan(state)?;
        let creation = match plan {
            Plan::CreateCluster(plan) => ClusterCreation::cluster(
                state,
                &self.session,
                self.cluster_id
                    .expect("cluster identity allocated at admission"),
                plan,
            )?,
            Plan::CreateClusterReplica(plan) => {
                ClusterCreation::replica(state, &self.session, plan)?
            }
            _ => unreachable!("cluster plan validated"),
        };
        let slots = if creation.cluster_id.is_system() {
            &self.system_replica_ids
        } else {
            &self.user_replica_ids
        };
        if creation.replicas.len() > slots.len() {
            return Err(CommandExecutionError::Pending {
                index,
                work: CommandWork::AllocateClusterReplicas {
                    cluster_id: creation.cluster_id,
                    count: creation.replicas.len() - slots.len(),
                },
            });
        }
        let is_replica = creation.cluster.is_none();
        let mut ops: Vec<_> = creation.cluster.into_iter().collect();
        let replica_count = creation.replicas.len();
        ops.extend(
            creation
                .replicas
                .into_iter()
                .zip_eq(slots.iter().copied().take(replica_count))
                .map(|(replica, replica_id)| Op::CreateClusterReplica {
                    cluster_id: creation.cluster_id,
                    replica_id,
                    name: replica.name,
                    config: replica.config,
                    owner_id: replica.owner_id,
                    reason: ReplicaCreateDropReason::Manual,
                }),
        );
        state.validate_resource_limits(&ops, self.session.conn_id())?;
        self.replica_cluster = is_replica.then_some(creation.cluster_id);
        Ok(CommandExecution {
            ops,
            outcome: creation
                .if_not_exists
                .then_some(ExecutionOutcome::CreateCluster {
                    is_replica,
                    name: creation.name,
                    skipped_notice: &mut self.skipped_notice,
                }),
        })
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }
    pub(crate) fn skipped_notice(&self) -> Option<AdapterNotice> {
        self.skipped_notice.clone()
    }
    pub(crate) fn replica_cluster(&self) -> Option<ClusterId> {
        self.replica_cluster
    }
}

pub(super) struct ReplicaCreation {
    pub name: String,
    pub config: ReplicaConfig,
    pub owner_id: RoleId,
}

pub(super) struct ClusterCreation {
    pub cluster: Option<Op>,
    pub cluster_id: ClusterId,
    pub replicas: Vec<ReplicaCreation>,
    pub name: String,
    pub if_not_exists: bool,
}

impl ClusterCreation {
    pub(super) fn cluster(
        state: &CatalogState,
        session: &SessionMeta,
        id: ClusterId,
        plan: CreateClusterPlan,
    ) -> Result<Self, AdapterError> {
        let owner_id = *session.current_role_id();
        let allowed_sizes = state.get_role_allowed_cluster_sizes(&Some(owner_id));
        let variant = match &plan.variant {
            CreateClusterVariant::Managed(plan) => ClusterVariant::Managed(ClusterVariantManaged {
                size: plan.size.clone(),
                availability_zones: plan.availability_zones.clone(),
                logging: logging(&plan.compute),
                arrangement_compression: plan.compute.arrangement_compression,
                replication_factor: plan.replication_factor,
                optimizer_feature_overrides: plan.optimizer_feature_overrides.clone(),
                schedule: plan.schedule.clone(),
                auto_scaling_strategy: plan.auto_scaling_strategy.clone(),
                reconfiguration: None,
                burst: None,
            }),
            CreateClusterVariant::Unmanaged(_) => ClusterVariant::Unmanaged,
        };
        let cluster = Op::CreateCluster {
            id,
            name: plan.name.clone(),
            introspection_sources: BUILTINS::logs().collect(),
            owner_id,
            config: ClusterConfig {
                variant,
                workload_class: plan.workload_class,
                query_policy: plan.query_policy,
            },
        };
        let replicas = match plan.variant {
            CreateClusterVariant::Managed(plan) => {
                ensure_valid_azs(state, plan.availability_zones.iter())?;
                state.ensure_valid_replica_size(&allowed_sizes, &plan.size, false)?;
                if let Some(hydration) = plan
                    .auto_scaling_strategy
                    .as_ref()
                    .and_then(|strategy| strategy.on_hydration.as_ref())
                {
                    state.ensure_valid_replica_size(
                        &allowed_sizes,
                        &hydration.hydration_size,
                        false,
                    )?;
                }
                validate_replica_count(state, id, i64::from(plan.replication_factor))?;
                (0..plan.replication_factor)
                    .map(|index| {
                        let location = mz_catalog::durable::ReplicaLocation::Managed {
                            availability_zones: Vec::new(),
                            billed_as: None,
                            internal: false,
                            size: plan.size.clone(),
                            pending: false,
                        };
                        Ok(ReplicaCreation {
                            name: mz_catalog::durable::managed_cluster_replica_name(index),
                            config: ReplicaConfig {
                                location: state.concretize_replica_location(
                                    location,
                                    &allowed_sizes,
                                    (!plan.availability_zones.is_empty())
                                        .then_some(plan.availability_zones.as_slice()),
                                    false,
                                )?,
                                compute: ComputeReplicaConfig {
                                    logging: logging(&plan.compute),
                                    arrangement_compression: plan.compute.arrangement_compression,
                                },
                            },
                            owner_id,
                        })
                    })
                    .collect::<Result<Vec<_>, AdapterError>>()?
            }
            CreateClusterVariant::Unmanaged(plan) => {
                ensure_valid_azs(
                    state,
                    plan.replicas.iter().filter_map(|(_, config)| match config {
                        mz_sql::plan::ReplicaConfig::Orchestrated {
                            availability_zone, ..
                        } => availability_zone.as_ref(),
                        mz_sql::plan::ReplicaConfig::Unorchestrated { .. } => None,
                    }),
                )?;
                validate_replica_count(
                    state,
                    id,
                    i64::try_from(plan.replicas.len()).unwrap_or(i64::MAX),
                )?;
                plan.replicas
                    .into_iter()
                    .map(|(name, config)| {
                        if let mz_sql::plan::ReplicaConfig::Orchestrated {
                            internal,
                            billed_as,
                            ..
                        } = &config
                        {
                            validate_internal(session, *internal, billed_as.as_deref(), false)?;
                            if let Some(size) = billed_as {
                                ensure_valid_billed_as(state, size)?;
                            }
                        }
                        Ok(ReplicaCreation {
                            name,
                            config: concretize_replica(state, &allowed_sizes, config)?,
                            owner_id,
                        })
                    })
                    .collect::<Result<Vec<_>, AdapterError>>()?
            }
        };
        Ok(Self {
            cluster: Some(cluster),
            cluster_id: id,
            replicas,
            name: plan.name,
            if_not_exists: plan.if_not_exists,
        })
    }

    pub(super) fn replica(
        state: &CatalogState,
        session: &SessionMeta,
        plan: CreateClusterReplicaPlan,
    ) -> Result<Self, AdapterError> {
        if let mz_sql::plan::ReplicaConfig::Orchestrated {
            availability_zone: Some(az),
            ..
        } = &plan.config
        {
            ensure_valid_azs(state, [az])?;
        }
        let allowed_sizes = state.get_role_allowed_cluster_sizes(&Some(*session.current_role_id()));
        let config = concretize_replica(state, &allowed_sizes, plan.config)?;
        let cluster = state.get_cluster(plan.cluster_id);
        if let ReplicaLocation::Managed(location) = &config.location {
            validate_internal(
                session,
                location.internal,
                location.billed_as.as_deref(),
                cluster.is_managed(),
            )?;
            if let Some(size) = &location.billed_as {
                ensure_valid_billed_as(state, size)?;
            }
        }
        Ok(Self {
            cluster: None,
            cluster_id: plan.cluster_id,
            name: format!("{}.{}", cluster.name, plan.name),
            if_not_exists: plan.if_not_exists,
            replicas: vec![ReplicaCreation {
                name: plan.name,
                config,
                owner_id: cluster.owner_id(),
            }],
        })
    }
}

fn logging(compute: &mz_sql::plan::ComputeReplicaConfig) -> ReplicaLogging {
    compute
        .introspection
        .as_ref()
        .map_or_else(ReplicaLogging::default, |config| ReplicaLogging {
            log_logging: config.debugging,
            interval: Some(config.interval),
        })
}

fn validate_replica_count(
    state: &CatalogState,
    id: ClusterId,
    count: i64,
) -> Result<(), AdapterError> {
    if id.is_user() {
        state.validate_resource_limit(
            || 0,
            count,
            SystemVars::max_replicas_per_cluster,
            "cluster replica",
            MAX_REPLICAS_PER_CLUSTER.name(),
        )?;
    }
    Ok(())
}

fn ensure_valid_azs<'a>(
    state: &CatalogState,
    azs: impl IntoIterator<Item = &'a String>,
) -> Result<(), AdapterError> {
    for az in azs {
        if !state.availability_zones().contains(az) {
            return Err(AdapterError::InvalidClusterReplicaAz {
                az: az.clone(),
                expected: state.availability_zones().to_vec(),
            });
        }
    }
    Ok(())
}

fn validate_internal(
    session: &SessionMeta,
    internal: bool,
    billed_as: Option<&str>,
    managed: bool,
) -> Result<(), AdapterError> {
    if !session.user().is_internal() && (internal || billed_as.is_some()) {
        return Err(AdapterError::Unstructured(anyhow::anyhow!(
            "cannot specify INTERNAL or BILLED AS as non-internal user"
        )));
    }
    if managed && !internal {
        return Err(AdapterError::Unstructured(anyhow::anyhow!(
            "must specify INTERNAL when creating a replica in a managed cluster"
        )));
    }
    if billed_as.is_some() && !internal {
        return Err(AdapterError::Unstructured(anyhow::anyhow!(
            "must specify INTERNAL when specifying BILLED AS"
        )));
    }
    Ok(())
}

fn ensure_valid_billed_as(state: &CatalogState, size: &str) -> Result<(), AdapterError> {
    if state.cluster_replica_sizes().0.contains_key(size) {
        Ok(())
    } else {
        Err(AdapterError::Unstructured(anyhow::anyhow!(
            "unknown cluster replica size {size} in BILLED AS"
        )))
    }
}

fn concretize_replica(
    state: &CatalogState,
    allowed_sizes: &Vec<String>,
    config: mz_sql::plan::ReplicaConfig,
) -> Result<ReplicaConfig, AdapterError> {
    let (compute, location) = match config {
        mz_sql::plan::ReplicaConfig::Unorchestrated {
            storagectl_addrs,
            computectl_addrs,
            compute,
        } => (
            compute,
            mz_catalog::durable::ReplicaLocation::Unmanaged {
                storagectl_addrs,
                computectl_addrs,
            },
        ),
        mz_sql::plan::ReplicaConfig::Orchestrated {
            availability_zone,
            billed_as,
            compute,
            internal,
            size,
        } => (
            compute,
            mz_catalog::durable::ReplicaLocation::Managed {
                availability_zones: availability_zone.into_iter().collect(),
                billed_as,
                internal,
                size,
                pending: false,
            },
        ),
    };
    Ok(ReplicaConfig {
        location: state.concretize_replica_location(location, allowed_sizes, None, false)?,
        compute: ComputeReplicaConfig {
            logging: logging(&compute),
            arrangement_compression: compute.arrangement_compression,
        },
    })
}

#[cfg(test)]
mod tests;
