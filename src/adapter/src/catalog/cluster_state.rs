// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Projects managed cluster configuration and observed replicas into the
//! [`ExpectedClusterState`] witness checked inside catalog transactions.
//!
//! [`project_expected`] is the one projection from catalog state to the
//! witness. Building the witness the same way wherever a write is conditioned
//! and wherever it is checked keeps the compared fields from drifting apart.

use mz_adapter_types::cluster_state::{
    AutoScalingPolicy, AvailabilityZones, BurstRecord, ClusterSchedule, ExpectedClusterState,
    ObservedReplica, OnHydrationPolicy, OnTimeout, ReconfigurationRecord, ReconfigurationStatus,
    ReconfigurationTarget, ReplicaShape,
};
use mz_catalog::memory::objects::{
    BurstState, Cluster, ClusterVariant, ClusterVariantManaged, ReconfigurationState,
};
use mz_controller_types::ClusterId;
use mz_sql::plan::OnTimeoutAction;

use crate::catalog::CatalogState;

/// Projects a managed cluster's configuration and replicas into its commit witness.
/// Returns `None` for an unmanaged cluster.
pub(crate) fn project_expected(cluster: &Cluster) -> Option<ExpectedClusterState> {
    let ClusterVariant::Managed(managed) = &cluster.config.variant else {
        return None;
    };
    // Exhaustive destructure (no `..`): a field added to the managed config is a
    // compile error here until we decide whether the witness must cover it.
    let ClusterVariantManaged {
        size,
        availability_zones,
        logging,
        arrangement_compression,
        replication_factor,
        optimizer_feature_overrides: _,
        schedule,
        auto_scaling_strategy,
        reconfiguration,
        burst,
    } = managed;
    Some(ExpectedClusterState {
        size: size.clone(),
        replication_factor: *replication_factor,
        availability_zones: AvailabilityZones(availability_zones.clone()),
        logging: logging.clone(),
        arrangement_compression: *arrangement_compression,
        schedule: cluster_schedule(schedule),
        auto_scaling_policy: auto_scaling_strategy.as_ref().map(auto_scaling_policy),
        reconfiguration: reconfiguration.as_ref().map(reconfiguration_record),
        burst: burst.as_ref().map(burst_record),
        replicas: cluster
            .replicas()
            .map(|replica| {
                (
                    replica.replica_id,
                    ObservedReplica {
                        replica_id: replica.replica_id,
                        name: replica.name.clone(),
                        shape: replica_shape(&replica.config),
                        internal: replica.config.location.internal(),
                        billed_as: replica.config.location.billed_as().is_some(),
                        pending: replica.config.location.pending(),
                    },
                )
            })
            .collect(),
    })
}

/// Whether `cluster_id`'s current managed state still equals `expected`. A
/// missing or unmanaged cluster never matches. This is the compare half of the
/// compare-and-append, evaluated inside the catalog transaction so the check and
/// the commit cannot be separated.
pub(crate) fn cluster_matches_expected(
    state: &CatalogState,
    cluster_id: ClusterId,
    expected: &ExpectedClusterState,
) -> bool {
    let Some(cluster) = state.try_get_cluster(cluster_id) else {
        return false;
    };
    project_expected(cluster).as_ref() == Some(expected)
}

fn reconfiguration_record(record: &ReconfigurationState) -> ReconfigurationRecord {
    // Exhaustive destructure (no `..`), like `project_expected`: a field added
    // to either catalog type is a compile error here until we decide whether the
    // witness must carry it.
    let ReconfigurationState {
        target,
        deadline,
        on_timeout: on_timeout_action,
        status,
    } = record;
    let mz_catalog::memory::objects::ReconfigurationTarget {
        size,
        replication_factor,
        availability_zones,
        logging,
        arrangement_compression,
    } = target;
    ReconfigurationRecord {
        target: ReconfigurationTarget {
            size: size.clone(),
            replication_factor: *replication_factor,
            availability_zones: AvailabilityZones(availability_zones.clone()),
            logging: logging.clone(),
            arrangement_compression: *arrangement_compression,
        },
        deadline: *deadline,
        on_timeout: on_timeout(*on_timeout_action),
        status: reconfiguration_status(*status),
    }
}

fn reconfiguration_status(
    status: mz_catalog::memory::objects::ReconfigurationStatus,
) -> ReconfigurationStatus {
    match status {
        mz_catalog::memory::objects::ReconfigurationStatus::InProgress => {
            ReconfigurationStatus::InProgress
        }
        mz_catalog::memory::objects::ReconfigurationStatus::Finalized => {
            ReconfigurationStatus::Finalized
        }
        mz_catalog::memory::objects::ReconfigurationStatus::TimedOut => {
            ReconfigurationStatus::TimedOut
        }
        mz_catalog::memory::objects::ReconfigurationStatus::Cancelled => {
            ReconfigurationStatus::Cancelled
        }
        mz_catalog::memory::objects::ReconfigurationStatus::ResourceExhausted => {
            ReconfigurationStatus::ResourceExhausted
        }
    }
}

fn on_timeout(action: OnTimeoutAction) -> OnTimeout {
    match action {
        OnTimeoutAction::Commit => OnTimeout::Commit,
        OnTimeoutAction::Rollback => OnTimeout::Rollback,
    }
}

fn cluster_schedule(schedule: &mz_sql::plan::ClusterSchedule) -> ClusterSchedule {
    match schedule {
        mz_sql::plan::ClusterSchedule::Manual => ClusterSchedule::Manual,
        mz_sql::plan::ClusterSchedule::Refresh {
            hydration_time_estimate,
        } => ClusterSchedule::Refresh {
            hydration_time_estimate: *hydration_time_estimate,
        },
    }
}

fn burst_record(record: &BurstState) -> BurstRecord {
    // Exhaustive destructure (no `..`), like `project_expected`: a field added
    // to the catalog type is a compile error here until the witness accounts for
    // it.
    let BurstState {
        burst_size,
        linger_duration,
        steady_ready_at,
    } = record;
    BurstRecord {
        burst_size: burst_size.clone(),
        linger_duration: *linger_duration,
        steady_ready_at: *steady_ready_at,
    }
}

fn auto_scaling_policy(strategy: &mz_sql::plan::AutoScalingStrategy) -> AutoScalingPolicy {
    let mz_sql::plan::AutoScalingStrategy { on_hydration } = strategy;
    AutoScalingPolicy {
        on_hydration: on_hydration.as_ref().map(|on_hydration| {
            let mz_sql::plan::OnHydration {
                hydration_size,
                linger_duration,
            } = on_hydration;
            OnHydrationPolicy {
                hydration_size: hydration_size.clone(),
                linger_duration: *linger_duration,
            }
        }),
    }
}

/// Map an in-memory replica config to a [`ReplicaShape`], or `None` for an
/// unmanaged replica (which the controller does not own).
fn replica_shape(config: &mz_controller::clusters::ReplicaConfig) -> Option<ReplicaShape> {
    use mz_controller::clusters::ReplicaLocation;
    let ReplicaLocation::Managed(managed) = &config.location else {
        return None;
    };
    Some(ReplicaShape {
        size: managed.size.clone(),
        availability_zones: AvailabilityZones(managed.availability_zones.clone()),
        logging: config.compute.logging.clone(),
        arrangement_compression: config.compute.arrangement_compression,
    })
}
