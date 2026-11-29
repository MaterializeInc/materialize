// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use mz_controller::clusters::ReplicaLocation;
use mz_dyncfg::ParameterScope;

use crate::catalog::{CatalogState, Op};
use crate::config::{
    ClusterEvalContext, ClusterScopeContext, ReplicaEvalContext, ReplicaScopeContext,
    ScopedParameters, ScopedParametersScope, SynchronizedParameters, SystemParameterFrontend,
};

impl CatalogState {
    /// Evaluates scoped overrides for objects created by `ops` against this candidate.
    ///
    /// Commit the returned writes with the creates, before provisioning replicas
    /// that freeze configuration. Returns `None` without a frontend or scoped
    /// creates. An installed frontend emits even empty overrides so replay can
    /// clear an earlier value within the created objects' scope.
    pub(crate) fn scoped_overrides_create_op(
        &self,
        ops: &[Op],
        frontend: Option<&SystemParameterFrontend>,
    ) -> Option<Op> {
        let frontend = frontend?;
        let mut created_clusters = BTreeMap::new();
        let mut clusters = Vec::new();
        for op in ops {
            let Op::CreateCluster { id, name, .. } = op else {
                continue;
            };
            let cluster = ClusterScopeContext {
                id: id.to_string(),
                name: name.clone(),
                is_builtin: id.is_system(),
            };
            created_clusters.insert(*id, cluster.clone());
            clusters.push(ClusterEvalContext {
                cluster_id: *id,
                cluster,
            });
        }

        let mut replicas = Vec::new();
        for op in ops {
            let Op::CreateClusterReplica {
                cluster_id,
                replica_id,
                name,
                config,
                ..
            } = op
            else {
                continue;
            };
            let ReplicaLocation::Managed(location) = &config.location else {
                continue;
            };
            let Some(cluster) = created_clusters.get(cluster_id).cloned().or_else(|| {
                self.try_get_cluster(*cluster_id)
                    .map(|cluster| ClusterScopeContext {
                        id: cluster_id.to_string(),
                        name: cluster.name.clone(),
                        is_builtin: cluster_id.is_system(),
                    })
            }) else {
                continue;
            };
            replicas.push(ReplicaEvalContext {
                cluster_id: *cluster_id,
                replica_id: *replica_id,
                replica: ReplicaScopeContext {
                    id: replica_id.to_string(),
                    name: name.clone(),
                    is_builtin: cluster_id.is_system(),
                    size: location.size.clone(),
                    size_family: location.allocation.family().to_string(),
                    cluster_id: cluster_id.to_string(),
                    cluster_name: cluster.name.clone(),
                },
                cluster,
            });
        }

        if clusters.is_empty() && replicas.is_empty() {
            return None;
        }
        let system_config = self.system_config();

        // Partition the synced parameters by scope class, as the sync loop does,
        // so we evaluate exactly the flags in use at each scope.
        let replica_param_names: Vec<&'static str> = system_config
            .iter_synced()
            .filter(|var| var.scope() == ParameterScope::Replica)
            .map(|var| var.name())
            .collect();
        let cluster_param_names: Vec<&'static str> = system_config
            .iter_synced()
            .filter(|var| var.scope() == ParameterScope::Cluster)
            .map(|var| var.name())
            .collect();

        let params = SynchronizedParameters::new(system_config.clone());
        let mut evaluated = ScopedParameters::default();
        if !cluster_param_names.is_empty() && !clusters.is_empty() {
            evaluated.cluster =
                frontend.pull_cluster_overrides(&params, &cluster_param_names, &clusters);
        }
        if !replica_param_names.is_empty() && !replicas.is_empty() {
            evaluated.replica =
                frontend.pull_replica_overrides(&params, &replica_param_names, &replicas);
        }
        // Prune only within the objects this transaction creates. A later
        // statement in a DDL transaction can replace an earlier folded value,
        // but this never touches an unrelated object's override.
        let prune_scope = ScopedParametersScope {
            clusters: clusters.iter().map(|cluster| cluster.cluster_id).collect(),
            replicas: replicas.iter().map(|replica| replica.replica_id).collect(),
        };
        Some(Op::UpdateScopedSystemParameters {
            scoped: evaluated,
            prune_scope,
        })
    }
}

#[cfg(test)]
mod tests {
    use mz_build_info::DUMMY_BUILD_INFO;
    use mz_controller_types::{ClusterId, ReplicaId};
    use mz_ore::metrics::MetricsRegistry;
    use mz_sql::catalog::EnvironmentId;
    use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;

    use super::*;
    use crate::catalog::{Catalog, ReplicaCreateDropReason};
    use crate::config::{SystemParameterSyncClientConfig, SystemParameterSyncConfig};

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)]
    async fn scoped_create_evaluation_bounds_pruning() {
        let config = SystemParameterSyncConfig::new(
            EnvironmentId::for_tests(),
            &DUMMY_BUILD_INFO,
            &MetricsRegistry::new(),
            BTreeMap::new(),
            SystemParameterSyncClientConfig::File {
                path: "unused-scoped-config.json".into(),
            },
        );
        let frontend = SystemParameterFrontend::from(&config)
            .await
            .expect("file frontend");
        Catalog::with_debug(|catalog| async move {
            let cluster = catalog.clusters().next().expect("bootstrap cluster");
            let replica = catalog
                .clusters()
                .flat_map(|cluster| cluster.replicas())
                .find(|replica| matches!(&replica.config.location, ReplicaLocation::Managed(_)))
                .expect("bootstrap managed replica");
            let cluster_id = ClusterId::user(100).expect("valid cluster ID");
            let replica_id = ReplicaId::User(100);
            let ops = vec![
                Op::CreateCluster {
                    id: cluster_id,
                    name: "scoped_candidate".into(),
                    introspection_sources: Vec::new(),
                    owner_id: MZ_SYSTEM_ROLE_ID,
                    config: cluster.config.clone(),
                },
                Op::CreateClusterReplica {
                    cluster_id,
                    replica_id,
                    name: "scoped_replica".into(),
                    config: replica.config.clone(),
                    owner_id: MZ_SYSTEM_ROLE_ID,
                    reason: ReplicaCreateDropReason::Manual,
                },
            ];
            let state = catalog.state();
            assert!(state.try_get_cluster(cluster_id).is_none());
            let Some(Op::UpdateScopedSystemParameters {
                scoped,
                prune_scope,
            }) = state.scoped_overrides_create_op(&ops, Some(&frontend))
            else {
                panic!("new cluster and replica must be evaluated together");
            };
            assert!(scoped.is_empty(), "file frontend has no scoped overrides");
            assert_eq!(prune_scope.clusters, [cluster_id].into_iter().collect());
            assert_eq!(prune_scope.replicas, [replica_id].into_iter().collect());
            assert!(state.scoped_overrides_create_op(&ops, None).is_none());
            assert!(
                state
                    .scoped_overrides_create_op(&[], Some(&frontend))
                    .is_none()
            );

            let mut replica_ops = vec![ops[1].clone()];
            let Op::CreateClusterReplica { cluster_id, .. } = &mut replica_ops[0] else {
                unreachable!();
            };
            *cluster_id = cluster.id;
            let Some(Op::UpdateScopedSystemParameters {
                scoped,
                prune_scope,
            }) = state.scoped_overrides_create_op(&replica_ops, Some(&frontend))
            else {
                panic!("replica must resolve its existing parent in the candidate");
            };
            assert!(scoped.is_empty());
            assert!(
                prune_scope.clusters.is_empty(),
                "do not prune the existing parent"
            );
            assert_eq!(prune_scope.replicas, [replica_id].into_iter().collect());
            catalog.expire().await;
        })
        .await;
    }
}
