// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Ownership changes expanded against the current catalog dependencies.

use std::iter;

use mz_sql::catalog::{CatalogCluster, CatalogClusterReplica};
use mz_sql::names::ObjectId;
use mz_sql::plan::{self, Plan};
use mz_sql::session::metadata::SessionMetadata;

use crate::catalog::{self, CatalogState, Op};
use crate::session::SessionMeta;
use crate::{AdapterError, AdapterNotice};

pub(super) fn compile(
    state: &CatalogState,
    session: &SessionMeta,
    plan: Plan,
) -> Result<(Vec<Op>, Vec<AdapterNotice>), AdapterError> {
    match plan {
        Plan::AlterOwner(plan) => Ok(alter(state, session, plan)),
        Plan::ReassignOwned(plan) => Ok((reassign(state, plan)?, Vec::new())),
        _ => unreachable!("ownership plan validated"),
    }
}

fn alter(
    state: &CatalogState,
    session: &SessionMeta,
    plan::AlterOwnerPlan {
        id,
        object_type: _,
        new_owner,
    }: plan::AlterOwnerPlan,
) -> (Vec<Op>, Vec<AdapterNotice>) {
    let mut ops = vec![catalog::Op::UpdateOwner {
        id: id.clone(),
        new_owner,
    }];

    match &id {
        ObjectId::Item(global_id) => {
            let entry = state.get_entry(global_id);

            // Cannot directly change the owner of an index.
            if entry.is_index() {
                let name = state
                    .resolve_full_name(entry.name(), Some(session.conn_id()))
                    .to_string();
                return (Vec::new(), vec![AdapterNotice::AlterIndexOwner { name }]);
            }

            // Alter owner cascades down to dependent indexes.
            let dependent_index_ops = entry
                .used_by()
                .into_iter()
                .filter(|id| state.get_entry(id).is_index())
                .map(|id| catalog::Op::UpdateOwner {
                    id: ObjectId::Item(*id),
                    new_owner,
                });
            ops.extend(dependent_index_ops);

            // Alter owner cascades down to progress collections.
            let dependent_subsources =
                entry
                    .progress_id()
                    .into_iter()
                    .map(|item_id| catalog::Op::UpdateOwner {
                        id: ObjectId::Item(item_id),
                        new_owner,
                    });
            ops.extend(dependent_subsources);
        }
        ObjectId::Cluster(cluster_id) => {
            let cluster = state.get_cluster(*cluster_id);
            // Alter owner cascades down to cluster replicas.
            let managed_cluster_replica_ops =
                cluster.replicas().map(|replica| catalog::Op::UpdateOwner {
                    id: ObjectId::ClusterReplica((cluster.id(), replica.replica_id())),
                    new_owner,
                });
            ops.extend(managed_cluster_replica_ops);
        }
        _ => {}
    }

    (ops, Vec::new())
}

fn reassign(
    state: &CatalogState,
    plan::ReassignOwnedPlan {
        old_roles,
        new_role,
        reassign_ids,
    }: plan::ReassignOwnedPlan,
) -> Result<Vec<Op>, AdapterError> {
    for role_id in old_roles.iter().chain(iter::once(&new_role)) {
        state.ensure_not_reserved_role(role_id)?;
    }

    let ops = reassign_ids
        .into_iter()
        .map(|id| catalog::Op::UpdateOwner {
            id,
            new_owner: new_role,
        })
        .collect();

    Ok(ops)
}
