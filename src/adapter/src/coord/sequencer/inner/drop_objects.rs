// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_ore::collections::HashSet;
use mz_ore::instrument;
use mz_sql::catalog::ErrorMessageObjectDescription;
use mz_sql::names::ObjectId;
use mz_sql::plan;

use super::{DropOps, return_if_err};
use crate::command::ExecuteResponse;
use crate::coord::Coordinator;
use crate::{AdapterNotice, ExecuteContext};

impl Coordinator {
    #[instrument]
    pub(crate) async fn sequence_drop_objects(
        &mut self,
        mut ctx: ExecuteContext,
        plan::DropObjectsPlan {
            drop_ids,
            object_type,
            referenced_ids,
        }: plan::DropObjectsPlan,
    ) {
        let referenced_ids = referenced_ids.iter().collect::<HashSet<_>>();
        let mut objects = Vec::new();
        for obj_id in &drop_ids {
            if !referenced_ids.contains(obj_id) {
                objects.push(
                    ErrorMessageObjectDescription::from_id(
                        obj_id,
                        &self.catalog().for_session(ctx.session()),
                    )
                    .to_string(),
                );
            }
        }
        if !objects.is_empty() {
            ctx.session()
                .add_notice(AdapterNotice::CascadeDroppedObject { objects });
        }
        let expr_cache_invalidate_ids: std::collections::BTreeSet<_> = drop_ids
            .iter()
            .filter_map(|id| match id {
                ObjectId::Item(item_id) => Some(self.catalog().get_entry(item_id).global_ids()),
                _ => None,
            })
            .flatten()
            .collect();
        let DropOps {
            ops,
            dropped_active_db,
            dropped_active_cluster,
        } = return_if_err!(self.sequence_drop_common(ctx.session(), drop_ids), ctx);
        return_if_err!(self.commit_ordinary_ddl(&mut ctx, &ops).await, ctx);
        if !expr_cache_invalidate_ids.is_empty() {
            let _fut = self.catalog().update_expression_cache(
                Default::default(),
                Default::default(),
                expr_cache_invalidate_ids,
            );
        }
        fail::fail_point!("after_sequencer_drop_replica");
        if dropped_active_db {
            ctx.session()
                .add_notice(AdapterNotice::DroppedActiveDatabase {
                    name: ctx.session().vars().database().to_string(),
                });
        }
        if dropped_active_cluster {
            ctx.session()
                .add_notice(AdapterNotice::DroppedActiveCluster {
                    name: ctx.session().vars().cluster().to_string(),
                });
        }
        ctx.retire(Ok(ExecuteResponse::DroppedObject(object_type)));
    }
}
