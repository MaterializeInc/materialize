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
use crate::coord::{CatalogCommitEffect, CatalogCommitOps, Coordinator};
use crate::{AdapterNotice, ExecuteContext};

impl Coordinator {
    #[instrument]
    pub(crate) async fn sequence_drop_objects(
        &mut self,
        ctx: ExecuteContext,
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
        let expr_cache_invalidate_ids = drop_ids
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
        self.sequence_catalog_commit_ops(
            ctx,
            CatalogCommitOps::Ready(ops),
            ExecuteResponse::DroppedObject(object_type),
            Some(CatalogCommitEffect::Dropped {
                dropped_active_db,
                dropped_active_cluster,
                expr_cache_invalidate_ids,
            }),
        )
        .await;
    }
}
