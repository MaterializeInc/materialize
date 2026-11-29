// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Replacement frontier evidence belongs to collection incarnations, not names.
//! Every replay resolves and authorizes the original statement before accepting it.

use std::collections::BTreeMap;
use std::sync::Arc;

use mz_catalog::memory::objects::CatalogItem;
use mz_controller_types::{ClusterId, ReplicaId};
use mz_repr::{CatalogItemId, GlobalId, RelationVersion};
use mz_sql::ast::{Raw, Statement};
use mz_sql::plan::{Params, Plan, PlanNotice};

use crate::AdapterError;
use crate::catalog::{CatalogState, Op};
use crate::session::SessionMeta;

#[derive(Clone, Debug)]
pub struct ReplacementStatement {
    statement: Arc<Statement<Raw>>,
    params: Params,
    session: Arc<SessionMeta>,
    notices: Vec<PlanNotice>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ReplacementCollection {
    pub id: CatalogItemId,
    pub collections: BTreeMap<RelationVersion, GlobalId>,
    pub cluster_id: ClusterId,
    pub target_replica: Option<ReplicaId>,
}

impl ReplacementCollection {
    fn new(state: &CatalogState, id: CatalogItemId) -> Self {
        let CatalogItem::MaterializedView(mv) = state.get_entry(&id).item() else {
            unreachable!("replacement planning requires materialized views")
        };
        Self {
            id,
            collections: mv.collections.clone(),
            cluster_id: mv.cluster_id,
            target_replica: mv.target_replica,
        }
    }

    pub(crate) fn write_id(&self) -> GlobalId {
        *self
            .collections
            .last_key_value()
            .expect("materialized view collection")
            .1
    }
}

/// A frontier completion is reusable only for this pair of physical incarnations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ReplacementFrontierRequest {
    pub target: ReplacementCollection,
    pub replacement: ReplacementCollection,
}

pub(crate) enum ReplacementResolution {
    Pending(ReplacementFrontierRequest),
    Ready(Vec<Op>),
}

impl ReplacementStatement {
    pub(crate) fn new(
        statement: Arc<Statement<Raw>>,
        params: Params,
        session: SessionMeta,
    ) -> Self {
        Self {
            statement,
            params,
            session: Arc::new(session),
            notices: Vec::new(),
        }
    }

    pub(crate) fn notices(&self) -> &[PlanNotice] {
        &self.notices
    }

    pub(crate) fn plan(&mut self, state: &CatalogState) -> Result<Plan, AdapterError> {
        let (result, notices) =
            super::plan_command_with_notices(state, &self.statement, &self.params, &self.session);
        self.notices = notices;
        result.map(|(plan, _)| plan)
    }

    pub(crate) fn resolve(
        &mut self,
        state: &CatalogState,
        response: Option<ReplacementFrontierRequest>,
        is_sealed: impl FnOnce(&ReplacementCollection) -> bool,
    ) -> Result<ReplacementResolution, AdapterError> {
        let plan = match self.plan(state)? {
            Plan::AlterMaterializedViewApplyReplacement(plan) => plan,
            Plan::AlterNoop(_) => return Ok(ReplacementResolution::Ready(Vec::new())),
            _ => unreachable!("APPLY REPLACEMENT command"),
        };
        let request = ReplacementFrontierRequest {
            target: ReplacementCollection::new(state, plan.id),
            replacement: ReplacementCollection::new(state, plan.replacement_id),
        };
        // Completion can also mean the target sealed while the watch was pending.
        if is_sealed(&request.target) {
            return Err(AdapterError::ReplaceMaterializedViewSealed {
                name: state.get_entry(&plan.id).name().item.clone(),
            });
        }
        if response.as_ref() == Some(&request) {
            Ok(ReplacementResolution::Ready(vec![
                Op::AlterMaterializedViewApplyReplacement {
                    id: plan.id,
                    replacement_id: plan.replacement_id,
                },
            ]))
        } else {
            Ok(ReplacementResolution::Pending(request))
        }
    }
}
