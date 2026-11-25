// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_catalog::memory::error::ErrorKind;
use mz_sql::catalog::CatalogError;

use crate::command::ExecuteResponse;
use crate::coord::Coordinator;
use crate::{AdapterError, AdapterNotice, ExecuteContext, catalog};

impl Coordinator {
    /// Sequences SQL whose remaining work is a catalog transaction and fixed
    /// response. Startup and statements with separate completion effects retain
    /// their own owners.
    pub(crate) async fn sequence_catalog_commit(
        &mut self,
        ctx: ExecuteContext,
        ops: Vec<catalog::Op>,
        response: ExecuteResponse,
    ) {
        self.sequence_catalog_commit_with_exists_notice(ctx, ops, response, None)
            .await;
    }

    /// Converts only the matching terminal namespace-exists error to a notice.
    /// Contention and structural replanning retain the notice without emitting it.
    pub(super) async fn sequence_catalog_commit_with_exists_notice(
        &mut self,
        ctx: ExecuteContext,
        ops: Vec<catalog::Op>,
        response: ExecuteResponse,
        already_exists_notice: Option<AdapterNotice>,
    ) {
        let mut ctx = ctx;
        let result = self.commit_ordinary_ddl(&mut ctx, &ops).await;
        if matches!(response, ExecuteResponse::CreatedRole)
            && let Some(notice) = self.should_emit_rbac_notice(ctx.session())
        {
            ctx.session().add_notice(notice);
        }
        match (result, already_exists_notice) {
            (
                Err(AdapterError::Catalog(mz_catalog::memory::error::Error {
                    kind: ErrorKind::Sql(CatalogError::DatabaseAlreadyExists(_)),
                })),
                Some(notice @ AdapterNotice::DatabaseAlreadyExists { .. }),
            )
            | (
                Err(AdapterError::Catalog(mz_catalog::memory::error::Error {
                    kind: ErrorKind::Sql(CatalogError::SchemaAlreadyExists(_)),
                })),
                Some(notice @ AdapterNotice::SchemaAlreadyExists { .. }),
            ) => ctx.session().add_notice(notice),
            (Err(error), _) => return ctx.retire(Err(error)),
            (Ok(()), _) => (),
        }
        ctx.retire(Ok(response));
    }
}
