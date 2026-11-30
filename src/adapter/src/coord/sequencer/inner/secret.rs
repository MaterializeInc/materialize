// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::sync::Arc;

use mz_expr::MirScalarExpr;
use mz_repr::{Datum, RowArena};
use mz_sql::catalog::ObjectType;
use mz_sql::plan;
use tracing::{Instrument, Span};

use crate::coord::Coordinator;
use crate::optimize::dataflows::{EvalTime, ExprPrep, ExprPrepOneShot};
use crate::session::Session;
use crate::{AdapterError, AdapterNotice, ExecuteContext, ExecuteResponse, catalog};

impl Coordinator {
    pub(in crate::coord) fn extract_secret(
        &self,
        session: &Session,
        secret_as: &mut MirScalarExpr,
    ) -> Result<Vec<u8>, AdapterError> {
        let temp_storage = RowArena::new();
        let style = ExprPrepOneShot {
            logical_time: EvalTime::NotAvailable,
            session,
            catalog_state: self.catalog().state(),
        };
        // Preparing and evaluating the secret expression can fail with an error
        // that embeds the value being evaluated (e.g. a `bytea` parse error quotes
        // its input). That value is the secret itself, so we discard the underlying
        // error and surface a vague message, to avoid including the secret in the
        // statement log (or some other log file somewhere). We wrap both calls,
        // rather than just the ones that leak today, so a future error added to
        // either is covered by default.
        let secret_eval_err =
            || AdapterError::Unstructured(anyhow::anyhow!("could not evaluate secret value"));
        style
            .prep_scalar_expr(secret_as)
            .map_err(|_| secret_eval_err())?;
        let evaled = secret_as
            .eval_constant_foldable(&temp_storage)
            .map_err(|_| secret_eval_err())?;

        if evaled == Datum::Null {
            coord_bail!("secret value can not be null");
        }

        let payload = evaled.unwrap_bytes();

        // Limit the size of a secret to 512 KiB
        // This is the largest size of a single secret in Consul/Kubernetes
        // We are enforcing this limit across all types of Secrets Controllers
        // Most secrets are expected to be roughly 75B
        if payload.len() > 1024 * 512 {
            coord_bail!("secrets can not be bigger than 512KiB")
        }

        // Enforce that all secrets are valid UTF-8 for now. We expect to lift
        // this restriction in the future, when we discover a connection type
        // that requires binary secrets, but for now it is convenient to ensure
        // here that `SecretsReader::read_string` can never fail due to invalid
        // UTF-8.
        //
        // If you want to remove this line, verify that no caller of
        // `SecretsReader::read_string` will panic if the secret contains
        // invalid UTF-8.
        if std::str::from_utf8(payload).is_err() {
            // Similarly to above, intentionally produce a vague error message
            // (rather than  including the invalid bytes, for example), to avoid
            // including secret material in the error message.
            coord_bail!("secret value must be valid UTF-8");
        }

        Ok(Vec::from(payload))
    }

    pub(in crate::coord) fn sequence_alter_secret_command(
        &self,
        mut ctx: ExecuteContext,
        statement: Arc<mz_sql::ast::Statement<mz_sql::ast::Raw>>,
        params: mz_sql::plan::Params,
    ) {
        ctx.finish_ddl_on_coordinator = true;
        let (plan, notices) = match catalog::command::secret::plan_alter(
            self.catalog().state(),
            &statement,
            &params,
            &ctx.session().meta(),
        ) {
            Ok(compiled) => compiled,
            Err(error) => return ctx.retire(Err(error)),
        };
        let plan = plan::Plan::AlterSecret(plan);
        if let Err(error) = self.prepare_command_execution(&mut ctx, &plan) {
            return ctx.retire(Err(error));
        }
        let plan::Plan::AlterSecret(plan::AlterSecretPlan { id, mut secret_as }) = plan else {
            unreachable!("ALTER SECRET plan");
        };
        let payload = match self.extract_secret(ctx.session(), &mut secret_as) {
            Ok(payload) => payload,
            Err(error) => return ctx.retire(Err(error)),
        };
        let contents = std::str::from_utf8(&payload).expect("validated secret UTF-8");
        if let Err(error) = self.check_secret_content_guards_of_dependents(id, contents) {
            return ctx.retire(Err(error));
        }
        ctx.session()
            .add_notices(notices.into_iter().map(AdapterNotice::PlanNotice));
        let request =
            catalog::command::secret::SecretWrite::new(id, mz_ore::secure::Zeroizing::new(payload));
        let controller = Arc::clone(&self.secrets_controller);
        let reader = self.caching_secrets_reader.clone();
        // Admission is the permission/guard boundary. The overwrite is not canceled
        // or replayed, and concurrent DROP can still leave an orphan until restart.
        mz_ore::task::spawn(
            || "alter_secret_effect",
            async move {
                let response = request.clone().execute(controller.as_ref(), &reader).await;
                ctx.retire(
                    request
                        .accept(response)
                        .map(|()| ExecuteResponse::AlteredObject(ObjectType::Secret)),
                );
            }
            .instrument(Span::current()),
        );
    }
}
