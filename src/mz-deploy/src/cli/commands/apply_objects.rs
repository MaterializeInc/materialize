// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Shared helpers for apply commands that reconcile grants/comments on database objects.

use crate::cli::CliError;
use crate::cli::commands::grants;
use crate::cli::executor::DeploymentExecutor;
use crate::client::Client;
use crate::project::ir::compiled;
use crate::project::ir::object_id::ObjectId;
use mz_sql_parser::ast::{CommentObjectType, CommentStatement, Raw};
use std::collections::BTreeMap;

/// Reconcile grants and comments for one database object, executing only the
/// comment statements that change a comment in the catalog.
pub async fn reconcile_grants_and_comments(
    client: &Client,
    executor: &DeploymentExecutor<'_>,
    obj_id: &ObjectId,
    typed_obj: &compiled::DatabaseObject,
    grant_kind: &grants::GrantObjectKind,
) -> Result<(), CliError> {
    grants::reconcile(client, executor, obj_id, &typed_obj.grants, grant_kind).await?;
    if typed_obj.comments.is_empty() {
        return Ok(());
    }
    let live = client
        .introspection()
        .get_database_object_comments(
            grant_kind.catalog_table(),
            obj_id.expect_database(),
            obj_id.schema(),
            obj_id.object(),
        )
        .await
        .map_err(CliError::Connection)?;
    for comment in changed_comments(live, &typed_obj.comments) {
        executor.execute_sql(comment).await?;
    }
    Ok(())
}

/// The statements of `comments` that change a comment in `live` when executed
/// in order.
fn changed_comments(
    mut live: BTreeMap<Option<String>, String>,
    comments: &[CommentStatement<Raw>],
) -> Vec<&CommentStatement<Raw>> {
    let mut changed = Vec::new();
    for comment in comments {
        // Project validation only admits comments on the object itself and on
        // its columns.
        let column = match &comment.object {
            CommentObjectType::Column { name } => Some(name.column.as_str().to_string()),
            _ => None,
        };
        // A removal always runs, so that the server still rejects an unknown
        // column, or an object of another type under the declared name.
        if comment.comment.is_none() || live.get(&column) != comment.comment.as_ref() {
            match &comment.comment {
                Some(text) => live.insert(column, text.clone()),
                None => live.remove(&column),
            };
            changed.push(comment);
        }
    }
    changed
}

#[cfg(test)]
mod tests {
    use super::*;
    use mz_sql_parser::ast::Statement;
    use mz_sql_parser::parser::parse_statements;

    fn parse_comment(sql: &str) -> CommentStatement<Raw> {
        let stmts = parse_statements(sql).unwrap();
        match stmts.into_iter().next().unwrap().ast {
            Statement::Comment(c) => c,
            other => panic!("expected COMMENT, got: {}", other),
        }
    }

    #[mz_ore::test]
    fn test_changed_comments() {
        let live = BTreeMap::from([
            (None, "a table".to_string()),
            (Some("c1".to_string()), "a column".to_string()),
        ]);
        // The indexes of the statements in `sqls` that `changed_comments` keeps.
        let changed = |live: &BTreeMap<_, _>, sqls: &[&str]| -> Vec<usize> {
            let comments: Vec<_> = sqls.iter().map(|sql| parse_comment(sql)).collect();
            let kept = changed_comments(live.clone(), &comments);
            (0..comments.len())
                .filter(|i| kept.iter().any(|c| std::ptr::eq(*c, &comments[*i])))
                .collect()
        };

        let unchanged = [
            "COMMENT ON TABLE db.s.t IS 'a table'",
            "COMMENT ON COLUMN db.s.t.c1 IS 'a column'",
        ];
        assert_eq!(changed(&live, &unchanged), Vec::<usize>::new());
        assert_eq!(changed(&BTreeMap::new(), &unchanged), vec![0, 1]);
        assert_eq!(
            changed(
                &live,
                &[
                    "COMMENT ON TABLE db.s.t IS NULL",
                    "COMMENT ON TABLE db.s.t IS NULL",
                    "COMMENT ON COLUMN db.s.t.c2 IS NULL",
                ]
            ),
            vec![0, 1, 2]
        );
        assert_eq!(
            changed(
                &live,
                &[
                    "COMMENT ON TABLE db.s.t IS 'changed'",
                    "COMMENT ON COLUMN db.s.t.c1 IS 'a table'",
                    "COMMENT ON COLUMN db.s.t.c2 IS 'a column'",
                ]
            ),
            vec![0, 1, 2]
        );
        assert_eq!(
            changed(
                &live,
                &[
                    "COMMENT ON COLUMN db.s.t.c1 IS NULL",
                    "COMMENT ON COLUMN db.s.t.c2 IS ''",
                ]
            ),
            vec![0, 1]
        );
        // A later statement on the same target compares against the earlier one.
        assert_eq!(
            changed(
                &live,
                &[
                    "COMMENT ON COLUMN db.s.t.c2 IS 'x'",
                    "COMMENT ON COLUMN db.s.t.c2 IS NULL",
                    "COMMENT ON TABLE db.s.t IS 'a table'",
                    "COMMENT ON TABLE db.s.t IS 'a table'",
                    "COMMENT ON COLUMN db.s.t.c1 IS 'y'",
                    "COMMENT ON COLUMN db.s.t.c1 IS 'a column'",
                ]
            ),
            vec![0, 1, 4, 5]
        );
    }
}
