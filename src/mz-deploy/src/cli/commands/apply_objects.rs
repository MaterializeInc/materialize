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
use crate::client::{Client, ObjectState};
use crate::project::ir::compiled;
use crate::project::ir::object_id::ObjectId;
use mz_sql_parser::ast::{CommentObjectType, CommentStatement, Raw};
use std::collections::{BTreeMap, BTreeSet};

/// Read the grants of the `objects` of `kind`, and the comments their
/// comment statements set.
///
/// Callers pass every object of a phase, not only those
/// `check_catalog_objects_exist` found: it compares quoted names, so an
/// existing object whose name needs quoting takes the creation path.
pub async fn live_states(
    client: &Client,
    objects: &[(ObjectId, &compiled::DatabaseObject)],
    kind: &grants::GrantObjectKind,
) -> Result<BTreeMap<ObjectId, ObjectState>, CliError> {
    let targets = objects
        .iter()
        .map(|(obj_id, typed_obj)| {
            let columns: BTreeSet<_> = typed_obj.comments.iter().map(comment_column).collect();
            (obj_id.clone(), columns)
        })
        .collect();
    client
        .introspection()
        .get_database_object_states(kind.catalog_table(), kind.object_type_str(), &targets)
        .await
        .map_err(CliError::Connection)
}

/// Reconcile grants and comments for one database object, executing only the
/// statements that change `live`, its state in the catalog (`None` if it has
/// no grants or comments, or does not exist yet).
pub async fn reconcile_grants_and_comments(
    live: Option<&ObjectState>,
    executor: &DeploymentExecutor<'_>,
    obj_id: &ObjectId,
    typed_obj: &compiled::DatabaseObject,
    grant_kind: &grants::GrantObjectKind,
) -> Result<(), CliError> {
    let live = live.cloned().unwrap_or_default();
    grants::reconcile(executor, obj_id, &typed_obj.grants, grant_kind, &live).await?;
    for comment in changed_comments(live.comments, &typed_obj.comments) {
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
        let column = comment_column(comment);
        // A column comment removal always runs, so that the server still
        // rejects an unknown column.
        let removes_column_comment = column.is_some() && comment.comment.is_none();
        if removes_column_comment || live.get(&column) != comment.comment.as_ref() {
            match &comment.comment {
                Some(text) => live.insert(column, text.clone()),
                None => live.remove(&column),
            };
            changed.push(comment);
        }
    }
    changed
}

/// The column `comment` targets, `None` for the object itself.
fn comment_column(comment: &CommentStatement<Raw>) -> Option<String> {
    // Project validation only admits comments on the object itself and on its
    // columns.
    match &comment.object {
        CommentObjectType::Column { name } => Some(name.column.as_str().to_string()),
        _ => None,
    }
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
            vec![0, 2]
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
