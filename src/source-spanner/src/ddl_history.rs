// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Finds ingested tables and columns that were replaced upstream, from the
//! database's schema change history.
//!
//! Change streams record no schema changes, and `information_schema` holds no
//! creation time or ID, so a table or column dropped and recreated with the
//! same definition between two revalidations looks unchanged, while
//! Materialize keeps the old one's values. The `UpdateDatabaseDdl` operations
//! Spanner keeps for 7 days list each statement with its commit timestamp,
//! which shows the drop.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};

use google_cloud_gax::error::rpc::Code;
use mz_source_sdk::Offset;

use crate::client::Dialect;
use crate::error::Error;
use crate::types::TableSchema;

/// The tables a reader checks for replacement.
#[derive(Debug, Default)]
pub(crate) struct Watch {
    /// Each table's `[schema, table]` reference, with the offset it was
    /// discovered at, which is below its snapshot frontier.
    pub(crate) since: BTreeMap<Vec<String>, Offset>,
    warned: AtomicBool,
}

impl Watch {
    pub(crate) fn new(since: BTreeMap<Vec<String>, Offset>) -> Watch {
        Watch {
            since,
            warned: AtomicBool::new(false),
        }
    }

    /// The history in `result`, or `None` if it could not be read.
    ///
    /// An unreadable history only disables the check, so the error never
    /// fails the source. It is logged once per watch, with how to fix it.
    pub(crate) fn readable(
        &self,
        result: Result<Vec<DdlStatement>, Error>,
    ) -> Option<Vec<DdlStatement>> {
        let error = match result {
            Ok(history) => return Some(history),
            Err(error) => error,
        };
        if !self.warned.swap(true, Ordering::Relaxed) {
            tracing::warn!(
                "cannot read the schema change history, so tables dropped and recreated \
                 upstream go undetected: {error}. {}",
                unreadable_history_hint(&error)
            );
        }
        None
    }
}

/// How to make the schema change history readable after `error`.
fn unreadable_history_hint(error: &Error) -> &'static str {
    let code = match error {
        Error::Spanner { source, .. } => source.status().map(|s| s.code),
        _ => None,
    };
    match code {
        Some(Code::PermissionDenied) => {
            "Grant the service account the spanner.databaseOperations.list permission on the \
             instance, for example through the roles/spanner.viewer role."
        }
        _ => "Revalidation retries it.",
    }
}

/// A committed schema change statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DdlStatement {
    pub(crate) statement: String,
    pub(crate) committed: Offset,
}

/// The first statement in `history` committed after `since` that dropped
/// table `table` of schema `schema`, or renamed it away.
pub(crate) fn replacement<'a>(
    dialect: Dialect,
    history: &'a [DdlStatement],
    schema: &str,
    table: &str,
    since: Offset,
) -> Option<&'a DdlStatement> {
    history
        .iter()
        .filter(|s| s.committed > since)
        .filter(|s| {
            removed_tables(dialect, &s.statement)
                .iter()
                .any(|name| names(dialect, name, schema, table))
        })
        .min_by_key(|s| s.committed)
}

/// The first statement in `history` committed after `since` that dropped one
/// of `table`'s columns, with the column's name.
pub(crate) fn column_drop<'a>(
    dialect: Dialect,
    history: &'a [DdlStatement],
    table: &'a TableSchema,
    since: Offset,
) -> Option<(&'a DdlStatement, &'a str)> {
    history
        .iter()
        .filter(|s| s.committed > since)
        .filter_map(|s| {
            let (name, dropped) = dropped_column(dialect, &s.statement)?;
            if !names(dialect, &name, table.schema_name(), table.table_name()) {
                return None;
            }
            let column = table.columns.iter().find(|c| match dialect {
                Dialect::GoogleSql => c.name.eq_ignore_ascii_case(&dropped),
                Dialect::PostgreSql => c.name == dropped,
            })?;
            Some((s, column.name.as_str()))
        })
        .min_by_key(|(s, _)| s.committed)
}

/// Whether `name`, as [`removed_tables`] returns it, names table `table` of
/// schema `schema`.
fn names(dialect: Dialect, name: &[String], schema: &str, table: &str) -> bool {
    let (name_schema, name_table) = match (dialect, name) {
        (Dialect::GoogleSql, [t]) => ("", t.as_str()),
        (Dialect::PostgreSql, [t]) => ("public", t.as_str()),
        (_, [s, t]) => (s.as_str(), t.as_str()),
        _ => return false,
    };
    match dialect {
        // GoogleSQL names are case-insensitive, quoted or not.
        Dialect::GoogleSql => {
            name_schema.eq_ignore_ascii_case(schema) && name_table.eq_ignore_ascii_case(table)
        }
        Dialect::PostgreSql => name_schema == schema && name_table == table,
    }
}

/// The names of the tables `statement` drops or renames away, each as its
/// dot-separated parts. PostgreSQL folds unquoted parts to lowercase.
///
/// Recognizes `DROP TABLE [IF EXISTS] t [, ...]`,
/// `ALTER TABLE [IF EXISTS] [ONLY] t RENAME TO u` and
/// `RENAME TABLE t TO u [, ...]`. Anything else removes nothing.
pub(crate) fn removed_tables(dialect: Dialect, statement: &str) -> Vec<Vec<String>> {
    let tokens = tokenize(dialect, statement);
    let mut p = Parser {
        dialect,
        tokens: &tokens,
        pos: 0,
    };
    let mut out = Vec::new();
    if p.keywords(&["DROP", "TABLE"]) {
        p.keywords(&["IF", "EXISTS"]);
        while let Some(name) = p.name() {
            out.push(name);
            if !p.punct(Token::Comma) {
                break;
            }
        }
    } else if p.keywords(&["ALTER", "TABLE"]) {
        p.keywords(&["IF", "EXISTS"]);
        p.keywords(&["ONLY"]);
        if let Some(name) = p.name() {
            if p.keywords(&["RENAME", "TO"]) {
                out.push(name);
            }
        }
    } else if p.keywords(&["RENAME", "TABLE"]) {
        while let Some(name) = p.name() {
            if !p.keywords(&["TO"]) || p.name().is_none() {
                break;
            }
            out.push(name);
            if !p.punct(Token::Comma) {
                break;
            }
        }
    }
    out
}

/// The column `statement` drops, as the name parts of its table and its own
/// name.
///
/// Recognizes `ALTER TABLE [IF EXISTS] [ONLY] t DROP COLUMN [IF EXISTS] c`,
/// and the PostgreSQL form without `COLUMN`.
pub(crate) fn dropped_column(dialect: Dialect, statement: &str) -> Option<(Vec<String>, String)> {
    let tokens = tokenize(dialect, statement);
    let mut p = Parser {
        dialect,
        tokens: &tokens,
        pos: 0,
    };
    if !p.keywords(&["ALTER", "TABLE"]) {
        return None;
    }
    p.keywords(&["IF", "EXISTS"]);
    p.keywords(&["ONLY"]);
    let table = p.name()?;
    if !p.keywords(&["DROP"]) {
        return None;
    }
    // Without `COLUMN`, PostgreSQL's `DROP c` reads like `DROP CONSTRAINT c`,
    // which drops no column.
    if !p.keywords(&["COLUMN"]) && (dialect == Dialect::GoogleSql || p.keywords(&["CONSTRAINT"])) {
        return None;
    }
    p.keywords(&["IF", "EXISTS"]);
    Some((table, p.part()?))
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Word(String),
    Quoted(String),
    Dot,
    Comma,
}

/// Splits `sql` into words, quoted identifiers, dots and commas, skipping
/// whitespace and comments. Stops at the first other character, which no
/// recognized statement has before its table names end.
fn tokenize(dialect: Dialect, sql: &str) -> Vec<Token> {
    let quote = match dialect {
        Dialect::GoogleSql => '`',
        Dialect::PostgreSql => '"',
    };
    let mut out = Vec::new();
    let mut chars = sql.chars().peekable();
    while let Some(&c) = chars.peek() {
        if c.is_whitespace() {
            chars.next();
        } else if c == '-' || c == '#' || c == '/' {
            let mut ahead = chars.clone();
            ahead.next();
            let next = ahead.peek().copied();
            if (c == '-' && next == Some('-')) || (c == '#' && dialect == Dialect::GoogleSql) {
                chars.find(|&c| c == '\n');
            } else if c == '/' && next == Some('*') {
                chars.next();
                chars.next();
                let mut prev = ' ';
                for c in chars.by_ref() {
                    if prev == '*' && c == '/' {
                        break;
                    }
                    prev = c;
                }
            } else {
                break;
            }
        } else if c == '.' {
            chars.next();
            out.push(Token::Dot);
        } else if c == ',' {
            chars.next();
            out.push(Token::Comma);
        } else if c == quote {
            chars.next();
            let mut ident = String::new();
            loop {
                match chars.next() {
                    None => return out,
                    // GoogleSQL escapes with a backslash, PostgreSQL by doubling.
                    Some('\\') if dialect == Dialect::GoogleSql => {
                        if let Some(c) = chars.next() {
                            ident.push(c);
                        }
                    }
                    Some(c) if c == quote => {
                        if dialect == Dialect::PostgreSql && chars.peek() == Some(&quote) {
                            chars.next();
                            ident.push(quote);
                        } else {
                            break;
                        }
                    }
                    Some(c) => ident.push(c),
                }
            }
            out.push(Token::Quoted(ident));
        } else if c.is_alphanumeric() || c == '_' {
            let mut word = String::new();
            while let Some(&c) = chars.peek() {
                if !(c.is_alphanumeric() || c == '_' || c == '$') {
                    break;
                }
                word.push(c);
                chars.next();
            }
            out.push(Token::Word(word));
        } else {
            break;
        }
    }
    out
}

struct Parser<'a> {
    dialect: Dialect,
    tokens: &'a [Token],
    pos: usize,
}

impl Parser<'_> {
    /// Consumes `keywords` if the next tokens are those unquoted words.
    fn keywords(&mut self, keywords: &[&str]) -> bool {
        let matches =
            keywords
                .iter()
                .enumerate()
                .all(|(i, k)| match self.tokens.get(self.pos + i) {
                    Some(Token::Word(w)) => w.eq_ignore_ascii_case(k),
                    _ => false,
                });
        if matches {
            self.pos += keywords.len();
        }
        matches
    }

    fn punct(&mut self, token: Token) -> bool {
        let matches = self.tokens.get(self.pos) == Some(&token);
        if matches {
            self.pos += 1;
        }
        matches
    }

    /// Consumes a possibly qualified name.
    fn name(&mut self) -> Option<Vec<String>> {
        let mut parts = vec![self.part()?];
        while self.punct(Token::Dot) {
            parts.push(self.part()?);
        }
        Some(parts)
    }

    fn part(&mut self) -> Option<String> {
        let part = match self.tokens.get(self.pos)? {
            Token::Word(w) if self.dialect == Dialect::PostgreSql => w.to_lowercase(),
            Token::Word(w) | Token::Quoted(w) => w.clone(),
            Token::Dot | Token::Comma => return None,
        };
        self.pos += 1;
        Some(part)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn removed(dialect: Dialect, sql: &str) -> Vec<String> {
        removed_tables(dialect, sql)
            .into_iter()
            .map(|parts| parts.join("."))
            .collect()
    }

    #[test] // allow(test-attribute)
    fn googlesql_statements() {
        let g = Dialect::GoogleSql;
        assert_eq!(removed(g, "DROP TABLE Singers"), ["Singers"]);
        assert_eq!(removed(g, "drop table if exists `Singers`"), ["Singers"]);
        assert_eq!(removed(g, "DROP TABLE sch.`My Table`"), ["sch.My Table"]);
        assert_eq!(removed(g, "DROP TABLE `a\\`b`"), ["a`b"]);
        assert_eq!(
            removed(g, "-- clear it\n/* note */ # again\nDROP TABLE T"),
            ["T"]
        );
        assert_eq!(removed(g, "ALTER TABLE T RENAME TO U"), ["T"]);
        assert_eq!(
            removed(g, "RENAME TABLE T TO T_old, T_new TO T"),
            ["T", "T_new"]
        );
        for sql in [
            "CREATE TABLE T (id INT64) PRIMARY KEY (id)",
            "DROP INDEX T",
            "ALTER TABLE T ADD COLUMN v STRING(MAX)",
            "ALTER TABLE T RENAME COLUMN a TO b",
            "DROP TABLE",
            "DROP TABLE + T",
        ] {
            assert_eq!(removed(g, sql), Vec::<String>::new(), "{sql}");
        }
    }

    #[test] // allow(test-attribute)
    fn postgresql_statements() {
        let p = Dialect::PostgreSql;
        assert_eq!(removed(p, "DROP TABLE Singers"), ["singers"]);
        assert_eq!(removed(p, "DROP TABLE IF EXISTS \"Singers\""), ["Singers"]);
        assert_eq!(
            removed(p, "drop table public.\"a\"\"b\", c"),
            ["public.a\"b", "c"]
        );
        assert_eq!(removed(p, "ALTER TABLE ONLY t RENAME TO u"), ["t"]);
        assert_eq!(
            removed(p, "ALTER TABLE t RENAME a TO b"),
            Vec::<String>::new()
        );
        // `#` starts no comment in PostgreSQL.
        assert_eq!(removed(p, "# DROP TABLE t"), Vec::<String>::new());
    }

    #[test] // allow(test-attribute)
    fn dropped_columns() {
        let dropped = |dialect, sql| {
            dropped_column(dialect, sql).map(|(table, column)| (table.join("."), column))
        };
        let found = |table: &str, column: &str| Some((table.to_string(), column.to_string()));
        let g = Dialect::GoogleSql;
        assert_eq!(dropped(g, "ALTER TABLE T DROP COLUMN v"), found("T", "v"));
        assert_eq!(
            dropped(g, "alter table sch.`T` drop column `My Col`"),
            found("sch.T", "My Col")
        );
        for sql in [
            "ALTER TABLE T DROP CONSTRAINT c",
            "ALTER TABLE T DROP ROW DELETION POLICY",
            "ALTER TABLE T DROP v",
            "ALTER TABLE T ADD COLUMN v STRING(MAX)",
            "ALTER TABLE T ALTER COLUMN v STRING(10)",
            "DROP TABLE T",
        ] {
            assert_eq!(dropped(g, sql), None, "{sql}");
        }

        let p = Dialect::PostgreSql;
        assert_eq!(dropped(p, "ALTER TABLE T DROP COLUMN V"), found("t", "v"));
        assert_eq!(
            dropped(
                p,
                "ALTER TABLE IF EXISTS ONLY t DROP COLUMN IF EXISTS \"V\""
            ),
            found("t", "V")
        );
        assert_eq!(dropped(p, "ALTER TABLE t DROP v"), found("t", "v"));
        assert_eq!(dropped(p, "ALTER TABLE t DROP CONSTRAINT c"), None);
    }

    #[test] // allow(test-attribute)
    fn column_drop_matches_ingested_columns_after_since() {
        let column = |name: &str| mz_source_sdk::catalog::Column {
            name: name.into(),
            ty: mz_source_sdk::types::DataType::Int64,
            nullable: true,
        };
        let table = TableSchema {
            reference: vec![String::new(), "T".into()],
            columns: vec![column("id"), column("V")],
            key: vec![0],
        };
        let statement = |sql: &str, at| DdlStatement {
            statement: sql.into(),
            committed: Offset(at),
        };
        let history = vec![
            statement("ALTER TABLE t DROP COLUMN v", 10),
            statement("ALTER TABLE t ADD COLUMN v INT64", 20),
            statement("ALTER TABLE t DROP COLUMN other", 30),
            statement("ALTER TABLE u DROP COLUMN v", 40),
        ];
        let g = Dialect::GoogleSql;
        let found =
            |since| column_drop(g, &history, &table, Offset(since)).map(|(s, c)| (s.committed, c));
        assert_eq!(found(0), Some((Offset(10), "V")));
        assert_eq!(found(10), None, "only columns the table ingests count");
        // PostgreSQL names are case-sensitive.
        assert!(column_drop(Dialect::PostgreSql, &history, &table, Offset(0)).is_none());
    }

    #[test] // allow(test-attribute)
    fn permission_denied_disables_the_check_with_a_hint() {
        let denied = || {
            let status = google_cloud_gax::error::rpc::Status::default()
                .set_code(Code::PermissionDenied)
                .set_message("caller does not have permission");
            Error::spanner(
                "listing the schema changes",
                google_cloud_gax::error::Error::service(status),
            )
        };
        assert!(unreadable_history_hint(&denied()).contains("spanner.databaseOperations.list"));
        let watch = Watch::new(BTreeMap::new());
        assert_eq!(watch.readable(Err(denied())), None);
        assert!(watch.warned.load(Ordering::Relaxed));
        assert_eq!(watch.readable(Err(denied())), None);
        assert_eq!(watch.readable(Ok(vec![])), Some(vec![]));
    }

    #[test] // allow(test-attribute)
    fn replacement_matches_names_by_dialect_after_since() {
        let history = vec![
            DdlStatement {
                statement: "DROP TABLE R".into(),
                committed: Offset(10),
            },
            DdlStatement {
                statement: "CREATE TABLE R (id INT64) PRIMARY KEY (id)".into(),
                committed: Offset(20),
            },
            DdlStatement {
                statement: "DROP TABLE `r`".into(),
                committed: Offset(30),
            },
        ];
        let g = Dialect::GoogleSql;
        let found = |since| replacement(g, &history, "", "R", Offset(since)).map(|s| s.committed);
        assert_eq!(found(0), Some(Offset(10)));
        assert_eq!(found(10), Some(Offset(30)));
        assert_eq!(found(30), None);
        assert_eq!(replacement(g, &history, "sch", "R", Offset(0)), None);

        let p = Dialect::PostgreSql;
        let history = vec![DdlStatement {
            statement: "DROP TABLE r".into(),
            committed: Offset(10),
        }];
        assert!(replacement(p, &history, "public", "r", Offset(0)).is_some());
        assert!(replacement(p, &history, "public", "R", Offset(0)).is_none());
    }
}
