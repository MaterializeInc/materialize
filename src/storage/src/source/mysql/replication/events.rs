// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use itertools::Itertools;
use sqlparser::ast::{ObjectName, ObjectNamePart, ObjectType, Statement};
use sqlparser::dialect::MySqlDialect;
use sqlparser::parser::Parser;
use std::collections::BTreeMap;

use maplit::btreemap;
use mysql_async::binlog::events::{OptionalMetaExtractor, QueryEvent, RowsEventData};
use mz_mysql_util::{MySqlError, pack_mysql_row};
use mz_ore::iter::IteratorExt;
use mz_repr::{Diff, Row};
use mz_storage_types::errors::DataflowError;
use mz_storage_types::sources::mysql::GtidPartition;
use timely::progress::Timestamp;
use tracing::trace;

use crate::source::mysql::SourceOutputInfo;
use crate::source::types::SourceMessage;

use super::super::schemas::verify_schemas;
use super::super::{DefiniteError, MySqlTableName, TransientError};
use super::context::ReplContext;

const DIALECT: MySqlDialect = MySqlDialect {};

/// A statement from a `QueryEvent`, reduced to what `handle_query_event` acts on.
#[derive(Debug, PartialEq, Eq)]
enum QueryStatement {
    /// `ALTER TABLE <tbl>` or `RENAME TABLE <tbl>`. A `RENAME TABLE` of several tables
    /// yields the first table only.
    AlterOrRenameTable(MySqlTableName),
    /// `DROP TABLE [IF EXISTS] <tbl>, <tbl>`.
    DropTable(Vec<MySqlTableName>),
    /// `TRUNCATE [TABLE] <tbl>`.
    TruncateTable(MySqlTableName),
    /// The named kind of statement, which is `ALTER TABLE`, `RENAME TABLE` or `TRUNCATE`,
    /// with a table name that could not be read.
    UnreadableTableName(&'static str),
    /// `COMMIT`, which ends a transaction on a storage engine that is not XA capable.
    Commit,
    /// `CREATE TABLE`. `ctas` is set for `CREATE TABLE ... SELECT`, whose row events
    /// follow in the same transaction.
    CreateTable {
        ctas: bool,
    },
    Other,
}

impl QueryStatement {
    /// Whether the statement is the last event of its transaction.
    fn completes_transaction(&self) -> bool {
        match self {
            QueryStatement::AlterOrRenameTable(_)
            | QueryStatement::DropTable(_)
            | QueryStatement::TruncateTable(_)
            | QueryStatement::UnreadableTableName(_)
            | QueryStatement::Commit => true,
            QueryStatement::CreateTable { ctas } => !ctas,
            QueryStatement::Other => false,
        }
    }
}

/// Identifies the statement in the query text of a `QueryEvent`. Unqualified table names
/// resolve to `current_schema`.
fn parse_query(query: &str, current_schema: &str) -> Result<QueryStatement, TransientError> {
    // MySQL writes a `DROP TABLE` statement to the binlog in its own words
    // (`mysql_rm_table_no_locks` in `sql/sql_table.cc`), so its first two words tell it apart.
    let mut words = query.split_ascii_whitespace();
    let mut next_word_is = |word: &str| words.next().is_some_and(|w| w.eq_ignore_ascii_case(word));
    if next_word_is("DROP") && next_word_is("TABLE") {
        let tables = drop_table_identifiers(current_schema, query)?;
        return Ok(QueryStatement::DropTable(tables));
    }

    let mut lexer = Lexer { rest: query };
    // NOTE: Unlike in a `DROP TABLE` statement, a table name that cannot be read is no error
    // in the statements below. `handle_query_event` would return the error before the
    // frontier advances beyond the statement, and a source that restarts resumes at the
    // frontier, with the same statement.
    let on_table =
        |lexer: &mut Lexer, kind: &'static str, found: fn(MySqlTableName) -> QueryStatement| {
            lexer
                .table_ident(current_schema)
                .map_or(QueryStatement::UnreadableTableName(kind), found)
        };

    let first = lexer.word().unwrap_or_default();
    let is = |keyword: &str| first.eq_ignore_ascii_case(keyword);
    Ok(if is("ALTER") && lexer.keyword("TABLE") {
        on_table(
            &mut lexer,
            "ALTER TABLE",
            QueryStatement::AlterOrRenameTable,
        )
    } else if is("RENAME") && (lexer.keyword("TABLE") || lexer.keyword("TABLES")) {
        // `TABLES` stands for `TABLE` here (`table_or_tables` in MySQL's `sql/sql_yacc.yy`).
        on_table(
            &mut lexer,
            "RENAME TABLE",
            QueryStatement::AlterOrRenameTable,
        )
    } else if is("TRUNCATE") {
        lexer.keyword("TABLE");
        on_table(&mut lexer, "TRUNCATE", QueryStatement::TruncateTable)
    } else if is("COMMIT") && lexer.at_end() {
        QueryStatement::Commit
    } else if is("CREATE") && lexer.keyword("TABLE") {
        // CREATE TABLE ... SELECT will have subsequent `RowEvent`s, to account for this, the statement contains the clause "START TRANSACTION".
        // https://dev.mysql.com/worklog/task/?id=13355
        // NOTE: The replication loop panics on an event of a transaction that it took for
        // complete, and a clause that is found by mistake only delays the frontier. So this
        // looks at every `START` in the statement, and takes the start or the end of a
        // comment after one for `TRANSACTION`. Skipping each of those comments takes time
        // that is quadratic in the length of a statement of `START/*`.
        let ctas = query.as_bytes().windows(5).enumerate().any(|(i, start)| {
            start.eq_ignore_ascii_case(b"START") && {
                let rest = query[i + 5..].trim_start_matches(WHITESPACE);
                let word = rest.as_bytes().get(..11);
                word.is_some_and(|word| word.eq_ignore_ascii_case(b"TRANSACTION"))
                    || ["/*", "*/", "#", "--"]
                        .iter()
                        .any(|comment| rest.starts_with(comment))
            }
        });
        QueryStatement::CreateTable { ctas }
    } else {
        QueryStatement::Other
    })
}

const WHITESPACE: [char; 6] = [' ', '\t', '\n', '\r', '\x0b', '\x0c'];

/// A lexer for the start of a MySQL statement, up to the table that the statement names.
///
/// It reads the following after `lex_one_token` in MySQL's `sql/sql_lex.cc`, and knows
/// nothing else of the language:
///
///  * Whitespace: the characters in [`WHITESPACE`].
///  * Comments: `/* ... */`, and `# ...` or `-- ...` up to the end of the line. `--` starts
///    a comment only ahead of whitespace or a control character.
///  * Version comments: the contents of `/*! ... */` are read as part of the statement.
///  * Unquoted identifiers and keywords: ASCII letters and digits, `_`, `$`, and every
///    character outside of ASCII.
///  * Quoted identifiers: within `` ` `` or `"`. The quote character stands for itself where
///    it is doubled.
///
/// sqlparser is not used for these statements. With its MySQL dialect it rejects `ALTER
/// TABLE` statements such as `ALTER TABLE t ENGINE=InnoDB`, and unquoted names such as
/// `1e_commerce`, which the test `sqlparser_rejects_statements_that_the_lexer_reads` pins.
///
/// NOTE: MySQL before 8.0.20 keeps a comment that is nested in a version comment as it is
/// when it turns the version comment into a comment. This lexer ends that comment at the
/// first `*/`.
struct Lexer<'a> {
    rest: &'a str,
}

impl<'a> Lexer<'a> {
    fn is_word_char(c: char) -> bool {
        c.is_ascii_alphanumeric() || c == '_' || c == '$' || !c.is_ascii()
    }

    fn skip_whitespace_and_comments(&mut self) {
        loop {
            self.rest = self.rest.trim_start_matches(WHITESPACE);
            if let Some(comment) = self.rest.strip_prefix("/*") {
                self.rest = match comment.strip_prefix('!') {
                    // MySQL either executes the contents of a `/*!` comment, or overwrites the
                    // `!` with a space in the query text, which is the text that it logs (the
                    // `MY_LEX_LONG_COMMENT` case of `lex_one_token`). A `/*!` in the binlog was
                    // therefore executed, so its contents are lexed, and the closing `*/` is
                    // skipped where it is reached.
                    Some(sql) => &sql[version_len(sql)..],
                    None => comment.split_once("*/").map_or("", |(_, rest)| rest),
                };
            } else if let Some(rest) = self.rest.strip_prefix("*/") {
                self.rest = rest;
            } else if self.rest.starts_with('#')
                || self.rest.strip_prefix("--").is_some_and(|rest| {
                    rest.chars()
                        .next()
                        .is_none_or(|c| c == ' ' || c.is_ascii_control())
                })
            {
                self.rest = self.rest.split_once('\n').map_or("", |(_, rest)| rest);
            } else {
                return;
            }
        }
    }

    /// Consumes an unquoted identifier or a keyword.
    fn word(&mut self) -> Option<&'a str> {
        self.skip_whitespace_and_comments();
        let end = self
            .rest
            .find(|c| !Self::is_word_char(c))
            .unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        self.rest = rest;
        (!word.is_empty()).then_some(word)
    }

    /// Consumes `keyword` if it is the next word.
    fn keyword(&mut self, keyword: &str) -> bool {
        let start = self.rest;
        let found = self.word().is_some_and(|w| w.eq_ignore_ascii_case(keyword))
            // MySQL takes a word for an identifier, whatever the word, where a period and an
            // identifier character follow it directly (the `MY_LEX_IDENT` case of
            // `lex_one_token`). `TRUNCATE table.t` names the table `t` of the schema `table`.
            && !self
                .rest
                .strip_prefix('.')
                .is_some_and(|rest| rest.starts_with(Self::is_word_char));
        if !found {
            self.rest = start;
        }
        found
    }

    /// Consumes an identifier and returns it unquoted.
    fn ident(&mut self) -> Option<String> {
        self.skip_whitespace_and_comments();
        // NOTE: Without the `ANSI_QUOTES` SQL mode `"` delimits a string. `table_ident` in
        // `sql/sql_yacc.yy` takes no string, so a `"` here was written under that mode.
        let Some(quote) = self.rest.chars().next().filter(|c| matches!(c, '`' | '"')) else {
            return self.word().map(str::to_owned);
        };
        let mut ident = String::new();
        let mut chars = self.rest[1..].chars();
        loop {
            match chars.next()? {
                c if c != quote => ident.push(c),
                _ if chars.as_str().starts_with(quote) => {
                    chars.next();
                    ident.push(quote);
                }
                _ => break,
            }
        }
        self.rest = chars.as_str();
        Some(ident)
    }

    /// Consumes a table name. `current_schema` is the schema of a name that gives none.
    fn table_ident(&mut self, current_schema: &str) -> Option<MySqlTableName> {
        let first = self.ident()?;
        if !self.period() {
            return Some(MySqlTableName::new(current_schema, &first));
        }
        let second = self.ident()?;
        (!self.period()).then(|| MySqlTableName::new(&first, &second))
    }

    fn period(&mut self) -> bool {
        self.skip_whitespace_and_comments();
        let rest = self.rest.strip_prefix('.');
        self.rest = rest.unwrap_or(self.rest);
        rest.is_some()
    }

    fn at_end(&mut self) -> bool {
        self.skip_whitespace_and_comments();
        self.rest.is_empty()
    }
}

/// Returns the length of the version that starts the contents of a `/*!` comment.
///
/// This is the rule of MySQL 8.4: six digits ahead of whitespace, or else five digits, or
/// else no version (`lex_one_token` in `sql/sql_lex.cc`). MySQL 8.0 reads five digits or
/// none.
fn version_len(sql: &str) -> usize {
    let is_digit = |i: usize| sql.as_bytes().get(i).is_some_and(u8::is_ascii_digit);
    if !(0..5).all(is_digit) {
        0
    } else if is_digit(5) && sql[6..].starts_with(WHITESPACE) {
        6
    } else {
        5
    }
}

fn mysql_table_name(
    first_component: Option<&str>,
    second_component: Option<&str>,
    current_schema: &str,
    name: &str,
) -> Result<MySqlTableName, TransientError> {
    match (first_component, second_component) {
        (Some(t_name), None) => Ok(MySqlTableName::new(current_schema, t_name)),
        (Some(schema_name), Some(t_name)) => Ok(MySqlTableName::new(schema_name, t_name)),
        _ => Err(TransientError::Generic(anyhow::anyhow!(
            "Invalid table name from QueryEvent: {}",
            name
        ))),
    }
}

/// Returns the MySqlTableName for the given object name parsed out of a SQL statement by sqlparser, using the current schema if the table name is unqualified.
/// The ObjectName type is more flexible than the constraints for an identifier in mysql. i.e. it has a function type, which appears to only be supported
/// in snowflake. It also has a vector for identifier components, however a table identifier from the binlog should only have 1 or 2 components - never 0 or more than 2
fn table_ident_from_object_name(
    name: &ObjectName,
    current_schema: &str,
) -> Result<MySqlTableName, TransientError> {
    let processed_name_parts: Vec<String> = name.0.iter().map(|part| match part {
        ObjectNamePart::Identifier(ident) => Ok(ident.value.clone()),
        // Functions for table name identifiers are a snowflake-specific concept, unexpected for mysql so we should fail hard.
        ObjectNamePart::Function(_) => Err(TransientError::Generic(anyhow::anyhow!(
            "Invalid table name from QueryEvent, function identifiers not supported in mysql: {}", name
        ))),
    }).collect::<Result<_, _>>()?;
    if processed_name_parts.len() != 1 && processed_name_parts.len() != 2 {
        return Err(TransientError::Generic(anyhow::anyhow!(
            "Invalid table name from QueryEvent: {}",
            name
        )));
    }

    let mut name_parts_iter = processed_name_parts.iter().map(|x| x.as_str());
    mysql_table_name(
        name_parts_iter.next(),
        name_parts_iter.next(),
        current_schema,
        &name.to_string(),
    )
}

/// Handles QueryEvents from the MySQL replication stream. Since we only use
/// row-based replication, we only expect to see QueryEvents for DDL changes.
///
/// From the MySQL docs: 'A Query_event is created for each query that modifies
/// the database, unless the query is logged row-based.' This means that we can
/// expect any DDL changes to be represented as QueryEvents, which we must parse
/// to figure out if any of the tables we care about have been affected.
///
/// This function returns a bool to represent whether the event that was handled
/// represents a 'complete' event that should cause the frontier to advance beyond
/// the current GTID.
pub(super) async fn handle_query_event(
    event: QueryEvent<'_>,
    ctx: &mut ReplContext<'_>,
    new_gtid: &GtidPartition,
) -> Result<bool, TransientError> {
    let (id, worker_id) = (ctx.config.id, ctx.config.worker_id);

    let query = event.query();
    let current_schema = event.schema();

    // MySQL does not permit transactional DDL, so luckily we don't need to
    // worry about tracking BEGIN/COMMIT query events. We only need to look
    // for DDL changes that affect the schema of the tables we care about.
    let statement = parse_query(&query, &current_schema)?;
    let is_complete_event = statement.completes_transaction();
    match statement {
        QueryStatement::AlterOrRenameTable(table) => {
            if ctx.table_info.contains_key(&table) {
                trace!(%id, "timely-{worker_id} DDL change detected \
                       for {table:?}");
                // The schema check below opens a connection to MySQL and waits on it. Timely
                // only notices capability changes while we're waiting. That makes this a good
                // spot to publish the progress we've recorded so far.
                //
                // It's safe because that progress only covers events we've already finished.
                // The QUERY event's GTID isn't recorded until after we return. Any errors we send
                // below go out at this GTID, and we still retain those capabilities.
                // Rewinds aren't a worry either. Rows events send rewinds before they return,
                // and none are left waiting by the time we get here.
                ctx.downgrade_data_cap_sets();
                let info = &ctx.table_info[&table];
                let mut conn = ctx
                    .connection_config
                    .connect(
                        &format!("timely-{worker_id} MySQL "),
                        &ctx.config.config.connection_context.ssh_tunnel_manager,
                    )
                    .await?;
                for (err_output, err) in
                    verify_schemas(&mut *conn, btreemap! { &table => info }).await?
                {
                    tracing::warn!(%id, "timely-{worker_id} DDL change \
                           verification error for {table:?}[{}]: {err:?}",
                           err_output.output_index);
                    let output_index = err_output.output_index;
                    let gtid_cap = ctx.data_cap_sets[output_index].delayed(new_gtid);
                    let update = (Err(err.into()), new_gtid.clone(), Diff::ONE);
                    ctx.data_outputs.give(output_index, &gtid_cap, update).await;
                    ctx.errored_outputs.insert(output_index);
                }
            }
        }
        QueryStatement::DropTable(dropped_tables) => {
            // Sources referencing the dropped table name that were created before the table was dropped. Before is determined
            // by looking at the initial gtid set for the source and ensuring that's before the new gtid.
            let sources_to_drop: BTreeMap<&MySqlTableName, Vec<&SourceOutputInfo>> = dropped_tables
                .iter()
                .filter_map(|table_name| {
                    ctx.table_info
                        .get_key_value(table_name)
                        .map(|(name, info)| {
                            let kept = info
                                .iter()
                                .filter(|output| {
                                    !ctx.errored_outputs.contains(&output.output_index)
                                    // Only drop sources that were created before the table was dropped.
                                    && output.initial_gtid_set.less_equal(new_gtid)
                                })
                                .collect();
                            (name, kept)
                        })
                })
                .collect();
            for (table_name, outputs) in sources_to_drop {
                tracing::info!(%id, "timely-{worker_id} DDL change dropped outputs: {outputs:?}");
                for output in outputs {
                    let err = DefiniteError::TableDropped(table_name.to_string());
                    let output_index = output.output_index;
                    let gtid_cap = ctx.data_cap_sets[output_index].delayed(new_gtid);
                    let update = (Err(err.into()), new_gtid.clone(), Diff::ONE);
                    ctx.data_outputs.give(output_index, &gtid_cap, update).await;
                    ctx.errored_outputs.insert(output_index);
                }
            }
        }
        QueryStatement::TruncateTable(table) => {
            if ctx.table_info.contains_key(&table) {
                trace!(%id, "timely-{worker_id} TRUNCATE detected \
                       for {table:?}");
                if let Some(info) = ctx.table_info.get(&table) {
                    for output in info {
                        let output_index = output.output_index;
                        let gtid_cap = ctx.data_cap_sets[output_index].delayed(new_gtid);
                        let update = (
                            Err(DataflowError::from(DefiniteError::TableTruncated(
                                table.to_string(),
                            ))),
                            new_gtid.clone(),
                            Diff::ONE,
                        );
                        ctx.data_outputs.give(output_index, &gtid_cap, update).await;
                        ctx.errored_outputs.insert(output_index);
                    }
                }
            }
        }
        QueryStatement::UnreadableTableName(kind) => {
            tracing::warn!(%id, "timely-{worker_id} could not read the table name of the \
                   {kind} statement at {new_gtid:?}");
        }
        QueryStatement::Commit | QueryStatement::CreateTable { .. } | QueryStatement::Other => {}
    }

    Ok(is_complete_event)
}

/// Handles parsing table names from "DROP TABLE [IF EXISTS] table1, table2, table3".
fn drop_table_identifiers(
    current_schema: &str,
    query: &str,
) -> Result<Vec<MySqlTableName>, TransientError> {
    let invalid =
        |msg| TransientError::Generic(anyhow::anyhow!("Invalid DDL query, {msg}, got: {query}"));

    let parse_result = Parser::parse_sql(&DIALECT, query)
        .map_err(|e| TransientError::Generic(anyhow::anyhow!(e)))?;
    let stmt = parse_result
        .iter()
        .exactly_one()
        .map_err(|_| invalid("expected only a single statement from the binlog"))?;

    let Statement::Drop {
        object_type,
        temporary,
        names,
        ..
    } = stmt
    else {
        return Err(invalid("expected DROP statement"));
    };

    if *object_type != ObjectType::Table || *temporary {
        return Err(invalid("expected DROP TABLE statement"));
    }
    let table_identifiers: Vec<MySqlTableName> = names
        .iter()
        .map(|name| table_ident_from_object_name(name, current_schema))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(table_identifiers)
}

/// Handles RowsEvents from the MySQL replication stream. These events contain
/// insert/update/delete events for a single transaction or committed statement.
///
/// We use these events to update the dataflow with the new rows, and return a new
/// frontier with which to advance the dataflow's progress.
pub(super) async fn handle_rows_event(
    event: RowsEventData<'_>,
    ctx: &mut ReplContext<'_>,
    new_gtid: &GtidPartition,
    event_buffer: &mut Vec<(
        usize,
        (Result<SourceMessage, DataflowError>, GtidPartition, Diff),
    )>,
) -> Result<(), TransientError> {
    let (id, worker_id) = (ctx.config.id, ctx.config.worker_id);

    // Find the relevant table
    let binlog_table_id = event.table_id();
    let table_map_event = ctx
        .stream
        .get_ref()
        .get_tme(binlog_table_id)
        .ok_or_else(|| TransientError::Generic(anyhow::anyhow!("Table map event not found")))?;
    let table = MySqlTableName::new(
        &*table_map_event.database_name(),
        &*table_map_event.table_name(),
    );

    let outputs = ctx.table_info.get(&table).map(|outputs| {
        outputs
            .into_iter()
            .filter(|output| !ctx.errored_outputs.contains(&output.output_index))
            .collect::<Vec<_>>()
    });
    let outputs = match outputs {
        Some(outputs) => outputs,
        None => {
            // We don't know about this table, or there are no un-errored outputs for it.
            return Ok(());
        }
    };

    trace!(%id, "timely-{worker_id} handling RowsEvent for {table:?}");

    // Capabilities for this event, one per output in `outputs`.
    let gtid_caps: Vec<_> = outputs
        .iter()
        .map(|output| ctx.data_cap_sets[output.output_index].delayed(new_gtid))
        .collect();

    // We can check here if the binlog has full row metadata by looking at the column name optional
    // metadata, which is only present if full metadata is enabled.
    let optional_metadata = OptionalMetaExtractor::new(table_map_event.iter_optional_meta())?;
    let has_full_metadata = optional_metadata.iter_column_name().next().is_some();

    // Iterate over the rows in this RowsEvent. Each row is a pair of 'before_row', 'after_row',
    // to accomodate for updates and deletes (which include a before_row),
    // and updates and inserts (which inclued an after row).
    let mut final_row = Row::default();
    let mut rows_iter = event.rows(table_map_event);
    let mut rewind_count = 0;
    let mut additions = 0;
    let mut retractions = 0;
    while let Some(Ok((before_row, after_row))) = rows_iter.next() {
        // Update metrics for updates/inserts/deletes
        match (&before_row, &after_row) {
            (None, None) => {}
            (Some(_), Some(_)) => {
                ctx.metrics.updates.inc();
            }
            (None, Some(_)) => {
                ctx.metrics.inserts.inc();
            }
            (Some(_), None) => {
                ctx.metrics.deletes.inc();
            }
        }

        let updates = [
            before_row.map(|r| (r, Diff::MINUS_ONE)),
            after_row.map(|r| (r, Diff::ONE)),
        ];
        let gtid_str = format!("{new_gtid:?}");
        for (binlog_row, diff) in updates.into_iter().flatten() {
            let row = mysql_async::Row::try_from(binlog_row)?;
            for ((output, row_val), gtid_cap) in outputs.iter().repeat_clone(row).zip_eq(&gtid_caps)
            {
                let event = if !has_full_metadata && output.binlog_full_metadata {
                    ctx.errored_outputs.insert(output.output_index);
                    Err(DataflowError::from(DefiniteError::ValueDecodeError(
                        format!(
                            "Table {0} was created with binlog_row_metadata=FULL but binlog_row_metadata has since been set to a different value, meaning we cannot reliably decode the columns",
                            output.table_name
                        ),
                    )))
                } else {
                    match pack_mysql_row(
                        &mut final_row,
                        row_val,
                        &output.desc,
                        Some(&gtid_str),
                        output.binlog_full_metadata,
                    ) {
                        Ok(row) => Ok(SourceMessage {
                            key: Row::default(),
                            value: row,
                            metadata: Row::default(),
                        }),
                        // Produce a DefiniteError in the stream for any rows that fail to decode
                        Err(err @ MySqlError::ValueDecodeError { .. }) => Err(DataflowError::from(
                            DefiniteError::ValueDecodeError(err.to_string()),
                        )),
                        Err(err) => Err(err)?,
                    }
                };

                let output_index = output.output_index;

                // Rewind this update if it was already present in the snapshot
                if let Some(rewind_req) = ctx.rewinds.get(&output_index) {
                    if !rewind_req.snapshot_upper.less_equal(new_gtid) {
                        rewind_count += 1;
                        event_buffer.push((
                            output_index,
                            (event.clone(), GtidPartition::minimum(), -diff),
                        ));
                    }
                }
                if diff.is_positive() {
                    additions += 1;
                } else {
                    retractions += 1;
                }
                let update = (event, new_gtid.clone(), diff);
                ctx.data_outputs.give(output_index, gtid_cap, update).await;
            }
        }
    }

    // We want to emit data in individual pieces to allow timely to break large chunks of data into
    // containers. Naively interleaving new data and rewinds in the loop above defeats a timely
    // optimization that caches push buffers if the `.give()` time has not changed.
    //
    // Instead, we buffer rewind events into a reusable buffer, and emit all at once here at the end.

    // A port with a pending rewind holds only the minimum capability.
    for (output_index, update) in event_buffer.drain(..) {
        let rewind_cap = &ctx.data_cap_sets[output_index][0];
        ctx.data_outputs
            .give(output_index, rewind_cap, update)
            .await;
    }

    trace!(
        %id,
        "timely-{worker_id} sent updates for {new_gtid:?} \
            with {} updates ({} additions, {} retractions) and {} \
            rewinds",
        additions + retractions,
        additions,
        retractions,
        rewind_count,
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(schema: &str, name: &str) -> MySqlTableName {
        MySqlTableName::new(schema, name)
    }

    #[track_caller]
    fn parse_drop(
        query: &str,
        current_schema: &str,
    ) -> Result<Vec<MySqlTableName>, TransientError> {
        match parse_query(query, current_schema)? {
            QueryStatement::DropTable(tables) => Ok(tables),
            statement => panic!("expected a DROP TABLE statement, got {statement:?}"),
        }
    }

    #[track_caller]
    fn assert_parses(query: &str, expected: QueryStatement) {
        let statement = parse_query(query, "shop").unwrap();
        assert_eq!(statement, expected, "{query}");
    }

    /// Asserts that each `(query, schema, table)` parses to `statement` on that table, with
    /// `shop` as the current schema.
    #[track_caller]
    fn assert_tables(
        statement: fn(MySqlTableName) -> QueryStatement,
        cases: &[(&str, &str, &str)],
    ) {
        for &(query, schema, name) in cases {
            assert_parses(query, statement(table(schema, name)));
        }
    }

    #[mz_ore::test]
    fn statements_that_complete_the_transaction() {
        for (query, completes) in [
            ("ALTER TABLE orders ADD COLUMN c INT", true),
            ("RENAME TABLE orders TO customers", true),
            ("DROP TABLE orders", true),
            ("TRUNCATE TABLE orders", true),
            ("TRUNCATE orders", true),
            ("/* c */TRUNCATE orders", true),
            ("ALTER TABLE `unterminated", true),
            ("COMMIT", true),
            ("COMMIT /* c */", true),
            ("CREATE TABLE orders (c INT)", true),
            ("CREATE TABLE orders (c INT) START TRANSACTION", false),
            ("CREATE TABLE`orders`(c INT)START TRANSACTION", false),
            ("BEGIN", false),
            ("CREATE INDEX i ON orders (c)", false),
        ] {
            let statement = parse_query(query, "shop").unwrap();
            assert_eq!(statement.completes_transaction(), completes, "{query}");
        }
    }

    #[mz_ore::test]
    fn alter_and_rename_table() {
        assert_tables(
            QueryStatement::AlterOrRenameTable,
            &[
                ("ALTER TABLE t ADD c INT", "shop", "t"),
                ("alter table db.t add c int", "db", "t"),
                ("ALTER TABLE `a``b.c` ADD c INT", "shop", "a`b.c"),
                ("ALTER TABLE \"a.b\".\"c\" ADD c INT", "a.b", "c"),
                ("ALTER TABLE`db`.`t`ADD c INT", "db", "t"),
                ("/* c */ALTER/**/TABLE t ADD c INT", "shop", "t"),
                ("/*!40000 ALTER TABLE `t` DISABLE KEYS */", "shop", "t"),
                ("ALTER TABLE t ADD c CHAR(1) DEFAULT '\\'", "shop", "t"),
                ("RENAME TABLE t TO u", "shop", "t"),
                ("RENAME TABLES `a.b` TO u", "shop", "a.b"),
                // Of several tables, the first.
                ("RENAME TABLE t TO u, v TO t", "shop", "t"),
            ],
        );
    }

    #[mz_ore::test]
    fn truncate_table() {
        assert_tables(
            QueryStatement::TruncateTable,
            &[
                ("TRUNCATE TABLE t", "shop", "t"),
                ("TRUNCATE t", "shop", "t"),
                ("truncate table db.t", "db", "t"),
                // Quoted names.
                ("TRUNCATE `db`.`t`", "db", "t"),
                ("TRUNCATE \"db\".\"t\"", "db", "t"),
                ("TRUNCATE db.`t`", "db", "t"),
                ("TRUNCATE `a``b`", "shop", "a`b"),
                ("TRUNCATE ```a```", "shop", "`a`"),
                ("TRUNCATE \"a\"\"b\"", "shop", "a\"b"),
                ("TRUNCATE \"a`b\"", "shop", "a`b"),
                ("TRUNCATE `a.b.c`", "shop", "a.b.c"),
                ("TRUNCATE `a.b`.`c.d`", "a.b", "c.d"),
                ("TRUNCATE `db`.`a``.``b`", "db", "a`.`b"),
                ("TRUNCATE `t /* c */`", "shop", "t /* c */"),
                // Unquoted names that start like a number, or with no ASCII letter.
                ("TRUNCATE 2024_orders", "shop", "2024_orders"),
                ("TRUNCATE db.1e_commerce", "db", "1e_commerce"),
                ("TRUNCATE 0xfoo", "shop", "0xfoo"),
                ("TRUNCATE $t", "shop", "$t"),
                ("TRUNCATE été", "shop", "été"),
                // A reserved word is a name after a period, and directly ahead of a period
                // and an identifier character.
                ("TRUNCATE db.table", "db", "table"),
                ("TRUNCATE table.t", "table", "t"),
                ("TRUNCATE TABLE.t", "TABLE", "t"),
                ("TRUNCATE TABLE `table`", "shop", "table"),
                // Whitespace and comments.
                ("truncate`t`", "shop", "t"),
                ("TRUNCATE\tTABLE\r\n\x0b\x0cdb\n.\nt", "db", "t"),
                ("/* c */TRUNCATE t", "shop", "t"),
                ("-- c\nTRUNCATE t", "shop", "t"),
                ("--\tc\nTRUNCATE t", "shop", "t"),
                ("# c\nTRUNCATE t", "shop", "t"),
                ("/**/TRUNCATE/**/TABLE/**/db/**/./**/t", "db", "t"),
                ("/* TRUNCATE u */ TRUNCATE t", "shop", "t"),
                // Version comments, with a version of five digits, of six, and with none.
                ("/*!80023 TRUNCATE t */", "shop", "t"),
                ("/*!080023 TRUNCATE t */", "shop", "t"),
                ("/*! TRUNCATE t */", "shop", "t"),
                ("TRUNCATE /*!50100 db. */ t", "db", "t"),
                // Digits that are no version start a name.
                ("TRUNCATE /*!800231e_t */", "shop", "1e_t"),
                ("TRUNCATE /*!2024_t */", "shop", "2024_t"),
            ],
        );
    }

    #[mz_ore::test]
    fn commit_and_create_table() {
        assert_parses("COMMIT", QueryStatement::Commit);
        assert_parses("/* c */ commit -- c", QueryStatement::Commit);
        for (query, ctas) in [
            ("CREATE TABLE t (c INT)", false),
            ("/* c */ CREATE TABLE t (c INT)", false),
            ("CREATE TABLE restart (transaction INT)", false),
            ("CREATE TABLE t (c INT COMMENT 'start transaction')", true),
            // The start or the end of a comment after `START` is taken for the clause.
            ("CREATE TABLE t (c INT COMMENT 'start -- today')", true),
            ("CREATE TABLE t (c INT) /*!80021 START */ TRANSACTION", true),
            ("CREATE TABLE été (c INT)", false),
            ("CREATE TABLE été (c INT) START TRANSACTION", true),
            ("CREATE TABLE `t` (\n  `c` int\n) START TRANSACTION", true),
            ("create table t (c int) start transaction", true),
            ("CREATE TABLE`t`(c INT)START TRANSACTION", true),
            ("CREATE TABLE t (c INT)START TRANSACTION", true),
            ("/**/CREATE TABLE t (c INT) START/**/TRANSACTION", true),
        ] {
            assert_parses(query, QueryStatement::CreateTable { ctas });
        }
    }

    #[mz_ore::test]
    fn unreadable_table_name_is_not_an_error() {
        for (query, statement) in [
            ("ALTER TABLE", "ALTER TABLE"),
            ("RENAME TABLES", "RENAME TABLE"),
            ("TRUNCATE TABLE", "TRUNCATE"),
            ("TRUNCATE", "TRUNCATE"),
            ("ALTER TABLE ;", "ALTER TABLE"),
            ("ALTER TABLE `t", "ALTER TABLE"),
            ("ALTER TABLE \"t", "ALTER TABLE"),
            ("TRUNCATE db.`t", "TRUNCATE"),
            ("TRUNCATE db.", "TRUNCATE"),
            ("TRUNCATE def.db.t", "TRUNCATE"),
            // MySQL 8.0.1 reads `.t` as `t` in the current schema. Later versions reject it.
            ("TRUNCATE .t", "TRUNCATE"),
            ("TRUNCATE TABLE .t", "TRUNCATE"),
            // The query text of a name in a character set like GBK, where the second byte of
            // a character can be a backtick, after its lossy conversion to UTF-8.
            ("TRUNCATE `a\u{FFFD}``", "TRUNCATE"),
        ] {
            assert_parses(query, QueryStatement::UnreadableTableName(statement));
        }
    }

    #[mz_ore::test]
    fn sqlparser_rejects_statements_that_the_lexer_reads() {
        for query in [
            "ALTER TABLE t COMMENT = 'c'",
            "ALTER TABLE t ENGINE=InnoDB",
            "ALTER TABLE 1e_commerce ADD c INT",
            "ALTER TABLE 0xfoo ADD c INT",
        ] {
            assert!(
                Parser::parse_sql(&MySqlDialect {}, query).is_err(),
                "{query}"
            );
            let table = table("shop", query.split(' ').nth(2).unwrap());
            assert_parses(query, QueryStatement::AlterOrRenameTable(table));
        }
    }

    #[mz_ore::test]
    fn other_statements_are_not_detected() {
        for query in [
            "",
            "  ",
            "BEGIN",
            "XA COMMIT 'xid'",
            "COMMIT AND CHAIN",
            "ALTERTABLE t",
            "ALTER TABLES t ADD c INT",
            "`ALTER` TABLE t",
            "ALTER TABLESPACE ts ADD DATAFILE 'f.ibd'",
            "ALTER DATABASE db CHARACTER SET utf8mb4",
            "RENAME USER a TO b",
            "CREATE INDEX i ON t (c)",
            "CREATE TEMPORARY TABLE t (c INT)",
            "INSERT INTO log VALUES ('ALTER TABLE t')",
            "'unterminated",
            "/* ALTER TABLE t ADD c INT",
            // A version comment for a later version, as MySQL before 8.0.20 logs it.
            "/* 999999 a /* b */ c */ ALTER TABLE t ADD c INT",
            "# c ALTER TABLE t ADD c INT",
            // `--` is not ahead of whitespace, so it starts no comment.
            "--c\nALTER TABLE t ADD c INT",
            // MySQL writes `DROP TABLE` statements itself, and in none of these ways.
            "/* c */DROP TABLE t",
            "DROP TABLE`t`",
        ] {
            assert_parses(query, QueryStatement::Other);
        }
    }

    #[mz_ore::test]
    fn drop_parses_single_unqualified_table() {
        assert_eq!(
            parse_drop("DROP TABLE orders", "shop").unwrap(),
            vec![table("shop", "orders")],
        );
    }

    #[mz_ore::test]
    fn drop_parses_qualified_table() {
        assert_eq!(
            parse_drop("DROP TABLE inventory.orders", "shop").unwrap(),
            vec![table("inventory", "orders")],
        );
    }

    #[mz_ore::test]
    fn drop_parses_backtick_quoted_table() {
        assert_eq!(
            parse_drop("DROP TABLE `inventory`.`orders`", "shop").unwrap(),
            vec![table("inventory", "orders")],
        );
    }

    #[mz_ore::test]
    fn drop_parses_if_exists_clause() {
        assert_eq!(
            parse_drop("DROP TABLE IF EXISTS orders", "shop").unwrap(),
            vec![table("shop", "orders")],
        );
        assert_eq!(
            parse_drop("DROP TABLE if exists orders", "shop").unwrap(),
            vec![table("shop", "orders")],
        );
    }

    #[mz_ore::test]
    fn drop_rejects_if_without_exists() {
        assert!(parse_drop("DROP TABLE IF orders", "shop").is_err());
    }

    #[mz_ore::test]
    fn drop_rejects_missing_table_name() {
        assert!(parse_drop("DROP TABLE", "shop").is_err());
    }

    #[mz_ore::test]
    fn drop_parses_multiple_space_separated_tables() {
        assert_eq!(
            parse_drop("DROP TABLE orders, customers, items", "shop").unwrap(),
            vec![
                table("shop", "orders"),
                table("shop", "customers"),
                table("shop", "items"),
            ],
        );
    }

    #[mz_ore::test]
    fn drop_parses_comma_joined_tables_without_spaces() {
        assert_eq!(
            parse_drop("DROP TABLE `shop`.`orders`,`shop`.`customers`", "shop").unwrap(),
            vec![table("shop", "orders"), table("shop", "customers")],
        );
    }

    #[mz_ore::test]
    fn drop_does_not_treat_comment_shaped_text_in_identifier_as_comment() {
        assert_eq!(
            parse_drop("DROP TABLE `tbl /* not a comment */`", "shop").unwrap(),
            vec![table("shop", "tbl /* not a comment */")],
        );
    }

    #[mz_ore::test]
    fn drop_parses_table_with_restrict() {
        assert_eq!(
            parse_drop("DROP TABLE orders RESTRICT", "shop").unwrap(),
            vec![table("shop", "orders")],
        );
    }

    #[mz_ore::test]
    fn drop_parses_multiple_tables_with_cascade() {
        assert_eq!(
            parse_drop("DROP TABLE orders, customers CASCADE", "shop").unwrap(),
            vec![table("shop", "orders"), table("shop", "customers")],
        );
    }

    #[mz_ore::test]
    fn drop_of_multiple_statements_errors() {
        // Defensive only: a real `Query_event` never packs two top-level
        // statements together.
        assert!(parse_drop("DROP TABLE orders; DROP TABLE customers", "shop").is_err());
    }

    #[mz_ore::test]
    fn drop_temporary_table_is_not_detected() {
        assert_eq!(
            parse_query("DROP TEMPORARY TABLE orders", "shop").unwrap(),
            QueryStatement::Other,
        );
    }

    #[mz_ore::test]
    fn drop_quoted_identifier_with_dot_is_a_single_table() {
        assert_eq!(
            parse_drop("DROP TABLE `weird.name`", "shop").unwrap(),
            vec![table("shop", "weird.name")],
        );
    }

    #[mz_ore::test]
    fn drop_escaped_backtick_identifier_is_preserved() {
        assert_eq!(
            parse_drop("DROP TABLE `a``b`", "shop").unwrap(),
            vec![table("shop", "a`b")],
        );
    }

    #[mz_ore::test]
    fn identifier_with_multiple_dots_errors() {
        assert!(parse_drop("DROP TABLE def.shop.customer", "shop").is_err());
    }

    #[mz_ore::test]
    fn ansi_quotes_parsed_properly() {
        assert_eq!(
            parse_drop("DROP TABLE \"customer\"", "shop").unwrap(),
            vec![table("shop", "customer")],
        );
    }
}
