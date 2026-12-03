// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Checks connector output against the contract.
//!
//! Materialize's adapter and the reference driver of the conformance kit both run every writer
//! call through these checkers, so the rules have one implementation. A [`SnapshotChecker`] follows
//! one [`SourceReader::snapshot`](crate::SourceReader::snapshot) call and a [`ChangeChecker`] one
//! [`SourceReader::stream`](crate::SourceReader::stream) call. After the first [`Violation`] a
//! checker fails every later call with the same violation, so a connector that ignores the error
//! cannot make progress.
//!
//! Rows are checked against the schema the connector declared last for their table, which starts as
//! [`ReaderTable::columns`]. Mapping declared columns onto ingested ones is a separate step,
//! [`Projection`], because a mismatch there is a definite error for the table, not a violation.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::catalog::{ChangeShape, Column, Discovery, TableRef};
use crate::connector::ReaderTable;
use crate::error::ConnectorError;
use crate::offset::Offset;
use crate::reader::{Change, ChangeKind, SnapshotTable, TableId};
use crate::spec::SnapshotMode;
use crate::types::{DataType, Key, Row, Value};

mod order;

pub(crate) use order::Values;

/// A contract rule that connector output broke.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Rule {
    /// A table reference does not have one to three parts.
    InvalidTableRef,
    /// A table reference part or column name is empty, contains a NUL character, or is longer than
    /// [`MAX_NAME_LENGTH`] bytes. Materialize could not write it as a SQL identifier.
    InvalidName,
    /// Two tables share a reference or a [`TableId`], or an unavailable table shares a reference
    /// with another table.
    DuplicateTable,
    /// Two columns of one table share a name, or a column is both discovered and excluded.
    DuplicateColumn,
    /// A reader table's ingested columns are not an in-order subset of its columns, or leave out a
    /// key column.
    InvalidIngested,
    /// A column type is an array of arrays.
    InvalidType,
    /// A key index is out of range or repeated.
    InvalidKey,
    /// An `Upsert` table under [`SnapshotMode::AtCurrent`], whose rewind needs full-row
    /// retractions.
    UpsertAtCurrent,
    /// A call names a table the reader does not serve, a snapshot call names a table that was not
    /// requested, or an excluded column names a table discovery does not list.
    UnknownTable,
    /// A row's length differs from the declared schema's.
    RowArity,
    /// A value is not of its column's type, see [`DataType::admits`].
    ValueType,
    /// A time or timestamp has nanoseconds out of range.
    ValueRange,
    /// A null in a column that the declared schema marks as not nullable.
    NullValue,
    /// A key's length differs from the table's key.
    KeyArity,
    /// A change kind that the table's [`ChangeShape`] does not accept.
    ChangeKind,
    /// A snapshot call out of protocol order: `start` twice, or another call before `start` or after
    /// `finish`.
    SnapshotOrder,
    /// A snapshot started at a frontier its [`SnapshotMode`] does not allow.
    SnapshotFrontier,
    /// `snapshot` returned `Ok` before finishing every requested table.
    SnapshotUnfinished,
    /// Two snapshot rows of an `Upsert` table share a key.
    DuplicateKey,
    /// A change at offset 0, which Materialize reserves for snapshot data.
    OffsetZero,
    /// A change offset below the previous change's.
    OffsetDecreased,
    /// A change offset below the stream's progress frontier, which starts at `from`.
    OffsetBelowProgress,
    /// A progress frontier below the previous one, or below `from`.
    ProgressDecreased,
    /// A `Differential` table's count went negative. Only the reference driver checks it, because
    /// it needs the table's contents.
    NegativeCount,
    /// The connector returned [`ErrorKind::ContractViolation`](crate::ErrorKind::ContractViolation)
    /// that no writer raised. Only the reference driver checks it.
    UnraisedViolation,
}

/// The longest table reference part or column name, in bytes: the length limit of a Materialize
/// SQL identifier.
pub const MAX_NAME_LENGTH: usize = 255;

/// A broken contract rule, with the table and offset it was observed at.
///
/// Converts into the [`ConnectorError`] that a writer returns to the connector.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
    pub rule: Rule,
    pub table: Option<TableId>,
    pub offset: Option<Offset>,
    /// Names the table and offset when known.
    pub message: String,
}

impl Violation {
    pub(crate) fn new(
        rule: Rule,
        table: Option<(TableId, &TableRef)>,
        offset: Option<Offset>,
        detail: impl fmt::Display,
    ) -> Self {
        let mut message = String::new();
        if let Some((_, reference)) = table {
            message.push_str(&format!("table {reference}, "));
        }
        if let Some(offset) = offset {
            message.push_str(&format!("offset {offset}, "));
        }
        message.push_str(&detail.to_string());
        Violation {
            rule,
            table: table.map(|(id, _)| id),
            offset,
            message,
        }
    }
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "contract violation ({:?}): {}", self.rule, self.message)
    }
}

impl From<Violation> for ConnectorError {
    fn from(violation: Violation) -> Self {
        ConnectorError::contract_violation(violation.to_string())
    }
}

/// Checks the result of [`SourceConnector::discover`](crate::SourceConnector::discover) for a
/// connector with snapshot mode `mode`.
pub fn discovery(mode: SnapshotMode, discovery: &Discovery) -> Result<(), Violation> {
    let violation = |(rule, detail)| Violation::new(rule, None, None, detail);
    let mut references = BTreeSet::new();
    let duplicate = |reference: &TableRef| {
        Violation::new(
            Rule::DuplicateTable,
            None,
            None,
            format!("table reference {reference} appears twice"),
        )
    };
    for desc in &discovery.tables {
        check_table(mode, &desc.reference, &desc.columns, &desc.shape).map_err(violation)?;
        if !references.insert(&desc.reference) {
            return Err(duplicate(&desc.reference));
        }
    }
    for excluded in &discovery.excluded_columns {
        let Some(desc) = discovery
            .tables
            .iter()
            .find(|desc| desc.reference == excluded.table)
        else {
            return Err(Violation::new(
                Rule::UnknownTable,
                None,
                None,
                format!(
                    "excluded column {} names undiscovered table {}",
                    excluded.column, excluded.table
                ),
            ));
        };
        check_name("column name", &excluded.column).map_err(violation)?;
        if desc.columns.iter().any(|c| c.name == excluded.column) {
            return Err(Violation::new(
                Rule::DuplicateColumn,
                None,
                None,
                format!(
                    "{}: column {} is both discovered and excluded",
                    excluded.table, excluded.column
                ),
            ));
        }
    }
    for unavailable in &discovery.unavailable {
        check_reference(&unavailable.reference).map_err(violation)?;
        if !references.insert(&unavailable.reference) {
            return Err(duplicate(&unavailable.reference));
        }
    }
    Ok(())
}

/// Checks the tables of an [`OpenRequest`](crate::OpenRequest) with the same rules as
/// [`discovery`], plus distinct [`TableId`]s and well-formed
/// [`ingested`](ReaderTable::ingested) columns.
pub fn reader_tables(mode: SnapshotMode, tables: &[ReaderTable]) -> Result<(), Violation> {
    let mut ids = BTreeSet::new();
    for table in tables {
        let at = Some((table.id, &table.reference));
        check_table(mode, &table.reference, &table.columns, &table.shape)
            .and_then(|()| check_ingested(table))
            .map_err(|(rule, detail)| Violation::new(rule, at, None, detail))?;
        if !ids.insert(table.id) {
            return Err(Violation::new(
                Rule::DuplicateTable,
                at,
                None,
                format!("{:?} appears twice", table.id),
            ));
        }
    }
    Ok(())
}

type Failure = (Rule, String);

fn check_table(
    mode: SnapshotMode,
    reference: &TableRef,
    columns: &[Column],
    shape: &ChangeShape,
) -> Result<(), Failure> {
    check_reference(reference)?;
    check_columns(columns).map_err(|(rule, detail)| (rule, format!("{reference}: {detail}")))?;
    let key = match shape {
        ChangeShape::Upsert { key } => Some(key),
        ChangeShape::Differential { key } => key.as_ref(),
    };
    let mut seen = BTreeSet::new();
    for &index in key.into_iter().flatten() {
        if index >= columns.len() || !seen.insert(index) {
            return Err((
                Rule::InvalidKey,
                format!("{reference}: key index {index} is out of range or repeated"),
            ));
        }
    }
    if mode == SnapshotMode::AtCurrent && matches!(shape, ChangeShape::Upsert { .. }) {
        return Err((
            Rule::UpsertAtCurrent,
            format!("{reference}: AtCurrent snapshots need Differential tables"),
        ));
    }
    Ok(())
}

fn check_reference(reference: &TableRef) -> Result<(), Failure> {
    if !(1..=3).contains(&reference.0.len()) {
        return Err((
            Rule::InvalidTableRef,
            format!("reference {reference:?} must have one to three parts"),
        ));
    }
    for part in &reference.0 {
        check_name("table reference part", part)?;
    }
    Ok(())
}

fn check_ingested(table: &ReaderTable) -> Result<(), Failure> {
    let mut columns = table.columns.iter();
    for name in &table.ingested {
        // Consuming `columns` up to the match also rejects repeats and out-of-order names.
        if !columns.any(|c| c.name == *name) {
            return Err((
                Rule::InvalidIngested,
                format!(
                    "{}: ingested column {name} is not a column, or is out of order",
                    table.reference
                ),
            ));
        }
    }
    let key = match &table.shape {
        ChangeShape::Upsert { key } => Some(key),
        ChangeShape::Differential { key } => key.as_ref(),
    };
    for &index in key.into_iter().flatten() {
        let name = &table.columns[index].name;
        if !table.ingested.contains(name) {
            return Err((
                Rule::InvalidIngested,
                format!("{}: key column {name} is not ingested", table.reference),
            ));
        }
    }
    Ok(())
}

fn check_columns(columns: &[Column]) -> Result<(), Failure> {
    let mut names = BTreeSet::new();
    for column in columns {
        check_name("column name", &column.name)?;
        if !names.insert(column.name.as_str()) {
            return Err((
                Rule::DuplicateColumn,
                format!("column {} appears twice", column.name),
            ));
        }
        if let DataType::Array(element) = &column.ty
            && matches!(**element, DataType::Array(_))
        {
            return Err((
                Rule::InvalidType,
                format!("column {} is an array of arrays", column.name),
            ));
        }
    }
    Ok(())
}

fn check_name(what: &str, name: &str) -> Result<(), Failure> {
    let problem = if name.is_empty() {
        "is empty".to_string()
    } else if name.contains('\0') {
        "contains a NUL character".to_string()
    } else if name.len() > MAX_NAME_LENGTH {
        format!("is longer than {MAX_NAME_LENGTH} bytes")
    } else {
        return Ok(());
    };
    Err((Rule::InvalidName, format!("{what} {name:?} {problem}")))
}

fn check_value(column: &Column, value: &Value) -> Result<(), Failure> {
    if matches!(value, Value::Null) {
        if !column.nullable {
            return Err((
                Rule::NullValue,
                format!("null in non-nullable column {}", column.name),
            ));
        }
        return Ok(());
    }
    if !column.ty.admits(value) {
        return Err((
            Rule::ValueType,
            format!(
                "column {} has type {:?}, but the value is {value:?}",
                column.name, column.ty
            ),
        ));
    }
    if !in_range(value) {
        return Err((
            Rule::ValueRange,
            format!("column {}: {value:?} is out of range", column.name),
        ));
    }
    Ok(())
}

fn in_range(value: &Value) -> bool {
    match value {
        Value::Time(time) => time.nanos < 86_400_000_000_000,
        Value::Timestamp(ts) | Value::TimestampTz(ts) => ts.nanos < 1_000_000_000,
        Value::Array(values) => values.iter().all(in_range),
        _ => true,
    }
}

/// What a checker knows about one table.
#[derive(Clone, Debug)]
struct Table {
    id: TableId,
    reference: TableRef,
    shape: ChangeShape,
    /// The `Upsert` key columns as discovered, in key order. Empty for `Differential` tables.
    key: Vec<Column>,
    declared: Vec<Column>,
    /// Positions of `key` in `declared`, or `None` if the declared schema lacks a key column.
    key_positions: Option<Vec<usize>>,
}

impl Table {
    fn new(table: &ReaderTable) -> Self {
        let key = match &table.shape {
            ChangeShape::Upsert { key } => key
                .iter()
                .filter_map(|&i| table.columns.get(i).cloned())
                .collect(),
            ChangeShape::Differential { .. } => vec![],
        };
        let mut this = Table {
            id: table.id,
            reference: table.reference.clone(),
            shape: table.shape.clone(),
            key,
            declared: vec![],
            key_positions: None,
        };
        this.set_declared(table.columns.clone());
        this
    }

    fn set_declared(&mut self, columns: Vec<Column>) {
        self.key_positions = self
            .key
            .iter()
            .map(|key| columns.iter().position(|c| c.name == key.name))
            .collect();
        self.declared = columns;
    }

    fn declare(&mut self, columns: &[Column]) -> Result<(), Failure> {
        check_columns(columns)?;
        self.set_declared(columns.to_vec());
        Ok(())
    }

    fn check_row(&self, row: &Row) -> Result<(), Failure> {
        if row.0.len() != self.declared.len() {
            return Err((
                Rule::RowArity,
                format!(
                    "row has {} values, but the declared schema has {} columns",
                    row.0.len(),
                    self.declared.len()
                ),
            ));
        }
        for (i, value) in row.0.iter().enumerate() {
            check_value(&self.declared[i], value)?;
        }
        Ok(())
    }

    fn check_key(&self, key: &Key) -> Result<(), Failure> {
        if key.0.len() != self.key.len() {
            return Err((
                Rule::KeyArity,
                format!(
                    "key has {} values, but the table's key has {} columns",
                    key.0.len(),
                    self.key.len()
                ),
            ));
        }
        for (i, value) in key.0.iter().enumerate() {
            let column = match &self.key_positions {
                Some(positions) => &self.declared[positions[i]],
                None => &self.key[i],
            };
            check_value(column, value)?;
        }
        Ok(())
    }

    /// The key of an `Upsert` row that passed [`Table::check_row`].
    fn key_of(&self, row: &Row) -> Option<Values> {
        let positions = self.key_positions.as_ref()?;
        Some(Values(
            positions.iter().map(|&p| row.0[p].clone()).collect(),
        ))
    }

    fn violation(
        &self,
        rule: Rule,
        offset: Option<Offset>,
        detail: impl fmt::Display,
    ) -> Violation {
        Violation::new(rule, Some((self.id, &self.reference)), offset, detail)
    }
}

fn unknown_table(table: TableId, offset: Option<Offset>, what: &str) -> Violation {
    let mut violation = Violation::new(
        Rule::UnknownTable,
        None,
        offset,
        format!("{table:?} is not {what}"),
    );
    violation.table = Some(table);
    violation
}

fn poisoned(slot: &Option<Violation>) -> Result<(), Violation> {
    match slot {
        Some(violation) => Err(violation.clone()),
        None => Ok(()),
    }
}

fn record(slot: &mut Option<Violation>, result: Result<(), Violation>) -> Result<(), Violation> {
    if let Err(violation) = &result {
        *slot = Some(violation.clone());
    }
    result
}

/// Checks the calls of one [`SourceReader::snapshot`](crate::SourceReader::snapshot) against the
/// [`SnapshotWriter`](crate::SnapshotWriter) protocol.
///
/// NOTE: A snapshot may start at frontier `Offset(0)`, for example of an upstream that has never
/// committed. A caller that records "needs a snapshot" as committed frontier `Offset(0)` must
/// commit a finished snapshot at `max(frontier, Offset(1))`, or every restart snapshots the table
/// again.
#[derive(Debug)]
pub struct SnapshotChecker {
    mode: SnapshotMode,
    tables: BTreeMap<TableId, SnapshotState>,
    check_keys: bool,
    violation: Option<Violation>,
}

#[derive(Debug)]
struct SnapshotState {
    table: Table,
    requested: Offset,
    phase: Phase,
    keys: BTreeSet<Values>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Waiting,
    Started(Offset),
    Finished,
}

impl SnapshotChecker {
    /// A checker for a snapshot of `requested`, which must name only tables in `tables`.
    pub fn new(mode: SnapshotMode, tables: &[ReaderTable], requested: &[SnapshotTable]) -> Self {
        let mut states = BTreeMap::new();
        for request in requested {
            let table = tables
                .iter()
                .find(|t| t.id == request.table)
                .unwrap_or_else(|| panic!("requested {:?} is not a reader table", request.table));
            states.insert(
                request.table,
                SnapshotState {
                    table: Table::new(table),
                    requested: request.frontier,
                    phase: Phase::Waiting,
                    keys: BTreeSet::new(),
                },
            );
        }
        SnapshotChecker {
            mode,
            tables: states,
            check_keys: true,
            violation: None,
        }
    }

    /// Stops checking that `Upsert` snapshot rows have distinct keys. The check holds every key of
    /// the snapshot in memory.
    pub fn skip_key_check(mut self) -> Self {
        self.check_keys = false;
        self
    }

    /// The frontier `table`'s snapshot started at, once it has.
    pub fn started_at(&self, table: TableId) -> Option<Offset> {
        match self.tables.get(&table)?.phase {
            Phase::Started(frontier) => Some(frontier),
            Phase::Waiting | Phase::Finished => None,
        }
    }

    pub fn start(&mut self, table: TableId, frontier: Offset) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = self.check_start(table, frontier);
        record(&mut self.violation, result)
    }

    pub fn schema(&mut self, table: TableId, columns: &[Column]) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = self.started(table, "schema").and_then(|state| {
            state
                .table
                .declare(columns)
                .map_err(|(rule, detail)| state.table.violation(rule, None, detail))
        });
        record(&mut self.violation, result)
    }

    pub fn rows(&mut self, table: TableId, rows: &[Row]) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let check_keys = self.check_keys;
        let result = self.started(table, "rows").and_then(|state| {
            for row in rows {
                state
                    .table
                    .check_row(row)
                    .map_err(|(rule, detail)| state.table.violation(rule, None, detail))?;
                if check_keys
                    && matches!(state.table.shape, ChangeShape::Upsert { .. })
                    && let Some(key) = state.table.key_of(row)
                    && let Some(duplicate) = state.keys.replace(key)
                {
                    return Err(state.table.violation(
                        Rule::DuplicateKey,
                        None,
                        format!("key {:?} appears twice in the snapshot", duplicate.0),
                    ));
                }
            }
            Ok(())
        });
        record(&mut self.violation, result)
    }

    pub fn finish(&mut self, table: TableId) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = self.started(table, "finish").map(|state| {
            state.phase = Phase::Finished;
            state.keys.clear();
        });
        record(&mut self.violation, result)
    }

    /// Checks that every requested table finished. Call it when `snapshot` returns `Ok`.
    pub fn returned(&mut self) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = match self.tables.values().find(|s| s.phase != Phase::Finished) {
            Some(state) => Err(state.table.violation(
                Rule::SnapshotUnfinished,
                None,
                "snapshot returned before finishing the table",
            )),
            None => Ok(()),
        };
        record(&mut self.violation, result)
    }

    fn check_start(&mut self, table: TableId, frontier: Offset) -> Result<(), Violation> {
        let mode = self.mode;
        let state = self
            .tables
            .get_mut(&table)
            .ok_or_else(|| unknown_table(table, None, "part of this snapshot"))?;
        if state.phase != Phase::Waiting {
            return Err(state
                .table
                .violation(Rule::SnapshotOrder, None, "snapshot started twice"));
        }
        let allowed = match mode {
            SnapshotMode::ExactAt => frontier == state.requested,
            SnapshotMode::AtCurrent => frontier >= state.requested,
        };
        if !allowed {
            return Err(state.table.violation(
                Rule::SnapshotFrontier,
                None,
                format!(
                    "snapshot started at frontier {frontier}, but {:?} requires it at {}{}",
                    mode,
                    match mode {
                        SnapshotMode::ExactAt => "",
                        SnapshotMode::AtCurrent => "or past ",
                    },
                    state.requested
                ),
            ));
        }
        state.phase = Phase::Started(frontier);
        Ok(())
    }

    fn started(&mut self, table: TableId, call: &str) -> Result<&mut SnapshotState, Violation> {
        let state = self
            .tables
            .get_mut(&table)
            .ok_or_else(|| unknown_table(table, None, "part of this snapshot"))?;
        match state.phase {
            Phase::Started(_) => Ok(state),
            Phase::Waiting => Err(state.table.violation(
                Rule::SnapshotOrder,
                None,
                format!("{call} before start"),
            )),
            Phase::Finished => Err(state.table.violation(
                Rule::SnapshotOrder,
                None,
                format!("{call} after finish"),
            )),
        }
    }
}

/// Checks the calls of one [`SourceReader::stream`](crate::SourceReader::stream) against the
/// [`ChangeWriter`](crate::ChangeWriter) contract.
#[derive(Debug)]
pub struct ChangeChecker {
    tables: BTreeMap<TableId, Table>,
    progress: Offset,
    last_offset: Option<Offset>,
    violation: Option<Violation>,
}

impl ChangeChecker {
    /// A checker for `stream(from, ..)` over `tables`.
    pub fn new(tables: &[ReaderTable], from: Offset) -> Self {
        ChangeChecker {
            tables: tables.iter().map(|t| (t.id, Table::new(t))).collect(),
            progress: from,
            last_offset: None,
            violation: None,
        }
    }

    /// The frontier below which every offset is complete: the larger of the last progress
    /// statement (initially `from`) and the last change offset.
    pub fn frontier(&self) -> Offset {
        self.last_offset
            .map_or(self.progress, |last| last.max(self.progress))
    }

    pub fn schema(&mut self, table: TableId, columns: &[Column]) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = match self.tables.get_mut(&table) {
            Some(state) => state
                .declare(columns)
                .map_err(|(rule, detail)| state.violation(rule, None, detail)),
            None => Err(unknown_table(table, None, "a table of this reader")),
        };
        record(&mut self.violation, result)
    }

    pub fn changes(&mut self, offset: Offset, changes: &[Change]) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = self.check_changes(offset, changes);
        record(&mut self.violation, result)
    }

    pub fn progress(&mut self, frontier: Offset) -> Result<(), Violation> {
        poisoned(&self.violation)?;
        let result = if frontier < self.progress {
            Err(Violation::new(
                Rule::ProgressDecreased,
                None,
                None,
                format!("progress to {frontier} after progress to {}", self.progress),
            ))
        } else {
            self.progress = frontier;
            Ok(())
        };
        record(&mut self.violation, result)
    }

    fn check_changes(&mut self, offset: Offset, changes: &[Change]) -> Result<(), Violation> {
        let first = changes
            .first()
            .and_then(|c| self.tables.get(&c.table))
            .map(|t| (t.id, &t.reference));
        let order = if offset == Offset(0) {
            Some((
                Rule::OffsetZero,
                "offset 0 is reserved for snapshots".to_string(),
            ))
        } else if let Some(last) = self.last_offset
            && offset < last
        {
            Some((
                Rule::OffsetDecreased,
                format!("changes at offset {offset} after changes at offset {last}"),
            ))
        } else if offset < self.progress {
            Some((
                Rule::OffsetBelowProgress,
                format!(
                    "changes at offset {offset} below the progress frontier {}",
                    self.progress
                ),
            ))
        } else {
            None
        };
        if let Some((rule, detail)) = order {
            return Err(Violation::new(rule, first, Some(offset), detail));
        }
        for change in changes {
            let table = self.tables.get(&change.table).ok_or_else(|| {
                unknown_table(change.table, Some(offset), "a table of this reader")
            })?;
            let checked = match (&table.shape, &change.kind) {
                (ChangeShape::Upsert { .. }, ChangeKind::Upsert(row))
                | (ChangeShape::Differential { .. }, ChangeKind::Insert(row))
                | (ChangeShape::Differential { .. }, ChangeKind::Retract(row)) => {
                    table.check_row(row)
                }
                (ChangeShape::Upsert { .. }, ChangeKind::Delete(key)) => table.check_key(key),
                (shape, kind) => Err((
                    Rule::ChangeKind,
                    format!(
                        "{} change for a {} table",
                        kind_name(kind),
                        match shape {
                            ChangeShape::Upsert { .. } => "Upsert",
                            ChangeShape::Differential { .. } => "Differential",
                        }
                    ),
                )),
            };
            checked.map_err(|(rule, detail)| table.violation(rule, Some(offset), detail))?;
        }
        self.last_offset = Some(offset);
        Ok(())
    }
}

fn kind_name(kind: &ChangeKind) -> &'static str {
    match kind {
        ChangeKind::Upsert(_) => "Upsert",
        ChangeKind::Delete(_) => "Delete",
        ChangeKind::Insert(_) => "Insert",
        ChangeKind::Retract(_) => "Retract",
    }
}

/// Maps rows in a declared schema onto a table's ingested columns by name, following the schema
/// policy: extra declared columns are dropped, and a missing or retyped ingested column is a
/// definite error for the table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Projection {
    /// For each ingested column, its position in the declared schema.
    positions: Vec<usize>,
}

impl Projection {
    pub fn new(
        table: TableId,
        ingested: &[Column],
        declared: &[Column],
    ) -> Result<Self, ConnectorError> {
        let mut positions = Vec::with_capacity(ingested.len());
        for column in ingested {
            let Some(position) = declared.iter().position(|d| d.name == column.name) else {
                return Err(ConnectorError::definite(format!(
                    "upstream column {} was dropped",
                    column.name
                ))
                .for_table(table)
                .with_hint("Recreate the table to pick up the new upstream schema."));
            };
            if declared[position].ty != column.ty {
                return Err(ConnectorError::definite(format!(
                    "upstream column {} changed type from {:?} to {:?}",
                    column.name, column.ty, declared[position].ty
                ))
                .for_table(table)
                .with_hint("Recreate the table to pick up the new upstream schema."));
            }
            positions.push(position);
        }
        Ok(Projection { positions })
    }

    /// Reorders a row in the declared schema into the ingested columns. The row must have passed a
    /// checker, which guarantees its arity.
    pub fn apply(&self, row: &Row) -> Row {
        Row(self.positions.iter().map(|&p| row.0[p].clone()).collect())
    }

    /// The value of ingested column `index` in a row in the declared schema, which
    /// [`Projection::apply`] would copy. The row must have passed a checker.
    #[inline]
    pub fn value<'a>(&self, row: &'a Row, index: usize) -> &'a Value {
        &row.0[self.positions[index]]
    }
}

#[cfg(test)]
mod tests {
    use crate::catalog::{Details, TableDesc};
    use crate::config::Config;

    use super::*;

    fn table(reference: &str, column: &str) -> TableDesc {
        TableDesc {
            reference: TableRef(vec!["s".into(), reference.into()]),
            columns: vec![Column {
                name: column.into(),
                ty: DataType::Int64,
                nullable: true,
            }],
            shape: ChangeShape::Differential { key: None },
            details: Details::default(),
        }
    }

    #[test] // allow(test-attribute)
    fn names_must_be_writable_as_identifiers() {
        let check = |table: TableDesc| {
            discovery(
                SnapshotMode::ExactAt,
                &Discovery {
                    tables: vec![table],
                    ..Default::default()
                },
            )
            .map_err(|violation| violation.rule)
        };
        let longest = "x".repeat(MAX_NAME_LENGTH);
        let too_long = "x".repeat(MAX_NAME_LENGTH + 1);
        assert_eq!(check(table("t", "c")), Ok(()));
        assert_eq!(check(table(&longest, &longest)), Ok(()));
        for bad in ["", "a\0b", too_long.as_str()] {
            assert_eq!(check(table(bad, "c")), Err(Rule::InvalidName), "{bad:?}");
            assert_eq!(check(table("t", bad)), Err(Rule::InvalidName), "{bad:?}");
        }
    }

    #[test] // allow(test-attribute)
    fn declared_schemas_follow_the_name_rule() {
        let reader_table = ReaderTable {
            id: TableId(0),
            reference: TableRef(vec!["t".into()]),
            columns: vec![],
            ingested: vec![],
            shape: ChangeShape::Differential { key: None },
            details: Details::default(),
            options: Config::new(),
        };
        let mut checker = ChangeChecker::new(&[reader_table], Offset(1));
        let column = Column {
            name: "a\0b".into(),
            ty: DataType::Int64,
            nullable: true,
        };
        let violation = checker.schema(TableId(0), &[column]).unwrap_err();
        assert_eq!(violation.rule, Rule::InvalidName);
    }
}
