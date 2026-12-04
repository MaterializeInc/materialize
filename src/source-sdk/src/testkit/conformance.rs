// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The standard conformance checks, run against any connector in one call.
//!
//! [`run_all`] discovers the connector's tables, writes a seeded random workload through an
//! [`Upstream`], and reads the ground truth after every transaction, checking it against the
//! workload's own model of the tables. It pins the tables' snapshot
//! frontier between the initial transactions and the rest, so both the snapshot and the stream
//! carry data. It then drives the connector with fresh [`Driver`]s and compares what they
//! committed with the ground truth and with each other.
//!
//! The checks from [`Check::UpstreamFaults`] on then change the upstream further, through the
//! optional [`Upstream`] methods, and are skipped when the upstream does not support them.
//!
//! The upstream must see no other writes while the suite runs.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use crate::catalog::{TableDesc, TableRef};
use crate::config::Config;
use crate::connector::{OpenRequest, ReaderTable, SourceConnector};
use crate::error::ErrorScope;
use crate::offset::Offset;
use crate::order::OrderedValues;
use crate::reader::{ChangeKind, TableId};
use crate::spec::OptionScope;
use crate::testkit::driver::{
    Contents, Driver, DriverOptions, Effect, Event, RunError, RunReport, Until,
};
use crate::testkit::faults::FaultPlan;
use crate::testkit::rng::Rng;
use crate::testkit::workload::{self, Workload};
use crate::testkit::{Mutation, PermissiveContext, Upstream, resolve_config};
use crate::types::{Key, Row, Value};
use crate::validate::{self, Rule};

mod changes;

/// What the suite does.
#[derive(Clone, Debug)]
pub struct Options {
    /// Seeds the workload and the fault injection. Reports print it.
    pub seed: u64,
    /// Transactions before the tables are created, which their snapshots must contain.
    pub initial_transactions: usize,
    /// Transactions after the tables are created, which the stream must deliver.
    pub transactions: usize,
    /// The largest number of writes in one transaction.
    pub max_mutations: usize,
    /// Distinct keys per table, at most 32768. Small values make transactions update and delete
    /// existing rows.
    pub key_space: u64,
    /// The most restart points [`Check::Resume`] tries.
    pub max_resume_points: usize,
    /// How long one driver run may take.
    pub timeout: Duration,
    /// The tables to check, by reference. `None` checks every discovered table.
    pub tables: Option<Vec<TableRef>>,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            seed: 0x5EED,
            initial_transactions: 8,
            transactions: 24,
            max_mutations: 4,
            key_space: 8,
            max_resume_points: 32,
            timeout: Duration::from_secs(30),
            tables: None,
        }
    }
}

/// One conformance check.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Check {
    /// The connector info, the options and the discovered tables are well formed.
    Discovery,
    /// The upstream accepted the workload, reads back what it wrote, and the connector reported
    /// an upstream frontier.
    Workload,
    /// Each table's snapshot equals the ground truth at its snapshot frontier.
    Snapshot,
    /// Snapshot plus stream equals the ground truth after the workload.
    SnapshotAndStream,
    /// Progress reaches the reader's upstream frontier, and a reader opened without tables
    /// reports one.
    UpstreamFrontier,
    /// Every frontier exposes the state after some whole transaction, never part of one.
    Atomicity,
    /// A second, independent reader commits the same changes at the same offsets.
    Determinism,
    /// Restarting at any progress frontier, or mid-snapshot, commits the same changes: no gaps,
    /// no duplicates.
    Resume,
    /// Readers that fail with injected transient errors are retried to the same result.
    TransientErrors,
    /// Failing upstream reads surface as transient errors, and readers recover from them. Needs
    /// [`Upstream::fail_reads`].
    UpstreamFaults,
    /// Transactions that share an offset follow the last-sent rule, the same way in every reader.
    /// Needs [`Upstream::apply_tied`].
    Ties,
    /// A column added upstream is ignored, also by readers that restart after it. Needs
    /// [`Upstream::add_column`].
    AddColumn,
    /// Dropping an ingested column is a definite error for its table only. Needs
    /// [`Upstream::drop_column`].
    DropColumn,
    /// Dropping a table is a definite error for that table only. Needs [`Upstream::drop_table`].
    DropTable,
}

impl Check {
    /// Every check, in the order the suite runs them.
    pub const ALL: [Check; 14] = [
        Check::Discovery,
        Check::Workload,
        Check::Snapshot,
        Check::SnapshotAndStream,
        Check::UpstreamFrontier,
        Check::Atomicity,
        Check::Determinism,
        Check::Resume,
        Check::TransientErrors,
        Check::UpstreamFaults,
        Check::Ties,
        Check::AddColumn,
        Check::DropColumn,
        Check::DropTable,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Check::Discovery => "discovery",
            Check::Workload => "workload",
            Check::Snapshot => "snapshot",
            Check::SnapshotAndStream => "snapshot_and_stream",
            Check::UpstreamFrontier => "upstream_frontier",
            Check::Atomicity => "atomicity",
            Check::Determinism => "determinism",
            Check::Resume => "resume",
            Check::TransientErrors => "transient_errors",
            Check::UpstreamFaults => "upstream_faults",
            Check::Ties => "ties",
            Check::AddColumn => "add_column",
            Check::DropColumn => "drop_column",
            Check::DropTable => "drop_table",
        }
    }
}

/// The result of one check.
#[derive(Clone, Debug)]
pub enum Outcome {
    Passed,
    Failed(Failure),
    /// The check could not run, for the stated reason.
    Skipped(String),
}

/// Why a check failed, and where.
#[derive(Clone, Debug, Default)]
pub struct Failure {
    /// Names the table and offset when known.
    pub message: String,
    pub table: Option<TableRef>,
    pub offset: Option<Offset>,
    /// The broken rule, if a writer rejected a call.
    pub rule: Option<Rule>,
}

impl Failure {
    fn new(message: impl Into<String>) -> Self {
        Failure {
            message: message.into(),
            ..Default::default()
        }
    }

    fn context(mut self, context: &str) -> Self {
        self.message = format!("{context}: {}", self.message);
        self
    }
}

#[derive(Clone, Debug)]
pub struct CheckReport {
    pub check: Check,
    pub outcome: Outcome,
    /// What a passing check covered, such as the number of restart points.
    pub note: Option<String>,
}

/// The results of every check.
#[derive(Clone, Debug)]
pub struct Report {
    pub seed: u64,
    pub checks: Vec<CheckReport>,
}

impl Report {
    /// Whether no check failed. Checks that need an optional [`Upstream`] method the upstream does
    /// not support are skipped, and do not count against this.
    pub fn passed(&self) -> bool {
        self.failed().is_empty()
    }

    /// The checks that failed.
    pub fn failed(&self) -> Vec<Check> {
        self.with_outcome(|o| matches!(o, Outcome::Failed(_)))
    }

    /// The checks that did not run.
    pub fn skipped(&self) -> Vec<Check> {
        self.with_outcome(|o| matches!(o, Outcome::Skipped(_)))
    }

    fn with_outcome(&self, matches: fn(&Outcome) -> bool) -> Vec<Check> {
        self.checks
            .iter()
            .filter(|c| matches(&c.outcome))
            .map(|c| c.check)
            .collect()
    }

    pub fn outcome(&self, check: Check) -> Option<&Outcome> {
        self.checks
            .iter()
            .find(|c| c.check == check)
            .map(|c| &c.outcome)
    }

    pub fn failure(&self, check: Check) -> Option<&Failure> {
        match self.outcome(check)? {
            Outcome::Failed(failure) => Some(failure),
            Outcome::Passed | Outcome::Skipped(_) => None,
        }
    }

    /// Panics with the report if a check failed, or if a check other than those in
    /// `unsupported` was skipped. Lists only the checks the upstream cannot support, so that a
    /// connector's test requires every other check, including checks added to the suite later.
    #[track_caller]
    pub fn assert_passed_except(&self, unsupported: &[Check]) {
        assert!(self.passed(), "{self}");
        let skipped: Vec<&str> = self
            .skipped()
            .into_iter()
            .filter(|c| !unsupported.contains(c))
            .map(Check::name)
            .collect();
        assert!(
            skipped.is_empty(),
            "required checks skipped: {}\n{self}",
            skipped.join(", ")
        );
    }

    fn push(&mut self, check: Check, outcome: Outcome, note: Option<String>) {
        self.checks.push(CheckReport {
            check,
            outcome,
            note,
        });
    }

    /// Skips every check that has not run yet.
    fn skip_rest(&mut self, reason: &str) {
        let done: BTreeSet<Check> = self.checks.iter().map(|c| c.check).collect();
        for later in Check::ALL.into_iter().filter(|c| !done.contains(c)) {
            self.push(later, Outcome::Skipped(reason.into()), None);
        }
    }
}

impl fmt::Display for Report {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let count = |p: fn(&Outcome) -> bool| self.checks.iter().filter(|c| p(&c.outcome)).count();
        writeln!(
            f,
            "conformance (seed {:#x}): {} passed, {} failed, {} skipped",
            self.seed,
            count(|o| matches!(o, Outcome::Passed)),
            count(|o| matches!(o, Outcome::Failed(_))),
            count(|o| matches!(o, Outcome::Skipped(_))),
        )?;
        for check in &self.checks {
            let name = check.check.name();
            match &check.outcome {
                Outcome::Passed => write!(f, "  pass {name}")?,
                Outcome::Failed(failure) => write!(f, "  FAIL {name}: {}", failure.message)?,
                Outcome::Skipped(reason) => write!(f, "  skip {name}: {reason}")?,
            }
            match &check.note {
                Some(note) => writeln!(f, " ({note})")?,
                None => writeln!(f)?,
            }
        }
        Ok(())
    }
}

/// Runs every check with default [`Options`].
pub async fn run_all(
    connector: &dyn SourceConnector,
    connection: &Config,
    source: &Config,
    upstream: &mut dyn Upstream,
) -> Report {
    run(connector, connection, source, upstream, &Options::default()).await
}

/// Runs every check.
///
/// `connection` and `source` hold options as a user writes them. The suite resolves them with
/// [`resolve_config`], so defaults apply.
pub async fn run(
    connector: &dyn SourceConnector,
    connection: &Config,
    source: &Config,
    upstream: &mut dyn Upstream,
    options: &Options,
) -> Report {
    let mut report = Report {
        seed: options.seed,
        checks: vec![],
    };
    let resolved = resolve_config(connector, OptionScope::Connection, connection)
        .and_then(|c| Ok((c, resolve_config(connector, OptionScope::Source, source)?)));
    let (connection, source) = match &resolved {
        Ok((connection, source)) => (connection, source),
        Err(message) => {
            let failure = Failure::new(format!("invalid options: {message}"));
            report.push(Check::Discovery, Outcome::Failed(failure), None);
            report.skip_rest("discovery failed");
            return report;
        }
    };
    let tables = match discover(connector, connection, source, options).await {
        Ok(tables) => {
            report.push(Check::Discovery, Outcome::Passed, None);
            tables
        }
        Err(failure) => {
            report.push(Check::Discovery, Outcome::Failed(failure), None);
            report.skip_rest("discovery failed");
            return report;
        }
    };
    let history =
        match run_workload(connector, connection, source, upstream, &tables, options).await {
            Ok(history) => {
                let note = format!(
                    "{} tables, snapshot frontier {}, {} transactions after it",
                    tables.len(),
                    history.pin,
                    history.states.len() - 1
                );
                report.push(Check::Workload, Outcome::Passed, Some(note));
                history
            }
            Err(failure) => {
                report.push(Check::Workload, Outcome::Failed(failure), None);
                report.skip_rest("the workload failed");
                return report;
            }
        };
    let suite = Suite {
        connector,
        connection,
        source,
        options,
        tables,
        history,
    };
    suite.check(&mut report, upstream).await;
    report
}

async fn discover(
    connector: &dyn SourceConnector,
    connection: &Config,
    source: &Config,
    options: &Options,
) -> Result<Vec<ReaderTable>, Failure> {
    let info = connector.info();
    info.validate()
        .map_err(|e| Failure::new(format!("invalid connector info: {e}")))?;
    let table_options = resolve_config(connector, OptionScope::Table, &Config::new())
        .map_err(|e| Failure::new(format!("invalid table options: {e}")))?;
    let discovery = connector
        .discover(&PermissiveContext, connection, source)
        .await
        .map_err(|e| Failure::new(format!("discover failed: {e:#}")))?;
    validate::discovery(&discovery).map_err(|v| Failure {
        message: v.to_string(),
        rule: Some(v.rule),
        ..Default::default()
    })?;
    let tables: Vec<ReaderTable> = discovery
        .tables
        .into_iter()
        .filter(|t| {
            options
                .tables
                .as_ref()
                .is_none_or(|wanted| wanted.contains(&t.reference))
        })
        .enumerate()
        .map(|(i, desc)| ReaderTable {
            id: TableId(u32::try_from(i).expect("fewer than 2^32 tables")),
            ingested: desc.columns.iter().map(|c| c.name.clone()).collect(),
            desc,
            options: table_options.clone(),
        })
        .collect();
    if tables.is_empty() {
        return Err(Failure::new(
            "discovery found no tables to check. The suite checks the tables the upstream has \
             when it starts, so create them before calling it",
        ));
    }
    Ok(tables)
}

/// The ground truth: the snapshot frontier, and every table's sorted contents at it (`states[0]`)
/// and after each later transaction.
struct History {
    pin: Offset,
    states: Vec<Vec<Vec<OrderedValues>>>,
}

async fn read_all(
    upstream: &mut dyn Upstream,
    descs: &[TableDesc],
) -> Result<Vec<Vec<OrderedValues>>, Failure> {
    let mut all = Vec::with_capacity(descs.len());
    for desc in descs {
        let rows = upstream
            .read_table(desc)
            .await
            .map_err(|e| Failure::new(format!("reading {} failed: {e}", desc.reference)))?;
        let mut rows: Vec<OrderedValues> = rows.into_iter().map(|r| OrderedValues(r.0)).collect();
        rows.sort();
        all.push(rows);
    }
    Ok(all)
}

async fn run_workload(
    connector: &dyn SourceConnector,
    connection: &Config,
    source: &Config,
    upstream: &mut dyn Upstream,
    tables: &[ReaderTable],
    options: &Options,
) -> Result<History, Failure> {
    let descs: Vec<TableDesc> = tables.iter().map(|t| t.desc.clone()).collect();
    let workload = Workload::new(&descs, options.key_space, options.max_mutations);
    let mut rng = Rng::new(options.seed);
    let mut truth = read_all(upstream, &descs).await?;
    for _ in 0..options.initial_transactions {
        truth = transact(upstream, &workload, &descs, &mut rng, truth).await?;
    }
    let pin = connector
        .upstream_frontier(&PermissiveContext, connection, source)
        .await
        .map_err(|e| Failure::new(format!("upstream_frontier failed: {e:#}")))?;
    let mut states = vec![truth.clone()];
    for _ in 0..options.transactions {
        truth = transact(upstream, &workload, &descs, &mut rng, truth).await?;
        states.push(truth.clone());
    }
    Ok(History { pin, states })
}

/// Applies one random transaction to tables whose contents are `truth`, and reads them back,
/// checking the read against what the transaction wrote.
async fn transact(
    upstream: &mut dyn Upstream,
    workload: &Workload,
    descs: &[TableDesc],
    rng: &mut Rng,
    truth: Vec<Vec<OrderedValues>>,
) -> Result<Vec<Vec<OrderedValues>>, Failure> {
    if workload.is_empty() {
        return Ok(truth);
    }
    let txn = workload.transaction(rng, &workload::models(descs, &truth));
    upstream
        .apply(&txn)
        .await
        .map_err(|e| Failure::new(format!("the upstream rejected {txn:?}: {e}")))?;
    let read = read_all(upstream, descs).await?;
    check_read_back(descs, truth, &txn, &read)?;
    Ok(read)
}

/// Checks that `read` holds the contents `truth` had after `txn`, so that
/// [`Upstream::read_table`] cannot hide a value the upstream stores wrongly. Numerics and JSON
/// compare by value, since upstreams may normalize their text.
fn check_read_back(
    descs: &[TableDesc],
    truth: Vec<Vec<OrderedValues>>,
    txn: &[Mutation],
    read: &[Vec<OrderedValues>],
) -> Result<(), Failure> {
    let row = |values: &[Value]| values.iter().map(normalize).collect::<Vec<_>>();
    let rows = |tables: &[Vec<OrderedValues>]| -> Vec<Vec<OrderedValues>> {
        tables
            .iter()
            .map(|rows| {
                let mut rows: Vec<OrderedValues> =
                    rows.iter().map(|r| OrderedValues(row(&r.0))).collect();
                rows.sort();
                rows
            })
            .collect()
    };
    let txn: Vec<Mutation> = txn
        .iter()
        .map(|mutation| Mutation {
            table: mutation.table.clone(),
            kind: match &mutation.kind {
                ChangeKind::Upsert(r) => ChangeKind::Upsert(Row(row(&r.0))),
                ChangeKind::Delete(k) => ChangeKind::Delete(Key(row(&k.0))),
                ChangeKind::Insert(r) => ChangeKind::Insert(Row(row(&r.0))),
                ChangeKind::Retract(r) => ChangeKind::Retract(Row(row(&r.0))),
            },
        })
        .collect();
    let mut expected = workload::models(descs, &rows(&truth));
    workload::apply(&mut expected, &txn);
    let read = rows(read);
    for (i, desc) in descs.iter().enumerate() {
        let (wrote, got) = (expected[&desc.reference].sorted(), &read[i]);
        if wrote == *got {
            continue;
        }
        let column_values = |rows: &[OrderedValues], j: usize| {
            let mut values: Vec<OrderedValues> = rows
                .iter()
                .map(|r| OrderedValues(vec![r.0[j].clone()]))
                .collect();
            values.sort();
            values
        };
        let column = (0..desc.columns.len())
            .find(|&j| column_values(&wrote, j) != column_values(got, j))
            .map_or(String::new(), |j| {
                format!(" in column {}", desc.columns[j].name)
            });
        let diff = diff_rows(&wrote, got).unwrap_or_default();
        return Err(Failure {
            table: Some(desc.reference.clone()),
            ..Failure::new(format!(
                "table {}: reading back what the workload wrote differs{column}: {diff}",
                desc.reference
            ))
        });
    }
    Ok(())
}

/// Rewrites the numerics and JSON the workload writes into one form per value.
fn normalize(value: &Value) -> Value {
    match value {
        Value::Numeric(text) => Value::Numeric(normalize_numeric(text)),
        Value::Jsonb(text) => Value::Jsonb(text.chars().filter(|c| !c.is_whitespace()).collect()),
        Value::Array(values) => Value::Array(values.iter().map(normalize).collect()),
        value => value.clone(),
    }
}

/// Drops leading and trailing zeros and a negative sign on zero from plain decimal text, which is
/// all the workload writes.
fn normalize_numeric(text: &str) -> String {
    let (negative, digits) = match text.strip_prefix('-') {
        Some(digits) => (true, digits),
        None => (false, text),
    };
    if !digits.chars().all(|c| c.is_ascii_digit() || c == '.') {
        return text.to_string();
    }
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let whole = whole.trim_start_matches('0');
    let fraction = fraction.trim_end_matches('0');
    let whole = if whole.is_empty() { "0" } else { whole };
    let mut normalized = whole.to_string();
    if !fraction.is_empty() {
        normalized.push('.');
        normalized.push_str(fraction);
    }
    if negative && normalized != "0" {
        normalized.insert(0, '-');
    }
    normalized
}

struct Suite<'a> {
    connector: &'a dyn SourceConnector,
    connection: &'a Config,
    source: &'a Config,
    options: &'a Options,
    tables: Vec<ReaderTable>,
    history: History,
}

/// Where [`Check::Resume`] stops the first reader.
#[derive(Clone, Copy, Debug)]
enum RestartPoint {
    Frontier(Offset),
    Calls(u64),
}

impl fmt::Display for RestartPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RestartPoint::Frontier(frontier) => write!(f, "frontier {frontier}"),
            RestartPoint::Calls(calls) => write!(f, "writer call {calls}"),
        }
    }
}

impl<'a> Suite<'a> {
    fn driver(&self, faults: Option<FaultPlan>) -> Driver<'a> {
        let mut driver = Driver::new(
            self.connector,
            self.connection.clone(),
            self.source.clone(),
            DriverOptions {
                timeout: self.options.timeout,
                transient_faults: faults,
                ..Default::default()
            },
        );
        for table in &self.tables {
            driver
                .add_table(table.clone(), self.history.pin)
                .expect("discovery passed the same checks");
        }
        driver
    }

    fn reference(&self, table: TableId) -> TableRef {
        self.tables
            .iter()
            .find(|t| t.id == table)
            .map(|t| t.desc.reference.clone())
            .expect("suite table")
    }

    fn run_failure(&self, error: &RunError) -> Failure {
        match error {
            RunError::ContractViolation(violation) => Failure {
                message: violation.to_string(),
                table: violation.table.map(|t| self.reference(t)),
                offset: violation.offset,
                rule: Some(violation.rule),
            },
            RunError::Definite(error) => Failure {
                table: match error.scope() {
                    ErrorScope::Table(table) => Some(self.reference(table)),
                    ErrorScope::Source => None,
                },
                ..Failure::new(error.to_string())
            },
            RunError::Internal(_) => Failure::new(error.to_string()),
            RunError::Timeout { frontier, .. } => Failure {
                offset: Some(*frontier),
                ..Failure::new(error.to_string())
            },
            RunError::RetriesExhausted(_) => Failure::new(error.to_string()),
        }
    }

    /// Runs `driver` until `until`, failing a run whose stream closed the source.
    async fn run(&self, driver: &mut Driver<'_>, until: Until) -> Result<RunReport, Failure> {
        let run = driver.run(until).await.map_err(|e| self.run_failure(&e))?;
        match closed_failure(&run) {
            Some(failure) => Err(failure),
            None => Ok(run),
        }
    }

    /// Probes the upstream frontier as Materialize does for a source without tables.
    async fn probe_without_tables(&self) -> Result<(), Failure> {
        let request = OpenRequest {
            context: Arc::new(PermissiveContext),
            connection: self.connection.clone(),
            source: self.source.clone(),
            tables: vec![],
        };
        let reader =
            self.connector.open(request).await.map_err(|e| {
                Failure::new(format!("opening a reader without tables failed: {e:#}"))
            })?;
        reader.upstream_frontier().await.map_err(|e| {
            Failure::new(format!(
                "upstream_frontier of a reader without tables failed: {e:#}"
            ))
        })?;
        Ok(())
    }

    async fn check(&self, report: &mut Report, upstream: &mut dyn Upstream) {
        let mut baseline = self.driver(None);
        let result = self.run(&mut baseline, Until::UpstreamFrontier).await;
        report.push(
            Check::Snapshot,
            self.check_snapshot(&baseline, &result),
            None,
        );
        let upper = match &result {
            Ok(RunReport {
                target: Some(upper),
                ..
            }) => *upper,
            Ok(_) => unreachable!("an UpstreamFrontier run resolves its target"),
            Err(failure) => {
                for check in [
                    Check::SnapshotAndStream,
                    Check::UpstreamFrontier,
                    Check::Atomicity,
                ] {
                    report.push(check, Outcome::Failed(failure.clone()), None);
                }
                report.skip_rest("they compare against the first run, which failed");
                return;
            }
        };
        report.push(
            Check::SnapshotAndStream,
            self.check_contents(&baseline, upper),
            None,
        );
        let (outcome, note) = match self.probe_without_tables().await {
            Ok(()) => (
                Outcome::Passed,
                Some(format!("reached upstream frontier {upper}")),
            ),
            Err(failure) => (Outcome::Failed(failure), None),
        };
        report.push(Check::UpstreamFrontier, outcome, note);
        report.push(
            Check::Atomicity,
            self.check_atomicity(&baseline, upper),
            None,
        );

        let mut second = self.driver(None);
        let outcome = match self.run(&mut second, Until::Frontier(upper)).await {
            Ok(_) => self.compare(&baseline, &second, upper, "a second reader"),
            Err(failure) => Outcome::Failed(failure.context("a second reader")),
        };
        report.push(Check::Determinism, outcome, None);

        let points = self.restart_points(&baseline, upper);
        let mut outcome = Outcome::Passed;
        for point in &points {
            outcome = self.check_restart(&baseline, upper, *point).await;
            if !matches!(outcome, Outcome::Passed) {
                break;
            }
        }
        report.push(
            Check::Resume,
            outcome,
            Some(format!("{} restart points", points.len())),
        );

        let mut faulty = self.driver(Some(FaultPlan::new(self.options.seed, 3, 8)));
        let (outcome, note) = match self.run(&mut faulty, Until::Frontier(upper)).await {
            Ok(run) => (
                self.compare(&baseline, &faulty, upper, "with injected faults"),
                Some(format!(
                    "{} transient errors retried",
                    run.transient_errors.len()
                )),
            ),
            Err(failure) => (
                Outcome::Failed(failure.context("with injected faults")),
                None,
            ),
        };
        report.push(Check::TransientErrors, outcome, note);

        self.check_changes(report, upstream, baseline, upper).await;
    }

    fn check_snapshot(&self, driver: &Driver<'_>, result: &Result<RunReport, Failure>) -> Outcome {
        let pin = self.history.pin;
        for (i, table) in self.tables.iter().enumerate() {
            let Some(contents) = driver.state_at(table.id, pin) else {
                return Outcome::Failed(match result {
                    Err(failure) => failure.clone(),
                    Ok(_) => Failure {
                        table: Some(table.desc.reference.clone()),
                        ..Failure::new(format!(
                            "table {}: the snapshot never committed",
                            table.desc.reference
                        ))
                    },
                });
            };
            if let Some(diff) = diff_rows(&self.history.states[0][i], &contents.sorted()) {
                return Outcome::Failed(Failure {
                    table: Some(table.desc.reference.clone()),
                    ..Failure::new(format!(
                        "table {}: snapshot at frontier {pin} differs from the upstream: {diff}",
                        table.desc.reference
                    ))
                });
            }
        }
        Outcome::Passed
    }

    fn check_contents(&self, driver: &Driver<'_>, upper: Offset) -> Outcome {
        let last = self.history.states.last().expect("states[0] exists");
        for (i, table) in self.tables.iter().enumerate() {
            let contents = driver
                .state_at(table.id, upper)
                .expect("frontier reached upper");
            let Some(diff) = diff_rows(&last[i], &contents.sorted()) else {
                continue;
            };
            let offset = self.first_divergence(driver, i, upper);
            let at = offset.map_or(String::new(), |o| format!(", first wrong at offset {o}"));
            return Outcome::Failed(Failure {
                table: Some(table.desc.reference.clone()),
                offset,
                ..Failure::new(format!(
                    "table {}: contents at frontier {upper} differ from the upstream{at}: {diff}",
                    table.desc.reference
                ))
            });
        }
        Outcome::Passed
    }

    /// The first offset after which table `index` holds a state the upstream never had.
    fn first_divergence(&self, driver: &Driver<'_>, index: usize, upper: Offset) -> Option<Offset> {
        let table = &self.tables[index];
        let pin = self.history.pin;
        let mut contents = driver.state_at(table.id, pin)?;
        let states: Vec<&Vec<OrderedValues>> =
            self.history.states.iter().map(|s| &s[index]).collect();
        let mut j = 0;
        for (offset, effect) in driver.log(table.id).range(pin.max(Offset(1))..upper) {
            let _ = contents.apply(effect);
            let sorted = contents.sorted();
            match (j..states.len()).find(|&k| *states[k] == sorted) {
                Some(k) => j = k,
                None => return Some(*offset),
            }
        }
        None
    }

    fn check_atomicity(&self, driver: &Driver<'_>, upper: Offset) -> Outcome {
        let pin = self.history.pin;
        let logs: Vec<BTreeMap<Offset, Effect>> =
            self.tables.iter().map(|t| driver.log(t.id)).collect();
        let mut contents: Vec<Contents> = self
            .tables
            .iter()
            .map(|t| driver.state_at(t.id, pin).expect("frontier reached upper"))
            .collect();
        let offsets: BTreeSet<Offset> = logs
            .iter()
            .flat_map(|log| log.range(pin.max(Offset(1))..upper).map(|(o, _)| *o))
            .collect();
        let states = &self.history.states;
        let mut j = 0;
        for offset in offsets {
            for (i, log) in logs.iter().enumerate() {
                if let Some(effect) = log.get(&offset) {
                    let _ = contents[i].apply(effect);
                }
            }
            let now: Vec<Vec<OrderedValues>> = contents.iter().map(Contents::sorted).collect();
            if let Some(k) = (j..states.len()).find(|&k| states[k] == now) {
                j = k;
                continue;
            }
            let next = (j + 1).min(states.len() - 1);
            let index = (0..now.len())
                .find(|&i| now[i] != states[next][i])
                .unwrap_or(0);
            let table = self.tables[index].desc.reference.clone();
            return Outcome::Failed(Failure {
                table: Some(table.clone()),
                offset: Some(offset),
                ..Failure::new(format!(
                    "frontier {} exposes a state no transaction boundary had (after transaction \
                     {j} of {}); table {table} is the first that does not match the next one",
                    offset.0 + 1,
                    states.len() - 1
                ))
            });
        }
        Outcome::Passed
    }

    fn restart_points(&self, baseline: &Driver<'_>, upper: Offset) -> Vec<RestartPoint> {
        let calls = baseline
            .trace()
            .iter()
            .filter(|e| {
                !matches!(
                    e,
                    Event::Open { .. } | Event::Error(_) | Event::TableError(..)
                )
            })
            .count();
        let calls = u64::try_from(calls).expect("usize fits u64");
        let mut by_calls: Vec<u64> = vec![1, calls / 3, 2 * calls / 3];
        by_calls.retain(|&k| k >= 1 && k < calls);
        by_calls.dedup();
        let frontiers: Vec<Offset> = baseline
            .frontiers()
            .into_iter()
            .filter(|f| f.0 > 0 && *f < upper)
            .collect();
        let budget = self
            .options
            .max_resume_points
            .saturating_sub(by_calls.len());
        sample(&frontiers, budget)
            .into_iter()
            .map(RestartPoint::Frontier)
            .chain(by_calls.into_iter().map(RestartPoint::Calls))
            .collect()
    }

    async fn check_restart(
        &self,
        baseline: &Driver<'_>,
        upper: Offset,
        point: RestartPoint,
    ) -> Outcome {
        let context = format!("restarted at {point}");
        let mut driver = self.driver(None);
        let until = match point {
            RestartPoint::Frontier(frontier) => Until::Frontier(frontier),
            RestartPoint::Calls(calls) => Until::WriterCalls(calls),
        };
        for until in [until, Until::Frontier(upper)] {
            if let Err(failure) = self.run(&mut driver, until).await {
                return Outcome::Failed(failure.context(&context));
            }
        }
        self.compare(baseline, &driver, upper, &context)
    }

    /// Compares what two drivers committed below `upper`, naming the first differing offset.
    fn compare(
        &self,
        expected: &Driver<'_>,
        actual: &Driver<'_>,
        upper: Offset,
        what: &str,
    ) -> Outcome {
        let mut first: Option<Failure> = None;
        for table in &self.tables {
            let (x, y) = (expected.log(table.id), actual.log(table.id));
            let offsets: BTreeSet<Offset> = x
                .keys()
                .chain(y.keys())
                .copied()
                .filter(|o| *o < upper)
                .collect();
            let Some(offset) = offsets.into_iter().find(|o| x.get(o) != y.get(o)) else {
                continue;
            };
            if first.as_ref().is_some_and(|f| f.offset <= Some(offset)) {
                continue;
            }
            first = Some(Failure {
                table: Some(table.desc.reference.clone()),
                offset: Some(offset),
                ..Failure::new(format!(
                    "{what}: table {}, offset {offset}: {}",
                    table.desc.reference,
                    describe(x.get(&offset), y.get(&offset))
                ))
            });
        }
        first.map_or(Outcome::Passed, Outcome::Failed)
    }
}

/// The failure of a run whose stream returned [`StreamEnd::UpstreamClosed`]. The upstream keeps
/// accepting the suite's writes, so it has not closed, and Materialize would have closed the
/// source for good.
///
/// [`StreamEnd::UpstreamClosed`]: crate::StreamEnd::UpstreamClosed
fn closed_failure(run: &RunReport) -> Option<Failure> {
    run.closed.then(|| Failure {
        offset: Some(run.frontier),
        ..Failure::new(format!(
            "stream returned Ok(StreamEnd::UpstreamClosed) at frontier {}, which closes the source \
             for good, but the upstream still accepts writes. Return Ok only when the upstream can \
             never change again, and an error for every other end",
            run.frontier
        ))
    })
}

/// Up to `n` items of `items`, evenly spaced and including both ends.
fn sample<T: Copy>(items: &[T], n: usize) -> Vec<T> {
    if items.len() <= n {
        return items.to_vec();
    }
    match n {
        0 => vec![],
        1 => vec![items[0]],
        _ => (0..n)
            .map(|i| items[i * (items.len() - 1) / (n - 1)])
            .collect(),
    }
}

/// Describes the first difference between two sorted multisets of rows.
fn diff_rows(expected: &[OrderedValues], actual: &[OrderedValues]) -> Option<String> {
    let mut missing = vec![];
    let mut unexpected = vec![];
    let (mut i, mut j) = (0, 0);
    while i < expected.len() || j < actual.len() {
        match (expected.get(i), actual.get(j)) {
            (Some(x), Some(y)) if x == y => {
                i += 1;
                j += 1;
            }
            (Some(x), Some(y)) if x < y => {
                missing.push(x);
                i += 1;
            }
            (Some(x), None) => {
                missing.push(x);
                i += 1;
            }
            (_, Some(y)) => {
                unexpected.push(y);
                j += 1;
            }
            (None, None) => unreachable!("loop condition"),
        }
    }
    if missing.is_empty() && unexpected.is_empty() {
        return None;
    }
    let show = |rows: &[&OrderedValues]| {
        let shown: Vec<_> = rows.iter().take(3).map(|r| format!("{:?}", r.0)).collect();
        let more = rows.len().saturating_sub(3);
        let more = if more > 0 {
            format!(" and {more} more")
        } else {
            String::new()
        };
        format!("[{}]{more}", shown.join(", "))
    };
    Some(format!(
        "{} rows missing {}, {} rows unexpected {}",
        missing.len(),
        show(&missing),
        unexpected.len(),
        show(&unexpected)
    ))
}

/// Describes the first entry where two offsets' effects differ.
fn describe(expected: Option<&Effect>, actual: Option<&Effect>) -> String {
    let entries = |effect: Option<&Effect>| -> BTreeMap<OrderedValues, String> {
        match effect {
            None => BTreeMap::new(),
            Some(Effect::Upsert(rows)) => rows
                .iter()
                .map(|(key, row)| {
                    let what = match row {
                        Some(row) => format!("upsert {:?}", row.0),
                        None => "delete".into(),
                    };
                    (key.clone(), what)
                })
                .collect(),
            Some(Effect::Differential(counts)) => counts
                .iter()
                .map(|(row, count)| (row.clone(), format!("{count:+}")))
                .collect(),
        }
    };
    let (x, y) = (entries(expected), entries(actual));
    for key in x.keys().chain(y.keys()) {
        if x.get(key) != y.get(key) {
            let show = |s: Option<&String>| s.cloned().unwrap_or_else(|| "nothing".into());
            return format!(
                "for {:?} expected {}, got {}",
                key.0,
                show(x.get(key)),
                show(y.get(key))
            );
        }
    }
    "the changes differ".into()
}
