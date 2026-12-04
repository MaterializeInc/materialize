// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Checks that change the upstream beyond plain transactions: failing reads, tied transactions,
//! schema changes and dropped tables.
//!
//! Each needs an optional [`Upstream`] method and is skipped when the upstream does not support
//! it. They run in [`Check`] order after the other checks. All but [`Check::UpstreamFaults`]
//! continue the first reader, the way a running source sees these changes, so a failure in one of
//! them skips the rest.

use std::collections::{BTreeMap, BTreeSet};

use crate::catalog::{ChangeShape, Column, TableDesc, TableRef};
use crate::error::ErrorScope;
use crate::offset::Offset;
use crate::order::OrderedValues;
use crate::testkit::conformance::{
    Check, Failure, Outcome, Report, RestartPoint, Suite, closed_failure, desc, diff_rows,
    read_all, sample, transact,
};
use crate::testkit::driver::{Driver, RunError, Until};
use crate::testkit::rng::Rng;
use crate::testkit::workload::Workload;
use crate::testkit::{Upstream, UpstreamError};
use crate::types::{DataType, Row};

/// Random transactions each check writes after changing the upstream.
const TRANSACTIONS: usize = 4;

/// Upstream reads [`Check::UpstreamFaults`] fails.
const FAILED_READS: usize = 3;

/// Restart points [`Check::AddColumn`] tries after the new column.
const RESTARTS: usize = 2;

/// An outcome and what a passing check covered.
type Checked = (Outcome, Option<String>);

impl<'a> Suite<'a> {
    pub(super) async fn check_changes(
        &self,
        report: &mut Report,
        upstream: &mut dyn Upstream,
        baseline: Driver<'a>,
        upper: Offset,
    ) {
        let mut live = Live {
            suite: self,
            upstream,
            baseline,
            descs: self.tables.iter().map(|t| Some(desc(t))).collect(),
            truth: self
                .history
                .states
                .last()
                .expect("states[0] exists")
                .clone(),
            upper,
            rng: Rng::new(self.options.seed.wrapping_add(1)),
        };
        let mut skip = report
            .checks
            .iter()
            .any(|c| matches!(c.outcome, Outcome::Failed(_)))
            .then(|| "an earlier check failed, and this one builds on its results".to_string());
        for check in [
            Check::UpstreamFaults,
            Check::Ties,
            Check::AddColumn,
            Check::DropColumn,
            Check::DropTable,
        ] {
            if let Some(reason) = &skip {
                report.push(check, Outcome::Skipped(reason.clone()), None);
                continue;
            }
            let result = match check {
                Check::UpstreamFaults => live.upstream_faults().await,
                Check::Ties => live.ties().await,
                Check::AddColumn => live.add_column().await,
                Check::DropColumn => live.drop_column().await,
                Check::DropTable => live.drop_table().await,
                _ => unreachable!("not a check of the changing upstream"),
            };
            let (outcome, note) = result.unwrap_or_else(|failure| (Outcome::Failed(failure), None));
            if matches!(outcome, Outcome::Failed(_)) && check != Check::UpstreamFaults {
                skip = Some(format!("it builds on {}, which failed", check.name()));
            }
            report.push(check, outcome, note);
        }
    }
}

/// What the checks of the changing upstream share.
struct Live<'s, 'a> {
    suite: &'s Suite<'a>,
    upstream: &'s mut dyn Upstream,
    /// The first reader, continued by each check.
    baseline: Driver<'a>,
    /// How the upstream describes each suite table now, or `None` once the table should have a
    /// definite error.
    descs: Vec<Option<TableDesc>>,
    /// Each table's contents in its ingested columns, as of `upper`.
    truth: Vec<Vec<OrderedValues>>,
    /// The frontier the first reader last caught up to.
    upper: Offset,
    rng: Rng,
}

fn unsupported(what: &str, error: UpstreamError) -> Checked {
    let outcome = match error {
        UpstreamError::Unsupported => Outcome::Skipped(format!("upstream does not support {what}")),
        UpstreamError::Failed(message) => Outcome::Failed(Failure::new(format!(
            "the upstream failed at {what}: {message}"
        ))),
    };
    (outcome, None)
}

impl Live<'_, '_> {
    /// The tables still expected to work.
    fn live(&self) -> Vec<usize> {
        (0..self.descs.len())
            .filter(|&i| self.descs[i].is_some())
            .collect()
    }

    fn workload(&self, tables: &[usize]) -> (Vec<TableDesc>, Workload) {
        let descs: Vec<TableDesc> = tables
            .iter()
            .filter_map(|&i| self.descs[i].clone())
            .collect();
        let options = self.suite.options;
        let workload = Workload::new(&descs, options.key_space, options.max_mutations);
        (descs, workload)
    }

    /// Whether the workload can write rows to table `i`.
    fn writable(&self, i: usize) -> bool {
        !self.workload(&[i]).1.is_empty()
    }

    /// The current rows of `descs`, in their columns, by table.
    async fn current(
        &mut self,
        descs: &[TableDesc],
    ) -> Result<BTreeMap<TableRef, Vec<Row>>, Failure> {
        let rows = read_all(&mut *self.upstream, descs).await?;
        Ok(rows
            .into_iter()
            .enumerate()
            .map(|(j, rows)| {
                let rows = rows.into_iter().map(|v| Row(v.0)).collect();
                (descs[j].reference.clone(), rows)
            })
            .collect())
    }

    /// Applies `count` random transactions to `tables`.
    async fn write(&mut self, tables: &[usize], count: usize) -> Result<(), Failure> {
        let (descs, workload) = self.workload(tables);
        let mut truth = read_all(&mut *self.upstream, &descs).await?;
        for _ in 0..count {
            truth = transact(&mut *self.upstream, &workload, &descs, &mut self.rng, truth).await?;
        }
        Ok(())
    }

    /// Writes one row to table `i`, which [`Live::writable`] accepted.
    async fn write_row(&mut self, i: usize) -> Result<(), Failure> {
        let (descs, workload) = self.workload(&[i]);
        let current = self.current(&descs).await?;
        let txn = workload.row_write(&mut self.rng, &current);
        self.upstream
            .apply(&txn)
            .await
            .map_err(|e| Failure::new(format!("the upstream rejected {txn:?}: {e}")))
    }

    /// Reads the contents of the live tables in their ingested columns.
    async fn read_truth(&mut self) -> Result<(), Failure> {
        for i in self.live() {
            let ingested = desc(&self.suite.tables[i]);
            let rows = read_all(&mut *self.upstream, std::slice::from_ref(&ingested)).await?;
            self.truth[i] = rows.into_iter().next().expect("one table");
        }
        Ok(())
    }

    /// Runs the first reader to the upstream frontier, past definite errors for single tables.
    async fn catch_up(&mut self) -> Result<(), Failure> {
        // Each table fails at most once, so this bounds the runs unless the connector reports
        // errors for tables the reader does not have.
        for _ in 0..=self.descs.len() {
            match self.baseline.run(Until::UpstreamFrontier).await {
                Ok(run) if run.closed => return Err(closed_failure(&run).expect("closed")),
                Ok(run) => {
                    self.upper = run.target.unwrap_or_else(|| self.baseline.frontier());
                    return Ok(());
                }
                Err(RunError::Definite(error)) if matches!(error.scope(), ErrorScope::Table(_)) => {
                }
                Err(RunError::Definite(error)) => {
                    return Err(Failure::new(format!(
                        "a definite error for the whole source stopped every table: {error}"
                    )));
                }
                Err(error) => return Err(self.suite.run_failure(&error)),
            }
        }
        Err(Failure::new(
            "the connector kept reporting definite errors for tables it does not read",
        ))
    }

    /// Compares the live tables with the upstream at `upper`.
    fn compare_truth(&self) -> Outcome {
        for i in self.live() {
            let table = &self.suite.tables[i];
            if let Some(error) = self.baseline.error(table.id) {
                return Outcome::Failed(Failure {
                    table: Some(table.reference.clone()),
                    ..Failure::new(format!(
                        "table {} has an unexpected definite error: {error}",
                        table.reference
                    ))
                });
            }
            let Some(contents) = self.baseline.state_at(table.id, self.upper) else {
                return Outcome::Failed(Failure {
                    table: Some(table.reference.clone()),
                    ..Failure::new(format!(
                        "table {} did not reach frontier {}",
                        table.reference, self.upper
                    ))
                });
            };
            if let Some(diff) = diff_rows(&self.truth[i], &contents.sorted()) {
                return Outcome::Failed(Failure {
                    table: Some(table.reference.clone()),
                    ..Failure::new(format!(
                        "table {}: contents at frontier {} differ from the upstream: {diff}",
                        table.reference, self.upper
                    ))
                });
            }
        }
        Outcome::Passed
    }

    /// Checks that table `i`, and only it, has a definite error, and kept the contents it had when
    /// the upstream changed, `before`.
    fn expect_table_error(&self, i: usize, what: &str, before: &[OrderedValues]) -> Outcome {
        let table = &self.suite.tables[i];
        let failure = |message: String| {
            Outcome::Failed(Failure {
                table: Some(table.reference.clone()),
                ..Failure::new(message)
            })
        };
        match self.baseline.error(table.id) {
            None => {
                return failure(format!(
                    "{what} made no definite error for table {}",
                    table.reference
                ));
            }
            Some(error) if error.scope() != ErrorScope::Table(table.id) => {
                return failure(format!(
                    "{what} made a definite error for the whole source, not for table {}: {error}",
                    table.reference
                ));
            }
            Some(_) => {}
        }
        let mut contents: Vec<OrderedValues> = self
            .baseline
            .contents(table.id)
            .into_iter()
            .map(|r| OrderedValues(r.0))
            .collect();
        contents.sort();
        if let Some(diff) = diff_rows(before, &contents) {
            return failure(format!(
                "table {} lost or gained rows before its error: {diff}",
                table.reference
            ));
        }
        self.compare_truth()
    }

    async fn upstream_faults(&mut self) -> Result<Checked, Failure> {
        if let Err(error) = self.upstream.fail_reads(FAILED_READS).await {
            return Ok(unsupported("failing reads", error));
        }
        let mut driver = self.suite.driver(None);
        let result = driver.run(Until::Frontier(self.upper)).await;
        if let Err(error) = self.upstream.fail_reads(0).await {
            return Err(Failure::new(format!(
                "the upstream failed to stop failing reads: {error}"
            )));
        }
        let context = "with failing upstream reads";
        Ok(match result {
            Err(RunError::Definite(error)) => {
                let failure = Failure::new(format!(
                    "a failing upstream read surfaced as a definite error: {error}"
                ));
                (Outcome::Failed(failure), None)
            }
            Err(error) => (
                Outcome::Failed(self.suite.run_failure(&error).context(context)),
                None,
            ),
            Ok(run) if run.closed => (
                Outcome::Failed(closed_failure(&run).expect("closed").context(context)),
                None,
            ),
            Ok(run) => (
                self.suite
                    .compare(&self.baseline, &driver, self.upper, context),
                Some(format!(
                    "{} transient errors retried",
                    run.transient_errors.len()
                )),
            ),
        })
    }

    async fn ties(&mut self) -> Result<Checked, Failure> {
        let (descs, workload) = self.workload(&self.live());
        if workload.is_empty() {
            return Ok((
                Outcome::Skipped("the workload can write to no table".into()),
                None,
            ));
        }
        let current = self.current(&descs).await?;
        let group = workload.tie(&mut self.rng, &current);
        if let Err(error) = self.upstream.apply_tied(&group).await {
            return Ok(unsupported("tied transactions", error));
        }
        let before = self.upper;
        self.read_truth().await?;
        self.catch_up().await?;
        let outcome = self.compare_truth();
        if !matches!(outcome, Outcome::Passed) {
            return Ok((outcome, None));
        }
        let mut second = self.suite.driver(None);
        let context = "a second reader";
        let outcome = match self
            .suite
            .run(&mut second, Until::Frontier(self.upper))
            .await
        {
            Ok(_) => self
                .suite
                .compare(&self.baseline, &second, self.upper, context),
            Err(failure) => Outcome::Failed(failure.context(context)),
        };
        let offsets: BTreeSet<Offset> = self
            .live()
            .into_iter()
            .flat_map(|i| {
                let log = self.baseline.log(self.suite.tables[i].id);
                log.range(before..self.upper)
                    .map(|(o, _)| *o)
                    .collect::<Vec<_>>()
            })
            .collect();
        let plural = if offsets.len() == 1 { "" } else { "s" };
        let note = format!(
            "{} transactions at {} offset{plural}",
            group.len(),
            offsets.len()
        );
        Ok((outcome, Some(note)))
    }

    async fn add_column(&mut self) -> Result<Checked, Failure> {
        let Some(i) = self.live().into_iter().find(|&i| self.writable(i)) else {
            return Ok((
                Outcome::Skipped("the workload can write to no table".into()),
                None,
            ));
        };
        let current = self.descs[i].clone().expect("live table");
        let mut name = "conformance_added".to_string();
        while current.columns.iter().any(|c| c.name == name) {
            name.push('_');
        }
        let column = Column {
            name,
            ty: DataType::Text,
            nullable: true,
        };
        if let Err(error) = self.upstream.add_column(&current.reference, &column).await {
            return Ok(unsupported("adding columns", error));
        }
        self.descs[i]
            .as_mut()
            .expect("live table")
            .columns
            .push(column.clone());
        let before = self.upper;
        self.write_row(i).await?;
        self.write(&self.live(), TRANSACTIONS).await?;
        self.read_truth().await?;
        self.catch_up().await?;
        let outcome = self.compare_truth();
        if !matches!(outcome, Outcome::Passed) {
            return Ok((outcome, None));
        }
        let frontiers: Vec<Offset> = self
            .baseline
            .frontiers()
            .into_iter()
            .filter(|f| *f > before && *f < self.upper)
            .collect();
        let points = sample(&frontiers, RESTARTS);
        for point in &points {
            let point = RestartPoint::Frontier(*point);
            let outcome = self
                .suite
                .check_restart(&self.baseline, self.upper, point)
                .await;
            if !matches!(outcome, Outcome::Passed) {
                return Ok((outcome, None));
            }
        }
        let note = format!(
            "added column {} to {}, {} restart points",
            column.name,
            current.reference,
            points.len()
        );
        Ok((Outcome::Passed, Some(note)))
    }

    async fn drop_column(&mut self) -> Result<Checked, Failure> {
        let target = self.live().into_iter().find_map(|i| {
            let table = &self.suite.tables[i];
            let key = match &table.shape {
                ChangeShape::Upsert { key } => key.clone(),
                ChangeShape::Differential { key } => key.clone().unwrap_or_default(),
            };
            let (_, column) = table
                .columns
                .iter()
                .enumerate()
                .find(|(j, _)| !key.contains(j))?;
            self.writable(i).then(|| (i, column.name.clone()))
        });
        let Some((i, name)) = target else {
            return Ok((
                Outcome::Skipped("no table has a non-key column the workload can write".into()),
                None,
            ));
        };
        let reference = self.suite.tables[i].reference.clone();
        if let Err(error) = self.upstream.drop_column(&reference, &name).await {
            return Ok(unsupported("dropping columns", error));
        }
        let desc = self.descs[i].as_mut().expect("live table");
        let names: Vec<String> = desc.columns.iter().map(|c| c.name.clone()).collect();
        desc.columns.retain(|c| c.name != name);
        let remap = |key: &[usize]| -> Vec<usize> {
            key.iter()
                .map(|&k| {
                    desc.columns
                        .iter()
                        .position(|c| c.name == names[k])
                        .expect("key columns stay")
                })
                .collect()
        };
        let shape = match &desc.shape {
            ChangeShape::Upsert { key } => ChangeShape::Upsert { key: remap(key) },
            ChangeShape::Differential { key } => ChangeShape::Differential {
                key: key.as_deref().map(remap),
            },
        };
        desc.shape = shape;
        let before = self.truth[i].clone();
        self.write_row(i).await?;
        self.descs[i] = None;
        self.write(&self.live(), TRANSACTIONS).await?;
        self.read_truth().await?;
        self.catch_up().await?;
        let what = format!("dropping column {name} of {reference}");
        let outcome = self.expect_table_error(i, &what, &before);
        Ok((
            outcome,
            Some(format!("dropped column {name} of {reference}")),
        ))
    }

    async fn drop_table(&mut self) -> Result<Checked, Failure> {
        let Some(i) = self.live().last().copied() else {
            return Ok((
                Outcome::Skipped("every table already has a definite error".into()),
                None,
            ));
        };
        let reference = self.suite.tables[i].reference.clone();
        if let Err(error) = self.upstream.drop_table(&reference).await {
            return Ok(unsupported("dropping tables", error));
        }
        let before = self.truth[i].clone();
        self.descs[i] = None;
        self.write(&self.live(), TRANSACTIONS).await?;
        self.read_truth().await?;
        self.catch_up().await?;
        let what = format!("dropping table {reference}");
        let outcome = self.expect_table_error(i, &what, &before);
        Ok((outcome, Some(format!("dropped {reference}"))))
    }
}
