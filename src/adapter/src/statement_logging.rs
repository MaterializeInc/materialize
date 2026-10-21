// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::BytesMut;
use mz_catalog::memory::objects::CatalogItem;
use mz_controller_types::ClusterId;
use mz_dyncfg::{ConfigSet, ConfigValHandle};
use mz_ore::cast::{CastFrom, CastInto};
use mz_ore::now::{EpochMillis, NowFn, epoch_to_uuid_v7, to_datetime};
use mz_ore::soft_panic_or_log;
use mz_repr::adt::array::ArrayDimension;
use mz_repr::adt::timestamp::TimestampLike;
use mz_repr::{Datum, Diff, GlobalId, Row, RowIterator, RowPacker, Timestamp};
use mz_sql::ast::display::AstDisplay;
use mz_sql::ast::{AstInfo, Statement};
use mz_sql::plan::Params;
use mz_sql::session::metadata::SessionMetadata;
use mz_sql::session::vars::SystemVars;
use mz_sql_parser::ast::{StatementKind, statement_kind_label_value};
use qcell::QCell;
use rand::distr::{Bernoulli, Distribution};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::catalog::CatalogState;
use crate::session::{LifecycleTimestamps, Session, TransactionId};
use crate::{AdapterError, CollectionIdBundle, ExecuteResponse};

#[derive(Clone, Debug)]
pub enum StatementLifecycleEvent {
    ExecutionBegan,
    OptimizationFinished,
    StorageDependenciesFinished,
    ComputeDependenciesFinished,
    ExecutionFinished,
}

impl StatementLifecycleEvent {
    pub fn as_str(&self) -> &str {
        match self {
            Self::ExecutionBegan => "execution-began",
            Self::OptimizationFinished => "optimization-finished",
            Self::StorageDependenciesFinished => "storage-dependencies-finished",
            Self::ComputeDependenciesFinished => "compute-dependencies-finished",
            Self::ExecutionFinished => "execution-finished",
        }
    }
}

/// Contains all the information necessary to generate the initial
/// entry in `mz_statement_execution_history`. We need to keep this
/// around in order to modify the entry later once the statement finishes executing.
#[derive(Clone, Debug)]
pub struct StatementBeganExecutionRecord {
    pub id: Uuid,
    pub prepared_statement_id: Uuid,
    pub sample_rate: f64,
    /// The number of executions dropped by throttling since the previously logged execution.
    pub throttled_count: u64,
    pub params: Vec<Option<String>>,
    pub began_at: EpochMillis,
    pub cluster_id: Option<ClusterId>,
    pub cluster_name: Option<String>,
    pub database_name: String,
    pub search_path: Vec<String>,
    pub application_name: String,
    pub transaction_isolation: String,
    pub execution_timestamp: Option<EpochMillis>,
    pub transaction_id: TransactionId,
    pub transient_index_id: Option<GlobalId>,
    pub mz_version: String,
    /// The kind of statement being executed, if known. Used to redact
    /// `error_message` for kinds that can carry secret material.
    pub kind: Option<StatementKind>,
}

#[derive(Clone, Copy, Debug)]
pub enum StatementExecutionStrategy {
    /// The statement was executed by spinning up a dataflow.
    Standard,
    /// The statement was executed by reading from an existing
    /// arrangement.
    FastPath,
    /// Experimental: The statement was executed by reading from an existing
    /// persist collection.
    PersistFastPath,
    /// The statement was determined to be constant by
    /// environmentd, and not sent to a cluster.
    Constant,
}

impl StatementExecutionStrategy {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::FastPath => "fast-path",
            Self::PersistFastPath => "persist-fast-path",
            Self::Constant => "constant",
        }
    }
}

#[derive(Clone, Debug)]
pub enum StatementEndedExecutionReason {
    Success {
        result_size: Option<u64>,
        rows_returned: Option<u64>,
        execution_strategy: Option<StatementExecutionStrategy>,
    },
    Canceled,
    Errored {
        error: String,
    },
    /// Should only be emitted by `impl Drop for ExecuteContextGuard`.
    /// Code paths that explicitly complete execution should use
    /// `retire_execute` with `Success`, `Canceled`, or `Errored`.
    Aborted,
}

#[derive(Clone, Debug)]
pub struct StatementEndedExecutionRecord {
    pub id: Uuid,
    pub reason: StatementEndedExecutionReason,
    pub ended_at: EpochMillis,
}

/// Contains all the information necessary to generate an entry in
/// `mz_prepared_statement_history`
#[derive(Clone, Debug)]
pub(crate) struct StatementPreparedRecord {
    pub id: Uuid,
    pub sql_hash: [u8; 32],
    pub name: String,
    pub session_id: Uuid,
    pub prepared_at: EpochMillis,
    pub kind: Option<StatementKind>,
}

#[derive(Clone, Debug)]
pub(crate) struct SessionHistoryEvent {
    pub id: Uuid,
    pub connected_at: EpochMillis,
    pub application_name: String,
    pub authenticated_user: String,
}

impl From<&Result<ExecuteResponse, AdapterError>> for StatementEndedExecutionReason {
    fn from(value: &Result<ExecuteResponse, AdapterError>) -> StatementEndedExecutionReason {
        match value {
            Ok(resp) => resp.into(),
            Err(e) => StatementEndedExecutionReason::Errored {
                error: e.to_string(),
            },
        }
    }
}

impl From<&ExecuteResponse> for StatementEndedExecutionReason {
    fn from(value: &ExecuteResponse) -> StatementEndedExecutionReason {
        match value {
            ExecuteResponse::CopyTo { resp, .. } => match resp.as_ref() {
                // NB [btv]: It's not clear that this combination
                // can ever actually happen.
                ExecuteResponse::SendingRowsImmediate { rows, .. } => {
                    // Note(parkmycar): It potentially feels bad here to iterate over the entire
                    // iterator _just_ to get the encoded result size. As noted above, it's not
                    // entirely clear this case ever happens, so the simplicity is worth it.
                    let result_size: usize = rows.box_clone().map(|row| row.byte_len()).sum();
                    StatementEndedExecutionReason::Success {
                        result_size: Some(u64::cast_from(result_size)),
                        rows_returned: Some(u64::cast_from(rows.count())),
                        execution_strategy: Some(StatementExecutionStrategy::Constant),
                    }
                }
                ExecuteResponse::SendingRowsStreaming { .. } => {
                    panic!("SELECTs terminate on peek finalization, not here.")
                }
                ExecuteResponse::Subscribing { .. } => {
                    panic!("SUBSCRIBEs terminate in the protocol layer, not here.")
                }
                _ => panic!("Invalid COPY response type"),
            },
            ExecuteResponse::CopyFrom { .. } => {
                panic!("COPY FROMs terminate in the protocol layer, not here.")
            }
            ExecuteResponse::Fetch { .. } => {
                panic!("FETCHes terminate after a follow-up message is sent.")
            }
            ExecuteResponse::SendingRowsStreaming { .. } => {
                panic!("SELECTs terminate on peek finalization, not here.")
            }
            ExecuteResponse::Subscribing { .. } => {
                panic!("SUBSCRIBEs terminate in the protocol layer, not here.")
            }

            ExecuteResponse::SendingRowsImmediate { rows, .. } => {
                // Note(parkmycar): It potentially feels bad here to iterate over the entire
                // iterator _just_ to get the encoded result size, the number of Rows returned here
                // shouldn't be too large though. An alternative is to pre-compute some of the
                // result size, but that would require always decoding Rows to handle projecting
                // away columns, which has a negative impact for much larger response sizes.
                let result_size: usize = rows.box_clone().map(|row| row.byte_len()).sum();
                StatementEndedExecutionReason::Success {
                    result_size: Some(u64::cast_from(result_size)),
                    rows_returned: Some(u64::cast_from(rows.count())),
                    execution_strategy: Some(StatementExecutionStrategy::Constant),
                }
            }

            ExecuteResponse::AlteredDefaultPrivileges
            | ExecuteResponse::AlteredObject(_)
            | ExecuteResponse::AlteredRole
            | ExecuteResponse::AlteredSystemConfiguration
            | ExecuteResponse::ClosedCursor
            | ExecuteResponse::Comment
            | ExecuteResponse::Copied(_)
            | ExecuteResponse::CreatedConnection
            | ExecuteResponse::CreatedDatabase
            | ExecuteResponse::CreatedSchema
            | ExecuteResponse::CreatedRole
            | ExecuteResponse::CreatedCluster
            | ExecuteResponse::CreatedClusterReplica
            | ExecuteResponse::CreatedIndex
            | ExecuteResponse::CreatedIntrospectionSubscribe
            | ExecuteResponse::CreatedMetricSink
            | ExecuteResponse::CreatedSecret
            | ExecuteResponse::CreatedSink
            | ExecuteResponse::CreatedSource
            | ExecuteResponse::CreatedTable
            | ExecuteResponse::CreatedView
            | ExecuteResponse::CreatedViews
            | ExecuteResponse::CreatedMaterializedView
            | ExecuteResponse::CreatedType
            | ExecuteResponse::CreatedNetworkPolicy
            | ExecuteResponse::CreatedQueryPolicy
            | ExecuteResponse::Deallocate { .. }
            | ExecuteResponse::DeclaredCursor
            | ExecuteResponse::Deleted(_)
            | ExecuteResponse::DiscardedTemp
            | ExecuteResponse::DiscardedAll { .. }
            | ExecuteResponse::DroppedObject(_)
            | ExecuteResponse::DroppedOwned
            | ExecuteResponse::EmptyQuery
            | ExecuteResponse::GrantedPrivilege
            | ExecuteResponse::GrantedRole
            | ExecuteResponse::Inserted(_)
            | ExecuteResponse::Prepare
            | ExecuteResponse::Raised
            | ExecuteResponse::ReassignOwned
            | ExecuteResponse::RevokedPrivilege
            | ExecuteResponse::RevokedRole
            | ExecuteResponse::SetVariable { .. }
            | ExecuteResponse::StartedTransaction
            | ExecuteResponse::TransactionCommitted { .. }
            | ExecuteResponse::TransactionRolledBack { .. }
            | ExecuteResponse::Updated(_)
            | ExecuteResponse::ValidatedConnection { .. } => {
                StatementEndedExecutionReason::Success {
                    result_size: None,
                    rows_returned: None,
                    execution_strategy: None,
                }
            }
        }
    }
}

mod sealed {
    /// A struct that is purposefully private so folks are forced to use the constructor of an
    /// enum.
    #[derive(Debug, Copy, Clone)]
    pub struct Private;
}

/// Metadata required for logging a prepared statement.
#[derive(Debug)]
pub enum PreparedStatementLoggingInfo {
    /// The statement has already been logged; we don't need to log it
    /// again if a future execution hits the sampling rate; we merely
    /// need to reference the corresponding UUID.
    AlreadyLogged {
        uuid: Uuid,
        kind: Option<StatementKind>,
    },
    /// The statement has not yet been logged; if a future execution
    /// hits the sampling rate, we need to log it at that point.
    StillToLog {
        /// The SQL text of the statement.
        sql: String,
        /// The SQL text of the statement, redacted to follow our data management
        /// policy
        redacted_sql: String,
        /// When the statement was prepared
        prepared_at: EpochMillis,
        /// The name with which the statement was prepared
        name: String,
        /// The ID of the session that prepared the statement
        session_id: Uuid,
        /// Whether we have already recorded this in the "would have logged" metric
        accounted: bool,
        /// The top-level kind of the statement (e.g., `Select`), or `None` for an empty statement
        kind: Option<StatementKind>,

        /// Private type that forces use of the [`PreparedStatementLoggingInfo::still_to_log`]
        /// constructor.
        _sealed: sealed::Private,
    },
}

impl PreparedStatementLoggingInfo {
    /// The kind of the prepared statement, if known. Available regardless of
    /// whether the statement has already been logged.
    pub fn kind(&self) -> Option<StatementKind> {
        match self {
            PreparedStatementLoggingInfo::StillToLog { kind, .. } => *kind,
            PreparedStatementLoggingInfo::AlreadyLogged { kind, .. } => *kind,
        }
    }

    /// Constructor for the [`PreparedStatementLoggingInfo::StillToLog`] variant that ensures SQL
    /// statements are properly redacted.
    pub fn still_to_log<A: AstInfo>(
        raw_sql: String,
        stmt: Option<&Statement<A>>,
        prepared_at: EpochMillis,
        name: String,
        session_id: Uuid,
        accounted: bool,
    ) -> Self {
        let kind = stmt.map(StatementKind::from);
        let sql = match kind {
            // Redact the SQL text of statements that can carry sensitive material:
            // secret values (`CREATE`/`ALTER SECRET`), or bulk/PII user data
            // (`INSERT`/`UPDATE`/`EXECUTE`). See `StatementKind::is_sensitive`.
            Some(kind) if kind.is_sensitive() => {
                stmt.map(|s| s.to_ast_string_redacted()).unwrap_or_default()
            }
            _ => raw_sql,
        };

        PreparedStatementLoggingInfo::StillToLog {
            sql,
            redacted_sql: stmt.map(|s| s.to_ast_string_redacted()).unwrap_or_default(),
            prepared_at,
            name,
            session_id,
            accounted,
            kind,
            _sealed: sealed::Private,
        }
    }
}

#[derive(Copy, Clone, Debug, Ord, Eq, PartialOrd, PartialEq)]
pub struct StatementLoggingId(pub Uuid);

/// Rows to be written to `mz_prepared_statement_history` and `mz_sql_text`, with the session id.
#[derive(Debug, Clone)]
pub struct PreparedStatementEvent {
    pub prepared_statement: Row,
    pub sql_text: Row,
    pub session_id: Uuid,
}

/// Throttling state for statement logging, shared across frontend tasks and the coordinator.
#[derive(Debug)]
pub struct ThrottlingState {
    /// Inner state protected by a mutex for rate-limiting, because the two inner fields have to be
    /// manipulated together atomically.
    /// This mutex is locked once per unsampled query. (There is both sampling and throttling.
    /// Sampling happens before throttling.) This should be ok for now: Our QPS will not be more
    /// than 10000s for now, and a mutex should be able to do 100000s of lockings per second, even
    /// with some contention. If this ever becomes an issue, then we could redesign throttling to be
    /// per-session/per-tokio-worker-thread.
    inner: Mutex<ThrottlingStateInner>,
    /// The number of executions dropped by throttling since the previously logged execution.
    /// Not needed for the throttling decision itself, so it is a separate atomic that is read and
    /// written without acquiring the inner mutex.
    throttled_count: AtomicU64,
}

#[derive(Debug)]
struct ThrottlingStateInner {
    /// The number of bytes that we are allowed to emit for statement logging without being throttled.
    /// Increases at a rate of [`mz_sql::session::vars::STATEMENT_LOGGING_TARGET_DATA_RATE`] per second,
    /// up to a max value of [`mz_sql::session::vars::STATEMENT_LOGGING_MAX_DATA_CREDIT`].
    tokens: u64,
    /// The last time at which a statement was logged.
    last_logged_ts_seconds: u64,
}

impl ThrottlingState {
    /// Create a new throttling state.
    pub fn new(now: &NowFn) -> Self {
        Self {
            inner: Mutex::new(ThrottlingStateInner {
                tokens: 0,
                last_logged_ts_seconds: now() / 1000,
            }),
            throttled_count: AtomicU64::new(0),
        }
    }

    /// Check if we need to drop a statement due to throttling, and update the number of available
    /// tokens appropriately.
    ///
    /// Returns `false` if we must throttle this statement, and `true` otherwise.
    /// Does not touch `throttled_count`, see [`Self::take_throttled_count`].
    pub fn throttling_check(
        &self,
        cost: u64,
        target_data_rate: u64,
        max_data_credit: Option<u64>,
        now: &NowFn,
    ) -> bool {
        let ts = now() / 1000;
        let mut inner = self.inner.lock().expect("throttling state lock poisoned");
        // We use saturating_sub here because system time isn't monotonic, causing cases
        // when last_logged_ts_seconds is greater than ts.
        let elapsed = ts.saturating_sub(inner.last_logged_ts_seconds);
        inner.last_logged_ts_seconds = ts;
        inner.tokens = inner
            .tokens
            .saturating_add(target_data_rate.saturating_mul(elapsed));
        if let Some(max_data_credit) = max_data_credit {
            inner.tokens = inner.tokens.min(max_data_credit);
        }
        if let Some(remaining) = inner.tokens.checked_sub(cost) {
            tracing::debug!("throttling check passed. tokens remaining: {remaining}; cost: {cost}");
            inner.tokens = remaining;
            true
        } else {
            tracing::debug!(
                "throttling check failed. tokens available: {}; cost: {cost}",
                inner.tokens
            );
            false
        }
    }

    /// Takes the number of executions dropped by throttling since the previously logged
    /// execution and leaves zero behind.
    pub fn take_throttled_count(&self) -> u64 {
        self.throttled_count.swap(0, Ordering::Relaxed)
    }

    /// Adds `count` throttled executions.
    pub fn add_throttled_count(&self, count: u64) {
        self.throttled_count.fetch_add(count, Ordering::Relaxed);
    }
}

/// Encapsulates statement logging state needed by the frontend peek sequencing.
///
/// This struct bundles together all the statement logging-related state that
/// the frontend peek sequencing needs to perform statement logging independently
/// of the Coordinator's main task.
#[derive(Debug, Clone)]
pub struct StatementLoggingFrontend {
    /// The log that statements executed by the session task are recorded in.
    pub log: Arc<StatementLog>,
    /// Shared throttling state for rate-limiting statement logging.
    pub throttling_state: Arc<ThrottlingState>,
    /// Reproducible RNG for statement sampling (only used in tests).
    pub reproducible_rng: Arc<Mutex<rand::rngs::ChaCha8Rng>>,
    /// Cached human version string from build info.
    pub build_info_human_version: String,
    /// Function to get current time for statement logging.
    pub now: NowFn,
}

impl StatementLoggingFrontend {
    /// Get prepared statement info for frontend peek sequencing.
    ///
    /// This function processes prepared statement logging info and builds the event rows.
    /// It does NOT do throttling - that is handled externally by the caller in `begin_statement_execution`.
    /// This is a read-only operation that does not mutate
    /// the `PreparedStatementLoggingInfo` metadata.
    ///
    /// # Arguments
    /// * `session` - The session executing the statement
    /// * `logging` - Prepared statement logging info
    ///
    /// # Returns
    /// A tuple containing:
    /// - `Option<PreparedStatementEvent>`: If the prepared statement has not yet been logged,
    ///   returns the packed rows for the prepared statement.
    /// - `Uuid`: The UUID of the prepared statement.
    fn get_prepared_statement_info(
        &self,
        session: &Session,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
    ) -> (Option<PreparedStatementEvent>, Uuid) {
        let logging_ref = session.qcell_ro(&*logging);

        match logging_ref {
            PreparedStatementLoggingInfo::AlreadyLogged { uuid, .. } => (None, *uuid),
            PreparedStatementLoggingInfo::StillToLog {
                sql,
                redacted_sql,
                prepared_at,
                name,
                session_id,
                accounted,
                kind,
                _sealed: _,
            } => {
                assert!(
                    *accounted,
                    "accounting for logging should be done in `begin_statement_execution`"
                );
                let uuid = epoch_to_uuid_v7(prepared_at);
                let sql_hash: [u8; 32] = Sha256::digest(sql.as_bytes()).into();

                let record = StatementPreparedRecord {
                    id: uuid,
                    sql_hash,
                    name: name.clone(),
                    session_id: *session_id,
                    prepared_at: *prepared_at,
                    kind: *kind,
                };

                let mpsh_row = pack_statement_prepared_update(&record);

                let sql_row = Row::pack([
                    Datum::TimestampTz(
                        to_datetime(*prepared_at)
                            .truncate_day()
                            .try_into()
                            .expect("must fit"),
                    ),
                    Datum::Bytes(sql_hash.as_slice()),
                    Datum::String(sql.as_str()),
                    Datum::String(redacted_sql.as_str()),
                ]);

                let prepared_statement_event = PreparedStatementEvent {
                    prepared_statement: mpsh_row,
                    sql_text: sql_row,
                    session_id: *session_id,
                };

                (Some(prepared_statement_event), uuid)
            }
        }
    }

    /// Marks a prepared statement as "already logged", so future executions only reference its
    /// UUID rather than logging it again.
    ///
    /// This must only be called once we are committed to logging the prepared statement, i.e.
    /// after the sampling and throttling checks in [`Self::begin_statement_execution`] have
    /// passed. Mirrors `Coordinator::record_prepared_statement_as_logged`.
    fn record_prepared_statement_as_logged(
        &self,
        uuid: Uuid,
        session: &mut Session,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
    ) {
        let logging = session.qcell_rw(&*logging);
        if let PreparedStatementLoggingInfo::StillToLog { kind, .. } = logging {
            let kind = *kind;
            *logging = PreparedStatementLoggingInfo::AlreadyLogged { uuid, kind };
        }
    }

    /// Begin statement execution logging from the frontend. (Corresponds to
    /// `Coordinator::begin_statement_execution`, which logs the statements the coordinator
    /// sequences.)
    ///
    /// This encapsulates all the statement logging setup:
    /// - Retrieves system config values
    /// - Performs sampling and throttling checks
    /// - Creates statement logging records
    /// - Attends to metrics.
    ///
    /// Returns `None` if the statement is not logged (due to sampling or throttling). Otherwise
    /// the execution has begun in the log, and the caller owes it an end.
    pub fn begin_statement_execution(
        &self,
        session: &mut Session,
        params: &Params,
        logging: &Arc<QCell<PreparedStatementLoggingInfo>>,
        system_config: &SystemVars,
        lifecycle_timestamps: Option<LifecycleTimestamps>,
    ) -> Option<StatementLoggingId> {
        // Skip logging for internal users unless explicitly enabled
        let enable_internal_statement_logging = system_config.enable_internal_statement_logging();
        if session.user().is_internal() && !enable_internal_statement_logging {
            return None;
        }

        let sample_rate = effective_sample_rate(session, system_config);

        let use_reproducible_rng = system_config.statement_logging_use_reproducible_rng();
        let target_data_rate: Option<u64> = system_config
            .statement_logging_target_data_rate()
            .map(|rate| rate.cast_into());
        let max_data_credit: Option<u64> = system_config
            .statement_logging_max_data_credit()
            .map(|credit| credit.cast_into());

        // Only lock the RNG when we actually need reproducible sampling (tests only)
        let sample = if use_reproducible_rng {
            let mut rng = self.reproducible_rng.lock().expect("rng lock poisoned");
            should_sample_statement(sample_rate, Some(&mut *rng))
        } else {
            should_sample_statement(sample_rate, None)
        };

        let sampled_label = sample.then_some("true").unwrap_or("false");
        session
            .metrics()
            .statement_logging_records(&[sampled_label])
            .inc_by(1);

        // Clone only the metrics needed below, before the mutable borrow of session.
        let unsampled_bytes_metric = session
            .metrics()
            .statement_logging_unsampled_bytes()
            .clone();
        let actual_bytes_metric = session.metrics().statement_logging_actual_bytes().clone();

        // Handle the accounted flag and record byte metrics
        if let Some((sql, accounted)) = match session.qcell_rw(logging) {
            PreparedStatementLoggingInfo::AlreadyLogged { .. } => None,
            PreparedStatementLoggingInfo::StillToLog { sql, accounted, .. } => {
                Some((sql, accounted))
            }
        } {
            if !*accounted {
                unsampled_bytes_metric.inc_by(u64::cast_from(sql.len()));
                if sample {
                    actual_bytes_metric.inc_by(u64::cast_from(sql.len()));
                }
                *accounted = true;
            }
        }

        if !sample {
            return None;
        }

        // Capture the statement kind for the began-execution record, before
        // `record_prepared_statement_as_logged` transitions the logging info to
        // `AlreadyLogged`.
        let kind = session.qcell_ro(logging).kind();

        // Get prepared statement info.
        let (prepared_statement_event, ps_uuid) =
            self.get_prepared_statement_info(session, logging);

        let began_at = if let Some(lifecycle_timestamps) = lifecycle_timestamps {
            lifecycle_timestamps.received
        } else {
            (self.now)()
        };

        let current_time = (self.now)();
        let execution_uuid = epoch_to_uuid_v7(&current_time);

        // Taken before the throttling check because the row it is logged in feeds the check's
        // cost. Handed back below if we fail the throttling check.
        let throttled_count = self.throttling_state.take_throttled_count();

        // Create the execution record
        let began_execution = create_began_execution_record(
            execution_uuid,
            ps_uuid,
            sample_rate,
            throttled_count,
            params,
            session,
            began_at,
            self.build_info_human_version.clone(),
            kind,
        );

        // Build rows to calculate cost for throttling
        let mseh_update = pack_statement_began_execution_update(&began_execution);
        let maybe_ps_prepared_statement = prepared_statement_event
            .as_ref()
            .map(|e| &e.prepared_statement);
        let maybe_ps_sql_text = prepared_statement_event.as_ref().map(|e| &e.sql_text);

        // Calculate cost of all rows we intend to log
        let cost: usize = [
            Some(&mseh_update),
            maybe_ps_prepared_statement,
            maybe_ps_sql_text,
        ]
        .into_iter()
        .filter_map(|row_opt| row_opt.map(|row| row.byte_len()))
        .fold(0_usize, |acc, x| acc.saturating_add(x));

        // Do throttling check
        let passed = if let Some(target_data_rate) = target_data_rate {
            self.throttling_state.throttling_check(
                cost.cast_into(),
                target_data_rate,
                max_data_credit,
                &self.now,
            )
        } else {
            true // No throttling configured
        };

        if !passed {
            // The taken count, plus this execution.
            self.throttling_state
                .add_throttled_count(throttled_count + 1);
            return None;
        }

        // Throttling passed, so we are now committed to mark the
        // prepared statement as logged.
        self.record_prepared_statement_as_logged(ps_uuid, session, logging);

        self.log
            .begin_execution(began_execution, prepared_statement_event);
        Some(StatementLoggingId(execution_uuid))
    }
}

/// The effective rate at which statement execution should be sampled.
/// This is the value of the session var `statement_logging_sample_rate`,
/// constrained by the system var `statement_logging_max_sample_rate`.
pub(crate) fn effective_sample_rate(session: &Session, system_vars: &SystemVars) -> f64 {
    let system_max: f64 = system_vars
        .statement_logging_max_sample_rate()
        .try_into()
        .expect("value constrained to be convertible to f64");
    let user_rate: f64 = session
        .vars()
        .get_statement_logging_sample_rate()
        .try_into()
        .expect("value constrained to be convertible to f64");
    f64::min(system_max, user_rate)
}

/// Helper function to decide whether to sample a statement execution.
/// Returns `true` if the statement should be sampled based on the sample rate.
///
/// If `reproducible_rng` is `Some`, uses the provided RNG for reproducible sampling (used in tests).
/// If `reproducible_rng` is `None`, uses the thread-local RNG.
pub(crate) fn should_sample_statement(
    sample_rate: f64,
    reproducible_rng: Option<&mut rand::rngs::ChaCha8Rng>,
) -> bool {
    let distribution = Bernoulli::new(sample_rate).unwrap_or_else(|_| {
        soft_panic_or_log!("statement_logging_sample_rate is out of range [0, 1]");
        Bernoulli::new(0.0).expect("0.0 is valid for Bernoulli")
    });
    if let Some(rng) = reproducible_rng {
        distribution.sample(rng)
    } else {
        distribution.sample(&mut rand::rng())
    }
}

/// Serializes statement parameters for logging as UTF-8 strings.
///
/// Non-UTF-8 wire bytes are lossily replaced with `U+FFFD`.
fn serialize_params(params: &Params) -> Vec<Option<String>> {
    std::iter::zip(params.execute_types.iter(), params.datums.iter())
        .enumerate()
        .map(|(index, (r#type, datum))| {
            mz_pgrepr::Value::from_datum(datum, r#type).map(|val| {
                let mut buf = BytesMut::new();
                val.encode_text(&mut buf, mz_pgrepr::TextEncodeSettings::STABLE);
                // NOTE: `encode_text` can emit non-UTF-8 bytes for `"char"`
                // (`PgLegacyChar`) params, which write their byte verbatim.
                // Log the raw bytes so operators can recover what came in.
                match String::from_utf8_lossy(&buf) {
                    Cow::Borrowed(s) => s.to_owned(),
                    Cow::Owned(s) => {
                        let bytes_hex: String = buf.iter().map(|b| format!("{:02x}", b)).collect();
                        tracing::warn!(
                            index,
                            ty = ?r#type,
                            bytes_hex = %bytes_hex,
                            "non-UTF-8 bytes in statement-logging param, replaced with U+FFFD"
                        );
                        s
                    }
                }
            })
        })
        .collect()
}

/// Helper function to create a `StatementBeganExecutionRecord`.
pub(crate) fn create_began_execution_record(
    execution_uuid: Uuid,
    prepared_statement_uuid: Uuid,
    sample_rate: f64,
    throttled_count: u64,
    params: &Params,
    session: &Session,
    began_at: EpochMillis,
    build_info_version: String,
    kind: Option<StatementKind>,
) -> StatementBeganExecutionRecord {
    let params = serialize_params(params);
    StatementBeganExecutionRecord {
        id: execution_uuid,
        prepared_statement_id: prepared_statement_uuid,
        sample_rate,
        throttled_count,
        params,
        began_at,
        application_name: session.application_name().to_string(),
        transaction_isolation: session.vars().transaction_isolation().to_string(),
        transaction_id: session
            .transaction()
            .inner()
            .map(|t| t.id)
            .unwrap_or_else(|| {
                // This should never happen because every statement runs in an explicit or implicit
                // transaction.
                soft_panic_or_log!(
                    "Statement logging got a statement with no associated transaction"
                );
                9999999
            }),
        mz_version: build_info_version,
        kind,
        // These are not known yet; we'll fill them in later.
        cluster_id: None,
        cluster_name: None,
        execution_timestamp: None,
        transient_index_id: None,
        database_name: session.vars().database().into(),
        search_path: session
            .vars()
            .search_path()
            .iter()
            .map(|s| s.as_str().to_string())
            .collect(),
    }
}

/// Statement log updates that await the next write to the statement log collections.
#[derive(Debug, Default)]
pub(crate) struct PendingStatementLog {
    /// `mz_statement_execution_history`
    pub(crate) statement_executions: Vec<(Row, Diff)>,
    /// `mz_prepared_statement_history`
    pub(crate) prepared_statements: Vec<(Row, Diff)>,
    /// `mz_sql_text`
    pub(crate) sql_texts: Vec<(Row, Diff)>,
    /// `mz_session_history`
    pub(crate) sessions: Vec<(Row, Diff)>,
    /// `mz_statement_lifecycle_history`
    pub(crate) statement_lifecycle_events: Vec<(Row, Diff)>,
}

/// An execution that has begun and not ended.
///
/// Its `mz_statement_execution_history` row is packed when the log is drained.
/// An execution that begins and ends between two drains is therefore written
/// once, as its final row.
#[derive(Debug)]
struct BegunExecution {
    record: StatementBeganExecutionRecord,
    /// The row that was last drained for this execution, which is retracted
    /// when a newer one replaces it.
    drained: Option<Row>,
    /// Whether `record` has changed since `drained` was packed from it.
    dirty: bool,
}

#[derive(Debug, Default)]
struct StatementLogState {
    /// Executions that have begun and not ended.
    executions_begun: BTreeMap<Uuid, BegunExecution>,
    /// Sessions that have started and are not yet in `mz_session_history`.
    /// A session is logged with the first prepared statement logged for it.
    unlogged_sessions: BTreeMap<Uuid, SessionHistoryEvent>,
    pending: PendingStatementLog,
}

/// The statement log between the statements that are recorded in it and the
/// collections it is periodically written to.
///
/// The coordinator and the session tasks record into it directly. A session
/// task that executes a statement itself therefore logs it without sending the
/// coordinator a message.
///
/// The lock is taken several times per logged statement by every session task,
/// so no method holds it across more than a few map and vector operations on
/// the hot path. Rows are packed outside it where the data allows.
#[derive(Debug)]
pub struct StatementLog {
    state: Mutex<StatementLogState>,
    lifecycle_logging_enabled: ConfigValHandle<bool>,
}

impl StatementLog {
    /// `dyncfgs` must share its values with the catalog's system configuration.
    pub(crate) fn new(dyncfgs: &ConfigSet) -> Self {
        Self {
            state: Mutex::new(StatementLogState::default()),
            lifecycle_logging_enabled:
                mz_adapter_types::dyncfgs::ENABLE_STATEMENT_LIFECYCLE_LOGGING.handle(dyncfgs),
        }
    }

    fn state(&self) -> MutexGuard<'_, StatementLogState> {
        self.state.lock().expect("statement log lock poisoned")
    }

    /// Records that the execution described by `record` began.
    ///
    /// `prepared_statement` is set if this is the first logged execution of
    /// its prepared statement, which is then logged too, together with its
    /// session if that is not logged yet.
    pub(crate) fn begin_execution(
        &self,
        record: StatementBeganExecutionRecord,
        prepared_statement: Option<PreparedStatementEvent>,
    ) {
        let lifecycle_update = self.pack_lifecycle_event(
            StatementLoggingId(record.id),
            &StatementLifecycleEvent::ExecutionBegan,
            record.began_at,
        );

        let mut state = self.state();
        state
            .pending
            .statement_lifecycle_events
            .extend(lifecycle_update);
        state.executions_begun.insert(
            record.id,
            BegunExecution {
                record,
                drained: None,
                dirty: true,
            },
        );

        if let Some(PreparedStatementEvent {
            prepared_statement,
            sql_text,
            session_id,
        }) = prepared_statement
        {
            state
                .pending
                .prepared_statements
                .push((prepared_statement, Diff::ONE));
            state.pending.sql_texts.push((sql_text, Diff::ONE));
            if let Some(session) = state.unlogged_sessions.remove(&session_id) {
                let update = pack_session_history_update(&session);
                state.pending.sessions.push((update, Diff::ONE));
            }
        }
    }

    /// Sets the cluster that an execution runs on.
    ///
    /// Panics if the execution has ended.
    pub(crate) fn set_execution_cluster(
        &self,
        id: StatementLoggingId,
        cluster_id: ClusterId,
        cluster_name: String,
    ) {
        let found = self.mutate_execution(id, |record| {
            record.cluster_id = Some(cluster_id);
            record.cluster_name = Some(cluster_name);
        });
        assert!(found, "cluster set after execution ended");
    }

    /// Sets the timestamp that an execution reads or writes at.
    ///
    /// A duplicate end can race the asynchronous group-commit update, so an
    /// ended execution is skipped and not treated as corruption.
    pub(crate) fn set_execution_timestamp(&self, id: StatementLoggingId, timestamp: Timestamp) {
        let found = self.mutate_execution(id, |record| {
            record.execution_timestamp = Some(u64::from(timestamp));
        });
        if !found {
            tracing::warn!(
                statement_uuid = %id.0,
                "execution already ended, skipping execution timestamp update",
            );
        }
    }

    /// Sets the transient index that an execution reads from.
    ///
    /// Panics if the execution has ended.
    pub(crate) fn set_execution_transient_index(
        &self,
        id: StatementLoggingId,
        transient_index_id: GlobalId,
    ) {
        let found = self.mutate_execution(id, |record| {
            record.transient_index_id = Some(transient_index_id);
        });
        assert!(found, "transient index set after execution ended");
    }

    /// Applies `f` to the record of an execution that has begun. Returns
    /// whether the execution was found, which it is not once it has ended.
    fn mutate_execution<F>(&self, StatementLoggingId(id): StatementLoggingId, f: F) -> bool
    where
        F: FnOnce(&mut StatementBeganExecutionRecord),
    {
        let mut state = self.state();
        let Some(execution) = state.executions_begun.get_mut(&id) else {
            return false;
        };
        f(&mut execution.record);
        execution.dirty = true;
        true
    }

    /// Records the end of an execution whose beginning was logged. Ends are
    /// idempotent: the first end wins and later ends for the same execution
    /// are ignored.
    pub(crate) fn end_execution(
        &self,
        id: StatementLoggingId,
        reason: StatementEndedExecutionReason,
        ended_at: EpochMillis,
    ) {
        let execution = self.state().executions_begun.remove(&id.0);
        let Some(BegunExecution {
            record: began_record,
            drained,
            dirty: _,
        }) = execution
        else {
            // The statement was already ended; the first end wins.
            //
            // A missing entry can only mean a duplicate end, never an end that
            // overtook its begin: a StatementLoggingId only exists once
            // `begin_execution` has returned.
            //
            // Duplicate ends are legitimate, if rare. Ownership of a
            // subscribe's end is handed from the frontend to the coordinator
            // while the subscribe is dispatched, and async cancellation can
            // strike mid-handoff: if a client disconnect drops the frontend
            // future after the coordinator created its guard but before the
            // frontend defused its own, both sides own the end and both emit
            // one. A peek's end stays with its lifecycle and has one owner.
            tracing::warn!(
                statement_uuid = %id.0,
                ?reason,
                "duplicate end of statement execution, keeping the first end",
            );
            return;
        };
        let ended_record = StatementEndedExecutionRecord {
            id: id.0,
            reason,
            ended_at,
        };
        let update = pack_full_statement_execution_update(&began_record, &ended_record);
        let lifecycle_update =
            self.pack_lifecycle_event(id, &StatementLifecycleEvent::ExecutionFinished, ended_at);

        let mut state = self.state();
        let executions = &mut state.pending.statement_executions;
        executions.extend(drained.map(|row| (row, Diff::MINUS_ONE)));
        executions.push((update, Diff::ONE));
        state
            .pending
            .statement_lifecycle_events
            .extend(lifecycle_update);
    }

    /// Records a lifecycle event of an execution, if lifecycle logging is on.
    pub(crate) fn record_lifecycle_event(
        &self,
        id: StatementLoggingId,
        event: &StatementLifecycleEvent,
        when: EpochMillis,
    ) {
        if let Some(update) = self.pack_lifecycle_event(id, event, when) {
            self.state().pending.statement_lifecycle_events.push(update);
        }
    }

    fn pack_lifecycle_event(
        &self,
        StatementLoggingId(id): StatementLoggingId,
        event: &StatementLifecycleEvent,
        when: EpochMillis,
    ) -> Option<(Row, Diff)> {
        if !self.lifecycle_logging_enabled.get() {
            return None;
        }
        let row = Row::pack_slice(&[
            Datum::Uuid(id),
            Datum::String(event.as_str()),
            Datum::TimestampTz(to_datetime(when).try_into().expect("must fit")),
        ]);
        Some((row, Diff::ONE))
    }

    pub(crate) fn begin_session(&self, event: SessionHistoryEvent) {
        self.state().unlogged_sessions.insert(event.id, event);
    }

    pub(crate) fn end_session(&self, id: Uuid) {
        self.state().unlogged_sessions.remove(&id);
    }

    /// Returns the `mz_session_history` row of a session that is not logged
    /// yet, without marking it as logged.
    pub(crate) fn unlogged_session_update(&self, id: Uuid) -> Option<Row> {
        self.state()
            .unlogged_sessions
            .get(&id)
            .map(pack_session_history_update)
    }

    /// Takes the updates recorded since the last call.
    pub(crate) fn drain(&self) -> PendingStatementLog {
        let mut state = self.state();
        let StatementLogState {
            executions_begun,
            pending,
            ..
        } = &mut *state;
        // NOTE: This packs under the lock, once per execution that is in
        // flight and has changed, which is bounded by the number of
        // concurrently executing statements.
        for execution in executions_begun.values_mut().filter(|e| e.dirty) {
            let update = pack_statement_began_execution_update(&execution.record);
            let retraction = execution.drained.replace(update.clone());
            let executions = &mut pending.statement_executions;
            executions.extend(retraction.map(|row| (row, Diff::MINUS_ONE)));
            executions.push((update, Diff::ONE));
            execution.dirty = false;
        }
        std::mem::take(pending)
    }
}

fn pack_full_statement_execution_update(
    began_record: &StatementBeganExecutionRecord,
    ended_record: &StatementEndedExecutionRecord,
) -> Row {
    let mut row = Row::default();
    let mut packer = row.packer();
    pack_statement_execution_inner(began_record, &mut packer);
    let (status, error_message, result_size, rows_returned, execution_strategy) =
        match &ended_record.reason {
            StatementEndedExecutionReason::Success {
                result_size,
                rows_returned,
                execution_strategy,
            } => (
                "success",
                None,
                result_size.map(|rs| i64::try_from(rs).expect("must fit")),
                rows_returned.map(|rr| i64::try_from(rr).expect("must fit")),
                execution_strategy.map(|es| es.name()),
            ),
            StatementEndedExecutionReason::Canceled => ("canceled", None, None, None, None),
            StatementEndedExecutionReason::Errored { error } => {
                // Backstop for SQL-435: `CREATE SECRET`/`ALTER SECRET` errors
                // can embed secret material (the rejected statement text, or a
                // value-bearing eval error). The per-site fixes redact the known
                // cases, but we never persist an unredacted error for these
                // kinds, regardless of which error variant fired. The client
                // still receives the real error over pgwire.
                let error = if began_record.kind.is_some_and(|kind| kind.is_secret()) {
                    "<error redacted for secret statement>"
                } else {
                    error.as_str()
                };
                ("error", Some(error), None, None, None)
            }
            StatementEndedExecutionReason::Aborted => ("aborted", None, None, None, None),
        };
    packer.extend([
        Datum::TimestampTz(
            to_datetime(ended_record.ended_at)
                .try_into()
                .expect("Sane system time"),
        ),
        status.into(),
        error_message.into(),
        result_size.into(),
        rows_returned.into(),
        execution_strategy.into(),
        Datum::UInt64(began_record.throttled_count),
    ]);
    row
}

fn pack_session_history_update(event: &SessionHistoryEvent) -> Row {
    let SessionHistoryEvent {
        id,
        connected_at,
        application_name,
        authenticated_user,
    } = event;
    Row::pack_slice(&[
        Datum::Uuid(*id),
        Datum::TimestampTz(to_datetime(*connected_at).try_into().expect("must fit")),
        Datum::String(&*application_name),
        Datum::String(&*authenticated_user),
    ])
}

pub(crate) fn pack_statement_execution_inner(
    record: &StatementBeganExecutionRecord,
    packer: &mut RowPacker,
) {
    let StatementBeganExecutionRecord {
        id,
        prepared_statement_id,
        sample_rate,
        // Packed last, after the end-of-execution columns.
        throttled_count: _,
        params,
        began_at,
        cluster_id,
        cluster_name,
        database_name,
        search_path,
        application_name,
        transaction_isolation,
        execution_timestamp,
        transaction_id,
        transient_index_id,
        mz_version,
        // Not packed into a column; only used to redact `error_message`.
        kind: _,
    } = record;

    let cluster = cluster_id.map(|id| id.to_string());
    let transient_index_id = transient_index_id.map(|id| id.to_string());
    packer.extend([
        Datum::Uuid(*id),
        Datum::Uuid(*prepared_statement_id),
        Datum::Float64((*sample_rate).into()),
        match &cluster {
            None => Datum::Null,
            Some(cluster_id) => Datum::String(cluster_id),
        },
        Datum::String(&*application_name),
        cluster_name.as_ref().map(String::as_str).into(),
        Datum::String(database_name),
    ]);
    packer.push_list(search_path.iter().map(|s| Datum::String(s)));
    packer.extend([
        Datum::String(&*transaction_isolation),
        (*execution_timestamp).into(),
        Datum::UInt64(*transaction_id),
        match &transient_index_id {
            None => Datum::Null,
            Some(transient_index_id) => Datum::String(transient_index_id),
        },
    ]);
    packer
        .try_push_array(
            &[ArrayDimension {
                lower_bound: 1,
                length: params.len(),
            }],
            params
                .iter()
                .map(|p| Datum::from(p.as_ref().map(String::as_str))),
        )
        .expect("correct array dimensions");
    packer.push(Datum::from(mz_version.as_str()));
    packer.push(Datum::TimestampTz(
        to_datetime(*began_at).try_into().expect("Sane system time"),
    ));
}

pub(crate) fn pack_statement_began_execution_update(record: &StatementBeganExecutionRecord) -> Row {
    let mut row = Row::default();
    let mut packer = row.packer();
    pack_statement_execution_inner(record, &mut packer);
    packer.extend([
        // finished_at
        Datum::Null,
        // finished_status
        Datum::Null,
        // error_message
        Datum::Null,
        // result_size
        Datum::Null,
        // rows_returned
        Datum::Null,
        // execution_strategy
        Datum::Null,
        // throttled_count
        Datum::UInt64(record.throttled_count),
    ]);
    row
}

pub(crate) fn pack_statement_prepared_update(record: &StatementPreparedRecord) -> Row {
    let StatementPreparedRecord {
        id,
        session_id,
        name,
        sql_hash,
        prepared_at,
        kind,
    } = record;
    Row::pack_slice(&[
        Datum::Uuid(*id),
        Datum::Uuid(*session_id),
        Datum::String(name.as_str()),
        Datum::Bytes(sql_hash.as_slice()),
        Datum::TimestampTz(to_datetime(*prepared_at).try_into().expect("must fit")),
        kind.map(statement_kind_label_value).into(),
        // throttled_count used to be recorded per prepared statement, but because
        // of (sql-227), we record it per execution and record it here as Null.
        Datum::Null,
    ])
}

/// Bundles all information needed to install watch sets for statement lifecycle logging.
/// This includes the statement logging ID and the transitive dependencies to watch.
#[derive(Debug)]
pub struct WatchSetCreation {
    /// The statement logging ID for this execution.
    pub logging_id: StatementLoggingId,
    /// The timestamp at which to watch for dependencies becoming ready.
    pub timestamp: Timestamp,
    /// Transitive storage dependencies (tables, sources) to watch.
    pub storage_ids: BTreeSet<GlobalId>,
    /// Transitive compute dependencies (materialized views, indexes) to watch.
    pub compute_ids: BTreeSet<GlobalId>,
}

impl WatchSetCreation {
    /// Compute transitive dependencies for watch sets from an input ID bundle, categorized into
    /// storage and compute IDs.
    pub fn new(
        logging_id: StatementLoggingId,
        catalog_state: &CatalogState,
        input_id_bundle: &CollectionIdBundle,
        timestamp: Timestamp,
    ) -> Self {
        let mut storage_ids = BTreeSet::new();
        let mut compute_ids = BTreeSet::new();

        for item_id in input_id_bundle
            .iter()
            .map(|gid| catalog_state.get_entry_by_global_id(&gid).id())
            .flat_map(|id| catalog_state.transitive_uses(id))
        {
            let entry = catalog_state.get_entry(&item_id);
            match entry.item() {
                // TODO(alter_table): Adding all of the GlobalIds for an object is incorrect.
                // For example, this peek may depend on just a single version of a table, but
                // we would add dependencies on all versions of said table. Doing this is okay
                // for now since we can't yet version tables, but should get fixed.
                CatalogItem::Table(_) | CatalogItem::Source(_) => {
                    storage_ids.extend(entry.global_ids());
                }
                // Each catalog item is computed by at most one compute collection at a time,
                // which is also the most recent one.
                CatalogItem::MaterializedView(_) | CatalogItem::Index(_) => {
                    compute_ids.insert(entry.latest_global_id());
                }
                _ => {}
            }
        }

        Self {
            logging_id,
            timestamp,
            storage_ids,
            compute_ids,
        }
    }
}

#[cfg(test)]
mod tests {
    use differential_dataflow::consolidation::consolidate;
    use mz_dyncfg::ConfigSet;
    use mz_ore::now::to_datetime;
    use mz_repr::{Datum, Diff, Row, SqlScalarType, Timestamp};
    use mz_sql::plan::Params;
    use uuid::Uuid;

    use super::{
        StatementBeganExecutionRecord, StatementEndedExecutionReason, StatementLog,
        StatementLoggingId, serialize_params,
    };

    #[mz_ore::test]
    fn execution_changing_across_drains_leaves_one_final_row() {
        let dyncfgs = ConfigSet::default()
            .add(&mz_adapter_types::dyncfgs::ENABLE_STATEMENT_LIFECYCLE_LOGGING);
        let log = StatementLog::new(&dyncfgs);
        let id = Uuid::from_u128(1);
        let record = StatementBeganExecutionRecord {
            id,
            prepared_statement_id: Uuid::from_u128(2),
            sample_rate: 1.0,
            throttled_count: 0,
            params: vec![],
            began_at: 1,
            cluster_id: None,
            cluster_name: None,
            database_name: "materialize".into(),
            search_path: vec![],
            application_name: "test".into(),
            transaction_isolation: "strict serializable".into(),
            execution_timestamp: None,
            transaction_id: 1,
            transient_index_id: None,
            mz_version: "test".into(),
            kind: None,
        };
        let id = StatementLoggingId(id);
        let mut written = vec![];

        log.begin_execution(record, None);
        written.extend(log.drain().statement_executions);
        consolidate(&mut written);
        assert_eq!(written.len(), 1, "in-flight execution is visible");
        let in_flight = written[0].clone();

        // An unchanged execution is not written again.
        assert!(log.drain().statement_executions.is_empty());

        log.set_execution_timestamp(id, Timestamp::from(7));
        written.extend(log.drain().statement_executions);
        consolidate(&mut written);
        assert_eq!(written.len(), 1, "changed row replaces the drained one");
        assert_ne!(written[0], in_flight);

        log.end_execution(id, StatementEndedExecutionReason::Canceled, 2);
        written.extend(log.drain().statement_executions);
        consolidate(&mut written);
        assert_eq!(written.len(), 1, "final row replaces the drained one");
        let (row, diff) = &written[0];
        assert_eq!(*diff, Diff::ONE);
        let finished_at = Datum::TimestampTz(to_datetime(2).try_into().expect("must fit"));
        assert!(row.iter().any(|datum| datum == Datum::String("canceled")));
        assert!(row.iter().any(|datum| datum == finished_at));

        assert!(log.drain().statement_executions.is_empty());
    }

    /// A `"char"` param whose byte is `>= 0x80` used to panic
    /// `String::from_utf8` on the statement-logging path. It should now
    /// round-trip through `from_utf8_lossy` and emit the replacement
    /// character instead.
    #[mz_ore::test]
    fn serialize_params_replaces_non_utf8_char() {
        let params = Params {
            datums: Row::pack_slice(&[Datum::UInt8(0xFF)]),
            execute_types: vec![SqlScalarType::PgLegacyChar],
            expected_types: vec![SqlScalarType::PgLegacyChar],
        };
        let out = serialize_params(&params);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].as_deref(), Some("\u{FFFD}"));
    }

    /// An ASCII `"char"` param must render as its ASCII character, unchanged.
    #[mz_ore::test]
    fn serialize_params_ascii_char_unchanged() {
        let params = Params {
            datums: Row::pack_slice(&[Datum::UInt8(b'A')]),
            execute_types: vec![SqlScalarType::PgLegacyChar],
            expected_types: vec![SqlScalarType::PgLegacyChar],
        };
        let out = serialize_params(&params);
        assert_eq!(out[0].as_deref(), Some("A"));
    }
}
