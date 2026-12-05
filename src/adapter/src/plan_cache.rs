// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A cache of the plans of repeated `SELECT` statements.
//!
//! A [`PlanCache`] belongs to one version of the catalog: the catalog installs an empty cache
//! whenever a catalog transaction changes its state. An entry therefore only ever serves
//! executions that plan against the catalog state the entry was planned against. What planning
//! reads from the session is part of the [`PlanCacheKey`], so that sessions with the same
//! planning context share entries.

use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use lru::LruCache;
use mz_controller_types::ClusterId;
use mz_repr::role_id::RoleId;
use mz_repr::{SqlRelationType, SqlScalarType};
use mz_sql::names::{DatabaseId, ResolvedDatabaseSpecifier, ResolvedIds, SchemaSpecifier};
use mz_sql::plan::{ParameterizedFinishing, Params, Plan, StatementDesc};
use mz_sql::session::metadata::SessionMetadata;
use mz_sql_parser::ast::{Raw, Statement};
use mz_transform::dataflow::DataflowMetainfo;

use crate::catalog::Catalog;
use crate::coord::peek::FastPathPlan;
use crate::optimize::peek::{LocalMirPlan, LookupTemplate};
use crate::session::Session;

/// The number of entries a cache keeps when its configured size is zero or unset.
const DEFAULT_CAPACITY: NonZeroUsize = NonZeroUsize::new(10_000).expect("non-zero");

/// Everything that determines the plan of a statement, apart from the catalog state.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PlanCacheKey {
    /// The statement as parsed. Two texts with the same parse tree share an entry.
    pub stmt: Arc<Statement<Raw>>,
    /// The types of the statement's parameters.
    pub param_types: Vec<SqlScalarType>,
    /// The session's current database.
    pub database: Option<DatabaseId>,
    /// The session's search path, resolved to schemas.
    pub search_path: Vec<(ResolvedDatabaseSpecifier, SchemaSpecifier)>,
    /// The session's current role.
    pub role_id: RoleId,
    /// The value of the session's `cluster` variable.
    pub session_cluster: String,
    /// The cluster the session's transaction is pinned to, if any.
    pub transaction_cluster: Option<ClusterId>,
    /// The value of the session's `restrict_to_user_objects` variable.
    pub restrict_to_user_objects: bool,
    /// The session's `auto_route_catalog_queries` and `cluster_replica` variables. Planning does
    /// not read them, but they decide which cluster a statement is optimized for.
    pub auto_route_catalog_queries: bool,
    pub cluster_replica: Option<String>,
}

/// The result of planning a statement, up to and including HIR.
#[derive(Debug)]
pub struct PlannedStatement {
    pub plan: Plan,
    pub resolved_ids: ResolvedIds,
    pub sql_impl_ids: ResolvedIds,
}

/// What the cache knows about a statement.
pub enum PlanCacheEntry {
    /// The statement has no parameters and no unmaterializable calls, and it ran as a fast
    /// path. Nothing about its plan depends on the execution, so the whole plan is cached.
    FastPath {
        planned: Arc<PlannedStatement>,
        /// The cluster the statement was optimized for.
        cluster_id: ClusterId,
        plan: FastPathPlan,
        df_meta: DataflowMetainfo,
        typ: SqlRelationType,
    },
    /// The statement has parameters. Cached is what planning produces before it needs their
    /// values: `planned` and `local_mir_plan` still contain the parameters, and `finishing`
    /// holds the limit and the offset that `planned` lacks.
    Local {
        planned: Arc<PlannedStatement>,
        /// The cluster the statement was optimized for.
        cluster_id: ClusterId,
        finishing: ParameterizedFinishing,
        local_mir_plan: Arc<LocalMirPlan>,
        /// The index lookup that `local_mir_plan` amounts to, if it is one. An execution whose
        /// values fit it needs no optimizer.
        lookup: Option<LookupTemplate>,
    },
    /// The cache does not serve this statement. It is planned as if there were no cache.
    Declined,
}

impl fmt::Debug for PlanCacheEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            PlanCacheEntry::FastPath { .. } => "FastPath",
            PlanCacheEntry::Local { .. } => "Local",
            PlanCacheEntry::Declined => "Declined",
        };
        f.debug_struct("PlanCacheEntry")
            .field("kind", &kind)
            .finish_non_exhaustive()
    }
}

/// Why an execution neither reads nor fills the plan cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanCacheBypass {
    Disabled,
    NotSelect,
    DdlTransaction,
    TemporaryObjects,
    /// A session variable, named here, that changes how the optimizer runs is on.
    SessionSetting(&'static str),
    ArgumentCast,
    /// The options of an `EXPLAIN` change how the statement is optimized. Executions have no
    /// such options, so the cache holds no plan for them.
    ExplainOptions,
}

impl fmt::Display for PlanCacheBypass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanCacheBypass::Disabled => write!(f, "enable_plan_cache is off"),
            PlanCacheBypass::NotSelect => write!(f, "only SELECT statements are cached"),
            PlanCacheBypass::DdlTransaction => write!(f, "the transaction contains DDL"),
            PlanCacheBypass::TemporaryObjects => write!(f, "the session has temporary objects"),
            PlanCacheBypass::SessionSetting(name) => write!(f, "{name} is on"),
            PlanCacheBypass::ArgumentCast => {
                write!(f, "an EXECUTE argument needs a cast to its parameter type")
            }
            PlanCacheBypass::ExplainOptions => {
                write!(
                    f,
                    "the EXPLAIN options change how the statement is optimized"
                )
            }
        }
    }
}

/// What an execution that has a key does to the cache once its statement is optimized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanCacheUpdate {
    /// Store [`PlanCacheEntry::Declined`].
    Decline,
    /// Store the local plan with parameters that the execution made.
    StoreLocalPlan,
    /// Store the execution's final plan.
    StoreFinalPlan,
    Keep,
}

impl PlanCacheUpdate {
    /// `declined` is whether the execution was planned with its values written in after its plan
    /// without them could not be used, `had_entry` whether the cache had an entry for the key,
    /// `made_local_plan` whether the execution made a local plan with parameters, and
    /// `final_plan_cacheable` whether [`final_plan_uncacheable`] has no objection.
    pub fn decide(
        declined: bool,
        had_entry: bool,
        made_local_plan: bool,
        final_plan_cacheable: bool,
    ) -> Self {
        if declined {
            // This execution was planned with its values written in, and so will the next ones be.
            PlanCacheUpdate::Decline
        } else if had_entry {
            PlanCacheUpdate::Keep
        } else if made_local_plan {
            PlanCacheUpdate::StoreLocalPlan
        } else if final_plan_cacheable {
            PlanCacheUpdate::StoreFinalPlan
        } else {
            PlanCacheUpdate::Keep
        }
    }

    /// The label under which the plan cache metric counts the execution. `hit` is whether the
    /// execution used an entry.
    pub fn metric_label(self, hit: bool) -> &'static str {
        match (self, hit) {
            (PlanCacheUpdate::Decline, _) => "declined",
            (PlanCacheUpdate::StoreLocalPlan | PlanCacheUpdate::StoreFinalPlan, _) => "miss",
            (PlanCacheUpdate::Keep, true) => "hit",
            (PlanCacheUpdate::Keep, false) => "uncacheable",
        }
    }
}

/// Why the final plan of an execution of `plan` cannot be cached, if it cannot. `fast_path` is
/// whether the final plan is a fast path, and `param_types` are the statement's parameter types.
pub fn final_plan_uncacheable(
    plan: &Plan,
    fast_path: bool,
    param_types: &[SqlScalarType],
) -> Option<&'static str> {
    let Plan::Select(select_plan) = plan else {
        return Some("only SELECT statements are cached");
    };
    if !fast_path {
        Some("the plan is not a fast path")
    } else if !param_types.is_empty() {
        Some("the statement has parameters")
    } else if select_plan.copy_to.is_some() {
        Some("COPY TO is not cached")
    } else if select_plan.source.contains_unmaterializable() {
        // Nothing about the plan depends on the execution if the statement has no parameters and
        // no unmaterializable calls.
        Some("the statement calls a function whose value depends on the execution")
    } else {
        None
    }
}

/// A bounded cache of plans and statement descriptions, valid for one version of the catalog.
pub struct PlanCache {
    entries: Mutex<LruCache<PlanCacheKey, Arc<PlanCacheEntry>>>,
    descriptions: Mutex<LruCache<PlanCacheKey, Arc<StatementDesc>>>,
}

impl PlanCache {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(LruCache::new(DEFAULT_CAPACITY)),
            descriptions: Mutex::new(LruCache::new(DEFAULT_CAPACITY)),
        }
    }

    /// Returns the key under which the cache files `stmt` for `session`, or `None` if what
    /// `stmt` means to this session can depend on more than the key holds.
    pub fn key_for(
        catalog: &Catalog,
        session: &Session,
        stmt: &Arc<Statement<Raw>>,
        param_types: &[SqlScalarType],
    ) -> Option<PlanCacheKey> {
        Self::check_key(catalog, session, stmt, param_types).ok()
    }

    /// Like [`Self::key_for`], but says why there is no key.
    pub fn check_key(
        catalog: &Catalog,
        session: &Session,
        stmt: &Arc<Statement<Raw>>,
        param_types: &[SqlScalarType],
    ) -> Result<PlanCacheKey, PlanCacheBypass> {
        if !mz_adapter_types::dyncfgs::ENABLE_PLAN_CACHE.get(catalog.system_config().dyncfgs()) {
            return Err(PlanCacheBypass::Disabled);
        }
        if !matches!(&**stmt, Statement::Select(_)) {
            return Err(PlanCacheBypass::NotSelect);
        }
        // Planning reads the transaction's own catalog state.
        if session.transaction().catalog_state().is_some() {
            return Err(PlanCacheBypass::DdlTransaction);
        }
        // A name may resolve to one of the connection's temporary objects.
        if catalog.state().has_temporary_namespace(session.conn_id()) {
            return Err(PlanCacheBypass::TemporaryObjects);
        }
        Ok(catalog.for_session(session).plan_cache_key(
            session,
            Arc::clone(stmt),
            param_types.to_vec(),
        ))
    }

    /// Returns the key under which an execution of `stmt` with `params` reads and fills the
    /// cache, or why it does neither.
    pub fn key_for_execution(
        catalog: &Catalog,
        session: &Session,
        stmt: &Arc<Statement<Raw>>,
        params: &Params,
    ) -> Result<PlanCacheKey, PlanCacheBypass> {
        if !mz_adapter_types::dyncfgs::ENABLE_PLAN_CACHE.get(catalog.system_config().dyncfgs()) {
            return Err(PlanCacheBypass::Disabled);
        }
        let vars = session.vars();
        // These settings change how the optimizer runs.
        if vars.emit_plan_insights_notice() {
            return Err(PlanCacheBypass::SessionSetting("emit_plan_insights_notice"));
        }
        if vars.enable_session_cardinality_estimates() {
            return Err(PlanCacheBypass::SessionSetting(
                "enable_session_cardinality_estimates",
            ));
        }
        // An `EXECUTE` argument of another type than its parameter needs a cast that only binding
        // the value into the HIR inserts.
        if params.execute_types != params.expected_types {
            return Err(PlanCacheBypass::ArgumentCast);
        }
        Self::check_key(catalog, session, stmt, &params.expected_types)
    }

    /// Returns the description of the statement filed under `key`, if the cache has it.
    pub fn get_description(&self, key: &PlanCacheKey) -> Option<Arc<StatementDesc>> {
        let mut descriptions = self.descriptions.lock().expect("lock poisoned");
        descriptions.get(key).map(Arc::clone)
    }

    /// Stores the description of the statement filed under `key`.
    pub fn insert_description(&self, key: PlanCacheKey, desc: StatementDesc, capacity: usize) {
        let capacity = NonZeroUsize::new(capacity).unwrap_or(DEFAULT_CAPACITY);
        let mut descriptions = self.descriptions.lock().expect("lock poisoned");
        if descriptions.cap() != capacity {
            descriptions.resize(capacity);
        }
        descriptions.put(key, Arc::new(desc));
    }

    /// Returns the entry for `key`, if there is one.
    pub fn get(&self, key: &PlanCacheKey) -> Option<Arc<PlanCacheEntry>> {
        let mut entries = self.entries.lock().expect("lock poisoned");
        entries.get(key).map(Arc::clone)
    }

    /// Returns the entry for `key`, if there is one, without making it the most recently used.
    pub fn peek(&self, key: &PlanCacheKey) -> Option<Arc<PlanCacheEntry>> {
        let entries = self.entries.lock().expect("lock poisoned");
        entries.peek(key).map(Arc::clone)
    }

    /// Stores `entry` under `key`, keeping at most `capacity` entries.
    pub fn insert(&self, key: PlanCacheKey, entry: PlanCacheEntry, capacity: usize) {
        let capacity = NonZeroUsize::new(capacity).unwrap_or(DEFAULT_CAPACITY);
        let mut entries = self.entries.lock().expect("lock poisoned");
        if entries.cap() != capacity {
            entries.resize(capacity);
        }
        entries.put(key, Arc::new(entry));
    }

    /// The number of entries.
    pub fn len(&self) -> usize {
        self.entries.lock().expect("lock poisoned").len()
    }
}

impl fmt::Debug for PlanCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlanCache")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}
