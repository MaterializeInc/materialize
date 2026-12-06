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
use mz_sql::plan::{ParameterizedFinishing, Plan, StatementDesc};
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
        if !mz_adapter_types::dyncfgs::ENABLE_PLAN_CACHE.get(catalog.system_config().dyncfgs()) {
            return None;
        }
        let cacheable = matches!(&**stmt, Statement::Select(_))
            // Planning reads the transaction's own catalog state.
            && session.transaction().catalog_state().is_none()
            // A name may resolve to one of the connection's temporary objects.
            && !catalog.state().has_temporary_namespace(session.conn_id());
        cacheable.then(|| {
            catalog.for_session(session).plan_cache_key(
                session,
                Arc::clone(stmt),
                param_types.to_vec(),
            )
        })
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
