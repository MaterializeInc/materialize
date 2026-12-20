// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Logic related to applying updates from a [`mz_catalog::durable::DurableCatalogState`] to a
//! [`CatalogState`].

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Debug;
use std::iter;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use differential_dataflow::consolidation::consolidate_updates;
use futures::future;
use itertools::{Either, Itertools};
use mz_adapter_types::connection::ConnectionId;
use mz_catalog::SYSTEM_CONN_ID;
use mz_catalog::builtin::{
    BUILTIN_LOG_LOOKUP, BUILTIN_LOOKUP, Builtin, BuiltinLog, BuiltinTable, BuiltinView,
};
use mz_catalog::durable::objects::{
    ClusterKey, DatabaseKey, DurableType, ItemKey, NetworkPolicyKey, QueryPolicyKey, RoleAuthKey,
    RoleKey, SchemaKey,
};
use mz_catalog::durable::{CatalogError, SystemObjectMapping};
use mz_catalog::memory::error::{Error, ErrorKind};
use mz_catalog::memory::objects::{
    CatalogEntry, CatalogItem, Cluster, ClusterReplica, Database, Func, Index, Log, NetworkPolicy,
    QueryPolicy, Role, RoleAuth, Schema, Source, StateDiff, StateUpdate, StateUpdateKind, Table,
    TableDataSource, Type, UpdateFrom,
};
use mz_compute_types::config::ComputeReplicaConfig;
use mz_compute_types::dataflows::DataflowDescription;
use mz_controller::clusters::{ReplicaConfig, ReplicaLogging};
use mz_controller_types::ClusterId;
use mz_expr::MirScalarExpr;
use mz_ore::collections::CollectionExt;
use mz_ore::tracing::OpenTelemetryContext;
use mz_ore::{
    instrument, soft_assert_eq_or_log, soft_assert_no_log, soft_assert_or_log, soft_panic_or_log,
};
use mz_pgrepr::oid::INVALID_OID;
use mz_repr::adt::mz_acl_item::{MzAclItem, PrivilegeMap};
use mz_repr::role_id::RoleId;
use mz_repr::{CatalogItemId, Diff, GlobalId, RelationVersion, Timestamp, VersionedRelationDesc};
use mz_sql::catalog::CatalogError as SqlCatalogError;
use mz_sql::catalog::{CatalogItem as SqlCatalogItem, CatalogItemType, CatalogSchema, CatalogType};
use mz_sql::names::{
    FullItemName, ItemQualifiers, QualifiedItemName, RawDatabaseSpecifier,
    ResolvedDatabaseSpecifier, ResolvedIds, SchemaSpecifier,
};
use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;
use mz_sql::session::vars::{VarError, VarInput};
use mz_sql::{plan, rbac};
use mz_sql_parser::ast::item_refs::collect_item_references;
use mz_sql_parser::ast::{Expr, Raw, Statement};
use mz_storage_types::sources::Timeline;
use mz_transform::dataflow::DataflowMetainfo;
use mz_transform::notice::OptimizerNotice;
use tracing::{info, info_span, warn};

use crate::AdapterError;
use crate::catalog::state::{LocalExpressionCache, ParsedItemCache};
use crate::catalog::{BuiltinTableUpdate, CatalogState};
use crate::coord::catalog_implications::parsed_state_updates::{self, ParsedStateUpdate};
use crate::util::{index_sql, sort_topological};

/// Maintains the state of retractions while applying catalog state updates for a single timestamp.
/// [`CatalogState`] maintains denormalized state for certain catalog objects. Updating an object
/// results in applying a retraction for that object followed by applying an addition for that
/// object. When applying those additions it can be extremely expensive to re-build that
/// denormalized state from scratch. To avoid that issue we stash the denormalized state from
/// retractions, so it can be used during additions.
///
/// Not all objects maintain denormalized state, so we only stash the retractions for the subset of
/// objects that maintain denormalized state.
// TODO(jkosh44) It might be simpler or more future proof to include all object types here, even if
// the update step is a no-op for certain types.
#[derive(Debug, Clone, Default)]
struct InProgressRetractions {
    roles: BTreeMap<RoleKey, Role>,
    role_auths: BTreeMap<RoleAuthKey, RoleAuth>,
    databases: BTreeMap<DatabaseKey, Database>,
    schemas: BTreeMap<SchemaKey, Schema>,
    clusters: BTreeMap<ClusterKey, Cluster>,
    network_policies: BTreeMap<NetworkPolicyKey, NetworkPolicy>,
    query_policies: BTreeMap<QueryPolicyKey, QueryPolicy>,
    items: BTreeMap<ItemKey, CatalogEntry>,
    introspection_source_indexes: BTreeMap<CatalogItemId, CatalogEntry>,
    system_object_mappings: BTreeMap<CatalogItemId, CatalogEntry>,
}

/// How catalog open applies its item additions. Catalog transactions use the default.
#[derive(Debug, Default)]
pub(crate) struct OpenItemPlanning {
    /// Statements kept from the migration rewrite pass.
    pub(crate) parsed_items: ParsedItemCache,
    /// Plan batches of item additions in dependency waves, on parallel threads.
    pub(crate) in_waves: bool,
    pub(crate) wave_stats: WaveStats,
}

/// What [`CatalogState::apply_item_additions_in_waves`] did, summed over batches.
#[derive(Debug, Default)]
pub(crate) struct WaveStats {
    pub(crate) items: usize,
    /// Waves that planned at least one item.
    pub(crate) waves: usize,
    /// Items applied sequentially after the waves.
    pub(crate) tail: usize,
}

impl CatalogState {
    /// Update in-memory catalog state from a list of updates made to the durable catalog state.
    ///
    /// Returns builtin table updates corresponding to the changes to catalog state.
    #[must_use]
    pub(crate) async fn apply_updates(
        &mut self,
        updates: Vec<StateUpdate>,
        local_expression_cache: &mut LocalExpressionCache,
    ) -> (
        Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
        Vec<ParsedStateUpdate>,
    ) {
        self.apply_updates_for_open(
            updates,
            local_expression_cache,
            &mut OpenItemPlanning::default(),
        )
        .await
    }

    /// Like [`CatalogState::apply_updates`], but sorts and plans items from the statements in
    /// `planning.parsed_items` instead of parsing their `create_sql` again, taking each statement
    /// it plans.
    #[must_use]
    #[instrument(name = "apply_updates")]
    pub(crate) async fn apply_updates_for_open(
        &mut self,
        updates: Vec<StateUpdate>,
        local_expression_cache: &mut LocalExpressionCache,
        planning: &mut OpenItemPlanning,
    ) -> (
        Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
        Vec<ParsedStateUpdate>,
    ) {
        let mut builtin_table_updates = Vec::with_capacity(updates.len());
        let mut catalog_updates = Vec::with_capacity(updates.len());

        // First, consolidate updates. The code that applies parsed state
        // updates _requires_ that the given updates are consolidated. There
        // must be at most one addition and/or one retraction for a given item,
        // as identified by that items ID type.
        let updates = Self::consolidate_updates(updates);

        // Apply updates in groups, according to their timestamps.
        let mut groups: Vec<Vec<_>> = Vec::new();
        for (_, updates) in &updates.into_iter().chunk_by(|update| update.ts) {
            // Bring the updates into the pseudo-topological order that we need
            // for updating our in-memory state and generating builtin table
            // updates.
            let updates = sort_updates(updates.collect(), &planning.parsed_items);
            groups.push(updates);
        }

        for updates in groups {
            let mut apply_state = ApplyState::Updates(Vec::new());
            let mut retractions = InProgressRetractions::default();

            for update in updates {
                let (next_apply_state, (builtin_table_update, catalog_update)) = apply_state
                    .step(
                        ApplyState::new(update),
                        self,
                        &mut retractions,
                        local_expression_cache,
                        planning,
                    )
                    .await;
                apply_state = next_apply_state;
                builtin_table_updates.extend(builtin_table_update);
                catalog_updates.extend(catalog_update);
            }

            // Apply remaining state.
            let (builtin_table_update, catalog_update) = apply_state
                .apply(self, &mut retractions, local_expression_cache, planning)
                .await;
            builtin_table_updates.extend(builtin_table_update);
            catalog_updates.extend(catalog_update);

            // Clean up plans and optimizer notices for items that
            // were retracted but not replaced (i.e., truly dropped).
            let dropped_entries: Vec<CatalogEntry> = retractions.items.into_values().collect();
            if !dropped_entries.is_empty() {
                let dropped_notices = self.drop_optimizer_notices(dropped_entries);
                if self.system_config().enable_mz_notices() {
                    self.pack_optimizer_notice_updates(
                        &mut builtin_table_updates,
                        dropped_notices.iter(),
                        Diff::MINUS_ONE,
                    );
                }
            }
        }

        (builtin_table_updates, catalog_updates)
    }

    /// It can happen that the sequencing logic creates "fluctuating" updates
    /// for a given catalog ID. For example, when doing a `DROP OWNED BY ...`,
    /// for a table, there will be a retraction of the original table state,
    /// then an addition for the same table but stripped of some of the roles
    /// and access things, and then a retraction for that intermediate table
    /// state. By consolidating, the intermediate state addition/retraction will
    /// cancel out and we'll only see the retraction for the original state.
    fn consolidate_updates(updates: Vec<StateUpdate>) -> Vec<StateUpdate> {
        let mut updates: Vec<(StateUpdateKind, Timestamp, mz_repr::Diff)> = updates
            .into_iter()
            .map(|update| (update.kind, update.ts, update.diff.into()))
            .collect_vec();

        consolidate_updates(&mut updates);

        updates
            .into_iter()
            .map(|(kind, ts, diff)| StateUpdate {
                kind,
                ts,
                diff: diff
                    .try_into()
                    .expect("catalog state cannot have diff other than -1 or 1"),
            })
            .collect_vec()
    }

    #[instrument(level = "debug")]
    fn apply_updates_inner(
        &mut self,
        updates: Vec<StateUpdate>,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        parsed_items: &mut ParsedItemCache,
    ) -> Result<
        (
            Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
            Vec<ParsedStateUpdate>,
        ),
        CatalogError,
    > {
        soft_assert_no_log!(
            updates.iter().map(|update| update.ts).all_equal(),
            "all timestamps should be equal: {updates:?}"
        );

        let mut update_system_config = false;

        let mut builtin_table_updates = Vec::with_capacity(updates.len());
        let mut catalog_updates = Vec::new();

        for state_update in updates {
            // Do not apply temporary item updates from other processes, since
            // temporary items are scoped per session, which must be in the
            // same process.
            if self.is_nonlocal_ephemeral_item_update(&state_update) {
                tracing::debug!(
                    ?state_update,
                    "skipping ephemeral item update for non-local session"
                );
                continue;
            }

            if matches!(state_update.kind, StateUpdateKind::SystemConfiguration(_)) {
                update_system_config = true;
            }

            match state_update.diff {
                StateDiff::Retraction => {
                    // We want the parsed catalog updates to match the state of
                    // the catalog _before_ applying a retraction. So that we can
                    // still have useful in-memory state to work with.
                    if let Some(update) =
                        parsed_state_updates::parse_state_update(self, state_update.clone())
                    {
                        catalog_updates.push(update);
                    }

                    // We want the builtin table retraction to match the state of the catalog
                    // before applying the update.
                    builtin_table_updates.extend(self.generate_builtin_table_update(
                        state_update.kind.clone(),
                        state_update.diff,
                    ));
                    self.apply_update(
                        state_update.kind,
                        state_update.diff,
                        retractions,
                        local_expression_cache,
                        parsed_items,
                    )?;
                }
                StateDiff::Addition => {
                    self.apply_update(
                        state_update.kind.clone(),
                        state_update.diff,
                        retractions,
                        local_expression_cache,
                        parsed_items,
                    )?;
                    // We want the builtin table addition to match the state of
                    // the catalog after applying the update. So that we already
                    // have useful in-memory state to work with.
                    builtin_table_updates.extend(self.generate_builtin_table_update(
                        state_update.kind.clone(),
                        state_update.diff,
                    ));

                    // We want the parsed catalog updates to match the state of
                    // the catalog _after_ applying an addition.
                    if let Some(update) =
                        parsed_state_updates::parse_state_update(self, state_update.clone())
                    {
                        catalog_updates.push(update);
                    }
                }
            }
        }

        if update_system_config {
            self.system_configuration.sync_dyncfgs();
        }

        Ok((builtin_table_updates, catalog_updates))
    }

    #[instrument(level = "debug")]
    fn apply_update(
        &mut self,
        kind: StateUpdateKind,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        parsed_items: &mut ParsedItemCache,
    ) -> Result<(), CatalogError> {
        match kind {
            StateUpdateKind::Role(role) => {
                self.apply_role_update(role, diff, retractions);
            }
            StateUpdateKind::RoleAuth(role_auth) => {
                self.apply_role_auth_update(role_auth, diff, retractions);
            }
            StateUpdateKind::Database(database) => {
                self.apply_database_update(database, diff, retractions);
            }
            StateUpdateKind::Schema(schema) => {
                self.apply_schema_update(schema, diff, retractions);
            }
            StateUpdateKind::DefaultPrivilege(default_privilege) => {
                self.apply_default_privilege_update(default_privilege, diff, retractions);
            }
            StateUpdateKind::SystemPrivilege(system_privilege) => {
                self.apply_system_privilege_update(system_privilege, diff, retractions);
            }
            StateUpdateKind::SystemConfiguration(system_configuration) => {
                self.apply_system_configuration_update(system_configuration, diff, retractions);
            }
            StateUpdateKind::ClusterSystemConfiguration(cfg) => {
                Self::apply_scoped_system_configuration_update(
                    &mut self.scoped_system_parameters.cluster,
                    cfg.cluster_id,
                    cfg.name,
                    cfg.value,
                    diff,
                );
            }
            StateUpdateKind::ReplicaSystemConfiguration(cfg) => {
                Self::apply_scoped_system_configuration_update(
                    &mut self.scoped_system_parameters.replica,
                    cfg.replica_id,
                    cfg.name,
                    cfg.value,
                    diff,
                );
            }
            StateUpdateKind::Cluster(cluster) => {
                self.apply_cluster_update(cluster, diff, retractions);
            }
            StateUpdateKind::NetworkPolicy(network_policy) => {
                self.apply_network_policy_update(network_policy, diff, retractions);
            }
            StateUpdateKind::ClusterReplicaSize(size) => {
                self.apply_cluster_replica_size_update(size, diff);
            }
            StateUpdateKind::QueryPolicy(policy) => {
                apply_inverted_lookup(
                    &mut self.query_policies_by_name,
                    &policy.name,
                    policy.id,
                    diff,
                );
                apply_with_update(
                    &mut self.query_policies_by_id,
                    policy,
                    |policy| policy.id,
                    diff,
                    &mut retractions.query_policies,
                );
            }
            StateUpdateKind::IntrospectionSourceIndex(introspection_source_index) => {
                self.apply_introspection_source_index_update(
                    introspection_source_index,
                    diff,
                    retractions,
                );
            }
            StateUpdateKind::ClusterReplica(cluster_replica) => {
                self.apply_cluster_replica_update(cluster_replica, diff, retractions);
            }
            StateUpdateKind::SystemObjectMapping(system_object_mapping) => {
                self.apply_system_object_mapping_update(
                    system_object_mapping,
                    diff,
                    retractions,
                    local_expression_cache,
                );
            }
            StateUpdateKind::Item(item) => {
                self.apply_item_update(
                    item,
                    diff,
                    retractions,
                    local_expression_cache,
                    parsed_items,
                )?;
            }
            StateUpdateKind::Comment(comment) => {
                self.apply_comment_update(comment, diff, retractions);
            }
            StateUpdateKind::SourceReferences(source_reference) => {
                self.apply_source_references_update(source_reference, diff, retractions);
            }
            StateUpdateKind::AuditLog(_audit_log) => {
                // Audit logs are not stored in-memory.
            }
            StateUpdateKind::StorageCollectionMetadata(storage_collection_metadata) => {
                self.apply_storage_collection_metadata_update(
                    storage_collection_metadata,
                    diff,
                    retractions,
                );
            }
            StateUpdateKind::UnfinalizedShard(unfinalized_shard) => {
                self.apply_unfinalized_shard_update(unfinalized_shard, diff, retractions);
            }
        }

        Ok(())
    }

    #[instrument(level = "debug")]
    fn apply_role_auth_update(
        &mut self,
        role_auth: mz_catalog::durable::RoleAuth,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        apply_with_update(
            &mut self.role_auth_by_id,
            role_auth,
            |role_auth| role_auth.role_id,
            diff,
            &mut retractions.role_auths,
        );
    }

    #[instrument(level = "debug")]
    fn apply_role_update(
        &mut self,
        role: mz_catalog::durable::Role,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        apply_inverted_lookup(&mut self.roles_by_name, &role.name, role.id, diff);
        apply_with_update(
            &mut self.roles_by_id,
            role,
            |role| role.id,
            diff,
            &mut retractions.roles,
        );
    }

    #[instrument(level = "debug")]
    fn apply_database_update(
        &mut self,
        database: mz_catalog::durable::Database,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        apply_inverted_lookup(
            &mut self.database_by_name,
            &database.name,
            database.id,
            diff,
        );
        apply_with_update(
            &mut self.database_by_id,
            database,
            |database| database.id,
            diff,
            &mut retractions.databases,
        );
    }

    #[instrument(level = "debug")]
    fn apply_schema_update(
        &mut self,
        schema: mz_catalog::durable::Schema,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        match &schema.database_id {
            Some(database_id) => {
                let db = self
                    .database_by_id
                    .get_mut(database_id)
                    .expect("catalog out of sync");
                apply_inverted_lookup(&mut db.schemas_by_name, &schema.name, schema.id, diff);
                apply_with_update(
                    &mut db.schemas_by_id,
                    schema,
                    |schema| schema.id,
                    diff,
                    &mut retractions.schemas,
                );
            }
            None => {
                apply_inverted_lookup(
                    &mut self.ambient_schemas_by_name,
                    &schema.name,
                    schema.id,
                    diff,
                );
                apply_with_update(
                    &mut self.ambient_schemas_by_id,
                    schema,
                    |schema| schema.id,
                    diff,
                    &mut retractions.schemas,
                );
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_default_privilege_update(
        &mut self,
        default_privilege: mz_catalog::durable::DefaultPrivilege,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        match diff {
            StateDiff::Addition => Arc::make_mut(&mut self.default_privileges)
                .grant(default_privilege.object, default_privilege.acl_item),
            StateDiff::Retraction => Arc::make_mut(&mut self.default_privileges)
                .revoke(&default_privilege.object, &default_privilege.acl_item),
        }
    }

    #[instrument(level = "debug")]
    fn apply_system_privilege_update(
        &mut self,
        system_privilege: MzAclItem,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        match diff {
            StateDiff::Addition => {
                Arc::make_mut(&mut self.system_privileges).grant(system_privilege)
            }
            StateDiff::Retraction => {
                Arc::make_mut(&mut self.system_privileges).revoke(&system_privilege)
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_system_configuration_update(
        &mut self,
        system_configuration: mz_catalog::durable::SystemConfiguration,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        let res = match diff {
            StateDiff::Addition => self.insert_system_configuration(
                &system_configuration.name,
                VarInput::Flat(&system_configuration.value),
            ),
            StateDiff::Retraction => self.remove_system_configuration(&system_configuration.name),
        };
        match res {
            Ok(_) => (),
            // When system variables are deleted, nothing deletes them from the underlying
            // durable catalog, which isn't great. Still, we need to be able to ignore
            // unknown variables.
            Err(Error {
                kind: ErrorKind::VarError(VarError::UnknownParameter(name)),
            }) => {
                warn!(%name, "unknown system parameter from catalog storage");
            }
            Err(e) => panic!("unable to update system variable: {e:?}"),
        }
    }

    /// Applies a durable update to one of the in-memory scoped-parameter working
    /// copies (`scoped_system_parameters.{cluster,replica}`), keyed by object
    /// id. Mirrors the durable `{cluster,replica}_system_configurations`
    /// collections; the cluster copy is consumed at plan time via
    /// [`CatalogState::cluster_scoped_optimizer_overrides`], the replica copy at
    /// the compute controller's per-replica dyncfg push.
    ///
    /// Retraction is conditional on the value matching, so a value change
    /// (retraction of the old value + addition of the new) is correct regardless
    /// of the order the two updates are applied in. See the scoped feature flags
    /// design.
    ///
    /// [`CatalogState::cluster_scoped_optimizer_overrides`]: crate::catalog::CatalogState::cluster_scoped_optimizer_overrides
    fn apply_scoped_system_configuration_update<Id: Ord>(
        map: &mut BTreeMap<Id, BTreeMap<String, String>>,
        id: Id,
        name: String,
        value: String,
        diff: StateDiff,
    ) {
        match diff {
            StateDiff::Addition => {
                map.entry(id).or_default().insert(name, value);
            }
            StateDiff::Retraction => {
                if let Some(values) = map.get_mut(&id) {
                    if values.get(&name) == Some(&value) {
                        values.remove(&name);
                        if values.is_empty() {
                            map.remove(&id);
                        }
                    }
                }
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_cluster_update(
        &mut self,
        cluster: mz_catalog::durable::Cluster,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        // Soft signal for a managed cluster whose replica size isn't in
        // the in-memory size map. The `mz_clusters` MV LEFT JOINs the size
        // table and resolves `disk` to false when the size is missing, so
        // this case no longer crashes a managed cluster with RF=0.
        // A managed cluster with at least one running replica still panics
        // via `concretize_replica_location` in `apply_cluster_replica_update`.
        if matches!(diff, StateDiff::Addition) {
            if let mz_catalog::durable::ClusterVariant::Managed(managed) = &cluster.config.variant {
                if !self.cluster_replica_sizes.0.contains_key(&managed.size) {
                    soft_panic_or_log!(
                        "managed cluster {} ({}) references unknown replica size {:?}; \
                         mz_clusters.disk will resolve to false",
                        cluster.name,
                        cluster.id,
                        managed.size,
                    );
                }
            }
        }
        apply_inverted_lookup(&mut self.clusters_by_name, &cluster.name, cluster.id, diff);
        apply_with_update(
            &mut self.clusters_by_id,
            cluster,
            |cluster| cluster.id,
            diff,
            &mut retractions.clusters,
        );
    }

    #[instrument(level = "debug")]
    fn apply_network_policy_update(
        &mut self,
        policy: mz_catalog::durable::NetworkPolicy,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        apply_inverted_lookup(
            &mut self.network_policies_by_name,
            &policy.name,
            policy.id,
            diff,
        );
        apply_with_update(
            &mut self.network_policies_by_id,
            policy,
            |policy| policy.id,
            diff,
            &mut retractions.network_policies,
        );
    }

    #[instrument(level = "debug")]
    fn apply_cluster_replica_size_update(
        &mut self,
        size: mz_catalog::durable::ClusterReplicaSize,
        diff: StateDiff,
    ) {
        let sizes = &mut self.cluster_replica_sizes.0;
        match diff {
            StateDiff::Addition => {
                sizes.insert(size.name, size.allocation);
            }
            StateDiff::Retraction => {
                sizes.remove(&size.name);
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_introspection_source_index_update(
        &mut self,
        introspection_source_index: mz_catalog::durable::IntrospectionSourceIndex,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
    ) {
        let cluster = self
            .clusters_by_id
            .get_mut(&introspection_source_index.cluster_id)
            .expect("catalog out of sync");
        let log = BUILTIN_LOG_LOOKUP
            .get(introspection_source_index.name.as_str())
            .expect("missing log");
        apply_inverted_lookup(
            &mut cluster.log_indexes,
            &log.variant,
            introspection_source_index.index_id,
            diff,
        );

        match diff {
            StateDiff::Addition => {
                if let Some(mut entry) = retractions
                    .introspection_source_indexes
                    .remove(&introspection_source_index.item_id)
                {
                    // This should only happen during startup as a result of builtin migrations. We
                    // create a new index item and replace the old one with it.
                    let (index_name, index) = self.create_introspection_source_index(
                        introspection_source_index.cluster_id,
                        log,
                        introspection_source_index.index_id,
                    );
                    assert_eq!(entry.id, introspection_source_index.item_id);
                    assert_eq!(entry.oid, introspection_source_index.oid);
                    assert_eq!(entry.name, index_name);
                    entry.item = index;
                    self.insert_entry(entry);
                } else {
                    self.insert_introspection_source_index(
                        introspection_source_index.cluster_id,
                        log,
                        introspection_source_index.item_id,
                        introspection_source_index.index_id,
                        introspection_source_index.oid,
                    );
                }
            }
            StateDiff::Retraction => {
                let entry = self.drop_item(introspection_source_index.item_id);
                retractions
                    .introspection_source_indexes
                    .insert(entry.id, entry);
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_cluster_replica_update(
        &mut self,
        cluster_replica: mz_catalog::durable::ClusterReplica,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        let cluster = self
            .clusters_by_id
            .get(&cluster_replica.cluster_id)
            .expect("catalog out of sync");

        // Mirror the cluster-side soft signal: if a managed replica's size
        // is no longer in the in-memory size map, skip in-memory
        // registration rather than panicking. The mz_cluster_replicas MV
        // resolves `disk` from mz_cluster_replica_size_internal (which
        // retains rows for disabled sizes), so SQL still returns sensible
        // results. We tolerate disabled sizes here (allow_disabled=true)
        // because an existing replica must remain queryable even if the
        // operator has since disabled its size.
        if let mz_catalog::durable::ReplicaLocation::Managed { size, .. } =
            &cluster_replica.config.location
        {
            if !self.cluster_replica_sizes.0.contains_key(size) {
                soft_panic_or_log!(
                    "cluster replica {}.{} ({}) references unknown replica size {:?}; \
                     skipping in-memory registration",
                    cluster.name,
                    cluster_replica.name,
                    cluster_replica.replica_id,
                    size,
                );
                return;
            }
        }

        // Pass no availability-zone override: a rebuild from the durable record
        // keeps the AZ list the replica was provisioned under, which may differ
        // from the cluster's current pool while a graceful reconfiguration is in
        // flight — the cluster controller tells realized- from target-shape
        // replicas by exactly this list.
        let location = self
            .concretize_replica_location(cluster_replica.config.location, &vec![], None, true)
            .expect("catalog in unexpected state");
        let cluster = self
            .clusters_by_id
            .get_mut(&cluster_replica.cluster_id)
            .expect("catalog out of sync");
        apply_inverted_lookup(
            &mut cluster.replica_id_by_name_,
            &cluster_replica.name,
            cluster_replica.replica_id,
            diff,
        );
        match diff {
            StateDiff::Retraction => {
                let prev = cluster.replicas_by_id_.remove(&cluster_replica.replica_id);
                assert!(
                    prev.is_some(),
                    "retraction does not match existing value: {:?}",
                    cluster_replica.replica_id
                );
            }
            StateDiff::Addition => {
                let logging = ReplicaLogging {
                    log_logging: cluster_replica.config.logging.log_logging,
                    interval: cluster_replica.config.logging.interval,
                };
                let config = ReplicaConfig {
                    location,
                    compute: ComputeReplicaConfig {
                        logging,
                        arrangement_compression: cluster_replica.config.arrangement_compression,
                    },
                };
                let mem_cluster_replica = ClusterReplica {
                    name: cluster_replica.name.clone(),
                    cluster_id: cluster_replica.cluster_id,
                    replica_id: cluster_replica.replica_id,
                    config,
                    owner_id: cluster_replica.owner_id,
                };
                let prev = cluster
                    .replicas_by_id_
                    .insert(cluster_replica.replica_id, mem_cluster_replica);
                assert_eq!(
                    prev, None,
                    "values must be explicitly retracted before inserting a new value: {:?}",
                    cluster_replica.replica_id
                );
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_system_object_mapping_update(
        &mut self,
        system_object_mapping: mz_catalog::durable::SystemObjectMapping,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
    ) {
        let item_id = system_object_mapping.unique_identifier.catalog_id;
        let global_id = system_object_mapping.unique_identifier.global_id;

        if system_object_mapping.unique_identifier.runtime_alterable() {
            // Runtime-alterable system objects have real entries in the items
            // collection and so get handled through the normal `insert_item`
            // and `drop_item` code paths.
            return;
        }

        if let StateDiff::Retraction = diff {
            let entry = self.drop_item(item_id);
            retractions.system_object_mappings.insert(item_id, entry);
            return;
        }

        if let Some(entry) = retractions.system_object_mappings.remove(&item_id) {
            // This implies that we updated the fingerprint for some builtin item. The retraction
            // was parsed, planned, and optimized using the compiled in definition, not the
            // definition from a previous version. So we can just stick the old entry back into the
            // catalog.
            self.insert_entry(entry);
            return;
        }

        let builtin = BUILTIN_LOOKUP
            .get(&system_object_mapping.description)
            .expect("missing builtin")
            .1;
        let schema_name = builtin.schema();
        let schema_id = self
            .ambient_schemas_by_name
            .get(schema_name)
            .unwrap_or_else(|| panic!("unknown ambient schema: {schema_name}"));
        let name = QualifiedItemName {
            qualifiers: ItemQualifiers {
                database_spec: ResolvedDatabaseSpecifier::Ambient,
                schema_spec: SchemaSpecifier::Id(*schema_id),
            },
            item: builtin.name().into(),
        };
        match builtin {
            Builtin::Log(log) => {
                let mut acl_items = vec![rbac::owner_privilege(
                    mz_sql::catalog::ObjectType::Source,
                    MZ_SYSTEM_ROLE_ID,
                )];
                acl_items.extend_from_slice(&log.access);
                self.insert_item(
                    item_id,
                    log.oid,
                    name.clone(),
                    CatalogItem::Log(Log {
                        variant: log.variant,
                        global_id,
                    }),
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::from_mz_acl_items(acl_items),
                );
            }

            Builtin::Table(table) => {
                let mut acl_items = vec![rbac::owner_privilege(
                    mz_sql::catalog::ObjectType::Table,
                    MZ_SYSTEM_ROLE_ID,
                )];
                acl_items.extend_from_slice(&table.access);

                self.insert_item(
                    item_id,
                    table.oid,
                    name.clone(),
                    CatalogItem::Table(Table {
                        create_sql: None,
                        desc: VersionedRelationDesc::new(table.desc.clone()),
                        collections: [(RelationVersion::root(), global_id)].into_iter().collect(),
                        conn_id: None,
                        resolved_ids: ResolvedIds::empty(),
                        custom_logical_compaction_window: table.is_retained_metrics_object.then(
                            || {
                                self.system_config()
                                    .metrics_retention()
                                    .try_into()
                                    .expect("invalid metrics retention")
                            },
                        ),
                        is_retained_metrics_object: table.is_retained_metrics_object,
                        data_source: TableDataSource::TableWrites {
                            defaults: vec![Expr::null(); table.desc.arity()],
                        },
                    }),
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::from_mz_acl_items(acl_items),
                );
            }
            Builtin::Index(index) => {
                let custom_logical_compaction_window =
                    index.is_retained_metrics_object.then(|| {
                        self.system_config()
                            .metrics_retention()
                            .try_into()
                            .expect("invalid metrics retention")
                    });
                // Indexes can't be versioned.
                let versions = BTreeMap::new();

                let item = self
                    .parse_item(
                        global_id,
                        &index.create_sql(),
                        None,
                        &versions,
                        None,
                        index.is_retained_metrics_object,
                        custom_logical_compaction_window,
                        local_expression_cache,
                        None,
                    )
                    .unwrap_or_else(|e| {
                        panic!(
                            "internal error: failed to load bootstrap index:\n\
                                    {}\n\
                                    error:\n\
                                    {:?}\n\n\
                                    make sure that the schema name is specified in the builtin index's create sql statement.",
                            index.name, e
                        )
                    });
                let CatalogItem::Index(_) = item else {
                    panic!(
                        "internal error: builtin index {}'s SQL does not begin with \"CREATE INDEX\".",
                        index.name
                    );
                };

                self.insert_item(
                    item_id,
                    index.oid,
                    name,
                    item,
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::default(),
                );
            }
            Builtin::View(_) => {
                // parse_views is responsible for inserting all builtin views.
                unreachable!("views added elsewhere");
            }

            // Note: Element types must be loaded before array types.
            Builtin::Type(typ) => {
                let typ = self.resolve_builtin_type_references(typ);
                if let CatalogType::Array { element_reference } = typ.details.typ {
                    let entry = self.get_entry_mut(&element_reference);
                    let item_type = match &mut entry.item {
                        CatalogItem::Type(item_type) => item_type,
                        _ => unreachable!("types can only reference other types"),
                    };
                    item_type.details.array_id = Some(item_id);
                }

                let schema_id = self.resolve_system_schema(typ.schema);

                self.insert_item(
                    item_id,
                    typ.oid,
                    QualifiedItemName {
                        qualifiers: ItemQualifiers {
                            database_spec: ResolvedDatabaseSpecifier::Ambient,
                            schema_spec: SchemaSpecifier::Id(schema_id),
                        },
                        item: typ.name.to_owned(),
                    },
                    CatalogItem::Type(Type {
                        create_sql: None,
                        global_id,
                        details: typ.details.clone(),
                        resolved_ids: ResolvedIds::empty(),
                    }),
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::from_mz_acl_items(vec![
                        rbac::default_builtin_object_privilege(mz_sql::catalog::ObjectType::Type),
                        rbac::owner_privilege(mz_sql::catalog::ObjectType::Type, MZ_SYSTEM_ROLE_ID),
                    ]),
                );
            }

            Builtin::Func(func) => {
                // This OID is never used. `func` has a `Vec` of implementations and
                // each implementation has its own OID. Those are the OIDs that are
                // actually used by the system.
                let oid = INVALID_OID;
                self.insert_item(
                    item_id,
                    oid,
                    name.clone(),
                    CatalogItem::Func(Func {
                        inner: func.inner,
                        global_id,
                    }),
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::default(),
                );
            }

            Builtin::Source(coll) => {
                let mut acl_items = vec![rbac::owner_privilege(
                    mz_sql::catalog::ObjectType::Source,
                    MZ_SYSTEM_ROLE_ID,
                )];
                acl_items.extend_from_slice(&coll.access);

                self.insert_item(
                    item_id,
                    coll.oid,
                    name.clone(),
                    CatalogItem::Source(Source {
                        create_sql: None,
                        data_source: coll.data_source.clone(),
                        desc: coll.desc.clone(),
                        global_id,
                        timeline: Timeline::EpochMilliseconds,
                        resolved_ids: ResolvedIds::empty(),
                        custom_logical_compaction_window: coll.is_retained_metrics_object.then(
                            || {
                                self.system_config()
                                    .metrics_retention()
                                    .try_into()
                                    .expect("invalid metrics retention")
                            },
                        ),
                        is_retained_metrics_object: coll.is_retained_metrics_object,
                    }),
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::from_mz_acl_items(acl_items),
                );
            }
            Builtin::MaterializedView(mv) => {
                let mut acl_items = vec![rbac::owner_privilege(
                    mz_sql::catalog::ObjectType::MaterializedView,
                    MZ_SYSTEM_ROLE_ID,
                )];
                acl_items.extend_from_slice(&mv.access);

                let custom_logical_compaction_window = mv.is_retained_metrics_object.then(|| {
                    self.system_config()
                        .metrics_retention()
                        .try_into()
                        .expect("invalid metrics retention")
                });

                // Builtin materialized views can't be versioned.
                let versions = BTreeMap::new();

                let mut item = self
                    .parse_item(
                        global_id,
                        &mv.create_sql(),
                        None,
                        &versions,
                        None,
                        mv.is_retained_metrics_object,
                        custom_logical_compaction_window,
                        local_expression_cache,
                        None,
                    )
                    .unwrap_or_else(|e| {
                        panic!(
                            "internal error: failed to load bootstrap materialized view:\n\
                             {}\n\
                             error:\n\
                             {e:?}\n\n\
                             make sure that the schema name is specified in the builtin \
                             materialized view's create sql statement.",
                            mv.name,
                        )
                    });
                let CatalogItem::MaterializedView(catalog_mv) = &mut item else {
                    panic!(
                        "internal error: builtin materialized view {}'s SQL does not begin \
                         with \"CREATE MATERIALIZED VIEW\".",
                        mv.name,
                    );
                };

                // The optimizer can only infer keys from MV definitions, but cannot infer
                // uniqueness present in the input data. Extend with the keys declared in the
                // builtin definition, to allow supplying additional key knowledge.
                let mut desc = catalog_mv.desc.latest();
                for key in &mv.desc.typ().keys {
                    desc = desc.with_key(key.clone());
                }
                catalog_mv.desc = VersionedRelationDesc::new(desc);

                self.insert_item(
                    item_id,
                    mv.oid,
                    name,
                    item,
                    MZ_SYSTEM_ROLE_ID,
                    PrivilegeMap::from_mz_acl_items(acl_items),
                );
            }
            Builtin::Connection(connection) => {
                // Connections can't be versioned.
                let versions = BTreeMap::new();
                let mut item = self
                    .parse_item(
                        global_id,
                        connection.sql,
                        None,
                        &versions,
                        None,
                        false,
                        None,
                        local_expression_cache,
                        None,
                    )
                    .unwrap_or_else(|e| {
                        panic!(
                            "internal error: failed to load bootstrap connection:\n\
                                    {}\n\
                                    error:\n\
                                    {:?}\n\n\
                                    make sure that the schema name is specified in the builtin connection's create sql statement.",
                            connection.name, e
                        )
                    });
                let CatalogItem::Connection(_) = &mut item else {
                    panic!(
                        "internal error: builtin connection {}'s SQL does not begin with \"CREATE CONNECTION\".",
                        connection.name
                    );
                };

                let mut acl_items = vec![rbac::owner_privilege(
                    mz_sql::catalog::ObjectType::Connection,
                    connection.owner_id.clone(),
                )];
                acl_items.extend_from_slice(connection.access);

                self.insert_item(
                    item_id,
                    connection.oid,
                    name.clone(),
                    item,
                    connection.owner_id.clone(),
                    PrivilegeMap::from_mz_acl_items(acl_items),
                );
            }
        }
    }

    /// Whether `update` concerns an ephemeral item whose owning session is not
    /// connected to this process, in which case applying it must be a no-op.
    fn is_nonlocal_ephemeral_item_update(&self, update: &StateUpdate) -> bool {
        let StateUpdateKind::Item(item) = &update.kind else {
            return false;
        };
        // Only ephemeral items have ephemeral_owner_session
        let Some(owner) = item.ephemeral_owner_session else {
            return false;
        };
        match update.diff {
            // An addition is local when the owning session is connected here.
            StateDiff::Addition => !self.temporary_namespaces.contains_uuid(&owner),
            // A retraction must be applied iff the matching addition above
            // was applied here, and entry presence records exactly that.
            StateDiff::Retraction => !self.entry_by_id.contains_key(&item.id),
        }
    }

    #[instrument(level = "debug")]
    fn apply_item_update(
        &mut self,
        item: mz_catalog::durable::Item,
        diff: StateDiff,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        parsed_items: &mut ParsedItemCache,
    ) -> Result<(), CatalogError> {
        match diff {
            StateDiff::Addition => {
                let retraction = retractions.items.remove(&item.key());
                let stmt = parsed_items.take(&item.id, &item.create_sql);
                let entry = self
                    .plan_item_addition(&item, stmt, retraction, local_expression_cache)
                    .unwrap_or_else(|e| {
                        panic!("{e:?}: invalid persisted SQL: {}", item.create_sql)
                    });
                self.insert_entry(entry);
            }
            StateDiff::Retraction => {
                let entry = self.drop_item(item.id);
                let key = item.into_key_value().0;
                retractions.items.insert(key, entry);
            }
        }
        Ok(())
    }

    /// Builds the entry that a durable item addition inserts.
    ///
    /// `retraction` is the entry that the addition replaces, if any.
    fn plan_item_addition(
        &self,
        item: &mz_catalog::durable::Item,
        stmt: Option<Statement<Raw>>,
        retraction: Option<CatalogEntry>,
        local_expression_cache: &mut LocalExpressionCache,
    ) -> Result<CatalogEntry, AdapterError> {
        let mz_catalog::durable::Item {
            id,
            oid,
            global_id,
            schema_id,
            name,
            create_sql,
            owner_id,
            privileges,
            extra_versions,
            ephemeral_owner_session,
        } = item;

        // Temporary items live in the temporary schema of the owning
        // session's connection, not in the schema named by
        // `schema_id` (which is the temporary schema sentinel).
        // Updates for sessions not connected to this process are
        // filtered out in `apply_updates_inner`, so the mapping must
        // exist here.
        let conn_id = ephemeral_owner_session.map(|owner| {
            self.temporary_namespaces
                .conn_for_uuid(&owner)
                .cloned()
                .unwrap_or_else(|| {
                    panic!("no session record applied for temporary item owner {owner}")
                })
        });
        let name = match &conn_id {
            Some(_) => QualifiedItemName {
                qualifiers: ItemQualifiers {
                    database_spec: ResolvedDatabaseSpecifier::Ambient,
                    schema_spec: SchemaSpecifier::Temporary,
                },
                item: name.clone(),
            },
            None => {
                let schema = self.find_non_temp_schema(schema_id);
                QualifiedItemName {
                    qualifiers: ItemQualifiers {
                        database_spec: schema.database().clone(),
                        schema_spec: schema.id().clone(),
                    },
                    item: name.clone(),
                }
            }
        };
        let entry = match retraction {
            Some(mut retraction) => {
                assert_eq!(retraction.id, *id);

                // We only reparse the SQL if it's changed. Otherwise, we use the existing
                // item. This is a performance optimization and not needed for correctness.
                // This makes it difficult to use the `UpdateFrom` trait, but the structure
                // is still the same as the trait.
                if retraction.create_sql() != create_sql.as_str() {
                    let mut catalog_item = self.deserialize_item(
                        *global_id,
                        create_sql,
                        stmt,
                        extra_versions,
                        local_expression_cache,
                        Some(retraction.item),
                    )?;
                    if conn_id.is_some() {
                        // Have to patch up the item because parsing
                        // doesn't take into account temporary
                        // schemas/conn_id.
                        // NOTE(aljoscha): I don't like how we're patching
                        // this in here, but it's but one of the ways in
                        // which temporary items are a bit weird. So, here
                        // we are ...
                        catalog_item.set_conn_id(conn_id.clone());
                        // Deserializing replans the SQL, and the
                        // planner's canonical printing can differ from
                        // `create_sql`, for example when a feature flag
                        // changed how references are printed since
                        // `create_sql` was produced. Keep the exact
                        // input. A later op in the same transaction
                        // retracts this item by re-serializing it, and
                        // that retraction must cancel byte-for-byte
                        // against this addition during consolidation,
                        // else two retractions of the same id survive
                        // and applying them panics.
                        catalog_item.set_create_sql(create_sql.clone());
                    }
                    retraction.item = catalog_item;
                }

                retraction.id = *id;
                retraction.oid = *oid;
                retraction.name = name;
                retraction.owner_id = *owner_id;
                retraction.privileges = PrivilegeMap::from_mz_acl_items(privileges.clone());
                retraction
            }
            None => {
                let mut catalog_item = self.deserialize_item(
                    *global_id,
                    create_sql,
                    stmt,
                    extra_versions,
                    local_expression_cache,
                    None,
                )?;

                if conn_id.is_some() {
                    // See the patch-up comments on the reparse above.
                    catalog_item.set_conn_id(conn_id.clone());
                    catalog_item.set_create_sql(create_sql.clone());
                }

                CatalogEntry {
                    item: catalog_item,
                    referenced_by: Vec::new(),
                    used_by: Vec::new(),
                    id: *id,
                    oid: *oid,
                    name,
                    owner_id: *owner_id,
                    privileges: PrivilegeMap::from_mz_acl_items(privileges.clone()),
                }
            }
        };
        Ok(entry)
    }

    #[instrument(level = "debug")]
    fn apply_comment_update(
        &mut self,
        comment: mz_catalog::durable::Comment,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        match diff {
            StateDiff::Addition => {
                let prev = Arc::make_mut(&mut self.comments).update_comment(
                    comment.object_id,
                    comment.sub_component,
                    Some(comment.comment),
                );
                assert_eq!(
                    prev, None,
                    "values must be explicitly retracted before inserting a new value"
                );
            }
            StateDiff::Retraction => {
                let prev = Arc::make_mut(&mut self.comments).update_comment(
                    comment.object_id,
                    comment.sub_component,
                    None,
                );
                assert_eq!(
                    prev,
                    Some(comment.comment),
                    "retraction does not match existing value: ({:?}, {:?})",
                    comment.object_id,
                    comment.sub_component,
                );
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_source_references_update(
        &mut self,
        source_references: mz_catalog::durable::SourceReferences,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        match diff {
            StateDiff::Addition => {
                let prev = self
                    .source_references
                    .insert(source_references.source_id, source_references.into());
                assert!(
                    prev.is_none(),
                    "values must be explicitly retracted before inserting a new value: {prev:?}"
                );
            }
            StateDiff::Retraction => {
                let prev = self.source_references.remove(&source_references.source_id);
                assert!(
                    prev.is_some(),
                    "retraction for a non-existent existing value: {source_references:?}"
                );
            }
        }
    }

    #[instrument(level = "debug")]
    fn apply_storage_collection_metadata_update(
        &mut self,
        storage_collection_metadata: mz_catalog::durable::StorageCollectionMetadata,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        apply_inverted_lookup(
            &mut Arc::make_mut(&mut self.storage_metadata).collection_metadata,
            &storage_collection_metadata.id,
            storage_collection_metadata.shard,
            diff,
        );
    }

    #[instrument(level = "debug")]
    fn apply_unfinalized_shard_update(
        &mut self,
        unfinalized_shard: mz_catalog::durable::UnfinalizedShard,
        diff: StateDiff,
        _retractions: &mut InProgressRetractions,
    ) {
        match diff {
            StateDiff::Addition => {
                let newly_inserted = Arc::make_mut(&mut self.storage_metadata)
                    .unfinalized_shards
                    .insert(unfinalized_shard.shard);
                assert!(
                    newly_inserted,
                    "values must be explicitly retracted before inserting a new value: {unfinalized_shard:?}",
                );
            }
            StateDiff::Retraction => {
                let removed = Arc::make_mut(&mut self.storage_metadata)
                    .unfinalized_shards
                    .remove(&unfinalized_shard.shard);
                assert!(
                    removed,
                    "retraction does not match existing value: {unfinalized_shard:?}"
                );
            }
        }
    }

    /// Generate a list of `BuiltinTableUpdate`s that correspond to a single update made to the
    /// durable catalog.
    #[instrument(level = "debug")]
    pub(crate) fn generate_builtin_table_update(
        &self,
        kind: StateUpdateKind,
        diff: StateDiff,
    ) -> Vec<BuiltinTableUpdate<&'static BuiltinTable>> {
        let diff = diff.into();
        match kind {
            // mz_roles and mz_role_parameters are MaterializedViews backed by
            // mz_internal.mz_catalog_raw, so role rows do not produce builtin
            // table updates here.
            StateUpdateKind::Role(_) => Vec::new(),
            StateUpdateKind::RoleAuth(role_auth) => {
                vec![self.pack_role_auth_update(role_auth.role_id, diff)]
            }
            // mz_default_privileges and mz_system_privileges are MaterializedViews
            // backed by mz_internal.mz_catalog_raw, so privilege rows do not
            // produce builtin table updates here.
            StateUpdateKind::DefaultPrivilege(_) => Vec::new(),
            StateUpdateKind::SystemPrivilege(_) => Vec::new(),
            StateUpdateKind::SystemConfiguration(_) => Vec::new(),
            // mz_internal.mz_{cluster,replica}_system_parameters are
            // MaterializedViews backed by mz_internal.mz_catalog_raw, so the
            // durable scoped-configuration rows do not produce builtin table
            // updates here. (The in-memory working copy used for resolution is
            // maintained separately in `apply_*_system_configuration_update`.)
            StateUpdateKind::ClusterSystemConfiguration(_) => Vec::new(),
            StateUpdateKind::ReplicaSystemConfiguration(_) => Vec::new(),
            // mz_clusters and mz_cluster_schedules are MaterializedViews backed
            // by mz_internal.mz_catalog_raw, so cluster rows do not produce
            // builtin table updates here.
            StateUpdateKind::Cluster(_) => Vec::new(),
            // mz_cluster_replicas is a MaterializedView backed by
            // mz_internal.mz_catalog_raw.
            StateUpdateKind::ClusterReplica(_) => Vec::new(),
            StateUpdateKind::ClusterReplicaSize(size) => {
                Self::pack_replica_size_update(&size.name, &size.allocation, diff)
            }
            // The item relations are derived from the catalog, so items do
            // not produce builtin table updates here.
            StateUpdateKind::IntrospectionSourceIndex(_)
            | StateUpdateKind::SystemObjectMapping(_)
            | StateUpdateKind::Item(_) => Vec::new(),
            StateUpdateKind::Comment(_) => Vec::new(),
            StateUpdateKind::SourceReferences(_) => Vec::new(),
            // mz_audit_events is a MaterializedView backed by
            // mz_internal.mz_catalog_raw, so audit log rows do not produce
            // builtin table updates here.
            StateUpdateKind::AuditLog(_) => Vec::new(),
            StateUpdateKind::Database(_)
            | StateUpdateKind::Schema(_)
            | StateUpdateKind::NetworkPolicy(_)
            | StateUpdateKind::QueryPolicy(_)
            | StateUpdateKind::StorageCollectionMetadata(_)
            | StateUpdateKind::UnfinalizedShard(_) => Vec::new(),
        }
    }

    fn get_entry_mut(&mut self, id: &CatalogItemId) -> &mut CatalogEntry {
        self.entry_by_id
            .get_mut(id)
            .unwrap_or_else(|| panic!("catalog out of sync, missing id {id}"))
    }

    /// Set the optimized plan for the item identified by `id`.
    ///
    /// # Panics
    /// If the item is not an `Index`, `MaterializedView`, or `MetricSink`.
    pub(super) fn set_optimized_plan(
        &mut self,
        id: GlobalId,
        plan: DataflowDescription<mz_expr::OptimizedMirRelationExpr>,
    ) {
        let item_id = self.entry_by_global_id[&id];
        let entry = self.get_entry_mut(&item_id);
        match entry.item_mut() {
            CatalogItem::Index(idx) => idx.optimized_plan = Some(Arc::new(plan)),
            CatalogItem::MaterializedView(mv) => mv.optimized_plan = Some(Arc::new(plan)),
            CatalogItem::MetricSink(ms) => ms.optimized_plan = Some(Arc::new(plan)),
            other => panic!("set_optimized_plan called on {} ({:?})", id, other.typ()),
        }
    }

    /// Set the physical plan for the item identified by `id`.
    ///
    /// # Panics
    /// If the item is not an `Index`, `MaterializedView`, or `MetricSink`.
    pub(super) fn set_physical_plan(
        &mut self,
        id: GlobalId,
        plan: mz_compute_types::dataflows::LirDataflowDescription,
    ) {
        let item_id = self.entry_by_global_id[&id];
        let entry = self.get_entry_mut(&item_id);
        match entry.item_mut() {
            CatalogItem::Index(idx) => idx.physical_plan = Some(Arc::new(plan)),
            CatalogItem::MaterializedView(mv) => mv.physical_plan = Some(Arc::new(plan)),
            CatalogItem::MetricSink(ms) => ms.physical_plan = Some(Arc::new(plan)),
            other => panic!("set_physical_plan called on {} ({:?})", id, other.typ()),
        }
    }

    /// Set the `DataflowMetainfo` for the item identified by `id`.
    ///
    /// # Panics
    /// If the item is not an `Index`, `MaterializedView`, or `MetricSink`.
    pub(super) fn set_dataflow_metainfo(
        &mut self,
        id: GlobalId,
        metainfo: DataflowMetainfo<Arc<OptimizerNotice>>,
    ) {
        // Add entries to the `notices_by_dep_id` lookup map.
        for notice in metainfo.optimizer_notices.iter() {
            for dep_id in notice.dependencies.iter() {
                self.notices_by_dep_id
                    .entry(*dep_id)
                    .or_default()
                    .push(Arc::clone(notice));
            }
            if let Some(item_id) = notice.item_id {
                soft_assert_eq_or_log!(
                    item_id,
                    id,
                    "notice.item_id should match the id for whom we are saving the notice"
                );
            }
        }
        // Set the metainfo on the catalog object.
        let item_id = self.entry_by_global_id[&id];
        let entry = self.get_entry_mut(&item_id);
        match entry.item_mut() {
            CatalogItem::Index(idx) => idx.dataflow_metainfo = Some(metainfo),
            CatalogItem::MaterializedView(mv) => mv.dataflow_metainfo = Some(metainfo),
            CatalogItem::MetricSink(ms) => ms.dataflow_metainfo = Some(metainfo),
            other => panic!("set_dataflow_metainfo called on {} ({:?})", id, other.typ()),
        }
    }

    /// Clean up optimizer notices for the given dropped catalog entries.
    ///
    /// This extracts notices directly from the owned entries (which
    /// have already been removed from the catalog maps), cleans up
    /// the `notices_by_dep_id` reverse index, and removes notices
    /// from other (still-live) catalog objects that depended on the
    /// dropped items.
    ///
    /// Returns the set of all dropped notices for builtin table
    /// retraction.
    #[mz_ore::instrument(level = "trace")]
    pub(super) fn drop_optimizer_notices(
        &mut self,
        dropped_entries: Vec<CatalogEntry>,
    ) -> BTreeSet<Arc<OptimizerNotice>> {
        let mut dropped_notices = BTreeSet::new();
        let mut drop_ids = BTreeSet::new();

        // Extract notices directly from the owned dropped entries.
        for mut entry in dropped_entries {
            drop_ids.extend(entry.global_ids());
            if let Some(metainfo) = entry.item_mut().dataflow_metainfo_mut() {
                soft_assert_or_log!(
                    metainfo.optimizer_notices.iter().all_unique(),
                    "should have been pushed there by \
                     `push_optimizer_notice_dedup`"
                );
                for n in metainfo.optimizer_notices.drain(..) {
                    // Clean up notices_by_dep_id for this notice's
                    // dependencies.
                    for dep_id in n.dependencies.iter() {
                        if let Some(notices) = self.notices_by_dep_id.get_mut(dep_id) {
                            notices.retain(|x| &n != x);
                            if notices.is_empty() {
                                self.notices_by_dep_id.remove(dep_id);
                            }
                        }
                    }
                    dropped_notices.insert(n);
                }
            }
        }

        // Remove notices_by_dep_id entries keyed by the dropped IDs.
        // These are notices on OTHER items that depend on a dropped
        // item. We need to remove them from those items' metainfo.
        for id in &drop_ids {
            if let Some(notices) = self.notices_by_dep_id.remove(id) {
                for n in notices.into_iter() {
                    // Remove the notice from the catalog object it
                    // lives on (if that object still exists — it
                    // may have been dropped too, in which case the
                    // notice was already collected above).
                    if let Some(item_id) = n.item_id.as_ref() {
                        if let Some(entry) = self.try_get_entry_by_global_id(item_id) {
                            let catalog_item_id = entry.id();
                            let entry = self.get_entry_mut(&catalog_item_id);
                            if let Some(m) = entry.item_mut().dataflow_metainfo_mut() {
                                m.optimizer_notices.retain(|x| &n != x);
                            }
                        }
                    }
                    dropped_notices.insert(n);
                }
            }
        }

        // Clean up notices_by_dep_id entries for dependency IDs
        // that are NOT being dropped but had dropped notices.
        let todo_dep_ids: BTreeSet<GlobalId> = dropped_notices
            .iter()
            .flat_map(|n| n.dependencies.iter())
            .filter(|dep_id| !drop_ids.contains(dep_id))
            .copied()
            .collect();
        for id in todo_dep_ids {
            if let Some(notices) = self.notices_by_dep_id.get_mut(&id) {
                notices.retain(|n| !dropped_notices.contains(n));
                if notices.is_empty() {
                    self.notices_by_dep_id.remove(&id);
                }
            }
        }

        dropped_notices
    }

    fn get_schema_mut(
        &mut self,
        database_spec: &ResolvedDatabaseSpecifier,
        schema_spec: &SchemaSpecifier,
        conn_id: &ConnectionId,
    ) -> &mut Schema {
        // Keep in sync with `get_schemas`
        match (database_spec, schema_spec) {
            (ResolvedDatabaseSpecifier::Ambient, SchemaSpecifier::Temporary) => self
                .temporary_namespaces
                .schema_mut(conn_id)
                .expect("catalog out of sync"),
            (ResolvedDatabaseSpecifier::Ambient, SchemaSpecifier::Id(id)) => self
                .ambient_schemas_by_id
                .get_mut(id)
                .expect("catalog out of sync"),
            (ResolvedDatabaseSpecifier::Id(database_id), SchemaSpecifier::Id(schema_id)) => self
                .database_by_id
                .get_mut(database_id)
                .expect("catalog out of sync")
                .schemas_by_id
                .get_mut(schema_id)
                .expect("catalog out of sync"),
            (ResolvedDatabaseSpecifier::Id(_), SchemaSpecifier::Temporary) => {
                unreachable!("temporary schemas are in the ambient database")
            }
        }
    }

    /// Install builtin views to the catalog. This is its own function so that views can be
    /// optimized in parallel.
    ///
    /// The implementation is similar to `apply_updates_for_bootstrap` and determines dependency
    /// problems by sniffing out specific errors and then retrying once those dependencies are
    /// complete. This doesn't work for everything (casts, function implementations) so we also need
    /// to have a bucket for everything at the end. Additionally, because this executes in parellel,
    /// we must maintain a completed set otherwise races could result in orphaned views languishing
    /// in awaiting with nothing retriggering the attempt.
    #[instrument(name = "catalog::parse_views")]
    async fn parse_builtin_views(
        state: &mut CatalogState,
        builtin_views: Vec<(&'static BuiltinView, CatalogItemId, GlobalId)>,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
    ) {
        let (updates, additions): (Vec<_>, Vec<_>) =
            builtin_views
                .into_iter()
                .partition_map(|(view, item_id, gid)| {
                    match retractions.system_object_mappings.remove(&item_id) {
                        Some(entry) => Either::Left(entry),
                        None => Either::Right((view, item_id, gid)),
                    }
                });

        for entry in updates {
            // This implies that we updated the fingerprint for some builtin view. The retraction
            // was parsed, planned, and optimized using the compiled in definition, not the
            // definition from a previous version. So we can just stick the old entry back into the
            // catalog.
            state.insert_entry(entry);
        }

        let mut handles = Vec::new();
        let mut awaiting_id_dependencies: BTreeMap<CatalogItemId, Vec<CatalogItemId>> =
            BTreeMap::new();
        let mut awaiting_name_dependencies: BTreeMap<String, Vec<CatalogItemId>> = BTreeMap::new();
        // Some errors are due to the implementation of casts or SQL functions that depend on some
        // view. Instead of figuring out the exact view dependency, delay these until the end.
        let mut awaiting_all = Vec::new();
        // Completed views, needed to avoid race conditions.
        let mut completed_ids: BTreeSet<CatalogItemId> = BTreeSet::new();
        let mut completed_names: BTreeSet<String> = BTreeSet::new();

        // Avoid some reference lifetime issues by not passing `builtin` into the spawned task.
        let mut views: BTreeMap<CatalogItemId, (&BuiltinView, GlobalId)> = additions
            .into_iter()
            .map(|(view, item_id, gid)| (item_id, (view, gid)))
            .collect();

        let mut ready: VecDeque<CatalogItemId> = views.keys().cloned().collect();
        while !handles.is_empty() || !ready.is_empty() || !awaiting_all.is_empty() {
            if handles.is_empty() && ready.is_empty() {
                // Enqueue the views that were waiting for all the others.
                ready.extend(awaiting_all.drain(..));
            }

            // Spawn tasks for all ready views.
            if !ready.is_empty() {
                let spawn_state = Arc::new(state.clone());
                while let Some(id) = ready.pop_front() {
                    let (view, global_id) = views.get(&id).expect("must exist");
                    let global_id = *global_id;
                    let create_sql = view.create_sql();
                    // Views can't be versioned.
                    let versions = BTreeMap::new();

                    let span = info_span!(parent: None, "parse builtin view", name = view.name);
                    OpenTelemetryContext::obtain().attach_as_parent_to(&span);
                    let task_state = Arc::clone(&spawn_state);
                    let cached_expr = local_expression_cache.remove_cached_expression(&global_id);
                    let handle = mz_ore::task::spawn_blocking(
                        || "parse view",
                        move || {
                            span.in_scope(|| {
                                let res = task_state.parse_item_inner(
                                    global_id,
                                    &create_sql,
                                    None,
                                    &versions,
                                    None,
                                    false,
                                    None,
                                    cached_expr,
                                    None,
                                );
                                (id, global_id, res)
                            })
                        },
                    );
                    handles.push(handle);
                }
            }

            // Wait for a view to be ready.
            let (selected, _idx, remaining) = future::select_all(handles).await;
            handles = remaining;
            let (id, global_id, res) = selected;
            let mut insert_cached_expr = |cached_expr| {
                if let Some(cached_expr) = cached_expr {
                    local_expression_cache.insert_cached_expression(global_id, cached_expr);
                }
            };
            match res {
                Ok((item, uncached_expr)) => {
                    if let Some((uncached_expr, optimizer_features)) = uncached_expr {
                        local_expression_cache.insert_uncached_expression(
                            global_id,
                            uncached_expr,
                            optimizer_features,
                            RelationVersion::root(),
                        );
                    }
                    // Add item to catalog.
                    let (view, _gid) = views.remove(&id).expect("must exist");
                    let schema_id = state
                        .ambient_schemas_by_name
                        .get(view.schema)
                        .unwrap_or_else(|| panic!("unknown ambient schema: {}", view.schema));
                    let qname = QualifiedItemName {
                        qualifiers: ItemQualifiers {
                            database_spec: ResolvedDatabaseSpecifier::Ambient,
                            schema_spec: SchemaSpecifier::Id(*schema_id),
                        },
                        item: view.name.into(),
                    };
                    let mut acl_items = vec![rbac::owner_privilege(
                        mz_sql::catalog::ObjectType::View,
                        MZ_SYSTEM_ROLE_ID,
                    )];
                    acl_items.extend_from_slice(&view.access);

                    state.insert_item(
                        id,
                        view.oid,
                        qname,
                        item,
                        MZ_SYSTEM_ROLE_ID,
                        PrivilegeMap::from_mz_acl_items(acl_items),
                    );

                    // Enqueue any items waiting on this dependency.
                    let mut resolved_dependent_items = Vec::new();
                    if let Some(dependent_items) = awaiting_id_dependencies.remove(&id) {
                        resolved_dependent_items.extend(dependent_items);
                    }
                    let entry = state.get_entry(&id);
                    let full_name = state.resolve_full_name(entry.name(), None).to_string();
                    if let Some(dependent_items) = awaiting_name_dependencies.remove(&full_name) {
                        resolved_dependent_items.extend(dependent_items);
                    }
                    ready.extend(resolved_dependent_items);

                    completed_ids.insert(id);
                    completed_names.insert(full_name);
                }
                // If we were missing a dependency, wait for it to be added.
                Err((
                    AdapterError::PlanError(plan::PlanError::InvalidId(missing_dep)),
                    cached_expr,
                )) => {
                    insert_cached_expr(cached_expr);
                    if completed_ids.contains(&missing_dep) {
                        ready.push_back(id);
                    } else {
                        awaiting_id_dependencies
                            .entry(missing_dep)
                            .or_default()
                            .push(id);
                    }
                }
                // If we were missing a dependency, wait for it to be added.
                Err((
                    AdapterError::PlanError(plan::PlanError::Catalog(
                        SqlCatalogError::UnknownItem(missing_dep),
                    )),
                    cached_expr,
                )) => {
                    insert_cached_expr(cached_expr);
                    match CatalogItemId::from_str(&missing_dep) {
                        Ok(missing_dep) => {
                            if completed_ids.contains(&missing_dep) {
                                ready.push_back(id);
                            } else {
                                awaiting_id_dependencies
                                    .entry(missing_dep)
                                    .or_default()
                                    .push(id);
                            }
                        }
                        Err(_) => {
                            if completed_names.contains(&missing_dep) {
                                ready.push_back(id);
                            } else {
                                awaiting_name_dependencies
                                    .entry(missing_dep)
                                    .or_default()
                                    .push(id);
                            }
                        }
                    }
                }
                Err((
                    AdapterError::PlanError(plan::PlanError::InvalidCast { .. }),
                    cached_expr,
                )) => {
                    insert_cached_expr(cached_expr);
                    awaiting_all.push(id);
                }
                Err((e, _)) => {
                    let (bad_view, _gid) = views.get(&id).expect("must exist");
                    panic!(
                        "internal error: failed to load bootstrap view:\n\
                            {name}\n\
                            error:\n\
                            {e:?}\n\n\
                            Make sure that the schema name is specified in the builtin view's create sql statement.
                            ",
                        name = bad_view.name,
                    )
                }
            }
        }

        assert!(awaiting_id_dependencies.is_empty());
        assert!(
            awaiting_name_dependencies.is_empty(),
            "awaiting_name_dependencies: {awaiting_name_dependencies:?}"
        );
        assert!(awaiting_all.is_empty());
        assert!(views.is_empty());
    }

    /// Applies `updates`, which must all add non-temporary items that replace no in-progress
    /// retraction, planning in parallel the items whose dependencies are already applied.
    ///
    /// Leaves the same state and returns the same updates, in the same order, as
    /// [`CatalogState::apply_updates_inner`], and panics like it on invalid SQL.
    async fn apply_item_additions_in_waves(
        &mut self,
        updates: Vec<StateUpdate>,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        parsed_items: &mut ParsedItemCache,
        stats: &mut WaveStats,
    ) -> (
        Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
        Vec<ParsedStateUpdate>,
    ) {
        fn durable_item(update: &StateUpdate) -> &mz_catalog::durable::Item {
            match &update.kind {
                StateUpdateKind::Item(item) => item,
                kind => unreachable!("not an item: {kind:?}"),
            }
        }

        let start = Instant::now();
        let position_by_id: BTreeMap<_, _> = updates
            .iter()
            .enumerate()
            .map(|(pos, update)| (durable_item(update).id, pos))
            .collect();

        // An item's wave is one more than the highest wave of the other batch items that its SQL
        // references by ID. Items that the waves cannot apply like the sequential path go to a
        // sequential tail instead: replacements, because the replacement check scans the target's
        // `used_by`, which a same-wave replacement has not joined yet, and every item of a batch
        // that is not sorted by dependency.
        let mut stmts = Vec::with_capacity(updates.len());
        let mut deps = Vec::with_capacity(updates.len());
        let mut wave_of = Vec::with_capacity(updates.len());
        let mut waves: Vec<Vec<usize>> = Vec::new();
        let mut in_tail = vec![false; updates.len()];
        let mut sorted = true;
        for (pos, update) in updates.iter().enumerate() {
            let item = durable_item(update);
            let stmt = parsed_items.take(&item.id, &item.create_sql).or_else(|| {
                mz_sql::parse::parse(&item.create_sql)
                    .ok()
                    .map(|stmts| stmts.into_element().ast)
            });
            let mut item_deps = Vec::new();
            if let Some(stmt) = &stmt {
                for id in collect_item_references(stmt).ids {
                    match id.parse().ok().and_then(|id| position_by_id.get(&id)) {
                        Some(&dep) if dep < pos => item_deps.push(dep),
                        Some(&dep) if dep > pos => {
                            soft_panic_or_log!("{} references {id}, which follows it", item.id);
                            sorted = false;
                        }
                        // The item itself, or an item outside the batch.
                        _ => {}
                    }
                }
                in_tail[pos] = matches!(
                    stmt,
                    Statement::CreateMaterializedView(mv) if mv.replacement_for.is_some()
                );
            }
            let wave = item_deps
                .iter()
                .map(|dep| wave_of[*dep] + 1)
                .max()
                .unwrap_or(0);
            if waves.len() <= wave {
                waves.resize_with(wave + 1, Vec::new);
            }
            waves[wave].push(pos);
            wave_of.push(wave);
            deps.push(item_deps);
            stmts.push(stmt);
        }
        if !sorted {
            in_tail.fill(true);
        }

        // Each wave is planned against a snapshot of the state that the earlier waves built. An
        // item that fails to plan, or that depends on an item in the tail, goes to the tail.
        let parallelism = std::thread::available_parallelism().map_or(1, |n| n.get());
        let mut updates: Vec<_> = updates.into_iter().map(Some).collect();
        let mut outputs: Vec<_> = iter::repeat_with(|| (Vec::new(), Vec::new()))
            .take(updates.len())
            .collect();
        let mut failed = vec![false; updates.len()];
        let mut waves_planned = 0;
        for wave in waves {
            let mut chunks: Vec<Vec<_>> = iter::repeat_with(Vec::new).take(parallelism).collect();
            let mut planning = 0;
            for pos in wave {
                if in_tail[pos] || deps[pos].iter().any(|dep| in_tail[*dep]) {
                    in_tail[pos] = true;
                    continue;
                }
                let update = updates[pos].take().expect("not applied yet");
                chunks[planning % parallelism].push((pos, update, stmts[pos].take()));
                planning += 1;
            }
            if planning == 0 {
                continue;
            }
            waves_planned += 1;

            let snapshot = Arc::new(self.clone());
            let handles: Vec<_> = chunks
                .into_iter()
                .filter(|chunk| !chunk.is_empty())
                .map(|chunk| {
                    let snapshot = Arc::clone(&snapshot);
                    let mut cache = local_expression_cache.split_off(
                        chunk
                            .iter()
                            .map(|(_, update, _)| durable_item(update).global_id),
                    );
                    let span = tracing::Span::current();
                    mz_ore::task::spawn_blocking(
                        || "plan catalog items",
                        move || {
                            span.in_scope(|| {
                                let planned: Vec<_> = chunk
                                    .into_iter()
                                    .map(|(pos, update, stmt)| {
                                        let entry = snapshot.plan_item_addition(
                                            durable_item(&update),
                                            stmt,
                                            None,
                                            &mut cache,
                                        );
                                        (pos, update, entry)
                                    })
                                    .collect();
                                (planned, cache)
                            })
                        },
                    )
                })
                .collect();
            let mut planned = Vec::new();
            for (chunk, cache) in future::join_all(handles).await {
                local_expression_cache.merge(cache);
                planned.extend(chunk);
            }
            // Mutating the state while the snapshot shares it would copy the shared parts.
            drop(snapshot);

            planned.sort_by_key(|(pos, _, _)| *pos);
            for (pos, update, entry) in planned {
                match entry {
                    Ok(entry) => {
                        // What `apply_updates_inner` does for an addition.
                        self.insert_entry(entry);
                        let builtin_table_updates =
                            self.generate_builtin_table_update(update.kind.clone(), update.diff);
                        let catalog_updates =
                            parsed_state_updates::parse_state_update(self, update);
                        outputs[pos] =
                            (builtin_table_updates, catalog_updates.into_iter().collect());
                    }
                    Err(_) => {
                        updates[pos] = Some(update);
                        in_tail[pos] = true;
                        failed[pos] = true;
                    }
                }
            }
        }

        // The tail applies its items in batch order after the waves. Every in-batch dependency of
        // a tail item is a wave item or an earlier tail item, so it plans like the sequential path
        // and panics with its message on invalid SQL.
        let mut tail = 0;
        for pos in (0..updates.len()).filter(|pos| in_tail[*pos]) {
            let update = updates[pos].take().expect("not applied yet");
            let id = durable_item(&update).id;
            if let Some(stmt) = stmts[pos].take() {
                parsed_items.insert(id, durable_item(&update).create_sql.clone(), stmt);
            }
            outputs[pos] = self
                .apply_updates_inner(
                    vec![update],
                    retractions,
                    local_expression_cache,
                    parsed_items,
                )
                .expect("corrupt catalog");
            soft_assert_or_log!(
                !failed[pos],
                "{id} failed to plan in its wave but planned in the tail"
            );
            tail += 1;
        }

        // Inserting in wave order appended each item to its dependencies' `referenced_by` and
        // `used_by` out of batch order, which `DROP` reads. Put them back in batch order, after
        // the dependents from earlier batches.
        let mut dependencies = BTreeSet::new();
        for id in position_by_id.keys() {
            let entry = self.get_entry(id);
            dependencies.extend(entry.references().items().copied());
            dependencies.extend(entry.uses());
        }
        let batch_order = |id: &CatalogItemId| position_by_id.get(id).map_or(0, |pos| pos + 1);
        for id in dependencies {
            if let Some(entry) = self.entry_by_id.get_mut(&id) {
                entry.referenced_by.sort_by_key(batch_order);
                entry.used_by.sort_by_key(batch_order);
            }
        }

        info!(
            items = position_by_id.len(),
            waves = waves_planned,
            tail,
            elapsed = ?start.elapsed(),
            "planned catalog items in waves",
        );
        stats.items += position_by_id.len();
        stats.waves += waves_planned;
        stats.tail += tail;

        let (builtin_table_updates, catalog_updates): (Vec<_>, Vec<_>) =
            outputs.into_iter().unzip();
        (
            builtin_table_updates.into_iter().flatten().collect(),
            catalog_updates.into_iter().flatten().collect(),
        )
    }

    /// Associates a name, `CatalogItemId`, and entry.
    fn insert_entry(&mut self, entry: CatalogEntry) {
        if !entry.id.is_system() {
            if let Some(cluster_id) = entry.item.cluster_id() {
                self.clusters_by_id
                    .get_mut(&cluster_id)
                    .expect("catalog out of sync")
                    .bound_objects
                    .insert(entry.id);
            };
        }

        for u in entry.references().items() {
            match self.entry_by_id.get_mut(u) {
                Some(metadata) => metadata.referenced_by.push(entry.id()),
                None => panic!(
                    "Catalog: missing dependent catalog item {} while installing {}",
                    u,
                    self.resolve_full_name(entry.name(), entry.conn_id())
                ),
            }
        }
        for u in entry.uses() {
            // Ignore self for self-referential tasks (e.g. Continual Tasks), if
            // present.
            if u == entry.id() {
                continue;
            }
            match self.entry_by_id.get_mut(&u) {
                Some(metadata) => metadata.used_by.push(entry.id()),
                None => panic!(
                    "Catalog: missing dependent catalog item {} while installing {}",
                    u,
                    self.resolve_full_name(entry.name(), entry.conn_id())
                ),
            }
        }
        for gid in entry.item.global_ids() {
            self.entry_by_global_id.insert(gid, entry.id());
        }
        let conn_id = entry.item().conn_id().unwrap_or(&SYSTEM_CONN_ID);
        // Lazily create the temporary schema if this is a temporary item and the schema
        // doesn't exist yet.
        if entry.name().qualifiers.schema_spec == SchemaSpecifier::Temporary {
            self.temporary_namespaces
                .ensure_schema(conn_id, entry.owner_id);
        }
        let schema = self.get_schema_mut(
            &entry.name().qualifiers.database_spec,
            &entry.name().qualifiers.schema_spec,
            conn_id,
        );

        let prev_id = match entry.item() {
            CatalogItem::Func(_) => schema
                .functions
                .insert(entry.name().item.clone(), entry.id()),
            CatalogItem::Type(_) => schema.types.insert(entry.name().item.clone(), entry.id()),
            _ => schema.items.insert(entry.name().item.clone(), entry.id()),
        };

        assert!(
            prev_id.is_none(),
            "builtin name collision on {:?}",
            entry.name().item.clone()
        );

        self.entry_by_id.insert(entry.id(), entry.clone());
    }

    /// Associates a name, [`CatalogItemId`], and entry.
    fn insert_item(
        &mut self,
        id: CatalogItemId,
        oid: u32,
        name: QualifiedItemName,
        item: CatalogItem,
        owner_id: RoleId,
        privileges: PrivilegeMap,
    ) {
        let entry = CatalogEntry {
            item,
            name,
            id,
            oid,
            used_by: Vec::new(),
            referenced_by: Vec::new(),
            owner_id,
            privileges,
        };

        self.insert_entry(entry);
    }

    #[mz_ore::instrument(level = "trace")]
    fn drop_item(&mut self, id: CatalogItemId) -> CatalogEntry {
        let metadata = self.entry_by_id.remove(&id).expect("catalog out of sync");
        for u in metadata.references().items() {
            if let Some(dep_metadata) = self.entry_by_id.get_mut(u) {
                dep_metadata.referenced_by.retain(|u| *u != metadata.id())
            }
        }
        for u in metadata.uses() {
            if let Some(dep_metadata) = self.entry_by_id.get_mut(&u) {
                dep_metadata.used_by.retain(|u| *u != metadata.id())
            }
        }
        for gid in metadata.global_ids() {
            self.entry_by_global_id.remove(&gid);
        }

        let conn_id = metadata.item().conn_id().unwrap_or(&SYSTEM_CONN_ID);
        let schema = self.get_schema_mut(
            &metadata.name().qualifiers.database_spec,
            &metadata.name().qualifiers.schema_spec,
            conn_id,
        );
        if metadata.item_type() == CatalogItemType::Type {
            schema
                .types
                .remove(&metadata.name().item)
                .expect("catalog out of sync");
        } else {
            // Functions would need special handling, but we don't yet support
            // dropping functions.
            assert_ne!(metadata.item_type(), CatalogItemType::Func);

            schema
                .items
                .remove(&metadata.name().item)
                .expect("catalog out of sync");
        };

        if !id.is_system() {
            if let Some(cluster_id) = metadata.item().cluster_id() {
                assert!(
                    self.clusters_by_id
                        .get_mut(&cluster_id)
                        .expect("catalog out of sync")
                        .bound_objects
                        .remove(&id),
                    "catalog out of sync"
                );
            }
        }

        metadata
    }

    fn insert_introspection_source_index(
        &mut self,
        cluster_id: ClusterId,
        log: &'static BuiltinLog,
        item_id: CatalogItemId,
        global_id: GlobalId,
        oid: u32,
    ) {
        let (index_name, index) =
            self.create_introspection_source_index(cluster_id, log, global_id);
        self.insert_item(
            item_id,
            oid,
            index_name,
            index,
            MZ_SYSTEM_ROLE_ID,
            PrivilegeMap::default(),
        );
    }

    fn create_introspection_source_index(
        &self,
        cluster_id: ClusterId,
        log: &'static BuiltinLog,
        global_id: GlobalId,
    ) -> (QualifiedItemName, CatalogItem) {
        let source_name = FullItemName {
            database: RawDatabaseSpecifier::Ambient,
            schema: log.schema.into(),
            item: log.name.into(),
        };
        let index_name = format!("{}_{}_primary_idx", log.name, cluster_id);
        let mut index_name = QualifiedItemName {
            qualifiers: ItemQualifiers {
                database_spec: ResolvedDatabaseSpecifier::Ambient,
                schema_spec: SchemaSpecifier::Id(self.get_mz_introspection_schema_id()),
            },
            item: index_name.clone(),
        };
        index_name = self.find_available_name(index_name, &SYSTEM_CONN_ID);
        let index_item_name = index_name.item.clone();
        let (log_item_id, log_global_id) = self.resolve_builtin_log(log);
        let index = CatalogItem::Index(Index {
            global_id,
            on: log_global_id,
            keys: log
                .variant
                .index_by()
                .into_iter()
                .map(MirScalarExpr::column)
                .collect(),
            create_sql: index_sql(
                index_item_name,
                cluster_id,
                source_name,
                &log.variant.desc(),
                &log.variant.index_by(),
            ),
            conn_id: None,
            resolved_ids: [(log_item_id, log_global_id)].into_iter().collect(),
            function_body_ids: ResolvedIds::empty(),
            cluster_id,
            is_retained_metrics_object: false,
            custom_logical_compaction_window: None,
            optimized_plan: None,
            physical_plan: None,
            dataflow_metainfo: None,
        });
        (index_name, index)
    }

    /// Insert system configuration `name` with `value`.
    ///
    /// Return a `bool` value indicating whether the configuration was modified
    /// by the call.
    fn insert_system_configuration(&mut self, name: &str, value: VarInput) -> Result<bool, Error> {
        Ok(Arc::make_mut(&mut self.system_configuration).set(name, value)?)
    }

    /// Reset system configuration `name`.
    ///
    /// Return a `bool` value indicating whether the configuration was modified
    /// by the call.
    fn remove_system_configuration(&mut self, name: &str) -> Result<bool, Error> {
        Ok(Arc::make_mut(&mut self.system_configuration).reset(name)?)
    }
}

/// Sort [`StateUpdate`]s in dependency order.
///
/// # Panics
///
/// This function assumes that all provided `updates` have the same timestamp and will panic
/// otherwise. It also requires that the provided `updates` are consolidated, i.e. all contained
/// `StateUpdateKinds` are unique.
fn sort_updates(updates: Vec<StateUpdate>, parsed_items: &ParsedItemCache) -> Vec<StateUpdate> {
    fn push_update<T>(
        update: T,
        diff: StateDiff,
        retractions: &mut Vec<T>,
        additions: &mut Vec<T>,
    ) {
        match diff {
            StateDiff::Retraction => retractions.push(update),
            StateDiff::Addition => additions.push(update),
        }
    }

    soft_assert_no_log!(
        updates.iter().map(|update| update.ts).all_equal(),
        "all timestamps should be equal: {updates:?}"
    );
    soft_assert_no_log!(
        {
            let mut dedup = BTreeSet::new();
            updates.iter().all(|update| dedup.insert(&update.kind))
        },
        "updates should be consolidated: {updates:?}"
    );

    // Partition updates by type so that we can weave different update types into the right spots.
    let mut pre_cluster_retractions = Vec::new();
    let mut pre_cluster_additions = Vec::new();
    let mut cluster_retractions = Vec::new();
    let mut cluster_additions = Vec::new();
    let mut builtin_item_updates = Vec::new();
    let mut item_retractions = Vec::new();
    let mut item_additions = Vec::new();
    let mut post_item_retractions = Vec::new();
    let mut post_item_additions = Vec::new();
    for update in updates {
        let diff = update.diff.clone();
        match update.kind {
            StateUpdateKind::Role(_)
            | StateUpdateKind::RoleAuth(_)
            | StateUpdateKind::Database(_)
            | StateUpdateKind::Schema(_)
            | StateUpdateKind::DefaultPrivilege(_)
            | StateUpdateKind::SystemPrivilege(_)
            | StateUpdateKind::SystemConfiguration(_)
            | StateUpdateKind::QueryPolicy(_)
            | StateUpdateKind::NetworkPolicy(_)
            | StateUpdateKind::ClusterReplicaSize(_) => push_update(
                update,
                diff,
                &mut pre_cluster_retractions,
                &mut pre_cluster_additions,
            ),
            StateUpdateKind::Cluster(_)
            | StateUpdateKind::ClusterSystemConfiguration(_)
            | StateUpdateKind::IntrospectionSourceIndex(_)
            | StateUpdateKind::ClusterReplica(_)
            | StateUpdateKind::ReplicaSystemConfiguration(_) => push_update(
                update,
                diff,
                &mut cluster_retractions,
                &mut cluster_additions,
            ),
            StateUpdateKind::SystemObjectMapping(system_object_mapping) => {
                builtin_item_updates.push((system_object_mapping, update.ts, update.diff))
            }
            StateUpdateKind::Item(item) => push_update(
                (item, update.ts, update.diff),
                diff,
                &mut item_retractions,
                &mut item_additions,
            ),
            StateUpdateKind::Comment(_)
            | StateUpdateKind::SourceReferences(_)
            | StateUpdateKind::AuditLog(_)
            | StateUpdateKind::StorageCollectionMetadata(_)
            | StateUpdateKind::UnfinalizedShard(_) => push_update(
                update,
                diff,
                &mut post_item_retractions,
                &mut post_item_additions,
            ),
        }
    }

    // Sort builtin item updates by dependency. The builtin definition order must be a dependency
    // order, so we can use that to avoid a more expensive topo sorting.
    let builtin_item_updates = builtin_item_updates
        .into_iter()
        .map(|(system_object_mapping, ts, diff)| {
            let idx = BUILTIN_LOOKUP
                .get(&system_object_mapping.description)
                .expect("missing builtin")
                .0;
            (idx, system_object_mapping, ts, diff)
        })
        .sorted_by_key(|(idx, _, _, _)| *idx)
        .map(|(_, system_object_mapping, ts, diff)| (system_object_mapping, ts, diff));

    // Partition builtins based on whether or not they should be applied before or after clusters.
    // Clusters depend on sources (introspection logs), so sources need to be applied first.
    // Everything else can be applied after clusters.
    let mut builtin_source_retractions = Vec::new();
    let mut builtin_source_additions = Vec::new();
    let mut other_builtin_retractions = Vec::new();
    let mut other_builtin_additions = Vec::new();
    for (builtin_item_update, ts, diff) in builtin_item_updates {
        let object_type = builtin_item_update.description.object_type;
        let update = StateUpdate {
            kind: StateUpdateKind::SystemObjectMapping(builtin_item_update),
            ts,
            diff,
        };
        if object_type == CatalogItemType::Source {
            push_update(
                update,
                diff,
                &mut builtin_source_retractions,
                &mut builtin_source_additions,
            );
        } else {
            push_update(
                update,
                diff,
                &mut other_builtin_retractions,
                &mut other_builtin_additions,
            );
        }
    }

    /// Sort items by their dependencies using topological sort.
    ///
    /// # Panics
    ///
    /// This function requires that all provided items have unique item IDs.
    fn sort_items_topological(
        items: &mut Vec<(mz_catalog::durable::Item, Timestamp, StateDiff)>,
        parsed_items: &ParsedItemCache,
    ) {
        tracing::debug!(?items, "sorting items by dependencies");

        let key_fn = |item: &(mz_catalog::durable::Item, _, _)| item.0.id;
        let dependencies_fn = |item: &(mz_catalog::durable::Item, _, _)| {
            let parsed;
            let statement = match parsed_items.get(&item.0.id, &item.0.create_sql) {
                Some(statement) => statement,
                None => {
                    parsed = mz_sql::parse::parse(&item.0.create_sql)
                        .expect("valid create_sql")
                        .into_element()
                        .ast;
                    &parsed
                }
            };
            mz_sql::names::dependencies(statement).expect("failed to find dependencies of item")
        };
        sort_topological(items, key_fn, dependencies_fn);
    }

    /// Sort item updates by dependency.
    ///
    /// First we group items into groups that are totally ordered by dependency. For example, when
    /// sorting all items by dependency we know that all tables can come after all sources, because
    /// a source can never depend on a table. Second, we sort the items in each group in
    /// topological order, or by ID, depending on the type.
    ///
    /// It used to be the case that the ID order of ALL items matched the dependency order. However,
    /// certain migrations shuffled item IDs around s.t. this was no longer true. A much better
    /// approach would be to investigate each item, discover their exact dependencies, and then
    /// perform a topological sort. This is non-trivial because we only have the CREATE SQL of each
    /// item here. Within the SQL the dependent items are sometimes referred to by ID and sometimes
    /// referred to by name.
    ///
    /// The logic of this function should match [`sort_temp_item_updates`].
    fn sort_item_updates(
        item_updates: Vec<(mz_catalog::durable::Item, Timestamp, StateDiff)>,
        parsed_items: &ParsedItemCache,
    ) -> VecDeque<(mz_catalog::durable::Item, Timestamp, StateDiff)> {
        // Partition items into groups s.t. each item in one group has a predefined order with all
        // items in other groups. For example, all sinks are ordered greater than all tables.
        let mut types = Vec::new();
        // N.B. Functions can depend on system tables, but not user tables.
        // TODO(udf): This will change when UDFs are supported.
        let mut funcs = Vec::new();
        let mut secrets = Vec::new();
        let mut connections = Vec::new();
        let mut sources = Vec::new();
        let mut tables = Vec::new();
        let mut derived_items = Vec::new();
        let mut sinks = Vec::new();
        for update in item_updates {
            match update.0.item_type() {
                CatalogItemType::Type => types.push(update),
                CatalogItemType::Func => funcs.push(update),
                CatalogItemType::Secret => secrets.push(update),
                CatalogItemType::Connection => connections.push(update),
                CatalogItemType::Source => sources.push(update),
                CatalogItemType::Table => tables.push(update),
                CatalogItemType::View
                | CatalogItemType::MaterializedView
                | CatalogItemType::Index
                | CatalogItemType::MetricSink => derived_items.push(update),
                CatalogItemType::Sink => sinks.push(update),
            }
        }

        // For some groups, the items in them can depend on each other and can be `ALTER`ed so that
        // an item ends up depending on an item with a greater ID. Thus we need to perform
        // topological sort for these groups.
        sort_items_topological(&mut connections, parsed_items);
        sort_items_topological(&mut derived_items, parsed_items);

        // Other groups we can simply sort by ID.
        for group in [
            &mut types,
            &mut funcs,
            &mut secrets,
            &mut sources,
            &mut tables,
            &mut sinks,
        ] {
            group.sort_by_key(|(item, _, _)| item.id);
        }

        iter::empty()
            .chain(types)
            .chain(funcs)
            .chain(secrets)
            .chain(connections)
            .chain(sources)
            .chain(tables)
            .chain(derived_items)
            .chain(sinks)
            .collect()
    }

    // Temporary and non-temporary items sort together: the type groups order
    // cross-type dependencies and the topological sorts order dependencies
    // within a group, regardless of which items are temporary.
    fn into_state_updates(
        item_updates: VecDeque<(mz_catalog::durable::Item, Timestamp, StateDiff)>,
    ) -> Vec<StateUpdate> {
        item_updates
            .into_iter()
            .map(|(item, ts, diff)| StateUpdate {
                kind: StateUpdateKind::Item(item),
                ts,
                diff,
            })
            .collect()
    }
    let item_retractions = into_state_updates(sort_item_updates(item_retractions, parsed_items));
    let item_additions = into_state_updates(sort_item_updates(item_additions, parsed_items));

    // Put everything back together.
    iter::empty()
        // All retractions must be reversed.
        .chain(post_item_retractions.into_iter().rev())
        .chain(item_retractions.into_iter().rev())
        .chain(other_builtin_retractions.into_iter().rev())
        .chain(cluster_retractions.into_iter().rev())
        .chain(builtin_source_retractions.into_iter().rev())
        .chain(pre_cluster_retractions.into_iter().rev())
        .chain(pre_cluster_additions)
        .chain(builtin_source_additions)
        .chain(cluster_additions)
        .chain(other_builtin_additions)
        .chain(item_additions)
        .chain(post_item_additions)
        .collect()
}

/// Groups of updates of certain types are applied in batches to improve
/// performance. A constraint is that updates must be applied in order. This
/// process is modeled as a state machine that batches then applies groups of
/// updates.
enum ApplyState {
    /// Additions of builtin views.
    BuiltinViewAdditions(Vec<(&'static BuiltinView, CatalogItemId, GlobalId)>),
    /// Item updates that aren't builtin view additions.
    ///
    /// This contains all updates whose application requires calling
    /// `parse_item` and thus toggling the `enable_for_item_parsing` feature
    /// flags.
    Items(Vec<StateUpdate>),
    /// All other updates.
    Updates(Vec<StateUpdate>),
}

impl ApplyState {
    fn new(update: StateUpdate) -> Self {
        use StateUpdateKind::*;
        match &update.kind {
            SystemObjectMapping(som)
                if som.description.object_type == CatalogItemType::View
                    && update.diff == StateDiff::Addition =>
            {
                let view_addition = lookup_builtin_view_addition(som.clone());
                Self::BuiltinViewAdditions(vec![view_addition])
            }

            IntrospectionSourceIndex(_) | SystemObjectMapping(_) | Item(_) => {
                Self::Items(vec![update])
            }

            Role(_)
            | RoleAuth(_)
            | Database(_)
            | Schema(_)
            | DefaultPrivilege(_)
            | SystemPrivilege(_)
            | SystemConfiguration(_)
            | ClusterSystemConfiguration(_)
            | ReplicaSystemConfiguration(_)
            | Cluster(_)
            | NetworkPolicy(_)
            | ClusterReplicaSize(_)
            | QueryPolicy(_)
            | ClusterReplica(_)
            | SourceReferences(_)
            | Comment(_)
            | AuditLog(_)
            | StorageCollectionMetadata(_)
            | UnfinalizedShard(_) => Self::Updates(vec![update]),
        }
    }

    /// Apply all updates that have been batched in `self`.
    ///
    /// We make sure to enable all "enable_for_item_parsing" feature flags when applying item
    /// updates during bootstrap. See [`CatalogState::with_enable_for_item_parsing`] for more
    /// details.
    async fn apply(
        self,
        state: &mut CatalogState,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        planning: &mut OpenItemPlanning,
    ) -> (
        Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
        Vec<ParsedStateUpdate>,
    ) {
        match self {
            Self::BuiltinViewAdditions(builtin_view_additions) => {
                let restore = Arc::clone(&state.system_configuration);
                Arc::make_mut(&mut state.system_configuration).enable_for_item_parsing();
                CatalogState::parse_builtin_views(
                    state,
                    builtin_view_additions,
                    retractions,
                    local_expression_cache,
                )
                .await;
                state.system_configuration = restore;
                (Vec::new(), Vec::new())
            }
            Self::Items(updates)
                if planning.in_waves
                    && retractions.items.is_empty()
                    && updates.iter().all(|update| match &update.kind {
                        StateUpdateKind::Item(item) => {
                            update.diff == StateDiff::Addition
                                && item.ephemeral_owner_session.is_none()
                        }
                        _ => false,
                    }) =>
            {
                let restore = Arc::clone(&state.system_configuration);
                Arc::make_mut(&mut state.system_configuration).enable_for_item_parsing();
                let updates = state
                    .apply_item_additions_in_waves(
                        updates,
                        retractions,
                        local_expression_cache,
                        &mut planning.parsed_items,
                        &mut planning.wave_stats,
                    )
                    .await;
                state.system_configuration = restore;
                updates
            }
            Self::Items(updates) => state.with_enable_for_item_parsing(|state| {
                state
                    .apply_updates_inner(
                        updates,
                        retractions,
                        local_expression_cache,
                        &mut planning.parsed_items,
                    )
                    .expect("corrupt catalog")
            }),
            Self::Updates(updates) => state
                .apply_updates_inner(
                    updates,
                    retractions,
                    local_expression_cache,
                    &mut planning.parsed_items,
                )
                .expect("corrupt catalog"),
        }
    }

    async fn step(
        self,
        next: Self,
        state: &mut CatalogState,
        retractions: &mut InProgressRetractions,
        local_expression_cache: &mut LocalExpressionCache,
        planning: &mut OpenItemPlanning,
    ) -> (
        Self,
        (
            Vec<BuiltinTableUpdate<&'static BuiltinTable>>,
            Vec<ParsedStateUpdate>,
        ),
    ) {
        match (self, next) {
            (
                Self::BuiltinViewAdditions(mut builtin_view_additions),
                Self::BuiltinViewAdditions(next_builtin_view_additions),
            ) => {
                // Continue batching builtin view additions.
                builtin_view_additions.extend(next_builtin_view_additions);
                (
                    Self::BuiltinViewAdditions(builtin_view_additions),
                    (Vec::new(), Vec::new()),
                )
            }
            (Self::Items(mut updates), Self::Items(next_updates)) => {
                // Continue batching item updates.
                updates.extend(next_updates);
                (Self::Items(updates), (Vec::new(), Vec::new()))
            }
            (Self::Updates(mut updates), Self::Updates(next_updates)) => {
                // Continue batching updates.
                updates.extend(next_updates);
                (Self::Updates(updates), (Vec::new(), Vec::new()))
            }
            (apply_state, next_apply_state) => {
                // Apply the current batch and start batching new apply state.
                let updates = apply_state
                    .apply(state, retractions, local_expression_cache, planning)
                    .await;
                (next_apply_state, updates)
            }
        }
    }
}

/// Trait abstracting over map operations needed by [`apply_inverted_lookup`] and
/// [`apply_with_update`]. Both [`BTreeMap`] and [`imbl::OrdMap`] implement this.
trait MutableMap<K, V> {
    fn insert(&mut self, key: K, value: V) -> Option<V>;
    fn remove(&mut self, key: &K) -> Option<V>;
}

impl<K: Ord, V> MutableMap<K, V> for BTreeMap<K, V> {
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        BTreeMap::insert(self, key, value)
    }
    fn remove(&mut self, key: &K) -> Option<V> {
        BTreeMap::remove(self, key)
    }
}

impl<K: Ord + Clone, V: Clone> MutableMap<K, V> for imbl::OrdMap<K, V> {
    fn insert(&mut self, key: K, value: V) -> Option<V> {
        imbl::OrdMap::insert(self, key, value)
    }
    fn remove(&mut self, key: &K) -> Option<V> {
        imbl::OrdMap::remove(self, key)
    }
}

/// Helper method to updated inverted lookup maps. The keys are generally names and the values are
/// generally IDs.
///
/// Importantly, when retracting it's expected that the existing value will match `value` exactly.
fn apply_inverted_lookup<K, V>(map: &mut impl MutableMap<K, V>, key: &K, value: V, diff: StateDiff)
where
    K: Ord + Clone + Debug,
    V: PartialEq + Debug,
{
    match diff {
        StateDiff::Retraction => {
            let prev = map.remove(key);
            assert_eq!(
                prev,
                Some(value),
                "retraction does not match existing value: {key:?}"
            );
        }
        StateDiff::Addition => {
            let prev = map.insert(key.clone(), value);
            assert_eq!(
                prev, None,
                "values must be explicitly retracted before inserting a new value: {key:?}"
            );
        }
    }
}

/// Helper method to update catalog state, that may need to be updated from a previously retracted
/// object.
fn apply_with_update<K, V, D>(
    map: &mut impl MutableMap<K, V>,
    durable: D,
    key_fn: impl FnOnce(&D) -> K,
    diff: StateDiff,
    retractions: &mut BTreeMap<D::Key, V>,
) where
    K: Ord,
    V: UpdateFrom<D> + PartialEq + Debug,
    D: DurableType,
    D::Key: Ord,
{
    match diff {
        StateDiff::Retraction => {
            let mem_key = key_fn(&durable);
            let value = map
                .remove(&mem_key)
                .expect("retraction does not match existing value: {key:?}");
            let durable_key = durable.into_key_value().0;
            retractions.insert(durable_key, value);
        }
        StateDiff::Addition => {
            let mem_key = key_fn(&durable);
            let durable_key = durable.key();
            let value = match retractions.remove(&durable_key) {
                Some(mut retraction) => {
                    retraction.update_from(durable);
                    retraction
                }
                None => durable.into(),
            };
            let prev = map.insert(mem_key, value);
            assert_eq!(
                prev, None,
                "values must be explicitly retracted before inserting a new value"
            );
        }
    }
}

/// Looks up a [`BuiltinView`] from a [`SystemObjectMapping`].
fn lookup_builtin_view_addition(
    mapping: SystemObjectMapping,
) -> (&'static BuiltinView, CatalogItemId, GlobalId) {
    let (_, builtin) = BUILTIN_LOOKUP
        .get(&mapping.description)
        .expect("missing builtin view");
    let Builtin::View(view) = builtin else {
        unreachable!("programming error, expected BuiltinView found {builtin:?}");
    };

    (
        view,
        mapping.unique_identifier.catalog_id,
        mapping.unique_identifier.global_id,
    )
}

#[cfg(test)]
mod tests {
    use mz_catalog::expr_cache::LocalExpressions;
    use mz_sql::names::{DatabaseId, SchemaId};
    use mz_sql::plan::StatementContext;
    use mz_sql::session::user::MZ_SYSTEM_ROLE_ID;
    use rand::rngs::SmallRng;
    use rand::{RngExt, SeedableRng};

    use super::*;
    use crate::catalog::{Catalog, Op};
    use crate::session::Session;

    /// Returns `(name, sql)` for items in `materialize.public` whose dependencies form a random
    /// DAG, with a deep chain, a diamond, and every item kind whose order bootstrap sorts.
    fn item_dag(seed: u64) -> Vec<(String, String)> {
        let mut rng = SmallRng::seed_from_u64(seed);
        let mut items: Vec<(String, String)> = [
            ("sec", "CREATE SECRET sec AS 'x'"),
            (
                "aws_conn",
                "CREATE CONNECTION aws_conn TO AWS \
                 (ACCESS KEY ID = 'k', SECRET ACCESS KEY = SECRET sec)",
            ),
            (
                "glue_conn",
                "CREATE CONNECTION glue_conn TO AWS GLUE SCHEMA REGISTRY \
                 (AWS CONNECTION = aws_conn, REGISTRY = 'r')",
            ),
            (
                "kafka_conn",
                "CREATE CONNECTION kafka_conn TO KAFKA \
                 (BROKER 'localhost:9092', SECURITY PROTOCOL PLAINTEXT)",
            ),
            (
                "csr_conn",
                "CREATE CONNECTION csr_conn TO CONFLUENT SCHEMA REGISTRY \
                 (URL 'http://localhost:8081')",
            ),
            (
                "ty_list",
                "CREATE TYPE ty_list AS LIST (ELEMENT TYPE = int4)",
            ),
            (
                "ty_nested",
                "CREATE TYPE ty_nested AS LIST (ELEMENT TYPE = ty_list)",
            ),
            ("ty_rec", "CREATE TYPE ty_rec AS (a int4, b ty_list)"),
            (
                "t_typed",
                "CREATE TABLE t_typed (a int4, b text, c ty_nested, d ty_rec)",
            ),
            (
                "v_typed",
                "CREATE VIEW v_typed AS SELECT a, b FROM t_typed \
                 WHERE (d).a IS NOT NULL AND c IS NOT NULL",
            ),
        ]
        .into_iter()
        .map(|(name, sql)| (name.to_string(), sql.to_string()))
        .collect();
        let mut push = |name: String, sql: String| items.push((name, sql));

        // Relations with the columns `a int4` and `b text`.
        let mut relations = vec!["v_typed".to_string()];
        let mut materialized = Vec::new();
        for i in 0..6 {
            let name = format!("t{i}");
            push(
                name.clone(),
                format!("CREATE TABLE {name} (a int4, b text)"),
            );
            relations.push(name.clone());
            materialized.push(name);
        }

        let mut prev = "t0".to_string();
        for i in 0..24 {
            let name = format!("chain{i}");
            push(
                name.clone(),
                format!("CREATE VIEW {name} AS SELECT a + 1 AS a, b FROM {prev}"),
            );
            prev = name;
        }
        // Sinks come after views, so `sink_t5` follows `deep_t5` in the batch but plans many waves
        // earlier, and the waves add the two to `t5`'s `used_by` out of batch order.
        push(
            "deep_t5".into(),
            format!("CREATE VIEW deep_t5 AS SELECT x.a, y.b FROM {prev} x JOIN t5 y ON x.a = y.a"),
        );
        push(
            "sink_t5".into(),
            "CREATE SINK sink_t5 IN CLUSTER quickstart FROM t5 \
             INTO KAFKA CONNECTION kafka_conn (TOPIC 'topic_t5') FORMAT JSON ENVELOPE DEBEZIUM"
                .into(),
        );
        relations.push(prev);

        push(
            "top".into(),
            "CREATE VIEW top AS SELECT a, b FROM t1".into(),
        );
        push(
            "lhs".into(),
            "CREATE VIEW lhs AS SELECT a, b FROM top WHERE a > 0".into(),
        );
        push(
            "rhs".into(),
            "CREATE MATERIALIZED VIEW rhs IN CLUSTER quickstart AS \
             SELECT a, b FROM top WHERE a < 0"
                .into(),
        );
        push(
            "bottom".into(),
            "CREATE VIEW bottom AS SELECT l.a, r.b FROM lhs l JOIN rhs r ON l.a = r.a".into(),
        );
        relations.push("bottom".into());
        push(
            "webhook".into(),
            "CREATE SOURCE webhook IN CLUSTER quickstart FROM WEBHOOK BODY FORMAT TEXT \
             CHECK (WITH (BODY, SECRET sec) body = sec)"
                .into(),
        );
        // `jq` is behind a feature flag that is off in debug catalogs.
        push(
            "v_jq".into(),
            "CREATE VIEW v_jq AS SELECT a, jq('{\"k\": 1}'::jsonb, '.k') AS j FROM t2".into(),
        );

        for i in 0..60 {
            // Prefer recent relations, which makes for longer paths.
            let input = |rng: &mut SmallRng| {
                let back = rng.random_range(0..relations.len().min(8));
                relations[relations.len() - 1 - back].clone()
            };
            let query = match rng.random_range(0..4) {
                0 => format!("SELECT a, b FROM {} WHERE a > {i}", input(&mut rng)),
                1 => format!(
                    "SELECT a, b FROM {} WHERE LIST[a]::ty_list IS NOT NULL",
                    input(&mut rng)
                ),
                2 => format!(
                    "SELECT x.a, y.b FROM {} x JOIN {} y ON x.a = y.a",
                    input(&mut rng),
                    input(&mut rng)
                ),
                _ => format!(
                    "SELECT a, b FROM {} UNION ALL SELECT a, b FROM {} \
                     UNION ALL SELECT a, b FROM {}",
                    input(&mut rng),
                    input(&mut rng),
                    input(&mut rng)
                ),
            };
            let name = if rng.random_bool(0.25) {
                let name = format!("mv{i}");
                push(
                    name.clone(),
                    format!("CREATE MATERIALIZED VIEW {name} IN CLUSTER quickstart AS {query}"),
                );
                materialized.push(name.clone());
                name
            } else {
                let name = format!("v{i}");
                push(name.clone(), format!("CREATE VIEW {name} AS {query}"));
                name
            };
            relations.push(name);
        }

        for i in 0..10 {
            let on = &relations[rng.random_range(0..relations.len())];
            push(
                format!("idx{i}"),
                format!("CREATE INDEX idx{i} IN CLUSTER quickstart ON {on} (a)"),
            );
        }

        for (i, from) in materialized.iter().rev().take(3).enumerate() {
            let format = if i == 0 {
                "FORMAT AVRO USING CONFLUENT SCHEMA REGISTRY CONNECTION csr_conn"
            } else {
                "FORMAT JSON"
            };
            push(
                format!("sink{i}"),
                format!(
                    "CREATE SINK sink{i} IN CLUSTER quickstart FROM {from} \
                     INTO KAFKA CONNECTION kafka_conn (TOPIC 'topic{i}') \
                     {format} ENVELOPE DEBEZIUM"
                ),
            );
        }

        items
    }

    /// Returns the `create_sql` that the catalog stores for `sql`.
    fn normalize(state: &CatalogState, session: &Session, sql: &str) -> String {
        let catalog = state.for_session(session);
        let stmt = mz_sql::parse::parse(sql)
            .expect("parses")
            .into_element()
            .ast;
        let (stmt, _) = mz_sql::names::resolve(&catalog, stmt).expect("resolves");
        let scx = StatementContext::new(None, &catalog);
        mz_sql::normalize::create_statement(&scx, stmt).expect("normalizes")
    }

    /// Adds replacements of `rhs` to `additions`. `create_items` cannot create them, because a
    /// debug catalog has no storage collection for the target.
    async fn add_replacements(
        catalog: &mut Catalog,
        additions: &mut Vec<StateUpdate>,
        names: &[&str],
    ) {
        let session = Session::dummy();
        let template = additions
            .iter()
            .find_map(|update| match &update.kind {
                StateUpdateKind::Item(item) if item.name == "rhs" => Some(item.clone()),
                _ => None,
            })
            .expect("rhs exists");
        let mut oid = additions
            .iter()
            .filter_map(|update| match &update.kind {
                StateUpdateKind::Item(item) => Some(item.oid),
                _ => None,
            })
            .max()
            .expect("items exist");
        for name in names {
            let (id, global_id) = catalog
                .allocate_user_id_for_test()
                .await
                .expect("allocates id");
            oid += 1;
            let create_sql = normalize(
                catalog.state(),
                &session,
                &format!(
                    "CREATE REPLACEMENT MATERIALIZED VIEW {name} FOR rhs IN CLUSTER quickstart AS \
                     SELECT a, b FROM top WHERE a < 0"
                ),
            );
            additions.push(StateUpdate {
                kind: StateUpdateKind::Item(mz_catalog::durable::Item {
                    id,
                    oid,
                    global_id,
                    name: name.to_string(),
                    create_sql,
                    extra_versions: BTreeMap::new(),
                    ..template.clone()
                }),
                ts: Timestamp::MIN,
                diff: StateDiff::Addition,
            });
        }
    }

    /// Creates `items` in `materialize.public`, in order.
    async fn create_items(catalog: &mut Catalog, items: Vec<(String, String)>) {
        let session = Session::dummy();
        for (name, sql) in items {
            let (id, global_id) = catalog
                .allocate_user_id_for_test()
                .await
                .expect("allocates id");
            let mut state = catalog.state().clone();
            let create_sql = normalize(&state, &session, &sql);
            let item = state
                .with_enable_for_item_parsing(|state| {
                    state.deserialize_item(
                        global_id,
                        &create_sql,
                        None,
                        &BTreeMap::new(),
                        &mut LocalExpressionCache::Closed,
                        None,
                    )
                })
                .unwrap_or_else(|e| panic!("{e:?}: {create_sql}"));
            let name = QualifiedItemName {
                qualifiers: ItemQualifiers {
                    database_spec: ResolvedDatabaseSpecifier::Id(DatabaseId::User(1)),
                    schema_spec: SchemaSpecifier::Id(SchemaId::User(3)),
                },
                item: name,
            };
            let commit_ts = catalog.current_upper().await;
            catalog
                .transact(
                    None,
                    commit_ts,
                    None,
                    vec![Op::CreateItem {
                        id,
                        name,
                        item,
                        owner_id: MZ_SYSTEM_ROLE_ID,
                    }],
                )
                .await
                .expect("creates item");
        }
    }

    /// Returns `state` without its user items, and the updates that add them back.
    async fn remove_user_items(state: &CatalogState) -> (CatalogState, Vec<StateUpdate>) {
        let items: Vec<_> = state
            .entry_by_id
            .values()
            .filter(|entry| entry.id().is_user())
            .map(|entry| state.durable_item(entry.clone()).expect("durable item"))
            .collect();
        let updates = |diff: StateDiff| -> Vec<StateUpdate> {
            items
                .iter()
                .map(|item| StateUpdate {
                    kind: StateUpdateKind::Item(item.clone()),
                    ts: Timestamp::MIN,
                    diff,
                })
                .collect()
        };
        let mut base = state.clone();
        let _ = base
            .apply_updates(
                updates(StateDiff::Retraction),
                &mut LocalExpressionCache::Closed,
            )
            .await;
        assert!(!base.entry_by_id.keys().any(|id| id.is_user()));
        (base, updates(StateDiff::Addition))
    }

    /// What applying item additions produced.
    struct Replay {
        state: serde_json::Value,
        /// Each entry's `referenced_by` and `used_by`, which `state` skips.
        dependents: BTreeMap<CatalogItemId, (Vec<CatalogItemId>, Vec<CatalogItemId>)>,
        catalog_updates: Vec<String>,
        uncached_exprs: BTreeMap<GlobalId, LocalExpressions>,
    }

    async fn replay(
        base: &CatalogState,
        additions: Vec<StateUpdate>,
        cached_exprs: BTreeMap<GlobalId, LocalExpressions>,
        planning: &mut OpenItemPlanning,
    ) -> Replay {
        let mut state = base.clone();
        let mut local_expression_cache = LocalExpressionCache::new(cached_exprs);
        let (_, catalog_updates) = state
            .apply_updates_for_open(additions, &mut local_expression_cache, planning)
            .await;
        assert!(
            Arc::ptr_eq(&state.system_configuration, &base.system_configuration),
            "apply must restore the system configuration"
        );
        let dependents = state
            .entry_by_id
            .iter()
            .map(|(id, entry)| {
                let referenced_by = entry.referenced_by().to_vec();
                (*id, (referenced_by, entry.used_by().to_vec()))
            })
            .collect();
        Replay {
            state: serde_json::to_value(&state).expect("serializes"),
            dependents,
            catalog_updates: catalog_updates.iter().map(|u| format!("{u:?}")).collect(),
            uncached_exprs: local_expression_cache.into_uncached_exprs(),
        }
    }

    /// Asserts that `a` and `b` are equal, naming the first path at which they differ.
    fn assert_json_eq(path: &str, a: &serde_json::Value, b: &serde_json::Value) {
        use serde_json::Value;
        match (a, b) {
            (Value::Object(a), Value::Object(b)) => {
                let keys: BTreeSet<_> = a.keys().chain(b.keys()).collect();
                for key in keys {
                    let (a, b) = (&a.get(key), &b.get(key));
                    match (a, b) {
                        (Some(a), Some(b)) => assert_json_eq(&format!("{path}.{key}"), a, b),
                        _ => panic!("{path}.{key} differs: {a:?} vs. {b:?}"),
                    }
                }
            }
            (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
                for (i, (a, b)) in a.iter().zip_eq(b).enumerate() {
                    assert_json_eq(&format!("{path}[{i}]"), a, b);
                }
            }
            _ => assert_eq!(a, b, "{path} differs"),
        }
    }

    fn assert_same_replay(a: &Replay, b: &Replay) {
        assert_json_eq("state", &a.state, &b.state);
        assert_eq!(a.dependents.len(), b.dependents.len());
        for (id, dependents) in &a.dependents {
            assert_eq!(
                Some(dependents),
                b.dependents.get(id),
                "dependents of {id} differ"
            );
        }
        assert_eq!(a.uncached_exprs, b.uncached_exprs);
        assert_eq!(a.catalog_updates.len(), b.catalog_updates.len());
        for (i, (a, b)) in a
            .catalog_updates
            .iter()
            .zip_eq(&b.catalog_updates)
            .enumerate()
        {
            assert_eq!(a, b, "catalog update {i} differs");
        }
    }

    fn parse_items(additions: &[StateUpdate]) -> ParsedItemCache {
        let mut parsed_items = ParsedItemCache::default();
        for update in additions {
            let StateUpdateKind::Item(item) = &update.kind else {
                panic!("not an item: {update:?}");
            };
            let stmt = mz_sql::parse::parse(&item.create_sql)
                .expect("parses")
                .into_element()
                .ast;
            parsed_items.insert(item.id, item.create_sql.clone(), stmt);
        }
        parsed_items
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // slow
    async fn test_parsed_items_plan_like_create_sql() {
        Catalog::with_debug(|mut catalog| async move {
            create_items(&mut catalog, item_dag(0)).await;
            let (base, additions) = remove_user_items(catalog.state()).await;
            let mut planning = OpenItemPlanning {
                parsed_items: parse_items(&additions),
                ..Default::default()
            };

            let parsed = replay(&base, additions.clone(), BTreeMap::new(), &mut planning).await;
            for update in &additions {
                let StateUpdateKind::Item(item) = &update.kind else {
                    panic!("not an item: {update:?}");
                };
                assert!(
                    planning
                        .parsed_items
                        .get(&item.id, &item.create_sql)
                        .is_none(),
                    "{} was planned without its cached statement",
                    item.id,
                );
            }
            let unparsed = replay(
                &base,
                additions,
                BTreeMap::new(),
                &mut OpenItemPlanning::default(),
            )
            .await;
            assert_same_replay(&parsed, &unparsed);
            catalog.expire().await;
        })
        .await
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // slow
    async fn test_parallel_item_planning_applies_like_sequential() {
        Catalog::with_debug(|mut catalog| async move {
            create_items(&mut catalog, item_dag(1)).await;
            let (base, mut additions) = remove_user_items(catalog.state()).await;
            add_replacements(&mut catalog, &mut additions, &["rhs_next"]).await;
            // Leave every other expression uncached.
            let cold = replay(
                &base,
                additions.clone(),
                BTreeMap::new(),
                &mut OpenItemPlanning::default(),
            )
            .await;
            let cached_exprs: BTreeMap<_, _> = cold.uncached_exprs.into_iter().step_by(2).collect();
            assert!(!cached_exprs.is_empty());

            let sequential = replay(
                &base,
                additions.clone(),
                cached_exprs.clone(),
                &mut OpenItemPlanning {
                    parsed_items: parse_items(&additions),
                    ..Default::default()
                },
            )
            .await;
            assert!(
                sequential
                    .dependents
                    .iter()
                    .any(|(id, (_, used_by))| id.is_user() && !used_by.is_empty()),
                "no user item has dependents"
            );

            for parsed_items in [parse_items(&additions), ParsedItemCache::default()] {
                let mut planning = OpenItemPlanning {
                    parsed_items,
                    in_waves: true,
                    ..Default::default()
                };
                let parallel = replay(
                    &base,
                    additions.clone(),
                    cached_exprs.clone(),
                    &mut planning,
                )
                .await;
                let WaveStats { items, waves, tail } = planning.wave_stats;
                assert_eq!(
                    items,
                    additions.len(),
                    "every item must go through the waves"
                );
                assert!(waves > 1, "the items must span several waves, not {waves}");
                assert_eq!(tail, 1, "only the replacement may go to the tail");
                assert_same_replay(&sequential, &parallel);
            }
            catalog.expire().await;
        })
        .await
    }

    /// Applies `additions` sequentially and in waves, and returns both panic messages.
    async fn panics(base: &CatalogState, additions: Vec<StateUpdate>) -> [String; 2] {
        use std::panic::AssertUnwindSafe;

        use mz_ore::future::OreFutureExt;

        let mut panics = Vec::new();
        for in_waves in [false, true] {
            let mut planning = OpenItemPlanning {
                in_waves,
                ..Default::default()
            };
            let replay = replay(base, additions.clone(), BTreeMap::new(), &mut planning);
            let panic = AssertUnwindSafe(replay)
                .ore_catch_unwind()
                .await
                .err()
                .expect("apply panics");
            panics.push(*panic.downcast::<String>().expect("formatted message"));
        }
        panics.try_into().expect("two panics")
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // slow
    async fn test_parallel_item_planning_panics_like_sequential() {
        Catalog::with_debug(|mut catalog| async move {
            create_items(&mut catalog, item_dag(2)).await;
            let (base, mut additions) = remove_user_items(catalog.state()).await;
            let corrupt = additions
                .iter_mut()
                .find_map(|update| match &mut update.kind {
                    StateUpdateKind::Item(item) if item.name == "chain5" => Some(item),
                    _ => None,
                })
                .expect("chain5 exists");
            corrupt.create_sql =
                corrupt
                    .create_sql
                    .replacen("SELECT ", "SELECT missing_column, ", 1);

            let [sequential, parallel] = panics(&base, additions).await;
            assert!(
                sequential.contains("invalid persisted SQL"),
                "unexpected panic: {sequential}"
            );
            assert_eq!(sequential, parallel);
            catalog.expire().await;
        })
        .await
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] // slow
    async fn test_parallel_item_planning_rejects_second_replacement_like_sequential() {
        Catalog::with_debug(|mut catalog| async move {
            create_items(&mut catalog, item_dag(3)).await;
            let (base, mut additions) = remove_user_items(catalog.state()).await;
            add_replacements(&mut catalog, &mut additions, &["rhs_next", "rhs_other"]).await;

            let [sequential, parallel] = panics(&base, additions).await;
            assert!(
                sequential.contains("already has a replacement"),
                "unexpected panic: {sequential}"
            );
            assert_eq!(sequential, parallel);
            catalog.expire().await;
        })
        .await
    }
}
