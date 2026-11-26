// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::time::Duration;

use anyhow::anyhow;
use derivative::Derivative;
use itertools::Itertools;
use mz_audit_log::VersionedEvent;
use mz_compute_client::logging::{ComputeLog, DifferentialLog, LogVariant, TimelyLog};
use mz_controller_types::{ClusterId, ReplicaId};
use mz_ore::cast::{u64_to_usize, usize_to_u64};
use mz_ore::collections::{CollectionExt, HashSet};
use mz_ore::now::SYSTEM_TIME;
use mz_ore::vec::VecExt;
use mz_ore::{soft_assert_no_log, soft_assert_or_log, soft_panic_or_log};
use mz_persist_types::ShardId;
use mz_pgrepr::oid::FIRST_USER_OID;
use mz_proto::TryFromProtoError;
use mz_repr::adt::mz_acl_item::{AclMode, MzAclItem};
use mz_repr::network_policy_id::NetworkPolicyId;
use mz_repr::role_id::RoleId;
use mz_repr::{AdapterId, CatalogItemId, Diff, GlobalId, RelationVersion};
use mz_sql::catalog::{
    CatalogError as SqlCatalogError, CatalogItemType, ObjectType, RoleMembership, RoleVars,
};
use mz_sql::names::{CommentObjectId, DatabaseId, ResolvedDatabaseSpecifier, SchemaId};
use mz_sql::plan::NetworkPolicyRule;
use mz_sql_parser::ast::QualifiedReplica;
use mz_storage_client::controller::StorageTxn;
use mz_storage_types::controller::StorageError;
use tracing::warn;
use uuid::Uuid;

use crate::builtin::BuiltinLog;
use crate::durable::initialize::{
    ENABLE_0DT_DEPLOYMENT_PANIC_AFTER_TIMEOUT, SYSTEM_CONFIG_SYNCED_KEY,
    WITH_0DT_DEPLOYMENT_DDL_CHECK_INTERVAL, WITH_0DT_DEPLOYMENT_MAX_WAIT,
};
use crate::durable::objects::serialization::{RustType, proto};
use crate::durable::objects::{
    AdapterDeclaration, AdapterDeclarationKey, AdapterDeclarationValue, AdapterRuntime,
    AdapterRuntimeKey, AdapterRuntimeValue, AuditLogKey, ClientIncarnationKey,
    ClientIncarnationValue, ClientReadRequirementKey, ClientReadRequirementValue,
    ClientRealization, Cluster, ClusterConfig, ClusterIntrospectionSourceIndexKey,
    ClusterIntrospectionSourceIndexValue, ClusterKey, ClusterReplica, ClusterReplicaDeclaration,
    ClusterReplicaDeclarationKey, ClusterReplicaDeclarationValue, ClusterReplicaKey,
    ClusterReplicaValue, ClusterRuntime, ClusterRuntimeKey, ClusterRuntimeValue,
    ClusterSystemConfiguration, ClusterSystemConfigurationKey, ClusterSystemConfigurationValue,
    ClusterValue, CollectionCompactionBound, CollectionCompactionBoundKey,
    CollectionCompactionBoundValue, CommentKey, CommentValue, Config, ConfigKey, ConfigValue,
    Database, DatabaseKey, DatabaseValue, DefaultPrivilegesKey, DefaultPrivilegesValue,
    DurableType, GidMappingKey, GidMappingValue, IdAllocKey, IdAllocValue,
    IntrospectionSourceIndex, Item, ItemKey, ItemValue, MaintainedReadRequirement,
    MaintainedReadRequirementKey, MaintainedReadRequirementValue, NetworkPolicyKey,
    NetworkPolicyValue, ReadProtectionIndex, ReplicaConfig, ReplicaSystemConfiguration,
    ReplicaSystemConfigurationKey, ReplicaSystemConfigurationValue, Role, RoleKey, RoleValue,
    Schema, SchemaKey, SchemaValue, ServerConfigurationKey, ServerConfigurationValue, SettingKey,
    SettingValue, SourceReference, SourceReferencesKey, SourceReferencesValue,
    StorageCollectionMetadataKey, StorageCollectionMetadataValue, SystemObjectDescription,
    SystemObjectMapping, SystemPrivilegesKey, SystemPrivilegesValue, TxnWalShardValue,
    UnfinalizedShardKey, WrittenPlan, WrittenPlanKey, WrittenPlanValue,
};
use crate::durable::objects::{NameIndex, NameIndexes, NameScope, NamedCatalogValue, OidIndex};
use crate::durable::{
    AUDIT_LOG_ID_ALLOC_KEY, BUILTIN_MIGRATION_SHARD_KEY, CATALOG_CONTENT_VERSION_KEY, CatalogError,
    DATABASE_ID_ALLOC_KEY, DefaultPrivilege, DurableCatalogError, DurableCatalogState,
    EXPRESSION_CACHE_SHARD_KEY, MOCK_AUTHENTICATION_NONCE_KEY, NetworkPolicy, OID_ALLOC_KEY,
    SCHEMA_ID_ALLOC_KEY, SYSTEM_CLUSTER_ID_ALLOC_KEY, SYSTEM_ITEM_ALLOC_KEY,
    SYSTEM_REPLICA_ID_ALLOC_KEY, Snapshot, SystemConfiguration, USER_ITEM_ALLOC_KEY,
    USER_NETWORK_POLICY_ID_ALLOC_KEY, USER_REPLICA_ID_ALLOC_KEY, USER_ROLE_ID_ALLOC_KEY,
};
use crate::memory::objects::{StateDiff, StateUpdate, StateUpdateKind};
use crate::role_password::{PreparedPasswordAction, PreparedRoleAttributes};

type Timestamp = u64;

#[derive(Debug, PartialEq)]
struct CommitCapability;

/// A [`Transaction`] batches multiple catalog operations together and commits them atomically.
/// An operation also logically groups multiple catalog updates together.
#[derive(Derivative)]
#[derivative(Debug)]
pub struct Transaction<'a> {
    #[derivative(Debug = "ignore")]
    #[derivative(PartialEq = "ignore")]
    durable_catalog: Option<&'a mut dyn DurableCatalogState>,
    is_bootstrap_complete: bool,
    is_savepoint: bool,
    deployment_generation: u64,
    /// Restricted authority at this transaction's base. A promotion is catalog
    /// content, so CAS rebasing cannot silently retain a stale authority decision.
    prewarming_plan_build: Option<String>,
    read_protection_index: ReadProtectionIndex,
    oid_index: OidIndex,
    databases: TableTransaction<DatabaseKey, DatabaseValue>,
    schemas: TableTransaction<SchemaKey, SchemaValue>,
    items: TableTransaction<ItemKey, ItemValue>,
    comments: TableTransaction<CommentKey, CommentValue>,
    roles: TableTransaction<RoleKey, RoleValue>,
    role_auth: TableTransaction<RoleAuthKey, RoleAuthValue>,
    clusters: TableTransaction<ClusterKey, ClusterValue>,
    adapter_declarations: TableTransaction<AdapterDeclarationKey, AdapterDeclarationValue>,
    cluster_replicas: TableTransaction<ClusterReplicaKey, ClusterReplicaValue>,
    cluster_replica_declarations:
        TableTransaction<ClusterReplicaDeclarationKey, ClusterReplicaDeclarationValue>,
    cluster_runtimes: TableTransaction<ClusterRuntimeKey, ClusterRuntimeValue>,
    adapter_runtimes: TableTransaction<AdapterRuntimeKey, AdapterRuntimeValue>,
    introspection_sources:
        TableTransaction<ClusterIntrospectionSourceIndexKey, ClusterIntrospectionSourceIndexValue>,
    id_allocator: TableTransaction<IdAllocKey, IdAllocValue>,
    configs: TableTransaction<ConfigKey, ConfigValue>,
    settings: TableTransaction<SettingKey, SettingValue>,
    system_gid_mapping: TableTransaction<GidMappingKey, GidMappingValue>,
    system_configurations: TableTransaction<ServerConfigurationKey, ServerConfigurationValue>,
    cluster_system_configurations:
        TableTransaction<ClusterSystemConfigurationKey, ClusterSystemConfigurationValue>,
    replica_system_configurations:
        TableTransaction<ReplicaSystemConfigurationKey, ReplicaSystemConfigurationValue>,
    default_privileges: TableTransaction<DefaultPrivilegesKey, DefaultPrivilegesValue>,
    source_references: TableTransaction<SourceReferencesKey, SourceReferencesValue>,
    system_privileges: TableTransaction<SystemPrivilegesKey, SystemPrivilegesValue>,
    network_policies: TableTransaction<NetworkPolicyKey, NetworkPolicyValue>,
    storage_collection_metadata:
        TableTransaction<StorageCollectionMetadataKey, StorageCollectionMetadataValue>,
    collection_compaction_bounds:
        TableTransaction<CollectionCompactionBoundKey, CollectionCompactionBoundValue>,
    maintained_read_requirements:
        TableTransaction<MaintainedReadRequirementKey, MaintainedReadRequirementValue>,
    client_incarnations: TableTransaction<ClientIncarnationKey, ClientIncarnationValue>,
    written_plans: TableTransaction<WrittenPlanKey, WrittenPlanValue>,
    client_read_requirements:
        TableTransaction<ClientReadRequirementKey, ClientReadRequirementValue>,
    // Grant rekeying during execution replacement preserves retained-history
    // validation, including grants on indexes that have since been dropped.
    client_requirement_predecessors: BTreeMap<u64, u64>,
    unfinalized_shards: TableTransaction<UnfinalizedShardKey, ()>,
    txn_wal_shard: TableTransaction<(), TxnWalShardValue>,
    // Don't make this a table transaction so that it's not read into the
    // in-memory cache.
    audit_log_updates: Vec<(AuditLogKey, Diff, Timestamp)>,
    /// The upper of `durable_catalog` at the start of the transaction.
    upper: mz_repr::Timestamp,
    /// The ID of the current operation of this transaction.
    op_id: Timestamp,
    // `DryRunTransaction` removes this token. Commit entry points check it.
    // Decomposition transfers it to `TransactionBatch` before exposing the
    // durable handle.
    commit_capability: Option<CommitCapability>,
}

/// A catalog transaction that can be evaluated but cannot be committed.
#[derive(Debug)]
pub struct DryRunTransaction<'a> {
    transaction: Transaction<'a>,
}

impl<'a> DryRunTransaction<'a> {
    /// Permanently revokes commit permission and returns a dry-run transaction.
    pub fn new(mut transaction: Transaction<'a>) -> Self {
        transaction.commit_capability = None;
        Self { transaction }
    }

    /// Returns a mutable view for evaluating catalog operations.
    pub fn transaction_mut(&mut self) -> &mut Transaction<'a> {
        &mut self.transaction
    }

    /// Exports the current dry-run state as a [`Snapshot`].
    pub fn current_snapshot(&self) -> Snapshot {
        self.transaction.current_snapshot()
    }
}

impl DryRunTransaction<'static> {
    /// Constructs non-committable state from an owned snapshot and its opening context.
    /// The snapshot's derived indexes must match its tables. After manual name or
    /// scope edits, call [`Snapshot::rebuild_name_indexes`] before importing it.
    /// After OID or OID-bearing table membership edits, call [`Snapshot::rebuild_oid_index`].
    pub fn from_snapshot(
        snapshot: Snapshot,
        upper: mz_repr::Timestamp,
        is_bootstrap_complete: bool,
        is_savepoint: bool,
        deployment_generation: u64,
    ) -> Result<Self, CatalogError> {
        Ok(Self {
            transaction: Transaction::from_snapshot(
                snapshot,
                upper,
                is_bootstrap_complete,
                is_savepoint,
                deployment_generation,
            )?,
        })
    }
}

impl<'a> Transaction<'a> {
    pub(super) fn new(
        durable_catalog: &'a mut dyn DurableCatalogState,
        snapshot: Snapshot,
        upper: mz_repr::Timestamp,
        deployment_generation: u64,
        prewarming_plan_build: Option<String>,
    ) -> Result<Transaction<'a>, CatalogError> {
        let mut transaction = Self::from_snapshot(
            snapshot,
            upper,
            durable_catalog.is_bootstrap_complete(),
            durable_catalog.is_savepoint(),
            deployment_generation,
        )?;
        transaction.durable_catalog = Some(durable_catalog);
        transaction.prewarming_plan_build = prewarming_plan_build;
        transaction.commit_capability = Some(CommitCapability);
        Ok(transaction)
    }

    fn from_snapshot(
        Snapshot {
            name_indexes,
            oid_index,
            read_protection_index,
            databases,
            schemas,
            roles,
            role_auth,
            items,
            comments,
            clusters,
            network_policies,
            cluster_replicas,
            adapter_declarations,
            cluster_replica_declarations,
            cluster_runtimes,
            adapter_runtimes,
            introspection_sources,
            id_allocator,
            configs,
            settings,
            source_references,
            system_object_mappings,
            system_configurations,
            cluster_system_configurations,
            replica_system_configurations,
            default_privileges,
            system_privileges,
            storage_collection_metadata,
            collection_compaction_bounds,
            maintained_read_requirements,
            client_incarnations,
            written_plans,
            client_read_requirements,
            unfinalized_shards,
            txn_wal_shard,
        }: Snapshot,
        upper: mz_repr::Timestamp,
        is_bootstrap_complete: bool,
        is_savepoint: bool,
        deployment_generation: u64,
    ) -> Result<Transaction<'a>, CatalogError> {
        // For these collections uniqueness is plain equality of the name fields, so the same
        // predicate answers both "do these two conflict?" and "did this update keep the same key?".
        let database_unique_fn: fn(&DatabaseValue, &DatabaseValue) -> bool =
            |a, b| a.name == b.name;
        let schema_unique_fn: fn(&SchemaValue, &SchemaValue) -> bool =
            |a, b| a.database_id == b.database_id && a.name == b.name;
        let role_key: fn(&RoleValue, &RoleValue) -> bool = |a, b| a.name == b.name;
        let cluster_unique_fn: fn(&ClusterValue, &ClusterValue) -> bool = |a, b| a.name == b.name;
        let network_policy_unique_fn: fn(&NetworkPolicyValue, &NetworkPolicyValue) -> bool =
            |a, b| a.name == b.name;
        let cluster_replica_unique_fn: fn(&ClusterReplicaValue, &ClusterReplicaValue) -> bool =
            |a, b| a.cluster_id == b.cluster_id && a.name == b.name;
        let adapter_unique_fn: fn(&AdapterDeclarationValue, &AdapterDeclarationValue) -> bool =
            |a, b| a.name == b.name;
        let declaration_unique_fn: fn(
            &ClusterReplicaDeclarationValue,
            &ClusterReplicaDeclarationValue,
        ) -> bool = |a, b| a.cluster_id == b.cluster_id && a.name == b.name;

        Ok(Transaction {
            durable_catalog: None,
            is_bootstrap_complete,
            is_savepoint,
            deployment_generation,
            prewarming_plan_build: None,
            read_protection_index,
            oid_index,
            databases: TableTransaction::new_with_uniqueness_fn(
                databases,
                database_unique_fn,
                database_unique_fn,
            )?
            .with_name_index(name_indexes.databases),
            schemas: TableTransaction::new_with_uniqueness_fn(
                schemas,
                schema_unique_fn,
                schema_unique_fn,
            )?
            .with_name_index(name_indexes.schemas),
            // Temporary items from different sessions may share a name in the
            // temporary schema (whose durable schema id is a sentinel shared
            // by every session), so name uniqueness is additionally scoped by
            // the owning session.
            items: TableTransaction::new_with_uniqueness_fn(
                items,
                |a: &ItemValue, b| {
                    a.schema_id == b.schema_id
                        && a.name == b.name
                        && a.ephemeral_owner_session == b.ephemeral_owner_session
                        && {
                            // `item_type` is slow, only compute if needed.
                            let a_type = a.item_type();
                            let b_type = b.item_type();
                            (a_type != CatalogItemType::Type && b_type != CatalogItemType::Type)
                                || (a_type == CatalogItemType::Type && b_type.conflicts_with_type())
                                || (b_type == CatalogItemType::Type && a_type.conflicts_with_type())
                        }
                },
                |prev: &ItemValue, next| {
                    prev.schema_id == next.schema_id
                        && prev.name == next.name
                        && prev.ephemeral_owner_session == next.ephemeral_owner_session
                        // `item_type` is slow, only compute it once name and schema match.
                        && prev.item_type() == next.item_type()
                },
            )?
            .with_name_index(name_indexes.items),
            comments: TableTransaction::new(comments)?,
            roles: TableTransaction::new_with_uniqueness_fn(roles, role_key, role_key)?
                .with_name_index(name_indexes.roles),
            role_auth: TableTransaction::new(role_auth)?,
            clusters: TableTransaction::new_with_uniqueness_fn(
                clusters,
                cluster_unique_fn,
                cluster_unique_fn,
            )?
            .with_name_index(name_indexes.clusters),
            network_policies: TableTransaction::new_with_uniqueness_fn(
                network_policies,
                network_policy_unique_fn,
                network_policy_unique_fn,
            )?
            .with_name_index(name_indexes.network_policies),
            cluster_replicas: TableTransaction::new_with_uniqueness_fn(
                cluster_replicas,
                cluster_replica_unique_fn,
                cluster_replica_unique_fn,
            )?
            .with_name_index(name_indexes.cluster_replicas)
            .with_uniqueness_partition(|a, b| a.deployment_generation == b.deployment_generation),
            adapter_declarations: TableTransaction::new_with_uniqueness_fn(
                adapter_declarations,
                adapter_unique_fn,
                adapter_unique_fn,
            )?
            .with_name_index(name_indexes.adapter_declarations),
            cluster_replica_declarations: TableTransaction::new_with_uniqueness_fn(
                cluster_replica_declarations,
                declaration_unique_fn,
                declaration_unique_fn,
            )?
            .with_name_index(name_indexes.cluster_replica_declarations),
            cluster_runtimes: TableTransaction::new(cluster_runtimes)?,
            adapter_runtimes: TableTransaction::new(adapter_runtimes)?,
            introspection_sources: TableTransaction::new(introspection_sources)?,
            id_allocator: TableTransaction::new(id_allocator)?,
            configs: TableTransaction::new(configs)?,
            settings: TableTransaction::new(settings)?,
            source_references: TableTransaction::new(source_references)?,
            system_gid_mapping: TableTransaction::new(system_object_mappings)?,
            system_configurations: TableTransaction::new(system_configurations)?,
            cluster_system_configurations: TableTransaction::new(cluster_system_configurations)?,
            replica_system_configurations: TableTransaction::new(replica_system_configurations)?,
            default_privileges: TableTransaction::new(default_privileges)?,
            system_privileges: TableTransaction::new(system_privileges)?,
            storage_collection_metadata: TableTransaction::new(storage_collection_metadata)?,
            collection_compaction_bounds: TableTransaction::new(collection_compaction_bounds)?,
            maintained_read_requirements: TableTransaction::new(maintained_read_requirements)?,
            client_incarnations: TableTransaction::new(client_incarnations)?,
            written_plans: TableTransaction::new(written_plans)?,
            client_read_requirements: TableTransaction::new(client_read_requirements)?,
            client_requirement_predecessors: BTreeMap::new(),
            unfinalized_shards: TableTransaction::new(unfinalized_shards)?,
            // Uniqueness violations for this value occur at the key rather than
            // the value (the key is the unit struct `()` so this is a singleton
            // value).
            txn_wal_shard: TableTransaction::new(txn_wal_shard)?,
            audit_log_updates: Vec::new(),
            upper,
            op_id: 0,
            commit_capability: None,
        })
    }

    /// Reads this transaction's selected revision for exactly one build.
    pub fn get_written_plan(&self, id: GlobalId, build_version: &str) -> Option<Uuid> {
        self.written_plans
            .get(&WrittenPlanKey {
                id,
                build_version: build_version.to_owned(),
            })
            .map(|value| value.revision)
    }

    /// Returns all selections, including other builds, without changing them.
    pub fn get_written_plans(&self) -> impl Iterator<Item = WrittenPlan> + use<'_> {
        self.written_plans
            .items()
            .into_iter()
            .map(|(key, value)| DurableType::from_key_value(key.clone(), value.clone()))
    }

    /// Selects already-written immutable expression-shard bytes, or removes the selection.
    /// The caller must name its own build. This changes only the specified key,
    /// atomically with the rest of the transaction, and never cleans up other builds.
    pub fn set_written_plan(
        &mut self,
        id: GlobalId,
        build_version: &str,
        revision: Option<Uuid>,
    ) -> Result<(), CatalogError> {
        self.set_written_plan_with_owner(
            id,
            build_version,
            revision,
            None,
            BTreeSet::new(),
            Default::default(),
        )
    }

    /// Selects replica-local work in the same expression shard and build namespace.
    /// Ownership is immutable for a selected identity. A replica/name pair has at
    /// most one selected export per build.
    pub fn set_written_plan_with_owner(
        &mut self,
        id: GlobalId,
        build_version: &str,
        revision: Option<Uuid>,
        replica_owner: Option<crate::durable::objects::ReplicaPlanOwner>,
        imports: BTreeSet<GlobalId>,
        introspection: crate::durable::objects::WrittenPlanIntrospection,
    ) -> Result<(), CatalogError> {
        let key = WrittenPlanKey {
            id,
            build_version: build_version.to_owned(),
        };
        if revision.is_some() {
            if self
                .written_plans
                .get(&key)
                .is_some_and(|previous| previous.replica_owner != replica_owner)
            {
                return Err(DurableCatalogError::UniquenessViolation.into());
            }
            if replica_owner.is_some()
                && self.get_written_plans().any(|selected| {
                    selected.id != id
                        && selected.build_version == build_version
                        && selected.replica_owner == replica_owner
                })
            {
                return Err(DurableCatalogError::UniquenessViolation.into());
            }
        }
        self.written_plans.set(
            key,
            revision.map(|revision| WrittenPlanValue {
                revision,
                replica_owner,
                imports,
                introspection,
            }),
            self.op_id,
        )?;
        Ok(())
    }

    pub fn get_item(&self, id: &CatalogItemId) -> Option<Item> {
        let key = ItemKey { id: *id };
        self.items
            .get(&key)
            .map(|v| DurableType::from_key_value(key, v.clone()))
    }

    pub fn get_items(&self) -> impl Iterator<Item = Item> + use<> {
        self.items
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
            .sorted_by_key(|Item { id, .. }| *id)
    }

    pub fn insert_audit_log_event(&mut self, event: VersionedEvent) {
        self.insert_audit_log_events([event]);
    }

    pub fn insert_audit_log_events(&mut self, events: impl IntoIterator<Item = VersionedEvent>) {
        let events = events
            .into_iter()
            .map(|event| (AuditLogKey { event }, Diff::ONE, self.op_id));
        self.audit_log_updates.extend(events);
    }

    pub fn insert_user_database(
        &mut self,
        database_name: &str,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(DatabaseId, u32), CatalogError> {
        let id = self.get_and_increment_id(DATABASE_ID_ALLOC_KEY.to_string())?;
        let id = DatabaseId::User(id);
        let oid = self.allocate_oid(temporary_oids)?;
        self.insert_database(id, database_name, owner_id, privileges, oid)?;
        Ok((id, oid))
    }

    pub(crate) fn insert_database(
        &mut self,
        id: DatabaseId,
        database_name: &str,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        oid: u32,
    ) -> Result<u32, CatalogError> {
        match self.databases.insert(
            DatabaseKey { id },
            DatabaseValue {
                name: database_name.to_string(),
                owner_id,
                privileges,
                oid,
            },
            self.op_id,
        ) {
            Ok(_) => Ok(oid),
            Err(_) => Err(SqlCatalogError::DatabaseAlreadyExists(database_name.to_owned()).into()),
        }
    }

    pub fn insert_user_schema(
        &mut self,
        database_id: DatabaseId,
        schema_name: &str,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(SchemaId, u32), CatalogError> {
        let id = self.get_and_increment_id(SCHEMA_ID_ALLOC_KEY.to_string())?;
        let id = SchemaId::User(id);
        let oid = self.allocate_oid(temporary_oids)?;
        self.insert_schema(
            id,
            Some(database_id),
            schema_name.to_string(),
            owner_id,
            privileges,
            oid,
        )?;
        Ok((id, oid))
    }

    pub fn insert_system_schema(
        &mut self,
        schema_id: u64,
        schema_name: &str,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        oid: u32,
    ) -> Result<(), CatalogError> {
        let id = SchemaId::System(schema_id);
        self.insert_schema(id, None, schema_name.to_string(), owner_id, privileges, oid)
    }

    pub(crate) fn insert_schema(
        &mut self,
        schema_id: SchemaId,
        database_id: Option<DatabaseId>,
        schema_name: String,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        oid: u32,
    ) -> Result<(), CatalogError> {
        match self.schemas.insert(
            SchemaKey { id: schema_id },
            SchemaValue {
                database_id,
                name: schema_name.clone(),
                owner_id,
                privileges,
                oid,
            },
            self.op_id,
        ) {
            Ok(_) => Ok(()),
            Err(_) => Err(SqlCatalogError::SchemaAlreadyExists(schema_name).into()),
        }
    }

    pub fn insert_builtin_role(
        &mut self,
        id: RoleId,
        name: String,
        attributes: PreparedRoleAttributes,
        membership: RoleMembership,
        vars: RoleVars,
        oid: u32,
    ) -> Result<RoleId, CatalogError> {
        soft_assert_or_log!(id.is_builtin(), "ID {id:?} is not builtin");
        self.insert_role(id, name, attributes, membership, vars, oid)?;
        Ok(id)
    }

    pub fn insert_user_role(
        &mut self,
        name: String,
        attributes: PreparedRoleAttributes,
        membership: RoleMembership,
        vars: RoleVars,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(RoleId, u32), CatalogError> {
        let id = self.get_and_increment_id(USER_ROLE_ID_ALLOC_KEY.to_string())?;
        let id = RoleId::User(id);
        let oid = self.allocate_oid(temporary_oids)?;
        self.insert_role(id, name, attributes, membership, vars, oid)?;
        Ok((id, oid))
    }

    fn insert_role(
        &mut self,
        id: RoleId,
        name: String,
        attributes: PreparedRoleAttributes,
        membership: RoleMembership,
        vars: RoleVars,
        oid: u32,
    ) -> Result<(), CatalogError> {
        if let Some(password) = attributes.password {
            let hash = password.into_verifier();
            match self.role_auth.insert(
                RoleAuthKey { role_id: id },
                RoleAuthValue {
                    password_hash: Some(hash),
                    updated_at: SYSTEM_TIME(),
                },
                self.op_id,
            ) {
                Ok(_) => {}
                Err(_) => {
                    return Err(SqlCatalogError::RoleAlreadyExists(name).into());
                }
            }
        }

        match self.roles.insert(
            RoleKey { id },
            RoleValue {
                name: name.clone(),
                attributes: attributes.attributes,
                membership,
                vars,
                oid,
            },
            self.op_id,
        ) {
            Ok(_) => Ok(()),
            Err(_) => Err(SqlCatalogError::RoleAlreadyExists(name).into()),
        }
    }

    /// Panics if any introspection source id is not a system id
    pub fn insert_user_cluster(
        &mut self,
        cluster_id: ClusterId,
        cluster_name: &str,
        introspection_source_indexes: Vec<(&'static BuiltinLog, CatalogItemId, GlobalId)>,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        config: ClusterConfig,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(), CatalogError> {
        self.insert_cluster(
            cluster_id,
            cluster_name,
            introspection_source_indexes,
            owner_id,
            privileges,
            config,
            temporary_oids,
        )
    }

    /// Panics if any introspection source id is not a system id
    pub fn insert_system_cluster(
        &mut self,
        cluster_name: &str,
        introspection_source_indexes: Vec<(&'static BuiltinLog, CatalogItemId, GlobalId)>,
        privileges: Vec<MzAclItem>,
        owner_id: RoleId,
        config: ClusterConfig,
        temporary_oids: &HashSet<u32>,
    ) -> Result<ClusterId, CatalogError> {
        let cluster_id = self.get_and_increment_id(SYSTEM_CLUSTER_ID_ALLOC_KEY.to_string())?;
        let cluster_id = ClusterId::system(cluster_id).ok_or(SqlCatalogError::IdExhaustion)?;
        self.insert_cluster(
            cluster_id,
            cluster_name,
            introspection_source_indexes,
            owner_id,
            privileges,
            config,
            temporary_oids,
        )?;
        Ok(cluster_id)
    }

    fn insert_cluster(
        &mut self,
        cluster_id: ClusterId,
        cluster_name: &str,
        introspection_source_indexes: Vec<(&'static BuiltinLog, CatalogItemId, GlobalId)>,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        config: ClusterConfig,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(), CatalogError> {
        if let Err(_) = self.clusters.insert(
            ClusterKey { id: cluster_id },
            ClusterValue {
                name: cluster_name.to_string(),
                owner_id,
                privileges,
                config,
            },
            self.op_id,
        ) {
            return Err(SqlCatalogError::ClusterAlreadyExists(cluster_name.to_owned()).into());
        };

        let amount = usize_to_u64(introspection_source_indexes.len());
        let oids = self.allocate_oids(amount, temporary_oids)?;
        let introspection_source_indexes: Vec<_> = introspection_source_indexes
            .into_iter()
            .zip_eq(oids)
            .map(|((builtin, item_id, index_id), oid)| (builtin, item_id, index_id, oid))
            .collect();
        for (builtin, item_id, index_id, oid) in introspection_source_indexes {
            let introspection_source_index = IntrospectionSourceIndex {
                cluster_id,
                name: builtin.name.to_string(),
                item_id,
                index_id,
                oid,
            };
            let (key, value) = introspection_source_index.into_key_value();
            self.introspection_sources
                .insert(key, value, self.op_id)
                .expect("no uniqueness violation");
        }

        Ok(())
    }

    pub fn rename_cluster(
        &mut self,
        cluster_id: ClusterId,
        cluster_name: &str,
        cluster_to_name: &str,
    ) -> Result<(), CatalogError> {
        let key = ClusterKey { id: cluster_id };

        match self.clusters.update(
            |k, v| {
                if *k == key {
                    let mut value = v.clone();
                    value.name = cluster_to_name.to_string();
                    Some(value)
                } else {
                    None
                }
            },
            self.op_id,
        )? {
            Diff::ZERO => Err(SqlCatalogError::UnknownCluster(cluster_name.to_string()).into()),
            Diff::ONE => Ok(()),
            n => panic!(
                "Expected to update single cluster {cluster_name} ({cluster_id}), updated {n}"
            ),
        }
    }

    pub fn rename_cluster_replica(
        &mut self,
        replica_id: ReplicaId,
        replica_name: &QualifiedReplica,
        replica_to_name: &str,
    ) -> Result<(), CatalogError> {
        let key = ClusterReplicaKey {
            id: replica_id,
            deployment_generation: self.deployment_generation,
        };

        match self.cluster_replicas.update(
            |k, v| {
                if *k == key {
                    let mut value = v.clone();
                    value.name = replica_to_name.to_string();
                    Some(value)
                } else {
                    None
                }
            },
            self.op_id,
        )? {
            Diff::ZERO => {
                Err(SqlCatalogError::UnknownClusterReplica(replica_name.to_string()).into())
            }
            Diff::ONE => Ok(()),
            n => panic!(
                "Expected to update single cluster replica {replica_name} ({replica_id}), updated {n}"
            ),
        }
    }

    /// The immutable deployment identity of this transaction's catalog handle.
    pub fn deployment_generation(&self) -> u64 {
        self.deployment_generation
    }

    /// Inserts this deployment's realization of a logical replica.
    pub fn insert_cluster_replica_with_id(
        &mut self,
        cluster_id: ClusterId,
        replica_id: ReplicaId,
        replica_name: &str,
        config: ReplicaConfig,
        owner_id: RoleId,
    ) -> Result<(), CatalogError> {
        if let Err(_) = self.cluster_replicas.insert(
            ClusterReplicaKey {
                id: replica_id,
                deployment_generation: self.deployment_generation,
            },
            ClusterReplicaValue {
                cluster_id,
                name: replica_name.into(),
                config,
                owner_id,
            },
            self.op_id,
        ) {
            let cluster = self
                .clusters
                .get(&ClusterKey { id: cluster_id })
                .expect("cluster exists");
            return Err(SqlCatalogError::DuplicateReplica(
                replica_name.to_string(),
                cluster.name.to_string(),
            )
            .into());
        };
        Ok(())
    }

    pub fn insert_user_network_policy(
        &mut self,
        name: String,
        rules: Vec<NetworkPolicyRule>,
        privileges: Vec<MzAclItem>,
        owner_id: RoleId,
        temporary_oids: &HashSet<u32>,
    ) -> Result<NetworkPolicyId, CatalogError> {
        let oid = self.allocate_oid(temporary_oids)?;
        let id = self.get_and_increment_id(USER_NETWORK_POLICY_ID_ALLOC_KEY.to_string())?;
        let id = NetworkPolicyId::User(id);
        self.insert_network_policy(id, name, rules, privileges, owner_id, oid)
    }

    pub fn insert_network_policy(
        &mut self,
        id: NetworkPolicyId,
        name: String,
        rules: Vec<NetworkPolicyRule>,
        privileges: Vec<MzAclItem>,
        owner_id: RoleId,
        oid: u32,
    ) -> Result<NetworkPolicyId, CatalogError> {
        match self.network_policies.insert(
            NetworkPolicyKey { id },
            NetworkPolicyValue {
                name: name.clone(),
                rules,
                privileges,
                owner_id,
                oid,
            },
            self.op_id,
        ) {
            Ok(_) => Ok(id),
            Err(_) => Err(SqlCatalogError::NetworkPolicyAlreadyExists(name).into()),
        }
    }

    /// Updates persisted information about persisted introspection source
    /// indexes.
    ///
    /// Panics if provided id is not a system id.
    pub fn update_introspection_source_index_gids(
        &mut self,
        mappings: impl Iterator<
            Item = (
                ClusterId,
                impl Iterator<Item = (String, CatalogItemId, GlobalId, u32)>,
            ),
        >,
    ) -> Result<(), CatalogError> {
        for (cluster_id, updates) in mappings {
            for (name, item_id, index_id, oid) in updates {
                let introspection_source_index = IntrospectionSourceIndex {
                    cluster_id,
                    name,
                    item_id,
                    index_id,
                    oid,
                };
                let (key, value) = introspection_source_index.into_key_value();

                let prev = self
                    .introspection_sources
                    .set(key, Some(value), self.op_id)?;
                if prev.is_none() {
                    return Err(SqlCatalogError::FailedBuiltinSchemaMigration(format!(
                        "{index_id}"
                    ))
                    .into());
                }
            }
        }
        Ok(())
    }

    pub fn insert_user_item(
        &mut self,
        id: CatalogItemId,
        global_id: GlobalId,
        schema_id: SchemaId,
        item_name: &str,
        create_sql: String,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        temporary_oids: &HashSet<u32>,
        versions: BTreeMap<RelationVersion, GlobalId>,
        ephemeral_owner_session: Option<Uuid>,
        ephemeral_owner_incarnation: Option<u64>,
    ) -> Result<u32, CatalogError> {
        let oid = self.allocate_oid(temporary_oids)?;
        self.insert_item(
            id,
            oid,
            global_id,
            schema_id,
            item_name,
            create_sql,
            owner_id,
            privileges,
            versions,
            ephemeral_owner_session,
            ephemeral_owner_incarnation,
        )?;
        Ok(oid)
    }

    pub fn insert_item(
        &mut self,
        id: CatalogItemId,
        oid: u32,
        global_id: GlobalId,
        schema_id: SchemaId,
        item_name: &str,
        create_sql: String,
        owner_id: RoleId,
        privileges: Vec<MzAclItem>,
        extra_versions: BTreeMap<RelationVersion, GlobalId>,
        ephemeral_owner_session: Option<Uuid>,
        ephemeral_owner_incarnation: Option<u64>,
    ) -> Result<(), CatalogError> {
        let value = ItemValue {
            schema_id,
            name: item_name.to_string(),
            create_sql,
            owner_id,
            privileges,
            oid,
            global_id,
            extra_versions,
            ephemeral_owner_session,
            ephemeral_owner_incarnation,
        };
        self.items
            .insert(ItemKey { id }, value, self.op_id)
            .map_err(|_| {
                CatalogError::from(SqlCatalogError::ItemAlreadyExists(id, item_name.to_owned()))
            })?;
        Ok(())
    }

    /// Removes every item owned by an ephemeral session from the transaction,
    /// along with the durable state a graceful drop would have removed with
    /// it: storage collection metadata (moving the backing shards to the
    /// finalization WAL), comments, and source references.
    ///
    /// The caller must have invalidated every session that could own one.
    ///
    /// This must mirror everything the graceful `Op::DropObjects` path
    /// persists for a temporary item, because nothing revisits the leftovers:
    /// bootstrap only ever inserts collection metadata for items present in
    /// the catalog, and shard finalization is driven solely by the
    /// `unfinalized_shards` collection, so a metadata row that outlives its
    /// item leaks the persist shard permanently.
    pub fn remove_ephemeral_items(&mut self) {
        self.remove_ephemeral_items_for_owners(None);
    }

    /// Reclaims temporary items belonging to the selected invalidated owners.
    /// `None` selects all owners and requires exclusive cleanup authority.
    pub(super) fn remove_ephemeral_items_for_owners(&mut self, owners: Option<&BTreeSet<Uuid>>) {
        let mut keys = Vec::new();
        let mut item_ids = BTreeSet::new();
        let mut global_ids = BTreeSet::new();
        for (key, value) in self.items.items() {
            let Some(owner) = value.ephemeral_owner_session else {
                continue;
            };
            if owners.is_some_and(|owners| !owners.contains(&owner)) {
                continue;
            }
            item_ids.insert(key.id);
            global_ids.insert(value.global_id);
            global_ids.extend(value.extra_versions.values().copied());
            keys.push(key.clone());
        }
        self.items.delete_by_keys(keys, self.op_id);

        // Move the items' storage mappings to the finalization WAL, like
        // `StorageCollections::prepare_state` does for a graceful drop. Every
        // version of a table maps to the same shard, and a shard that a
        // remaining mapping still references must not be finalized. No
        // remaining mapping can reference one today (only replacement
        // materialized views share shards, and those cannot be temporary),
        // so this mirrors `prepare_state`'s guard defensively.
        let dropped_mappings = self.delete_collection_metadata(global_ids);
        let mut dropped_shards: BTreeSet<_> = dropped_mappings
            .into_iter()
            .map(|(_, shard)| shard)
            .collect();
        let live_shards: BTreeSet<_> = self.get_collection_metadata().into_values().collect();
        dropped_shards.retain(|shard| {
            let live = live_shards.contains(shard);
            if live {
                soft_panic_or_log!(
                    "shard {shard} of a reclaimed ephemeral item is still referenced by a \
                     live collection, not finalizing it"
                );
            }
            !live
        });
        self.insert_unfinalized_shards(dropped_shards).expect(
            "inserting unfinalized shards only fails on duplicate values, which it ignores",
        );

        self.remove_item_auxiliary_metadata(&item_ids);
    }

    /// Removes comments and source references for logically dropped items.
    /// Storage lifetime is separate and must still go through collection preparation.
    pub(crate) fn remove_item_auxiliary_metadata(&mut self, item_ids: &BTreeSet<CatalogItemId>) {
        if item_ids.is_empty() {
            return;
        }
        self.comments.delete(
            |key, _value| match key.object_id {
                CommentObjectId::Table(item_id)
                | CommentObjectId::View(item_id)
                | CommentObjectId::MaterializedView(item_id)
                | CommentObjectId::Source(item_id)
                | CommentObjectId::Sink(item_id)
                | CommentObjectId::MetricSink(item_id)
                | CommentObjectId::Index(item_id)
                | CommentObjectId::Func(item_id)
                | CommentObjectId::Connection(item_id)
                | CommentObjectId::Type(item_id)
                | CommentObjectId::Secret(item_id) => item_ids.contains(&item_id),
                CommentObjectId::Role(_)
                | CommentObjectId::Database(_)
                | CommentObjectId::Schema(_)
                | CommentObjectId::Cluster(_)
                | CommentObjectId::ClusterReplica(_)
                | CommentObjectId::NetworkPolicy(_) => false,
            },
            self.op_id,
        );

        // Only sources hold source references and sources cannot be temporary
        // today, so this is defensive.
        self.source_references.delete_by_keys(
            item_ids.iter().map(|source_id| SourceReferencesKey {
                source_id: *source_id,
            }),
            self.op_id,
        );
    }

    pub fn get_and_increment_id(&mut self, key: String) -> Result<u64, CatalogError> {
        Ok(self.get_and_increment_id_by(key, 1)?.into_element())
    }

    pub fn get_and_increment_id_by(
        &mut self,
        key: String,
        amount: u64,
    ) -> Result<Vec<u64>, CatalogError> {
        assert!(
            key != SYSTEM_ITEM_ALLOC_KEY || !self.is_bootstrap_complete,
            "system item IDs cannot be allocated outside of bootstrap"
        );

        let current_id = self
            .id_allocator
            .items()
            .get(&IdAllocKey { name: key.clone() })
            .unwrap_or_else(|| panic!("{key} id allocator missing"))
            .next_id;
        let next_id = current_id
            .checked_add(amount)
            .ok_or(SqlCatalogError::IdExhaustion)?;
        let prev = self.id_allocator.set(
            IdAllocKey { name: key },
            Some(IdAllocValue { next_id }),
            self.op_id,
        )?;
        assert_eq!(
            prev,
            Some(IdAllocValue {
                next_id: current_id
            })
        );
        Ok((current_id..next_id).collect())
    }

    pub fn allocate_system_item_ids(
        &mut self,
        amount: u64,
    ) -> Result<Vec<(CatalogItemId, GlobalId)>, CatalogError> {
        assert!(
            !self.is_bootstrap_complete,
            "we can only allocate system item IDs during bootstrap"
        );
        Ok(self
            .get_and_increment_id_by(SYSTEM_ITEM_ALLOC_KEY.to_string(), amount)?
            .into_iter()
            // TODO(alter_table): Use separate ID allocators.
            .map(|x| (CatalogItemId::System(x), GlobalId::System(x)))
            .collect())
    }

    /// Allocates an ID for an introspection source index. These IDs are deterministically derived
    /// from the `cluster_id` and `log_variant`.
    ///
    /// Introspection source indexes are a special edge case of items. They are considered system
    /// items, but they are the only system item that can be created by the user at any time. All
    /// other system items can only be created by the system during the startup of an upgrade.
    ///
    /// Furthermore, all other system item IDs are allocated deterministically in the same order
    /// during startup. Therefore, all read-only `environmentd` processes during an upgrade will
    /// allocate the same system IDs to the same items, and due to the way catalog fencing works,
    /// only one of them can successfully write the IDs down to the catalog. This removes the need
    /// for `environmentd` processes to coordinate system IDs allocated during read-only mode.
    ///
    /// Since introspection IDs can be allocated at any time, read-only instances would either need
    /// to coordinate across processes when allocating a new ID or allocate them deterministically.
    /// We opted to allocate the IDs deterministically to avoid the overhead of coordination.
    ///
    /// Introspection source index IDs are 64 bit integers, with the following format (not to
    /// scale):
    ///
    /// -------------------------------------------------------------
    /// | Cluster ID Variant | Cluster ID Inner Value | Log Variant |
    /// |--------------------|------------------------|-------------|
    /// |       8-bits       |         48-bits        |   8-bits    |
    /// -------------------------------------------------------------
    ///
    /// Cluster ID Variant:      A unique number indicating the variant of cluster the index belongs
    ///                          to.
    /// Cluster ID Inner Value:  A per variant unique number indicating the cluster the index
    ///                          belongs to.
    /// Log Variant:             A unique number indicating the log variant this index is on.
    pub fn allocate_introspection_source_index_id(
        cluster_id: &ClusterId,
        log_variant: LogVariant,
    ) -> (CatalogItemId, GlobalId) {
        let cluster_variant: u8 = match cluster_id {
            ClusterId::System(_) => 1,
            ClusterId::User(_) => 2,
        };
        let cluster_id: u64 = cluster_id.inner_id();
        const CLUSTER_ID_MASK: u64 = 0xFFFF << 48;
        assert_eq!(
            CLUSTER_ID_MASK & cluster_id,
            0,
            "invalid cluster ID: {cluster_id}"
        );
        let log_variant: u8 = match log_variant {
            LogVariant::Timely(TimelyLog::Operates) => 1,
            LogVariant::Timely(TimelyLog::Channels) => 2,
            LogVariant::Timely(TimelyLog::Elapsed) => 3,
            LogVariant::Timely(TimelyLog::Histogram) => 4,
            LogVariant::Timely(TimelyLog::Addresses) => 5,
            LogVariant::Timely(TimelyLog::Parks) => 6,
            LogVariant::Timely(TimelyLog::MessagesSent) => 7,
            LogVariant::Timely(TimelyLog::MessagesReceived) => 8,
            LogVariant::Timely(TimelyLog::Reachability) => 9,
            LogVariant::Timely(TimelyLog::BatchesSent) => 10,
            LogVariant::Timely(TimelyLog::BatchesReceived) => 11,
            LogVariant::Differential(DifferentialLog::ArrangementBatches) => 12,
            LogVariant::Differential(DifferentialLog::ArrangementRecords) => 13,
            LogVariant::Differential(DifferentialLog::Sharing) => 14,
            LogVariant::Differential(DifferentialLog::BatcherRecords) => 15,
            LogVariant::Differential(DifferentialLog::BatcherSize) => 16,
            LogVariant::Differential(DifferentialLog::BatcherCapacity) => 17,
            LogVariant::Differential(DifferentialLog::BatcherAllocations) => 18,
            LogVariant::Compute(ComputeLog::DataflowCurrent) => 19,
            LogVariant::Compute(ComputeLog::FrontierCurrent) => 20,
            LogVariant::Compute(ComputeLog::PeekCurrent) => 21,
            LogVariant::Compute(ComputeLog::PeekDuration) => 22,
            LogVariant::Compute(ComputeLog::ImportFrontierCurrent) => 23,
            LogVariant::Compute(ComputeLog::ArrangementHeapSize) => 24,
            LogVariant::Compute(ComputeLog::ArrangementHeapCapacity) => 25,
            LogVariant::Compute(ComputeLog::ArrangementHeapAllocations) => 26,
            LogVariant::Compute(ComputeLog::ErrorCount) => 28,
            LogVariant::Compute(ComputeLog::HydrationTime) => 29,
            LogVariant::Compute(ComputeLog::LirMapping) => 30,
            LogVariant::Compute(ComputeLog::DataflowGlobal) => 31,
            LogVariant::Compute(ComputeLog::OperatorHydrationStatus) => 32,
            LogVariant::Compute(ComputeLog::PrometheusMetrics) => 33,
            LogVariant::Compute(ComputeLog::ResourceUsage) => 34,
        };

        let mut id: u64 = u64::from(cluster_variant) << 56;
        id |= cluster_id << 8;
        id |= u64::from(log_variant);

        (
            CatalogItemId::IntrospectionSourceIndex(id),
            GlobalId::IntrospectionSourceIndex(id),
        )
    }

    pub fn allocate_user_item_ids(
        &mut self,
        amount: u64,
    ) -> Result<Vec<(CatalogItemId, GlobalId)>, CatalogError> {
        Ok(self
            .get_and_increment_id_by(USER_ITEM_ALLOC_KEY.to_string(), amount)?
            .into_iter()
            // TODO(alter_table): Use separate ID allocators.
            .map(|x| (CatalogItemId::User(x), GlobalId::User(x)))
            .collect())
    }

    pub fn allocate_system_replica_id(&mut self) -> Result<ReplicaId, CatalogError> {
        let id = self.get_and_increment_id(SYSTEM_REPLICA_ID_ALLOC_KEY.to_string())?;
        Ok(ReplicaId::System(id))
    }

    pub fn allocate_audit_log_id(&mut self) -> Result<u64, CatalogError> {
        self.get_and_increment_id(AUDIT_LOG_ID_ALLOC_KEY.to_string())
    }

    /// Allocates `amount` OIDs. OIDs can be recycled if they aren't currently assigned to any
    /// object.
    #[mz_ore::instrument]
    fn allocate_oids(
        &mut self,
        amount: u64,
        temporary_oids: &HashSet<u32>,
    ) -> Result<Vec<u32>, CatalogError> {
        /// Struct representing an OID for a user object. Allocated OIDs can be recycled, so when we've
        /// allocated [`u32::MAX`] we'll wrap back around to [`FIRST_USER_OID`].
        struct UserOid(u32);

        impl UserOid {
            fn new(oid: u32) -> Result<UserOid, anyhow::Error> {
                if oid < FIRST_USER_OID {
                    Err(anyhow!("invalid user OID {oid}"))
                } else {
                    Ok(UserOid(oid))
                }
            }
        }

        impl std::ops::AddAssign<u32> for UserOid {
            fn add_assign(&mut self, rhs: u32) {
                let (res, overflow) = self.0.overflowing_add(rhs);
                self.0 = if overflow { FIRST_USER_OID + res } else { res };
            }
        }

        if amount > u32::MAX.into() {
            return Err(CatalogError::Catalog(SqlCatalogError::OidExhaustion));
        }

        let allocated_oids = self.current_oid_index();
        let is_allocated = |oid| allocated_oids.contains(oid) || temporary_oids.contains(&oid);

        let start_oid: u32 = self
            .id_allocator
            .items()
            .get(&IdAllocKey {
                name: OID_ALLOC_KEY.to_string(),
            })
            .unwrap_or_else(|| panic!("{OID_ALLOC_KEY} id allocator missing"))
            .next_id
            .try_into()
            .expect("we should never persist an oid outside of the u32 range");
        let mut current_oid = UserOid::new(start_oid)
            .expect("we should never persist an oid outside of user OID range");
        let mut oids = Vec::new();
        while oids.len() < u64_to_usize(amount) {
            if !is_allocated(current_oid.0) {
                oids.push(current_oid.0);
            }
            current_oid += 1;

            if current_oid.0 == start_oid && oids.len() < u64_to_usize(amount) {
                // We've exhausted all possible OIDs and still don't have `amount`.
                return Err(CatalogError::Catalog(SqlCatalogError::OidExhaustion));
            }
        }

        let next_id = current_oid.0;
        let prev = self.id_allocator.set(
            IdAllocKey {
                name: OID_ALLOC_KEY.to_string(),
            },
            Some(IdAllocValue {
                next_id: next_id.into(),
            }),
            self.op_id,
        )?;
        assert_eq!(
            prev,
            Some(IdAllocValue {
                next_id: start_oid.into(),
            })
        );

        Ok(oids)
    }

    /// Shares committed occupancy and overlays only changed rows. Deriving from
    /// the table overlays also respects failed mutations that restore pending rows.
    fn current_oid_index(&self) -> OidIndex {
        fn overlay<K: Ord + Clone + Debug, V: Ord + Clone + Debug>(
            index: &mut OidIndex,
            table: &TableTransaction<K, V>,
            oid: impl Fn(&V) -> u32,
        ) {
            for key in table.changed_keys() {
                if let Some(value) = table.initial.get(key) {
                    index.update(oid(value), -1);
                }
                if let Some(value) = table.get(key) {
                    index.update(oid(value), 1);
                }
            }
        }
        let mut index = self.oid_index.clone();
        overlay(&mut index, &self.databases, |v| v.oid);
        overlay(&mut index, &self.schemas, |v| v.oid);
        overlay(&mut index, &self.roles, |v| v.oid);
        overlay(&mut index, &self.items, |v| v.oid);
        overlay(&mut index, &self.introspection_sources, |v| v.oid);
        index
    }

    /// Allocates a single OID. OIDs can be recycled if they aren't currently assigned to any
    /// object.
    pub fn allocate_oid(&mut self, temporary_oids: &HashSet<u32>) -> Result<u32, CatalogError> {
        self.allocate_oids(1, temporary_oids)
            .map(|oids| oids.into_element())
    }

    /// Exports the current state of this transaction as a [`Snapshot`].
    ///
    /// This merges each `TableTransaction`'s initial data with its pending
    /// changes to produce the current view, then converts back to proto types.
    /// Used to persist transaction state between incremental DDL dry runs so
    /// the next dry run's fresh `Transaction` starts in sync with the
    /// accumulated `CatalogState`.
    pub fn current_snapshot(&self) -> Snapshot {
        Snapshot {
            name_indexes: NameIndexes {
                adapter_declarations: self.adapter_declarations.current_name_index(),
                databases: self.databases.current_name_index(),
                schemas: self.schemas.current_name_index(),
                items: self.items.current_name_index(),
                roles: self.roles.current_name_index(),
                clusters: self.clusters.current_name_index(),
                network_policies: self.network_policies.current_name_index(),
                cluster_replicas: self.cluster_replicas.current_name_index(),
                cluster_replica_declarations: self
                    .cluster_replica_declarations
                    .current_name_index(),
            },
            read_protection_index: self.current_read_protection_index(),
            oid_index: self.current_oid_index(),
            databases: self.databases.current_items(),
            schemas: self.schemas.current_items(),
            roles: self.roles.current_items(),
            role_auth: self.role_auth.current_items(),
            items: self.items.current_items(),
            comments: self.comments.current_items(),
            clusters: self.clusters.current_items(),
            network_policies: self.network_policies.current_items(),
            cluster_replicas: self.cluster_replicas.current_items(),
            adapter_declarations: self.adapter_declarations.current_items(),
            cluster_replica_declarations: self.cluster_replica_declarations.current_items(),
            cluster_runtimes: self.cluster_runtimes.current_items(),
            adapter_runtimes: self.adapter_runtimes.current_items(),
            introspection_sources: self.introspection_sources.current_items(),
            id_allocator: self.id_allocator.current_items(),
            configs: self.configs.current_items(),
            settings: self.settings.current_items(),
            system_object_mappings: self.system_gid_mapping.current_items(),
            system_configurations: self.system_configurations.current_items(),
            cluster_system_configurations: self.cluster_system_configurations.current_items(),
            replica_system_configurations: self.replica_system_configurations.current_items(),
            default_privileges: self.default_privileges.current_items(),
            source_references: self.source_references.current_items(),
            system_privileges: self.system_privileges.current_items(),
            storage_collection_metadata: self.storage_collection_metadata.current_items(),
            collection_compaction_bounds: self.collection_compaction_bounds.current_items(),
            maintained_read_requirements: self.maintained_read_requirements.current_items(),
            client_incarnations: self.client_incarnations.current_items(),
            written_plans: self.written_plans.current_items(),
            client_read_requirements: self.client_read_requirements.current_items(),
            unfinalized_shards: self.unfinalized_shards.current_items(),
            txn_wal_shard: self.txn_wal_shard.current_items(),
        }
    }

    pub(crate) fn insert_id_allocator(
        &mut self,
        name: String,
        next_id: u64,
    ) -> Result<(), CatalogError> {
        match self.id_allocator.insert(
            IdAllocKey { name: name.clone() },
            IdAllocValue { next_id },
            self.op_id,
        ) {
            Ok(_) => Ok(()),
            Err(_) => Err(SqlCatalogError::IdAllocatorAlreadyExists(name).into()),
        }
    }

    /// Removes the database `id` from the transaction.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of databases in the catalog.
    /// DO NOT call this function in a loop, use [`Self::remove_databases`] instead.
    pub fn remove_database(&mut self, id: &DatabaseId) -> Result<(), CatalogError> {
        let prev = self
            .databases
            .set(DatabaseKey { id: *id }, None, self.op_id)?;
        if prev.is_some() {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownDatabase(id.to_string()).into())
        }
    }

    /// Removes all databases in `databases` from the transaction.
    ///
    /// Returns an error if any id in `databases` is not found.
    ///
    /// NOTE: On error, there still may be some databases removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_databases(
        &mut self,
        databases: &BTreeSet<DatabaseId>,
    ) -> Result<(), CatalogError> {
        if databases.is_empty() {
            return Ok(());
        }

        let to_remove = databases
            .iter()
            .map(|id| (DatabaseKey { id: *id }, None))
            .collect();
        let mut prev = self.databases.set_many(to_remove, self.op_id)?;
        prev.retain(|_k, val| val.is_none());

        if !prev.is_empty() {
            let err = prev.keys().map(|k| k.id.to_string()).join(", ");
            return Err(SqlCatalogError::UnknownDatabase(err).into());
        }

        Ok(())
    }

    /// Removes the schema identified by `database_id` and `schema_id` from the transaction.
    ///
    /// Returns an error if `(database_id, schema_id)` is not found.
    ///
    /// Runtime is linear with respect to the total number of schemas in the catalog.
    /// DO NOT call this function in a loop, use [`Self::remove_schemas`] instead.
    pub fn remove_schema(
        &mut self,
        database_id: &Option<DatabaseId>,
        schema_id: &SchemaId,
    ) -> Result<(), CatalogError> {
        let prev = self
            .schemas
            .set(SchemaKey { id: *schema_id }, None, self.op_id)?;
        if prev.is_some() {
            Ok(())
        } else {
            let database_name = match database_id {
                Some(id) => format!("{id}."),
                None => "".to_string(),
            };
            Err(SqlCatalogError::UnknownSchema(format!("{}.{}", database_name, schema_id)).into())
        }
    }

    /// Removes all schemas in `schemas` from the transaction.
    ///
    /// Returns an error if any id in `schemas` is not found.
    ///
    /// NOTE: On error, there still may be some schemas removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_schemas(
        &mut self,
        schemas: &BTreeMap<SchemaId, ResolvedDatabaseSpecifier>,
    ) -> Result<(), CatalogError> {
        if schemas.is_empty() {
            return Ok(());
        }

        let to_remove = schemas
            .iter()
            .map(|(schema_id, _)| (SchemaKey { id: *schema_id }, None))
            .collect();
        let mut prev = self.schemas.set_many(to_remove, self.op_id)?;
        prev.retain(|_k, v| v.is_none());

        if !prev.is_empty() {
            let err = prev
                .keys()
                .map(|k| {
                    let db_spec = schemas.get(&k.id).expect("should_exist");
                    let db_name = match db_spec {
                        ResolvedDatabaseSpecifier::Id(id) => format!("{id}."),
                        ResolvedDatabaseSpecifier::Ambient => "".to_string(),
                    };
                    format!("{}.{}", db_name, k.id)
                })
                .join(", ");

            return Err(SqlCatalogError::UnknownSchema(err).into());
        }

        Ok(())
    }

    pub fn remove_source_references(
        &mut self,
        source_id: CatalogItemId,
    ) -> Result<(), CatalogError> {
        let deleted = self
            .source_references
            .delete_by_key(SourceReferencesKey { source_id }, self.op_id)
            .is_some();
        if deleted {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownItem(source_id.to_string()).into())
        }
    }

    /// Removes all user roles in `roles` from the transaction.
    ///
    /// Returns an error if any id in `roles` is not found.
    ///
    /// NOTE: On error, there still may be some roles removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_user_roles(&mut self, roles: &BTreeSet<RoleId>) -> Result<(), CatalogError> {
        assert!(
            roles.iter().all(|id| id.is_user()),
            "cannot delete non-user roles"
        );
        self.remove_roles(roles)
    }

    /// Removes all roles in `roles` from the transaction.
    ///
    /// Returns an error if any id in `roles` is not found.
    ///
    /// NOTE: On error, there still may be some roles removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_roles(&mut self, roles: &BTreeSet<RoleId>) -> Result<(), CatalogError> {
        if roles.is_empty() {
            return Ok(());
        }

        let to_remove_keys = roles
            .iter()
            .map(|role_id| RoleKey { id: *role_id })
            .collect::<Vec<_>>();

        let to_remove_roles = to_remove_keys
            .iter()
            .map(|role_key| (role_key.clone(), None))
            .collect();

        let mut prev = self.roles.set_many(to_remove_roles, self.op_id)?;

        let to_remove_role_auth = to_remove_keys
            .iter()
            .map(|role_key| {
                (
                    RoleAuthKey {
                        role_id: role_key.id,
                    },
                    None,
                )
            })
            .collect();

        let mut role_auth_prev = self.role_auth.set_many(to_remove_role_auth, self.op_id)?;

        prev.retain(|_k, v| v.is_none());
        if !prev.is_empty() {
            let err = prev.keys().map(|k| k.id.to_string()).join(", ");
            return Err(SqlCatalogError::UnknownRole(err).into());
        }

        role_auth_prev.retain(|_k, v| v.is_none());
        // The reason we don't to the same check as above is that the role auth table
        // is not required to have all roles in the role table.

        Ok(())
    }

    /// Removes all cluster in `clusters` from the transaction.
    ///
    /// Returns an error if any id in `clusters` is not found.
    ///
    /// NOTE: On error, there still may be some clusters removed from the transaction. It is up to
    /// the caller to either abort the transaction or commit.
    pub fn remove_clusters(&mut self, clusters: &BTreeSet<ClusterId>) -> Result<(), CatalogError> {
        if clusters.is_empty() {
            return Ok(());
        }

        let to_remove = clusters
            .iter()
            .map(|cluster_id| (ClusterKey { id: *cluster_id }, None))
            .collect();
        let mut prev = self.clusters.set_many(to_remove, self.op_id)?;

        prev.retain(|_k, v| v.is_none());
        if !prev.is_empty() {
            let err = prev.keys().map(|k| k.id.to_string()).join(", ");
            return Err(SqlCatalogError::UnknownCluster(err).into());
        }

        // Cascade delete introspection sources and cluster replicas.
        //
        // TODO(benesch): this doesn't seem right. Cascade deletions should
        // be entirely the domain of the higher catalog layer, not the
        // storage layer.
        let replicas = self
            .cluster_replicas
            .delete(|_k, v| clusters.contains(&v.cluster_id), self.op_id);
        self.retire_replica_protection(&replicas.into_iter().map(|(key, _)| key).collect());
        self.introspection_sources
            .delete(|k, _v| clusters.contains(&k.cluster_id), self.op_id);

        Ok(())
    }

    /// Removes this deployment's realization of cluster replica `id`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of cluster replicas in the catalog.
    /// DO NOT call this function in a loop, use [`Self::remove_cluster_replicas`] instead.
    pub fn remove_cluster_replica(&mut self, id: ReplicaId) -> Result<(), CatalogError> {
        self.remove_cluster_replicas(&BTreeSet::from([ClusterReplicaKey {
            id,
            deployment_generation: self.deployment_generation,
        }]))
    }

    /// Removes the explicitly qualified cluster realizations from the transaction.
    ///
    /// Returns an error if any id in `replicas` is not found.
    ///
    /// NOTE: On error, there still may be some cluster replicas removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_cluster_replicas(
        &mut self,
        replicas: &BTreeSet<ClusterReplicaKey>,
    ) -> Result<(), CatalogError> {
        if replicas.is_empty() {
            return Ok(());
        }

        let to_remove = replicas.iter().map(|key| (key.clone(), None)).collect();
        let mut prev = self.cluster_replicas.set_many(to_remove, self.op_id)?;

        let removed = prev
            .iter()
            .filter_map(|(key, value)| value.as_ref().map(|_| key.clone()))
            .collect();
        self.retire_replica_protection(&removed);
        prev.retain(|_k, v| v.is_none());
        if !prev.is_empty() {
            let err = prev.keys().map(|k| k.id.to_string()).join(", ");
            return Err(SqlCatalogError::UnknownClusterReplica(err).into());
        }

        Ok(())
    }

    /// Membership removal revokes publication authority and releases protection in
    /// the same commit. Replica IDs shared by other deployments remain independent.
    fn retire_replica_protection(&mut self, replicas: &BTreeSet<ClusterReplicaKey>) {
        if replicas.is_empty() {
            return;
        }
        let retired = self.client_incarnations.delete(
            |_, client| {
                client.realization.replica_id().is_some_and(|id| {
                    replicas.contains(&ClusterReplicaKey {
                        id,
                        deployment_generation: client.deployment_generation,
                    })
                })
            },
            self.op_id,
        );
        let requirements = retired
            .into_iter()
            .flat_map(|(key, _)| self.client_requirement_keys(key.id))
            .collect::<BTreeSet<_>>();
        self.client_read_requirements
            .delete_by_keys(requirements, self.op_id);
    }

    /// Removes item `id` from the transaction.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of items in the catalog.
    /// DO NOT call this function in a loop, use [`Self::remove_items`] instead.
    pub fn remove_item(&mut self, id: CatalogItemId) -> Result<(), CatalogError> {
        let prev = self.items.set(ItemKey { id }, None, self.op_id)?;
        if prev.is_some() {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownItem(id.to_string()).into())
        }
    }

    /// Removes all items in `ids` from the transaction.
    ///
    /// Returns an error if any id in `ids` is not found.
    ///
    /// NOTE: On error, there still may be some items removed from the transaction. It is
    /// up to the caller to either abort the transaction or commit.
    pub fn remove_items(&mut self, ids: &BTreeSet<CatalogItemId>) -> Result<(), CatalogError> {
        if ids.is_empty() {
            return Ok(());
        }

        let ks: Vec<_> = ids.clone().into_iter().map(|id| ItemKey { id }).collect();
        let deleted = self.items.delete_by_keys(ks, self.op_id);
        let n = deleted.len();
        if n == ids.len() {
            Ok(())
        } else {
            let item_ids = self.items.items().keys().map(|k| k.id).collect();
            let mut unknown = ids.difference(&item_ids);
            Err(SqlCatalogError::UnknownItem(unknown.join(", ")).into())
        }
    }

    /// Removes all system object mappings in `descriptions` from the transaction.
    ///
    /// Returns an error if any description in `descriptions` is not found.
    ///
    /// NOTE: On error, there still may be some items removed from the transaction. It is
    /// up to the caller to either abort the transaction or commit.
    pub fn remove_system_object_mappings(
        &mut self,
        descriptions: BTreeSet<SystemObjectDescription>,
    ) -> Result<(), CatalogError> {
        if descriptions.is_empty() {
            return Ok(());
        }

        let ks: Vec<_> = descriptions
            .clone()
            .into_iter()
            .map(|desc| GidMappingKey {
                schema_name: desc.schema_name,
                object_type: desc.object_type,
                object_name: desc.object_name,
            })
            .collect();
        let deleted = self.system_gid_mapping.delete_by_keys(ks, self.op_id);
        let n = deleted.len();

        if n == descriptions.len() {
            Ok(())
        } else {
            let item_descriptions = self
                .system_gid_mapping
                .items()
                .keys()
                .map(|k| SystemObjectDescription {
                    schema_name: k.schema_name.clone(),
                    object_type: k.object_type.clone(),
                    object_name: k.object_name.clone(),
                })
                .collect();
            let mut unknown = descriptions.difference(&item_descriptions).map(|desc| {
                format!(
                    "{} {}.{}",
                    desc.object_type, desc.schema_name, desc.object_name
                )
            });
            Err(SqlCatalogError::UnknownItem(unknown.join(", ")).into())
        }
    }

    /// Removes all introspection source indexes in `indexes` from the transaction.
    ///
    /// Returns an error if any index in `indexes` is not found.
    ///
    /// NOTE: On error, there still may be some indexes removed from the transaction. It is
    /// up to the caller to either abort the transaction or commit.
    pub fn remove_introspection_source_indexes(
        &mut self,
        introspection_source_indexes: BTreeSet<(ClusterId, String)>,
    ) -> Result<(), CatalogError> {
        if introspection_source_indexes.is_empty() {
            return Ok(());
        }

        let ks: Vec<_> = introspection_source_indexes
            .clone()
            .into_iter()
            .map(|(cluster_id, name)| ClusterIntrospectionSourceIndexKey { cluster_id, name })
            .collect();
        let deleted = self.introspection_sources.delete_by_keys(ks, self.op_id);
        let n = deleted.len();
        if n == introspection_source_indexes.len() {
            Ok(())
        } else {
            let txn_indexes = self
                .introspection_sources
                .items()
                .keys()
                .map(|k| (k.cluster_id, k.name.clone()))
                .collect();
            let mut unknown = introspection_source_indexes
                .difference(&txn_indexes)
                .map(|(cluster_id, name)| format!("{cluster_id} {name}"));
            Err(SqlCatalogError::UnknownItem(unknown.join(", ")).into())
        }
    }

    /// Updates item `id` in the transaction to `item_name` and `item`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of items in the catalog.
    /// DO NOT call this function in a loop, use [`Self::update_items`] instead.
    pub fn update_item(&mut self, id: CatalogItemId, item: Item) -> Result<(), CatalogError> {
        let value = item.into_key_value().1;
        let updated = self
            .items
            .update_by_key(ItemKey { id }, value, self.op_id)?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownItem(id.to_string()).into())
        }
    }

    /// Updates all items with ids matching the keys of `items` in the transaction, to the
    /// corresponding value in `items`.
    ///
    /// Returns an error if any id in `items` is not found.
    ///
    /// NOTE: On error, there still may be some items updated in the transaction. It is
    /// up to the caller to either abort the transaction or commit.
    pub fn update_items(
        &mut self,
        items: BTreeMap<CatalogItemId, Item>,
    ) -> Result<(), CatalogError> {
        if items.is_empty() {
            return Ok(());
        }

        let update_ids: BTreeSet<_> = items.keys().cloned().collect();
        let kvs: Vec<_> = items
            .into_iter()
            .map(|(id, item)| (ItemKey { id }, item.into_key_value().1))
            .collect();
        let n = self.items.update_by_keys(kvs, self.op_id)?;
        let n = usize::try_from(n.into_inner()).expect("Must be positive and fit in usize");
        if n == update_ids.len() {
            Ok(())
        } else {
            let item_ids: BTreeSet<_> = self.items.items().keys().map(|k| k.id).collect();
            let mut unknown = update_ids.difference(&item_ids);
            Err(SqlCatalogError::UnknownItem(unknown.join(", ")).into())
        }
    }

    /// Updates role `id` in the transaction to `role`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of items in the catalog.
    /// DO NOT call this function in a loop, implement and use some `Self::update_roles` instead.
    /// You should model it after [`Self::update_items`].
    pub fn update_role(
        &mut self,
        id: RoleId,
        role: Role,
        password: PreparedPasswordAction,
    ) -> Result<(), CatalogError> {
        let key = RoleKey { id };
        if self.roles.get(&key).is_some() {
            let auth_key = RoleAuthKey { role_id: id };

            match password {
                PreparedPasswordAction::Set(new_password) => {
                    let hash = new_password.into_verifier();
                    let value = RoleAuthValue {
                        password_hash: Some(hash),
                        updated_at: SYSTEM_TIME(),
                    };

                    if self.role_auth.get(&auth_key).is_some() {
                        self.role_auth
                            .update_by_key(auth_key.clone(), value, self.op_id)?;
                    } else {
                        self.role_auth.insert(auth_key.clone(), value, self.op_id)?;
                    }
                }
                PreparedPasswordAction::Clear => {
                    let value = RoleAuthValue {
                        password_hash: None,
                        updated_at: SYSTEM_TIME(),
                    };
                    if self.role_auth.get(&auth_key).is_some() {
                        self.role_auth
                            .update_by_key(auth_key.clone(), value, self.op_id)?;
                    }
                }
                PreparedPasswordAction::NoChange => {}
            }

            self.roles
                .update_by_key(key, role.into_key_value().1, self.op_id)?;

            Ok(())
        } else {
            Err(SqlCatalogError::UnknownRole(id.to_string()).into())
        }
    }

    /// Updates all [`Role`]s with ids matching the keys of `roles` in the transaction, to the
    /// corresponding value in `roles`.
    ///
    /// This function does *not* write role_authentication information to the catalog.
    /// It is purely for updating the role itself.
    ///
    /// Returns an error if any id in `roles` is not found.
    ///
    /// NOTE: On error, there still may be some roles updated in the transaction. It is
    /// up to the caller to either abort the transaction or commit.
    pub fn update_roles_without_auth(
        &mut self,
        roles: BTreeMap<RoleId, Role>,
    ) -> Result<(), CatalogError> {
        if roles.is_empty() {
            return Ok(());
        }

        let update_role_ids: BTreeSet<_> = roles.keys().cloned().collect();
        let kvs: Vec<_> = roles
            .into_iter()
            .map(|(id, role)| (RoleKey { id }, role.into_key_value().1))
            .collect();
        let n = self.roles.update_by_keys(kvs, self.op_id)?;
        let n = usize::try_from(n.into_inner()).expect("Must be positive and fit in usize");

        if n == update_role_ids.len() {
            Ok(())
        } else {
            let role_ids: BTreeSet<_> = self.roles.items().keys().map(|k| k.id).collect();
            let mut unknown = update_role_ids.difference(&role_ids);
            Err(SqlCatalogError::UnknownRole(unknown.join(", ")).into())
        }
    }

    /// Updates persisted mapping from system objects to global IDs and fingerprints. Each element
    /// of `mappings` should be (old-global-id, new-system-object-mapping).
    ///
    /// Panics if provided id is not a system id.
    pub fn update_system_object_mappings(
        &mut self,
        mappings: BTreeMap<CatalogItemId, SystemObjectMapping>,
    ) -> Result<(), CatalogError> {
        if mappings.is_empty() {
            return Ok(());
        }

        let n = self.system_gid_mapping.update(
            |_k, v| {
                if let Some(mapping) = mappings.get(&CatalogItemId::from(v.catalog_id)) {
                    let (_, new_value) = mapping.clone().into_key_value();
                    Some(new_value)
                } else {
                    None
                }
            },
            self.op_id,
        )?;

        if usize::try_from(n.into_inner()).expect("update diff should fit into usize")
            != mappings.len()
        {
            let id_str = mappings.keys().map(|id| id.to_string()).join(",");
            return Err(SqlCatalogError::FailedBuiltinSchemaMigration(id_str).into());
        }

        Ok(())
    }

    /// Updates cluster `id` in the transaction to `cluster`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of clusters in the catalog.
    /// DO NOT call this function in a loop.
    pub fn update_cluster(&mut self, id: ClusterId, cluster: Cluster) -> Result<(), CatalogError> {
        let updated = self.clusters.update_by_key(
            ClusterKey { id },
            cluster.into_key_value().1,
            self.op_id,
        )?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownCluster(id.to_string()).into())
        }
    }

    /// Updates cluster replica `replica_id` in the transaction to `replica`.
    ///
    /// Returns an error if the identified realization does not exist.
    ///
    /// Runtime is linear with respect to the total number of cluster replicas in the catalog.
    /// DO NOT call this function in a loop.
    pub fn update_cluster_replica(
        &mut self,
        replica_id: ReplicaId,
        replica: ClusterReplica,
    ) -> Result<(), CatalogError> {
        if replica.replica_id != replica_id {
            return Err(DurableCatalogError::UniquenessViolation.into());
        }
        let (key, value) = replica.into_key_value();
        let updated = self
            .cluster_replicas
            .update_by_key(key, value, self.op_id)?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownClusterReplica(replica_id.to_string()).into())
        }
    }

    /// Updates database `id` in the transaction to `database`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of databases in the catalog.
    /// DO NOT call this function in a loop.
    pub fn update_database(
        &mut self,
        id: DatabaseId,
        database: Database,
    ) -> Result<(), CatalogError> {
        let updated = self.databases.update_by_key(
            DatabaseKey { id },
            database.into_key_value().1,
            self.op_id,
        )?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownDatabase(id.to_string()).into())
        }
    }

    /// Updates schema `schema_id` in the transaction to `schema`.
    ///
    /// Returns an error if `schema_id` is not found.
    ///
    /// Runtime is linear with respect to the total number of schemas in the catalog.
    /// DO NOT call this function in a loop.
    pub fn update_schema(
        &mut self,
        schema_id: SchemaId,
        schema: Schema,
    ) -> Result<(), CatalogError> {
        let updated = self.schemas.update_by_key(
            SchemaKey { id: schema_id },
            schema.into_key_value().1,
            self.op_id,
        )?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownSchema(schema_id.to_string()).into())
        }
    }

    /// Updates `network_policy_id` in the transaction to `network policy`.
    ///
    /// Returns an error if `id` is not found.
    ///
    /// Runtime is linear with respect to the total number of databases in the catalog.
    /// DO NOT call this function in a loop.
    pub fn update_network_policy(
        &mut self,
        id: NetworkPolicyId,
        network_policy: NetworkPolicy,
    ) -> Result<(), CatalogError> {
        let updated = self.network_policies.update_by_key(
            NetworkPolicyKey { id },
            network_policy.into_key_value().1,
            self.op_id,
        )?;
        if updated {
            Ok(())
        } else {
            Err(SqlCatalogError::UnknownNetworkPolicy(id.to_string()).into())
        }
    }
    /// Removes all network policies in `network policies` from the transaction.
    ///
    /// Returns an error if any id in `network policy` is not found.
    ///
    /// NOTE: On error, there still may be some roles removed from the transaction. It
    /// is up to the caller to either abort the transaction or commit.
    pub fn remove_network_policies(
        &mut self,
        network_policies: &BTreeSet<NetworkPolicyId>,
    ) -> Result<(), CatalogError> {
        if network_policies.is_empty() {
            return Ok(());
        }

        let to_remove = network_policies
            .iter()
            .map(|policy_id| (NetworkPolicyKey { id: *policy_id }, None))
            .collect();
        let mut prev = self.network_policies.set_many(to_remove, self.op_id)?;
        assert!(
            prev.iter().all(|(k, _)| k.id.is_user()),
            "cannot delete non-user network policy"
        );

        prev.retain(|_k, v| v.is_none());
        if !prev.is_empty() {
            let err = prev.keys().map(|k| k.id.to_string()).join(", ");
            return Err(SqlCatalogError::UnknownNetworkPolicy(err).into());
        }

        Ok(())
    }
    /// Set persisted default privilege.
    ///
    /// DO NOT call this function in a loop, use [`Self::set_default_privileges`] instead.
    pub fn set_default_privilege(
        &mut self,
        role_id: RoleId,
        database_id: Option<DatabaseId>,
        schema_id: Option<SchemaId>,
        object_type: ObjectType,
        grantee: RoleId,
        privileges: Option<AclMode>,
    ) -> Result<(), CatalogError> {
        self.default_privileges.set(
            DefaultPrivilegesKey {
                role_id,
                database_id,
                schema_id,
                object_type,
                grantee,
            },
            privileges.map(|privileges| DefaultPrivilegesValue { privileges }),
            self.op_id,
        )?;
        Ok(())
    }

    /// Set persisted default privileges.
    pub fn set_default_privileges(
        &mut self,
        default_privileges: Vec<DefaultPrivilege>,
    ) -> Result<(), CatalogError> {
        if default_privileges.is_empty() {
            return Ok(());
        }

        let default_privileges = default_privileges
            .into_iter()
            .map(DurableType::into_key_value)
            .map(|(k, v)| (k, Some(v)))
            .collect();
        self.default_privileges
            .set_many(default_privileges, self.op_id)?;
        Ok(())
    }

    /// Set persisted system privilege.
    ///
    /// DO NOT call this function in a loop, use [`Self::set_system_privileges`] instead.
    pub fn set_system_privilege(
        &mut self,
        grantee: RoleId,
        grantor: RoleId,
        acl_mode: Option<AclMode>,
    ) -> Result<(), CatalogError> {
        self.system_privileges.set(
            SystemPrivilegesKey { grantee, grantor },
            acl_mode.map(|acl_mode| SystemPrivilegesValue { acl_mode }),
            self.op_id,
        )?;
        Ok(())
    }

    /// Set persisted system privileges.
    pub fn set_system_privileges(
        &mut self,
        system_privileges: Vec<MzAclItem>,
    ) -> Result<(), CatalogError> {
        if system_privileges.is_empty() {
            return Ok(());
        }

        let system_privileges = system_privileges
            .into_iter()
            .map(DurableType::into_key_value)
            .map(|(k, v)| (k, Some(v)))
            .collect();
        self.system_privileges
            .set_many(system_privileges, self.op_id)?;
        Ok(())
    }

    /// Set persisted setting.
    pub fn set_setting(&mut self, name: String, value: Option<String>) -> Result<(), CatalogError> {
        self.settings.set(
            SettingKey { name },
            value.map(|value| SettingValue { value }),
            self.op_id,
        )?;
        Ok(())
    }

    pub fn set_catalog_content_version(&mut self, version: String) -> Result<(), CatalogError> {
        self.set_setting(CATALOG_CONTENT_VERSION_KEY.to_string(), Some(version))
    }

    /// Insert persisted introspection source index.
    pub fn insert_introspection_source_indexes(
        &mut self,
        introspection_source_indexes: Vec<(ClusterId, String, CatalogItemId, GlobalId)>,
        temporary_oids: &HashSet<u32>,
    ) -> Result<(), CatalogError> {
        if introspection_source_indexes.is_empty() {
            return Ok(());
        }

        let amount = usize_to_u64(introspection_source_indexes.len());
        let oids = self.allocate_oids(amount, temporary_oids)?;
        let introspection_source_indexes: Vec<_> = introspection_source_indexes
            .into_iter()
            .zip_eq(oids)
            .map(
                |((cluster_id, name, item_id, index_id), oid)| IntrospectionSourceIndex {
                    cluster_id,
                    name,
                    item_id,
                    index_id,
                    oid,
                },
            )
            .collect();

        for introspection_source_index in introspection_source_indexes {
            let (key, value) = introspection_source_index.into_key_value();
            self.introspection_sources.insert(key, value, self.op_id)?;
        }

        Ok(())
    }

    /// Set persisted system object mappings.
    pub fn set_system_object_mappings(
        &mut self,
        mappings: Vec<SystemObjectMapping>,
    ) -> Result<(), CatalogError> {
        if mappings.is_empty() {
            return Ok(());
        }

        let mappings: BTreeMap<_, _> = mappings
            .into_iter()
            .map(DurableType::into_key_value)
            .map(|(k, v)| (k, Some(v)))
            .collect();
        self.system_gid_mapping.set_many(mappings, self.op_id)?;
        Ok(())
    }

    /// Sets persisted replicas without changing existing deployment ownership.
    pub fn set_replicas(&mut self, replicas: Vec<ClusterReplica>) -> Result<(), CatalogError> {
        if replicas.is_empty() {
            return Ok(());
        }

        let replicas = replicas
            .into_iter()
            .map(DurableType::into_key_value)
            .map(|(k, v)| (k, Some(v)))
            .collect();
        self.cluster_replicas.set_many(replicas, self.op_id)?;
        Ok(())
    }

    /// Set persisted configuration.
    pub fn set_config(&mut self, key: String, value: Option<u64>) -> Result<(), CatalogError> {
        match value {
            Some(value) => {
                let config = Config { key, value };
                let (key, value) = config.into_key_value();
                self.configs.set(key, Some(value), self.op_id)?;
            }
            None => {
                self.configs.set(ConfigKey { key }, None, self.op_id)?;
            }
        }
        Ok(())
    }

    /// Get the value of a persisted config.
    pub fn get_config(&self, key: String) -> Option<u64> {
        self.configs
            .get(&ConfigKey { key })
            .map(|entry| entry.value)
    }

    /// Claims a storage-usage interval and allocates its batch ID atomically.
    /// A crash after commit can leave the claimed interval without table rows.
    /// Claiming is at-most-once publication permission, not a delivery acknowledgement.
    pub fn claim_storage_usage_interval(
        &mut self,
        interval_start: u64,
        collection_timestamp: u64,
    ) -> Result<Option<u64>, CatalogError> {
        assert!(interval_start <= collection_timestamp);
        let key = crate::durable::STORAGE_USAGE_COLLECTION_TIMESTAMP_KEY.to_owned();
        if self
            .get_config(key.clone())
            .is_some_and(|ts| ts >= interval_start)
        {
            return Ok(None);
        }
        let ids =
            self.get_and_increment_id_by(crate::durable::STORAGE_USAGE_ID_ALLOC_KEY.to_owned(), 1)?;
        self.set_config(key, Some(collection_timestamp))?;
        Ok(Some(ids.into_element()))
    }

    /// Get the value of a persisted setting.
    pub fn get_setting(&self, name: String) -> Option<&str> {
        self.settings
            .get(&SettingKey { name })
            .map(|entry| &*entry.value)
    }

    pub fn get_builtin_migration_shard(&self) -> Option<ShardId> {
        self.get_setting(BUILTIN_MIGRATION_SHARD_KEY.to_string())
            .map(|shard_id| shard_id.parse().expect("valid ShardId"))
    }

    pub fn set_builtin_migration_shard(&mut self, shard_id: ShardId) -> Result<(), CatalogError> {
        self.set_setting(
            BUILTIN_MIGRATION_SHARD_KEY.to_string(),
            Some(shard_id.to_string()),
        )
    }

    pub fn get_expression_cache_shard(&self) -> Option<ShardId> {
        self.get_setting(EXPRESSION_CACHE_SHARD_KEY.to_string())
            .map(|shard_id| shard_id.parse().expect("valid ShardId"))
    }

    pub fn set_expression_cache_shard(&mut self, shard_id: ShardId) -> Result<(), CatalogError> {
        self.set_setting(
            EXPRESSION_CACHE_SHARD_KEY.to_string(),
            Some(shard_id.to_string()),
        )
    }

    /// Updates the catalog `with_0dt_deployment_max_wait` "config" value to
    /// match the `with_0dt_deployment_max_wait` "system var" value.
    ///
    /// These are mirrored so that we can toggle the flag with Launch Darkly,
    /// but use it in boot before Launch Darkly is available.
    pub fn set_0dt_deployment_max_wait(&mut self, value: Duration) -> Result<(), CatalogError> {
        self.set_config(
            WITH_0DT_DEPLOYMENT_MAX_WAIT.into(),
            Some(
                value
                    .as_millis()
                    .try_into()
                    .expect("max wait fits into u64"),
            ),
        )
    }

    /// Updates the catalog `with_0dt_deployment_ddl_check_interval` "config"
    /// value to match the `with_0dt_deployment_ddl_check_interval` "system var"
    /// value.
    ///
    /// These are mirrored so that we can toggle the flag with Launch Darkly,
    /// but use it in boot before Launch Darkly is available.
    pub fn set_0dt_deployment_ddl_check_interval(
        &mut self,
        value: Duration,
    ) -> Result<(), CatalogError> {
        self.set_config(
            WITH_0DT_DEPLOYMENT_DDL_CHECK_INTERVAL.into(),
            Some(
                value
                    .as_millis()
                    .try_into()
                    .expect("ddl check interval fits into u64"),
            ),
        )
    }

    /// Updates the catalog `0dt_deployment_panic_after_timeout` "config" value to
    /// match the `0dt_deployment_panic_after_timeout` "system var" value.
    ///
    /// These are mirrored so that we can toggle the flag with Launch Darkly,
    /// but use it in boot before Launch Darkly is available.
    pub fn set_enable_0dt_deployment_panic_after_timeout(
        &mut self,
        value: bool,
    ) -> Result<(), CatalogError> {
        self.set_config(
            ENABLE_0DT_DEPLOYMENT_PANIC_AFTER_TIMEOUT.into(),
            Some(u64::from(value)),
        )
    }

    /// Removes the catalog `with_0dt_deployment_max_wait` "config" value to
    /// match the `with_0dt_deployment_max_wait` "system var" value.
    ///
    /// These are mirrored so that we can toggle the flag with LaunchDarkly,
    /// but use it in boot before LaunchDarkly is available.
    pub fn reset_0dt_deployment_max_wait(&mut self) -> Result<(), CatalogError> {
        self.set_config(WITH_0DT_DEPLOYMENT_MAX_WAIT.into(), None)
    }

    /// Removes the catalog `with_0dt_deployment_ddl_check_interval` "config"
    /// value to match the `with_0dt_deployment_ddl_check_interval` "system var"
    /// value.
    ///
    /// These are mirrored so that we can toggle the flag with LaunchDarkly, but
    /// use it in boot before LaunchDarkly is available.
    pub fn reset_0dt_deployment_ddl_check_interval(&mut self) -> Result<(), CatalogError> {
        self.set_config(WITH_0DT_DEPLOYMENT_DDL_CHECK_INTERVAL.into(), None)
    }

    /// Removes the catalog `enable_0dt_deployment_panic_after_timeout` "config"
    /// value to match the `enable_0dt_deployment_panic_after_timeout` "system
    /// var" value.
    ///
    /// These are mirrored so that we can toggle the flag with LaunchDarkly, but
    /// use it in boot before LaunchDarkly is available.
    pub fn reset_enable_0dt_deployment_panic_after_timeout(&mut self) -> Result<(), CatalogError> {
        self.set_config(ENABLE_0DT_DEPLOYMENT_PANIC_AFTER_TIMEOUT.into(), None)
    }

    /// Updates the catalog `system_config_synced` "config" value to true.
    pub fn set_system_config_synced_once(&mut self) -> Result<(), CatalogError> {
        self.set_config(SYSTEM_CONFIG_SYNCED_KEY.into(), Some(1))
    }

    pub fn update_comment(
        &mut self,
        object_id: CommentObjectId,
        sub_component: Option<usize>,
        comment: Option<String>,
    ) -> Result<(), CatalogError> {
        let key = CommentKey {
            object_id,
            sub_component,
        };
        let value = comment.map(|c| CommentValue { comment: c });
        self.comments.set(key, value, self.op_id)?;

        Ok(())
    }

    pub fn drop_comments(
        &mut self,
        object_ids: &BTreeSet<CommentObjectId>,
    ) -> Result<(), CatalogError> {
        if object_ids.is_empty() {
            return Ok(());
        }

        self.comments
            .delete(|k, _v| object_ids.contains(&k.object_id), self.op_id);
        Ok(())
    }

    pub fn update_source_references(
        &mut self,
        source_id: CatalogItemId,
        references: Vec<SourceReference>,
        updated_at: u64,
    ) -> Result<(), CatalogError> {
        let key = SourceReferencesKey { source_id };
        let value = SourceReferencesValue {
            references,
            updated_at,
        };
        self.source_references.set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Upserts persisted system configuration `name` to `value`.
    pub fn upsert_system_config(&mut self, name: &str, value: String) -> Result<(), CatalogError> {
        let key = ServerConfigurationKey {
            name: name.to_string(),
        };
        let value = ServerConfigurationValue { value };
        self.system_configurations
            .set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Removes persisted system configuration `name`.
    pub fn remove_system_config(&mut self, name: &str) {
        let key = ServerConfigurationKey {
            name: name.to_string(),
        };
        self.system_configurations
            .set(key, None, self.op_id)
            .expect("cannot have uniqueness violation");
    }

    /// Removes all persisted system configurations.
    pub fn clear_system_configs(&mut self) {
        self.system_configurations.delete(|_k, _v| true, self.op_id);
    }

    /// Returns the persisted cluster-coherent scoped system configurations.
    pub fn get_cluster_system_configurations(
        &self,
    ) -> impl Iterator<Item = ClusterSystemConfiguration> + use<'_> {
        self.cluster_system_configurations
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    /// Upserts the persisted cluster-coherent scoped configuration `name` = `value`
    /// for `cluster_id`.
    pub fn upsert_cluster_system_config(
        &mut self,
        cluster_id: ClusterId,
        name: &str,
        value: String,
    ) -> Result<(), CatalogError> {
        let key = ClusterSystemConfigurationKey {
            cluster_id,
            name: name.to_string(),
        };
        let value = ClusterSystemConfigurationValue { value };
        self.cluster_system_configurations
            .set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Removes the persisted cluster-coherent scoped configuration `name` for
    /// `cluster_id`.
    pub fn remove_cluster_system_config(&mut self, cluster_id: ClusterId, name: &str) {
        let key = ClusterSystemConfigurationKey {
            cluster_id,
            name: name.to_string(),
        };
        self.cluster_system_configurations
            .set(key, None, self.op_id)
            .expect("cannot have uniqueness violation");
    }

    /// Returns the persisted replica-local scoped system configurations.
    pub fn get_replica_system_configurations(
        &self,
    ) -> impl Iterator<Item = ReplicaSystemConfiguration> + use<'_> {
        self.replica_system_configurations
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    /// Upserts the persisted replica-local scoped configuration `name` = `value`
    /// for `replica_id`.
    pub fn upsert_replica_system_config(
        &mut self,
        replica_id: ReplicaId,
        name: &str,
        value: String,
    ) -> Result<(), CatalogError> {
        let key = ReplicaSystemConfigurationKey {
            replica_id,
            deployment_generation: self.deployment_generation,
            name: name.to_string(),
        };
        let value = ReplicaSystemConfigurationValue { value };
        self.replica_system_configurations
            .set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Removes the persisted replica-local scoped configuration `name` for
    /// `replica_id`.
    pub fn remove_replica_system_config(&mut self, replica_id: ReplicaId, name: &str) {
        let key = ReplicaSystemConfigurationKey {
            replica_id,
            deployment_generation: self.deployment_generation,
            name: name.to_string(),
        };
        self.replica_system_configurations
            .set(key, None, self.op_id)
            .expect("cannot have uniqueness violation");
    }

    /// Allocates a stable adapter identity in this transaction.
    pub fn allocate_adapter_id(&mut self) -> Result<AdapterId, CatalogError> {
        self.get_and_increment_id(super::ADAPTER_ID_ALLOC_KEY.to_string())
            .map(AdapterId)
    }

    /// Looks up shared adapter intent by stable identity.
    pub fn get_adapter_declaration(&self, id: AdapterId) -> Option<AdapterDeclaration> {
        let key = AdapterDeclarationKey { id };
        self.adapter_declarations
            .get(&key)
            .cloned()
            .map(|value| AdapterDeclaration::from_key_value(key, value))
    }

    /// Returns shared adapter intent, including adapters without a current execution.
    pub fn get_adapter_declarations(&self) -> impl Iterator<Item = AdapterDeclaration> + use<'_> {
        self.adapter_declarations
            .items()
            .into_iter()
            .map(|(key, value)| AdapterDeclaration::from_key_value(key.clone(), value.clone()))
    }

    /// Stages a declaration without changing its stable identity.
    pub fn set_adapter_declaration(
        &mut self,
        declaration: AdapterDeclaration,
    ) -> Result<(), CatalogError> {
        let (key, value) = declaration.into_key_value();
        self.adapter_declarations
            .set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Removes shared intent and revokes only this adapter's executions and grants
    /// across deployments. The removal takes effect together at durable commit.
    pub fn remove_adapter_declaration(&mut self, id: AdapterId) -> Option<AdapterDeclaration> {
        let keys: Vec<_> = self
            .adapter_runtimes
            .items()
            .keys()
            .filter(|key| key.adapter_id == id)
            .map(|key| (*key).clone())
            .collect();
        for key in keys {
            self.adapter_runtimes.delete_by_key(key, self.op_id);
        }

        let key = AdapterDeclarationKey { id };
        let previous = self
            .adapter_declarations
            .delete_by_key(key.clone(), self.op_id);
        let retired = self.client_incarnations.delete(
            |_, client| client.realization == ClientRealization::Adapter(id),
            self.op_id,
        );
        let requirements = retired
            .into_iter()
            .flat_map(|(key, _)| self.client_requirement_keys(key.id))
            .collect::<BTreeSet<_>>();
        self.client_read_requirements
            .delete_by_keys(requirements, self.op_id);
        previous.map(|value| AdapterDeclaration::from_key_value(key, value))
    }

    /// Removes settings belonging to the explicitly qualified realizations.
    pub fn remove_replica_system_configs(&mut self, replicas: &BTreeSet<ClusterReplicaKey>) {
        self.replica_system_configurations.delete(
            |key, _| {
                replicas.contains(&ClusterReplicaKey {
                    id: key.replica_id,
                    deployment_generation: key.deployment_generation,
                })
            },
            self.op_id,
        );
    }

    pub(crate) fn insert_config(&mut self, key: String, value: u64) -> Result<(), CatalogError> {
        match self.configs.insert(
            ConfigKey { key: key.clone() },
            ConfigValue { value },
            self.op_id,
        ) {
            Ok(_) => Ok(()),
            Err(_) => Err(SqlCatalogError::ConfigAlreadyExists(key).into()),
        }
    }

    pub fn get_clusters(&self) -> impl Iterator<Item = Cluster> + use<'_> {
        self.clusters
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_cluster_replicas(&self) -> impl Iterator<Item = ClusterReplica> + use<'_> {
        self.cluster_replicas
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_cluster_replica_declaration(
        &self,
        id: ReplicaId,
    ) -> Option<ClusterReplicaDeclaration> {
        let key = ClusterReplicaDeclarationKey { id };
        self.cluster_replica_declarations
            .get(&key)
            .map(|value| DurableType::from_key_value(key, value.clone()))
    }

    pub fn get_cluster_replica_declarations(
        &self,
    ) -> impl Iterator<Item = ClusterReplicaDeclaration> + use<'_> {
        self.cluster_replica_declarations
            .items()
            .into_iter()
            .map(|(key, value)| DurableType::from_key_value(key.clone(), value.clone()))
    }

    /// Inserts or replaces shared replica intent, unique by cluster and name.
    pub fn set_cluster_replica_declaration(
        &mut self,
        declaration: ClusterReplicaDeclaration,
    ) -> Result<(), CatalogError> {
        let cluster_id = declaration.cluster_id;
        let replica_name = declaration.name.clone();
        let (key, value) = declaration.into_key_value();
        self.cluster_replica_declarations
            .set(key, Some(value), self.op_id)
            .map_err(|error| match error {
                DurableCatalogError::UniquenessViolation => {
                    let cluster = self
                        .clusters
                        .get(&ClusterKey { id: cluster_id })
                        .expect("cluster exists");
                    CatalogError::from(SqlCatalogError::DuplicateReplica(
                        replica_name,
                        cluster.name.clone(),
                    ))
                }
                error => error.into(),
            })?;
        Ok(())
    }

    /// Removes shared replica intent, returning it if present. Physical replicas are unchanged.
    pub fn remove_cluster_replica_declaration(
        &mut self,
        id: ReplicaId,
    ) -> Option<ClusterReplicaDeclaration> {
        let key = ClusterReplicaDeclarationKey { id };
        self.cluster_replica_declarations
            .delete_by_key(key.clone(), self.op_id)
            .map(|value| DurableType::from_key_value(key, value))
    }

    pub fn get_cluster_runtime(
        &self,
        cluster_id: ClusterId,
        deployment_generation: u64,
    ) -> Option<ClusterRuntime> {
        let key = ClusterRuntimeKey {
            cluster_id,
            deployment_generation,
        };
        self.cluster_runtimes
            .get(&key)
            .map(|value| DurableType::from_key_value(key, value.clone()))
    }

    pub fn get_cluster_runtimes(&self) -> impl Iterator<Item = ClusterRuntime> + use<'_> {
        self.cluster_runtimes
            .items()
            .into_iter()
            .map(|(key, value)| DurableType::from_key_value(key.clone(), value.clone()))
    }

    /// Inserts or replaces runtime state for exactly one cluster and deployment generation.
    pub fn set_cluster_runtime(&mut self, runtime: ClusterRuntime) -> Result<(), CatalogError> {
        let (key, value) = runtime.into_key_value();
        self.cluster_runtimes.set(key, Some(value), self.op_id)?;
        Ok(())
    }

    /// Removes runtime state for exactly one cluster and deployment generation, if present.
    pub fn remove_cluster_runtime(
        &mut self,
        cluster_id: ClusterId,
        deployment_generation: u64,
    ) -> Option<ClusterRuntime> {
        let key = ClusterRuntimeKey {
            cluster_id,
            deployment_generation,
        };
        self.cluster_runtimes
            .delete_by_key(key.clone(), self.op_id)
            .map(|value| DurableType::from_key_value(key, value))
    }

    /// Inserts or replaces runtime state for exactly one adapter and deployment generation.
    pub fn set_adapter_runtime(&mut self, runtime: AdapterRuntime) -> Result<(), CatalogError> {
        let (key, value) = runtime.into_key_value();
        self.adapter_runtimes.set(key, Some(value), self.op_id)?;
        Ok(())
    }

    pub fn get_databases(&self) -> impl Iterator<Item = Database> + use<'_> {
        self.databases
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_roles(&self) -> impl Iterator<Item = Role> + use<'_> {
        self.roles
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_network_policies(&self) -> impl Iterator<Item = NetworkPolicy> + use<'_> {
        self.network_policies
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_system_object_mappings(
        &self,
    ) -> impl Iterator<Item = SystemObjectMapping> + use<'_> {
        self.system_gid_mapping
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_schemas(&self) -> impl Iterator<Item = Schema> + use<'_> {
        self.schemas
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_system_configurations(&self) -> impl Iterator<Item = SystemConfiguration> + use<'_> {
        self.system_configurations
            .items()
            .into_iter()
            .map(|(k, v)| DurableType::from_key_value(k.clone(), v.clone()))
    }

    pub fn get_schema(&self, id: &SchemaId) -> Option<Schema> {
        let key = SchemaKey { id: *id };
        self.schemas
            .get(&key)
            .map(|v| DurableType::from_key_value(key, v.clone()))
    }

    pub fn get_introspection_source_indexes(
        &self,
        cluster_id: ClusterId,
    ) -> BTreeMap<&str, (GlobalId, u32)> {
        self.introspection_sources
            .items()
            .into_iter()
            .filter(|(k, _v)| k.cluster_id == cluster_id)
            .map(|(k, v)| (k.name.as_str(), (v.global_id.into(), v.oid)))
            .collect()
    }

    pub fn get_catalog_content_version(&self) -> Option<&str> {
        self.settings
            .get(&SettingKey {
                name: CATALOG_CONTENT_VERSION_KEY.to_string(),
            })
            .map(|value| &*value.value)
    }

    pub fn get_authentication_mock_nonce(&self) -> Option<String> {
        self.settings
            .get(&SettingKey {
                name: MOCK_AUTHENTICATION_NONCE_KEY.to_string(),
            })
            .map(|value| value.value.clone())
    }

    /// Commit the current operation within the transaction. This does not cause anything to be
    /// written durably, but signals to the current transaction that we are moving on to the next
    /// operation.
    ///
    /// Returns the updates of the committed operation.
    #[must_use]
    pub fn get_and_commit_op_updates(&mut self) -> Vec<StateUpdate> {
        let updates = self.get_op_updates();
        self.commit_op();
        updates
    }

    fn get_op_updates(&self) -> Vec<StateUpdate> {
        fn get_collection_op_updates<'a, T>(
            table_txn: &'a TableTransaction<T::Key, T::Value>,
            kind_fn: impl Fn(T) -> StateUpdateKind + 'a,
            op: Timestamp,
        ) -> impl Iterator<Item = (StateUpdateKind, StateDiff)> + 'a
        where
            T::Key: Ord + Eq + Clone + Debug,
            T::Value: Ord + Clone + Debug,
            T: DurableType,
        {
            table_txn
                .pending
                .iter()
                .flat_map(|(k, vs)| vs.into_iter().map(move |v| (k, v)))
                .filter_map(move |(k, v)| {
                    if v.ts == op {
                        let key = k.clone();
                        let value = v.value.clone();
                        let diff = v.diff.clone().try_into().expect("invalid diff");
                        let update = DurableType::from_key_value(key, value);
                        let kind = kind_fn(update);
                        Some((kind, diff))
                    } else {
                        None
                    }
                })
        }

        fn get_large_collection_op_updates<'a, T>(
            collection: &'a Vec<(T::Key, Diff, Timestamp)>,
            kind_fn: impl Fn(T) -> StateUpdateKind + 'a,
            op: Timestamp,
        ) -> impl Iterator<Item = (StateUpdateKind, StateDiff)> + 'a
        where
            T::Key: Ord + Eq + Clone + Debug,
            T: DurableType<Value = ()>,
        {
            collection.iter().filter_map(move |(k, diff, ts)| {
                if *ts == op {
                    let key = k.clone();
                    let diff = diff.clone().try_into().expect("invalid diff");
                    let update = DurableType::from_key_value(key, ());
                    let kind = kind_fn(update);
                    Some((kind, diff))
                } else {
                    None
                }
            })
        }

        let Transaction {
            durable_catalog: _,
            is_bootstrap_complete: _,
            is_savepoint: _,
            deployment_generation: _,
            prewarming_plan_build: _,
            read_protection_index: _,
            oid_index: _,
            databases,
            schemas,
            items,
            comments,
            roles,
            role_auth,
            clusters,
            network_policies,
            cluster_replicas,
            adapter_declarations,
            cluster_replica_declarations,
            cluster_runtimes,
            adapter_runtimes,
            introspection_sources,
            system_gid_mapping,
            system_configurations,
            cluster_system_configurations,
            replica_system_configurations,
            default_privileges,
            source_references,
            system_privileges,
            audit_log_updates,
            storage_collection_metadata,
            collection_compaction_bounds,
            maintained_read_requirements,
            client_incarnations,
            written_plans,
            client_read_requirements,
            client_requirement_predecessors: _,
            unfinalized_shards,
            // Not representable as a `StateUpdate`.
            id_allocator: _,
            configs: _,
            settings: _,
            txn_wal_shard: _,
            upper,
            op_id: _,
            commit_capability: _,
        } = &self;

        let updates = std::iter::empty()
            .chain(get_collection_op_updates(
                roles,
                StateUpdateKind::Role,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                role_auth,
                StateUpdateKind::RoleAuth,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                databases,
                StateUpdateKind::Database,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                schemas,
                StateUpdateKind::Schema,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                default_privileges,
                StateUpdateKind::DefaultPrivilege,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                system_privileges,
                StateUpdateKind::SystemPrivilege,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                system_configurations,
                StateUpdateKind::SystemConfiguration,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                cluster_system_configurations,
                StateUpdateKind::ClusterSystemConfiguration,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                replica_system_configurations,
                StateUpdateKind::ReplicaSystemConfiguration,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                clusters,
                StateUpdateKind::Cluster,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                network_policies,
                StateUpdateKind::NetworkPolicy,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                introspection_sources,
                StateUpdateKind::IntrospectionSourceIndex,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                cluster_replicas,
                StateUpdateKind::ClusterReplica,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                adapter_declarations,
                StateUpdateKind::AdapterDeclaration,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                cluster_replica_declarations,
                StateUpdateKind::ClusterReplicaDeclaration,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                cluster_runtimes,
                StateUpdateKind::ClusterRuntime,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                adapter_runtimes,
                StateUpdateKind::AdapterRuntime,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                system_gid_mapping,
                StateUpdateKind::SystemObjectMapping,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                items,
                StateUpdateKind::Item,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                comments,
                StateUpdateKind::Comment,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                source_references,
                StateUpdateKind::SourceReferences,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                storage_collection_metadata,
                StateUpdateKind::StorageCollectionMetadata,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                collection_compaction_bounds,
                StateUpdateKind::CollectionCompactionBound,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                maintained_read_requirements,
                StateUpdateKind::MaintainedReadRequirement,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                client_incarnations,
                StateUpdateKind::ClientIncarnation,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                written_plans,
                StateUpdateKind::WrittenPlan,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                client_read_requirements,
                StateUpdateKind::ClientReadRequirement,
                self.op_id,
            ))
            .chain(get_collection_op_updates(
                unfinalized_shards,
                StateUpdateKind::UnfinalizedShard,
                self.op_id,
            ))
            .chain(get_large_collection_op_updates(
                audit_log_updates,
                StateUpdateKind::AuditLog,
                self.op_id,
            ))
            .map(|(kind, diff)| StateUpdate {
                kind,
                ts: upper.clone(),
                diff,
            })
            .collect();

        updates
    }

    pub fn is_savepoint(&self) -> bool {
        self.is_savepoint
    }

    fn commit_op(&mut self) {
        self.op_id += 1;
    }

    pub fn op_id(&self) -> Timestamp {
        self.op_id
    }

    pub fn upper(&self) -> mz_repr::Timestamp {
        self.upper
    }

    /// Registers a realization with no current execution. The identity and its
    /// protection become usable only after durable commit.
    pub fn create_client_incarnation(
        &mut self,
        realization: ClientRealization,
    ) -> Result<u64, CatalogError> {
        self.replace_client_incarnation(realization, None)
    }

    /// Certifies retirement at this transaction's prefix, using the same rule as
    /// `ClientIncarnationRetirement`. Mere absence is not sufficient.
    pub(crate) fn is_client_incarnation_retired(&self, incarnation: u64) -> bool {
        self.id_allocator
            .get(&IdAllocKey {
                name: crate::durable::CLIENT_INCARNATION_ALLOC_KEY.to_owned(),
            })
            .is_some_and(|allocator| incarnation < allocator.next_id)
            && self
                .client_incarnations
                .get(&ClientIncarnationKey { id: incarnation })
                .is_none()
    }

    fn allocate_client_incarnation(
        &mut self,
        realization: ClientRealization,
    ) -> Result<u64, CatalogError> {
        if let ClientRealization::Replica(id) = realization {
            if self
                .cluster_replicas
                .get(&ClusterReplicaKey {
                    id,
                    deployment_generation: self.deployment_generation,
                })
                .is_none()
            {
                return Err(DurableCatalogError::InvalidReadProtection(format!(
                    "replica {id} does not exist"
                ))
                .into());
            }
        }
        if let ClientRealization::Adapter(id) = realization
            && self
                .adapter_declarations
                .get(&AdapterDeclarationKey { id })
                .is_none()
        {
            return Err(DurableCatalogError::InvalidReadProtection(format!(
                "adapter {id} does not exist"
            ))
            .into());
        }
        let name = crate::durable::CLIENT_INCARNATION_ALLOC_KEY.to_string();
        if self
            .id_allocator
            .get(&IdAllocKey { name: name.clone() })
            .is_none()
        {
            self.insert_id_allocator(name.clone(), 1)?;
        }
        let id = self.get_and_increment_id(name)?;
        self.client_incarnations.insert(
            ClientIncarnationKey { id },
            ClientIncarnationValue {
                deployment_generation: self.deployment_generation,
                realization,
            },
            self.op_id,
        )?;
        Ok(id)
    }

    /// Replaces this realization's execution, retaining its committed protection.
    ///
    /// The caller captures `expected` once and retains it across transaction
    /// retries. A mismatch is terminal for that startup attempt. The successor
    /// must adopt the transferred requirements before publishing its own aggregate.
    /// The returned identity becomes usable only after this transaction commits.
    pub fn replace_client_incarnation(
        &mut self,
        realization: ClientRealization,
        expected: Option<u64>,
    ) -> Result<u64, CatalogError> {
        let mut current = BTreeSet::new();
        self.client_incarnations.for_values(|key, value| {
            if value.deployment_generation == self.deployment_generation
                && value.realization == realization
            {
                current.insert(key.id);
            }
        });
        if current != expected.into_iter().collect() {
            return Err(DurableCatalogError::InvalidReadProtection(format!(
                "realization execution changed: expected {expected:?}, found {current:?}"
            ))
            .into());
        }
        let successor = self.allocate_client_incarnation(realization)?;
        if let Some(predecessor) = expected {
            let requirements = self.client_requirement_keys(predecessor);
            let mut updates = BTreeMap::new();
            for key in requirements {
                if let Some(value) = self.client_read_requirements.get(&key).cloned() {
                    updates.insert(
                        ClientReadRequirementKey {
                            incarnation: successor,
                            id: key.id,
                        },
                        Some(value),
                    );
                    updates.insert(key, None);
                }
            }
            self.client_read_requirements
                .set_many(updates, self.op_id)?;
            self.client_incarnations
                .delete_by_key(ClientIncarnationKey { id: predecessor }, self.op_id);
            let original = self
                .client_requirement_predecessors
                .get(&predecessor)
                .copied()
                .unwrap_or(predecessor);
            self.client_requirement_predecessors
                .insert(successor, original);
        }
        Ok(successor)
    }

    /// Adds or strengthens the requested grants without advancing or releasing
    /// any existing protection. Returns the exact staged frontier for each
    /// requested collection, including stronger grants already present.
    ///
    /// The caller must validate and durably commit before adopting these grants.
    pub fn grant_client_read_requirements(
        &mut self,
        incarnation: u64,
        mut requirements: BTreeMap<GlobalId, mz_repr::Timestamp>,
    ) -> Result<BTreeMap<GlobalId, mz_repr::Timestamp>, CatalogError> {
        self.ensure_client_incarnation(incarnation)?;
        let mut updates = BTreeMap::new();
        for (id, frontier) in &mut requirements {
            let key = ClientReadRequirementKey {
                incarnation,
                id: *id,
            };
            if let Some(previous) = self.client_read_requirements.get(&key) {
                *frontier = (*frontier).min(previous.frontier);
                if *frontier == previous.frontier {
                    continue;
                }
            }
            updates.insert(
                key,
                Some(ClientReadRequirementValue {
                    frontier: *frontier,
                }),
            );
        }
        self.client_read_requirements
            .set_many(updates, self.op_id)?;
        Ok(requirements)
    }

    /// Advances only the supplied per-collection frontiers. `None` releases a grant.
    /// Unmentioned grants remain unchanged. Individual hold counts belong to the
    /// execution, not the durable catalog.
    ///
    /// Input requirements must already account for logical dependencies. The
    /// caller must validate and durably commit before using changed protection.
    pub fn update_client_read_requirements(
        &mut self,
        incarnation: u64,
        requirements: BTreeMap<GlobalId, Option<mz_repr::Timestamp>>,
    ) -> Result<(), CatalogError> {
        self.ensure_client_incarnation(incarnation)?;
        for (id, frontier) in &requirements {
            if let Some(frontier) = frontier {
                let key = ClientReadRequirementKey {
                    incarnation,
                    id: *id,
                };
                if !self
                    .client_read_requirements
                    .get(&key)
                    .is_some_and(|previous| previous.frontier <= *frontier)
                {
                    return Err(DurableCatalogError::InvalidReadProtection(format!(
                        "client {incarnation} cannot advance missing or later grant for {id} to {frontier}"
                    ))
                    .into());
                }
            }
        }
        let updates = requirements
            .into_iter()
            .filter_map(|(id, frontier)| {
                let key = ClientReadRequirementKey { incarnation, id };
                let value = frontier.map(|frontier| ClientReadRequirementValue { frontier });
                (self.client_read_requirements.get(&key) != value.as_ref()).then_some((key, value))
            })
            .collect();
        self.client_read_requirements
            .set_many(updates, self.op_id)?;
        Ok(())
    }

    fn ensure_client_incarnation(&self, incarnation: u64) -> Result<(), CatalogError> {
        let key = ClientIncarnationKey { id: incarnation };
        let previous = self.client_incarnations.get(&key).ok_or_else(|| {
            DurableCatalogError::InvalidReadProtection(format!(
                "client incarnation {incarnation} is closed or missing"
            ))
        })?;
        if previous.deployment_generation != self.deployment_generation {
            return Err(DurableCatalogError::InvalidReadProtection(format!(
                "client incarnation {incarnation} belongs to deployment {}, not {}",
                previous.deployment_generation, self.deployment_generation,
            ))
            .into());
        }
        if let Some(id) = previous.realization.replica_id()
            && self
                .cluster_replicas
                .get(&ClusterReplicaKey {
                    id,
                    deployment_generation: self.deployment_generation,
                })
                .is_none()
        {
            return Err(DurableCatalogError::InvalidReadProtection(format!(
                "client incarnation {incarnation} belongs to removed replica {id}"
            ))
            .into());
        }
        if let ClientRealization::Adapter(id) = previous.realization
            && self
                .adapter_declarations
                .get(&AdapterDeclarationKey { id })
                .is_none()
        {
            return Err(DurableCatalogError::InvalidReadProtection(format!(
                "client incarnation {incarnation} belongs to removed adapter {id}"
            ))
            .into());
        }
        Ok(())
    }

    fn client_requirement_keys(&self, incarnation: u64) -> BTreeSet<ClientReadRequirementKey> {
        self.read_protection_index
            .client_targets
            .get(&incarnation)
            .into_iter()
            .flat_map(|targets| targets.keys())
            .map(|id| ClientReadRequirementKey {
                incarnation,
                id: *id,
            })
            .chain(
                self.client_read_requirements
                    .pending
                    .keys()
                    .filter(|key| key.incarnation == incarnation)
                    .cloned(),
            )
            .collect()
    }

    /// Stages a storage collection's or index's compaction permission.
    ///
    /// A first storage bound must accompany collection birth. The caller must
    /// secure actual readability at that bound, including when reusing a shard.
    /// Validation checks committed permission and read requirements, not physical
    /// frontiers. An index's initial bound must be justified by its protected inputs.
    /// `None` denotes the empty frontier, not an ungoverned collection.
    /// Bound-advancing writers must use [`crate::catalog::Catalog::transact`],
    /// which also enforces retention derived from the native catalog definitions.
    pub fn set_collection_compaction_bound(
        &mut self,
        id: GlobalId,
        frontier: Option<mz_repr::Timestamp>,
    ) -> Result<(), CatalogError> {
        self.collection_compaction_bounds.set(
            CollectionCompactionBoundKey { id },
            Some(CollectionCompactionBoundValue { frontier }),
            self.op_id,
        )?;
        Ok(())
    }

    /// Returns the candidate permission, distinguishing absence from completion.
    pub(crate) fn proposed_compaction_bound(
        &self,
        id: GlobalId,
    ) -> Option<timely::progress::Antichain<mz_repr::Timestamp>> {
        self.collection_compaction_bounds
            .get(&CollectionCompactionBoundKey { id })
            .map(|bound| bound.frontier.into_iter().collect())
    }

    /// Returns committed permission, or the first staged birth permission.
    /// Later proposals in the same batch cannot justify their own advancement.
    pub(crate) fn initial_compaction_bound(
        &self,
        id: GlobalId,
    ) -> Option<timely::progress::Antichain<mz_repr::Timestamp>> {
        let key = CollectionCompactionBoundKey { id };
        self.collection_compaction_bounds
            .initial
            .get(&key)
            .or_else(|| {
                self.collection_compaction_bounds
                    .pending
                    .get(&key)?
                    .iter()
                    .find(|update| update.diff == Diff::ONE)
                    .map(|update| &update.value)
            })
            .map(|bound| bound.frontier.into_iter().collect())
    }

    /// Returns all permission identities touched by this transaction.
    pub(crate) fn changed_compaction_bounds(&self) -> impl Iterator<Item = GlobalId> + '_ {
        self.collection_compaction_bounds
            .pending
            .keys()
            .map(|key| key.id)
    }

    /// Returns recovery requirements whose selected imports need revalidation.
    pub(crate) fn changed_maintained_read_requirements(
        &self,
    ) -> impl Iterator<Item = GlobalId> + '_ {
        self.maintained_read_requirements
            .pending
            .keys()
            .map(|key| key.id)
    }

    /// Resolves an input shard against the candidate collection lifetimes.
    pub(crate) fn retention_input_shard(&self, id: GlobalId) -> Option<ShardId> {
        self.storage_collection_metadata
            .get(&StorageCollectionMetadataKey { id })
            .map(|metadata| metadata.shard)
    }

    /// Stages a maintained read requirement, checked against permission at commit.
    ///
    /// The caller supplies all logical inputs and may advance the required frontier
    /// only when recovery no longer needs earlier history. `None` marks completion.
    pub fn set_maintained_read_requirement(
        &mut self,
        id: GlobalId,
        inputs: BTreeSet<GlobalId>,
        frontier: Option<mz_repr::Timestamp>,
    ) -> Result<(), CatalogError> {
        self.maintained_read_requirements.set(
            MaintainedReadRequirementKey { id },
            Some(MaintainedReadRequirementValue { inputs, frontier }),
            self.op_id,
        )?;
        Ok(())
    }

    /// Stages protection records in bulk, checked against the final state at commit.
    ///
    /// The caller must satisfy the readability and recovery contracts of
    /// [`Self::set_collection_compaction_bound`] and [`Self::set_maintained_read_requirement`].
    /// Advancement requires the native catalog transaction's object-retention check.
    /// For repeated IDs in either vector, the last record wins.
    pub fn set_read_protection(
        &mut self,
        requirements: Vec<MaintainedReadRequirement>,
        bounds: Vec<CollectionCompactionBound>,
    ) -> Result<(), CatalogError> {
        self.maintained_read_requirements.set_many(
            requirements
                .into_iter()
                .map(|requirement| {
                    let (key, value) = requirement.into_key_value();
                    (key, Some(value))
                })
                .collect(),
            self.op_id,
        )?;
        self.collection_compaction_bounds.set_many(
            bounds
                .into_iter()
                .map(|bound| {
                    let (key, value) = bound.into_key_value();
                    (key, Some(value))
                })
                .collect(),
            self.op_id,
        )?;
        Ok(())
    }

    fn pending_index_identities(&self) -> (ReadProtectionIndex, BTreeSet<GlobalId>) {
        let mut index = self.read_protection_index.clone();
        let mut touched = BTreeSet::new();
        // Only pending owner keys are visited. Include intermediate identities for
        // retirement, but apply only initial/final identities to the projection.
        macro_rules! project {
            ($table:expr, $identity:expr) => {
                for (key, updates) in &$table.pending {
                    let identity = $identity;
                    for value in $table
                        .initial
                        .get(key)
                        .into_iter()
                        .chain(updates.iter().map(|u| &u.value))
                    {
                        if let Some(id) = identity(key, value) {
                            touched.insert(id);
                        }
                    }
                    if let Some(id) = $table.initial.get(key).and_then(|v| identity(key, v)) {
                        index.update_identity(id, -1);
                    }
                    if let Some(id) = $table.get(key).and_then(|v| identity(key, v)) {
                        index.update_identity(id, 1);
                    }
                }
            };
        }
        project!(self.items, |_: &ItemKey, v: &ItemValue| {
            (v.item_type() == CatalogItemType::Index).then_some(v.global_id)
        });
        project!(
            self.system_gid_mapping,
            |k: &GidMappingKey, v: &GidMappingValue| {
                (k.object_type == CatalogItemType::Index).then_some(GlobalId::from(v.global_id))
            }
        );
        project!(
            self.introspection_sources,
            |_: &ClusterIntrospectionSourceIndexKey, v: &ClusterIntrospectionSourceIndexValue| {
                Some(GlobalId::from(v.global_id))
            }
        );
        (index, touched)
    }

    fn current_read_protection_index(&self) -> ReadProtectionIndex {
        let (mut index, _) = self.pending_index_identities();
        for key in self.client_read_requirements.pending.keys() {
            if self.client_read_requirements.initial.contains_key(key) {
                index.update_client_requirement(key, -1);
            }
            if self.client_read_requirements.get(key).is_some() {
                index.update_client_requirement(key, 1);
            }
        }
        for key in self.maintained_read_requirements.pending.keys() {
            if let Some(value) = self.maintained_read_requirements.initial.get(key) {
                index.update_requirement(key.id, value, -1);
            }
            if let Some(value) = self.maintained_read_requirements.get(key) {
                index.update_requirement(key.id, value, 1);
            }
        }
        index
    }

    /// Index identities touched by the batch that have no surviving definition.
    pub(crate) fn retired_index_ids(&self) -> impl Iterator<Item = GlobalId> + use<> {
        let (index, touched) = self.pending_index_identities();
        touched
            .into_iter()
            .filter(move |id| !index.contains_index(*id))
    }

    /// Retires sparse bounds for index identities absent from the final batch.
    ///
    /// Call after staging all lifetime changes, before extracting adapter updates,
    /// exporting a dry-run snapshot, or validating/committing the transaction.
    /// Repeated calls are safe without intervening lifetime changes. Storage bound
    /// cleanup belongs to `delete_collection_metadata`.
    pub fn finalize_index_compaction_bounds(&mut self) {
        let retired = self
            .retired_index_ids()
            .filter(|id| {
                let key = StorageCollectionMetadataKey { id: *id };
                self.storage_collection_metadata.get(&key).is_none()
                    && !self.storage_collection_metadata.initial.contains_key(&key)
            })
            .map(|id| CollectionCompactionBoundKey { id })
            .collect::<Vec<_>>();
        self.collection_compaction_bounds
            .delete_by_keys(retired, self.op_id);
    }

    /// Validates ownership only for changed items. Retired executions may leave
    /// existing items behind until background reclamation, but cannot create new
    /// ones. Ownership cannot move when a definition or its privileges change.
    pub fn validate_ephemeral_item_ownership(&self) -> Result<(), CatalogError> {
        for key in self.items.changed_keys() {
            let Some(item) = self.items.get(key) else {
                continue;
            };
            let invalid = |reason| {
                CatalogError::from(DurableCatalogError::NotWritable(format!(
                    "invalid temporary ownership for {}: {reason}",
                    key.id
                )))
            };
            let ownership = (
                item.ephemeral_owner_session,
                item.ephemeral_owner_incarnation,
            );
            if ownership.0.is_some() != ownership.1.is_some() {
                return Err(invalid("session and execution must be present together"));
            }
            if let Some(initial) = self.items.initial.get(key) {
                if ownership
                    != (
                        initial.ephemeral_owner_session,
                        initial.ephemeral_owner_incarnation,
                    )
                {
                    return Err(invalid("ownership is immutable"));
                }
                continue;
            }
            if let Some(incarnation) = item.ephemeral_owner_incarnation {
                let Some(owner) = self
                    .client_incarnations
                    .get(&ClientIncarnationKey { id: incarnation })
                else {
                    return Err(invalid("creating execution is not live"));
                };
                if owner.deployment_generation != self.deployment_generation
                    || !matches!(owner.realization, ClientRealization::Adapter(_))
                {
                    return Err(invalid(
                        "creating execution must be an adapter in this deployment",
                    ));
                }
            }
        }
        Ok(())
    }

    /// Validates changed protection records and affected unchanged consumers.
    ///
    /// Requires a valid initial snapshot and its matching derived projection.
    /// Call after finalization and before entering a commit path that treats errors as fatal.
    pub fn validate_read_protection(&self) -> Result<(), CatalogError> {
        let invalid =
            |message| CatalogError::from(DurableCatalogError::InvalidReadProtection(message));
        let (indexes, mut touched) = self.pending_index_identities();
        touched.extend(
            self.storage_collection_metadata
                .pending
                .keys()
                .map(|k| k.id),
        );
        touched.extend(
            self.collection_compaction_bounds
                .pending
                .keys()
                .map(|k| k.id),
        );
        let storage_exists = |id| {
            self.storage_collection_metadata
                .get(&StorageCollectionMetadataKey { id })
                .is_some()
        };
        let owns_bound = |id| storage_exists(id) || indexes.contains_index(id);
        let protected_initially = self
            .configs
            .initial
            .get(&ConfigKey {
                key: "catalog_read_protection_enabled".to_string(),
            })
            .is_some_and(|v| v.value == 1);

        // Baseline comparison preserves history across delete/reinsert and ID swaps.
        for id in &touched {
            let key = CollectionCompactionBoundKey { id: *id };
            let initial = self.collection_compaction_bounds.initial.get(&key);
            let bound = self.collection_compaction_bounds.get(&key);
            if owns_bound(*id) {
                if let Some(initial) = initial {
                    let Some(bound) = bound else {
                        return Err(invalid(format!(
                            "collection {id} lost its compaction bound"
                        )));
                    };
                    let monotonic = match (initial.frontier, bound.frontier) {
                        (_, None) => true,
                        (Some(initial), Some(final_frontier)) => initial <= final_frontier,
                        (None, Some(_)) => false,
                    };
                    if !monotonic {
                        return Err(invalid(format!(
                            "collection {id} compaction bound regressed"
                        )));
                    }
                }
            }
            if bound.is_some() {
                if initial.is_none()
                    && (self
                        .storage_collection_metadata
                        .initial
                        .contains_key(&StorageCollectionMetadataKey { id: *id })
                        || (self.read_protection_index.contains_index(*id) && !protected_initially))
                {
                    return Err(invalid(format!(
                        "cannot introduce a compaction bound for existing collection {id}"
                    )));
                }
                if !owns_bound(*id) {
                    return Err(invalid(format!(
                        "compaction bound owner {id} has neither storage metadata nor an index identity"
                    )));
                }
            }
        }

        let check_input = |owner, input, required| {
            let readable = storage_exists(input)
                && self
                    .collection_compaction_bounds
                    .get(&CollectionCompactionBoundKey { id: input })
                    .and_then(|bound| bound.frontier)
                    .is_some_and(|bound| bound <= required);
            if readable {
                Ok(())
            } else {
                Err(invalid(format!(
                    "read requirement {owner} needs input {input} readable at {required}"
                )))
            }
        };
        let changed_requirements = self
            .maintained_read_requirements
            .pending
            .keys()
            .map(|k| k.id)
            .chain(
                self.storage_collection_metadata
                    .pending
                    .keys()
                    .map(|k| k.id),
            )
            .collect::<BTreeSet<_>>();
        for id in &changed_requirements {
            let Some(requirement) = self
                .maintained_read_requirements
                .get(&MaintainedReadRequirementKey { id: *id })
            else {
                continue;
            };
            if !storage_exists(*id) {
                return Err(invalid(format!(
                    "read requirement owner {id} has no storage metadata"
                )));
            }
            if let Some(required) = requirement.frontier {
                for input in &requirement.inputs {
                    check_input(*id, *input, required)?;
                }
            }
        }
        // Client requirements name their direct target. Index input coverage is
        // checked by the adapter, using independent storage-leaf requirements.
        let mut client_keys: BTreeSet<_> = self
            .client_read_requirements
            .pending
            .keys()
            .cloned()
            .collect();
        for id in &touched {
            if let Some(clients) = self.read_protection_index.client_consumers.get(id) {
                client_keys.extend(clients.keys().map(|incarnation| ClientReadRequirementKey {
                    incarnation: *incarnation,
                    id: *id,
                }));
            }
        }
        for key in self.client_incarnations.pending.keys() {
            // Renewal alone does not revisit the incarnation's requirements.
            if self.client_incarnations.get(key).is_none() {
                client_keys.extend(self.client_requirement_keys(key.id));
            }
        }
        for key in client_keys {
            let Some(requirement) = self.client_read_requirements.get(&key) else {
                continue;
            };
            if self
                .client_incarnations
                .get(&ClientIncarnationKey {
                    id: key.incarnation,
                })
                .is_none()
            {
                return Err(invalid(format!(
                    "client requirement references closed incarnation {}",
                    key.incarnation
                )));
            }
            let new_grant = self
                .client_read_requirements
                .initial
                .get(&ClientReadRequirementKey {
                    incarnation: self
                        .client_requirement_predecessors
                        .get(&key.incarnation)
                        .copied()
                        .unwrap_or(key.incarnation),
                    id: key.id,
                })
                .is_none_or(|initial| requirement.frontier < initial.frontier);
            let storage_initially = self
                .storage_collection_metadata
                .initial
                .contains_key(&StorageCollectionMetadataKey { id: key.id });
            // Existing index grants may drain after index retirement. They cannot
            // recreate the index or its permission, nor grant earlier history.
            if (new_grant && !owns_bound(key.id)) || (storage_initially && !storage_exists(key.id))
            {
                return Err(invalid(format!(
                    "client requirement target {} has no live storage or index identity",
                    key.id
                )));
            }
            let bound = self
                .collection_compaction_bounds
                .get(&CollectionCompactionBoundKey { id: key.id });
            if bound.is_some_and(|bound| {
                bound
                    .frontier
                    .is_none_or(|frontier| frontier > requirement.frontier)
            }) || (storage_exists(key.id) && bound.is_none())
            {
                return Err(invalid(format!(
                    "client incarnation {} needs target {} readable at {}",
                    key.incarnation, key.id, requirement.frontier
                )));
            }
        }
        for input in touched {
            if let Some(consumers) = self.read_protection_index.active_consumers.get(&input) {
                for (owner, _) in consumers {
                    if changed_requirements.contains(owner) {
                        continue;
                    }
                    let requirement = self
                        .maintained_read_requirements
                        .get(&MaintainedReadRequirementKey { id: *owner })
                        .expect("reverse edge has an unchanged requirement");
                    check_input(
                        *owner,
                        input,
                        requirement.frontier.expect("reverse edge is active"),
                    )?;
                }
            }
        }
        Ok(())
    }

    fn ensure_committable(&self) -> Result<(), CatalogError> {
        match self.commit_capability {
            Some(_) => Ok(()),
            None => Err(DurableCatalogError::DryRunTransaction.into()),
        }
    }

    pub(crate) fn is_prewarming(&self) -> bool {
        self.prewarming_plan_build.is_some()
    }

    pub(crate) fn validate_prewarming_writes(&self) -> Result<(), CatalogError> {
        let Some(build) = &self.prewarming_plan_build else {
            return Ok(());
        };
        // Exhaustive destructuring makes each new collection an explicit authority decision.
        let Transaction {
            durable_catalog: _,
            is_bootstrap_complete: _,
            is_savepoint: _,
            deployment_generation,
            prewarming_plan_build: _,
            read_protection_index: _,
            oid_index: _,
            databases,
            schemas,
            items,
            comments,
            roles,
            role_auth,
            clusters,
            cluster_replicas,
            adapter_declarations,
            cluster_replica_declarations,
            cluster_runtimes,
            adapter_runtimes,
            introspection_sources,
            id_allocator,
            configs,
            settings,
            system_gid_mapping,
            system_configurations,
            cluster_system_configurations,
            replica_system_configurations,
            default_privileges,
            source_references,
            system_privileges,
            network_policies,
            storage_collection_metadata,
            collection_compaction_bounds: _,
            maintained_read_requirements: _,
            client_incarnations,
            written_plans,
            client_read_requirements,
            client_requirement_predecessors: _,
            unfinalized_shards,
            txn_wal_shard,
            audit_log_updates,
            upper: _,
            op_id: _,
            commit_capability: _,
        } = self;
        let denied = |what: &str| {
            CatalogError::from(DurableCatalogError::NotWritable(format!(
                "prewarming deployment cannot modify {what}"
            )))
        };
        macro_rules! forbid_changes {
            ($($table:ident),* $(,)?) => {
                $(if $table.changed_keys().next().is_some() {
                    return Err(denied(stringify!($table)));
                })*
            };
        }
        forbid_changes!(
            databases,
            schemas,
            items,
            roles,
            role_auth,
            clusters,
            adapter_declarations,
            cluster_replica_declarations,
            introspection_sources,
            configs,
            settings,
            system_gid_mapping,
            system_configurations,
            cluster_system_configurations,
            default_privileges,
            source_references,
            system_privileges,
            network_policies,
            storage_collection_metadata,
            unfinalized_shards,
            txn_wal_shard,
        );
        if !audit_log_updates.is_empty() {
            return Err(denied("audit log"));
        }
        // Private membership does not authorize another deployment's lifecycle.
        // Deployment is part of the key, including for deletions.
        for key in cluster_replicas.changed_keys() {
            if key.deployment_generation != *deployment_generation {
                return Err(denied("another deployment's physical replica"));
            }
        }
        for key in cluster_runtimes.changed_keys() {
            if key.deployment_generation != *deployment_generation {
                return Err(denied("another deployment's cluster runtime"));
            }
        }
        for key in adapter_runtimes.changed_keys() {
            if key.deployment_generation != *deployment_generation {
                return Err(denied("another deployment's adapter runtime"));
            }
        }
        // Private retirement may remove an annotation only when this handle
        // held the final realization and no shared declaration survives.
        for key in comments.changed_keys() {
            let CommentObjectId::ClusterReplica((cluster_id, id)) = key.object_id else {
                return Err(denied("shared comments"));
            };
            let own_key = ClusterReplicaKey {
                id,
                deployment_generation: *deployment_generation,
            };
            if comments.get(key).is_some()
                || !cluster_replicas
                    .initial
                    .get(&own_key)
                    .is_some_and(|replica| replica.cluster_id == cluster_id)
                || cluster_replicas.items().keys().any(|key| key.id == id)
                || cluster_replica_declarations
                    .get(&ClusterReplicaDeclarationKey { id })
                    .is_some()
            {
                return Err(denied("shared comments"));
            }
        }
        let owns_replica = |id| {
            let key = ClusterReplicaKey {
                id,
                deployment_generation: *deployment_generation,
            };
            cluster_replicas
                .get(&key)
                .or_else(|| cluster_replicas.initial.get(&key))
                .is_some()
        };
        for key in replica_system_configurations.changed_keys() {
            if key.deployment_generation != *deployment_generation || !owns_replica(key.replica_id)
            {
                return Err(denied("another deployment's replica configuration"));
            }
        }
        // Reservations are monotone and confer no authority to create SQL definitions.
        for key in id_allocator.changed_keys() {
            if !matches!(
                key.name.as_str(),
                crate::durable::CLIENT_INCARNATION_ALLOC_KEY
                    | USER_ITEM_ALLOC_KEY
                    | USER_REPLICA_ID_ALLOC_KEY
                    | SYSTEM_REPLICA_ID_ALLOC_KEY
                    | AUDIT_LOG_ID_ALLOC_KEY
            ) || id_allocator.get(key).is_none_or(|next| {
                id_allocator
                    .initial
                    .get(key)
                    .is_some_and(|old| next.next_id < old.next_id)
            }) {
                return Err(denied(
                    "ID allocator outside monotone metadata reservations",
                ));
            }
        }
        for key in written_plans.changed_keys() {
            if key.build_version != *build
                || written_plans
                    .initial
                    .get(key)
                    .into_iter()
                    .chain(written_plans.get(key))
                    .any(|plan| {
                        plan.replica_owner.as_ref().is_some_and(|owner| {
                            owner.deployment_generation != *deployment_generation
                                || !owns_replica(owner.replica_id)
                        })
                    })
            {
                return Err(denied("foreign or unscoped replica plan selection"));
            }
        }
        for key in client_incarnations.changed_keys() {
            if let Some(client) = client_incarnations.get(key)
                && (client.deployment_generation != *deployment_generation
                    || client_incarnations.initial.get(key).is_some_and(|old| {
                        old.deployment_generation != client.deployment_generation
                            || old.realization != client.realization
                    }))
            {
                return Err(denied("another deployment's client incarnation"));
            }
        }
        for key in client_read_requirements.changed_keys() {
            match client_incarnations.get(&ClientIncarnationKey {
                id: key.incarnation,
            }) {
                Some(client) if client.deployment_generation == *deployment_generation => {}
                // Heartbeat-qualified reclamation removes the incarnation and its
                // requirements together. It does not transfer their ownership.
                None if client_read_requirements.get(key).is_none() => {}
                _ => return Err(denied("another deployment's read requirements")),
            }
        }
        // Shared compaction proposals remain subject to the complete protection
        // validation. A deployment role is not permission to discard required history.
        Ok(())
    }

    pub(crate) fn into_parts(
        mut self,
    ) -> Result<(TransactionBatch, &'a mut dyn DurableCatalogState), CatalogError> {
        for key in self.cluster_replicas.changed_keys() {
            if let Some(next) = self.cluster_replicas.get(key) {
                if !self.cluster_replicas.initial.contains_key(key)
                    && key.deployment_generation != self.deployment_generation
                {
                    return Err(DurableCatalogError::NotWritable(
                        "physical replica ownership cannot be transferred".into(),
                    )
                    .into());
                }
                let declaration = self
                    .cluster_replica_declarations
                    .get(&ClusterReplicaDeclarationKey { id: key.id });
                let conflicting_member = self
                    .cluster_replicas
                    .items()
                    .into_iter()
                    .any(|(peer, value)| peer.id == key.id && value.cluster_id != next.cluster_id)
                    || self.cluster_replicas.initial.iter().any(|(peer, value)| {
                        peer.id == key.id && value.cluster_id != next.cluster_id
                    });
                if declaration.is_some_and(|declaration| declaration.cluster_id != next.cluster_id)
                    || conflicting_member
                    || self
                        .cluster_replicas
                        .initial
                        .get(key)
                        .is_some_and(|previous| previous.cluster_id != next.cluster_id)
                {
                    return Err(DurableCatalogError::NotWritable(
                        "logical replica cannot belong to different clusters".into(),
                    )
                    .into());
                }
            }
        }
        for key in self.cluster_runtimes.changed_keys() {
            if self.cluster_runtimes.get(key).is_some()
                && !self.cluster_runtimes.initial.contains_key(key)
                && key.deployment_generation != self.deployment_generation
            {
                return Err(DurableCatalogError::NotWritable(
                    "cluster runtime creation belongs to its deployment".into(),
                )
                .into());
            }
        }
        for key in self.adapter_runtimes.changed_keys() {
            if self.adapter_runtimes.get(key).is_some() {
                if key.deployment_generation != self.deployment_generation {
                    return Err(DurableCatalogError::NotWritable(
                        "adapter runtime belongs to another deployment".into(),
                    )
                    .into());
                }
                if self.get_adapter_declaration(key.adapter_id).is_none() {
                    return Err(DurableCatalogError::NotWritable(
                        "adapter runtime requires an existing declaration".into(),
                    )
                    .into());
                }
            }
        }
        self.finalize_index_compaction_bounds();
        self.validate_ephemeral_item_ownership()?;
        self.validate_read_protection()?;
        self.validate_prewarming_writes()?;
        let commit_capability = self
            .commit_capability
            .ok_or(DurableCatalogError::DryRunTransaction)?;
        let audit_log_updates = self
            .audit_log_updates
            .into_iter()
            .map(|(k, diff, _op)| (k.into_proto(), (), diff))
            .collect();

        let txn_batch = TransactionBatch {
            databases: self.databases.pending(),
            schemas: self.schemas.pending(),
            items: self.items.pending(),
            comments: self.comments.pending(),
            roles: self.roles.pending(),
            role_auth: self.role_auth.pending(),
            clusters: self.clusters.pending(),
            cluster_replicas: self.cluster_replicas.pending(),
            adapter_declarations: self.adapter_declarations.pending(),
            cluster_replica_declarations: self.cluster_replica_declarations.pending(),
            cluster_runtimes: self.cluster_runtimes.pending(),
            adapter_runtimes: self.adapter_runtimes.pending(),
            network_policies: self.network_policies.pending(),
            introspection_sources: self.introspection_sources.pending(),
            id_allocator: self.id_allocator.pending(),
            configs: self.configs.pending(),
            source_references: self.source_references.pending(),
            settings: self.settings.pending(),
            system_gid_mapping: self.system_gid_mapping.pending(),
            system_configurations: self.system_configurations.pending(),
            cluster_system_configurations: self.cluster_system_configurations.pending(),
            replica_system_configurations: self.replica_system_configurations.pending(),
            default_privileges: self.default_privileges.pending(),
            system_privileges: self.system_privileges.pending(),
            storage_collection_metadata: self.storage_collection_metadata.pending(),
            collection_compaction_bounds: self.collection_compaction_bounds.pending(),
            maintained_read_requirements: self.maintained_read_requirements.pending(),
            client_incarnations: self.client_incarnations.pending(),
            written_plans: self.written_plans.pending(),
            client_read_requirements: self.client_read_requirements.pending(),
            unfinalized_shards: self.unfinalized_shards.pending(),
            txn_wal_shard: self.txn_wal_shard.pending(),
            audit_log_updates,
            upper: self.upper,
            _commit_capability: commit_capability,
        };
        Ok((
            txn_batch,
            self.durable_catalog
                .ok_or(DurableCatalogError::DryRunTransaction)?,
        ))
    }

    /// Commits the storage transaction to durable storage.
    ///
    /// [`DurableCatalogError::DryRunTransaction`],
    /// [`DurableCatalogError::InvalidReadProtection`],
    /// [`DurableCatalogError::NotWritable`], and
    /// [`DurableCatalogError::CatalogOutOfSync`] do not commit this transaction.
    /// On a content conflict, consume peer updates and rebuild against the refreshed
    /// projection before retrying. Read protection validation fails before any commit
    /// effects. Any other error
    /// outside read-only mode indicates the catalog may be in an indeterminate
    /// state and needs to be fully re-read before proceeding. In general, such
    /// errors must be fatal to the calling process. We do not panic/halt here so
    /// initialization can report them.
    ///
    /// The transaction is committed at `commit_ts`.
    ///
    /// Returns what the upper was directly after the transaction committed.
    ///
    /// In read-only mode, this will return an error for non-empty transactions indicating that the
    /// catalog is not writeable.
    pub(crate) fn commit_internal(
        self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
    ) -> impl std::future::Future<
        Output = Result<(&'a mut dyn DurableCatalogState, mz_repr::Timestamp), CatalogError>,
    > {
        // Return the shared future directly. Another async delegation frame makes
        // catalog reconstruction overflow replica worker stacks in debug builds.
        self.commit_internal_with_empty_progress_retry(commit_ts, true)
    }

    /// Makes one CAS attempt, returning even empty-upper contention to the owner.
    /// Validation and definitive commit completion are identical to `commit_internal`.
    pub(crate) fn commit_internal_once(
        self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
    ) -> impl std::future::Future<
        Output = Result<(&'a mut dyn DurableCatalogState, mz_repr::Timestamp), CatalogError>,
    > {
        self.commit_internal_with_empty_progress_retry(commit_ts, false)
    }

    #[mz_ore::instrument(level = "debug", name = "commit_internal")]
    async fn commit_internal_with_empty_progress_retry(
        self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
        retry_empty_progress: bool,
    ) -> Result<(&'a mut dyn DurableCatalogState, mz_repr::Timestamp), CatalogError> {
        self.ensure_committable()?;
        let (mut txn_batch, durable_catalog) = self.into_parts()?;
        let TransactionBatch {
            databases,
            schemas,
            items,
            comments,
            roles,
            role_auth,
            clusters,
            cluster_replicas,
            adapter_declarations,
            cluster_replica_declarations,
            cluster_runtimes,
            adapter_runtimes,
            network_policies,
            introspection_sources,
            id_allocator,
            configs,
            source_references,
            settings,
            system_gid_mapping,
            system_configurations,
            cluster_system_configurations,
            replica_system_configurations,
            default_privileges,
            system_privileges,
            storage_collection_metadata,
            collection_compaction_bounds,
            maintained_read_requirements,
            client_incarnations,
            written_plans,
            client_read_requirements,
            unfinalized_shards,
            txn_wal_shard,
            audit_log_updates,
            upper: _,
            _commit_capability: _,
        } = &mut txn_batch;
        // Consolidate in memory because it will likely be faster than consolidating after the
        // transaction has been made durable.
        differential_dataflow::consolidation::consolidate_updates(databases);
        differential_dataflow::consolidation::consolidate_updates(schemas);
        differential_dataflow::consolidation::consolidate_updates(items);
        differential_dataflow::consolidation::consolidate_updates(comments);
        differential_dataflow::consolidation::consolidate_updates(roles);
        differential_dataflow::consolidation::consolidate_updates(role_auth);
        differential_dataflow::consolidation::consolidate_updates(clusters);
        differential_dataflow::consolidation::consolidate_updates(cluster_replicas);
        differential_dataflow::consolidation::consolidate_updates(adapter_declarations);
        differential_dataflow::consolidation::consolidate_updates(cluster_replica_declarations);
        differential_dataflow::consolidation::consolidate_updates(cluster_runtimes);
        differential_dataflow::consolidation::consolidate_updates(adapter_runtimes);
        differential_dataflow::consolidation::consolidate_updates(network_policies);
        differential_dataflow::consolidation::consolidate_updates(introspection_sources);
        differential_dataflow::consolidation::consolidate_updates(id_allocator);
        differential_dataflow::consolidation::consolidate_updates(configs);
        differential_dataflow::consolidation::consolidate_updates(settings);
        differential_dataflow::consolidation::consolidate_updates(source_references);
        differential_dataflow::consolidation::consolidate_updates(system_gid_mapping);
        differential_dataflow::consolidation::consolidate_updates(system_configurations);
        differential_dataflow::consolidation::consolidate_updates(cluster_system_configurations);
        differential_dataflow::consolidation::consolidate_updates(replica_system_configurations);
        differential_dataflow::consolidation::consolidate_updates(default_privileges);
        differential_dataflow::consolidation::consolidate_updates(system_privileges);
        differential_dataflow::consolidation::consolidate_updates(storage_collection_metadata);
        differential_dataflow::consolidation::consolidate_updates(collection_compaction_bounds);
        differential_dataflow::consolidation::consolidate_updates(maintained_read_requirements);
        differential_dataflow::consolidation::consolidate_updates(client_incarnations);
        differential_dataflow::consolidation::consolidate_updates(written_plans);
        differential_dataflow::consolidation::consolidate_updates(client_read_requirements);
        differential_dataflow::consolidation::consolidate_updates(unfinalized_shards);
        differential_dataflow::consolidation::consolidate_updates(txn_wal_shard);
        differential_dataflow::consolidation::consolidate_updates(audit_log_updates);

        let upper = durable_catalog
            .commit_transaction(txn_batch, commit_ts.into(), retry_empty_progress)
            .await?;
        Ok((durable_catalog, upper))
    }

    /// Commits the storage transaction to durable storage.
    ///
    /// [`DurableCatalogError::DryRunTransaction`],
    /// [`DurableCatalogError::InvalidReadProtection`], and
    /// [`DurableCatalogError::CatalogOutOfSync`] do not commit this transaction.
    /// On a content conflict, consume peer updates and rebuild against the refreshed
    /// projection before retrying. Read protection validation fails before any commit
    /// effects. Any other error
    /// outside read-only mode indicates the catalog may be in an indeterminate
    /// state and needs to be fully re-read before proceeding. In general, such
    /// errors must be fatal to the calling process. We do not panic/halt here so
    /// initialization can report them.
    ///
    /// In read-only mode, this will return an error for non-empty transactions indicating that the
    /// catalog is not writeable.
    ///
    /// IMPORTANT: It is assumed that the committer of this transaction has already applied all
    /// updates from this transaction. Therefore, updates from this transaction will not be returned
    /// when calling [`crate::durable::ReadOnlyDurableCatalogState::sync_to_current_updates`] or
    /// [`crate::durable::ReadOnlyDurableCatalogState::sync_updates`].
    ///
    /// An alternative implementation would be for the caller to explicitly consume their updates
    /// after committing and only then apply the updates in-memory. While this removes assumptions
    /// about the caller in this method, in practice it results in duplicate work on every commit.
    #[mz_ore::instrument(level = "debug")]
    pub async fn commit(self, commit_ts: mz_repr::Timestamp) -> Result<(), CatalogError> {
        self.commit_with_upper(commit_ts).await.map(|_| ())
    }

    /// Like [`Self::commit`], returning the actual exclusive commit upper.
    ///
    /// The caller's timestamp is a lower bound. Empty progress and timestamp
    /// allocation can move the successful batch above it. The same update
    /// consumption and error contracts as [`Self::commit`] apply.
    /// An operation-scoped oracle allocation can be supplied as a
    /// [`crate::durable::CatalogCommitTimestamp`] to avoid allocating again.
    /// Read-only empty transactions return their synchronized prefix's upper.
    /// Savepoint commits return a local upper, not a durable certificate.
    pub fn commit_with_upper(
        self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
    ) -> impl std::future::Future<Output = Result<mz_repr::Timestamp, CatalogError>> {
        self.commit_with_upper_inner(commit_ts, true)
    }

    /// Commits once, returning all definitive upper conflicts to the caller.
    /// Validation, completion and consumption of own updates match `commit_with_upper`.
    pub fn commit_with_upper_once(
        self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
    ) -> impl std::future::Future<Output = Result<mz_repr::Timestamp, CatalogError>> {
        self.commit_with_upper_inner(commit_ts, false)
    }

    async fn commit_with_upper_inner(
        mut self,
        commit_ts: impl Into<crate::durable::CatalogCommitTimestamp> + std::fmt::Debug,
        retry_empty_progress: bool,
    ) -> Result<mz_repr::Timestamp, CatalogError> {
        let commit_ts = commit_ts.into();
        self.ensure_committable()?;
        self.finalize_index_compaction_bounds();
        let op_updates = self.get_op_updates();
        assert!(
            op_updates.is_empty(),
            "unconsumed transaction updates: {op_updates:?}"
        );

        let (durable_storage, upper) = self
            .commit_internal_with_empty_progress_retry(commit_ts, retry_empty_progress)
            .await?;
        // Drain all the updates from the commit since it is assumed that they were already applied.
        let updates = durable_storage.sync_updates(upper).await?;
        // Writable and savepoint catalogs should have consumed all updates before committing a
        // transaction, otherwise the commit was performed with an out of date state.
        // Read-only catalogs can only commit empty transactions, so they don't need to consume all
        // updates before committing.
        //
        // The off-loop group committer can advance the catalog upper without content while this
        // transaction is open. The commit then rebases above `commit_ts`. Its returned `upper` is
        // the exclusive upper of the successful write.
        soft_assert_no_log!(
            durable_storage.is_read_only()
                || updates
                    .iter()
                    .all(|update| update.ts >= commit_ts.lower_bound() && update.ts < upper),
            "unconsumed updates existed before transaction commit: commit_ts={commit_ts:?}, upper={upper:?}, updates:{updates:?}"
        );
        Ok(upper)
    }
}

use crate::durable::async_trait;

use super::objects::{RoleAuthKey, RoleAuthValue};

#[async_trait]
impl StorageTxn for Transaction<'_> {
    fn get_collection_metadata(&self) -> BTreeMap<GlobalId, ShardId> {
        self.storage_collection_metadata
            .items()
            .into_iter()
            .map(
                |(
                    StorageCollectionMetadataKey { id },
                    StorageCollectionMetadataValue { shard },
                )| { (*id, shard.clone()) },
            )
            .collect()
    }

    fn insert_collection_metadata(
        &mut self,
        metadata: BTreeMap<GlobalId, ShardId>,
    ) -> Result<(), StorageError> {
        for (id, shard) in metadata {
            self.storage_collection_metadata
                .insert(
                    StorageCollectionMetadataKey { id },
                    StorageCollectionMetadataValue {
                        shard: shard.clone(),
                    },
                    self.op_id,
                )
                .map_err(|err| match err {
                    DurableCatalogError::DuplicateKey => {
                        StorageError::CollectionMetadataAlreadyExists(id)
                    }
                    DurableCatalogError::UniquenessViolation => {
                        StorageError::PersistShardAlreadyInUse(shard)
                    }
                    err => StorageError::Generic(anyhow::anyhow!(err)),
                })?;
        }
        Ok(())
    }

    fn delete_collection_metadata(&mut self, ids: BTreeSet<GlobalId>) -> Vec<(GlobalId, ShardId)> {
        if ids.is_empty() {
            return Vec::new();
        }
        // Dropping a producer retires its maintenance even while client readers
        // keep its output metadata and permission alive.
        let owners: Vec<_> = ids
            .iter()
            .filter(|id| {
                self.storage_collection_metadata
                    .get(&StorageCollectionMetadataKey { id: **id })
                    .is_some()
            })
            .map(|id| MaintainedReadRequirementKey { id: *id })
            .collect();
        self.maintained_read_requirements
            .delete_by_keys(owners, self.op_id);
        let index = self.current_read_protection_index();
        let deleted = self.storage_collection_metadata.delete_by_keys(
            ids.into_iter()
                .filter(|id| !index.client_consumers.contains_key(id))
                .map(|id| StorageCollectionMetadataKey { id }),
            self.op_id,
        );
        // Only actual storage owners authorize cleanup. An unknown owner must
        // remain visible to protection validation.
        self.collection_compaction_bounds.delete_by_keys(
            deleted
                .iter()
                .map(|(key, _)| CollectionCompactionBoundKey { id: key.id }),
            self.op_id,
        );
        deleted
            .into_iter()
            .map(
                |(
                    StorageCollectionMetadataKey { id },
                    StorageCollectionMetadataValue { shard },
                )| (id, shard),
            )
            .collect()
    }

    fn get_unfinalized_shards(&self) -> BTreeSet<ShardId> {
        self.unfinalized_shards
            .items()
            .into_iter()
            .map(|(UnfinalizedShardKey { shard }, ())| *shard)
            .collect()
    }

    fn insert_unfinalized_shards(&mut self, s: BTreeSet<ShardId>) -> Result<(), StorageError> {
        for shard in s {
            match self
                .unfinalized_shards
                .insert(UnfinalizedShardKey { shard }, (), self.op_id)
            {
                // Inserting duplicate keys has no effect.
                Ok(()) | Err(DurableCatalogError::DuplicateKey) => {}
                Err(e) => Err(StorageError::Generic(anyhow::anyhow!(e)))?,
            };
        }
        Ok(())
    }

    fn remove_unfinalized_shards(&mut self, shards: BTreeSet<ShardId>) {
        let ks: Vec<_> = shards
            .into_iter()
            .map(|shard| UnfinalizedShardKey { shard })
            .collect();
        let _ = self.unfinalized_shards.delete_by_keys(ks, self.op_id);
    }

    fn get_txn_wal_shard(&self) -> Option<ShardId> {
        self.txn_wal_shard
            .values()
            .iter()
            .next()
            .map(|TxnWalShardValue { shard }| *shard)
    }

    fn write_txn_wal_shard(&mut self, shard: ShardId) -> Result<(), StorageError> {
        self.txn_wal_shard
            .insert((), TxnWalShardValue { shard }, self.op_id)
            .map_err(|err| match err {
                DurableCatalogError::DuplicateKey => StorageError::TxnWalShardAlreadyExists,
                err => StorageError::Generic(anyhow::anyhow!(err)),
            })
    }
}

/// Describes a set of changes to apply as the result of a catalog transaction.
#[derive(Debug, PartialEq)]
pub struct TransactionBatch {
    pub(crate) databases: Vec<(proto::DatabaseKey, proto::DatabaseValue, Diff)>,
    pub(crate) schemas: Vec<(proto::SchemaKey, proto::SchemaValue, Diff)>,
    pub(crate) items: Vec<(proto::ItemKey, proto::ItemValue, Diff)>,
    pub(crate) comments: Vec<(proto::CommentKey, proto::CommentValue, Diff)>,
    pub(crate) roles: Vec<(proto::RoleKey, proto::RoleValue, Diff)>,
    pub(crate) role_auth: Vec<(proto::RoleAuthKey, proto::RoleAuthValue, Diff)>,
    pub(crate) clusters: Vec<(proto::ClusterKey, proto::ClusterValue, Diff)>,
    pub(crate) cluster_replicas: Vec<(proto::ClusterReplicaKey, proto::ClusterReplicaValue, Diff)>,
    pub(crate) adapter_declarations: Vec<(
        proto::AdapterDeclarationKey,
        proto::AdapterDeclarationValue,
        Diff,
    )>,
    pub(crate) cluster_replica_declarations: Vec<(
        proto::ClusterReplicaDeclarationKey,
        proto::ClusterReplicaDeclarationValue,
        Diff,
    )>,
    pub(crate) cluster_runtimes: Vec<(proto::ClusterRuntimeKey, proto::ClusterRuntimeValue, Diff)>,
    pub(crate) adapter_runtimes: Vec<(proto::AdapterRuntimeKey, proto::AdapterRuntimeValue, Diff)>,
    pub(crate) network_policies: Vec<(proto::NetworkPolicyKey, proto::NetworkPolicyValue, Diff)>,
    pub(crate) introspection_sources: Vec<(
        proto::ClusterIntrospectionSourceIndexKey,
        proto::ClusterIntrospectionSourceIndexValue,
        Diff,
    )>,
    pub(crate) id_allocator: Vec<(proto::IdAllocKey, proto::IdAllocValue, Diff)>,
    pub(crate) configs: Vec<(proto::ConfigKey, proto::ConfigValue, Diff)>,
    pub(crate) settings: Vec<(proto::SettingKey, proto::SettingValue, Diff)>,
    pub(crate) system_gid_mapping: Vec<(proto::GidMappingKey, proto::GidMappingValue, Diff)>,
    pub(crate) system_configurations: Vec<(
        proto::ServerConfigurationKey,
        proto::ServerConfigurationValue,
        Diff,
    )>,
    pub(crate) cluster_system_configurations: Vec<(
        proto::ClusterSystemConfigurationKey,
        proto::ClusterSystemConfigurationValue,
        Diff,
    )>,
    pub(crate) replica_system_configurations: Vec<(
        proto::ReplicaSystemConfigurationKey,
        proto::ReplicaSystemConfigurationValue,
        Diff,
    )>,
    pub(crate) default_privileges: Vec<(
        proto::DefaultPrivilegesKey,
        proto::DefaultPrivilegesValue,
        Diff,
    )>,
    pub(crate) source_references: Vec<(
        proto::SourceReferencesKey,
        proto::SourceReferencesValue,
        Diff,
    )>,
    pub(crate) system_privileges: Vec<(
        proto::SystemPrivilegesKey,
        proto::SystemPrivilegesValue,
        Diff,
    )>,
    pub(crate) storage_collection_metadata: Vec<(
        proto::StorageCollectionMetadataKey,
        proto::StorageCollectionMetadataValue,
        Diff,
    )>,
    pub(crate) collection_compaction_bounds: Vec<(
        proto::CollectionCompactionBoundKey,
        proto::CollectionCompactionBoundValue,
        Diff,
    )>,
    pub(crate) maintained_read_requirements: Vec<(
        proto::MaintainedReadRequirementKey,
        proto::MaintainedReadRequirementValue,
        Diff,
    )>,
    pub(crate) client_incarnations: Vec<(
        proto::ClientIncarnationKey,
        proto::ClientIncarnationValue,
        Diff,
    )>,
    pub(crate) written_plans: Vec<(proto::WrittenPlanKey, proto::WrittenPlanValue, Diff)>,
    pub(crate) client_read_requirements: Vec<(
        proto::ClientReadRequirementKey,
        proto::ClientReadRequirementValue,
        Diff,
    )>,
    pub(crate) unfinalized_shards: Vec<(proto::UnfinalizedShardKey, (), Diff)>,
    pub(crate) txn_wal_shard: Vec<((), proto::TxnWalShardValue, Diff)>,
    pub(crate) audit_log_updates: Vec<(proto::AuditLogKey, (), Diff)>,
    /// The upper of the catalog when the transaction started.
    pub(crate) upper: mz_repr::Timestamp,
    // A private, non-cloneable capability keeps batches constructible only by
    // transaction decomposition.
    _commit_capability: CommitCapability,
}

impl TransactionBatch {
    pub fn is_empty(&self) -> bool {
        let TransactionBatch {
            databases,
            schemas,
            items,
            comments,
            roles,
            role_auth,
            clusters,
            cluster_replicas,
            adapter_declarations,
            cluster_replica_declarations,
            cluster_runtimes,
            adapter_runtimes,
            network_policies,
            introspection_sources,
            id_allocator,
            configs,
            settings,
            source_references,
            system_gid_mapping,
            system_configurations,
            cluster_system_configurations,
            replica_system_configurations,
            default_privileges,
            system_privileges,
            storage_collection_metadata,
            collection_compaction_bounds,
            maintained_read_requirements,
            client_incarnations,
            written_plans,
            client_read_requirements,
            unfinalized_shards,
            txn_wal_shard,
            audit_log_updates,
            upper: _,
            _commit_capability: _,
        } = self;
        databases.is_empty()
            && schemas.is_empty()
            && items.is_empty()
            && comments.is_empty()
            && roles.is_empty()
            && role_auth.is_empty()
            && clusters.is_empty()
            && cluster_replicas.is_empty()
            && adapter_declarations.is_empty()
            && cluster_replica_declarations.is_empty()
            && cluster_runtimes.is_empty()
            && adapter_runtimes.is_empty()
            && network_policies.is_empty()
            && introspection_sources.is_empty()
            && id_allocator.is_empty()
            && configs.is_empty()
            && settings.is_empty()
            && source_references.is_empty()
            && system_gid_mapping.is_empty()
            && system_configurations.is_empty()
            && cluster_system_configurations.is_empty()
            && replica_system_configurations.is_empty()
            && default_privileges.is_empty()
            && system_privileges.is_empty()
            && storage_collection_metadata.is_empty()
            && collection_compaction_bounds.is_empty()
            && maintained_read_requirements.is_empty()
            && client_incarnations.is_empty()
            && written_plans.is_empty()
            && client_read_requirements.is_empty()
            && unfinalized_shards.is_empty()
            && txn_wal_shard.is_empty()
            && audit_log_updates.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TransactionUpdate<V> {
    value: V,
    ts: Timestamp,
    diff: Diff,
}

/// Name grouping for the independent full-table test oracle.
#[cfg(test)]
trait UniqueName {
    /// Does the item have a unique name? If yes, we can check for name equality in validity
    /// checking.
    const HAS_UNIQUE_NAME: bool;
    /// The unique name, only returns a meaningful name if [`Self::HAS_UNIQUE_NAME`] is `true`.
    fn unique_name(&self) -> &str;
}

#[cfg(test)]
mod unique_name {
    use crate::durable::objects::*;

    macro_rules! impl_unique_name {
        ($($t:ty),* $(,)?) => {
            $(
                impl crate::durable::transaction::UniqueName for $t {
                    const HAS_UNIQUE_NAME: bool = true;
                    fn unique_name(&self) -> &str {
                        &self.name
                    }
                }
            )*
        };
    }

    macro_rules! impl_no_unique_name {
        ($($t:ty),* $(,)?) => {
            $(
                impl crate::durable::transaction::UniqueName for $t {
                    const HAS_UNIQUE_NAME: bool = false;
                    fn unique_name(&self) -> &str {
                       ""
                    }
                }
            )*
        };
    }

    impl_unique_name! {
        ClusterReplicaValue,
        ClusterReplicaDeclarationValue,
        ClusterValue,
        DatabaseValue,
        ItemValue,
        NetworkPolicyValue,
        RoleValue,
        SchemaValue,
    }

    impl_no_unique_name!(
        (),
        ClusterIntrospectionSourceIndexValue,
        ClusterRuntimeValue,
        AdapterRuntimeValue,
        ClusterSystemConfigurationValue,
        CommentValue,
        ConfigValue,
        DefaultPrivilegesValue,
        GidMappingValue,
        IdAllocValue,
        ReplicaSystemConfigurationValue,
        ServerConfigurationValue,
        SettingValue,
        SourceReferencesValue,
        StorageCollectionMetadataValue,
        CollectionCompactionBoundValue,
        MaintainedReadRequirementValue,
        ClientIncarnationValue,
        WrittenPlanValue,
        ClientReadRequirementValue,
        SystemPrivilegesValue,
        TxnWalShardValue,
        RoleAuthValue,
    );

    #[cfg(test)]
    mod test {
        impl_no_unique_name!(String,);
    }
}

/// A collection's uniqueness constraint.
///
/// `violation` reports whether two values conflict, i.e. cannot both exist.
///
/// `is_unique_key_unchanged_after_update` reports whether an update left
/// unchanged every field `violation` reads. It is used as an optimization
/// since `violation` is an expensive operation to run.
#[derive(Debug)]
struct UniquenessCheck<K, V> {
    same_partition: fn(a: &K, b: &K) -> bool,
    violation: fn(a: &V, b: &V) -> bool,
    is_unique_key_unchanged_after_update: fn(prev: &V, next: &V) -> bool,
}

/// TableTransaction emulates some features of a typical SQL transaction over
/// table for a Collection.
///
/// It supports:
/// - uniqueness constraints
/// - transactional reads and writes (including read-your-writes before commit)
///
/// `K` is the primary key type. Multiple entries with the same key are disallowed.
/// `V` is the an arbitrary value type.
#[derive(Debug)]
struct TableTransaction<K: Ord, V> {
    initial: imbl::OrdMap<K, V>,
    name_index: Option<(NameIndex<K>, fn(&K, &V) -> NameScope)>,
    // The desired updates to keys after commit.
    // Invariant: Value is sorted by `ts`.
    pending: BTreeMap<K, Vec<TransactionUpdate<V>>>,
    // `None` for collections with no uniqueness constraint.
    uniqueness_check: Option<UniquenessCheck<K, V>>,
}

impl<K, V> TableTransaction<K, V>
where
    K: Ord + Eq + Clone + Debug,
    V: Ord + Clone + Debug,
{
    fn changed_keys(&self) -> impl Iterator<Item = &K> {
        self.pending
            .keys()
            .filter(|key| self.initial.get(*key) != self.get(*key))
    }

    /// Shares the committed records without decoding or copying the table.
    fn new(initial: imbl::OrdMap<K, V>) -> Result<Self, TryFromProtoError> {
        Ok(Self {
            initial,
            name_index: None,
            pending: BTreeMap::new(),
            uniqueness_check: None,
        })
    }

    /// Like [`Self::new`], but with the collection's uniqueness constraint.
    /// See [`UniquenessCheck`] for more details on the uniqueness constraint.
    fn new_with_uniqueness_fn(
        initial: imbl::OrdMap<K, V>,
        uniqueness_violation: fn(a: &V, b: &V) -> bool,
        is_unique_key_unchanged_after_update: fn(prev: &V, next: &V) -> bool,
    ) -> Result<Self, TryFromProtoError> {
        Ok(Self {
            initial,
            name_index: None,
            pending: BTreeMap::new(),
            uniqueness_check: Some(UniquenessCheck {
                same_partition: |_, _| true,
                violation: uniqueness_violation,
                is_unique_key_unchanged_after_update,
            }),
        })
    }

    /// Restricts value uniqueness to entries in the same primary-key partition.
    fn with_uniqueness_partition(mut self, same_partition: fn(&K, &K) -> bool) -> Self {
        self.uniqueness_check
            .as_mut()
            .expect("a partition requires a uniqueness constraint")
            .same_partition = same_partition;
        self
    }

    /// The supplied index must describe exactly `initial`. Only production
    /// constraints whose conflicts imply equal scopes may use this path.
    fn with_name_index(mut self, index: NameIndex<K>) -> Self
    where
        V: NamedCatalogValue<K>,
    {
        self.name_index = Some((index, |key, value| value.name_scope(key)));
        self
    }

    fn current_name_index(&self) -> NameIndex<K> {
        let (mut index, scope) = self.name_index.clone().expect("named collection");
        for key in self.changed_keys() {
            if let Some(value) = self.initial.get(key) {
                index.update(scope(key, value), key.clone(), -1);
            }
            if let Some(value) = self.get(key) {
                index.update(scope(key, value), key.clone(), 1);
            }
        }
        index
    }

    /// Visits matching committed candidates and transaction changes. Include the
    /// primary key even outside the bucket to preserve duplicate-key errors.
    /// Ordering matches `for_values`, including its error precedence on insert.
    fn for_candidates(&self, key: &K, value: &V, mut f: impl FnMut(&K, &V)) {
        if self.uniqueness_check.is_none() {
            if let Some(value) = self.get(key) {
                f(key, value);
            }
            return;
        }
        let Some((index, scope)) = &self.name_index else {
            self.for_values(f);
            return;
        };
        for key in self.pending.keys() {
            if let Some(value) = self.get(key) {
                f(key, value);
            }
        }
        let bucket = scope(key, value);
        let mut keys: BTreeSet<&K> = index
            .candidates
            .get(&bucket)
            .into_iter()
            .flat_map(|keys| keys.iter())
            .collect();
        keys.insert(key);
        for key in keys {
            if !self.pending.contains_key(key) {
                if let Some(value) = self.initial.get(key) {
                    f(key, value);
                }
            }
        }
    }

    /// Consumes and returns the pending changes and their diffs. `Diff` is
    /// guaranteed to be 1 or -1.
    fn pending<KP, VP>(self) -> Vec<(KP, VP, Diff)>
    where
        K: RustType<KP>,
        V: RustType<VP>,
    {
        soft_assert_no_log!(
            self.pending
                .values()
                .all(|pending| pending.is_sorted_by(|a, b| a.ts <= b.ts)),
            "pending should be sorted by timestamp: {:?}",
            self.pending
        );
        // Pending describes the desired final state for some keys. K,V pairs should be
        // retracted if they already exist and were deleted or are being updated.
        self.pending
            .into_iter()
            .flat_map(|(k, v)| {
                let mut v: Vec<_> = v
                    .into_iter()
                    .map(|TransactionUpdate { value, ts: _, diff }| (value, diff))
                    .collect();
                differential_dataflow::consolidation::consolidate(&mut v);
                v.into_iter().map(move |(v, diff)| (k.clone(), v, diff))
            })
            .map(|(key, val, diff)| (key.into_proto(), val.into_proto(), diff))
            .collect()
    }

    /// Verifies that no items in `self` violate `self.uniqueness_check`.
    ///
    /// Runtime is O(n^2), where n is the number of items in `self`, if
    /// [`UniqueName::HAS_UNIQUE_NAME`] is false for `V`. Prefer using [`Self::verify_keys`].
    #[cfg(test)]
    fn verify(&self) -> Result<(), DurableCatalogError>
    where
        V: UniqueName,
    {
        if let Some(check) = &self.uniqueness_check {
            // Compare each value to each other value and ensure they are unique.
            let items = self.items();
            if V::HAS_UNIQUE_NAME {
                let mut by_name: BTreeMap<_, Vec<(&K, &V)>> = BTreeMap::new();
                for (key, value) in &items {
                    let peers = by_name.entry(value.unique_name()).or_default();
                    for (other_key, other_value) in peers.iter() {
                        if (check.same_partition)(key, other_key)
                            && (check.violation)(value, other_value)
                        {
                            return Err(DurableCatalogError::UniquenessViolation);
                        }
                    }
                    peers.push((*key, *value));
                }
            } else {
                for (ki, vi) in &items {
                    for (kj, vj) in &items {
                        if ki != kj && (check.same_partition)(ki, kj) && (check.violation)(vi, vj) {
                            return Err(DurableCatalogError::UniquenessViolation);
                        }
                    }
                }
            }
        }
        soft_assert_no_log!(
            self.pending
                .values()
                .all(|pending| { pending.is_sorted_by(|a, b| a.ts <= b.ts) }),
            "pending should be sorted by timestamp: {:?}",
            self.pending
        );
        Ok(())
    }

    /// Verifies that no items in `self` violate `self.uniqueness_check` with `keys`.
    ///
    /// Indexed collections visit only the matching committed buckets and pending
    /// changes per key. Arbitrary predicates retain the full-table fallback.
    fn verify_keys<'a>(
        &self,
        keys: impl IntoIterator<Item = &'a K>,
    ) -> Result<(), DurableCatalogError>
    where
        K: 'a,
    {
        if let Some(check) = &self.uniqueness_check {
            for key in keys {
                if let Some(value) = self.get(key) {
                    let mut violation = false;
                    self.for_candidates(key, value, |other_key, other_value| {
                        if key != other_key
                            && (check.same_partition)(other_key, key)
                            && (check.violation)(other_value, value)
                        {
                            violation = true;
                        }
                    });
                    if violation {
                        return Err(DurableCatalogError::UniquenessViolation);
                    }
                }
            }
        }
        Ok(())
    }

    /// Iterates over the items viewable in the current transaction in arbitrary
    /// order and applies `f` on all key, value pairs.
    fn for_values<'a, F: FnMut(&'a K, &'a V)>(&'a self, mut f: F) {
        let mut seen = BTreeSet::new();
        for k in self.pending.keys() {
            seen.insert(k);
            let v = self.get(k);
            // Deleted items don't exist so shouldn't be visited, but still suppress
            // visiting the key later.
            if let Some(v) = v {
                f(k, v);
            }
        }
        for (k, v) in self.initial.iter() {
            // Add on initial items that don't have updates.
            if !seen.contains(k) {
                f(k, v);
            }
        }
    }

    /// Returns the current value of `k`.
    fn get(&self, k: &K) -> Option<&V> {
        let pending = self.pending.get(k).map(Vec::as_slice).unwrap_or_default();
        let mut updates = Vec::with_capacity(pending.len() + 1);
        if let Some(initial) = self.initial.get(k) {
            updates.push((initial, Diff::ONE));
        }
        updates.extend(
            pending
                .into_iter()
                .map(|TransactionUpdate { value, ts: _, diff }| (value, *diff)),
        );

        differential_dataflow::consolidation::consolidate(&mut updates);
        assert!(updates.len() <= 1);
        updates.into_iter().next().map(|(v, _)| v)
    }

    /// Returns the items viewable in the current transaction. The items are
    /// cloned, so this is an expensive operation. Prefer using [`Self::items`], or
    /// [`Self::for_values`].
    // Used by tests.
    #[cfg(test)]
    fn items_cloned(&self) -> BTreeMap<K, V> {
        let mut items = BTreeMap::new();
        self.for_values(|k, v| {
            items.insert(k.clone(), v.clone());
        });
        items
    }

    /// Produces the current view by applying only the transaction's overlay.
    fn current_items(&self) -> imbl::OrdMap<K, V> {
        let mut items = self.initial.clone();
        for key in self.changed_keys() {
            match self.get(key) {
                Some(value) => {
                    items.insert(key.clone(), value.clone());
                }
                None => {
                    items.remove(key);
                }
            }
        }
        items
    }

    /// Returns the items viewable in the current transaction as references. Returns a map
    /// of references.
    fn items(&self) -> BTreeMap<&K, &V> {
        let mut items = BTreeMap::new();
        self.for_values(|k, v| {
            items.insert(k, v);
        });
        items
    }

    /// Returns the values viewable in the current transaction as references.
    fn values(&self) -> BTreeSet<&V> {
        let mut items = BTreeSet::new();
        self.for_values(|_, v| {
            items.insert(v);
        });
        items
    }

    /// Iterates over the items viewable in the current transaction, and provides a
    /// map where additional pending items can be inserted, which will be appended
    /// to current pending items. Does not verify uniqueness.
    fn for_values_mut<F: FnMut(&mut BTreeMap<K, Vec<TransactionUpdate<V>>>, &K, &V)>(
        &mut self,
        mut f: F,
    ) {
        let mut pending = BTreeMap::new();
        self.for_values(|k, v| f(&mut pending, k, v));
        for (k, updates) in pending {
            self.pending.entry(k).or_default().extend(updates);
        }
    }

    /// Inserts a new k,v pair.
    ///
    /// Returns an error if the uniqueness check failed or the key already exists.
    fn insert(&mut self, k: K, v: V, ts: Timestamp) -> Result<(), DurableCatalogError> {
        let mut violation = None;
        let uniqueness_check = self.uniqueness_check.as_ref();
        self.for_candidates(&k, &v, |for_k, for_v| {
            if &k == for_k {
                violation = Some(DurableCatalogError::DuplicateKey);
            }
            if let Some(check) = uniqueness_check {
                if (check.same_partition)(for_k, &k) && (check.violation)(for_v, &v) {
                    violation = Some(DurableCatalogError::UniquenessViolation);
                }
            }
        });
        if let Some(violation) = violation {
            return Err(violation);
        }
        self.pending.entry(k).or_default().push(TransactionUpdate {
            value: v,
            ts,
            diff: Diff::ONE,
        });
        Ok(())
    }

    /// Updates k, v pairs. `f` is a function that can return `Some(V)` if the
    /// value should be updated, otherwise `None`. Returns the number of changed
    /// entries.
    ///
    /// Returns an error if the uniqueness check failed.
    ///
    /// Prefer using [`Self::update_by_key`] or [`Self::update_by_keys`], which generally have
    /// better performance.
    fn update<F: FnMut(&K, &V) -> Option<V>>(
        &mut self,
        mut f: F,
        ts: Timestamp,
    ) -> Result<Diff, DurableCatalogError> {
        let mut changed = Diff::ZERO;
        let mut keys = BTreeSet::new();
        // Keep a copy of pending in case of uniqueness violation.
        let pending = self.pending.clone();
        self.for_values_mut(|p, k, v| {
            if let Some(next) = f(k, v) {
                changed += Diff::ONE;
                keys.insert(k.clone());
                let updates = p.entry(k.clone()).or_default();
                updates.push(TransactionUpdate {
                    value: v.clone(),
                    ts,
                    diff: Diff::MINUS_ONE,
                });
                updates.push(TransactionUpdate {
                    value: next,
                    ts,
                    diff: Diff::ONE,
                });
            }
        });
        // Check for uniqueness violation.
        if let Err(err) = self.verify_keys(&keys) {
            self.pending = pending;
            Err(err)
        } else {
            Ok(changed)
        }
    }

    /// Updates `k`, `v` pair if `k` already exists in `self`.
    ///
    /// Returns `true` if `k` was updated, `false` otherwise.
    /// Returns an error if the uniqueness check failed.
    fn update_by_key(&mut self, k: K, v: V, ts: Timestamp) -> Result<bool, DurableCatalogError> {
        if let Some(cur_v) = self.get(&k) {
            if v != *cur_v {
                self.set(k, Some(v), ts)?;
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Updates k, v pairs. Keys that don't already exist in `self` are ignored.
    ///
    /// Returns the number of changed entries.
    /// Returns an error if the uniqueness check failed.
    fn update_by_keys(
        &mut self,
        kvs: impl IntoIterator<Item = (K, V)>,
        ts: Timestamp,
    ) -> Result<Diff, DurableCatalogError> {
        let kvs: Vec<_> = kvs
            .into_iter()
            .filter_map(|(k, v)| match self.get(&k) {
                // Record if updating this entry would be a no-op.
                Some(cur_v) => Some((*cur_v == v, k, v)),
                None => None,
            })
            .collect();
        let changed = kvs.len();
        let changed =
            Diff::try_from(changed).map_err(|e| DurableCatalogError::Internal(e.to_string()))?;
        let kvs = kvs
            .into_iter()
            // Filter out no-ops to save some work.
            .filter(|(no_op, _, _)| !no_op)
            .map(|(_, k, v)| (k, Some(v)))
            .collect();
        self.set_many(kvs, ts)?;
        Ok(changed)
    }

    /// Whether changing a key's value from `prev` to `next` can introduce a uniqueness violation
    fn update_needs_uniqueness_check(&self, prev: Option<&V>, next: Option<&V>) -> bool {
        match (&self.uniqueness_check, prev, next) {
            // No uniqueness constraint, or a delete: nothing to check.
            (None, _, _) | (_, _, None) => false,
            // An update: a scan is only needed if it changed the unique key.
            (Some(check), Some(prev), Some(next)) => {
                !(check.is_unique_key_unchanged_after_update)(prev, next)
            }
            // An insert: must check.
            (Some(_), None, Some(_)) => true,
        }
    }

    /// Set the value for a key. Returns the previous entry if the key existed,
    /// otherwise None.
    ///
    /// Returns an error if the uniqueness check failed.
    ///
    /// DO NOT call this function in a loop, use [`Self::set_many`] instead.
    fn set(&mut self, k: K, v: Option<V>, ts: Timestamp) -> Result<Option<V>, DurableCatalogError> {
        let prev = self.get(&k).cloned();
        let needs_uniqueness_check = self.update_needs_uniqueness_check(prev.as_ref(), v.as_ref());
        let entry = self.pending.entry(k.clone()).or_default();
        let restore_len = entry.len();

        match (v, prev.clone()) {
            (Some(v), Some(prev)) => {
                entry.push(TransactionUpdate {
                    value: prev,
                    ts,
                    diff: Diff::MINUS_ONE,
                });
                entry.push(TransactionUpdate {
                    value: v,
                    ts,
                    diff: Diff::ONE,
                });
            }
            (Some(v), None) => {
                entry.push(TransactionUpdate {
                    value: v,
                    ts,
                    diff: Diff::ONE,
                });
            }
            (None, Some(prev)) => {
                entry.push(TransactionUpdate {
                    value: prev,
                    ts,
                    diff: Diff::MINUS_ONE,
                });
            }
            (None, None) => {}
        }

        // Check for uniqueness violation
        if needs_uniqueness_check {
            if let Err(err) = self.verify_keys([&k]) {
                // Revert self.pending to the state it was in before calling this
                // function.
                let pending = self.pending.get_mut(&k).expect("inserted above");
                pending.truncate(restore_len);
                return Err(err);
            }
        }
        Ok(prev)
    }

    /// Set the values for many keys. Returns the previous entry for each key if the key existed,
    /// otherwise None.
    ///
    /// Returns an error if any uniqueness check failed.
    fn set_many(
        &mut self,
        kvs: BTreeMap<K, Option<V>>,
        ts: Timestamp,
    ) -> Result<BTreeMap<K, Option<V>>, DurableCatalogError> {
        if kvs.is_empty() {
            return Ok(BTreeMap::new());
        }

        let mut prevs = BTreeMap::new();
        let mut restores = BTreeMap::new();
        // Only the keys whose update can introduce a uniqueness violation need scanning.
        let mut keys_to_verify_uniqueness = Vec::new();

        for (k, v) in kvs {
            let prev = self.get(&k).cloned();
            if self.update_needs_uniqueness_check(prev.as_ref(), v.as_ref()) {
                keys_to_verify_uniqueness.push(k.clone());
            }
            let entry = self.pending.entry(k.clone()).or_default();
            restores.insert(k.clone(), entry.len());

            match (v, prev.clone()) {
                (Some(v), Some(prev)) => {
                    entry.push(TransactionUpdate {
                        value: prev,
                        ts,
                        diff: Diff::MINUS_ONE,
                    });
                    entry.push(TransactionUpdate {
                        value: v,
                        ts,
                        diff: Diff::ONE,
                    });
                }
                (Some(v), None) => {
                    entry.push(TransactionUpdate {
                        value: v,
                        ts,
                        diff: Diff::ONE,
                    });
                }
                (None, Some(prev)) => {
                    entry.push(TransactionUpdate {
                        value: prev,
                        ts,
                        diff: Diff::MINUS_ONE,
                    });
                }
                (None, None) => {}
            }

            prevs.insert(k, prev);
        }

        // Check for uniqueness violation.
        if let Err(err) = self.verify_keys(keys_to_verify_uniqueness.iter()) {
            for (k, restore_len) in restores {
                // Revert self.pending to the state it was in before calling this
                // function.
                let pending = self.pending.get_mut(&k).expect("inserted above");
                pending.truncate(restore_len);
            }
            Err(err)
        } else {
            Ok(prevs)
        }
    }

    /// Deletes items for which `f` returns true. Returns the keys and values of
    /// the deleted entries.
    ///
    /// Prefer using [`Self::delete_by_key`] or [`Self::delete_by_keys`], which generally have
    /// better performance.
    fn delete<F: Fn(&K, &V) -> bool>(&mut self, f: F, ts: Timestamp) -> Vec<(K, V)> {
        let mut deleted = Vec::new();
        self.for_values_mut(|p, k, v| {
            if f(k, v) {
                deleted.push((k.clone(), v.clone()));
                p.entry(k.clone()).or_default().push(TransactionUpdate {
                    value: v.clone(),
                    ts,
                    diff: Diff::MINUS_ONE,
                });
            }
        });
        deleted
    }

    /// Deletes item with key `k`.
    ///
    /// Returns the value of the deleted entry, if it existed.
    fn delete_by_key(&mut self, k: K, ts: Timestamp) -> Option<V> {
        self.set(k, None, ts)
            .expect("deleting an entry cannot violate uniqueness")
    }

    /// Deletes items with key in `ks`.
    ///
    /// Returns the keys and values of the deleted entries.
    fn delete_by_keys(&mut self, ks: impl IntoIterator<Item = K>, ts: Timestamp) -> Vec<(K, V)> {
        let kvs = ks.into_iter().map(|k| (k, None)).collect();
        let prevs = self
            .set_many(kvs, ts)
            .expect("deleting entries cannot violate uniqueness");
        prevs
            .into_iter()
            .filter_map(|(k, v)| v.map(|v| (k, v)))
            .collect()
    }
}

#[cfg(test)]
mod lifecycle_tests;

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    use mz_controller_types::clusters::ReplicaLogging;
    use mz_ore::now::SYSTEM_TIME;
    use mz_ore::{assert_none, assert_ok};
    use mz_persist_client::cache::PersistClientCache;
    use mz_persist_types::PersistLocation;
    use semver::Version;

    use crate::durable::{
        ReplicaConfig, ReplicaLocation, TestCatalogStateBuilder, test_bootstrap_args,
    };
    use crate::memory;

    #[mz_ore::test]
    fn prepared_role_password_survives_candidate_rebuilds() {
        use crate::catalog::Op;
        use mz_sql::catalog::RoleAttributesRaw;
        use std::num::NonZeroU32;

        let mut raw = RoleAttributesRaw::new();
        raw.password = Some("create-secret".into());
        raw.scram_iterations = NonZeroU32::new(4096);
        let create = Op::CreateRole {
            name: "role".into(),
            attributes: raw.clone().into(),
        };
        let mut create_verifiers = Vec::new();
        let mut alter_verifiers = Vec::new();
        raw.password = Some("alter-secret".into());
        let alter = Op::alter_role(
            RoleId::User(1),
            "role".into(),
            raw,
            false,
            RoleVars::default(),
            NonZeroU32::new(8192).unwrap(),
        );
        for attempt in 1..=2 {
            let mut tx =
                Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
            tx.insert_id_allocator(USER_ROLE_ID_ALLOC_KEY.into(), attempt)
                .unwrap();
            tx.insert_id_allocator(OID_ALLOC_KEY.into(), u64::from(FIRST_USER_OID) + attempt)
                .unwrap();
            let Op::CreateRole { name, attributes } = create.clone() else {
                unreachable!()
            };
            let before = SYSTEM_TIME();
            let (id, oid) = tx
                .insert_user_role(
                    name.clone(),
                    attributes.clone(),
                    RoleMembership::new(),
                    RoleVars::default(),
                    &HashSet::new(),
                )
                .unwrap();
            // Allocations belong to the candidate, not to the prepared verifier.
            assert_eq!(id, RoleId::User(attempt));
            assert_eq!(u64::from(oid), u64::from(FIRST_USER_OID) + attempt);
            let key = RoleAuthKey { role_id: id };
            let snapshot = tx.current_snapshot();
            let auth = snapshot.role_auth.get(&key).unwrap();
            assert!(auth.updated_at >= before);
            create_verifiers.push(auth.password_hash.clone().unwrap());
            assert!(
                tx.insert_user_role(
                    name,
                    attributes,
                    RoleMembership::new(),
                    RoleVars::default(),
                    &HashSet::new()
                )
                .is_err()
            );

            // Discard the failed candidate, then retry ALTER against the same base.
            let mut tx = Transaction::from_snapshot(snapshot, 0.into(), false, false, 0).unwrap();
            let role = tx.get_roles().find(|role| role.id == id).unwrap();
            let Op::AlterRole { password, .. } = alter.clone() else {
                unreachable!()
            };
            let before = SYSTEM_TIME();
            tx.update_role(id, role.clone(), password).unwrap();
            let snapshot = tx.current_snapshot();
            let auth = snapshot.role_auth.get(&key).unwrap();
            assert!(auth.updated_at >= before);
            alter_verifiers.push(auth.password_hash.clone().unwrap());
            tx.update_role(id, role.clone(), PreparedPasswordAction::NoChange)
                .unwrap();
            assert_eq!(tx.current_snapshot().role_auth.get(&key), Some(auth));
            tx.update_role(id, role, PreparedPasswordAction::Clear)
                .unwrap();
            assert_eq!(
                tx.current_snapshot()
                    .role_auth
                    .get(&key)
                    .unwrap()
                    .password_hash,
                None
            );
        }
        // SCRAM includes a random salt, so rehashing per candidate changes these bytes.
        assert_eq!(create_verifiers[0], create_verifiers[1]);
        assert_eq!(alter_verifiers[0], alter_verifiers[1]);
        assert_ne!(create_verifiers[0], alter_verifiers[0]);
    }

    #[mz_ore::test]
    fn prepared_password_actions_without_auth_record() {
        use crate::role_password::PreparedPassword;
        use mz_sql::catalog::RoleAttributesRaw;
        use std::num::NonZeroU32;

        let mut tx =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        let id = RoleId::Public;
        tx.insert_builtin_role(
            id,
            "public".into(),
            RoleAttributesRaw::new().into(),
            RoleMembership::new(),
            RoleVars::default(),
            1,
        )
        .unwrap();
        let role = tx.get_roles().find(|role| role.id == id).unwrap();
        let key = RoleAuthKey { role_id: id };
        for action in [
            PreparedPasswordAction::NoChange,
            PreparedPasswordAction::Clear,
        ] {
            tx.update_role(id, role.clone(), action).unwrap();
            assert!(tx.current_snapshot().role_auth.get(&key).is_none());
        }
        let password = PreparedPasswordAction::Set(PreparedPassword::new(
            &"secret".into(),
            NonZeroU32::new(4096).unwrap(),
        ));
        assert!(
            tx.update_role(RoleId::User(99), role.clone(), password.clone())
                .is_err()
        );
        assert!(tx.current_snapshot().role_auth.is_empty());
        tx.update_role(id, role, password).unwrap();
        let snapshot = tx.current_snapshot();
        let verifier = snapshot
            .role_auth
            .get(&key)
            .unwrap()
            .password_hash
            .as_ref()
            .unwrap();
        mz_auth::hash::scram256_verify(&"secret".into(), verifier).unwrap();
    }

    #[mz_ore::test]
    fn replica_names_are_unique_within_deployment() {
        let key = |id, deployment_generation| ClusterReplicaKey {
            id: ReplicaId::User(id),
            deployment_generation,
        };
        let value = |name: &str| ClusterReplicaValue {
            cluster_id: ClusterId::User(1),
            name: name.into(),
            owner_id: RoleId::User(1),
            config: ReplicaConfig {
                location: ReplicaLocation::Unmanaged {
                    storagectl_addrs: Vec::new(),
                    computectl_addrs: Vec::new(),
                },
                logging: ReplicaLogging {
                    log_logging: false,
                    interval: None,
                },
                arrangement_compression: false,
            },
        };
        let mut txn =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        txn.cluster_replicas
            .insert(key(1, 0), value("r1"), 0)
            .unwrap();
        txn.cluster_replicas
            .insert(key(1, 1), value("r1"), 0)
            .unwrap();
        let mut txn =
            Transaction::from_snapshot(txn.current_snapshot(), 0.into(), false, false, 0).unwrap();
        let table = &mut txn.cluster_replicas;
        assert_ok!(table.verify());
        assert!(matches!(
            table.insert(key(2, 0), value("r1"), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        assert_ok!(table.insert(key(2, 0), value("private"), 0));
        assert!(matches!(
            table.update_by_key(key(2, 0), value("r1"), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        assert_eq!(table.delete(|k, _| *k == key(1, 0), 0).len(), 1);
        assert!(table.update_by_key(key(2, 0), value("r1"), 0).unwrap());
        assert_ok!(table.verify());
        assert_eq!(table.items().get(&key(1, 1)), Some(&&value("r1")));
    }

    #[mz_ore::test]
    fn oid_allocation_overlays_duplicates_and_failed_mutations() {
        let key = |id| DatabaseKey {
            id: DatabaseId::User(id),
        };
        let value = |name: &str, oid| DatabaseValue {
            name: name.into(),
            owner_id: RoleId::User(1),
            privileges: Vec::new(),
            oid,
        };
        let mut txn =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        txn.insert_id_allocator(OID_ALLOC_KEY.into(), FIRST_USER_OID.into())
            .unwrap();
        txn.databases
            .insert(key(1), value("a", FIRST_USER_OID), 0)
            .unwrap();
        txn.databases
            .insert(key(2), value("b", FIRST_USER_OID), 0)
            .unwrap();
        let base = txn.current_snapshot();
        let mut dry =
            DryRunTransaction::from_snapshot(base.clone(), 0.into(), false, false, 0).unwrap();
        let txn = dry.transaction_mut();
        txn.databases.set(key(1), None, 0).unwrap();
        assert_eq!(
            txn.allocate_oid(&HashSet::new()).unwrap(),
            FIRST_USER_OID + 1
        );
        // A uniqueness failure must restore both the row and its occupancy.
        txn.databases
            .set(key(2), Some(value("collision", FIRST_USER_OID + 3)), 0)
            .unwrap();
        txn.databases
            .insert(key(3), value("other", FIRST_USER_OID + 2), 0)
            .unwrap();
        assert!(
            txn.databases
                .update_by_key(key(2), value("other", FIRST_USER_OID + 4), 0)
                .is_err()
        );
        assert_eq!(
            txn.allocate_oid(&HashSet::new()).unwrap(),
            FIRST_USER_OID + 4
        );
        txn.databases.set(key(2), None, 0).unwrap();
        txn.databases
            .insert(key(2), value("reinserted", FIRST_USER_OID + 5), 0)
            .unwrap();
        let exported = dry.current_snapshot();
        let mut rebuilt = exported.clone();
        rebuilt.rebuild_oid_index();
        assert_eq!(exported.oid_index, rebuilt.oid_index);
        let mut imported =
            DryRunTransaction::from_snapshot(exported, 0.into(), false, false, 0).unwrap();
        assert_eq!(
            imported
                .transaction_mut()
                .allocate_oid(&HashSet::new())
                .unwrap(),
            FIRST_USER_OID + 6
        );
        // The final holder of the original OID was replaced, so it is reusable.
        imported
            .transaction_mut()
            .id_allocator
            .set(
                IdAllocKey {
                    name: OID_ALLOC_KEY.into(),
                },
                Some(IdAllocValue {
                    next_id: FIRST_USER_OID.into(),
                }),
                0,
            )
            .unwrap();
        assert_eq!(
            imported
                .transaction_mut()
                .allocate_oid(&HashSet::new())
                .unwrap(),
            FIRST_USER_OID
        );
        let mut retry =
            DryRunTransaction::from_snapshot(base.clone(), 0.into(), false, false, 0).unwrap();
        assert_eq!(
            retry
                .transaction_mut()
                .allocate_oid(&HashSet::new())
                .unwrap(),
            FIRST_USER_OID + 1
        );
        // Manual edits require explicit rebuilding before import, just like names.
        let mut edited = base;
        edited.databases.clear();
        edited.rebuild_name_indexes();
        edited.rebuild_oid_index();
        let mut imported =
            DryRunTransaction::from_snapshot(edited, 0.into(), false, false, 0).unwrap();
        assert_eq!(
            imported
                .transaction_mut()
                .allocate_oid(&HashSet::new())
                .unwrap(),
            FIRST_USER_OID
        );
    }

    #[mz_ore::test]
    fn oid_allocation_five_tables_temporary_oids_and_wraparound() {
        let mut txn =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        txn.insert_id_allocator(OID_ALLOC_KEY.into(), u32::MAX.into())
            .unwrap();
        txn.databases
            .insert(
                DatabaseKey {
                    id: DatabaseId::User(1),
                },
                DatabaseValue {
                    name: "db".into(),
                    owner_id: RoleId::User(1),
                    privileges: Vec::new(),
                    oid: u32::MAX,
                },
                0,
            )
            .unwrap();
        txn.schemas
            .insert(
                SchemaKey {
                    id: SchemaId::User(1),
                },
                SchemaValue {
                    database_id: None,
                    name: "schema".into(),
                    owner_id: RoleId::User(1),
                    privileges: Vec::new(),
                    oid: FIRST_USER_OID,
                },
                0,
            )
            .unwrap();
        txn.roles
            .insert(
                RoleKey {
                    id: RoleId::User(1),
                },
                RoleValue {
                    name: "role".into(),
                    attributes: mz_sql::catalog::RoleAttributes::new(),
                    membership: RoleMembership::new(),
                    vars: Default::default(),
                    oid: FIRST_USER_OID + 1,
                },
                0,
            )
            .unwrap();
        txn.items
            .insert(
                ItemKey {
                    id: CatalogItemId::User(1),
                },
                ItemValue {
                    schema_id: SchemaId::User(1),
                    name: "item".into(),
                    ephemeral_owner_session: Some(Uuid::new_v4()),
                    ephemeral_owner_incarnation: Some(1),
                    create_sql: "CREATE TABLE item".into(),
                    owner_id: RoleId::User(1),
                    privileges: Vec::new(),
                    oid: FIRST_USER_OID + 2,
                    global_id: GlobalId::User(1),
                    extra_versions: BTreeMap::new(),
                },
                0,
            )
            .unwrap();
        txn.introspection_sources
            .insert(
                ClusterIntrospectionSourceIndexKey {
                    cluster_id: ClusterId::User(1),
                    name: "index".into(),
                },
                ClusterIntrospectionSourceIndexValue {
                    catalog_id: CatalogItemId::IntrospectionSourceIndex(1)
                        .try_into()
                        .unwrap(),
                    global_id: GlobalId::IntrospectionSourceIndex(1).try_into().unwrap(),
                    oid: FIRST_USER_OID + 3,
                },
                0,
            )
            .unwrap();
        let snapshot = txn.current_snapshot();
        let mut rebuilt = snapshot.clone();
        rebuilt.rebuild_oid_index();
        assert_eq!(snapshot.oid_index, rebuilt.oid_index);
        let temporary = HashSet::from([FIRST_USER_OID + 4]);
        assert_eq!(
            txn.allocate_oids(2, &temporary).unwrap(),
            vec![FIRST_USER_OID + 5, FIRST_USER_OID + 6]
        );
        let mut reopened = Transaction::from_snapshot(snapshot, 0.into(), false, false, 0).unwrap();
        assert_eq!(
            reopened.allocate_oids(2, &temporary).unwrap(),
            vec![FIRST_USER_OID + 5, FIRST_USER_OID + 6]
        );
        let before = reopened.current_snapshot();
        assert!(matches!(
            reopened.allocate_oids(u64::from(u32::MAX) + 1, &temporary),
            Err(CatalogError::Catalog(SqlCatalogError::OidExhaustion))
        ));
        assert_eq!(reopened.current_snapshot(), before);
        assert_eq!(
            reopened.allocate_oids(0, &temporary).unwrap(),
            Vec::<u32>::new()
        );
        assert_eq!(reopened.current_snapshot(), before);
    }

    #[mz_ore::test]
    fn indexed_item_scopes_and_snapshot_overlays() {
        let key = |id| ItemKey {
            id: CatalogItemId::User(id),
        };
        let value = |schema, session, sql: &str| ItemValue {
            schema_id: SchemaId::User(schema),
            name: "shared".into(),
            ephemeral_owner_session: session,
            ephemeral_owner_incarnation: session.map(|_| 1),
            create_sql: sql.into(),
            owner_id: RoleId::User(1),
            privileges: Vec::new(),
            oid: 1,
            global_id: GlobalId::User(1),
            extra_versions: BTreeMap::new(),
        };
        let secret = value(1, None, "CREATE SECRET shared");
        let ty = value(1, None, "CREATE TYPE shared");
        let table = value(1, None, "CREATE TABLE shared");
        let mut txn =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        txn.items.insert(key(1), secret.clone(), 0).unwrap();
        // Types and secrets may share a name, unlike types and tables.
        txn.items.insert(key(2), ty.clone(), 0).unwrap();
        txn.items
            .insert(key(3), value(2, None, "CREATE TABLE shared"), 0)
            .unwrap();
        txn.items
            .insert(
                key(4),
                value(1, Some(Uuid::new_v4()), "CREATE TABLE shared"),
                0,
            )
            .unwrap();
        let before = txn.current_snapshot();
        let mut txn =
            Transaction::from_snapshot(before.clone(), 0.into(), false, false, 0).unwrap();
        assert!(matches!(
            txn.items.insert(key(5), table.clone(), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        txn.items.set(key(1), None, 0).unwrap();
        assert!(matches!(
            txn.items.insert(key(5), table.clone(), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        txn.items.set(key(2), None, 0).unwrap();
        txn.items.insert(key(5), table.clone(), 0).unwrap();
        let after = txn.current_snapshot();
        let mut reopened =
            Transaction::from_snapshot(after.clone(), 0.into(), false, false, 0).unwrap();
        assert!(matches!(
            reopened.items.insert(key(6), table.clone(), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        reopened.items.set(key(5), None, 0).unwrap();
        reopened.items.insert(key(6), secret, 0).unwrap();
        reopened.items.insert(key(7), ty, 0).unwrap();
        // Snapshot derivation must not mutate a shared base or leave retracted keys.
        assert_eq!(before.items.len(), 4);
        // Explicit OIDs below the user range can be shared by distinct item types.
        for snapshot in [&before, &after, &reopened.current_snapshot()] {
            let mut rebuilt = snapshot.clone();
            rebuilt.rebuild_oid_index();
            assert_eq!(snapshot.oid_index, rebuilt.oid_index);
        }
        assert_eq!(
            after.name_indexes.items.candidates[&table.name_scope(&key(5))],
            [key(5)].into_iter().collect::<imbl::OrdSet<_>>()
        );

        let mut edited = after.clone();
        edited.items.get_mut(&key(5)).unwrap().name = "manual_name".into();
        edited.rebuild_name_indexes();
        let mut imported =
            DryRunTransaction::from_snapshot(edited, 0.into(), false, false, 0).unwrap();
        let mut duplicate = table.clone();
        duplicate.name = "manual_name".into();
        assert!(matches!(
            imported
                .transaction_mut()
                .items
                .insert(key(8), duplicate, 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
    }

    #[mz_ore::test]
    fn unconstrained_insert_checks_only_primary_key() {
        let initial = (0..128).map(|key| (key, "value".to_owned())).collect();
        let mut table = TableTransaction::new(initial).unwrap();
        let mut visited = 0;
        table.for_candidates(&5, &"value".to_owned(), |_, _| visited += 1);
        assert_eq!(visited, 1);
        assert!(matches!(
            table.insert(5, "replacement".to_owned(), 0),
            Err(DurableCatalogError::DuplicateKey)
        ));
        table.set(5, None, 0).unwrap();
        table.insert(5, "replacement".to_owned(), 1).unwrap();
        assert_eq!(table.get(&5).map(String::as_str), Some("replacement"));
    }

    #[mz_ore::test]
    fn indexed_candidates_are_bounded_by_scope_and_changes() {
        let mut txn =
            Transaction::from_snapshot(Snapshot::empty(), 0.into(), false, false, 0).unwrap();
        for id in 1..=128 {
            txn.schemas
                .insert(
                    SchemaKey {
                        id: SchemaId::User(id),
                    },
                    SchemaValue {
                        database_id: Some(DatabaseId::User(id)),
                        name: "shared".into(),
                        owner_id: RoleId::User(1),
                        privileges: Vec::new(),
                        oid: 1,
                    },
                    0,
                )
                .unwrap();
        }
        let mut txn =
            Transaction::from_snapshot(txn.current_snapshot(), 0.into(), false, false, 0).unwrap();
        let key = SchemaKey {
            id: SchemaId::User(1),
        };
        let value = txn.schemas.get(&key).unwrap().clone();
        let mut visited = 0;
        txn.schemas
            .for_candidates(&key, &value, |_, _| visited += 1);
        assert_eq!(visited, 1);
        let mut renamed = value.clone();
        renamed.name = "other".into();
        assert!(matches!(
            txn.schemas.insert(key, renamed, 0),
            Err(DurableCatalogError::DuplicateKey)
        ));
        assert!(matches!(
            txn.schemas.insert(key, value.clone(), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        let other = SchemaKey {
            id: SchemaId::User(129),
        };
        assert!(matches!(
            txn.schemas.insert(other, value.clone(), 0),
            Err(DurableCatalogError::UniquenessViolation)
        ));
        txn.schemas.set(key, None, 0).unwrap();
        txn.schemas.insert(other, value.clone(), 0).unwrap();
        let mut visited = 0;
        txn.schemas
            .for_candidates(&key, &value, |_, _| visited += 1);
        assert_eq!(visited, 1);
    }

    #[mz_ore::test]
    fn test_table_transaction_simple() {
        fn uniqueness_violation(a: &String, b: &String) -> bool {
            a == b
        }
        let mut table = TableTransaction::new_with_uniqueness_fn(
            [(1i64.to_le_bytes().to_vec(), "a".to_string())]
                .into_iter()
                .collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();

        // Ideally, we compare for errors here, but it's hard/impossible to implement PartialEq
        // for DurableCatalogError.
        assert_ok!(table.insert(2i64.to_le_bytes().to_vec(), "b".to_string(), 0));
        assert_ok!(table.insert(3i64.to_le_bytes().to_vec(), "c".to_string(), 0));
        assert!(
            table
                .insert(1i64.to_le_bytes().to_vec(), "c".to_string(), 0)
                .is_err()
        );
        assert!(
            table
                .insert(4i64.to_le_bytes().to_vec(), "c".to_string(), 0)
                .is_err()
        );
    }

    #[mz_ore::test]
    fn test_skip_scan_when_unique_key_unchanged() {
        fn first_char_same(prev: &String, next: &String) -> bool {
            prev.chars().next() == next.chars().next()
        }

        // Panics if the uniqueness scan ever runs
        fn panic_uniqueness_violation(_: &String, _: &String) -> bool {
            panic!("uniqueness scan ran for an update that kept the same unique key");
        }
        let mut table = TableTransaction::new_with_uniqueness_fn(
            [
                (1i64.to_le_bytes().to_vec(), "a1".to_string()),
                (2i64.to_le_bytes().to_vec(), "b1".to_string()),
            ]
            .into_iter()
            .collect(),
            panic_uniqueness_violation,
            // We treat the first character as the unique key.
            first_char_same,
        )
        .unwrap();
        // Same first char, so the unique key didn't change and the update must not scan
        // for uniqueness.
        assert!(
            table
                .update_by_key(1i64.to_le_bytes().to_vec(), "a2".to_string(), 0)
                .unwrap()
        );

        // An update that changes the unique key must still run the scan and detect a collision.
        fn real_uniqueness_violation(a: &String, b: &String) -> bool {
            a.chars().next() == b.chars().next()
        }
        let mut table = TableTransaction::new_with_uniqueness_fn(
            [
                (1i64.to_le_bytes().to_vec(), "a1".to_string()),
                (2i64.to_le_bytes().to_vec(), "b1".to_string()),
            ]
            .into_iter()
            .collect(),
            real_uniqueness_violation,
            first_char_same,
        )
        .unwrap();
        // Changing key 1's first char from 'a' to 'b' changes its unique key and collides
        // with key 2.
        assert!(
            table
                .update_by_key(1i64.to_le_bytes().to_vec(), "b2".to_string(), 0)
                .is_err()
        );
    }

    #[mz_ore::test]
    fn test_table_transaction() {
        fn uniqueness_violation(a: &String, b: &String) -> bool {
            a == b
        }
        let mut table: BTreeMap<Vec<u8>, String> = BTreeMap::new();

        fn commit(
            table: &mut BTreeMap<Vec<u8>, String>,
            mut pending: Vec<(Vec<u8>, String, Diff)>,
        ) {
            // Sort by diff so that we process retractions first.
            pending.sort_by(|a, b| a.2.cmp(&b.2));
            for (k, v, diff) in pending {
                if diff == Diff::MINUS_ONE {
                    let prev = table.remove(&k);
                    assert_eq!(prev, Some(v));
                } else if diff == Diff::ONE {
                    let prev = table.insert(k, v);
                    assert_eq!(prev, None);
                } else {
                    panic!("unexpected diff: {diff}");
                }
            }
        }

        table.insert(1i64.to_le_bytes().to_vec(), "v1".to_string());
        table.insert(2i64.to_le_bytes().to_vec(), "v2".to_string());
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        assert_eq!(table_txn.items_cloned(), table);
        assert_eq!(table_txn.delete(|_k, _v| false, 0).len(), 0);
        assert_eq!(table_txn.delete(|_k, v| v == "v2", 1).len(), 1);
        assert_eq!(
            table_txn.items_cloned(),
            BTreeMap::from([(1i64.to_le_bytes().to_vec(), "v1".to_string())])
        );
        assert_eq!(
            table_txn
                .update(|_k, _v| Some("v3".to_string()), 2)
                .unwrap(),
            Diff::ONE
        );

        // Uniqueness violation.
        table_txn
            .insert(3i64.to_le_bytes().to_vec(), "v3".to_string(), 3)
            .unwrap_err();

        table_txn
            .insert(3i64.to_le_bytes().to_vec(), "v4".to_string(), 4)
            .unwrap();
        assert_eq!(
            table_txn.items_cloned(),
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v3".to_string()),
                (3i64.to_le_bytes().to_vec(), "v4".to_string()),
            ])
        );
        let err = table_txn
            .update(|_k, _v| Some("v1".to_string()), 5)
            .unwrap_err();
        assert!(
            matches!(err, DurableCatalogError::UniquenessViolation),
            "unexpected err: {err:?}"
        );
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (
                    1i64.to_le_bytes().to_vec(),
                    "v1".to_string(),
                    Diff::MINUS_ONE
                ),
                (1i64.to_le_bytes().to_vec(), "v3".to_string(), Diff::ONE),
                (
                    2i64.to_le_bytes().to_vec(),
                    "v2".to_string(),
                    Diff::MINUS_ONE
                ),
                (3i64.to_le_bytes().to_vec(), "v4".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v3".to_string()),
                (3i64.to_le_bytes().to_vec(), "v4".to_string())
            ])
        );

        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        // Deleting then creating an item that has a uniqueness violation should work.
        assert_eq!(
            table_txn.delete(|k, _v| k == &1i64.to_le_bytes(), 0).len(),
            1
        );
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v3".to_string(), 0)
            .unwrap();
        // Uniqueness violation in value.
        table_txn
            .insert(5i64.to_le_bytes().to_vec(), "v3".to_string(), 0)
            .unwrap_err();
        // Key already exists, expect error.
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v5".to_string(), 0)
            .unwrap_err();
        assert_eq!(
            table_txn.delete(|k, _v| k == &1i64.to_le_bytes(), 0).len(),
            1
        );
        // Both the inserts work now because the key and uniqueness violation are gone.
        table_txn
            .insert(5i64.to_le_bytes().to_vec(), "v3".to_string(), 0)
            .unwrap();
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v5".to_string(), 0)
            .unwrap();
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (
                    1i64.to_le_bytes().to_vec(),
                    "v3".to_string(),
                    Diff::MINUS_ONE
                ),
                (1i64.to_le_bytes().to_vec(), "v5".to_string(), Diff::ONE),
                (5i64.to_le_bytes().to_vec(), "v3".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v5".to_string()),
                (3i64.to_le_bytes().to_vec(), "v4".to_string()),
                (5i64.to_le_bytes().to_vec(), "v3".to_string()),
            ])
        );

        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        assert_eq!(table_txn.delete(|_k, _v| true, 0).len(), 3);
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v1".to_string(), 0)
            .unwrap();

        commit(&mut table, table_txn.pending());
        assert_eq!(
            table,
            BTreeMap::from([(1i64.to_le_bytes().to_vec(), "v1".to_string()),])
        );

        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        assert_eq!(table_txn.delete(|_k, _v| true, 0).len(), 1);
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v2".to_string(), 0)
            .unwrap();
        commit(&mut table, table_txn.pending());
        assert_eq!(
            table,
            BTreeMap::from([(1i64.to_le_bytes().to_vec(), "v2".to_string()),])
        );

        // Verify we don't try to delete v3 or v4 during commit.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        assert_eq!(table_txn.delete(|_k, _v| true, 0).len(), 1);
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v3".to_string(), 0)
            .unwrap();
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v4".to_string(), 1)
            .unwrap_err();
        assert_eq!(table_txn.delete(|_k, _v| true, 1).len(), 1);
        table_txn
            .insert(1i64.to_le_bytes().to_vec(), "v5".to_string(), 1)
            .unwrap();
        commit(&mut table, table_txn.pending());
        assert_eq!(
            table.clone().into_iter().collect::<Vec<_>>(),
            vec![(1i64.to_le_bytes().to_vec(), "v5".to_string())]
        );

        // Test `set`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        // Uniqueness violation.
        table_txn
            .set(2i64.to_le_bytes().to_vec(), Some("v5".to_string()), 0)
            .unwrap_err();
        table_txn
            .set(3i64.to_le_bytes().to_vec(), Some("v6".to_string()), 1)
            .unwrap();
        table_txn.set(2i64.to_le_bytes().to_vec(), None, 2).unwrap();
        table_txn.set(1i64.to_le_bytes().to_vec(), None, 2).unwrap();
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (
                    1i64.to_le_bytes().to_vec(),
                    "v5".to_string(),
                    Diff::MINUS_ONE
                ),
                (3i64.to_le_bytes().to_vec(), "v6".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([(3i64.to_le_bytes().to_vec(), "v6".to_string())])
        );

        // Duplicate `set`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        table_txn
            .set(3i64.to_le_bytes().to_vec(), Some("v6".to_string()), 0)
            .unwrap();
        let pending = table_txn.pending::<Vec<u8>, String>();
        assert!(pending.is_empty());

        // Test `set_many`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        // Uniqueness violation.
        table_txn
            .set_many(
                BTreeMap::from([
                    (1i64.to_le_bytes().to_vec(), Some("v6".to_string())),
                    (42i64.to_le_bytes().to_vec(), Some("v1".to_string())),
                ]),
                0,
            )
            .unwrap_err();
        table_txn
            .set_many(
                BTreeMap::from([
                    (1i64.to_le_bytes().to_vec(), Some("v6".to_string())),
                    (3i64.to_le_bytes().to_vec(), Some("v1".to_string())),
                ]),
                1,
            )
            .unwrap();
        table_txn
            .set_many(
                BTreeMap::from([
                    (42i64.to_le_bytes().to_vec(), Some("v7".to_string())),
                    (3i64.to_le_bytes().to_vec(), None),
                ]),
                2,
            )
            .unwrap();
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (1i64.to_le_bytes().to_vec(), "v6".to_string(), Diff::ONE),
                (
                    3i64.to_le_bytes().to_vec(),
                    "v6".to_string(),
                    Diff::MINUS_ONE
                ),
                (42i64.to_le_bytes().to_vec(), "v7".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v6".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Duplicate `set_many`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        table_txn
            .set_many(
                BTreeMap::from([
                    (1i64.to_le_bytes().to_vec(), Some("v6".to_string())),
                    (42i64.to_le_bytes().to_vec(), Some("v7".to_string())),
                ]),
                0,
            )
            .unwrap();
        let pending = table_txn.pending::<Vec<u8>, String>();
        assert!(pending.is_empty());
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v6".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Test `update_by_key`
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        // Uniqueness violation.
        table_txn
            .update_by_key(1i64.to_le_bytes().to_vec(), "v7".to_string(), 0)
            .unwrap_err();
        assert!(
            table_txn
                .update_by_key(1i64.to_le_bytes().to_vec(), "v8".to_string(), 1)
                .unwrap()
        );
        assert!(
            !table_txn
                .update_by_key(5i64.to_le_bytes().to_vec(), "v8".to_string(), 2)
                .unwrap()
        );
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (
                    1i64.to_le_bytes().to_vec(),
                    "v6".to_string(),
                    Diff::MINUS_ONE
                ),
                (1i64.to_le_bytes().to_vec(), "v8".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v8".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Duplicate `update_by_key`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        assert!(
            table_txn
                .update_by_key(1i64.to_le_bytes().to_vec(), "v8".to_string(), 0)
                .unwrap()
        );
        let pending = table_txn.pending::<Vec<u8>, String>();
        assert!(pending.is_empty());
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v8".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Test `update_by_keys`
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        // Uniqueness violation.
        table_txn
            .update_by_keys(
                [
                    (1i64.to_le_bytes().to_vec(), "v7".to_string()),
                    (5i64.to_le_bytes().to_vec(), "v7".to_string()),
                ],
                0,
            )
            .unwrap_err();
        let n = table_txn
            .update_by_keys(
                [
                    (1i64.to_le_bytes().to_vec(), "v9".to_string()),
                    (5i64.to_le_bytes().to_vec(), "v7".to_string()),
                ],
                1,
            )
            .unwrap();
        assert_eq!(n, Diff::ONE);
        let n = table_txn
            .update_by_keys(
                [
                    (15i64.to_le_bytes().to_vec(), "v9".to_string()),
                    (5i64.to_le_bytes().to_vec(), "v7".to_string()),
                ],
                2,
            )
            .unwrap();
        assert_eq!(n, Diff::ZERO);
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![
                (
                    1i64.to_le_bytes().to_vec(),
                    "v8".to_string(),
                    Diff::MINUS_ONE
                ),
                (1i64.to_le_bytes().to_vec(), "v9".to_string(), Diff::ONE),
            ]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v9".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Duplicate `update_by_keys`.
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        let n = table_txn
            .update_by_keys(
                [
                    (1i64.to_le_bytes().to_vec(), "v9".to_string()),
                    (42i64.to_le_bytes().to_vec(), "v7".to_string()),
                ],
                0,
            )
            .unwrap();
        assert_eq!(n, Diff::from(2));
        let pending = table_txn.pending::<Vec<u8>, String>();
        assert!(pending.is_empty());
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([
                (1i64.to_le_bytes().to_vec(), "v9".to_string()),
                (42i64.to_le_bytes().to_vec(), "v7".to_string())
            ])
        );

        // Test `delete_by_key`
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        let prev = table_txn.delete_by_key(1i64.to_le_bytes().to_vec(), 0);
        assert_eq!(prev, Some("v9".to_string()));
        let prev = table_txn.delete_by_key(5i64.to_le_bytes().to_vec(), 1);
        assert_none!(prev);
        let prev = table_txn.delete_by_key(1i64.to_le_bytes().to_vec(), 2);
        assert_none!(prev);
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![(
                1i64.to_le_bytes().to_vec(),
                "v9".to_string(),
                Diff::MINUS_ONE
            ),]
        );
        commit(&mut table, pending);
        assert_eq!(
            table,
            BTreeMap::from([(42i64.to_le_bytes().to_vec(), "v7".to_string())])
        );

        // Test `delete_by_keys`
        let mut table_txn = TableTransaction::new_with_uniqueness_fn(
            table.clone().into_iter().collect(),
            uniqueness_violation,
            uniqueness_violation,
        )
        .unwrap();
        let prevs = table_txn.delete_by_keys(
            [42i64.to_le_bytes().to_vec(), 55i64.to_le_bytes().to_vec()],
            0,
        );
        assert_eq!(
            prevs,
            vec![(42i64.to_le_bytes().to_vec(), "v7".to_string())]
        );
        let prevs = table_txn.delete_by_keys(
            [42i64.to_le_bytes().to_vec(), 55i64.to_le_bytes().to_vec()],
            1,
        );
        assert_eq!(prevs, vec![]);
        let prevs = table_txn.delete_by_keys(
            [10i64.to_le_bytes().to_vec(), 55i64.to_le_bytes().to_vec()],
            2,
        );
        assert_eq!(prevs, vec![]);
        let pending = table_txn.pending();
        assert_eq!(
            pending,
            vec![(
                42i64.to_le_bytes().to_vec(),
                "v7".to_string(),
                Diff::MINUS_ONE
            ),]
        );
        commit(&mut table, pending);
        assert_eq!(table, BTreeMap::new());
    }

    #[mz_ore::test(tokio::test)]
    async fn storage_usage_claim_yields_on_empty_upper_progress() {
        use crate::durable::STORAGE_USAGE_ID_ALLOC_KEY;
        let builder =
            TestCatalogStateBuilder::new(mz_persist_client::PersistClient::new_for_tests().await)
                .with_default_deploy_generation();
        let mut first = builder
            .clone()
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        first.sync_to_current_updates().await.unwrap();
        let mut txn = first.transaction().await.unwrap();
        txn.set_config("catalog_read_protection_enabled".into(), Some(2))
            .unwrap();
        let ts = txn.upper();
        txn.commit(ts).await.unwrap();
        let mut peer = builder.unwrap_build().await.join().await.unwrap();
        first.sync_to_current_updates().await.unwrap();
        let next_id = first.get_next_id(STORAGE_USAGE_ID_ALLOC_KEY).await.unwrap();

        for _ in 0..3 {
            let mut txn = first.transaction().await.unwrap();
            assert_eq!(
                txn.claim_storage_usage_interval(100, 110).unwrap(),
                Some(next_id)
            );
            let ts = txn.upper();
            peer.advance_upper(ts.step_forward()).await.unwrap();
            assert!(matches!(
                txn.commit_internal_once(ts).await,
                Err(CatalogError::Durable(
                    DurableCatalogError::CatalogOutOfSync {
                        update_count: 0,
                        ..
                    }
                ))
            ));
            assert_eq!(first.storage_usage_collection_timestamp(), None);
            assert_eq!(
                first.get_next_id(STORAGE_USAGE_ID_ALLOC_KEY).await.unwrap(),
                next_id
            );
        }
        assert_eq!(
            first
                .claim_storage_usage_interval(100, 110, ts)
                .await
                .unwrap(),
            Some(next_id)
        );
        first.expire().await;
        peer.expire().await;
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
    async fn test_savepoint() {
        const VERSION: Version = Version::new(26, 0, 0);
        let mut persist_cache = PersistClientCache::new_no_metrics();
        persist_cache.cfg.build_version = VERSION;
        let persist_client = persist_cache
            .open(PersistLocation::new_in_mem())
            .await
            .unwrap();
        let state_builder = TestCatalogStateBuilder::new(persist_client)
            .with_default_deploy_generation()
            .with_version(VERSION);

        // Initialize catalog.
        let _ = state_builder
            .clone()
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        let mut savepoint_state = state_builder
            .unwrap_build()
            .await
            .open_savepoint(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();

        let initial_snapshot = savepoint_state.sync_to_current_updates().await.unwrap();
        assert!(!initial_snapshot.is_empty());

        let db_name = "db";
        let db_owner = RoleId::User(42);
        let db_privileges = Vec::new();
        let mut txn = savepoint_state.transaction().await.unwrap();
        let (db_id, db_oid) = txn
            .insert_user_database(db_name, db_owner, db_privileges.clone(), &HashSet::new())
            .unwrap();
        let commit_ts = txn.upper();
        txn.commit_internal(commit_ts).await.unwrap();
        let updates = savepoint_state.sync_to_current_updates().await.unwrap();
        let update = updates.into_element();

        assert_eq!(update.diff, StateDiff::Addition);

        let db = match update.kind {
            memory::objects::StateUpdateKind::Database(db) => db,
            update => panic!("unexpected update: {update:?}"),
        };

        assert_eq!(db_id, db.id);
        assert_eq!(db_oid, db.oid);
        assert_eq!(db_name, db.name);
        assert_eq!(db_owner, db.owner_id);
        assert_eq!(db_privileges, db.privileges);
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
    async fn test_dry_run_transaction_rejects_internal_commit() {
        const VERSION: Version = Version::new(26, 0, 0);
        let mut persist_cache = PersistClientCache::new_no_metrics();
        persist_cache.cfg.build_version = VERSION;
        let persist_client = persist_cache
            .open(PersistLocation::new_in_mem())
            .await
            .unwrap();
        let mut state = TestCatalogStateBuilder::new(persist_client)
            .with_default_deploy_generation()
            .with_version(VERSION)
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        let _ = state.sync_to_current_updates().await.unwrap();

        let initial_id = state.get_next_id(USER_ITEM_ALLOC_KEY).await.unwrap();
        let initial_upper = state.current_upper().await;
        let snapshot = state.snapshot().await.unwrap();
        let mut dry_run = state.transaction_from_snapshot(snapshot).unwrap();
        let ids = dry_run
            .transaction_mut()
            .get_and_increment_id_by(USER_ITEM_ALLOC_KEY.to_string(), 1)
            .unwrap();
        assert_eq!(ids, vec![initial_id]);

        let transaction = dry_run.transaction;
        let err = transaction
            .commit_internal(initial_upper)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            CatalogError::Durable(DurableCatalogError::DryRunTransaction)
        ));
        assert_eq!(state.current_upper().await, initial_upper);
        assert_eq!(
            state.get_next_id(USER_ITEM_ALLOC_KEY).await.unwrap(),
            initial_id
        );
    }

    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
    async fn test_dry_run_transaction_rejects_into_parts_escape() {
        const VERSION: Version = Version::new(26, 0, 0);
        let mut persist_cache = PersistClientCache::new_no_metrics();
        persist_cache.cfg.build_version = VERSION;
        let persist_client = persist_cache
            .open(PersistLocation::new_in_mem())
            .await
            .unwrap();
        let mut dry_run_state = TestCatalogStateBuilder::new(persist_client.clone())
            .with_default_deploy_generation()
            .with_version(VERSION)
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        let mut replacement_state = TestCatalogStateBuilder::new(persist_client)
            .with_default_deploy_generation()
            .with_version(VERSION)
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        let _ = dry_run_state.sync_to_current_updates().await.unwrap();
        let _ = replacement_state.sync_to_current_updates().await.unwrap();

        let initial_id = dry_run_state
            .get_next_id(USER_ITEM_ALLOC_KEY)
            .await
            .unwrap();
        let initial_upper = dry_run_state.current_upper().await;
        let snapshot = dry_run_state.snapshot().await.unwrap();
        let mut dry_run = dry_run_state.transaction_from_snapshot(snapshot).unwrap();
        let ids = dry_run
            .transaction_mut()
            .get_and_increment_id_by(USER_ITEM_ALLOC_KEY.to_string(), 1)
            .unwrap();
        assert_eq!(ids, vec![initial_id]);

        let replacement = replacement_state.transaction().await.unwrap();
        let escaped = std::mem::replace(dry_run.transaction_mut(), replacement);
        drop(dry_run);

        let err = match escaped.into_parts() {
            Ok(_) => panic!("dry-run transaction decomposed into committable parts"),
            Err(err) => err,
        };
        assert!(matches!(
            err,
            CatalogError::Durable(DurableCatalogError::DryRunTransaction)
        ));
        assert_eq!(dry_run_state.current_upper().await, initial_upper);
        assert_eq!(
            dry_run_state
                .get_next_id(USER_ITEM_ALLOC_KEY)
                .await
                .unwrap(),
            initial_id
        );
    }

    #[mz_ore::test(tokio::test)]
    async fn test_adapter_runtime_authority_and_cleanup() {
        let persist = mz_persist_client::PersistClient::new_for_tests().await;
        let mut state = TestCatalogStateBuilder::new(persist)
            .with_default_deploy_generation()
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();
        state.sync_to_current_updates().await.unwrap();
        let mut tx = state.transaction().await.unwrap();
        let id = AdapterId(42);
        let generation = tx.deployment_generation();
        let runtime = AdapterRuntime {
            adapter_id: id,
            deployment_generation: generation,
            endpoints: vec![],
            status: None,
            reason: None,
            restart_count: None,
            status_changed_at: None,
            ready: None,
            readiness_error: None,
            readiness_changed_at: None,
            provisioning_error: None,
        };
        tx.set_adapter_runtime(runtime.clone()).unwrap();
        assert!(matches!(
            tx.into_parts(),
            Err(CatalogError::Durable(DurableCatalogError::NotWritable(_)))
        ));

        state.sync_to_current_updates().await.unwrap();
        let mut tx = state.transaction().await.unwrap();
        tx.set_adapter_declaration(AdapterDeclaration {
            id,
            name: "observed".into(),
            size: "1".into(),
        })
        .unwrap();
        tx.set_adapter_runtime(runtime.clone()).unwrap();
        let ts = tx.upper;
        tx.commit_internal(ts).await.unwrap();

        // Existing foreign rows cannot be overwritten, not just created.
        state.sync_to_current_updates().await.unwrap();
        let mut tx = state.transaction().await.unwrap();
        tx.deployment_generation = generation + 1;
        tx.set_adapter_runtime(AdapterRuntime {
            ready: Some(true),
            ..runtime.clone()
        })
        .unwrap();
        assert!(matches!(
            tx.into_parts(),
            Err(CatalogError::Durable(DurableCatalogError::NotWritable(_)))
        ));

        state.sync_to_current_updates().await.unwrap();
        let mut tx = state.transaction().await.unwrap();
        tx.prewarming_plan_build = Some("test-build".into());
        tx.set_adapter_runtime(AdapterRuntime {
            ready: Some(true),
            ..runtime.clone()
        })
        .unwrap();
        tx.validate_prewarming_writes()
            .expect("own observations are prewarming metadata");
        assert!(
            tx.adapter_runtimes
                .delete_by_key(
                    AdapterRuntimeKey {
                        adapter_id: id,
                        deployment_generation: generation,
                    },
                    tx.op_id
                )
                .is_some()
        );
        tx.deployment_generation = generation + 1;
        assert!(tx.validate_prewarming_writes().is_err());
        drop(tx);

        // Seed a recovered snapshot with realizations in two deployments.
        let mut snapshot = state.snapshot().await.unwrap();
        let (key, value) = AdapterRuntime {
            deployment_generation: generation + 1,
            ..runtime
        }
        .into_key_value();
        snapshot.adapter_runtimes.insert(key, value);
        let mut dry_run = state.transaction_from_snapshot(snapshot).unwrap();
        dry_run.transaction_mut().remove_adapter_declaration(id);
        assert!(dry_run.current_snapshot().adapter_runtimes.is_empty());
    }

    /// Regression test for DB-147: inserting a replica with an explicit id must not consume the
    /// `IdAlloc` counter, and the durable allocator must advance independently so a later
    /// allocation never collides with an explicitly inserted id.
    #[mz_ore::test(tokio::test)]
    #[cfg_attr(miri, ignore)] //  unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
    async fn test_insert_replica_with_id_does_not_consume_allocator() {
        const VERSION: Version = Version::new(26, 0, 0);
        let mut persist_cache = PersistClientCache::new_no_metrics();
        persist_cache.cfg.build_version = VERSION;
        let persist_client = persist_cache
            .open(PersistLocation::new_in_mem())
            .await
            .unwrap();
        let state_builder = TestCatalogStateBuilder::new(persist_client)
            .with_default_deploy_generation()
            .with_version(VERSION);
        let mut state = state_builder
            .unwrap_build()
            .await
            .open(SYSTEM_TIME().into(), &test_bootstrap_args())
            .await
            .unwrap();

        // The cluster does not need to exist: `insert_cluster_replica_with_id` only writes a
        // `cluster_replicas` row and does not validate the referenced cluster.
        let cluster_id = ClusterId::User(1);
        let owner_id = RoleId::User(1);
        let config = ReplicaConfig {
            location: ReplicaLocation::Managed {
                size: "1".to_string(),
                availability_zones: Vec::new(),
                internal: false,
                billed_as: None,
                pending: false,
            },
            logging: ReplicaLogging {
                log_logging: false,
                interval: Some(Duration::from_secs(1)),
            },
            arrangement_compression: false,
        };

        // Step 1: allocate one user replica id out-of-band via the durable allocator.
        let commit_ts = state.current_upper().await;
        let a = state
            .allocate_user_replica_ids(1, commit_ts)
            .await
            .unwrap()
            .into_element();
        assert!(a.is_user());

        let initial_updates = state.sync_to_current_updates().await.unwrap();
        assert!(!initial_updates.is_empty());

        // Step 2: insert a replica with that explicit id and commit.
        let mut txn = state.transaction().await.unwrap();
        txn.insert_cluster_replica_with_id(cluster_id, a, "explicit", config, owner_id)
            .unwrap();
        let commit_ts = txn.upper();
        txn.commit_internal(commit_ts).await.unwrap();
        let _ = state.sync_to_current_updates().await.unwrap();

        // Step 3: allocate one more user replica id.
        let commit_ts = state.current_upper().await;
        let b = state
            .allocate_user_replica_ids(1, commit_ts)
            .await
            .unwrap()
            .into_element();

        // Step 4: the explicit insert consumed zero ids, so the allocator's next value is the
        // direct successor of the first allocation.
        assert_eq!(b.inner_id(), a.inner_id() + 1);

        // Step 5: the explicitly inserted replica is present in the committed state.
        let txn = state.transaction().await.unwrap();
        let found = txn
            .get_cluster_replicas()
            .any(|replica| replica.replica_id == a);
        assert!(found, "explicitly inserted replica {a} not found");
    }

    #[mz_ore::test]
    fn test_allocate_introspection_source_index_id() {
        let cluster_variant: u8 = 0b0000_0001;
        let cluster_id_inner: u64 =
            0b0000_0000_1100_0101_1100_0011_1010_1101_0000_1011_1111_1001_0110_1010;
        let timely_messages_received_log_variant: u8 = 0b0000_1000;

        let cluster_id = ClusterId::System(cluster_id_inner);
        let log_variant = LogVariant::Timely(TimelyLog::MessagesReceived);

        let introspection_source_index_id: u64 =
            0b0000_0001_1100_0101_1100_0011_1010_1101_0000_1011_1111_1001_0110_1010_0000_1000;

        // Sanity check that `introspection_source_index_id` contains `cluster_variant`.
        {
            let mut cluster_variant_mask = 0xFF << 56;
            cluster_variant_mask &= introspection_source_index_id;
            cluster_variant_mask >>= 56;
            assert_eq!(cluster_variant_mask, u64::from(cluster_variant));
        }

        // Sanity check that `introspection_source_index_id` contains `cluster_id_inner`.
        {
            let mut cluster_id_inner_mask = 0xFFFF_FFFF_FFFF << 8;
            cluster_id_inner_mask &= introspection_source_index_id;
            cluster_id_inner_mask >>= 8;
            assert_eq!(cluster_id_inner_mask, cluster_id_inner);
        }

        // Sanity check that `introspection_source_index_id` contains `timely_messages_received_log_variant`.
        {
            let mut log_variant_mask = 0xFF;
            log_variant_mask &= introspection_source_index_id;
            assert_eq!(
                log_variant_mask,
                u64::from(timely_messages_received_log_variant)
            );
        }

        let (catalog_item_id, global_id) =
            Transaction::allocate_introspection_source_index_id(&cluster_id, log_variant);

        assert_eq!(
            catalog_item_id,
            CatalogItemId::IntrospectionSourceIndex(introspection_source_index_id)
        );
        assert_eq!(
            global_id,
            GlobalId::IntrospectionSourceIndex(introspection_source_index_id)
        );
    }
}
