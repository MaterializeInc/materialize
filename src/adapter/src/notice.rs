// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;
use std::time::Duration;

use chrono::{DateTime, Utc};
use itertools::Itertools;
use mz_controller::clusters::ClusterStatus;
use mz_orchestrator::{OfflineReason, ServiceStatus};
use mz_ore::str::{StrExt, separated};
use mz_pgwire_common::{ErrorResponse, Severity};
use mz_repr::adt::mz_acl_item::AclMode;
use mz_repr::strconv;
use mz_sql::ast::NoticeSeverity;
use mz_sql::catalog::ErrorMessageObjectDescription;
use mz_sql::plan::PlanNotice;
use mz_sql::session::vars::IsolationLevel;
use tokio_postgres::error::SqlState;

use crate::TimestampExplanation;

/// Notices that can occur in the adapter layer.
///
/// These are diagnostic warnings or informational messages that are not
/// severe enough to warrant failing a query entirely.
#[derive(Clone, Debug)]
pub enum AdapterNotice {
    DatabaseAlreadyExists {
        name: String,
    },
    SchemaAlreadyExists {
        name: String,
    },
    TableAlreadyExists {
        name: String,
    },
    ObjectAlreadyExists {
        name: String,
        ty: &'static str,
    },
    DatabaseDoesNotExist {
        name: String,
    },
    ClusterDoesNotExist {
        name: String,
    },
    DefaultClusterDoesNotExist {
        name: String,
        kind: &'static str,
        suggested_action: String,
    },
    NoResolvableSearchPathSchema {
        search_path: Vec<String>,
    },
    ExistingTransactionInProgress,
    ExplicitTransactionControlInImplicitTransaction,
    UserRequested {
        severity: NoticeSeverity,
    },
    ClusterReplicaStatusChanged {
        cluster: String,
        replica: String,
        status: ClusterStatus,
        time: DateTime<Utc>,
    },
    CascadeDroppedObject {
        objects: Vec<String>,
    },
    DroppedActiveDatabase {
        name: String,
    },
    DroppedActiveCluster {
        name: String,
    },
    QueryTimestamp {
        explanation: TimestampExplanation,
    },
    EqualSubscribeBounds {
        bound: mz_repr::Timestamp,
    },
    QueryTrace {
        trace_id: opentelemetry::trace::TraceId,
    },
    UnimplementedIsolationLevel {
        isolation_level: String,
    },
    StrongSessionSerializable,
    BadStartupSetting {
        name: String,
        reason: String,
    },
    RbacUserDisabled,
    RoleMembershipAlreadyExists {
        role_name: String,
        member_name: String,
    },
    RoleMembershipDoesNotExists {
        role_name: String,
        member_name: String,
    },
    AutoRunOnCatalogServerCluster,
    AlterIndexOwner {
        name: String,
    },
    CannotRevoke {
        object_description: ErrorMessageObjectDescription,
    },
    NonApplicablePrivilegeTypes {
        non_applicable_privileges: AclMode,
        object_description: ErrorMessageObjectDescription,
    },
    PlanNotice(PlanNotice),
    UnknownSessionDatabase(String),
    OptimizerNotice {
        notice: String,
        hint: String,
    },
    QueryPolicyWarning(crate::query_policy::QueryPolicyViolation),
    WebhookSourceCreated {
        url: url::Url,
    },
    DroppedInUseIndex(DroppedInUseIndex),
    DroppedIndexReadByInFlightStatements(InFlightIndexReaders),
    PerReplicaLogRead {
        log_names: Vec<String>,
    },
    VarDefaultUpdated {
        role: Option<String>,
        var_name: Option<String>,
    },
    /// An `ALTER SYSTEM` statement named a system parameter that
    /// `environmentd` only reads at startup, so the running process keeps the
    /// value it sampled at boot.
    StartupOnlyVarUpdated {
        var_name: String,
    },
    Welcome(String),
    PlanInsights(String),
    ExecutionTime(ExecutionTime),
    IntrospectionClusterUsage,
    AutoRouteIntrospectionQueriesUsage,
    /// A cluster contains sources that run on only one replica, yet the
    /// cluster has (or is about to have) more than one replica.
    SingleReplicaSourcesOnMultiReplicaCluster {
        cluster: String,
        sources: Vec<String>,
    },
    /// An OIDC group maps to a reserved role name (mz_/pg_ prefix).
    OidcGroupSyncReservedRole {
        group: String,
    },
    /// OIDC group sync encountered an error (fail-open mode).
    OidcGroupSyncError {
        message: String,
    },
    /// A role was given the `NOLOGIN` attribute, but logins to this
    /// environment don't check it.
    NoLoginNotEnforced {
        role_name: String,
    },
}

impl AdapterNotice {
    pub fn into_response(self) -> ErrorResponse {
        ErrorResponse {
            severity: self.severity(),
            code: self.code(),
            message: self.to_string(),
            detail: self.detail(),
            hint: self.hint(),
            position: None,
        }
    }

    /// Returns the severity for a notice.
    pub fn severity(&self) -> Severity {
        match self {
            AdapterNotice::DatabaseAlreadyExists { .. } => Severity::Notice,
            AdapterNotice::SchemaAlreadyExists { .. } => Severity::Notice,
            AdapterNotice::TableAlreadyExists { .. } => Severity::Notice,
            AdapterNotice::ObjectAlreadyExists { .. } => Severity::Notice,
            AdapterNotice::DatabaseDoesNotExist { .. } => Severity::Notice,
            AdapterNotice::ClusterDoesNotExist { .. } => Severity::Notice,
            AdapterNotice::DefaultClusterDoesNotExist { .. } => Severity::Notice,
            AdapterNotice::NoResolvableSearchPathSchema { .. } => Severity::Notice,
            AdapterNotice::ExistingTransactionInProgress => Severity::Warning,
            AdapterNotice::ExplicitTransactionControlInImplicitTransaction => Severity::Warning,
            AdapterNotice::UserRequested { severity } => match severity {
                NoticeSeverity::Debug => Severity::Debug,
                NoticeSeverity::Info => Severity::Info,
                NoticeSeverity::Log => Severity::Log,
                NoticeSeverity::Notice => Severity::Notice,
                NoticeSeverity::Warning => Severity::Warning,
            },
            AdapterNotice::ClusterReplicaStatusChanged { .. } => Severity::Notice,
            AdapterNotice::CascadeDroppedObject { .. } => Severity::Notice,
            AdapterNotice::DroppedActiveDatabase { .. } => Severity::Notice,
            AdapterNotice::DroppedActiveCluster { .. } => Severity::Notice,
            AdapterNotice::QueryTimestamp { .. } => Severity::Notice,
            AdapterNotice::EqualSubscribeBounds { .. } => Severity::Notice,
            AdapterNotice::QueryTrace { .. } => Severity::Notice,
            AdapterNotice::UnimplementedIsolationLevel { .. } => Severity::Notice,
            AdapterNotice::StrongSessionSerializable => Severity::Notice,
            AdapterNotice::BadStartupSetting { .. } => Severity::Notice,
            AdapterNotice::RbacUserDisabled => Severity::Notice,
            AdapterNotice::RoleMembershipAlreadyExists { .. } => Severity::Notice,
            AdapterNotice::RoleMembershipDoesNotExists { .. } => Severity::Warning,
            AdapterNotice::AutoRunOnCatalogServerCluster => Severity::Debug,
            AdapterNotice::AlterIndexOwner { .. } => Severity::Warning,
            AdapterNotice::CannotRevoke { .. } => Severity::Warning,
            AdapterNotice::NonApplicablePrivilegeTypes { .. } => Severity::Notice,
            AdapterNotice::PlanNotice(notice) => match notice {
                PlanNotice::ObjectDoesNotExist { .. } => Severity::Notice,
                PlanNotice::ColumnAlreadyExists { .. } => Severity::Notice,
                PlanNotice::UpsertSinkKeyNotEnforced { .. } => Severity::Warning,
                PlanNotice::ReplicaDiskOptionDeprecated { .. } => Severity::Notice,
            },
            AdapterNotice::UnknownSessionDatabase(_) => Severity::Notice,
            AdapterNotice::OptimizerNotice { .. } => Severity::Notice,
            AdapterNotice::QueryPolicyWarning(_) => Severity::Notice,
            AdapterNotice::WebhookSourceCreated { .. } => Severity::Notice,
            AdapterNotice::DroppedInUseIndex { .. } => Severity::Warning,
            AdapterNotice::DroppedIndexReadByInFlightStatements(_) => Severity::Notice,
            AdapterNotice::PerReplicaLogRead { .. } => Severity::Notice,
            AdapterNotice::VarDefaultUpdated { .. } => Severity::Notice,
            AdapterNotice::StartupOnlyVarUpdated { .. } => Severity::Warning,
            AdapterNotice::Welcome(_) => Severity::Notice,
            AdapterNotice::PlanInsights(_) => Severity::Notice,
            AdapterNotice::ExecutionTime(_) => Severity::Notice,
            AdapterNotice::IntrospectionClusterUsage => Severity::Warning,
            AdapterNotice::AutoRouteIntrospectionQueriesUsage => Severity::Warning,
            AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster { .. } => Severity::Warning,
            AdapterNotice::OidcGroupSyncReservedRole { .. } => Severity::Warning,
            AdapterNotice::OidcGroupSyncError { .. } => Severity::Warning,
            AdapterNotice::NoLoginNotEnforced { .. } => Severity::Warning,
        }
    }

    /// Reports additional details about the notice, if any are available.
    pub fn detail(&self) -> Option<String> {
        match self {
            AdapterNotice::PlanNotice(notice) => notice.detail(),
            AdapterNotice::ExecutionTime(time) => Some(
                serde_json::json!({
                    "kind": time.kind.name(),
                    "duration_us": u64::try_from(time.elapsed.as_micros()).unwrap_or(u64::MAX),
                })
                .to_string(),
            ),
            AdapterNotice::DroppedInUseIndex(..) => Some(
                "The index no longer appears in the catalog, but it is still maintained, using \
                 memory and CPU, until those objects are dropped or recreated, or replanned at \
                 the next restart. The drop was allowed because enable_drop_in_use_index is set."
                    .into(),
            ),
            AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster { .. } => Some(
                "Adding replicas to the cluster does not make these sources more fault tolerant \
                 and does not increase their ingestion throughput."
                    .into(),
            ),
            AdapterNotice::QueryTimestamp { explanation } => Some(format!("\n{explanation}")),
            AdapterNotice::QueryPolicyWarning(violation) => Some(format!(
                "{} Policy mode is 'warn', so this rule does not reject the query.",
                violation.detail(),
            )),
            AdapterNotice::CascadeDroppedObject { objects } => Some(
                objects
                    .iter()
                    .map(|obj_info| format!("drop cascades to {}", obj_info))
                    .join("\n"),
            ),
            _ => None,
        }
    }

    /// Reports a hint for the user about how the notice could be addressed.
    pub fn hint(&self) -> Option<String> {
        match self {
            AdapterNotice::DatabaseDoesNotExist { name: _ } => Some("Create the database with CREATE DATABASE or pick an extant database with SET DATABASE = name. List available databases with SHOW DATABASES.".into()),
            AdapterNotice::ClusterDoesNotExist { name: _ } => Some("Create the cluster with CREATE CLUSTER or pick an extant cluster with SET CLUSTER = name. List available clusters with SHOW CLUSTERS.".into()),
            AdapterNotice::DefaultClusterDoesNotExist {
                name: _,
                kind: _,
                suggested_action,
            } => Some(suggested_action.clone()),
            AdapterNotice::NoResolvableSearchPathSchema { search_path: _ } => Some("Create a schema with CREATE SCHEMA or pick an extant schema with SET SCHEMA = name. List available schemas with SHOW SCHEMAS.".into()),
            AdapterNotice::DroppedActiveDatabase { name: _ } => Some("Choose a new active database by executing SET DATABASE = <name>.".into()),
            AdapterNotice::DroppedActiveCluster { name: _ } => Some("Choose a new active cluster by executing SET CLUSTER = <name>.".into()),
            AdapterNotice::ClusterReplicaStatusChanged { status, .. } => {
                match status {
                    ServiceStatus::Offline(None)
                    | ServiceStatus::Offline(Some(OfflineReason::Initializing)) => Some("The cluster replica may be restarting or going offline.".into()),
                    ServiceStatus::Offline(Some(OfflineReason::OomKilled)) => Some("The cluster replica may have run out of memory and been killed.".into()),
                    ServiceStatus::Online => None,
                }
            },
            AdapterNotice::RbacUserDisabled => Some("To enable RBAC globally run `ALTER SYSTEM SET enable_rbac_checks TO TRUE` as a superuser. TO enable RBAC for just this session run `SET enable_session_rbac_checks TO TRUE`.".into()),
            AdapterNotice::AlterIndexOwner {name: _} => Some("Change the ownership of the index's relation, instead.".into()),
            AdapterNotice::UnknownSessionDatabase(_) => Some(
                "Create the database with CREATE DATABASE \
                 or pick an extant database with SET DATABASE = name. \
                 List available databases with SHOW DATABASES."
                    .into(),
            ),
            AdapterNotice::OptimizerNotice { notice: _, hint } => Some(hint.clone()),
            AdapterNotice::DroppedInUseIndex(..) => Some("Drop and recreate those objects to free the index's resources.".into()),
            AdapterNotice::QueryPolicyWarning(violation) => Some(violation.hint().into()),
            AdapterNotice::IntrospectionClusterUsage => Some("Use the new name instead.".into()),
            AdapterNotice::AutoRouteIntrospectionQueriesUsage => Some("Use the new name instead.".into()),
            AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster { .. } => Some(
                "To achieve fault tolerance for other objects in the cluster, consider moving \
                 these sources to a separate cluster with a single replica."
                    .into(),
            ),
            AdapterNotice::NoLoginNotEnforced { .. } => Some(
                "In Materialize Cloud, manage users and app passwords in the Materialize Console \
                 instead. Without authentication, any client that can reach this environment can \
                 log in."
                    .into(),
            ),
            _ => None
        }
    }

    /// Reports the error code.
    pub fn code(&self) -> SqlState {
        match self {
            AdapterNotice::DatabaseAlreadyExists { .. } => SqlState::DUPLICATE_DATABASE,
            AdapterNotice::SchemaAlreadyExists { .. } => SqlState::DUPLICATE_SCHEMA,
            AdapterNotice::TableAlreadyExists { .. } => SqlState::DUPLICATE_TABLE,
            AdapterNotice::ObjectAlreadyExists { .. } => SqlState::DUPLICATE_OBJECT,
            AdapterNotice::DatabaseDoesNotExist { .. } => SqlState::from_code("MZ006"),
            AdapterNotice::ClusterDoesNotExist { .. } => SqlState::from_code("MZ007"),
            AdapterNotice::NoResolvableSearchPathSchema { .. } => SqlState::from_code("MZ008"),
            AdapterNotice::ExistingTransactionInProgress => SqlState::ACTIVE_SQL_TRANSACTION,
            AdapterNotice::ExplicitTransactionControlInImplicitTransaction => {
                SqlState::NO_ACTIVE_SQL_TRANSACTION
            }
            AdapterNotice::UserRequested { severity } => match severity {
                NoticeSeverity::Warning => SqlState::WARNING,
                _ => SqlState::SUCCESSFUL_COMPLETION,
            },
            AdapterNotice::ClusterReplicaStatusChanged { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::CascadeDroppedObject { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::DroppedActiveDatabase { .. } => SqlState::from_code("MZ002"),
            AdapterNotice::DroppedActiveCluster { .. } => SqlState::from_code("MZ003"),
            AdapterNotice::QueryTimestamp { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::EqualSubscribeBounds { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::QueryTrace { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::UnimplementedIsolationLevel { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::StrongSessionSerializable => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::BadStartupSetting { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::RbacUserDisabled => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::RoleMembershipAlreadyExists { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::RoleMembershipDoesNotExists { .. } => SqlState::WARNING,
            AdapterNotice::AutoRunOnCatalogServerCluster => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::AlterIndexOwner { .. } => SqlState::WARNING,
            AdapterNotice::CannotRevoke { .. } => SqlState::WARNING_PRIVILEGE_NOT_REVOKED,
            AdapterNotice::NonApplicablePrivilegeTypes { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::PlanNotice(plan) => match plan {
                PlanNotice::ObjectDoesNotExist { .. } => SqlState::UNDEFINED_OBJECT,
                PlanNotice::ColumnAlreadyExists { .. } => SqlState::DUPLICATE_COLUMN,
                PlanNotice::UpsertSinkKeyNotEnforced { .. } => SqlState::WARNING,
                PlanNotice::ReplicaDiskOptionDeprecated { .. } => {
                    SqlState::WARNING_DEPRECATED_FEATURE
                }
            },
            AdapterNotice::UnknownSessionDatabase(_) => SqlState::from_code("MZ004"),
            AdapterNotice::DefaultClusterDoesNotExist { .. } => SqlState::from_code("MZ005"),
            AdapterNotice::OptimizerNotice { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::DroppedInUseIndex { .. } => SqlState::WARNING,
            AdapterNotice::DroppedIndexReadByInFlightStatements(_) => {
                SqlState::SUCCESSFUL_COMPLETION
            }
            AdapterNotice::QueryPolicyWarning(_) => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::WebhookSourceCreated { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::PerReplicaLogRead { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::VarDefaultUpdated { .. } => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::StartupOnlyVarUpdated { .. } => SqlState::WARNING,
            AdapterNotice::Welcome(_) => SqlState::SUCCESSFUL_COMPLETION,
            AdapterNotice::PlanInsights(_) => SqlState::from_code("MZ001"),
            AdapterNotice::ExecutionTime(_) => SqlState::from_code("MZ012"),
            AdapterNotice::IntrospectionClusterUsage => SqlState::WARNING,
            AdapterNotice::AutoRouteIntrospectionQueriesUsage => SqlState::WARNING,
            AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster { .. } => SqlState::WARNING,
            AdapterNotice::OidcGroupSyncReservedRole { .. } => SqlState::WARNING,
            AdapterNotice::OidcGroupSyncError { .. } => SqlState::WARNING,
            AdapterNotice::NoLoginNotEnforced { .. } => SqlState::WARNING,
        }
    }
}

impl fmt::Display for AdapterNotice {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AdapterNotice::QueryPolicyWarning(violation) => write!(
                f,
                "query would be rejected under query policy {} (rule {}): {}",
                violation.policy.quoted(),
                violation.rule.quoted(),
                violation.reason(),
            ),
            AdapterNotice::DatabaseAlreadyExists { name } => {
                write!(f, "database {} already exists, skipping", name.quoted())
            }
            AdapterNotice::SchemaAlreadyExists { name } => {
                write!(f, "schema {} already exists, skipping", name.quoted())
            }
            AdapterNotice::TableAlreadyExists { name } => {
                write!(f, "table {} already exists, skipping", name.quoted())
            }
            AdapterNotice::ObjectAlreadyExists { name, ty } => {
                write!(f, "{} {} already exists, skipping", ty, name.quoted())
            }
            AdapterNotice::DatabaseDoesNotExist { name } => {
                write!(f, "database {} does not exist", name.quoted())
            }
            AdapterNotice::CascadeDroppedObject { objects } => {
                write!(f, "drop cascades to {} other objects", objects.len())
            }
            AdapterNotice::ClusterDoesNotExist { name } => {
                write!(f, "cluster {} does not exist", name.quoted())
            }
            AdapterNotice::DefaultClusterDoesNotExist { kind, name, .. } => {
                write!(f, "{kind} default cluster {} does not exist", name.quoted())
            }
            AdapterNotice::NoResolvableSearchPathSchema { search_path } => {
                write!(
                    f,
                    "no schema on the search path exists: {}",
                    search_path.join(", ")
                )
            }
            AdapterNotice::ExistingTransactionInProgress => {
                write!(f, "there is already a transaction in progress")
            }
            AdapterNotice::ExplicitTransactionControlInImplicitTransaction => {
                write!(f, "there is no transaction in progress")
            }
            AdapterNotice::UserRequested { severity } => {
                write!(f, "raised a test {}", severity.to_string().to_lowercase())
            }
            AdapterNotice::ClusterReplicaStatusChanged {
                cluster,
                replica,
                status,
                time,
            } => {
                let mut time_buf = String::new();
                strconv::format_timestamptz(&mut time_buf, time);
                write!(
                    f,
                    "cluster replica {}.{} changed status to {} at {}",
                    cluster,
                    replica,
                    status.as_kebab_case_str().quoted(),
                    time_buf,
                )?;
                Ok(())
            }
            AdapterNotice::DroppedActiveDatabase { name } => {
                write!(f, "active database {} has been dropped", name.quoted())
            }
            AdapterNotice::DroppedActiveCluster { name } => {
                write!(f, "active cluster {} has been dropped", name.quoted())
            }
            AdapterNotice::QueryTimestamp { .. } => write!(f, "EXPLAIN TIMESTAMP for query"),
            AdapterNotice::EqualSubscribeBounds { bound } => {
                write!(
                    f,
                    "subscribe as of {bound} (inclusive) up to the same bound {bound} (exclusive) is guaranteed to be empty"
                )
            }
            AdapterNotice::QueryTrace { trace_id } => {
                write!(f, "trace id: {}", trace_id)
            }
            AdapterNotice::UnimplementedIsolationLevel { isolation_level } => {
                write!(
                    f,
                    "transaction isolation level {isolation_level} is unimplemented, the session will be upgraded to {}",
                    IsolationLevel::Serializable
                )
            }
            AdapterNotice::StrongSessionSerializable => {
                write!(
                    f,
                    "The Strong Session Serializable isolation level may exhibit consistency violations when reading from catalog objects",
                )
            }
            AdapterNotice::BadStartupSetting { name, reason } => {
                write!(f, "startup setting {name} not set: {reason}")
            }
            AdapterNotice::RbacUserDisabled => {
                write!(
                    f,
                    "RBAC is disabled so no role attributes or object ownership will be considered \
                    when executing statements"
                )
            }
            AdapterNotice::RoleMembershipAlreadyExists {
                role_name,
                member_name,
            } => write!(
                f,
                "role \"{member_name}\" is already a member of role \"{role_name}\""
            ),
            AdapterNotice::RoleMembershipDoesNotExists {
                role_name,
                member_name,
            } => write!(
                f,
                "role \"{member_name}\" is not a member of role \"{role_name}\""
            ),
            AdapterNotice::AutoRunOnCatalogServerCluster => write!(
                f,
                "query was automatically run on the \"mz_catalog_server\" cluster"
            ),
            AdapterNotice::AlterIndexOwner { name } => {
                write!(f, "cannot change owner of {}", name.quoted())
            }
            AdapterNotice::CannotRevoke { object_description } => {
                write!(f, "no privileges could be revoked for {object_description}")
            }
            AdapterNotice::NonApplicablePrivilegeTypes {
                non_applicable_privileges,
                object_description,
            } => {
                write!(
                    f,
                    "non-applicable privilege types {} for {}",
                    non_applicable_privileges.to_error_string(),
                    object_description,
                )
            }
            AdapterNotice::PlanNotice(plan) => plan.fmt(f),
            AdapterNotice::UnknownSessionDatabase(name) => {
                write!(f, "session database {} does not exist", name.quoted())
            }
            AdapterNotice::OptimizerNotice { notice, hint: _ } => notice.fmt(f),
            AdapterNotice::WebhookSourceCreated { url } => {
                write!(f, "URL to POST data is '{url}'")
            }
            AdapterNotice::DroppedInUseIndex(DroppedInUseIndex {
                index_name,
                dependant_objects,
            }) => {
                write!(
                    f,
                    "index {} was dropped, but these objects still read from it: {}",
                    index_name.quoted(),
                    separated(", ", dependant_objects)
                )
            }
            AdapterNotice::DroppedIndexReadByInFlightStatements(readers) => {
                write!(
                    f,
                    "index {} is still read by transient dataflows for {}. Those dataflows end when their statements finish, and the index is maintained until then.",
                    readers.index_name.quoted(),
                    readers.describe_statements()
                )
            }
            AdapterNotice::PerReplicaLogRead { log_names } => {
                write!(
                    f,
                    "Queried introspection relations: {}. Unlike other objects in Materialize, results from querying these objects depend on the current values of the `cluster` and `cluster_replica` session variables.",
                    log_names.join(", ")
                )
            }
            AdapterNotice::VarDefaultUpdated { role, var_name } => {
                let vars = match var_name {
                    Some(name) => format!("variable {} was", name.quoted()),
                    None => "variables were".to_string(),
                };
                let target = match role {
                    Some(role_name) => role_name.quoted().to_string(),
                    None => "the system".to_string(),
                };
                write!(
                    f,
                    "{vars} updated for {target}, this will have no effect on the current session"
                )
            }
            AdapterNotice::StartupOnlyVarUpdated { var_name } => write!(
                f,
                "changes to {} only take effect when environmentd restarts",
                var_name.quoted()
            ),
            AdapterNotice::Welcome(message) => message.fmt(f),
            AdapterNotice::PlanInsights(message) => message.fmt(f),
            AdapterNotice::ExecutionTime(time) => {
                write!(
                    f,
                    "execution time: {:.3} ms",
                    time.elapsed.as_secs_f64() * 1000.0
                )?;
                if matches!(time.kind, ExecutionTimeKind::Staged) {
                    f.write_str(" (staged)")?;
                }
                Ok(())
            }
            AdapterNotice::IntrospectionClusterUsage => write!(
                f,
                "The mz_introspection cluster has been renamed to mz_catalog_server."
            ),
            AdapterNotice::AutoRouteIntrospectionQueriesUsage => write!(
                f,
                "The auto_route_introspection_queries variable has been renamed to auto_route_catalog_queries."
            ),
            AdapterNotice::SingleReplicaSourcesOnMultiReplicaCluster { cluster, sources } => {
                // Keep the notice readable on clusters with many sources.
                const MAX_LISTED_SOURCES: usize = 3;
                write!(
                    f,
                    "cluster {} has more than one replica, but the following sources in it always \
                     run on only the first replica: {}",
                    cluster.quoted(),
                    separated(
                        ", ",
                        sources.iter().take(MAX_LISTED_SOURCES).map(|n| n.quoted())
                    ),
                )?;
                if sources.len() > MAX_LISTED_SOURCES {
                    write!(f, ", and {} more", sources.len() - MAX_LISTED_SOURCES)?;
                }
                Ok(())
            }
            AdapterNotice::OidcGroupSyncReservedRole { group } => {
                write!(
                    f,
                    "OIDC group \"{}\" maps to a reserved role name, skipping",
                    group
                )
            }
            AdapterNotice::OidcGroupSyncError { message } => {
                write!(f, "OIDC group-to-role sync failed: {}", message)
            }
            AdapterNotice::NoLoginNotEnforced { role_name } => {
                write!(
                    f,
                    "NOLOGIN is recorded for role {} but does not prevent it from logging in to this environment",
                    role_name.quoted()
                )
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct DroppedInUseIndex {
    pub index_name: String,
    pub dependant_objects: Vec<String>,
}

/// One-shot dataflows that read from a dropped index, by the kind of statement that owns them.
#[derive(Clone, Debug, Default)]
pub struct InFlightIndexReaders {
    pub index_name: String,
    pub subscribes: usize,
    pub copy_tos: usize,
    pub selects: usize,
    /// Dataflows the system installed itself, such as introspection subscribes.
    pub system: usize,
}

impl InFlightIndexReaders {
    fn describe_statements(&self) -> String {
        fn part(count: usize, what: &str) -> Option<String> {
            let plural = if count == 1 { "" } else { "s" };
            (count > 0).then(|| format!("{count} in-progress {what}{plural}"))
        }
        [
            part(self.subscribes, "SUBSCRIBE statement"),
            part(self.copy_tos, "COPY TO statement"),
            part(self.selects, "SELECT statement"),
            part(self.system, "system dataflow"),
        ]
        .into_iter()
        .flatten()
        .join(", ")
    }
}

impl From<PlanNotice> for AdapterNotice {
    fn from(notice: PlanNotice) -> AdapterNotice {
        AdapterNotice::PlanNotice(notice)
    }
}

/// Time from bound-statement execution to its first available result.
///
/// Parsing, describing, and binding are excluded, except binding within SQL `EXECUTE`.
/// Reads and writes use the same boundary. Subsequent row delivery and implicit commit
/// are excluded. Work performed within execution, including an explicit `COMMIT`, is
/// included.
#[derive(Clone, Debug)]
pub struct ExecutionTime {
    pub(crate) kind: ExecutionTimeKind,
    pub(crate) elapsed: Duration,
}

impl ExecutionTime {
    /// The time of a statement that cannot return rows.
    pub fn completed(elapsed: Duration) -> Self {
        Self {
            kind: ExecutionTimeKind::Completed,
            elapsed,
        }
    }
}

/// Where the interval of an [`ExecutionTime`] ends.
#[derive(Clone, Copy, Debug)]
pub(crate) enum ExecutionTimeKind {
    /// A statement that returns rows has its first row ready. Delivering the rows is excluded.
    FirstRow,
    /// A statement that could return rows finished without any.
    EmptyResult,
    /// A statement that cannot return rows, such as `SET`, finished executing.
    Completed,
    /// The transaction still holds work for a later commit, which the time excludes.
    Staged,
}

impl ExecutionTimeKind {
    fn name(self) -> &'static str {
        match self {
            Self::FirstRow => "first_row",
            Self::EmptyResult => "empty_result",
            Self::Completed => "completed",
            Self::Staged => "staged",
        }
    }
}
