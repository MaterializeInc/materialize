// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Admission for native warm handover, before changing durable authority.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeBounds;

use mz_catalog_protos::objects as proto;
use mz_controller_types::ClusterId;
use mz_repr::CatalogItemId;
use mz_sql_parser::ast::{RawClusterName, Statement};
use serde::Deserialize;

use super::objects::serialization::ProtoType;
use super::objects::state_update::StateUpdateKindJson;
use super::{CatalogError, DurableCatalogError};

// Admission precedes migrations. Decode only the fields this policy needs, not
// complete current-version records whose unrelated required fields can evolve.
// These fields must decode from every supported protected catalog version.
// An incompatible encoding change makes promotion across that version fail closed.
#[derive(Deserialize)]
#[serde(tag = "kind")]
enum PromotionRecord {
    Cluster {
        key: proto::ClusterKey,
        value: Cluster,
    },
    Item {
        key: proto::ItemKey,
        value: Item,
    },
}

#[derive(Deserialize)]
struct Cluster {
    name: String,
    config: ClusterConfig,
}

#[derive(Deserialize)]
struct ClusterConfig {
    variant: ClusterVariant,
}

#[derive(Deserialize)]
enum ClusterVariant {
    Unmanaged,
    Managed(serde::de::IgnoredAny),
}

#[derive(Deserialize)]
struct Item {
    definition: proto::CatalogItem,
}

/// Inputs to retirement selection, including rows that establish surviving owners.
pub(super) fn is_retirement_input(row: &StateUpdateKindJson) -> bool {
    matches!(
        row.kind(),
        "ClientIncarnation"
            | "ClientReadRequirement"
            | "ClusterReplica"
            | "ClusterReplicaDeclaration"
            | "ClusterRuntime"
            | "AdapterRuntime"
            | "ReplicaSystemConfiguration"
            | "WrittenPlan"
            | "Comment"
    )
}

/// Selects realization metadata and protection owned by the given deployments.
/// Commit these exact rows with retirement authority derived from the same
/// consolidated snapshot. Shared identities and other owners remain untouched.
pub(super) fn retired_realizations<'a>(
    snapshot: impl Iterator<Item = &'a StateUpdateKindJson> + Clone,
    generations: impl RangeBounds<u64>,
) -> Result<Vec<StateUpdateKindJson>, CatalogError> {
    let snapshot = snapshot.filter(|row| is_retirement_input(row));
    #[derive(Deserialize)]
    struct Key<K> {
        key: K,
    }
    #[derive(Deserialize)]
    struct Value<V> {
        value: V,
    }
    #[derive(Deserialize)]
    struct ClientGeneration {
        // The durable encoding omits generation zero.
        #[serde(default)]
        deployment_generation: u64,
    }
    #[derive(Deserialize)]
    struct Deployment {
        deployment_generation: u64,
    }
    #[derive(Deserialize)]
    struct Membership {
        cluster_id: proto::ClusterId,
    }
    #[derive(Deserialize)]
    struct Requirement {
        incarnation: u64,
    }
    #[derive(Deserialize)]
    struct Plan {
        replica_owner: Option<Deployment>,
    }
    #[derive(Deserialize)]
    struct Comment {
        object: proto::CommentObject,
    }

    fn decode<T: serde::de::DeserializeOwned>(
        row: &StateUpdateKindJson,
    ) -> Result<T, CatalogError> {
        row.try_to_serde().map_err(|error| {
            CatalogError::from(DurableCatalogError::NotWritable(format!(
                "cannot retire deployment realizations: {error}"
            )))
        })
    }

    let mut retired_clients = BTreeSet::new();
    let mut retired_identities = BTreeSet::new();
    let mut surviving_replicas = BTreeSet::new();
    let mut rows = Vec::new();
    for row in snapshot.clone() {
        let retire = match row.kind() {
            "ClientIncarnation" => {
                let key = decode::<Key<proto::ClientIncarnationKey>>(row)?.key;
                let value = decode::<Value<ClientGeneration>>(row)?.value;
                if generations.contains(&value.deployment_generation) {
                    retired_clients.insert(key.id);
                    true
                } else {
                    false
                }
            }
            "ClusterReplica" => {
                let key = decode::<Key<proto::ClusterReplicaKey>>(row)?.key;
                let value = decode::<Value<Membership>>(row)?.value;
                if generations.contains(&key.deployment_generation) {
                    retired_identities.insert(proto::ClusterReplicaId {
                        cluster_id: value.cluster_id,
                        replica_id: key.id,
                    });
                    true
                } else {
                    surviving_replicas.insert(key.id);
                    false
                }
            }
            "ClusterReplicaDeclaration" => {
                let key = decode::<Key<proto::ClusterReplicaDeclarationKey>>(row)?.key;
                surviving_replicas.insert(key.id);
                false
            }
            "ClusterRuntime" | "AdapterRuntime" => {
                generations.contains(&decode::<Key<Deployment>>(row)?.key.deployment_generation)
            }
            _ => false,
        };
        if retire {
            rows.push(row.clone());
        }
    }
    for row in snapshot {
        let retire = match row.kind() {
            "ClientReadRequirement" => {
                retired_clients.contains(&decode::<Key<Requirement>>(row)?.key.incarnation)
            }
            "ReplicaSystemConfiguration" => {
                generations.contains(&decode::<Key<Deployment>>(row)?.key.deployment_generation)
            }
            "WrittenPlan" => decode::<Value<Plan>>(row)?
                .value
                .replica_owner
                .is_some_and(|owner| generations.contains(&owner.deployment_generation)),
            "Comment" => match decode::<Key<Comment>>(row)?.key.object {
                proto::CommentObject::ClusterReplica(id) => {
                    retired_identities.contains(&id) && !surviving_replicas.contains(&id.replica_id)
                }
                _ => false,
            },
            _ => false,
        };
        if retire {
            rows.push(row.clone());
        }
    }
    Ok(rows)
}

/// Validates a consolidated catalog snapshot. Explicit unmanaged replica
/// declarations remain valid targets, but managed pins cannot cross warm handover.
pub(super) fn validate_native_promotion<'a>(
    snapshot: impl IntoIterator<Item = &'a StateUpdateKindJson>,
) -> Result<(), CatalogError> {
    let mut clusters = BTreeMap::<ClusterId, Cluster>::new();
    let mut items = Vec::<(CatalogItemId, String)>::new();
    for update in snapshot {
        if !matches!(update.kind(), "Cluster" | "Item") {
            continue;
        }
        match update.try_to_serde::<PromotionRecord>().map_err(|error| {
            DurableCatalogError::NotWritable(format!("cannot validate warm handover: {error}"))
        })? {
            PromotionRecord::Cluster { key, value } => {
                clusters.insert(key.id.into_rust()?, value);
            }
            PromotionRecord::Item { key, value } => {
                let proto::CatalogItem::V1(definition) = value.definition;
                items.push((key.gid.into_rust()?, definition.create_sql));
            }
        }
    }
    for (id, create_sql) in items {
        let statements = mz_sql_parser::parser::parse_statements(&create_sql).map_err(|e| {
            DurableCatalogError::NotWritable(
                format!("cannot validate warm handover for {id}: {e}",),
            )
        })?;
        for statement in statements {
            let Statement::CreateMaterializedView(mv) = statement.ast else {
                continue;
            };
            if mv.in_cluster_replica.is_none() {
                continue;
            }
            let cluster = match mv.in_cluster {
                Some(RawClusterName::Resolved(id)) => {
                    id.parse().ok().and_then(|id| clusters.get(&id))
                }
                Some(RawClusterName::Unresolved(_)) | None => None,
            }
            .ok_or_else(|| {
                DurableCatalogError::NotWritable(format!(
                    "cannot resolve replica-targeted materialized view {} during warm handover",
                    id
                ))
            })?;
            if matches!(cluster.config.variant, ClusterVariant::Managed(_)) {
                return Err(DurableCatalogError::NotWritable(format!(
                    "native warm handover does not support replica-targeted materialized view {} on managed cluster {}",
                    id, cluster.name
                )).into());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn admission_uses_only_policy_fields_before_migration() {
        let cluster = |variant| {
            StateUpdateKindJson::from_serde(serde_json::json!({
                "kind": "Cluster", "key": {"id": {"User": 1}},
                "value": {"name": "c", "config": {"variant": variant}}
            }))
        };
        let item = StateUpdateKindJson::from_serde(serde_json::json!({
            "kind": "Item", "key": {"gid": {"User": 1}},
            "value": {"definition": {"V1": {"create_sql":
                "CREATE MATERIALIZED VIEW materialize.public.mv IN CLUSTER [u1] REPLICA r1 AS SELECT 1"
            }}}
        }));
        // Full current Cluster/Item records have additional required fields.
        // Admission must not make their migration a prerequisite for fencing.
        let unmanaged = cluster(serde_json::json!("Unmanaged"));
        assert!(validate_native_promotion([&unmanaged, &item]).is_ok());
        let managed = cluster(serde_json::json!({"Managed": {}}));
        let error = validate_native_promotion([&managed, &item])
            .expect_err("managed replica pins must reject warm handover");
        assert!(
            error
                .to_string()
                .contains("replica-targeted materialized view")
        );
    }
}
