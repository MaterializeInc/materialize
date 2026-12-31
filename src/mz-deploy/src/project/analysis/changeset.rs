// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Change detection for incremental deployment.
//!
//! This module implements a Dirty Propagation Algorithm to determine
//! which database objects, schemas, and clusters need redeployment after changes.
//!
//! ## Algorithm Overview
//!
//! The algorithm computes three result sets via fixed-point iteration:
//! - `DirtyStmt(object)` - All objects that must be reprocessed
//! - `DirtyCluster(cluster)` - All clusters that must be refreshed
//! - `DirtySchema(database, schema)` - All schemas containing dirty objects
//!
//! ## Seeds
//!
//! The fixed-point starts from two caller-supplied inputs:
//! - `ChangedStmt(O)` — objects whose hashes differ between the old and new
//!   snapshots.
//! - `ForcedSchema(Db, Sch)` — schemas the caller marks dirty unconditionally
//!   (`stage --redeploy-schema`), redeployed even when nothing in them changed.
//!
//! ## Propagation Rules
//!
//! ### Rule Category 1 — Statement Dirtiness
//! ```datalog
//! DirtyStmt(O) :- ChangedStmt(O)                             # Changed objects are dirty
//! DirtyStmt(O) :- StmtUsesCluster(O, C), DirtyCluster(C)     # Objects on dirty statement clusters are dirty
//! DirtyStmt(O) :- DependsOn(O, P), DirtyStmt(P), NOT IsReplacement(P)  # Downstream dependents are dirty, except through replacement MVs
//! DirtyStmt(O) :- DirtySchema(Db, Sch), ObjectInSchema(O, Db, Sch)     # Every object in a dirty schema is dirty
//! ```
//!
//! **Replacement MVs:** A replacement MV (in a stable-API schema, redeployed in
//! place) has exactly one special property — its dirtiness does not propagate
//! *downstream* to dependents in other schemas. Otherwise it behaves like any
//! other compute object: a dirty replacement MV dirties its schema, a dirty
//! stable schema redeploys all of its MVs atomically, and a dirty cluster
//! propagates normally.
//!
//! **Key Insight:** Index clusters do NOT cause objects to be marked dirty. Indexes are physical
//! optimizations that can be managed independently without redeploying the object's statement.
//! If object A's index uses a dirty cluster, object A is NOT marked for redeployment.
//!
//! ### Rule Category 2 — Cluster Dirtiness
//! ```datalog
//! DirtyCluster(C) :- ChangedStmt(O), StmtUsesCluster(O, C), NOT IsSink(O), ClusterBoundary(C)   # Clusters of changed statements are dirty within the boundary
//! DirtyCluster(C) :- ChangedStmt(O), IndexUsesCluster(O, _, C), NOT IsSink(O), ClusterBoundary(C) # Clusters of changed indexes are dirty within the boundary
//! ```
//!
//! **Note:** Clusters are only marked dirty when the STATEMENT itself changes,
//! not when the object is dirty for other reasons (dependencies, schema propagation, etc.).
//! **Sinks are excluded** because they write to external systems and are created after the swap.
//! `ClusterBoundary` is the set of clusters referenced by statements or
//! indexes in the project. A cluster can become dirty only if it is both used
//! by a changed object and present in that boundary.
//!
//! ### Rule Category 3 — Schema Dirtiness
//! ```datalog
//! DirtySchema(Db, Sch) :- ForcedSchema(Db, Sch)                                    # Forced schemas are dirty up front (seed)
//! DirtySchema(Db, Sch) :- DirtyStmt(O), ObjectInSchema(O, Db, Sch), NOT IsSink(O)  # Dirty objects make their schemas dirty (excluding sinks)
//! ```
//!
//! **Key Property:** All dirty objects (except sinks) contribute to schema dirtiness, which triggers
//! schema-level atomic redeployment. Sinks are excluded because they are created after the swap
//! during apply and shouldn't cause other objects to be redeployed.

mod base_facts;
mod datalog;
mod diff;
mod logging;
mod types;

pub(crate) use types::ChangeSet;

use crate::client::DeploymentKind;
use crate::project::SchemaQualifier;
use crate::project::analysis::deployment_snapshot::DeploymentSnapshot;
use crate::project::ir::graph::Project;
use std::collections::BTreeSet;

use base_facts::extract_base_facts;
use datalog::compute_dirty_datalog;
use diff::find_changed_objects;

impl ChangeSet {
    /// Create a ChangeSet by comparing old and new deployment snapshots using Datalog.
    ///
    /// This method uses Datalog fixed-point computation to determine the transitive
    /// closure of all objects, clusters, and schemas affected by changes.
    ///
    /// # Arguments
    /// * `old_snapshot` - Previous deployment snapshot
    /// * `new_snapshot` - Current deployment snapshot
    /// * `project` - MIR project with dependency information
    /// * `forced_dirty_schemas` - Schemas to treat as dirty even when unchanged
    ///   (e.g. `stage --redeploy-schema`); pass an empty set for pure
    ///   change-driven dirtiness
    ///
    /// # Returns
    /// A ChangeSet identifying all objects requiring redeployment
    pub(crate) fn from_deployment_snapshot_comparison(
        old_snapshot: &DeploymentSnapshot,
        new_snapshot: &DeploymentSnapshot,
        project: &Project,
        forced_dirty_schemas: &BTreeSet<SchemaQualifier>,
    ) -> Self {
        // Step 1: Find changed objects by comparing hashes
        let changed_objects = find_changed_objects(old_snapshot, new_snapshot);

        // Step 2: Extract base facts from project
        let mut base_facts = extract_base_facts(project);

        // Step 3: Separate replacement objects into new vs changed
        // - New: use blue-green swap. Includes objects not in old snapshot OR objects whose
        //   old schema was not Replacement (e.g., transitioning from Objects to Replacement)
        // - Changed: use CREATE REPLACEMENT. Only for objects that existed in old snapshot
        //   AND whose old schema was already Replacement kind.
        let (swapped, in_place): (BTreeSet<_>, BTreeSet<_>) =
            base_facts.is_replacement.into_iter().partition(|obj| {
                !old_snapshot.objects.contains_key(obj)
                    || old_snapshot
                        .schemas
                        .get(&SchemaQualifier::new(
                            obj.expect_database().to_string(),
                            obj.schema().to_string(),
                        ))
                        .copied()
                        != Some(DeploymentKind::Replacement)
            });
        // Swapped objects are dropped, so their dependents must be redeployed.
        base_facts.is_replacement = in_place;

        // Step 4: Run Datalog fixed-point computation
        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_objects, &base_facts, forced_dirty_schemas);
        let new_replacement_objects = &swapped & &dirty_stmts;
        let changed_replacement_objects = &base_facts.is_replacement & &dirty_stmts;

        ChangeSet {
            changed_objects: changed_objects.into_iter().collect(),
            dirty_schemas: dirty_schemas.into_iter().collect(),
            dirty_clusters: dirty_clusters.into_iter().collect(),
            objects_to_deploy: dirty_stmts.into_iter().collect(),
            new_replacement_objects,
            changed_replacement_objects,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::DeploymentKind;
    use crate::project::SchemaQualifier;
    use crate::project::analysis::deployment_snapshot::DeploymentSnapshot;
    use crate::project::ast::Statement;
    use crate::project::ir::compiled;
    use crate::project::ir::graph::{Database, DatabaseObject, Project, Schema, SchemaType};
    use crate::project::ir::object_id::ObjectId;
    use base_facts::BaseFacts;
    use datalog::compute_dirty_datalog;
    use std::collections::{BTreeMap, BTreeSet};

    #[mz_ore::test]
    fn test_parse_object_file_path() {
        let path = "materialize/public/users.sql";
        let parts: Vec<&str> = path.split('/').collect();

        match parts.as_slice() {
            [db, schema, file] if file.ends_with(".sql") => {
                assert_eq!(*db, "materialize");
                assert_eq!(*schema, "public");
                assert_eq!(file.strip_suffix(".sql").unwrap(), "users");
            }
            _ => panic!("Path didn't match expected pattern"),
        }
    }

    #[mz_ore::test]
    fn test_parse_schema_mod_file_path() {
        let path = "materialize/public.sql";
        let parts: Vec<&str> = path.split('/').collect();

        match parts.as_slice() {
            [db, schema_file] if schema_file.ends_with(".sql") => {
                assert_eq!(*db, "materialize");
                assert_eq!(schema_file.strip_suffix(".sql").unwrap(), "public");
            }
            _ => panic!("Path didn't match expected pattern"),
        }
    }

    #[mz_ore::test]
    fn test_parse_database_mod_file_path() {
        let path = "materialize.sql";
        let parts: Vec<&str> = path.split('/').collect();

        match parts.as_slice() {
            [db_file] if db_file.ends_with(".sql") => {
                assert_eq!(db_file.strip_suffix(".sql").unwrap(), "materialize");
            }
            _ => panic!("Path didn't match expected pattern"),
        }
    }

    #[mz_ore::test]
    fn test_schema_propagation_all_objects_in_dirty_schema_are_dirty() {
        // Test that when one object in a schema becomes dirty,
        // ALL objects in that schema become dirty (schema-level atomicity)

        // Create base facts for a schema with 3 objects
        let obj1 = ObjectId::new("db".to_string(), "schema".to_string(), "table1".to_string());
        let obj2 = ObjectId::new("db".to_string(), "schema".to_string(), "table2".to_string());
        let obj3 = ObjectId::new("db".to_string(), "schema".to_string(), "view1".to_string());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (obj1.clone(), "db".to_string(), "schema".to_string()),
                (obj2.clone(), "db".to_string(), "schema".to_string()),
                (obj3.clone(), "db".to_string(), "schema".to_string()),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        // Only obj1 is changed
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(obj1.clone());

        // Run Datalog computation
        let (dirty_stmts, _dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // Verify schema is dirty
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "schema".to_string()
            )),
            "Schema should be marked dirty"
        );

        // CRITICAL: All objects in the dirty schema should be dirty
        assert!(
            dirty_stmts.contains(&obj1),
            "obj1 (changed) should be dirty"
        );
        assert!(
            dirty_stmts.contains(&obj2),
            "obj2 (same schema as changed obj1) should be dirty"
        );
        assert!(
            dirty_stmts.contains(&obj3),
            "obj3 (same schema as changed obj1) should be dirty"
        );
    }

    #[mz_ore::test]
    fn test_forced_dirty_schema_redeploys_schema_and_dependents() {
        // Nothing changed, but schema "a" is forced dirty. Every object in "a"
        // and its downstream dependents (even in other schemas) must be dirty,
        // while an unrelated schema stays clean.
        let a1 = ObjectId::new("db".to_string(), "a".to_string(), "a1".to_string());
        let a2 = ObjectId::new("db".to_string(), "a".to_string(), "a2".to_string());
        let b1 = ObjectId::new("db".to_string(), "b".to_string(), "b1".to_string());
        let c1 = ObjectId::new("db".to_string(), "c".to_string(), "c1".to_string());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (a1.clone(), "db".to_string(), "a".to_string()),
                (a2.clone(), "db".to_string(), "a".to_string()),
                (b1.clone(), "db".to_string(), "b".to_string()),
                (c1.clone(), "db".to_string(), "c".to_string()),
            ],
            // b1 depends on a1 (child, parent).
            depends_on: vec![(b1.clone(), a1.clone())],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        // Nothing changed; force schema "a" dirty.
        let changed_stmts = BTreeSet::new();
        let mut forced = BTreeSet::new();
        forced.insert(SchemaQualifier::new("db".to_string(), "a".to_string()));

        let (dirty_stmts, _clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &forced);

        assert!(
            dirty_stmts.contains(&a1),
            "a1 in forced schema should be dirty"
        );
        assert!(
            dirty_stmts.contains(&a2),
            "a2 in forced schema should be dirty"
        );
        assert!(
            dirty_stmts.contains(&b1),
            "b1 (depends on a1) should be dirty"
        );
        assert!(
            !dirty_stmts.contains(&c1),
            "c1 (unrelated schema) should not be dirty"
        );

        assert!(dirty_schemas.contains(&SchemaQualifier::new("db".to_string(), "a".to_string())));
        assert!(dirty_schemas.contains(&SchemaQualifier::new("db".to_string(), "b".to_string())));
        assert!(!dirty_schemas.contains(&SchemaQualifier::new("db".to_string(), "c".to_string())));
    }

    #[mz_ore::test]
    fn test_forced_dirty_schema_includes_replacement_objects() {
        // Normal schema atomicity skips replacement MVs, but a schema the caller
        // explicitly forces must redeploy them too.
        let mv = ObjectId::new("db".to_string(), "core".to_string(), "summary".to_string());

        let base_facts = BaseFacts {
            object_in_schema: vec![(mv.clone(), "db".to_string(), "core".to_string())],
            depends_on: vec![],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::from([mv.clone()]),
        };

        // Not forced: the unchanged replacement MV stays clean.
        let (unforced, _, _) =
            compute_dirty_datalog(&BTreeSet::new(), &base_facts, &BTreeSet::new());
        assert!(
            !unforced.contains(&mv),
            "replacement MV should not be dirty without a change or force"
        );

        // Forced: the replacement MV is redeployed.
        let mut forced = BTreeSet::new();
        forced.insert(SchemaQualifier::new("db".to_string(), "core".to_string()));
        let (forced_dirty, _, _) = compute_dirty_datalog(&BTreeSet::new(), &base_facts, &forced);
        assert!(
            forced_dirty.contains(&mv),
            "forcing the schema should redeploy its replacement MV"
        );
    }

    #[mz_ore::test]
    fn test_index_cluster_does_not_dirty_parent_object_cluster() {
        // Critical test: If an index uses a dirty cluster, the index should be redeployed,
        // but the parent object and its cluster should NOT be marked dirty.
        //
        // Scenario:
        // - winning_bids MV on "staging" cluster
        // - Index on winning_bids using "quickstart" cluster
        // - some_other_obj on "quickstart" cluster changes
        //
        // Expected:
        // - quickstart cluster becomes dirty
        // - Index needs redeployment
        // - winning_bids needs redeployment (to deploy its index)
        // - BUT staging cluster should NOT be dirty

        let mv = ObjectId::new(
            "db".to_string(),
            "schema".to_string(),
            "winning_bids".to_string(),
        );
        let other = ObjectId::new(
            "db".to_string(),
            "schema".to_string(),
            "other_obj".to_string(),
        );

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (mv.clone(), "db".to_string(), "schema".to_string()),
                (other.clone(), "db".to_string(), "schema".to_string()),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![
                (mv.clone(), "staging".into()),
                (other.clone(), "quickstart".into()),
            ],
            index_uses_cluster: vec![(mv.clone(), "idx_item".to_string(), "quickstart".into())],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        // Only other_obj is changed
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(other.clone());

        // Run Datalog computation
        let (dirty_stmts, dirty_clusters, _dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // Verify quickstart cluster is dirty
        assert!(
            dirty_clusters.iter().any(|c| c.name == "quickstart"),
            "quickstart cluster should be dirty because other_obj changed"
        );

        // Verify winning_bids needs redeployment (because its index uses dirty cluster)
        assert!(
            dirty_stmts.contains(&mv),
            "winning_bids should be redeployed (its index uses dirty quickstart cluster)"
        );

        // CRITICAL: staging cluster should NOT be dirty
        // The MV's statement uses staging, but the MV is only dirty because of its index,
        // not because its statement changed. Therefore staging should not be marked dirty.
        assert!(
            !dirty_clusters.iter().any(|c| c.name == "staging"),
            "staging cluster should NOT be dirty - winning_bids is only dirty due to its index, not its statement"
        );
    }

    #[mz_ore::test]
    fn test_index_cluster_does_not_dirty_schema() {
        // Scenario:
        // - table1 and table2 in the same schema
        // - table1 has index on cluster "index_cluster"
        // - some_other_obj uses "index_cluster" and changes
        //
        // Expected (NEW BEHAVIOR):
        // - index_cluster becomes dirty
        // - table1 should NOT be dirty (indexes don't cause redeployment)
        // - schema should NOT be dirty
        // - table2 should NOT be dirty

        let table1 = ObjectId::new("db".to_string(), "schema".to_string(), "table1".to_string());
        let table2 = ObjectId::new("db".to_string(), "schema".to_string(), "table2".to_string());
        let other = ObjectId::new(
            "db".to_string(),
            "other_schema".to_string(),
            "other_obj".to_string(),
        );

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (table1.clone(), "db".to_string(), "schema".to_string()),
                (table2.clone(), "db".to_string(), "schema".to_string()),
                (other.clone(), "db".to_string(), "other_schema".to_string()),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![(other.clone(), "index_cluster".into())],
            index_uses_cluster: vec![(table1.clone(), "idx1".to_string(), "index_cluster".into())],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(other.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // index_cluster should be dirty
        assert!(dirty_clusters.iter().any(|c| c.name == "index_cluster"));

        // table1 should NOT be dirty (indexes don't cause object redeployment)
        assert!(
            !dirty_stmts.contains(&table1),
            "table1 should NOT be dirty - indexes don't cause redeployment"
        );

        // Schema should NOT be dirty
        assert!(
            !dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "schema".to_string()
            )),
            "schema should NOT be dirty"
        );

        // And table2 should NOT be dirty
        assert!(!dirty_stmts.contains(&table2), "table2 should NOT be dirty");
    }

    #[mz_ore::test]
    fn test_schema_propagation_does_not_dirty_index_clusters() {
        // Scenario from real deployment:
        // - flip_activities and flippers in materialize.public schema
        // - flip_activities has index on "quickstart" cluster
        // - winning_bids in materialize.internal schema has index on "quickstart"
        // - When flippers changes:
        //   - materialize.public schema becomes dirty
        //   - flip_activities becomes dirty (schema propagation)
        //   - BUT quickstart cluster should NOT become dirty
        //   - winning_bids should NOT be redeployed

        let flippers = ObjectId::new(
            "materialize".to_string(),
            "public".to_string(),
            "flippers".to_string(),
        );
        let flip_activities = ObjectId::new(
            "materialize".to_string(),
            "public".to_string(),
            "flip_activities".to_string(),
        );
        let winning_bids = ObjectId::new(
            "materialize".to_string(),
            "internal".to_string(),
            "winning_bids".to_string(),
        );

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (
                    flippers.clone(),
                    "materialize".to_string(),
                    "public".to_string(),
                ),
                (
                    flip_activities.clone(),
                    "materialize".to_string(),
                    "public".to_string(),
                ),
                (
                    winning_bids.clone(),
                    "materialize".to_string(),
                    "internal".to_string(),
                ),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![
                (
                    flip_activities.clone(),
                    "idx_flipper".to_string(),
                    "quickstart".into(),
                ),
                (
                    winning_bids.clone(),
                    "idx_item".to_string(),
                    "quickstart".into(),
                ),
            ],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(flippers.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // materialize.public schema should be dirty
        assert!(dirty_schemas.contains(&SchemaQualifier::new(
            "materialize".to_string(),
            "public".to_string()
        )));

        // flip_activities should be dirty due to schema propagation
        assert!(
            dirty_stmts.contains(&flip_activities),
            "flip_activities should be dirty due to schema propagation"
        );

        // CRITICAL: quickstart cluster should NOT be dirty
        // flip_activities is dirty due to schema propagation, not because its statement changed
        assert!(
            !dirty_clusters.iter().any(|c| c.name == "quickstart"),
            "quickstart cluster should NOT be dirty - flip_activities is dirty due to schema propagation, not statement change"
        );

        // winning_bids should NOT be dirty
        assert!(
            !dirty_stmts.contains(&winning_bids),
            "winning_bids should NOT be dirty - quickstart cluster is not dirty"
        );
    }

    #[mz_ore::test]
    fn test_dependency_propagation_with_index_cluster_conflict() {
        // Real-world bug scenario:
        // - winning_bids changes (has index on quickstart)
        // - flip_activities depends on winning_bids (also has index on quickstart)
        // - flippers depends on flip_activities

        let winning_bids = ObjectId::new(
            "materialize".to_string(),
            "internal".to_string(),
            "winning_bids".to_string(),
        );
        let flip_activities = ObjectId::new(
            "materialize".to_string(),
            "public".to_string(),
            "flip_activities".to_string(),
        );
        let flippers = ObjectId::new(
            "materialize".to_string(),
            "public".to_string(),
            "flippers".to_string(),
        );

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (
                    winning_bids.clone(),
                    "materialize".to_string(),
                    "internal".to_string(),
                ),
                (
                    flip_activities.clone(),
                    "materialize".to_string(),
                    "public".to_string(),
                ),
                (
                    flippers.clone(),
                    "materialize".to_string(),
                    "public".to_string(),
                ),
            ],
            depends_on: vec![
                (flip_activities.clone(), winning_bids.clone()), // flip_activities depends on winning_bids
                (flippers.clone(), flip_activities.clone()), // flippers depends on flip_activities
            ],
            stmt_uses_cluster: vec![(winning_bids.clone(), "staging".into())],
            index_uses_cluster: vec![
                (
                    winning_bids.clone(),
                    "idx_item".to_string(),
                    "quickstart".into(),
                ),
                (
                    flip_activities.clone(),
                    "idx_flipper".to_string(),
                    "quickstart".into(),
                ),
            ],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(winning_bids.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // winning_bids should be dirty (changed)
        assert!(
            dirty_stmts.contains(&winning_bids),
            "winning_bids should be dirty"
        );

        // materialize.internal schema should be dirty
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "materialize".to_string(),
                "internal".to_string()
            )),
            "materialize.internal schema should be dirty"
        );

        // quickstart cluster should be dirty (winning_bids has index on it)
        assert!(
            dirty_clusters.iter().any(|c| c.name == "quickstart"),
            "quickstart cluster should be dirty"
        );

        // flip_activities should be dirty (depends on winning_bids)
        assert!(
            dirty_stmts.contains(&flip_activities),
            "flip_activities should be dirty - depends on winning_bids"
        );

        // CRITICAL: materialize.public schema should be dirty
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "materialize".to_string(),
                "public".to_string()
            )),
            "materialize.public schema should be dirty - flip_activities depends on winning_bids"
        );

        // flippers should be dirty (materialize.public schema is dirty)
        assert!(
            dirty_stmts.contains(&flippers),
            "flippers should be dirty - its schema (materialize.public) is dirty"
        );
    }

    #[mz_ore::test]
    fn test_index_cluster_does_not_cause_unnecessary_redeployment() {
        // Real-world scenario from auction_house project

        let foo_b = ObjectId::new(
            "materialize".to_string(),
            "foo".to_string(),
            "b".to_string(),
        );
        let winning_bids = ObjectId::new(
            "materialize".to_string(),
            "internal".to_string(),
            "winning_bids".to_string(),
        );
        let flip_activities = ObjectId::new(
            "materialize".to_string(),
            "public".to_string(),
            "flip_activities".to_string(),
        );

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (foo_b.clone(), "materialize".to_string(), "foo".to_string()),
                (
                    winning_bids.clone(),
                    "materialize".to_string(),
                    "internal".to_string(),
                ),
                (
                    flip_activities.clone(),
                    "materialize".to_string(),
                    "public".to_string(),
                ),
            ],
            depends_on: vec![(flip_activities.clone(), winning_bids.clone())],
            // foo.b has default index in quickstart
            // winning_bids has MV in staging, index in quickstart
            stmt_uses_cluster: vec![(winning_bids.clone(), "staging".into())],
            index_uses_cluster: vec![
                (
                    foo_b.clone(),
                    "default_idx".to_string(),
                    "quickstart".into(),
                ),
                (
                    winning_bids.clone(),
                    "idx1".to_string(),
                    "quickstart".into(),
                ),
            ],
            is_sink: BTreeSet::new(),
            is_replacement: BTreeSet::new(),
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(foo_b.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // Only foo.b should be dirty
        assert!(dirty_stmts.contains(&foo_b), "foo.b should be dirty");
        assert_eq!(
            dirty_stmts.len(),
            1,
            "only foo.b should be dirty, got: {:?}",
            dirty_stmts
        );

        // materialize.foo schema should be dirty
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "materialize".to_string(),
                "foo".to_string()
            )),
            "materialize.foo schema should be dirty"
        );

        // quickstart cluster should be dirty (foo.b has index on it)
        assert!(
            dirty_clusters.iter().any(|c| c.name == "quickstart"),
            "quickstart cluster should be dirty"
        );

        // staging cluster should NOT be dirty (no changed objects use it)
        assert!(
            !dirty_clusters.iter().any(|c| c.name == "staging"),
            "staging cluster should NOT be dirty"
        );

        // materialize.internal schema should NOT be dirty
        assert!(
            !dirty_schemas.contains(&SchemaQualifier::new(
                "materialize".to_string(),
                "internal".to_string()
            )),
            "materialize.internal schema should NOT be dirty"
        );

        // winning_bids should NOT be dirty (even though it has index in quickstart)
        assert!(
            !dirty_stmts.contains(&winning_bids),
            "winning_bids should NOT be dirty - index cluster doesn't cause redeployment"
        );

        // flip_activities should NOT be dirty (winning_bids isn't dirty)
        assert!(
            !dirty_stmts.contains(&flip_activities),
            "flip_activities should NOT be dirty - winning_bids isn't dirty"
        );
    }

    #[mz_ore::test]
    fn test_replacement_mv_dirties_its_schema() {
        // A changed replacement MV dirties its schema, which redeploys
        // atomically: every other object in the schema is pulled in too.

        let mv1 = ObjectId::new("db".to_string(), "analytics".to_string(), "mv1".to_string());
        let mv2 = ObjectId::new("db".to_string(), "analytics".to_string(), "mv2".to_string());
        let view1 = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "view1".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(mv1.clone());
        is_replacement.insert(mv2.clone());
        // view1 is NOT a replacement (mixed schema scenario)

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (mv1.clone(), "db".to_string(), "analytics".to_string()),
                (mv2.clone(), "db".to_string(), "analytics".to_string()),
                (view1.clone(), "db".to_string(), "analytics".to_string()),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        // Only mv1 changed
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(mv1.clone());

        let (dirty_stmts, _dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // mv1 should be dirty (it changed)
        assert!(dirty_stmts.contains(&mv1), "mv1 should be dirty");

        // Schema should be dirty - a dirty replacement MV dirties its schema
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "analytics schema should be dirty - dirty replacement MV dirties its schema"
        );

        // mv2 should be dirty (schema atomicity pulls in the sibling replacement MV)
        assert!(
            dirty_stmts.contains(&mv2),
            "mv2 should be dirty - schema redeploys atomically"
        );

        // view1 should be dirty too (schema atomicity)
        assert!(
            dirty_stmts.contains(&view1),
            "view1 should be dirty - schema redeploys atomically"
        );
    }

    #[mz_ore::test]
    fn test_replacement_mv_does_dirty_its_cluster() {
        // Unlike sinks, replacement MVs DO make their clusters dirty.

        let mv1 = ObjectId::new("db".to_string(), "analytics".to_string(), "mv1".to_string());

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(mv1.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![(mv1.clone(), "db".to_string(), "analytics".to_string())],
            depends_on: vec![],
            stmt_uses_cluster: vec![(mv1.clone(), "analytics_cluster".into())],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(mv1.clone());

        let (_dirty_stmts, dirty_clusters, _dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        assert!(
            dirty_clusters.iter().any(|c| c.name == "analytics_cluster"),
            "analytics_cluster should be dirty - replacement MVs DO dirty clusters"
        );
    }

    #[mz_ore::test]
    fn test_replacement_mv_pulled_in_by_dirty_schema() {
        // When a non-replacement object makes a schema dirty, replacement MVs in
        // that schema are pulled in too: the schema redeploys atomically (Rule 6).

        let regular = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "regular".to_string(),
        );
        let other = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "other".to_string(),
        );
        let replacement_mv = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(replacement_mv.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (regular.clone(), "db".to_string(), "analytics".to_string()),
                (other.clone(), "db".to_string(), "analytics".to_string()),
                (
                    replacement_mv.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        // regular object changed -> schema dirty -> other pulled in
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(regular.clone());

        let (dirty_stmts, _dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // Schema should be dirty (regular object changed)
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "schema should be dirty from regular object change"
        );

        // other (non-replacement) should be pulled in via schema propagation
        assert!(
            dirty_stmts.contains(&other),
            "other should be dirty via schema propagation"
        );

        // replacement_mv should be pulled in too - the schema redeploys atomically
        assert!(
            dirty_stmts.contains(&replacement_mv),
            "replacement MV should be pulled in by dirty schema"
        );
    }

    #[mz_ore::test]
    fn test_replacement_mv_dirty_via_dependency() {
        // Replacement MVs should still become dirty if they depend on
        // another dirty object (Rule 4: DependsOn propagation).

        let upstream = ObjectId::new(
            "db".to_string(),
            "public".to_string(),
            "source_view".to_string(),
        );
        let replacement_mv = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(replacement_mv.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (upstream.clone(), "db".to_string(), "public".to_string()),
                (
                    replacement_mv.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
            ],
            depends_on: vec![(replacement_mv.clone(), upstream.clone())],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(upstream.clone());

        let (dirty_stmts, _dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // replacement_mv should be dirty via dependency (the skip is on the
        // parent, not the child)
        assert!(
            dirty_stmts.contains(&replacement_mv),
            "replacement MV should be dirty - depends on changed upstream"
        );

        // The now-dirty replacement MV dirties its own schema like any other
        // compute object.
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "analytics schema should be dirty - dirty replacement MV dirties its schema"
        );
    }

    #[mz_ore::test]
    fn test_replacement_mv_dirty_via_cluster() {
        // When a cluster becomes dirty, replacement MVs on that cluster
        // should become dirty (Rule 3: StmtUsesCluster propagation).

        let regular = ObjectId::new(
            "db".to_string(),
            "public".to_string(),
            "regular_mv".to_string(),
        );
        let replacement_mv = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(replacement_mv.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (regular.clone(), "db".to_string(), "public".to_string()),
                (
                    replacement_mv.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![
                (regular.clone(), "shared_cluster".into()),
                (replacement_mv.clone(), "shared_cluster".into()),
            ],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        // regular object changes -> shared_cluster dirty -> replacement_mv dirty
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(regular.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        assert!(
            dirty_clusters.iter().any(|c| c.name == "shared_cluster"),
            "shared_cluster should be dirty"
        );

        assert!(
            dirty_stmts.contains(&replacement_mv),
            "replacement MV should be dirty - its cluster is dirty"
        );

        // analytics schema is dirty - the dirty replacement MV dirties its schema
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "analytics schema should be dirty - its replacement MV is dirty"
        );
    }

    #[mz_ore::test]
    fn test_dependent_of_dirty_replacement_mv_not_dirtied() {
        // The one special property of a replacement MV: its dirtiness does NOT
        // propagate downstream to dependents in other schemas (Rule 4 skips a
        // replacement parent).

        let replacement_mv = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );
        let downstream = ObjectId::new(
            "db".to_string(),
            "consumer".to_string(),
            "report".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(replacement_mv.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (
                    replacement_mv.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
                (downstream.clone(), "db".to_string(), "consumer".to_string()),
            ],
            depends_on: vec![(downstream.clone(), replacement_mv.clone())],
            stmt_uses_cluster: vec![],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        // The replacement MV itself changed
        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(replacement_mv.clone());

        let (dirty_stmts, _dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // The replacement MV is dirty (it changed) and dirties its own schema
        assert!(
            dirty_stmts.contains(&replacement_mv),
            "replacement MV is dirty"
        );
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "analytics schema should be dirty"
        );

        // But the downstream dependent in another schema is NOT pulled in
        assert!(
            !dirty_stmts.contains(&downstream),
            "downstream dependent should NOT be dirty - replacement MV does not fan out"
        );
        assert!(
            !dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "consumer".to_string()
            )),
            "consumer schema should NOT be dirty"
        );
    }

    #[mz_ore::test]
    fn test_mixed_replacement_and_regular_in_shared_cluster() {
        // Real-world scenario: one cluster runs both a replacement schema (MVs)
        // and a regular schema (views + indexes).

        let regular_view = ObjectId::new(
            "db".to_string(),
            "public".to_string(),
            "my_view".to_string(),
        );
        let regular_view2 = ObjectId::new(
            "db".to_string(),
            "public".to_string(),
            "other_view".to_string(),
        );
        let replacement_mv1 = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "mv_alpha".to_string(),
        );
        let replacement_mv2 = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "mv_beta".to_string(),
        );

        let mut is_replacement = BTreeSet::new();
        is_replacement.insert(replacement_mv1.clone());
        is_replacement.insert(replacement_mv2.clone());

        let base_facts = BaseFacts {
            object_in_schema: vec![
                (regular_view.clone(), "db".to_string(), "public".to_string()),
                (
                    regular_view2.clone(),
                    "db".to_string(),
                    "public".to_string(),
                ),
                (
                    replacement_mv1.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
                (
                    replacement_mv2.clone(),
                    "db".to_string(),
                    "analytics".to_string(),
                ),
            ],
            depends_on: vec![],
            stmt_uses_cluster: vec![
                (regular_view.clone(), "shared".into()),
                (replacement_mv1.clone(), "shared".into()),
                (replacement_mv2.clone(), "shared".into()),
            ],
            index_uses_cluster: vec![],
            is_sink: BTreeSet::new(),
            is_replacement,
        };

        let mut changed_stmts = BTreeSet::new();
        changed_stmts.insert(regular_view.clone());

        let (dirty_stmts, dirty_clusters, dirty_schemas) =
            compute_dirty_datalog(&changed_stmts, &base_facts, &BTreeSet::new());

        // Cluster dirty
        assert!(dirty_clusters.iter().any(|c| c.name == "shared"));

        // public schema dirty (regular object changed)
        assert!(dirty_schemas.contains(&SchemaQualifier::new(
            "db".to_string(),
            "public".to_string()
        )));

        // regular_view2 pulled in via schema propagation
        assert!(dirty_stmts.contains(&regular_view2));

        // Both replacement MVs dirty via cluster
        assert!(
            dirty_stmts.contains(&replacement_mv1),
            "replacement_mv1 should be dirty via cluster"
        );
        assert!(
            dirty_stmts.contains(&replacement_mv2),
            "replacement_mv2 should be dirty via cluster"
        );

        // analytics schema should be dirty - its replacement MVs went dirty via
        // the shared cluster, and a dirty replacement MV dirties its schema
        assert!(
            dirty_schemas.contains(&SchemaQualifier::new(
                "db".to_string(),
                "analytics".to_string()
            )),
            "analytics schema should be dirty - its replacement MVs are dirty"
        );
    }

    /// Helper to parse a CREATE MATERIALIZED VIEW statement.
    fn parse_materialized_view(sql: &str) -> Statement {
        let parsed = mz_sql_parser::parser::parse_statements(sql).unwrap();
        if let mz_sql_parser::ast::Statement::CreateMaterializedView(s) = &parsed[0].ast {
            Statement::CreateMaterializedView(s.clone())
        } else {
            panic!("Expected CreateMaterializedView");
        }
    }

    /// Build a minimal Project containing a single schema with given objects.
    fn build_project(
        db: &str,
        schema: &str,
        objects: Vec<(ObjectId, Statement)>,
        is_replacement: bool,
    ) -> Project {
        let db_objects: Vec<DatabaseObject> = objects
            .into_iter()
            .map(|(id, stmt)| DatabaseObject {
                id,
                typed_object: compiled::DatabaseObject {
                    path: std::path::PathBuf::from("test.sql"),
                    stmt,
                    indexes: vec![],
                    grants: vec![],
                    comments: vec![],
                    tests: vec![],
                },
                dependencies: BTreeSet::new(),
            })
            .collect();

        let mut replacement_schemas = BTreeSet::new();
        if is_replacement {
            replacement_schemas.insert(SchemaQualifier::new(db.to_string(), schema.to_string()));
        }

        Project {
            databases: vec![Database {
                name: db.to_string(),
                schemas: vec![Schema {
                    name: schema.to_string(),
                    objects: db_objects,
                    mod_statements: None,
                    schema_type: SchemaType::Compute,
                }],
                mod_statements: None,
            }],
            dependency_graph: BTreeMap::new(),
            external_dependencies: BTreeSet::new(),
            cluster_dependencies: BTreeSet::new(),
            tests: vec![],
            replacement_schemas,
            compile_dirty: BTreeSet::new(),
            other_profile_objects: BTreeMap::new(),
        }
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn test_schema_transition_objects_to_replacement_routes_to_new_replacement() {
        // When a schema transitions from Objects kind to Replacement kind,
        // existing objects should go through blue/green swap (new_replacement_objects),
        // NOT CREATE REPLACEMENT (changed_replacement_objects).

        let obj_id = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        // Old snapshot: object existed in a schema with Objects kind
        let old_snapshot = DeploymentSnapshot {
            objects: BTreeMap::from([(obj_id.clone(), "hash_old".to_string())]),
            schemas: BTreeMap::from([(
                SchemaQualifier::new("db".to_string(), "analytics".to_string()),
                DeploymentKind::Objects,
            )]),
        };

        // New snapshot: object changed (different hash)
        let new_snapshot = DeploymentSnapshot {
            objects: BTreeMap::from([(obj_id.clone(), "hash_new".to_string())]),
            schemas: BTreeMap::from([(
                SchemaQualifier::new("db".to_string(), "analytics".to_string()),
                DeploymentKind::Replacement,
            )]),
        };

        // Project now treats the schema as replacement
        let mut project = build_project(
            "db",
            "analytics",
            vec![(
                obj_id.clone(),
                parse_materialized_view("CREATE MATERIALIZED VIEW my_mv IN CLUSTER c1 AS SELECT 1"),
            )],
            true, // is_replacement
        );

        // A dependent in another schema, in neither snapshot and thus unchanged
        let dependent = ObjectId::new("db".into(), "report".into(), "dependent".into());
        let stmt = parse_materialized_view("CREATE MATERIALIZED VIEW dependent AS SELECT 1");
        let report = build_project("db", "report", vec![(dependent.clone(), stmt)], false);
        project.databases.extend(report.databases);
        project
            .dependency_graph
            .insert(dependent.clone(), BTreeSet::from([obj_id.clone()]));

        let changeset = ChangeSet::from_deployment_snapshot_comparison(
            &old_snapshot,
            &new_snapshot,
            &project,
            &BTreeSet::new(),
        );

        // Object should be in new_replacement_objects (blue/green), NOT changed_replacement_objects
        assert!(
            changeset.new_replacement_objects.contains(&obj_id),
            "Object transitioning from Objects->Replacement schema should use blue/green swap"
        );
        assert!(
            !changeset.changed_replacement_objects.contains(&obj_id),
            "Object transitioning from Objects->Replacement schema should NOT use CREATE REPLACEMENT"
        );
        assert!(
            changeset.objects_to_deploy.contains(&dependent),
            "Dependent of a swapped object should be redeployed"
        );
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn test_forced_replacement_schema_routes_to_changed_replacement() {
        // Forcing an *unchanged* replacement schema (stage --redeploy-schema)
        // redeploys its MV through the CREATE REPLACEMENT path
        // (changed_replacement_objects), even though the hash is identical.
        let obj_id = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        // Identical old/new snapshot: nothing changed; schema is Replacement.
        let snapshot = DeploymentSnapshot {
            objects: BTreeMap::from([(obj_id.clone(), "hash".to_string())]),
            schemas: BTreeMap::from([(
                SchemaQualifier::new("db".to_string(), "analytics".to_string()),
                DeploymentKind::Replacement,
            )]),
        };

        let project = build_project(
            "db",
            "analytics",
            vec![(
                obj_id.clone(),
                parse_materialized_view("CREATE MATERIALIZED VIEW my_mv IN CLUSTER c1 AS SELECT 1"),
            )],
            true,
        );

        // Without forcing, an unchanged schema is a no-op.
        let unforced = ChangeSet::from_deployment_snapshot_comparison(
            &snapshot,
            &snapshot,
            &project,
            &BTreeSet::new(),
        );
        assert!(
            unforced.is_empty(),
            "unchanged replacement schema should be a no-op"
        );

        // Forcing the schema redeploys the MV via CREATE REPLACEMENT.
        let forced = BTreeSet::from([SchemaQualifier::new(
            "db".to_string(),
            "analytics".to_string(),
        )]);
        let changeset =
            ChangeSet::from_deployment_snapshot_comparison(&snapshot, &snapshot, &project, &forced);
        assert!(changeset.objects_to_deploy.contains(&obj_id));
        assert!(
            changeset.changed_replacement_objects.contains(&obj_id),
            "forced unchanged replacement MV should redeploy via CREATE REPLACEMENT"
        );
        assert!(!changeset.new_replacement_objects.contains(&obj_id));
    }

    #[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
    #[mz_ore::test]
    fn test_steady_state_replacement_routes_to_changed_replacement() {
        // When a schema was already Replacement kind and stays Replacement,
        // existing objects should use CREATE REPLACEMENT (changed_replacement_objects).

        let obj_id = ObjectId::new(
            "db".to_string(),
            "analytics".to_string(),
            "my_mv".to_string(),
        );

        // Old snapshot: object existed in a schema already with Replacement kind
        let old_snapshot = DeploymentSnapshot {
            objects: BTreeMap::from([(obj_id.clone(), "hash_old".to_string())]),
            schemas: BTreeMap::from([(
                SchemaQualifier::new("db".to_string(), "analytics".to_string()),
                DeploymentKind::Replacement,
            )]),
        };

        // New snapshot: object changed
        let new_snapshot = DeploymentSnapshot {
            objects: BTreeMap::from([(obj_id.clone(), "hash_new".to_string())]),
            schemas: BTreeMap::from([(
                SchemaQualifier::new("db".to_string(), "analytics".to_string()),
                DeploymentKind::Replacement,
            )]),
        };

        let project = build_project(
            "db",
            "analytics",
            vec![(
                obj_id.clone(),
                parse_materialized_view("CREATE MATERIALIZED VIEW my_mv IN CLUSTER c1 AS SELECT 1"),
            )],
            true,
        );

        let changeset = ChangeSet::from_deployment_snapshot_comparison(
            &old_snapshot,
            &new_snapshot,
            &project,
            &BTreeSet::new(),
        );

        // Object should be in changed_replacement_objects (CREATE REPLACEMENT)
        assert!(
            changeset.changed_replacement_objects.contains(&obj_id),
            "Object in steady-state Replacement schema should use CREATE REPLACEMENT"
        );
        assert!(
            !changeset.new_replacement_objects.contains(&obj_id),
            "Object in steady-state Replacement schema should NOT use blue/green swap"
        );
    }
}
