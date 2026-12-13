// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reuse a fresh test catalog's first expression cache write across test processes.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write;
use std::path::PathBuf;

use bytes::Bytes;
use mz_repr::GlobalId;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::{CacheKey, ExpressionType};
use crate::durable::Transaction;

/// A single run's builtin plans for tests that each start with an empty catalog.
#[derive(Clone, Debug)]
pub struct TestBuiltinCache {
    path: PathBuf,
    key: String,
    pub(super) excluded: BTreeSet<GlobalId>,
}

impl TestBuiltinCache {
    pub fn new(path: PathBuf, run_id: String) -> Self {
        Self {
            path,
            key: run_id,
            excluded: BTreeSet::new(),
        }
    }

    /// Bind the plans to the exact objects and IDs they can reference.
    pub fn for_catalog(mut self, txn: &Transaction<'_>) -> Self {
        let mut hash = DefaultHasher::new();
        for mapping in txn.get_system_object_mappings() {
            mapping.description.hash(&mut hash);
            let id = mapping.unique_identifier;
            (id.catalog_id, id.global_id, id.fingerprint).hash(&mut hash);
        }
        for cluster in txn.get_clusters() {
            (
                cluster.id,
                cluster.name,
                txn.get_introspection_source_indexes(cluster.id),
            )
                .hash(&mut hash);
        }
        self.key = format!("{}-{}", self.key, hash.finish());
        self
    }

    pub(super) fn load(&self, build_version: &str) -> Option<Vec<(CacheKey, Bytes)>> {
        let file = std::fs::read(&self.path).ok()?;
        let (checksum, data) = file.split_at_checked(32)?;
        let digest = Sha256::new()
            .chain_update(&self.key)
            .chain_update(data)
            .finalize();
        if checksum != &digest[..] {
            return None;
        }
        let entries: Vec<(GlobalId, ExpressionType, Bytes)> = bincode::deserialize(data).ok()?;
        // Each test binary has its own build ID. Only the run ID spans binaries.
        Some(
            entries
                .into_iter()
                .map(|(id, expr_type, bytes)| {
                    (
                        CacheKey {
                            build_version: build_version.to_owned(),
                            id,
                            expr_type,
                        },
                        bytes,
                    )
                })
                .collect(),
        )
    }

    pub(super) fn save(&self, entries: &BTreeMap<CacheKey, Option<Bytes>>) -> anyhow::Result<()> {
        let builtins: Vec<_> = entries
            .iter()
            .filter_map(|(key, value)| {
                let bytes = value.as_ref()?;
                (key.id.is_system() && !self.excluded.contains(&key.id)).then_some((
                    key.id,
                    &key.expr_type,
                    bytes,
                ))
            })
            .collect();
        if builtins.is_empty() {
            return Ok(());
        }
        let data = bincode::serialize(&builtins)?;
        let digest = Sha256::new()
            .chain_update(&self.key)
            .chain_update(&data)
            .finalize();
        // Concurrent cold boots may race. Publish a complete file in one rename.
        let mut file = NamedTempFile::new_in(self.path.parent().expect("cache file has a parent"))?;
        file.write_all(&digest)?;
        file.write_all(&data)?;
        file.persist(&self.path)?;
        Ok(())
    }
}
