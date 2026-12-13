// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Share builtin plans between fresh test servers in the same run.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::Write;
use std::path::PathBuf;
use std::sync::LazyLock;

use mz_repr::GlobalId;
use sha2::{Digest, Sha256};
use tempfile::NamedTempFile;

use super::{GlobalExpressions, LocalExpressions};
use crate::durable::Transaction;

type Plans = (
    BTreeMap<GlobalId, LocalExpressions>,
    BTreeMap<GlobalId, GlobalExpressions>,
);

#[derive(Debug)]
pub struct TestBuiltinCache {
    path: PathBuf,
    key: u64,
}

impl TestBuiltinCache {
    pub fn new(path: PathBuf, txn: &Transaction<'_>) -> Self {
        // Nextest runs each test in a separate process. Libtest shares a process.
        static RUN_ID: LazyLock<String> = LazyLock::new(|| {
            std::env::var("NEXTEST_RUN_ID").unwrap_or_else(|_| rand::random::<u128>().to_string())
        });
        let mut hash = DefaultHasher::new();
        RUN_ID.hash(&mut hash);
        for mapping in txn.get_system_object_mappings() {
            mapping.description.hash(&mut hash);
            let id = mapping.unique_identifier;
            (id.catalog_id, id.global_id, id.fingerprint).hash(&mut hash);
        }
        for cluster in txn.get_clusters() {
            let indexes = txn.get_introspection_source_indexes(cluster.id);
            (cluster.id, cluster.name, indexes).hash(&mut hash);
        }
        Self {
            path,
            key: hash.finish(),
        }
    }

    fn checksum(&self, data: &[u8]) -> [u8; 32] {
        Sha256::new()
            .chain_update(self.key.to_le_bytes())
            .chain_update(data)
            .finalize()
            .into()
    }

    pub fn load(&self) -> Option<Plans> {
        let file = std::fs::read(&self.path).ok()?;
        let (checksum, data) = file.split_at_checked(32)?;
        if checksum != self.checksum(data) {
            return None;
        }
        bincode::deserialize(data).ok()
    }

    pub fn save(
        self,
        local: &BTreeMap<GlobalId, LocalExpressions>,
        global: &BTreeMap<GlobalId, GlobalExpressions>,
        excluded: &BTreeSet<GlobalId>,
    ) -> anyhow::Result<()> {
        let keep = |id: &GlobalId| id.is_system() && !excluded.contains(id);
        let local: BTreeMap<_, _> = local.iter().filter(|(id, _)| keep(id)).collect();
        let global: BTreeMap<_, _> = global.iter().filter(|(id, _)| keep(id)).collect();
        let data = bincode::serialize(&(local, global))?;
        // Concurrent cold boots may race. Publish a complete file in one rename.
        let mut file = NamedTempFile::new_in(self.path.parent().expect("cache file has a parent"))?;
        file.write_all(&self.checksum(&data))?;
        file.write_all(&data)?;
        file.persist(self.path)?;
        Ok(())
    }
}
