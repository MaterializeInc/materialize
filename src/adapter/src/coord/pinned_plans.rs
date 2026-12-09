// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Test-only storage for pinned plans, set by `--unsafe-pinned-plans-dir`.
//!
//! Each index and materialized view dataflow is pinned in a JSON file named
//! after its export's `GlobalId`. When the coordinator plans one of these
//! items, at creation or at boot, it runs the stored plan in place of the
//! freshly optimized one, and pins the fresh one when nothing is stored. A
//! test can thereby create items on one release and run their plans on the
//! next.
//!
//! Only the LIR plan is substituted. The optimized MIR plan and the dataflow
//! metainfo, including optimizer notices and index usage, still describe the
//! fresh plan.
//!
//! The directory belongs to one environment, like its persist state. A file
//! left from another environment is instantiated against whatever item now
//! has its id.
// TODO(SQL-720): pins will be stored durably in the catalog. Then this module
// goes away and `Coordinator::pinned_or_fresh_plan` loads from the catalog.

use std::path::PathBuf;
use std::{fs, io};

use mz_compute_types::dataflows::LirDataflowDescription;
use mz_compute_types::plan::pinned::{PinError, PinnedDataflow};
use mz_repr::GlobalId;
use serde::Deserialize;
use tracing::{debug, warn};

use crate::coord::Coordinator;
use crate::optimize::pinned::CatalogInstantiationContext;

/// A directory of pinned plans keyed by `GlobalId`.
#[derive(Debug)]
pub(crate) struct PinnedPlanFiles {
    dir: PathBuf,
}

impl PinnedPlanFiles {
    pub(crate) fn new(dir: PathBuf) -> Self {
        PinnedPlanFiles { dir }
    }

    fn path(&self, id: GlobalId) -> PathBuf {
        self.dir.join(format!("{id}.json"))
    }

    fn load(&self, id: GlobalId) -> Result<Option<PinnedDataflow>, String> {
        let path = self.path(id);
        match fs::read(&path) {
            Ok(bytes) => {
                // Plans nest as deeply as the expressions in them, and an index
                // key alone can chain 1024 terms, two levels each. That passes
                // `serde_json`'s default limit of 128 levels, so lift it and
                // grow the stack instead.
                let mut json = serde_json::Deserializer::from_slice(&bytes);
                json.disable_recursion_limit();
                PinnedDataflow::deserialize(serde_stacker::Deserializer::new(&mut json))
                    .and_then(|pinned| json.end().map(|()| Some(pinned)))
                    .map_err(|e| format!("parsing {}: {e}", path.display()))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("reading {}: {e}", path.display())),
        }
    }

    fn store(&self, id: GlobalId, pinned: &PinnedDataflow) -> Result<(), String> {
        let path = self.path(id);
        let json = serde_json::to_vec_pretty(pinned).expect("pinned plans serialize");
        // A crash or a full disk mid-write leaves only the temporary file, so
        // `load` never sees a partial pin.
        let tmp = path.with_extension("json.tmp");
        fs::create_dir_all(&self.dir)
            .and_then(|()| fs::write(&tmp, json))
            .and_then(|()| fs::rename(&tmp, &path))
            .map_err(|e| format!("writing {}: {e}", path.display()))
    }

    fn remove(&self, id: GlobalId) -> Result<(), String> {
        let path = self.path(id);
        match fs::remove_file(&path) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(format!("removing {}: {e}", path.display())),
        }
    }
}

impl Coordinator {
    /// Returns the plan stored for `id` in place of `plan`, or pins `plan`
    /// and stores it when nothing usable is stored. Returns `plan` as it is
    /// when `--unsafe-pinned-plans-dir` is unset or `plan` cannot be pinned.
    ///
    /// `id` must name a catalog item already, since pinning and instantiation
    /// both look it up.
    ///
    /// A stored plan that cannot be read or instantiated is replaced by the
    /// pin of `plan`. That, and any unexpected failure to pin or store `plan`,
    /// increments `mz_pinned_plan_fallbacks_total`, which a test that expects
    /// to run its stored plans should assert is zero.
    ///
    /// A read-only process loads and counts like any other but never writes
    /// or removes pins.
    pub(crate) fn pinned_or_fresh_plan(
        &self,
        id: GlobalId,
        plan: LirDataflowDescription,
    ) -> LirDataflowDescription {
        let Some(files) = &self.pinned_plans else {
            return plan;
        };
        let fallback = |e: String| {
            warn!("pinned plan for {id}: {e}");
            self.metrics.pinned_plan_fallbacks.inc();
        };

        match files.load(id) {
            Ok(Some(pinned)) => {
                let ctx = CatalogInstantiationContext {
                    catalog: self.catalog().state(),
                    transient_ids: &self.transient_id_gen,
                };
                match pinned.instantiate(&ctx, plan.debug_name.clone()) {
                    Ok(instantiated) => return instantiated,
                    Err(e) => fallback(format!("instantiating: {e}")),
                }
            }
            Ok(None) => {}
            Err(e) => fallback(e),
        }

        // A read-only process leaves the directory to the leader. Repinning
        // here would replace a stored plan it failed to load, and the promoted
        // leader, which restarts with a fresh counter, would then load the
        // repin without counting the failure.
        if self.controller.read_only() {
            return plan;
        }
        match PinnedDataflow::pin(plan.clone(), self.catalog().state()) {
            Ok(pinned) => {
                if let Err(e) = files.store(id, &pinned) {
                    fallback(e);
                }
            }
            // Dataflows that depend on builtins are routine and run unpinned.
            Err(
                e @ (PinError::BuiltinCollection(_)
                | PinError::BuiltinRelation { .. }
                | PinError::UnstableDependency { .. }),
            ) => debug!("not pinning {id}: {e}"),
            Err(e) => fallback(format!("pinning: {e}")),
        }
        plan
    }

    /// Removes the plan stored for `id`, the export of a dropped index or
    /// materialized view.
    pub(crate) fn drop_pinned_plan(&self, id: GlobalId) {
        if let Some(files) = &self.pinned_plans
            && !self.controller.read_only()
        {
            if let Err(e) = files.remove(id) {
                warn!("pinned plan for {id}: {e}");
            }
        }
    }
}
