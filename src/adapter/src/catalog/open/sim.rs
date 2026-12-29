// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! A harness for running [`Catalog::open`] under turmoil.
//!
//! Persist's consensus and blob run as simulated hosts, and so does each `environmentd` process.
//! Tests can therefore race, crash and partition processes while they open the catalog.
//!
//! [`Environment::open_catalog`] opens the catalog and nothing more. [`Environment::boot`] also
//! initializes storage, which registers shards for the storage collections and starts shard
//! finalization. In an environment that was never booted, no builtin collection has a shard, so the
//! first upgrade allocates one for each and runs no `Evolution` or `Replacement` step.
//!
//! There is no coordinator, so a test performs itself whatever it needs of its work, such as
//! caching the expressions an open returns. Other differences from a real boot:
//!
//! * The test chooses the [`Mode`], which production derives from the deploy generation.
//! * Persist compaction is enabled in read-only processes too.
//!
//! NOTE: some failures exit the OS process instead of failing the test:
//!
//! * Status 0, which looks like success: a catalog fenced by a newer deploy generation is asked to
//!   allocate an ID or to commit a transaction.
//! * Status 166: a process reads a shard that a newer version has upgraded, which opening the
//!   catalog as the leader does. Or a booted leader finds that a later one has fenced its storage
//!   collections.
//!
//! The seed does not determine a run completely. Shard IDs are random, and persist seeds its retry
//! jitter from the wall clock.

#![allow(clippy::unwrap_used)]

use std::cell::RefCell;
use std::rc::Rc;

use mz_build_info::BuildInfo;
use mz_catalog::durable::objects::Snapshot;
use mz_catalog::durable::{
    OpenableDurableCatalogState, TestCatalogStateBuilder, test_bootstrap_args,
};
use mz_ore::metrics::MetricsRegistry;
use mz_ore::now::NowFn;
use mz_persist::turmoil::ConsensusState;
use mz_persist_client::PersistClient;
use mz_persist_client::cache::PersistClientCache;
use mz_persist_client::cfg::PersistConfig;
use mz_persist_types::PersistLocation;
use mz_secrets::InMemorySecretsController;
use mz_sql::names::{
    ItemQualifiers, QualifiedItemName, ResolvedDatabaseSpecifier, SchemaSpecifier,
};
use mz_storage_client::storage_collections::StorageCollectionsImpl;
use mz_storage_types::connections::ConnectionContext;
use mz_storage_types::parameters::StorageParameters;

use super::*;
use crate::catalog::Op;

/// How a process opens the catalog.
#[derive(Clone, Copy, Debug)]
pub(super) enum Mode {
    /// As the leader, fencing out earlier ones.
    Leader,
    /// As a 0dt deployment before its promotion, which buffers its catalog writes in memory.
    ReadOnly,
}

/// The parts of a process's configuration that differ between deployments.
#[derive(Clone, Copy, Debug)]
pub(super) struct Deployment {
    pub build_info: &'static BuildInfo,
    pub generation: u64,
    /// The mechanism, if any, with which an upgrade to this deployment migrates all builtin
    /// collections that support it. The entries in `MIGRATIONS` do not apply then.
    pub force_migration: Option<&'static str>,
}

/// A process that [`Environment::boot`] has booted.
pub(super) struct BootedProcess {
    pub catalog: Catalog,
    /// The builtin items that the open gave new shards.
    pub migrated: BTreeSet<CatalogItemId>,
    /// Runs shard finalization for as long as it exists.
    _storage_collections: Arc<dyn StorageCollections + Send + Sync>,
}

/// The durable state that the simulated processes share.
#[derive(Clone, Debug)]
pub(super) struct Environment {
    persist_location: PersistLocation,
    pub consensus: ConsensusState,
    organization_id: Uuid,
}

impl Environment {
    /// Starts simulated persist processes for a new environment.
    pub fn new(sim: &mut turmoil::Sim) -> Self {
        let consensus = ConsensusState::new();
        Self {
            persist_location: init_persist_with(sim, consensus.clone()),
            consensus,
            organization_id: Uuid::new_v4(),
        }
    }

    /// Returns a persist client that shares no in-memory state with any other.
    pub async fn persist_client(&self, build_info: &'static BuildInfo) -> PersistClient {
        self.open_persist(&self.persist_clients(build_info)).await
    }

    fn persist_clients(&self, build_info: &'static BuildInfo) -> Arc<PersistClientCache> {
        let mut cfg = PersistConfig::new_for_tests();
        cfg.build_version = build_info.semver_version();
        cfg.now = sim_now();
        Arc::new(PersistClientCache::new_for_turmoil_with_config(cfg))
    }

    async fn open_persist(&self, persist_clients: &PersistClientCache) -> PersistClient {
        persist_clients
            .open(self.persist_location.clone())
            .await
            .unwrap()
    }

    /// Boots a newly started process of `deployment`: opens the catalog, creates `items`, given
    /// by name and SQL, and initializes storage as `Catalog::initialize_controller` does.
    ///
    /// Shard finalization is enabled.
    pub async fn boot(
        &self,
        deployment: Deployment,
        mode: Mode,
        items: &[(&str, &str)],
    ) -> BootedProcess {
        let persist_clients = self.persist_clients(deployment.build_info);
        let opened = self
            .open_catalog_with(&persist_clients, deployment, mode)
            .await
            .unwrap();
        let mut catalog = opened.catalog;
        for (name, create_sql) in items {
            create_item(&mut catalog, name, create_sql).await;
        }

        let metrics_registry = MetricsRegistry::new();
        let storage_collections: Arc<dyn StorageCollections + Send + Sync> = {
            let mut storage = catalog.storage().await;
            let epoch = storage.epoch();
            let mut txn = storage.transaction().await.unwrap();
            mz_controller::prepare_initialization(&mut txn).unwrap();
            assert!(txn.get_and_commit_op_updates().is_empty());
            let commit_ts = txn.upper();
            txn.commit(commit_ts).await.unwrap();

            let txn = storage.transaction().await.unwrap();
            let storage_collections = StorageCollectionsImpl::new(
                self.persist_location.clone(),
                persist_clients,
                &metrics_registry,
                sim_now(),
                Arc::new(mz_txn_wal::metrics::Metrics::new(&metrics_registry)),
                epoch,
                matches!(mode, Mode::ReadOnly),
                ConnectionContext::for_tests(Arc::new(InMemorySecretsController::new())),
                &txn,
            )
            .await;
            storage_collections.update_parameters(StorageParameters {
                finalize_shards: true,
                ..Default::default()
            });
            Arc::new(storage_collections)
        };
        catalog
            .initialize_storage_state(&storage_collections)
            .await
            .unwrap();

        BootedProcess {
            catalog,
            migrated: opened.migrated_storage_collections_0dt,
            _storage_collections: storage_collections,
        }
    }

    /// Returns what a process of `deployment` finds in the durable catalog, without changing it.
    pub async fn catalog_snapshot(&self, deployment: Deployment) -> Snapshot {
        let persist_client = self.persist_client(deployment.build_info).await;
        let openable = self.openable_catalog(persist_client, deployment).await;
        let mut storage = openable
            .open_read_only(&test_bootstrap_args())
            .await
            .unwrap();
        storage.snapshot().await.unwrap()
    }

    async fn openable_catalog(
        &self,
        persist_client: PersistClient,
        deployment: Deployment,
    ) -> Box<dyn OpenableDurableCatalogState> {
        TestCatalogStateBuilder::new(persist_client)
            .with_organization_id(self.organization_id)
            .with_version(deployment.build_info.semver_version())
            .with_deploy_generation(deployment.generation)
            .build()
            .await
            .unwrap()
    }

    /// Opens the catalog as a newly started process of `deployment`.
    pub async fn open_catalog(
        &self,
        deployment: Deployment,
        mode: Mode,
    ) -> Result<OpenCatalogResult, anyhow::Error> {
        let persist_clients = self.persist_clients(deployment.build_info);
        self.open_catalog_with(&persist_clients, deployment, mode)
            .await
    }

    async fn open_catalog_with(
        &self,
        persist_clients: &PersistClientCache,
        deployment: Deployment,
        mode: Mode,
    ) -> Result<OpenCatalogResult, anyhow::Error> {
        let build_info = deployment.build_info;
        let persist_client = self.open_persist(persist_clients).await;
        let bootstrap_args = test_bootstrap_args();
        let now = sim_now();

        let openable = self
            .openable_catalog(persist_client.clone(), deployment)
            .await;
        let mut storage = match mode {
            Mode::Leader => openable.open(now().into(), &bootstrap_args).await?,
            Mode::ReadOnly => {
                openable
                    .open_savepoint(now().into(), &bootstrap_args)
                    .await?
            }
        };

        // A step in `MIGRATIONS` runs only until the catalog is at the new version.
        let version = build_info.semver_version().to_string();
        let migrated = migration_version(&storage.snapshot().await?) == Some(&version);
        let force_migration = deployment.force_migration.filter(|_| !migrated);

        Catalog::open_debug_catalog_inner(
            persist_client,
            storage,
            now,
            None,
            build_info,
            BTreeMap::new(),
            &bootstrap_args,
            Some(true),
            None,
            false,
            force_migration.map(Into::into),
        )
        .await
    }
}

/// A simulated process that produces a `T` each time it runs.
pub(super) struct Process<T> {
    output: Rc<RefCell<Option<T>>>,
}

impl<T: 'static> Process<T> {
    /// Starts a process on a new host called `name`. Bouncing that host discards what the process
    /// produced and runs `software` again.
    pub fn spawn<F, Fut>(sim: &mut turmoil::Sim<'static>, name: &str, software: F) -> Self
    where
        F: Fn() -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        let output = Rc::new(RefCell::new(None));
        sim.host(name, {
            let output = Rc::clone(&output);
            move || {
                let output = Rc::clone(&output);
                output.take();
                let software = software();
                async move {
                    let result = software.await;
                    output.borrow_mut().replace(result);
                    Ok(())
                }
            }
        });
        Self { output }
    }

    /// Runs the simulation until the process has finished, and returns what it produced.
    pub fn join(self, sim: &mut turmoil::Sim) -> T {
        step_until(sim, || self.output.borrow().is_some());
        self.output.take().unwrap()
    }
}

/// Runs the simulation until `done` holds. Panics if that takes too long in simulated time.
pub(super) fn step_until(sim: &mut turmoil::Sim, done: impl Fn() -> bool) {
    // NOTE: turmoil's own `simulation_duration` only applies to simulations with client hosts,
    // which these tests do not have.
    const LIMIT: Duration = Duration::from_secs(600);
    let deadline = sim.elapsed() + LIMIT;
    while !done() {
        assert!(sim.elapsed() < deadline, "not done after {LIMIT:?}");
        sim.step().unwrap();
    }
}

/// Returns the version of the last leader that committed its migrations to the catalog.
pub(super) fn migration_version(catalog: &Snapshot) -> Option<&str> {
    let mut settings = catalog.settings.iter();
    settings
        .find(|(key, _)| key.name == "migration_version")
        .map(|(_, value)| value.value.as_str())
}

/// Creates a user item in `materialize.public`, bypassing the coordinator. `create_sql` has to
/// name everything in full, as it does in the durable catalog.
pub(super) async fn create_item(
    catalog: &mut Catalog,
    name: &str,
    create_sql: &str,
) -> (CatalogItemId, GlobalId) {
    let (id, global_id) = catalog.allocate_user_id_for_test().await.unwrap();
    let item = catalog
        .state()
        .deserialize_item(
            global_id,
            create_sql,
            &BTreeMap::new(),
            &mut LocalExpressionCache::Closed,
            None,
        )
        .unwrap();
    let database_id = catalog.state().database_by_name["materialize"];
    let schema_id = catalog.state().database_by_id[&database_id].schemas_by_name["public"];
    let name = QualifiedItemName {
        qualifiers: ItemQualifiers {
            database_spec: ResolvedDatabaseSpecifier::Id(database_id),
            schema_spec: SchemaSpecifier::Id(schema_id),
        },
        item: name.into(),
    };
    let op = Op::CreateItem {
        id,
        name,
        item,
        owner_id: MZ_SYSTEM_ROLE_ID,
    };
    transact(catalog, op).await;
    (id, global_id)
}

/// Commits `op` to the catalog, bypassing the coordinator.
pub(super) async fn transact(catalog: &mut Catalog, op: Op) {
    let commit_ts = catalog.current_upper().await;
    catalog
        .transact(None, commit_ts, None, vec![op])
        .await
        .unwrap();
}

/// A clock that follows simulated time.
fn sim_now() -> NowFn {
    // Any plausible wall-clock time will do.
    const START_MS: u64 = 1_700_000_000_000;
    NowFn::from(|| {
        // Threads other than the simulation's, such as those that parse builtin views, have no
        // simulated time.
        let elapsed = turmoil::sim_elapsed().unwrap_or_default();
        START_MS + u64::try_from(elapsed.as_millis()).unwrap()
    })
}

/// Returns the seed for a randomized test: `SEED` from the environment if set, else a random one.
pub(super) fn seed() -> u64 {
    let seed = std::env::var("SEED")
        .ok()
        .and_then(|x| x.parse().ok())
        .unwrap_or_else(rand::random);
    info!("using seed {seed}");
    seed
}

/// Configure tracing for turmoil tests.
///
/// Log events are written to stdout and include the logical time of the simulation.
pub(super) fn configure_tracing_for_turmoil() {
    use std::sync::Once;
    use tracing::level_filters::LevelFilter;
    use tracing_subscriber::fmt::time::FormatTime;

    #[derive(Clone)]
    struct SimElapsedTime;

    impl FormatTime for SimElapsedTime {
        fn format_time(
            &self,
            w: &mut tracing_subscriber::fmt::format::Writer<'_>,
        ) -> std::fmt::Result {
            tracing_subscriber::fmt::time().format_time(w)?;
            if let Some(sim_elapsed) = turmoil::sim_elapsed() {
                write!(w, " [{:?}]", sim_elapsed)?;
            }
            Ok(())
        }
    }

    static INIT_TRACING: Once = Once::new();
    INIT_TRACING.call_once(|| {
        let env_filter = tracing_subscriber::EnvFilter::builder()
            .with_default_directive(LevelFilter::INFO.into())
            .from_env_lossy();
        let subscriber = tracing_subscriber::fmt()
            .with_test_writer()
            .with_env_filter(env_filter)
            .with_timer(SimElapsedTime)
            .finish();

        // Another test in this binary may have installed a global subscriber
        // already: `#[mz_ore::test]` does so through `mz_ore::test::init_logging`.
        // `cargo test` runs the module's tests in one process, so unwrapping
        // here would panic and poison `INIT_TRACING` for every turmoil test
        // after it. The installed subscriber also writes to the test writer,
        // so nothing is lost by keeping it.
        if tracing::subscriber::set_global_default(subscriber).is_err() {
            info!("a global tracing subscriber is already installed; keeping it");
        }
    });
}

/// Start simulated persist consensus and blob processes.
pub(super) fn init_persist(sim: &mut turmoil::Sim) -> PersistLocation {
    init_persist_with(sim, ConsensusState::new())
}

fn init_persist_with(sim: &mut turmoil::Sim, consensus: ConsensusState) -> PersistLocation {
    use mz_persist::turmoil::*;

    sim.host("consensus", move || {
        serve_consensus(7000, consensus.clone())
    });
    sim.host("blob", {
        let state = BlobState::new();
        move || serve_blob(7000, state.clone())
    });

    PersistLocation {
        blob_uri: "turmoil://blob:7000".parse().unwrap(),
        consensus_uri: "turmoil://consensus:7000".parse().unwrap(),
    }
}
