// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;
use futures::stream::FuturesUnordered;
use mz_catalog::catalog::{Catalog, CatalogError, Op};
use mz_catalog::durable::{AdapterEndpoint, AdapterRuntime};
use mz_orchestrator::{ServiceEvent, ServiceStatus};
use mz_server_core::listeners::{AllowedRoles, AuthenticatorKind};

use super::provisioning::{AdapterAllocation, AdapterProvisioningConfig};
use super::{AdapterInventoryEntry, ReplicaInventoryEntry};

/// Last observed SQL readiness, not a promise about a future connection.
#[derive(Debug, Clone, serde::Serialize)]
pub struct Readiness {
    pub ready: Option<bool>,
    pub error: Option<String>,
    /// Unix milliseconds of the last change, not a periodic heartbeat.
    pub changed_at: i64,
    #[serde(skip)]
    target: Option<ProbeTarget>,
}

impl Readiness {
    fn from_runtime(runtime: &AdapterRuntime) -> Option<Self> {
        Some(Self {
            ready: runtime.ready,
            error: runtime.readiness_error.clone(),
            changed_at: runtime.readiness_changed_at?,
            target: None,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProbeTarget {
    url: String,
    user: &'static str,
    process_revision: Option<u64>,
}

pub(super) struct ProbeResult {
    service: String,
    target: ProbeTarget,
    ready: Option<bool>,
    error: Option<String>,
}

pub(super) struct Observations {
    pub(super) adapters: BTreeMap<String, AdapterInventoryEntry>,
    pub(super) replicas: BTreeMap<String, ReplicaInventoryEntry>,
    processes: BTreeMap<(String, u64), ServiceEvent>,
    process_revisions: BTreeMap<(String, u64), u64>,
    readiness: BTreeMap<String, Readiness>,
    pending: BTreeSet<String>,
    pub(super) probes: FuturesUnordered<BoxFuture<'static, ProbeResult>>,
    client: reqwest::Client,
    permits: Arc<tokio::sync::Semaphore>,
}

impl Observations {
    pub(super) fn record(&mut self, event: Result<ServiceEvent, anyhow::Error>) {
        match event {
            Ok(event) => {
                let key = (event.service_id.clone(), event.process_id);
                let changed = self.processes.get(&key).is_none_or(|previous| {
                    previous.status != event.status || previous.restart_count != event.restart_count
                });
                if changed {
                    // Restart counts can reset and timestamps can repeat. Count
                    // observed transitions rather than treating those values as an
                    // incarnation. Kubernetes also replays unchanged status with
                    // fresh probe times, which must not invalidate readiness.
                    // This revision fences only this owner's outstanding futures.
                    let revision = self.process_revisions.entry(key.clone()).or_default();
                    *revision = revision
                        .checked_add(1)
                        .expect("process observation revision exhausted");
                }
                if self.adapters.contains_key(&event.service_id)
                    && self.processes.get(&key).is_some_and(|previous| {
                        previous.status != event.status
                            || previous.restart_count != event.restart_count
                    })
                {
                    // A readiness sample from the previous process is not a
                    // sample of its replacement. Unknown is not an offline claim.
                    self.readiness.insert(
                        event.service_id.clone(),
                        Readiness {
                            ready: None,
                            error: Some("awaiting readiness observation".into()),
                            changed_at: event.time.timestamp_millis(),
                            target: None,
                        },
                    );
                }
                self.processes.insert(key, event);
            }
            Err(error) => tracing::warn!(%error, "controller process observation failed"),
        }
    }

    fn processes(&self, service: &str) -> Vec<ServiceEvent> {
        self.processes
            .iter()
            .filter(|((id, _), _)| id == service)
            .map(|(_, event)| event.clone())
            .collect()
    }

    pub(super) fn process_events(&self) -> impl Iterator<Item = &ServiceEvent> {
        self.processes.values()
    }

    pub(super) fn adapters(
        &self,
        catalog: &Catalog,
        launch: &AdapterProvisioningConfig,
        sizes: &BTreeMap<String, AdapterAllocation>,
    ) -> Vec<serde_json::Value> {
        self.adapter_observations(catalog, launch, sizes)
            .iter()
            .map(|entry| adapter_inventory(entry, launch))
            .collect()
    }

    fn adapter_observations(
        &self,
        catalog: &Catalog,
        launch: &AdapterProvisioningConfig,
        sizes: &BTreeMap<String, AdapterAllocation>,
    ) -> Vec<AdapterInventoryEntry> {
        let mut desired = super::desired_adapters(catalog, launch, sizes);
        for entry in &mut desired {
            if let Some(observed) = self.adapters.get(&entry.service) {
                entry.endpoints = observed.endpoints.clone();
                if entry.provisioning_error.is_none() {
                    entry.provisioning_error = observed.provisioning_error.clone();
                }
            }
            entry.observed_processes = self.processes(&entry.service);
            entry.readiness = self.readiness.get(&entry.service).cloned().or_else(|| {
                catalog
                    .state()
                    .get_adapter_runtime(entry.id, entry.generation)
                    .and_then(Readiness::from_runtime)
            });
        }
        desired
    }

    pub(super) fn replicas(
        &self,
        catalog: &Catalog,
        generation: u64,
    ) -> Vec<ReplicaInventoryEntry> {
        let mut desired = super::desired_replicas(catalog, generation);
        for entry in &mut desired {
            if let Some(observed) = self.replicas.get(&entry.service) {
                entry.endpoints = observed.endpoints.clone();
                entry.provisioning_error = observed.provisioning_error.clone();
            }
            entry.observed_processes = self.processes(&entry.service);
        }
        desired
    }
}

impl Observations {
    pub(super) fn new() -> anyhow::Result<Self> {
        Ok(Self {
            adapters: BTreeMap::new(),
            replicas: BTreeMap::new(),
            processes: BTreeMap::new(),
            process_revisions: BTreeMap::new(),
            readiness: BTreeMap::new(),
            pending: BTreeSet::new(),
            probes: FuturesUnordered::new(),
            client: reqwest::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(2))
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            permits: Arc::new(tokio::sync::Semaphore::new(16)),
        })
    }

    pub(super) fn retain(&mut self, desired: &BTreeSet<String>) {
        self.processes
            .retain(|(service, _), _| desired.contains(service));
        self.readiness
            .retain(|service, _| desired.contains(service));
        self.process_revisions
            .retain(|(service, _), _| desired.contains(service));
    }

    fn target(
        &self,
        entry: &AdapterInventoryEntry,
        launch: &AdapterProvisioningConfig,
    ) -> Option<ProbeTarget> {
        // Probe existing unauthenticated health routes. Do not change listener
        // policy, acquire credentials, follow redirects or bypass TLS verification.
        launch
            .listeners
            .http
            .iter()
            .filter(|(_, config)| {
                config.authenticator_kind == AuthenticatorKind::None
                    && config.routes.metrics.is_enabled()
            })
            .filter_map(|(name, config)| {
                let port = launch.http_port_name(name)?;
                let address = entry.endpoints.get(&port)?.first()?;
                let user = match config.routes.metrics.allowed_roles()? {
                    AllowedRoles::Internal => "mz_system",
                    AllowedRoles::Normal | AllowedRoles::NormalAndInternal => "materialize",
                };
                let scheme = if config.enable_tls { "https" } else { "http" };
                let process_revision = self
                    .process_revisions
                    .get(&(entry.service.clone(), 0))
                    .copied();
                Some((
                    config.enable_tls,
                    ProbeTarget {
                        url: format!("{scheme}://{address}/api/readyz"),
                        user,
                        process_revision,
                    },
                ))
            })
            .min_by_key(|(tls, _)| *tls)
            .map(|(_, target)| target)
    }

    pub(super) fn seed_readiness(&mut self, catalog: &Catalog) {
        for entry in self.adapters.values() {
            if !self.readiness.contains_key(&entry.service) {
                if let Some(readiness) = catalog
                    .state()
                    .get_adapter_runtime(entry.id, entry.generation)
                    .and_then(Readiness::from_runtime)
                {
                    self.readiness.insert(entry.service.clone(), readiness);
                }
            }
        }
    }

    pub(super) fn start_probes(&mut self, launch: &AdapterProvisioningConfig) {
        for entry in self.adapters.values().cloned().collect::<Vec<_>>() {
            let Some(target) = self.target(&entry, launch) else {
                self.set_readiness(
                    &entry.service,
                    None,
                    Some("no observable readiness endpoint".into()),
                    None,
                );
                continue;
            };
            if self
                .readiness
                .get(&entry.service)
                .and_then(|value| value.target.as_ref())
                != Some(&target)
            {
                // Do not attach an earlier sample to newly assigned endpoints or
                // to a process this owner has not yet probed.
                self.set_readiness(
                    &entry.service,
                    None,
                    Some("awaiting readiness observation".into()),
                    Some(target.clone()),
                );
            }
            if self.pending.contains(&entry.service) {
                continue;
            }
            self.pending.insert(entry.service.clone());
            let client = self.client.clone();
            let permits = Arc::clone(&self.permits);
            // One queued request per declaration. Semaphore fairness prevents a
            // large or unreachable fleet from monopolizing sockets or the owner loop.
            self.probes.push(
                async move {
                    let _permit = permits
                        .acquire_owned()
                        .await
                        .expect("probe semaphore stays open");
                    let response = client
                        .get(&target.url)
                        .basic_auth(target.user, None::<&str>)
                        .send()
                        .await;
                    let (ready, error) = match response {
                        Ok(response) if response.status() == reqwest::StatusCode::OK => {
                            (Some(true), None)
                        }
                        Ok(response)
                            if response.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE =>
                        {
                            (Some(false), None)
                        }
                        Ok(_) => (None, Some("readiness endpoint unavailable".into())),
                        Err(_) => (None, Some("readiness probe failed".into())),
                    };
                    ProbeResult {
                        service: entry.service,
                        target,
                        ready,
                        error,
                    }
                }
                .boxed(),
            );
        }
    }

    pub(super) fn complete_probe(
        &mut self,
        result: ProbeResult,
        launch: &AdapterProvisioningConfig,
    ) {
        self.pending.remove(&result.service);
        let Some(entry) = self.adapters.get(&result.service).cloned() else {
            return;
        };
        // A late response from an old endpoint or observed process incarnation
        // must not claim that its replacement is ready.
        if self.target(&entry, launch).as_ref() != Some(&result.target) {
            return;
        }
        self.set_readiness(
            &entry.service,
            result.ready,
            result.error,
            Some(result.target),
        );
    }

    fn set_readiness(
        &mut self,
        service: &str,
        ready: Option<bool>,
        error: Option<String>,
        target: Option<ProbeTarget>,
    ) {
        let previous = self.readiness.get(service);
        let changed_at = match previous {
            Some(previous) if previous.ready == ready && previous.error == error => {
                previous.changed_at
            }
            _ => chrono::Utc::now().timestamp_millis(),
        };
        self.readiness.insert(
            service.to_owned(),
            Readiness {
                ready,
                error,
                changed_at,
                target,
            },
        );
    }

    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "exclusive borrowing keeps this future Send despite Send-only probes"
    )]
    pub(super) async fn publish(
        // The controller owns the Send-only probes exclusively across awaits.
        &mut self,
        catalog: &mut Catalog,
        launch: &AdapterProvisioningConfig,
        sizes: &BTreeMap<String, AdapterAllocation>,
    ) -> Result<(), CatalogError> {
        let mut ops = Vec::new();
        for entry in self.adapter_observations(catalog, launch, sizes) {
            let previous = catalog
                .state()
                .get_adapter_runtime(entry.id, entry.generation);
            let runtime = adapter_runtime(&entry, launch, previous);
            if Some(&runtime) != previous {
                ops.push(Op::UpdateAdapterRuntime { runtime });
            }
        }
        // Even an empty catalog transaction advances its upper and wakes peers.
        if !ops.is_empty() {
            catalog
                .transact(None, None, mz_repr::Timestamp::MIN, None, ops)
                .await?;
        }
        Ok(())
    }
}

fn adapter_endpoints(
    entry: &AdapterInventoryEntry,
    launch: &AdapterProvisioningConfig,
) -> Vec<AdapterEndpoint> {
    let mut endpoints = Vec::new();
    for (name, port, kind) in launch
        .listeners
        .sql
        .keys()
        .map(|name| (name, launch.sql_port_name(name), "sql"))
        .chain(
            launch
                .listeners
                .http
                .keys()
                .map(|name| (name, launch.http_port_name(name), "http")),
        )
    {
        if let Some(addresses) = port.and_then(|port| entry.endpoints.get(&port)) {
            for address in addresses {
                endpoints.push(AdapterEndpoint {
                    listener: name.clone(),
                    kind: kind.into(),
                    address: address.clone(),
                });
            }
        }
    }
    endpoints
}

fn adapter_inventory(
    entry: &AdapterInventoryEntry,
    launch: &AdapterProvisioningConfig,
) -> serde_json::Value {
    let mut endpoints = BTreeMap::<String, Vec<String>>::new();
    for endpoint in adapter_endpoints(entry, launch) {
        endpoints
            .entry(format!("{}-{}", endpoint.kind, endpoint.listener))
            .or_default()
            .push(endpoint.address);
    }
    // Backend port names obey orchestrator constraints. Public endpoint labels
    // instead identify the configured listener, matching the SQL projection.
    let mut inventory = serde_json::json!(entry);
    inventory["endpoints"] = serde_json::json!(endpoints);
    inventory
}

fn adapter_runtime(
    entry: &AdapterInventoryEntry,
    launch: &AdapterProvisioningConfig,
    previous: Option<&AdapterRuntime>,
) -> AdapterRuntime {
    let mut runtime = previous.cloned().unwrap_or_else(|| AdapterRuntime {
        adapter_id: entry.id,
        deployment_generation: entry.generation,
        endpoints: Vec::new(),
        status: None,
        reason: None,
        restart_count: None,
        status_changed_at: None,
        ready: None,
        readiness_error: None,
        readiness_changed_at: None,
        provisioning_error: None,
    });
    runtime.endpoints = adapter_endpoints(entry, launch);
    runtime.provisioning_error = entry.provisioning_error.clone();
    // Adapters have exactly one process. Absence of an event is not a transition.
    if let Some(event) = entry.observed_processes.first() {
        let status = Some(event.status.as_kebab_case_str().to_owned());
        let reason = match event.status {
            ServiceStatus::Offline(reason) => reason.map(|reason| reason.to_string()),
            ServiceStatus::Online => None,
        };
        if runtime.status != status || runtime.reason != reason {
            runtime.status_changed_at = Some(event.time.timestamp_millis());
        }
        runtime.status = status;
        runtime.reason = reason;
        runtime.restart_count = Some(event.restart_count);
    }
    if let Some(readiness) = &entry.readiness {
        runtime.ready = readiness.ready;
        runtime.readiness_error = readiness.error.clone();
        runtime.readiness_changed_at = Some(readiness.changed_at);
    }
    runtime
}
