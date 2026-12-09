// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Moves Materialize instances off GKE nodes ahead of Compute Engine host
//! maintenance.
//!
//! Some machine types (e.g. Z3 with more than 18 TiB of Local SSD) cannot be
//! live migrated, so host maintenance terminates the VM, and it can stay
//! down for hours. This is not a GKE upgrade, so the node upgrade trigger
//! never sees it. GKE does announce scheduled maintenance days in advance by
//! labelling the node, which is long enough to move the pods with the
//! standard graceful rollout machinery:
//!
//!   * Nodes labelled with a scheduled maintenance time are cordoned, so the
//!     new generation of pods cannot be scheduled onto them.
//!
//!   * Each Materialize instance with environmentd or clusterd pods on those
//!     nodes gets a forced rollout.
//!
//!   * Balancerd and console pods on those nodes are evicted. Nothing drains
//!     the node before the VM is terminated, so they would otherwise all go
//!     down with it.
//!
//!   * Optionally, once a node this module cordoned no longer runs any of
//!     these pods, GKE is asked to perform the maintenance immediately, so the
//!     node is not left cordoned until the scheduled time.
//!
//!   * Nodes this module cordoned are uncordoned once they have rebooted, or
//!     the maintenance was cancelled. The VM restarts in place, so nothing
//!     else would make the node schedulable again.
//!
//! Limitations:
//!
//!   * Uncordoning also undoes a cordon somebody else placed on the node in
//!     the meantime, e.g. a GKE blue-green upgrade or an administrator.
//!
//!   * A rollout that cannot complete before the maintenance starts (e.g. a
//!     `ManuallyPromote` instance nobody promotes, or no capacity for the
//!     new generation) does not protect the instance. It is retried, with a
//!     growing delay.

use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use k8s_openapi::api::core::v1::{Node, Pod};
use kube::{
    Api, Client, ResourceExt,
    api::{EvictParams, ListParams, Patch, PatchParams},
};
use serde_json::json;
use tracing::{debug, info, warn};

use crate::gcp_node_upgrade::{GKE_NODE_POOL_LABEL, instances_on_nodes, maybe_trigger_rollout};

/// Set by GKE, to a Unix timestamp, while host maintenance is scheduled for
/// a node but has not started.
const SCHEDULED_MAINTENANCE_LABEL: &str = "cloud.google.com/scheduled-maintenance-time";

/// Set by GKE while it is stopping workloads for host maintenance.
const ACTIVE_MAINTENANCE_LABEL: &str = "cloud.google.com/active-node-maintenance";

/// Asks GKE to start an already scheduled host maintenance immediately.
const PERFORM_MAINTENANCE_LABEL: &str = "cloud.google.com/perform-maintenance";

/// Label selector matching the pods a rollout does not move: balancerd and
/// console pods, which belong to deployments.
const STATELESS_POD_SELECTOR: &str = "app.kubernetes.io/managed-by=materialize-operator,app.kubernetes.io/name in (balancerd,console)";

/// Marks the nodes cordoned by this module, so that it only ever uncordons
/// nodes it cordoned itself. Its value is the node's boot ID at the time,
/// which is how a reboot is detected.
const CORDONED_ANNOTATION: &str = "materialize.cloud/cordoned-for-host-maintenance";

#[derive(Debug, Clone)]
pub struct Config {
    /// The node pools to watch. When empty, all node pools are watched.
    pub watched_node_pools: Vec<String>,
    /// Whether to ask GKE to start the maintenance of a node as soon as it
    /// no longer runs any Materialize pods.
    pub start_maintenance: bool,
    /// How often to check the nodes.
    pub scan_interval: Duration,
    /// Minimum time between a rollout of an instance being triggered or seen
    /// in progress and the first trigger for that instance.
    pub trigger_cooldown: Duration,
    /// The cooldown before the first retry of a rollout which did not move
    /// an instance's pods. It doubles with each further retry.
    pub retrigger_backoff: Duration,
    pub max_retrigger_backoff: Duration,
    /// How long a node which has not rebooted stays cordoned after GKE stops
    /// reporting maintenance for it. GKE may clear the labels before the VM
    /// goes down, so only after this long is the maintenance assumed to have
    /// been cancelled.
    pub cancelled_maintenance_timeout: Duration,
}

impl Config {
    pub fn new(watched_node_pools: Vec<String>, start_maintenance: bool) -> Self {
        Self {
            watched_node_pools,
            start_maintenance,
            scan_interval: Duration::from_secs(60),
            trigger_cooldown: Duration::from_secs(300),
            retrigger_backoff: Duration::from_secs(60 * 60),
            max_retrigger_backoff: Duration::from_secs(24 * 60 * 60),
            cancelled_maintenance_timeout: Duration::from_secs(2 * 60 * 60),
        }
    }

    fn watches_node(&self, node: &Node) -> bool {
        self.watched_node_pools.is_empty()
            || node
                .labels()
                .get(GKE_NODE_POOL_LABEL)
                .is_some_and(|pool| self.watched_node_pools.contains(pool))
    }

    /// The trigger cooldown for an instance which still has pods on a node
    /// after this module triggered `attempts` rollouts to move them.
    fn cooldown(&self, attempts: u32) -> Duration {
        match attempts {
            0 => self.trigger_cooldown,
            _ => self
                .retrigger_backoff
                .saturating_mul(2u32.saturating_pow(attempts - 1))
                .min(self.max_retrigger_backoff),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NodeState {
    /// Maintenance is scheduled and pods can still be scheduled onto the node.
    NeedsCordon,
    /// Maintenance is scheduled and the node is cordoned.
    Cordoned {
        by_us: bool,
    },
    /// GKE is stopping the workloads of a node we cordoned.
    MaintenanceActive,
    /// GKE no longer reports maintenance for a node we cordoned.
    MaintenanceEnded {
        rebooted: bool,
    },
    Unaffected,
}

fn boot_id(node: &Node) -> &str {
    node.status
        .as_ref()
        .and_then(|status| status.node_info.as_ref())
        .map_or("", |info| &info.boot_id)
}

fn node_state(node: &Node) -> NodeState {
    let labels = node.labels();
    let unschedulable = node
        .spec
        .as_ref()
        .and_then(|spec| spec.unschedulable)
        .unwrap_or(false);
    let cordoned_boot_id = node.annotations().get(CORDONED_ANNOTATION);

    if labels.contains_key(SCHEDULED_MAINTENANCE_LABEL) {
        if unschedulable {
            NodeState::Cordoned {
                by_us: cordoned_boot_id.is_some(),
            }
        } else {
            NodeState::NeedsCordon
        }
    } else if let Some(cordoned_boot_id) = cordoned_boot_id {
        if labels.contains_key(ACTIVE_MAINTENANCE_LABEL) {
            NodeState::MaintenanceActive
        } else {
            NodeState::MaintenanceEnded {
                rebooted: cordoned_boot_id != boot_id(node),
            }
        }
    } else {
        NodeState::Unaffected
    }
}

#[derive(Default)]
struct State {
    /// When a rollout of each instance was last triggered or seen in
    /// progress.
    last_triggered: BTreeMap<(String, String), Instant>,
    /// How many rollouts were triggered to move each instance off each node
    /// it still has pods on.
    attempts: BTreeMap<((String, String), String), u32>,
    /// When each node was first seen in `NodeState::MaintenanceEnded`.
    maintenance_ended_at: BTreeMap<String, Instant>,
}

impl State {
    fn max_attempts(&self, instance: &(String, String), nodes: &BTreeSet<String>) -> u32 {
        nodes
            .iter()
            .filter_map(|node| self.attempts.get(&(instance.clone(), node.clone())))
            .copied()
            .max()
            .unwrap_or(0)
    }
}

/// Runs the GCP host maintenance watcher forever. Errors are logged and
/// retried.
///
/// Never returns. It must only run on the replica holding the leadership
/// lease, since it triggers rollouts.
pub async fn run(client: Client, config: Config) {
    info!(
        watched_node_pools = ?config.watched_node_pools,
        start_maintenance = config.start_maintenance,
        "starting GCP host maintenance watcher",
    );

    let mut scan_interval = tokio::time::interval(config.scan_interval);
    scan_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut state = State::default();
    loop {
        scan_interval.tick().await;
        if let Err(e) = scan(&client, &config, &mut state).await {
            warn!("failed to check nodes for host maintenance: {e:#}");
        }
    }
}

async fn scan(client: &Client, config: &Config, state: &mut State) -> Result<(), anyhow::Error> {
    let node_api: Api<Node> = Api::all(client.clone());
    let nodes = node_api.list(&ListParams::default()).await?;

    let mut cordoned_nodes = BTreeSet::new();
    let mut cordoned_by_us = Vec::new();
    let mut all_cordoned = true;
    let mut maintenance_started = false;
    let mut maintenance_ended = BTreeSet::new();
    for node in &nodes.items {
        if !config.watches_node(node) {
            continue;
        }
        let name = node.name_any();
        let node_state = node_state(node);
        if node_state != NodeState::Unaffected
            && node.labels().contains_key(PERFORM_MAINTENANCE_LABEL)
        {
            maintenance_started = true;
        }
        match node_state {
            NodeState::NeedsCordon => {
                info!(
                    node = name,
                    scheduled_maintenance_time = node.labels().get(SCHEDULED_MAINTENANCE_LABEL),
                    "cordoning node: host maintenance is scheduled",
                );
                match cordon(&node_api, node).await {
                    Ok(()) => {
                        cordoned_nodes.insert(name.clone());
                        cordoned_by_us.push(node);
                    }
                    Err(e) => {
                        warn!(node = name, "failed to cordon node: {e:#}");
                        all_cordoned = false;
                    }
                }
            }
            NodeState::Cordoned { by_us } => {
                cordoned_nodes.insert(name);
                if by_us {
                    cordoned_by_us.push(node);
                }
            }
            NodeState::MaintenanceEnded { rebooted } => {
                let ended_at = *state
                    .maintenance_ended_at
                    .entry(name.clone())
                    .or_insert_with(Instant::now);
                maintenance_ended.insert(name.clone());
                if rebooted || ended_at.elapsed() >= config.cancelled_maintenance_timeout {
                    info!(
                        node = name,
                        rebooted, "uncordoning node: host maintenance is over"
                    );
                    if let Err(e) = uncordon(&node_api, &name).await {
                        warn!(node = name, "failed to uncordon node: {e:#}");
                    }
                }
            }
            NodeState::MaintenanceActive | NodeState::Unaffected => {}
        }
    }
    state
        .maintenance_ended_at
        .retain(|node, _| maintenance_ended.contains(node));

    if !all_cordoned {
        // A rollout now could schedule the new generation onto a node that
        // is also about to go down.
        return Ok(());
    }

    let instances = instances_on_nodes(client, &cordoned_nodes).await?;
    state.attempts.retain(|(instance, node), _| {
        instances
            .get(instance)
            .is_some_and(|nodes| nodes.contains(node))
    });
    let mut occupied_nodes = BTreeSet::new();
    for (instance, nodes) in &instances {
        occupied_nodes.extend(nodes.iter().cloned());
        let (namespace, name) = instance;
        let attempts = state.max_attempts(instance, nodes);
        match maybe_trigger_rollout(
            client,
            config.cooldown(attempts),
            &mut state.last_triggered,
            namespace,
            name,
            nodes,
        )
        .await
        {
            Ok(true) => {
                for node in nodes {
                    *state
                        .attempts
                        .entry((instance.clone(), node.clone()))
                        .or_default() += 1;
                }
            }
            Ok(false) => {}
            Err(e) => warn!(
                namespace,
                name,
                "failed to trigger rollout for instance on nodes with host maintenance scheduled: {e:#}"
            ),
        }
    }

    match evict_stateless_pods(client, &cordoned_nodes).await {
        Ok(nodes) => occupied_nodes.extend(nodes),
        Err(e) => {
            warn!("failed to evict balancerd and console pods: {e:#}");
            return Ok(());
        }
    }

    // One node at a time, since GKE evicts everything else on the node.
    if config.start_maintenance && !maintenance_started {
        let empty_node = cordoned_by_us
            .into_iter()
            .map(|node| node.name_any())
            .find(|name| !occupied_nodes.contains(name));
        if let Some(name) = empty_node {
            info!(
                node = name,
                "starting host maintenance: node runs no Materialize pods"
            );
            if let Err(e) = start_maintenance(&node_api, &name).await {
                warn!(node = name, "failed to start host maintenance: {e:#}");
            }
        }
    }

    Ok(())
}

/// Evicts the balancerd and console pods on the given nodes, and returns the
/// nodes still running any. Their PodDisruptionBudgets refuse evictions that
/// would take down more than one pod of a deployment at a time; those are
/// retried on the next scan.
async fn evict_stateless_pods(
    client: &Client,
    nodes: &BTreeSet<String>,
) -> Result<BTreeSet<String>, kube::Error> {
    let mut occupied_nodes = BTreeSet::new();
    if nodes.is_empty() {
        return Ok(occupied_nodes);
    }
    let pods = Api::<Pod>::all(client.clone())
        .list(&ListParams::default().labels(STATELESS_POD_SELECTOR))
        .await?;
    for pod in pods.items {
        let Some(node_name) = pod.spec.as_ref().and_then(|spec| spec.node_name.clone()) else {
            continue;
        };
        if !nodes.contains(&node_name) {
            continue;
        }
        let name = pod.name_any();
        if pod.metadata.deletion_timestamp.is_none() {
            let pod_api: Api<Pod> =
                Api::namespaced(client.clone(), &pod.namespace().unwrap_or_default());
            match pod_api.evict(&name, &EvictParams::default()).await {
                Ok(_) => info!(
                    pod = name,
                    node = node_name,
                    "evicted pod: host maintenance is scheduled for its node"
                ),
                Err(e) => debug!(
                    pod = name,
                    node = node_name,
                    "could not evict pod yet: {e:#}"
                ),
            }
        }
        occupied_nodes.insert(node_name);
    }
    Ok(occupied_nodes)
}

async fn cordon(node_api: &Api<Node>, node: &Node) -> Result<(), kube::Error> {
    patch_node(
        node_api,
        &node.name_any(),
        json!({
            "metadata": {"annotations": {CORDONED_ANNOTATION: boot_id(node)}},
            "spec": {"unschedulable": true},
        }),
    )
    .await
}

async fn uncordon(node_api: &Api<Node>, name: &str) -> Result<(), kube::Error> {
    // The perform-maintenance label is removed too. Left behind, it could
    // start the node's next maintenance before its pods have been moved.
    patch_node(
        node_api,
        name,
        json!({
            "metadata": {
                "annotations": {CORDONED_ANNOTATION: null},
                "labels": {PERFORM_MAINTENANCE_LABEL: null},
            },
            "spec": {"unschedulable": null},
        }),
    )
    .await
}

async fn start_maintenance(node_api: &Api<Node>, name: &str) -> Result<(), kube::Error> {
    patch_node(
        node_api,
        name,
        json!({"metadata": {"labels": {PERFORM_MAINTENANCE_LABEL: "true"}}}),
    )
    .await
}

async fn patch_node(
    node_api: &Api<Node>,
    name: &str,
    patch: serde_json::Value,
) -> Result<(), kube::Error> {
    node_api
        .patch(name, &PatchParams::default(), &Patch::Merge(patch))
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use k8s_openapi::api::core::v1::{NodeSpec, NodeStatus, NodeSystemInfo};
    use kube::api::ObjectMeta;

    use super::*;

    const BOOT_ID: &str = "boot-1";

    fn node(labels: &[&str], cordoned_boot_id: Option<&str>, unschedulable: bool) -> Node {
        Node {
            metadata: ObjectMeta {
                labels: Some(
                    labels
                        .iter()
                        .map(|key| ((*key).to_owned(), "value".to_owned()))
                        .collect(),
                ),
                annotations: Some(
                    cordoned_boot_id
                        .into_iter()
                        .map(|boot_id| (CORDONED_ANNOTATION.to_owned(), boot_id.to_owned()))
                        .collect(),
                ),
                ..Default::default()
            },
            spec: Some(NodeSpec {
                unschedulable: Some(unschedulable),
                ..Default::default()
            }),
            status: Some(NodeStatus {
                node_info: Some(NodeSystemInfo {
                    boot_id: BOOT_ID.to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
    }

    #[mz_ore::test]
    fn test_node_state() {
        for (labels, cordoned_boot_id, unschedulable, expected) in [
            (vec![], None, false, NodeState::Unaffected),
            // A node cordoned by somebody else for another reason.
            (vec![], None, true, NodeState::Unaffected),
            (
                vec![SCHEDULED_MAINTENANCE_LABEL],
                None,
                false,
                NodeState::NeedsCordon,
            ),
            (
                vec![SCHEDULED_MAINTENANCE_LABEL],
                None,
                true,
                NodeState::Cordoned { by_us: false },
            ),
            (
                vec![SCHEDULED_MAINTENANCE_LABEL],
                Some(BOOT_ID),
                true,
                NodeState::Cordoned { by_us: true },
            ),
            // Somebody uncordoned a node we had cordoned.
            (
                vec![SCHEDULED_MAINTENANCE_LABEL],
                Some(BOOT_ID),
                false,
                NodeState::NeedsCordon,
            ),
            (
                vec![ACTIVE_MAINTENANCE_LABEL],
                Some(BOOT_ID),
                true,
                NodeState::MaintenanceActive,
            ),
            // The labels are gone but the node has not gone down (yet).
            (
                vec![],
                Some(BOOT_ID),
                true,
                NodeState::MaintenanceEnded { rebooted: false },
            ),
            (
                vec![],
                Some("boot-0"),
                true,
                NodeState::MaintenanceEnded { rebooted: true },
            ),
        ] {
            assert_eq!(
                node_state(&node(&labels, cordoned_boot_id, unschedulable)),
                expected,
                "labels: {labels:?}, cordoned_boot_id: {cordoned_boot_id:?}, unschedulable: {unschedulable}"
            );
        }
    }

    #[mz_ore::test]
    fn test_watches_node() {
        let mut in_pool = node(&[], None, false);
        in_pool
            .labels_mut()
            .insert(GKE_NODE_POOL_LABEL.to_owned(), "materialize".to_owned());
        let no_pool = node(&[], None, false);

        let config = Config::new(vec!["materialize".into()], true);
        assert!(config.watches_node(&in_pool));
        assert!(!config.watches_node(&no_pool));

        let config = Config::new(vec![], true);
        assert!(config.watches_node(&in_pool));
        assert!(config.watches_node(&no_pool));
    }

    #[mz_ore::test]
    fn test_max_attempts() {
        let instance = ("ns".to_owned(), "mz".to_owned());
        let mut state = State::default();
        state
            .attempts
            .insert((instance.clone(), "stuck-node".to_owned()), 2);

        let nodes = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        assert_eq!(state.max_attempts(&instance, &nodes(&["stuck-node"])), 2);
        assert_eq!(
            state.max_attempts(&instance, &nodes(&["stuck-node", "new-node"])),
            2
        );
        // Pods on a newly cordoned node are not a failed rollout.
        assert_eq!(state.max_attempts(&instance, &nodes(&["new-node"])), 0);
    }

    #[mz_ore::test]
    fn test_cooldown() {
        let config = Config::new(vec![], false);
        assert_eq!(config.cooldown(0), config.trigger_cooldown);
        assert_eq!(config.cooldown(1), config.retrigger_backoff);
        assert_eq!(config.cooldown(3), config.retrigger_backoff * 4);
        assert_eq!(config.cooldown(u32::MAX), config.max_retrigger_backoff);
    }
}
