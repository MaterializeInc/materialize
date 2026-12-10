// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Reconciler for Materialize resources.
//!
//! Each reconcile takes one step of a state machine. A step's status write
//! is its last effect, so a step that fails partway is planned again from the
//! same status, and every action has to be idempotent.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context as _;
use http::HeaderValue;
use k8s_controller::{
    Outcome, TraceMetadata,
    events::{Event, EventType},
};
use k8s_openapi::{
    api::core::v1::{Affinity, Probe, ResourceRequirements, Secret, Toleration},
    apimachinery::pkg::apis::meta::v1::{Condition, Time},
    jiff::{SignedDuration, Timestamp},
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{ListParams, PostParams},
    runtime::controller::Action,
};
use tracing::{debug, trace, warn};
use uuid::Uuid;

use crate::{
    Error,
    controller::materialize::generation::V161,
    k8s::{apply_resource, delete_resource},
    matching_image_from_environmentd_image_ref,
    metrics::Metrics,
    parse_image_tag,
    tls::{DefaultCertificateSpecs, issuer_ref_defined, resolved_dns_names},
};
use mz_cloud_provider::CloudProvider;
use mz_cloud_resources::crd::{
    ManagedResource,
    balancer::v1alpha1::{Balancer, BalancerSpec},
    console::v1alpha1::{BalancerdRef, Console, ConsoleSpec, HttpConnectionScheme},
    materialize::LAST_KNOWN_RESOURCE_ID_ANNOTATION,
    materialize::v1alpha1::{Materialize, MaterializeStatus},
    materialize::{
        CandidateTearDownReason, MaterializePhase, MaterializeRolloutStrategy, RolloutStatus,
    },
};
use mz_license_keys::validate;
use mz_orchestrator_kubernetes::KubernetesImagePullPolicy;
use mz_orchestrator_tracing::TracingCliArgs;
use mz_ore::{cast::CastFrom, cli::KeyValueArg, instrument};

pub mod generation;
pub mod global;
pub mod teleport;

/// The name identifying this controller in its reconciliation metrics and in
/// the reporter of the events it publishes.
pub const CONTROLLER_NAME: &str = "materialize";

#[derive(Clone)]
pub struct Config {
    pub cloud_provider: CloudProvider,
    pub region: String,
    pub create_balancers: bool,
    pub create_console: bool,
    pub helm_chart_version: Option<String>,
    pub secrets_controller: String,
    pub collect_pod_metrics: bool,
    pub enable_prometheus_scrape_annotations: bool,

    pub segment_api_key: Option<String>,
    pub segment_client_side: bool,

    pub console_image_tag_default: String,
    pub console_image_tag_map: Vec<KeyValueArg<String, String>>,

    pub aws_account_id: Option<String>,
    pub environmentd_iam_role_arn: Option<String>,
    pub environmentd_connection_role_arn: Option<String>,
    pub aws_secrets_controller_tags: Vec<String>,
    pub environmentd_availability_zones: Option<Vec<String>>,

    pub ephemeral_volume_class: Option<String>,
    pub scheduler_name: Option<String>,
    pub enable_security_context: bool,
    /// Whether to run environmentd and clusterd pods in a Kubernetes user
    /// namespace (`hostUsers: false`).
    pub enable_user_namespaces: bool,
    pub enable_internal_statement_logging: bool,
    pub statement_logging_max_sample_rate: Option<f64>,
    pub statement_logging_target_data_rate: Option<usize>,

    pub orchestratord_pod_selector_labels: Vec<KeyValueArg<String, String>>,
    pub environmentd_node_selector: Vec<KeyValueArg<String, String>>,
    pub environmentd_affinity: Option<Affinity>,
    pub environmentd_tolerations: Option<Vec<Toleration>>,
    pub environmentd_default_resources: Option<ResourceRequirements>,
    /// Overlaid onto the built-in environmentd readiness probe. See
    /// `generation::environmentd_probe` for the overlay semantics.
    pub environmentd_default_readiness_probe: Option<Probe>,
    /// Overlaid onto the built-in environmentd liveness probe. See
    /// `generation::environmentd_probe` for the overlay semantics.
    pub environmentd_default_liveness_probe: Option<Probe>,
    /// Overlaid onto the built-in environmentd probe to form the startup
    /// probe. See `generation::environmentd_probe` for the overlay semantics.
    pub environmentd_default_startup_probe: Option<Probe>,
    /// The name of a `PriorityClass` to assign to environmentd pods, if any.
    pub environmentd_priority_class_name: Option<String>,
    pub clusterd_node_selector: Vec<KeyValueArg<String, String>>,
    pub clusterd_affinity: Option<Affinity>,
    pub clusterd_tolerations: Option<Vec<Toleration>>,
    /// The name of a `PriorityClass` to assign to clusterd pods, if any.
    pub clusterd_priority_class_name: Option<String>,
    pub image_pull_policy: KubernetesImagePullPolicy,
    pub network_policies_internal_enabled: bool,
    pub network_policies_ingress_enabled: bool,
    pub network_policies_ingress_cidrs: Vec<String>,
    pub network_policies_egress_enabled: bool,
    pub network_policies_egress_cidrs: Vec<String>,

    pub environmentd_cluster_replica_sizes: Option<String>,
    pub bootstrap_default_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_system_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_probe_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_support_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_catalog_server_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_analytics_cluster_replica_size: Option<String>,
    pub bootstrap_builtin_system_cluster_replication_factor: Option<u32>,
    pub bootstrap_builtin_probe_cluster_replication_factor: Option<u32>,
    pub bootstrap_builtin_support_cluster_replication_factor: Option<u32>,
    pub bootstrap_builtin_analytics_cluster_replication_factor: Option<u32>,

    pub environmentd_allowed_origins: Vec<HeaderValue>,
    pub internal_console_proxy_url: String,

    pub environmentd_sql_port: u16,
    pub environmentd_http_port: u16,
    pub environmentd_internal_sql_port: u16,
    pub environmentd_internal_http_port: u16,
    pub environmentd_internal_persist_pubsub_port: u16,

    pub default_certificate_specs: DefaultCertificateSpecs,

    pub disable_license_key_checks: bool,
    pub disable_database_network_policies: bool,

    pub tracing: TracingCliArgs,
    pub orchestratord_namespace: String,

    pub teleport: Option<teleport::TeleportConfig>,
}

/// The single action a reconcile takes.
#[derive(Debug, PartialEq)]
enum Step {
    RecordIdleStatus {
        up_to_date: bool,
    },
    /// Apply the balancer and the console.
    ReconcileIdle,
    /// The spec asks for an upgrade outside the upgrade window.
    RefuseUpgrade {
        timeout_in: Option<Duration>,
    },
    /// Record the rollout in the status, ahead of applying anything, so a
    /// candidate never exists without a status referencing it.
    BeginRollout,
    TearDownActiveGeneration,
    ApplyCandidate,
    AwaitCandidate,
    AwaitPromotion {
        timeout_in: Option<Duration>,
    },
    /// Record the teardown in the status, ahead of deleting anything. If the
    /// spec changed back mid-teardown, `AwaitCandidate` would otherwise wait
    /// indefinitely for a deleted candidate.
    BeginTearDownCandidate(CandidateTearDownReason),
    TearDownCandidate(CandidateTearDownReason),
    /// Record that the rollout now runs for the spec's `requestRollout`.
    RecordRolloutRequest,
    Promote,
    TearDownPreviousGeneration,
}

/// What one reconcile observed, gathered up front so that [`plan_step`] stays
/// pure.
struct Observed {
    now: Timestamp,
    /// The hash of the resources the spec produces for the active generation.
    active_hash: String,
    /// The hash of the resources the spec produces for the candidate
    /// generation.
    candidate_hash: String,
}

impl Observed {
    /// Whether the spec differs from the active generation that `status`
    /// records.
    fn has_changes(&self, status: &MaterializeStatus) -> bool {
        status.resources_hash != self.active_hash
    }
}

fn plan_step(mz: &Materialize, status: &MaterializeStatus, observed: &Observed) -> Step {
    let has_changes = observed.has_changes(status);
    let rollout_wanted = has_changes && mz.rollout_requested();
    match status.rollout.as_ref() {
        Some(rollout) => {
            plan_with_preexisting_rollout(mz, status, rollout, rollout_wanted, observed)
        }
        // A phase without a rollout has nothing to resume.
        None => {
            plan_without_preexisting_rollout(mz, status, has_changes, rollout_wanted, observed.now)
        }
    }
}

fn plan_with_preexisting_rollout(
    mz: &Materialize,
    status: &MaterializeStatus,
    rollout: &RolloutStatus,
    rollout_wanted: bool,
    observed: &Observed,
) -> Step {
    let interruption = || plan_interruption(mz, status, rollout, rollout_wanted, observed);
    match status.phase.unwrap_or_default() {
        // No step writes an `Idle` phase together with a rollout. Cancel the
        // rollout so a candidate cannot keep running under an idle status.
        MaterializePhase::Idle => Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
        // The candidate may already be deleted, so the teardown completes
        // whatever the spec says now. A missing reason defaults to `Restart`,
        // the only one that is safe with no active generation.
        MaterializePhase::TearingDownCandidate => Step::TearDownCandidate(
            rollout
                .candidate_tear_down_reason
                .unwrap_or(CandidateTearDownReason::Restart),
        ),
        // Past the point of no return. The candidate may already be the
        // leader, so the rollout completes whatever the spec says now.
        MaterializePhase::Promoting => Step::Promote,
        MaterializePhase::TearingDownPreviousGeneration => Step::TearDownPreviousGeneration,
        MaterializePhase::TearingDownActiveGeneration => {
            interruption().unwrap_or(Step::TearDownActiveGeneration)
        }
        MaterializePhase::ApplyingCandidate => interruption().unwrap_or(Step::ApplyCandidate),
        MaterializePhase::AwaitingCandidate => interruption().unwrap_or(Step::AwaitCandidate),
        MaterializePhase::ReadyToPromote => interruption().unwrap_or_else(|| {
            if should_await_manual_promotion(mz) {
                Step::AwaitPromotion {
                    timeout_in: rollout_timeout_in(mz, status, rollout, observed.now),
                }
            } else {
                Step::AwaitCandidate
            }
        }),
    }
}

/// What keeps a rollout that is not yet promoting from advancing, if
/// anything. The checks are in priority order.
fn plan_interruption(
    mz: &Materialize,
    status: &MaterializeStatus,
    rollout: &RolloutStatus,
    rollout_wanted: bool,
    observed: &Observed,
) -> Option<Step> {
    // Cancelling a rollout that has no active generation would leave nothing
    // running, so it carries on with whatever the spec says now.
    let has_active_generation = status.has_active_generation();
    let timeout_in = rollout_timeout_in(mz, status, rollout, observed.now);
    let timed_out = timeout_in.is_some_and(|timeout_in| timeout_in.is_zero());
    let candidate_changed = rollout.resources_hash != observed.candidate_hash;

    if has_active_generation && !rollout_wanted {
        return Some(Step::BeginTearDownCandidate(
            CandidateTearDownReason::Reverted,
        ));
    }
    if timed_out {
        return Some(Step::BeginTearDownCandidate(
            CandidateTearDownReason::TimedOut,
        ));
    }
    if !mz.within_upgrade_window() {
        return Some(if has_active_generation && candidate_changed {
            // The candidate is for an earlier spec and the spec that replaced
            // it cannot roll out, so nothing is left to wait for. Idle then
            // reports the refusal.
            Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted)
        } else {
            Step::RefuseUpgrade { timeout_in }
        });
    }
    if candidate_changed
        || !same_behavior_before_promotion(&rollout.strategy, &mz.spec.rollout_strategy)
    {
        // The candidate is torn down before the rollout begins again, so
        // that `started_at` is always the age of the candidate that exists.
        return Some(Step::BeginTearDownCandidate(
            CandidateTearDownReason::Restart,
        ));
    }
    if rollout.request != mz.requested_reconciliation_id() {
        // The candidate is already what the new request asks for.
        return Some(Step::RecordRolloutRequest);
    }
    None
}

/// Whether a ready candidate waits for `forcePromote` before it is promoted.
fn should_await_manual_promotion(mz: &Materialize) -> bool {
    mz.spec.rollout_strategy == MaterializeRolloutStrategy::ManuallyPromote
        && !mz.should_force_promote()
}

fn same_behavior_before_promotion(
    started_under: &MaterializeRolloutStrategy,
    current: &MaterializeRolloutStrategy,
) -> bool {
    started_under == current
        || matches!(
            (started_under, current),
            (
                MaterializeRolloutStrategy::WaitUntilReady,
                MaterializeRolloutStrategy::ManuallyPromote
            ) | (
                MaterializeRolloutStrategy::ManuallyPromote,
                MaterializeRolloutStrategy::WaitUntilReady
            )
        )
}

fn plan_without_preexisting_rollout(
    mz: &Materialize,
    status: &MaterializeStatus,
    has_changes: bool,
    rollout_wanted: bool,
    now: Timestamp,
) -> Step {
    // Waiting for a request with no active generation would leave nothing
    // running.
    if rollout_wanted || !status.has_active_generation() {
        return if mz.within_upgrade_window() {
            Step::BeginRollout
        } else {
            Step::RefuseUpgrade { timeout_in: None }
        };
    }
    let up_to_date = !has_changes;
    let idle = idle_status(mz, status.clone(), up_to_date, now);
    // A `RecordIdleStatus` that wrote nothing would be planned again on every
    // reconcile, and `ReconcileIdle` would never run.
    if would_change_status(mz, &idle) {
        Step::RecordIdleStatus { up_to_date }
    } else {
        Step::ReconcileIdle
    }
}

/// Whether writing `status` would change the stored status of `mz`.
fn would_change_status(mz: &Materialize, status: &MaterializeStatus) -> bool {
    mz.status
        .as_ref()
        .is_none_or(|current| current.needs_update(status))
}

/// `status` after going idle. `up_to_date` is whether the spec matches the
/// active generation.
fn idle_status(
    mz: &Materialize,
    status: MaterializeStatus,
    up_to_date: bool,
    now: Timestamp,
) -> MaterializeStatus {
    let active_generation = status.active_generation;
    let mut next_status = MaterializeStatus {
        phase: Some(MaterializePhase::Idle),
        // The conversion to v1 derives a missing hash from
        // `last_completed_rollout_request`. A stored hash takes precedence
        // over that, and would be stale.
        last_completed_rollout_hash: None,
        ..status
    };
    if up_to_date {
        // A rollout requested with nothing to roll out completes as a no-op.
        if mz.conditions_need_update()
            || mz.rollout_requested()
            || find_up_to_date_condition(&next_status.conditions)
                .is_some_and(|condition| condition.status != "True")
        {
            next_status.conditions = up_to_date_condition(
                mz,
                now,
                "True",
                "Applied",
                format!("No changes found from generation {active_generation}"),
            );
        }
        next_status.last_completed_rollout_request = mz.requested_reconciliation_id();
    } else if mz.conditions_need_update()
        || find_up_to_date_condition(&next_status.conditions)
            .is_some_and(|condition| condition.status == "True")
    {
        next_status.conditions = up_to_date_condition(
            mz,
            now,
            "False",
            "WaitingForApproval",
            format!(
                "Changes detected, waiting for approval for generation {}",
                active_generation + 1
            ),
        );
    }
    next_status
}

/// `status` with a new rollout to the candidate generation recorded.
fn begin_rollout_status(
    mz: &Materialize,
    status: MaterializeStatus,
    candidate_hash: String,
    now: Timestamp,
) -> MaterializeStatus {
    let candidate_generation = status.active_generation + 1;
    let should_tear_down_active =
        mz.spec.rollout_strategy == MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime;
    MaterializeStatus {
        phase: Some(if should_tear_down_active {
            MaterializePhase::TearingDownActiveGeneration
        } else {
            MaterializePhase::ApplyingCandidate
        }),
        // Cleared before the active generation is torn down. If the
        // teardown's status write failed, a reverted spec would match the
        // stale hash and report up to date with nothing running.
        resources_hash: if should_tear_down_active {
            String::new()
        } else {
            status.resources_hash.clone()
        },
        rollout: Some(RolloutStatus {
            generation: candidate_generation,
            request: mz.requested_reconciliation_id(),
            environmentd_image_ref: mz.spec.environmentd_image_ref.clone(),
            resources_hash: candidate_hash,
            strategy: mz.spec.rollout_strategy.clone(),
            started_at: Time(now),
            candidate_tear_down_reason: None,
        }),
        conditions: applying_condition(mz, now, candidate_generation),
        ..status
    }
}

/// `status` once the candidate is ready, whether it was still awaited or
/// already parked at `ReadyToPromote`.
fn candidate_ready_status(
    mz: &Materialize,
    status: MaterializeStatus,
    now: Timestamp,
) -> MaterializeStatus {
    let candidate_generation = status.active_generation + 1;
    if should_await_manual_promotion(mz) {
        MaterializeStatus {
            phase: Some(MaterializePhase::ReadyToPromote),
            conditions: ready_to_promote_condition(mz, now, candidate_generation),
            ..status
        }
    } else {
        // Once this status is written, the rollout must promote without
        // taking other actions.
        MaterializeStatus {
            phase: Some(MaterializePhase::Promoting),
            conditions: up_to_date_condition(
                mz,
                now,
                "Unknown",
                "Promoting",
                format!("Attempting to promote generation {candidate_generation}"),
            ),
            ..status
        }
    }
}

/// `status` after the candidate was torn down for `reason`.
fn candidate_torn_down_status(
    mz: &Materialize,
    status: MaterializeStatus,
    reason: CandidateTearDownReason,
    observed: &Observed,
) -> MaterializeStatus {
    let now = observed.now;
    let active_generation = status.active_generation;
    let candidate_generation = active_generation + 1;
    let up_to_date = !observed.has_changes(&status);
    let rollout = status.rollout.clone();
    let idle = MaterializeStatus {
        phase: Some(MaterializePhase::Idle),
        rollout: None,
        last_completed_rollout_hash: None,
        ..status
    };
    match reason {
        // The spec may have changed since the teardown began, so the new
        // rollout is begun from `Idle`, which checks that it is still wanted
        // and within the upgrade window.
        CandidateTearDownReason::Restart => idle,
        CandidateTearDownReason::TimedOut => MaterializeStatus {
            // Completing the request the rollout was started for keeps it
            // from being retried, and leaves a newer one in the spec pending.
            last_completed_rollout_request: rollout
                .expect("planned from a rollout in flight")
                .request,
            conditions: up_to_date_condition(
                mz,
                now,
                "False",
                "RolloutTimeout",
                format!(
                    "Cancelled rollout to generation \
                     {candidate_generation} after it \
                     exceeded the rollout timeout of {}",
                    humantime::format_duration(mz.rollout_request_timeout()),
                ),
            ),
            ..idle
        },
        // The spec may have changed since the teardown began. A request is
        // completed only if the spec matches the active generation, so that a
        // rollout requested in the meantime is begun from `Idle`.
        CandidateTearDownReason::Reverted if up_to_date => MaterializeStatus {
            last_completed_rollout_request: mz.requested_reconciliation_id(),
            conditions: up_to_date_condition(
                mz,
                now,
                "True",
                "Applied",
                format!("No changes found from generation {active_generation}"),
            ),
            ..idle
        },
        CandidateTearDownReason::Reverted => MaterializeStatus {
            conditions: up_to_date_condition(
                mz,
                now,
                "False",
                "WaitingForApproval",
                format!(
                    "Changes detected, waiting for approval for generation {candidate_generation}"
                ),
            ),
            ..idle
        },
    }
}

/// How long until `rollout` exceeds the rollout request timeout. Zero if it
/// already has, `None` if it never will.
fn rollout_timeout_in(
    mz: &Materialize,
    status: &MaterializeStatus,
    rollout: &RolloutStatus,
    now: Timestamp,
) -> Option<Duration> {
    // A rollout with no active generation is never cancelled, see
    // `plan_interruption`.
    if !status.has_active_generation() {
        return None;
    }
    // A force-promoting rollout is about to promote, so it is not cancelled.
    // One refused for being outside the upgrade window cannot promote, and
    // would otherwise keep its candidate and the candidate's read holds
    // forever.
    if mz.should_force_promote() && mz.within_upgrade_window() {
        return None;
    }
    let timeout = SignedDuration::try_from(mz.rollout_request_timeout()).ok()?;
    let remaining = timeout.checked_sub(now.duration_since(rollout.started_at.0))?;
    Some(Duration::try_from(remaining).unwrap_or(Duration::ZERO))
}

/// Stands in for the hash of an active generation whose hash was not
/// recorded. It is not hex, so it never equals a generated hash.
const UNKNOWN_RESOURCES_HASH: &str = "unknown";

/// `status`, with `phase` and `rollout` derived from the `UpToDate` condition
/// if the status was written before `phase` existed.
fn current_status(mz: &Materialize, mut status: MaterializeStatus) -> MaterializeStatus {
    if status.phase.is_some() {
        return status;
    }
    let condition = find_up_to_date_condition(&status.conditions);
    // An orchestratord from before `phase` existed cleared the hash when a
    // rollout began, while the active generation kept running. An empty hash
    // now reads as no active generation, and would begin a rollout nobody
    // requested.
    //
    // The hash stays empty where there might really be no active generation:
    // before the first rollout completes, and under
    // `ImmediatelyPromoteCausingDowntime` while applying, when the active
    // generation might already be torn down.
    let first_rollout_completed = status.active_generation > 0;
    let active_generation_might_be_torn_down = mz.spec.rollout_strategy
        == MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime
        && condition.is_some_and(|condition| condition.reason == "Applying");
    if status.resources_hash.is_empty()
        && first_rollout_completed
        && !active_generation_might_be_torn_down
    {
        status.resources_hash = UNKNOWN_RESOURCES_HASH.into();
    }
    // An orchestratord from before `phase` existed stored the candidate's
    // hash in `resources_hash` once the candidate was ready, and no hash
    // while it was being applied. The empty rollout hash for `Applying` makes
    // `plan_step` begin that rollout again.
    let rollout_in_flight = condition.and_then(|condition| {
        let (phase, resources_hash) = match condition.reason.as_str() {
            "Applying" => (MaterializePhase::ApplyingCandidate, String::new()),
            "ReadyToPromote" => (
                MaterializePhase::ReadyToPromote,
                status.resources_hash.clone(),
            ),
            "Promoting" => (MaterializePhase::Promoting, status.resources_hash.clone()),
            _ => return None,
        };
        Some((
            phase,
            resources_hash,
            condition.last_transition_time.clone(),
        ))
    });
    let Some((phase, resources_hash, started_at)) = rollout_in_flight else {
        status.phase = Some(MaterializePhase::Idle);
        return status;
    };
    status.rollout = Some(RolloutStatus {
        generation: status.active_generation + 1,
        request: mz.requested_reconciliation_id(),
        environmentd_image_ref: mz.spec.environmentd_image_ref.clone(),
        resources_hash,
        strategy: mz.spec.rollout_strategy.clone(),
        started_at,
        candidate_tear_down_reason: None,
    });
    status.phase = Some(phase);
    status
}

fn find_up_to_date_condition(conditions: &[Condition]) -> Option<&Condition> {
    conditions
        .iter()
        .find(|condition| condition.type_ == "UpToDate")
}

fn up_to_date_condition(
    mz: &Materialize,
    now: Timestamp,
    status: &str,
    reason: &str,
    message: String,
) -> Vec<Condition> {
    vec![Condition {
        type_: "UpToDate".into(),
        status: status.into(),
        last_transition_time: Time(mz.up_to_date_transition_time(status, now)),
        message,
        observed_generation: mz.meta().generation,
        reason: reason.into(),
    }]
}

fn applying_condition(
    mz: &Materialize,
    now: Timestamp,
    candidate_generation: u64,
) -> Vec<Condition> {
    up_to_date_condition(
        mz,
        now,
        "Unknown",
        "Applying",
        format!("Applying changes for generation {candidate_generation}"),
    )
}

fn ready_to_promote_condition(
    mz: &Materialize,
    now: Timestamp,
    candidate_generation: u64,
) -> Vec<Condition> {
    up_to_date_condition(
        mz,
        now,
        "Unknown",
        "ReadyToPromote",
        format!("Ready to promote generation {candidate_generation}"),
    )
}

/// `status`'s conditions for a step that keeps its phase, observed at the
/// spec's current generation. `replacement` takes the place of a
/// `FailedDeploy`, which would otherwise outlive the failure until the phase
/// changes.
fn refreshed_conditions(
    mz: &Materialize,
    status: &MaterializeStatus,
    replacement: Vec<Condition>,
) -> Vec<Condition> {
    let failed = find_up_to_date_condition(&status.conditions)
        .is_some_and(|condition| condition.reason == "FailedDeploy");
    if failed {
        return replacement;
    }
    let mut conditions = status.conditions.clone();
    for condition in &mut conditions {
        condition.observed_generation = mz.meta().generation;
    }
    conditions
}

pub struct Context {
    config: Config,
    metrics: Arc<Metrics>,
    needs_update: Arc<Mutex<BTreeSet<String>>>,
}

impl Context {
    pub fn new(config: Config, metrics: Arc<Metrics>) -> Self {
        if config.cloud_provider == CloudProvider::Aws {
            assert!(
                config.aws_account_id.is_some(),
                "--aws-account-id is required when using --cloud-provider=aws"
            );
        }

        Self {
            config,
            metrics,
            needs_update: Default::default(),
        }
    }

    fn set_needs_update(&self, mz: &Materialize, needs_update: bool) {
        let mut needs_update_set = self.needs_update.lock().unwrap();
        if needs_update {
            needs_update_set.insert(mz.name_unchecked());
        } else {
            needs_update_set.remove(&mz.name_unchecked());
        }
        self.metrics
            .environmentd_needs_update
            .set(u64::cast_from(needs_update_set.len()));
    }

    /// Writes `status`, if it differs from the current status in anything but
    /// its timestamps, and publishes the `UpToDate` condition as an event if
    /// the write changed it.
    async fn update_status(
        &self,
        metadata: &TraceMetadata,
        mz_api: &Api<Materialize>,
        mz: &Materialize,
        status: MaterializeStatus,
    ) -> Result<(), kube::Error> {
        if !would_change_status(mz, &status) {
            return Ok(());
        }

        let unchanged = |current: &Condition, new: &Condition| {
            let mut current = current.clone();
            current.last_transition_time = new.last_transition_time.clone();
            current == *new
        };
        let current = mz
            .status
            .as_ref()
            .and_then(|mz_status| find_up_to_date_condition(&mz_status.conditions));
        let condition = find_up_to_date_condition(&status.conditions)
            .filter(|new| !current.is_some_and(|current| unchanged(current, new)))
            .cloned();

        let mut new_mz = mz.clone();
        new_mz.status = Some(status);
        mz_api
            .replace_status(&mz.name_unchecked(), &PostParams::default(), &new_mz)
            .await?;

        if let Some(condition) = condition {
            metadata
                .publish_event(Event {
                    type_: transition_event_type(&condition),
                    reason: condition.reason,
                    action: "Reconcile".into(),
                    note: Some(condition.message),
                    related: None,
                })
                .await;
        }

        Ok(())
    }

    async fn apply_global_resources(
        &self,
        metadata: &TraceMetadata,
        client: &Client,
        mz: &Materialize,
    ) -> Result<(), Error> {
        let step = metadata.step("global_resources");
        global::Resources::new(&self.config, mz)?
            .apply(client, &mz.namespace())
            .await?;
        step.finish(Outcome::Completed);
        Ok(())
    }

    /// Deletes `generation`'s resources, releasing the read holds its
    /// environmentd was keeping.
    async fn teardown_generation(
        &self,
        metadata: &TraceMetadata,
        client: &Client,
        mz: &Materialize,
        generation: u64,
    ) -> Result<(), Error> {
        let step = metadata.step("teardown_generation");
        generation::Resources::teardown_generation(client, mz, generation).await?;
        step.finish(Outcome::Completed);
        Ok(())
    }

    /// Reports `error`, from applying or checking on the candidate
    /// generation, in the `UpToDate` condition. The phase is kept, so the
    /// next reconcile retries.
    async fn fail_deploy(
        &self,
        metadata: &TraceMetadata,
        mz_api: &Api<Materialize>,
        mz: &Materialize,
        status: MaterializeStatus,
        now: Timestamp,
        error: Error,
    ) -> Error {
        let generation = status.active_generation + 1;
        let failed = MaterializeStatus {
            conditions: up_to_date_condition(
                mz,
                now,
                "False",
                "FailedDeploy",
                format!("Failed to apply changes for generation {generation}: {error}"),
            ),
            ..status
        };
        match self.update_status(metadata, mz_api, mz, failed).await {
            Ok(()) => error,
            Err(status_error) => {
                warn!("failed to report deploy error for generation {generation}: {error}");
                status_error.into()
            }
        }
    }

    async fn sync_balancer(
        &self,
        metadata: &TraceMetadata,
        client: &Client,
        mz: &Materialize,
        resource_id: &str,
    ) -> Result<Option<Action>, Error> {
        let balancer_api: Api<Balancer> = Api::namespaced(client.clone(), &mz.namespace());
        let step = metadata.step("balancer");
        if !self.config.create_balancers {
            delete_resource(&balancer_api, &mz.name_unchecked()).await?;
            step.finish(Outcome::Skipped);
            return Ok(None);
        }
        let balancer = Balancer {
            metadata: mz.managed_resource_meta(mz.name_unchecked()),
            spec: BalancerSpec {
                balancerd_image_ref: matching_image_from_environmentd_image_ref(
                    mz.active_environmentd_image_ref(),
                    "balancerd",
                    None,
                ),
                resource_requirements: mz.spec.balancerd_resource_requirements.clone(),
                configmap_name: mz.spec.balancerd_configmap_name.clone(),
                replicas: Some(mz.balancerd_replicas()),
                externally_scaled: mz.spec.balancerd_externally_scaled,
                external_certificate_spec: mz.spec.balancerd_external_certificate_spec.clone(),
                internal_certificate_spec: mz.spec.internal_certificate_spec.clone(),
                pod_annotations: mz.spec.pod_annotations.clone(),
                pod_labels: mz.spec.pod_labels.clone(),
                static_routing: Some(
                    mz_cloud_resources::crd::balancer::v1alpha1::StaticRoutingConfig {
                        environmentd_namespace: mz.namespace(),
                        environmentd_service_name: mz.environmentd_service_name(),
                    },
                ),
                frontegg_routing: None,
                resource_id: Some(resource_id.to_owned()),
            },
            status: None,
        };
        let balancer = apply_resource(&balancer_api, &balancer).await?;
        let result = wait_for_balancer(&balancer);
        step.finish_with(&result);
        result
    }

    async fn sync_console(
        &self,
        metadata: &TraceMetadata,
        client: &Client,
        mz: &Materialize,
        resource_id: &str,
    ) -> Result<(), Error> {
        let console_api: Api<Console> = Api::namespaced(client.clone(), &mz.namespace());
        let step = metadata.step("console");
        if !self.config.create_console {
            delete_resource(&console_api, &mz.name_unchecked()).await?;
            step.finish(Outcome::Skipped);
            return Ok(());
        }
        let active_environmentd_image_ref = mz.active_environmentd_image_ref();
        let environmentd_image_tag =
            parse_image_tag(active_environmentd_image_ref).unwrap_or("latest");
        let console_image_tag = self
            .config
            .console_image_tag_map
            .iter()
            .find(|kv| kv.key == environmentd_image_tag)
            .map(|kv| kv.value.clone())
            .unwrap_or_else(|| self.config.console_image_tag_default.clone());
        let console = Console {
            metadata: mz.managed_resource_meta(mz.name_unchecked()),
            spec: ConsoleSpec {
                console_image_ref: matching_image_from_environmentd_image_ref(
                    active_environmentd_image_ref,
                    "console",
                    Some(&console_image_tag),
                ),
                resource_requirements: mz.spec.console_resource_requirements.clone(),
                replicas: Some(mz.console_replicas()),
                external_certificate_spec: mz.spec.console_external_certificate_spec.clone(),
                pod_annotations: mz.spec.pod_annotations.clone(),
                pod_labels: mz.spec.pod_labels.clone(),
                balancerd: BalancerdRef {
                    service_name: mz.balancerd_service_name(),
                    namespace: mz.namespace(),
                    scheme: if issuer_ref_defined(
                        &self.config.default_certificate_specs.balancerd_external,
                        &mz.spec.balancerd_external_certificate_spec,
                    ) {
                        HttpConnectionScheme::Https
                    } else {
                        HttpConnectionScheme::Http
                    },
                    dns_names: resolved_dns_names(
                        &self.config.default_certificate_specs.balancerd_external,
                        &mz.spec.balancerd_external_certificate_spec,
                    ),
                },
                authenticator_kind: mz.spec.authenticator_kind,
                resource_id: Some(resource_id.to_owned()),
            },
            status: None,
        };
        apply_resource(&console_api, &console).await?;
        step.finish(Outcome::Completed);
        Ok(())
    }

    async fn check_environment_id_conflicts(
        &self,
        client: &Client,
        mz: &Materialize,
    ) -> Result<(), Error> {
        if mz.spec.environment_id.is_nil() {
            // this is always a bug - we delay doing this check until the
            // resource should have an environment id set, either from the
            // license key, or explicitly given, or randomly defaulted.
            return Err(Error::Anyhow(anyhow::anyhow!(
                "trying to reconcile a materialize resource with no environment id - this is a bug!"
            )));
        }

        let mz_api: Api<Materialize> = Api::all(client.clone());
        let all_mz = mz_api.list(&ListParams::default()).await?;
        for existing_mz in &all_mz.items {
            if existing_mz.spec.environment_id == mz.spec.environment_id
                && existing_mz.metadata.uid != mz.metadata.uid
            {
                return Err(Error::Anyhow(anyhow::anyhow!(
                    "Materialize resources {}/{} and {}/{} have the environmentId field set to the same value. This field must be unique across environments.",
                    mz.namespace(),
                    mz.name_unchecked(),
                    existing_mz.namespace(),
                    existing_mz.name_unchecked(),
                )));
            }
        }

        Ok(())
    }

    /// Checks that no other Materialize resource uses, or is about to use,
    /// `resource_id`, the ID that `mz`'s initial status gets. That ID comes
    /// from `mz`'s [`LAST_KNOWN_RESOURCE_ID_ANNOTATION`] if it has one, and is
    /// random otherwise.
    ///
    /// Resources are named after the resource ID, so two Materialize
    /// resources sharing one would manage, and tear down, each other's
    /// resources.
    async fn check_resource_id_conflicts(
        &self,
        client: &Client,
        mz: &Materialize,
        resource_id: &str,
    ) -> Result<(), Error> {
        let mz_api: Api<Materialize> = Api::all(client.clone());
        let all_mz = mz_api.list(&ListParams::default()).await?;
        for existing_mz in &all_mz.items {
            if existing_mz.metadata.uid == mz.metadata.uid {
                continue;
            }
            // A resource with no status yet takes its ID from its annotation,
            // so two new resources asking for the same ID both conflict.
            let existing_resource_id = match &existing_mz.status {
                Some(status) => Some(status.resource_id.as_str()),
                None => existing_mz
                    .annotations()
                    .get(LAST_KNOWN_RESOURCE_ID_ANNOTATION)
                    .map(|id| id.as_str()),
            };
            if existing_resource_id == Some(resource_id) {
                return Err(Error::Anyhow(anyhow::anyhow!(
                    "Materialize resource {}/{} would use resource ID {resource_id}, which Materialize resource {}/{} already uses. If it comes from the {LAST_KNOWN_RESOURCE_ID_ANNOTATION} annotation, delete the old resource first, or remove the annotation to get a new resource ID.",
                    mz.namespace(),
                    mz.name_unchecked(),
                    existing_mz.namespace(),
                    existing_mz.name_unchecked(),
                )));
            }
        }

        Ok(())
    }

    async fn execute(
        &self,
        metadata: &TraceMetadata,
        client: &Client,
        mz: &Materialize,
        status: MaterializeStatus,
        observed: Observed,
        candidate: generation::Resources,
        step: Step,
    ) -> Result<Option<Action>, Error> {
        let mz_api: Api<Materialize> = Api::namespaced(client.clone(), &mz.namespace());
        let namespace = mz.namespace();
        let active_generation = status.active_generation;
        let candidate_generation = active_generation + 1;
        let now = observed.now;

        let (next_status, action) = match step {
            Step::RecordIdleStatus { up_to_date } => {
                (idle_status(mz, status, up_to_date, now), None)
            }
            Step::ReconcileIdle => {
                if let Some(action) = self
                    .sync_balancer(metadata, client, mz, &status.resource_id)
                    .await?
                {
                    return Ok(Some(action));
                }
                // The console relies on the balancer service existing, which
                // `sync_balancer` waited for.
                self.sync_console(metadata, client, mz, &status.resource_id)
                    .await?;
                return Ok(None);
            }
            Step::RefuseUpgrade { timeout_in } => {
                let next_status = MaterializeStatus {
                    conditions: up_to_date_condition(
                        mz,
                        now,
                        "False",
                        "FailedDeploy",
                        format!(
                            "Refusing to upgrade from {} to {}. \
                             More than one major version from \
                             last successful rollout. If coming \
                             from Self Managed 25.2, upgrade to \
                             materialize/environmentd:v0.147.20 \
                             first.",
                            status
                                .last_completed_rollout_environmentd_image_ref
                                .as_deref()
                                .expect("should be set if upgrade window check fails"),
                            mz.spec.environmentd_image_ref,
                        ),
                    ),
                    ..status
                };
                (next_status, timeout_in.map(Action::requeue))
            }
            Step::BeginRollout => (
                begin_rollout_status(mz, status, observed.candidate_hash, now),
                None,
            ),
            Step::TearDownActiveGeneration => {
                // The only reason someone would choose this strategy is if
                // they didn't have space for the two generations of pods.
                self.teardown_generation(metadata, client, mz, active_generation)
                    .await?;
                let next_status = MaterializeStatus {
                    phase: Some(MaterializePhase::ApplyingCandidate),
                    ..status
                };
                (next_status, None)
            }
            Step::ApplyCandidate => {
                trace!("applying environment resources");
                let step = metadata.step("generation_resources");
                let applied = candidate.apply(client, &namespace).await;
                if let Err(error) = applied {
                    step.finish(Outcome::Failed);
                    return Err(self
                        .fail_deploy(metadata, &mz_api, mz, status, now, error)
                        .await);
                }
                step.finish(Outcome::Completed);
                let next_status = MaterializeStatus {
                    phase: Some(MaterializePhase::AwaitingCandidate),
                    conditions: refreshed_conditions(
                        mz,
                        &status,
                        applying_condition(mz, now, candidate_generation),
                    ),
                    ..status
                };
                (next_status, None)
            }
            Step::AwaitCandidate => {
                let step = metadata.step("generation_ready");
                let ready = candidate
                    .await_ready(client, mz.should_force_promote(), &namespace)
                    .await;
                step.finish_with(&ready);
                match ready {
                    // Not ready yet.
                    Ok(Some(requeue)) => {
                        trace!("new environment is not yet ready");
                        let next_status = MaterializeStatus {
                            conditions: refreshed_conditions(
                                mz,
                                &status,
                                applying_condition(mz, now, candidate_generation),
                            ),
                            ..status
                        };
                        (next_status, Some(requeue))
                    }
                    Ok(None) => (candidate_ready_status(mz, status, now), None),
                    Err(error) => {
                        return Err(self
                            .fail_deploy(metadata, &mz_api, mz, status, now, error)
                            .await);
                    }
                }
            }
            Step::AwaitPromotion { timeout_in } => {
                trace!(
                    "Ready to promote, but not promoting because the instance is configured with ManuallyPromote rollout strategy."
                );
                let next_status = MaterializeStatus {
                    conditions: refreshed_conditions(
                        mz,
                        &status,
                        ready_to_promote_condition(mz, now, candidate_generation),
                    ),
                    ..status
                };
                (next_status, timeout_in.map(Action::requeue))
            }
            Step::BeginTearDownCandidate(reason) => {
                let rollout = status
                    .rollout
                    .clone()
                    .expect("planned from a rollout in flight");
                if reason == CandidateTearDownReason::TimedOut {
                    warn!(
                        "rollout to generation {candidate_generation} exceeded timeout, cancelling"
                    );
                }
                // A teardown from `ReadyToPromote` would otherwise keep
                // reporting a candidate that is being deleted as ready.
                let conditions = match reason {
                    CandidateTearDownReason::Restart => {
                        applying_condition(mz, now, candidate_generation)
                    }
                    CandidateTearDownReason::TimedOut | CandidateTearDownReason::Reverted => {
                        up_to_date_condition(
                            mz,
                            now,
                            "Unknown",
                            "Cancelling",
                            format!("Cancelling rollout to generation {candidate_generation}"),
                        )
                    }
                };
                let next_status = MaterializeStatus {
                    phase: Some(MaterializePhase::TearingDownCandidate),
                    rollout: Some(RolloutStatus {
                        candidate_tear_down_reason: Some(reason),
                        ..rollout
                    }),
                    conditions,
                    ..status
                };
                (next_status, None)
            }
            Step::TearDownCandidate(reason) => {
                self.teardown_generation(metadata, client, mz, candidate_generation)
                    .await?;
                (
                    candidate_torn_down_status(mz, status, reason, &observed),
                    None,
                )
            }
            Step::RecordRolloutRequest => {
                let rollout = status
                    .rollout
                    .clone()
                    .expect("planned from a rollout in flight");
                let next_status = MaterializeStatus {
                    rollout: Some(RolloutStatus {
                        request: mz.requested_reconciliation_id(),
                        ..rollout
                    }),
                    ..status
                };
                (next_status, None)
            }
            Step::Promote => {
                let step = metadata.step("promote");
                let promoted = candidate
                    .promote_services(client, mz.should_force_promote(), &namespace)
                    .await;
                step.finish_with(&promoted);
                if let Some(action) = promoted? {
                    return Ok(Some(action));
                }
                let next_status = MaterializeStatus {
                    phase: Some(MaterializePhase::TearingDownPreviousGeneration),
                    ..status
                };
                (next_status, None)
            }
            Step::TearDownPreviousGeneration => {
                self.teardown_generation(metadata, client, mz, active_generation)
                    .await?;
                let rollout = status
                    .rollout
                    .clone()
                    .expect("planned from a rollout in flight");
                // Recorded from the rollout and not from the spec, which may
                // have changed since the candidate was applied.
                let next_status = MaterializeStatus {
                    phase: Some(MaterializePhase::Idle),
                    rollout: None,
                    active_generation: rollout.generation,
                    last_completed_rollout_request: rollout.request,
                    last_completed_rollout_hash: None,
                    last_completed_rollout_environmentd_image_ref: Some(
                        rollout.environmentd_image_ref,
                    ),
                    resources_hash: rollout.resources_hash,
                    conditions: up_to_date_condition(
                        mz,
                        now,
                        "True",
                        "Applied",
                        format!(
                            "Successfully applied changes for generation {}",
                            rollout.generation
                        ),
                    ),
                    ..status
                };
                (next_status, None)
            }
        };
        self.update_status(metadata, &mz_api, mz, next_status)
            .await?;
        Ok(action)
    }
}

#[async_trait::async_trait]
impl k8s_controller::Context for Context {
    type Resource = Materialize;
    type Error = Error;

    const FINALIZER_NAME: Option<&'static str> =
        Some("orchestratord.materialize.cloud/materialize");

    #[instrument(fields(organization_name=mz.name_unchecked()))]
    async fn apply(
        &self,
        client: Client,
        mz: &Self::Resource,
        metadata: &mut TraceMetadata,
    ) -> Result<Option<Action>, Self::Error> {
        let metadata = &*metadata;
        // Observed before anything fallible, so the metric survives a failing
        // reconcile. A new active generation is observed on the reconcile
        // that its status write triggers.
        self.metrics.observe_environment(
            &mz.namespace(),
            &mz.name_unchecked(),
            mz.spec.environment_id,
            mz.status.as_ref().map(|status| status.active_generation),
        );
        let mz_api: Api<Materialize> = Api::namespaced(client.clone(), &mz.namespace());
        let secret_api: Api<Secret> = Api::namespaced(client.clone(), &mz.namespace());

        let Some(status) = mz.status.clone() else {
            let step = metadata.step("initialize_status");
            let status = MaterializeStatus {
                phase: Some(MaterializePhase::Idle),
                ..mz.status()
            };
            self.check_resource_id_conflicts(&client, mz, &status.resource_id)
                .await?;
            self.update_status(metadata, &mz_api, mz, status).await?;
            step.finish(Outcome::Completed);
            return Ok(None);
        };

        let step = metadata.step("resolve_environment_id");
        let backend_secret = secret_api.get(&mz.spec.backend_secret_name).await?;
        let license_key_environment_id: Option<Uuid> = if let Some(license_key) = backend_secret
            .data
            .as_ref()
            .and_then(|data| data.get("license_key"))
        {
            let license_key = validate(
                str::from_utf8(&license_key.0)
                    .context("invalid utf8")?
                    .trim(),
            )?;
            let environment_id = license_key
                .environment_id
                .parse()
                .context("invalid environment id in license key")?;
            Some(environment_id)
        } else {
            if mz.meets_minimum_version(&V161) {
                return Err(Error::Anyhow(anyhow::anyhow!(
                    "license_key is required when running in kubernetes",
                )));
            } else {
                None
            }
        };

        if mz.spec.request_rollout.is_nil() || mz.spec.environment_id.is_nil() {
            let mut mz = mz.clone();
            if mz.spec.request_rollout.is_nil() {
                mz.spec.request_rollout = Uuid::new_v4();
            }
            if mz.spec.environment_id.is_nil() {
                if let Some(environment_id) = license_key_environment_id {
                    if environment_id.is_nil() {
                        // this makes it easier to use a license key in
                        // development with no environment id set
                        mz.spec.environment_id = Uuid::new_v4();
                    } else {
                        mz.spec.environment_id = environment_id;
                    }
                } else {
                    if mz.meets_minimum_version(&V161) {
                        return Err(Error::Anyhow(anyhow::anyhow!(
                            "environmentId is not set in materialize resource {}/{} but no license key was given",
                            mz.namespace(),
                            mz.name_unchecked()
                        )));
                    } else {
                        mz.spec.environment_id = Uuid::new_v4();
                    }
                }
            }
            mz_api
                .replace(&mz.name_unchecked(), &PostParams::default(), &mz)
                .await?;
            step.finish(Outcome::Completed);
            // Updating the spec should also trigger a reconciliation.
            // We can't do that as part of the above check because you can't
            // update both the spec and the status in a single api call.
            return Ok(None);
        }

        if let Some(environment_id) = license_key_environment_id {
            // we still allow a nil environment id in the license key to be
            // accepted for any provided environment id, to support cloud
            if !environment_id.is_nil() && mz.spec.environment_id != environment_id {
                return Err(Error::Anyhow(anyhow::anyhow!(
                    "environment_id is set in materialize resource {}/{} but does not match the environment_id set in the associated license key {}",
                    mz.namespace(),
                    mz.name_unchecked(),
                    environment_id,
                )));
            }
        }

        for (field, probe) in [
            (
                "environmentdReadinessProbe",
                &mz.spec.environmentd_readiness_probe,
            ),
            (
                "environmentdLivenessProbe",
                &mz.spec.environmentd_liveness_probe,
            ),
            (
                "environmentdStartupProbe",
                &mz.spec.environmentd_startup_probe,
            ),
        ] {
            if let Some(probe) = probe {
                generation::validate_probe_handlers(probe).map_err(|e| {
                    Error::Anyhow(anyhow::anyhow!(
                        "invalid {field} in materialize resource {}/{}: {e}",
                        mz.namespace(),
                        mz.name_unchecked(),
                    ))
                })?;
            }
        }

        self.check_environment_id_conflicts(&client, mz).await?;
        step.finish(Outcome::Completed);

        let status = current_status(mz, status);
        let active = generation::Resources::new(&self.config, mz, status.active_generation)?;
        let candidate = generation::Resources::new(&self.config, mz, status.active_generation + 1)?;
        let observed = Observed {
            now: Timestamp::now(),
            active_hash: active.generate_hash(),
            candidate_hash: candidate.generate_hash(),
        };
        self.set_needs_update(mz, observed.has_changes(&status));

        let step = plan_step(mz, &status, &observed);
        self.apply_global_resources(metadata, &client, mz).await?;
        debug!(phase = ?status.phase, ?step, "reconciling");
        self.execute(metadata, &client, mz, status, observed, candidate, step)
            .await
    }

    #[instrument(fields(organization_name=mz.name_unchecked()))]
    async fn cleanup(
        &self,
        _client: Client,
        mz: &Self::Resource,
        _metadata: &mut TraceMetadata,
    ) -> Result<Option<Action>, Self::Error> {
        self.set_needs_update(mz, false);
        self.metrics
            .forget_environment(&mz.namespace(), &mz.name_unchecked());

        Ok(None)
    }
}

/// The type of the event reporting that the `UpToDate` condition became
/// `condition`: a warning if the environment is not up to date for any reason
/// other than waiting for a rollout to be approved, which is the operator
/// following its configuration.
fn transition_event_type(condition: &Condition) -> EventType {
    match condition.reason.as_str() {
        "WaitingForApproval" => EventType::Normal,
        _ if condition.status == "False" => EventType::Warning,
        _ => EventType::Normal,
    }
}

fn wait_for_balancer(balancer: &Balancer) -> Result<Option<Action>, Error> {
    if let Some(conditions) = balancer
        .status
        .as_ref()
        .map(|status| status.conditions.as_slice())
    {
        if conditions
            .iter()
            .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        {
            return Ok(None);
        }
    }

    Ok(Some(Action::requeue(Duration::from_secs(1))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn condition(status: &str, reason: &str) -> Condition {
        Condition {
            type_: "UpToDate".into(),
            status: status.into(),
            reason: reason.into(),
            message: String::new(),
            last_transition_time: Time(Timestamp::now()),
            observed_generation: None,
        }
    }

    const ACTIVE_HASH: &str = "active";
    const CANDIDATE_HASH: &str = "candidate";

    /// A resource whose spec matches its active generation, in `phase`.
    fn mz_in(phase: MaterializePhase) -> Materialize {
        let request = Uuid::from_u128(1);
        let mut mz = Materialize::new("mz", Default::default());
        mz.spec.request_rollout = request;
        mz.status = Some(MaterializeStatus {
            active_generation: 1,
            last_completed_rollout_request: request,
            resources_hash: ACTIVE_HASH.into(),
            phase: Some(phase),
            ..Default::default()
        });
        mz
    }

    /// `mz_in(phase)`, with a spec change rolling out under a new request.
    fn mz_rolling_out(phase: MaterializePhase) -> Materialize {
        let mut mz = mz_in(phase);
        mz.spec.request_rollout = Uuid::from_u128(2);
        let status = mz.status.as_mut().unwrap();
        status.resources_hash = "previous".into();
        status.rollout = Some(RolloutStatus {
            generation: 2,
            request: mz.spec.request_rollout,
            environmentd_image_ref: String::new(),
            resources_hash: CANDIDATE_HASH.into(),
            strategy: mz.spec.rollout_strategy.clone(),
            started_at: Time(Timestamp::now()),
            candidate_tear_down_reason: None,
        });
        mz
    }

    /// `mz_rolling_out(phase)`, for a rollout started under `strategy`.
    fn mz_rolling_out_under(
        phase: MaterializePhase,
        strategy: MaterializeRolloutStrategy,
    ) -> Materialize {
        let mut mz = mz_rolling_out(phase);
        mz.spec.rollout_strategy = strategy.clone();
        let status = mz.status.as_mut().unwrap();
        // `begin_rollout_status` clears the hash under this strategy.
        if strategy == MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime {
            status.resources_hash = String::new();
        }
        status.rollout.as_mut().unwrap().strategy = strategy;
        mz
    }

    fn observed() -> Observed {
        Observed {
            now: Timestamp::now(),
            active_hash: ACTIVE_HASH.into(),
            candidate_hash: CANDIDATE_HASH.into(),
        }
    }

    fn plan(mz: &Materialize, observed: &Observed) -> Step {
        plan_step(mz, mz.status.as_ref().unwrap(), observed)
    }

    #[mz_ore::test]
    fn idle_with_a_rollout_cancels_it() {
        let mz = mz_rolling_out(MaterializePhase::Idle);
        assert_eq!(
            plan(&mz, &observed()),
            Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
        );
    }

    #[mz_ore::test]
    fn refused_upgrade_still_times_out() {
        let mut mz = mz_rolling_out(MaterializePhase::AwaitingCandidate);
        mz.spec.environmentd_image_ref = "materialize/environmentd:v28.0.0".into();
        mz.status
            .as_mut()
            .unwrap()
            .last_completed_rollout_environmentd_image_ref =
            Some("materialize/environmentd:v26.0.0".into());
        assert!(matches!(
            plan(&mz, &observed()),
            Step::RefuseUpgrade {
                timeout_in: Some(_)
            },
        ));

        let mut mz = mz_in(MaterializePhase::Idle);
        mz.spec.request_rollout = Uuid::from_u128(2);
        mz.spec.environmentd_image_ref = "materialize/environmentd:v28.0.0".into();
        let status = mz.status.as_mut().unwrap();
        status.resources_hash = "previous".into();
        status.last_completed_rollout_environmentd_image_ref =
            Some("materialize/environmentd:v26.0.0".into());
        assert_eq!(
            plan(&mz, &observed()),
            Step::RefuseUpgrade { timeout_in: None },
        );

        // A candidate for an earlier spec is torn down, unless there is no
        // active generation to fall back to.
        let mut mz = mz_rolling_out(MaterializePhase::AwaitingCandidate);
        mz.spec.environmentd_image_ref = "materialize/environmentd:v28.0.0".into();
        mz.status
            .as_mut()
            .unwrap()
            .last_completed_rollout_environmentd_image_ref =
            Some("materialize/environmentd:v26.0.0".into());
        let changed = Observed {
            candidate_hash: "changed".into(),
            ..observed()
        };
        assert_eq!(
            plan(&mz, &changed),
            Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
        );
        mz.status.as_mut().unwrap().resources_hash = String::new();
        assert_eq!(
            plan(&mz, &changed),
            Step::RefuseUpgrade { timeout_in: None },
        );

        // `forcePromote` cannot promote a refused upgrade, so it does not
        // suspend the timeout.
        let mut mz = mz_rolling_out(MaterializePhase::ReadyToPromote);
        mz.spec.environmentd_image_ref = "materialize/environmentd:v28.0.0".into();
        mz.set_force_promote();
        let status = mz.status.as_mut().unwrap();
        status.last_completed_rollout_environmentd_image_ref =
            Some("materialize/environmentd:v26.0.0".into());
        status.rollout.as_mut().unwrap().started_at = Time(Timestamp::UNIX_EPOCH);
        assert_eq!(
            plan(&mz, &observed()),
            Step::BeginTearDownCandidate(CandidateTearDownReason::TimedOut),
        );
    }

    #[mz_ore::test]
    fn rollout_without_an_active_generation_is_never_cancelled() {
        let tearing_down_active = mz_rolling_out_under(
            MaterializePhase::TearingDownActiveGeneration,
            MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime,
        );
        for (mut mz, step) in [
            (tearing_down_active, Step::TearDownActiveGeneration),
            (
                mz_rolling_out(MaterializePhase::ApplyingCandidate),
                Step::ApplyCandidate,
            ),
            (
                mz_rolling_out(MaterializePhase::AwaitingCandidate),
                Step::AwaitCandidate,
            ),
        ] {
            let phase = mz.status.as_ref().unwrap().phase;
            let status = mz.status.as_mut().unwrap();
            status.resources_hash = String::new();
            status.rollout.as_mut().unwrap().started_at = Time(Timestamp::UNIX_EPOCH);
            assert_eq!(plan(&mz, &observed()), step, "{phase:?}");

            // With no active generation, reverting `requestRollout` does not
            // cancel the rollout. It carries on under the reverted request.
            mz.spec.request_rollout = Uuid::from_u128(1);
            assert_eq!(
                plan(&mz, &observed()),
                Step::RecordRolloutRequest,
                "{phase:?}"
            );
        }
    }

    #[mz_ore::test]
    fn planning_a_rollout() {
        let mut mz = mz_in(MaterializePhase::Idle);
        assert_eq!(
            plan(&mz, &observed()),
            Step::RecordIdleStatus { up_to_date: true }
        );

        // Changes without a new request wait for approval.
        mz.status.as_mut().unwrap().resources_hash = "previous".into();
        assert_eq!(
            plan(&mz, &observed()),
            Step::RecordIdleStatus { up_to_date: false }
        );

        mz.spec.request_rollout = Uuid::from_u128(2);
        assert_eq!(plan(&mz, &observed()), Step::BeginRollout);

        // A request with nothing to roll out completes as a no-op.
        mz.status.as_mut().unwrap().resources_hash = ACTIVE_HASH.into();
        assert_eq!(
            plan(&mz, &observed()),
            Step::RecordIdleStatus { up_to_date: true }
        );

        // With no active generation, a rollout begins without a new request.
        let status = mz.status.as_mut().unwrap();
        status.resources_hash = String::new();
        status.last_completed_rollout_request = mz.spec.request_rollout;
        assert!(!mz.rollout_requested());
        assert_eq!(plan(&mz, &observed()), Step::BeginRollout);
    }

    #[mz_ore::test]
    fn idle_writes_nothing_once_its_status_is_recorded() {
        for up_to_date in [true, false] {
            let mut mz = mz_in(MaterializePhase::Idle);
            if !up_to_date {
                mz.status.as_mut().unwrap().resources_hash = "previous".into();
            }
            assert_eq!(
                plan(&mz, &observed()),
                Step::RecordIdleStatus { up_to_date },
            );

            mz.status = Some(idle_status(
                &mz,
                mz.status.clone().unwrap(),
                up_to_date,
                Timestamp::now(),
            ));
            assert_eq!(plan(&mz, &observed()), Step::ReconcileIdle, "{up_to_date}");
        }
    }

    #[mz_ore::test]
    fn idle_reports_applied_once_the_hash_matches_again() {
        // The hash differed and matches again with no change to the spec, as
        // after an orchestratord configuration change that is rolled back.
        let mut mz = mz_in(MaterializePhase::Idle);
        mz.status.as_mut().unwrap().conditions = vec![condition("False", "WaitingForApproval")];
        assert!(!mz.conditions_need_update());
        assert!(!mz.rollout_requested());

        let idle = idle_status(&mz, mz.status.clone().unwrap(), true, Timestamp::now());
        assert_eq!(idle.conditions[0].status, "True");
        assert_eq!(idle.conditions[0].reason, "Applied");
    }

    #[mz_ore::test]
    fn rollout_phases_advance() {
        let tearing_down_active = mz_rolling_out_under(
            MaterializePhase::TearingDownActiveGeneration,
            MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime,
        );
        assert_eq!(
            plan(&tearing_down_active, &observed()),
            Step::TearDownActiveGeneration,
        );
        for (phase, step) in [
            (MaterializePhase::ApplyingCandidate, Step::ApplyCandidate),
            (MaterializePhase::AwaitingCandidate, Step::AwaitCandidate),
            (MaterializePhase::Promoting, Step::Promote),
            (
                MaterializePhase::TearingDownPreviousGeneration,
                Step::TearDownPreviousGeneration,
            ),
        ] {
            assert_eq!(plan(&mz_rolling_out(phase), &observed()), step, "{phase:?}");
        }
    }

    #[mz_ore::test]
    fn changing_the_strategy_restarts_an_unpromoted_rollout() {
        for phase in [
            MaterializePhase::ApplyingCandidate,
            MaterializePhase::AwaitingCandidate,
            MaterializePhase::ReadyToPromote,
        ] {
            let mut mz = mz_rolling_out(phase);
            mz.spec.rollout_strategy =
                MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime;
            assert_eq!(
                plan(&mz, &observed()),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Restart),
                "{phase:?}"
            );
        }
        for phase in [
            MaterializePhase::TearingDownActiveGeneration,
            MaterializePhase::ApplyingCandidate,
            MaterializePhase::AwaitingCandidate,
        ] {
            let mut mz = mz_rolling_out_under(
                phase,
                MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime,
            );
            mz.spec.rollout_strategy = MaterializeRolloutStrategy::WaitUntilReady;
            assert_eq!(
                plan(&mz, &observed()),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Restart),
                "{phase:?}"
            );
        }
    }

    #[mz_ore::test]
    fn switching_between_wait_until_ready_and_manually_promote_keeps_the_candidate() {
        for (from, to, ready_to_promote_step) in [
            (
                MaterializeRolloutStrategy::ManuallyPromote,
                MaterializeRolloutStrategy::WaitUntilReady,
                Step::AwaitCandidate,
            ),
            (
                MaterializeRolloutStrategy::WaitUntilReady,
                MaterializeRolloutStrategy::ManuallyPromote,
                Step::AwaitPromotion { timeout_in: None },
            ),
        ] {
            for (phase, step) in [
                (MaterializePhase::ApplyingCandidate, Step::ApplyCandidate),
                (MaterializePhase::AwaitingCandidate, Step::AwaitCandidate),
            ] {
                let mut mz = mz_rolling_out_under(phase, from.clone());
                mz.spec.rollout_strategy = to.clone();
                assert_eq!(plan(&mz, &observed()), step, "{from:?} -> {to:?} {phase:?}");
            }

            let mut mz = mz_rolling_out_under(MaterializePhase::ReadyToPromote, from.clone());
            mz.spec.rollout_strategy = to.clone();
            assert_eq!(
                std::mem::discriminant(&plan(&mz, &observed())),
                std::mem::discriminant(&ready_to_promote_step),
                "{from:?} -> {to:?}",
            );
        }
    }

    #[mz_ore::test]
    fn ready_to_promote_waits_for_force_promote() {
        let mut mz = mz_rolling_out_under(
            MaterializePhase::ReadyToPromote,
            MaterializeRolloutStrategy::ManuallyPromote,
        );
        assert!(matches!(
            plan(&mz, &observed()),
            Step::AwaitPromotion {
                timeout_in: Some(_)
            },
        ));

        // Setting `forcePromote` does not change the candidate's resources.
        mz.set_force_promote();
        assert_eq!(plan(&mz, &observed()), Step::AwaitCandidate);
    }

    #[mz_ore::test]
    fn refreshed_conditions_replace_only_a_failed_deploy() {
        let mut mz = mz_rolling_out(MaterializePhase::AwaitingCandidate);
        for (reason, expected) in [
            ("FailedDeploy", "Applying"),
            ("Applying", "Applying"),
            ("ReadyToPromote", "ReadyToPromote"),
        ] {
            mz.status.as_mut().unwrap().conditions = vec![condition("Unknown", reason)];
            let conditions = refreshed_conditions(
                &mz,
                mz.status.as_ref().unwrap(),
                applying_condition(&mz, Timestamp::now(), 2),
            );
            assert_eq!(conditions[0].reason, expected, "{reason}");
        }
    }

    #[mz_ore::test]
    fn ready_candidate_parks_only_for_manual_promotion() {
        let now = Timestamp::now();
        let mut mz = mz_rolling_out_under(
            MaterializePhase::AwaitingCandidate,
            MaterializeRolloutStrategy::ManuallyPromote,
        );
        let ready = candidate_ready_status(&mz, mz.status.clone().unwrap(), now);
        assert_eq!(ready.phase, Some(MaterializePhase::ReadyToPromote));
        assert_eq!(ready.conditions[0].reason, "ReadyToPromote");

        mz.set_force_promote();
        let ready = candidate_ready_status(&mz, mz.status.clone().unwrap(), now);
        assert_eq!(ready.phase, Some(MaterializePhase::Promoting));
        assert_eq!(ready.conditions[0].reason, "Promoting");

        let mz = mz_rolling_out(MaterializePhase::AwaitingCandidate);
        let ready = candidate_ready_status(&mz, mz.status.clone().unwrap(), now);
        assert_eq!(ready.phase, Some(MaterializePhase::Promoting));
    }

    #[mz_ore::test]
    fn refreshed_conditions_observe_the_current_generation() {
        let mut mz = mz_rolling_out(MaterializePhase::ReadyToPromote);
        mz.status.as_mut().unwrap().conditions = vec![condition("Unknown", "ReadyToPromote")];
        mz.metadata.generation = Some(7);
        assert!(mz.conditions_need_update());

        let conditions = refreshed_conditions(
            &mz,
            mz.status.as_ref().unwrap(),
            ready_to_promote_condition(&mz, Timestamp::now(), 2),
        );
        assert_eq!(conditions[0].reason, "ReadyToPromote");
        assert_eq!(conditions[0].observed_generation, Some(7));
    }

    #[mz_ore::test]
    fn reverting_the_spec_cancels_an_unpromoted_rollout() {
        for phase in [
            MaterializePhase::ApplyingCandidate,
            MaterializePhase::AwaitingCandidate,
            MaterializePhase::ReadyToPromote,
        ] {
            let mut mz = mz_rolling_out(phase);
            mz.spec.request_rollout = Uuid::from_u128(1);
            assert_eq!(
                plan(&mz, &observed()),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
                "{phase:?}",
            );

            // The spec again matches the active generation.
            let mut mz = mz_rolling_out(phase);
            mz.status.as_mut().unwrap().resources_hash = ACTIVE_HASH.into();
            assert_eq!(
                plan(&mz, &observed()),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
                "{phase:?}",
            );
        }
    }

    #[mz_ore::test]
    fn spec_change_restarts_an_unpromoted_rollout() {
        let changed = Observed {
            candidate_hash: "changed".into(),
            ..observed()
        };
        for phase in [
            MaterializePhase::ApplyingCandidate,
            MaterializePhase::AwaitingCandidate,
            MaterializePhase::ReadyToPromote,
        ] {
            assert_eq!(
                plan(&mz_rolling_out(phase), &changed),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Restart),
                "{phase:?}",
            );
        }
    }

    #[mz_ore::test]
    fn new_request_alone_keeps_the_candidate() {
        for phase in [
            MaterializePhase::ApplyingCandidate,
            MaterializePhase::AwaitingCandidate,
            MaterializePhase::ReadyToPromote,
        ] {
            let mut mz = mz_rolling_out(phase);
            mz.spec.request_rollout = Uuid::from_u128(3);
            assert_eq!(
                plan(&mz, &observed()),
                Step::RecordRolloutRequest,
                "{phase:?}"
            );
        }
    }

    #[mz_ore::test]
    fn promotion_completes_whatever_the_spec_says() {
        let changed = Observed {
            candidate_hash: "changed".into(),
            ..observed()
        };
        for (phase, step) in [
            (MaterializePhase::Promoting, Step::Promote),
            (
                MaterializePhase::TearingDownPreviousGeneration,
                Step::TearDownPreviousGeneration,
            ),
        ] {
            let mut mz = mz_rolling_out(phase);
            // Reverted, changed, and long past the timeout.
            mz.spec.request_rollout = Uuid::from_u128(1);
            mz.status
                .as_mut()
                .unwrap()
                .rollout
                .as_mut()
                .unwrap()
                .started_at = Time(Timestamp::UNIX_EPOCH);
            assert_eq!(plan(&mz, &changed), step, "{phase:?}");
        }
    }

    #[mz_ore::test]
    fn candidate_teardown_completes_whatever_the_spec_says() {
        for reason in [
            CandidateTearDownReason::Reverted,
            CandidateTearDownReason::TimedOut,
            CandidateTearDownReason::Restart,
        ] {
            let mut mz = mz_rolling_out(MaterializePhase::TearingDownCandidate);
            mz.status
                .as_mut()
                .unwrap()
                .rollout
                .as_mut()
                .unwrap()
                .candidate_tear_down_reason = Some(reason);
            assert_eq!(
                plan(&mz, &observed()),
                Step::TearDownCandidate(reason),
                "{reason:?}"
            );

            // Reverted, and force-promoting, which suspends the timeout.
            mz.spec.request_rollout = Uuid::from_u128(1);
            mz.set_force_promote();
            assert_eq!(
                plan(&mz, &observed()),
                Step::TearDownCandidate(reason),
                "{reason:?}"
            );
        }

        let mz = mz_rolling_out(MaterializePhase::TearingDownCandidate);
        assert_eq!(
            plan(&mz, &observed()),
            Step::TearDownCandidate(CandidateTearDownReason::Restart),
        );
    }

    #[mz_ore::test]
    fn rollout_times_out_unless_force_promoting() {
        let mut mz = mz_rolling_out(MaterializePhase::AwaitingCandidate);
        mz.status
            .as_mut()
            .unwrap()
            .rollout
            .as_mut()
            .unwrap()
            .started_at = Time(Timestamp::UNIX_EPOCH);
        assert_eq!(
            plan(&mz, &observed()),
            Step::BeginTearDownCandidate(CandidateTearDownReason::TimedOut),
        );

        mz.set_force_promote();
        assert_eq!(plan(&mz, &observed()), Step::AwaitCandidate);
    }

    #[mz_ore::test]
    fn current_status_derives_phase_from_condition() {
        for (reason, phase, rollout_hash) in [
            ("Applied", MaterializePhase::Idle, None),
            ("WaitingForApproval", MaterializePhase::Idle, None),
            ("Applying", MaterializePhase::ApplyingCandidate, Some("")),
            (
                "ReadyToPromote",
                MaterializePhase::ReadyToPromote,
                Some("stored"),
            ),
            ("Promoting", MaterializePhase::Promoting, Some("stored")),
        ] {
            let mz = mz_in(MaterializePhase::Idle);
            let status = MaterializeStatus {
                phase: None,
                resources_hash: "stored".into(),
                conditions: vec![condition("Unknown", reason)],
                ..mz.status.clone().unwrap()
            };
            let status = current_status(&mz, status);
            assert_eq!(status.phase, Some(phase), "{reason}");
            let rollout = status.rollout.as_ref();
            assert_eq!(
                rollout.map(|rollout| rollout.resources_hash.as_str()),
                rollout_hash,
                "{reason}",
            );
            assert_eq!(
                rollout.map(|rollout| rollout.generation),
                rollout_hash.map(|_| 2),
                "{reason}",
            );
        }
    }

    /// A resource mid-rollout whose status has no `phase`, with the `UpToDate`
    /// condition `reason` and the `resources_hash` that went with it: empty
    /// while applying, the candidate's once ready.
    fn mz_without_phase(reason: &str, resources_hash: &str) -> Materialize {
        let mut mz = mz_in(MaterializePhase::Idle);
        mz.spec.request_rollout = Uuid::from_u128(2);
        let status = mz.status.as_mut().unwrap();
        status.phase = None;
        status.resources_hash = resources_hash.into();
        status.conditions = vec![condition("Unknown", reason)];
        mz
    }

    fn plan_derived(mz: &Materialize, observed: &Observed) -> Step {
        let status = current_status(mz, mz.status.clone().unwrap());
        plan_step(mz, &status, observed)
    }

    #[mz_ore::test]
    fn reverting_the_spec_under_a_derived_status() {
        // The spec matches the active generation again, but the status no
        // longer holds the active generation's hash to tell.
        let reverted = Observed {
            candidate_hash: "reverted".into(),
            ..observed()
        };
        for (reason, resources_hash) in [("Applying", ""), ("ReadyToPromote", CANDIDATE_HASH)] {
            let mut mz = mz_without_phase(reason, resources_hash);
            assert_eq!(
                plan_derived(&mz, &reverted),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Restart),
                "{reason}"
            );

            mz.spec.request_rollout = Uuid::from_u128(1);
            assert_eq!(
                plan_derived(&mz, &reverted),
                Step::BeginTearDownCandidate(CandidateTearDownReason::Reverted),
                "{reason}"
            );
        }
    }

    #[mz_ore::test]
    fn derived_status_without_a_hash_waits_for_a_request() {
        let mut mz = mz_without_phase("RolloutTimeout", "");
        mz.spec.request_rollout = Uuid::from_u128(1);
        assert_eq!(
            plan_derived(&mz, &observed()),
            Step::RecordIdleStatus { up_to_date: false },
        );

        mz.spec.request_rollout = Uuid::from_u128(2);
        assert_eq!(plan_derived(&mz, &observed()), Step::BeginRollout);
    }

    #[mz_ore::test]
    fn derived_status_without_an_active_generation_keeps_no_hash() {
        let mut never_deployed = mz_without_phase("Applying", "");
        never_deployed.status.as_mut().unwrap().active_generation = 0;

        let mut tearing_down_active = mz_without_phase("Applying", "");
        tearing_down_active.spec.rollout_strategy =
            MaterializeRolloutStrategy::ImmediatelyPromoteCausingDowntime;

        for mz in [never_deployed, tearing_down_active] {
            let status = current_status(&mz, mz.status.clone().unwrap());
            assert_eq!(status.resources_hash, "");
        }
    }

    #[mz_ore::test]
    fn derived_status_times_out_from_its_condition() {
        let mut mz = mz_without_phase("ReadyToPromote", CANDIDATE_HASH);
        assert_eq!(plan_derived(&mz, &observed()), Step::AwaitCandidate);

        mz.status.as_mut().unwrap().conditions[0].last_transition_time =
            Time(Timestamp::UNIX_EPOCH);
        assert_eq!(
            plan_derived(&mz, &observed()),
            Step::BeginTearDownCandidate(CandidateTearDownReason::TimedOut),
        );
    }

    #[mz_ore::test]
    fn test_transition_event_type() {
        for (status, reason, expected) in [
            ("True", "Applied", EventType::Normal),
            ("Unknown", "Applying", EventType::Normal),
            ("Unknown", "ReadyToPromote", EventType::Normal),
            ("Unknown", "Promoting", EventType::Normal),
            ("False", "WaitingForApproval", EventType::Normal),
            ("False", "FailedDeploy", EventType::Warning),
            ("False", "RolloutTimeout", EventType::Warning),
            ("False", "SomeFutureFailure", EventType::Warning),
            ("Unknown", "SomeFuturePhase", EventType::Normal),
        ] {
            assert_eq!(
                transition_event_type(&condition(status, reason)),
                expected,
                "status={status} reason={reason}",
            );
        }
    }
}
