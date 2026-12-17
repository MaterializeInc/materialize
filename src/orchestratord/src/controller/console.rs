// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeMap;

use k8s_controller::{Outcome, TraceMetadata};
use k8s_openapi::{
    api::{
        apps::v1::{Deployment, DeploymentSpec},
        core::v1::{
            Affinity, Capabilities, ConfigMap, ConfigMapVolumeSource, Container, ContainerPort,
            EmptyDirVolumeSource, EnvVar, HTTPGetAction, KeyToPath, PodSecurityContext, PodSpec,
            PodTemplateSpec, Probe, ResourceRequirements, SeccompProfile, Secret,
            SecretVolumeSource, SecurityContext, Service, ServicePort, ServiceSpec, Toleration,
            Volume, VolumeMount,
        },
        networking::v1::{
            IPBlock, NetworkPolicy, NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicyPort,
            NetworkPolicySpec,
        },
        policy::v1::PodDisruptionBudget,
    },
    apimachinery::pkg::{
        apis::meta::v1::{Condition, LabelSelector, Time},
        util::intstr::IntOrString,
    },
    jiff::Timestamp,
};
use kube::{
    Api, Client, Resource, ResourceExt,
    api::{DeleteParams, ObjectMeta, PostParams},
    runtime::{conditions::is_deployment_completed, controller::Action, wait::await_condition},
};
use maplit::btreemap;
use serde::Serialize;
use sha2::{Digest, Sha256};
use tracing::{trace, warn};

use crate::{
    Error,
    k8s::{
        apply_resource, get_resource, pod_disruption_budget, recommended_k8s_labels,
        replace_resource,
    },
    tls::{
        DefaultCertificateSpecs, create_external_certificate, delete_replaced_certificate,
        existing_certificate_secret, external_certificate_secret_name,
        validate_external_certificate_spec,
    },
};
use mz_cloud_resources::crd::{
    ManagedResource,
    console::v1alpha1::{Console, HttpConnectionScheme},
    generated::cert_manager::certificates::{Certificate, CertificatePrivateKeyAlgorithm},
};
use mz_orchestrator_kubernetes::KubernetesImagePullPolicy;
use mz_ore::{cli::KeyValueArg, instrument};
use mz_server_core::listeners::AuthenticatorKind;

/// The name identifying this controller in its reconciliation metrics and in
/// the reporter of the events it publishes.
pub const CONTROLLER_NAME: &str = "console";

#[derive(Clone)]
pub struct Config {
    pub enable_security_context: bool,
    /// Whether to run pods in a Kubernetes user namespace (`hostUsers: false`).
    pub enable_user_namespaces: bool,
    pub enable_prometheus_scrape_annotations: bool,

    pub image_pull_policy: KubernetesImagePullPolicy,
    pub scheduler_name: Option<String>,
    pub console_node_selector: Vec<KeyValueArg<String, String>>,
    pub console_affinity: Option<Affinity>,
    pub console_tolerations: Option<Vec<Toleration>>,
    pub console_default_resources: Option<ResourceRequirements>,
    pub network_policies_ingress_enabled: bool,
    pub network_policies_ingress_cidrs: Vec<String>,

    pub default_certificate_specs: DefaultCertificateSpecs,

    pub console_http_port: u16,
    /// The plain HTTP port the console's nginx serves `/metrics` on.
    pub console_internal_http_port: u16,
    pub balancerd_http_port: u16,
}

#[derive(Serialize)]
struct AppConfig {
    version: String,
    auth: AppConfigAuth,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    balancerd_dns_names: Option<Vec<String>>,
}

#[derive(Serialize)]
struct AppConfigAuth {
    mode: AuthenticatorKind,
}

pub struct Context {
    config: Config,
}

impl Context {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    async fn sync_deployment_status(
        &self,
        client: &Client,
        console: &Console,
    ) -> Result<(), Error> {
        let namespace = console.namespace();
        let console_api: Api<Console> = Api::namespaced(client.clone(), &namespace);
        let deployment_api: Api<Deployment> = Api::namespaced(client.clone(), &namespace);

        let Some(deployment) = get_resource(&deployment_api, &console.deployment_name()).await?
        else {
            return Ok(());
        };

        let Some(deployment_conditions) = &deployment
            .status
            .as_ref()
            .and_then(|status| status.conditions.as_ref())
        else {
            // if the deployment doesn't have any conditions set yet, there
            // is nothing to sync
            return Ok(());
        };

        let ready = deployment_conditions
            .iter()
            .any(|condition| condition.type_ == "Available" && condition.status == "True");
        let ready_str = if ready { "True" } else { "False" };

        let mut status = console.status.clone().unwrap();
        if status
            .conditions
            .iter()
            .any(|condition| condition.type_ == "Ready" && condition.status == ready_str)
        {
            // if the deployment status is already set correctly, we don't
            // need to set it again (this prevents us from getting stuck in
            // a reconcile loop)
            return Ok(());
        }

        status.conditions = vec![Condition {
            type_: "Ready".to_string(),
            status: ready_str.to_string(),
            last_transition_time: Time(Timestamp::now()),
            message: format!(
                "console deployment is{} ready",
                if ready { "" } else { " not" }
            ),
            observed_generation: None,
            reason: "DeploymentStatus".to_string(),
        }];
        let mut new_console = console.clone();
        new_console.status = Some(status);

        console_api
            .replace_status(
                &console.name_unchecked(),
                &PostParams::default(),
                &new_console,
            )
            .await?;

        Ok(())
    }

    fn create_network_policies(&self, console: &Console) -> Vec<NetworkPolicy> {
        let mut network_policies = Vec::new();
        if self.config.network_policies_ingress_enabled {
            let console_label_selector = LabelSelector {
                match_labels: Some(
                    console
                        .default_labels()
                        .into_iter()
                        .chain([("materialize.cloud/app".to_owned(), console.app_name())])
                        .collect(),
                ),
                ..Default::default()
            };
            network_policies.extend([NetworkPolicy {
                metadata: console.managed_resource_meta(console.name_prefixed("console-ingress")),
                spec: Some(NetworkPolicySpec {
                    ingress: Some(vec![NetworkPolicyIngressRule {
                        from: Some(
                            self.config
                                .network_policies_ingress_cidrs
                                .iter()
                                .map(|cidr| NetworkPolicyPeer {
                                    ip_block: Some(IPBlock {
                                        cidr: cidr.to_owned(),
                                        except: None,
                                    }),
                                    ..Default::default()
                                })
                                .collect(),
                        ),
                        ports: Some(vec![NetworkPolicyPort {
                            port: Some(IntOrString::Int(self.config.console_http_port.into())),
                            protocol: Some("TCP".to_string()),
                            ..Default::default()
                        }]),
                        ..Default::default()
                    }]),
                    pod_selector: Some(console_label_selector),
                    policy_types: Some(vec!["Ingress".to_owned()]),
                    ..Default::default()
                }),
            }]);
        }
        network_policies
    }

    fn create_console_external_certificate(
        &self,
        console: &Console,
    ) -> anyhow::Result<Option<Certificate>> {
        create_external_certificate(
            self.config
                .default_certificate_specs
                .console_external
                .clone(),
            console,
            console.spec.external_certificate_spec.clone(),
            console.external_certificate_name(),
            console.external_certificate_secret_name(),
            CertificatePrivateKeyAlgorithm::Ecdsa,
        )
    }

    fn create_console_app_configmap_object(&self, console: &Console) -> ConfigMap {
        let balancerd_dns_names = console.spec.balancerd.dns_names.clone();
        let version: String = console
            .spec
            .console_image_ref
            .rsplitn(2, ':')
            .next()
            .expect("at least one chunk, even if empty")
            .to_owned();
        let app_config_json = serde_json::to_string(&AppConfig {
            version,
            balancerd_dns_names,
            auth: AppConfigAuth {
                mode: console.spec.authenticator_kind,
            },
        })
        .expect("known valid");
        ConfigMap {
            binary_data: None,
            data: Some(btreemap! {
                "app-config.json".to_owned() => app_config_json,
            }),
            immutable: None,
            metadata: console.managed_resource_meta(console.configmap_name()),
        }
    }

    /// The name of the Secret holding the console's external certificate, or
    /// `None` when the console does not serve TLS.
    fn external_certificate_secret_name(&self, console: &Console) -> Option<String> {
        external_certificate_secret_name(
            &self.config.default_certificate_specs.console_external,
            &console.spec.external_certificate_spec,
            console.external_certificate_secret_name(),
        )
    }

    /// `external_cert_hash` is the [`external_certificate_hash`] of the
    /// console's external certificate Secret, if it exists yet.
    fn create_console_deployment_object(
        &self,
        console: &Console,
        external_cert_hash: Option<&str>,
    ) -> Deployment {
        let mut pod_template_labels = console.default_labels();
        pod_template_labels.insert(
            "materialize.cloud/name".to_owned(),
            console.deployment_name(),
        );
        pod_template_labels.insert("app".to_owned(), "console".to_string());
        pod_template_labels.insert("materialize.cloud/app".to_owned(), console.app_name());

        let ports = vec![
            ContainerPort {
                container_port: self.config.console_http_port.into(),
                name: Some("http".into()),
                protocol: Some("TCP".into()),
                ..Default::default()
            },
            ContainerPort {
                container_port: self.config.console_internal_http_port.into(),
                name: Some("internal-http".into()),
                protocol: Some("TCP".into()),
                ..Default::default()
            },
        ];
        let mut pod_template_annotations = BTreeMap::new();
        if self.config.enable_prometheus_scrape_annotations {
            pod_template_annotations.extend(btreemap! {
                "prometheus.io/scrape".to_owned() => "true".to_string(),
                "prometheus.io/port".to_owned() => self.config.console_internal_http_port.to_string(),
                "prometheus.io/path".to_owned() => "/metrics".to_string(),
                "prometheus.io/scheme".to_owned() => "http".to_string(),
            });
        }
        // nginx reads its certificate only at startup, so a changed
        // certificate must roll the pods.
        if let Some(hash) = external_cert_hash {
            pod_template_annotations
                .insert(EXTERNAL_CERT_HASH_ANNOTATION.to_owned(), hash.to_owned());
        }

        let scheme = match console.spec.balancerd.scheme {
            HttpConnectionScheme::Http => "http",
            HttpConnectionScheme::Https => "https",
        };
        let mut env = vec![EnvVar {
            name: "MZ_ENDPOINT".to_string(),
            value: Some(format!(
                "{}://{}.{}.svc.cluster.local:{}",
                scheme,
                console.spec.balancerd.service_name,
                console.spec.balancerd.namespace,
                self.config.balancerd_http_port,
            )),
            ..Default::default()
        }];
        // Plain HTTP whether or not the console itself serves TLS.
        env.push(EnvVar {
            name: "MZ_NGINX_METRICS_LISTENER_CONFIG".to_string(),
            value: Some(format!(
                "listen {};",
                self.config.console_internal_http_port
            )),
            ..Default::default()
        });
        let mut volumes = vec![Volume {
            name: "app-config".to_string(),
            config_map: Some(ConfigMapVolumeSource {
                name: console.configmap_name(),
                default_mode: Some(256),
                optional: Some(false),
                items: Some(vec![KeyToPath {
                    key: "app-config.json".to_string(),
                    path: "app-config.json".to_string(),
                    ..Default::default()
                }]),
            }),
            ..Default::default()
        }];
        let mut volume_mounts = vec![VolumeMount {
            name: "app-config".to_string(),
            mount_path: "/usr/share/nginx/html/app-config".to_string(),
            ..Default::default()
        }];
        if self.config.enable_security_context {
            // The security context makes the root filesystem read-only. nginx
            // writes its pid and temp files to /tmp, and the image entrypoint
            // renders its config template into /etc/nginx/conf.d.
            for (name, mount_path) in [("tmp", "/tmp"), ("nginx-conf", "/etc/nginx/conf.d")] {
                volumes.push(Volume {
                    name: name.to_string(),
                    empty_dir: Some(EmptyDirVolumeSource::default()),
                    ..Default::default()
                });
                volume_mounts.push(VolumeMount {
                    name: name.to_string(),
                    mount_path: mount_path.to_string(),
                    ..Default::default()
                });
            }
            // Without this, Cluster Autoscaler won't scale down a node running
            // a console pod, because the pod has local emptyDir storage.
            pod_template_annotations.insert(
                "cluster-autoscaler.kubernetes.io/safe-to-evict-local-volumes".to_owned(),
                "tmp,nginx-conf".to_owned(),
            );
        }

        let scheme = if let Some(secret_name) = self.external_certificate_secret_name(console) {
            volumes.push(Volume {
                name: "external-certificate".to_owned(),
                secret: Some(SecretVolumeSource {
                    default_mode: Some(0o400),
                    secret_name: Some(secret_name),
                    items: None,
                    optional: Some(false),
                }),
                ..Default::default()
            });
            volume_mounts.push(VolumeMount {
                name: "external-certificate".to_owned(),
                mount_path: "/nginx/tls".to_owned(),
                read_only: Some(true),
                ..Default::default()
            });
            env.push(EnvVar {
                name: "MZ_NGINX_LISTENER_CONFIG".to_string(),
                value: Some(format!(
                    "listen {} ssl;
ssl_certificate /nginx/tls/tls.crt;
ssl_certificate_key /nginx/tls/tls.key;",
                    self.config.console_http_port
                )),
                ..Default::default()
            });
            Some("HTTPS".to_owned())
        } else {
            env.push(EnvVar {
                name: "MZ_NGINX_LISTENER_CONFIG".to_string(),
                value: Some(format!("listen {};", self.config.console_http_port)),
                ..Default::default()
            });
            Some("HTTP".to_owned())
        };

        let probe = Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/".to_string()),
                port: IntOrString::Int(self.config.console_http_port.into()),
                scheme,
                ..Default::default()
            }),
            ..Default::default()
        };

        let security_context = if self.config.enable_security_context {
            // Since we want to adhere to the most restrictive security context, all
            // of these fields have to be set how they are.
            // See https://kubernetes.io/docs/concepts/security/pod-security-standards/#restricted
            Some(SecurityContext {
                run_as_non_root: Some(true),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_string()]),
                    ..Default::default()
                }),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_string(),
                    ..Default::default()
                }),
                allow_privilege_escalation: Some(false),
                read_only_root_filesystem: Some(true),
                ..Default::default()
            })
        } else {
            None
        };

        let container = Container {
            name: "console".to_owned(),
            image: Some(console.spec.console_image_ref.clone()),
            image_pull_policy: Some(self.config.image_pull_policy.to_string()),
            ports: Some(ports),
            env: Some(env),
            startup_probe: Some(Probe {
                period_seconds: Some(1),
                failure_threshold: Some(10),
                ..probe.clone()
            }),
            readiness_probe: Some(Probe {
                period_seconds: Some(30),
                failure_threshold: Some(1),
                ..probe.clone()
            }),
            liveness_probe: Some(Probe {
                period_seconds: Some(30),
                ..probe.clone()
            }),
            resources: console
                .spec
                .resource_requirements
                .clone()
                .or_else(|| self.config.console_default_resources.clone()),
            security_context,
            volume_mounts: Some(volume_mounts),
            ..Default::default()
        };

        let match_labels = pod_template_labels.clone();
        pod_template_labels.extend(recommended_k8s_labels("console".into()));

        let deployment_spec = DeploymentSpec {
            replicas: Some(console.replicas()),
            selector: LabelSelector {
                match_labels: Some(match_labels),
                ..Default::default()
            },
            template: PodTemplateSpec {
                // not using managed_resource_meta because the pod should be
                // owned by the deployment, not the materialize instance
                metadata: Some(ObjectMeta {
                    labels: Some(pod_template_labels),
                    annotations: (!pod_template_annotations.is_empty())
                        .then_some(pod_template_annotations),
                    ..Default::default()
                }),
                spec: Some(PodSpec {
                    containers: vec![container],
                    node_selector: Some(
                        self.config
                            .console_node_selector
                            .iter()
                            .map(|selector| (selector.key.clone(), selector.value.clone()))
                            .collect(),
                    ),
                    affinity: self.config.console_affinity.clone(),
                    tolerations: self.config.console_tolerations.clone(),
                    scheduler_name: self.config.scheduler_name.clone(),
                    volumes: Some(volumes),
                    security_context: Some(PodSecurityContext {
                        fs_group: Some(101),
                        ..Default::default()
                    }),
                    // `None` rather than `Some(true)` when disabled, so the
                    // pod spec is unchanged from before user namespace support.
                    host_users: self.config.enable_user_namespaces.then_some(false),
                    ..Default::default()
                }),
            },
            ..Default::default()
        };

        Deployment {
            metadata: ObjectMeta {
                ..console.managed_resource_meta(console.deployment_name())
            },
            spec: Some(deployment_spec),
            status: None,
        }
    }

    fn create_console_service_object(&self, console: &Console) -> Service {
        let selector =
            btreemap! {"materialize.cloud/name".to_string() => console.deployment_name()};

        let ports = vec![ServicePort {
            name: Some("http".to_string()),
            protocol: Some("TCP".to_string()),
            port: self.config.console_http_port.into(),
            target_port: Some(IntOrString::Int(self.config.console_http_port.into())),
            ..Default::default()
        }];

        let spec = ServiceSpec {
            type_: Some("ClusterIP".to_string()),
            cluster_ip: Some("None".to_string()),
            selector: Some(selector),
            ports: Some(ports),
            ..Default::default()
        };

        Service {
            metadata: console.managed_resource_meta(console.service_name()),
            spec: Some(spec),
            status: None,
        }
    }

    // TODO: remove this once everyone is upgraded to an orchestratord
    // version with the separate console operator
    async fn fix_deployment(
        &self,
        deployment_api: &Api<Deployment>,
        new_deployment: &Deployment,
    ) -> Result<(), Error> {
        let Some(mut existing_deployment) =
            get_resource(deployment_api, &new_deployment.name_unchecked()).await?
        else {
            return Ok(());
        };

        if existing_deployment.spec.as_ref().unwrap().selector
            == new_deployment.spec.as_ref().unwrap().selector
        {
            return Ok(());
        }

        warn!("found existing deployment with old label selector, fixing");

        // this is sufficient because the new labels are a superset of the
        // old labels, so the existing label selector should still be valid
        existing_deployment
            .spec
            .as_mut()
            .unwrap()
            .template
            .metadata
            .as_mut()
            .unwrap()
            .labels = new_deployment
            .spec
            .as_ref()
            .unwrap()
            .template
            .metadata
            .as_ref()
            .unwrap()
            .labels
            .clone();

        // using await_condition is not ideal in a controller loop, but this
        // is very temporary and will only ever happen once, so this feels
        // simpler than trying to introduce an entire state machine here
        replace_resource(deployment_api, &existing_deployment).await?;
        await_condition(
            deployment_api.clone(),
            &existing_deployment.name_unchecked(),
            |deployment: Option<&Deployment>| {
                let observed_generation = deployment
                    .and_then(|deployment| deployment.status.as_ref())
                    .and_then(|status| status.observed_generation)
                    .unwrap_or(0);
                let current_generation = deployment
                    .and_then(|deployment| deployment.meta().generation)
                    .unwrap_or(0);
                let previous_generation = existing_deployment.meta().generation.unwrap_or(0);
                observed_generation == current_generation
                    && current_generation > previous_generation
            },
        )
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
        await_condition(
            deployment_api.clone(),
            &existing_deployment.name_unchecked(),
            is_deployment_completed(),
        )
        .await
        .map_err(|e| anyhow::anyhow!(e))?;

        // delete the deployment but leave the pods around (via
        // DeleteParams::orphan)
        match kube::runtime::wait::delete::delete_and_finalize(
            deployment_api.clone(),
            &existing_deployment.name_unchecked(),
            &DeleteParams::orphan(),
        )
        .await
        {
            Ok(_) => {}
            Err(kube::runtime::wait::delete::Error::Delete(kube::Error::Api(e)))
                if e.code == 404 =>
            {
                // the resource already doesn't exist
            }
            Err(e) => return Err(anyhow::anyhow!(e).into()),
        }

        // now, the normal apply of the new deployment (in the main loop)
        // will take over the existing pods from the old deployment we just
        // deleted, since we already updated the pod labels to be the same as
        // the new label selector

        Ok(())
    }
}

/// Pod template annotation holding a hash of the console's external
/// certificate, so that a changed certificate rolls the console pods.
pub const EXTERNAL_CERT_HASH_ANNOTATION: &str = "materialize.cloud/external-cert-hash";

/// The keys of an external certificate Secret that nginx reads.
const EXTERNAL_CERT_KEYS: [&str; 2] = ["tls.crt", "tls.key"];

/// A hash of the certificate and key in an external certificate Secret, or
/// `None` if the Secret holds neither.
pub fn external_certificate_hash(secret: &Secret) -> Option<String> {
    let data = secret.data.as_ref()?;
    if !EXTERNAL_CERT_KEYS.iter().any(|key| data.contains_key(*key)) {
        return None;
    }
    let mut hasher = Sha256::new();
    for key in EXTERNAL_CERT_KEYS {
        let value = data
            .get(key)
            .map(|value| value.0.as_slice())
            .unwrap_or_default();
        // Length-prefix each value so the boundary between them is unambiguous.
        hasher.update(u64::try_from(value.len()).expect("fits").to_le_bytes());
        hasher.update(value);
    }
    Some(hex::encode(hasher.finalize()))
}

/// The external certificate hash on a console deployment's pod template, if
/// any.
pub fn deployed_external_certificate_hash(deployment: &Deployment) -> Option<String> {
    deployment
        .spec
        .as_ref()?
        .template
        .metadata
        .as_ref()?
        .annotations
        .as_ref()?
        .get(EXTERNAL_CERT_HASH_ANNOTATION)
        .cloned()
}

/// Whether `console` may mount the Secret `name` in `namespace` as its
/// external certificate.
///
/// This matches both a Secret named by `secretName` and the Secret
/// cert-manager writes the operator-managed Certificate to. It does not
/// consult the operator's default certificate specs, so it can match a
/// console that serves no TLS; reconciling that console is harmless.
///
/// A Console has no status until its first reconcile, and the managed Secret's
/// name is derived from the status. Such a Console only matches by
/// `secretName`. Writing its status reconciles it anyway.
pub fn console_uses_external_certificate_secret(
    console: &Console,
    namespace: &str,
    name: &str,
) -> bool {
    console.meta().namespace.as_deref() == Some(namespace)
        && (existing_certificate_secret(&console.spec.external_certificate_spec) == Some(name)
            || (console.status.is_some() && console.external_certificate_secret_name() == name))
}

#[async_trait::async_trait]
impl k8s_controller::Context for Context {
    type Resource = Console;
    type Error = Error;

    #[instrument(fields())]
    async fn apply(
        &self,
        client: Client,
        console: &Self::Resource,
        metadata: &mut TraceMetadata,
    ) -> Result<Option<Action>, Self::Error> {
        if console.status.is_none() {
            let step = metadata.step("initialize_status");
            let console_api: Api<Console> =
                Api::namespaced(client.clone(), &console.meta().namespace.clone().unwrap());
            let mut new_console = console.clone();
            new_console.status = Some(console.status());
            console_api
                .replace_status(
                    &console.name_unchecked(),
                    &PostParams::default(),
                    &new_console,
                )
                .await?;
            step.finish(Outcome::Completed);
            // Updating the status should trigger a reconciliation
            // which will include a status this time.
            return Ok(None);
        }

        let namespace = console.namespace();
        let network_policy_api: Api<NetworkPolicy> = Api::namespaced(client.clone(), &namespace);
        let configmap_api: Api<ConfigMap> = Api::namespaced(client.clone(), &namespace);
        let deployment_api: Api<Deployment> = Api::namespaced(client.clone(), &namespace);
        let service_api: Api<Service> = Api::namespaced(client.clone(), &namespace);
        let certificate_api: Api<Certificate> = Api::namespaced(client.clone(), &namespace);
        let secret_api: Api<Secret> = Api::namespaced(client.clone(), &namespace);
        let pdb_api: Api<PodDisruptionBudget> = Api::namespaced(client.clone(), &namespace);

        // Reject an invalid certificate spec before the deployment mounts it.
        validate_external_certificate_spec(&console.spec.external_certificate_spec)?;

        let step = metadata.step("network_policies");
        trace!("creating new network policies");
        let network_policies = self.create_network_policies(console);
        for network_policy in &network_policies {
            apply_resource(&network_policy_api, network_policy).await?;
        }
        step.finish(if network_policies.is_empty() {
            Outcome::Skipped
        } else {
            Outcome::Completed
        });

        let step = metadata.step("configmap");
        trace!("creating new console configmap");
        let console_configmap = self.create_console_app_configmap_object(console);
        apply_resource(&configmap_api, &console_configmap).await?;
        step.finish(Outcome::Completed);

        let step = metadata.step("deployment");
        trace!("creating new console deployment");
        let external_cert_hash = match self.external_certificate_secret_name(console) {
            Some(name) => {
                let hash = get_resource(&secret_api, &name)
                    .await?
                    .and_then(|secret| external_certificate_hash(&secret));
                match hash {
                    Some(hash) => Some(hash),
                    // The Secret is missing or has no certificate, for
                    // example because cert-manager has not issued it yet or
                    // because it is being replaced. Keep the hash the
                    // deployment already has, if any: dropping it would roll
                    // the console onto pods that can't mount the Secret. The
                    // Secret watch reconciles again once it appears.
                    None => get_resource(&deployment_api, &console.deployment_name())
                        .await?
                        .as_ref()
                        .and_then(deployed_external_certificate_hash),
                }
            }
            None => None,
        };
        let console_deployment =
            self.create_console_deployment_object(console, external_cert_hash.as_deref());
        self.fix_deployment(&deployment_api, &console_deployment)
            .await?;
        apply_resource(&deployment_api, &console_deployment).await?;
        step.finish(Outcome::Completed);

        let step = metadata.step("pod_disruption_budget");
        let pdb = pod_disruption_budget(
            console.managed_resource_meta(console.deployment_name()),
            &console_deployment,
        );
        apply_resource(&pdb_api, &pdb).await?;
        step.finish(Outcome::Completed);

        let step = metadata.step("service");
        trace!("creating new console service");
        let console_service = self.create_console_service_object(console);
        apply_resource(&service_api, &console_service).await?;
        step.finish(Outcome::Completed);

        let step = metadata.step("certificate");
        let console_external_certificate = self.create_console_external_certificate(console)?;
        if let Some(certificate) = &console_external_certificate {
            trace!("creating new console external certificate");
            apply_resource(&certificate_api, certificate).await?;
            step.finish(Outcome::Completed);
        } else if let Some(secret_name) =
            existing_certificate_secret(&console.spec.external_certificate_spec)
        {
            // The certificate comes from an existing Secret, so stop managing
            // any Certificate created before the switch.
            trace!("deleting console external certificate");
            delete_replaced_certificate(
                &certificate_api,
                console,
                &console.external_certificate_name(),
                &console.external_certificate_secret_name(),
                secret_name,
            )
            .await?;
            step.finish(Outcome::Completed);
        } else {
            step.finish(Outcome::Skipped);
        }

        let step = metadata.step("sync_status");
        self.sync_deployment_status(&client, console).await?;
        step.finish(Outcome::Completed);

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use k8s_openapi::ByteString;
    use mz_cloud_resources::crd::MaterializeExternalCertSpec;
    use mz_cloud_resources::crd::console::v1alpha1::ConsoleSpec;

    use super::*;

    fn test_context(enable_prometheus_scrape_annotations: bool) -> Context {
        Context::new(Config {
            enable_security_context: false,
            enable_user_namespaces: false,
            enable_prometheus_scrape_annotations,
            image_pull_policy: KubernetesImagePullPolicy::IfNotPresent,
            scheduler_name: None,
            console_node_selector: vec![],
            console_affinity: None,
            console_tolerations: None,
            console_default_resources: None,
            network_policies_ingress_enabled: false,
            network_policies_ingress_cidrs: vec![],
            default_certificate_specs: DefaultCertificateSpecs::default(),
            console_http_port: 8080,
            console_internal_http_port: 8081,
            balancerd_http_port: 6876,
        })
    }

    fn test_console() -> Console {
        let mut console = Console::new(
            "test",
            ConsoleSpec {
                console_image_ref: "materialize/console:v0.0.0".to_owned(),
                ..Default::default()
            },
        );
        console.metadata.namespace = Some("test".to_owned());
        console.metadata.uid = Some("test".to_owned());
        console.status = Some(console.status());
        console
    }

    #[mz_ore::test]
    fn user_namespaces_set_host_users() {
        for (enabled, expected) in [(false, None), (true, Some(false))] {
            let mut context = test_context(false);
            context.config.enable_user_namespaces = enabled;
            let pod = context
                .create_console_deployment_object(&test_console(), None)
                .spec
                .unwrap()
                .template
                .spec
                .unwrap();
            assert_eq!(pod.host_users, expected);
        }
    }

    #[mz_ore::test]
    fn metrics_listener_is_exposed_and_annotated_when_enabled() {
        for annotate in [false, true] {
            let deployment =
                test_context(annotate).create_console_deployment_object(&test_console(), None);
            let template = deployment.spec.unwrap().template;
            let container = &template.spec.unwrap().containers[0];

            let port = container
                .ports
                .iter()
                .flatten()
                .find(|port| port.name.as_deref() == Some("internal-http"))
                .expect("the metrics port is declared");
            assert_eq!(port.container_port, 8081);
            let listener = container
                .env
                .iter()
                .flatten()
                .find(|var| var.name == "MZ_NGINX_METRICS_LISTENER_CONFIG")
                .expect("nginx is told where to listen");
            assert_eq!(listener.value.as_deref(), Some("listen 8081;"));

            let scrape_port = template
                .metadata
                .and_then(|meta| meta.annotations)
                .and_then(|annotations| annotations.get("prometheus.io/port").cloned());
            assert_eq!(scrape_port.as_deref(), annotate.then_some("8081"));
        }
    }

    #[mz_ore::test]
    fn external_certificate_from_existing_secret() {
        let mut console = test_console();
        console.spec.external_certificate_spec = Some(MaterializeExternalCertSpec {
            secret_name: Some("wildcard-tls".to_owned()),
            ..Default::default()
        });
        let context = test_context(false);
        assert!(
            context
                .create_console_external_certificate(&console)
                .unwrap()
                .is_none()
        );
        let pod = context
            .create_console_deployment_object(&console, None)
            .spec
            .unwrap()
            .template
            .spec
            .unwrap();
        let secret = pod
            .volumes
            .iter()
            .flatten()
            .find(|volume| volume.name == "external-certificate")
            .and_then(|volume| volume.secret.as_ref())
            .and_then(|secret| secret.secret_name.as_deref());
        assert_eq!(secret, Some("wildcard-tls"));
        let listener = pod.containers[0]
            .env
            .iter()
            .flatten()
            .find(|var| var.name == "MZ_NGINX_LISTENER_CONFIG")
            .and_then(|var| var.value.clone())
            .unwrap();
        assert!(listener.starts_with("listen 8080 ssl;"), "{listener}");
        assert!(listener.contains("ssl_certificate /nginx/tls/tls.crt;"));
        assert!(listener.contains("ssl_certificate_key /nginx/tls/tls.key;"));
    }

    fn tls_secret(cert: &str, key: &str) -> Secret {
        Secret {
            data: Some(btreemap! {
                "tls.crt".to_owned() => ByteString(cert.as_bytes().to_vec()),
                "tls.key".to_owned() => ByteString(key.as_bytes().to_vec()),
                "ca.crt".to_owned() => ByteString(b"ca".to_vec()),
            }),
            ..Default::default()
        }
    }

    #[mz_ore::test]
    fn external_certificate_hash_tracks_cert_and_key() {
        let hash = external_certificate_hash(&tls_secret("cert", "key")).unwrap();
        assert_eq!(
            external_certificate_hash(&tls_secret("cert", "key")).as_ref(),
            Some(&hash)
        );
        assert_ne!(
            external_certificate_hash(&tls_secret("cert2", "key")).as_ref(),
            Some(&hash)
        );
        assert_ne!(
            external_certificate_hash(&tls_secret("cert", "key2")).as_ref(),
            Some(&hash)
        );
        // Moving bytes between the values changes the hash.
        assert_ne!(
            external_certificate_hash(&tls_secret("cer", "tkey")).as_ref(),
            Some(&hash)
        );
        // Other keys do not affect it.
        let mut secret = tls_secret("cert", "key");
        secret
            .data
            .as_mut()
            .unwrap()
            .insert("ca.crt".to_owned(), ByteString(b"other".to_vec()));
        assert_eq!(external_certificate_hash(&secret), Some(hash));
        assert_eq!(external_certificate_hash(&Secret::default()), None);
    }

    #[mz_ore::test]
    fn external_certificate_hash_annotates_pod_template() {
        // Reading the hash back off the deployment is what keeps it in place
        // while the Secret is missing.
        let annotation = |console: &Console, hash: Option<&str>| {
            deployed_external_certificate_hash(
                &test_context(false).create_console_deployment_object(console, hash),
            )
        };
        let mut console = test_console();
        console.spec.external_certificate_spec = Some(MaterializeExternalCertSpec {
            secret_name: Some("wildcard-tls".to_owned()),
            ..Default::default()
        });
        let hash_a = external_certificate_hash(&tls_secret("a", "key")).unwrap();
        let hash_b = external_certificate_hash(&tls_secret("b", "key")).unwrap();
        assert_eq!(annotation(&console, Some(&hash_a)), Some(hash_a.clone()));
        assert_eq!(annotation(&console, Some(&hash_b)), Some(hash_b));
        // No external certificate, so no Secret to hash.
        let console = test_console();
        assert_eq!(
            test_context(false).external_certificate_secret_name(&console),
            None
        );
        assert_eq!(annotation(&console, None), None);
        assert_eq!(
            deployed_external_certificate_hash(&Deployment::default()),
            None
        );
    }

    #[mz_ore::test]
    fn console_uses_external_certificate_secret_matches() {
        let mut console = test_console();
        let managed = console.external_certificate_secret_name();
        assert!(console_uses_external_certificate_secret(
            &console, "test", &managed
        ));
        assert!(!console_uses_external_certificate_secret(
            &console, "other", &managed
        ));
        assert!(!console_uses_external_certificate_secret(
            &console,
            "test",
            "wildcard-tls"
        ));
        console.spec.external_certificate_spec = Some(MaterializeExternalCertSpec {
            secret_name: Some("wildcard-tls".to_owned()),
            ..Default::default()
        });
        assert!(console_uses_external_certificate_secret(
            &console,
            "test",
            "wildcard-tls"
        ));
        // A Console that has no status yet has no managed Secret name to
        // compare, and must not panic.
        console.status = None;
        assert!(console_uses_external_certificate_secret(
            &console,
            "test",
            "wildcard-tls"
        ));
        assert!(!console_uses_external_certificate_secret(
            &console, "test", &managed
        ));
        console.spec.external_certificate_spec = None;
        assert!(!console_uses_external_certificate_secret(
            &console, "test", &managed
        ));
    }
}
