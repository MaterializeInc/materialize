# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.


locals {
  replay_services = {
    postgres        = { pod = "postgres", port = 5432 }
    kafka           = { pod = "kafka", port = 9092 }
    schema-registry = { pod = "kafka", port = 8081 }
  }
  replay_upstreams = {
    postgres = {
      image = "postgres:17"
      uid   = 999
      data  = "/var/lib/postgresql/data"
      disk  = "1Ti"
      args = [
        "postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=200",
        "-c", "max_wal_senders=200", "-c", "max_connections=500"
      ]
      env = { POSTGRES_PASSWORD = "postgres", PGDATA = "/var/lib/postgresql/data/pgdata" }
    }
    kafka = {
      image = try(var.replay.broker_image, "")
      uid   = 101
      data  = "/var/lib/redpanda/data"
      disk  = "500Gi"
      args = [
        "redpanda", "start", "--mode=dev-container", "--smp=2", "--memory=6G",
        "--kafka-addr=0.0.0.0:9092", "--advertise-kafka-addr=kafka:9092",
        "--schema-registry-addr=0.0.0.0:8081",
        "--set", "redpanda.topic_memory_per_partition=4096",
      ]
      env = {}
    }
  }
  replay_security_context = {
    allowPrivilegeEscalation = false
    capabilities             = { drop = ["ALL"] }
  }
}

module "replay_volumes" {
  count  = var.replay == null ? 0 : 1
  source = "git::https://github.com/MaterializeInc/materialize-terraform-self-managed.git//aws/modules/ebs-csi-driver?ref=v19.4.0"

  name_prefix       = var.name_prefix
  oidc_provider_arn = module.eks.oidc_provider_arn
  oidc_issuer_url   = module.eks.cluster_oidc_issuer_url
  node_selector     = local.generic_node_labels
  tags              = var.tags
  kubeconfig_data   = local.kubeconfig_data

  depends_on = [module.nodepool_generic, module.coredns, module.aws_lbc]
}

# Parallel COPY on the large capture reached 8,500 IOPS and 270 MiB/s.
resource "kubernetes_storage_class_v1" "replay_postgres" {
  count = var.replay == null ? 0 : 1
  metadata {
    name = "replay-postgres"
  }
  storage_provisioner = "ebs.csi.aws.com"
  reclaim_policy      = "Delete"
  volume_binding_mode = "WaitForFirstConsumer"
  parameters = {
    type       = "gp3"
    encrypted  = "true"
    iops       = "12000"
    throughput = "500"
  }
  depends_on = [module.replay_volumes]
}

resource "kubernetes_service_v1" "replay" {
  for_each = var.replay == null ? {} : local.replay_services

  metadata {
    name      = each.key
    namespace = local.materialize_instance_namespace
  }
  spec {
    selector = { upstream = each.value.pod }
    port {
      port = each.value.port
    }
  }
  depends_on = [module.materialize_instance]
}

resource "kubectl_manifest" "replay" {
  for_each = var.replay == null ? toset([]) : toset(keys(local.replay_upstreams))

  yaml_body = yamlencode({
    apiVersion = "v1"
    kind       = "Pod"
    metadata = {
      name        = each.key
      namespace   = local.materialize_instance_namespace
      labels      = { upstream = each.key }
      annotations = { "karpenter.sh/do-not-disrupt" = "true" }
    }
    spec = {
      restartPolicy                = "Never"
      automountServiceAccountToken = false
      nodeSelector                 = local.generic_node_labels
      securityContext = {
        runAsNonRoot   = true
        runAsUser      = local.replay_upstreams[each.key].uid
        fsGroup        = local.replay_upstreams[each.key].uid
        seccompProfile = { type = "RuntimeDefault" }
      }
      containers = [{
        name            = each.key
        image           = local.replay_upstreams[each.key].image
        args            = local.replay_upstreams[each.key].args
        env             = [for k, v in local.replay_upstreams[each.key].env : { name = k, value = v }]
        securityContext = local.replay_security_context
        resources       = { requests = { cpu = "2", memory = "8Gi" } }
        volumeMounts    = [{ name = "data", mountPath = local.replay_upstreams[each.key].data }]
        readinessProbe = {
          tcpSocket = { port = local.replay_services[each.key].port }
        }
      }]
      volumes = [{
        name = "data"
        ephemeral = {
          volumeClaimTemplate = {
            spec = {
              storageClassName = each.key == "postgres" ? kubernetes_storage_class_v1.replay_postgres[0].metadata[0].name : module.replay_volumes[0].storage_class_name
              accessModes      = ["ReadWriteOnce"]
              resources        = { requests = { storage = local.replay_upstreams[each.key].disk } }
            }
          }
        }
      }]
    }
  })

  depends_on = [kubernetes_service_v1.replay]
}

# The client owns the long-lived SQL and ingestion sessions. Keep them off
# Kubernetes API streams, which can disconnect during a rollout.
resource "kubectl_manifest" "replay_client" {
  count = var.replay == null ? 0 : 1
  yaml_body = yamlencode({
    apiVersion = "v1"
    kind       = "Pod"
    metadata = {
      name        = "replay"
      namespace   = local.materialize_instance_namespace
      annotations = { "karpenter.sh/do-not-disrupt" = "true" }
    }
    spec = {
      restartPolicy                = "Never"
      automountServiceAccountToken = false
      nodeSelector                 = local.generic_node_labels
      securityContext = {
        runAsNonRoot   = true
        runAsUser      = 1000
        seccompProfile = { type = "RuntimeDefault" }
      }
      containers = [{
        name            = "replay"
        image           = var.replay.client_image
        workingDir      = "/tmp"
        securityContext = local.replay_security_context
        resources       = { requests = { cpu = "12", memory = "24Gi" } }
        env = [
          { name = "HOME", value = "/tmp" },
          { name = "MZ_ROOT", value = "/tmp" },
        ]
        command = ["sh", "-ec", "until test -f start; do sleep 1; done; exec python3 -u -m materialize.workload_replay.cluster_client"]
      }]
    }
  })
  depends_on = [module.materialize_instance]
}
