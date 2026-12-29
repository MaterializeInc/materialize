---
title: "Recovery characteristics (RPO and RTO)"
description: "Reference for Materialize failure modes, recovery point objectives (RPO), and recovery time objectives (RTO), on Materialize Cloud and self-managed deployments."
menu:
  main:
    name: "Recovery characteristics"
    parent: "disaster-recovery"
    weight: 15
aliases:
  - /manage/disaster-recovery/recovery-characteristics/
  - /materialize-cloud/disaster-recovery/recovery-characteristics/
---

The following provides various failure mode impact and recovery characteristics
for Materialize. The database, source, and end-user failures apply to every
deployment. Platform failures and backups differ between [Materialize
Cloud](#materialize-cloud) and [self-managed
deployments](#self-managed-deployments).

In the following tables, RPO is Recovery Point Objective, RTO is Recovery Time
Objective, and RF is Replication Factor.

## Database environment

### `environmentd`

The `environmentd` runs on a single node in a single AZ. `environmentd`
has no data; as such, the RPO is `N/A`.

The component has the following failure characteristics:

{{< yaml-table data="disaster_recovery/environmentd" >}}

{{< annotation type="Key point(s)" >}}

- If `environmentd` becomes unavailable, RTO is non-zero.

- If `environmentd` becomes unavailable, its RTO affects the RTO of the clusters
  as you cannot access data while `environmentd` is unavailable.

{{</ annotation >}}

### Clusters

{{< yaml-table data="disaster_recovery/cluster" >}}

{{< annotation type="Key point(s)" >}}

- Cluster RTO can be affected if the environmentd is down (seconds to minutes).

- For regional failover strategy, you can use a [duplicate Materialize
  environment
  strategy](/production-readiness/disaster-recovery/#level-3-a-duplicate-materialize-environment-inter-region-resilience).

{{</ annotation >}}

## Source errors

Some upstream changes cause a [definite
error](/serve-results/source-stalls/#stalls-and-errors), which requires you to
recreate the affected source or tables.

{{< yaml-table data="disaster_recovery/source" >}}

## End-user error

{{< yaml-table data="disaster_recovery/human" >}}

{{< annotation type="Key point(s)" >}}

- You can use [RBAC](/security/access-control/) to reduce the risk of
  accidentally dropping sources (and other objects) in Materialize.

{{</ annotation >}}

## Materialize Cloud

### System environment

Materialize system components provide core features like database consensus,
durable storage, network access and security, and compute provisioning. These
components are deployed with high available configurations or with automated
recovery mechanisms. However, they can still experience outages due to failures
in underlying providers.

{{< yaml-table data="disaster_recovery/system_environment" >}}

{{< annotation type="Recommendation(s)" >}}
- Use privatelink when possible and configure to use multiple AZs.

- If you are concerned about multi-AZ outages, consider [duplicate Materialize
  environment in second region strategy](/production-readiness/disaster-recovery/#level-3-a-duplicate-materialize-environment-inter-region-resilience)
{{</ annotation>}}

### Regional failure

{{< yaml-table data="disaster_recovery/cloud_regional" >}}

### Materialize data corruption/operations error

{{< yaml-table data="disaster_recovery/mz_operations" >}}

## Self-managed deployments

On self-managed deployments, recovery from a platform failure depends on how you
run the platform. Measure your own RPO and RTO by [testing your recovery
plan](/production-readiness/disaster-recovery/#test-your-recovery-plan).

{{< yaml-table data="disaster_recovery/self_managed_platform" >}}

For what a restore recovers and what it loses, see [Backup and
restore](/self-managed-deployments/backup-and-restore/#data-loss-and-upstream-systems).

## See also

- [Disaster recovery (DR) strategies](/production-readiness/disaster-recovery/)
