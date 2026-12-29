---
title: "Customer responsibility model (Self-managed)"
description: "The shared responsibility model for self-managed Materialize deployments."
menu:
  main:
    name: "Customer responsibility model"
    identifier: "sm-customer-responsibilities"
    parent: "sm-deployments"
    weight: 72
---

Self-managed Materialize follows a **shared responsibility model**: Materialize
develops, releases, and supports the software, and you run the platform it
depends on. This page outlines that split. If you use Materialize Cloud, see
the
[Materialize Cloud customer responsibility model](/materialize-cloud/customer-responsibilities/)
instead.

{{% include-headless "/headless/responsibility-model-database" %}}

## Self-managed deployments

On self-managed, your team owns the platform under Materialize. For how to
operate each of these areas, see
[Operating self-managed deployments](/production-readiness/self-managed-operations/).

### Platform

You run and are responsible for Kubernetes and node capacity, the metadata
database, object storage, networking, TLS certificates, and credentials, per
the [deployment guidelines](/self-managed-deployments/deployment-guidelines/).
Materialize is responsible for the behavior of the software you deploy on it.

### Backup and recovery

In addition to source data backups, you are responsible for backing up
Materialize's own state: the metadata database and the object storage bucket.
Follow [Backup and restore](/self-managed-deployments/backup-and-restore/),
including turning on bucket versioning before Materialize first starts.
Disaster recovery of the deployment is yours to plan and test. See [Disaster
recovery](/production-readiness/disaster-recovery/).

### Configuration and upgrades

You decide when to upgrade and how Materialize is configured. Materialize
publishes [release versions](/self-managed-deployments/release-versions/) with
fixes and security patches, and the supported paths in the
[upgrade guide](/self-managed-deployments/upgrading/). Staying on a supported
version is your responsibility.

### Monitoring

You collect and retain metrics and logs and route alerts, using the bundled
monitoring stack or your own platform. See
[Self-managed observability](/observability/self-managed/).

### Responsibility matrix: self-managed

| Area | Materialize responsibilities | Customer responsibilities |
|------|------------------------------|---------------------------|
| Software | - Develop and release Materialize<br>- Fixes and security patches, delivered in releases<br>- Documentation and support | - Deploy supported versions<br>- Apply upgrades |
| Infrastructure | | - Kubernetes and node capacity<br>- Metadata database operation and high availability<br>- Object storage<br>- Network, TLS certificates, and credentials |
| Backups | | - Metadata database backups<br>- Object storage bucket versioning<br>- Source data backups<br>- Disaster recovery of the deployment |
| Configuration and upgrades | - Supported upgrade paths and release notes | - Configuration management<br>- Testing and rolling out upgrades |
| Security | - Security patches, delivered in releases | - Platform and network security<br>- Authentication configuration<br>- Applying releases that carry security fixes |
| Monitoring | | - Collecting and retaining metrics and logs<br>- Alert routing and on-call |

## Before go-live

For how to meet your side of this model in practice, see
[Operating self-managed deployments](/production-readiness/self-managed-operations/)
and work through the
[self-managed production readiness checklist](/production-readiness/checklist/self-managed/).
