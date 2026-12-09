---
title: "Production readiness checklist: Self-Managed"
description: "The production readiness checklist for self-managed Materialize deployments."
menu:
  main:
    parent: "production-readiness-checklist"
    name: "Self-Managed"
    identifier: "production-readiness-checklist-self-managed"
    weight: 20
---

Work through this checklist with your team before go-live, and again whenever
your setup changes. Each heading links to the guide section that explains it.
If you use Materialize Cloud, use the
[Materialize Cloud checklist](/production-readiness/checklist/cloud/) instead.

To track this checklist in your own repository, wiki, or issue tracker, use
**View as Markdown** at the top of this page and save the file.

{{% include-headless "/headless/production-readiness-checklist-every-deployment" %}}

## Self-managed

These items come from
[Operating self-managed deployments](/production-readiness/self-managed-operations/).

### [Assign ownership and access](/production-readiness/self-managed-operations/#1-ownership-and-access)

- [ ] At least two people can act on Kubernetes, configuration, node pools, the
      metadata database, object storage, network, and metrics and logs,
      including after hours
- [ ] Your team knows what it's allowed to share with Materialize during an
      incident

### [Plan Kubernetes and node capacity](/production-readiness/self-managed-operations/#2-kubernetes-and-node-capacity)

- [ ] Node pools and autoscaler limits can fit your largest clusters, with room
      to resize
- [ ] Your team knows its cloud quotas and capacity for your instance types
- [ ] Kubernetes and node upgrades go through change review

### [Set up the metadata database](/production-readiness/self-managed-operations/#3-metadata-database)

- [ ] The metadata database is dedicated to Materialize
- [ ] Your team understands its failover behavior and has tested failover in
      staging
- [ ] Someone can change its settings quickly in an emergency

### [Check object storage and network](/production-readiness/self-managed-operations/#4-object-storage-and-network)

- [ ] The storage bucket is in the same region as your Kubernetes cluster
- [ ] Every network path Materialize uses is documented, with redundancy for
      shared paths
- [ ] Certificate and credential expiry dates are tracked

### [Manage configuration and upgrades](/production-readiness/self-managed-operations/#5-configuration-versions-and-upgrades)

- [ ] Configuration is managed as code and reviewed
- [ ] You're on a supported version, with a plan to upgrade regularly
- [ ] Upgrades are tested in a staging deployment that matches production

### [Monitor the deployment](/production-readiness/self-managed-operations/#6-monitor-the-deployment)

- [ ] The monitoring stack is running, or metrics and logs are forwarded to
      your own platform
- [ ] An alert receiver is configured and production alerts reach an on-call
      person
- [ ] Platform alerts cover Kubernetes, the metadata database, object storage,
      and network
- [ ] Logs and metrics are kept for at least 30 days

### [Practice mz-debug](/production-readiness/self-managed-operations/#7-practice-running-mz-debug) and [submit your environment profile](/production-readiness/self-managed-operations/#8-exercise-submit-your-environment-profile)

- [ ] Your team has run `mz-debug` successfully and documented how
- [ ] Your environment profile is submitted as a support ticket and saved in
      your runbook
- [ ] Someone owns keeping the environment profile current
