---
title: "Production readiness checklist: Self-managed"
description: "The production readiness checklist for self-managed Materialize deployments."
menu:
  main:
    parent: "production-readiness-checklist"
    name: "Self-managed"
    identifier: "production-readiness-checklist-self-managed"
    weight: 20
---

Work through this checklist with your team before go-live, and again whenever
your setup changes. Each item points to the guide section that explains it. If
you use Materialize Cloud, use the
[Materialize Cloud checklist](/production-readiness/checklist/cloud/) instead.

To track this checklist in your own repository, wiki, or issue tracker, use
**View as Markdown** at the top of this page and save the file.

{{% include-headless "/headless/production-readiness-checklist-every-deployment" %}}

## Self-managed

These items come from
[Operating self-managed deployments](/production-readiness/self-managed-operations/).

### Ownership and access ([section 1](/production-readiness/self-managed-operations/#1-ownership-and-access))

- [ ] At least two people can act on Kubernetes, configuration, node pools, the
      metadata database, object storage, network, and metrics and logs,
      including after hours
- [ ] Your team knows what it's allowed to share with Materialize during an
      incident

### Kubernetes and node capacity ([section 2](/production-readiness/self-managed-operations/#2-kubernetes-and-node-capacity))

- [ ] Node pools and autoscaler limits can fit your largest clusters, with room
      to resize
- [ ] Your team knows its cloud quotas and capacity for your instance types
- [ ] Kubernetes and node upgrades go through change review

### Metadata database ([section 3](/production-readiness/self-managed-operations/#3-metadata-database))

- [ ] The metadata database is dedicated to Materialize
- [ ] Your team understands its failover behavior and has tested failover in
      staging
- [ ] Someone can change its settings quickly in an emergency

### Object storage and network ([section 4](/production-readiness/self-managed-operations/#4-object-storage-and-network))

- [ ] The storage bucket is in the same region as your Kubernetes cluster
- [ ] Every network path Materialize uses is documented, with redundancy for
      shared paths
- [ ] Certificate and credential expiry dates are tracked

### Configuration and upgrades ([section 5](/production-readiness/self-managed-operations/#5-configuration-versions-and-upgrades))

- [ ] Configuration is managed as code and reviewed
- [ ] You're on a supported version, with a plan to upgrade regularly
- [ ] Upgrades are tested in a staging deployment that matches production

### Monitoring ([section 6](/production-readiness/self-managed-operations/#6-monitor-the-deployment))

- [ ] The monitoring stack is running, or metrics and logs are forwarded to
      your own platform
- [ ] An alert receiver is configured and production alerts reach an on-call
      person
- [ ] Platform alerts cover Kubernetes, the metadata database, object storage,
      and network
- [ ] Logs and metrics are kept for at least 30 days

### mz-debug and environment profile ([sections 7](/production-readiness/self-managed-operations/#7-practice-running-mz-debug) [and 8](/production-readiness/self-managed-operations/#8-exercise-submit-your-environment-profile))

- [ ] Your team has run `mz-debug` successfully and documented how
- [ ] Your environment profile is submitted as a support ticket and saved in
      your runbook
- [ ] Someone owns keeping the environment profile current
