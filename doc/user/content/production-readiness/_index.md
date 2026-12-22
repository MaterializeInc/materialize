---
title: "Production readiness"
description: "How to run Materialize in production: sizing, access, changes, upstream systems, monitoring, escalation, and a go-live checklist."
disable_toc: true
disable_list: true
menu:
  main:
    identifier: "production-readiness"
    name: "Production readiness"
    weight: 95
---

These guides cover how to run Materialize in production and what to have in
place before go-live. They cover your side of the shared responsibility model.
For the full split of who owns what, see the customer responsibility model for
[Materialize Cloud](/materialize-cloud/customer-responsibilities/) or
[self-managed deployments](/self-managed-deployments/customer-responsibilities/).

- [Operating Materialize in production](/production-readiness/operating-materialize/)
  covers the database itself: sizing, access, changes, upstream systems,
  monitoring, and what to have ready when you need help. It applies to every
  deployment.

- [Operating self-managed deployments](/production-readiness/self-managed-operations/)
  covers the infrastructure you run Materialize on: Kubernetes, the metadata
  database, object storage, configuration, upgrades, and monitoring. It applies
  only if you run Materialize yourself.

- [Disaster recovery](/production-readiness/disaster-recovery/) covers recovery
  strategies, how to recover faster, and the recovery characteristics (RPO and
  RTO) of each failure. It applies to every deployment, with sections for what
  differs between Materialize Cloud and self-managed.

- The [production readiness checklist](/production-readiness/checklist/) is a
  short list to work through before go-live, with a version for
  [Materialize Cloud](/production-readiness/checklist/cloud/) and one for
  [self-managed deployments](/production-readiness/checklist/self-managed/).
  Each item points back to the guide section that explains it, and each
  checklist can be downloaded as Markdown with **View as Markdown** on its
  page.
