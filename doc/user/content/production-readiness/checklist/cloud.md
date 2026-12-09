---
title: "Production readiness checklist: Materialize Cloud"
description: "The production readiness checklist for Materialize Cloud deployments."
menu:
  main:
    parent: "production-readiness-checklist"
    name: "Materialize Cloud"
    identifier: "production-readiness-checklist-cloud"
    weight: 10
---

Work through this checklist with your team before go-live, and again whenever
your setup changes. Each heading links to the guide section that explains it.
If you run Materialize yourself, use the
[Self-Managed checklist](/production-readiness/checklist/self-managed/)
instead.

To track this checklist in your own repository, wiki, or issue tracker, use
**View as Markdown** at the top of this page and save the file.

{{% include-headless "/headless/production-readiness-checklist-every-deployment" %}}

## Materialize Cloud

- [ ] Your region is connected to a monitoring tool such as
      [Datadog](/observability/cloud/datadog/) or
      [Grafana](/observability/cloud/grafana/)
      ([Operating Materialize in production, section 6](/production-readiness/operating-materialize/#6-monitor-materialize))
- [ ] Your team is subscribed to the
      [Materialize status page](https://status.materialize.com/)
- [ ] Your team knows when the weekly maintenance window is, avoids risky
      changes during it, and mutes expected alerts
