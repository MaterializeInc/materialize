---
title: "Customer responsibility model (Cloud)"
description: "Details about the Materialize Cloud's customer responsibility model."
menu:
  main:
    name: "Customer responsibility model"
    parent: 'materialize-cloud'
    weight: 30
aliases:
  - /customer-responsibilities/
---

The Materialize Cloud platform is built with a **shared responsibility model**
to ensure the highest levels of data integrity, availability, and resilience.
This page outlines the specific responsibilities of customers to manage their
data and connectivity effectively. If you run Materialize yourself, see the
[self-managed customer responsibility model](/self-managed-deployments/customer-responsibilities/)
instead.

{{% include-headless "/headless/responsibility-model-database" %}}

## Materialize Cloud

On Materialize Cloud, Materialize operates the platform: infrastructure,
upgrades, platform security, and backups of core system state and ingested
data. Your responsibilities cover your side of the connection and your
account.

### Backup

Materialize maintains backups of core system state and ingested data to ensure
timely recovery in the event of an outage. The data of record is expected to be
maintained in upstream customer systems.

### Availability

While we strive to provide high availability, customers play a vital role in
managing their end of the connection to maintain uninterrupted availability.
This includes:

- **Redundant connectivity.** Establishing redundant network paths to
    Materialize can help avoid single points of failure.

- **Load balancing.** Utilizing load balancers to distribute traffic
    efficiently and enhance resilience.

- **Disaster recovery planning.** Incorporating our service into your broader
    disaster recovery plan to ensure business continuity.

### Account management

Tenant accounts and account permissions are set by the customer. 2FA, SSO, and
password requirements are configurable and highly recommended.

### Responsibility matrix: Materialize Cloud

| Area | Materialize responsibilities | Customer responsibilities |
|------|------------------------------|---------------------------|
| Infrastructure | - Platform maintenance and updates<br>- System availability<br>- Core service reliability | - Client-side infrastructure<br>- Network connectivity<br>- Load balancing configuration |
| Backups | - Core system state<br>- Ingested data | |
| Availability | - Core service availability<br>- Core platform disaster recovery | - Redundant connectivity<br>- Load balancing configuration<br>- Disaster recovery of customer-owned infrastructure |
| Account management | - Tenant account creation | - Configure and maintain SSO integration<br>- Enable and configure MFA |
| Security | - Platform security<br>- Security patches and vulnerability management | - Account security<br>- Access management<br>- Authentication configuration |
| Monitoring | - Platform health monitoring<br>- System performance metrics | - Connection monitoring<br>- Workload monitoring and alerting |

## Before go-live

For how to meet your side of this model in practice, see
[Operating Materialize in production](/production-readiness/operating-materialize/)
and work through the
[Materialize Cloud production readiness checklist](/production-readiness/checklist/cloud/).

If you have any questions or need further clarification on your
responsibilities, please [contact support](https://materialize.com/support/).
