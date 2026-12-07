+++
title = "Bring Your Own Cloud (BYOC) on GCP"
description = "Run Materialize inside your own GCP project while Materialize manages provisioning, upgrades, and operations."

[menu.main]
parent = "byoc"
name = "GCP"
identifier = "byoc-gcp"
weight = 50
+++

{{< warning >}}

Early draft, work in progress. Shared for feedback on the BYOC on GCP MVP design. Not official documentation; flows and details will change.

{{< /warning >}}

Materialize Bring Your Own Cloud (BYOC) runs a full Materialize environment inside your own GCP project. Your data never leaves your project: the VPC network, compute (GKE), metadata database (Cloud SQL), and object storage (Cloud Storage) are all created in your project. Materialize manages provisioning, upgrades, and day-to-day operations from its control plane.

BYOC is a good fit if you need:

- **Data residency**: your data stays in your own GCP project and VPC.
- **Network isolation**: your query traffic never traverses Materialize-managed infrastructure.
- **Compliance**: when direct control of the underlying infrastructure is necessary or more suitable for your requirements.
- **Cost visibility**: compute and storage are billed directly to your GCP project.

{{< note >}}
BYOC is set up together with the Materialize team. This guide describes the steps; your Materialize contact coordinates the handoff. BYOC on GCP requires an active BYOC subscription.
{{< /note >}}

## How it works

Your environment runs entirely in a dedicated GCP project that you create for Materialize. The project is the isolation boundary. Materialize provisions and operates the environment through a deployer service account in that project, which Materialize impersonates through Workload Identity Federation. Operational telemetry (logs and metrics) leaves your project so Materialize can monitor and support the deployment.
![BYOC on GCP architecture](/images/byoc-gcp-architecture-v2.svg)

## Prerequisites

- A dedicated GCP project for Materialize, and the region you want to run in.
- Permission to configure Workload Identity Federation and grant IAM roles on that project.
- Quota in that project and region for the machine types, local SSDs, and IP addresses your environment needs, including the temporary overlap while an upgrade rolls. Your Materialize contact will size this with you.
- No inherited organization or folder policy that blocks the permissions Materialize needs. Materialize cannot detect these in advance, so this is worth checking before you start.
- Your IdP details for SSO: metadata for Okta, Entra or another OIDC or SAML provider, and the group-to-role mapping you want.

## Step 1: Share setup details

Materialize provides a Terraform module for granting access, along with its OIDC issuer details. You confirm your target project ID, region, and network ranges with your Materialize contact for provisioning.

## Step 2: Grant access

Apply the provided Terraform module in your dedicated project. It creates a deployer service account with a custom IAM role, plus a Workload Identity pool and provider that trust Materialize's OIDC issuer. Only Materialize's deployer can use that trust. Materialize impersonates the service account with short-lived credentials; no service-account keys are created or shared.

You then share two outputs of the module with Materialize: the deployer service account's email and the Workload Identity provider's resource name.

{{< note >}}
The project should be dedicated to Materialize and contain no other resources. The project is the isolation boundary: Materialize's access does not extend to any of your other projects.
{{< /note >}}

## Step 3: Materialize provisions your environment

Using the access you granted, Materialize provisions your environment in your project: networking (VPC and subnets), compute (GKE with autoscaling), the metadata database (Cloud SQL), object storage (Cloud Storage), and the Materialize instance.

## Step 4: Connect

Once provisioning completes, Materialize shares your connection details. Each environment gets a Materialize-managed DNS name with a publicly signed TLS certificate.

Access can be public but restricted to the IP ranges you allow, or private. For private access, you set up the ingress path in your own network. Materialize shares your stack's network details (VPC, subnet, and node service account) so you can connect with options such as Private Service Connect, Identity-Aware Proxy, or Tailscale.

Reaching your upstream sources from Materialize is ordinary GCP networking, using VPC peering, Shared VPC, Cloud Interconnect, Cloud VPN, or a Private Service Connect endpoint you create.

{{< note >}}
Draft: customer ingress is still being designed and tested. Share your preferred access model with your Materialize contact early.
{{< /note >}}

## Security model

- **No standing keys.** Materialize authenticates through Workload Identity Federation: your project trusts Materialize's OIDC issuer and issues short-lived credentials on demand. No service-account keys are created or stored.
- **A dedicated, isolated project.** Materialize's custom role is scoped to the dedicated project you create; it does not extend to your other projects, your organization, or billing.
- **Single-tenant isolation.** Dedicated GKE, VPC, Cloud SQL, and Cloud Storage in your project.
- **You hold the kill switch.** Remove the Workload Identity Federation trust or the deployer service account's role, or delete the project, at any time to cut access. While access is revoked, your environment keeps serving queries but cannot be upgraded, scaled, or repaired until access is restored.
- **Audited access.** Every action the deployer service account takes is recorded in your project's Cloud Audit Logs. Draft: the support access model is still being designed.

## Authentication

Your people sign in through your own IdP. An Ory deployment runs next to Materialize in your GKE cluster: Kratos federates to Okta, Entra or any OIDC provider, Hydra is the OIDC issuer Materialize validates against, and Polis handles SAML IdPs.

Your IdP groups map to Materialize roles, the same mapping self-managed Advanced SSO uses. Password logins remain available.

## Observability

A monitoring stack is deployed in your project as part of provisioning, with logs, metrics, dashboards, and alerts. Telemetry is stored in your own Cloud Storage, under your retention.

Materialize receives a reduced copy of these logs and metrics so it can monitor and support the deployment. Logs are filtered for secrets before they are sent.

{{< note >}}
Draft: what Materialize receives, and how much of it you can control, is still being finalized.
{{< /note >}}

## Upgrades

Materialize keeps your environment current, applying version upgrades the same way as Materialize Cloud: about weekly, driven from the Materialize control plane. Upgrades are rolling, so a new instance comes up alongside the old one before the old one is removed, and your environment briefly runs both. Node pools autoscale to cover that overlap, so what you need is headroom in your GCP quota rather than idle nodes: enough quota in your region for the temporary extra capacity, and availability in your zones for the machine types you run. Major versions are not skipped, and downgrades are not supported.

## Frequently asked questions

### How do I get started, and what do I need ready?

You need an empty GCP project, rights to configure Workload Identity Federation on it, quota for machines plus local SSDs and IPs, and no inherited org policy blocking the permissions we need. You apply our Terraform module to grant federated access, hand back two of its outputs, and we provision the rest. Expect roughly an hour for the stack and 15 minutes for an environment.

### What access does Materialize have to my environment?

A deployer service account with a custom role, scoped to that one project and impersonated via Workload Identity Federation, with no service account keys and every action landing in your own Cloud Audit Logs. We manage the environment through that grant; telemetry and usage flow outbound-only from your account over mutual TLS, with a per-stack certificate we can revoke. Revoke the trust at any time and the environment keeps serving queries but stops being upgradeable or repairable.

### Is the Materialize control plane shared or dedicated?

Shared. A single Materialize-operated control plane provisions and operates BYOC environments across customers. Your data plane is dedicated: compute, storage, metadata database, and network run in your own project, and queries never leave it. What the shared control plane holds about you is environment metadata, configuration, and operational telemetry, not row-level data from your tables and views.
A dedicated control plane is not part of the BYOC offering. If isolating the control plane is a hard requirement, see next question below.

### When is self-managed the better fit?

BYOC assumes you are comfortable with Materialize holding continuous administrative access to a dedicated project from a shared control plane, under SOC 2 Type II controls. It gives you data residency, a single-tenant data plane, direct infrastructure control, and cloud spend on your own bill.

It does not remove Materialize as an operator of your environment. If your threat model or your auditors require that no vendor holds access to the environment, self-managed Materialize is the right choice: you run, upgrade, and operate it yourself inside your own infrastructure, with no Materialize control plane in the path.

### What data leaves my account?

Logs and metrics. Your full copy stays in your account under your retention. Materialize receives a reduced copy, with logs filtered for secrets before they leave your account.

### What can Materialize support actually see and do?

Support access is used for support reasons only, and cloud audit logs land in your own account. The detailed support access model is still being designed; your Materialize contact can walk you through the current plan.

### How do people authenticate?

Through your own IdP, federated into an Ory stack running in your own cluster, with your groups mapped to Materialize roles. See [Authentication](#authentication).

This answer covers people. User provisioning and authentication for tools and services (such as dbt or CI) are still being designed. Tell your Materialize contact if either is a hard requirement.

### How do my applications and my sources connect?

Access can be public and restricted to IP ranges you allow, or private through an ingress path you set up in your own network, such as Private Service Connect, Identity-Aware Proxy, or Tailscale. See [Step 4: Connect](#step-4-connect). Reaching your sources is ordinary GCP networking: peering, Shared VPC, Interconnect, Cloud VPN, or a PSC endpoint you create.

### How do upgrades work?

About weekly (could be more frequent), similar to our cloud service, driven from our control plane.

## Other clouds

BYOC is in development, on GCP first with AWS to follow; Azure is on the roadmap. See [BYOC on AWS](/byoc/aws/).

## Need help?

Contact your Materialize representative, or reach the [Materialize support team](https://materialize.com/contact).
