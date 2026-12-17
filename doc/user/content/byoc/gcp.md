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

Early draft, work in progress. Shared for customer and internal feedback on the BYOC on GCP MVP design. Not official documentation; flows and details will change.

{{< /warning >}}

## TL;DR

For platform and security reviewers:

- **Access model.** No service account keys. Materialize uses short-lived credentials through Workload Identity Federation, scoped to a dedicated project.
- **What leaves your account.** Telemetry and logs only. They flow outbound over mutual TLS, and logs are filtered for secrets.
- **How to revoke.** Remove the Workload Identity trust or delete the project.
- **Auditability.** Every deployer action is recorded in your Cloud Audit Logs.

## Overview

Materialize Bring Your Own Cloud (BYOC) runs a full Materialize environment inside your own GCP project. The VPC network, compute (GKE), metadata database (Cloud SQL), and object storage (Cloud Storage) are all created in your project, and your data never leaves it. Materialize manages provisioning, upgrades, and operations from its control plane.

BYOC is a good fit if you need:

- **Data residency**: your data stays in your own GCP project and VPC.
- **Network isolation**: query traffic never traverses Materialize-managed infrastructure.
- **Compliance**: you control the underlying infrastructure directly.
- **Cost visibility**: compute and storage are billed to your GCP project.

BYOC is set up together with the Materialize team and requires an active BYOC subscription.

## How it works

Your environment runs in a dedicated GCP project that you create. Materialize provisions and operates it through a deployer service account in that project, which it impersonates through Workload Identity Federation.
![BYOC on GCP architecture](/images/byoc-gcp-architecture-v2.svg)

## Prerequisites

- A dedicated GCP project with no other resources, and the region you want to run in.
- Permission to configure Workload Identity Federation and grant IAM roles on that project.
- Quota in that region for machine types, local SSDs, and IP addresses, including the temporary overlap during upgrades. Your Materialize contact helps size this.
- No inherited organization or folder policy that blocks the permissions Materialize needs. Materialize cannot detect these in advance.
- Your IdP details for SSO: metadata for Okta, Entra, or another OIDC or SAML provider, and your group-to-role mapping.

## Step 1: Share setup details

Materialize provides a Terraform module for granting access and its OIDC issuer details. You confirm your project ID, region, and network ranges.

## Step 2: Grant access

Apply the Terraform module in your dedicated project. It creates a deployer service account with a custom IAM role, plus a Workload Identity pool and provider that trust Materialize's OIDC issuer.

Then share two module outputs with Materialize: the deployer service account's email and the Workload Identity provider's resource name.

## Step 3: Materialize provisions your environment

Materialize provisions the VPC and subnets, GKE with autoscaling, Cloud SQL, Cloud Storage, and the Materialize instance. Expect roughly an hour for the stack and 15 minutes for an environment.

## Step 4: Connect

Each environment gets a Materialize-managed DNS name with a publicly signed TLS certificate.

Access can be public and restricted to IP ranges you allow, or private. For private access, you set up ingress in your own network, with options such as Private Service Connect, Identity-Aware Proxy, or Tailscale. Materialize shares your stack's network details (VPC, subnet, and node service account). See [Private access](/byoc/private-access/) for the Tailscale and Identity-Aware Proxy setups.

Reaching your upstream sources is ordinary GCP networking: VPC peering, Shared VPC, Cloud Interconnect, Cloud VPN, or a Private Service Connect endpoint you create.

{{< note >}}
Draft: customer ingress is still being designed and tested. Share your preferred access model early.
{{< /note >}}

## Security model

- **A dedicated project is the boundary.** Each BYOC stack needs a dedicated GCP project, and the project is the security boundary. Materialize's custom role is scoped to it and does not extend to your other projects, your organization, or billing.
- **No standing keys.** Your project trusts Materialize's OIDC issuer through Workload Identity Federation and issues short-lived credentials on demand. No service account keys are created, stored, or shared.
- **Narrow trust.** The trust is scoped to Materialize's stack deployer identity. A per-customer external ID in the token audience guards against the confused-deputy problem.
- **Guardrails inside the project.** Deny policies stop other service accounts in the project from being impersonated or escalated. A condition limits which roles the deployer can grant. A Principal Access Boundary policy can optionally keep all project service accounts confined to the project.
- **Least-privilege workloads.** Workload service accounts get only logging, monitoring, and Artifact Registry roles. They are denied compute, GKE, and Cloud SQL control-plane access.
- **Single-tenant data plane.** GKE, VPC, Cloud SQL, and Cloud Storage are dedicated to you. The shared control plane holds environment metadata, configuration, and operational telemetry, not row-level data.
- **You can revoke at any time.** Remove the Workload Identity trust or the deployer's role, or delete the project. While access is revoked, your environment keeps serving queries but cannot be upgraded, scaled, or repaired.
- **Audited access.** Every deployer action is recorded in your project's Cloud Audit Logs.

The full IAM role definition and Terraform module are available for review on request. Contact your Materialize account team.

## Authentication

Your people sign in through your own IdP. An Ory deployment runs next to Materialize in your GKE cluster. Kratos federates to Okta, Entra, or any OIDC provider. Hydra is the OIDC issuer Materialize validates against. Polis handles SAML IdPs.

Your IdP groups map to Materialize roles, the same mapping self-managed Advanced SSO uses. Password logins remain available.

User provisioning and authentication for tools and services (such as dbt or CI) are still being designed.

## Observability

A monitoring stack with logs, metrics, dashboards, and alerts runs in your project. Telemetry is stored in your own Cloud Storage, under your retention.

Materialize receives a reduced copy of logs and metrics. It flows outbound only, over mutual TLS, with a per-stack certificate Materialize can revoke. Logs are filtered for secrets before they leave your project.

{{< note >}}
Draft: what Materialize receives, and how much of it you can control, is still being finalized.
{{< /note >}}

## Upgrades

Materialize upgrades your environment about weekly from its control plane, like Materialize Cloud. Upgrades are rolling, so your environment briefly runs a new instance alongside the old one. Node pools autoscale to cover the overlap. You need quota headroom and machine type availability in your zones, not idle nodes. Major versions are not skipped, and downgrades are not supported.

## Frequently asked questions

See [Security model](#security-model) for access and revocation, [Observability](#observability) for data leaving your account, [Authentication](#authentication) for sign-in, and [Step 4: Connect](#step-4-connect) for networking.

### Is the Materialize control plane shared or dedicated?

Shared. One Materialize-operated control plane serves BYOC environments across customers. Your data plane is dedicated, and queries never leave your project. A dedicated control plane is not offered.

### When is self-managed the better fit?

BYOC gives Materialize continuous administrative access to a dedicated project from a shared control plane, under SOC 2 Type II controls. If your threat model or auditors require that no vendor holds access, choose self-managed Materialize. You operate it yourself, with no Materialize control plane in the path.

### What can Materialize support see and do?

Support access is used for support reasons only, and audit logs land in your own project. The detailed support access model is still being designed.

## Other clouds

BYOC is in development, on GCP first with AWS to follow. Azure is on the roadmap. See [BYOC on AWS](/byoc/aws/).

## Need help?

Contact your Materialize representative, or reach the [Materialize support team](https://materialize.com/contact).
