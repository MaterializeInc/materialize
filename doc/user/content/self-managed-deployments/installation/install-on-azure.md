---
title: "Install on Azure"
description: "Install Materialize on Azure using the Terraform module."
menu:
  main:
    parent: "installation"
    identifier: "install-on-azure"
    weight: 20
---

Materialize provides a set of modular [Terraform
modules](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main)
that can be used to deploy all services required for Materialize to run on Azure.
These modules serve as composable building blocks that you can integrate into
existing DevOps workflows, either as a full set or individually.

{{% self-managed/materialize-components-sentence %}} The example on this page
deploys a complete Materialize environment on Azure using the modular Terraform
setup from this repository.

{{< note >}}

{{< self-managed/terraform-disclaimer >}}

{{< /note >}}

## What Gets Created

This example provisions the following infrastructure:

### Resource Group

| Resource | Description |
|----------|-------------|
| Resource Group | New resource group to contain all resources |

### Networking

| Resource | Description |
|----------|-------------|
| Virtual Network | 20.0.0.0/16 address space |
| AKS Subnet | 20.0.0.0/20 with NAT Gateway association and service endpoints for Storage and SQL |
| PostgreSQL Subnet | 20.0.16.0/24 delegated to PostgreSQL Flexible Server |
| NAT Gateway | Standard SKU with static public IP for outbound connectivity |
| Private DNS Zone | For PostgreSQL private endpoint resolution with VNet link |

### Compute

| Resource | Description |
|----------|-------------|
| AKS Cluster | Version 1.35 with Cilium networking (network plugin: azure, data plane: cilium, policy: cilium) |
| Default Node Pool | 2 Standard_D4ps_v6 VMs, labeled for generic workloads |
| Generic NodePool | Node Auto Provisioning adds Standard_D4ps_v6 VMs for generic workloads that don't fit on the default node pool |
| Materialize NodePool | Node Auto Provisioning adds Standard_E4pds_v6 VMs with a 100GB managed OS disk, swap on the local NVMe disk, and dedicated taints for Materialize workloads |
| Managed Identities | AKS cluster identity (used by AKS control plane to provision Azure resources like load balancers and network interfaces) and Workload identity (used by Materialize pods for secure, passwordless authentication to Azure Storage) |

### Database

| Resource | Description |
|----------|-------------|
| Azure PostgreSQL Flexible Server | Version 15 |
| SKU | GP_Standard_D2s_v3 (2 vCores, 4GB memory) |
| Storage | 32GB with 7-day backup retention |
| Network Access | Public Network Access is disabled, Private access only (no public endpoint) |
| Database | `materialize` database pre-created |

### Storage

| Resource | Description |
|----------|-------------|
| Storage Account | Premium BlockBlobStorage with LRS replication for Materialize persistence |
| Container | `materialize` blob container |
| Access Control | Workload Identity federation for Kubernetes service account (passwordless authentication via OIDC) |
| Network Access | Currently allows <red>**all traffic**</red>(production deployments should restrict to AKS subnet only traffic) |

### Kubernetes Add-ons

| Resource | Description |
|----------|-------------|
| cert-manager | Certificate management controller for Kubernetes that automates TLS certificate provisioning and renewal |
| Self-signed ClusterIssuer | Provides self-signed TLS certificates for Materialize instance internal communication (balancerd, console). Used by the Materialize instance for secure inter-component communication. |

### Materialize

| Resource | Description |
|----------|-------------|
| Operator | Materialize Kubernetes operator in the `materialize` namespace |
| Instance | Single Materialize instance in the `materialize-environment` namespace |
| Load Balancers | Azure Load Balancers for access to Materialize {{< yaml-table data="self_managed/default_ports" >}}  |

### Observability

On by default starting with v11.0.0 of the Materialize Terraform Modules.
Whenever `enable_observability` is `true`,
the following are created as well:

| Resource | Description |
|----------|-------------|
| Monitoring stack | Grafana, Thanos, Loki, Grafana Alloy, and Alertmanager in the `monitoring` namespace, with the Materialize dashboards pre-installed |
| Blob Containers | Dedicated containers for metrics and logs |
| Grafana PostgreSQL Flexible Server | `B_Standard_B1ms` server holding Grafana's own state (users, API tokens, annotations, dashboard versions) |
| Grafana Load Balancer | Internal Azure Load Balancer for reaching Grafana, allowlisted to `ingress_cidr_blocks` |

This stack requires v10.0.0 or later of the Materialize Terraform Modules,
which replaced an earlier Prometheus-and-Grafana pair. The Grafana database
and load balancer were added in v10.1.0, and are both billable. Starting with
v11.0.0, `enable_observability` defaults to `true`, so set it to `false` if you
do not want the stack. For what the stack stores and where else it can send
it, see [How logs and metrics are
stored](/observability/self-managed/storage/). For reaching Grafana, see
[Grafana](/observability/self-managed/grafana/).

{{< note >}}
Alertmanager installs with a default set of alert rules but no receiver, so no
one is notified until you configure one. Starting with v15.0.0 of the
Materialize Terraform Modules, you configure receivers on the `monitoring`
module. See [Alerting](/observability/self-managed/alerting/).
{{< /note >}}

## Prerequisites

### Azure Account Requirements

An active Azure subscription with appropriate permissions to create:
- AKS clusters
- Azure PostgreSQL Flexible Server instances
- Storage accounts
- Virtual networks and networking resources
- Managed identities and role assignments

### Required Tools

- [Terraform](https://developer.hashicorp.com/terraform/install?product_intent=terraform)
- [Azure CLI](https://learn.microsoft.com/en-us/cli/azure/install-azure-cli)
- [kubectl](https://kubernetes.io/docs/tasks/tools/install-kubectl/)
- [Helm 3.2.0+](https://helm.sh/docs/intro/install/)

### License Key

{{< yaml-table data="self_managed/license_key" >}}

## Reference the modules in your own Terraform

{{% self-managed/terraform-module-source "azure/modules/aks" %}}

## Getting started: Simple example

{{< note >}}

{{< self-managed/terraform-disclaimer >}}

{{< /note >}}


{{< tip >}}

* {{% self-managed/terraform-simple-example-tip %}}

* The simple example used in this tutorial enables [Password
authentication](https://github.com/MaterializeInc/materialize-terraform-self-managed/blob/v10.1.0/azure/examples/simple/main.tf#L429)
for the Materialize instance. To use a different authentication method, update
[`authenticator_kind`](https://github.com/MaterializeInc/materialize-terraform-self-managed/blob/v10.1.0/kubernetes/modules/materialize-instance/README.md#input_authenticator_kind).
See [Authentication](/security/self-managed/authentication/) for the supported
authentication mechanisms.

{{< /tip >}}

### Step 1: Set Up the Environment

1. Open a terminal window.

1. Clone the Materialize Terraform repository and go to the
   `azure/examples/simple` directory.

   ```bash
   git clone https://github.com/MaterializeInc/materialize-terraform-self-managed.git
   cd materialize-terraform-self-managed/azure/examples/simple
   ```

1. Authenticate with Azure.

    ```bash
    az login
    ```

   The command opens a browser window to sign in to Azure. Sign in.

1. Select the subscription and tenant to use. After you have signed in, back in
   the terminal, your tenant and subscription information is displayed.

    ```none
    Retrieving tenants and subscriptions for the selection...

    [Tenant and subscription selection]

    No     Subscription name    Subscription ID                       Tenant
    -----  -------------------  ------------------------------------  ----------------
    [1]*   ...                  ...                                   ...

   The default is marked with an *; the default tenant is '<Tenant>' and
   subscription is '<Subscription Name>' (<Subscription ID>).
   ```

   Select the subscription and tenant.

### Step 2: Configure Terraform Variables

1. Create a `terraform.tfvars` file with the following variables:

   | Variable      | Description                 |
   | -----------   | ----------------------------|
   | `subscription_id`     | Azure subscription ID. |
   | `resource_group_name` | Name for the resource group to create (e.g., `mz-demo-rg`). |
   | `name_prefix`         | Prefix for all resource names (e.g., `simple-demo`). |
   | `location`            | Azure region for deployment (e.g., `westus2`). |
   | `license_key`         | Materialize license key. |
   | `crd_version`         | CRD API version to use for the Materialize instance: `v1` (default starting with Materialize Terraform Modules v4.0.0) or `v1alpha1`. |
   | `tags`                | Map of tags to apply to resources. |

   {{% include-from-yaml data="self_managed/installation"
   name="installation-tfvars-crd-version-tip" %}}

   ```hcl
   subscription_id     = "your-subscription-id"
   resource_group_name = "mz-demo-rg"
   name_prefix         = "simple-demo"
   location            = "westus2"
   license_key         = "your-materialize-license-key"
   crd_version = "v1"   # Default starting with Materialize Terraform Modules v4.0.0. v1 requires Materialize v26.30+.
   tags = {
     environment = "demo"
   }
   # internal_load_balancer = false   # default = true (internal load balancer). You can set to false = public load balancer.
   # ingress_cidr_blocks = ["x.x.x.x/n", ...]
   # k8s_apiserver_authorized_networks  = ["x.x.x.x/n", ...]
   # enable_observability = false   # default = true (install the observability stack).
   # grafana_host = "grafana.example.com"   # Only used when enable_observability = true.
   ```

   {{< note >}}
   With `enable_observability` on, the modules also create a
   `B_Standard_B1ms` PostgreSQL Flexible Server for Grafana's own state and an
   internal load balancer to reach Grafana on. Both are billable. See
   [Grafana](/observability/self-managed/grafana/).
   {{< /note >}}

   {{% include-from-yaml data="self_managed/installation"
   name="installation-tfvars-variables-optional" %}}

### Step 3: Apply the Terraform

1. Initialize the Terraform directory to download the required providers
   and modules:

   ```bash
   terraform init
   ```

1. Apply the Terraform configuration to create the infrastructure.

   ```bash
   terraform apply
   ```

   If you are satisfied with the planned changes, type `yes` when prompted
   to proceed.

1. From the output, you will need the following field(s) to connect:
   - `console_load_balancer_ip` for the Materialize Console
   - `balancerd_load_balancer_ip` to connect PostgreSQL-compatible
     clients/drivers.
   - `external_login_password_mz_system`.

   ```bash
   terraform output -raw <field_name>
   ```

   {{< tip >}}
   Your shell may show an ending marker (such as `%`) because the
   output did not end with a newline. Do not include the marker when using the value.
   {{< /tip >}}

1. Configure `kubectl` to connect to your cluster, replacing:
   - `<your-resource-group-name>` with your resource group name; i.e., the
     `resource_group_name` in the Terraform output or in the
     `terraform.tfvars` file.

   - `<your-aks-cluster-name>` with your cluster name; i.e., the
     `aks_cluster_name` in the Terraform output. For the sample example,
     your cluster name has the form `{prefix_name}-aks`; e.g., `simple-demo-aks`.

   ```bash
   # az aks get-credentials --resource-group <your-resource-group-name> --name <your-aks-cluster-name>
   az aks get-credentials --resource-group $(terraform output -raw resource_group_name) --name $(terraform output -raw aks_cluster_name)
   ```

### Step 4. Optional. Verify the deployment.

1. Check the status of your deployment:
   {{% include-from-yaml data="self_managed/installation"
   name="installation-verify-status" %}}

1. Check the CRD version of the Materialize manifest.
   {{% include-from-yaml data="self_managed/crd_version_checks"
   name="check-crd-version-tf" %}}

### Step 5: Connect to Materialize

You can connect to Materialize via the Materialize Console or
PostgreSQL-compatible tools/drivers using the following ports:

{{< yaml-table data="self_managed/default_ports" >}}

#### Connect using the Materialize Console

{{% include-from-yaml data="self_managed/installation"
name="installation-access-methods" %}}

Using the `console_load_balancer_ip` and `external_login_password_mz_system`
from the Terraform output, you can connect to Materialize via the Materialize
Console.

1. To connect to the Materialize Console, open a browser to
   `https://<console_load_balancer_ip>:8080`, substituting your
   `<console_load_balancer_ip>`.

   From the terminal, you can type:

   ```sh
   open "https://$(terraform output -raw  console_load_balancer_ip):8080/materialize"
   ```

   {{< tip >}}

   {{% include-from-yaml data="self_managed/installation"
   name="install-uses-self-signed-cluster-issuer" %}}

   {{< /tip >}}

1. Log in as `mz_system`, using `external_login_password_mz_system` as the
   password.

1. Create new users and log out.

   In general, other than the initial login to create new users for new
   deployments, avoid using `mz_system` since `mz_system` also used by the
   Materialize Operator for upgrades and maintenance tasks.

   For more information on authentication and authorization for Self-Managed
   Materialize, see:

   - [Authentication](/security/self-managed/authentication/)
   - [Access Control](/security/self-managed/access-control/)

1. Login as one of the created user.

#### Connect using `psql`

{{% include-from-yaml data="self_managed/installation"
name="installation-access-methods" %}}

Using the `balancerd_load_balancer_ip` and `external_login_password_mz_system`
from the Terraform output, you can connect to Materialize via
PostgreSQL-compatible clients/drivers, such as `psql`.

1. To connect using `psql`, in the connection string, specify:
   - `mz_system` as the user
   - `balancerd_load_balancer_ip` as the host
   - `6875` as the port:

   ```bash
   psql "postgres://mz_system@$(terraform output -raw balancerd_load_balancer_ip):6875/materialize"
   ```

   When prompted for the password, enter the
   `external_login_password_mz_system` value.

1. Create new users and log out.

   In general, other than the initial login to create new users for new
   deployments, avoid using `mz_system` since `mz_system` also used by the
   Materialize Operator for upgrades and maintenance tasks.

   For more information on authentication and authorization for Self-Managed
   Materialize, see:

   - [Authentication](/security/self-managed/authentication/)
   - [Access Control](/security/self-managed/access-control/)

1. Login as one of the created user.


## Customizing Your Deployment

{{< tip >}}
To reduce cost in your demo environment, you can tweak VM sizes and database tiers in `main.tf`.
{{< /tip >}}

You can customize each Terraform module independently.

- For details on the Terraform modules, see both the [top
level](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main)
and [Azure
specific](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main/azure) modules.

- For details on recommended instance sizing and configuration, see the [Azure
deployment
guide](/self-managed-deployments/deployment-guidelines/azure-deployment-guidelines/).

{{< note >}}
Autoscaling: Uses AKS [Node Auto
Provisioning](https://learn.microsoft.com/en-us/azure/aks/node-auto-provisioning),
Azure's managed [Karpenter](https://github.com/Azure/karpenter-provider-azure),
to provision right-sized nodes based on pending pod requirements.
{{< /note >}}

See also:
- [Configuring System
  Parameters](/self-managed-deployments/configuration-system-parameters/)
- [Materialize Operator
  Configuration](/self-managed-deployments/operator-configuration/)
- [Materialize CRD Field
  Descriptions](/self-managed-deployments/materialize-crd-field-descriptions/)

## Cleanup

{{% self-managed/cleanup-cloud %}}

## See Also

- [Troubleshooting](/self-managed-deployments/troubleshooting/)
- [Security](/security/self-managed/)
