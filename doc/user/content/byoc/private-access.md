+++
title = "Private access to a BYOC environment"
description = "Reach a BYOC environment's private console and SQL endpoints over Tailscale or Google Identity-Aware Proxy."

[menu.main]
parent = "byoc"
name = "Private access"
identifier = "byoc-private-access"
weight = 70
+++

{{< warning >}}

Early draft, work in progress. Shared for customer and internal feedback on the BYOC MVP design. Not official documentation; flows and details will change.

{{< /warning >}}

A BYOC environment with private access has internal load balancers. Its DNS names are public, but they resolve to private addresses in your stack's VPC network, so nothing outside that network can connect until you add a path in.

This page covers two paths you can add yourself with a Terraform module, without Materialize changing the stack:

| | Tailscale | Google Identity-Aware Proxy (IAP) |
| --- | --- | --- |
| **Fits** | Teams that use Tailscale, and any tool that can run on a tailnet device | People at a workstation running SQL clients |
| **Who gets in** | Tailnet users, groups, and tags you grant | Google principals you grant |
| **On the client** | A Tailscale client | The gcloud CLI, with one tunnel open per port |
| **Runs in your stack** | An operator and proxy pods in the cluster | Nothing |
| **Console** | Works, including sign-in | Not recommended. See [Limits](#limits) |
| **Unattended or heavy traffic** | Fine | Poor fit |

If you already connect your networks to GCP with Cloud VPN, Cloud Interconnect, or VPC peering, route to the stack's VPC network that way instead. You need neither module.

Both modules live in the [Materialize Terraform modules repository](https://github.com/MaterializeInc/materialize-terraform-self-managed). Each has a README with every input and output; this page covers only what is specific to BYOC.

## Before you begin

Get these from your Materialize contact:

- The environment's console and SQL names, and the stack's two sign-in names, which start with `ory.` and `auth.`.
- The stack's GCP project, region, and VPC network name.

You apply the modules from a Terraform root of your own, with your own state. They add resources next to the stack and change nothing Materialize manages.

## Tailscale

The [`tailscale-operator` module](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main/kubernetes/modules/tailscale-operator) runs the Tailscale Kubernetes operator in the stack's cluster. Its proxies advertise the environment's private addresses to your tailnet as subnet routes. Clients keep using the names Materialize gave you, and their traffic takes the route.

You need:

- A tailnet with MagicDNS enabled, and permission to edit its policy.
- Credentials for the operator. The module README describes [the two kinds](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main/kubernetes/modules/tailscale-operator#operator-credentials); workload identity federation stores no secret.
- Access to the cluster's Kubernetes API from where Terraform runs. Ask Materialize to allow that address on the stack's API server.

To set it up:

1. Look up the private address behind each of the four names:

   ```sh
   dig +short <name>
   ```

1. Call the module with those addresses as routes:

   ```hcl
   module "tailscale_operator" {
     source = "github.com/MaterializeInc/materialize-terraform-self-managed//kubernetes/modules/tailscale-operator?ref=<version>"

     oauth_client_id = "<client ID>"
     oauth_audience  = "<audience>"

     routes = [
       "<console address>/32",
       "<SQL address>/32",
       "<ory. address>/32",
       "<auth. address>/32",
     ]

     # Who may use the routes: tailnet users, groups, or tags.
     access_sources = ["group:data"]
   }

   output "tailscale_policy_additions" {
     value = module.tailscale_operator.policy_additions
   }
   ```

1. Run `terraform plan` and merge the `tailscale_policy_additions` output into your tailnet policy. The module never edits the policy, and the proxies can't advertise routes until it has those entries.

1. Run `terraform apply`.

1. On Linux clients, accept the routes:

   ```sh
   tailscale set --accept-routes
   ```

   Other platforms accept them by default.

Then connect exactly as you would from inside the network: open the console name in a browser, and point SQL clients at the SQL name on port 6875 with `sslmode=verify-full`.

The `ory.` and `auth.` routes are what let console sign-in complete. Without them the console loads, but signing in fails.

## Google Identity-Aware Proxy

The [`iap_tunnel` module](https://github.com/MaterializeInc/materialize-terraform-self-managed/tree/main/gcp/modules/iap_tunnel) lets Google principals you name open a TCP tunnel from their machine to the environment's SQL endpoint through [IAP TCP forwarding](https://cloud.google.com/iap/docs/tcp-by-host). There is no VPN and nothing to run in the stack.

To set it up:

1. Enable the IAP API, `iap.googleapis.com`, in the stack's project.

1. Ask Materialize to admit IAP's range, `35.235.240.0/20`, to the environment's SQL endpoint. By default a private environment accepts connections only from the stack's own network, and tunnelled connections arrive from that range.

1. Call the module:

   ```hcl
   module "iap_tunnel" {
     source = "github.com/MaterializeInc/materialize-terraform-self-managed//gcp/modules/iap_tunnel?ref=<version>"

     project_id   = "<stack project>"
     region       = "<stack region>"
     network_name = "<stack VPC network>"
     prefix       = "mz"

     balancerd_address = "<SQL name>"

     members = [
       "group:data-team@example.com",
     ]

     # Materialize admits IAP's range on the stack's side.
     create_firewall_rule = false
   }

   output "iap_tunnel_commands" {
     value = module.iap_tunnel.tunnel_commands
   }
   ```

1. Run `terraform apply`, and share the `sql` command from the `iap_tunnel_commands` output with your users.

To connect, each user needs the gcloud CLI, signed in as one of `members`:

1. Open the tunnel with the `sql` command and leave it running. It listens on `localhost:6875`.

1. Connect through it. The tunnel carries bytes, so TLS still runs end to end and the certificate is for the SQL name, not for `localhost`. Give the client both:

   ```sh
   psql "host=<SQL name> hostaddr=127.0.0.1 port=6875 user=<user> dbname=materialize sslmode=verify-full sslrootcert=system"
   ```

   `host` is the name checked against the certificate, and `hostaddr` is where the connection goes. Don't lower `sslmode` to connect to `localhost`.

Most other drivers and BI tools have no equivalent of `hostaddr`. For those, add a hosts file entry on the client machine that points the SQL name at `127.0.0.1`, then connect to the SQL name as if there were no tunnel. Remove the entry to connect directly again.

### Limits

- **Console.** The module can tunnel to the console, but console sign-in goes through the stack's `ory.` and `auth.` pages, which are private too and which it does not tunnel. Use Tailscale or a network path for the console.
- **Hosted tools.** A tunnel needs gcloud running next to the client. A hosted BI tool or a scheduled job needs a network path of its own.
- **Traffic.** Google states that TCP forwarding is not intended for bulk data transfer and may rate-limit it. A session disconnects after an hour of inactivity.

## Need help?

Contact your Materialize representative, or reach the [Materialize support team](https://materialize.com/contact).
