---
title: "Configuring System Parameters"
description: "How to configure system parameters for Materialize using a Kubernetes ConfigMap"
aliases:
  - /self-managed/configuration-system-parameters/
menu:
  main:
    parent: "sm-deployments"
    name: "Configure system parameters"
    weight: 71
---

This guide explains how to configure system parameters for your Materialize
deployment using a Kubernetes ConfigMap.

## Overview

System parameters allow you to customize the behavior of your Materialize
instance at runtime. These parameters can control various aspects such as
connection limits, cluster replica sizes, and other operational settings.

There are two ways to configure system parameters:

- **Using SQL**: Connect to your Materialize instance and use the [`ALTER SYSTEM
  SET`](/sql/alter-system-set/) command to modify parameters dynamically. This
  is useful for one-off changes or testing.

- **Using a ConfigMap**: Create a Kubernetes ConfigMap containing the parameters
  in JSON format and reference it in your Materialize custom resource. This is
  the recommended approach for persistent configuration that survives restarts
  and upgrades.

This guide focuses on the ConfigMap approach for self-managed deployments.

For balancerd settings, such as its connection limit, see
[Configure balancerd dynamic configuration](#configure-balancerd-dynamic-configuration).

{{< public-preview />}}

## Configure System Parameters via ConfigMap

### Step 1: Create a System Parameters ConfigMap

In the same namespace as your Materialize environment, create a
ConfigMap that includes a key named `system-params.json`. Set
`system-params.json` to a valid JSON object containing your desired system
parameters.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-system-params
  namespace: materialize-environment
data:
  system-params.json: |
    {
      "max_connections": 1000,
      "allowed_cluster_replica_sizes": "'25cc', '50cc', '100cc'"
    }
```

In this flat format, each top-level key sets a parameter for the whole
environment. To set a parameter for a subset of your clusters or replicas
instead, use the versioned format described in [Scoping Parameters to Clusters
or Replicas](#scoping-parameters-to-clusters-or-replicas).

{{< note >}}
The flat format is deprecated and will be removed in a future major release.
Write new ConfigMaps in the versioned format, and move existing ones to it as
described in [Scoping Parameters to Clusters or
Replicas](#scoping-parameters-to-clusters-or-replicas).
{{< /note >}}

Apply the ConfigMap to your cluster:

```shell
kubectl apply -f system-params-configmap.yaml
```

### Step 2: Configure the Materialize Custom Resource

Reference the ConfigMap in your Materialize custom resource by setting the
`systemParameterConfigmapName` field to the name of your ConfigMap:

{{< tabs >}}
{{< tab "v1alpha1" >}}

{{< self-managed/crd-version-note "v1alpha1" >}}

```yaml {hl_lines="9-10"}
apiVersion: materialize.cloud/v1alpha1
kind: Materialize
metadata:
  name: 12345678-1234-1234-1234-123456789012
  namespace: materialize-environment
spec:
  environmentdImageRef: materialize/environmentd:{{< self-managed/versions/get-latest-version >}}
  backendSecretName: materialize-backend
  systemParameterConfigmapName: mz-system-params
  requestRollout: 00000000-0000-0000-0000-000000000003 # Changing the CR requires a rollout
```

{{< /tab >}}
{{< tab "v1" >}}

{{< self-managed/crd-version-note "v1" >}}

```yaml {hl_lines="9"}
apiVersion: materialize.cloud/v1
kind: Materialize
metadata:
  name: 12345678-1234-1234-1234-123456789012
  namespace: materialize-environment
spec:
  environmentdImageRef: materialize/environmentd:{{< self-managed/versions/get-latest-version >}}
  backendSecretName: materialize-backend
  systemParameterConfigmapName: mz-system-params
```

{{< /tab >}}
{{< /tabs >}}

Apply the updated Materialize resource:

```shell
kubectl apply -f materialize.yaml
```

## Updating ConfigMap System Parameters

To update system parameters defined in your ConfigMap, you can either:

- Use `kubectl edit configmap` to edit the ConfigMap and apply the changes:

  ```shell
  kubectl edit configmap mz-system-params -n materialize-environment
  ```

- Or, edit the ConfigMap YAML file and reapply:

  ```shell
  kubectl apply -f system-params-configmap.yaml
  ```

Unlike changes to the Materialize custom resource, updating the parameters in
your ConfigMap does **not** require a rollout.

### ConfigMap sync behavior

Kubernetes periodically refreshes mounted ConfigMaps. The delay depends on
the kubelet sync period and its ConfigMap cache. With a one-minute sync period
and a one-minute cache lifetime, propagation can take up to two minutes.
See [Kubernetes ConfigMap update behavior](https://kubernetes.io/docs/tasks/configure-pod-container/configure-pod-configmap/#mounted-configmaps-are-updated-automatically).

Once the ConfigMap is synced to the volume, Materialize checks for configuration
changes every second and applies them automatically.

To request an earlier refresh, update an annotation on each affected pod,
replacing `<pod-name>` with the pod's name:

```shell
kubectl annotate pod <pod-name> \
  -n materialize-environment \
  configmap-reload-trigger="$(date +%s)" \
  --overwrite
```

{{< note >}}

Even after the ConfigMap is synced, some system parameters may require a restart to
take effect.

{{< /note >}}

## Scoping Parameters to Clusters or Replicas

To scope parameters to a subset of your clusters and replicas, write
`system-params.json` in the versioned format, which has four top-level keys:

- `version` is required and must be `2`. Its presence is what selects this
  format.
- `release` is required and names the Materialize release the document is
  written for, for example `"v26.46.1"`. A document whose `release` is not the
  running release is not applied, as described in [Targeting a
  release](#targeting-a-release).
- `globalParameters` holds the environment-wide parameters, exactly as the
  top-level keys of the flat format do.
- `rules` scopes parameters, as described below.

`globalParameters` and `rules` are optional, and no other top-level key is
allowed.

Each element of `rules` selects a set of clusters or of replicas, for example
"every replica of a legacy size family", and lists the parameters to apply to
them. The rules are an ordered array, and for each parameter the first matching
rule wins. The way a rule selects objects follows the targeting rules of
LaunchDarkly, which Materialize Cloud uses for the same purpose, so a clause
means the same thing in both places.

For example, the following configuration sets environment-wide parameters and
overrides parameters for one cluster and for a class of replicas:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-system-params
  namespace: materialize-environment
data:
  system-params.json: |
    {
      "version": 2,
      "release": "v26.46.1",

      "globalParameters": {
        "max_connections": 1000,
        "enable_lgalloc": true
      },

      "rules": [
        {
          "contextKind": "cluster",
          "clauses": [
            { "attribute": "cluster_name", "op": "in", "values": ["analytics"] }
          ],
          "parameters": { "enable_eager_delta_joins": true }
        },
        {
          "contextKind": "replica",
          "clauses": [
            { "attribute": "replica_size_family", "op": "in", "values": ["legacy"] }
          ],
          "parameters": { "enable_lgalloc": false }
        }
      ]
    }
```

In this example, `max_connections` and `enable_lgalloc` apply environment-wide,
the `analytics` cluster additionally enables `enable_eager_delta_joins`, and
every replica of a legacy size family turns `enable_lgalloc` back off for itself.

A document without a `version` key is read in the flat format, and is
equivalent to a versioned document holding the same keys under
`globalParameters` with no rules. To move a flat ConfigMap to the versioned
format, add `"version": 2` and the running `release`, and move its keys into
`globalParameters`.

### Targeting a release

A parameter can change its name, type, or accepted values between releases, so a
document vetted for one release is not necessarily valid for another. The
`release` key ties a versioned document to the release it was written for.

`release` must equal the running release exactly: the first word of what
`SELECT mz_version()` returns, without the commit hash that follows it in
parentheses. For example, if `mz_version()` returns `v26.46.1 (0123abcde)`, the
release is `v26.46.1`. A development build reports a prerelease version such as
`v26.48.0-dev.0`, and matches only that string.

A document for another release is handled like a document that cannot be
parsed: neither its environment-wide values nor its rules apply, and every
environment-wide value and override keeps its current value. `environmentd`
logs a warning naming both releases, for example `system parameter sync file
targets release v26.46.1, running v26.47.0, keeping current values`. The
release is checked before the rest of the document, so a document written for
another release is reported as that, not as a schema error.

During an upgrade, the old and the new generation of `environmentd` read the
same ConfigMap. Whichever does not match the document keeps the values last
synced, so no `environmentd` applies a document vetted for another release.
After the upgrade, the new release keeps the configuration the previous release
synced until you update `release`, and any parameters that changed, in the
ConfigMap. Every upgrade, including a patch release, needs that edit before the
ConfigMap applies again.

The flat format names no release, so a flat document applies to every release.

### Monitoring the ConfigMap

A ConfigMap that is not applied freezes the configuration until it is fixed, so
`environmentd` exports its state as metrics:

- `mz_parameter_frontend_file_status` is a gauge per `status` label, `ok`,
  `unreadable`, `invalid`, or `release_mismatch`. The latest read's status is
  `1` and the others are `0`. Alert when `status="ok"` is not `1`.
- `mz_parameter_frontend_file_last_applied_time_seconds` is the Unix time of the
  latest read that was applied. Each successful read advances it, whether or not
  the ConfigMap changed, so `time() -
  mz_parameter_frontend_file_last_applied_time_seconds` measures how long the
  configuration has been frozen.

### Rules

A rule names the kind of object it selects, the clauses that select it, and the
parameters to apply:

```json
"rules": [
  {
    "contextKind": "replica",
    "clauses": [
      {
        "attribute": "cluster_name",
        "op": "in",
        "values": ["analytics", "analytics_staging"]
      },
      { "attribute": "replica_size_family", "op": "in", "values": ["legacy"] }
    ],
    "parameters": { "enable_lgalloc": false }
  },
  {
    "contextKind": "replica",
    "clauses": [],
    "parameters": { "enable_lgalloc": true }
  }
]
```

- `contextKind` is required, and is either `cluster` or `replica`. It decides
  which objects the rule selects: a `cluster` rule selects clusters and a
  `replica` rule selects replicas. Neither ever selects the other.
- **Clauses are ANDed**: the replica must be in one of those clusters *and* be of
  the `legacy` size family.
- **Values within a clause are ORed**: the cluster name may be either `analytics`
  or `analytics_staging`.
- A rule with an empty `clauses` list selects every object of its context kind.
  Combined with rule ordering, that makes it a catch-all.
- **The first matching rule wins**, per object and per parameter. Order the rules
  from the most specific to the most general. Which operator made a rule match
  makes no difference to this: a narrow `matches` rule placed before a broad
  `startsWith` rule is how you write an exception.
- A rule that does not mention a parameter does not affect it, so a later rule
  may still set it.
- A parameter no matching rule sets falls back to the environment-wide value,
  that is, to its `globalParameters` entry or to the parameter's default.

`rules` is an array rather than an object because the order is part of the
configuration, and the order of an object's keys is not preserved.

A `replica` rule may write clauses over cluster attributes alone, which selects
every replica of the matching clusters. A `cluster` rule may not name a replica
attribute at all, since a cluster does not have one, and a ConfigMap whose rule
does is rejected.

The available attributes are:

| Attribute             | Context kinds    | Example        |
| --------------------- | ---------------- | -------------- |
| `cluster_name`        | cluster, replica | `"quickstart"` |
| `cluster_id`          | cluster, replica | `"u1"`         |
| `is_builtin`          | cluster, replica | `true`         |
| `replica_name`        | replica only     | `"r1"`         |
| `replica_id`          | replica only     | `"u2"`         |
| `replica_size`        | replica only     | `"25cc"`       |
| `replica_size_family` | replica only     | `"legacy"`     |

`is_builtin` is `true` for a system cluster such as `mz_catalog_server`, and for
its replicas.

Prefer the name attributes over the id ones. An id identifies one incarnation of
an object: drop and recreate a cluster and its id changes, so a clause written
against the old id stops matching. A clause written against a name re-applies to
any cluster or replica later created with that name.

Values may be written as JSON strings, numbers, or booleans, so `"values": [true]`
and `"values": ["true"]` are equivalent.

A clause may also carry a `contextKind`, as LaunchDarkly's clauses do, so a clause
copied from LaunchDarkly works as written. It is optional, since the rule already
names the context kind, and when present it must equal the rule's `contextKind`.

### Clause operators

Every attribute above is a string, so the operators are the string ones:

| `op`         | Holds when the attribute's value                      |
| ------------ | ----------------------------------------------------- |
| `in`         | equals one of `values`                                |
| `startsWith` | starts with one of `values`                           |
| `endsWith`   | ends with one of `values`                             |
| `contains`   | contains one of `values`                              |
| `matches`    | is matched by one of `values` as a regular expression |

```json
{
  "contextKind": "cluster",
  "clauses": [
    { "attribute": "cluster_name", "op": "startsWith", "values": ["prod-"] }
  ],
  "parameters": { "enable_eager_delta_joins": true }
}
```

Reach for `startsWith`, `endsWith`, `contains`, or `matches` when you are
targeting clusters or replicas by name and the set is open-ended: such a clause
also selects a cluster or replica you create later, which a list of exact names
cannot do. For `is_builtin`, `replica_size`, and `replica_size_family`, which draw
from a small fixed set of values, `in` is usually clearer.

Notes on `matches`:

- **Patterns are unanchored**, so a pattern matches anywhere in the value. The
  pattern `prod` matches the cluster `staging-prod-1`. Write `^prod` to anchor at
  the start of the name, `prod$` at the end, and `^prod$` to match the whole name.
- Patterns use RE2 syntax, as in Go's `regexp` package: character classes,
  alternation, and repetition are supported, backreferences and lookaround are
  not.
- Patterns must be JSON strings. A backslash has to be escaped for JSON, so the
  pattern `\d` is written `"\\d"`.
- **An invalid pattern rejects the whole ConfigMap.** See [Behavior worth
  knowing](#behavior-worth-knowing).

LaunchDarkly defines further operators, for numbers, dates, semantic versions,
and referencing a segment. Materialize rejects all of them here: every attribute
above is a string, so a numeric, date, or version comparison could only ever be
false, and a rule holds its clauses itself. Writing one rejects the ConfigMap.

### Negating a clause

A clause may carry `"negate": true`, which inverts it:

```json
{
  "attribute": "replica_name",
  "op": "matches",
  "values": ["^scratch-"],
  "negate": true
}
```

`negate` applies **after** the OR across `values`, which is what it does in
LaunchDarkly too. So a negated `in` over two values means "neither of them", not
"not the first one":

```json
{
  "attribute": "cluster_name",
  "op": "in",
  "values": ["scratch", "sandbox"],
  "negate": true
}
```

selects every cluster except `scratch` and `sandbox`. `negate` defaults to `false`
when absent. A clause on an attribute the object does not carry does not match
whether or not it is negated, so negation is never a way to select objects of the
other context kind.

### Behavior worth knowing

- **Not every parameter can be scoped.** Only parameters whose scope is
  `cluster` or `replica` can be set in a rule. Any other parameter is ignored
  there, so set it in `globalParameters` instead. `environmentd` logs a warning
  naming the parameter and the rule, which also catches a misspelled parameter
  name.
- **A cluster-scoped parameter cannot be set by a `replica` rule.** A
  cluster-scoped parameter, for example an optimizer feature, is consumed once
  per cluster when a dataflow is planned, so it must resolve identically for
  every replica of that cluster. A `replica` rule that supplies one has that
  parameter ignored, with a warning naming the rule and the parameter.
- **A replica-scoped parameter cannot be set by a `cluster` rule.** A `cluster`
  rule selects clusters, never their replicas, so a `cluster` rule that supplies
  a replica-scoped parameter has that parameter ignored, with a warning naming
  the rule and the parameter. To set one for every replica of a cluster, write a
  `replica` rule whose clauses name only cluster attributes.
- **A structurally invalid ConfigMap is rejected as a whole.** Any of the
  following makes Materialize ignore the entire document, including
  `globalParameters`:
  - a `version` other than `2`, or a top-level key other than the four above;
  - a missing `release`, or one that is not a string;
  - a rule missing its `contextKind`, `clauses`, or `parameters`, or with an
    unrecognised `contextKind`;
  - a clause missing its `attribute`, `op`, or `values`;
  - an unknown `attribute`, or a replica attribute in a `cluster` rule;
  - a clause `contextKind` that differs from its rule's;
  - an `op` that is not one of the five string operators;
  - `values` that is not a list of strings, numbers, or booleans;
  - an invalid `matches` pattern, or a `negate` that is not a boolean;
  - an unknown key in a rule or a clause;
  - a section of the wrong type, for example `rules` written as an object.

  This fails safe: applying the rest of the document instead would widen a rule
  to objects you did not target, or drop overrides you meant to keep. Rejecting
  the ConfigMap is handled like a ConfigMap that cannot be parsed, see below.
  `environmentd` logs a warning naming the path to the defect, for example
  `rules[0].clauses[1].op`. LaunchDarkly's `_id` on a clause is the one unknown
  key that is ignored rather than rejected, so a clause copied out of the
  LaunchDarkly API works as written.
- **A rule matching nothing is not an error.** If you later create a cluster or
  replica the rule matches, the rule applies to it.
- **A value that matches the environment-wide value records no override.**
  Overrides are only stored where they actually differ.
- **An unparseable value is dropped, not rejected.** The rest of the file still
  applies and `environmentd` logs a warning naming the parameter and the rule.
  The rule still decides that parameter for the objects it matches, so a later
  rule does not apply instead.
- **Removing a rule removes the override**, returning the affected objects to
  the environment-wide value.
- **A ConfigMap that cannot be read, parsed, or validated, or that targets
  another release, leaves every value in place.** A malformed JSON document, a
  structurally invalid one, one for another release, or a deleted ConfigMap
  carries no information rather than an empty set of overrides, so
  neither the environment-wide values nor the existing overrides change until a
  valid ConfigMap says so. Removing an override means editing the file, not
  breaking it.
- **On first boot, a ConfigMap that is invalid or targets another release stops
  `environmentd` from starting.** This holds for the flat format too, where
  invalid means a document that is not a JSON object. Until an environment has
  synced its configuration once, there are no values to keep, so applying
  nothing would start it on compiled-in defaults instead of the configuration
  you wrote.
  `environmentd` exits with an error naming the file and either both releases or
  the defect, for example `refusing to boot on compiled-in defaults, as no system
  configuration has been synced yet: system parameter sync file
  /path/to/system-params.json targets release v26.46.1, running v26.47.0`. Fix
  the ConfigMap and `environmentd` starts on its next restart. A missing or
  unreadable ConfigMap does not block the first boot.

To see which overrides are currently in effect, query:

```sql
SELECT c.name AS cluster, p.name, p.value
FROM mz_internal.mz_cluster_system_parameters p
JOIN mz_clusters c ON c.id = p.cluster_id;

SELECT c.name AS cluster, r.name AS replica, p.name, p.value
FROM mz_internal.mz_replica_system_parameters p
JOIN mz_cluster_replicas r ON r.id = p.replica_id
JOIN mz_clusters c ON c.id = r.cluster_id;
```

## Available System Parameters

The system parameters that can be configured via the ConfigMap are the same
parameters that can be modified using the [`ALTER SYSTEM SET`](/sql/alter-system-set/)
SQL command.

The following are some commonly configured system parameters:

| Parameter | Description |
|-----------|-------------|
| `max_connections` | Maximum number of concurrent connections allowed |
| `allowed_cluster_replica_sizes` | List of allowed cluster replica sizes |
| `max_clusters` | Maximum number of clusters in the region |
| `max_sources` | Maximum number of sources in the region |
| `max_sinks` | Maximum number of sinks in the region |
| `statement_logging_max_sample_rate` | Cap on the fraction of statements recorded in [query history](/self-managed-deployments/query-history/). Setting it here overrides the Helm chart value. |
| `statement_logging_target_data_rate` | Sustained bytes per second that statement logging may write. Bounds query history growth on busy instances. |

For a complete list of available system parameters and their descriptions, see
the [configuration parameters](/sql/alter-system-set/#key-configuration-parameters)
documentation, or run the following SQL command in your Materialize instance:

```sql
SHOW ALL;
```

### Sample ConfigMap: Setting Connection Limits

The following sample ConfigMap YAML sets the `max_connections` parameter:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-system-params
  namespace: materialize-environment
data:
  system-params.json: |
    {
      "max_connections": 500
    }
```

### Sample ConfigMap: Configuring Allowed Cluster Sizes

The following sample ConfigMap YAML sets the `allowed_cluster_replica_sizes` parameter:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-system-params
  namespace: materialize-environment
data:
  system-params.json: |
    {
      "allowed_cluster_replica_sizes": "'25cc', '50cc', '100cc', '200cc'"
    }
```

### Sample ConfigMap: Configuring Connection Limits and Allowed Cluster Sizes

The following sample ConfigMap YAML sets both the `max_connections` parameter
and the `allowed_cluster_replica_sizes` parameter:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-system-params
  namespace: materialize-environment
data:
  system-params.json: |
    {
      "max_connections": 500,
      "allowed_cluster_replica_sizes": "'25cc', '50cc', '100cc', '200cc'"
    }
```

## Configure balancerd dynamic configuration

{{< warn-if-unreleased "v26.44" >}}

To configure balancerd, use a separate ConfigMap referenced by
`spec.balancerdConfigmapName`. This example requires Materialize Operator and a
Materialize instance running v26.44 or later, with balancerd enabled. The field is
supported in both the `v1` and `v1alpha1` Materialize custom resources.

Balancerd configuration is separate from environmentd system parameters.
For example, `balancerd_max_connections` limits connections per balancerd process,
while `max_connections` controls connections in environmentd. Do not put
`balancerd_*` settings in `system-params.json` or set them with `ALTER SYSTEM SET`.

### Create the balancerd ConfigMap

Save the following as `balancerd-configmap.yaml`, using the same namespace as your
Materialize instance:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: mz-balancerd-config
  namespace: materialize-environment
data:
  config.json: |
    {
      "balancerd_max_connections": 10000
    }
```

The `config.json` key must contain a valid JSON object. Use `{}` if you do not
need any overrides yet. Apply the ConfigMap before referencing it:

```shell
kubectl apply -f balancerd-configmap.yaml
```

You manage this ConfigMap, either directly or through your deployment tooling.
The operator mounts it without creating, overwriting, or deleting it.

### Reference the ConfigMap

Set `spec.balancerdConfigmapName` in your Materialize manifest and apply it.
For an existing instance, you can also patch the resource. Replace
`<instance-name>` with the name of your Materialize resource:

```shell
kubectl patch materialize <instance-name> -n materialize-environment \
  --type merge \
  -p '{"spec":{"balancerdConfigmapName":"mz-balancerd-config"}}'
```

Adding, changing, or removing this reference rolls the balancerd pods but does
not require an environmentd rollout or a change to `requestRollout`. If the
ConfigMap or its `config.json` key is missing, the new pods cannot start.

For a standalone `Balancer` custom resource, set `spec.configmapName` instead.

### Verify the configured connection limit

Find the balancerd pods for your instance, replacing `<instance-name>` with your
Materialize resource's name:

```shell
kubectl get pods -n materialize-environment \
  -l 'app=balancerd,materialize.cloud/organization-name=<instance-name>'
```

Forward a pod's internal HTTP port. Replace `<balancerd-pod-name>` with one of
those pod names. The default internal HTTP port is `8080`:

```shell
kubectl port-forward -n materialize-environment pod/<balancerd-pod-name> 8080:8080
```

In another terminal, check the configured limit:

```shell
curl -s http://localhost:8080/metrics | grep '^mz_balancer_connection_limit '
```

For this example, the result is:

```nofmt
mz_balancer_connection_limit 10000
```

Repeat for each balancerd pod. This metric reports the configured limit, not the
number of active connections.

### Update balancerd configuration

Edit `config.json` in `balancerd-configmap.yaml` and reapply the file:

```shell
kubectl apply -f balancerd-configmap.yaml
```

Changing the ConfigMap contents does not restart balancerd. After Kubernetes
projects the update into the pod, balancerd reads it on its next one-second sync
tick. Allow for the additional [ConfigMap propagation delay](#configmap-sync-behavior)
before verifying the updated metric.

Keep these behaviors in mind:

- Removing a setting from the JSON object does not reset its running value. To
  reset a setting at runtime, explicitly set its default value.
- Invalid JSON at startup prevents the file sync loop from starting. Correct the
  ConfigMap and restart the affected balancerd pods. Invalid JSON introduced
  after a successful startup leaves the previous values in use, and syncing
  resumes after the JSON is corrected.
- `balancerd_max_connections` defaults to `5000` per process and covers pgwire
  and HTTPS connections together. Setting it to `0` disables this limit. The
  separate environmentd `max_connections` limit still applies.

### Take a nearly full balancerd out of load balancer rotation

{{< warn-if-unreleased "v26.47" >}}

A load balancer keeps sending new connections to a balancerd pod until the pod
reaches `balancerd_max_connections` and refuses them. Two optional watermarks,
both below the hard limit, take a nearly full pod out of rotation instead:

- At or above `balancerd_connection_high_watermark` open connections, the pod
  fails `/api/readyz`, so the load balancer stops sending it new connections.
  Its existing connections continue to be served.
- Below `balancerd_connection_low_watermark` open connections, the pod passes
  `/api/readyz` again.

Set both watermarks together, with `0 < low < high < balancerd_max_connections`
and a non-zero `balancerd_max_connections`. balancerd logs a warning and
ignores values that violate this. Both `0`, the default, disables the
watermarks, and setting both back to `0` at runtime returns an out-of-rotation
pod to rotation at once. `balancerd_max_connections` remains the hard limit
either way.

For example, with the hard limit at `10000`:

```json
{
  "balancerd_max_connections": 10000,
  "balancerd_connection_high_watermark": 9000,
  "balancerd_connection_low_watermark": 8500
}
```

#### Load balancer requirements

{{< warn-if-unreleased "v26.50" >}}

{{< warning >}}
Before setting the watermarks, confirm that the load balancer in front of
balancerd keeps established connections open when a backend becomes unhealthy
or not ready. A load balancer that closes them drops every connection on a
nearly full pod each time it leaves rotation. Check this for any load
balancer, including one created by the Materialize Terraform modules.
{{< /warning >}}

By default the balancerd readiness probe reads `/api/readyz` every 2 seconds
and fails after 2 consecutive failures, so a pod above the high watermark leaves
the Service endpoints within about 4 seconds and shows `READY 0/1` in
`kubectl get pods`. This suits load balancers that follow pod readiness, such
as a `type: LoadBalancer` Service with `externalTrafficPolicy: Local`.

Leaving the endpoints does not suit an NLB whose targets the AWS Load Balancer
Controller registers from them. The controller deregisters the pod's target,
which closes its held connections a few minutes after the deregistration delay,
and the NLB no longer routes to it when every target is unhealthy. For such a
load balancer, set the operator Helm value `balancerd.readinessProbePath` to
`/api/livez`, point the target group health check at `/api/readyz` on the
balancerd internal HTTP port, and disable the target group's
`target_health_state.unhealthy.connection_termination.enabled` attribute.

The AWS modules in the Materialize Terraform repository configure this for the
NLB they create. If you instead expose balancerd with your own
`type: LoadBalancer` Service and let the AWS Load Balancer Controller create the
target group, set `balancerd.readinessProbePath` as above and add these
annotations to the Service. If the Service already sets
`aws-load-balancer-target-group-attributes`, append the attribute to its
comma-separated value instead of replacing it.

```yaml
service.beta.kubernetes.io/aws-load-balancer-nlb-target-type: ip
service.beta.kubernetes.io/aws-load-balancer-healthcheck-protocol: HTTP
service.beta.kubernetes.io/aws-load-balancer-healthcheck-port: "8080"
service.beta.kubernetes.io/aws-load-balancer-healthcheck-path: /api/readyz
service.beta.kubernetes.io/aws-load-balancer-target-group-attributes: target_health_state.unhealthy.connection_termination.enabled=false
```

## Troubleshooting

### ConfigMap not being applied

If your system parameters are not being applied, check the following:

1. **Verify the ConfigMap exists** in the correct namespace:
   ```shell
   kubectl get configmap mz-system-params -n materialize-environment
   ```

2. **Check the ConfigMap content** is valid JSON:
   ```shell
   kubectl get configmap mz-system-params -n materialize-environment -o jsonpath='{.data.system-params\.json}'
   ```

3. **Verify the Materialize resource** references the correct ConfigMap name:
   ```shell
   kubectl get materialize -n materialize-environment -o yaml | grep systemParameterConfigmapName
   ```

4. **Check environmentd logs** for any errors related to configuration loading:
   ```shell
   kubectl logs -l app=environmentd -n materialize-environment
   ```

### Invalid parameter values

If a system parameter value is invalid, Materialize will log an error but
continue running with the previous valid configuration. Check the environmentd
logs for error messages:

```shell
kubectl logs -l app=environmentd -n materialize-environment | grep -i "system.*param"
```

## See also

- [Query History](/self-managed-deployments/query-history/)
- [Materialize Operator Configuration](/installation/configuration/)
- [Materialize CRD Field Descriptions](/installation/appendix-materialize-crd-field-descriptions/)
- [Troubleshooting](/installation/troubleshooting/)
