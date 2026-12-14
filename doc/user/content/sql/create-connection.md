---
title: "CREATE CONNECTION"
description: "`CREATE CONNECTION` describes how to connect and authenticate to an external system in Materialize"
pagerank: 40
menu:
  main:
    parent: 'commands'

---

[//]: # "TODO: This page could be broken up."

A connection describes how to connect and authenticate to an external system you
want Materialize to read from or write to. Once created, a connection
is **reusable** across multiple [`CREATE SOURCE`](/sql/create-source) and
[`CREATE SINK`](/sql/create-sink) statements.

To use credentials that contain sensitive information (like passwords and SSL
keys) in a connection, you must first [create secrets](/sql/create-secret) to
securely store each credential in Materialize's secret management system.
Credentials that are generally not sensitive (like usernames and SSL
certificates) can be specified as plain `text`, or also stored as secrets.

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

## Source and sink connections

### AWS

An Amazon Web Services (AWS) connection provides Materialize with access to an
Identity and Access Management (IAM) user or role in your AWS account. You can
use AWS connections to perform [bulk exports to Amazon S3](/serve-results/s3/),
perform [authentication with an Amazon MSK cluster](#kafka-aws-connection),
perform [authentication with an Amazon RDS MySQL database](#mysql-aws-connection),
or [authenticate to an AWS Glue Schema Registry](#aws-glue-schema-registry).

{{% include-syntax file="examples/create_connection" example="syntax-aws" %}}

#### Permissions {#aws-permissions}

{{< warning >}}
Failing to constrain the external ID in your role trust policy will allow
other Materialize customers to assume your role and use AWS privileges you
have granted the role!
{{< /warning >}}

When using role assumption-based authentication, you must configure a [trust
policy] on the IAM role that permits Materialize to assume the role.

Materialize always uses the following IAM principal to assume the role:

```
arn:aws:iam::664411391173:role/MaterializeConnection
```

Materialize additionally generates an [external ID] which uniquely identifies
your AWS connection across all Materialize regions. To ensure that other
Materialize customers cannot assume your role, your IAM trust policy **must**
constrain access to only the external ID that Materialize generates for the
connection:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "AWS": "arn:aws:iam::664411391173:role/MaterializeConnection"
            },
            "Action": "sts:AssumeRole",
            "Condition": {
                "StringEquals": {
                    "sts:ExternalId": "<EXTERNAL ID FOR CONNECTION>"
                }
            }
        }
    ]
}
```

You can retrieve the external ID for the connection, as well as an example trust
policy, by querying the
[`mz_internal.mz_aws_connections`](/sql/system-catalog/mz_internal/#mz_aws_connections)
table:

```mzsql
SELECT id, external_id, example_trust_policy FROM mz_internal.mz_aws_connections;
```

#### Examples {#aws-examples}

{{< tabs >}}
{{< tab "Role assumption">}}

In this example, we have created the following IAM role for Materialize to
assume:

<table>
<tr>
<th>Name</th>
<th>AWS account ID</th>
<th>Trust policy</th>
<tr>
<td><code>WarehouseExport</code></td>
<td>000000000000</td>
<td>

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Principal": {
                "AWS": "arn:aws:iam::000000000000:role/MaterializeConnection"
            },
            "Action": "sts:AssumeRole",
            "Condition": {
                "StringEquals": {
                    "sts:ExternalId": "mz_00000000-0000-0000-0000-000000000000_u0"
                }
            }
        }
    ]
}
```

</td>
</tr>
</table>

To create an AWS connection that will assume the `WarehouseExport` role:

```mzsql
CREATE CONNECTION aws_role_assumption TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::000000000000:role/WarehouseExport',
    REGION = 'us-east-1'
);
```
{{< /tab >}}

{{< tab "Credentials">}}
{{< warning >}}

Use of credentials-based authentication is deprecated.  AWS strongly encourages
the use of role assumption-based authentication instead.

{{< /warning >}}

To create an AWS connection that uses static access key credentials:

```mzsql
CREATE SECRET aws_secret_access_key AS '...';
CREATE CONNECTION aws_credentials TO AWS (
    ACCESS KEY ID = 'ASIAV2KIV5LPTG6HGXG6',
    SECRET ACCESS KEY = SECRET aws_secret_access_key
);
```
{{< /tab >}}

{{< /tabs >}}

### S3 compatible object storage
You can use an AWS connection to perform bulk exports ([`COPY TO`](/sql/copy-to)) and bulk imports ([`COPY FROM`](/sql/copy-from)) with any S3 compatible object
storage service, such as Google Cloud Storage, Cloudflare R2, or MinIO. While connecting to S3
compatible object storage, you need to provide static access key credentials, specify the endpoint,
and the region.

To create a connection that uses static access key credentials:

```mzsql
CREATE SECRET secret_access_key AS '...';
CREATE CONNECTION gcs_connection TO AWS (
    ACCESS KEY ID = 'ASIAV2KIV5LPTG6HGXG6',
    SECRET ACCESS KEY = SECRET secret_access_key,
    ENDPOINT = 'https://storage.googleapis.com',
    REGION = 'us'
);
```

If you are exporting to Google Cloud Storage using [Iceberg sinks](/sql/create-sink/iceberg), use a [GCP connection](#gcp).

### GCP
{{< private-preview />}}

You can use a GCP connection to export data to
[Lakehouse/BigLake](https://docs.cloud.google.com/lakehouse/docs/lakehouse-iceberg-rest-catalog)
via [Iceberg sinks](/sql/create-sink/iceberg).

The GCP connection uses a [GCP service account key
(JSON)](https://docs.cloud.google.com/iam/docs/keys-create-delete) to
authenticate. Create a [GCP service
account](https://docs.cloud.google.com/iam/docs/service-account-overview) for
Materialize to use and generate a [service account
key](https://docs.cloud.google.com/iam/docs/keys-create-delete) in JSON format.
Base64-encode the entire JSON key (e.g., `base64 < sa_key.json`) and decode it
in the `CREATE SECRET` statement, as shown below. This avoids escaping quotes
and newlines in the SQL string literal.

#### Syntax {#gcp-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-gcp" %}}

#### Workload identity federation {#gcp-workload-identity}

A GCP connection can authenticate without a long-lived key, through [workload
identity
federation](https://docs.cloud.google.com/iam/docs/workload-identity-federation).
Materialize presents its own identity to a workload identity pool provider in
your project and receives a short-lived Google Cloud access token. You can use
such a connection to create [Spanner connections](#spanner). Iceberg catalog
connections require a service account key.

{{% include-syntax file="examples/create_connection" example="syntax-gcp-workload-identity" %}}

##### Permissions {#gcp-workload-identity-permissions}

{{< warning >}}
Grant access only to the subject that Materialize reports for the connection.
A grant to the whole pool, or to the AWS role alone, allows other Materialize
customers to use the privileges you have granted!
{{< /warning >}}

In Materialize Cloud, the identity is an AWS role session that is unique to the
connection. Create an [AWS
provider](https://docs.cloud.google.com/iam/docs/workload-identity-federation-with-other-clouds)
in your workload identity pool for the AWS account `664411391173`, with the
default attribute mapping. Then retrieve the subject and the principal for the
connection from the
[`mz_internal.mz_gcp_connections`](/sql/system-catalog/mz_internal/#mz_gcp_connections)
table:

```mzsql
SELECT id, subject, principal FROM mz_internal.mz_gcp_connections;
```

Grant the principal a role on the resources that the connection reads. If the
connection sets `SERVICE ACCOUNT`, grant the principal the Workload Identity
User role (`roles/iam.workloadIdentityUser`) on that service account instead.
[Connection validation](#connection-validation) fails when the grant is not
restricted to the connection's subject.

Google Cloud limits a subject to 127 characters. If the subject of a connection
is longer, map `google.subject` to a shorter expression in the provider.

In a self-managed deployment on Kubernetes, the identity is the service account
of the Materialize environment. Set `gcpWorkloadIdentityAudience` in the
[Materialize custom
resource](/self-managed-deployments/materialize-crd-field-descriptions/), and
create an OIDC provider for your cluster's issuer that allows that audience.
Google Cloud then sees the subject
`system:serviceaccount:<namespace>:<service_account_name>`.

##### Example {#gcp-workload-identity-example}

```mzsql
CREATE CONNECTION gcp_connection TO GCP (
    WORKLOAD IDENTITY PROVIDER = 'projects/123456789012/locations/global/workloadIdentityPools/materialize/providers/aws',
    SERVICE ACCOUNT = 'materialize-reader@my-project.iam.gserviceaccount.com'
);
```

### Kafka

A Kafka connection establishes a link to a [Kafka] cluster. You can use Kafka
connections to create [sources](/sql/create-source/kafka) and [sinks](/sql/create-sink/kafka/).

#### Syntax {#kafka-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-kafka" %}}

To connect to a Kafka cluster with multiple bootstrap servers, use the `BROKERS`
option:

```mzsql
CREATE CONNECTION kafka_connection TO KAFKA (
    BROKERS ('broker1:9092', 'broker2:9092')
);
```

#### Security protocol examples {#kafka-auth}

{{< tabs >}}
{{< tab "PLAINTEXT">}}
{{< warning >}}
It is insecure to use the `PLAINTEXT` security protocol unless
you are using a [network security connection](#network-security-connections)
to tunnel into a private network, as shown below.
{{< /warning >}}
```mzsql
CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER 'unique-jellyfish-0000.prd.cloud.redpanda.com:9092',
    SECURITY PROTOCOL = 'PLAINTEXT',
    SSH TUNNEL ssh_connection
);
```
{{< /tab >}}

{{< tab "SSL">}}
With both TLS encryption and TLS client authentication:
```mzsql
CREATE SECRET kafka_ssl_cert AS '-----BEGIN CERTIFICATE----- ...';
CREATE SECRET kafka_ssl_key AS '-----BEGIN PRIVATE KEY----- ...';
CREATE SECRET ca_cert AS '-----BEGIN CERTIFICATE----- ...';

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER 'rp-f00000bar.cloud.redpanda.com:30365',
    SECURITY PROTOCOL = 'SSL'
    SSL CERTIFICATE = SECRET kafka_ssl_cert,
    SSL KEY = SECRET kafka_ssl_key,
    -- Specifying a certificate authority is only required if your cluster's
    -- certificates are not issued by a CA trusted by the Mozilla root store.
    SSL CERTIFICATE AUTHORITY = SECRET ca_cert
);
```

With only TLS encryption:
{{< warning >}}
It is insecure to use TLS encryption with no authentication unless
you are using a [network security connection](#network-security-connections)
to tunnel into a private network as shown below.
{{< /warning >}}
```mzsql
CREATE SECRET ca_cert AS '-----BEGIN CERTIFICATE----- ...';

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER = 'rp-f00000bar.cloud.redpanda.com:30365',
    SECURITY PROTOCOL = 'SSL',
    SSH TUNNEL ssh_connection,
    -- Specifying a certificate authority is only required if your cluster's
    -- certificates are not issued by a CA trusted by the Mozilla root store.
    SSL CERTIFICATE AUTHORITY = SECRET ca_cert
);
```
{{< /tab >}}

{{< tab "SASL_PLAINTEXT">}}
{{< warning >}}
It is insecure to use the `SASL_PLAINTEXT` security protocol unless
you are using a [network security connection](#network-security-connections)
to tunnel into a private network, as shown below.
{{< /warning >}}

```mzsql
CREATE SECRET kafka_password AS '...';

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER 'unique-jellyfish-0000.us-east-1.aws.confluent.cloud:9092',
    SECURITY PROTOCOL = 'SASL_PLAINTEXT',
    SASL MECHANISMS = 'SCRAM-SHA-256', -- or `PLAIN` or `SCRAM-SHA-512`
    SASL USERNAME = 'foo',
    SASL PASSWORD = SECRET kafka_password,
    SSH TUNNEL ssh_connection
);
```
{{< /tab >}}

{{< tab "SASL_SSL">}}
```mzsql
CREATE SECRET kafka_password AS '...';
CREATE SECRET ca_cert AS '-----BEGIN CERTIFICATE----- ...';

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER 'unique-jellyfish-0000.us-east-1.aws.confluent.cloud:9092',
    SECURITY PROTOCOL = 'SASL_SSL',
    SASL MECHANISMS = 'SCRAM-SHA-256', -- or `PLAIN` or `SCRAM-SHA-512`
    SASL USERNAME = 'foo',
    SASL PASSWORD = SECRET kafka_password,
    -- Specifying a certificate authority is only required if your cluster's
    -- certificates are not issued by a CA trusted by the Mozilla root store.
    SSL CERTIFICATE AUTHORITY = SECRET ca_cert
);
```
{{< /tab >}}

{{< tab "AWS IAM">}}

```mzsql
CREATE CONNECTION aws_msk TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::000000000000:role/MaterializeMSK',
    REGION = 'us-east-1'
);

CREATE CONNECTION kafka_msk TO KAFKA (
    BROKER 'msk.mycorp.com:9092',
    SECURITY PROTOCOL = 'SASL_SSL',
    AWS CONNECTION = aws_msk
);
```
{{< /tab >}}
{{< /tabs >}}

#### Network security {#kafka-network-security}

If your Kafka broker is not exposed to the public internet, you can tunnel the
connection through an AWS PrivateLink service (Materialize Cloud) or an
SSH bastion host.

{{< tabs >}}
{{< tab "AWS PrivateLink (Materialize Cloud)">}}

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

Depending on the hosted service you are connecting to, you might need to specify
a PrivateLink connection and [per-availability-zone routing rules for brokers](#kafka-privatelinks) (e.g. Confluent Cloud),
a PrivateLink connection [per advertised broker](#kafka-privatelink-syntax) (e.g. Amazon MSK),
or a single [default PrivateLink connection](#kafka-privatelink-default) (e.g. Redpanda Cloud).

##### Dynamic broker discovery {#kafka-privatelinks}

Confluent Cloud does not require listing every broker individually.
Instead, include a static broker address for the initial connection
alongside wildcard `MATCHING` rules for routing dynamically discovered
brokers through PrivateLink.

{{% include-syntax file="examples/create_connection" example="syntax-kafka-aws-privatelinks" %}}

The static broker address is used to bootstrap the initial connection to
Kafka. It does not require an `AVAILABILITY ZONE` — Materialize will
attempt all configured availability zones to find it.

After bootstrapping, Kafka returns the addresses of all brokers in the
cluster. The `MATCHING` rules route these discovered brokers through the
correct AZ-specific PrivateLink endpoint based on their advertised
hostname.

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
    SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
    AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKERS (
        'lkc-xxx.domyyy.us-east-1.aws.confluent.cloud:9092'
            USING AWS PRIVATELINK privatelink_svc,
        MATCHING '*.use1-az1.*' USING AWS PRIVATELINK privatelink_svc (AVAILABILITY ZONE = 'use1-az1'),
        MATCHING '*.use1-az4.*' USING AWS PRIVATELINK privatelink_svc (AVAILABILITY ZONE = 'use1-az4')
    )
);
```

##### Broker connection syntax {#kafka-privatelink-syntax}

{{< warning >}}
If your Kafka cluster advertises brokers that are not specified
in the `BROKERS` clause, Materialize will attempt to connect to
those brokers without any tunneling.
{{< /warning >}}

{{% include-syntax file="examples/create_connection" example="syntax-kafka-brokers" %}}

##### `kafka_broker`

{{% include-syntax file="examples/create_connection" example="syntax-kafka-broker-aws-privatelink" %}}

The `USING` clause specifies that Materialize Cloud should connect to the
designated broker via an AWS PrivateLink service. Brokers do not need to be
configured the same way, but the clause must be individually attached to each
broker that you want to connect to via the tunnel.

##### Broker connection options {#kafka-privatelink-options}

Field                                   | Value            | Required | Description
----------------------------------------|------------------|:--------:|-------------------------------
`AWS PRIVATELINK`                       | object name      | ✓        | The name of an [AWS PrivateLink connection](#aws-privatelink) through which network traffic for this broker should be routed.
`AVAILABILITY ZONE`                     | `text`           |          | The ID of the availability zone of the AWS PrivateLink service in which the broker is accessible.
`PORT`                                  | `integer`        |          | The port of the AWS PrivateLink service to connect to. Defaults to the broker's port.

##### Example {#kafka-privatelink-example}

Suppose you have the following infrastructure:

  * A Kafka cluster consisting of two brokers named `broker1` and `broker2`,
    both listening on port 9092.

  * A Network Load Balancer that forwards port 9092 to `broker1:9092` and port
    9093 to `broker2:9092`.

  * A PrivateLink endpoint service attached to the load balancer.

You can create a connection to this Kafka broker in Materialize like so:

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
    SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
    AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKERS (
        'broker1:9092' USING AWS PRIVATELINK privatelink_svc,
        'broker2:9092' USING AWS PRIVATELINK privatelink_svc (PORT 9093)
    )
);
```

##### Default connections {#kafka-privatelink-default}

[Redpanda Cloud](/ingest-data/redpanda/redpanda-cloud/) does not require
listing every broker individually. In this case, you should specify a
PrivateLink connection and the port of the bootstrap server instead.

##### Default connection syntax {#kafka-privatelink-default-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-kafka-default-aws-privatelink" %}}

##### Example {#kafka-privatelink-default-example}

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
    SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
    AVAILABILITY ZONES ('use1-az1')
);

CREATE CONNECTION kafka_connection TO KAFKA (
    AWS PRIVATELINK (PORT 30292)
    SECURITY PROTOCOL = 'SASL_PLAINTEXT',
    SASL MECHANISMS = 'SCRAM-SHA-256',
    SASL USERNAME = 'foo',
    SASL PASSWORD = SECRET red_panda_password
);
```

For step-by-step instructions on creating AWS PrivateLink connections and
configuring an AWS PrivateLink service to accept connections from Materialize,
check [this guide](/ops/network-security/privatelink/).

{{< /tab >}}
{{< tab "SSH tunnel">}}

##### Syntax {#kafka-ssh-syntax}

{{< warning >}}
If you do not specify a default `SSH TUNNEL` and your Kafka
cluster advertises brokers that are not listed in the `BROKERS` clause,
Materialize will attempt to connect to those brokers without any tunneling.
{{< /warning >}}

{{% include-syntax file="examples/create_connection" example="syntax-kafka-brokers" %}}

##### `kafka_broker`

{{% include-syntax file="examples/create_connection" example="syntax-kafka-broker-ssh-tunnel" %}}

The `USING` clause specifies that Materialize should connect to the designated
broker via an SSH bastion server. Brokers do not need to be configured the same
way, but the clause must be individually attached to each broker that you want
to connect to via the tunnel.

##### Example {#kafka-ssh-example}

Using a default SSH tunnel:

```mzsql
CREATE CONNECTION ssh_connection TO SSH TUNNEL (
    HOST '<SSH_BASTION_HOST>',
    USER '<SSH_BASTION_USER>',
    PORT <SSH_BASTION_PORT>
);

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER 'broker1:9092',
    SSH TUNNEL ssh_connection
);
```

Using different SSH tunnels for each broker, with a default for brokers that are
not listed:

```mzsql
CREATE CONNECTION ssh1 TO SSH TUNNEL (HOST 'ssh1', ...);
CREATE CONNECTION ssh2 TO SSH TUNNEL (HOST 'ssh2', ...);

CREATE CONNECTION kafka_connection TO KAFKA (
BROKERS (
    'broker1:9092' USING SSH TUNNEL ssh1,
    'broker2:9092' USING SSH TUNNEL ssh2
    )
    SSH TUNNEL ssh_1
);
```

For step-by-step instructions on creating SSH tunnel connections and configuring
an SSH bastion server to accept connections from Materialize, check [this guide](/ops/network-security/ssh-tunnel/).

{{< /tab >}}
{{< /tabs >}}

### Confluent Schema Registry

A Confluent Schema Registry connection establishes a link to a [Confluent Schema
Registry] server. You can use Confluent Schema Registry connections in the
`FORMAT` clause of [`CREATE SOURCE`] and [`CREATE SINK`] statements.

#### Syntax {#csr-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-csr" %}}

#### Examples {#csr-example}

Using username and password authentication with TLS encryption:

```mzsql
CREATE SECRET csr_password AS '...';
CREATE SECRET ca_cert AS '-----BEGIN CERTIFICATE----- ...';

CREATE CONNECTION csr_basic TO CONFLUENT SCHEMA REGISTRY (
    URL 'https://rp-f00000bar.cloud.redpanda.com:30993',
    USERNAME = 'foo',
    PASSWORD = SECRET csr_password
    -- Specifying a certificate authority is only required if your cluster's
    -- certificates are not issued by a CA trusted by the Mozilla root store.
    SSL CERTIFICATE AUTHORITY = SECRET ca_cert
);
```

Using TLS for encryption and authentication:

```mzsql
CREATE SECRET csr_ssl_cert AS '-----BEGIN CERTIFICATE----- ...';
CREATE SECRET csr_ssl_key AS '-----BEGIN PRIVATE KEY----- ...';
CREATE SECRET ca_cert AS '-----BEGIN CERTIFICATE----- ...';

CREATE CONNECTION csr_ssl TO CONFLUENT SCHEMA REGISTRY (
    URL 'https://rp-f00000bar.cloud.redpanda.com:30993',
    SSL CERTIFICATE = SECRET csr_ssl_cert,
    SSL KEY = SECRET csr_ssl_key,
    -- Specifying a certificate authority is only required if your cluster's
    -- certificates are not issued by a CA trusted by the Mozilla root store.
    SSL CERTIFICATE AUTHORITY = SECRET ca_cert
);
```

#### Network security {#csr-network-security}

If your Confluent Schema Registry server is not exposed to the public internet,
you can tunnel the connection through an AWS PrivateLink service (Materialize Cloud) or an SSH bastion host.

{{< tabs >}}
{{< tab "AWS PrivateLink (Materialize Cloud)">}}

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

##### Example {#csr-privatelink-example}

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
    SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
    AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);

CREATE CONNECTION csr_privatelink TO CONFLUENT SCHEMA REGISTRY (
    URL 'http://my-confluent-schema-registry:8081',
    AWS PRIVATELINK privatelink_svc
);
```

{{< /tab >}}
{{< tab "SSH tunnel">}}

##### Example {#csr-ssh-example}

```mzsql
CREATE CONNECTION ssh_connection TO SSH TUNNEL (
    HOST '<SSH_BASTION_HOST>',
    USER '<SSH_BASTION_USER>',
    PORT <SSH_BASTION_PORT>
);

CREATE CONNECTION csr_ssh TO CONFLUENT SCHEMA REGISTRY (
    URL 'http://my-confluent-schema-registry:8081',
    SSH TUNNEL ssh_connection
);
```

{{< /tab >}}
{{< /tabs >}}

### AWS Glue Schema Registry

An AWS Glue Schema Registry connection establishes a link to an [AWS Glue Schema
Registry]. You can use AWS Glue Schema Registry connections in the `FORMAT`
clause of [`CREATE SOURCE`] statements to decode Avro-encoded messages, and of
[`CREATE SINK`] statements to encode them, with schemas managed in AWS Glue.

The connection authenticates to AWS through a separate [AWS connection](#aws),
which supplies the credentials and region. See [AWS](#aws) for how to grant
Materialize access to your AWS account.

#### Syntax {#glue-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-glue" %}}

#### Examples {#glue-example}

```mzsql
CREATE CONNECTION aws_conn TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::123456789000:role/MaterializeGlue'
);

CREATE CONNECTION glue_conn TO AWS GLUE SCHEMA REGISTRY (
    AWS CONNECTION = aws_conn,
    REGISTRY = 'default-registry'
);
```

#### Permissions {#glue-permissions}

The IAM role assumed by the [AWS connection](#aws) must be allowed to access the
registry. Sources only read. Sinks also register schemas. Materialize uses the
following AWS Glue actions:

| Action | When it is used |
|--------|-----------------|
| `glue:GetRegistry` | At connection creation, to validate the connection. Only required when `VALIDATE` is `true` (the default). |
| `glue:GetSchemaVersion` | Source: when the source is created, to pin the schema, and at runtime, to fetch the writer schema for each new schema version encountered. Sink: to poll a newly registered schema version until it becomes available. Always required. |
| `glue:GetSchemaByDefinition` | Sink, to find an existing version matching the schema being registered. |
| `glue:RegisterSchemaVersion` | Sink, to add a version to an existing schema. |
| `glue:CreateSchema` | Sink, to create a schema on its first publish. |
| `glue:GetSchema` | Sink, to read an existing schema's compatibility level and warn when it differs from the requested one. Optional. |

A least-privilege policy for a source, scoped to a single registry, grants only
the read actions:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:GetRegistry",
                "glue:GetSchemaVersion"
            ],
            "Resource": [
                "arn:aws:glue:<region>:<account>:registry/<registry-name>",
                "arn:aws:glue:<region>:<account>:schema/<registry-name>/*"
            ]
        }
    ]
}
```

A sink additionally needs the schema-write actions on the same resources:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "glue:GetRegistry",
                "glue:GetSchemaVersion",
                "glue:GetSchemaByDefinition",
                "glue:RegisterSchemaVersion",
                "glue:CreateSchema",
                "glue:GetSchema"
            ],
            "Resource": [
                "arn:aws:glue:<region>:<account>:registry/<registry-name>",
                "arn:aws:glue:<region>:<account>:schema/<registry-name>/*"
            ]
        }
    ]
}
```

If you create the connection with `WITH (VALIDATE = false)`, you can omit
`glue:GetRegistry`. The registry itself must already exist. Materialize sinks
create and version schemas within it but never create the registry. For details
on creating and authorizing the AWS connection, see [AWS](#aws).

### MySQL

A MySQL connection establishes a link to a [MySQL] server. You can use
MySQL connections to create [sources](/sql/create-source/mysql).

#### Syntax {#mysql-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-mysql" %}}

#### Example {#mysql-example}

```mzsql
CREATE SECRET mysqlpass AS '<POSTGRES_PASSWORD>';

CREATE CONNECTION mysql_connection TO MYSQL (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 3306,
    USER 'root',
    PASSWORD SECRET mysqlpass
);
```

#### Network security {#mysql-network-security}

If your MySQL server is not exposed to the public internet, you can tunnel the
connection through an AWS PrivateLink service (Materialize Cloud) or an
SSH bastion host.

{{< tabs >}}
{{< tab "AWS PrivateLink (Materialize Cloud)">}}

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

##### Example {#mysql-privatelink-example}

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
   SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
   AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);

CREATE CONNECTION mysql_connection TO MYSQL (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 3306,
    USER 'root',
    PASSWORD SECRET mysqlpass,
    AWS PRIVATELINK privatelink_svc
);
```

For step-by-step instructions on creating AWS PrivateLink connections and
configuring an AWS PrivateLink service to accept connections from Materialize,
check [this guide](/ops/network-security/privatelink/).

{{< /tab >}}
{{< tab "SSH tunnel">}}

##### Example {#mysql-ssh-example}

```mzsql
CREATE CONNECTION tunnel TO SSH TUNNEL (
    HOST 'bastion-host',
    PORT 22,
    USER 'materialize'
);

CREATE CONNECTION mysql_connection TO MYSQL (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    SSH TUNNEL ssh_connection
);
```

For step-by-step instructions on creating SSH tunnel connections and configuring
an SSH bastion server to accept connections from Materialize, check [this guide](/ops/network-security/ssh-tunnel/).

{{< /tab >}}

{{< tab "AWS IAM">}}

##### Example {#mysql-aws-connection-example}

```mzsql
CREATE CONNECTION aws_rds_mysql TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::000000000000:role/MaterializeRDS',
    REGION = 'us-west-1'
);

CREATE SECRET aws_rds_cas AS '<PEM_CONTENTS>';

CREATE CONNECTION mysql_connection TO MYSQL (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 3306,
    USER 'root',
    AWS CONNECTION aws_rds_mysql,
    SSL MODE 'verify_identity',
    SSL CERTIFICATE AUTHORITY SECRET aws_rds_cas
);
```

AWS IAM authentication requires SSL. Amazon RDS certificates are signed by
Amazon's own certificate authorities, which are not in the system's default
CA certificates. To verify the server's certificate with `SSL MODE` set to
`verify_ca` or `verify_identity`, [download the certificate bundle for your
AWS Region](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html),
store its contents in a secret, and pass that secret as
`SSL CERTIFICATE AUTHORITY`. With `SSL MODE 'required'`, the connection is
encrypted but the server's certificate is not verified, and no certificate
bundle is needed.

{{< /tab >}}
{{< /tabs >}}

### PostgreSQL

A Postgres connection establishes a link to a single database of a
[PostgreSQL] server. You can use Postgres connections to create [sources](/sql/create-source/postgres).

#### Syntax {#postgres-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-postgres" %}}

#### Example {#postgres-example}

```mzsql
CREATE SECRET pgpass AS '<POSTGRES_PASSWORD>';

CREATE CONNECTION pg_connection TO POSTGRES (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 5432,
    USER 'postgres',
    PASSWORD SECRET pgpass,
    SSL MODE 'require',
    DATABASE 'postgres'
);
```

#### Network security {#postgres-network-security}

If your PostgreSQL server is not exposed to the public internet, you can tunnel
the connection through an AWS PrivateLink service (Materialize Cloud)or an SSH bastion host.

{{< tabs >}}
{{< tab "AWS PrivateLink">}}

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

##### Example {#postgres-privatelink-example}

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
   SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
   AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);

CREATE CONNECTION pg_connection TO POSTGRES (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 5432,
    DATABASE postgres,
    USER postgres,
    PASSWORD SECRET pgpass,
    AWS PRIVATELINK privatelink_svc
);
```

For step-by-step instructions on creating AWS PrivateLink connections and
configuring an AWS PrivateLink service to accept connections from Materialize,
check [this guide](/ops/network-security/privatelink/).

{{< /tab >}}
{{< tab "SSH tunnel">}}

##### Example {#postgres-ssh-example}

```mzsql
CREATE CONNECTION tunnel TO SSH TUNNEL (
    HOST 'bastion-host',
    PORT 22,
    USER 'materialize'
);

CREATE CONNECTION pg_connection TO POSTGRES (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 5432,
    SSH TUNNEL tunnel,
    DATABASE 'postgres'
);
```

For step-by-step instructions on creating SSH tunnel connections and configuring
an SSH bastion server to accept connections from Materialize, check [this guide](/ops/network-security/ssh-tunnel/).

{{< /tab >}}

{{< tab "AWS IAM">}}

##### Example {#postgres-aws-connection-example}

To authenticate to Amazon RDS or Amazon Aurora PostgreSQL with AWS IAM, in
place of a password:

```mzsql
CREATE CONNECTION aws_rds_postgres TO AWS (
    ASSUME ROLE ARN = 'arn:aws:iam::000000000000:role/MaterializeRDS',
    REGION = 'us-west-1'
);

CREATE SECRET aws_rds_cas AS '<PEM_CONTENTS>';

CREATE CONNECTION pg_connection TO POSTGRES (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 5432,
    USER 'materialize',
    AWS CONNECTION aws_rds_postgres,
    SSL MODE 'verify_full',
    SSL CERTIFICATE AUTHORITY SECRET aws_rds_cas,
    DATABASE 'postgres'
);
```

AWS IAM authentication requires SSL. Amazon RDS and Aurora certificates are
signed by Amazon's own certificate authorities, which are not in the system's
default CA certificates. To verify the server's certificate with `SSL MODE`
set to `verify_ca` or `verify_full`, [download the certificate bundle for your
AWS Region](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.SSL.html),
store its contents in a secret, and pass that secret as
`SSL CERTIFICATE AUTHORITY`. With `SSL MODE 'require'` and no certificate
authority, the connection is encrypted but the server's certificate is not
verified.

Before you create the connection, configure the database for IAM
authentication:

* Enable IAM database authentication on the DB instance or cluster.
* Set the `rds.iam_auth_for_replication` parameter to `1` in the DB parameter
  group. For Amazon Aurora and for Multi-AZ DB clusters, set it in the DB
  cluster parameter group. Materialize ingests data over a replication
  connection, and Amazon RDS does not accept IAM authentication on replication
  connections unless this parameter is set. `rds.logical_replication` must
  also be set to `1`.
* Grant the database user the `rds_iam` and `rds_replication` roles.
* Allow the IAM role assumed by the [AWS connection](#aws) to perform the
  `rds-db:connect` action for that database user.

Set `REGION` on the AWS connection to the AWS Region of the database.
Materialize signs the authentication token for that Region.

See the Amazon RDS User Guide for instructions on [IAM database authentication](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.IAMDBAuth.html)
and on [IAM authentication for logical replication connections](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/PostgreSQL.Concepts.General.FeatureSupport.IAMLogicalReplication.html).

If the connection validates but a source that uses it fails with `password
authentication failed`, check that `rds.iam_auth_for_replication` is set to
`1`. Validation uses an ordinary connection, which authenticates with IAM
whether or not the parameter is set.

{{< /tab >}}
{{< /tabs >}}

### SQL Server

A SQL Server connection establishes a link to a single database of a
[SQL Server] instance. You can use SQL Server connections to create [sources](/sql/create-source/sql-server).

#### Syntax {#sql-server-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-sql-server" %}}

#### Example {#sql-server-example}

```mzsql
CREATE SECRET sqlserver_pass AS '<SQL_SERVER_PASSWORD>';

CREATE CONNECTION sqlserver_connection TO SQL SERVER (
    HOST 'instance.foo000.us-west-1.rds.amazonaws.com',
    PORT 1433,
    USER 'SA',
    PASSWORD SECRET sqlserver_pass,
    DATABASE 'my_db'
);
```

### Spanner
{{< private-preview />}}

A Spanner connection establishes a link to a single database of a
[Spanner](https://docs.cloud.google.com/spanner/docs) instance. You can use
Spanner connections to create [sources](/sql/create-source/spanner).

#### Syntax {#spanner-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-spanner" %}}

#### Example {#spanner-example}

```mzsql
CREATE CONNECTION spanner_connection TO SPANNER (
    PROJECT 'my-project',
    INSTANCE 'my-instance',
    DATABASE 'my-database',
    GCP CONNECTION gcp_connection
);
```

### Iceberg Catalog

An Iceberg catalog connection establishes a link to an [Apache Iceberg](https://iceberg.apache.org/)
catalog. You can use Iceberg catalog connections to create [Iceberg sinks](/sql/create-sink/iceberg).

Materialize supports the following catalog type and destination combinations:

| Catalog type | Destination | Authentication |
| --- | --- | --- |
| `'s3tablesrest'` | [AWS S3 Tables](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables.html) | [AWS connection](#aws) |
| `'rest'` | [Google Cloud BigLake](https://docs.cloud.google.com/lakehouse/docs/lakehouse-iceberg-rest-catalog) {{< private-preview-inline />}} | [GCP connection](#gcp) |
| `'rest'` | Any [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/), including [Databricks Unity Catalog](/export-data/iceberg-databricks/) and [Apache Polaris](/export-data/iceberg-rest/) | OAuth2 credentials in a secret |

#### Syntax {#iceberg-catalog-syntax}

{{< tabs >}}
{{< tab "AWS S3 Tables" >}}

{{% include-syntax file="examples/create_connection" example="syntax-iceberg-catalog-s3tables" %}}

{{< /tab >}}
{{< tab "GCP BigLake" >}}

{{< private-preview />}}

{{% include-syntax file="examples/create_connection" example="syntax-iceberg-catalog-biglake" %}}

{{< /tab >}}
{{< tab "Iceberg REST catalog" >}}

{{% include-syntax file="examples/create_connection" example="syntax-iceberg-catalog-rest" %}}

{{< /tab >}}
{{< /tabs >}}

#### Examples {#iceberg-catalog-examples}

{{< tabs >}}
{{< tab "AWS S3 Tables" >}}

{{% include-example file="examples/create_connection"
example="example-iceberg-catalog-connection" %}}

{{< /tab >}}
{{< tab "GCP BigLake" >}}

{{< private-preview />}}

{{% include-example file="examples/create_connection"
example="example-iceberg-catalog-gcp-connection" %}}

{{< /tab >}}
{{< tab "Iceberg REST catalog" >}}

{{% include-example file="examples/create_connection"
example="example-iceberg-catalog-databricks-connection" %}}

{{< /tab >}}
{{< /tabs >}}

#### Storage access delegation {#iceberg-catalog-access-delegation}

Some Iceberg catalogs manage the object storage behind their tables and mint
temporary, table-scoped credentials for it on request, rather than expecting
clients to hold credentials of their own. The Iceberg specification calls this
credential vending.

The `ACCESS DELEGATION` option asks the catalog to vend credentials:

| | |
| --- | --- |
| **Value** | `'vended-credentials'`. This is the only accepted value. |
| **Default** | Unset, meaning Materialize does not request delegation. |
| **Valid with** | `CATALOG TYPE = 'rest'`, using either `CREDENTIAL` or `GCP CONNECTION`. Not supported for `CATALOG TYPE = 's3tablesrest'`, which authenticates to storage through an [AWS connection](#aws). |

Exactly one source of storage credentials is used, determined by how the
connection is configured. There is no fallback between them:

| Connection | Storage credentials used |
| --- | --- |
| `CATALOG TYPE = 'rest'` with `CREDENTIAL` and `ACCESS DELEGATION` | Only the table-scoped credentials the catalog vends, refreshed as they expire. Any storage credentials the catalog returns in its configuration are ignored. |
| `CATALOG TYPE = 'rest'` with `CREDENTIAL` and no `ACCESS DELEGATION` | Only the storage credentials the catalog returns in its configuration. |
| `CATALOG TYPE = 'rest'` with `GCP CONNECTION` and `ACCESS DELEGATION` | Only the table-scoped credentials the catalog vends, refreshed as they expire. The GCP connection's service account then authenticates the catalog alone. |
| `CATALOG TYPE = 'rest'` with `GCP CONNECTION` and no `ACCESS DELEGATION` | Only the GCP connection's service account. |
| `CATALOG TYPE = 's3tablesrest'` | Only the AWS connection's credentials, for both the catalog and its storage. |

Delegation is opt-in rather than always requested, because a catalog that gates
it behind privileges the principal does not hold rejects the whole request
rather than falling back. Requesting it unconditionally would break connections
that work today.

Some catalogs, including [Databricks Unity
Catalog](/export-data/iceberg-databricks/), vend
credentials as the only
way to reach their storage, so `ACCESS DELEGATION` is required there rather than
optional.

For more information about using Iceberg sinks, see the [Iceberg sink documentation](/export-data/iceberg/).

## Network security connections



### AWS PrivateLink (Materialize Cloud) {#aws-privatelink}

{{% include-headless "/headless/aws-privatelink-cloud-only-note" %}}

An AWS PrivateLink connection establishes a link to an [AWS PrivateLink] service.
You can use AWS PrivateLink connections in [Confluent Schema Registry connections](#confluent-schema-registry),
[Kafka connections](#kafka), and [Postgres connections](#postgresql).

#### Syntax {#aws-privatelink-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-aws-privatelink" %}}

#### Permissions {#aws-privatelink-permissions}

Materialize assigns a unique principal to each AWS PrivateLink connection in
your region using an Amazon Resource Name of the
following form:

```
arn:aws:iam::664411391173:role/mz_<REGION-ID>_<CONNECTION-ID>
```

After creating the connection, you must configure the AWS PrivateLink service
to accept connections from the AWS principal Materialize will connect as. The
principals for AWS PrivateLink connections in your region are stored in
the [`mz_aws_privatelink_connections`](/sql/system-catalog/mz_catalog/#mz_aws_privatelink_connections)
system table.

```mzsql
SELECT * FROM mz_aws_privatelink_connections;
```
```
   id   |                                 principal
--------+---------------------------------------------------------------------------
 u1     | arn:aws:iam::664411391173:role/mz_20273b7c-2bbe-42b8-8c36-8cc179e9bbc3_u1
 u7     | arn:aws:iam::664411391173:role/mz_20273b7c-2bbe-42b8-8c36-8cc179e9bbc3_u7
```

For more details on configuring a trusted principal for your AWS PrivateLink service,
see the [AWS PrivateLink documentation](https://docs.aws.amazon.com/vpc/latest/privatelink/configure-endpoint-service.html#add-remove-permissions).

{{< warning >}}
Do **not** grant access to the root principal for the Materialize AWS account.
Doing so will allow any Materialize customer to create a connection to your
AWS PrivateLink service.
{{< /warning >}}

#### Accepting connection requests {#aws-privatelink-requests}

If your AWS PrivateLink service is configured to require acceptance of
connection requests, you must additionally approve the connection request from
Materialize after creating the connection. For more details on manually
accepting connection requests, see the [AWS PrivateLink documentation](https://docs.aws.amazon.com/vpc/latest/privatelink/configure-endpoint-service.html#accept-reject-connection-requests).

#### Example {#aws-privatelink-example}

```mzsql
CREATE CONNECTION privatelink_svc TO AWS PRIVATELINK (
    SERVICE NAME 'com.amazonaws.vpce.us-east-1.vpce-svc-0e123abc123198abc',
    AVAILABILITY ZONES ('use1-az1', 'use1-az4')
);
```

### SSH tunnel

An SSH tunnel connection establishes a link to an SSH bastion server. You can
use SSH tunnel connections in [Kafka connections](#kafka), [MySQL connections](#mysql),
and [Postgres connections](#postgresql).

#### Syntax {#ssh-tunnel-syntax}

{{% include-syntax file="examples/create_connection" example="syntax-ssh-tunnel" %}}

#### Key pairs {#ssh-tunnel-keypairs}

Materialize automatically manages the key pairs for an SSH tunnel connection.
Each connection is associated with two key pairs. The private key for each key
pair is stored securely within your region and cannot be retrieved. The public
key for each key pair is stored in the [`mz_ssh_tunnel_connections`] system
table.

When Materialize connects to the SSH bastion server, it presents both keys for
authentication. To allow key pair rotation without downtime, you should
configure your SSH bastion server to accept both key pairs. You can
then **rotate the key pairs** using [`ALTER CONNECTION`].

Materialize currently generates SSH key pairs using the [Ed25519 algorithm],
which is fast, secure, and [recommended by security
professionals][latacora-crypto]. Some legacy SSH servers do not support the
Ed25519 algorithm. You will not be able to use these servers with Materialize's
SSH tunnel connections.

We routinely evaluate the security of the cryptographic algorithms in use in
Materialize. Future versions of Materialize may use a different SSH key
generation algorithm as security best practices evolve.

#### Examples {#ssh-tunnel-example}

Create an SSH tunnel connection:

```mzsql
CREATE CONNECTION ssh_connection TO SSH TUNNEL (
    HOST 'bastion-host',
    PORT 22,
    USER 'materialize'
);
```

Retrieve the public keys for the SSH tunnel connection you just created:

```mzsql
SELECT
    mz_connections.name,
    mz_ssh_tunnel_connections.*
FROM
    mz_connections
JOIN
    mz_ssh_tunnel_connections USING(id)
WHERE
    mz_connections.name = 'ssh_connection';
```
```
 id    | public_key_1                          | public_key_2
-------+---------------------------------------+---------------------------------------
 ...   | ssh-ed25519 AAAA...76RH materialize   | ssh-ed25519 AAAA...hLYV materialize
```

## Connection validation {#connection-validation}

Materialize automatically validates the connection and authentication parameters
for most connection types on connection creation:

Connection type             | Validated by default |
----------------------------|----------------------|
AWS                         |                      |
Kafka                       | ✓                    |
Confluent Schema Registry   | ✓                    |
AWS Glue Schema Registry    | ✓                    |
MySQL                       | ✓                    |
PostgreSQL                  | ✓                    |
SSH Tunnel                  |                      |
AWS PrivateLink             |                      |

For connection types that are validated by default, if the validation step
fails, the creation of the connection will also fail and a validation error is
returned. You can disable connection validation by setting the `VALIDATE`
option to `false`. This is useful, for example, when the parameters are known
to be correct but the external system is unavailable at the time of creation.

Connection types that require additional setup steps after creation, like AWS
and SSH tunnel connections, can be **manually validated** using the [`VALIDATE
CONNECTION`](/sql/validate-connection) syntax once all setup steps are
completed.

## Privileges

The privileges required to execute this statement are:

{{% include-headless "/headless/sql-command-privileges/create-connection" %}}

## Related pages

- [`CREATE SECRET`](/sql/create-secret)
- [`CREATE SOURCE`](/sql/create-source)
- [`CREATE SINK`](/sql/create-sink)

[AWS PrivateLink]: https://aws.amazon.com/privatelink/
[Confluent Schema Registry]: https://docs.confluent.io/platform/current/schema-registry/index.html#sr-overview
[AWS Glue Schema Registry]: https://docs.aws.amazon.com/glue/latest/dg/schema-registry.html
[Kafka]: https://kafka.apache.org
[MySQL]: https://www.mysql.com/
[PostgreSQL]: https://www.postgresql.org
[SQL Server]: https://www.microsoft.com/en-us/sql-server
[`ALTER CONNECTION`]: /sql/alter-connection
[`CREATE SOURCE`]: /sql/create-source
[`CREATE SINK`]: /sql/create-sink
[`mz_aws_privatelink_connections`]: /sql/system-catalog/mz_catalog/#mz_aws_privatelink_connections
[`mz_connections`]: /sql/system-catalog/mz_catalog/#mz_connections
[`mz_ssh_tunnel_connections`]: /sql/system-catalog/mz_catalog/#mz_ssh_tunnel_connections
[Ed25519 algorithm]: https://ed25519.cr.yp.to
[latacora-crypto]: https://latacora.micro.blog/2018/04/03/cryptographic-right-answers.html
[trust policy]: https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_terms-and-concepts.html#term_trust-policy
[external ID]: https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_create_for-user_externalid.html
