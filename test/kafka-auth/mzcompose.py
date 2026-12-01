# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Tests that Materialize can connect to Kafka's various connection modes:
plaintext, ssl, mssl, sasl_plaintext, sasl_ssl, sasl_mssl
"""

import glob

from materialize import MZ_ROOT, buildkite
from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.materialized import Materialized
from materialize.mzcompose.services.mz import Mz
from materialize.mzcompose.services.schema_registry import SchemaRegistry
from materialize.mzcompose.services.ssh_bastion_host import SshBastionHost
from materialize.mzcompose.services.test_certs import TestCerts
from materialize.mzcompose.services.testdrive import Testdrive

TRUST_BUNDLE_TD = "test-kafka-additional-trust-bundle.td"


def materialized(environment_extra: list[str] | None = None) -> Materialized:
    return Materialized(
        volumes_extra=["secrets:/share/secrets"],
        default_replication_factor=2,
        environment_extra=environment_extra or [],
    )


SERVICES = [
    TestCerts(),
    SshBastionHost(),
    Kafka(
        depends_on_extra=["test-certs"],
        advertised_listeners=[
            # Using lowercase listener names here bypasses some too-helpful
            # checks in the Docker entrypoint that (incorrectly) attempt to
            # assess the validity of the authentication configuration.
            "plaintext://kafka:9092",
            "ssl://kafka:9093",
            "mssl://kafka:9094",
            "sasl_plaintext://kafka:9095",
            "sasl_ssl://kafka:9096",
            "sasl_mssl://kafka:9097",
        ],
        # Move the KRaft controller port off 9093, which is used for SSL above.
        controller_port=29093,
        environment_extra=[
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,ssl:SSL,mssl:SSL,sasl_plaintext:SASL_PLAINTEXT,sasl_ssl:SASL_SSL,sasl_mssl:SASL_SSL",
            "KAFKA_INTER_BROKER_LISTENER_NAME=plaintext",
            "KAFKA_SASL_ENABLED_MECHANISMS=PLAIN,SCRAM-SHA-256,SCRAM-SHA-512",
            "KAFKA_SSL_KEY_PASSWORD=mzmzmz",
            "KAFKA_SSL_KEYSTORE_LOCATION=/etc/kafka/secrets/kafka.keystore.jks",
            "KAFKA_SSL_KEYSTORE_PASSWORD=mzmzmz",
            "KAFKA_SSL_TRUSTSTORE_LOCATION=/etc/kafka/secrets/kafka.truststore.jks",
            "KAFKA_SSL_TRUSTSTORE_PASSWORD=mzmzmz",
            "KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/jaas.config",
            "KAFKA_LISTENER_NAME_MSSL_SSL_CLIENT_AUTH=required",
            "KAFKA_LISTENER_NAME_SASL__MSSL_SSL_CLIENT_AUTH=required",
            "KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            "KAFKA_SUPER_USERS=User:materialize;User:CN=materialized;User:ANONYMOUS",
            # Bootstrap SCRAM users at storage-format time. See
            # `misc/mzcompose/kafka/ensure-with-scram.sh` for why the runtime
            # `kafka-configs --add-config=SCRAM-*` path is unreliable on
            # Kafka 4.x KRaft.
            "KAFKA_INIT_SCRAM_USERS="
            "SCRAM-SHA-256=[name=materialize,password=sekurity];"
            "SCRAM-SHA-512=[name=materialize,password=sekurity]",
        ],
        volumes=[
            "secrets:/etc/kafka/secrets",
            "./kafka.jaas.config:/etc/kafka/jaas.config",
            "../../misc/mzcompose/kafka/ensure-with-scram.sh:/etc/confluent/docker/ensure",
        ],
    ),
    SchemaRegistry(
        environment_extra=[
            # Only allow this schema registry, which does not require
            # authentication, to be the leader. This simplifies testdrive, as
            # it is assured that it can submit requests to the schema registry
            # without needing authentication.
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=true",
        ]
    ),
    SchemaRegistry(
        name="schema-registry-basic",
        aliases=["basic.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_AUTHENTICATION_METHOD=BASIC",
            "SCHEMA_REGISTRY_AUTHENTICATION_ROLES=user",
            "SCHEMA_REGISTRY_AUTHENTICATION_REALM=SchemaRegistry",
            "SCHEMA_REGISTRY_OPTS=-Djava.security.auth.login.config=/etc/schema-registry/jaas.config",
        ],
        volumes=[
            "./schema-registry.jaas.config:/etc/schema-registry/jaas.config",
            "./schema-registry.user.properties:/etc/schema-registry/user.properties",
        ],
    ),
    SchemaRegistry(
        name="schema-registry-default-port",
        aliases=["default-port.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081,http://0.0.0.0:80",
            "SCHEMA_REGISTRY_AUTHENTICATION_METHOD=BASIC",
            "SCHEMA_REGISTRY_AUTHENTICATION_ROLES=user",
            "SCHEMA_REGISTRY_AUTHENTICATION_REALM=SchemaRegistry",
            "SCHEMA_REGISTRY_OPTS=-Djava.security.auth.login.config=/etc/schema-registry/jaas.config",
        ],
        volumes=[
            "./schema-registry.jaas.config:/etc/schema-registry/jaas.config",
            "./schema-registry.user.properties:/etc/schema-registry/user.properties",
        ],
    ),
    SchemaRegistry(
        name="schema-registry-ssl",
        aliases=["ssl.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081,https://0.0.0.0:8082",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.keystore.jks",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_KEY_PASSWORD=mzmzmz",
        ],
        volumes=[
            "secrets:/etc/schema-registry/secrets",
        ],
    ),
    SchemaRegistry(
        name="schema-registry-mssl",
        aliases=["mssl.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081,https://0.0.0.0:8082",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.keystore.jks",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_KEY_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_TRUSTSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.truststore.jks",
            "SCHEMA_REGISTRY_SSL_TRUSTSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_CLIENT_AUTH=true",
        ],
        volumes=[
            "secrets:/etc/schema-registry/secrets",
        ],
    ),
    SchemaRegistry(
        name="schema-registry-ssl-basic",
        aliases=["ssl-basic.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081,https://0.0.0.0:8082",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.keystore.jks",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_KEY_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_AUTHENTICATION_METHOD=BASIC",
            "SCHEMA_REGISTRY_AUTHENTICATION_ROLES=user",
            "SCHEMA_REGISTRY_AUTHENTICATION_REALM=SchemaRegistry",
            "SCHEMA_REGISTRY_OPTS=-Djava.security.auth.login.config=/etc/schema-registry/jaas.config",
        ],
        volumes=[
            "secrets:/etc/schema-registry/secrets",
            "./schema-registry.jaas.config:/etc/schema-registry/jaas.config",
            "./schema-registry.user.properties:/etc/schema-registry/user.properties",
        ],
    ),
    SchemaRegistry(
        name="schema-registry-mssl-basic",
        aliases=["mssl-basic.schema-registry.local"],
        environment_extra=[
            "SCHEMA_REGISTRY_LEADER_ELIGIBILITY=false",
            "SCHEMA_REGISTRY_LISTENERS=http://0.0.0.0:8081,https://0.0.0.0:8082",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.keystore.jks",
            "SCHEMA_REGISTRY_SSL_KEYSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_KEY_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_TRUSTSTORE_LOCATION=/etc/schema-registry/secrets/schema-registry.truststore.jks",
            "SCHEMA_REGISTRY_SSL_TRUSTSTORE_PASSWORD=mzmzmz",
            "SCHEMA_REGISTRY_SSL_CLIENT_AUTH=true",
            "SCHEMA_REGISTRY_AUTHENTICATION_METHOD=BASIC",
            "SCHEMA_REGISTRY_AUTHENTICATION_ROLES=user",
            "SCHEMA_REGISTRY_AUTHENTICATION_REALM=SchemaRegistry",
            "SCHEMA_REGISTRY_OPTS=-Djava.security.auth.login.config=/etc/schema-registry/jaas.config",
        ],
        volumes=[
            "secrets:/etc/schema-registry/secrets",
            "./schema-registry.jaas.config:/etc/schema-registry/jaas.config",
            "./schema-registry.user.properties:/etc/schema-registry/user.properties",
        ],
    ),
    materialized(),
    Testdrive(
        volumes_extra=["secrets:/share/secrets"],
        default_timeout="30s",
    ),
    Mz(app_password=""),
]


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    """Run testdrive against an authentication-enabled Confluent Platform."""

    parser.add_argument(
        "filter", nargs="?", default="*", help="limit to only the files matching filter"
    )
    args = parser.parse_args()

    # Bring up a single schema registry first, so that it can bootstrap the
    # underlying Kafka topic. Attempting to bring up multiple schema registries
    # simultaneously will cause several to fail to bootstrap the underlying
    # Kafka topic.
    c.up("ssh-bastion-host", "schema-registry", "materialized")

    # The `materialize` SCRAM user is bootstrapped by Kafka's storage-format
    # step via `KAFKA_INIT_SCRAM_USERS` (see `ensure-with-scram.sh`), so no
    # runtime `kafka-configs` call is needed here.

    # Restrict the `materialize_no_describe_configs` user from running the
    # `DescribeConfigs` cluster operation, but allow it to idempotently read and
    # write to all topics.
    user = "materialize_no_describe_configs"
    add_acl(c, user, "deny", "DescribeConfigs")
    add_acl(c, user, "allow", "ALL", "transactional-id=*")
    add_acl(c, user, "allow", "ALL", "topic=*")
    add_acl(c, user, "allow", "ALL", "group=*")

    # Only allow the `materialize_lockdown` user access to specific
    # transactional IDs, topics, and group IDs.
    user = "materialize_lockdown"
    add_acl(
        c, user, "allow", "ALL", "transactional-id=lockdown", pattern_type="prefixed"
    )
    add_acl(c, user, "allow", "ALL", "topic=lockdown-progress")
    add_acl(c, user, "allow", "ALL", "topic=lockdown-data", pattern_type="prefixed")
    add_acl(c, user, "allow", "ALL", "group=lockdown", pattern_type="prefixed")
    add_acl(c, user, "allow", "ALL", "topic=testdrive-data", pattern_type="prefixed")

    # Allow the `materialize_no_create_progress` user to read and write to the
    # progress and data topics, but NOT to create them. This user is used to
    # test that Materialize does not require the Create ACL on the progress
    # topic when it has been pre-created by an admin.
    user = "materialize_no_create_progress"
    for op in ["Read", "Write", "Describe", "DescribeConfigs"]:
        add_acl(
            c,
            user,
            "allow",
            op,
            "topic=testdrive-no-create-progress",
            pattern_type="prefixed",
        )
        add_acl(
            c,
            user,
            "allow",
            op,
            "topic=testdrive-no-create-data",
            pattern_type="prefixed",
        )
    add_acl(
        c, user, "allow", "Write", "transactional-id=no-create", pattern_type="prefixed"
    )
    add_acl(c, user, "allow", "Read", "group=no-create", pattern_type="prefixed")

    # Now that the Kafka topic has been bootstrapped, it's safe to bring up all
    # the other schema registries in parallel.
    c.up(
        "schema-registry-basic",
        "schema-registry-default-port",
        "schema-registry-ssl",
        "schema-registry-mssl",
        "schema-registry-ssl-basic",
        "schema-registry-mssl-basic",
    )

    # Set up SSH connection.
    c.sql("""
        CREATE DATABASE IF NOT EXISTS testdrive_no_reset_connections;
        CREATE CONNECTION IF NOT EXISTS testdrive_no_reset_connections.public.ssh TO SSH TUNNEL (
            HOST 'ssh-bastion-host',
            USER 'mz',
            PORT 22
        );
    """)
    public_key = c.sql_query(
        "select public_key_1 from mz_ssh_tunnel_connections where id = 'u1';"
    )[0][0]
    c.exec(
        "ssh-bastion-host",
        "bash",
        "-c",
        f"echo '{public_key}' > /etc/authorized_keys/mz",
    )

    # Set up backup SSH connection.
    c.sql("""
        CREATE DATABASE IF NOT EXISTS testdrive_no_reset_connections;
        CREATE CONNECTION IF NOT EXISTS testdrive_no_reset_connections.public.ssh_backup TO SSH TUNNEL (
            HOST 'ssh-bastion-host',
            USER 'mz',
            PORT 22
        );
    """)
    public_key = c.sql_query(
        "select public_key_1 from mz_ssh_tunnel_connections where id = 'u2';"
    )[0][0]
    c.exec(
        "ssh-bastion-host",
        "bash",
        "-c",
        f"echo '{public_key}' >> /etc/authorized_keys/mz",
    )

    files = buildkite.shard_list(
        sorted(
            [
                file
                for file in glob.glob(
                    f"test-{args.filter}.td", root_dir=MZ_ROOT / "test" / "kafka-auth"
                )
            ]
        ),
        lambda file: file,
    )

    def run_file(file: str) -> None:
        if file != TRUST_BUNDLE_TD:
            c.run_testdrive_files(file)
            return
        # `ca.crt` signs the broker's certificate. No system CA does.
        bundle = ["MZ_ADDITIONAL_TRUST_BUNDLE=/share/secrets/ca.crt"]
        try:
            with c.override(materialized(bundle)):
                c.up("materialized")
                c.run_testdrive_files(file)
        finally:
            # The other files expect Materialize to trust only the system CAs.
            c.up("materialized")

    c.test_parts(files, run_file)


def add_acl(
    c: Composition,
    user: str,
    action: str,
    operation: str,
    resource: str | None = None,
    pattern_type: str = "literal",
):
    c.exec(
        "kafka",
        "kafka-acls",
        "--bootstrap-server=localhost:9092",
        "--add",
        f"--{action}-principal=User:{user}",
        f"--operation={operation}",
        f"--{resource}" if resource else "--cluster",
        f"--resource-pattern-type={pattern_type}",
    )
