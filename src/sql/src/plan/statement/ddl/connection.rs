// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Data definition language (DDL) utilities for CONNECTION objects.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Context;
use array_concat::concat_arrays;
use itertools::Itertools;
use maplit::btreemap;
use mz_ore::num::NonNeg;
use mz_ore::str::StrExt;
use mz_repr::CatalogItemId;
use mz_sql_parser::ast::ConnectionOptionName::*;
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{
    ConnectionDefaultAwsPrivatelink, ConnectionOption, ConnectionOptionName, CreateConnectionType,
    KafkaBroker, KafkaBrokerAwsPrivatelinkOption, KafkaBrokerAwsPrivatelinkOptionName,
    KafkaBrokerTunnel, KafkaMatchingBrokerRule,
};
use mz_ssh_util::keys::{SshKeyAlgorithm, SshKeyPair};
use mz_storage_types::connections::aws::{
    AwsAssumeRole, AwsAuth, AwsConnection, AwsConnectionReference, AwsCredentials,
};
use mz_storage_types::connections::gcp::{GcpConnection, GcpConnectionReference};
use mz_storage_types::connections::inline::ReferencedConnection;
use mz_storage_types::connections::string_or_secret::StringOrSecret;
use mz_storage_types::connections::{
    AwsPrivatelink, AwsPrivatelinkConnection, AwsPrivatelinkRule, CsrConnection,
    CsrConnectionHttpAuth, GlueSchemaRegistryConnection, IcebergAccessDelegation,
    IcebergCatalogAuth, IcebergCatalogConnection, IcebergCatalogImpl, IcebergCatalogType,
    IcebergStorageProvider, KafkaConnection, KafkaSaslConfig, KafkaTlsConfig, KafkaTopicOptions,
    MySqlConnection, MySqlSslMode, PostgresConnection, RestIcebergCatalog,
    S3TablesRestIcebergCatalog, SqlServerConnectionDetails, SshConnection, SshTunnel, TlsIdentity,
    Tunnel,
};

use crate::names::Aug;
use crate::plan::statement::{Connection, ResolvedItemName};
use crate::plan::with_options::{self};
use crate::plan::{ConnectionDetails, PlanError, SshKey, StatementContext};
use crate::session::vars;

generate_extracted_config!(
    ConnectionOption,
    (AccessDelegation, IcebergAccessDelegation),
    (StorageProvider, IcebergStorageProvider),
    (AccessKeyId, StringOrSecret),
    (AssumeRoleArn, String),
    (AssumeRoleSessionName, String),
    (AvailabilityZones, Vec<String>),
    (AwsConnection, with_options::Object),
    (AwsPrivatelink, ConnectionDefaultAwsPrivatelink<Aug>),
    (Broker, Vec<KafkaBroker<Aug>>),
    (Brokers, with_options::BrokersList),
    (Credential, StringOrSecret),
    (Database, String),
    (Endpoint, String),
    (GcpConnection, with_options::Object),
    (Host, String),
    (KeyAlgorithm, String),
    (Oauth2ServerUrl, String),
    (Password, with_options::Secret),
    (Port, u16),
    (ProgressTopic, String),
    (ProgressTopicReplicationFactor, i32),
    (PublicKey1, String),
    (PublicKey2, String),
    (Region, String),
    (Registry, String),
    (SaslMechanisms, String),
    (SaslPassword, with_options::Secret),
    (SaslUsername, StringOrSecret),
    (Scope, String),
    (SecretAccessKey, with_options::Secret),
    (SecurityProtocol, String),
    (ServiceAccountKey, with_options::Secret),
    (ServiceName, String),
    (SshTunnel, with_options::Object),
    (SslCertificate, StringOrSecret),
    (SslCertificateAuthority, StringOrSecret),
    (SslKey, with_options::Secret),
    (SslMode, String),
    (SessionToken, StringOrSecret),
    (CatalogType, IcebergCatalogType),
    (Url, String),
    (User, StringOrSecret),
    (Warehouse, String)
);

generate_extracted_config!(
    KafkaBrokerAwsPrivatelinkOption,
    (AvailabilityZone, String),
    (Port, u16)
);

/// SSH key algorithms for new connections without `KEY ALGORITHM`, most
/// preferred first. The first one whose flag is on is the default.
///
/// `ssh-mldsa87-p384` is only available through `KEY ALGORITHM`, because
/// bastions older than OpenSSH 10.7 reject it.
const SSH_KEY_ALGORITHM_PREFERENCE: [SshKeyAlgorithm; 2] =
    [SshKeyAlgorithm::EcdsaP384, SshKeyAlgorithm::Ed25519];

/// The feature flag that gates generating new keys with `algorithm`, if any.
fn ssh_key_algorithm_flag(algorithm: SshKeyAlgorithm) -> Option<&'static vars::FeatureFlag> {
    match algorithm {
        SshKeyAlgorithm::Ed25519 => None,
        SshKeyAlgorithm::EcdsaP384 => Some(&vars::ENABLE_SSH_KEY_ECDSA_P384),
        SshKeyAlgorithm::MlDsa87P384 => Some(&vars::ENABLE_SSH_KEY_MLDSA87_P384),
    }
}

/// Options which cannot be changed using ALTER CONNECTION.
pub(crate) const INALTERABLE_OPTIONS: &[ConnectionOptionName] = &[
    KeyAlgorithm,
    ProgressTopic,
    ProgressTopicReplicationFactor,
    // ROTATE KEYS updates the public keys together with their private keys.
    PublicKey1,
    PublicKey2,
];

/// Options of which only one may be specified.
pub(crate) const MUTUALLY_EXCLUSIVE_SETS: &[&[ConnectionOptionName]] = &[&[Broker, Brokers]];

pub(super) fn validate_options_per_connection_type(
    t: CreateConnectionType,
    mut options: BTreeSet<ConnectionOptionName>,
) -> Result<(), PlanError> {
    use mz_sql_parser::ast::ConnectionOptionName::*;
    let permitted_options = match t {
        CreateConnectionType::Aws => [
            AccessKeyId,
            SecretAccessKey,
            SessionToken,
            Endpoint,
            Region,
            AssumeRoleArn,
            AssumeRoleSessionName,
        ]
        .as_slice(),
        CreateConnectionType::AwsPrivatelink => &[AvailabilityZones, Port, ServiceName],
        CreateConnectionType::GlueSchemaRegistry => &[AwsConnection, Registry],
        CreateConnectionType::Gcp => &[ServiceAccountKey],
        CreateConnectionType::Csr => &[
            AwsPrivatelink,
            Password,
            Port,
            SshTunnel,
            SslCertificate,
            SslCertificateAuthority,
            SslKey,
            Url,
            User,
        ],
        CreateConnectionType::Kafka => &[
            AwsConnection,
            Broker,
            Brokers,
            ProgressTopic,
            ProgressTopicReplicationFactor,
            AwsPrivatelink,
            SshTunnel,
            SslKey,
            SslCertificate,
            SslCertificateAuthority,
            SaslMechanisms,
            SaslUsername,
            SaslPassword,
            SecurityProtocol,
        ],
        CreateConnectionType::Postgres => &[
            AwsConnection,
            AwsPrivatelink,
            Database,
            Host,
            Password,
            Port,
            SshTunnel,
            SslCertificate,
            SslCertificateAuthority,
            SslKey,
            SslMode,
            User,
        ],
        CreateConnectionType::Ssh => &[Host, KeyAlgorithm, Port, User, PublicKey1, PublicKey2],
        CreateConnectionType::MySql => &[
            AwsPrivatelink,
            Host,
            Password,
            Port,
            SshTunnel,
            SslCertificate,
            SslCertificateAuthority,
            SslKey,
            SslMode,
            User,
            AwsConnection,
        ],
        CreateConnectionType::SqlServer => &[
            AwsPrivatelink,
            Database,
            Host,
            Password,
            Port,
            SshTunnel,
            SslCertificate,
            SslCertificateAuthority,
            SslKey,
            SslMode,
            User,
        ],
        CreateConnectionType::IcebergCatalog => &[
            AccessDelegation,
            AwsConnection,
            CatalogType,
            Credential,
            GcpConnection,
            Oauth2ServerUrl,
            Scope,
            StorageProvider,
            Url,
            Warehouse,
        ],
    };

    for o in permitted_options {
        options.remove(o);
    }

    if !options.is_empty() {
        sql_bail!(
            "{} connections do not support {} values",
            t,
            options.iter().join(", ")
        )
    }

    Ok(())
}

impl ConnectionOptionExtracted {
    pub(super) fn ensure_only_valid_options(
        &self,
        t: CreateConnectionType,
    ) -> Result<(), PlanError> {
        validate_options_per_connection_type(t, self.seen.clone())
    }

    pub fn try_into_connection_details(
        self,
        scx: &StatementContext,
        connection_type: CreateConnectionType,
    ) -> Result<ConnectionDetails, PlanError> {
        self.ensure_only_valid_options(connection_type)?;

        let connection: ConnectionDetails = match connection_type {
            CreateConnectionType::Aws => {
                let credentials = match (
                    self.access_key_id,
                    self.secret_access_key,
                    self.session_token,
                ) {
                    (Some(access_key_id), Some(secret_access_key), session_token) => {
                        Some(AwsCredentials {
                            access_key_id,
                            secret_access_key: secret_access_key.into(),
                            session_token,
                        })
                    }
                    (None, None, None) => None,
                    _ => {
                        sql_bail!(
                            "must specify both ACCESS KEY ID and SECRET ACCESS KEY with optional SESSION TOKEN"
                        );
                    }
                };

                let assume_role = match (self.assume_role_arn, self.assume_role_session_name) {
                    (Some(arn), session_name) => Some(AwsAssumeRole { arn, session_name }),
                    (None, Some(_)) => {
                        sql_bail!(
                            "must specify ASSUME ROLE ARN with optional ASSUME ROLE SESSION NAME"
                        );
                    }
                    _ => None,
                };

                let auth = match (credentials, assume_role) {
                    (None, None) => sql_bail!(
                        "must specify either ASSUME ROLE ARN or ACCESS KEY ID and SECRET ACCESS KEY"
                    ),
                    (Some(credentials), None) => AwsAuth::Credentials(credentials),
                    (None, Some(assume_role)) => AwsAuth::AssumeRole(assume_role),
                    (Some(_), Some(_)) => {
                        sql_bail!("cannot specify both ACCESS KEY ID and ASSUME ROLE ARN");
                    }
                };

                ConnectionDetails::Aws(AwsConnection {
                    auth,
                    endpoint: match self.endpoint {
                        // TODO(benesch): this should not treat an empty endpoint as equivalent to a `NULL`
                        // endpoint, but making that change now would break testdrive. AWS connections are
                        // all behind feature flags mode right now, so no particular urgency to correct
                        // this.
                        Some(endpoint) if !endpoint.is_empty() => Some(endpoint),
                        _ => None,
                    },
                    region: self.region,
                })
            }
            CreateConnectionType::AwsPrivatelink => {
                let connection = AwsPrivatelinkConnection {
                    service_name: self
                        .service_name
                        .ok_or_else(|| sql_err!("SERVICE NAME option is required"))?,
                    availability_zones: self
                        .availability_zones
                        .ok_or_else(|| sql_err!("AVAILABILITY ZONES option is required"))?,
                };
                if let Some(supported_azs) = scx.catalog.aws_privatelink_availability_zones() {
                    let mut unique_azs: BTreeSet<String> = BTreeSet::new();
                    let mut duplicate_azs: BTreeSet<String> = BTreeSet::new();
                    // Validate each AZ is supported
                    for connection_az in &connection.availability_zones {
                        if unique_azs.contains(connection_az) {
                            duplicate_azs.insert(connection_az.to_string());
                        } else {
                            unique_azs.insert(connection_az.to_string());
                        }
                        if !supported_azs.contains(connection_az) {
                            return Err(PlanError::InvalidPrivatelinkAvailabilityZone {
                                name: connection_az.to_string(),
                                supported_azs,
                            });
                        }
                    }
                    if duplicate_azs.len() > 0 {
                        return Err(PlanError::DuplicatePrivatelinkAvailabilityZone {
                            duplicate_azs,
                        });
                    }
                }
                ConnectionDetails::AwsPrivatelink(connection)
            }
            CreateConnectionType::Gcp => {
                let credentials_json = self
                    .service_account_key
                    .ok_or_else(|| sql_err!("SERVICE ACCOUNT KEY option is required"))?
                    .into();
                ConnectionDetails::Gcp(GcpConnection { credentials_json })
            }
            CreateConnectionType::Kafka => {
                let (tls, sasl) = plan_kafka_security(scx, &self)?;
                let (static_brokers, matching_rules) = self.get_brokers_and_rules(scx)?;

                if !matching_rules.is_empty() {
                    scx.require_feature_flag(&vars::ENABLE_KAFKA_BROKER_MATCHING_RULES)?;
                }

                ConnectionDetails::Kafka(KafkaConnection {
                    brokers: static_brokers,
                    default_tunnel: build_tunnel_definition(
                            scx,
                            self.ssh_tunnel,
                            self.aws_privatelink,
                            if matching_rules.is_empty() { None } else { Some(matching_rules) },
                        )?,
                    progress_topic: self.progress_topic,
                    progress_topic_options: KafkaTopicOptions {
                        // We only allow configuring the progress topic replication factor for now.
                        // For correctness, the partition count MUST be one and for performance the compaction
                        // policy MUST be enabled.
                        partition_count: Some(NonNeg::try_from(1).expect("1 is positive")),
                        replication_factor: self.progress_topic_replication_factor.map(|val| {
                            if val <= 0 {
                                Err(sql_err!("invalid CONNECTION: PROGRESS TOPIC REPLICATION FACTOR must be greater than 0"))?
                            }
                            NonNeg::try_from(val).map_err(|e| sql_err!("{e}"))
                        }).transpose()?,
                        topic_config: btreemap! {
                            "cleanup.policy".to_string() => "compact".to_string(),
                            "segment.bytes".to_string() => "134217728".to_string(), // 128 MiB
                        },
                    },
                    options: BTreeMap::new(),
                    tls,
                    sasl,
                })
            }
            CreateConnectionType::Csr => {
                let url: reqwest::Url = match self.url {
                    Some(url) => url
                        .parse()
                        .map_err(|e| sql_err!("parsing schema registry url: {e}"))?,
                    None => sql_bail!("invalid CONNECTION: must specify URL"),
                };
                let _ = url
                    .host_str()
                    .ok_or_else(|| sql_err!("invalid CONNECTION: URL must specify domain name"))?;
                if url.path() != "/" {
                    sql_bail!("invalid CONNECTION: URL must have an empty path");
                }
                let cert = self.ssl_certificate;
                let key = self.ssl_key.map(|secret| secret.into());
                let tls_identity = match (cert, key) {
                    (None, None) => None,
                    (Some(cert), Some(key)) => Some(TlsIdentity { cert, key }),
                    _ => sql_bail!(
                        "invalid CONNECTION: reading from SSL-auth Confluent Schema Registry requires both SSL KEY and SSL CERTIFICATE"
                    ),
                };
                let http_auth = self.user.map(|username| CsrConnectionHttpAuth {
                    username,
                    password: self.password.map(|secret| secret.into()),
                });

                // TODO we should move to self.port being unsupported if aws_privatelink is some, see <https://github.com/MaterializeInc/database-issues/issues/7359#issuecomment-1925443977>
                if let Some(privatelink) = self.aws_privatelink.as_ref() {
                    if privatelink.port.is_some() {
                        sql_bail!(
                            "invalid CONNECTION: CONFLUENT SCHEMA REGISTRY does not support PORT for AWS PRIVATELINK"
                        )
                    }
                }
                let tunnel = build_tunnel_definition(
                    scx,
                    self.ssh_tunnel,
                    self.aws_privatelink,
                    None, /* Rule-based PrivateLink is not supported for CSR. */
                )?;

                ConnectionDetails::Csr(CsrConnection {
                    url,
                    tls_root_cert: self.ssl_certificate_authority,
                    tls_identity,
                    http_auth,
                    tunnel,
                })
            }
            CreateConnectionType::GlueSchemaRegistry => {
                let aws_connection = get_aws_connection_reference(scx, &self)?
                    .ok_or_else(|| sql_err!("AWS CONNECTION option is required"))?;
                let registry_name = self
                    .registry
                    .ok_or_else(|| sql_err!("REGISTRY option is required"))?;
                if registry_name.is_empty() {
                    sql_bail!("invalid CONNECTION: REGISTRY must not be empty");
                }

                ConnectionDetails::GlueSchemaRegistry(GlueSchemaRegistryConnection {
                    aws_connection,
                    registry_name,
                })
            }
            CreateConnectionType::Postgres => {
                let aws_connection = get_aws_connection_reference(scx, &self)?;
                if aws_connection.is_some() && self.password.is_some() {
                    sql_bail!(
                        "invalid CONNECTION: AWS IAM authentication is not supported with password"
                    );
                }

                let cert = self.ssl_certificate;
                let key = self.ssl_key.map(|secret| secret.into());
                let tls_identity = match (cert, key) {
                    (None, None) => None,
                    (Some(cert), Some(key)) => Some(TlsIdentity { cert, key }),
                    _ => sql_bail!(
                        "invalid CONNECTION: both SSL KEY and SSL CERTIFICATE are required"
                    ),
                };
                let tls_mode = match self.ssl_mode.as_ref().map(|m| m.as_str()) {
                    None | Some("disable") => {
                        // The IAM authentication token is sent as the
                        // password, so it must not travel in cleartext.
                        if aws_connection.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: AWS IAM authentication requires SSL to be enabled"
                            )
                        }
                        tokio_postgres::config::SslMode::Disable
                    }
                    // "prefer" intentionally omitted because it has dubious security
                    // properties.
                    Some("require") | Some("required") => tokio_postgres::config::SslMode::Require,
                    Some("verify_ca") | Some("verify-ca") => {
                        tokio_postgres::config::SslMode::VerifyCa
                    }
                    Some("verify_full") | Some("verify-full") => {
                        tokio_postgres::config::SslMode::VerifyFull
                    }
                    Some(m) => sql_bail!("invalid CONNECTION: unknown SSL MODE {}", m.quoted()),
                };

                // TODO we should move to self.port being unsupported if aws_privatelink is some, see <https://github.com/MaterializeInc/database-issues/issues/7359#issuecomment-1925443977>
                if let Some(privatelink) = self.aws_privatelink.as_ref() {
                    if privatelink.port.is_some() {
                        sql_bail!(
                            "invalid CONNECTION: POSTGRES does not support PORT for AWS PRIVATELINK"
                        )
                    }
                }
                let tunnel = build_tunnel_definition(
                    scx,
                    self.ssh_tunnel,
                    self.aws_privatelink,
                    None, /* Rule-based PrivateLink is not supported for Postgres. */
                )?;

                ConnectionDetails::Postgres(PostgresConnection {
                    database: self
                        .database
                        .ok_or_else(|| sql_err!("DATABASE option is required"))?,
                    password: self.password.map(|password| password.into()),
                    host: self
                        .host
                        .ok_or_else(|| sql_err!("HOST option is required"))?,
                    port: self.port.unwrap_or(5432_u16),
                    tunnel,
                    tls_mode,
                    tls_root_cert: self.ssl_certificate_authority,
                    tls_identity,
                    user: self
                        .user
                        .ok_or_else(|| sql_err!("USER option is required"))?,
                    aws_connection,
                })
            }
            CreateConnectionType::Ssh => {
                let key_algorithm = match self.key_algorithm {
                    Some(algorithm) => algorithm
                        .parse::<SshKeyAlgorithm>()
                        .map_err(|e| sql_err!("invalid CONNECTION: {e}"))?,
                    None => SSH_KEY_ALGORITHM_PREFERENCE
                        .into_iter()
                        .find(|a| {
                            ssh_key_algorithm_flag(*a)
                                .map_or(true, |f| scx.is_feature_flag_enabled(f))
                        })
                        .unwrap_or(SshKeyAlgorithm::Ed25519),
                };
                // A stored definition carries its public keys, so replanning it
                // generates no keys. Checking the flag only for new keys keeps
                // ALTER CONNECTION working after an algorithm's flag is turned off.
                let generates_keys = self.public_key1.is_none() || self.public_key2.is_none();
                if generates_keys {
                    if let Some(flag) = ssh_key_algorithm_flag(key_algorithm) {
                        scx.require_feature_flag(flag)?;
                    }
                }
                let ensure_key = |public_key| match public_key {
                    Some(public_key) => Ok::<_, anyhow::Error>(SshKey::PublicOnly(public_key)),
                    None => {
                        let key = SshKeyPair::new(key_algorithm).context("creating SSH key")?;
                        Ok(SshKey::Both(key))
                    }
                };
                ConnectionDetails::Ssh {
                    connection: SshConnection {
                        host: self
                            .host
                            .ok_or_else(|| sql_err!("HOST option is required"))?,
                        port: self.port.unwrap_or(22_u16),
                        user: match self
                            .user
                            .ok_or_else(|| sql_err!("USER option is required"))?
                        {
                            StringOrSecret::String(user) => user,
                            StringOrSecret::Secret(_) => {
                                sql_bail!(
                                    "SSH connections do not support supplying USER value as SECRET"
                                )
                            }
                        },
                    },
                    key_1: ensure_key(self.public_key1)?,
                    key_2: ensure_key(self.public_key2)?,
                }
            }
            CreateConnectionType::MySql => {
                let aws_connection = get_aws_connection_reference(scx, &self)?;
                if aws_connection.is_some() && self.password.is_some() {
                    sql_bail!(
                        "invalid CONNECTION: AWS IAM authentication is not supported with password"
                    );
                }

                let cert = self.ssl_certificate;
                let key = self.ssl_key.map(|secret| secret.into());
                let tls_identity = match (cert, key) {
                    (None, None) => None,
                    (Some(cert), Some(key)) => Some(TlsIdentity { cert, key }),
                    _ => sql_bail!(
                        "invalid CONNECTION: both SSL KEY and SSL CERTIFICATE are required"
                    ),
                };
                // Accepts the same SSL Mode values as the MySQL Client
                // https://dev.mysql.com/doc/refman/8.0/en/connection-options.html#option_general_ssl-mode
                let tls_mode = match self
                    .ssl_mode
                    .map(|f| f.to_uppercase())
                    .as_ref()
                    .map(|m| m.as_str())
                {
                    None | Some("DISABLED") => {
                        if aws_connection.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: AWS IAM authentication requires SSL to be enabled"
                            )
                        }
                        MySqlSslMode::Disabled
                    }
                    // "preferred" intentionally omitted because it has dubious security
                    // properties.
                    Some("REQUIRED") | Some("REQUIRE") => MySqlSslMode::Required,
                    Some("VERIFY_CA") | Some("VERIFY-CA") => MySqlSslMode::VerifyCa,
                    Some("VERIFY_IDENTITY") | Some("VERIFY-IDENTITY") => {
                        MySqlSslMode::VerifyIdentity
                    }
                    Some(m) => sql_bail!("invalid CONNECTION: unknown SSL MODE {}", m.quoted()),
                };

                // TODO we should move to self.port being unsupported if aws_privatelink is some, see <https://github.com/MaterializeInc/database-issues/issues/7359#issuecomment-1925443977>
                if let Some(privatelink) = self.aws_privatelink.as_ref() {
                    if privatelink.port.is_some() {
                        sql_bail!(
                            "invalid CONNECTION: MYSQL does not support PORT for AWS PRIVATELINK"
                        )
                    }
                }
                let tunnel = build_tunnel_definition(
                    scx,
                    self.ssh_tunnel,
                    self.aws_privatelink,
                    None, /* Rule-based PrivateLink is not supported for MySQL. */
                )?;

                ConnectionDetails::MySql(MySqlConnection {
                    password: self.password.map(|password| password.into()),
                    host: self
                        .host
                        .ok_or_else(|| sql_err!("HOST option is required"))?,
                    port: self.port.unwrap_or(3306_u16),
                    tunnel,
                    tls_mode,
                    tls_root_cert: self.ssl_certificate_authority,
                    tls_identity,
                    user: self
                        .user
                        .ok_or_else(|| sql_err!("USER option is required"))?,
                    aws_connection,
                })
            }
            CreateConnectionType::SqlServer => {
                let aws_connection = get_aws_connection_reference(scx, &self)?;
                if aws_connection.is_some() && self.password.is_some() {
                    sql_bail!(
                        "invalid CONNECTION: AWS IAM authentication is not supported with password"
                    );
                }

                let (encryption, certificate_validation_policy) = match self
                    .ssl_mode
                    .map(|mode| mode.to_uppercase())
                    .as_ref()
                    .map(|mode| mode.as_str())
                {
                    None | Some("DISABLED") => (
                        mz_sql_server_util::config::EncryptionLevel::None,
                        mz_sql_server_util::config::CertificateValidationPolicy::TrustAll,
                    ),
                    Some("REQUIRED") => (
                        mz_sql_server_util::config::EncryptionLevel::Required,
                        mz_sql_server_util::config::CertificateValidationPolicy::TrustAll,
                    ),
                    Some("VERIFY") => (
                        mz_sql_server_util::config::EncryptionLevel::Required,
                        mz_sql_server_util::config::CertificateValidationPolicy::VerifySystem,
                    ),
                    Some("VERIFY_CA") => {
                        if self.ssl_certificate_authority.is_none() {
                            sql_bail!(
                                "invalid CONNECTION: SSL MODE 'verify_ca' requires SSL CERTIFICATE AUTHORITY"
                            );
                        }
                        (
                            mz_sql_server_util::config::EncryptionLevel::Required,
                            mz_sql_server_util::config::CertificateValidationPolicy::VerifyCA,
                        )
                    }
                    Some(mode) => {
                        sql_bail!("invalid CONNECTION: unknown SSL MODE {}", mode.quoted())
                    }
                };

                if let Some(privatelink) = self.aws_privatelink.as_ref() {
                    if privatelink.port.is_some() {
                        sql_bail!(
                            "invalid CONNECTION: SQL SERVER does not support PORT for AWS PRIVATELINK"
                        )
                    }
                }

                // 1433 is the default port for SQL Server instances running over TCP.
                //
                // See: <https://learn.microsoft.com/en-us/sql/database-engine/configure-windows/configure-a-server-to-listen-on-a-specific-tcp-port?view=sql-server-ver16>
                let port = self.port.unwrap_or(1433_u16);
                let tunnel = build_tunnel_definition(
                    scx,
                    self.ssh_tunnel,
                    self.aws_privatelink,
                    None, /* Rule-based PrivateLink is not supported for SQL Server. */
                )?;

                ConnectionDetails::SqlServer(SqlServerConnectionDetails {
                    host: self
                        .host
                        .ok_or_else(|| sql_err!("HOST option is required"))?,
                    port,
                    database: self
                        .database
                        .ok_or_else(|| sql_err!("DATABASE option is required"))?,
                    user: self
                        .user
                        .ok_or_else(|| sql_err!("USER option is required"))?,
                    password: self
                        .password
                        .ok_or_else(|| sql_err!("PASSWORD option is required"))
                        .map(|pass| pass.into())?,
                    tunnel,
                    encryption,
                    certificate_validation_policy,
                    tls_root_cert: self.ssl_certificate_authority,
                })
            }
            CreateConnectionType::IcebergCatalog => {
                let catalog_type = self.catalog_type.clone().ok_or_else(|| {
                    sql_err!("invalid CONNECTION: ICEBERG connections must specify CATALOG TYPE")
                })?;

                let uri: reqwest::Url = match &self.url {
                    Some(url) => url
                        .parse()
                        .map_err(|e| sql_err!("parsing Iceberg catalog url: {e}"))?,
                    None => sql_bail!("invalid CONNECTION: must specify URL"),
                };

                let warehouse = self.warehouse.clone();
                let credential = self.credential.clone();
                let aws_connection = get_aws_connection_reference(scx, &self)?;
                let gcp_connection = get_gcp_connection_reference(scx, &self)?;

                let catalog = match catalog_type {
                    IcebergCatalogType::S3TablesRest => {
                        if gcp_connection.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections do not support GCP CONNECTION"
                            );
                        }
                        if self.oauth2_server_url.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections do not support OAUTH2 SERVER URL"
                            );
                        }
                        if self.access_delegation.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections do not support ACCESS DELEGATION"
                            );
                        }
                        if self.storage_provider.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections do not support STORAGE PROVIDER"
                            );
                        }
                        let Some(warehouse) = warehouse else {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections must specify WAREHOUSE"
                            );
                        };
                        let Some(aws_connection) = aws_connection else {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG s3tablesrest connections require an AWS connection"
                            );
                        };

                        IcebergCatalogImpl::S3TablesRest(S3TablesRestIcebergCatalog {
                            aws_connection,
                            warehouse,
                        })
                    }
                    IcebergCatalogType::Rest => {
                        if aws_connection.is_some() {
                            sql_bail!(
                                "invalid CONNECTION: ICEBERG rest connections do not support AWS CONNECTION.\n\nTry s3tablesrest instead."
                            );
                        }
                        let auth = match (credential, gcp_connection) {
                            (Some(_), Some(_)) => sql_bail!(
                                "invalid CONNECTION: ICEBERG rest connections may set CREDENTIAL or GCP CONNECTION, not both"
                            ),
                            (Some(credential), None) => IcebergCatalogAuth::OAuth {
                                credential,
                                scope: self.scope.clone(),
                                server_url: self.oauth2_server_url.clone(),
                            },
                            (None, Some(gcp_connection)) => {
                                if self.oauth2_server_url.is_some() {
                                    sql_bail!(
                                        "invalid CONNECTION: OAUTH2 SERVER URL applies to CREDENTIAL auth, not GCP CONNECTION"
                                    );
                                }
                                // A GCP connection authenticates to GCS, so the
                                // store is already determined. Reject a
                                // contradicting value rather than silently
                                // overriding it.
                                if let Some(provider) = self.storage_provider
                                    && provider != IcebergStorageProvider::Gcs
                                {
                                    sql_bail!(
                                        "invalid CONNECTION: ICEBERG GCP CONNECTION implies STORAGE PROVIDER 'gcs', not '{}'",
                                        provider.as_str()
                                    );
                                }
                                /// All BigLake Iceberg REST Catalogs use the same catalog URI.
                                const BIGLAKE_CATALOG_URI: &str =
                                    "https://biglake.googleapis.com/iceberg/v1/restcatalog";
                                if uri.to_string() != BIGLAKE_CATALOG_URI {
                                    sql_bail!(
                                        "GCP connection can only be used with '{}'",
                                        BIGLAKE_CATALOG_URI
                                    );
                                }
                                IcebergCatalogAuth::Gcp(gcp_connection)
                            }
                            (None, None) => sql_bail!(
                                "invalid CONNECTION: ICEBERG rest connections require a CREDENTIAL or GCP CONNECTION"
                            ),
                        };

                        // A GCP connection only authenticates to GCS, so it
                        // fixes the store regardless of what was written.
                        let storage_provider = if matches!(auth, IcebergCatalogAuth::Gcp(_)) {
                            IcebergStorageProvider::Gcs
                        } else {
                            self.storage_provider.unwrap_or_default()
                        };

                        IcebergCatalogImpl::Rest(RestIcebergCatalog {
                            auth,
                            warehouse,
                            access_delegation: self.access_delegation,
                            storage_provider,
                        })
                    }
                };

                ConnectionDetails::IcebergCatalog(IcebergCatalogConnection { catalog, uri })
            }
        };

        Ok(connection)
    }

    pub fn get_brokers_and_rules(
        &self,
        scx: &StatementContext,
    ) -> Result<
        (
            Vec<mz_storage_types::connections::KafkaBroker<ReferencedConnection>>,
            Vec<KafkaMatchingBrokerRule<Aug>>,
        ),
        PlanError,
    > {
        // Collect all static broker sources and matching rules.
        let mut all_brokers: Vec<KafkaBroker<Aug>> = vec![];
        let mut matching_rules: Vec<KafkaMatchingBrokerRule<Aug>> = vec![];

        // Check exclusions and extract brokers
        match (&self.broker, &self.brokers, &self.aws_privatelink) {
            // BROKER
            (Some(broker), None, None) => all_brokers.extend(broker.iter().cloned()),
            // BROKERS
            (None, Some(broker_list), None) => {
                all_brokers.extend(broker_list.static_entries.iter().cloned());
                matching_rules.extend(broker_list.matching_rules.iter().cloned());
            }
            // AWS PRIVATELINK
            (None, None, Some(_privatelink)) => {
                // Noting to do here
            }
            // noting - invalid
            (None, None, None) => {
                sql_bail!("invalid CONNECTION: must set one of BROKER, BROKERS, or AWS PRIVATELINK")
            }
            // exclusive keywords provided
            _ => sql_bail!(
                "invalid CONNECTION: can only set one of BROKER, BROKERS, or AWS PRIVATELINK"
            ),
        };

        // MATCHING rules require at least one static broker for bootstrapping.
        if !matching_rules.is_empty() && all_brokers.is_empty() {
            sql_bail!(
                "invalid CONNECTION: BROKERS must contain at least one static broker address"
            );
        }

        // NOTE: we allow broker configurations to be mixed and matched. If/when we support
        // a top-level `SSH TUNNEL` configuration, we will need additional assertions.
        let mut out = vec![];
        for broker in &all_brokers {
            if broker.address.contains(',') {
                sql_bail!(
                    "invalid CONNECTION: cannot specify multiple Kafka broker addresses in one string.\n\nInstead, specify BROKERS using multiple strings, e.g. BROKERS ('kafka:9092', 'kafka:9093')"
                );
            }

            let tunnel = match &broker.tunnel {
                KafkaBrokerTunnel::Direct => Tunnel::Direct,
                KafkaBrokerTunnel::AwsPrivatelink(aws_privatelink) => {
                    Tunnel::AwsPrivatelink(plan_privatelink(scx, aws_privatelink)?)
                }
                KafkaBrokerTunnel::SshTunnel(ssh) => {
                    let id = match &ssh {
                        ResolvedItemName::Item { id, .. } => id,
                        _ => sql_bail!(
                            "internal error: Kafka SSH tunnel connection was not resolved"
                        ),
                    };
                    let ssh_tunnel = scx.catalog.get_item(id);
                    match ssh_tunnel.connection()? {
                        Connection::Ssh(_connection) => Tunnel::Ssh(SshTunnel {
                            connection_id: *id,
                            connection: *id,
                        }),
                        _ => {
                            sql_bail!("{} is not an SSH connection", ssh_tunnel.name().item)
                        }
                    }
                }
            };

            out.push(mz_storage_types::connections::KafkaBroker {
                address: broker.address.clone(),
                tunnel,
            });
        }

        Ok((out, matching_rules))
    }
}

fn get_aws_connection_reference(
    scx: &StatementContext,
    conn_options: &ConnectionOptionExtracted,
) -> Result<Option<AwsConnectionReference<ReferencedConnection>>, PlanError> {
    let Some(aws_connection_id) = conn_options.aws_connection else {
        return Ok(None);
    };

    let id = CatalogItemId::from(aws_connection_id);
    let item = scx.catalog.get_item(&id);
    Ok(match item.connection()? {
        Connection::Aws(_) => Some(AwsConnectionReference {
            connection_id: id,
            connection: id,
        }),
        _ => sql_bail!("{} is not an AWS connection", item.name().item),
    })
}
fn get_gcp_connection_reference(
    scx: &StatementContext,
    conn_options: &ConnectionOptionExtracted,
) -> Result<Option<GcpConnectionReference<ReferencedConnection>>, PlanError> {
    let Some(gcp_connection_id) = conn_options.gcp_connection else {
        return Ok(None);
    };

    let id = CatalogItemId::from(gcp_connection_id);
    let item = scx.catalog.get_item(&id);
    Ok(match item.connection()? {
        Connection::Gcp(_) => Some(GcpConnectionReference {
            connection_id: id,
            connection: id,
        }),
        _ => sql_bail!("{} is not a GCP connection", item.name().item),
    })
}

fn plan_kafka_security(
    scx: &StatementContext,
    v: &ConnectionOptionExtracted,
) -> Result<
    (
        Option<KafkaTlsConfig>,
        Option<KafkaSaslConfig<ReferencedConnection>>,
    ),
    PlanError,
> {
    const SASL_CONFIGS: [ConnectionOptionName; 4] = [
        ConnectionOptionName::AwsConnection,
        ConnectionOptionName::SaslMechanisms,
        ConnectionOptionName::SaslUsername,
        ConnectionOptionName::SaslPassword,
    ];

    const ALL_CONFIGS: [ConnectionOptionName; 7] = concat_arrays!(
        [
            ConnectionOptionName::SslKey,
            ConnectionOptionName::SslCertificate,
            ConnectionOptionName::SslCertificateAuthority,
        ],
        SASL_CONFIGS
    );

    enum SecurityProtocol {
        Plaintext,
        Ssl,
        SaslPlaintext,
        SaslSsl,
    }

    let security_protocol = v.security_protocol.as_ref().map(|v| v.to_uppercase());
    let security_protocol = match security_protocol.as_deref() {
        Some("PLAINTEXT") => SecurityProtocol::Plaintext,
        Some("SSL") => SecurityProtocol::Ssl,
        Some("SASL_PLAINTEXT") => SecurityProtocol::SaslPlaintext,
        Some("SASL_SSL") => SecurityProtocol::SaslSsl,
        Some(p) => sql_bail!("unknown security protocol: {}", p),
        // To be secure by default, if no security protocol is explicitly
        // specified, we always choose one of the SSL-enabled protocols, using
        // the presence of any SASL options to guide us between them. Users must
        // explicitly choose a plaintext mechanism if that's what they want.
        None if SASL_CONFIGS.iter().any(|c| v.seen.contains(c)) => SecurityProtocol::SaslSsl,
        None => SecurityProtocol::Ssl,
    };

    let mut outstanding = ALL_CONFIGS
        .into_iter()
        .filter(|c| v.seen.contains(c))
        .collect::<BTreeSet<ConnectionOptionName>>();

    let tls = match security_protocol {
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl => {
            outstanding.remove(&ConnectionOptionName::SslCertificate);
            let identity = match &v.ssl_certificate {
                None => None,
                Some(cert) => {
                    outstanding.remove(&ConnectionOptionName::SslKey);
                    let Some(key) = &v.ssl_key else {
                        sql_bail!("SSL KEY must be specified with SSL CERTIFICATE");
                    };
                    Some(TlsIdentity {
                        cert: cert.clone(),
                        key: (*key).into(),
                    })
                }
            };
            outstanding.remove(&ConnectionOptionName::SslCertificateAuthority);
            Some(KafkaTlsConfig {
                identity,
                root_cert: v.ssl_certificate_authority.clone(),
            })
        }
        _ => None,
    };

    let sasl = match security_protocol {
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl => {
            outstanding.remove(&ConnectionOptionName::AwsConnection);
            match get_aws_connection_reference(scx, v)? {
                Some(aws) => Some(KafkaSaslConfig {
                    mechanism: "OAUTHBEARER".into(),
                    username: "".into(),
                    password: None,
                    aws: Some(aws),
                }),
                None => {
                    outstanding.remove(&ConnectionOptionName::SaslMechanisms);
                    outstanding.remove(&ConnectionOptionName::SaslUsername);
                    outstanding.remove(&ConnectionOptionName::SaslPassword);
                    // TODO(benesch): support a less confusing `SASL MECHANISM`
                    // alias, as only a single mechanism that can be specified.
                    let Some(mechanism) = &v.sasl_mechanisms else {
                        sql_bail!("SASL MECHANISMS must be specified");
                    };
                    let Some(username) = &v.sasl_username else {
                        sql_bail!("SASL USERNAME must be specified");
                    };
                    let Some(password) = &v.sasl_password else {
                        sql_bail!("SASL PASSWORD must be specified");
                    };
                    Some(KafkaSaslConfig {
                        // librdkafka requires SASL mechanisms to be upper case (PLAIN,
                        // SCRAM-SHA-256). For usability, we automatically uppercase the
                        // mechanism that user provides. This avoids a frustrating
                        // interaction with identifier case folding. Consider `SASL
                        // MECHANISMS = PLAIN`. Identifier case folding results in a
                        // SASL mechanism of `plain` (note the lowercase), which
                        // Materialize previously rejected with an error of "SASL
                        // mechanism must be uppercase." This was deeply frustarting for
                        // users who were not familiar with identifier case folding
                        // rules. See database-issues#6693.
                        mechanism: mechanism.to_uppercase(),
                        username: username.clone(),
                        password: Some((*password).into()),
                        aws: None,
                    })
                }
            }
        }
        _ => None,
    };

    if let Some(outstanding) = outstanding.first() {
        sql_bail!("option {outstanding} not supported with this configuration");
    }

    Ok((tls, sasl))
}
pub fn plan_default_privatelink(
    scx: &StatementContext,
    pl: &mz_sql_parser::ast::ConnectionDefaultAwsPrivatelink<Aug>,
) -> Result<AwsPrivatelink, PlanError> {
    let id = pl.connection.item_id().clone();
    let entry = scx.catalog.get_item(&id);
    match entry.connection()? {
        Connection::AwsPrivatelink(_) => Ok(AwsPrivatelink {
            connection_id: id,
            // By default we do not specify an availability zone for the tunnel.
            availability_zone: None,
            // We always use the port as specified by the top-level connection.
            port: pl.port,
        }),
        _ => sql_bail!("{} is not an AWS PRIVATELINK connection", entry.name().item),
    }
}

pub fn plan_privatelink(
    scx: &StatementContext,
    pl: &mz_sql_parser::ast::KafkaBrokerAwsPrivatelink<Aug>,
) -> Result<AwsPrivatelink, PlanError> {
    let KafkaBrokerAwsPrivatelinkOptionExtracted {
        availability_zone,
        port,
        seen: _,
    } = KafkaBrokerAwsPrivatelinkOptionExtracted::try_from(pl.options.clone())?;

    let id = match &pl.connection {
        ResolvedItemName::Item { id, .. } => id,
        _ => sql_bail!("internal error: Kafka PrivateLink connection was not resolved"),
    };
    let entry = scx.catalog.get_item(id);
    match entry.connection()? {
        Connection::AwsPrivatelink(connection) => {
            if let Some(az) = &availability_zone {
                if !connection.availability_zones.contains(az) {
                    sql_bail!(
                        "AWS PrivateLink availability zone {} does not match any of the \
                                      availability zones on the AWS PrivateLink connection {}",
                        az.quoted(),
                        scx.catalog
                            .resolve_full_name(entry.name())
                            .to_string()
                            .quoted()
                    )
                }
            }
            Ok(AwsPrivatelink {
                connection_id: *id,
                availability_zone,
                port,
            })
        }
        _ => {
            sql_bail!("{} is not an AWS PRIVATELINK connection", entry.name().item)
        }
    }
}

pub(crate) fn build_tunnel_definition(
    scx: &StatementContext,
    ssh_tunnel: Option<with_options::Object>,
    aws_privatelink: Option<ConnectionDefaultAwsPrivatelink<Aug>>,
    matching_rules: Option<Vec<KafkaMatchingBrokerRule<Aug>>>,
) -> Result<Tunnel<ReferencedConnection>, PlanError> {
    Ok(match (ssh_tunnel, aws_privatelink, matching_rules) {
        (None, None, None) => Tunnel::Direct,
        (Some(ssh_tunnel), None, None) => {
            let id = CatalogItemId::from(ssh_tunnel);
            let ssh_tunnel = scx.catalog.get_item(&id);
            match ssh_tunnel.connection()? {
                Connection::Ssh(_connection) => Tunnel::Ssh(SshTunnel {
                    connection_id: id,
                    connection: id,
                }),
                _ => sql_bail!("{} is not an SSH connection", ssh_tunnel.name().item),
            }
        }
        (None, Some(aws_privatelink), None) => {
            Tunnel::AwsPrivatelink(plan_default_privatelink(scx, &aws_privatelink)?)
        }
        (None, None, Some(rules)) => {
            if rules.is_empty() {
                sql_bail!("BROKERS MATCHING rules list cannot be empty");
            }

            let rules = rules
                .iter()
                .map(|rule| {
                    Ok(AwsPrivatelinkRule {
                        pattern: rule.pattern.clone(),
                        to: plan_privatelink(scx, &rule.tunnel)?,
                    })
                })
                .collect::<Result<Vec<_>, PlanError>>()?;
            Tunnel::AwsPrivatelinks(mz_storage_types::connections::AwsPrivatelinks { rules })
        }
        _ => {
            sql_bail!("cannot specify both SSH TUNNEL and AWS PRIVATELINK");
        }
    })
}
