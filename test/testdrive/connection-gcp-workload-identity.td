# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Planning of GCP connections that use workload identity federation. Nothing
# here reaches Google.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_gcp_workload_identity = true

$ set provider=projects/123/locations/global/workloadIdentityPools/pool/providers/provider

> CREATE SECRET gcp_wif_key AS '{}'

! CREATE CONNECTION gcp_wif TO GCP (SERVICE ACCOUNT = 'reader@p.iam.gserviceaccount.com')
contains:one of SERVICE ACCOUNT KEY or WORKLOAD IDENTITY PROVIDER is required

! CREATE CONNECTION gcp_wif TO GCP (SERVICE ACCOUNT KEY = SECRET gcp_wif_key, WORKLOAD IDENTITY PROVIDER = '${provider}')
contains:cannot specify both SERVICE ACCOUNT KEY and WORKLOAD IDENTITY PROVIDER

! CREATE CONNECTION gcp_wif TO GCP (SERVICE ACCOUNT KEY = SECRET gcp_wif_key, SERVICE ACCOUNT = 'reader@p.iam.gserviceaccount.com')
contains:SERVICE ACCOUNT requires WORKLOAD IDENTITY PROVIDER

! CREATE CONNECTION gcp_wif TO GCP (WORKLOAD IDENTITY PROVIDER = 'pool')
contains:invalid WORKLOAD IDENTITY PROVIDER

# The audience takes the project number. A project ID fails the exchange.
! CREATE CONNECTION gcp_wif TO GCP (WORKLOAD IDENTITY PROVIDER = 'projects/my-project/locations/global/workloadIdentityPools/pool/providers/provider')
contains:invalid WORKLOAD IDENTITY PROVIDER

! CREATE CONNECTION gcp_wif TO GCP (WORKLOAD IDENTITY PROVIDER = '${provider}/../other')
contains:invalid WORKLOAD IDENTITY PROVIDER

! CREATE CONNECTION gcp_wif TO GCP (WORKLOAD IDENTITY PROVIDER = '${provider}', SERVICE ACCOUNT = 'reader')
contains:invalid SERVICE ACCOUNT

! CREATE CONNECTION gcp_wif TO GCP (WORKLOAD IDENTITY PROVIDER = '${provider}', SERVICE ACCOUNT = 'reader@p.iam.gserviceaccount.com/../x')
contains:invalid SERVICE ACCOUNT

> CREATE CONNECTION gcp_wif TO GCP (
    WORKLOAD IDENTITY PROVIDER = '//iam.googleapis.com/${provider}',
    SERVICE ACCOUNT = 'reader@p.iam.gserviceaccount.com'
  )

> SELECT name, type FROM mz_connections WHERE name = 'gcp_wif'
gcp_wif gcp

# An Iceberg catalog hands the key itself to the storage layer.
! CREATE CONNECTION gcp_wif_iceberg TO ICEBERG CATALOG (
    CATALOG TYPE = 'rest',
    URL = 'https://biglake.googleapis.com/iceberg/v1/restcatalog',
    GCP CONNECTION = gcp_wif,
    WAREHOUSE = 'gs://anything'
  )
contains:ICEBERG requires a GCP CONNECTION with a SERVICE ACCOUNT KEY

> ALTER CONNECTION gcp_wif DROP (SERVICE ACCOUNT) WITH (VALIDATE = false)

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_gcp_workload_identity = false

! CREATE CONNECTION gcp_wif_off TO GCP (WORKLOAD IDENTITY PROVIDER = '${provider}')
contains:is not available

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_gcp_workload_identity = true

> DROP CONNECTION gcp_wif
