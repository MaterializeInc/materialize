# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Write a Materialize source connector in Python.

Subclass `Connector` and `Reader`, then call `serve`. Materialize reaches the
server through its `grpc` connector and checks everything the connector sends
against the same contract as its built-in connectors, which the
`mz-source-sdk` crate documents.

The server runs on asyncio. A connector that blocks the event loop also
blocks heartbeats, and Materialize then fails the call as stalled, so run
blocking upstream clients with `asyncio.to_thread`.
"""

from materialize_source_sdk.connector import Connector, Reader, StreamEnd
from materialize_source_sdk.errors import ConnectorError, ContractViolation, ErrorKind
from materialize_source_sdk.server import serve, serve_async
from materialize_source_sdk.types import (
    BOOL,
    BYTES,
    DATE,
    FLOAT32,
    FLOAT64,
    INT16,
    INT32,
    INT64,
    INTERVAL,
    JSONB,
    TEXT,
    TIME,
    TIMESTAMP,
    TIMESTAMP_TZ,
    UUID,
    Change,
    ChangeKind,
    ChangeShape,
    Column,
    Config,
    ConfigValue,
    ConnectorInfo,
    DataType,
    Date,
    Details,
    Differential,
    Discovery,
    ExcludedColumn,
    GcpConnection,
    Interval,
    OpenRequest,
    OptionSpec,
    OptionType,
    ReaderTable,
    Row,
    Secret,
    SnapshotMode,
    SnapshotTable,
    TableDesc,
    TableRef,
    Time,
    Timestamp,
    UnavailableTable,
    Upsert,
    array,
    numeric,
    unsupported,
)
from materialize_source_sdk.writers import ChangeWriter, SnapshotWriter

__all__ = [
    "BOOL",
    "BYTES",
    "DATE",
    "FLOAT32",
    "FLOAT64",
    "INT16",
    "INT32",
    "INT64",
    "INTERVAL",
    "JSONB",
    "TEXT",
    "TIME",
    "TIMESTAMP",
    "TIMESTAMP_TZ",
    "UUID",
    "Change",
    "ChangeKind",
    "ChangeShape",
    "ChangeWriter",
    "Column",
    "Config",
    "ConfigValue",
    "Connector",
    "ConnectorError",
    "ConnectorInfo",
    "ContractViolation",
    "DataType",
    "Date",
    "Details",
    "Differential",
    "Discovery",
    "ErrorKind",
    "ExcludedColumn",
    "GcpConnection",
    "Interval",
    "OpenRequest",
    "OptionSpec",
    "OptionType",
    "Reader",
    "ReaderTable",
    "Row",
    "Secret",
    "SnapshotMode",
    "SnapshotTable",
    "SnapshotWriter",
    "StreamEnd",
    "TableDesc",
    "TableRef",
    "Time",
    "Timestamp",
    "UnavailableTable",
    "Upsert",
    "array",
    "numeric",
    "serve",
    "serve_async",
    "unsupported",
]
