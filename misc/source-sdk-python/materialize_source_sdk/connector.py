# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""The classes a connector implements.

They mirror `SourceConnector` and `SourceReader` in the `mz-source-sdk`
crate, whose documentation owns the semantics. Methods report failures by
raising `ConnectorError`. Any other exception becomes a transient error.
"""

import abc
from collections.abc import Sequence

from materialize_source_sdk.types import (
    Config,
    ConnectorInfo,
    OpenRequest,
    SnapshotTable,
    TableDesc,
)
from materialize_source_sdk.writers import ChangeWriter, SnapshotWriter


class Reader(abc.ABC):
    """Reads a fixed set of tables."""

    @abc.abstractmethod
    async def upstream_frontier(self) -> int:
        """Returns a frontier that `stream` will eventually report progress
        to. It may go backwards between calls."""

    @abc.abstractmethod
    async def snapshot(
        self, tables: Sequence[SnapshotTable], out: SnapshotWriter
    ) -> None:
        """Writes a snapshot of each table in `tables` to `out`."""

    @abc.abstractmethod
    async def stream(self, from_frontier: int, out: ChangeWriter) -> None:
        """Writes every change with offset `>= from_frontier`, and progress
        statements, until cancelled. Returning states that the upstream will
        never produce another change, which closes the source."""

    async def committed(self, frontier: int) -> None:
        """Informs the reader that Materialize has durably committed every
        change below `frontier`. Calls may be skipped, so correctness must not
        depend on them."""

    async def close(self) -> None:
        """Releases the reader's resources. Called once after its last
        call."""


class Connector(abc.ABC):
    """A source connector, served to Materialize by `serve`.

    The server keeps no state between calls, so every reader call opens a new
    reader. Keep `open` cheap, and keep reader state that must survive calls
    in the upstream.
    """

    @abc.abstractmethod
    def info(self) -> ConnectorInfo:
        """Describes the connector. It must not change while serving."""

    @abc.abstractmethod
    async def check_connection(self, connection: Config) -> None:
        """Checks that the upstream is reachable and the credentials work."""

    @abc.abstractmethod
    async def discover(self, connection: Config, source: Config) -> list[TableDesc]:
        """Lists the upstream tables that a source with these options can
        ingest. Reject upstream configuration the reader cannot handle here,
        with a hint on how to fix it."""

    @abc.abstractmethod
    async def upstream_frontier(self, connection: Config, source: Config) -> int:
        """Returns the upstream's current frontier, as
        `Reader.upstream_frontier` does."""

    @abc.abstractmethod
    async def open(self, request: OpenRequest) -> Reader:
        """Opens a reader for `request.tables`."""
