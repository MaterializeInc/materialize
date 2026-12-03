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
raising `ConnectorError`. Any other exception is a bug in the connector and
becomes an internal error, except `OSError`, which is transient because
network clients raise it.
"""

import abc
import enum
from collections.abc import Sequence

from materialize_source_sdk.types import (
    Config,
    ConnectorInfo,
    Discovery,
    OpenRequest,
    SnapshotTable,
)
from materialize_source_sdk.writers import ChangeWriter, SnapshotWriter


class StreamEnd(enum.Enum):
    """Why `Reader.stream` returned."""

    UPSTREAM_CLOSED = enum.auto()
    """The upstream will never produce another change, which closes the
    source."""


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
    async def stream(self, from_frontier: int, out: ChangeWriter) -> StreamEnd:
        """Writes every change with offset `>= from_frontier`, and progress
        statements, until cancelled. A stream that is caught up waits for new
        changes. It returns only to report a `StreamEnd`, and returning `None`
        is an internal error."""

    async def revalidate(self) -> None:
        """Checks that the upstream can still serve the reader's tables, and
        raises a definite error scoped to a table that was dropped.
        Materialize calls it before every snapshot and stream, and then on a
        timer."""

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
    async def discover(self, connection: Config, source: Config) -> Discovery:
        """Lists the upstream tables that a source with these options can
        ingest, and explains the tables and columns it leaves out. Reject
        upstream configuration the reader cannot handle here, with a hint on
        how to fix it."""

    @abc.abstractmethod
    async def upstream_frontier(self, connection: Config, source: Config) -> int:
        """Returns the upstream's current frontier, as
        `Reader.upstream_frontier` does."""

    @abc.abstractmethod
    async def open(self, request: OpenRequest) -> Reader:
        """Opens a reader for `request.tables`."""
