# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Errors that cross the connector boundary."""

import enum


class ErrorKind(enum.Enum):
    TRANSIENT = enum.auto()
    """Retrying may succeed. Materialize reopens the reader and resumes."""

    DEFINITE = enum.auto()
    """A fact about the upstream that retrying cannot change. Materialize
    records it permanently, so it must be deterministic."""

    INTERNAL = enum.auto()
    """A bug in the connector. Materialize stalls the source and keeps
    retrying, so a fixed release resumes it with its data intact."""


class ConnectorError(Exception):
    """An error a connector reports to Materialize.

    A definite error applies to the whole source, unless `table` names the one
    table it applies to.
    """

    def __init__(
        self,
        kind: ErrorKind,
        message: str,
        *,
        table: int | None = None,
        detail: str | None = None,
        hint: str | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        self.message = message
        self.table = table
        self.detail = detail
        self.hint = hint

    @classmethod
    def transient(
        cls, message: str, *, detail: str | None = None, hint: str | None = None
    ) -> "ConnectorError":
        return cls(ErrorKind.TRANSIENT, message, detail=detail, hint=hint)

    @classmethod
    def definite(
        cls, message: str, *, detail: str | None = None, hint: str | None = None
    ) -> "ConnectorError":
        return cls(ErrorKind.DEFINITE, message, detail=detail, hint=hint)

    @classmethod
    def internal(
        cls, message: str, *, detail: str | None = None, hint: str | None = None
    ) -> "ConnectorError":
        return cls(ErrorKind.INTERNAL, message, detail=detail, hint=hint)

    def for_table(self, table: int) -> "ConnectorError":
        """Scopes the error to one table of the reader."""
        self.table = table
        return self


class ContractViolation(Exception):
    """A writer call that breaks the contract, caught by the SDK before it
    reaches Materialize.

    Materialize checks every event itself. The SDK catches the obvious
    violations early so that they fail where the connector made them. A
    connector must not catch it: the call ends with an internal error, and
    Materialize retries the reader until a fixed connector is deployed.
    """
