# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Generates the protocol's modules into `materialize_source_sdk/_proto`.

The protocol is defined once, in
`src/source-grpc/proto/materialize/source/v1/source.proto`. Run this script
with a Python that has `grpcio-tools` before using the package, and again after
the protocol changes.
"""

import shutil
import sys
import tempfile
from importlib import resources
from pathlib import Path

from grpc_tools import protoc

HERE = Path(__file__).resolve().parent
PROTO = HERE.parents[1] / "src/source-grpc/proto/materialize/source/v1/source.proto"
PACKAGE = Path("materialize_source_sdk/_proto")


def main() -> int:
    out = HERE / PACKAGE
    out.mkdir(exist_ok=True)
    (out / "__init__.py").touch()
    well_known = resources.files("grpc_tools") / "_proto"
    with tempfile.TemporaryDirectory() as tmp:
        # Staging the file under the package path makes the generated modules
        # import each other as `materialize_source_sdk._proto`.
        staged = Path(tmp) / PACKAGE / "source.proto"
        staged.parent.mkdir(parents=True)
        shutil.copy(PROTO, staged)
        return protoc.main(
            [
                "grpc_tools.protoc",
                f"-I{tmp}",
                f"-I{well_known}",
                f"--python_out={HERE}",
                f"--pyi_out={HERE}",
                f"--grpc_python_out={HERE}",
                str(staged),
            ]
        )


if __name__ == "__main__":
    sys.exit(main())
