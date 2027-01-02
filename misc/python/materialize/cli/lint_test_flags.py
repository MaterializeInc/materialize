# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# lint_test_flags.py - Check test coverage and mzcompose defaults for system parameters.

import argparse
import json
import random
import re
import sys
from collections.abc import Iterator
from contextlib import suppress
from decimal import Decimal, InvalidOperation
from pathlib import Path

from materialize import MZ_ROOT
from materialize.mz_version import MzVersion
from materialize.mzcompose import (
    UNINTERESTING_SYSTEM_PARAMETERS,
    Override,
    get_ci_system_parameters,
)
from materialize.parallel_workload.action import FlipFlagsAction

# Match both the bare `Config::new(` (imported via `use mz_dyncfg::Config`) and
# the qualified `mz_dyncfg::Config::new(`, without matching unrelated third-party
# Config types like `tokio_postgres::Config::new(`.
CONFIG_REGEX = re.compile(r'(?: |mz_dyncfg::)Config::new\(\s*"([^"]+)"', re.MULTILINE)


def normalize(type_name: str, value: str) -> str | int | Decimal:
    # Match the spellings accepted by Value in src/sql/src/session/vars/value.rs.
    type_name = type_name.removeprefix("optional ")
    if type_name == "boolean":
        return {"true": "on", "t": "on", "false": "off", "f": "off"}.get(value, value)
    if type_name == "duration":
        match = re.fullmatch(r"([0-9]+)\s*(us|ms|s|min|h|d)?", value.strip())
        if match:
            micros = {
                "us": 1,
                "ms": 1_000,
                "s": 1_000_000,
                "min": 60_000_000,
                "h": 3_600_000_000,
                "d": 86_400_000_000,
            }
            return int(match[1]) * micros[match[2] or "ms"]
    with suppress(ValueError, InvalidOperation):
        if type_name in ("integer", "unsigned integer"):
            return int(value)
        if type_name in ("numeric", "double-precision floating-point number"):
            return Decimal(value)
    return value


def check_defaults(
    defaults: dict[str, str | Override], parameters: dict[str, tuple[str, str]]
) -> Iterator[str]:
    for name, setting in defaults.items():
        if name not in parameters:
            if not isinstance(setting, Override) or setting.code_default is not None:
                yield f"{name} is set in mzcompose but missing from src/sql/system-parameters.json."
            continue
        kind, code_default = parameters[name]
        normalized = normalize(kind, code_default)
        if isinstance(setting, Override):
            if normalize(kind, setting.value) == normalized:
                yield f"Remove the stale Override for {name}. Both defaults are {code_default!r}."
            elif (
                setting.code_default is None
                or normalize(kind, setting.code_default) != normalized
            ):
                yield (
                    f"{name} defaults to {code_default!r} in code. "
                    f"The mzcompose override expects {setting.code_default!r}."
                )
        elif normalize(kind, setting) != normalized:
            yield (
                f"{name} defaults to {setting!r} in mzcompose and {code_default!r} in code. "
                "Align the defaults or mark the CI value with Override."
            )


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="lint-tests-flags",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description="Check test coverage and mzcompose defaults for system parameters",
    )
    parser.parse_args()

    configs = []

    for path in Path("src").rglob("*.rs"):
        if path in [
            Path("src/dyncfg/src/lib.rs"),
            Path("src/dyncfg-file/src/lib.rs"),
            # Has a local `Config` type unrelated to dyncfg.
            Path("src/orchestratord/src/gcp_node_upgrade.rs"),
            Path("src/orchestratord/src/gcp_host_maintenance.rs"),
        ]:
            continue  # contains tests
        with path.open(encoding="utf-8") as file:
            content = file.read()
            if matches := CONFIG_REGEX.findall(content):
                configs.extend(matches)

    action = FlipFlagsAction(random.Random(), None)
    parallel_workload_known_flags = set(action.flags_with_values).union(
        action.uninteresting_flags
    )
    defaults = get_ci_system_parameters(
        MzVersion.parse_cargo(),
        force_source_table_syntax=False,
        metadata_store="postgres-metadata",
    )
    mzcompose_known_flags = set(defaults).union(UNINTERESTING_SYSTEM_PARAMETERS)
    found = False

    for config in configs:
        if config not in parallel_workload_known_flags:
            print(
                f'Configuration flag "{config}" seems to have been introduced/changed. Make sure parallel-workload\'s FlipFlagsAction in misc/python/materialize/parallel_workload/action.py knows about some valid values for it'
            )
            found = True

    for config in configs:
        if config not in mzcompose_known_flags:
            print(
                f'Configuration flag "{config}" seems to have been introduced/changed. Make sure get_variable_system_parameters/get_minimal_system_parameters/UNINTERESTING_SYSTEM_PARAMETERS in misc/python/materialize/mzcompose/__init__.py knows about some valid values for it'
            )
            found = True

    catalog = json.loads((MZ_ROOT / "src/sql/system-parameters.json").read_text())
    parameters = {
        p["name"]: (p["typeName"], p["default"]) for p in catalog["parameters"]
    }
    for error in check_defaults(defaults, parameters):
        print(error)
        found = True

    return int(found)


if __name__ == "__main__":
    sys.exit(main())
