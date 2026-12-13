# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import pytest

from materialize import mzcompose
from materialize.cli.lint_test_flags import check_defaults
from materialize.mzcompose import Override, VariableSystemParameter


@pytest.mark.parametrize(
    "setting, parameter, error",
    [
        ("false", ("boolean", "off"), None),
        ("60s", ("duration", "1 min"), None),
        ("1000", ("duration", "1 s"), None),
        ("1.0", ("numeric", "1"), None),
        (Override("", code_default="10"), ("optional unsigned integer", "10"), None),
        (Override("1s", code_default="60s"), ("duration", "1 min"), None),
        (Override("verify", code_default=None), None, None),
        ("1", None, "missing"),
        ("on", ("string", "true"), "'on' in mzcompose and 'true' in code"),
        (Override("2", code_default="4"), ("unsigned integer", "8"), "expects '4'"),
        (Override("true", code_default="off"), ("boolean", "on"), "stale Override"),
    ],
)
def test_defaults(setting, parameter, error):
    catalog = {"param": parameter} if parameter else {}
    errors = list(check_defaults({"param": setting}, catalog))
    if error is None:
        assert not errors
    else:
        [message] = errors
        assert "param" in message and error in message


@pytest.mark.parametrize(
    "mode, expected", [("", "2"), ("minimal", "1"), ("random", "3")]
)
def test_override_values_in_mzcompose(monkeypatch, mode, expected):
    monkeypatch.setenv("CI_SYSTEM_PARAMETERS", mode)
    minimal = {"limit": Override("1", code_default="4")}
    variable = [
        VariableSystemParameter("limit", Override("2", code_default="4"), ["3"])
    ]
    monkeypatch.setattr(
        mzcompose, "get_minimal_system_parameters", lambda version: minimal
    )
    monkeypatch.setattr(
        mzcompose, "get_variable_system_parameters", lambda *args: variable
    )
    assert mzcompose.get_default_system_parameters() == {"limit": expected}
