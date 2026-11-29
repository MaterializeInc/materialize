# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Read-only capability probe, not a benchmark or permission grant."""

import json
import subprocess
import sys
from pathlib import Path

context, namespace, collector_namespace = sys.argv[1:]
results = []
for label, command in [
    ("context", ["kubectl", "config", "get-contexts", context, "-o", "name"]),
    *[
        (
            f"{role}/{verb}/{resource}",
            [
                "kubectl",
                "--context",
                context,
                "--request-timeout=15s",
                "-n",
                ns,
                "auth",
                "can-i",
                verb,
                resource,
            ],
        )
        for role, ns in [("runtime", namespace), ("collector", collector_namespace)]
        for verb, resource in [
            ("get", "pods"),
            ("list", "pods"),
            ("create", "pods/portforward"),
        ]
    ],
]:
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=20)
        expected = context if label == "context" else "yes"
        results.append(
            {
                "check": label,
                "allowed": result.returncode == 0 and result.stdout.strip() == expected,
                "exit_code": result.returncode,
            }
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        results.append(
            {"check": label, "allowed": False, "error": type(error).__name__}
        )
output = json.dumps({"checks": results}, indent=2)
Path("ddl-trace-access.json").write_text(output + "\n")
print(output)
sys.exit(0 if all(result["allowed"] for result in results) else 1)
