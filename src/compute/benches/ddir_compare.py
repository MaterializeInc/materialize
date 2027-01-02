#!/usr/bin/env python3
# Copyright Materialize, Inc. and contributors. All rights reserved.
# Use of this software is governed by the Business Source License included in
# the LICENSE file. On the Change Date that license changes to Apache 2.0.
"""Run the actual renderer benchmark in fresh, serial test processes."""

import argparse
import itertools
import json
import os
import subprocess


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("test_binary")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--epochs", type=int, default=1_000)
    parser.add_argument("--repetitions", type=int, default=4)
    args = parser.parse_args()
    for join, width, updates in itertools.product((0, 1), (2, 16), (0, 1, 10, 100)):
        for rep in range(args.repetitions):
            backends = ("legacy", "ddir") if rep % 2 == 0 else ("ddir", "legacy")
            for backend in backends:
                env = os.environ | {
                    "DDIR_BENCH_JOIN": str(join),
                    "DDIR_BENCH_WIDTH": str(width),
                    "DDIR_BENCH_ROWS": str(args.rows),
                    "DDIR_BENCH_EPOCHS": str(args.epochs),
                    "DDIR_BENCH_UPDATES": str(updates),
                    "DDIR_BENCH_BACKEND": backend,
                }
                result = subprocess.run(
                    [
                        args.test_binary,
                        "renderer_benchmark",
                        "--ignored",
                        "--nocapture",
                        "--test-threads=1",
                    ],
                    env=env,
                    text=True,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    check=False,
                )
                if result.returncode != 0:
                    raise RuntimeError(result.stdout)
                lines = [
                    line.split("DDIR_BENCH ", 1)[1]
                    for line in result.stdout.splitlines()
                    if "DDIR_BENCH " in line
                ]
                if len(lines) != 1:
                    raise RuntimeError(
                        f"Expected one benchmark record: {result.stdout}"
                    )
                raw = dict(field.split("=", 1) for field in lines[0].split())
                assert raw.pop("backend") == backend
                assert raw.pop("join") == ("true" if join else "false")
                row = {
                    key: float(val) if "." in val else int(val)
                    for key, val in raw.items()
                }
                assert (row["rows"], row["width"], row["epochs"], row["updates"]) == (
                    args.rows,
                    width,
                    args.epochs,
                    updates,
                )
                print(
                    json.dumps(
                        {
                            "backend": backend,
                            "join": bool(join),
                            "repetition": rep + 1,
                            **row,
                        }
                    ),
                    flush=True,
                )


if __name__ == "__main__":
    main()
