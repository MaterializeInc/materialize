# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Prints the options that workflow $2 of the mzcompose.py file $1 adds.

Shell completion runs this on a keypress, so it reads the source instead of
importing it: importing a composition took up to 1.8 s, and some workflows run
commands before they parse their arguments. It finds the `add_argument` calls
in the workflow and in the functions of the same file that it calls.

The completion script embeds this file, because running the copy in the
checkout being completed would execute that checkout's code on Tab.
"""

import ast
import sys


def main() -> None:
    path, workflow = sys.argv[1:]
    with open(path) as f:
        functions = {
            node.name: node
            for node in ast.parse(f.read()).body
            if isinstance(node, ast.FunctionDef)
        }
    todo = [f"workflow_{workflow.replace('-', '_')}"]
    seen: set[str] = set()
    while todo:
        name = todo.pop()
        if name in seen or name not in functions:
            continue
        seen.add(name)
        for node in ast.walk(functions[name]):
            if not isinstance(node, ast.Call):
                continue
            if isinstance(node.func, ast.Name):
                todo.append(node.func.id)
            elif (
                isinstance(node.func, ast.Attribute)
                and node.func.attr == "add_argument"
            ):
                negatable = any(
                    k.arg == "action"
                    and ast.unparse(k.value).endswith("BooleanOptionalAction")
                    for k in node.keywords
                )
                for arg in node.args:
                    option = arg.value if isinstance(arg, ast.Constant) else None
                    if isinstance(option, str) and option.startswith("-"):
                        print(option)
                        if negatable and option.startswith("--"):
                            print(f"--no-{option[2:]}")


if __name__ == "__main__":
    main()
