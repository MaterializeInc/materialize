# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Dynamic completions for the shell completion scripts that shtab generates."""

import argparse
from typing import Any

# The `nargs` for a positional that takes the remaining words, when only shell
# completion sees it. shtab's zsh script completes only the first word of a "*"
# or "+" positional, but every word of a REMAINDER one.
REST_NARGS = argparse.REMAINDER


def completer(name: str, description: str, candidates: str) -> dict[str, Any]:
    """Returns a shtab `.complete` value that offers each line `candidates` prints.

    `candidates` is shell code for both bash and zsh. It runs in a subshell on
    every completion, with the completed command's words as positional
    parameters and `$top` set to the root of the checkout the command runs from.
    `name` must be unique across all completion scripts a shell loads.
    """
    top = 'top=$(git -C "$(dirname "$(command -v "$1")")" rev-parse --show-toplevel)'
    run = f"{{ {top}; {candidates}; }} 2>/dev/null"
    return {
        "bash": name,
        "zsh": name,
        "preamble": {
            # `compgen -W` would expand the candidates, running any `$(...)`
            # in a fetched branch name.
            "bash": f"""
{name}() {{
  local cur=$1 candidate
  set -- "${{COMP_WORDS[@]}}"
  while IFS= read -r candidate; do
    [[ $candidate == "$cur"* ]] && printf '%q\\n' "$candidate"
  done < <({run})
}}
""",
            # `$words` holds only the subcommand's words by now, so take the
            # command's words from the line, after its last separator.
            "zsh": f"""
{name}() {{
  local -a expl candidates w=(${{(z)LBUFFER}})
  set -- ${{(Q)w[${{w[(I)[;&|]|[;&|][;&|]]}}+1,-1]}}
  candidates=(${{(f)"$({run})"}})
  _wanted {description} expl {description} compadd -a candidates
}}
""",
        },
    }
