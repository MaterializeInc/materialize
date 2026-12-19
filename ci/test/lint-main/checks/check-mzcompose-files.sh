#!/usr/bin/env bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# check-mzcompose-files.sh - Make sure mzcompose files run automatically in CI

set -euo pipefail

cd "$(dirname "$0")/../../../.."

. misc/shlib/shlib.bash

check_all_files_referenced_in_ci() {
    RETURN=0
    UNREFERENCED_COMPOSITIONS=(
        "misc/python/materialize/cli/mzcompose.py" # Only glue code, no workflows
        "misc/monitoring/mzcompose.py"             # Only run manually
        "test/canary-environment/mzcompose.py"     # Only run manually
        "test/console/mzcompose.py"                # Only run manually
        "test/kafka-sasl-reauth/mzcompose.py"      # Only run manually
        "test/mzcompose_examples/mzcompose.py"     # Example only
        "test/get-cloud-hostname/mzcompose.py"     # Utility, no test
    )
    # Discover compositions via Git rather than `find`. `find` walks every
    # directory on disk, so a nested checkout, such as a Git worktree or a
    # build directory, contributes its own copies of these files, and the
    # exclusions above do not suppress them because they are anchored at the
    # repository root. NOTE: `git_files` lists tracked files only, so a new
    # composition is checked once it is staged, unlike `mzbuild.Repository`,
    # which also sees untracked files via `git.expand_globs`.
    COMPOSITIONS=$(git_files '**/mzcompose.py' \
        | grep -vxF -f <(printf '%s\n' "${UNREFERENCED_COMPOSITIONS[@]}") \
        | sed -e 's|/mzcompose.py$||' -e 's|.*/||')
    while read -r composition; do
        # Anchor at end of line, otherwise a composition whose name prefixes
        # another (e.g. "cluster" vs "cluster-isolation") passes the check even
        # when none of its own steps exist.
        if ! grep -qE "composition: $composition$" ci/*/pipeline.template.yml; then
            echo "mzcompose composition \"$composition\" is unused in any CI pipeline file"
            RETURN=1
        fi
    done <<< "$COMPOSITIONS"
    return $RETURN
}

check_default_workflow_references_others() {
    RETURN=0
    MZCOMPOSE_TEST_FILES=()
    while IFS= read -r file; do
        MZCOMPOSE_TEST_FILES+=("$file")
    done < <(find ./test -name "mzcompose.py" \
        -not -wholename "./test/canary-environment/mzcompose.py" `# Only run manually` \
        -not -wholename "./test/ssh-connection/mzcompose.py" `# Handled differently` \
        -not -wholename "./test/scalability/mzcompose.py" `# Other workflows are for manual usage` \
        -not -wholename "./test/testdrive-old-kafka-src-syntax/mzcompose.py" `# Other workflow is run separately` \
        -not -wholename "./test/terraform/mzcompose.py" `# Handled differently` \
        -not -wholename "./test/cluster-spec-sheet/mzcompose.py" `# Handled differently` \
        -not -wholename "./test/orchestratord/mzcompose.py" `# Handled differently` \
        -not -wholename "./test/workload-replay/mzcompose.py" `# Handled differently` \
        -not -wholename "./test/race-condition/mzcompose.py" `# rotate-keys-race workflow is run separately` \
        -not -wholename "./test/parallel-workload/mzcompose.py" `# Catalog transaction contracts have a separate workflow` \
        -not -wholename "./test/aws-glue-schema-registry/mzcompose.py" `# 'aws' workflow runs against real AWS, opt-in via nightly only` \
        -not -wholename "./test/txn-wal-fencing/mzcompose.py" `# read-then-write workflow is run separately` \
    )

    for file in "${MZCOMPOSE_TEST_FILES[@]}"; do
      # `ci-cleanup` is run by the mzcompose plugin's hook, never by `default`.
      MATCHES_COUNT=$(grep "def workflow_" "$file" | grep -vc "def workflow_ci_cleanup" || true)

      if (( MATCHES_COUNT > 1 )); then
        # mzcompose file contains more than one workflow

        LOOP_DETECTED=$(grep "c.workflow(name" "$file" -c)

        if (( LOOP_DETECTED < 1 )); then
          echo "$file contains more than one workflow but does not seem to loop over the workflows"
          RETURN=1
        fi

      fi
    done

    if (( RETURN > 0 )); then
      echo "Use this pattern in the default workflow:"
      echo "for name in c.workflows:"
      echo "  if name == \"default\":"
      echo "    continue"
      echo ""
      echo "  with c.test_case(name):"
      echo "    c.workflow(name)"
    fi

    return $RETURN
}

# ensure that each mzcompose file is referenced
try check_all_files_referenced_in_ci

# ensure that each mzcompose file with more than one workflow loops over workflows in the default workflow
try check_default_workflow_references_others

# ensure that we can list the compositions without requiring environment variables to be set
try env -i PATH="$PATH" MZ_DEV_CI_BUILDER="${MZ_DEV_CI_BUILDER:-local}" bin/mzcompose list-compositions > /dev/null

try_status_report
