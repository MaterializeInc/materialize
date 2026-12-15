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
# check-zizmor.sh - Static analysis for GitHub Actions

set -euo pipefail

cd "$(dirname "$0")/../../../.."

. misc/shlib/shlib.bash

# renovate: datasource=github-releases depName=zizmorcore/zizmor
zizmor_version=1.33.1
if ! installed=$(zizmor --version 2>/dev/null) || [[ "$installed" != "zizmor $zizmor_version" ]]; then
  echo "lint: expected zizmor $zizmor_version, found ${installed:-nothing}"
  echo "hint: Install with \`cargo install --locked zizmor@$zizmor_version\`"
  exit 1
fi

try zizmor --offline --persona=pedantic --config zizmor.yml .github

try_status_report
