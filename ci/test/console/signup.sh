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
# signup.sh — Sign up on staging as a new user, and delete the user again.
#
# Required environment variables:
#   E2E_TEST_STAGING_FRONTEGG_CLIENT_ID    — Frontegg API client ID (staging)
#   E2E_TEST_STAGING_FRONTEGG_SECRET_KEY   — Frontegg API secret key (staging)

set -euo pipefail

. misc/shlib/shlib.bash

# A new password, because a failed run uploads traces that contain it.
E2E_TEST_PASSWORD="Aa1-$(openssl rand -hex 16)"
export E2E_TEST_PASSWORD
export E2E_FRONTEGG_CLIENT_ID="$E2E_TEST_STAGING_FRONTEGG_CLIENT_ID"
export E2E_FRONTEGG_SECRET_KEY="$E2E_TEST_STAGING_FRONTEGG_SECRET_KEY"
export CONSOLE_ADDR=https://staging.console.materialize.com

cd console

export COREPACK_ENABLE_DOWNLOAD_PROMPT=0
corepack enable

ci_collapsed_heading "Installing dependencies"
retry yarn install --immutable --network-timeout 30000
retry yarn playwright install --with-deps chromium

ci_uncollapsed_heading "Running the sign-up test (staging)"
yarn test:e2e:signup | ../ci/test/console/embed-test-results.sh | tee run.log
