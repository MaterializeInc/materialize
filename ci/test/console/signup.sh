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
#   E2E_TEST_STAGING_ORB_API_KEY           — Orb API key (staging)

set -euo pipefail

. misc/shlib/shlib.bash

# e2e-tests/util.ts needs this, but the sign-up test makes its own password.
export E2E_TEST_PASSWORD=unused
export E2E_FRONTEGG_CLIENT_ID="$E2E_TEST_STAGING_FRONTEGG_CLIENT_ID"
export E2E_FRONTEGG_SECRET_KEY="$E2E_TEST_STAGING_FRONTEGG_SECRET_KEY"
export E2E_ORB_API_KEY="$E2E_TEST_STAGING_ORB_API_KEY"
export CONSOLE_ADDR=https://staging.console.materialize.com
# Page snapshots of failed tests are uploaded, and can contain the password.
export PLAYWRIGHT_NO_COPY_PROMPT=1

cd console

export COREPACK_ENABLE_DOWNLOAD_PROMPT=0
corepack enable

ci_collapsed_heading "Installing dependencies"
retry yarn install --immutable --network-timeout 30000
retry yarn playwright install --with-deps chromium

ci_uncollapsed_heading "Running the sign-up test (staging)"
yarn test:e2e:signup | ../ci/test/console/embed-test-results.sh | tee run.log
