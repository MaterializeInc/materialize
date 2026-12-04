#!/bin/sh

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# Fail if a lockfile pins a package that OSV lists as malicious (MAL-*).
# Ordinary vulnerabilities are left to cargo-deny and Renovate.

set -eu

# renovate: datasource=docker depName=ghcr.io/google/osv-scanner
image=ghcr.io/google/osv-scanner:v2.7.1@sha256:a70ffffc2bfd33482953e5d6b64c6fcdb30239717a07b0f0d3ab2859ce3e4cde

out=$(mktemp)
trap 'rm -f "$out"' EXIT

# The scan runs before any Buildkite step exists, so it posts its own GitHub
# status. The pipeline slug in the context keeps a triggered Nightly on the
# same commit from overwriting the test pipeline's result. Never fails the
# build. The token goes in on stdin to keep it out of argv.
post_status() {
    token=${GITHUB_CI_ISSUE_REFERENCE_CHECKER_TOKEN:-${GITHUB_TOKEN:-}}
    if [ -z "$token" ] || [ -z "${BUILDKITE_COMMIT:-}" ] || [ -z "${BUILDKITE_REPO:-}" ]; then
        return 0
    fi
    repo=$(printf '%s\n' "$BUILDKITE_REPO" | sed -e 's#^.*github\.com[:/]##' -e 's#\.git$##')
    body=$(jq -n --arg state "$1" --arg description "$2" \
        --arg context "osv/malicious-deps (${BUILDKITE_PIPELINE_SLUG:-unknown})" \
        --arg target_url "${BUILDKITE_BUILD_URL:-}" \
        '{$state, $description, $context, $target_url}')
    printf 'header = "Authorization: Bearer %s"\n' "$token" \
    | curl -sf -o /dev/null --max-time 15 -K - \
        -H 'Accept: application/vnd.github+json' -d "$body" \
        "https://api.github.com/repos/$repo/statuses/$BUILDKITE_COMMIT" \
    || echo "failed to post the malicious-deps GitHub status" >&2
}

# Runs on the agent host before ci-builder exists. Lockfiles go in on stdin,
# so the scanner can't touch the checkout. osv-scanner exits 1 for any
# vulnerability.
#
# NOTE: Resolving the transitive dependencies of requirements files against
# PyPI took 45 of the scan's 50 s, so it is disabled. Each requirements.txt is
# compiled from a requirements.in and pins every transitive dependency itself.
# An uncompiled one gets only its listed pins checked. pom.xml files are still
# resolved, against Maven Central directly, since deps.dev added up to 13 s.
status=0
git ls-files -z -- ci/osv-scanner.toml '*Cargo.lock' '*package-lock.json' '*yarn.lock' \
    '*requirements*.txt' '*uv.lock' '*pom.xml' '*Gemfile.lock' \
| tar --null -cf - -T - \
| docker run --rm -i --user 65534 --cap-drop ALL \
    --security-opt no-new-privileges --pids-limit 256 --entrypoint sh "$image" \
    -c 'mkdir /tmp/src && tar -xf - -C /tmp/src && exec /osv-scanner scan source -r --x-disable-plugins=transitivedependency/requirements --data-source=native --config=/tmp/src/ci/osv-scanner.toml --format json /tmp/src' \
    > "$out" || status=$?
if [ "$status" -gt 1 ]; then
    # Fail open only when osv.dev itself is down, with exit 75 so callers can
    # warn. Any other scanner error, such as a crash on a crafted lockfile,
    # still fails the build.
    code=$(curl -s -o /dev/null -w '%{http_code}' --max-time 15 \
        -d '{}' https://api.osv.dev/v1/query || true)
    case $code in
    000 | 5??)
        msg="osv.dev is unavailable (HTTP $code), so the malicious-dependency check was skipped"
        echo "$msg" >&2
        if command -v buildkite-agent > /dev/null; then
            buildkite-agent annotate --style warning --context malicious-deps "$msg" || true
        fi
        # GitHub statuses have no warning state. "error" shows red, but blocks
        # a merge only if this context is made a required check.
        post_status error "Skipped: osv.dev unavailable, lockfiles not checked"
        exit 75
        ;;
    esac
    echo "osv-scanner failed with exit $status" >&2
    post_status failure "osv-scanner failed with exit $status"
    exit "$status"
fi

if ! jq -e '[.results[]?.packages[]? | .package as $p | .vulnerabilities[]?
        | select([.id, (.aliases // [])[]] | any(startswith("MAL-")))
        | "\(.id): \($p.ecosystem) \($p.name) \($p.version)"]
       | (.[] | "malicious package: \(.)\n" | stderr), length == 0' "$out" > /dev/null; then
    post_status failure "Malicious package in a lockfile, see the build log"
    exit 1
fi
post_status success "No OSV malicious-package advisories in lockfiles"
