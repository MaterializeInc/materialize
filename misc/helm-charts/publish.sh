#!/bin/bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

set -euo pipefail

. misc/shlib/shlib.bash

# No auto retry for this script!
fail_without_job_retry() {
  local code=$?
  if [[ $code -eq 128 ]]; then
    exit 1
  fi
}
trap fail_without_job_retry EXIT

CHARTS_DIR=misc/helm-charts
GITHUB_PAGES_BRANCH=gh-pages
RELEASE_DIR=.cr-release-packages

export GIT_AUTHOR_NAME=Materialize Bot
export GIT_AUTHOR_EMAIL=infra+bot@materialize.com
export GIT_COMMITTER_NAME=$GIT_AUTHOR_NAME
export GIT_COMMITTER_EMAIL=$GIT_AUTHOR_EMAIL
export GIT_PAGER=cat

: "${BUILDKITE_TAG:=}"

if [[ -z "$BUILDKITE_TAG" ]]; then
  echo "\$BUILDKITE_TAG not set, checking for version to publish"
  BUILDKITE_TAG=$(bin/helm-chart-version-to-publish)
  if [[ -z "$BUILDKITE_TAG" ]]; then
    echo "No version to publish, done"
    exit
  fi
  echo "Running for version $BUILDKITE_TAG"
  retry git fetch origin "$BUILDKITE_TAG"
  git checkout "$BUILDKITE_TAG"
fi

: "${CI_DRY_RUN:=0}"
: "${CI_NO_TERRAFORM_BUMP:=0}"
: "${CI_NO_DOCS_BUMP:=0}"

cat > ~/.netrc <<EOF
machine github.com
login materializebot
password $GITHUB_TOKEN
EOF
chmod 600 ~/.netrc

run_if_not_dry() {
  if ! is_truthy "$CI_DRY_RUN"; then
    "$@"
  else
    echo "[DRY RUN] $*"
  fi
}

open_self_managed_pr() {
  local branch=$1 title=$2 pr pr_number response
  pr=$(jq -n --arg title "$title" --arg branch "$branch" \
    '{title: $title, head: $branch, base: "main"}' \
    | curl -fsS \
      -H "Authorization: token $GITHUB_TOKEN" \
      -H "Accept: application/vnd.github+json" \
      https://api.github.com/repos/MaterializeInc/materialize-terraform-self-managed/pulls \
      -d @-)
  pr_number=$(echo "$pr" | jq .number)
  echo "Opened https://github.com/MaterializeInc/materialize-terraform-self-managed/pull/$pr_number"
  curl -fsS -o /dev/null \
    -H "Authorization: token $GITHUB_TOKEN" \
    -H "Accept: application/vnd.github+json" \
    "https://api.github.com/repos/MaterializeInc/materialize-terraform-self-managed/issues/$pr_number/labels" \
    -d '{"labels": ["dependencies", "regenerate-docs"]}'
  response=$(echo "$pr" | jq \
    '{query: "mutation($pr: ID!) { enablePullRequestAutoMerge(input: {pullRequestId: $pr}) { clientMutationId } }", variables: {pr: .node_id}}' \
    | curl -sS \
      -H "Authorization: token $GITHUB_TOKEN" \
      https://api.github.com/graphql \
      -d @-)
  if echo "$response" | jq -e .errors > /dev/null; then
    echo "Could not enable auto-merge, merge the PR manually: $response"
  fi
}

publish_docs_pr() {
  local branch=$1 title=$2 pr_url remote_branch
  local pulls_url=https://api.github.com/repos/MaterializeInc/materialize/pulls
  local auth=(-H "Authorization: token $GITHUB_TOKEN" -H "Accept: application/vnd.github+json")

  pr_url=$(curl -fsS "${auth[@]}" --get "$pulls_url" \
    --data-urlencode "head=MaterializeInc:$branch" --data-urlencode "base=main" \
    --data-urlencode "state=open" | jq -r '.[0].html_url // empty')
  if [[ -n "$pr_url" ]]; then
    echo "Already open: $pr_url"
    return
  fi

  remote_branch=$(git ls-remote origin "refs/heads/$branch")
  if [[ -z "$remote_branch" ]]; then
    git push origin "HEAD:refs/heads/$branch"
  fi

  pr_url=$(jq -n --arg title "$title" --arg branch "$branch" \
    '{title: $title, head: $branch, base: "main"}' \
    | curl -fsS "${auth[@]}" "$pulls_url" -d @- | jq -er .html_url)
  echo "Opened $pr_url"
}

echo "--- Publishing Helm Chart $BUILDKITE_TAG"
rm -rf gh-pages
# No --depth=1 because we need history for the `created` dates
retry git clone --branch "$GITHUB_PAGES_BRANCH" https://github.com/MaterializeInc/materialize.git gh-pages

mkdir -p $RELEASE_DIR
CHANGES_MADE=0
CHART=operator
CHART_PATH="$CHARTS_DIR/$CHART"
VERSION=$(yq eval '.version' "$CHART_PATH"/Chart.yaml)
echo "Processing chart: $CHART version: $VERSION"
# Check if version already exists
if [ -f "gh-pages/$CHART-$VERSION.tgz" ]; then
  echo "Chart $CHART version $VERSION already exists, skipping"
  exit 0
fi
# Lint chart
if ! helm lint "$CHART_PATH"; then
  echo "Linting failed for $CHART"
  exit 1
fi
# Package chart
helm package "$CHART_PATH" --destination $RELEASE_DIR
CHANGES_MADE=1
# Only proceed if we have new packages
if [ $CHANGES_MADE -eq 1 ]; then
  # Copy new charts to gh-pages
  cp $RELEASE_DIR/*.tgz gh-pages/
  touch gh-pages/.nojekyll
  # Update the repository index
  cd gh-pages
  git add .
  git config user.email "noreply@materialize.com"
  git config user.name "Buildkite"
  git commit -m "helm-charts: Publish $BUILDKITE_TAG"
  REPO_URL="https://materializeinc.github.io/materialize"
  helm repo index . --url "$REPO_URL"
  # Fix up `created` timestamps
  for i in *.tgz; do
    # shellcheck disable=SC2016
    i="$i" created="$(git log --diff-filter=A --format=%aI -1 -- "$i")" yq eval -i '
        .entries |= with_entries(
        .value |= map(
          . as $item
          | (
              $item
              | select(.urls[]? | contains(strenv(i)))
              | .created = strenv(created)
            )
            // $item
        )
      )
    ' index.yaml
  done
  git add index.yaml
  git commit --amend --no-edit
  git --no-pager diff HEAD~
  run_if_not_dry git push origin $GITHUB_PAGES_BRANCH
  cd ..
else
  echo "No new chart versions to publish"
  exit 0
fi

echo "--- Verifying that Helm Chart has been published"
i=0
if ! is_truthy "$CI_DRY_RUN"; then
  HELM_CHART_PUBLISHED=false
  while (( i < 60 )); do
    YAML=$(curl -s "https://materializeinc.github.io/materialize/index.yaml")

    MATCH_FOUND=$(echo "$YAML" | yq ".entries[\"materialize-operator\"][]
      | select(.version == \"$BUILDKITE_TAG\" and .appVersion == \"$BUILDKITE_TAG\")
      | .version")

    if [[ -n "$MATCH_FOUND" ]]; then
      echo "Helm Chart $BUILDKITE_TAG has successfully been published"
      HELM_CHART_PUBLISHED=true
      break
    fi

    sleep 10
    ((i += 1))
  done

  if [ "$HELM_CHART_PUBLISHED" = false ]; then
    echo "Failing because Helm Chart was not successfully published"
    exit 1
  fi

  HIGHEST_HELM_CHART_VERSION=$(echo "$YAML" | yq '.entries["materialize-operator"][].version' | grep -v beta | grep -v -- '-rc\.' | sort -V | tail -n 1)

  if [ "$HIGHEST_HELM_CHART_VERSION" != "$BUILDKITE_TAG" ]; then
    echo "--- Higher helm-chart version $HIGHEST_HELM_CHART_VERSION > $BUILDKITE_TAG has already been released, not bumping terraform or documentation versions"
    CI_NO_TERRAFORM_BUMP=1
    CI_NO_DOCS_BUMP=1
  fi
else
  echo "[DRY RUN] Nothing to verify"
fi

if is_truthy "$CI_NO_TERRAFORM_BUMP"; then
  echo "--- Not bumping terraform versions"
else
  echo "--- Bumping terraform repository"
  rm -rf materialize-terraform-self-managed
  retry git clone https://github.com/MaterializeInc/materialize-terraform-self-managed.git
  cd materialize-terraform-self-managed
  BRANCH="bump-helm-chart-$BUILDKITE_TAG"
  git checkout -b "$BRANCH"
  # Found by marker, not by path, so that a newly marked file is not missed.
  mapfile -t BUMPED_FILES < <(git grep -l "# META: \(helm-chart\|mz\) version")
  sed -i "s/\".*\"\(.*\) # META: \(helm-chart\|mz\) version/\"$BUILDKITE_TAG\"\\1 # META: \\2 version/" "${BUMPED_FILES[@]}"
  # Deliberately no terraform-docs run here: the module READMEs are generated
  # by the "regenerate-docs" label on the PR below, using the terraform-docs
  # version that repository pins in its own CI. Generating them with the
  # builder image's version instead silently reverts formatting whenever the
  # two pins drift apart.
  git config user.email "noreply@materialize.com"
  git config user.name "Buildkite"
  git add "${BUMPED_FILES[@]}"
  git commit -m "Bump to helm-chart $BUILDKITE_TAG"
  git --no-pager diff HEAD~
  run_if_not_dry git push --force origin "$BRANCH"
  run_if_not_dry open_self_managed_pr "$BRANCH" "Bump to helm-chart $BUILDKITE_TAG"
  cd ..
fi

if is_truthy "$CI_NO_DOCS_BUMP"; then
  echo "--- Not bumping versions in Self-Managed Materialize documentation"
elif [[ "$BUILDKITE_TAG" != *"-rc."* ]]; then
  echo "--- Bumping versions in Self-Managed Materialize documentation"
  ORCHESTRATORD_VERSION=$(yq -r '.operator.image.tag' misc/helm-charts/operator/values.yaml)
  retry git fetch origin main
  git checkout origin/main
  git config user.email "noreply@materialize.com"
  git config user.name "Buildkite"
  VERSIONS_YAML_PATH=doc/user/data/self_managed/latest_versions.yml
  yq -i ".operator_helm_chart_version = \"$BUILDKITE_TAG\"" $VERSIONS_YAML_PATH
  yq -i ".environmentd_version = \"$BUILDKITE_TAG\"" $VERSIONS_YAML_PATH
  yq -i ".orchestratord_version = \"$ORCHESTRATORD_VERSION\"" $VERSIONS_YAML_PATH

  git add $VERSIONS_YAML_PATH
  if git diff --cached --quiet -- "$VERSIONS_YAML_PATH"; then
    echo "Self-Managed Materialize documentation is already up to date"
  else
    DOCS_TITLE="docs: Bump self-managed to $BUILDKITE_TAG"
    git commit -m "$DOCS_TITLE"
    git --no-pager diff HEAD~
    run_if_not_dry publish_docs_pr "helm-chart-docs/$BUILDKITE_TAG" "$DOCS_TITLE"
  fi
fi
