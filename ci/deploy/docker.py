# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import os
import subprocess
from collections.abc import Iterable
from pathlib import Path

import boto3

from materialize import ci_util, git, mzbuild, spawn
from materialize.mz_version import MzVersion
from materialize.rustc_flags import Sanitizer
from materialize.version_list import get_all_mz_versions
from materialize.xcompile import Arch

# Release images are signed only when this is set, with each KMS key below,
# using credentials from exchanging the job's Buildkite OIDC token for this role.
SIGNING_ROLE_ARN_ENV = "MZ_IMAGE_SIGNING_ROLE_ARN"
SIGNING_KEYS = [
    f"awskms:///arn:aws:kms:us-east-1:834237029485:alias/{alias}"
    for alias in ("release-image-signing", "release-image-signing-p384")
]


def _signing_env(role_arn: str) -> dict[str, str]:
    token = subprocess.check_output(
        ["buildkite-agent", "oidc", "request-token", "--audience", "sts.amazonaws.com"],
        text=True,
    ).strip()
    creds = boto3.client("sts", region_name="us-east-1").assume_role_with_web_identity(
        RoleArn=role_arn,
        RoleSessionName=f"buildkite-{os.environ['BUILDKITE_JOB_ID']}"[:64],
        WebIdentityToken=token,
        DurationSeconds=3600,
    )["Credentials"]
    return {
        **os.environ,
        "AWS_ACCESS_KEY_ID": creds["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": creds["SecretAccessKey"],
        "AWS_SESSION_TOKEN": creds["SessionToken"],
        "AWS_REGION": "us-east-1",
    }


def sign_images(
    tag: str, dependency_sets: Iterable[Iterable[mzbuild.ResolvedImage]]
) -> None:
    role_arn = os.environ.get(SIGNING_ROLE_ARN_ENV)
    if not role_arn:
        print(f"--- {SIGNING_ROLE_ARN_ENV} not set, not signing images")
        return
    print(f"--- Signing images with Docker tag {tag}")
    env = _signing_env(role_arn)
    names = []
    for images in zip(*dependency_sets):
        name = images[0].image.docker_name(tag)
        names.append(name)
        if os.getenv("GITHUB_GHCR_TOKEN"):
            names.append(f"{mzbuild.GHCR_PREFIX}{name}")
    for name in names:
        # Sign the digest, not the tag, so a tag moved later cannot inherit the
        # signature. `--recursive` also signs each per-arch manifest, which is
        # what a verifier sees when a pod pins a platform digest.
        digest = spawn.capture(
            [
                "docker",
                "buildx",
                "imagetools",
                "inspect",
                name,
                "--format",
                "{{.Manifest.Digest}}",
            ]
        ).strip()
        repo = name.rsplit(":", 1)[0]
        for key in SIGNING_KEYS:
            spawn.run_with_retries(
                lambda: spawn.runv(
                    [
                        "cosign",
                        "sign",
                        "--yes",
                        "--recursive",
                        "--key",
                        key,
                        f"{repo}@{digest}",
                    ],
                    env=env,
                )
            )


def main() -> None:
    repos = [
        mzbuild.Repository(
            Path("."),
            Arch.X86_64,
            coverage=False,
            sanitizer=Sanitizer.none,
            image_registry="materialize",
        ),
        mzbuild.Repository(
            Path("."),
            Arch.AARCH64,
            coverage=False,
            sanitizer=Sanitizer.none,
            image_registry="materialize",
        ),
    ]
    buildkite_tag = os.environ["BUILDKITE_TAG"]

    def include_image(image: mzbuild.Image) -> bool:
        # Images must always be publishable to be tagged. Only mainline images
        # get tagged for releases, but even non-mainline images get `unstable`
        # tags.
        return image.publish and (not buildkite_tag or image.mainline)

    print("--- Tagging Docker images")
    deps = [
        repo.resolve_dependencies(image for image in repo if include_image(image))
        for repo in repos
    ]

    if buildkite_tag:
        # On tag builds, always tag the images as such.
        mzbuild.publish_multiarch_images(buildkite_tag, deps)
        # `latest`, if pushed below, points at the same digests.
        sign_images(buildkite_tag, deps)

        # Also tag the images as `latest` if this is the latest version.
        version = MzVersion.parse_mz(buildkite_tag)
        latest_version = max(t for t in get_all_mz_versions() if t.prerelease is None)
        if version == latest_version:
            mzbuild.publish_multiarch_images("latest", deps)
    else:
        mz_version = ci_util.get_mz_version()
        mzbuild.publish_multiarch_images("unstable", deps)
        # Ideally we'd use SemVer metadata (e.g., `v1.0.0+metadata`), but `+`
        # is not a valid character in Docker tags, so we use `--` instead.
        mzbuild.publish_multiarch_images(
            f'v{mz_version}--main.g{git.rev_parse("HEAD")}', deps
        )

        # Sync image descriptions to Docker Hub. The image descriptions are the
        # same across architectures, so we arbitrarily choose the first
        # repository.
        for image in repos[0]:
            image.sync_description()


if __name__ == "__main__":
    main()
