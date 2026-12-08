# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

import json
import os
import subprocess
import tempfile
from pathlib import Path

import boto3

from ci.deploy import malware_scan
from materialize import ci_util, git, mzbuild, spawn
from materialize.mz_version import MzVersion
from materialize.rustc_flags import Sanitizer
from materialize.version_list import get_all_mz_versions
from materialize.xcompile import Arch

# Images are signed only when the role ARN variable is set, with each KMS key
# alias in the role's account, using credentials from exchanging the job's
# Buildkite OIDC token for the role. i2 sets both variables in the agents'
# environment. Main-branch images use a key customers do not trust.
RELEASE_SIGNING = (
    "MZ_IMAGE_SIGNING_ROLE_ARN",
    ("release-image-signing", "release-image-signing-p384"),
)
DEV_SIGNING = ("MZ_IMAGE_SIGNING_DEV_ROLE_ARN", ("image-signing-dev",))
SIGNING_REGION = "us-east-1"
MALWARE_SCAN_PREDICATE_TYPE = "https://materialize.com/attestations/malware-scan/v1"


def _signing_env(role_arn: str) -> dict[str, str]:
    token = subprocess.check_output(
        ["buildkite-agent", "oidc", "request-token", "--audience", "sts.amazonaws.com"],
        text=True,
    ).strip()
    creds = boto3.client(
        "sts", region_name=SIGNING_REGION
    ).assume_role_with_web_identity(
        RoleArn=role_arn,
        RoleSessionName=f"buildkite-{os.environ['BUILDKITE_JOB_ID']}"[:64],
        WebIdentityToken=token,
        DurationSeconds=3600,
    )[
        "Credentials"
    ]
    return {
        **os.environ,
        "AWS_ACCESS_KEY_ID": creds["AccessKeyId"],
        "AWS_SECRET_ACCESS_KEY": creds["SecretAccessKey"],
        "AWS_SESSION_TOKEN": creds["SessionToken"],
        "AWS_REGION": SIGNING_REGION,
    }


def scanned_refs(deps: dict[str, mzbuild.DependencySet]) -> dict[str, str]:
    """Map each scanned image's spec to the digest reference the malware scan
    passed, as recorded by `ci.deploy.malware_scan`."""
    refs = {}
    for arch, arch_deps in deps.items():
        for name in malware_scan.IMAGES:
            spec = arch_deps[name].spec()
            ref = spawn.capture(
                [
                    "buildkite-agent",
                    "meta-data",
                    "get",
                    malware_scan.scan_meta_data_key(name, arch),
                ]
            ).strip()
            if ref.split("@", 1)[0] != spec.rsplit(":", 1)[0]:
                raise RuntimeError(f"scanned {ref}, expected a digest of {spec}")
            refs[spec] = ref
    return refs


def _sign(ref: str, keys: list[str], env: dict[str, str], *args: str) -> None:
    for key in keys:
        spawn.run_with_retries(
            lambda: spawn.runv(["cosign", *args, "--yes", "--key", key, ref], env=env)
        )


def sign_images(
    tag: str,
    deps: dict[str, mzbuild.DependencySet],
    refs: dict[str, str],
    signing: tuple[str, tuple[str, ...]],
) -> None:
    """Sign the release index of each scanned image and attest its scan.

    Only scanned images are signed. Test images also get release tags, but
    customers should not be able to verify them as Materialize releases.
    """
    role_env, aliases = signing
    role_arn = os.environ.get(role_env)
    if not role_arn:
        print(f"--- {role_env} not set, not signing images")
        return
    print(f"--- Signing images with Docker tag {tag}")
    env = _signing_env(role_arn)
    account = role_arn.split(":")[4]
    keys = [
        f"awskms:///arn:aws:kms:{SIGNING_REGION}:{account}:alias/{alias}"
        for alias in aliases
    ]
    prefixes = [""]
    if os.getenv("GITHUB_GHCR_TOKEN"):
        prefixes.append(mzbuild.GHCR_PREFIX)
    for name in malware_scan.IMAGES:
        scanned = {
            f"linux/{arch}": refs[arch_deps[name].spec()].split("@", 1)[1]
            for arch, arch_deps in deps.items()
        }
        for prefix in prefixes:
            tagged = f"{prefix}{next(iter(deps.values()))[name].image.docker_name(tag)}"
            repo_name = tagged.rsplit(":", 1)[0]
            digest = spawn.capture(
                [
                    "docker",
                    "buildx",
                    "imagetools",
                    "inspect",
                    tagged,
                    "--format",
                    "{{.Manifest.Digest}}",
                ]
            ).strip()
            # Fetched by digest, so the client verifies the content. A tag
            # pushed by anything but this step's pinned publish fails here.
            index = json.loads(
                spawn.capture(
                    [
                        "docker",
                        "buildx",
                        "imagetools",
                        "inspect",
                        "--raw",
                        f"{repo_name}@{digest}",
                    ]
                )
            )
            members = {m["digest"] for m in index["manifests"]}
            if members != set(scanned.values()):
                raise RuntimeError(
                    f"{tagged} is {sorted(members)}, scanned {sorted(scanned.values())}"
                )
            # `--recursive` also signs each per-arch manifest, which is what
            # a verifier sees when a pod pins a platform digest.
            _sign(f"{repo_name}@{digest}", keys, env, "sign", "--recursive")
            with tempfile.NamedTemporaryFile("w", suffix=".json") as predicate:
                json.dump(
                    {
                        "scanner": {
                            "name": "clamav",
                            "image": malware_scan.CLAMAV_IMAGE,
                        },
                        "result": "clean",
                        "scanned": scanned,
                        "buildUrl": os.environ.get("BUILDKITE_BUILD_URL", ""),
                    },
                    predicate,
                )
                predicate.flush()
                for d in [digest, *scanned.values()]:
                    _sign(
                        f"{repo_name}@{d}",
                        keys,
                        env,
                        "attest",
                        "--type",
                        MALWARE_SCAN_PREDICATE_TYPE,
                        "--predicate",
                        predicate.name,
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

    # Scanned images are published from the digests the scan passed, not their
    # mzbuild tags.
    arch_deps = {repo.rd.arch.go_str(): d for repo, d in zip(repos, deps, strict=True)}
    refs = scanned_refs(arch_deps)

    if buildkite_tag:
        # On tag builds, always tag the images as such.
        mzbuild.publish_multiarch_images(buildkite_tag, deps, refs)
        # `latest`, if pushed below, points at the same digests.
        sign_images(buildkite_tag, arch_deps, refs, RELEASE_SIGNING)

        # Also tag the images as `latest` if this is the latest version.
        version = MzVersion.parse_mz(buildkite_tag)
        latest_version = max(t for t in get_all_mz_versions() if t.prerelease is None)
        if version == latest_version:
            mzbuild.publish_multiarch_images("latest", deps, refs)
    else:
        mz_version = ci_util.get_mz_version()
        mzbuild.publish_multiarch_images("unstable", deps, refs)
        # Ideally we'd use SemVer metadata (e.g., `v1.0.0+metadata`), but `+`
        # is not a valid character in Docker tags, so we use `--` instead.
        main_tag = f'v{mz_version}--main.g{git.rev_parse("HEAD")}'
        mzbuild.publish_multiarch_images(main_tag, deps, refs)
        # `unstable` points at the same digests.
        sign_images(main_tag, arch_deps, refs, DEV_SIGNING)

        # Sync image descriptions to Docker Hub. The image descriptions are the
        # same across architectures, so we arbitrarily choose the first
        # repository.
        for image in repos[0]:
            image.sync_description()


if __name__ == "__main__":
    main()
