# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Check our set of Cargo.toml files for issues"""

import argparse
import os
import sys
from collections.abc import Callable
from pathlib import Path
from pprint import pprint

import toml

from materialize import MZ_ROOT, source_sdk
from materialize.cargo import Workspace


def check_rust_versions(workspace: Workspace) -> bool:
    """Checks that every crate has a minimum specified rust version, and furthermore,
    that they are all the same."""

    rust_version_to_crate_name: dict[str | None, list[str]] = {}
    for name, crate in workspace.crates.items():
        rust_version_to_crate_name.setdefault(crate.rust_version, []).append(name)
    success = (
        len(rust_version_to_crate_name) == 1 and None not in rust_version_to_crate_name
    )
    if not success:
        print(
            "Not all crates have the same rust-version value. Rust versions found:",
            file=sys.stderr,
        )
        pprint(rust_version_to_crate_name, stream=sys.stderr)
    return success


def check_default_members(workspace: Workspace) -> bool:
    """Checks that the default members for the workspace includes all crates
    except those that are intentionally excluded."""

    EXCLUDED = {
        # This crate force enables jemalloc on Linux. We want it to be excluded
        # by default, and only pulled in by feature flags for other crates. This
        # ensures that `--no-default-features` properly disables jemalloc.
        "src/alloc-default",
        "src/fivetran-destination",
    }

    crates = set(str(c.path.relative_to(c.root)) for c in workspace.crates.values())
    default_members = set(workspace.default_members)

    missing = crates - EXCLUDED - default_members
    success = len(missing) == 0
    if not success:
        print(
            "Crates missing from workspace.default-members in root Cargo.toml:",
            file=sys.stderr,
        )
        for crate in sorted(missing):
            print(f'    "{crate}",', file=sys.stderr)
    return success


def check_workspace_dependencies(workspace: Workspace) -> bool:
    """Checks that crates declare every dependency that is not a path
    dependency with `workspace = true`, so that its version and source live in
    the root `[workspace.dependencies]`."""

    success = True
    for name, crate in sorted(workspace.crates.items()):
        for dep, dep_types in crate.non_workspace_deps.items():
            print(
                f"{name}: {dep} should use `workspace = true` "
                f"(found in {', '.join(dep_types)})",
                file=sys.stderr,
            )
            success = False
    if not success:
        print(
            "\nhint: declare the above dependencies in `[workspace.dependencies]` "
            'of the root Cargo.toml if missing, and replace `dep = "version"` '
            "with `dep.workspace = true` or `dep = { workspace = true, ... }`",
            file=sys.stderr,
        )
    return success


def check_fuzz_versions_mirror_root(workspace: Workspace) -> bool:
    """Checks that the cargo-fuzz crates pin the same dependency versions as the
    root workspace.

    The fuzz crates live in their own workspace (test/cargo-fuzz) because
    libFuzzer requires nightly Rust, so they cannot use `workspace = true` to
    inherit the root `[workspace.dependencies]`. They inline versions instead,
    which silently drift from the root and make a fuzz target exercise a
    different dependency than production. Enforce that any inlined version whose
    crate is also a root workspace dependency matches the root version exactly.
    Features are intentionally not compared. Fuzz crates deliberately pull a
    minimal feature set."""

    def version_req(spec: object) -> str | None:
        # None for path/workspace/git-only specs that pin no registry version.
        if isinstance(spec, str):
            return spec
        if isinstance(spec, dict) and "path" not in spec and not spec.get("workspace"):
            version = spec.get("version")
            return version if isinstance(version, str) else None
        return None

    root_versions = {
        name: version_req(spec)
        for name, spec in workspace.workspace_dependencies.items()
    }

    fuzz_workspace = workspace.root / "test" / "cargo-fuzz"
    with open(fuzz_workspace / "Cargo.toml") as f:
        members = toml.load(f)["workspace"]["members"]

    success = True
    for member in members:
        with open(fuzz_workspace / member / "Cargo.toml") as f:
            config = toml.load(f)
        rel = os.path.normpath(os.path.join("test/cargo-fuzz", member))
        for section in ("dependencies", "build-dependencies", "dev-dependencies"):
            for name, spec in config.get(section, {}).items():
                version = version_req(spec)
                root_version = root_versions.get(name)
                if version is None or root_version is None:
                    continue
                if version != root_version:
                    print(
                        f'{rel}/Cargo.toml: {name} = "{version}" must match the '
                        f'root workspace version "{root_version}"',
                        file=sys.stderr,
                    )
                    success = False
    if not success:
        print(
            "\nhint: fuzz crates can't use `workspace = true`, so pin the exact "
            "root version. Update each value above to match the root Cargo.toml.",
            file=sys.stderr,
        )
    return success


def check_fuzz_patches_mirror_root(workspace: Workspace) -> bool:
    """Checks that the cargo-fuzz workspace (test/cargo-fuzz) carries the root
    workspace's `[patch.crates-io]` entries verbatim.

    Cargo never fails over a patch mismatch. An entry that does not apply lands
    in `[[patch.unused]]` with only a warning, and a missing entry passes with no
    warning at all. Either way the fuzz targets silently build against the
    crates.io release instead of the fork production uses, and the build breaks
    whenever the fork carries API the published crate lacks."""

    # Root patches for crates outside the fuzz crates' dependency graph. Cargo
    # would warn that they are unused, so the fuzz workspace leaves them out.
    OMITTED = {"postgres_array"}

    with open(workspace.root / "Cargo.toml") as f:
        root_patches = toml.load(f).get("patch", {}).get("crates-io", {})
    with open(workspace.root / "test" / "cargo-fuzz" / "Cargo.toml") as f:
        fuzz_patches = toml.load(f).get("patch", {}).get("crates-io", {})

    success = True
    for name, spec in sorted(fuzz_patches.items()):
        if name not in root_patches:
            print(
                f"test/cargo-fuzz/Cargo.toml: {name} is patched here but not in "
                f"the root Cargo.toml",
                file=sys.stderr,
            )
            success = False
        elif spec != root_patches[name]:
            print(
                f"test/cargo-fuzz/Cargo.toml: {name} = {spec} must match the "
                f"root Cargo.toml's {name} = {root_patches[name]}",
                file=sys.stderr,
            )
            success = False
    for name in sorted(root_patches.keys() - fuzz_patches.keys() - OMITTED):
        print(
            f"test/cargo-fuzz/Cargo.toml: {name} is patched in the root "
            f"Cargo.toml but not here",
            file=sys.stderr,
        )
        success = False
    if not success:
        print(
            "\nhint: copy the entry from the root `[patch.crates-io]` verbatim, "
            "or drop it here if the root no longer patches that crate. A root "
            "entry that no fuzz crate depends on goes into `OMITTED` in "
            "check_fuzz_patches_mirror_root instead.",
            file=sys.stderr,
        )
    return success


def check_source_connectors(workspace: Workspace) -> bool:
    """Checks the Source SDK boundary: the SDK and each connector crate depend
    on no workspace crate except the SDK (and `mz-build-tools` in build
    scripts), the `testkit` feature stays out of
    production dependencies, each connector runs the conformance suite in a
    test, and each registered connector has a crate."""

    errors = source_sdk.lint(workspace)
    for error in errors:
        print(error, file=sys.stderr)
    if errors:
        print(
            "\nhint: see doc/developer/source-sdk.md#guard-rails",
            file=sys.stderr,
        )
    return not errors


LINTS: dict[str, Callable[[Workspace], bool]] = {
    "rust-versions": check_rust_versions,
    "default-members": check_default_members,
    "workspace-dependencies": check_workspace_dependencies,
    "fuzz-versions-mirror-root": check_fuzz_versions_mirror_root,
    "fuzz-patches-mirror-root": check_fuzz_patches_mirror_root,
    "source-connectors": check_source_connectors,
}


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="lint-cargo", description="Check Cargo.toml files for issues."
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=MZ_ROOT,
        help="root of the Cargo workspace to check (default: the Materialize repository)",
    )
    parser.add_argument(
        "--lint",
        action="append",
        choices=LINTS.keys(),
        help="run only this lint; repeat to run several (default: all)",
    )
    args = parser.parse_args()

    workspace = Workspace(args.root)
    lints = [LINTS[name] for name in args.lint or LINTS]
    # Run every lint, then combine. `success and lint(...)` would short-circuit
    # and skip the remaining lints after the first failure, under-reporting.
    success = all([lint(workspace) for lint in lints])
    if not success:
        sys.exit(1)


if __name__ == "__main__":
    main()
