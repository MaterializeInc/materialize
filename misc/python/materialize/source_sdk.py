# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Facts about Source SDK connectors, shared by `bin/new-source` and the
`source-connectors` lint of `bin/lint-cargo`.

See doc/developer/source-sdk.md.
"""

import re
from collections.abc import Callable
from pathlib import Path

import toml

from materialize.cargo import Crate, Workspace

SDK_CRATE = "mz-source-sdk"
REGISTRY_CRATE = "mz-source-connectors"
REGISTRY_LIB = Path("src/source-connectors/src/lib.rs")
BUILTIN_TYPE_KEYWORDS_SOURCE = Path("src/sql-parser/src/ast/defs/ddl.rs")
TESTKIT_FEATURE = "testkit"
# Build scripts locate protoc through this crate, as `deny.toml` requires. It
# never reaches a connector's runtime code.
BUILD_TOOLS_CRATE = "mz-build-tools"

_BUILTIN_TYPE_KEYWORDS_RE = re.compile(
    r"const BUILTIN_CONNECTION_TYPE_KEYWORDS: &\[Keyword\]\s*=\s*&\[(.*?)\];",
    re.DOTALL,
)
_REGISTRY_RE = re.compile(
    r"(static CONNECTORS: &\[&dyn SourceConnector\]\s*=\s*&\[)(.*?)(\];)",
    re.DOTALL,
)
_REGISTRY_ENTRY_RE = re.compile(r"&\s*(\w+)::(\w+)")
_CONFORMANCE_CALL_RE = re.compile(r"\bconformance::run(_all)?\s*\(")
_LINE_COMMENT_RE = re.compile(r"//.*")
_DEP_SECTIONS = ("dependencies", "build-dependencies", "dev-dependencies")


def _registry_source(root: Path) -> str:
    return (root / REGISTRY_LIB).read_text()


def reserved_connector_names(root: Path) -> list[str]:
    """The names a connector may not take: the keywords the parser reads as a
    built-in connection or source type, which the registry also rejects."""
    source = (root / BUILTIN_TYPE_KEYWORDS_SOURCE).read_text()
    match = _BUILTIN_TYPE_KEYWORDS_RE.search(source)
    if match is None:
        raise ValueError(
            f"{BUILTIN_TYPE_KEYWORDS_SOURCE}: BUILTIN_CONNECTION_TYPE_KEYWORDS not found"
        )
    return [keyword.lower() for keyword in re.findall(r"\b[A-Z]+\b", match.group(1))]


def registered_connectors(root: Path) -> list[str]:
    """The Rust crate identifiers of the registered connectors, for example
    `mz_source_spanner`, in registry order."""
    match = _REGISTRY_RE.search(_registry_source(root))
    if match is None:
        raise ValueError(f"{REGISTRY_LIB}: static CONNECTORS not found")
    return [m.group(1) for m in _REGISTRY_ENTRY_RE.finditer(match.group(2))]


def register_connector(
    source: str, crate_ident: str, rustfmt: Callable[[str], str]
) -> str:
    """Returns the registry source with `&<crate_ident>::CONNECTOR` added to
    `CONNECTORS` in sorted order. `rustfmt` formats the changed statement, and
    nothing else in the file."""
    match = _REGISTRY_RE.search(source)
    if match is None:
        raise ValueError(f"{REGISTRY_LIB}: static CONNECTORS not found")
    entries = [m.group(0) for m in _REGISTRY_ENTRY_RE.finditer(match.group(2))]
    entries = sorted(set(entries) | {f"&{crate_ident}::CONNECTOR"})
    body = "".join(f"\n    {entry}," for entry in entries) + "\n"
    statement = rustfmt(match.group(1) + body + match.group(3)).rstrip("\n")
    return source[: match.start()] + statement + source[match.end() :]


def _is_source_crate(crate: Crate) -> bool:
    return crate.path.relative_to(crate.root).parts[:1] == ("src",) and (
        crate.path.name.startswith("source-")
    )


def _dependencies(config: dict) -> list[tuple[str, str, object]]:
    """Every `(section, package name, spec)` of a manifest, including
    target-specific sections."""
    tables = [(section, config.get(section, {})) for section in _DEP_SECTIONS]
    for target, target_config in config.get("target", {}).items():
        for section in _DEP_SECTIONS:
            tables.append(
                (f"target.'{target}'.{section}", target_config.get(section, {}))
            )
    deps = []
    for section, table in tables:
        for name, spec in table.items():
            package = spec.get("package", name) if isinstance(spec, dict) else name
            deps.append((section, package, spec))
    return deps


def _is_internal(workspace: Workspace, package: str, spec: object) -> bool:
    return package in workspace.all_crates or (
        isinstance(spec, dict) and "path" in spec
    )


def connector_crates(workspace: Workspace) -> list[Crate]:
    """Workspace crates under `src/source-*` that depend on the SDK, plus every
    registered connector's crate, without the SDK and the registry.

    Crates under `src/source-*` that do not use the SDK, such as helpers of the
    native sources, are not connectors."""
    registered = set(registered_connectors(workspace.root))
    crates = []
    for crate in workspace.crates.values():
        if crate.name in (SDK_CRATE, REGISTRY_CRATE):
            continue
        with open(crate.path / "Cargo.toml") as f:
            config = toml.load(f)
        uses_sdk = any(p == SDK_CRATE for _, p, _ in _dependencies(config))
        is_registered = crate.name.replace("-", "_") in registered
        if is_registered or (_is_source_crate(crate) and uses_sdk):
            crates.append(crate)
    return sorted(crates, key=lambda c: c.name)


def _calls_conformance_suite(crate: Crate) -> bool:
    for path in sorted((crate.path / "tests").rglob("*.rs")):
        code = _LINE_COMMENT_RE.sub("", path.read_text())
        if _CONFORMANCE_CALL_RE.search(code):
            return True
    return False


def lint(workspace: Workspace) -> list[str]:
    """Checks the Source SDK guard rails and returns one message per
    violation."""
    errors = []
    root = workspace.root

    sdk = workspace.crates.get(SDK_CRATE)
    if sdk is not None:
        with open(sdk.path / "Cargo.toml") as f:
            sdk_config = toml.load(f)
        for section, package, spec in _dependencies(sdk_config):
            if _is_internal(workspace, package, spec):
                errors.append(
                    f"{sdk.path.relative_to(root)}/Cargo.toml: {SDK_CRATE} must not "
                    f"depend on workspace crate {package} (in [{section}])"
                )

    for crate in connector_crates(workspace):
        manifest = f"{crate.path.relative_to(root)}/Cargo.toml"
        with open(crate.path / "Cargo.toml") as f:
            config = toml.load(f)
        for section, package, spec in _dependencies(config):
            if not _is_internal(workspace, package, spec):
                continue
            if package == BUILD_TOOLS_CRATE and section.endswith("build-dependencies"):
                continue
            if package != SDK_CRATE:
                errors.append(
                    f"{manifest}: connector {crate.name} must not depend on "
                    f"workspace crate {package} (in [{section}]), only on {SDK_CRATE}"
                )
                continue
            features = (
                set(spec.get("features", [])) if isinstance(spec, dict) else set()
            )
            if section.endswith("dev-dependencies"):
                extra = features - {TESTKIT_FEATURE}
                if extra:
                    errors.append(
                        f"{manifest}: [{section}] may enable only the "
                        f"{TESTKIT_FEATURE} feature of {SDK_CRATE}, not {sorted(extra)}"
                    )
            elif TESTKIT_FEATURE in features:
                errors.append(
                    f"{manifest}: [{section}] enables {SDK_CRATE}'s test-only "
                    f"{TESTKIT_FEATURE} feature; enable it in [dev-dependencies]"
                )
        if not _calls_conformance_suite(crate):
            errors.append(
                f"{crate.path.relative_to(root)}: no file under tests/ calls "
                f"mz_source_sdk::testkit::conformance::run_all or run"
            )

    crate_idents = {name.replace("-", "_") for name in workspace.crates}
    for ident in registered_connectors(root):
        if ident not in crate_idents:
            errors.append(
                f"{REGISTRY_LIB}: registered connector {ident}::CONNECTOR has no "
                f"workspace crate {ident.replace('_', '-')}"
            )

    return errors
