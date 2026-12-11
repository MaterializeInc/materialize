# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Scaffold a source connector on the Source SDK.

Generates the connector crate with a compiling skeleton and a conformance test,
an mzcompose test directory, and registers the crate in the workspace and in
the connector registry. See doc/developer/source-sdk.md.
"""

import argparse
import re
import shutil
import subprocess
import sys
from pathlib import Path

from materialize import MZ_ROOT, source_sdk

TEMPLATES = Path(__file__).parent.parent / "source_sdk_template"
NAME_RE = re.compile(r"[a-z][a-z0-9_]*")
PLACEHOLDER_RE = re.compile(r"\{\{(\w+)\}\}")

# Not a template file: the copyright lint would require a header, which no
# Cargo.toml in the repository has.
CARGO_TOML = """\
[package]
name = "{{crate}}"
description = "The {{display}} source connector."
version = "0.0.0"
edition.workspace = true
rust-version.workspace = true
publish = false

[lints]
workspace = true

[dependencies]
async-trait.workspace = true
mz-source-sdk = { path = "../source-sdk" }

[dev-dependencies]
mz-source-sdk = { path = "../source-sdk", features = ["testkit"] }
tokio.workspace = true

[features]
default = []
"""


class ScaffoldError(Exception):
    pass


def render(template: str, values: dict[str, str]) -> str:
    def substitute(match: re.Match[str]) -> str:
        key = match.group(1)
        if key not in values:
            raise ScaffoldError(f"template placeholder {{{{{key}}}}} has no value")
        return values[key]

    return PLACEHOLDER_RE.sub(substitute, template)


def add_to_array(text: str, key: str, entry: str) -> str:
    """Adds `"entry",` to the TOML array `key = [...]`, before the first entry
    that sorts after it."""
    match = re.search(
        rf"^{re.escape(key)} = \[\n(.*?)^\]", text, re.MULTILINE | re.DOTALL
    )
    if match is None:
        raise ScaffoldError(f"Cargo.toml: no `{key} = [` array")
    lines = match.group(1).splitlines(keepends=True)
    index = len(lines)
    for i, line in enumerate(lines):
        item = re.match(r'\s*"([^"]+)",', line)
        if item and item.group(1) > entry:
            index = i
            break
    lines.insert(index, f'    "{entry}",\n')
    return text[: match.start(1)] + "".join(lines) + text[match.end(1) :]


def add_dependency(text: str, package: str, spec: str) -> str:
    """Adds `package = spec` to the `[dependencies]` table, sorted by name."""
    match = re.search(
        r"^\[dependencies\]\n(.*?)(?=^\[|\Z)", text, re.MULTILINE | re.DOTALL
    )
    if match is None:
        raise ScaffoldError(f"{source_sdk.REGISTRY_CRATE}: no [dependencies] table")
    lines = match.group(1).splitlines(keepends=True)
    index = None
    for i, line in enumerate(lines):
        key = re.match(r"([\w-]+)\s*[.=]", line)
        if key is None:
            continue
        if key.group(1) > package:
            index = i
            break
        index = i + 1
    lines.insert(index or 0, f"{package} = {spec}\n")
    return text[: match.start(1)] + "".join(lines) + text[match.end(1) :]


def rustfmt_snippet(code: str) -> str:
    """Formats standalone Rust items with the repository's rustfmt settings."""
    return subprocess.run(
        [
            "rustfmt",
            "--edition",
            "2024",
            "--config-path",
            str(MZ_ROOT / "rustfmt.toml"),
        ],
        input=code,
        capture_output=True,
        text=True,
        check=True,
    ).stdout


def scaffold(root: Path, name: str, display: str) -> list[Path]:
    """Writes the connector and returns the new Rust files, which need
    formatting."""
    if not NAME_RE.fullmatch(name):
        raise ScaffoldError(
            f"invalid name {name!r}: use lowercase ASCII letters, digits and "
            "underscores, starting with a letter"
        )
    if name in source_sdk.reserved_connector_names(root):
        raise ScaffoldError(
            f"{name!r} is an existing connection or source type keyword, which "
            f"{source_sdk.BUILTIN_TYPE_KEYWORDS_SOURCE} reserves"
        )

    kebab = name.replace("_", "-")
    values = {
        "name": name,
        "NAME": name.upper(),
        "display": display,
        "camel": "".join(part.capitalize() for part in name.split("_")),
        "crate": f"mz-source-{kebab}",
        "crate_ident": f"mz_source_{name}",
        "test_dir": f"{kebab}-cdc",
    }
    crate_rel = f"src/source-{kebab}"
    crate_dir = root / crate_rel
    test_dir = root / "test" / values["test_dir"]

    if values["crate_ident"] in source_sdk.registered_connectors(root):
        raise ScaffoldError(f"{values['crate']} is already registered")
    for path in (crate_dir, test_dir):
        if path.exists():
            raise ScaffoldError(f"{path.relative_to(root)} already exists")

    # Compute every edit before writing anything, so a failure leaves the tree
    # untouched.
    files: dict[Path, str] = {crate_dir / "Cargo.toml": render(CARGO_TOML, values)}
    for subdir, target in (("crate", crate_dir), ("test", test_dir)):
        for template in sorted((TEMPLATES / subdir).rglob("*.tmpl")):
            rel = template.relative_to(TEMPLATES / subdir).with_suffix("")
            files[target / rel] = render(template.read_text(), values)

    root_manifest = root / "Cargo.toml"
    root_toml = root_manifest.read_text()
    root_toml = add_to_array(root_toml, "members", crate_rel)
    root_toml = add_to_array(root_toml, "default-members", crate_rel)
    files[root_manifest] = root_toml

    registry_lib = root / source_sdk.REGISTRY_LIB
    files[registry_lib] = source_sdk.register_connector(
        registry_lib.read_text(), values["crate_ident"], rustfmt_snippet
    )
    registry_manifest = registry_lib.parent.parent / "Cargo.toml"
    files[registry_manifest] = add_dependency(
        registry_manifest.read_text(),
        values["crate"],
        f'{{ path = "../source-{kebab}" }}',
    )

    for path, content in files.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    shutil.copymode(TEMPLATES / "test" / "mzcompose.tmpl", test_dir / "mzcompose")

    return [path for path in files if path.suffix == ".rs" and path != registry_lib]


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="new-source",
        description="Scaffold a source connector on the Source SDK. "
        "See doc/developer/source-sdk.md.",
    )
    parser.add_argument(
        "name",
        help="the connector's SQL name, as in CREATE CONNECTION c TO <name>: "
        "lowercase letters, digits and underscores",
    )
    parser.add_argument(
        "--display-name",
        help="the upstream's name in docs and comments, for example MongoDB "
        "(default: the name in title case)",
    )
    args = parser.parse_args()
    display = args.display_name or args.name.replace("_", " ").title()

    if shutil.which("rustfmt") is None:
        print("new-source: error: rustfmt is not installed", file=sys.stderr)
        return 1
    try:
        rust_files = scaffold(MZ_ROOT, args.name, display)
    except (ScaffoldError, ValueError) as e:
        print(f"new-source: error: {e}", file=sys.stderr)
        return 1
    subprocess.run(["rustfmt", "--edition", "2024", *rust_files], check=True)

    kebab = args.name.replace("_", "-")
    print(f"""Created src/source-{kebab} (mz-source-{kebab}) and test/{kebab}-cdc, and
registered the crate in Cargo.toml and src/source-connectors.

Next:
  cargo check -p mz-source-{kebab} --all-targets
  {args.name.upper()}_HOST=<host:port> cargo test -p mz-source-{kebab} --test conformance
      # fails until the connector works, and skips locally without the address
  bin/lint-cargo --lint source-connectors
Once the option specs are written, pin them and generate their user docs:
  REWRITE=1 cargo test -p mz-source-connectors
Then follow doc/developer/source-sdk.md. bin/lint fails until a CI pipeline
runs the test/{kebab}-cdc composition.""")
    return 0


if __name__ == "__main__":
    sys.exit(main())
