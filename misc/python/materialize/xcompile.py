# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Support for cross-compiling to Linux."""

import hashlib
import os
import platform
import sys
from enum import Enum

from materialize import MZ_ROOT, spawn
from materialize.rustc_flags import Sanitizer


class Arch(Enum):
    """A CPU architecture."""

    X86_64 = "x86_64"
    """The 64-bit x86 architecture."""

    AARCH64 = "aarch64"
    """The 64-bit ARM architecture."""

    def __str__(self) -> str:
        return self.value

    def go_str(self) -> str:
        """Return the architecture name in Go nomenclature: amd64 or arm64."""
        if self == Arch.X86_64:
            return "amd64"
        elif self == Arch.AARCH64:
            return "arm64"
        else:
            raise RuntimeError("unreachable")

    @staticmethod
    def host() -> "Arch":
        if platform.machine() == "x86_64":
            return Arch.X86_64
        elif platform.machine() in ["aarch64", "arm64"]:
            return Arch.AARCH64
        else:
            raise RuntimeError(f"unknown host architecture {platform.machine()}")


def target(arch: Arch) -> str:
    """Construct a Linux target triple for the specified architecture."""
    return f"{arch}-unknown-linux-gnu"


def target_cpu(arch: Arch) -> str:
    """
    Return the CPU micro architecture, assuming a Linux target, we should use for Rust compilation.

    Sync: This target-cpu should be kept in sync with the one in ci-builder and .cargo/config.
    """
    if arch == Arch.X86_64:
        return "x86-64-v3"
    elif arch == Arch.AARCH64:
        return "neoverse-n1"
    else:
        raise RuntimeError("unreachable")


def target_features(arch: Arch) -> list[str]:
    """
    Returns a list of CPU features we should enable for Rust compilation.

    Note: We also specify the CPU target when compiling Rust which should enable the majority of
    available CPU features.

    Sync: This list of features should be kept in sync with the one in ci-builder and .cargo/config.
    """
    if arch == Arch.X86_64:
        return ["+aes", "+pclmulqdq"]
    elif arch == Arch.AARCH64:
        return ["+aes", "+sha2"]
    else:
        raise RuntimeError("unreachable")


def cargo(
    arch: Arch,
    subcommand: str,
    rustflags: list[str],
    channel: str | None = None,
    extra_env: dict[str, str] = {},
    extra_cflags: list[str] = [],
) -> list[str]:
    """Construct a Cargo invocation for cross compiling.

    Args:
        arch: The CPU architecture to build for.
        subcommand: The Cargo subcommand to invoke.
        rustflags: Override the flags passed to the Rust compiler. If the list
            is empty, the default flags are used.
        channel: The Rust toolchain channel to use. Either None/"stable" or "nightly".
        extra_env: Environment variables to set for Cargo.
        extra_cflags: Flags to append to the `CFLAGS` and `CXXFLAGS` of the
            environment Cargo runs in. Setting those two in `extra_env`
            replaces their values, including the hardening flags of the
            ci-builder image.

    Returns:
        A list of arguments specifying the beginning of the command to invoke.
    """
    _target = target(arch)
    _target_env = _target.upper().replace("-", "_")
    _target_cpu = target_cpu(arch)
    _target_features = ",".join(target_features(arch))

    env = {
        **extra_env,
    }

    rustflags += [
        "-Clink-arg=-Wl,--compress-debug-sections=zstd",
        "-Clink-arg=-Wl,-O3",
        "-Clink-arg=-Wl,--icf=all",
        "-Csymbol-mangling-version=v0",
        f"-Ctarget-cpu={_target_cpu}",
        f"-Ctarget-feature={_target_features}",
        "--cfg=tokio_unstable",
    ]

    if sys.platform == "darwin":
        _bootstrap_darwin(arch)
        lld_prefix = spawn.capture(["brew", "--prefix", "lld"]).strip()
        sysroot = spawn.capture([f"{_target}-cc", "-print-sysroot"]).strip()
        rustflags += [
            f"-L{sysroot}/lib",
            "-Clink-arg=-fuse-ld=lld",
            f"-Clink-arg=-B{lld_prefix}/bin",
        ]
        env.update(
            {
                "CMAKE_SYSTEM_NAME": "Linux",
                f"CARGO_TARGET_{_target_env}_LINKER": f"{_target}-cc",
                "CARGO_TARGET_DIR": str(MZ_ROOT / "target-xcompile"),
                "TARGET_AR": f"{_target}-ar",
                "TARGET_CPP": f"{_target}-cpp",
                "TARGET_CC": f"{_target}-cc",
                "TARGET_CXX": f"{_target}-c++",
                "TARGET_CXXSTDLIB": "static=stdc++",
                "TARGET_LD": f"{_target}-ld",
                "TARGET_RANLIB": f"{_target}-ranlib",
            }
        )
    else:
        # NOTE(benesch): The required Rust flags have to be duplicated with
        # their definitions in ci/builder/Dockerfile because `rustc` has no way
        # to merge together Rust flags from different sources.
        rustflags += [
            "-Clink-arg=-fuse-ld=lld",
            f"-L/opt/x-tools/{_target}/{_target}/sysroot/lib",
        ]

    env.update({"RUSTFLAGS": " ".join(rustflags)})

    # A build that sets `CFLAGS` itself, such as a sanitizer build, does not
    # use jemalloc. The macOS cross build is left alone, it is only used for
    # development.
    c_arena_cc = None
    if c_arenas_enabled() and sys.platform != "darwin" and "CFLAGS" not in env:
        c_arena_cc = env.pop("CC", "cc")

    return [
        *_enter_builder(arch, channel),
        *_append_cflags(extra_cflags),
        *_wrap_cc(c_arena_cc),
        "env",
        *(f"{k}={v}" for k, v in env.items()),
        "cargo",
        subcommand,
        "--target",
        _target,
    ]


def _append_cflags(flags: list[str]) -> list[str]:
    """Construct a command prefix that appends `flags` to `CFLAGS` and `CXXFLAGS`.

    A shell does the appending, because the command can run inside the
    ci-builder, whose environment this process cannot read.
    """
    if not flags:
        return []
    # The flags travel as `$0`, outside the script, so they need no quoting.
    script = 'exec env CFLAGS="$CFLAGS $0" CXXFLAGS="$CXXFLAGS $0" "$@"'
    return ["sh", "-c", script, " ".join(flags)]


def c_arenas_enabled() -> bool:
    """Whether the C libraries listed in `misc/c-arena/cc` get a heap of their own.

    `CI_C_ARENAS=0` turns this off. The name has the `CI_` prefix so that
    `bin/ci-builder` forwards it into the builder.
    """
    return os.getenv("CI_C_ARENAS", "1") != "0"


def c_arena_tcache_enabled() -> bool:
    """Whether those heaps have thread caches.

    `CI_C_ARENA_TCACHE=0` turns them off, and every allocation and free of
    such a library then takes a lock of its arena.
    """
    return os.getenv("CI_C_ARENA_TCACHE", "1") != "0"


def _c_arena_rev() -> str:
    """Return a hash of the files in `misc/c-arena`."""
    hash = hashlib.sha256()
    for path in sorted((MZ_ROOT / "misc" / "c-arena").iterdir()):
        hash.update(path.read_bytes())
    return hash.hexdigest()[:16]


def _wrap_cc(cc: str | None) -> list[str]:
    """Construct a command prefix that compiles C through `misc/c-arena/cc`.

    `cc` is the compiler that the wrapper runs. A shell resolves the wrapper's
    path, because build scripts run in their crate's directory and the
    repository can be mounted at a different path inside the ci-builder.
    """
    if cc is None:
        return []
    # Cargo does not track the wrapper or the header it includes. The cc crate
    # does track `CFLAGS`, so the hash in them recompiles the C libraries when
    # either file changes.
    script = (
        'cc=$0 rev=$1 tcache=$2; shift 2; exec env MZ_C_ARENA_CC="$cc" '
        'MZ_C_ARENA_TCACHE="$tcache" CC="$PWD/misc/c-arena/cc" '
        'CFLAGS="$CFLAGS -DMZ_C_ARENA_REV=$rev-$tcache" "$@"'
    )
    tcache = "1" if c_arena_tcache_enabled() else "0"
    return ["sh", "-c", script, cc, _c_arena_rev(), tcache]


def tool(
    arch: Arch, name: str, channel: str | None = None, prefix_name: bool = True
) -> list[str]:
    """Constructs a cross-compiling binutils tool invocation.

    Args:
        arch: The CPU architecture to build for.
        name: The name of the binutils tool to invoke.
        channel: The Rust toolchain channel to use. Either None/"stable" or "nightly".
        prefix_name: Whether or not the tool name should be prefixed with the target
            architecture.

    Returns:
        A list of arguments specifying the beginning of the command to invoke.
    """
    if sys.platform == "darwin":
        _bootstrap_darwin(arch)
    tool_name = f"{target(arch)}-{name}" if prefix_name else name
    return [
        *_enter_builder(arch, channel),
        tool_name,
    ]


def _enter_builder(arch: Arch, channel: str | None = None) -> list[str]:
    if "MZ_DEV_CI_BUILDER" in os.environ or sys.platform == "darwin":
        return []
    else:
        default_channel = (
            "stable"
            if Sanitizer[os.getenv("CI_SANITIZER", "none")] == Sanitizer.none
            else "nightly"
        )
        return [
            "env",
            f"MZ_DEV_CI_BUILDER_ARCH={arch}",
            "bin/ci-builder",
            "run",
            channel if channel else default_channel,
        ]


def _bootstrap_darwin(arch: Arch) -> None:
    # Building in Docker for Mac is painfully slow, so we install a
    # cross-compiling toolchain on the host and use that instead.

    BOOTSTRAP_VERSION = "7"
    BOOTSTRAP_FILE = MZ_ROOT / "target-xcompile" / target(arch) / ".xcompile-bootstrap"
    try:
        contents = BOOTSTRAP_FILE.read_text()
    except FileNotFoundError:
        contents = ""
    if contents == BOOTSTRAP_VERSION:
        return

    spawn.runv(
        [
            "brew",
            "install",
            "lld",
            f"materializeinc/crosstools/{target(arch)}",
        ]
    )
    spawn.runv(["rustup", "target", "add", target(arch)])

    BOOTSTRAP_FILE.parent.mkdir(parents=True, exist_ok=True)
    BOOTSTRAP_FILE.write_text(BOOTSTRAP_VERSION)
