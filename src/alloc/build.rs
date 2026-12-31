// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Links the Scudo allocator under the `mz_scudo_` prefix.
//!
//! The `hardened` backend of `misc/c-arena/arena.h` calls it. Scudo comes
//! prebuilt with the LLVM toolchain of the ci-builder, as
//! `libclang_rt.scudo_standalone`. Without that archive the binary has no
//! hardened backend.

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

/// The object in the archive that defines the C allocation functions.
const WRAPPERS: &str = "wrappers_c.cpp.o";

fn run(command: &mut Command) {
    let status = command
        .status()
        .unwrap_or_else(|e| panic!("{command:?}: {e}"));
    assert!(status.success(), "{command:?}: {status}");
}

fn main() {
    println!("cargo:rerun-if-env-changed=MZ_SCUDO_ARCHIVE");
    let linux = env::var("CARGO_CFG_TARGET_OS").unwrap() == "linux";
    if !linux || env::var_os("CARGO_FEATURE_JEMALLOC").is_none() {
        return;
    }
    let arch = env::var("CARGO_CFG_TARGET_ARCH").unwrap();
    let archive = env::var_os("MZ_SCUDO_ARCHIVE").map_or_else(
        || {
            Path::new("/usr/lib/llvm-19/lib/clang/19/lib/linux")
                .join(format!("libclang_rt.scudo_standalone-{arch}.a"))
        },
        PathBuf::from,
    );
    println!("cargo:rerun-if-changed={}", archive.display());
    if !archive.exists() {
        return;
    }

    let out = PathBuf::from(env::var_os("OUT_DIR").unwrap());
    let renamed = out.join("libmz_scudo.a");
    std::fs::copy(&archive, &renamed).unwrap();
    // Only the wrappers are renamed. Other objects of the archive call the
    // process's `free`, and must keep doing so.
    run(Command::new("ar")
        .current_dir(&out)
        .arg("x")
        .arg(&renamed)
        .arg(WRAPPERS));
    // Scudo defines the libc allocation functions as weak symbols. All of
    // them get the prefix, or the ones that the process's own allocator does
    // not define would replace libc's.
    let nm = Command::new("nm")
        .current_dir(&out)
        .args([
            "--defined-only",
            "--extern-only",
            "--format=posix",
            WRAPPERS,
        ])
        .output()
        .expect("running nm");
    assert!(nm.status.success(), "nm: {}", nm.status);
    let mut objcopy = Command::new("objcopy");
    for line in String::from_utf8(nm.stdout).unwrap().lines() {
        let symbol = line.split(' ').next().unwrap();
        // Mangled C++ names are Scudo's internals.
        if !symbol.starts_with("_Z") {
            objcopy.arg(format!("--redefine-sym={symbol}=mz_scudo_{symbol}"));
        }
    }
    run(objcopy.current_dir(&out).arg(WRAPPERS));
    run(Command::new("ar")
        .current_dir(&out)
        .arg("r")
        .arg(&renamed)
        .arg(WRAPPERS));

    // Nothing in Rust refers to Scudo, and the weak references of `arena.h`
    // do not pull an object out of an archive.
    println!("cargo:rustc-link-search=native={}", out.display());
    println!("cargo:rustc-link-lib=static:+whole-archive=mz_scudo");
}
