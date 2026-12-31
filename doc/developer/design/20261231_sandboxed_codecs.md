# Sandboxed compression codecs

* Associated:
  [#40133](https://github.com/MaterializeInc/materialize/pull/40133) (jq in a
  WebAssembly sandbox),
  [#39790](https://github.com/MaterializeInc/materialize/pull/39790)
  (WebAssembly user-defined functions)

## The Problem

Materialize links several compression libraries written in C and C++. They share
an address space with the rest of the process, so a memory-safety defect in one
of them has the same reach as a defect in our own code. Fuzzing and prompt
upgrades reduce that risk, but they do not bound it.

We want a structural bound: a defect inside a codec is contained to that codec
and surfaces as an ordinary decoding error. This is defense in depth, not a
response to a specific defect.

## Success Criteria

* A memory-safety defect in a sandboxed codec cannot read or write memory
  outside the sandbox.
* A fault inside the sandbox surfaces as the codec's normal error. The process
  and other uses of the codec are unaffected.
* Callers do not change. `parquet`, `async-compression` and librdkafka keep
  using the APIs they use today.
* Every format and parameter that works today still works, including zstd
  dictionaries and legacy frames, with identical output.
* The CPU cost is measured on representative ingestion workloads before the
  sandbox is enabled in production.

## Out of Scope

* Compression inside RocksDB, which stays native. RocksDB decompresses blocks it
  compressed itself, so sandboxing gains the least there, and it is the consumer
  most likely to notice the overhead.
* Native code other than compression codecs.
* Codecs that are already Rust: bzip2 (`libbz2-rs-sys`), brotli, `lz4_flex` and
  `snap`.

## Solution Proposal

We compile the C codecs to WebAssembly and run them in
[Wasmtime](https://wasmtime.dev/). A Rust shim owns the sandboxes and exports
the codec's original C API.

```
 zstd-safe, librdkafka        RocksDB
         |                       |
   mz_sbx_ZSTD_* (shim)          |
         |                       |
   Wasmtime + codec module   ZSTD_* (native)
```

The jq and user-defined function proposals also use Wasmtime. Sharing it means
one runtime to upgrade and one set of operational experience. All three should
use a single workspace version, but each needs its own engine configuration.
User-defined functions meter instructions, for example, and codecs should not
pay for that.

### The boundary is the codec's C API

Patching the `-sys` crate covers every Rust consumer above it, and librdkafka
can link against the same functions. The alternative is a wrapper per call site,
which would not reach librdkafka.

`zstd-sys` declares `links = "zstd"`, so the dependency graph can contain only
one such crate, and RocksDB needs the native library from it. The patched
`zstd-sys` therefore provides both:

* The native library keeps its `ZSTD_*` symbols, and RocksDB links against them
  unchanged.
* The Rust bindings refer to `mz_sbx_ZSTD_*` through `#[link_name]`, so
  `zstd-safe` and everything above it use the shim.
* librdkafka is built from our fork, against a header that maps the names it
  uses to the prefixed ones.

A CI check on the linked binaries verifies that only RocksDB objects reference
the unprefixed symbols.

### Rules for the shim

The shim is the trusted part of this design, so it stays small and uniform.

* Input is copied into the sandbox and output is copied out.
* Every length or position that comes out of the sandbox is checked against the
  host buffer before use.
* Large buffers go through the streaming API in bounded chunks, because a
  sandbox addresses at most 4 GiB.
* Dictionary handles keep the dictionary bytes on the host and load them into
  each sandbox that refers to them.
* No panic crosses the C boundary.

### Sandbox lifecycle

A codec context, such as a `ZSTD_DCtx`, owns one sandbox for its lifetime. Calls
without a context, such as `ZSTD_decompress`, borrow one from a bounded pool.

A trap is an ordinary Rust error in Wasmtime. The shim discards the sandbox,
marks the context as failed and returns the codec's corruption error. A sandbox
is also discarded after any codec error, or once its memory has grown past a
threshold.

Reuse is a tradeoff. A defect that corrupts sandbox memory without causing an
error could affect later inputs in the same sandbox. It still cannot affect the
host.

The module gets no imports, so it has no access to clocks, files or standard
streams.

### Traps and signals

Wasmtime detects out-of-bounds accesses with guard pages and a `SIGSEGV`
handler, and passes faults that are not its own to the handler installed before
it. In the prototype, Rust's stack overflow report and an ordinary segmentation
fault in host code behaved as they do without Wasmtime.

Wasmtime can use explicit checks instead of signals. That reduced zstd
decompression throughput by a further 30% at 16 KB and up, so we do not propose
it.

### No compiler in the shipped binary

The module is compiled to machine code during our build and embedded in the
binary. The binary then needs only Wasmtime's runtime, not Cranelift. This
matters for `environmentd`, which the user-defined function design keeps free of
the compiler.

Loading precompiled code is an `unsafe` operation that trusts the artifact. That
is acceptable because the artifact comes from our own build and is never read
from outside the binary. It must be compiled for the CPU baseline we target, not
for the features of the build machine.

### Making the codecs fast

The codecs do not recognize WebAssembly as a fast 64-bit target, and fall
back to slower code paths. The guest build corrects this.

* **zstd** derives its bit reader's width from the size of a pointer, which is
  32 bits here, although 64-bit integers are fast. We carry a small patch that
  uses 64-bit reads. It raised decompression throughput by about 30% at 16 KB
  and up. It also matters for correctness. Without it, zstd's 32-bit and 64-bit
  decoders disagreed on some damaged inputs. We should propose it upstream.
* **zlib** falls back to a byte-at-a-time checksum, because `libz-sys` builds it
  without a C library on this target. Defining zlib's integer types restores the
  fast version and roughly doubles gzip throughput.
* **SIMD** is enabled in the guest. It contributed only a few percent.

### Build

* A guest crate depends on the `-sys` crates, with only the changes described
  above. `zstd-sys`, `lz4-sys`, `liblzma-sys` and `libz-sys` all support
  `wasm32-unknown-unknown`. The guest lives in its own workspace, because our
  `[patch]` entries for the shim would otherwise apply to it. A lint checks that
  its codec versions match the main lockfile.
* The shim's build script runs a nested `cargo build` for the guest, as #40133
  does, and then compiles the module. This needs the Rust target and a clang
  that can emit WebAssembly. The CI builder has both.
* A Cargo feature controls it. The feature is off by default, so a plain
  `cargo build` needs no new tools. CI and published images enable it. If it is
  enabled and a tool is missing, the build fails and says what to install. It
  never falls back to native codecs, because a silent fallback could ship.
  [#35025](https://github.com/MaterializeInc/materialize/pull/35025) reached the
  same split for the FoundationDB client library.
* A check asserts that published binaries contain the sandbox.

### Other codecs

| Library | Approach |
|---|---|
| zstd | Sandbox. First, because it has the most consumers. |
| zlib, through `flate2` | Use the Rust implementation ([#41882](https://github.com/MaterializeInc/materialize/pull/41882)). |
| zlib, in librdkafka | Sandbox. |
| xz (`liblzma`) | Sandbox. |
| lz4, in librdkafka | Sandbox. Enable `external-lz4`, which replaces librdkafka's bundled copy. |
| snappy, in librdkafka | Sandbox the bundled copy in our fork. |

### Testing and rollout

Differential tests and fuzz targets compare native and sandboxed output and
error codes, including arbitrary chunk boundaries for the streaming API. A
test-only guest triggers each kind of trap. Feature benchmarks cover ingestion
with compressed inputs.

The native library is linked for RocksDB anyway, so the shim can choose an
implementation when a context is created. A feature flag controls that choice
and defaults to off in production until the benchmarks are done. We roll out
zstd first, and then repeat for the other codecs.

## Minimal Viable Prototype

A standalone prototype runs zstd 1.6.0 and zlib from our vendored sources in
Wasmtime 50. It calls the one-shot functions with a reused context. It does not
include the shim, the streaming API, dictionaries or legacy frames.

Throughput in MB/s on generated CSV, in chunks of 16 KB to 1 MB, including
copies in and out:

| | Native | Wasmtime | Slowdown |
|---|---|---|---|
| zstd decompression | 1276 to 1598 | 748 to 929 | 1.7x |
| zstd compression, level 3 | 269 to 354 | 209 to 256 | 1.3x to 1.4x |
| gzip decompression | 412 to 712 | 335 to 557 | 1.2x to 1.3x |

* At 1 KB, the slowdowns are 1.5x, 1.7x and 1.3x.
* For zstd decompression, this is about 0.5 additional CPU-seconds per GB of
  output.
* The native baseline was built with gcc. A native build with clang, which our
  release profile uses, was slower at 16 KB and up. Against that baseline the
  slowdown is about 1.4x. The ratio needs to be measured on a release build.
* These numbers include the codec changes described under "Making the codecs
  fast". Without them, zstd decompression was 2.3x and gzip 2.2x to 2.9x.
* In 3,000 randomized cases, compressed output was byte-identical to native. So
  was the result of decompressing it, including the error codes for 1,500
  damaged inputs.
* Creating and dropping a sandbox took 18 µs.
* 4,000 traps across 8 threads were all reported as errors.
* A binary with only Wasmtime's runtime loaded the precompiled module and
  returned a trap as an error code from an exported C function.

These numbers are single-threaded, on x86_64.

## Alternatives

**[RLBox](https://rlbox.dev/).** It translates WebAssembly to C, which is linked
into the binary, and its C++ types help check data that leaves the sandbox. We
prototyped it with the same codec module, before the changes that make the
codecs fast. With recoverable traps its throughput matched Wasmtime's. Its
guard-page mode was about 30% faster, but in the configuration RLBox ships, a
trap ends the process. It would add a second WebAssembly toolchain, a C++ shim
and trap handling of our own, and it cannot load modules at runtime, which
user-defined functions need.

**A Rust port of zstd.** `zstd-sys` has a `rust-backend` feature that uses
`libzstd-rs-sys`. This could be simpler and faster than a sandbox. Today the
feature is described as experimental and pins a prerelease version, and it would
replace RocksDB's copy too. We should revisit it once it has a stable release.

**A separate process.** This gives strong isolation, but adds process
supervision, inter-process copies and a new failure mode to every deployment.

## Open questions

* Is the overhead acceptable on real ingestion workloads, on x86_64 and aarch64?
* Should we interrupt codecs that run too long? Wasmtime's epoch interruption
  reduced zstd decompression throughput by a further 14% to 16% at 16 KB and up.
* How large should the pool and the memory threshold be, and how should sandbox
  memory be reported? It is mapped directly, so jemalloc's statistics do not
  include it.
* Do cross-compilation and macOS builds work? Neither has been tested.
