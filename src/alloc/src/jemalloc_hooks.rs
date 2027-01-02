// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Introspection hooks for jemalloc.

use mz_alloc_track::AllocatorHooks;
use tikv_jemalloc_ctl::{epoch, raw, stats};

pub(crate) const HOOKS: AllocatorHooks = AllocatorHooks {
    name: "jemalloc",
    stats,
    collect,
};

fn stats() -> String {
    let mut buf = Vec::new();
    match tikv_jemalloc_ctl::stats_print::stats_print(&mut buf, Default::default()) {
        Ok(()) => format!("{}{}", cached_summary(), String::from_utf8_lossy(&buf)),
        Err(e) => format!("jemalloc stats unavailable: {e}"),
    }
}

/// Splits jemalloc's allocated bytes into thread caches and the rest.
///
/// jemalloc counts regions in its thread caches as allocated although the
/// program has freed them or never received them, so its total exceeds the
/// tracker's live estimate. In a local debug build they were 29% of an
/// idle environmentd's total.
fn cached_summary() -> String {
    let read = || -> Result<(usize, usize), tikv_jemalloc_ctl::Error> {
        epoch::advance()?;
        // SAFETY: the mallctl is a `size_t`, and 4096 is `MALLCTL_ARENAS_ALL`.
        let cached = unsafe { raw::read::<usize>(b"stats.arenas.4096.tcache_bytes\0") }?;
        Ok((stats::allocated::read()?, cached))
    };
    match read() {
        Ok((allocated, cached)) => format!(
            "allocated: {allocated} bytes, of which {cached} are free in thread caches, \
             leaving {} in use\n",
            allocated.saturating_sub(cached),
        ),
        Err(e) => format!("thread cache size unavailable: {e}\n"),
    }
}

fn collect() {
    // 4096 is `MALLCTL_ARENAS_ALL`, the pseudo-index that addresses every
    // arena.
    const NAME: &[u8] = b"arena.4096.purge\0";
    // SAFETY: `arena.<i>.purge` takes neither an old nor a new value, and
    // `NAME` is NUL-terminated.
    let _ = unsafe {
        tikv_jemalloc_sys::mallctl(
            NAME.as_ptr().cast(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            0,
        )
    };
}

#[cfg(test)]
mod tests {
    #[mz_ore::test]
    fn stats_count_freed_memory_in_thread_caches() {
        const SIZE: usize = 16 << 10;
        drop(std::hint::black_box(vec![vec![1u8; SIZE]; 8]));
        let summary = super::cached_summary();
        let cached: usize = summary
            .split_once("of which ")
            .and_then(|(_, rest)| rest.split_once(' '))
            .and_then(|(bytes, _)| bytes.parse().ok())
            .expect("summary reports the thread caches");
        assert!(cached >= SIZE, "{summary}");
    }
}
