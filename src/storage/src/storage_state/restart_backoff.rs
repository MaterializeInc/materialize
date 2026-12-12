// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Backoff for restarting sources and sinks that keep halting.

use std::collections::BTreeMap;
use std::time::Duration;

use mz_repr::GlobalId;
use tokio::time::Instant;

/// The longest delay the backoff reaches, whatever cap is configured.
const MAX_DELAY: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, Default)]
pub(super) struct RestartBackoff {
    /// Per object, the delay of its latest restart and when that restart was due.
    restarts: BTreeMap<GlobalId, (Duration, Instant)>,
}

impl RestartBackoff {
    /// Returns how long to defer restarting `id`, whose halt arrived at `now`. That is `base` less
    /// than a delay doubling from `base` up to `max` while `id` halts within `max` of a restart.
    /// `max` counts as at most [`MAX_DELAY`].
    pub(super) fn halt(
        &mut self,
        id: GlobalId,
        now: Instant,
        base: Duration,
        max: Duration,
    ) -> Duration {
        let max = max.min(MAX_DELAY);
        if max <= base {
            return Duration::ZERO;
        }
        // NOTE: This is also what forgets dropped objects.
        self.restarts
            .retain(|_, (_, due)| now.saturating_duration_since(*due) < max);
        let delay = match self.restarts.get(&id) {
            Some((delay, _)) => delay.saturating_mul(2).min(max).max(base),
            None => base,
        };
        self.restarts.insert(id, (delay, now + delay));
        // NOTE: The health operator already waited `base`, which lets a halting source commit its
        // definite error before the teardown (`test/pg-cdc/max-slot-wal-keep-size.td`). An
        // `error_handler` restart skipped that wait, so it waits `base` less in total.
        delay.saturating_sub(base)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test]
    fn test_restart_backoff() {
        let secs = Duration::from_secs;
        let (id, other, base, max) = (GlobalId::User(1), GlobalId::User(2), secs(5), secs(30));
        let mut backoff = RestartBackoff::default();

        // Each restart halts again as soon as it is issued, and that halt arrives `base` later.
        let mut now = Instant::now();
        let mut delays = vec![];
        for _ in 0..5 {
            let delay = backoff.halt(id, now, base, max);
            delays.push(delay);
            now += delay + base;
        }
        assert_eq!(delays, [0, 5, 15, 25, 25].map(secs), "doubles up to max");
        assert_eq!(backoff.halt(id, now, base, base), secs(0), "off");
        assert_eq!(backoff.halt(other, now, base, max), secs(0), "per object");

        now += max + base;
        assert_eq!(backoff.halt(id, now, base, max), secs(0), "starts over");
        assert_eq!(backoff.restarts.len(), 1, "forgets idle objects");

        for _ in 0..10 {
            now += backoff.halt(id, now, base, secs(3600)) + base;
        }
        let delay = backoff.halt(id, now, base, secs(3600));
        assert_eq!(delay, MAX_DELAY - base, "stops at the limit");
    }
}
