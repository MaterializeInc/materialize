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

#[derive(Debug, Default)]
pub(super) struct RestartBackoff {
    /// Per object, the delay of its latest restart and when that restart was due.
    restarts: BTreeMap<GlobalId, (Duration, Instant)>,
}

impl RestartBackoff {
    /// Returns the delay before restarting `id`, which halted at `now`. It doubles from `base` up
    /// to `max` while `id` halts within `max` of its last restart.
    pub(super) fn halt(
        &mut self,
        id: GlobalId,
        now: Instant,
        base: Duration,
        max: Duration,
    ) -> Duration {
        // NOTE: This is also what forgets dropped objects.
        self.restarts
            .retain(|_, (_, due)| now.saturating_duration_since(*due) < max);
        let delay = match self.restarts.get(&id) {
            Some((delay, _)) => delay.saturating_mul(2).min(max).max(base),
            None => base,
        };
        self.restarts.insert(id, (delay, now + delay));
        delay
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

        // Each restart halts again as soon as it is issued.
        let mut now = Instant::now();
        let mut delays = vec![];
        for _ in 0..5 {
            let delay = backoff.halt(id, now, base, max);
            delays.push(delay);
            now += delay;
        }
        assert_eq!(delays, [5, 10, 20, 30, 30].map(secs), "doubles up to max");
        assert_eq!(backoff.halt(other, now, base, max), base, "per object");

        now += max + base;
        assert_eq!(backoff.halt(id, now, base, max), base, "starts over");
        assert_eq!(backoff.restarts.len(), 1, "forgets idle objects");
    }
}
