// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository, or online at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Integration with the Antithesis testing platform.
//!
//! Every function and macro here is a no-op unless the `antithesis` feature is
//! enabled, which only the Antithesis build flavor does. With the feature on,
//! panics, halts and logged soft assertions are reported to Antithesis as
//! properties, so the existing assertion corpus becomes test properties
//! without changes at each site.

/// Re-export of the SDK for the assertion macros below.
#[doc(hidden)]
#[cfg(feature = "antithesis")]
pub use antithesis_sdk as sdk;

/// Asserts that this point is never reached.
///
/// `$message` must be a `&'static str` constant unique to the call site:
/// Antithesis catalogs assertions by message at build time. `$details` is a
/// reference to a `serde::Serialize` value. Without the `antithesis` feature
/// this only evaluates its arguments.
#[cfg(feature = "antithesis")]
#[macro_export]
macro_rules! antithesis_unreachable {
    ($message:expr, $details:expr) => {
        $crate::antithesis::sdk::assert_unreachable!($message, $details)
    };
}

/// Asserts that this point is never reached.
///
/// `$message` must be a `&'static str` constant unique to the call site:
/// Antithesis catalogs assertions by message at build time. `$details` is a
/// reference to a `serde::Serialize` value. Without the `antithesis` feature
/// this only evaluates its arguments.
#[cfg(not(feature = "antithesis"))]
#[macro_export]
macro_rules! antithesis_unreachable {
    ($message:expr, $details:expr) => {{
        let _ = ($message, $details);
    }};
}

/// Initializes the SDK, which registers every assertion compiled into the
/// binary with Antithesis. An assertion that is registered and never reached
/// is reported as passing, so call this early in `main`.
pub fn init() {
    #[cfg(feature = "antithesis")]
    antithesis_sdk::antithesis_init();
}

/// A panic or halt the system produces by design: its cause is outside the
/// process, and a restart is the intended recovery.
#[derive(Debug)]
pub struct Designed {
    /// Substrings that must all occur in the message.
    pub matches: &'static [&'static str],
    /// Why a correct system exits with this message.
    pub reason: &'static str,
}

impl Designed {
    fn matches(&self, message: &str) -> bool {
        self.matches.iter().all(|m| message.contains(m))
    }
}

/// The reviewed list of designed panics. Every other panic is reported as a
/// failed property.
pub const DESIGNED_PANICS: &[Designed] = &[
    Designed {
        matches: &["Fence(Epoch {"],
        reason: "another environmentd opened the durable catalog at a higher epoch, \
                 which fences this one out",
    },
    Designed {
        matches: &["current catalog epoch", "fenced by new catalog epoch"],
        reason: "the same epoch fence, as environmentd prints it for a fatal error",
    },
    Designed {
        matches: &[
            "could not fetch batch part",
            "has been expired out of state",
        ],
        reason: "a fetch found its blob deleted and refreshed state shows the leasing \
                 reader expired",
    },
];

/// The reviewed list of designed halts. A halt that matches no entry and no
/// [`KnownHaltBug`] is reported as a failed property, so a new `halt!` site is
/// a finding until it is reviewed and added here.
///
/// An entry must name a cause outside the process. A designed halt that
/// repeats in a loop is still a bug, which a workload has to catch from the
/// restart history.
pub const DESIGNED_HALTS: &[Designed] = &[
    Designed {
        matches: &["fenced by envd @"],
        reason: "a newer environmentd (a restart or a promoted generation) took over \
                 the critical since handles of the storage collections",
    },
    Designed {
        matches: &["fenced by another process @"],
        reason: "a newer environmentd took over the txn-wal shard",
    },
    Designed {
        matches: &["fenced out old deployment; rebooting as leader"],
        reason: "0dt promotion: the read-only generation fenced the leader and reboots \
                 to run as leader",
    },
    Designed {
        matches: &["has been promoted; halting"],
        reason: "0dt: another process of this deployment generation was promoted, so \
                 this read-only process leaves the restart to Kubernetes",
    },
    Designed {
        matches: &["has been expired out of state"],
        reason: "a fetch found its blob deleted and refreshed state shows the leasing \
                 reader expired",
    },
    Designed {
        matches: &["after the reader has expired"],
        reason: "a listen saw its reader expire, because the process failed to \
                 heartbeat it within the lease duration",
    },
    Designed {
        matches: &["the shard has been tombstoned"],
        reason: "a fetch found its blob deleted because the collection was dropped \
                 concurrently",
    },
    Designed {
        matches: &["after the shard was tombstoned"],
        reason: "a listen outlived the collection, which was dropped concurrently",
    },
    Designed {
        matches: &[
            "cannot serve requested as_of",
            "Since(Antichain { elements: [] })",
        ],
        reason: "a dataflow imported a collection whose shard was finalized because \
                 the collection was dropped concurrently",
    },
    Designed {
        matches: &["timely communication error:"],
        reason: "a peer process of the same replica died, and replica processes share \
                 fate; the peer reports its own cause",
    },
    Designed {
        matches: &["code at version", "cannot read data with version"],
        reason: "during an upgrade an older generation reads persist state that the \
                 newer version already wrote",
    },
    Designed {
        matches: &["in orchestrator >= next ID"],
        reason: "a competing environmentd of the same generation created replicas",
    },
    Designed {
        matches: &["new instance configuration not compatible"],
        reason: "a reconnecting controller sent an instance configuration this replica \
                 cannot adopt in place, and a fresh process is the designed way to adopt it",
    },
    Designed {
        matches: &["txns-shard write reached attempt limit"],
        reason: "another writer kept moving the txns shard upper, which happens when a \
                 promoted generation writes before this process observes its fencing",
    },
];

/// A halt that indicates an open bug. Each gets its own property, so a new
/// finding is not hidden behind a known one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnownHaltBug {
    /// A dataflow import's as_of is behind a live collection's since (PER-49,
    /// CPU-228, CPU-203).
    AsOfNotReadable,
}

/// How a panic or halt message is classified.
#[derive(Debug, PartialEq, Eq)]
pub enum ExitClass {
    /// Matches a designed entry, carrying its reason.
    Designed(&'static str),
    /// Indicates an open bug.
    KnownBug(KnownHaltBug),
    /// Matches neither.
    Unexpected,
}

/// Classifies a panic message against [`DESIGNED_PANICS`].
pub fn classify_panic(message: &str) -> ExitClass {
    match DESIGNED_PANICS.iter().find(|d| d.matches(message)) {
        Some(designed) => ExitClass::Designed(designed.reason),
        None => ExitClass::Unexpected,
    }
}

/// Classifies a formatted halt message. [`DESIGNED_HALTS`] is checked first,
/// so a designed special case of a known-bug message wins.
pub fn classify_halt(message: &str) -> ExitClass {
    if let Some(designed) = DESIGNED_HALTS.iter().find(|d| d.matches(message)) {
        ExitClass::Designed(designed.reason)
    } else if message.contains("cannot serve requested as_of") {
        ExitClass::KnownBug(KnownHaltBug::AsOfNotReadable)
    } else {
        ExitClass::Unexpected
    }
}

/// Reports a panic that is about to end the process, and returns whether it
/// is designed. A designed panic is not reported.
pub fn report_panic(location: &str, message: &str) -> bool {
    let class = classify_panic(message);
    #[cfg(feature = "antithesis")]
    if class == ExitClass::Unexpected {
        let details = sdk::serde_json::json!({"location": location, "message": message});
        sdk::assert_unreachable!("Materialize process panicked", &details);
    }
    #[cfg(not(feature = "antithesis"))]
    let _ = location;
    matches!(class, ExitClass::Designed(_))
}

/// Reports a halt that is about to end the process. A designed halt is not
/// reported.
pub fn report_halt(location: &str, message: &str) {
    #[cfg(feature = "antithesis")]
    {
        let details = sdk::serde_json::json!({"location": location, "message": message});
        match classify_halt(message) {
            ExitClass::Designed(_) => {}
            ExitClass::KnownBug(KnownHaltBug::AsOfNotReadable) => sdk::assert_unreachable!(
                "Materialize process halted because a live collection cannot serve a \
                 dataflow's as_of (known: PER-49, CPU-228, CPU-203)",
                &details
            ),
            ExitClass::Unexpected => sdk::assert_unreachable!(
                "Materialize process halted for an unexpected reason",
                &details
            ),
        }
    }
    #[cfg(not(feature = "antithesis"))]
    let _ = (location, message);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One message per `halt!` site, formatted as the site formats it.
    #[crate::test]
    fn halt_classification() {
        let designed = [
            "fenced by envd @ Some(Epoch(3)). ours = 2",
            "fenced by envd @ Ok(Some(PersistEpoch(Some(4)))). ours = Some(3)",
            "fenced by another process @ [1, 2]. ours = [0, 1]",
            "fenced out old deployment; rebooting as leader",
            "restarted in place, but deployment generation 4 has been promoted; halting",
            "deployment generation 4 has been promoted; halting",
            "could not fetch batch part k: reader r1 has been expired out of state; the \
             process likely failed to heartbeat it within the lease duration",
            "unhandled error in compute_import: could not fetch batch part k: reader r1 has \
             been expired out of state; the process likely failed to heartbeat it",
            "Listen on s1 received a batch [1] advanced past the listen frontier [2] after the \
             reader has expired. This can happen in exceptional cases",
            "could not fetch batch part k: reader r1: the shard has been tombstoned, which \
             removes every reader",
            "Listen on s1 received a batch [1] advanced past the listen frontier [2] after the \
             shard was tombstoned",
            "unhandled error in compute_import: compute_import u5: s1 cannot serve requested \
             as_of Antichain { elements: [7] }: Since(Antichain { elements: [] })",
            "timely communication error: reading data: connection reset",
            "code at version 26.45.1 cannot read data with version 26.46.0",
            "found replica ID (u4) in orchestrator >= next ID (u4)",
            "new instance configuration not compatible with existing instance \
             configuration:\na\nvs\nb",
            "txns-shard write reached attempt limit 8 after 8 conflicts, rebuilding",
        ];
        for message in designed {
            assert!(
                matches!(classify_halt(message), ExitClass::Designed(_)),
                "{message}"
            );
        }
        assert_eq!(
            classify_halt(
                "unhandled error in compute_import: compute_import u5: s1 cannot serve \
                 requested as_of Antichain { elements: [7] }: Since(Antichain { elements: [9] })"
            ),
            ExitClass::KnownBug(KnownHaltBug::AsOfNotReadable),
        );
        let unexpected = [
            "group committer terminated before a table registration could be submitted",
            "group committer terminated with a table forget outstanding",
            "dependency since frontier is empty while dependent upper is not empty \
             (dependent id=u3, write_frontier=[5], dependency_read_holds=[]), this indicates \
             concurrent deletion of a collection",
            "a halt site nobody reviewed",
        ];
        for message in unexpected {
            assert_eq!(classify_halt(message), ExitClass::Unexpected, "{message}");
        }
    }

    /// One message per designed panic, formatted as its site formats it.
    #[crate::test]
    fn panic_classification() {
        let designed = [
            "failed to initialize storage_controller: \
             Durable(Fence(Epoch { current_epoch: 6, fence_epoch: 7 }))",
            "environmentd: fatal: failed to open catalog: \
             current catalog epoch 6 fenced by new catalog epoch 7",
            "could not fetch batch part k: reader r1 has been expired out of state; \
             the process likely failed to heartbeat it within the lease duration",
        ];
        for message in designed {
            assert!(
                matches!(classify_panic(message), ExitClass::Designed(_)),
                "{message}"
            );
        }
        let unexpected = [
            "txns shard should not be closed",
            "environmentd: fatal: current catalog deployment generation 3 fenced by new \
             catalog epoch 4",
            "could not fetch batch part k: reader r1 is still present in state (Some(..)); \
             a missing blob despite a live lease indicates a GC bug",
        ];
        for message in unexpected {
            assert_eq!(classify_panic(message), ExitClass::Unexpected, "{message}");
        }
    }
}
