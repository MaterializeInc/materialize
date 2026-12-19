// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Types related to the source ingestion pipeline/framework.

// https://github.com/tokio-rs/prost/issues/237
// #![allow(missing_docs)]

use std::collections::BTreeMap;
use std::fmt::{self, Debug, Display, Formatter};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use differential_dataflow::Collection;
use mz_repr::{Diff, GlobalId, Row};
use mz_storage_types::errors::{DataflowError, DecodeError};
use mz_storage_types::sources::SourceTimestamp;
use mz_timely_util::antichain::AntichainExt;
use mz_timely_util::builder_async::{AsyncOutputHandle, MAX_OUTSTANDING_BYTES, PressOnDropButton};
use pin_project::pin_project;
use serde::{Deserialize, Serialize};
use timely::ContainerBuilder;
use timely::container::PushInto;
use timely::dataflow::operators::Capability;
use timely::dataflow::{Scope, StreamVec};
use timely::progress::{Antichain, Timestamp};
use tokio::sync::Semaphore;
use tokio_util::sync::PollSemaphore;

use crate::healthcheck::{HealthStatusMessage, StatusNamespace};
use crate::source::RawSourceCreationConfig;

/// An update produced by implementors of `SourceRender` that presents an _aggregated_
/// description of the number of _offset_committed_ and _offset_known_ for the given
/// source.
///
/// The aggregate is required to be a 64 bit unsigned integer, whose units are
/// implementation-defined.
#[derive(Clone, Debug)]
pub enum ProgressStatisticsUpdate {
    SteadyState {
        offset_known: u64,
        offset_committed: u64,
    },
    Snapshot {
        records_known: u64,
        records_staged: u64,
    },
}

pub type StackedCollection<'scope, T, D> = Collection<'scope, T, Vec<(D, T, Diff)>>;

/// The durably committed progress of an ingestion, in the source's timestamp type.
///
/// Each value is a complete snapshot, so a consumer that skips values only misses intermediate
/// progress.
#[derive(Clone, Debug, PartialEq)]
pub struct ResumeUppers<T> {
    /// The frontier every export has committed through. `None` while some export has not yet
    /// committed beyond the ingestion's as_of, for example while it snapshots.
    pub source: Option<Antichain<T>>,
    /// The frontier each export has committed through. An export is absent until it commits
    /// beyond the ingestion's as_of.
    // TODO(maz): Report `offset_committed` and `offset_known` from the source pipeline, derived from
    // these frontiers and the probes, so sources only supply their seeds and we can maintain
    // SourceStatistics outside source operators.
    pub exports: BTreeMap<GlobalId, Antichain<T>>,
}

/// Formats as `source={..} exports={id: {..}, ..}`, with `source=pending` while
/// [`ResumeUppers::source`] is `None`.
impl<T: Display + 'static> Display for ResumeUppers<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.source {
            Some(source) => write!(f, "source={}", source.pretty())?,
            None => f.write_str("source=pending")?,
        }
        f.write_str(" exports={")?;
        for (i, (id, upper)) in self.exports.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{id}: {}", upper.pretty())?;
        }
        f.write_str("}")
    }
}

/// Describes a source that can render itself in a timely scope.
pub trait SourceRender {
    type Time: SourceTimestamp;
    const STATUS_NAMESPACE: StatusNamespace;

    /// Renders the source in the provided timely scope.
    ///
    /// The `resume_uppers` stream can be used by the source to observe the progress of the
    /// ingestion. When a frontier appears as [`ResumeUppers::source`] the source implementation
    /// can be certain that future ingestion instances will request to read the external data only
    /// at times beyond that frontier. Therefore, the source implementation can react to this
    /// stream by e.g committing offsets upstream or advancing the LSN of a replication slot. The
    /// [`ResumeUppers::exports`] are what the source reports as each export's `offset_committed`
    /// statistic.
    ///
    /// Rendering a source is expected to return four things.
    ///
    /// First, a source must produce a collection that is produced by the rendered dataflow and
    /// must contain *definite*[^1] data for all times beyond the resumption frontier.
    ///
    /// Second, a source must produce a stream of health status updates.
    ///
    /// Third, a source must produce a probe stream that periodically reports the upstream
    /// frontier. This is used to drive reclocking and mint new bindings.
    ///
    /// Finally, the source is expected to return an opaque token that when dropped will cause the
    /// source to immediately drop all capabilities and advance its frontier to the empty antichain.
    ///
    /// [^1]: <https://github.com/MaterializeInc/materialize/blob/main/doc/developer/design/20210831_correctness.md#describing-definite-data>
    fn render<'scope>(
        self,
        scope: Scope<'scope, Self::Time>,
        config: &RawSourceCreationConfig,
        resume_uppers: impl futures::Stream<Item = ResumeUppers<Self::Time>> + 'static,
        start_signal: impl std::future::Future<Output = ()> + 'static,
    ) -> (
        BTreeMap<
            GlobalId,
            StackedCollection<'scope, Self::Time, Result<SourceMessage, DataflowError>>,
        >,
        StreamVec<'scope, Self::Time, HealthStatusMessage>,
        StreamVec<'scope, Self::Time, Probe<Self::Time>>,
        Vec<PressOnDropButton>,
    );
}

/// Source-agnostic wrapper for messages. Each source must implement a
/// conversion to Message.
#[derive(Debug, Clone)]
pub struct SourceMessage {
    /// The message key
    pub key: Row,
    /// The message value
    pub value: Row,
    /// Additional metadata columns requested by the user
    pub metadata: Row,
}

impl SourceMessage {
    /// Heap-size estimate used to drive fuel accounting in source operators.
    pub fn byte_len(&self) -> usize {
        self.key.byte_len() + self.value.byte_len() + self.metadata.byte_len()
    }
}

/// Heap-size estimate used by source operators to drive `give_fueled` yielding.
///
/// Stack-only values may report `size_of_val(self)`; values with heap-allocated
/// payloads (rows, byte buffers) should include that payload.
pub trait FuelSize {
    fn fuel_size(&self) -> usize;
}

impl FuelSize for SourceMessage {
    fn fuel_size(&self) -> usize {
        self.byte_len()
    }
}

impl FuelSize for Row {
    fn fuel_size(&self) -> usize {
        self.byte_len()
    }
}

impl FuelSize for Vec<u8> {
    fn fuel_size(&self) -> usize {
        self.len()
    }
}

impl FuelSize for bytes::Bytes {
    fn fuel_size(&self) -> usize {
        self.len()
    }
}

impl<T: FuelSize, E: FuelSize> FuelSize for Result<T, E> {
    fn fuel_size(&self) -> usize {
        match self {
            Ok(t) => t.fuel_size(),
            Err(e) => e.fuel_size(),
        }
    }
}

/// Tuples sum the fuel size of their elements. Trivial coordinate fields
/// (output indices, timestamps, diffs) implement `FuelSize` to return their
/// stack size, so an `update.fuel_size()` call charges only the heap-allocated
/// payload like rows or byte buffers.
impl<A: FuelSize, B: FuelSize> FuelSize for (A, B) {
    fn fuel_size(&self) -> usize {
        self.0.fuel_size() + self.1.fuel_size()
    }
}

impl<A: FuelSize, B: FuelSize, C: FuelSize> FuelSize for (A, B, C) {
    fn fuel_size(&self) -> usize {
        self.0.fuel_size() + self.1.fuel_size() + self.2.fuel_size()
    }
}

/// Convenience macro for declaring `FuelSize` on a stack-only type.
macro_rules! impl_fuel_size_stack {
    ($($t:ty),* $(,)?) => {
        $(
            impl FuelSize for $t {
                fn fuel_size(&self) -> usize {
                    std::mem::size_of_val(self)
                }
            }
        )*
    };
}

impl_fuel_size_stack!(
    usize,
    u32,
    u64,
    Diff,
    mz_repr::Timestamp,
    mz_storage_types::sources::MzOffset,
    mz_sql_server_util::cdc::Lsn,
    DataflowError,
);

impl<P, T> FuelSize for mz_timely_util::order::Partitioned<P, T> {
    fn fuel_size(&self) -> usize {
        std::mem::size_of_val(self)
    }
}

/// Output handles of one operator that share a fuel budget, so that the operator yields back to
/// timely once per [`MAX_OUTSTANDING_BYTES`] of its total emission across them.
///
/// [`AsyncOutputHandle::give_fueled`] counts bytes per handle, so an operator with many handles
/// could emit up to the bound on each of them before yielding.
pub struct SharedFuel<T: Timestamp, CB: ContainerBuilder> {
    handles: Vec<AsyncOutputHandle<T, CB>>,
    outstanding_bytes: usize,
    yielded: bool,
}

impl<T: Timestamp, CB: ContainerBuilder> SharedFuel<T, CB> {
    /// Takes ownership of `handles`, which [`Self::give`] addresses by position.
    pub fn new(handles: Vec<AsyncOutputHandle<T, CB>>) -> Self {
        Self {
            handles,
            outstanding_bytes: 0,
            yielded: false,
        }
    }

    /// Returns whether [`Self::give`] yielded since the last call.
    pub fn take_yielded(&mut self) -> bool {
        std::mem::take(&mut self.yielded)
    }

    /// Gives `data` at `cap` to the handle at `index`, charging its [`FuelSize`] against the
    /// shared budget. Yields back to timely and resets the budget once it exceeds
    /// [`MAX_OUTSTANDING_BYTES`].
    ///
    /// # Panics
    ///
    /// Panics if `index` is not the position of a handle passed to [`Self::new`].
    pub async fn give<D>(&mut self, index: usize, cap: &Capability<T>, data: D)
    where
        CB: PushInto<D>,
        D: FuelSize,
    {
        let size = data.fuel_size();
        self.handles[index].give(cap, data);
        if self.charge(size) {
            tokio::task::yield_now().await;
        }
    }

    /// Charges `size`, returning whether the budget was exceeded, in which case it resets.
    fn charge(&mut self, size: usize) -> bool {
        self.outstanding_bytes += size;
        let exceeded = self.outstanding_bytes > MAX_OUTSTANDING_BYTES;
        if exceeded {
            self.outstanding_bytes = 0;
            self.yielded = true;
        }
        exceeded
    }
}

/// The result of probing an upstream system for its write frontier.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Probe<T> {
    /// The timestamp at which this probe was initiated.
    pub probe_ts: mz_repr::Timestamp,
    /// The frontier obtain from the upstream system.
    pub upstream_frontier: Antichain<T>,
}

/// A record produced by a source
#[derive(
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Clone,
    Serialize,
    Deserialize
)]
pub struct SourceOutput<FromTime> {
    /// The record's key (or some empty/default value for sources without the concept of key)
    pub key: Row,
    /// The record's value
    pub value: Row,
    /// Additional metadata columns requested by the user
    pub metadata: Row,
    /// The original timestamp of this message
    pub from_time: FromTime,
}

/// The output of the decoding operator
#[derive(Debug, PartialEq, Eq, Hash, Clone, Serialize, Deserialize)]
pub struct DecodeResult<FromTime> {
    /// The decoded key
    pub key: Option<Result<Row, DecodeError>>,
    /// The decoded value, as well as the the
    /// differential `diff` value for this value, if the value
    /// is present and not and error.
    pub value: Option<Result<Row, DecodeError>>,
    /// Additional metadata requested by the user
    pub metadata: Row,
    /// The original timestamp of this message
    pub from_time: FromTime,
}

#[pin_project]
pub struct SignaledFuture<F> {
    #[pin]
    fut: F,
    semaphore: PollSemaphore,
}

impl<F: Future> SignaledFuture<F> {
    pub fn new(semaphore: Arc<Semaphore>, fut: F) -> Self {
        Self {
            fut,
            semaphore: PollSemaphore::new(semaphore),
        }
    }
}

impl<F: Future> Future for SignaledFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let permit = ready!(this.semaphore.poll_acquire(cx));
        let ret = this.fut.poll(cx);
        drop(permit);
        ret
    }
}

#[cfg(test)]
mod tests {
    use mz_storage_types::sources::MzOffset;

    use super::*;

    #[mz_ore::test]
    fn resume_uppers_display() {
        let offset = |o| Antichain::from_elem(MzOffset::from(o));
        let uppers = ResumeUppers {
            source: Some(offset(10)),
            exports: BTreeMap::from([
                (GlobalId::User(3), offset(30)),
                (GlobalId::User(4), offset(10)),
            ]),
        };
        assert_eq!(
            uppers.to_string(),
            "source={10} exports={u3: {30}, u4: {10}}"
        );

        let pending = ResumeUppers {
            source: None,
            exports: BTreeMap::from([(GlobalId::User(3), Antichain::<MzOffset>::new())]),
        };
        assert_eq!(pending.to_string(), "source=pending exports={u3: {}}");
    }
}

/// Test-only pause point, run before a snapshot emits data of `table`. Configuring `failpoint` as
/// `return(<table name>)` holds the snapshot of that table until the failpoint is deactivated.
/// `return(<table name>:<millis>)` holds it for that long instead, so the snapshot completes in
/// the same dataflow incarnation.
pub(crate) async fn snapshot_failpoint_pause(failpoint: &str, table: &str) {
    let held_since = std::time::Instant::now();
    loop {
        let held = fail::eval(failpoint, |payload| {
            let (paused_table, millis) = payload
                .as_deref()
                .map(|p| p.split_once(':').unwrap_or((p, "")))
                .unwrap_or_default();
            paused_table == table
                && millis.parse::<u64>().map_or(true, |millis| {
                    held_since.elapsed() < Duration::from_millis(millis)
                })
        });
        match held {
            Some(true) => tokio::time::sleep(Duration::from_millis(100)).await,
            _ => break,
        }
    }
}
