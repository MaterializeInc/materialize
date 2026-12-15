// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Tracks how far a Spanner database is ahead of the source that reads it.
//!
//! One worker probes the database once per `timestamp_interval` and reports
//! the first timestamp the database has not committed at yet as the upstream
//! frontier, which is also what real-time recency waits for. It also reports
//! the timestamp each export has durably committed. The other workers report
//! zeros, because statistics summarize to null unless every worker reports.
//!
//! `offset_committed` starts where the stream resumes. Left at 0 until the
//! first resume upper arrives, it would report the whole Unix epoch as lag
//! for as long as a snapshot takes.

use std::collections::BTreeMap;

use futures::StreamExt;
use mz_ore::future::InTask;
use mz_repr::GlobalId;
use mz_spanner_util::inspect::strong_read_timestamp;
use mz_spanner_util::timestamp::CommitTimestamp;
use mz_storage_types::connections::spanner::SpannerConnection;
use mz_storage_types::sources::MzOffset;
use mz_timely_util::builder_async::{OperatorBuilder as AsyncOperatorBuilder, PressOnDropButton};
use timely::container::CapacityContainerBuilder;
use timely::dataflow::operators::vec::Map;
use timely::dataflow::{Scope, StreamVec};
use timely::progress::Antichain;

use crate::source::spanner::{ReplicationError, SourceOutputInfo, TransientError};
use crate::source::types::{Probe, ResumeUppers};
use crate::source::{RawSourceCreationConfig, probe};

static PROGRESS_WORKER: &str = "progress";

pub(crate) fn render<'scope>(
    scope: Scope<'scope, MzOffset>,
    config: RawSourceCreationConfig,
    connection: SpannerConnection,
    outputs: BTreeMap<GlobalId, SourceOutputInfo>,
    committed_uppers: impl futures::Stream<Item = ResumeUppers<MzOffset>> + 'static,
) -> (
    StreamVec<'scope, MzOffset, ReplicationError>,
    StreamVec<'scope, MzOffset, Probe<MzOffset>>,
    PressOnDropButton,
) {
    let op_name = format!("SpannerProgress({})", config.id);
    let mut builder = AsyncOperatorBuilder::new(op_name, scope);

    let (probe_output, probe_stream) = builder.new_output::<CapacityContainerBuilder<_>>();

    let (button, transient_errors) = builder.build_fallible::<TransientError, _>(move |caps| {
        Box::pin(async move {
            let [probe_cap]: &mut [_; 1] = caps.try_into().unwrap();

            if !config.responsible_for(PROGRESS_WORKER) {
                for stat in config.statistics.values() {
                    stat.set_offset_known(0);
                    stat.set_offset_committed(0);
                }
                return Ok(());
            }

            let client = connection.connect(&config.config, InTask::Yes).await?;

            let upstream_frontier = async || {
                Ok::<_, TransientError>(strong_read_timestamp(&client).await?.step_forward())
            };

            let known = upstream_frontier().await?;
            let seeded = outputs
                .values()
                .filter_map(|output| output.stream_start())
                .min()
                .unwrap_or(known)
                .min(known);
            for stat in config.statistics.values() {
                stat.set_offset_known(known.micros());
                stat.set_offset_committed(seeded.micros());
            }

            let timestamp_interval = config.timestamp_interval;
            let mut probe_ticker = probe::Ticker::new(move || timestamp_interval, config.now_fn);
            let mut committed_uppers = std::pin::pin!(committed_uppers);

            loop {
                tokio::select! {
                    probe_ts = probe_ticker.tick() => {
                        let known = upstream_frontier().await?;
                        for stat in config.statistics.values() {
                            stat.set_offset_known(known.micros());
                        }
                        let probe = Probe {
                            probe_ts,
                            upstream_frontier: Antichain::from_elem(MzOffset::from(known)),
                        };
                        probe_output.give(&probe_cap[0], probe);
                    },
                    Some(uppers) = committed_uppers.next() => {
                        for (id, upper) in &uppers.exports {
                            let stat = config.statistics.get(id);
                            if let (Some(upper), Some(stat)) = (upper.as_option(), stat) {
                                let committed = CommitTimestamp::from(*upper).max(seeded);
                                stat.set_offset_committed(committed.micros());
                            }
                        }
                    }
                }
            }
        })
    });

    let error_stream = transient_errors.map(ReplicationError::Transient);

    (error_stream, probe_stream, button.press_on_drop())
}
