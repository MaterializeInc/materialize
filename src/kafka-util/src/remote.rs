// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Experimental remote Kafka source reader. Only for isolated development clusters.
//!
//! Each connection to the service owns one native consumer. The caller owns
//! partition assignment and progress. A lost RPC session invalidates the consumer;
//! it must be recreated from the caller's durable resume frontier.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use bincode::Options;
use rdkafka::consumer::base_consumer::PartitionQueue;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext};
use rdkafka::message::{Header, Headers, Timestamp};
use rdkafka::{ClientContext, Message, Offset, TopicPartitionList};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex as AsyncMutex;

use crate::client::{GetPartitionsError, get_partitions};

const VERSION: u32 = 1;
const MAX_FRAME: usize = 64 * 1024 * 1024;
const BATCH_BYTES: u64 = 1024 * 1024;
const BATCH_RECORDS: usize = 4096;
const MAX_SESSIONS: usize = 256;
// Bounds the time a wedged or disconnected worker can stall an operator.
const RPC_TIMEOUT: Duration = Duration::from_secs(120);

/// An owned record without pointers to native objects.
#[derive(Serialize, Deserialize)]
pub struct RemoteMessage {
    topic: String,
    partition: i32,
    offset: i64,
    timestamp: RemoteTimestamp,
    key: Option<Vec<u8>>,
    payload: Option<Vec<u8>>,
    headers: Option<RemoteHeaders>,
}

#[derive(Serialize, Deserialize)]
enum RemoteTimestamp {
    NotAvailable,
    CreateTime(i64),
    LogAppendTime(i64),
}

/// Headers are ordered and can contain duplicate keys and null values.
#[derive(Serialize, Deserialize)]
pub struct RemoteHeaders(Vec<(String, Option<Vec<u8>>)>);

impl Headers for RemoteHeaders {
    fn count(&self) -> usize {
        self.0.len()
    }

    fn try_get(&self, idx: usize) -> Option<Header<'_, &[u8]>> {
        self.0.get(idx).map(|(key, value)| Header {
            key,
            value: value.as_deref(),
        })
    }
}

impl Message for RemoteMessage {
    type Headers = RemoteHeaders;

    fn key(&self) -> Option<&[u8]> {
        self.key.as_deref()
    }

    fn payload(&self) -> Option<&[u8]> {
        self.payload.as_deref()
    }

    unsafe fn payload_mut(&mut self) -> Option<&mut [u8]> {
        self.payload.as_deref_mut()
    }

    fn topic(&self) -> &str {
        &self.topic
    }

    fn partition(&self) -> i32 {
        self.partition
    }

    fn offset(&self) -> i64 {
        self.offset
    }

    fn timestamp(&self) -> Timestamp {
        match self.timestamp {
            RemoteTimestamp::NotAvailable => Timestamp::NotAvailable,
            RemoteTimestamp::CreateTime(value) => Timestamp::CreateTime(value),
            RemoteTimestamp::LogAppendTime(value) => Timestamp::LogAppendTime(value),
        }
    }

    fn headers(&self) -> Option<&Self::Headers> {
        self.headers.as_ref()
    }
}

impl RemoteMessage {
    fn from_message(msg: &impl Message) -> Self {
        Self {
            topic: msg.topic().to_owned(),
            partition: msg.partition(),
            offset: msg.offset(),
            timestamp: match msg.timestamp() {
                Timestamp::NotAvailable => RemoteTimestamp::NotAvailable,
                Timestamp::CreateTime(value) => RemoteTimestamp::CreateTime(value),
                Timestamp::LogAppendTime(value) => RemoteTimestamp::LogAppendTime(value),
            },
            key: msg.key().map(<[u8]>::to_vec),
            payload: msg.payload().map(<[u8]>::to_vec),
            headers: msg.headers().map(|headers| {
                RemoteHeaders(
                    headers
                        .iter()
                        .map(|h| (h.key.to_owned(), h.value.map(<[u8]>::to_vec)))
                        .collect(),
                )
            }),
        }
    }
}

/// One pull response, whose positions describe records already returned to the caller.
#[derive(Serialize, Deserialize, Default)]
pub struct Batch {
    /// Records in per-partition consumption order.
    pub records: Vec<RemoteMessage>,
    /// Kafka poll errors (not RPC errors).
    pub errors: Vec<String>,
    /// Next consumed offset by partition, including offsets skipped by Kafka.
    pub positions: BTreeMap<i32, i64>,
    /// Latest statistics callback, if any.
    pub statistics: Option<Vec<u8>>,
}

#[derive(Serialize, Deserialize)]
enum Request {
    Open {
        version: u32,
        brokers: String,
        topic: String,
        options: BTreeMap<String, String>,
    },
    Assign {
        partition: i32,
        offset: i64,
    },
    Poll,
    Watermarks {
        high: bool,
        timeout_ms: u64,
    },
    Commit(Vec<(i32, i64)>),
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Ok,
    Batch(Batch),
    Watermarks(BTreeMap<i32, u64>),
    Error {
        message: String,
        topic_missing: bool,
    },
}

/// An RPC failure (a broker error does not invalidate the session).
#[derive(Debug, thiserror::Error)]
pub enum RemoteError {
    /// Kafka rejected an operation.
    #[error("Kafka I/O worker: {0}")]
    Broker(String),
    /// The configured topic does not exist.
    #[error("Topic does not exist")]
    TopicDoesNotExist,
    /// The connection has failed or the peer sent an invalid response.
    #[error("Kafka I/O session failed: {0:#}")]
    Session(#[source] anyhow::Error),
}

fn codec() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(u64::try_from(MAX_FRAME).expect("frame size fits"))
        .reject_trailing_bytes()
}

fn serialize<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = codec().serialize(value)?;
    ensure!(bytes.len() <= MAX_FRAME, "frame too large");
    Ok(bytes)
}

fn deserialize<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    Ok(codec().deserialize(bytes)?)
}

fn frame_length(len: u32) -> Result<usize> {
    let len = usize::try_from(len)?;
    ensure!(len > 0 && len <= MAX_FRAME, "invalid frame length {len}");
    Ok(len)
}

fn read_frame<T: DeserializeOwned>(stream: &mut TcpStream) -> Result<T> {
    let mut len = [0; 4];
    stream.read_exact(&mut len)?;
    let mut bytes = vec![0; frame_length(u32::from_be_bytes(len))?];
    stream.read_exact(&mut bytes)?;
    deserialize(&bytes)
}

fn write_frame<T: Serialize>(stream: &mut TcpStream, value: &T) -> Result<()> {
    let bytes = serialize(value)?;
    stream.write_all(&u32::try_from(bytes.len())?.to_be_bytes())?;
    stream.write_all(&bytes)?;
    Ok(())
}

/// One remote consumer session. Requests are serialized against the same socket.
pub struct RemoteConsumer {
    stream: AsyncMutex<Option<tokio::net::TcpStream>>,
    topic: String,
    assigned: AsyncMutex<BTreeMap<i32, i64>>,
}

impl RemoteConsumer {
    /// Opens a session. Configuration is intentionally restricted to the lab's
    /// configured broker list and non-secret consumer tuning options.
    pub async fn connect(
        addr: &str,
        brokers: String,
        topic: String,
        options: BTreeMap<String, String>,
    ) -> Result<Self, RemoteError> {
        let stream = tokio::time::timeout(RPC_TIMEOUT, tokio::net::TcpStream::connect(addr))
            .await
            .context("connecting to Kafka I/O worker")
            .and_then(|s| Ok(s?))
            .map_err(RemoteError::Session)?;
        stream
            .set_nodelay(true)
            .map_err(|e| RemoteError::Session(e.into()))?;
        let client = Self {
            stream: AsyncMutex::new(Some(stream)),
            topic: topic.clone(),
            assigned: AsyncMutex::new(BTreeMap::new()),
        };
        client
            .expect_ok(Request::Open {
                version: VERSION,
                brokers,
                topic,
                options,
            })
            .await?;
        Ok(client)
    }

    async fn call(&self, request: Request) -> Result<Reply, RemoteError> {
        let mut slot = self.stream.lock().await;
        // Cancellation or an incomplete read destroys the session rather than
        // leaving an old response on the stream for the next operation.
        let mut stream = slot
            .take()
            .ok_or_else(|| RemoteError::Session(anyhow!("session is closed")))?;
        let result = tokio::time::timeout(RPC_TIMEOUT, async {
            let bytes = serialize(&request)?;
            stream.write_u32(u32::try_from(bytes.len())?).await?;
            stream.write_all(&bytes).await?;
            let len = frame_length(stream.read_u32().await?)?;
            let mut bytes = vec![0; len];
            stream.read_exact(&mut bytes).await?;
            deserialize::<Reply>(&bytes)
        })
        .await
        .context("RPC deadline exceeded")
        .and_then(|r| r)
        .map_err(RemoteError::Session)?;
        *slot = Some(stream);
        match result {
            Reply::Error {
                message,
                topic_missing: false,
            } => Err(RemoteError::Broker(message)),
            Reply::Error {
                topic_missing: true,
                ..
            } => Err(RemoteError::TopicDoesNotExist),
            other => Ok(other),
        }
    }

    async fn fail<T>(&self, reason: &str) -> Result<T, RemoteError> {
        *self.stream.lock().await = None;
        Err(RemoteError::Session(anyhow!(reason.to_owned())))
    }

    async fn expect_ok(&self, request: Request) -> Result<(), RemoteError> {
        match self.call(request).await? {
            Reply::Ok => Ok(()),
            _ => self.fail("unexpected reply").await,
        }
    }

    /// Adds a partition at an explicit nonnegative offset.
    pub async fn assign(&self, partition: i32, offset: i64) -> Result<(), RemoteError> {
        let mut assigned = self.assigned.lock().await;
        if partition < 0 || offset < 0 || assigned.contains_key(&partition) {
            return self.fail("invalid or duplicate assignment").await;
        }
        self.expect_ok(Request::Assign { partition, offset })
            .await?;
        assigned.insert(partition, offset);
        Ok(())
    }

    /// Pulls a bounded batch. No unsolicited records accumulate on the RPC channel.
    pub async fn poll(&self) -> Result<Batch, RemoteError> {
        let assigned = self.assigned.lock().await;
        let Reply::Batch(batch) = self.call(Request::Poll).await? else {
            return self.fail("unexpected poll reply").await;
        };
        if batch.records.len() > BATCH_RECORDS
            || batch.records.iter().any(|record| {
                record.topic() != self.topic
                    || record.offset() < 0
                    || record.offset() == i64::MAX
                    || !assigned.contains_key(&record.partition())
            })
            || batch
                .positions
                .iter()
                .any(|(p, offset)| *offset < 0 || !assigned.contains_key(p))
        {
            return self.fail("invalid poll response").await;
        }
        Ok(batch)
    }

    /// Fetches current partition low or high watermarks.
    pub async fn watermarks(
        &self,
        high: bool,
        timeout: Duration,
    ) -> Result<BTreeMap<i32, u64>, RemoteError> {
        let timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        let Reply::Watermarks(result) = self.call(Request::Watermarks { high, timeout_ms }).await?
        else {
            return self.fail("unexpected watermark reply").await;
        };
        if result.is_empty()
            || result
                .iter()
                .any(|(p, offset)| *p < 0 || i64::try_from(*offset).is_err())
        {
            return self.fail("invalid partition watermarks").await;
        }
        Ok(result)
    }

    /// Commits offsets supplied by the caller (never advances based on polling).
    pub async fn commit(&self, offsets: Vec<(i32, i64)>) -> Result<(), RemoteError> {
        self.expect_ok(Request::Commit(offsets)).await
    }
}

#[derive(Default)]
struct WorkerContext {
    statistics: Mutex<Option<Vec<u8>>>,
}

impl ClientContext for WorkerContext {
    fn stats_raw(&self, bytes: &[u8]) {
        if bytes.len() <= 1024 * 1024 {
            *self.statistics.lock().expect("stats mutex poisoned") = Some(bytes.to_vec());
        }
    }
}
impl ConsumerContext for WorkerContext {}

struct Worker {
    consumer: Arc<BaseConsumer<WorkerContext>>,
    topic: String,
    queues: BTreeMap<i32, PartitionQueue<WorkerContext>>,
    next_queue: usize,
}

impl Worker {
    fn open(brokers: &str, topic: String, options: BTreeMap<String, String>) -> Result<Self> {
        ensure!(!topic.is_empty() && !topic.contains('\0'), "invalid topic");
        let mut config =
            crate::client::create_new_client_config(tracing::Level::INFO, Default::default());
        for (key, value) in options {
            // Never accept arbitrary native configuration (e.g. plugin loading
            // or credential file paths) from a remote caller.
            ensure!(
                matches!(
                    key.as_str(),
                    "group.id"
                        | "client.id"
                        | "topic.metadata.refresh.interval.ms"
                        | "fetch.message.max.bytes"
                        | "fetch.max.bytes"
                        | "queued.max.messages.kbytes"
                        | "receive.message.max.bytes"
                        | "socket.timeout.ms"
                        | "socket.connection.setup.timeout.ms"
                        | "socket.keepalive.enable"
                        | "retry.backoff.ms"
                        | "retry.backoff.max.ms"
                        | "reconnect.backoff.ms"
                        | "reconnect.backoff.max.ms"
                ),
                "unsupported remote client option: {key}"
            );
            ensure!(!value.contains('\0'), "invalid remote client option");
            config.set(key, value);
        }
        config
            .set("bootstrap.servers", brokers)
            .set("security.protocol", "PLAINTEXT")
            .set("allow.auto.create.topics", "false")
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .set("statistics.interval.ms", "1000");
        if config.get("group.id").is_none() {
            config.set("group.id", "mz-kafka-io-metadata");
        }
        let consumer: BaseConsumer<WorkerContext> =
            crate::client::create_with_context(&config, WorkerContext::default())?;
        Ok(Self {
            consumer: Arc::new(consumer),
            topic,
            queues: BTreeMap::new(),
            next_queue: 0,
        })
    }

    fn assign(&mut self, partition: i32, offset: i64) -> Result<()> {
        ensure!(
            partition >= 0 && offset >= 0 && !self.queues.contains_key(&partition),
            "invalid assignment"
        );
        if self.queues.is_empty() {
            // Explicit assignment before a consumer knows the topic can leave
            // split queues waiting for the next periodic metadata refresh.
            get_partitions(self.consumer.client(), &self.topic, Duration::from_secs(10))?;
        }
        let mut assignments = self.consumer.assignment()?;
        assignments.add_partition_offset(&self.topic, partition, Offset::Offset(offset))?;
        self.consumer.assign(&assignments)?;
        // librdkafka invalidates previously split queues on assign.
        let mut queues = BTreeMap::new();
        for p in assignments.elements_for_topic(&self.topic) {
            let pid = p.partition();
            let queue = self
                .consumer
                .split_partition_queue(&self.topic, pid)
                .ok_or_else(|| anyhow!("could not split partition {pid}"))?;
            queues.insert(pid, queue);
        }
        self.queues = queues;
        Ok(())
    }

    fn poll(&mut self) -> Result<Batch> {
        let mut batch = Batch::default();
        let mut bytes = 0;
        let mut remaining = BATCH_RECORDS;
        // Drive the main queue (statistics/errors and records racing with split).
        for _ in 0..BATCH_RECORDS {
            let Some(result) = self.consumer.poll(Duration::ZERO) else {
                break;
            };
            remaining -= 1;
            match result {
                Ok(msg) => {
                    let record = RemoteMessage::from_message(&msg);
                    bytes += codec().serialized_size(&record)?;
                    batch.records.push(record);
                }
                Err(e) => batch.errors.push(e.to_string()),
            }
            if bytes >= BATCH_BYTES {
                break;
            }
        }

        let queues = self.queues.values().collect::<Vec<_>>();
        let mut empty = 0;
        while remaining > 0 && bytes < BATCH_BYTES && empty < queues.len() {
            let queue = queues[self.next_queue % queues.len()];
            self.next_queue = (self.next_queue + 1) % queues.len();
            match queue.poll(Duration::ZERO) {
                Some(result) => {
                    remaining -= 1;
                    empty = 0;
                    match result {
                        Ok(msg) => {
                            let record = RemoteMessage::from_message(&msg);
                            bytes += codec().serialized_size(&record)?;
                            batch.records.push(record);
                        }
                        Err(e) => batch.errors.push(e.to_string()),
                    }
                }
                None => empty += 1,
            }
        }

        // Do not save an overflowing record for the next response: its offset
        // would already be visible in position(). The last record can exceed
        // the soft byte target. A frame exceeding the hard limit ends the session.
        for p in self.consumer.position()?.elements_for_topic(&self.topic) {
            if let Offset::Offset(offset) = p.offset() {
                batch.positions.insert(p.partition(), offset);
            }
        }
        batch.statistics = self
            .consumer
            .context()
            .statistics
            .lock()
            .expect("stats mutex poisoned")
            .take();
        Ok(batch)
    }

    fn watermarks(
        &self,
        high: bool,
        timeout: Duration,
    ) -> Result<BTreeMap<i32, u64>, GetPartitionsError> {
        let ids = get_partitions(self.consumer.client(), &self.topic, timeout)?;
        let mut requested = TopicPartitionList::with_capacity(ids.len());
        for pid in ids {
            requested.add_partition_offset(
                &self.topic,
                pid,
                if high { Offset::End } else { Offset::Beginning },
            )?;
        }
        let responses = self.consumer.offsets_for_times(requested, timeout)?;
        let mut result = BTreeMap::new();
        for p in responses.elements() {
            let Offset::Offset(offset) = p.offset() else {
                return Err(anyhow!("invalid watermark offset").into());
            };
            let offset = u64::try_from(offset).context("negative watermark")?;
            result.insert(p.partition(), offset);
        }
        Ok(result)
    }

    fn commit(&self, offsets: Vec<(i32, i64)>) -> Result<()> {
        let mut list = TopicPartitionList::new();
        for (partition, offset) in offsets {
            ensure!(partition >= 0 && offset >= 0, "invalid commit offset");
            list.add_partition_offset(&self.topic, partition, Offset::Offset(offset))?;
        }
        Ok(self.consumer.commit(&list, CommitMode::Sync)?)
    }
}

fn broker_error(e: impl std::fmt::Display) -> Reply {
    Reply::Error {
        message: e.to_string(),
        topic_missing: false,
    }
}

fn serve_connection(mut stream: TcpStream, allowed_brokers: &str) -> Result<()> {
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(600)))?;
    stream.set_write_timeout(Some(RPC_TIMEOUT))?;
    let Request::Open {
        version,
        brokers,
        topic,
        options,
    } = read_frame(&mut stream)?
    else {
        bail!("first request must open a consumer");
    };
    if version != VERSION || brokers != allowed_brokers {
        write_frame(
            &mut stream,
            &broker_error("protocol version or bootstrap broker list mismatch"),
        )?;
        bail!("invalid open");
    }
    let mut worker = match Worker::open(&brokers, topic, options) {
        Ok(worker) => worker,
        Err(e) => {
            write_frame(&mut stream, &broker_error(e))?;
            return Ok(());
        }
    };
    write_frame(&mut stream, &Reply::Ok)?;
    loop {
        let request = read_frame(&mut stream)?;
        let reply = match request {
            Request::Open { .. } => bail!("duplicate open"),
            // Assignment and poll errors may occur after consuming native
            // records. Close the session instead of attempting to continue.
            Request::Assign { partition, offset } => {
                worker.assign(partition, offset)?;
                Reply::Ok
            }
            Request::Poll => Reply::Batch(worker.poll()?),
            Request::Commit(offsets) => match worker.commit(offsets) {
                Ok(()) => Reply::Ok,
                Err(e) => broker_error(e),
            },
            Request::Watermarks { high, timeout_ms } => {
                let timeout = Duration::from_millis(timeout_ms.min(30_000));
                match worker.watermarks(high, timeout) {
                    Ok(watermarks) => Reply::Watermarks(watermarks),
                    Err(GetPartitionsError::TopicDoesNotExist) => Reply::Error {
                        message: "topic does not exist".into(),
                        topic_missing: true,
                    },
                    Err(e) => broker_error(e),
                }
            }
        };
        write_frame(&mut stream, &reply)?;
    }
}

/// Runs the development worker. At most MAX_SESSIONS persistent native clients
/// are permitted. Use a separate pod and restricted egress policy.
pub async fn serve(listener: TcpListener, allowed_brokers: String) -> Result<()> {
    listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(listener)?;
    let slots = Arc::new(tokio::sync::Semaphore::new(MAX_SESSIONS));
    loop {
        let (stream, _) = listener.accept().await?;
        let Ok(permit) = Arc::clone(&slots).try_acquire_owned() else {
            drop(stream);
            continue;
        };
        let stream = stream.into_std()?;
        stream.set_nonblocking(false)?;
        let allowed_brokers = allowed_brokers.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            // A dropped or crashed client simply closes its consumer session.
            if let Err(e) = serve_connection(stream, &allowed_brokers) {
                tracing::debug!("Kafka I/O session ended: {e:#}");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_round_trip_preserves_null_and_empty() {
        let record = RemoteMessage {
            topic: "test".into(),
            partition: 2,
            offset: 5,
            timestamp: RemoteTimestamp::NotAvailable,
            key: Some(vec![]),
            payload: None,
            headers: Some(RemoteHeaders(vec![
                ("x".into(), None),
                ("x".into(), Some(vec![])),
                ("x".into(), Some(vec![255])),
            ])),
        };
        let decoded: RemoteMessage = deserialize(&serialize(&record).unwrap()).unwrap();
        assert_eq!(decoded.key(), Some(&[][..]));
        assert_eq!(decoded.payload(), None);
        assert_eq!(decoded.timestamp().to_millis(), None);
        let headers = decoded.headers().unwrap();
        assert_eq!(headers.count(), 3);
        assert_eq!(headers.get(0).value, None);
        assert_eq!(headers.get(1).value, Some(&[][..]));
        assert_eq!(headers.get(2).value, Some(&[255][..]));
    }

    #[test]
    fn rejects_bad_lengths_and_trailing_bytes() {
        assert!(frame_length(0).is_err());
        assert!(frame_length(u32::MAX).is_err());
        let mut bytes = serialize(&Request::Poll).unwrap();
        bytes.push(0);
        assert!(deserialize::<Request>(&bytes).is_err());
    }

    #[tokio::test]
    async fn io_failure_invalidates_session() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let thread = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            assert!(matches!(
                read_frame::<Request>(&mut stream).unwrap(),
                Request::Open { .. }
            ));
            write_frame(&mut stream, &Reply::Ok).unwrap();
            assert!(matches!(
                read_frame::<Request>(&mut stream).unwrap(),
                Request::Poll
            ));
        });
        let client = RemoteConsumer::connect(&addr, "test".into(), "topic".into(), BTreeMap::new())
            .await
            .unwrap();
        assert!(matches!(client.poll().await, Err(RemoteError::Session(_))));
        assert!(matches!(client.poll().await, Err(RemoteError::Session(_))));
        thread.join().unwrap();
    }
}
