// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Opt-in integration test against a dedicated development Kafka cluster.

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::process::{Child, Command};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use mz_kafka_util::client::{create_new_client_config_simple, create_with_context};
use mz_kafka_util::remote::{Batch, RemoteConsumer, RemoteError};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer, DefaultConsumerContext};
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::{BaseProducer, BaseRecord, DefaultProducerContext, Producer};
use rdkafka::{Message, Offset, TopicPartitionList};

struct WorkerProcess(Child);

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl WorkerProcess {
    async fn start(addr: &str, brokers: &str) -> Self {
        let worker = Self(
            Command::new(env!("CARGO_BIN_EXE_persistd"))
                .env("MZ_KAFKA_IO_BIND", addr)
                .env("MZ_KAFKA_IO_BROKERS", brokers)
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while tokio::net::TcpStream::connect(addr).await.is_err() {
            assert!(Instant::now() < deadline, "worker never listened");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        worker
    }
}

const PER_PARTITION: i64 = 2500;

async fn next_nonempty(client: &RemoteConsumer) -> Batch {
    let start = Instant::now();
    loop {
        let batch = client.poll().await.unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "no data from worker, positions {:?}, errors {:?}",
            batch.positions,
            batch.errors
        );
        if !batch.errors.is_empty() {
            eprintln!("poll errors: {:?}", batch.errors);
        }
        if !batch.records.is_empty() {
            return batch;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn check_batch(batch: Batch, next: &mut BTreeMap<i32, i64>, topic: &str) {
    for record in batch.records {
        let partition = record.partition();
        let offset = record.offset();
        let expected = next.get_mut(&partition).unwrap();
        assert_eq!(record.topic(), topic);
        assert_eq!(
            offset, *expected,
            "lost or reordered records in partition {partition}"
        );
        assert_eq!(record.key(), Some(offset.to_be_bytes().as_slice()));
        if offset % 10 == 0 {
            assert_eq!(record.payload(), None);
        } else {
            assert_eq!(record.payload(), Some(&[42; 1024][..]));
        }
        let headers = record.headers().unwrap();
        assert_eq!(headers.count(), 2);
        assert_eq!(headers.get(0).key, "h");
        assert_eq!(headers.get(0).value, None);
        assert_eq!(headers.get(1).value, Some(&[][..]));
        *expected += 1;
    }
    // This topic has no gaps or transactions. Position must not advance past
    // the records that have crossed the boundary.
    for (partition, position) in batch.positions {
        assert_eq!(
            position, next[&partition],
            "position passed an unread record"
        );
    }
}

#[tokio::test]
#[ignore = "requires an isolated Kafka broker and writes a temporary topic"]
async fn source_worker_process_restart() {
    let brokers = std::env::var("MZ_KAFKA_IO_TEST_BROKERS").expect("set lab Kafka broker");
    let suffix = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic = format!("kafka-io-test-{suffix}");
    let group = format!("kafka-io-group-{suffix}");
    let mut config = create_new_client_config_simple();
    config.set("bootstrap.servers", &brokers);
    let admin: AdminClient<_> = create_with_context(&config, DefaultClientContext).unwrap();
    let result = admin
        .create_topics(
            [&NewTopic::new(&topic, 2, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap();
    assert!(result[0].is_ok(), "{result:?}");
    config.set("enable.idempotence", "true");
    let producer: BaseProducer = create_with_context(&config, DefaultProducerContext).unwrap();
    for partition in [0, 1] {
        for offset in 0..PER_PARTITION {
            let key = offset.to_be_bytes();
            let mut message = BaseRecord::<[u8], [u8]>::to(&topic)
                .partition(partition)
                .key(&key)
                .headers(
                    OwnedHeaders::new()
                        .insert(Header::<&[u8]> {
                            key: "h",
                            value: None,
                        })
                        .insert(Header {
                            key: "h",
                            value: Some(&[][..]),
                        }),
                );
            let payload = [42; 1024];
            if offset % 10 != 0 {
                message = message.payload(&payload);
            }
            producer.send(message).unwrap();
        }
    }
    producer.flush(Duration::from_secs(30)).unwrap();

    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let worker = WorkerProcess::start(&addr, &brokers).await;
    let options = BTreeMap::from([("group.id".to_owned(), group.clone())]);
    let reader = RemoteConsumer::connect(&addr, brokers.clone(), topic.clone(), options.clone())
        .await
        .unwrap();
    assert_eq!(
        reader
            .watermarks(false, Duration::from_secs(10))
            .await
            .unwrap(),
        BTreeMap::from([(0, 0), (1, 0)])
    );
    assert_eq!(
        reader
            .watermarks(true, Duration::from_secs(10))
            .await
            .unwrap(),
        BTreeMap::from([
            (0, u64::try_from(PER_PARTITION).unwrap()),
            (1, u64::try_from(PER_PARTITION).unwrap())
        ])
    );
    assert!(
        RemoteConsumer::connect(
            &addr,
            "other-broker:9092".into(),
            topic.clone(),
            options.clone()
        )
        .await
        .is_err()
    );
    assert!(
        RemoteConsumer::connect(
            &addr,
            brokers.clone(),
            topic.clone(),
            BTreeMap::from([("plugin.library.paths".into(), "not-permitted".into())])
        )
        .await
        .is_err()
    );
    for partition in [0, 1] {
        reader.assign(partition, 0).await.unwrap();
    }
    let mut durable = BTreeMap::from([(0, 0), (1, 0)]);
    let first = next_nonempty(&reader).await;
    check_batch(first, &mut durable, &topic);
    reader
        .commit(durable.iter().map(|(&p, &o)| (p, o)).collect())
        .await
        .unwrap();
    eprintln!("durable offsets: {durable:?}");
    // Independently inspect the committed offsets through a native consumer.
    config.set("group.id", &group);
    let inspector: BaseConsumer = create_with_context(&config, DefaultConsumerContext).unwrap();
    let mut partitions = TopicPartitionList::new();
    for partition in [0, 1] {
        partitions.add_partition(&topic, partition);
    }
    let committed = inspector
        .committed_offsets(partitions, Duration::from_secs(10))
        .unwrap();
    for p in committed.elements_for_topic(&topic) {
        assert_eq!(p.offset(), Offset::Offset(durable[&p.partition()]));
    }

    // Read but do not acknowledge another batch. It must be replayed after the
    // worker dies and the caller reopens from its durable offsets.
    let uncommitted = next_nonempty(&reader).await;
    let mut volatile = durable.clone();
    check_batch(uncommitted, &mut volatile, &topic);
    assert_ne!(volatile, durable);
    eprintln!("volatile offsets: {volatile:?}");
    drop(worker);
    assert!(matches!(reader.poll().await, Err(RemoteError::Session(_))));
    drop(reader);

    let _worker = WorkerProcess::start(&addr, &brokers).await;
    let reader = RemoteConsumer::connect(&addr, brokers, topic.clone(), options)
        .await
        .unwrap();
    for (&partition, &offset) in &durable {
        reader.assign(partition, offset).await.unwrap();
    }
    let mut next = durable;
    let mut batches = 0;
    let start = Instant::now();
    while next.values().any(|&offset| offset < PER_PARTITION) {
        check_batch(next_nonempty(&reader).await, &mut next, &topic);
        batches += 1;
        eprintln!("replay positions: {next:?}");
    }
    eprintln!(
        "replayed through {batches} nonempty batches in {:?}",
        start.elapsed()
    );
    assert_eq!(
        next,
        BTreeMap::from([(0, PER_PARTITION), (1, PER_PARTITION)])
    );
    let deleted = admin
        .delete_topics(&[&topic], &AdminOptions::new())
        .await
        .unwrap();
    assert!(deleted[0].is_ok(), "{deleted:?}");
}
