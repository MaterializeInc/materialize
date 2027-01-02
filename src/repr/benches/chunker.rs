// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Microbenchmark of `ColumnationChunker` over `Row` keys and values.
//!
//! Each case pushes the same updates through the chunker twice: as `Row`s, which the chunker
//! sorts by their words, and as [`Plain`] rows, which it sorts by comparison. The cases vary
//! how much of a key has to be read to tell it from its neighbors.

use columnation::{Columnation, Region};
use mz_alloc_default as _;
use mz_bench_util::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use mz_repr::{Datum, Row, Timestamp};
use mz_timely_util::columnation::{ColumnationChunker, ColumnationStack, SortWords};
use timely::container::{ContainerBuilder, PushInto};

/// A `Row` without sort words.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Plain(Row);

impl SortWords for Plain {}

#[derive(Default)]
struct PlainRegion(<Row as Columnation>::InnerRegion);

impl Columnation for Plain {
    type InnerRegion = PlainRegion;
}

impl Region for PlainRegion {
    type Item = Plain;

    unsafe fn copy(&mut self, item: &Plain) -> Plain {
        Plain(unsafe { self.0.copy(&item.0) })
    }

    fn clear(&mut self) {
        self.0.clear()
    }

    fn reserve_items<'a, I>(&mut self, items: I)
    where
        Self: 'a,
        I: Iterator<Item = &'a Plain> + Clone,
    {
        self.0.reserve_items(items.map(|item| &item.0))
    }

    fn reserve_regions<'a, I>(&mut self, regions: I)
    where
        Self: 'a,
        I: Iterator<Item = &'a Self> + Clone,
    {
        self.0.reserve_regions(regions.map(|region| &region.0))
    }

    fn heap_size(&self, callback: impl FnMut(usize, usize)) {
        self.0.heap_size(callback)
    }
}

type Update<K> = ((K, K), Timestamp, i64);

const UPDATES: u64 = 1 << 17;
/// The length of the vectors the chunker receives.
const BATCH: usize = 1024;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

fn int(value: u64) -> Datum<'static> {
    Datum::Int64(i64::try_from(value % (1 << 62)).expect("fits"))
}

/// The cases, as a name and the `(key, value)` of the update at a position.
fn cases() -> Vec<(&'static str, Box<dyn Fn(u64, &mut Random) -> (Row, Row)>)> {
    let small = |r: &mut Random| Row::pack_slice(&[int(r.below(1000)), int(r.below(100_000))]);
    let shared = "a".repeat(280);
    vec![
        // Distinct short keys: the first word of a key decides.
        (
            "int_random",
            Box::new(move |_, r| (Row::pack_slice(&[int(r.below(60_000_000))]), small(r))),
        ),
        (
            "hash_random",
            Box::new(move |_, r| (Row::pack_slice(&[Datum::UInt64(r.next())]), small(r))),
        ),
        // Four values per key, keys arriving in order.
        (
            "int_ascending",
            Box::new(move |i, r| (Row::pack_slice(&[int(i / 4)]), small(r))),
        ),
        // Sixteen keys: almost every comparison reaches the value.
        (
            "int_few_keys",
            Box::new(move |_, r| (Row::pack_slice(&[int(r.below(16))]), small(r))),
        ),
        // A thousand `(key, value)` pairs: the updates consolidate.
        (
            "int_duplicates",
            Box::new(move |_, r| (Row::pack_slice(&[int(r.below(1000))]), Row::default())),
        ),
        // Text keys of one length that agree on their first 26 bytes.
        (
            "url_fixed_length",
            Box::new(move |_, r| {
                let url = format!("https://example.com/items/{:012}", r.below(1 << 39));
                (Row::pack_slice(&[Datum::String(&url)]), small(r))
            }),
        ),
        // The same, with lengths spread over twelve values.
        (
            "url_varied_length",
            Box::new(move |_, r| {
                let digits = usize::try_from(1 + r.below(12)).expect("fits");
                let path = format!("{:012}", r.below(1 << 39));
                let url = format!("https://example.com/items/{}", &path[..digits]);
                (Row::pack_slice(&[Datum::String(&url)]), small(r))
            }),
        ),
        // Two leading columns of low cardinality before a distinct one.
        (
            "low_cardinality_lead",
            Box::new(move |_, r| {
                let status =
                    ["shipped", "pending", "returned"][usize::try_from(r.below(3)).expect("fits")];
                let key = Row::pack_slice(&[
                    Datum::Int32(i32::try_from(r.below(5)).expect("fits")),
                    Datum::String(status),
                    int(r.below(60_000_000)),
                ]);
                (key, small(r))
            }),
        ),
        // Keys of 300 bytes that agree on their first 280.
        (
            "long_shared_prefix",
            Box::new(move |_, r| {
                let text = format!("{shared}{:020}", r.next());
                (Row::pack_slice(&[Datum::String(&text)]), small(r))
            }),
        ),
    ]
}

fn chunk<K>(mut batches: Vec<Vec<Update<K>>>) -> Vec<ColumnationStack<Update<K>>>
where
    K: Columnation + SortWords + Clone + 'static,
{
    let mut chunker = ColumnationChunker::<Update<K>>::default();
    let mut chunks = Vec::new();
    for batch in &mut batches {
        chunker.push_into(batch);
        while let Some(chunk) = chunker.extract() {
            chunks.push(std::mem::take(chunk));
        }
    }
    while let Some(chunk) = chunker.finish() {
        chunks.push(std::mem::take(chunk));
    }
    chunks
}

fn bench_chunker(c: &mut Criterion) {
    let mut group = c.benchmark_group("chunker");
    group.throughput(Throughput::Elements(UPDATES));
    group.sample_size(20);
    group.warm_up_time(std::time::Duration::from_secs(1));
    group.measurement_time(std::time::Duration::from_secs(3));
    for (name, case) in cases() {
        let mut random = Random(0x9e3779b97f4a7c15);
        let updates: Vec<Update<Row>> = (0..UPDATES)
            .map(|i| (case(i, &mut random), Timestamp::from(0u64), 1))
            .collect();
        let rows: Vec<Vec<_>> = updates.chunks(BATCH).map(|batch| batch.to_vec()).collect();
        let plain: Vec<Vec<_>> = rows
            .iter()
            .map(|batch| {
                let plain = |((key, val), time, diff): &Update<Row>| {
                    ((Plain(key.clone()), Plain(val.clone())), *time, *diff)
                };
                batch.iter().map(plain).collect()
            })
            .collect();

        let contents = |chunks: Vec<ColumnationStack<Update<Row>>>| {
            let mut updates: Vec<_> = chunks.iter().flat_map(|c| c.iter().cloned()).collect();
            updates.sort();
            updates
        };
        let unwrap = |chunks: Vec<ColumnationStack<Update<Plain>>>| {
            let mut updates: Vec<_> = chunks
                .iter()
                .flat_map(|c| c.iter())
                .map(|((key, val), time, diff)| ((key.0.clone(), val.0.clone()), *time, *diff))
                .collect();
            updates.sort();
            updates
        };
        assert!(
            contents(chunk(rows.clone())) == unwrap(chunk(plain.clone())),
            "{name}: both sorts produce the same updates",
        );

        group.bench_function(format!("{name}/words"), |b| {
            b.iter_batched(|| rows.clone(), chunk, BatchSize::LargeInput)
        });
        group.bench_function(format!("{name}/comparison"), |b| {
            b.iter_batched(|| plain.clone(), chunk, BatchSize::LargeInput)
        });
    }
    group.finish();
}

criterion_group!(benches, bench_chunker);
criterion_main!(benches);
