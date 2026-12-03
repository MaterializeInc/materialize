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

//! Columnation-based containers vendored from differential-dataflow.
//!
//! This module provides [`ColumnationStack`], a columnar container that stores data using the
//! columnation library, along with [`ColumnationChunker`] for organizing streams into sorted
//! chunks, and the [`ColInternalMerger`] [`Merger`] implementation needed by the merge batcher.

use std::collections::VecDeque;
use std::iter::FromIterator;

use columnation::{Columnation, Region};
use differential_dataflow::consolidation::consolidate_updates;
use differential_dataflow::difference::Semigroup;
use differential_dataflow::lattice::Lattice;
use differential_dataflow::trace::implementations::BatchContainer;
use differential_dataflow::trace::implementations::merge_batcher::{Extractor, Merger};
use differential_dataflow::trace::implementations::ord_neu::BuilderInput;
use mz_ore::cast::CastFrom;
use timely::container::{ContainerBuilder, DrainContainer, PushInto, SizableContainer};
use timely::progress::Timestamp;
use timely::progress::frontier::{Antichain, AntichainRef};
use timely::{Accountable, PartialOrder};

/// A value whose order is the lexicographic order of a sequence of 64-bit words.
///
/// An implementation that sets [`Self::SORTS_BY_WORDS`] must guarantee two things. Comparing
/// two values gives the same result as comparing their word sequences. Two values whose first
/// `k` words agree either both have exactly `k` words or both have more, which holds when an
/// earlier word determines the number of words.
pub trait SortWords: Ord {
    /// Whether the value provides its words. [`ColumnationChunker`] sorts by comparison when
    /// it does not.
    const SORTS_BY_WORDS: bool = false;

    /// The number of words.
    fn sort_words(&self) -> usize {
        0
    }

    /// The word at `index`, which is less than [`Self::sort_words`].
    fn sort_word(&self, _index: usize) -> u64 {
        0
    }

    /// The number of words from `from` onward on which `self` and `other` agree, given that
    /// they agree on the `from` words before.
    #[inline]
    fn sort_words_shared(&self, other: &Self, from: usize) -> usize {
        (from..self.sort_words())
            .take_while(|index| self.sort_word(*index) == other.sort_word(*index))
            .count()
    }
}

impl SortWords for () {
    const SORTS_BY_WORDS: bool = true;
}

impl SortWords for usize {}
impl SortWords for String {}
impl<T: Ord> SortWords for Vec<T> {}

impl<A: SortWords, B: SortWords> SortWords for (A, B) {
    const SORTS_BY_WORDS: bool = A::SORTS_BY_WORDS && B::SORTS_BY_WORDS;

    #[inline]
    fn sort_words(&self) -> usize {
        self.0.sort_words() + self.1.sort_words()
    }

    #[inline]
    fn sort_word(&self, index: usize) -> u64 {
        let split = self.0.sort_words();
        if index < split {
            self.0.sort_word(index)
        } else {
            self.1.sort_word(index - split)
        }
    }

    #[inline]
    fn sort_words_shared(&self, other: &Self, from: usize) -> usize {
        let split = self.0.sort_words();
        if from >= split {
            return self.1.sort_words_shared(&other.1, from - split);
        }
        let shared = self.0.sort_words_shared(&other.0, from);
        if from + shared < split {
            shared
        } else {
            shared + self.1.sort_words_shared(&other.1, 0)
        }
    }
}

/// Sorts the positions of `updates` by `(data, time)` into `order`, and returns the number of
/// distinct `(data, time)`.
///
/// The first field of each entry of `order` is left as 1 where the update starts a new
/// `(data, time)` and as 0 elsewhere. `runs` is scratch space.
fn sort_by_words<D: SortWords, T: Ord, R>(
    updates: &[(D, T, R)],
    order: &mut Vec<(u64, u32)>,
    runs: &mut Vec<(usize, usize, usize)>,
) -> usize {
    order.clear();
    order.extend((0..updates.len()).map(|index| {
        let index = u32::try_from(index).expect("pending holds two chunks at most");
        (0, index)
    }));
    let data = |entry: &(u64, u32)| &updates[usize::cast_from(entry.1)].0;
    let time = |entry: &(u64, u32)| &updates[usize::cast_from(entry.1)].1;

    // A most-significant-digit radix sort whose digits are words. A run is a range of
    // `order` whose data agree on their first `depth` words. Sorting a run by its next word
    // splits it into runs that agree on one word more, and a run of one update is done.
    //
    // Runs are sorted by comparing `(word, index)` pairs. Distributing them by the bytes of
    // the word was slower in `mz-repr`'s `chunker` benchmark on six of nine cases, by up to
    // 30%, and faster on none by more than 8%, at the two chunks a run holds at most.
    let mut groups = 0;
    runs.clear();
    runs.push((0, order.len(), 0));
    while let Some((start, end, depth)) = runs.pop() {
        let run = &mut order[start..end];
        if run.len() < 2 {
            for entry in run.iter_mut() {
                entry.0 = 1;
                groups += 1;
            }
            continue;
        }
        // A run that agrees on two words in a row may agree on many more. Counting them
        // reads the data once, where finding out word by word reads them once per word.
        let mut depth = depth;
        let mut agreed = 0;
        let differ = loop {
            if depth == data(&run[0]).sort_words() {
                break 0;
            }
            let first = data(&run[0]).sort_word(depth);
            let mut differ = 0;
            for entry in run.iter_mut() {
                entry.0 = data(entry).sort_word(depth);
                differ |= entry.0 ^ first;
            }
            if differ != 0 {
                break differ;
            }
            depth += 1;
            agreed += 1;
            if agreed == 2 {
                let first = data(&run[0]);
                let shared = run[1..]
                    .iter()
                    .map(|e| first.sort_words_shared(data(e), depth));
                depth += shared.min().expect("two updates at least");
            }
        };
        if differ == 0 {
            // The data of a run that is out of words are equal, which leaves the times.
            run.sort_unstable_by(|a, b| time(a).cmp(time(b)));
            run[0].0 = 1;
            groups += 1;
            for i in 1..run.len() {
                let starts = time(&run[i - 1]) != time(&run[i]);
                run[i].0 = u64::from(starts);
                groups += usize::from(starts);
            }
            continue;
        }
        run.sort_unstable();
        let mut lower = 0;
        while lower < run.len() {
            let word = run[lower].0;
            let mut upper = lower + 1;
            while upper < run.len() && run[upper].0 == word {
                upper += 1;
            }
            runs.push((start + lower, start + upper, depth + 1));
            lower = upper;
        }
    }
    groups
}

// ---------------------------------------------------------------------------
// ColumnationStack
// ---------------------------------------------------------------------------

/// An append-only vector that stores records as columns.
///
/// This container maintains elements that might conventionally own
/// memory allocations, but instead the pointers to those allocations
/// reference larger regions of memory shared with multiple instances
/// of the type. Elements can be retrieved as references, and care is
/// taken when this type is dropped to ensure that the correct memory
/// is returned (rather than the incorrect memory, from running the
/// elements `Drop` implementations).
pub struct ColumnationStack<T: Columnation> {
    local: Vec<T>,
    inner: T::InnerRegion,
}

impl<T: Columnation> ColumnationStack<T> {
    /// Construct a [`ColumnationStack`], reserving space for `capacity` elements.
    ///
    /// Note that the associated region is not initialized to a specific capacity
    /// because we can't generally know how much space would be required.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            local: Vec::with_capacity(capacity),
            inner: T::InnerRegion::default(),
        }
    }

    /// Ensures `Self` can absorb `items` without further allocations.
    ///
    /// The argument `items` may be cloned and iterated multiple times.
    /// Please be careful if it contains side effects.
    #[inline(always)]
    pub fn reserve_items<'a, I>(&mut self, items: I)
    where
        I: Iterator<Item = &'a T> + Clone,
        T: 'a,
    {
        self.local.reserve(items.clone().count());
        self.inner.reserve_items(items);
    }

    /// Ensures `Self` can absorb `items` without further allocations.
    ///
    /// The argument `items` may be cloned and iterated multiple times.
    /// Please be careful if it contains side effects.
    #[inline(always)]
    pub fn reserve_regions<'a, I>(&mut self, regions: I)
    where
        Self: 'a,
        I: Iterator<Item = &'a Self> + Clone,
    {
        self.local
            .reserve(regions.clone().map(|cs| cs.local.len()).sum());
        self.inner.reserve_regions(regions.map(|cs| &cs.inner));
    }

    /// Copies an element into the region.
    ///
    /// The element can be read by indexing.
    pub fn copy(&mut self, item: &T) {
        unsafe {
            self.local.push(self.inner.copy(item));
        }
    }

    /// Empties the collection.
    pub fn clear(&mut self) {
        unsafe {
            self.local.set_len(0);
            self.inner.clear();
        }
    }

    /// Retain elements that pass a predicate, from a specified offset.
    ///
    /// This method may or may not reclaim memory in the inner region.
    pub fn retain_from<P: FnMut(&T) -> bool>(&mut self, index: usize, mut predicate: P) {
        let mut write_position = index;
        for position in index..self.local.len() {
            if predicate(&self[position]) {
                self.local.swap(position, write_position);
                write_position += 1;
            }
        }
        unsafe {
            // Unsafety justified in that `write_position` is no greater than
            // `self.local.len()` and so this exposes no invalid data.
            self.local.set_len(write_position);
        }
    }

    /// Unsafe access to `local` data. The slices store data that is backed by a region
    /// allocation. Therefore, it is undefined behavior to mutate elements of the `local` slice.
    ///
    /// # Safety
    /// Elements within `local` can be reordered, but not mutated, removed and/or dropped.
    pub unsafe fn local(&mut self) -> &mut [T] {
        &mut self.local[..]
    }

    /// Estimate the memory capacity in bytes.
    #[inline]
    pub fn heap_size(&self, mut callback: impl FnMut(usize, usize)) {
        let size_of = std::mem::size_of::<T>();
        callback(self.local.len() * size_of, self.local.capacity() * size_of);
        self.inner.heap_size(callback);
    }

    /// Estimate the consumed memory capacity in bytes, summing both used and total capacity.
    #[inline]
    pub fn summed_heap_size(&self) -> (usize, usize) {
        let (mut length, mut capacity) = (0, 0);
        self.heap_size(|len, cap| {
            length += len;
            capacity += cap
        });
        (length, capacity)
    }

    /// The length in items.
    #[inline]
    pub fn len(&self) -> usize {
        self.local.len()
    }

    /// Returns `true` if the stack is empty.
    pub fn is_empty(&self) -> bool {
        self.local.is_empty()
    }

    /// The capacity of the local vector.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.local.capacity()
    }

    /// Reserve space for `additional` elements.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.local.reserve(additional)
    }
}

impl<A: Columnation, B: Columnation> ColumnationStack<(A, B)> {
    /// Copies a destructured tuple `(A, B)` into this column stack.
    pub fn copy_destructured(&mut self, t1: &A, t2: &B) {
        unsafe {
            self.local.push(self.inner.copy_destructured(t1, t2));
        }
    }
}

impl<A: Columnation, B: Columnation, C: Columnation> ColumnationStack<(A, B, C)> {
    /// Copies a destructured tuple `(A, B, C)` into this column stack.
    pub fn copy_destructured(&mut self, r0: &A, r1: &B, r2: &C) {
        unsafe {
            self.local.push(self.inner.copy_destructured(r0, r1, r2));
        }
    }
}

impl<T: Columnation> std::ops::Deref for ColumnationStack<T> {
    type Target = [T];
    #[inline(always)]
    fn deref(&self) -> &Self::Target {
        &self.local[..]
    }
}

impl<T: Columnation> Drop for ColumnationStack<T> {
    fn drop(&mut self) {
        self.clear();
    }
}

impl<T: Columnation> Default for ColumnationStack<T> {
    fn default() -> Self {
        Self {
            local: Vec::new(),
            inner: T::InnerRegion::default(),
        }
    }
}

impl<'a, A: 'a + Columnation> FromIterator<&'a A> for ColumnationStack<A> {
    fn from_iter<I: IntoIterator<Item = &'a A>>(iter: I) -> Self {
        let iter = iter.into_iter();
        let mut c = ColumnationStack::<A>::with_capacity(iter.size_hint().0);
        for element in iter {
            c.copy(element);
        }
        c
    }
}

impl<T: Columnation + PartialEq> PartialEq for ColumnationStack<T> {
    fn eq(&self, other: &Self) -> bool {
        PartialEq::eq(&self[..], &other[..])
    }
}

impl<T: Columnation + Eq> Eq for ColumnationStack<T> {}

impl<T: Columnation + std::fmt::Debug> std::fmt::Debug for ColumnationStack<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self[..].fmt(f)
    }
}

impl<T: Columnation> Clone for ColumnationStack<T> {
    fn clone(&self) -> Self {
        let mut new: Self = Default::default();
        for item in &self[..] {
            new.copy(item);
        }
        new
    }

    fn clone_from(&mut self, source: &Self) {
        self.clear();
        for item in &source[..] {
            self.copy(item);
        }
    }
}

impl<T: Columnation> PushInto<T> for ColumnationStack<T> {
    #[inline]
    fn push_into(&mut self, item: T) {
        self.copy(&item);
    }
}

impl<T: Columnation> PushInto<&T> for ColumnationStack<T> {
    #[inline]
    fn push_into(&mut self, item: &T) {
        self.copy(item);
    }
}

impl<T: Columnation> PushInto<&&T> for ColumnationStack<T> {
    #[inline]
    fn push_into(&mut self, item: &&T) {
        self.copy(*item);
    }
}

// Container trait impls

impl<T: Columnation> Accountable for ColumnationStack<T> {
    #[inline]
    fn record_count(&self) -> i64 {
        i64::try_from(self.local.len()).unwrap()
    }
    #[inline]
    fn is_empty(&self) -> bool {
        self.local.is_empty()
    }
}

impl<T: Columnation> DrainContainer for ColumnationStack<T> {
    type Item<'a>
        = &'a T
    where
        Self: 'a;
    type DrainIter<'a>
        = std::slice::Iter<'a, T>
    where
        Self: 'a;
    #[inline]
    fn drain(&mut self) -> Self::DrainIter<'_> {
        (*self).iter()
    }
}

impl<T: Columnation> SizableContainer for ColumnationStack<T> {
    fn at_capacity(&self) -> bool {
        self.len() == self.capacity()
    }
    fn ensure_capacity(&mut self, stash: &mut Option<Self>) {
        if self.capacity() == 0 {
            *self = stash.take().unwrap_or_default();
            self.clear();
        }
        let preferred = timely::container::buffer::default_capacity::<T>();
        if self.capacity() < preferred {
            self.reserve(preferred - self.capacity());
        }
    }
}

impl<T: Clone + Ord + Columnation + 'static> BatchContainer for ColumnationStack<T> {
    type Owned = T;
    type ReadItem<'a> = &'a T;

    #[inline(always)]
    fn into_owned<'a>(item: Self::ReadItem<'a>) -> Self::Owned {
        item.clone()
    }
    #[inline(always)]
    fn clone_onto<'a>(item: Self::ReadItem<'a>, other: &mut Self::Owned) {
        other.clone_from(item);
    }

    fn reborrow<'b, 'a: 'b>(item: Self::ReadItem<'a>) -> Self::ReadItem<'b> {
        item
    }

    fn push_ref(&mut self, item: Self::ReadItem<'_>) {
        self.push_into(item)
    }
    fn push_own(&mut self, item: &Self::Owned) {
        self.push_into(item)
    }

    fn clear(&mut self) {
        self.clear()
    }

    fn with_capacity(size: usize) -> Self {
        Self::with_capacity(size)
    }
    fn merge_capacity(cont1: &Self, cont2: &Self) -> Self {
        let mut new = Self::default();
        new.reserve_regions(std::iter::once(cont1).chain(std::iter::once(cont2)));
        new
    }
    fn index(&self, index: usize) -> Self::ReadItem<'_> {
        &self[index]
    }
    fn len(&self) -> usize {
        self[..].len()
    }
}

impl<K, V, T, R> BuilderInput<K, V> for ColumnationStack<((K::Owned, V::Owned), T, R)>
where
    K: for<'a> BatchContainer<
            ReadItem<'a>: PartialEq<&'a K::Owned>,
            Owned: Ord + Columnation + Clone + 'static,
        >,
    V: for<'a> BatchContainer<
            ReadItem<'a>: PartialEq<&'a V::Owned>,
            Owned: Ord + Columnation + Clone + 'static,
        >,
    T: Timestamp + Lattice + Columnation + Clone + 'static,
    R: Ord + Clone + Semigroup + Columnation + 'static,
{
    type Key<'a> = &'a K::Owned;
    type Val<'a> = &'a V::Owned;
    type Time = T;
    type Diff = R;

    fn into_parts<'a>(
        ((key, val), time, diff): Self::Item<'a>,
    ) -> (Self::Key<'a>, Self::Val<'a>, Self::Time, Self::Diff) {
        (key, val, time.clone(), diff.clone())
    }

    fn key_eq(this: &&K::Owned, other: K::ReadItem<'_>) -> bool {
        K::reborrow(other) == *this
    }

    fn val_eq(this: &&V::Owned, other: V::ReadItem<'_>) -> bool {
        V::reborrow(other) == *this
    }

    fn key_val_upd_counts(chain: &[Self]) -> (usize, usize, usize) {
        let mut keys = 0;
        let mut vals = 0;
        let mut upds = 0;
        let mut prev_keyval = None;
        for link in chain.iter() {
            for ((key, val), _, _) in link.iter() {
                if let Some((p_key, p_val)) = prev_keyval {
                    if p_key != key {
                        keys += 1;
                        vals += 1;
                    } else if p_val != val {
                        vals += 1;
                    }
                } else {
                    keys += 1;
                    vals += 1;
                }
                upds += 1;
                prev_keyval = Some((key, val));
            }
        }
        (keys, vals, upds)
    }
}

// ---------------------------------------------------------------------------
// ColumnationChunker
// ---------------------------------------------------------------------------

/// Chunk a stream of vectors into chains of columnation stacks.
///
/// This chunker accumulates into a `Vec` (not a `ColumnationStack`) for efficient
/// in-place sorting and consolidation, then copies the consolidated results
/// into `ColumnationStack` chunks. This avoids the cost of sorting through
/// columnation indirection.
///
/// Data that [sorts by words](SortWords) is sorted as `(word, index)` pairs and copied out
/// in that order, which compares integers and leaves the updates where they are.
pub struct ColumnationChunker<T: Columnation> {
    pending: Vec<T>,
    ready: VecDeque<ColumnationStack<T>>,
    empty: Option<ColumnationStack<T>>,
    /// Scratch for the word sort: the positions of `pending` in sorted order.
    order: Vec<(u64, u32)>,
    /// Scratch for the word sort: the runs of `order` yet to be sorted.
    runs: Vec<(usize, usize, usize)>,
    /// Scratch for the word sort: which positions of `pending` outlive a call.
    keep: Vec<bool>,
}

impl<T: Columnation> Default for ColumnationChunker<T> {
    fn default() -> Self {
        Self {
            pending: Vec::default(),
            ready: VecDeque::default(),
            empty: None,
            order: Vec::default(),
            runs: Vec::default(),
            keep: Vec::default(),
        }
    }
}

impl<D, T, R> ColumnationChunker<(D, T, R)>
where
    D: Columnation + SortWords,
    T: Columnation + Ord,
    R: Columnation + Semigroup + Clone,
{
    const BUFFER_SIZE_BYTES: usize = 64 << 10;

    fn chunk_capacity() -> usize {
        let size = std::mem::size_of::<(D, T, R)>();
        if size == 0 {
            Self::BUFFER_SIZE_BYTES
        } else if size <= Self::BUFFER_SIZE_BYTES {
            Self::BUFFER_SIZE_BYTES / size
        } else {
            1
        }
    }

    fn form_chunk(&mut self) {
        if D::SORTS_BY_WORDS {
            self.form_chunks_by_words(false);
            return;
        }
        consolidate_updates(&mut self.pending);
        if self.pending.len() >= Self::chunk_capacity() {
            while self.pending.len() > Self::chunk_capacity() {
                let mut chunk = ColumnationStack::with_capacity(Self::chunk_capacity());
                for item in self.pending.drain(..chunk.capacity()) {
                    chunk.copy(&item);
                }
                self.ready.push_back(chunk);
            }
        }
    }

    /// Sorts and consolidates `pending` by its words and moves whole chunks to `ready`.
    ///
    /// Like [`Self::form_chunk`], it holds back up to one chunk of updates to consolidate
    /// with what arrives next, unless `all` is set.
    fn form_chunks_by_words(&mut self, all: bool) {
        let pending = &mut self.pending;
        let order = &mut self.order;
        let groups = sort_by_words(pending, order, &mut self.runs);

        let capacity = Self::chunk_capacity();
        let emit = if all {
            groups
        } else if groups > capacity {
            (groups - 1) / capacity * capacity
        } else {
            0
        };
        // The end of the group that starts at `position`.
        let group_end = |order: &[(u64, u32)], position: usize| {
            let rest = &order[position + 1..];
            position + 1 + rest.iter().position(|e| e.0 == 1).unwrap_or(rest.len())
        };

        let mut position = 0;
        let mut chunk = ColumnationStack::with_capacity(if emit > 0 { capacity } else { 0 });
        let mut sum: Option<R> = None;
        for _ in 0..emit {
            let end = group_end(order, position);
            let first = &pending[usize::cast_from(order[position].1)];
            let sum = match &mut sum {
                Some(sum) => {
                    sum.clone_from(&first.2);
                    sum
                }
                None => sum.insert(first.2.clone()),
            };
            for entry in &order[position + 1..end] {
                sum.plus_equals(&pending[usize::cast_from(entry.1)].2);
            }
            if !sum.is_zero() {
                if chunk.len() == capacity {
                    let full =
                        std::mem::replace(&mut chunk, ColumnationStack::with_capacity(capacity));
                    self.ready.push_back(full);
                }
                chunk.copy_destructured(&first.0, &first.1, sum);
            }
            position = end;
        }
        if !chunk.is_empty() {
            self.ready.push_back(chunk);
        }

        // What remains stays in `pending`, each group folded into its first update.
        self.keep.clear();
        self.keep.resize(pending.len(), false);
        while position < order.len() {
            let end = group_end(order, position);
            let first = usize::cast_from(order[position].1);
            for entry in &order[position + 1..end] {
                let [first, other] = pending
                    .get_disjoint_mut([first, usize::cast_from(entry.1)])
                    .expect("positions are distinct and in bounds");
                first.2.plus_equals(&other.2);
            }
            self.keep[first] = !pending[first].2.is_zero();
            position = end;
        }
        let mut keep = self.keep.iter();
        pending.retain(|_| *keep.next().expect("one flag per update"));
    }
}

impl<'a, D, T, R> PushInto<&'a mut Vec<(D, T, R)>> for ColumnationChunker<(D, T, R)>
where
    D: Columnation + SortWords + Clone,
    T: Columnation + Ord + Clone,
    R: Columnation + Semigroup + Clone,
{
    fn push_into(&mut self, container: &'a mut Vec<(D, T, R)>) {
        if self.pending.capacity() < Self::chunk_capacity() * 2 {
            self.pending
                .reserve(Self::chunk_capacity() * 2 - self.pending.len());
        }

        let mut drain = container.drain(..).peekable();
        while drain.peek().is_some() {
            self.pending
                .extend((&mut drain).take(self.pending.capacity() - self.pending.len()));
            if self.pending.len() == self.pending.capacity() {
                self.form_chunk();
            }
        }
    }
}

impl<D, T, R> ContainerBuilder for ColumnationChunker<(D, T, R)>
where
    D: Columnation + SortWords + Clone + 'static,
    T: Columnation + Ord + Clone + 'static,
    R: Columnation + Semigroup + Clone + 'static,
{
    type Container = ColumnationStack<(D, T, R)>;

    fn extract(&mut self) -> Option<&mut Self::Container> {
        if let Some(ready) = self.ready.pop_front() {
            self.empty = Some(ready);
            self.empty.as_mut()
        } else {
            None
        }
    }

    fn finish(&mut self) -> Option<&mut Self::Container> {
        if D::SORTS_BY_WORDS {
            self.form_chunks_by_words(true);
        } else {
            consolidate_updates(&mut self.pending);
        }
        while !self.pending.is_empty() {
            let mut chunk = ColumnationStack::with_capacity(Self::chunk_capacity());
            for item in self
                .pending
                .drain(..std::cmp::min(self.pending.len(), chunk.capacity()))
            {
                chunk.copy(&item);
            }
            self.ready.push_back(chunk);
        }
        self.empty = self.ready.pop_front();
        self.empty.as_mut()
    }
}

// ---------------------------------------------------------------------------
// ColInternalMerger: a `Merger` for `ColumnationStack` chunks
// ---------------------------------------------------------------------------

/// A [`Merger`] using internal iteration over [`ColumnationStack`] chunks.
///
/// Implements differential-dataflow's chunk-list merge-batcher interface by
/// merging and splitting chains of sorted, consolidated `ColumnationStack`
/// chunks. Elements are copied through `copy` / `copy_destructured` rather than
/// moved out of their backing regions, which is why this operates by internal
/// iteration rather than draining owned tuples like the stock `VecMerger`.
pub struct ColInternalMerger<D, T, R> {
    _marker: std::marker::PhantomData<(D, T, R)>,
}

impl<D, T, R> Default for ColInternalMerger<D, T, R> {
    fn default() -> Self {
        Self {
            _marker: std::marker::PhantomData,
        }
    }
}

impl<D, T, R> ColInternalMerger<D, T, R>
where
    D: Ord + Columnation + Clone + 'static,
    T: Ord + Columnation + Clone + PartialOrder + 'static,
    R: Default + Semigroup + Columnation + Clone + 'static,
{
    /// Most chunks [`Self::recycle`] keeps. `merge` draws one `result` chunk at a time and
    /// `extract` draws a `keep` and a `ready` chunk, so two cover both.
    const STASH_CAP: usize = 2;

    /// Target chunk capacity in elements, mirroring [`ColumnationChunker`].
    fn chunk_capacity() -> usize {
        const BUFFER_SIZE_BYTES: usize = 64 << 10;
        let size = std::mem::size_of::<(D, T, R)>();
        if size == 0 {
            BUFFER_SIZE_BYTES
        } else if size <= BUFFER_SIZE_BYTES {
            BUFFER_SIZE_BYTES / size
        } else {
            1
        }
    }

    /// Acquire an empty chunk with the target capacity, recycling from `stash`.
    fn empty(stash: &mut Vec<ColumnationStack<(D, T, R)>>) -> ColumnationStack<(D, T, R)> {
        let target = Self::chunk_capacity();
        match stash.pop() {
            Some(mut chunk) if chunk.capacity() >= target => {
                chunk.clear();
                chunk
            }
            _ => ColumnationStack::with_capacity(target),
        }
    }

    /// Recycle a consumed chunk into `stash`, retaining its allocations, unless `stash` already
    /// holds [`Self::STASH_CAP`] chunks.
    fn recycle(
        mut chunk: ColumnationStack<(D, T, R)>,
        stash: &mut Vec<ColumnationStack<(D, T, R)>>,
    ) {
        // Differential's `MergeLadder` keeps its stash for the batcher's lifetime and offers no
        // way to clear it, so an uncapped stash retains every chunk the largest merge consumed.
        if stash.len() < Self::STASH_CAP {
            chunk.clear();
            stash.push(chunk);
        }
    }

    /// Drain remaining items from one side into `result`/`output`.
    ///
    /// Copies the partially-consumed head into `result` (swapping wholesale
    /// when `result` is empty and the head untouched), then appends remaining
    /// full chunks directly to `output` without copying.
    fn drain_side(
        head: &mut ColumnationStack<(D, T, R)>,
        pos: &mut usize,
        list: &mut std::vec::IntoIter<ColumnationStack<(D, T, R)>>,
        result: &mut ColumnationStack<(D, T, R)>,
        output: &mut Vec<ColumnationStack<(D, T, R)>>,
        stash: &mut Vec<ColumnationStack<(D, T, R)>>,
    ) {
        // Copy the partially-consumed head into result.
        if *pos < head[..].len() {
            if result.is_empty() && *pos == 0 {
                std::mem::swap(result, head);
            } else {
                for i in *pos..head[..].len() {
                    result.copy(&head[i]);
                }
            }
            *pos = head[..].len();
        }
        // Flush result before appending full chunks.
        if !result.is_empty() {
            output.push(std::mem::replace(result, Self::empty(stash)));
        }
        // Remaining full chunks go directly to output.
        output.extend(list);
    }
}

impl<D, T, R> Merger for ColInternalMerger<D, T, R>
where
    D: Ord + Columnation + Clone + 'static,
    T: Ord + Columnation + Clone + PartialOrder + 'static,
    R: Default + Semigroup + Columnation + Clone + 'static,
{
    type Chunk = ColumnationStack<(D, T, R)>;

    fn merge(
        &mut self,
        list1: Vec<Self::Chunk>,
        list2: Vec<Self::Chunk>,
        output: &mut Vec<Self::Chunk>,
        stash: &mut Vec<Self::Chunk>,
    ) {
        use std::cmp::Ordering;

        let mut list1 = list1.into_iter();
        let mut list2 = list2.into_iter();
        let mut head1 = list1.next().unwrap_or_default();
        let mut head2 = list2.next().unwrap_or_default();
        let mut pos1 = 0;
        let mut pos2 = 0;
        let mut result = Self::empty(stash);
        let mut diff = R::default();

        // Main merge loop: both sides have data.
        while pos1 < head1[..].len() && pos2 < head2[..].len() {
            // Tight inner loop bounded by the current heads and result capacity.
            while pos1 < head1[..].len() && pos2 < head2[..].len() && !result.at_capacity() {
                let (d1, t1, r1) = &head1[pos1];
                let (d2, t2, r2) = &head2[pos2];
                match (d1, t1).cmp(&(d2, t2)) {
                    Ordering::Less => {
                        result.copy(&head1[pos1]);
                        pos1 += 1;
                    }
                    Ordering::Greater => {
                        result.copy(&head2[pos2]);
                        pos2 += 1;
                    }
                    Ordering::Equal => {
                        diff.clone_from(r1);
                        diff.plus_equals(r2);
                        if !diff.is_zero() {
                            result.copy_destructured(d1, t1, &diff);
                        }
                        pos1 += 1;
                        pos2 += 1;
                    }
                }
            }
            if result.at_capacity() {
                output.push(std::mem::replace(&mut result, Self::empty(stash)));
            }
            if pos1 >= head1[..].len() {
                let old = std::mem::replace(&mut head1, list1.next().unwrap_or_default());
                Self::recycle(old, stash);
                pos1 = 0;
            }
            if pos2 >= head2[..].len() {
                let old = std::mem::replace(&mut head2, list2.next().unwrap_or_default());
                Self::recycle(old, stash);
                pos2 = 0;
            }
        }

        // After the loop at least one side is exhausted; draining it is a
        // no-op, and the other contributes its sorted tail in order — the
        // partial head by copy, remaining full chunks by passthrough.
        Self::drain_side(
            &mut head1,
            &mut pos1,
            &mut list1,
            &mut result,
            output,
            stash,
        );
        Self::drain_side(
            &mut head2,
            &mut pos2,
            &mut list2,
            &mut result,
            output,
            stash,
        );

        if !result.is_empty() {
            output.push(result);
        }
    }

    fn len(chunk: &Self::Chunk) -> usize {
        chunk[..].len()
    }

    fn allocation(chunk: &Self::Chunk) -> (usize, usize, usize) {
        let (mut size, mut capacity, mut allocations) = (0, 0, 0);
        chunk.heap_size(|siz, cap| {
            size += siz;
            capacity += cap;
            allocations += 1;
        });
        (size, capacity, allocations)
    }
}

impl<D, T, R> Extractor for ColInternalMerger<D, T, R>
where
    D: Ord + Columnation + Clone + 'static,
    T: Ord + Columnation + Clone + PartialOrder + 'static,
    R: Default + Semigroup + Columnation + Clone + 'static,
{
    type Time = T;

    fn extract(
        &mut self,
        merged: Vec<Self::Chunk>,
        upper: AntichainRef<T>,
        frontier: &mut Antichain<T>,
        readied: &mut Vec<Self::Chunk>,
        kept: &mut Vec<Self::Chunk>,
        stash: &mut Vec<Self::Chunk>,
    ) {
        let mut keep = Self::empty(stash);
        let mut ready = Self::empty(stash);

        for chunk in merged {
            let len = chunk[..].len();
            for i in 0..len {
                let (data, time, diff) = &chunk[i];
                if upper.less_equal(time) {
                    frontier.insert_with(time, |time| time.clone());
                    keep.copy_destructured(data, time, diff);
                } else {
                    ready.copy_destructured(data, time, diff);
                }
                if keep.at_capacity() {
                    kept.push(std::mem::replace(&mut keep, Self::empty(stash)));
                }
                if ready.at_capacity() {
                    readied.push(std::mem::replace(&mut ready, Self::empty(stash)));
                }
            }
            // Chunk fully consumed; recycle its allocations.
            Self::recycle(chunk, stash);
        }

        if !keep.is_empty() {
            kept.push(keep);
        }
        if !ready.is_empty() {
            readied.push(ready);
        }
    }
}

#[cfg(test)]
mod tests {
    use columnation::{Columnation, CopyRegion};
    use differential_dataflow::consolidation::consolidate_updates;
    use differential_dataflow::trace::implementations::merge_batcher::Merger;
    use timely::container::{ContainerBuilder, PushInto};

    use super::{ColInternalMerger, ColumnationChunker, ColumnationStack, SortWords};

    type Update = (u64, u64, i64);

    fn chain(diff: i64, keys: u64, chunk_len: usize) -> Vec<ColumnationStack<Update>> {
        let mut chain = Vec::new();
        let mut chunk = ColumnationStack::with_capacity(chunk_len);
        for key in 0..keys {
            if chunk.len() == chunk_len {
                chain.push(std::mem::replace(
                    &mut chunk,
                    ColumnationStack::with_capacity(chunk_len),
                ));
            }
            chunk.push_into(&(key, 0, diff));
        }
        chain.push(chunk);
        chain
    }

    #[mz_ore::test]
    fn merge_caps_recycled_chunks() {
        let chunk_len = ColInternalMerger::<u64, u64, i64>::chunk_capacity();
        let keys = u64::try_from(chunk_len * 32).expect("fits");
        let mut merger = ColInternalMerger::<u64, u64, i64>::default();
        let mut output = Vec::new();
        let mut stash = Vec::new();
        // Every insertion meets its retraction, so the merge consumes 64 chunks and outputs nothing.
        merger.merge(
            chain(1, keys, chunk_len),
            chain(-1, keys, chunk_len),
            &mut output,
            &mut stash,
        );
        assert!(output.iter().all(|chunk| chunk.len() == 0));
        assert!(
            stash.len() <= ColInternalMerger::<u64, u64, i64>::STASH_CAP,
            "stash holds {} chunks",
            stash.len()
        );
    }

    /// A key of two words, so that distinct keys share a first word.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
    struct Coarse(u64);

    impl Columnation for Coarse {
        type InnerRegion = CopyRegion<Self>;
    }

    impl SortWords for Coarse {
        const SORTS_BY_WORDS: bool = true;

        fn sort_words(&self) -> usize {
            2
        }

        fn sort_word(&self, index: usize) -> u64 {
            [self.0 >> 3, self.0 & 7][index]
        }
    }

    /// Feeds pseudo-random updates over `keys` keys through a chunker, checks each chunk it
    /// produces, and returns the number of chunks produced before `finish`.
    fn check_word_chunker(keys: u64) -> usize {
        let mut chunker = ColumnationChunker::<(Coarse, u64, i64)>::default();
        let mut expected = Vec::new();
        let mut chunks = Vec::new();
        let mut state = 0x9e3779b97f4a7c15u64;
        let mut random = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..50 {
            let mut batch: Vec<_> = (0..1000)
                .map(|_| {
                    let diff = [1, 2, -1][usize::try_from(random() % 3).expect("fits")];
                    (Coarse(random() % keys), random() % 3, diff)
                })
                .collect();
            expected.extend(batch.iter().copied());
            chunker.push_into(&mut batch);
            while let Some(chunk) = chunker.extract() {
                chunks.push(std::mem::take(chunk));
            }
        }
        let before_finish = chunks.len();
        while let Some(chunk) = chunker.finish() {
            chunks.push(std::mem::take(chunk));
        }

        let mut actual = Vec::new();
        for chunk in &chunks {
            assert!(
                chunk
                    .windows(2)
                    .all(|w| (w[0].0, w[0].1) < (w[1].0, w[1].1)),
                "a chunk is sorted and holds each (data, time) once",
            );
            assert!(chunk.iter().all(|update| update.2 != 0));
            actual.extend(chunk.iter().copied());
        }
        consolidate_updates(&mut actual);
        consolidate_updates(&mut expected);
        assert_eq!(actual, expected);
        before_finish
    }

    #[mz_ore::test]
    fn word_chunker_consolidates() {
        assert!(check_word_chunker(1 << 20) > 0);
    }

    #[mz_ore::test]
    fn word_chunker_holds_back_partial_chunks() {
        // Sixty `(data, time)` groups never fill a chunk, so nothing ships before `finish`.
        assert_eq!(check_word_chunker(20), 0);
    }
}
