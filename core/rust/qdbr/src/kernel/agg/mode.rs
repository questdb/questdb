/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! `mode`: the value that most rows of a group have.
//!
//! Of several such values the result is the one that comes first in the hash map of the
//! row-by-row engine, whose order depends on the order of the first rows of all values.
//! The kernel keeps the token of the first row of each value, so any split of the rows
//! gives that result.
//!
//! The set of a group is that map as long as the rows of the group come in their order and
//! the values are numbers. Otherwise a group with several candidates builds it, which takes
//! about 30 ns per value.
//!
//! The keys of a computed SYMBOL number its texts in the order in which the threads met them,
//! so no map of keys may decide. Of several such values the result is the one whose first row
//! comes first.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::agg::fold::{argument, each_pair, each_row, Column, Fold};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::runs::count;
use crate::kernel::agg::sets::{add_elements, Set, SetMergeStep, Slot};
use crate::kernel::agg::types::{numbers, Bool, Nullable, Source, LONG_NULL};
use crate::kernel::agg::words::{Kept, Word};
use crate::kernel::agg::{
    Aggregate, Finish, FinishStep, Groups, MergeStep, SharedState, SharedStates, State, States,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::{Encoding, View};
use crate::kernel::simd::Simd as IsaSimd;
use std::any::Any;
use std::hint::select_unpredictable;
use std::iter::repeat_n;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

/// `mode` of a BOOLEAN: the rows that are true less those that are not, or NULL without
/// rows. Of as many it is true.
#[derive(Copy, Clone, Default)]
pub struct ModeBool;

impl Fold for ModeBool {
    type State = i64;
    type Row = Bool;
    type Out = Bool;

    const HAS_RUNS: bool = true;

    fn empty(self) -> i64 {
        LONG_NULL
    }

    #[inline(always)]
    fn add(self, state: i64, value: Bool) -> i64 {
        self.merge(state, if value.0 != 0 { 1 } else { -1 })
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: i64, values: &[Bool]) -> i64 {
        if values.is_empty() {
            return state;
        }
        let is_false = |values: Simd<u8, 64>| values.simd_eq(Simd::splat(0));
        let falses = count(simd, numbers(values), 1, is_false);
        self.merge(state, values.len() as i64 - 2 * falses)
    }

    #[inline(always)]
    fn merge(self, into: i64, from: i64) -> i64 {
        match (into, from) {
            (LONG_NULL, _) => from,
            (_, LONG_NULL) => into,
            _ => into + from,
        }
    }

    #[inline(always)]
    fn finish(self, state: i64) -> Bool {
        Bool((state >= 0) as u8)
    }
}

/// The rows of a value: their number and the token of the first.
#[derive(Copy, Clone)]
#[repr(C)]
struct Tally {
    rows: i64,
    first: i64,
}

impl Kept for Tally {
    const NOTHING: Self = Self { rows: 0, first: 0 };

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.rows += other.rows;
        self.first = self.first.min(other.first);
    }
}

/// A value with its rows.
#[derive(Copy, Clone)]
#[repr(C)]
struct Number {
    key: i64,
    tally: Tally,
}

impl Slot for Number {
    const FREE: Self = Self { key: LONG_NULL, tally: Tally::NOTHING };
    const ONE_BY_ONE: bool = true;

    #[inline(always)]
    fn limit(capacity: usize) -> usize {
        capacity / LEGACY_MAP.capacity * LEGACY_MAP.limit
    }

    #[inline(always)]
    fn grown(capacity: usize) -> usize {
        (2 * capacity).max(LEGACY_MAP.capacity)
    }

    #[inline(always)]
    fn is_free(&self) -> bool {
        self.key == LONG_NULL
    }

    /// `Hash.hashLong64`.
    #[inline(always)]
    fn hash(&self) -> u64 {
        let hash = self.key as u64;
        let hash = (hash ^ hash >> 37).wrapping_mul(0x1656_6791_9E37_79F9);
        hash ^ hash >> 32
    }

    #[inline(always)]
    fn hash_seeded(&self, _seed: u64) -> u64 {
        // `Number` has `IS_LEGACY = true` and preserves the legacy table probe order for ties.
        self.hash()
    }

    #[inline(always)]
    fn hash_all_seeded(
        elements: &[Self],
        _seed: u64,
        hashes: &mut [u64; crate::kernel::agg::sets::AHEAD],
    ) {
        Self::hash_all(elements, hashes);
    }

    #[inline(always)]
    fn is_same(&self, other: &Self) -> bool {
        self.key == other.key
    }

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.tally.combine(&other.tally);
    }
}

/// The first table of a map of the row-by-row engine, and with how many elements it grows.
/// Each table after it has twice the slots and takes twice the elements.
#[derive(Copy, Clone, PartialEq, Eq)]
struct FirstTable {
    capacity: usize,
    limit: usize,
}

/// With the load factor that the server has by default.
const LEGACY_MAP: FirstTable = FirstTable { capacity: 8, limit: 5 };

/// An element of the map of a group.
trait Counted: Slot + Send + Sync {
    /// Whether elements that go to a set one by one have the slots there that a
    /// [`LEGACY_MAP`] gives them.
    const IS_LEGACY: bool;

    fn tally(&self) -> &Tally;
    /// Where the map of the row-by-row engine starts to search for the value.
    fn legacy_hash(&self) -> u64;
}

impl Counted for Number {
    const IS_LEGACY: bool = true;

    #[inline(always)]
    fn tally(&self) -> &Tally {
        &self.tally
    }

    fn legacy_hash(&self) -> u64 {
        self.hash()
    }
}

/// A text with its rows.
#[repr(transparent)]
struct Text<E> {
    word: Word<Tally>,
    encoding: PhantomData<E>,
}

impl<E> Copy for Text<E> {}

impl<E> Clone for Text<E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: Encoding + Send + Sync> Slot for Text<E> {
    const FREE: Self = Self { word: Word::FREE, encoding: PhantomData };

    const ONE_BY_ONE: bool = true;

    #[inline(always)]
    fn is_free(&self) -> bool {
        self.word.is_free()
    }

    #[inline(always)]
    fn hash(&self) -> u64 {
        self.word.hash()
    }

    #[inline(always)]
    fn is_same(&self, other: &Self) -> bool {
        self.word.is_same(&other.word)
    }

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.word.combine(&other.word);
    }

    #[inline(always)]
    fn own(&self, heap: &mut Heap) -> KernelResult<Self> {
        Ok(Self { word: self.word.own(heap)?, ..*self })
    }
}

impl<E: Encoding + Send + Sync> Counted for Text<E> {
    const IS_LEGACY: bool = false;

    #[inline(always)]
    fn tally(&self) -> &Tally {
        &self.word.kept
    }

    /// `Chars.hashCode` and `Utf8s.hashCode`.
    fn legacy_hash(&self) -> u64 {
        let add = |hash: i32, unit: i32| hash.wrapping_mul(31).wrapping_add(unit);
        let bytes = self.word.bytes();
        let hash = match size_of::<E::Unit>() {
            1 => bytes
                .iter()
                .fold(0, |hash, &byte| add(hash, byte as i8 as i32)),
            _ => {
                let units = bytes.as_chunks::<2>().0.iter();
                units.fold(0, |hash, &unit| add(hash, u16::from_le_bytes(unit) as i32))
            }
        };
        hash as i64 as u64
    }
}

/// How the values of an argument become elements, and the winner a result.
trait Values: Send + Sync + 'static {
    type Element: Counted + 'static;
    type Value: Value;
    type Result: Value + Send + 'static;

    /// The element of a row, free for one without a value.
    ///
    /// # Safety
    /// The value is readable, as long as the element lives.
    unsafe fn element(value: Self::Value, token: i64) -> KernelResult<Self::Element>;

    fn result(winner: Option<&Self::Element>) -> KernelResult<Self::Result>;
}

/// The values of `T`, by a key of 64 bits.
struct Numbers<T>(PhantomData<T>);

/// A value that `mode` counts by a key, which is not [`LONG_NULL`] unless the value is NULL.
pub trait Keyed: Nullable + Send + Sync + 'static {
    fn key(self) -> i64;
    fn of_key(key: i64) -> Self;
}

impl Keyed for i64 {
    #[inline(always)]
    fn key(self) -> i64 {
        self
    }

    fn of_key(key: i64) -> Self {
        key
    }
}

impl Keyed for i32 {
    #[inline(always)]
    fn key(self) -> i64 {
        self as i64
    }

    fn of_key(key: i64) -> Self {
        key as i32
    }
}

/// The bits, which are those of 0.0 for -0.0.
impl Keyed for f64 {
    #[inline(always)]
    fn key(self) -> i64 {
        (self + 0.0).to_bits() as i64
    }

    fn of_key(key: i64) -> Self {
        f64::from_bits(key as u64)
    }
}

impl<T: Keyed> Values for Numbers<T> {
    type Element = Number;
    type Value = T;
    type Result = T;

    #[inline(always)]
    unsafe fn element(value: T, first: i64) -> KernelResult<Number> {
        let key = if value.is_null() {
            LONG_NULL
        } else {
            value.key()
        };
        Ok(Number { key, tally: Tally { rows: 1, first } })
    }

    fn result(winner: Option<&Number>) -> KernelResult<T> {
        Ok(winner.map_or(T::NULL, |winner| T::of_key(winner.key)))
    }
}

/// The texts of `V` in the encoding `E`.
struct Texts<E, V>(PhantomData<(E, V)>);

impl<E: Encoding + Send + Sync + 'static, V: Source + Send + Sync + 'static> Values
    for Texts<E, V>
{
    type Element = Text<E>;
    type Value = V;
    type Result = View;

    #[inline(always)]
    unsafe fn element(value: V, first: i64) -> KernelResult<Text<E>> {
        // SAFETY: forwarded to the caller.
        let word = unsafe { Word::of::<E>(value, Tally { rows: 1, first }) }?;
        Ok(Text { word, encoding: PhantomData })
    }

    fn result(winner: Option<&Text<E>>) -> KernelResult<View> {
        winner.map_or(Ok(View::NULL), |winner| winner.word.view::<E>())
    }
}

/// The rows of a group.
#[repr(C)]
struct Tallies<S> {
    values: Set<S>,
    /// The token of the last row while the rows come in their order, and from the first
    /// other one on [`Tallies::UNORDERED`], behind which no token comes.
    last: i64,
}

impl<S> Copy for Tallies<S> {}

impl<S> Clone for Tallies<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: Slot> Tallies<S> {
    const EMPTY: Self = Self { values: Set::EMPTY, last: i64::MIN };
    const UNORDERED: i64 = i64::MAX;

    /// These rows and one with `token` behind them.
    #[inline(always)]
    fn with_token(self, token: i64) -> Self {
        let last = select_unpredictable(token > self.last, token, Self::UNORDERED);
        Self { last, ..self }
    }

    /// These rows and those with `tokens` behind them.
    #[inline(always)]
    fn with_tokens(self, tokens: &[i64]) -> Self {
        let (Some(&first), Some(&last)) = (tokens.first(), tokens.last()) else {
            return self;
        };
        let pairs = tokens.iter().zip(&tokens[1..]);
        let is_ordered = pairs.fold(first > self.last, |is_ordered, (a, b)| is_ordered & (a < b));
        let last = if is_ordered { last } else { Self::UNORDERED };
        Self { last, ..self }
    }

    fn merge(self, from: Self, heap: &mut Heap) -> KernelResult<Self> {
        let last = match (self.values.count, from.values.count) {
            (_, 0) => self.last,
            (0, _) => from.last,
            _ => Self::UNORDERED,
        };
        Ok(Self {
            values: self.values.merge(from.values, heap)?,
            last,
        })
    }
}

/// Which of the values that have as many rows is the result.
#[derive(Copy, Clone)]
enum Ties {
    /// The first one in the map of the row-by-row engine, which begins with this table.
    Map(FirstTable),
    /// The one whose first row comes first.
    FirstRow,
}

/// `mode` of values other than BOOLEAN.
struct Mode<V> {
    ties: Ties,
    values: PhantomData<V>,
}

/// `mode` of a LONG, a DOUBLE or the keys of a SYMBOL column.
pub fn of_numbers<T: Keyed>(load_factor: f64) -> KernelResult<impl Aggregate> {
    Mode::<Numbers<T>>::new(load_factor)
}

/// `mode` of the keys of a computed SYMBOL, which depend on the threads.
pub fn of_computed_keys() -> impl Aggregate {
    Mode::<Numbers<i32>> { ties: Ties::FirstRow, values: PhantomData }
}

/// `mode` of the texts of `V` in the encoding `E`.
pub fn of_texts<E: Encoding + Send + Sync + 'static, V: Source + Send + Sync + 'static>(
    load_factor: f64,
) -> KernelResult<impl Aggregate> {
    Mode::<Texts<E, V>>::new(load_factor)
}

impl<V: Values> Mode<V> {
    fn new(load_factor: f64) -> KernelResult<Self> {
        if !(0.01..1.0).contains(&load_factor) {
            return Err(KernelError::invalid(format!(
                "a map with the load factor {load_factor}"
            )));
        }
        const VALUES: f64 = 4.0;
        let capacity = ((VALUES / load_factor) as usize)
            .checked_next_power_of_two()
            .ok_or_else(|| {
                KernelError::invalid(format!("a map with the load factor {load_factor}"))
            })?;
        let limit = (capacity as f64 * load_factor) as usize;
        Ok(Self {
            ties: Ties::Map(FirstTable { capacity, limit }),
            values: PhantomData,
        })
    }

    fn add_rows(
        args: &[Vector],
        sel: Sel,
        tokens: Column<i64>,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V::Value>::of(argument(args, 0)?, sel)?;
        add_elements::<false, V::Element>(
            groups,
            sel,
            heap,
            // SAFETY: the values of the batch are readable for the call.
            #[inline(always)]
            |row| unsafe { V::element(values.at(row), tokens.at(row)) },
        )?;
        Ok(())
    }

    /// The element with the most rows, and of several the one that [`Ties`] tells.
    fn winner<'a>(
        &self,
        tallies: Tallies<V::Element>,
        order: &mut MapOrder<'a, V::Element>,
    ) -> KernelResult<Option<&'a V::Element>> {
        let (mut winner, mut most, mut has_others) = (None, 0, false);
        for element in tallies.values.iter::<'a>() {
            let rows = element.tally().rows;
            if rows > most {
                (winner, most, has_others) = (Some(element), rows, false);
            } else {
                has_others |= rows == most;
            }
        }
        if !has_others {
            return Ok(winner);
        }
        let with_most = |element: &&V::Element| element.tally().rows == most;
        match self.ties {
            Ties::FirstRow => {
                let candidates = tallies.values.iter::<'a>().filter(with_most);
                Ok(candidates.min_by_key(|element| element.tally().first))
            }
            Ties::Map(LEGACY_MAP)
                if V::Element::IS_LEGACY && tallies.last != Tallies::<V::Element>::UNORDERED =>
            {
                Ok(winner)
            }
            Ties::Map(first_table) => {
                order.fill(tallies.values, first_table)?;
                Ok(order.iter().find(with_most))
            }
        }
    }
}

/// An element of the map of the row-by-row engine, with its hash there.
type Placed<'a, S> = (u64, &'a S);

/// The order of the elements of a group in the map of the row-by-row engine.
struct MapOrder<'a, S> {
    /// The elements behind the tokens of their first rows. Everything that the map asks
    /// for lies in place: the elements themselves are all over the memory.
    elements: AcVec<(i64, Placed<'a, S>)>,
    slots: AcVec<Option<Placed<'a, S>>>,
    /// The slots of the smaller map that the map grows from.
    old: AcVec<Option<Placed<'a, S>>>,
}

impl<'a, S: Counted> MapOrder<'a, S> {
    fn new(heap: &Heap) -> Self {
        Self {
            elements: AcVec::new_in(heap.allocator().clone()),
            slots: AcVec::new_in(heap.allocator().clone()),
            old: AcVec::new_in(heap.allocator().clone()),
        }
    }

    /// Adds the elements of `set` to the map one by one, in the order of their first
    /// rows, as `GroupByLongLongHashMap` and the maps of texts do.
    fn fill(&mut self, set: Set<S>, first: FirstTable) -> KernelResult<()> {
        self.elements.clear();
        self.elements.extend(
            set.iter::<'a>()
                .map(|element| (element.tally().first, (element.legacy_hash(), element))),
        )?;
        self.elements.sort_unstable_by_key(|&(first, _)| first);
        let FirstTable { mut capacity, mut limit } = first;
        self.slots.clear();
        self.slots.extend(repeat_n(None, capacity))?;
        for (index, &(_, element)) in self.elements.iter().enumerate() {
            put(&mut self.slots, element);
            if index + 1 >= limit {
                capacity *= 2;
                limit *= 2;
                std::mem::swap(&mut self.slots, &mut self.old);
                self.slots.clear();
                self.slots.extend(repeat_n(None, capacity))?;
                for &element in self.old.iter().flatten() {
                    put(&mut self.slots, element);
                }
            }
        }
        Ok(())
    }

    fn iter(&self) -> impl Iterator<Item = &'a S> + '_ {
        self.slots.iter().flatten().map(|&(_, element)| element)
    }
}

/// Puts `element` into the first free slot from that of its hash on. There is one: the
/// map grows before it is full.
fn put<'a, S>(slots: &mut [Option<Placed<'a, S>>], element: Placed<'a, S>) {
    let start = element.0 as usize & (slots.len() - 1);
    let (before, from) = slots.split_at_mut(start);
    let mut found = from.iter_mut().chain(before);
    if let Some(slot) = found.find(|slot| slot.is_none()) {
        *slot = Some(element);
    }
}

type PlacedRaw<S> = (u64, NonNull<S>);
type TimedRaw<S> = (i64, PlacedRaw<S>);

/// Puts raw `(hash, ptr)` into the first free slot from that of its hash on.
fn put_raw<S>(slots: &mut [Option<PlacedRaw<S>>], element: PlacedRaw<S>) {
    let start = element.0 as usize & (slots.len() - 1);
    let (before, from) = slots.split_at_mut(start);
    let mut found = from.iter_mut().chain(before);
    if let Some(slot) = found.find(|slot| slot.is_none()) {
        *slot = Some(element);
    }
}

/// Element count below which `Mode::finish_step` and `Mode::merge_step` run inline in one shot
/// with zero resume-state overhead.
const FAST_STEP_THRESHOLD: usize = 4_096;
/// Slots processed per bounded step of `Mode::merge_step`.
const MERGE_STEP_SLOTS: usize = 32_768;
/// Work units (elements sorted/merged, half-slots scanned, or half random probes) per bounded
/// step of `Mode::finish_step`. Tuned to ~1 ms on Apple Silicon / x86-64 so cancellation fires
/// well under 10 ms even on multi-million-distinct `mode()`.
const FINISH_STEP_WORK: usize = 16_384;
/// Initial run size sorted with `sort_unstable_by_key` before resumable bottom-up merge passes.
const SORT_RUN_LEN: usize = 4_096;

/// Resumable state for merging two large [`Tallies`] sets across bounded steps.
struct ModeMergeState<S> {
    step: SetMergeStep<S>,
    last: i64,
}

// SAFETY: `SetMergeStep<S>` points into `Heap`-owned blocks that remain valid and unshared for
// the merge.
unsafe impl<S: Send> Send for ModeMergeState<S> {}

impl<S: Send + 'static> MergeStep for ModeMergeState<S> {
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

enum FinishPhase<S> {
    Scan {
        slot_idx: usize,
        winner: Option<NonNull<S>>,
        most: i64,
        has_others: bool,
    },
    FirstRow {
        slot_idx: usize,
        most: i64,
        best: Option<NonNull<S>>,
        best_first: i64,
    },
    Collect {
        slot_idx: usize,
        most: i64,
        first_table: FirstTable,
    },
    SortRuns {
        pos: usize,
        most: i64,
        first_table: FirstTable,
    },
    InitSortBuf {
        most: i64,
        first_table: FirstTable,
    },
    MergePass {
        width: usize,
        pos: usize,
        i: usize,
        j: usize,
        out: usize,
        dst_is_buf: bool,
        most: i64,
        first_table: FirstTable,
    },
    FillZero {
        elem_idx: usize,
        capacity: usize,
        limit: usize,
        rehash_idx: Option<usize>,
        most: i64,
    },
    Fill {
        elem_idx: usize,
        capacity: usize,
        limit: usize,
        rehash_idx: Option<usize>,
        most: i64,
    },
    FindWinner {
        slot_idx: usize,
        most: i64,
    },
}

/// Resumable state for finalizing a batch of [`Mode`] groups across bounded `Progress::NotDone`
/// calls. Every buffer is allocated through `QdbAllocator` so cancellation or drop mid-step frees
/// all memory cleanly with zero leaks. `NonNull` gives `Option<(u64, NonNull<S>)>` a 16-byte
/// niche layout instead of 24 bytes.
struct ModeFinishState<V: Values> {
    row_idx: usize,
    results: AcVec<V::Result>,
    elements: AcVec<TimedRaw<V::Element>>,
    sort_buf: AcVec<TimedRaw<V::Element>>,
    slots: AcVec<Option<PlacedRaw<V::Element>>>,
    old: AcVec<Option<PlacedRaw<V::Element>>>,
    phase: FinishPhase<V::Element>,
}

// SAFETY: pointers inside `ModeFinishState` reference immutable elements owned by the finalized
// `Grouping` while the reader is active, and `GroupReader` is owned by one thread at a time.
unsafe impl<V: Values> Send for ModeFinishState<V> {}

impl<V: Values> FinishStep for ModeFinishState<V> {
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl<V: Values> ModeFinishState<V> {
    fn new(row_count: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut results = AcVec::with_capacity_in(row_count, allocator.clone())?;
        results.clear();
        Ok(Self {
            row_idx: 0,
            results,
            elements: AcVec::new_in(allocator.clone()),
            sort_buf: AcVec::new_in(allocator.clone()),
            slots: AcVec::new_in(allocator.clone()),
            old: AcVec::new_in(allocator.clone()),
            phase: FinishPhase::Scan {
                slot_idx: 0,
                winner: None,
                most: 0,
                has_others: false,
            },
        })
    }

    fn reset_row(&mut self) {
        self.elements.clear();
        self.sort_buf.clear();
        self.slots.clear();
        self.old.clear();
        self.phase = FinishPhase::Scan {
            slot_idx: 0,
            winner: None,
            most: 0,
            has_others: false,
        };
    }

    fn advance(&mut self, ties: Ties, states: States) -> KernelResult<bool> {
        let mut budget = FINISH_STEP_WORK;
        let n_rows = states.len();
        while self.row_idx < n_rows && budget > 0 {
            let state = states
                .get(self.row_idx)
                .ok_or_else(|| KernelError::invalid("mode finish state index out of bounds"))?;
            let tallies: Tallies<V::Element> = state.read();
            let set_slots = tallies.values.slots();
            match self.phase {
                FinishPhase::Scan { mut slot_idx, mut winner, mut most, mut has_others } => {
                    let step_slots = budget.saturating_mul(2);
                    let end = slot_idx.saturating_add(step_slots).min(set_slots.len());
                    for slot in &set_slots[slot_idx..end] {
                        if !slot.is_free() {
                            let rows = slot.tally().rows;
                            if rows > most {
                                winner = Some(NonNull::from(slot));
                                most = rows;
                                has_others = false;
                            } else {
                                has_others |= rows == most;
                            }
                        }
                    }
                    let done_slots = end - slot_idx;
                    slot_idx = end;
                    budget = budget.saturating_sub(done_slots.div_ceil(2).max(1));
                    if slot_idx < set_slots.len() {
                        self.phase = FinishPhase::Scan { slot_idx, winner, most, has_others };
                    } else if !has_others
                        || (matches!(ties, Ties::Map(LEGACY_MAP))
                            && V::Element::IS_LEGACY
                            && tallies.last != Tallies::<V::Element>::UNORDERED)
                    {
                        // SAFETY: `winner` points into `tallies.values`, alive for this call.
                        let res = V::result(winner.map(|ptr| unsafe { ptr.as_ref() }))?;
                        self.results.push(res)?;
                        self.row_idx += 1;
                        self.reset_row();
                    } else {
                        match ties {
                            Ties::FirstRow => {
                                self.phase = FinishPhase::FirstRow {
                                    slot_idx: 0,
                                    most,
                                    best: None,
                                    best_first: i64::MAX,
                                };
                            }
                            Ties::Map(first_table) => {
                                self.elements.clear();
                                self.elements.reserve(tallies.values.count)?;
                                self.phase =
                                    FinishPhase::Collect { slot_idx: 0, most, first_table };
                            }
                        }
                    }
                }
                FinishPhase::FirstRow { mut slot_idx, most, mut best, mut best_first } => {
                    let step_slots = budget.saturating_mul(2);
                    let end = slot_idx.saturating_add(step_slots).min(set_slots.len());
                    for slot in &set_slots[slot_idx..end] {
                        if !slot.is_free() {
                            let tally = slot.tally();
                            if tally.rows == most && (best.is_none() || tally.first < best_first) {
                                best = Some(NonNull::from(slot));
                                best_first = tally.first;
                            }
                        }
                    }
                    let done_slots = end - slot_idx;
                    slot_idx = end;
                    budget = budget.saturating_sub(done_slots.div_ceil(2).max(1));
                    if slot_idx < set_slots.len() {
                        self.phase = FinishPhase::FirstRow { slot_idx, most, best, best_first };
                    } else {
                        // SAFETY: `best` points into `tallies.values`, alive for this call.
                        let res = V::result(best.map(|ptr| unsafe { ptr.as_ref() }))?;
                        self.results.push(res)?;
                        self.row_idx += 1;
                        self.reset_row();
                    }
                }
                FinishPhase::Collect { mut slot_idx, most, first_table } => {
                    let step_slots = budget.saturating_mul(2);
                    let end = slot_idx.saturating_add(step_slots).min(set_slots.len());
                    for slot in &set_slots[slot_idx..end] {
                        if !slot.is_free() {
                            self.elements.push((
                                slot.tally().first,
                                (slot.legacy_hash(), NonNull::from(slot)),
                            ))?;
                        }
                    }
                    let done_slots = end - slot_idx;
                    slot_idx = end;
                    budget = budget.saturating_sub(done_slots.div_ceil(2).max(1));
                    if slot_idx < set_slots.len() {
                        self.phase = FinishPhase::Collect { slot_idx, most, first_table };
                    } else {
                        self.phase = FinishPhase::SortRuns { pos: 0, most, first_table };
                    }
                }
                FinishPhase::SortRuns { mut pos, most, first_table } => {
                    let len = self.elements.len();
                    while pos < len && budget > 0 {
                        let end = (pos + SORT_RUN_LEN).min(len);
                        self.elements[pos..end].sort_unstable_by_key(|&(first, _)| first);
                        let run = end - pos;
                        pos = end;
                        budget = budget.saturating_sub(run);
                    }
                    if pos < len {
                        self.phase = FinishPhase::SortRuns { pos, most, first_table };
                    } else if len <= SORT_RUN_LEN {
                        self.slots.clear();
                        self.slots.reserve(first_table.capacity)?;
                        self.phase = FinishPhase::FillZero {
                            elem_idx: 0,
                            capacity: first_table.capacity,
                            limit: first_table.limit,
                            rehash_idx: None,
                            most,
                        };
                    } else {
                        self.sort_buf.clear();
                        self.sort_buf.reserve(len)?;
                        self.phase = FinishPhase::InitSortBuf { most, first_table };
                    }
                }
                FinishPhase::InitSortBuf { most, first_table } => {
                    let len = self.elements.len();
                    let rem = len - self.sort_buf.len();
                    let take = rem.min(budget.saturating_mul(4));
                    self.sort_buf
                        .extend(repeat_n((0, (0, NonNull::dangling())), take))?;
                    budget = budget.saturating_sub(take.div_ceil(4).max(1));
                    if self.sort_buf.len() >= len {
                        self.phase = FinishPhase::MergePass {
                            width: SORT_RUN_LEN,
                            pos: 0,
                            i: 0,
                            j: SORT_RUN_LEN.min(len),
                            out: 0,
                            dst_is_buf: true,
                            most,
                            first_table,
                        };
                    }
                }
                FinishPhase::MergePass {
                    mut width,
                    mut pos,
                    mut i,
                    mut j,
                    mut out,
                    mut dst_is_buf,
                    most,
                    first_table,
                } => {
                    let len = self.elements.len();
                    while width < len && budget > 0 {
                        let (src, dst) = if dst_is_buf {
                            (&self.elements[..], &mut self.sort_buf[..])
                        } else {
                            (&self.sort_buf[..], &mut self.elements[..])
                        };
                        while pos < len && budget > 0 {
                            let mid = (pos + width).min(len);
                            let end = (pos + width * 2).min(len);
                            while i < mid && j < end && budget > 0 {
                                if src[i].0 <= src[j].0 {
                                    dst[out] = src[i];
                                    i += 1;
                                } else {
                                    dst[out] = src[j];
                                    j += 1;
                                }
                                out += 1;
                                budget -= 1;
                            }
                            if i < mid && j >= end && budget > 0 {
                                let take = (mid - i).min(budget);
                                dst[out..out + take].copy_from_slice(&src[i..i + take]);
                                i += take;
                                out += take;
                                budget -= take;
                            }
                            if j < end && i >= mid && budget > 0 {
                                let take = (end - j).min(budget);
                                dst[out..out + take].copy_from_slice(&src[j..j + take]);
                                j += take;
                                out += take;
                                budget -= take;
                            }
                            if out == end {
                                pos = end;
                                i = pos;
                                j = (pos + width).min(len);
                                out = pos;
                            }
                        }
                        if pos >= len {
                            width = width.saturating_mul(2);
                            dst_is_buf = !dst_is_buf;
                            pos = 0;
                            i = 0;
                            j = width.min(len);
                            out = 0;
                        }
                    }
                    if width < len {
                        self.phase = FinishPhase::MergePass {
                            width,
                            pos,
                            i,
                            j,
                            out,
                            dst_is_buf,
                            most,
                            first_table,
                        };
                    } else {
                        if !dst_is_buf {
                            std::mem::swap(&mut self.elements, &mut self.sort_buf);
                        }
                        let allocator = self.sort_buf.allocator().clone();
                        self.sort_buf = AcVec::new_in(allocator);
                        self.slots.clear();
                        self.slots.reserve(first_table.capacity)?;
                        self.phase = FinishPhase::FillZero {
                            elem_idx: 0,
                            capacity: first_table.capacity,
                            limit: first_table.limit,
                            rehash_idx: None,
                            most,
                        };
                    }
                }
                FinishPhase::FillZero { elem_idx, capacity, limit, rehash_idx, most } => {
                    let rem = capacity - self.slots.len();
                    let take = rem.min(budget.saturating_mul(4));
                    self.slots.extend(repeat_n(None, take))?;
                    budget = budget.saturating_sub(take.div_ceil(4).max(1));
                    if self.slots.len() >= capacity {
                        self.phase =
                            FinishPhase::Fill { elem_idx, capacity, limit, rehash_idx, most };
                    }
                }
                FinishPhase::Fill {
                    mut elem_idx,
                    mut capacity,
                    mut limit,
                    mut rehash_idx,
                    most,
                } => {
                    let elem_len = self.elements.len();
                    let mut grew = false;
                    while budget > 0 {
                        if let Some(mut ri) = rehash_idx {
                            let old_len = self.old.len();
                            let step = budget.div_ceil(2);
                            let end = ri.saturating_add(step).min(old_len);
                            let mut probes = 0usize;
                            for slot in &self.old[ri..end] {
                                if let Some(element) = *slot {
                                    put_raw(&mut self.slots, element);
                                    probes += 1;
                                }
                            }
                            let done = end - ri;
                            ri = end;
                            budget =
                                budget.saturating_sub(probes.saturating_mul(2).max(done).max(1));
                            if ri >= old_len {
                                self.old.clear();
                                rehash_idx = None;
                            } else {
                                rehash_idx = Some(ri);
                                break;
                            }
                        }
                        if elem_idx >= elem_len || budget == 0 {
                            break;
                        }
                        let element = self.elements[elem_idx].1;
                        put_raw(&mut self.slots, element);
                        elem_idx += 1;
                        budget = budget.saturating_sub(2);
                        if elem_idx >= limit {
                            capacity *= 2;
                            limit *= 2;
                            std::mem::swap(&mut self.slots, &mut self.old);
                            self.slots.clear();
                            self.slots.reserve(capacity)?;
                            self.phase = FinishPhase::FillZero {
                                elem_idx,
                                capacity,
                                limit,
                                rehash_idx: Some(0),
                                most,
                            };
                            grew = true;
                            break;
                        }
                    }
                    if !grew {
                        if rehash_idx.is_none() && elem_idx >= elem_len {
                            let allocator = self.elements.allocator().clone();
                            self.elements = AcVec::new_in(allocator.clone());
                            self.old = AcVec::new_in(allocator);
                            self.phase = FinishPhase::FindWinner { slot_idx: 0, most };
                        } else {
                            self.phase =
                                FinishPhase::Fill { elem_idx, capacity, limit, rehash_idx, most };
                        }
                    }
                }
                FinishPhase::FindWinner { mut slot_idx, most } => {
                    let slot_len = self.slots.len();
                    let step_slots = budget.saturating_mul(2);
                    let end = slot_idx.saturating_add(step_slots).min(slot_len);
                    let mut found: Option<NonNull<V::Element>> = None;
                    for slot in &self.slots[slot_idx..end] {
                        if let Some((_, ptr)) = *slot {
                            // SAFETY: `ptr` points into `tallies.values`, alive for this call.
                            if unsafe { ptr.as_ref() }.tally().rows == most {
                                found = Some(ptr);
                                break;
                            }
                        }
                    }
                    let done = end - slot_idx;
                    slot_idx = end;
                    budget = budget.saturating_sub(done.div_ceil(2).max(1));
                    if found.is_some() || slot_idx >= slot_len {
                        // SAFETY: `found` points into `tallies.values`, alive for this call.
                        let res = V::result(found.map(|ptr| unsafe { ptr.as_ref() }))?;
                        self.results.push(res)?;
                        self.row_idx += 1;
                        self.reset_row();
                    } else {
                        self.phase = FinishPhase::FindWinner { slot_idx, most };
                    }
                }
            }
        }
        Ok(self.row_idx == n_rows)
    }
}

impl<V: Values> Aggregate for Mode<V> {
    fn state_size(&self) -> usize {
        size_of::<Tallies<V::Element>>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn is_morsel_ordered(&self) -> bool {
        false
    }

    fn init(&self, states: States) {
        states
            .iter()
            .for_each(|state| state.write(Tallies::<V::Element>::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        Self::add_rows(args, sel, tokens, states, heap)?;
        each_row(
            states,
            states.is_far(),
            sel,
            |row| tokens.at(row),
            |state, token| {
                state.write(state.read::<Tallies<V::Element>>().with_token(token));
            },
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        Self::add_rows(args, sel, tokens, state, heap)?;
        let mut tallies: Tallies<V::Element> = state.read();
        if let (Sel::All(_), Some(tokens)) = (sel, tokens.dense()) {
            tallies = tallies.with_tokens(tokens);
        } else {
            sel.for_each(|row| tallies = tallies.with_token(tokens.at(row)));
        }
        state.write(tallies);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let (tallies, other): (Tallies<V::Element>, _) = (into.read(), from.read());
            into.write(tallies.merge(other, heap)?);
            Ok(())
        })
    }

    fn merge_step(
        &self,
        into: State,
        from: SharedState,
        heap: &mut Heap,
        resume: &mut Option<Box<dyn MergeStep, QdbAllocator>>,
    ) -> KernelResult<bool> {
        if resume.is_none() {
            let (tallies, other): (Tallies<V::Element>, Tallies<V::Element>) =
                (into.read(), from.read());
            let (into_set, less_set) = if tallies.values.count < other.values.count {
                (other.values, tallies.values)
            } else {
                (tallies.values, other.values)
            };
            if less_set.count == 0
                || (less_set.count <= FAST_STEP_THRESHOLD && !into_set.is_full(less_set.count))
            {
                into.write(tallies.merge(other, heap)?);
                return Ok(true);
            }
            let last = match (tallies.values.count, other.values.count) {
                (_, 0) => tallies.last,
                (0, _) => other.last,
                _ => Tallies::<V::Element>::UNORDERED,
            };
            match tallies.values.prepare_merge_step(other.values, heap)? {
                Ok(values) => {
                    into.write(Tallies { values, last });
                    return Ok(true);
                }
                Err(step) => {
                    let state =
                        Box::try_new_in(ModeMergeState { step, last }, heap.allocator().clone())?;
                    *resume = Some(state);
                }
            }
        }
        let state = resume
            .as_mut()
            .and_then(|s| s.as_any_mut().downcast_mut::<ModeMergeState<V::Element>>())
            .ok_or_else(|| KernelError::invalid("invalid mode merge resume state"))?;
        if let Some(values) = state.step.advance(MERGE_STEP_SLOTS, heap)? {
            let last = state.last;
            *resume = None;
            into.write(Tallies { values, last });
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

impl<V: Values> Finish for Mode<V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut order = MapOrder::new(heap);
        let out = out.dense::<V::Result>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            *out = V::result(self.winner(state.read(), &mut order)?)?;
        }
        Ok(())
    }

    fn prepare_finish_step(
        &self,
        states: States,
        heap: &mut Heap,
        resume: &mut Option<Box<dyn FinishStep, QdbAllocator>>,
    ) -> KernelResult<bool> {
        if resume.is_none() {
            let mut total = 0usize;
            for state in states.iter() {
                total = total.saturating_add(state.read::<Tallies<V::Element>>().values.count);
                if total > FAST_STEP_THRESHOLD {
                    break;
                }
            }
            if total <= FAST_STEP_THRESHOLD {
                return Ok(true);
            }
            let state = Box::try_new_in(
                ModeFinishState::<V>::new(states.len(), heap.allocator())?,
                heap.allocator().clone(),
            )?;
            *resume = Some(state);
        }
        let step = resume
            .as_mut()
            .and_then(|s| s.as_any_mut().downcast_mut::<ModeFinishState<V>>())
            .ok_or_else(|| KernelError::invalid("invalid mode finish resume state"))?;
        step.advance(self.ties, states)
    }

    fn complete_finish_step(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
        resume: &mut Option<Box<dyn FinishStep, QdbAllocator>>,
    ) -> KernelResult<()> {
        if let Some(mut boxed) = resume.take() {
            let step = boxed
                .as_any_mut()
                .downcast_mut::<ModeFinishState<V>>()
                .ok_or_else(|| KernelError::invalid("invalid mode finish resume state"))?;
            let dst = out.dense::<V::Result>(states.len())?;
            dst.copy_from_slice(&step.results);
            return Ok(());
        }
        self.finish(states, out, heap, errors)
    }
}
