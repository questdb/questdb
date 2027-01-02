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
use crate::kernel::agg::sets::{add_elements, Set, SetMergeStep, Slot, AHEAD};
use crate::kernel::agg::types::{numbers, Bool, Nullable, Source, LONG_NULL};
use crate::kernel::agg::union::{ModeUnionResult, PartRuns, Union, MAX_PART_TASKS};
use crate::kernel::agg::words::{Kept, Word};
use crate::kernel::agg::{
    Aggregate, Finish, FinishStep, Groups, MergeStep, SharedState, SharedStates, State, States,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::{Encoding, View};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::any::Any;
use std::hint::select_unpredictable;
use std::iter::repeat_n;
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::simd::cmp::{SimdOrd, SimdPartialEq};
use std::simd::num::SimdUint;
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
    fn hash_all(elements: &[Self], hashes: &mut [u64; AHEAD]) {
        const MULT: Simd<u64, 8> = Simd::splat(0x1656_6791_9E37_79F9);
        const S37: Simd<u64, 8> = Simd::splat(37);
        const S32: Simd<u64, 8> = Simd::splat(32);
        let (lanes, _) = hashes.as_chunks_mut::<8>();
        let (eights, rest) = elements.as_chunks::<8>();
        for (elems, out) in eights.iter().zip(&mut *lanes) {
            let k = Simd::from_array([
                elems[0].key as u64,
                elems[1].key as u64,
                elems[2].key as u64,
                elems[3].key as u64,
                elems[4].key as u64,
                elems[5].key as u64,
                elems[6].key as u64,
                elems[7].key as u64,
            ]);
            let h = (k ^ (k >> S37)) * MULT;
            *out = (h ^ (h >> S32)).to_array();
        }
        if let (Some(out), false) = (lanes.get_mut(eights.len()), rest.is_empty()) {
            let mut keys = [0u64; 8];
            for (dst, elem) in keys.iter_mut().zip(rest) {
                *dst = elem.key as u64;
            }
            let k = Simd::from_array(keys);
            let h = (k ^ (k >> S37)) * MULT;
            *out = (h ^ (h >> S32)).to_array();
        }
    }

    #[inline(always)]
    fn hash_seeded(&self, _seed: u64) -> u64 {
        // `Number` has `IS_LEGACY = true` and preserves the legacy table probe order for ties.
        self.hash()
    }

    #[inline(always)]
    fn hash_all_seeded(elements: &[Self], _seed: u64, hashes: &mut [u64; AHEAD]) {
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
    fn hash_all_seeded(elements: &[Self], seed: u64, hashes: &mut [u64; AHEAD]) {
        // SAFETY: `Text<E>` is `#[repr(transparent)]` over `Word<Tally>`.
        let words = unsafe {
            std::slice::from_raw_parts(elements.as_ptr().cast::<Word<Tally>>(), elements.len())
        };
        Word::<Tally>::hash_all_seeded(words, seed, hashes);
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
        if value.is_null() {
            return Ok(Number::FREE);
        }
        Ok(Number { key: value.key(), tally: Tally { rows: 1, first } })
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
        let last = if heap.reown_on_merge && from.values.count > 0 {
            Self::UNORDERED
        } else {
            match (self.values.count, from.values.count) {
                (_, 0) => self.last,
                (0, _) => from.last,
                _ => Self::UNORDERED,
            }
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
    tier: Tier,
    values: PhantomData<V>,
}

/// `mode` of a LONG, a DOUBLE or the keys of a SYMBOL column.
#[cfg(test)]
pub fn of_numbers<T: Keyed>(load_factor: f64) -> KernelResult<impl Aggregate> {
    of_numbers_with_tier::<T>(load_factor, Tier::detect())
}

/// `mode` of a LONG, a DOUBLE or the keys of a SYMBOL column compiled for `tier`.
pub fn of_numbers_with_tier<T: Keyed>(
    load_factor: f64,
    tier: Tier,
) -> KernelResult<impl Aggregate> {
    Mode::<Numbers<T>>::new(load_factor, tier)
}

/// `mode` of the keys of a computed SYMBOL, which depend on the threads, compiled for `tier`.
pub fn of_computed_keys_with_tier(tier: Tier) -> impl Aggregate {
    Mode::<Numbers<i32>> { ties: Ties::FirstRow, tier, values: PhantomData }
}

/// `mode` of the texts of `V` in the encoding `E`.
#[cfg(test)]
pub fn of_texts<E: Encoding + Send + Sync + 'static, V: Source + Send + Sync + 'static>(
    load_factor: f64,
) -> KernelResult<impl Aggregate> {
    of_texts_with_tier::<E, V>(load_factor, Tier::detect())
}

/// `mode` of the texts of `V` in the encoding `E` compiled for `tier`.
pub fn of_texts_with_tier<
    E: Encoding + Send + Sync + 'static,
    V: Source + Send + Sync + 'static,
>(
    load_factor: f64,
    tier: Tier,
) -> KernelResult<impl Aggregate> {
    Mode::<Texts<E, V>>::new(load_factor, tier)
}

struct AddModeRows<'a, V: Values, G> {
    values: Column<'a, V::Value>,
    tokens: Column<'a, i64>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
    kind: PhantomData<V>,
}

impl<V: Values, G: Groups> SimdTask for AddModeRows<'_, V, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { values, tokens, sel, groups, heap, .. } = self;
        add_elements::<false, V::Element>(
            groups,
            sel,
            heap,
            // SAFETY: the values of the batch are readable for the call.
            #[inline(always)]
            |row| unsafe { V::element(values.at(row), tokens.at(row)) },
        )
    }
}

/// Active row count of `slot`, returning `0` for free slots regardless of tally contents.
#[inline(always)]
fn active_rows<E: Counted>(slot: &E) -> u64 {
    select_unpredictable(slot.is_free(), 0, slot.tally().rows as u64)
}

/// Scans `slots` using 4x `Simd<u64, 8>::simd_max` to find the highest row count `>= prev_most`,
/// returning `(first_slot_idx, slice_most, has_multiple_in_slice)`. Free slots map to `0`.
struct ScanWinner<'a, E> {
    slots: &'a [E],
    prev_most: i64,
}

impl<E: Counted> SimdTask for ScanWinner<'_, E> {
    type Output = (Option<usize>, i64, bool);

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> (Option<usize>, i64, bool) {
        let Self { slots, prev_most } = self;
        let len = slots.len();
        if len < 32 {
            let (mut winner, mut most, mut has_others) = (None, prev_most, false);
            for (idx, slot) in slots.iter().enumerate() {
                if !slot.is_free() {
                    let rows = slot.tally().rows;
                    if rows > most {
                        winner = Some(idx);
                        most = rows;
                        has_others = false;
                    } else if rows == most {
                        has_others = true;
                    }
                }
            }
            return (winner, most, has_others);
        }

        let mut max0 = Simd::<u64, 8>::splat(0);
        let mut max1 = Simd::<u64, 8>::splat(0);
        let mut max2 = Simd::<u64, 8>::splat(0);
        let mut max3 = Simd::<u64, 8>::splat(0);
        let mut i = 0usize;
        while i + 32 <= len {
            let r0 = Simd::from_array([
                active_rows(&slots[i]),
                active_rows(&slots[i + 1]),
                active_rows(&slots[i + 2]),
                active_rows(&slots[i + 3]),
                active_rows(&slots[i + 4]),
                active_rows(&slots[i + 5]),
                active_rows(&slots[i + 6]),
                active_rows(&slots[i + 7]),
            ]);
            let r1 = Simd::from_array([
                active_rows(&slots[i + 8]),
                active_rows(&slots[i + 9]),
                active_rows(&slots[i + 10]),
                active_rows(&slots[i + 11]),
                active_rows(&slots[i + 12]),
                active_rows(&slots[i + 13]),
                active_rows(&slots[i + 14]),
                active_rows(&slots[i + 15]),
            ]);
            let r2 = Simd::from_array([
                active_rows(&slots[i + 16]),
                active_rows(&slots[i + 17]),
                active_rows(&slots[i + 18]),
                active_rows(&slots[i + 19]),
                active_rows(&slots[i + 20]),
                active_rows(&slots[i + 21]),
                active_rows(&slots[i + 22]),
                active_rows(&slots[i + 23]),
            ]);
            let r3 = Simd::from_array([
                active_rows(&slots[i + 24]),
                active_rows(&slots[i + 25]),
                active_rows(&slots[i + 26]),
                active_rows(&slots[i + 27]),
                active_rows(&slots[i + 28]),
                active_rows(&slots[i + 29]),
                active_rows(&slots[i + 30]),
                active_rows(&slots[i + 31]),
            ]);
            max0 = max0.simd_max(r0);
            max1 = max1.simd_max(r1);
            max2 = max2.simd_max(r2);
            max3 = max3.simd_max(r3);
            i += 32;
        }
        let mut slice_max = (max0.simd_max(max1))
            .simd_max(max2.simd_max(max3))
            .reduce_max();
        while i < len {
            slice_max = slice_max.max(active_rows(&slots[i]));
            i += 1;
        }
        let slice_most = slice_max as i64;
        if slice_most == 0 || slice_most < prev_most {
            return (None, prev_most, false);
        }

        let target = Simd::<u64, 8>::splat(slice_max);
        let mut first_idx = None;
        let mut hits = 0usize;
        let mut j = 0usize;
        while j + 8 <= len {
            let r = Simd::from_array([
                active_rows(&slots[j]),
                active_rows(&slots[j + 1]),
                active_rows(&slots[j + 2]),
                active_rows(&slots[j + 3]),
                active_rows(&slots[j + 4]),
                active_rows(&slots[j + 5]),
                active_rows(&slots[j + 6]),
                active_rows(&slots[j + 7]),
            ]);
            let eq = r.simd_eq(target);
            if eq.any() {
                let mask = eq.to_bitmask();
                if first_idx.is_none() {
                    first_idx = Some(j + mask.trailing_zeros() as usize);
                }
                hits += mask.count_ones() as usize;
                if hits >= 2 {
                    return (first_idx, slice_most, true);
                }
            }
            j += 8;
        }
        while j < len {
            if active_rows(&slots[j]) == slice_max {
                if first_idx.is_none() {
                    first_idx = Some(j);
                }
                hits += 1;
                if hits >= 2 {
                    return (first_idx, slice_most, true);
                }
            }
            j += 1;
        }
        (first_idx, slice_most, hits >= 2)
    }
}

impl<V: Values> Mode<V> {
    fn new(load_factor: f64, tier: Tier) -> KernelResult<Self> {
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
            tier,
            values: PhantomData,
        })
    }

    fn add_rows(
        &self,
        args: &[Vector],
        sel: Sel,
        tokens: Column<i64>,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V::Value>::of(argument(args, 0)?, sel)?;
        dispatch(
            self.tier,
            AddModeRows::<V, _> {
                values,
                tokens,
                sel,
                groups,
                heap,
                kind: PhantomData,
            },
        )
    }

    #[inline(always)]
    fn tally_of(element: &V::Element) -> (i64, i64) {
        let tally = element.tally();
        (tally.rows, tally.first)
    }

    /// The element with the most rows, and of several the one that [`Ties`] tells.
    fn winner<'a>(
        &self,
        tallies: Tallies<V::Element>,
        order: &mut MapOrder<V::Element>,
    ) -> KernelResult<Option<&'a V::Element>> {
        if let Some(union_ptr) = tallies.values.union() {
            // SAFETY: the heap owns the union and all parallel merge tasks finished.
            let union = unsafe { union_ptr.as_ref() };
            let result = union
                .mode_result()
                .ok_or_else(|| KernelError::invalid("the tasks of a union did not run"))?;
            return match result {
                ModeUnionResult::Winner(winner) => Ok(winner),
                ModeUnionResult::Tied { most, runs, .. } => match self.ties {
                    Ties::Map(first_table) => {
                        let ptr = order.winner_from_runs(runs, most, first_table)?;
                        // SAFETY: `ptr` points into `union`'s finalized `PartElements`, alive
                        // for the lifetime of the heap.
                        Ok(ptr.map(|p| unsafe { p.as_ref() }))
                    }
                    Ties::FirstRow => {
                        return Err(KernelError::invalid(
                            "unexpected tied mode union for first-row tie-breaking",
                        ));
                    }
                },
            };
        }
        let slots = tallies.values.slots::<'a>();
        let (winner_idx, most, has_others) =
            dispatch(self.tier, ScanWinner { slots, prev_most: 0 });
        let winner = winner_idx.map(|idx| &slots[idx]);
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
                let ptr = order.winner_from_set(tallies.values, most, first_table)?;
                // SAFETY: `ptr` points into `tallies.values`, alive for `'a`.
                Ok(ptr.map(|p| unsafe { p.as_ref() }))
            }
        }
    }
}

/// Compact 8-byte slot for legacy map-order tie-breaking: `(low32(legacy_hash), tag)`.
/// `tag == EMPTY_SLOT` marks an empty slot; `tag == NON_WINNER_SLOT` marks an occupied
/// non-winning slot; `tag < NON_WINNER_SLOT` indexes `candidates`.
#[derive(Copy, Clone, PartialEq, Eq)]
#[repr(C)]
struct CompactSlot {
    hash: u32,
    tag: u32,
}

const EMPTY_SLOT: u32 = u32::MAX;
const NON_WINNER_SLOT: u32 = u32::MAX - 1;
const EMPTY_COMPACT: CompactSlot = CompactSlot { hash: EMPTY_SLOT, tag: EMPTY_SLOT };

/// Maximum table capacity representable by 32-bit low hashes in [`CompactSlot`].
const MAX_COMPACT_CAPACITY: usize = 1usize << 32;

/// Appends `take` [`EMPTY_COMPACT`] slots to `slots` using a fast byte fill.
fn fill_empty_compact(slots: &mut AcVec<CompactSlot>, take: usize) -> KernelResult<()> {
    let old_len = slots.len();
    slots.reserve(take)?;
    // SAFETY: `CompactSlot` is `#[repr(C)]` of two `u32`s; `0xFF` bytes equal `EMPTY_COMPACT`.
    unsafe {
        slots
            .as_mut_ptr()
            .add(old_len)
            .cast::<u8>()
            .write_bytes(0xFF, take * size_of::<CompactSlot>());
        slots.set_len(old_len + take);
    }
    Ok(())
}

/// Inserts `entry` into the first free slot from `entry.hash & (slots.len() - 1)` on.
#[inline(always)]
fn put_compact(slots: &mut [CompactSlot], entry: CompactSlot) {
    let mask = slots.len() - 1;
    let mut idx = entry.hash as usize & mask;
    loop {
        // SAFETY: `idx <= mask < slots.len()` and the table always has a free slot.
        let slot = unsafe { slots.get_unchecked_mut(idx) };
        if slot.tag == EMPTY_SLOT {
            *slot = entry;
            return;
        }
        idx = (idx + 1) & mask;
    }
}

/// Prefetches the target slots for `entries` and inserts them strictly in order.
#[inline(always)]
fn put_compact_batch(slots: &mut [CompactSlot], entries: &[CompactSlot]) {
    let mask = slots.len() - 1;
    let base = slots.as_ptr();
    for entry in entries {
        // SAFETY: `(entry.hash as usize & mask) < slots.len()`.
        prefetch_read(unsafe { base.add(entry.hash as usize & mask) });
    }
    for &entry in entries {
        put_compact(slots, entry);
    }
}

/// Rehashes every occupied slot in `old` into `dst` in order with 32-way software prefetching.
#[inline(always)]
fn rehash_compact_range(old: &[CompactSlot], dst: &mut [CompactSlot]) -> usize {
    let mut buf = [EMPTY_COMPACT; AHEAD];
    let mut moved = 0usize;
    for chunk in old.chunks(AHEAD) {
        let mut n = 0usize;
        for &slot in chunk {
            if slot.tag != EMPTY_SLOT {
                buf[n] = slot;
                n += 1;
            }
        }
        if n > 0 {
            put_compact_batch(dst, &buf[..n]);
            moved += n;
        }
    }
    moved
}

/// Cursor entry in the L1-hot binary min-heap merging pre-sorted parallel partition runs by
/// first-row token.
#[derive(Copy, Clone)]
struct RunCursor {
    first: i64,
    run: u16,
    pos: u32,
}

impl RunCursor {
    const EMPTY: Self = Self { first: 0, run: 0, pos: 0 };
}

#[inline(always)]
fn sift_down_runs(heap: &mut [RunCursor], mut idx: usize) {
    let len = heap.len();
    let item = heap[idx];
    loop {
        let left = idx * 2 + 1;
        if left >= len {
            break;
        }
        let right = left + 1;
        let child = if right < len && heap[right].first < heap[left].first {
            right
        } else {
            left
        };
        if item.first <= heap[child].first {
            break;
        }
        heap[idx] = heap[child];
        idx = child;
    }
    heap[idx] = item;
}

/// Initializes a min-heap over the non-empty runs of `runs` and returns the active heap length.
fn init_run_heap<S: Counted>(
    runs: PartRuns<'_, S>,
    heap: &mut [RunCursor; MAX_PART_TASKS],
) -> KernelResult<usize> {
    let mut len = 0usize;
    for (run_idx, part) in runs.iter().enumerate() {
        let items = part.items.as_slice();
        if items.len() > u32::MAX as usize {
            return Err(KernelError::invalid(
                "too many distinct mode values in a partition",
            ));
        }
        if let Some(first_elem) = items.first() {
            heap[len] = RunCursor {
                first: first_elem.tally().first,
                run: run_idx as u16,
                pos: 0,
            };
            len += 1;
        }
    }
    for idx in (0..len / 2).rev() {
        sift_down_runs(&mut heap[..len], idx);
    }
    Ok(len)
}

/// Pops the next element in ascending `first`-token order from `runs` via `heap[..*len]`.
#[inline(always)]
fn pop_run_heap<'a, S: Counted>(
    runs: PartRuns<'a, S>,
    heap: &mut [RunCursor; MAX_PART_TASKS],
    len: &mut usize,
) -> Option<&'a S> {
    if *len == 0 {
        return None;
    }
    let top = heap[0];
    let slice = runs.part(top.run as usize)?.items.as_slice();
    let elem = &slice[top.pos as usize];
    let next_pos = top.pos as usize + 1;
    if next_pos < slice.len() {
        heap[0] = RunCursor {
            first: slice[next_pos].tally().first,
            run: top.run,
            pos: next_pos as u32,
        };
        sift_down_runs(&mut heap[..*len], 0);
    } else {
        *len -= 1;
        if *len > 0 {
            heap[0] = heap[*len];
            sift_down_runs(&mut heap[..*len], 0);
        }
    }
    Some(elem)
}

/// Registers an element for compact legacy map insertion: returns `NON_WINNER_SLOT` if its count
/// is below `most`, or appends its pointer to `candidates` and returns its candidate index.
#[inline(always)]
fn tag_element<S: Counted>(
    elem: &S,
    most: i64,
    candidates: &mut AcVec<NonNull<S>>,
) -> KernelResult<u32> {
    if elem.tally().rows != most {
        return Ok(NON_WINNER_SLOT);
    }
    let idx = candidates.len();
    if idx >= NON_WINNER_SLOT as usize {
        return Err(KernelError::invalid("too many tied mode candidates"));
    }
    candidates.push(NonNull::from(elem))?;
    Ok(idx as u32)
}

/// The order of the elements of a group in the map of the row-by-row engine.
struct MapOrder<S> {
    elements: AcVec<(i64, u32, u32)>,
    candidates: AcVec<NonNull<S>>,
    slots: AcVec<CompactSlot>,
    /// The slots of the smaller map that the map grows from.
    old: AcVec<CompactSlot>,
}

impl<S: Counted> MapOrder<S> {
    fn new(heap: &Heap) -> Self {
        Self {
            elements: AcVec::new_in(heap.allocator().clone()),
            candidates: AcVec::new_in(heap.allocator().clone()),
            slots: AcVec::new_in(heap.allocator().clone()),
            old: AcVec::new_in(heap.allocator().clone()),
        }
    }

    /// Simulates inserting `set`'s elements one by one in `first`-row order into the legacy hash
    /// map and returns the first slot whose element has `rows == most`.
    fn winner_from_set(
        &mut self,
        set: Set<S>,
        most: i64,
        first: FirstTable,
    ) -> KernelResult<Option<NonNull<S>>> {
        self.elements.clear();
        self.candidates.clear();
        self.elements.reserve(set.count)?;
        for element in set.iter() {
            let tag = tag_element(element, most, &mut self.candidates)?;
            self.elements
                .push((element.tally().first, element.legacy_hash() as u32, tag))?;
        }
        self.elements.sort_unstable_by_key(|&(first, _, _)| first);
        let FirstTable { mut capacity, mut limit } = first;
        self.slots.clear();
        fill_empty_compact(&mut self.slots, capacity)?;
        let len = self.elements.len();
        let mut idx = 0usize;
        let mut batch = [EMPTY_COMPACT; AHEAD];
        while idx < len {
            let take = (len - idx).min(limit.saturating_sub(idx)).min(AHEAD);
            for (dst, &(_, hash, tag)) in batch.iter_mut().zip(&self.elements[idx..idx + take]) {
                *dst = CompactSlot { hash, tag };
            }
            put_compact_batch(&mut self.slots, &batch[..take]);
            idx += take;
            if idx >= limit {
                capacity = capacity
                    .checked_mul(2)
                    .filter(|&c| c <= MAX_COMPACT_CAPACITY)
                    .ok_or_else(|| KernelError::invalid("mode map capacity overflow"))?;
                limit *= 2;
                std::mem::swap(&mut self.slots, &mut self.old);
                self.slots.clear();
                fill_empty_compact(&mut self.slots, capacity)?;
                rehash_compact_range(&self.old, &mut self.slots);
            }
        }
        Ok(self
            .slots
            .iter()
            .find(|slot| slot.tag < NON_WINNER_SLOT)
            .map(|slot| self.candidates[slot.tag as usize]))
    }

    /// Streams pre-sorted parallel partition runs directly into the compact legacy hash map
    /// without allocating or sorting a monolithic `elements` vector.
    fn winner_from_runs(
        &mut self,
        runs: PartRuns<'_, S>,
        most: i64,
        first: FirstTable,
    ) -> KernelResult<Option<NonNull<S>>> {
        self.candidates.clear();
        let mut heap_arr = [RunCursor::EMPTY; MAX_PART_TASKS];
        let mut heap_len = init_run_heap(runs, &mut heap_arr)?;
        let FirstTable { mut capacity, mut limit } = first;
        self.slots.clear();
        fill_empty_compact(&mut self.slots, capacity)?;
        let mut idx = 0usize;
        let mut batch = [EMPTY_COMPACT; AHEAD];
        while heap_len > 0 {
            let max_take = limit.saturating_sub(idx).clamp(1, AHEAD);
            let mut n = 0usize;
            while n < max_take {
                let Some(elem) = pop_run_heap(runs, &mut heap_arr, &mut heap_len) else {
                    break;
                };
                let tag = tag_element(elem, most, &mut self.candidates)?;
                batch[n] = CompactSlot { hash: elem.legacy_hash() as u32, tag };
                n += 1;
            }
            put_compact_batch(&mut self.slots, &batch[..n]);
            idx += n;
            if idx >= limit {
                capacity = capacity
                    .checked_mul(2)
                    .filter(|&c| c <= MAX_COMPACT_CAPACITY)
                    .ok_or_else(|| KernelError::invalid("mode map capacity overflow"))?;
                limit *= 2;
                std::mem::swap(&mut self.slots, &mut self.old);
                self.slots.clear();
                fill_empty_compact(&mut self.slots, capacity)?;
                rehash_compact_range(&self.old, &mut self.slots);
            }
        }
        Ok(self
            .slots
            .iter()
            .find(|slot| slot.tag < NON_WINNER_SLOT)
            .map(|slot| self.candidates[slot.tag as usize]))
    }
}

type TimedCompact = (i64, CompactSlot);

/// Distinct elements per source above which `Mode::merge` and `Mode::merge_step` defer to a
/// parallel hash-partitioned [`Union`] when `heap.waiting` is enabled.
const PARALLEL_MERGE_THRESHOLD: usize = 16_384;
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
        from_runs: bool,
    },
    Fill {
        elem_idx: usize,
        capacity: usize,
        limit: usize,
        rehash_idx: Option<usize>,
        most: i64,
    },
    FillRuns {
        elem_idx: usize,
        capacity: usize,
        limit: usize,
        rehash_idx: Option<usize>,
        most: i64,
    },
    FindWinner {
        slot_idx: usize,
    },
}

/// Resumable state for finalizing a batch of [`Mode`] groups across bounded `Progress::NotDone`
/// calls. Every buffer is allocated through `QdbAllocator` so cancellation or drop mid-step frees
/// all memory cleanly with zero leaks. Uses 8-byte [`CompactSlot`] tables and 32-way software
/// prefetching for fast legacy map-order tie-breaking.
struct ModeFinishState<V: Values> {
    row_idx: usize,
    results: AcVec<V::Result>,
    elements: AcVec<TimedCompact>,
    sort_buf: AcVec<TimedCompact>,
    candidates: AcVec<NonNull<V::Element>>,
    slots: AcVec<CompactSlot>,
    old: AcVec<CompactSlot>,
    kway: [RunCursor; MAX_PART_TASKS],
    kway_len: usize,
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
            candidates: AcVec::new_in(allocator.clone()),
            slots: AcVec::new_in(allocator.clone()),
            old: AcVec::new_in(allocator.clone()),
            kway: [RunCursor::EMPTY; MAX_PART_TASKS],
            kway_len: 0,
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
        self.candidates.clear();
        self.slots.clear();
        self.old.clear();
        self.kway_len = 0;
        self.phase = FinishPhase::Scan {
            slot_idx: 0,
            winner: None,
            most: 0,
            has_others: false,
        };
    }

    fn advance(&mut self, ties: Ties, tier: Tier, states: States) -> KernelResult<bool> {
        let mut budget = FINISH_STEP_WORK;
        let n_rows = states.len();
        while self.row_idx < n_rows && budget > 0 {
            let state = states
                .get(self.row_idx)
                .ok_or_else(|| KernelError::invalid("mode finish state index out of bounds"))?;
            let tallies: Tallies<V::Element> = state.read();
            let union_ptr = tallies.values.union();
            let set_slots = if union_ptr.is_some() {
                &[]
            } else {
                tallies.values.slots()
            };
            match self.phase {
                FinishPhase::Scan { mut slot_idx, mut winner, mut most, mut has_others } => {
                    if let Some(uptr) = union_ptr {
                        // SAFETY: the heap owns the union and all parallel tasks finished.
                        let union = unsafe { uptr.as_ref() };
                        let result = union.mode_result().ok_or_else(|| {
                            KernelError::invalid("the tasks of a union did not run")
                        })?;
                        match result {
                            ModeUnionResult::Winner(opt_elem) => {
                                let res = V::result(opt_elem)?;
                                self.results.push(res)?;
                                self.row_idx += 1;
                                self.reset_row();
                                budget = budget.saturating_sub(1);
                            }
                            ModeUnionResult::Tied { most, runs, .. } => match ties {
                                Ties::Map(first_table) => {
                                    self.candidates.clear();
                                    self.kway_len = init_run_heap(runs, &mut self.kway)?;
                                    self.slots.clear();
                                    self.slots.reserve(first_table.capacity)?;
                                    self.phase = FinishPhase::FillZero {
                                        elem_idx: 0,
                                        capacity: first_table.capacity,
                                        limit: first_table.limit,
                                        rehash_idx: None,
                                        most,
                                        from_runs: true,
                                    };
                                    budget = budget.saturating_sub(1);
                                }
                                Ties::FirstRow => {
                                    return Err(KernelError::invalid(
                                        "unexpected tied mode union for first-row tie-breaking",
                                    ));
                                }
                            },
                        }
                        continue;
                    }
                    let step_slots = budget.saturating_mul(2);
                    let end = slot_idx.saturating_add(step_slots).min(set_slots.len());
                    let (found_idx, found_most, found_others) = dispatch(
                        tier,
                        ScanWinner { slots: &set_slots[slot_idx..end], prev_most: most },
                    );
                    if found_most > most {
                        winner = found_idx.map(|k| NonNull::from(&set_slots[slot_idx + k]));
                        most = found_most;
                        has_others = found_others;
                    } else if found_idx.is_some() || found_others {
                        has_others = true;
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
                                self.candidates.clear();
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
                            let tag = tag_element(slot, most, &mut self.candidates)?;
                            self.elements.push((
                                slot.tally().first,
                                CompactSlot { hash: slot.legacy_hash() as u32, tag },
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
                            from_runs: false,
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
                    self.sort_buf.extend(repeat_n((0, EMPTY_COMPACT), take))?;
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
                            from_runs: false,
                        };
                    }
                }
                FinishPhase::FillZero {
                    elem_idx,
                    capacity,
                    limit,
                    rehash_idx,
                    most,
                    from_runs,
                } => {
                    let rem = capacity - self.slots.len();
                    let take = rem.min(budget.saturating_mul(8));
                    fill_empty_compact(&mut self.slots, take)?;
                    budget = budget.saturating_sub(take.div_ceil(8).max(1));
                    if self.slots.len() >= capacity {
                        self.phase = if from_runs {
                            FinishPhase::FillRuns { elem_idx, capacity, limit, rehash_idx, most }
                        } else {
                            FinishPhase::Fill { elem_idx, capacity, limit, rehash_idx, most }
                        };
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
                    let mut batch = [EMPTY_COMPACT; AHEAD];
                    while budget > 0 {
                        if let Some(mut ri) = rehash_idx {
                            let old_len = self.old.len();
                            let step = budget.div_ceil(2);
                            let end = ri.saturating_add(step).min(old_len);
                            let probes = rehash_compact_range(&self.old[ri..end], &mut self.slots);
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
                        let take = (elem_len - elem_idx)
                            .min(limit.saturating_sub(elem_idx))
                            .min(budget.div_ceil(2))
                            .clamp(1, AHEAD);
                        for (dst, &(_, entry)) in batch
                            .iter_mut()
                            .zip(&self.elements[elem_idx..elem_idx + take])
                        {
                            *dst = entry;
                        }
                        put_compact_batch(&mut self.slots, &batch[..take]);
                        elem_idx += take;
                        budget = budget.saturating_sub(take.saturating_mul(2));
                        if elem_idx >= limit {
                            capacity = capacity
                                .checked_mul(2)
                                .filter(|&c| c <= MAX_COMPACT_CAPACITY)
                                .ok_or_else(|| {
                                    KernelError::invalid("mode map capacity overflow")
                                })?;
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
                                from_runs: false,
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
                            self.phase = FinishPhase::FindWinner { slot_idx: 0 };
                        } else {
                            self.phase =
                                FinishPhase::Fill { elem_idx, capacity, limit, rehash_idx, most };
                        }
                    }
                }
                FinishPhase::FillRuns {
                    mut elem_idx,
                    mut capacity,
                    mut limit,
                    mut rehash_idx,
                    most,
                } => {
                    let uptr = union_ptr.ok_or_else(|| {
                        KernelError::invalid("missing union in mode FillRuns phase")
                    })?;
                    // SAFETY: the heap owns the union and all parallel tasks finished.
                    let runs = match unsafe { uptr.as_ref() }.mode_result() {
                        Some(ModeUnionResult::Tied { runs, .. }) => runs,
                        _ => {
                            return Err(KernelError::invalid(
                                "expected tied union in mode FillRuns phase",
                            ))
                        }
                    };
                    let mut grew = false;
                    let mut batch = [EMPTY_COMPACT; AHEAD];
                    while budget > 0 {
                        if let Some(mut ri) = rehash_idx {
                            let old_len = self.old.len();
                            let step = budget.div_ceil(2);
                            let end = ri.saturating_add(step).min(old_len);
                            let probes = rehash_compact_range(&self.old[ri..end], &mut self.slots);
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
                        if self.kway_len == 0 || budget == 0 {
                            break;
                        }
                        let max_take = limit
                            .saturating_sub(elem_idx)
                            .min(budget.div_ceil(2))
                            .clamp(1, AHEAD);
                        let mut n = 0usize;
                        while n < max_take {
                            let Some(elem) = pop_run_heap(runs, &mut self.kway, &mut self.kway_len)
                            else {
                                break;
                            };
                            let tag = tag_element(elem, most, &mut self.candidates)?;
                            batch[n] = CompactSlot { hash: elem.legacy_hash() as u32, tag };
                            n += 1;
                        }
                        put_compact_batch(&mut self.slots, &batch[..n]);
                        elem_idx += n;
                        budget = budget.saturating_sub(n.saturating_mul(2));
                        if elem_idx >= limit {
                            capacity = capacity
                                .checked_mul(2)
                                .filter(|&c| c <= MAX_COMPACT_CAPACITY)
                                .ok_or_else(|| {
                                    KernelError::invalid("mode map capacity overflow")
                                })?;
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
                                from_runs: true,
                            };
                            grew = true;
                            break;
                        }
                    }
                    if !grew {
                        if rehash_idx.is_none() && self.kway_len == 0 {
                            let allocator = self.old.allocator().clone();
                            self.old = AcVec::new_in(allocator);
                            self.phase = FinishPhase::FindWinner { slot_idx: 0 };
                        } else {
                            self.phase = FinishPhase::FillRuns {
                                elem_idx,
                                capacity,
                                limit,
                                rehash_idx,
                                most,
                            };
                        }
                    }
                }
                FinishPhase::FindWinner { mut slot_idx } => {
                    let slot_len = self.slots.len();
                    let step_slots = budget.saturating_mul(4);
                    let end = slot_idx.saturating_add(step_slots).min(slot_len);
                    let mut found: Option<NonNull<V::Element>> = None;
                    for slot in &self.slots[slot_idx..end] {
                        if slot.tag < NON_WINNER_SLOT {
                            found = Some(self.candidates[slot.tag as usize]);
                            break;
                        }
                    }
                    let done = end - slot_idx;
                    slot_idx = end;
                    budget = budget.saturating_sub(done.div_ceil(4).max(1));
                    if found.is_some() || slot_idx >= slot_len {
                        // SAFETY: `found` points into `tallies.values` or `union`, alive for this call.
                        let res = V::result(found.map(|ptr| unsafe { ptr.as_ref() }))?;
                        self.results.push(res)?;
                        self.row_idx += 1;
                        self.reset_row();
                    } else {
                        self.phase = FinishPhase::FindWinner { slot_idx };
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
        self.add_rows(args, sel, tokens, states, heap)?;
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
        self.add_rows(args, sel, tokens, state, heap)?;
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
        let tie_by_first = matches!(self.ties, Ties::FirstRow);
        each_pair(into, from, |into, from| {
            let (tallies, other): (Tallies<V::Element>, Tallies<V::Element>) =
                (into.read(), from.read());
            if other.values.count == 0 {
                return Ok(());
            }
            if tallies.values.count == 0 && !heap.reown_on_merge {
                into.write(other);
                return Ok(());
            }
            if let Some(values) = Union::of_mode(
                tallies.values,
                other.values,
                tie_by_first,
                Self::tally_of,
                PARALLEL_MERGE_THRESHOLD,
                heap,
            )? {
                into.write(Tallies { values, last: Tallies::<V::Element>::UNORDERED });
                return Ok(());
            }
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
            if other.values.count == 0 {
                return Ok(true);
            }
            if tallies.values.count == 0 && !heap.reown_on_merge {
                into.write(other);
                return Ok(true);
            }
            if heap.reown_on_merge {
                into.write(tallies.merge(other, heap)?);
                return Ok(true);
            }
            if let Some(values) = Union::of_mode(
                tallies.values,
                other.values,
                matches!(self.ties, Ties::FirstRow),
                Self::tally_of,
                PARALLEL_MERGE_THRESHOLD,
                heap,
            )? {
                into.write(Tallies { values, last: Tallies::<V::Element>::UNORDERED });
                return Ok(true);
            }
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
                let values = state.read::<Tallies<V::Element>>().values;
                let work = match values.union() {
                    None => values.count,
                    // SAFETY: the heap owns the union and all parallel tasks finished.
                    Some(uptr) => unsafe { uptr.as_ref() }
                        .mode_finish_work()
                        .ok_or_else(|| KernelError::invalid("the tasks of a union did not run"))?,
                };
                total = total.saturating_add(work);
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
        step.advance(self.ties, self.tier, states)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::{aggregate, Call, Function};
    use crate::kernel::agg::types::Views;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::expr::view::Utf16;
    use crate::kernel::group::{
        AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
    };
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::{ColumnReader, RowBatch};
    use crate::kernel::simd::Tier;
    use crate::kernel::tokens::Tokens;
    use crate::kernel::BATCH_ROWS;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    struct SendDriver(GroupDriver);
    // SAFETY: moved to one worker thread at a time.
    unsafe impl Send for SendDriver {}

    #[inline(always)]
    fn mix(mut x: u64) -> u64 {
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        x ^ (x >> 31)
    }

    fn vec_from_slice<T: crate::kernel::expr::vector::Value>(slice: &[T]) -> Vector {
        let mut v = Vector::new(size_of::<T>());
        // SAFETY: `slice` stays valid for the call.
        unsafe { v.borrow(slice.as_ptr() as *const u8, slice.len(), false) };
        v
    }

    fn read_fixed_col<T: crate::kernel::expr::vector::Value + Copy>(
        batch: &RowBatch,
        col: usize,
        ty: SqlType,
        alloc: &QdbAllocator,
    ) -> Vec<T> {
        let rows = batch.rows();
        if rows == 0 {
            return vec![];
        }
        let mut cr = ColumnReader::new(ty, alloc).unwrap();
        // SAFETY: `batch` owns readable data for the call.
        unsafe { cr.read(&batch.columns()[col], col as u32, rows, Tier::detect()) }.unwrap();
        cr.vector().values::<T>().unwrap().to_vec()
    }

    fn read_var_col(
        batch: &RowBatch,
        col: usize,
        ty: SqlType,
        alloc: &QdbAllocator,
    ) -> Vec<Option<Vec<u8>>> {
        let rows = batch.rows();
        if rows == 0 {
            return vec![];
        }
        let mut cr = ColumnReader::new(ty, alloc).unwrap();
        // SAFETY: `batch` owns or borrows readable bytes for the call.
        unsafe { cr.read(&batch.columns()[col], col as u32, rows, Tier::detect()) }.unwrap();
        let views = cr.vector().values::<View>().unwrap();
        views
            .iter()
            .map(|&view| {
                // SAFETY: `cr` and `batch` stay live during this copy.
                (!view.is_null()).then(|| unsafe { view.bytes(ty) }.to_vec())
            })
            .collect()
    }

    fn run_mode_fixed<T: crate::kernel::expr::vector::Value + Copy + Sync>(
        ty: SqlType,
        keys: Option<&[i32]>,
        vals: &[T],
        load_factor: f64,
        is_computed_symbol: bool,
        threads: usize,
        alloc: &QdbAllocator,
    ) -> (BTreeMap<i32, T>, usize) {
        let rows = vals.len();
        let params = [load_factor.to_bits() as i64, i64::from(is_computed_symbol)];
        let val_col = if keys.is_some() { 1u32 } else { 0u32 };
        let key_cols: Vec<(u32, SqlType)> = if keys.is_some() {
            vec![(0, SqlType::INT)]
        } else {
            vec![]
        };
        let calls = [AggregateCall {
            function: Function::Mode,
            args: &[(val_col, ty)],
            result: ty,
            params: &params,
            condition: None,
            position: 0,
        }];
        let spec = Arc::new_in(
            GroupSpec::new(&key_cols, &calls, alloc).unwrap(),
            alloc.clone(),
        );
        let grouping = Grouping::new(Arc::clone(&spec), threads, 0, 0, alloc).unwrap();
        let mut workers: Vec<SendDriver> = (0..threads)
            .map(|_| SendDriver(GroupDriver::new(Arc::clone(&spec), alloc).unwrap()))
            .collect();
        const MORSEL: usize = 16_384;
        let morsels = rows.div_ceil(MORSEL).max(1);
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for w in &mut workers {
                let grouping = &grouping;
                let next = &next;
                s.spawn(move || {
                    let mut descs = Vec::with_capacity(2);
                    loop {
                        let m = next.fetch_add(1, Ordering::Relaxed);
                        if m >= morsels {
                            break;
                        }
                        if keys.is_none() {
                            w.0.begin(m).unwrap();
                        }
                        let start = m * MORSEL;
                        let end = (start + MORSEL).min(rows);
                        if start >= end {
                            continue;
                        }
                        for first in (start..end).step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(end - first);
                            descs.clear();
                            if let Some(ks) = keys {
                                descs.push(ColumnDesc {
                                    layout: layout::FIXED,
                                    ty: SqlType::INT.code(),
                                    data: ks.as_ptr() as u64,
                                    data_size: (ks.len() * 4) as u64,
                                    identity_start: first as i32,
                                    identity_step: 1,
                                    ..ColumnDesc::default()
                                });
                            }
                            descs.push(ColumnDesc {
                                layout: layout::FIXED,
                                ty: ty.code(),
                                data: vals.as_ptr() as u64,
                                data_size: std::mem::size_of_val(vals) as u64,
                                identity_start: first as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            });
                            let input = GroupInput {
                                columns: &descs,
                                rows: len,
                                tokens: Tokens::From(first as u64),
                                lasting: &[],
                            };
                            // SAFETY: slices outlive push.
                            unsafe { w.0.push(grouping, &input) }.unwrap();
                        }
                    }
                    grouping.finish(&mut w.0).unwrap();
                });
            }
        });
        let mut total_tasks = 0usize;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            total_tasks += tasks;
            let next = AtomicUsize::new(0);
            std::thread::scope(|s| {
                for w in &mut workers {
                    let grouping = &grouping;
                    let next = &next;
                    s.spawn(move || loop {
                        let task = next.fetch_add(1, Ordering::Relaxed);
                        if task >= tasks {
                            break;
                        }
                        grouping.merge(&mut w.0, task).unwrap();
                    });
                }
            });
        }
        let mut out_map = BTreeMap::new();
        let mut reader = GroupReader::new(Arc::clone(&spec), None, alloc).unwrap();
        let mut batch = RowBatch::new(alloc);
        for part in 0..grouping.parts().unwrap() {
            reader.begin(part);
            loop {
                // SAFETY: grouping stays live.
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                let vals = read_fixed_col::<T>(&batch, usize::from(keys.is_some()), ty, alloc);
                let ks = if keys.is_some() {
                    read_fixed_col::<i32>(&batch, 0, SqlType::INT, alloc)
                } else {
                    vec![0; vals.len()]
                };
                for (k, val) in ks.into_iter().zip(vals) {
                    out_map.insert(k, val);
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        (out_map, total_tasks)
    }

    fn run_mode_varchar(
        entries: &[u64],
        rows: usize,
        load_factor: f64,
        threads: usize,
        alloc: &QdbAllocator,
    ) -> (Option<Vec<u8>>, usize) {
        let params = [load_factor.to_bits() as i64, 0];
        let calls = [AggregateCall {
            function: Function::Mode,
            args: &[(0, SqlType::VARCHAR)],
            result: SqlType::VARCHAR,
            params: &params,
            condition: None,
            position: 0,
        }];
        let spec = Arc::new_in(GroupSpec::new(&[], &calls, alloc).unwrap(), alloc.clone());
        let grouping = Grouping::new(Arc::clone(&spec), threads, 0, 0, alloc).unwrap();
        let mut workers: Vec<SendDriver> = (0..threads)
            .map(|_| SendDriver(GroupDriver::new(Arc::clone(&spec), alloc).unwrap()))
            .collect();
        const MORSEL: usize = 16_384;
        let morsels = rows.div_ceil(MORSEL).max(1);
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for w in &mut workers {
                let grouping = &grouping;
                let next = &next;
                s.spawn(move || {
                    loop {
                        let m = next.fetch_add(1, Ordering::Relaxed);
                        if m >= morsels {
                            break;
                        }
                        w.0.begin(m).unwrap();
                        let start = m * MORSEL;
                        let end = (start + MORSEL).min(rows);
                        if start >= end {
                            continue;
                        }
                        for first in (start..end).step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(end - first);
                            let desc = [ColumnDesc {
                                layout: layout::VARCHAR_SLICE,
                                ty: SqlType::VARCHAR.code(),
                                aux: entries.as_ptr() as u64,
                                aux_size: (entries.len() * 8) as u64,
                                identity_start: first as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            }];
                            let input = GroupInput {
                                columns: &desc,
                                rows: len,
                                tokens: Tokens::From(first as u64),
                                lasting: &[],
                            };
                            // SAFETY: entries outlive push.
                            unsafe { w.0.push(grouping, &input) }.unwrap();
                        }
                    }
                    grouping.finish(&mut w.0).unwrap();
                });
            }
        });
        let mut total_tasks = 0usize;
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
            total_tasks += tasks;
            let next = AtomicUsize::new(0);
            std::thread::scope(|s| {
                for w in &mut workers {
                    let grouping = &grouping;
                    let next = &next;
                    s.spawn(move || loop {
                        let task = next.fetch_add(1, Ordering::Relaxed);
                        if task >= tasks {
                            break;
                        }
                        grouping.merge(&mut w.0, task).unwrap();
                    });
                }
            });
        }
        let mut reader = GroupReader::new(Arc::clone(&spec), None, alloc).unwrap();
        let mut batch = RowBatch::new(alloc);
        reader.begin(0);
        // SAFETY: grouping stays live.
        unsafe { reader.next(&grouping, &mut batch) }.unwrap();
        let bytes = read_var_col(&batch, 0, SqlType::VARCHAR, alloc)
            .into_iter()
            .next()
            .unwrap();
        (bytes, total_tasks)
    }

    #[test]
    fn parallel_mode_high_card_parity_1t_4t_8t_unique_tied_and_special_values() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // 1. LONG: 120_000 distinct values, unique winner + NULLs (i64::MIN).
            let rows = 320_000usize;
            let distinct = 120_000usize;
            let vals_unique: Vec<i64> = (0..rows)
                .map(|r| {
                    if r % 11 == 0 {
                        LONG_NULL
                    } else if r % 1_000 == 7 {
                        999_999_999i64
                    } else {
                        (mix(r as u64) as usize % distinct) as i64 + 1
                    }
                })
                .collect();
            let (ref_u, _) =
                run_mode_fixed(SqlType::LONG, None, &vals_unique, 0.7, false, 1, &alloc);
            assert_eq!(ref_u[&0], 999_999_999);
            for threads in [4, 8] {
                let (got, tasks) = run_mode_fixed(
                    SqlType::LONG,
                    None,
                    &vals_unique,
                    0.7,
                    false,
                    threads,
                    &alloc,
                );
                assert!(
                    tasks >= 16,
                    "expected parallel Mode union tasks at {threads}T, got {tasks}"
                );
                assert_eq!(got[&0], ref_u[&0]);
            }

            // 2. LONG TIED (all 120_000 distinct values appear exactly twice -> exercises Round 2
            //    ModeMaterialize + parallel sort + CompactSlot k-way FillRuns!) across load factors.
            let vals_tied: Vec<i64> = (0..240_000)
                .map(|r| mix((r % distinct) as u64) as i64)
                .collect();
            for lf in [0.7, 0.5, 0.9] {
                let (ref_t, _) =
                    run_mode_fixed(SqlType::LONG, None, &vals_tied, lf, false, 1, &alloc);
                for threads in [4, 8] {
                    let (got, tasks) =
                        run_mode_fixed(SqlType::LONG, None, &vals_tied, lf, false, threads, &alloc);
                    assert!(
                        tasks >= 32,
                        "expected 2 parallel rounds (>=32 tasks) for tied Mode at {threads}T lf={lf}, got {tasks}"
                    );
                    assert_eq!(
                        got[&0], ref_t[&0],
                        "tied mode(LONG) parity mismatch at {threads}T lf={lf}"
                    );
                }
            }

            // 3. DOUBLE: -0.0 / +0.0 canonicalization, NaN NULL exclusion, +/-Inf, unique + tied.
            let mut doubles = Vec::with_capacity(220_000);
            for r in 0..220_000usize {
                if r % 9 == 0 {
                    doubles.push(f64::NAN);
                } else if r % 100 == 1 {
                    doubles.push(-0.0);
                } else if r % 100 == 2 {
                    doubles.push(0.0);
                } else if r % 100 == 3 {
                    doubles.push(f64::INFINITY);
                } else if r % 100 == 4 {
                    doubles.push(f64::NEG_INFINITY);
                } else {
                    doubles.push((r % 100_000) as f64 + 0.5);
                }
            }
            // -0.0 + +0.0 combine into 0.0 (4400 times vs 2200 for +Inf/-Inf), must return +0.0!
            let (ref_d, _) = run_mode_fixed(SqlType::DOUBLE, None, &doubles, 0.7, false, 1, &alloc);
            assert_eq!(ref_d[&0].to_bits(), 0.0f64.to_bits());
            for threads in [4, 8] {
                let (got, tasks) =
                    run_mode_fixed(SqlType::DOUBLE, None, &doubles, 0.7, false, threads, &alloc);
                assert!(tasks >= 16);
                assert_eq!(got[&0].to_bits(), 0.0f64.to_bits());
            }

            // 4. Computed SYMBOL (`Ties::FirstRow`): all 100_000 keys appear twice -> 1-round
            //    parallel winner is the first non-null key (row 1, since row 0 is NULL).
            let sym_tied: Vec<i32> = (0..200_000)
                .map(|r| {
                    if r == 0 || r == 100_000 {
                        i32::MIN
                    } else {
                        (r % 100_000) + 10
                    }
                })
                .collect();
            let (ref_cs, _) =
                run_mode_fixed(SqlType::SYMBOL, None, &sym_tied, 0.7, true, 1, &alloc);
            assert_eq!(ref_cs[&0], 11); // row 1 has key (1 % 100_000) + 10 = 11
            for threads in [4, 8] {
                let (got, tasks) =
                    run_mode_fixed(SqlType::SYMBOL, None, &sym_tied, 0.7, true, threads, &alloc);
                assert!(tasks >= 16);
                assert_eq!(got[&0], ref_cs[&0]);
            }

            // 5. VARCHAR: unique winner (empty string "" + multi-byte + 4-byte UTF-8) AND tied!
            let vc_distinct = 80_000usize;
            let mut dict = Vec::with_capacity(vc_distinct);
            dict.push(String::new());
            dict.push("café_🚀".to_string());
            for i in 2..vc_distinct {
                dict.push(format!("m_{i:06}"));
            }
            let vc_rows = 200_000usize;
            let mut vc_entries = Vec::with_capacity(vc_rows * 2);
            for r in 0..vc_rows {
                if r % 13 == 0 {
                    vc_entries.push(4u64);
                    vc_entries.push(0u64);
                } else {
                    let idx = if r % 200 == 5 { 1 } else { r % vc_distinct };
                    let s = &dict[idx];
                    let is_ascii = s.is_ascii() as u64;
                    vc_entries.push(((s.len() as u64) << 4) | (is_ascii << 1));
                    vc_entries.push(s.as_ptr() as u64);
                }
            }
            let (ref_vc, _) = run_mode_varchar(&vc_entries, vc_rows, 0.7, 1, &alloc);
            assert_eq!(ref_vc.as_deref(), Some("café_🚀".as_bytes()));
            for threads in [4, 8] {
                let (got, tasks) = run_mode_varchar(&vc_entries, vc_rows, 0.7, threads, &alloc);
                assert!(tasks >= 16);
                assert_eq!(got, ref_vc);
            }

            // VARCHAR TIED: every value in `0..vc_distinct` appears exactly twice.
            let mut vc_tied = Vec::with_capacity(vc_distinct * 4);
            for r in 0..(vc_distinct * 2) {
                let s = &dict[r % vc_distinct];
                let is_ascii = s.is_ascii() as u64;
                vc_tied.push(((s.len() as u64) << 4) | (is_ascii << 1));
                vc_tied.push(s.as_ptr() as u64);
            }
            let (ref_vct, _) = run_mode_varchar(&vc_tied, vc_distinct * 2, 0.7, 1, &alloc);
            for threads in [4, 8] {
                let (got, tasks) =
                    run_mode_varchar(&vc_tied, vc_distinct * 2, 0.7, threads, &alloc);
                assert!(tasks >= 32, "expected 2 rounds for tied VARCHAR mode");
                assert_eq!(got, ref_vct, "tied VARCHAR mode mismatch at {threads}T");
            }

            // 6. All-NULL and empty input -> NULL.
            let all_null_long = vec![LONG_NULL; 64_000];
            let (got_null, _) =
                run_mode_fixed(SqlType::LONG, None, &all_null_long, 0.7, false, 4, &alloc);
            assert_eq!(got_null[&0], LONG_NULL);
            let empty_long: Vec<i64> = vec![];
            let (got_empty, _) =
                run_mode_fixed(SqlType::LONG, None, &empty_long, 0.7, false, 4, &alloc);
            assert_eq!(got_empty[&0], LONG_NULL);

            // 7. Multi-group (4 groups: unique, tied, all-NULL, single value) across 1T/4T/8T.
            let mg_rows = 320_000usize;
            let mut mg_keys = Vec::with_capacity(mg_rows);
            let mut mg_vals = Vec::with_capacity(mg_rows);
            for r in 0..mg_rows {
                let g = (r % 4) as i32;
                mg_keys.push(g);
                match g {
                    0 => mg_vals.push(if r % 400 == 0 {
                        777
                    } else {
                        (r / 4) as i64 % 30_000
                    }),
                    1 => mg_vals.push((r / 4) as i64 % 40_000), // exact 2x tie across 40K values
                    2 => mg_vals.push(LONG_NULL),
                    _ => mg_vals.push(55),
                }
            }
            let (mg_1t, _) = run_mode_fixed(
                SqlType::LONG,
                Some(&mg_keys),
                &mg_vals,
                0.7,
                false,
                1,
                &alloc,
            );
            assert_eq!(mg_1t[&0], 777);
            assert_eq!(mg_1t[&2], LONG_NULL);
            assert_eq!(mg_1t[&3], 55);
            for threads in [4, 8] {
                let (mg_par, tasks) = run_mode_fixed(
                    SqlType::LONG,
                    Some(&mg_keys),
                    &mg_vals,
                    0.7,
                    false,
                    threads,
                    &alloc,
                );
                assert!(tasks >= 16);
                assert_eq!(
                    mg_par, mg_1t,
                    "multi-group mode parity mismatch at {threads}T"
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn parallel_mode_union_absorption_small_sets_mid_drop_oom_and_renew() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // 1. Direct Mode union-into-union + small-set absorption + mid-step ModeFinishState
            //    drop on a tied 40K union (both LONG and STRING UTF-16).
            let params = [0.7f64.to_bits() as i64, 0];
            let call = Call {
                function: Function::Mode,
                args: &[SqlType::LONG],
                result: SqlType::LONG,
                params: &params,
                allocator: &alloc,
            };
            let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
            let mut heaps: Vec<Heap> = (0..5).map(|_| Heap::new(alloc.clone())).collect();
            let mut raw = [[0u64; 3]; 5]; // Tallies<Number> = 24 bytes
            let ranges: [(i64, i64); 5] = [
                (0, 20_000),
                (20_000, 40_000),
                (40_000, 60_000),
                (60_000, 80_000),
                (80_000, 80_300), // small set absorbed into union.small
            ];
            for (i, &(lo, hi)) in ranges.iter().enumerate() {
                let vals: Vec<i64> = (lo..hi).collect();
                let toks: Vec<i64> = (lo..hi).collect();
                let v = vec_from_slice(&vals);
                let t = vec_from_slice(&toks);
                let addr = [raw[i].as_mut_ptr() as u64];
                // SAFETY: 24-byte `Tallies<Number>` state.
                let st = unsafe { States::new(&addr, 0) };
                agg.init(st);
                agg.update_all(
                    &[v, t],
                    Sel::All(vals.len()),
                    st.get(0).unwrap(),
                    &mut heaps[i],
                )
                .unwrap();
            }
            let mut merge_heap = Heap::new(alloc.clone());
            merge_heap.defer_large_merges();
            let merge_pair = |a: &mut [u64; 3], b: &[u64; 3], h: &mut Heap| {
                let dst = [a.as_mut_ptr() as u64];
                let src = [b.as_ptr() as u64];
                // SAFETY: distinct `Tallies<Number>` states.
                unsafe { agg.merge(States::new(&dst, 0), SharedStates::new(&src, 0), h) }.unwrap();
            };
            let (left, right) = raw.split_at_mut(2);
            let (s0, s1) = left.split_at_mut(1);
            merge_pair(&mut s0[0], &s1[0], &mut merge_heap);
            let (s2, rest) = right.split_at_mut(1);
            let (s3, s4) = rest.split_at_mut(1);
            merge_pair(&mut s2[0], &s3[0], &mut merge_heap);
            merge_pair(&mut s0[0], &s2[0], &mut merge_heap);
            merge_pair(&mut s0[0], &s4[0], &mut merge_heap);

            let mut scratch = AcVec::new_in(alloc.clone());
            let mut rounds = 0usize;
            loop {
                let mut tasks = Vec::new();
                for &w in merge_heap.waiting.as_ref().unwrap().iter() {
                    // SAFETY: `merge_heap` is live.
                    for t in 0..unsafe { w.plan() } {
                        tasks.push((w, t));
                    }
                }
                if tasks.is_empty() {
                    break;
                }
                rounds += 1;
                for (w, t) in tasks {
                    // SAFETY: `merge_heap` is live.
                    unsafe { w.run(Tier::detect(), t, &mut scratch) }.unwrap();
                }
            }
            assert_eq!(
                rounds, 2,
                "tied 80.3K Mode union must run Round 1 + Round 2"
            );

            let dst = [s0[0].as_mut_ptr() as u64];
            // SAFETY: `s0[0]` holds finalized `Tallies<Number>`.
            let final_states = unsafe { States::new(&dst, 0) };
            // Mid-step drop of `ModeFinishState` during `FillRuns` must leak 0 bytes.
            {
                let mut drop_resume: Option<Box<dyn FinishStep, QdbAllocator>> = None;
                let done = agg
                    .prepare_finish_step(final_states, &mut merge_heap, &mut drop_resume)
                    .unwrap();
                assert!(
                    !done,
                    "expected NotDone on first step of 80.3K tied Mode union finish"
                );
                assert!(drop_resume.is_some());
                drop(drop_resume);
            }
            // Complete stepped finish and compare against direct finish + single-shot reference.
            let mut step_resume: Option<Box<dyn FinishStep, QdbAllocator>> = None;
            let mut steps = 0usize;
            loop {
                steps += 1;
                if agg
                    .prepare_finish_step(final_states, &mut merge_heap, &mut step_resume)
                    .unwrap()
                {
                    break;
                }
            }
            assert!(
                steps >= 3,
                "expected multiple bounded NotDone steps, got {steps}"
            );
            let mut out_step = OwnedVector::new(size_of::<i64>(), alloc.clone());
            let mut out_direct = OwnedVector::new(size_of::<i64>(), alloc.clone());
            let mut errs = CellErrors::new(alloc.clone());
            agg.complete_finish_step(
                final_states,
                &mut out_step,
                &mut merge_heap,
                &mut errs,
                &mut step_resume,
            )
            .unwrap();
            agg.finish(final_states, &mut out_direct, &mut merge_heap, &mut errs)
                .unwrap();

            // Reference single-shot ordered insert of 0..80_300 (hits LEGACY_MAP shortcut).
            let mut ref_heap = Heap::new(alloc.clone());
            let mut ref_raw = [0u64; 3];
            let ref_addr = [ref_raw.as_mut_ptr() as u64];
            let all_vals: Vec<i64> = (0..80_300i64).collect();
            let v_all = vec_from_slice(&all_vals);
            let t_all = vec_from_slice(&all_vals);
            // SAFETY: 24-byte `Tallies<Number>`.
            let ref_st = unsafe { States::new(&ref_addr, 0) };
            agg.init(ref_st);
            agg.update_all(
                &[v_all, t_all],
                Sel::All(all_vals.len()),
                ref_st.get(0).unwrap(),
                &mut ref_heap,
            )
            .unwrap();
            let mut out_ref = OwnedVector::new(size_of::<i64>(), alloc.clone());
            agg.finish(ref_st, &mut out_ref, &mut ref_heap, &mut errs)
                .unwrap();
            let expected = out_ref.values::<i64>().unwrap()[0];
            assert_eq!(out_step.values::<i64>().unwrap()[0], expected);
            assert_eq!(out_direct.values::<i64>().unwrap()[0], expected);

            // 2. STRING (UTF-16) parallel Mode union parity (unique + tied).
            let call_str = Call {
                function: Function::Mode,
                args: &[SqlType::STRING],
                result: SqlType::STRING,
                params: &params,
                allocator: &alloc,
            };
            let agg_str = aggregate::<Views>(&call_str, Tier::detect()).unwrap();
            let n_str = 36_000usize;
            let raw_s: Vec<String> = (0..n_str).map(|i| format!("str_{i:05}")).collect();
            let u16s: Vec<Vec<[u8; 2]>> = raw_s
                .iter()
                .map(|s| s.encode_utf16().map(u16::to_le_bytes).collect())
                .collect();
            let views: Vec<View> = raw_s
                .iter()
                .zip(&u16s)
                .map(|(s, u)| View::text::<Utf16>(u, s.is_ascii()).unwrap())
                .collect();
            let mut sh = [Heap::new(alloc.clone()), Heap::new(alloc.clone())];
            let mut ss = [[0u64; 3]; 2];
            for (idx, range) in [(0, 0..18_000usize), (1, 18_000..36_000usize)] {
                let toks: Vec<i64> = range.clone().map(|x| x as i64).collect();
                let vv = vec_from_slice(&views[range]);
                let tv = vec_from_slice(&toks);
                let addr = [ss[idx].as_mut_ptr() as u64];
                // SAFETY: 24-byte `Tallies<Text<Utf16>>`.
                let st = unsafe { States::new(&addr, 0) };
                agg_str.init(st);
                agg_str
                    .update_all(
                        &[vv, tv],
                        Sel::All(toks.len()),
                        st.get(0).unwrap(),
                        &mut sh[idx],
                    )
                    .unwrap();
            }
            let mut smh = Heap::new(alloc.clone());
            smh.defer_large_merges();
            let (sa, sb) = ss.split_at_mut(1);
            let da = [sa[0].as_mut_ptr() as u64];
            let db = [sb[0].as_ptr() as u64];
            // SAFETY: distinct `Tallies<Text<Utf16>>` states.
            unsafe { agg_str.merge(States::new(&da, 0), SharedStates::new(&db, 0), &mut smh) }
                .unwrap();
            loop {
                let mut tasks = Vec::new();
                for &w in smh.waiting.as_ref().unwrap().iter() {
                    // SAFETY: `smh` is live.
                    for t in 0..unsafe { w.plan() } {
                        tasks.push((w, t));
                    }
                }
                if tasks.is_empty() {
                    break;
                }
                for (w, t) in tasks {
                    // SAFETY: `smh` is live.
                    unsafe { w.run(Tier::detect(), t, &mut scratch) }.unwrap();
                }
            }
            let mut out_s = OwnedVector::new(size_of::<View>(), alloc.clone());
            // SAFETY: finalized state.
            agg_str
                .finish(
                    unsafe { States::new(&da, 0) },
                    &mut out_s,
                    &mut smh,
                    &mut errs,
                )
                .unwrap();
            let mut ref_sh = Heap::new(alloc.clone());
            let mut ref_ss = [0u64; 3];
            let ref_da = [ref_ss.as_mut_ptr() as u64];
            let all_toks: Vec<i64> = (0..n_str as i64).collect();
            let vv_all = vec_from_slice(&views);
            let tv_all = vec_from_slice(&all_toks);
            // SAFETY: 24-byte `Tallies<Text<Utf16>>`.
            let ref_sst = unsafe { States::new(&ref_da, 0) };
            agg_str.init(ref_sst);
            agg_str
                .update_all(
                    &[vv_all, tv_all],
                    Sel::All(n_str),
                    ref_sst.get(0).unwrap(),
                    &mut ref_sh,
                )
                .unwrap();
            let mut out_s_ref = OwnedVector::new(size_of::<View>(), alloc.clone());
            agg_str
                .finish(ref_sst, &mut out_s_ref, &mut ref_sh, &mut errs)
                .unwrap();
            // SAFETY: `smh` and `ref_sh` stay live.
            assert_eq!(
                unsafe { out_s.values::<View>().unwrap()[0].bytes(SqlType::STRING) },
                unsafe { out_s_ref.values::<View>().unwrap()[0].bytes(SqlType::STRING) },
                "tied UTF-16 STRING parallel mode mismatch"
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);

        // 3. OOM limit sweep across Mode parallel Union Round 1, Round 2, and ModeFinishState.
        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        {
            let alloc = oom_tas.allocator();
            let params = [0.7f64.to_bits() as i64, 0];
            let calls = [AggregateCall {
                function: Function::Mode,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &params,
                condition: None,
                position: 0,
            }];
            let spec = Arc::new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone());
            let vals: Vec<i64> = (0..40_000i64).collect(); // all unique -> tied -> Round 1 + Round 2 + FillRuns
            let mut hit_oom = false;
            for limit in [
                512 * 1024,
                1024 * 1024,
                1536 * 1024,
                2 * 1024 * 1024,
                3 * 1024 * 1024,
            ] {
                oom_tas.set_tracker_limit(limit);
                let res: KernelResult<()> = (|| {
                    let grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc)?;
                    let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc)?;
                    let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc)?;
                    for (m, (driver, range)) in [(&mut d0, 0..20_000), (&mut d1, 20_000..40_000)]
                        .into_iter()
                        .enumerate()
                    {
                        driver.begin(m)?;
                        for first in range.clone().step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(range.end - first);
                            let desc = [ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: vals.as_ptr() as u64,
                                data_size: (vals.len() * 8) as u64,
                                identity_start: first as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            }];
                            let input = GroupInput {
                                columns: &desc,
                                rows: len,
                                tokens: Tokens::From(first as u64),
                                lasting: &[],
                            };
                            // SAFETY: `vals` stays live.
                            unsafe { driver.push(&grouping, &input) }?;
                        }
                        grouping.finish(driver)?;
                    }
                    loop {
                        let tasks = grouping.next_round()?;
                        if tasks == 0 {
                            break;
                        }
                        for t in 0..tasks {
                            grouping.merge(&mut d0, t)?;
                        }
                    }
                    let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc)?;
                    let mut batch = RowBatch::new(&alloc);
                    for p in 0..grouping.parts()? {
                        reader.begin(p);
                        loop {
                            // SAFETY: grouping stays live.
                            if unsafe { reader.next(&grouping, &mut batch) }?
                                == Progress::NeedsInput
                            {
                                break;
                            }
                        }
                    }
                    Ok(())
                })();
                if res.is_err() {
                    hit_oom = true;
                }
                oom_tas.set_tracker_limit(usize::MAX);
            }
            assert!(hit_oom, "expected OOM failure under tight tracker limits");
            drop(spec);
        }
        assert_eq!(oom_tas.rss_mem_used(), 0);
        assert_eq!(oom_tas.tracker_used(), 0);

        // 4. `Grouping::renew()` across 3 rounds (unique winner, tied, empty) -> 0 leaks.
        let renew_tas = TestAllocatorState::new();
        {
            let alloc = renew_tas.allocator();
            let params = [0.7f64.to_bits() as i64, 0];
            let calls = [AggregateCall {
                function: Function::Mode,
                args: &[(0, SqlType::LONG)],
                result: SqlType::LONG,
                params: &params,
                condition: None,
                position: 0,
            }];
            let spec = Arc::new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone());
            let mut grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc).unwrap();
            let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc).unwrap();
            let mut reader = GroupReader::new(Arc::clone(&spec), None, &alloc).unwrap();
            let mut batch = RowBatch::new(&alloc);

            let vals_unique: Vec<i64> = (0..40_000i64)
                .map(|r| if r % 1_000 == 0 { 123_456 } else { r })
                .collect();
            let vals_tied: Vec<i64> = (0..40_000i64).collect();
            let (exp_tied, _) =
                run_mode_fixed(SqlType::LONG, None, &vals_tied, 0.7, false, 1, &alloc);

            for round in 0..3 {
                if round > 0 {
                    let mut excess = crate::kernel::lists::Excess::new(0);
                    grouping.renew(2, &mut excess);
                    d0.renew(&mut grouping, &mut excess);
                    d1.renew(&mut grouping, &mut excess);
                }
                let src: &[i64] = match round {
                    0 => &vals_unique,
                    1 => &vals_tied,
                    _ => &[LONG_NULL; 4],
                };
                if round == 2 {
                    d0.begin(0).unwrap();
                    let desc = [ColumnDesc {
                        layout: layout::FIXED,
                        ty: SqlType::LONG.code(),
                        data: src.as_ptr() as u64,
                        data_size: (src.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    }];
                    let input = GroupInput {
                        columns: &desc,
                        rows: src.len(),
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    // SAFETY: `src` stays live.
                    unsafe { d0.push(&grouping, &input) }.unwrap();
                    grouping.finish(&mut d0).unwrap();
                } else {
                    for (m, (driver, range)) in [(&mut d0, 0..20_000), (&mut d1, 20_000..40_000)]
                        .into_iter()
                        .enumerate()
                    {
                        driver.begin(m).unwrap();
                        for first in range.clone().step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(range.end - first);
                            let desc = [ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::LONG.code(),
                                data: src.as_ptr() as u64,
                                data_size: (src.len() * 8) as u64,
                                identity_start: first as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            }];
                            let input = GroupInput {
                                columns: &desc,
                                rows: len,
                                tokens: Tokens::From(first as u64),
                                lasting: &[],
                            };
                            // SAFETY: `src` stays live.
                            unsafe { driver.push(&grouping, &input) }.unwrap();
                        }
                        grouping.finish(driver).unwrap();
                    }
                }
                loop {
                    let tasks = grouping.next_round().unwrap();
                    if tasks == 0 {
                        break;
                    }
                    for t in 0..tasks {
                        grouping.merge(&mut d0, t).unwrap();
                    }
                }
                reader.begin(0);
                // SAFETY: grouping stays live.
                unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                let got = read_fixed_col::<i64>(&batch, 0, SqlType::LONG, &alloc)[0];
                match round {
                    0 => assert_eq!(got, 123_456),
                    1 => assert_eq!(got, exp_tied[&0]),
                    _ => assert_eq!(got, LONG_NULL),
                }
            }
        }
        assert_eq!(renew_tas.rss_mem_used(), 0);
    }

    #[test]
    fn mode_reown_on_merge_and_cooperative_merge_step_are_sound() {
        use crate::kernel::agg::heap::Heap;
        use crate::kernel::agg::{Aggregate, Finish, SharedState};
        use crate::kernel::expr::errors::CellErrors;
        use crate::kernel::expr::vector::{OwnedVector, Sel};
        use crate::kernel::expr::view::{Utf8, View};

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        {
            // 1. `reown_on_merge = true`: empty -> non-empty and non-empty -> non-empty for both
            // LONG and VARCHAR; dropping `h_src` before `finish()` catches any dangling pointer.
            let mode_i64 = of_numbers::<i64>(0.5).unwrap();
            for &prepopulate_dst in &[false, true] {
                let mut h_dst = Heap::new(alloc.clone());
                let mut h_src = Heap::new(alloc.clone());
                let mut dst_state = Tallies::<Number>::EMPTY;
                let mut src_state = Tallies::<Number>::EMPTY;
                let dst_ptr = (&mut dst_state as *mut Tallies<Number>) as *mut u8;
                let src_ptr = (&mut src_state as *mut Tallies<Number>) as *mut u8;
                let dst_addr = [dst_ptr as u64];
                if prepopulate_dst {
                    let vals = [10i64, 20, 10];
                    let toks = [0i64, 1, 2];
                    let args = [vec_from_slice(&vals), vec_from_slice(&toks)];
                    mode_i64
                        .update_all(
                            &args,
                            Sel::All(vals.len()),
                            unsafe { State::at(dst_ptr) },
                            &mut h_dst,
                        )
                        .unwrap();
                }
                // Insert enough distinct keys to allocate heap table blocks in `h_src`.
                let src_vals: Vec<i64> = (0..64i64).chain(std::iter::repeat_n(42i64, 5)).collect();
                let src_toks: Vec<i64> = (100..100 + src_vals.len() as i64).collect();
                let args = [vec_from_slice(&src_vals), vec_from_slice(&src_toks)];
                mode_i64
                    .update_all(
                        &args,
                        Sel::All(src_vals.len()),
                        unsafe { State::at(src_ptr) },
                        &mut h_src,
                    )
                    .unwrap();
                h_dst.reown_on_merge = true;
                let mut resume = None;
                let done = mode_i64
                    .merge_step(
                        unsafe { State::at(dst_ptr) },
                        SharedState::from(unsafe { State::at(src_ptr) }),
                        &mut h_dst,
                        &mut resume,
                    )
                    .unwrap();
                assert!(done && resume.is_none());
                assert_eq!(dst_state.last, Tallies::<Number>::UNORDERED);
                h_dst.reown_on_merge = false;
                // Drop source heap before finish to verify zero dangling pointers.
                drop(h_src);
                let mut out = OwnedVector::new(8, alloc.clone());
                let mut errs = CellErrors::new(alloc.clone());
                mode_i64
                    .finish(
                        unsafe { States::new(&dst_addr, 0) },
                        &mut out,
                        &mut h_dst,
                        &mut errs,
                    )
                    .unwrap();
                assert_eq!(out.values::<i64>().unwrap()[0], 42);
            }

            // 2. Tied `reown_on_merge = true` empty -> non-empty must preserve exact LEGACY_MAP
            // tie-breaking even when `h_src` had wrapped probe chains.
            let mode_tied = of_numbers::<i64>(0.5).unwrap();
            let tied_vals: Vec<i64> = (0..40i64).collect();
            let tied_toks: Vec<i64> = (0..40i64).collect();
            let mut h_direct = Heap::new(alloc.clone());
            let mut s_direct = Tallies::<Number>::EMPTY;
            let p_direct = (&mut s_direct as *mut Tallies<Number>) as *mut u8;
            let a_direct = [p_direct as u64];
            let args = [vec_from_slice(&tied_vals), vec_from_slice(&tied_toks)];
            mode_tied
                .update_all(
                    &args,
                    Sel::All(tied_vals.len()),
                    unsafe { State::at(p_direct) },
                    &mut h_direct,
                )
                .unwrap();
            let mut out_direct = OwnedVector::new(8, alloc.clone());
            let mut errs = CellErrors::new(alloc.clone());
            mode_tied
                .finish(
                    unsafe { States::new(&a_direct, 0) },
                    &mut out_direct,
                    &mut h_direct,
                    &mut errs,
                )
                .unwrap();
            let expected_tied = out_direct.values::<i64>().unwrap()[0];

            let mut h_dst = Heap::new(alloc.clone());
            let mut h_src = Heap::new(alloc.clone());
            let mut s_dst = Tallies::<Number>::EMPTY;
            let mut s_src = Tallies::<Number>::EMPTY;
            let p_dst = (&mut s_dst as *mut Tallies<Number>) as *mut u8;
            let p_src = (&mut s_src as *mut Tallies<Number>) as *mut u8;
            let a_dst = [p_dst as u64];
            let a_src = [p_src as u64];
            mode_tied
                .update_all(
                    &args,
                    Sel::All(tied_vals.len()),
                    unsafe { State::at(p_src) },
                    &mut h_src,
                )
                .unwrap();
            h_dst.reown_on_merge = true;
            mode_tied
                .merge(
                    unsafe { States::new(&a_dst, 0) },
                    unsafe { SharedStates::new(&a_src, 0) },
                    &mut h_dst,
                )
                .unwrap();
            h_dst.reown_on_merge = false;
            drop(h_src);
            let mut out_reown = OwnedVector::new(8, alloc.clone());
            mode_tied
                .finish(
                    unsafe { States::new(&a_dst, 0) },
                    &mut out_reown,
                    &mut h_dst,
                    &mut errs,
                )
                .unwrap();
            assert_eq!(out_reown.values::<i64>().unwrap()[0], expected_tied);

            // 3. VARCHAR `reown_on_merge = true` empty -> non-empty with heap-allocated long strings.
            let mode_vc = of_texts::<Utf8, View>(0.5).unwrap();
            let mut h_dst = Heap::new(alloc.clone());
            let mut h_src = Heap::new(alloc.clone());
            let mut dst_state = Tallies::<Word<Tally>>::EMPTY;
            let mut src_state = Tallies::<Word<Tally>>::EMPTY;
            let dst_ptr = (&mut dst_state as *mut Tallies<Word<Tally>>) as *mut u8;
            let src_ptr = (&mut src_state as *mut Tallies<Word<Tally>>) as *mut u8;
            let dst_addr = [dst_ptr as u64];
            let src_addr = [src_ptr as u64];
            let mut strings = Vec::new();
            for i in 0..40 {
                strings.push(format!("long_reown_varchar_value_{i:04}_padding_bytes"));
            }
            strings.push("long_reown_varchar_value_0007_padding_bytes".to_string());
            strings.push("long_reown_varchar_value_0007_padding_bytes".to_string());
            let views: Vec<View> = strings
                .iter()
                .map(|s| View::text::<Utf8>(s.as_bytes(), true).unwrap())
                .collect();
            let toks: Vec<i64> = (0..views.len() as i64).collect();
            let args = [vec_from_slice(&views), vec_from_slice(&toks)];
            mode_vc
                .update_all(
                    &args,
                    Sel::All(views.len()),
                    unsafe { State::at(src_ptr) },
                    &mut h_src,
                )
                .unwrap();
            h_dst.reown_on_merge = true;
            mode_vc
                .merge(
                    unsafe { States::new(&dst_addr, 0) },
                    unsafe { SharedStates::new(&src_addr, 0) },
                    &mut h_dst,
                )
                .unwrap();
            h_dst.reown_on_merge = false;
            drop((h_src, views, strings));
            let mut out = OwnedVector::new(size_of::<View>(), alloc.clone());
            mode_vc
                .finish(
                    unsafe { States::new(&dst_addr, 0) },
                    &mut out,
                    &mut h_dst,
                    &mut errs,
                )
                .unwrap();
            assert_eq!(
                unsafe { out.values::<View>().unwrap()[0].bytes(SqlType::VARCHAR) },
                b"long_reown_varchar_value_0007_padding_bytes"
            );

            // 4. Cooperative `Mode::merge_step` below `PARALLEL_MERGE_THRESHOLD` yields `Ok(false)`
            // before completing, matching full merge result.
            let mut h0 = Heap::new(alloc.clone());
            let mut h1 = Heap::new(alloc.clone());
            let mut s0 = Tallies::<Number>::EMPTY;
            let mut s1 = Tallies::<Number>::EMPTY;
            let p0 = (&mut s0 as *mut Tallies<Number>) as *mut u8;
            let p1 = (&mut s1 as *mut Tallies<Number>) as *mut u8;
            let a0 = [p0 as u64];
            let n = 6_000i64;
            let v0: Vec<i64> = (0..n).chain(std::iter::repeat_n(999, 3)).collect();
            let t0: Vec<i64> = (0..v0.len() as i64).collect();
            let v1: Vec<i64> = (n..2 * n).chain(std::iter::repeat_n(999, 2)).collect();
            let t1: Vec<i64> = (v0.len() as i64..(v0.len() + v1.len()) as i64).collect();
            for (vals, toks, ptr, heap) in [(&v0, &t0, p0, &mut h0), (&v1, &t1, p1, &mut h1)] {
                let args = [vec_from_slice(vals), vec_from_slice(toks)];
                mode_i64
                    .update_all(&args, Sel::All(vals.len()), unsafe { State::at(ptr) }, heap)
                    .unwrap();
            }
            let mut resume = None;
            let mut steps = 0usize;
            while !mode_i64
                .merge_step(
                    unsafe { State::at(p0) },
                    SharedState::from(unsafe { State::at(p1) }),
                    &mut h0,
                    &mut resume,
                )
                .unwrap()
            {
                steps += 1;
                assert!(resume.is_some());
            }
            assert!(steps >= 1, "expected cooperative yield below 16K threshold");
            assert!(resume.is_none());
            let mut out = OwnedVector::new(8, alloc.clone());
            mode_i64
                .finish(unsafe { States::new(&a0, 0) }, &mut out, &mut h0, &mut errs)
                .unwrap();
            assert_eq!(out.values::<i64>().unwrap()[0], 999);
            drop((h0, h1, h_direct, out_direct, out_reown, out, errs));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn scan_winner_simd_matches_scalar_all_tiers() {
        use crate::kernel::simd::Isa;

        for &len in &[0usize, 1, 7, 8, 31, 32, 33, 64, 95, 96, 129] {
            // Case A: all free slots.
            let empty = vec![Number::FREE; len];
            // Case B: single clear winner near end.
            let mut single = vec![Number::FREE; len];
            if len > 0 {
                for (i, slot) in single.iter_mut().enumerate() {
                    if i % 3 == 0 {
                        *slot = Number {
                            key: i as i64 + 1,
                            tally: Tally { rows: (i % 7) as i64 + 1, first: i as i64 },
                        };
                    }
                }
                single[len - 1] = Number { key: 9_999, tally: Tally { rows: 42, first: 0 } };
            }
            // Case C: two tied winners -> must return FIRST slot index and `has_others = true`.
            let mut tied = single.clone();
            if len >= 2 {
                tied[1] = Number { key: 8_888, tally: Tally { rows: 42, first: 1 } };
            }

            // Case D: free slot with non-zero tally must be ignored.
            let mut free_noisy = single.clone();
            if len >= 2 {
                free_noisy[0] = Number {
                    key: LONG_NULL,
                    tally: Tally { rows: 999, first: 0 },
                };
            }

            for (label, slots) in [
                ("empty", &empty),
                ("single", &single),
                ("tied", &tied),
                ("free_noisy", &free_noisy),
            ] {
                for &prev_most in &[0i64, 42, 100] {
                    // Scalar oracle.
                    let (mut exp_w, mut exp_m, mut exp_o) = (None, prev_most, false);
                    for (idx, slot) in slots.iter().enumerate() {
                        if !slot.is_free() {
                            let rows = slot.tally().rows;
                            if rows > exp_m {
                                exp_w = Some(idx);
                                exp_m = rows;
                                exp_o = false;
                            } else if rows == exp_m {
                                exp_o = true;
                            }
                        }
                    }

                    for &isa in Isa::ALL {
                        let Ok(tier) = Tier::new(isa) else {
                            continue;
                        };
                        let (got_w, got_m, got_o) = dispatch(tier, ScanWinner { slots, prev_most });
                        // Normalize when `got_m == prev_most` (caller only checks `got_m > prev_most`
                        // vs `got_w.is_some()`).
                        if exp_m > prev_most {
                            assert_eq!(
                                (got_w, got_m, got_o),
                                (exp_w, exp_m, exp_o),
                                "{label} len={len} prev={prev_most} isa={isa:?}"
                            );
                        } else {
                            assert_eq!(
                                got_m, prev_most,
                                "{label} len={len} prev={prev_most} isa={isa:?}"
                            );
                            assert_eq!(
                                got_w.is_some() || got_o,
                                exp_o,
                                "{label} tie-vs-prev len={len} prev={prev_most} isa={isa:?}"
                            );
                        }
                    }
                }
            }
        }
    }
}
