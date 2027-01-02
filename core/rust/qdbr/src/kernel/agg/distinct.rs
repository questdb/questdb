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

//! `count_distinct` and `string_distinct_agg`. NULL is no value of either.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::{
    argument, each_pair, each_row, each_run, is_held, neighbours, Column, Fold,
};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::runs::any;
use crate::kernel::agg::sets::{
    add_elements, add_elements_with, add_run, add_run_i32, merge_counts, Set, Slot, AHEAD,
};
use crate::kernel::agg::types::{
    numbers, Bool, Byte, Ipv4, Layout, Long256, Nullable, Short, Source, Uuid,
};
use crate::kernel::agg::union::{PartRuns, Union, MAX_PART_TASKS};
use crate::kernel::agg::words::{take_texts, Word};
use crate::kernel::agg::{Aggregate, Finish, Groups, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::input::{DictInput, Mapping};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{units_of, Encoding, Utf16, Utf8, View};
use crate::kernel::group::dict_cache::DictWordCache;
use crate::kernel::hash::{hash_array, hash_lanes, hash_lanes_seeded, hash_word, hash_word_seeded};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;

/// `count_distinct` of a BOOLEAN: a bit for each value that came.
#[derive(Copy, Clone, Default)]
pub struct DistinctBool;

impl Fold for DistinctBool {
    type State = u8;
    type Row = Bool;
    type Out = i64;

    const HAS_RUNS: bool = true;

    fn empty(self) -> u8 {
        0
    }

    #[inline(always)]
    fn add(self, state: u8, value: Bool) -> u8 {
        state | 1 << (value.0 != 0) as u8
    }

    #[inline(always)]
    fn add_run<S: IsaSimd>(self, simd: S, state: u8, values: &[Bool]) -> u8 {
        let zero = Simd::<u8, 64>::splat(0);
        let has_false = any(simd, numbers(values), 1, |values| values.simd_eq(zero));
        let has_true = any(simd, numbers(values), 0, |values| values.simd_ne(zero));
        state | has_false as u8 | (has_true as u8) << 1
    }

    #[inline(always)]
    fn merge(self, into: u8, from: u8) -> u8 {
        into | from
    }

    #[inline(always)]
    fn finish(self, state: u8) -> i64 {
        state.count_ones() as i64
    }
}

/// `count_distinct` of a BYTE, exact in a bit for each value.
#[derive(Copy, Clone)]
pub struct DistinctByte {
    tier: Tier,
}

impl Default for DistinctByte {
    fn default() -> Self {
        Self::new(Tier::detect())
    }
}

type Bits = [u64; 4];

impl DistinctByte {
    pub fn new(tier: Tier) -> Self {
        Self { tier }
    }

    /// Where the bit of a value is.
    #[inline(always)]
    fn bit(value: Byte) -> (usize, u64) {
        let value = value.0 as u8;
        ((value / 64) as usize, 1 << (value % 64))
    }

    #[inline(always)]
    fn set(bits: &mut Bits, value: Byte) {
        let (word, bit) = Self::bit(value);
        bits[word] |= bit;
    }
}

struct PackByteFlags<'a> {
    flags: &'a [u8; 256],
    bits: &'a mut Bits,
}

impl SimdTask for PackByteFlags<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) {
        for (bits, flags) in self.bits.iter_mut().zip(self.flags.as_chunks::<64>().0) {
            *bits |= Simd::from_array(*flags)
                .simd_ne(Simd::splat(0))
                .to_bitmask();
        }
    }
}

impl Aggregate for DistinctByte {
    fn state_size(&self) -> usize {
        size_of::<Bits>()
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write([0u64; 4]));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::of(argument(args, 0)?, sel)?;
        let is_far = states.is_far();
        each_row(
            states,
            is_far,
            sel,
            #[inline(always)]
            |row| values.at(row),
            #[inline(always)]
            |state, value| {
                let (word, bit) = Self::bit(value);
                // SAFETY: the state has four words.
                let word = unsafe { state.part(word * size_of::<u64>()) };
                word.write(word.read::<u64>() | bit);
            },
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        _heap: &mut Heap,
    ) -> KernelResult<()> {
        /// The rows from which bytes pay: each stores one and waits for no other.
        const MANY_ROWS: usize = 64;
        let values = Column::of(argument(args, 0)?, sel)?;
        let mut bits: Bits = state.read();
        if sel.len() < MANY_ROWS {
            sel.for_each(|row| Self::set(&mut bits, values.at(row)));
        } else {
            let mut flags = [0u8; 256];
            sel.for_each(|row| flags[values.at(row).0 as u8 as usize] = 1);
            dispatch(self.tier, PackByteFlags { flags: &flags, bits: &mut bits });
        }
        state.write(bits);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, _heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let (bits, other): (Bits, Bits) = (into.read(), from.read());
            into.write([0, 1, 2, 3].map(|word: usize| bits[word] | other[word]));
            Ok(())
        })
    }
}

impl Finish for DistinctByte {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let out = out.dense::<i64>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            let bits: Bits = state.read();
            *out = bits.iter().map(|word| word.count_ones() as i64).sum();
        }
        Ok(())
    }
}

macro_rules! slot {
    ($($ty:ty, |$value:ident| $hash:expr, {$($more:tt)*};)*) => {$(
        /// NULL marks a free slot.
        impl Slot for $ty {
            const FREE: Self = Self::NULL;

            #[inline(always)]
            fn is_free(&self) -> bool {
                self.is_null()
            }

            #[inline(always)]
            fn hash(&self) -> u64 {
                let $value = *self;
                $hash
            }

            #[inline(always)]
            fn is_same(&self, other: &Self) -> bool {
                self == other
            }

            $($more)*
        }
    )*};
}

/// A value of up to 64 bits, whose bits are those of `$bits`. As a number that a set may have
/// a byte for, it is at the place `$place`.
macro_rules! slot_of_bits {
    ($(
        $ty:ty as $lane:ty: |$value:ident| $bits:expr, |$word:ident| $of_word:expr,
        |$number:ident| $place:expr, |$at:ident| $of_place:expr;
    )*) => {
        slot! {$(
            $ty, |$value| hash_word($bits as u64), {
                const BUCKET: usize = 4;
                const FITS: bool = true;
                const IS_NUMBERED: bool = true;

                #[inline(always)]
                fn hash_seeded(&self, seed: u64) -> u64 {
                    let $value = *self;
                    hash_word_seeded($bits as u64, seed)
                }

                #[inline(always)]
                fn hash_all(elements: &[Self], hashes: &mut [u64; AHEAD]) {
                    let (lanes, _) = hashes.as_chunks_mut();
                    let (eights, rest) = elements.as_chunks();
                    for (elements, hashes) in eights.iter().zip(&mut *lanes) {
                        *hashes = match size_of::<Self>() {
                            // SAFETY: a value of 64 bits is its word. A copy would take 8
                            // instructions more.
                            8 => hash_lanes(unsafe { &*elements.as_ptr().cast::<[u64; 8]>() }),
                            _ => hash_lanes(&elements.map(Self::word)),
                        };
                    }
                    if let (Some(hashes), false) = (lanes.get_mut(eights.len()), rest.is_empty()) {
                        let mut words = [0; 8];
                        for (word, element) in words.iter_mut().zip(rest) {
                            *word = element.word();
                        }
                        *hashes = hash_lanes(&words);
                    }
                }

                #[inline(always)]
                fn hash_all_seeded(elements: &[Self], seed: u64, hashes: &mut [u64; AHEAD]) {
                    let (lanes, _) = hashes.as_chunks_mut();
                    let (eights, rest) = elements.as_chunks();
                    for (elements, hashes) in eights.iter().zip(&mut *lanes) {
                        *hashes = match size_of::<Self>() {
                            // SAFETY: a value of 64 bits is its word. A copy would take 8
                            // instructions more.
                            8 => hash_lanes_seeded(
                                unsafe { &*elements.as_ptr().cast::<[u64; 8]>() },
                                seed,
                            ),
                            _ => hash_lanes_seeded(&elements.map(Self::word), seed),
                        };
                    }
                    if let (Some(hashes), false) = (lanes.get_mut(eights.len()), rest.is_empty()) {
                        let mut words = [0; 8];
                        for (word, element) in words.iter_mut().zip(rest) {
                            *word = element.word();
                        }
                        *hashes = hash_lanes_seeded(&words, seed);
                    }
                }

                #[inline(always)]
                fn place(&self) -> usize {
                    let $number = *self;
                    let place: $lane = $place;
                    place as usize
                }

                /// In lanes as wide as the values.
                #[inline(always)]
                fn is_below(&self, bytes: usize) -> bool {
                    let $number = *self;
                    let place: $lane = $place;
                    place < bytes as $lane
                }

                fn of_place($at: usize) -> Self {
                    $of_place
                }

                #[inline(always)]
                fn is_in(&self, bucket: &[Self]) -> bool {
                    const { assert!(size_of::<Self>() == size_of::<$lane>()) };
                    debug_assert_eq!(bucket.len(), Self::BUCKET);
                    let $value = *self;
                    // SAFETY: the bucket has as many values, and they have as many bits.
                    let slots = unsafe {
                        (bucket.as_ptr() as *const Simd<$lane, 4>).read_unaligned()
                    };
                    slots.simd_eq(Simd::splat($bits)).any()
                }

                #[inline(always)]
                fn first_in(&self, bucket: &[Self]) -> Option<usize> {
                    const { assert!(size_of::<Self>() == size_of::<$lane>()) };
                    debug_assert_eq!(bucket.len(), Self::BUCKET);
                    let bits = |value: Self| {
                        let $value = value;
                        Simd::<$lane, 4>::splat($bits)
                    };
                    // SAFETY: see `is_in`.
                    let slots = unsafe {
                        (bucket.as_ptr() as *const Simd<$lane, 4>).read_unaligned()
                    };
                    let is_end = slots.simd_eq(bits(*self)) | slots.simd_eq(bits(Self::FREE));
                    is_end.first_set()
                }

                #[inline(always)]
                fn word(self) -> u64 {
                    let $value = self;
                    $bits as u64
                }

                #[inline(always)]
                fn of_word($word: u64) -> Self {
                    $of_word
                }
            };
        )*}
    };
}

slot_of_bits! {
    i32 as u32: |value| value as u32, |word| word as i32,
        |value| if value == i32::MIN { 0 } else { (value as u32).saturating_add(1) },
        |place| (place - 1) as i32;
    i64 as u64: |value| value as u64, |word| word as i64,
        |value| if value == i64::MIN { 0 } else { (value as u64).saturating_add(1) },
        |place| (place - 1) as i64;
    Ipv4 as u32: |value| value.0, |word| Self(word as u32),
        // NULL is 0 already
        |value| value.0, |place| Self(place as u32);
}

/// The bytes of the words of a value.
#[inline(always)]
fn bytes_of<const W: usize, const B: usize>(words: &[u64; W]) -> [u8; B] {
    let mut bytes = [0; B];
    for (bytes, word) in bytes.as_chunks_mut().0.iter_mut().zip(words) {
        *bytes = word.to_le_bytes();
    }
    bytes
}

slot! {
    Uuid, |value| hash_array(&bytes_of::<2, 16>(&value.0)), {};
    Long256, |value| hash_array(&bytes_of::<4, 32>(&value.0)), {};
}

/// A value of a column, and the element of a set that it is.
pub trait Element: Nullable + Send + Sync {
    type Slot: Slot;

    fn slot(self) -> Self::Slot;

    /// Adds a dense run of rows to one group's set.
    #[inline(always)]
    fn add_run_slice<const IS_SYMBOL: bool>(
        state: State,
        rows: &[Self],
        all: usize,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        add_run(state, rows, all, heap, Self::slot)
    }
}

impl Element for i32 {
    type Slot = Self;

    #[inline(always)]
    fn slot(self) -> Self {
        self
    }

    #[inline(always)]
    fn add_run_slice<const IS_SYMBOL: bool>(
        state: State,
        rows: &[Self],
        all: usize,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        add_run_i32::<IS_SYMBOL>(state, rows, all, heap)
    }
}

macro_rules! elements {
    ($($ty:ty,)*) => {$(
        impl Element for $ty {
            type Slot = Self;

            #[inline(always)]
            fn slot(self) -> Self {
                self
            }
        }
    )*};
}

elements! { i64, Ipv4, Uuid, Long256, }

/// The numbers from 0 on, those near 0 on both sides first. No SHORT is NULL.
impl Element for Short {
    type Slot = i32;

    #[inline(always)]
    fn slot(self) -> i32 {
        let value = self.0 as i32;
        value << 1 ^ value >> 31
    }
}

/// `count_distinct` of values of a fixed size. `IS_SYMBOL` enables eager 1-byte direct arrays
/// for dictionary-encoded SYMBOL columns in single-group and few-group runs.
pub struct Distinct<T, const IS_SYMBOL: bool = false> {
    tier: Tier,
    values: PhantomData<T>,
}

impl<T, const IS_SYMBOL: bool> Distinct<T, IS_SYMBOL> {
    pub fn new(tier: Tier) -> Self {
        Self { tier, values: PhantomData }
    }
}

/// Adds the values of a batch to the sets of their groups, see [`add_elements`].
struct AddValues<'a, T, G, const IS_SYMBOL: bool> {
    values: Column<'a, T>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

impl<T: Element, G: Groups, const IS_SYMBOL: bool> SimdTask for AddValues<'_, T, G, IS_SYMBOL> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { values, sel, groups, heap } = self;
        if values.is_dense() && is_held::<T>(&values, sel) {
            return add_elements_with::<true, IS_SYMBOL, T::Slot>(
                groups,
                sel,
                heap,
                // SAFETY: the column is dense and holds every row of `sel`.
                #[inline(always)]
                |row| Ok(unsafe { values.get(row) }.slot()),
            );
        }
        add_elements_with::<true, IS_SYMBOL, T::Slot>(
            groups,
            sel,
            heap,
            #[inline(always)]
            |row| Ok(values.at(row).slot()),
        )
    }
}

/// Adds the values of a batch to the set of one group.
struct AddRuns<'a, T, const IS_SYMBOL: bool> {
    values: Column<'a, T>,
    sel: Sel<'a>,
    state: State,
    heap: &'a mut Heap,
}

impl<T: Element, const IS_SYMBOL: bool> SimdTask for AddRuns<'_, T, IS_SYMBOL> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        /// Rows per dense slice: stays hot in L1 while amortizing state reads and range checks.
        const DENSE_CHUNK: usize = 4_096;
        let Self { values, sel, state, heap } = self;
        let (values, sel) = neighbours::<T>(&values, sel);
        if let (Sel::All(rows), Some(slice)) = (sel, values.dense()) {
            if let Some(slice) = slice.get(..rows) {
                for chunk in slice.chunks(DENSE_CHUNK) {
                    T::add_run_slice::<IS_SYMBOL>(state, chunk, rows, heap)?;
                }
                return Ok(());
            }
        }
        each_run(
            &values,
            sel,
            #[inline(always)]
            |rows| T::add_run_slice::<IS_SYMBOL>(state, rows, sel.len(), heap),
        )
    }
}

impl<T: Element, const IS_SYMBOL: bool> Aggregate for Distinct<T, IS_SYMBOL> {
    fn state_size(&self) -> usize {
        size_of::<Set<T::Slot>>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn takes_long_runs(&self) -> bool {
        true
    }

    fn is_morsel_ordered(&self) -> bool {
        false
    }

    fn init(&self, states: States) {
        let states = states.iter();
        states.for_each(|state| state.write(Set::<T::Slot>::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::of(argument(args, 0)?, sel)?;
        let groups = states;
        dispatch(
            self.tier,
            AddValues::<T, _, IS_SYMBOL> { values, sel, groups, heap },
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::of(argument(args, 0)?, sel)?;
        dispatch(
            self.tier,
            AddRuns::<T, IS_SYMBOL> { values, sel, state, heap },
        )
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        merge_counts::<T::Slot>(into, from, self.tier, heap)
    }
}

impl<T: Element, const IS_SYMBOL: bool> Finish for Distinct<T, IS_SYMBOL> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        finish_counts::<T::Slot>(states, self.tier, out)
    }
}

/// Writes the numbers of the elements of sets.
fn finish_counts<S: Slot>(states: States, tier: Tier, out: &mut OwnedVector) -> KernelResult<()> {
    let out = out.dense::<i64>(states.len())?;
    for (index, (state, out)) in states.iter().zip(out).enumerate() {
        states.prefetch_after(index);
        let set: Set<S> = state.read();
        let count = match set.union() {
            None => Some(set.elements_with(tier)),
            // SAFETY: the heap of the state has the union, and its tasks ended.
            Some(union) => unsafe { union.as_ref() }.elements(),
        };
        let uncounted = || KernelError::invalid("the tasks of a union did not run");
        *out = count.ok_or_else(uncounted)? as i64;
    }
    Ok(())
}

/// `count_distinct` of the texts of `V` in the encoding `E`.
pub struct DistinctText<E, V> {
    tier: Tier,
    marker: PhantomData<(E, V)>,
}

impl<E, V> Default for DistinctText<E, V> {
    fn default() -> Self {
        Self::new(Tier::detect())
    }
}

struct AddDistinctText<'a, E, V: Source, G> {
    values: Column<'a, V>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
    encoding: PhantomData<E>,
}

impl<E: Encoding, V: Source, G: Groups> SimdTask for AddDistinctText<'_, E, V, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { values, sel, groups, heap, .. } = self;
        add_elements::<false, Word<()>>(
            groups,
            sel,
            heap,
            // SAFETY: the texts of the rows of the batch are readable for the call.
            #[inline(always)]
            |row| unsafe { Word::of::<E>(values.at(row), ()) },
        )
    }
}

impl<E, V> DistinctText<E, V> {
    pub fn new(tier: Tier) -> Self {
        Self { tier, marker: PhantomData }
    }
}

impl<E: Encoding, V: Source> DistinctText<E, V> {
    fn add_rows(
        &self,
        args: &[Vector],
        sel: Sel,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(argument(args, 0)?, sel)?;
        dispatch(
            self.tier,
            AddDistinctText::<E, V, _> { values, sel, groups, heap, encoding: PhantomData },
        )
    }
}

impl<E: Encoding + Send + Sync, V: Source> Aggregate for DistinctText<E, V> {
    fn state_size(&self) -> usize {
        size_of::<Set<Word<()>>>()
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
            .for_each(|state| state.write(Set::<Word<()>>::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, states, heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, state, heap)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        merge_counts::<Word<()>>(into, from, self.tier, heap)
    }
}

impl<E: Encoding + Send + Sync, V: Source> Finish for DistinctText<E, V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        _heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        finish_counts::<Word<()>>(states, self.tier, out)
    }
}

/// The set of `string_distinct_agg`: each text with the token of its first row.
type Named = Set<Word<i64>>;

/// `string_distinct_agg`: the distinct texts in the order of their first rows, with the
/// delimiter between them. The result of a VARCHAR is a VARCHAR, that of a STRING or a
/// SYMBOL a STRING. Two SYMBOL values are distinct when their keys are, so the states that
/// merge are over keys of one dictionary.
pub struct JoinDistinct<L> {
    ty: SqlType,
    delimiter: [u8; 2],
    tier: Tier,
    layout: PhantomData<L>,
}

struct AddJoinSymbol<'a, G> {
    keys: Column<'a, i32>,
    texts: &'a [View],
    tokens: Column<'a, i64>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

impl<G: Groups> SimdTask for AddJoinSymbol<'_, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { keys, texts, tokens, sel, groups, heap } = self;
        add_elements::<true, Word<i64>>(
            groups,
            sel,
            heap,
            #[inline(always)]
            |row| Ok(Word::of_symbol(keys.at(row), texts, tokens.at(row))),
        )
    }
}

struct AddJoinText<'a, E, V: Source, G> {
    values: Column<'a, V>,
    tokens: Column<'a, i64>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
    encoding: PhantomData<E>,
}

impl<E: Encoding, V: Source, G: Groups> SimdTask for AddJoinText<'_, E, V, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { values, tokens, sel, groups, heap, .. } = self;
        add_elements::<false, Word<i64>>(
            groups,
            sel,
            heap,
            // SAFETY: the texts of the rows of the batch are readable for the call.
            #[inline(always)]
            |row| unsafe { Word::of::<E>(values.at(row), tokens.at(row)) },
        )
    }
}

impl<L: Layout> JoinDistinct<L> {
    /// Over values of type `ty`, with the UTF-16 unit `delimiter`, of which a VARCHAR
    /// takes the low byte.
    pub fn with_tier(ty: SqlType, delimiter: u16, tier: Tier) -> Self {
        Self {
            ty,
            delimiter: delimiter.to_le_bytes(),
            tier,
            layout: PhantomData,
        }
    }

    fn add_rows(
        &self,
        args: &[Vector],
        sel: Sel,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = argument(args, 0)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        match self.ty.tag() {
            tag::SYMBOL => {
                let keys = Column::<i32>::of(values, sel)?;
                let texts = take_texts(keys, values.symbols(), sel, heap)?;
                // the texts are the heap's already
                let result = dispatch(
                    self.tier,
                    AddJoinSymbol { keys, texts: &texts, tokens, sel, groups, heap },
                );
                heap.texts = texts;
                result
            }
            tag::VARCHAR => {
                let values = Column::<L::Varchar>::of(values, sel)?;
                dispatch(
                    self.tier,
                    AddJoinText::<Utf8, L::Varchar, _> {
                        values,
                        tokens,
                        sel,
                        groups,
                        heap,
                        encoding: PhantomData,
                    },
                )
            }
            _ => {
                let values = Column::<L::Str>::of(values, sel)?;
                dispatch(
                    self.tier,
                    AddJoinText::<Utf16, L::Str, _> {
                        values,
                        tokens,
                        sel,
                        groups,
                        heap,
                        encoding: PhantomData,
                    },
                )
            }
        }
    }

    fn join<E: Encoding>(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &Heap,
    ) -> KernelResult<()> {
        let mut words = AcVec::new_in(heap.allocator().clone());
        let (views, arena) = out.views(states.len())?;
        for (state, view) in states.iter().zip(views) {
            let set: Named = state.read();
            if let Some(union_ptr) = set.union() {
                // SAFETY: the heap owns the union and all parallel merge tasks finished.
                let runs = unsafe { union_ptr.as_ref() }
                    .collected_runs()
                    .ok_or_else(|| KernelError::invalid("the tasks of a union did not run"))?;
                *view = self.join_runs::<E>(runs, arena)?;
                continue;
            }
            words.clear();
            words.extend(set.iter().copied())?;
            words.sort_unstable_by_key(|word: &Word<i64>| word.kept);
            *view = match words.as_slice() {
                [] => View::NULL,
                // the text of the heap, which outlives the results
                [word] => word.view::<E>()?,
                [first, rest @ ..] => {
                    let delimiter = &self.delimiter[..size_of::<E::Unit>()];
                    let size = words.iter().map(|word| word.bytes().len()).sum::<usize>();
                    let text = arena.reserve(size + rest.len() * delimiter.len(), 1)?;
                    let mut at = 0;
                    let mut put = |bytes: &[u8]| {
                        if let Some(to) = text.get_mut(at..at + bytes.len()) {
                            to.copy_from_slice(bytes);
                        }
                        at += bytes.len();
                    };
                    put(first.bytes());
                    for word in rest {
                        put(delimiter);
                        put(word.bytes());
                    }
                    // LEGACY puts that of a VARCHAR as an ASCII character, whatever it is
                    let is_ascii = words.iter().all(Word::is_ascii)
                        && (E::TYPE == SqlType::VARCHAR || E::is_ascii(units_of::<E>(delimiter)));
                    View::of_encoded::<E>(arena.commit(at)?, is_ascii)?
                }
            };
        }
        Ok(())
    }

    /// Streams `<= MAX_PART_TASKS` pre-sorted parallel partition runs directly into `arena` via
    /// an L1-hot binary min-heap, avoiding a single-threaded O(N log N) sort and intermediate copy.
    fn join_runs<E: Encoding>(
        &self,
        runs: PartRuns<'_, Word<i64>>,
        arena: &mut Arena,
    ) -> KernelResult<View> {
        #[derive(Copy, Clone)]
        struct Cursor {
            kept: i64,
            run: u16,
            pos: u32,
        }

        #[inline(always)]
        fn sift_down(heap: &mut [Cursor], mut idx: usize) {
            let len = heap.len();
            let item = heap[idx];
            loop {
                let left = idx * 2 + 1;
                if left >= len {
                    break;
                }
                let right = left + 1;
                let child = if right < len && heap[right].kept < heap[left].kept {
                    right
                } else {
                    left
                };
                if item.kept <= heap[child].kept {
                    break;
                }
                heap[idx] = heap[child];
                idx = child;
            }
            heap[idx] = item;
        }

        let mut slices: [&[Word<i64>]; MAX_PART_TASKS] = [&[]; MAX_PART_TASKS];
        let mut heap_arr = [Cursor { kept: 0, run: 0, pos: 0 }; MAX_PART_TASKS];
        let mut heap_len = 0usize;
        let mut total_words = 0usize;
        let mut total_bytes = 0usize;
        let mut all_ascii = true;

        for part in runs.iter() {
            let items = part.items.as_slice();
            if items.is_empty() {
                continue;
            }
            if items.len() > u32::MAX as usize {
                return Err(KernelError::invalid(
                    "too many distinct strings in a partition",
                ));
            }
            let run_idx = heap_len;
            slices[run_idx] = items;
            heap_arr[run_idx] = Cursor { kept: items[0].kept, run: run_idx as u16, pos: 0 };
            heap_len += 1;
            total_words += items.len();
            total_bytes = total_bytes.saturating_add(part.total_bytes);
            all_ascii &= part.all_ascii;
        }

        if total_words == 0 {
            return Ok(View::NULL);
        }
        if total_words == 1 {
            return slices[0][0].view::<E>();
        }

        for idx in (0..heap_len / 2).rev() {
            sift_down(&mut heap_arr[..heap_len], idx);
        }

        let delimiter = &self.delimiter[..size_of::<E::Unit>()];
        let out_size =
            total_bytes.saturating_add((total_words - 1).saturating_mul(delimiter.len()));
        let text = arena.reserve(out_size, 1)?;
        let mut at = 0usize;
        let mut is_first = true;
        while heap_len > 0 {
            let top = heap_arr[0];
            let slice = slices[top.run as usize];
            let word = &slice[top.pos as usize];
            let next_pos = top.pos as usize + 1;
            if next_pos < slice.len() {
                prefetch_read(slice[next_pos].bytes().as_ptr());
                heap_arr[0] = Cursor {
                    kept: slice[next_pos].kept,
                    run: top.run,
                    pos: next_pos as u32,
                };
                sift_down(&mut heap_arr[..heap_len], 0);
            } else {
                heap_len -= 1;
                if heap_len > 0 {
                    heap_arr[0] = heap_arr[heap_len];
                    sift_down(&mut heap_arr[..heap_len], 0);
                }
            }
            if !is_first {
                if let Some(to) = text.get_mut(at..at + delimiter.len()) {
                    to.copy_from_slice(delimiter);
                }
                at += delimiter.len();
            }
            is_first = false;
            let bytes = word.bytes();
            if let Some(to) = text.get_mut(at..at + bytes.len()) {
                to.copy_from_slice(bytes);
            }
            at += bytes.len();
        }
        // LEGACY puts that of a VARCHAR as an ASCII character, whatever it is
        let is_ascii =
            all_ascii && (E::TYPE == SqlType::VARCHAR || E::is_ascii(units_of::<E>(delimiter)));
        View::of_encoded::<E>(arena.commit(at)?, is_ascii)
    }
}

impl<L: Layout + Send + Sync> Aggregate for JoinDistinct<L> {
    fn state_size(&self) -> usize {
        size_of::<Named>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn is_morsel_ordered(&self) -> bool {
        false
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write(Named::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, states, heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.add_rows(args, sel, state, heap)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let (set, other): (Named, Named) = (into.read(), from.read());
            let merged = match Union::of_collected(
                set,
                other,
                |word| word.kept,
                |word| word.bytes().len(),
                Word::is_ascii,
                heap,
            )? {
                Some(union) => union,
                None => set.merge(other, heap)?,
            };
            into.write(merged);
            Ok(())
        })
    }
}

impl<L: Layout + Send + Sync> Finish for JoinDistinct<L> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        match self.ty.tag() {
            tag::VARCHAR => self.join::<Utf8>(states, out, heap),
            _ => self.join::<Utf16>(states, out, heap),
        }
    }
}

struct AddDictVarcharUnseen<'a, 'd> {
    newly_seen: &'a [u32],
    dict: &'a DictInput<'d>,
    column: u32,
    state: State,
    heap: &'a mut Heap,
}

impl SimdTask for AddDictVarcharUnseen<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { newly_seen, dict, column, state, heap } = self;
        add_elements::<false, Word<()>>(
            state,
            Sel::All(newly_seen.len()),
            heap,
            #[inline(always)]
            |index| {
                let code = newly_seen[index];
                // SAFETY: forwarded to the caller.
                let view = unsafe { dict.view_of_entry(code, column) }?;
                // SAFETY: `view` points into `dict` for the duration of this call.
                unsafe { Word::of::<Utf8>(view, ()) }
            },
        )
    }
}

/// Inserts only the newly seen dictionary codes (from `DictSeenBits`) of a `VARCHAR`
/// [`layout::DICT`](crate::kernel::expr::input::layout::DICT) column into a single
/// `count_distinct(VARCHAR)` state.
///
/// # Safety
/// Every code in `newly_seen` lies in `0..dict.dict_len`, `dict` describes readable `VARCHAR`
/// dictionary entries for this call, and `state` holds a valid `Set<Word<()>>` owned by `heap`.
pub(crate) unsafe fn add_dict_varchar_unseen(
    newly_seen: &[u32],
    dict: &DictInput,
    column: u32,
    state: State,
    heap: &mut Heap,
) -> KernelResult<()> {
    if newly_seen.is_empty() {
        return Ok(());
    }
    dispatch(
        Tier::detect(),
        AddDictVarcharUnseen { newly_seen, dict, column, state, heap },
    )
}

struct AddDictFixedUnseen<'a, T> {
    newly_seen: &'a [u32],
    aux: *const T,
    state: State,
    heap: &'a mut Heap,
}

impl<T: Element> SimdTask for AddDictFixedUnseen<'_, T> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { newly_seen, aux, state, heap } = self;
        add_elements::<true, T::Slot>(
            state,
            Sel::All(newly_seen.len()),
            heap,
            #[inline(always)]
            |index| {
                let code = newly_seen[index];
                // SAFETY: `code < dict.dict_len` and `aux` holds `T` entries.
                let value = unsafe { aux.add(code as usize).read_unaligned() };
                Ok(value.slot())
            },
        )
    }
}

/// Inserts only the newly seen dictionary codes (from `DictSeenBits`) of a fixed-width
/// [`layout::DICT`](crate::kernel::expr::input::layout::DICT) column into a single
/// `count_distinct` state.
///
/// # Safety
/// Every code in `newly_seen` lies in `0..dict.dict_len`, `dict` describes readable entries of
/// type `ty`, and `state` holds a valid `Set<T::Slot>` for `ty` owned by `heap`.
pub(crate) unsafe fn add_dict_fixed_unseen(
    ty: SqlType,
    newly_seen: &[u32],
    dict: &DictInput,
    state: State,
    heap: &mut Heap,
) -> KernelResult<()> {
    /// # Safety
    /// As for [`add_dict_fixed_unseen`], with `T` matching `ty`.
    unsafe fn add_fixed<T: Element>(
        newly_seen: &[u32],
        dict: &DictInput,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        dispatch(
            Tier::detect(),
            AddDictFixedUnseen::<T> { newly_seen, aux: dict.aux as *const T, state, heap },
        )
    }

    if newly_seen.is_empty() {
        return Ok(());
    }
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match ty.tag() {
            tag::INT => add_fixed::<i32>(newly_seen, dict, state, heap),
            tag::IPV4 => add_fixed::<Ipv4>(newly_seen, dict, state, heap),
            tag::LONG | tag::DATE | tag::TIMESTAMP => {
                add_fixed::<i64>(newly_seen, dict, state, heap)
            }
            tag::UUID => add_fixed::<Uuid>(newly_seen, dict, state, heap),
            tag::LONG256 => add_fixed::<Long256>(newly_seen, dict, state, heap),
            _ => Err(KernelError::invalid(format!(
                "unsupported dict count_distinct type {ty}"
            ))),
        }
    }
}

struct AddDictSharedWord<'a, G> {
    word: Word<()>,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

impl<G: Groups> SimdTask for AddDictSharedWord<'_, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { word, sel, groups, heap } = self;
        add_elements::<true, Word<()>>(
            groups,
            sel,
            heap,
            #[inline(always)]
            |_| Ok(word),
        )
    }
}

struct AddDictRunWords<'a, G> {
    codes: &'a [i32],
    cache: &'a DictWordCache,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

impl<G: Groups> SimdTask for AddDictRunWords<'_, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { codes, cache, sel, groups, heap } = self;
        add_elements::<true, Word<()>>(
            groups,
            sel,
            heap,
            #[inline(always)]
            |row| {
                // SAFETY: `Sel::All(rows)` yields `row < rows == codes.len()`.
                let code = unsafe { *codes.get_unchecked(row) };
                if code < 0 {
                    Ok(Word::FREE)
                } else {
                    // SAFETY: Step 1 validated `(code as u32) < dict_len` and populated `cache`.
                    Ok(unsafe { cache.get_unchecked(code as u32) })
                }
            },
        )
    }
}

struct AddDictMappedWords<'a, 'd, G> {
    dict: &'a DictInput<'d>,
    cache: &'a DictWordCache,
    sel: Sel<'a>,
    groups: G,
    heap: &'a mut Heap,
}

impl<G: Groups> SimdTask for AddDictMappedWords<'_, '_, G> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> KernelResult<()> {
        let Self { dict, cache, sel, groups, heap } = self;
        add_elements::<true, Word<()>>(
            groups,
            sel,
            heap,
            #[inline(always)]
            |row| {
                let code = dict.code_at_physical(dict.mapping.physical(row));
                if code < 0 {
                    Ok(Word::FREE)
                } else {
                    // SAFETY: Step 1 validated `(code as u32) < dict_len` and populated `cache`.
                    Ok(unsafe { cache.get_unchecked(code as u32) })
                }
            },
        )
    }
}

/// Updates grouped `count_distinct(VARCHAR)` states directly from a `VARCHAR`
/// [`layout::DICT`](crate::kernel::expr::input::layout::DICT) column using [`DictWordCache`].
///
/// Each distinct dictionary entry is hashed and copied into `heap` at most once per row group,
/// allowing `Set<Word<()>>` to skip both hashing and byte-copying on repeated occurrences and
/// compare cached words by pointer equality.
///
/// # Safety
/// `dict` describes readable `VARCHAR` dictionary entries for this call, and every state in
/// `groups` holds a valid `Set<Word<()>>` owned by `heap`.
pub(crate) unsafe fn add_dict_varchar_grouped(
    dict: &DictInput,
    column: u32,
    sel: Sel,
    groups: impl Groups,
    cache: &mut DictWordCache,
    heap: &mut Heap,
) -> KernelResult<()> {
    if sel.is_empty() {
        return Ok(());
    }
    cache.prepare(dict.dict_id, dict.dict_len, heap)?;
    let dict_len = dict.dict_len;
    let tier = Tier::detect();

    if let Mapping::Shared(physical) = dict.mapping {
        let code = dict.code_at_physical(physical);
        if code == -1 {
            return Ok(());
        }
        if (code as u32) >= dict_len {
            return Err(DictInput::invalid_code(column, physical, code, dict_len));
        }
        if !cache.is_computed(code as u32) {
            // SAFETY: forwarded to the caller.
            unsafe { cache.populate(code as u32, dict, column, physical, heap) }?;
        }
        // SAFETY: `code < dict_len` and populated above.
        let word = unsafe { cache.get_unchecked(code as u32) };
        if word.is_free() {
            return Ok(());
        }
        return dispatch(tier, AddDictSharedWord { word, sel, groups, heap });
    }

    match (sel, &dict.mapping) {
        (Sel::All(rows), Mapping::Run { start, step: 1 }) => {
            let start = *start as usize;
            let codes = dict.codes_slice(start, rows);
            for (i, &code) in codes.iter().enumerate() {
                if (code as u32) < dict_len {
                    if !cache.is_computed(code as u32) {
                        // SAFETY: forwarded to the caller.
                        unsafe { cache.populate(code as u32, dict, column, start + i, heap) }?;
                    }
                } else if code != -1 {
                    return Err(DictInput::invalid_code(column, start + i, code, dict_len));
                }
            }
            let cache_ref: &DictWordCache = cache;
            dispatch(
                tier,
                AddDictRunWords { codes, cache: cache_ref, sel, groups, heap },
            )
        }
        _ => {
            sel.try_for_each(|row| {
                let physical = dict.mapping.physical(row);
                let code = dict.code_at_physical(physical);
                if (code as u32) < dict_len {
                    if !cache.is_computed(code as u32) {
                        // SAFETY: forwarded to the caller.
                        unsafe { cache.populate(code as u32, dict, column, physical, heap) }?;
                    }
                    Ok(())
                } else if code == -1 {
                    Ok(())
                } else {
                    Err(DictInput::invalid_code(column, physical, code, dict_len))
                }
            })?;
            let cache_ref: &DictWordCache = cache;
            dispatch(
                tier,
                AddDictMappedWords { dict, cache: cache_ref, sel, groups, heap },
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{QdbAllocator, TestAllocatorState};
    use crate::kernel::agg::create::{aggregate, Call, Function};
    use crate::kernel::agg::types::Views;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::symbols::Symbols;
    use crate::kernel::fixtures::Dictionary;
    use crate::kernel::group::{
        AggregateCall, GroupDriver, GroupInput, GroupReader, GroupSpec, Grouping,
    };
    use crate::kernel::progress::Progress;
    use crate::kernel::row_store::{ColumnReader, RowBatch};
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

    #[test]
    fn join_distinct_is_not_morsel_ordered() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let params = [',' as i64];
            for (ty, res) in [
                (SqlType::VARCHAR, SqlType::VARCHAR),
                (SqlType::STRING, SqlType::STRING),
                (SqlType::SYMBOL, SqlType::STRING),
            ] {
                let call = Call {
                    function: Function::StringDistinctAgg,
                    args: &[ty],
                    result: res,
                    params: &params,
                    allocator: &alloc,
                };
                let agg = aggregate::<Views>(&call, Tier::detect()).unwrap();
                assert!(
                    !agg.is_morsel_ordered(),
                    "string_distinct_agg({ty:?}) must accumulate across morsels in one driver state"
                );
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    fn run_varchar_join_distinct(
        keys: Option<&[i32]>,
        entries: &[u64],
        rows: usize,
        delim: u16,
        threads: usize,
        alloc: &QdbAllocator,
    ) -> (BTreeMap<i32, Option<Vec<u8>>>, usize) {
        let params = [delim as i64];
        let val_col = if keys.is_some() { 1u32 } else { 0u32 };
        let key_cols: Vec<(u32, SqlType)> = if keys.is_some() {
            vec![(0, SqlType::INT)]
        } else {
            vec![]
        };
        let calls = [AggregateCall {
            function: Function::StringDistinctAgg,
            args: &[(val_col, SqlType::VARCHAR)],
            result: SqlType::VARCHAR,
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
        const MORSEL: usize = 8_192;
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
                                layout: layout::VARCHAR_SLICE,
                                ty: SqlType::VARCHAR.code(),
                                aux: entries.as_ptr() as u64,
                                aux_size: (entries.len() * 8) as u64,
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
                            // SAFETY: input buffers outlive push.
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
        let parts = grouping.parts().unwrap();
        for part in 0..parts {
            reader.begin(part);
            loop {
                // SAFETY: grouping stays live during read.
                let p = unsafe { reader.next(&grouping, &mut batch) }.unwrap();
                let val_idx = usize::from(keys.is_some());
                let vals = read_var_col(&batch, val_idx, SqlType::VARCHAR, alloc);
                let ks = if keys.is_some() {
                    read_fixed_col::<i32>(&batch, 0, SqlType::INT, alloc)
                } else {
                    vec![0; vals.len()]
                };
                for (k, bytes) in ks.into_iter().zip(vals) {
                    out_map.insert(k, bytes);
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        (out_map, total_tasks)
    }

    #[test]
    fn parallel_string_distinct_agg_high_card_parity_1t_4t_8t() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // 110_000 distinct values across 260_000 rows: includes empty string first, ASCII,
            // multi-byte UTF-8, 4-byte emoji, and NULLs (every 13th row).
            let distinct = 110_000usize;
            let rows = 260_000usize;
            let mut dict: Vec<String> = Vec::with_capacity(distinct);
            dict.push(String::new()); // row 0 is empty string -> tests delimiter after ""
            dict.push("café_αβγ".to_string());
            dict.push("🚀🔥_4byte".to_string());
            for i in 3..distinct {
                dict.push(format!("v{i}"));
            }
            let mut entries: Vec<u64> = Vec::with_capacity(rows * 2);
            for r in 0..rows {
                if r > 0 && r % 13 == 0 {
                    // NULL VARCHAR_SLICE header (bit 2 = NULL flag)
                    entries.push(4u64);
                    entries.push(0u64);
                } else {
                    let idx = if r < 3 {
                        r
                    } else {
                        (mix(r as u64) as usize) % distinct
                    };
                    let s = &dict[idx];
                    let is_ascii = s.is_ascii() as u64;
                    entries.push(((s.len() as u64) << 4) | (is_ascii << 1));
                    entries.push(s.as_ptr() as u64);
                }
            }

            // Ungrouped: 1T vs 4T vs 8T full byte-for-byte parity + parallel tasks verified.
            let (ref_1t, _) =
                run_varchar_join_distinct(None, &entries, rows, ',' as u16, 1, &alloc);
            let expected = ref_1t[&0].as_ref().expect("non-empty output");
            assert!(
                expected.starts_with(b",caf\xc3\xa9_\xce\xb1\xce\xb2\xce\xb3,\xf0\x9f\x9a\x80"),
                "delimiter after leading empty string and UTF-8 bytes must be preserved"
            );
            for threads in [4, 8] {
                let (got, tasks) =
                    run_varchar_join_distinct(None, &entries, rows, ',' as u16, threads, &alloc);
                assert!(
                    tasks >= 16,
                    "expected parallel Union::of_collected tasks at {threads}T, got {tasks}"
                );
                assert_eq!(
                    got[&0], ref_1t[&0],
                    "full byte-exact mismatch at {threads}T ungrouped string_distinct_agg"
                );
            }

            // Multi-group (4 groups: g=0 high-card, g=1 all-NULL, g=2 single value, g=3 high-card).
            let mut ks = Vec::with_capacity(rows);
            let mut g_entries = Vec::with_capacity(rows * 2);
            for r in 0..rows {
                let g = (r % 4) as i32;
                ks.push(g);
                match g {
                    1 => {
                        g_entries.push(4u64);
                        g_entries.push(0u64);
                    }
                    2 => {
                        let s = &dict[1];
                        g_entries.push((s.len() as u64) << 4);
                        g_entries.push(s.as_ptr() as u64);
                    }
                    _ => {
                        let idx = (mix((r as u64) ^ (g as u64 * 997)) as usize) % 25_000;
                        let s = &dict[idx];
                        let is_ascii = s.is_ascii() as u64;
                        g_entries.push(((s.len() as u64) << 4) | (is_ascii << 1));
                        g_entries.push(s.as_ptr() as u64);
                    }
                }
            }
            let (g_1t, _) =
                run_varchar_join_distinct(Some(&ks), &g_entries, rows, ';' as u16, 1, &alloc);
            assert_eq!(g_1t[&1], None);
            assert_eq!(g_1t[&2].as_deref(), Some("café_αβγ".as_bytes()));
            for threads in [4, 8] {
                let (g_par, tasks) = run_varchar_join_distinct(
                    Some(&ks),
                    &g_entries,
                    rows,
                    ';' as u16,
                    threads,
                    &alloc,
                );
                assert!(
                    tasks >= 16,
                    "expected parallel Union tasks for grouped string_distinct_agg at {threads}T"
                );
                assert_eq!(g_par, g_1t, "grouped parity mismatch at {threads}T");
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn parallel_string_distinct_agg_string_symbol_absorption_oom_and_renew() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            // 1. Direct JoinDistinct (STRING with non-ASCII UTF-16 delimiter, and SYMBOL) through
            //    Union::of_collected including union-into-union absorption and small-set absorption.
            let params_wide = [0x00A7i64]; // '§' non-ASCII UTF-16 delimiter
            let call_str = Call {
                function: Function::StringDistinctAgg,
                args: &[SqlType::STRING],
                result: SqlType::STRING,
                params: &params_wide,
                allocator: &alloc,
            };
            let agg_str = aggregate::<Views>(&call_str, Tier::detect()).unwrap();
            let distinct = 10_000usize;
            let raw: Vec<String> = (0..distinct).map(|i| format!("s_{i}")).collect();
            let utf16_units: Vec<Vec<[u8; 2]>> = raw
                .iter()
                .map(|s| s.encode_utf16().map(u16::to_le_bytes).collect())
                .collect();
            let views: Vec<View> = raw
                .iter()
                .zip(&utf16_units)
                .map(|(s, u)| View::text::<Utf16>(u, s.is_ascii()).unwrap())
                .collect();

            // Build 5 partial states: 4 large (>= 4_096) + 1 small (200), merge as two unions
            // then absorb union-into-union + small-into-union.
            let mut heaps: Vec<Heap> = (0..5).map(|_| Heap::new(alloc.clone())).collect();
            let mut raw_states = [[0u64; 2]; 5];
            let slices: [(usize, usize, i64); 5] = [
                (0, 5_000, 0),
                (2_500, 7_500, 10_000),
                (5_000, 10_000, 20_000),
                (0, 5_000, 30_000),
                (100, 300, -500), // small set with earliest tokens!
            ];
            for (i, &(lo, hi, tok_base)) in slices.iter().enumerate() {
                let len = hi - lo;
                let toks: Vec<i64> = (0..len as i64).map(|k| tok_base + k).collect();
                let v_vec = vec_from_slice(&views[lo..hi]);
                let t_vec = vec_from_slice(&toks);
                let addr = [raw_states[i].as_mut_ptr() as u64];
                // SAFETY: `raw_states[i]` holds 16 bytes for `Named`.
                let states = unsafe { States::new(&addr, 0) };
                agg_str.init(states);
                agg_str
                    .update_all(
                        &[v_vec, t_vec],
                        Sel::All(len),
                        states.get(0).unwrap(),
                        &mut heaps[i],
                    )
                    .unwrap();
            }

            let mut merge_heap = Heap::new(alloc.clone());
            merge_heap.defer_large_merges();
            // u1 = merge(0, 1); u2 = merge(2, 3); u1 = merge(u1, u2); u1 = merge(u1, small 4).
            let merge_pair = |a: &mut [u64; 2], b: &[u64; 2], h: &mut Heap| {
                let dst = [a.as_mut_ptr() as u64];
                let src = [b.as_ptr() as u64];
                // SAFETY: distinct 16-byte `Named` states.
                unsafe { agg_str.merge(States::new(&dst, 0), SharedStates::new(&src, 0), h) }
                    .unwrap();
            };
            let (left, right) = raw_states.split_at_mut(2);
            let (s0, s1) = left.split_at_mut(1);
            merge_pair(&mut s0[0], &s1[0], &mut merge_heap);
            let (s2, rest) = right.split_at_mut(1);
            let (s3, s4) = rest.split_at_mut(1);
            merge_pair(&mut s2[0], &s3[0], &mut merge_heap);
            merge_pair(&mut s0[0], &s2[0], &mut merge_heap);
            merge_pair(&mut s0[0], &s4[0], &mut merge_heap);

            // Run waiting union rounds.
            let mut scratch = AcVec::new_in(alloc.clone());
            let mut rounds = 0usize;
            loop {
                let mut tasks = Vec::new();
                for &w in merge_heap.waiting.as_ref().unwrap().iter() {
                    // SAFETY: `merge_heap` is live and previous round completed.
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
                rounds, 1,
                "JoinDistinct union completes in 1 parallel round"
            );

            let dst = [s0[0].as_mut_ptr() as u64];
            let mut out = OwnedVector::new(size_of::<View>(), alloc.clone());
            let mut errs = CellErrors::new(alloc.clone());
            // SAFETY: `s0[0]` is a valid finalized `Named` state.
            agg_str
                .finish(
                    unsafe { States::new(&dst, 0) },
                    &mut out,
                    &mut merge_heap,
                    &mut errs,
                )
                .unwrap();
            let view = out.values::<View>().unwrap()[0];
            assert!(
                !view.is_ascii(),
                "UTF-16 STRING with '§' delimiter is non-ASCII"
            );
            // Compute exact expected order: tokens -500..-300 (100..300) first, then 0..100,
            // then 300..5000, then 5000..7500, then 7500..10000.
            let mut exp_indices = Vec::with_capacity(distinct);
            exp_indices.extend(100..300);
            exp_indices.extend(0..100);
            exp_indices.extend(300..10_000);
            let exp_str: String = exp_indices
                .iter()
                .map(|&i| raw[i].as_str())
                .collect::<Vec<_>>()
                .join("\u{00A7}");
            let exp_bytes: Vec<u8> = exp_str.encode_utf16().flat_map(u16::to_le_bytes).collect();
            // SAFETY: `out` owns the arena bytes.
            let got_bytes = unsafe { view.bytes(SqlType::STRING) };
            assert_eq!(got_bytes, exp_bytes.as_slice());

            // 2. SYMBOL parallel Union::of_collected parity.
            let call_sym = Call {
                function: Function::StringDistinctAgg,
                args: &[SqlType::SYMBOL],
                result: SqlType::STRING,
                params: &[',' as i64],
                allocator: &alloc,
            };
            let agg_sym = aggregate::<Views>(&call_sym, Tier::detect()).unwrap();
            let sym_dict = Dictionary::new(
                (0..6_000)
                    .map(|k| {
                        format!("sym{k}")
                            .encode_utf16()
                            .flat_map(u16::to_le_bytes)
                            .collect()
                    })
                    .collect(),
                1,
            );
            let mut sym_heaps = [Heap::new(alloc.clone()), Heap::new(alloc.clone())];
            let mut sym_states = [[0u64; 2]; 2];
            for (idx, range) in [(0, 0..4_500i32), (1, 1_500..6_000i32)] {
                let keys_vec: Vec<i32> = range.collect();
                let toks_vec: Vec<i64> = keys_vec
                    .iter()
                    .map(|&k| (idx as i64) * 10_000 + k as i64)
                    .collect();
                let mut v_vec = vec_from_slice(&keys_vec);
                // SAFETY: `sym_dict` stays live.
                v_vec.set_symbols(unsafe { Symbols::at(sym_dict.address()) }.unwrap());
                let t_vec = vec_from_slice(&toks_vec);
                let addr = [sym_states[idx].as_mut_ptr() as u64];
                // SAFETY: 16-byte `Named` state.
                let st = unsafe { States::new(&addr, 0) };
                agg_sym.init(st);
                agg_sym
                    .update_all(
                        &[v_vec, t_vec],
                        Sel::All(keys_vec.len()),
                        st.get(0).unwrap(),
                        &mut sym_heaps[idx],
                    )
                    .unwrap();
            }
            let mut sym_merge = Heap::new(alloc.clone());
            sym_merge.defer_large_merges();
            let (sa, sb) = sym_states.split_at_mut(1);
            let da = [sa[0].as_mut_ptr() as u64];
            let db = [sb[0].as_ptr() as u64];
            // SAFETY: distinct `Named` states.
            unsafe {
                agg_sym.merge(
                    States::new(&da, 0),
                    SharedStates::new(&db, 0),
                    &mut sym_merge,
                )
            }
            .unwrap();
            for &w in sym_merge.waiting.as_ref().unwrap().iter() {
                // SAFETY: `sym_merge` is live.
                for t in 0..unsafe { w.plan() } {
                    unsafe { w.run(Tier::detect(), t, &mut scratch) }.unwrap();
                }
                // SAFETY: transition to Counted.
                assert_eq!(unsafe { w.plan() }, 0);
            }
            let mut sym_out = OwnedVector::new(size_of::<View>(), alloc.clone());
            // SAFETY: finalized `Named` state.
            agg_sym
                .finish(
                    unsafe { States::new(&da, 0) },
                    &mut sym_out,
                    &mut sym_merge,
                    &mut errs,
                )
                .unwrap();
            let exp_sym: String = (0..6_000)
                .map(|k| format!("sym{k}"))
                .collect::<Vec<_>>()
                .join(",");
            let exp_sym_bytes: Vec<u8> =
                exp_sym.encode_utf16().flat_map(u16::to_le_bytes).collect();
            // SAFETY: `sym_out` owns the arena bytes.
            assert_eq!(
                unsafe { sym_out.values::<View>().unwrap()[0].bytes(SqlType::STRING) },
                exp_sym_bytes.as_slice()
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);

        // 3. OOM limit sweep during parallel Union::of_collected and join_runs -> 0 leaked bytes!
        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        {
            let alloc = oom_tas.allocator();
            let distinct = 10_000usize;
            let dict: Vec<String> = (0..distinct).map(|i| format!("oom_{i:06}")).collect();
            let entries: Vec<u64> = (0..24_000)
                .flat_map(|r| {
                    let s = &dict[r % distinct];
                    [((s.len() as u64) << 4) | 2, s.as_ptr() as u64]
                })
                .collect();
            let params = [',' as i64];
            let calls = [AggregateCall {
                function: Function::StringDistinctAgg,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::VARCHAR,
                params: &params,
                condition: None,
                position: 0,
            }];
            let spec = Arc::new_in(GroupSpec::new(&[], &calls, &alloc).unwrap(), alloc.clone());
            // Measure peak under unlimited tracker, then fail at several tight fractions.
            let mut hit_oom = false;
            for limit in [256 * 1024, 512 * 1024, 1024 * 1024, 1536 * 1024] {
                oom_tas.set_tracker_limit(limit);
                let res: KernelResult<()> = (|| {
                    let grouping = Grouping::new(Arc::clone(&spec), 2, 0, 0, &alloc)?;
                    let mut d0 = GroupDriver::new(Arc::clone(&spec), &alloc)?;
                    let mut d1 = GroupDriver::new(Arc::clone(&spec), &alloc)?;
                    for (m, (driver, range)) in [(&mut d0, 0..12_000), (&mut d1, 12_000..24_000)]
                        .into_iter()
                        .enumerate()
                    {
                        driver.begin(m)?;
                        for first in range.clone().step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(range.end - first);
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
                            // SAFETY: entries live for push.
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
                            // SAFETY: grouping is live.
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
            assert!(
                hit_oom,
                "expected at least one OOM failure under tight tracker limits"
            );
            drop(spec);
        }
        assert_eq!(oom_tas.rss_mem_used(), 0);
        assert_eq!(oom_tas.tracker_used(), 0);

        // 4. `Grouping::renew()` reuse across 3 executions (high-card, empty, high-card).
        let renew_tas = TestAllocatorState::new();
        {
            let alloc = renew_tas.allocator();
            let distinct = 10_000usize;
            let dict: Vec<String> = (0..distinct).map(|i| format!("rn_{i}")).collect();
            let entries: Vec<u64> = (0..20_000)
                .flat_map(|r| {
                    let s = &dict[r % distinct];
                    [((s.len() as u64) << 4) | 2, s.as_ptr() as u64]
                })
                .collect();
            let params = [',' as i64];
            let calls = [AggregateCall {
                function: Function::StringDistinctAgg,
                args: &[(0, SqlType::VARCHAR)],
                result: SqlType::VARCHAR,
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
            let expected: Vec<u8> = (0..distinct)
                .map(|i| format!("rn_{i}"))
                .collect::<Vec<_>>()
                .join(",")
                .into_bytes();

            for round in 0..3 {
                if round > 0 {
                    let mut excess = crate::kernel::lists::Excess::new(0);
                    grouping.renew(2, &mut excess);
                    d0.renew(&mut grouping, &mut excess);
                    d1.renew(&mut grouping, &mut excess);
                }
                if round == 1 {
                    // Empty execution (all NULLs).
                    let nulls = [4u64, 0u64, 4u64, 0u64];
                    d0.begin(0).unwrap();
                    let desc = [ColumnDesc {
                        layout: layout::VARCHAR_SLICE,
                        ty: SqlType::VARCHAR.code(),
                        aux: nulls.as_ptr() as u64,
                        aux_size: (nulls.len() * 8) as u64,
                        identity_step: 1,
                        ..ColumnDesc::default()
                    }];
                    let input = GroupInput {
                        columns: &desc,
                        rows: 2,
                        tokens: Tokens::From(0),
                        lasting: &[],
                    };
                    // SAFETY: nulls live for push.
                    unsafe { d0.push(&grouping, &input) }.unwrap();
                    grouping.finish(&mut d0).unwrap();
                } else {
                    for (m, (driver, range)) in [(&mut d0, 0..10_000), (&mut d1, 10_000..20_000)]
                        .into_iter()
                        .enumerate()
                    {
                        driver.begin(m).unwrap();
                        for first in range.clone().step_by(BATCH_ROWS) {
                            let len = BATCH_ROWS.min(range.end - first);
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
                            // SAFETY: entries live for push.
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
                let got = read_var_col(&batch, 0, SqlType::VARCHAR, &alloc)
                    .into_iter()
                    .next()
                    .unwrap();
                if round == 1 {
                    assert_eq!(got, None);
                } else {
                    assert_eq!(got.as_deref(), Some(expected.as_slice()));
                }
            }
        }
        assert_eq!(renew_tas.rss_mem_used(), 0);
    }
}
