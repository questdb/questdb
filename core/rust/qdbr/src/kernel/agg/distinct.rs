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
    add_elements, add_elements_with, add_run, add_run_i32, merge_counts, merge_sets, Set, Slot,
    AHEAD,
};
use crate::kernel::agg::types::{
    numbers, Bool, Byte, Ipv4, Layout, Long256, Nullable, Short, Source, Uuid,
};
use crate::kernel::agg::words::{take_texts, Word};
use crate::kernel::agg::{Aggregate, Finish, Groups, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::input::{DictInput, Mapping};
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{units_of, Encoding, Utf16, Utf8, View};
use crate::kernel::group::dict_cache::DictWordCache;
use crate::kernel::hash::{hash_array, hash_lanes, hash_lanes_seeded, hash_word, hash_word_seeded};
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
#[derive(Copy, Clone, Default)]
pub struct DistinctByte;

type Bits = [u64; 4];

impl DistinctByte {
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
            for (bits, flags) in bits.iter_mut().zip(flags.as_chunks::<64>().0) {
                *bits |= Simd::from_array(*flags)
                    .simd_ne(Simd::splat(0))
                    .to_bitmask();
            }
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
pub struct DistinctText<E, V>(PhantomData<(E, V)>);

impl<E, V> Default for DistinctText<E, V> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<E: Encoding, V: Source> DistinctText<E, V> {
    fn add_rows(
        args: &[Vector],
        sel: Sel,
        groups: impl Groups,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(argument(args, 0)?, sel)?;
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
        Self::add_rows(args, sel, states, heap)
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        Self::add_rows(args, sel, state, heap)
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        merge_counts::<Word<()>>(into, from, Tier::detect(), heap)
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
        finish_counts::<Word<()>>(states, Tier::detect(), out)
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
    layout: PhantomData<L>,
}

impl<L: Layout> JoinDistinct<L> {
    /// Over values of type `ty`, with the UTF-16 unit `delimiter`, of which a VARCHAR
    /// takes the low byte.
    pub fn new(ty: SqlType, delimiter: u16) -> Self {
        Self {
            ty,
            delimiter: delimiter.to_le_bytes(),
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
                let word_of = |row| Ok(Word::of_symbol(keys.at(row), &texts, tokens.at(row)));
                // the texts are the heap's already
                let result = add_elements::<true, Word<i64>>(groups, sel, heap, word_of);
                heap.texts = texts;
                result
            }
            tag::VARCHAR => {
                let values = Column::<L::Varchar>::of(values, sel)?;
                // SAFETY: the texts of the rows of the batch are readable for the call.
                let word_of = |row| unsafe { Word::of::<Utf8>(values.at(row), tokens.at(row)) };
                add_elements::<false, Word<i64>>(groups, sel, heap, word_of)
            }
            _ => {
                let values = Column::<L::Str>::of(values, sel)?;
                // SAFETY: as above.
                let word_of = |row| unsafe { Word::of::<Utf16>(values.at(row), tokens.at(row)) };
                add_elements::<false, Word<i64>>(groups, sel, heap, word_of)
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
            words.clear();
            words.extend(state.read::<Named>().iter().copied())?;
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
}

impl<L: Layout + Send + Sync> Aggregate for JoinDistinct<L> {
    fn state_size(&self) -> usize {
        size_of::<Named>()
    }

    fn grows(&self) -> bool {
        true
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
        merge_sets::<Word<i64>>(into, from, heap)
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
    add_elements::<false, Word<()>>(state, Sel::All(newly_seen.len()), heap, |index| {
        let code = newly_seen[index];
        // SAFETY: forwarded to the caller.
        let view = unsafe { dict.view_of_entry(code, column) }?;
        // SAFETY: `view` points into `dict` for the duration of this call.
        unsafe { Word::of::<Utf8>(view, ()) }
    })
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
        let aux = dict.aux as *const T;
        add_elements::<true, T::Slot>(state, Sel::All(newly_seen.len()), heap, |index| {
            let code = newly_seen[index];
            // SAFETY: `code < dict.dict_len` and `dict.aux` holds `T` entries.
            let value = unsafe { aux.add(code as usize).read_unaligned() };
            Ok(value.slot())
        })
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
        return add_elements::<true, Word<()>>(groups, sel, heap, |_| Ok(word));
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
                        // SAFETY: Step 1 validated `(code as u32) < dict_len` and populated `cache_ref`.
                        Ok(unsafe { cache_ref.get_unchecked(code as u32) })
                    }
                },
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
                        // SAFETY: Step 1 validated `(code as u32) < dict_len` and populated `cache_ref`.
                        Ok(unsafe { cache_ref.get_unchecked(code as u32) })
                    }
                },
            )
        }
    }
}
