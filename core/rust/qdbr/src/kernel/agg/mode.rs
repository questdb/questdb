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

use crate::allocator::AcVec;
use crate::kernel::agg::fold::{argument, each_pair, each_row, Column, Fold};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::runs::count;
use crate::kernel::agg::sets::{add_elements, Set, Slot};
use crate::kernel::agg::types::{numbers, Bool, Nullable, Source, LONG_NULL};
use crate::kernel::agg::words::{Kept, Word};
use crate::kernel::agg::{Aggregate, Finish, Groups, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::{Encoding, View};
use crate::kernel::simd::Simd as IsaSimd;
use std::hint::select_unpredictable;
use std::iter::repeat_n;
use std::marker::PhantomData;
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
trait Values: Send + Sync {
    type Element: Counted;
    type Value: Value;
    type Result: Value;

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
pub trait Keyed: Nullable + Send + Sync {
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

impl<E: Encoding + Send + Sync, V: Source> Values for Texts<E, V> {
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
pub fn of_texts<E: Encoding + Send + Sync, V: Source>(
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

impl<V: Values> Aggregate for Mode<V> {
    fn state_size(&self) -> usize {
        size_of::<Tallies<V::Element>>()
    }

    fn grows(&self) -> bool {
        true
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
}
