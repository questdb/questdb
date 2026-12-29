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

//! The aggregates whose result has the values of a group in the order of their rows:
//! `array_agg`, `twap` and `string_agg`.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::{argument, each_pair, Column};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::lists::{List, Listed, Lists, Placed, Sorter};
use crate::kernel::agg::sets::each_element;
use crate::kernel::agg::types::{Source, LONG_NULL};
use crate::kernel::agg::{fail_cell, Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{self, double, to_int, Array};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{copy_bytes, units_of, Encoding, View};
use std::marker::PhantomData;

/// A DOUBLE and the token of its row.
#[derive(Copy, Clone)]
pub struct Number {
    token: i64,
    pub value: f64,
}

impl Number {
    /// The values of the first argument with the tokens of the second one.
    pub fn columns<'a>(args: &'a [Vector], sel: Sel) -> KernelResult<impl Fn(usize) -> Self + 'a> {
        let values = Column::<f64>::of(argument(args, 0)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        Ok(
            #[inline(always)]
            move |row| Self { token: tokens.at(row), value: values.at(row) },
        )
    }
}

impl Placed for Number {
    #[inline(always)]
    fn token(&self) -> i64 {
        self.token
    }
}

/// `array_agg` of a DOUBLE: the values of a group, NULL ones too.
pub struct ArrayAgg {
    /// The type of the result, an array of one dimension.
    ty: SqlType,
    max: usize,
}

impl ArrayAgg {
    /// For results of the type `ty` of at most `max` elements.
    pub fn new(ty: SqlType, max: usize) -> Self {
        Self { ty, max }
    }
}

impl Listed for ArrayAgg {
    type Entry = Number;
    const CAN_FAIL: bool = true;

    #[inline(always)]
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (Number, bool) + 'a> {
        let numbers = Number::columns(args, sel)?;
        Ok(
            #[inline(always)]
            move |row| (numbers(row), true),
        )
    }

    #[inline(always)]
    fn check(&self, len: usize) -> KernelResult<()> {
        if len > self.max {
            return Err(KernelError::query(format!(
                "array_agg: array size exceeds configured maximum [maxArrayElementCount={}]",
                self.max
            )));
        }
        Ok(())
    }

    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<Number>>,
        out: &mut OwnedVector,
        heap: &Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut sorter = Sorter::new(heap);
        let (views, arena) = out.views(lists.len())?;
        for (mut list, view) in lists.zip(views) {
            let numbers = list.values_mut();
            sorter.sort(numbers)?;
            *view = match numbers.len() {
                0 => View::NULL,
                len => array::write(arena, self.ty, &[to_int(len)], |out| {
                    for (out, number) in out.iter_mut().zip(numbers) {
                        *out = number.value;
                    }
                    Ok(())
                })?,
            };
        }
        Ok(())
    }
}

/// `array_agg` of a DOUBLE array: the elements of the arrays of a group.
pub struct ArrayAggArrays<V> {
    /// The type of the arrays.
    ty: SqlType,
    lists: Lists<ArrayAgg>,
    source: PhantomData<V>,
}

impl<V: Source> ArrayAggArrays<V> {
    /// Over arrays of type `ty`, the rest as for [`ArrayAgg::new`].
    pub fn new(ty: SqlType, result: SqlType, max: usize) -> Self {
        let lists = Lists(ArrayAgg::new(result, max));
        Self { ty, lists, source: PhantomData }
    }

    /// Adds the elements of an array to `list`.
    fn add(
        &self,
        list: &mut List<Number>,
        value: V,
        token: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if value.is_null() {
            return Ok(());
        }
        // SAFETY: the arrays of the batch are readable for the call.
        let Some(array) = (unsafe { Array::read(value.view()?, self.ty) })? else {
            return Ok(());
        };
        if array.is_empty() {
            return Ok(());
        }
        self.lists.0.check(list.len() + array.len())?;
        array.for_each_run(|run| match run.stride {
            1 => {
                let elements = run.elements.iter();
                let numbers = elements.map(|element| Number { token, value: double(element) });
                list.extend(numbers, heap)
            }
            _ => {
                let mut result = Ok(());
                run.for_each(|value| {
                    if result.is_ok() {
                        result = list.push(Number { token, value }, heap);
                    }
                });
                result
            }
        })
    }
}

impl<V: Source> Aggregate for ArrayAggArrays<V> {
    fn state_size(&self) -> usize {
        self.lists.state_size()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        true
    }

    fn init(&self, states: States) {
        self.lists.init(states);
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let arrays = Column::<V>::of(argument(args, 0)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        each_element(
            states,
            sel,
            heap,
            |row| Ok(Some((arrays.at(row), tokens.at(row)))),
            |state, _| state.read::<List<Number>>().prefetch_end(),
            |state, &(value, token), heap| {
                let mut list = state.read();
                self.add(&mut list, value, token, heap)?;
                state.write(list);
                Ok(())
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
        let arrays = Column::<V>::of(argument(args, 0)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        let mut list = state.read();
        sel.try_for_each(|row| self.add(&mut list, arrays.at(row), tokens.at(row), heap))?;
        state.write(list);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        self.lists.merge(into, from, heap)
    }
}

impl<V: Source> Finish for ArrayAggArrays<V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        self.lists.finish(states, out, heap, errors)
    }
}

/// A price at a time.
#[derive(Copy, Clone)]
pub struct Quote {
    token: i64,
    time: i64,
    price: f64,
}

impl Placed for Quote {
    #[inline(always)]
    fn token(&self) -> i64 {
        self.token
    }
}

/// `twap` of a DOUBLE price over a TIMESTAMP: the area under the prices, each of which
/// holds until the next one, over the time they cover, or their mean when that is none.
#[derive(Copy, Clone, Default)]
pub struct Twap;

impl Listed for Twap {
    type Entry = Quote;

    /// A row without a price or a time is none.
    #[inline(always)]
    fn entries<'a>(
        args: &'a [Vector],
        sel: Sel,
    ) -> KernelResult<impl Fn(usize) -> (Quote, bool) + 'a> {
        let prices = Column::<f64>::of(argument(args, 0)?, sel)?;
        let times = Column::<i64>::of(argument(args, 1)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 2)?, sel)?;
        Ok(
            #[inline(always)]
            move |row| {
                let (price, time) = (prices.at(row), times.at(row));
                let quote = Quote { token: tokens.at(row), time, price };
                (quote, !price.is_nan() & (time != LONG_NULL))
            },
        )
    }

    fn finish(
        &self,
        lists: impl ExactSizeIterator<Item = List<Quote>>,
        out: &mut OwnedVector,
        heap: &Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut sorter = Sorter::new(heap);
        let out = out.dense::<f64>(lists.len())?;
        for (mut list, out) in lists.zip(out) {
            sorter.sort(list.values_mut())?;
            *out = match list.values() {
                [] => f64::NAN,
                [quote] => quote.price,
                quotes => twap(quotes),
            };
        }
        Ok(())
    }
}

fn twap(quotes: &[Quote]) -> f64 {
    let (mut area, mut prices, mut covered) = (0.0, 0.0, 0i64);
    for (index, quote) in quotes.iter().enumerate() {
        prices += quote.price;
        if let Some(next) = quotes.get(index + 1) {
            let time = next.time.wrapping_sub(quote.time);
            area += quote.price * time as f64;
            covered = covered.wrapping_add(time);
        }
    }
    match covered > 0 {
        true => area / covered as f64,
        false => prices / quotes.len() as f64,
    }
}

/// The texts of a group with a delimiter behind each, in the order they came in. When that
/// is the order of their rows, the result is there already.
#[derive(Copy, Clone)]
#[repr(C)]
struct Joined {
    bytes: List<u8>,
    marks: List<Mark>,
    /// The token of the last text, or [`Joined::UNORDERED`].
    last: i64,
    /// Whether all texts are ASCII for certain.
    is_ascii: bool,
    /// Whether the texts take more bytes than the results of all groups may, so that the group
    /// has no result, whatever others have. It keeps none of them then.
    is_beyond_limit: bool,
}

/// A text among others.
#[derive(Copy, Clone)]
#[repr(C, packed)]
struct Mark {
    token: i64,
    /// Its bytes, without the delimiter.
    size: u32,
}

impl Joined {
    /// The last token of a group whose texts are not in the order of their rows: no row
    /// has it.
    const UNORDERED: i64 = i64::MAX;
    const EMPTY: Self = Self {
        bytes: List::EMPTY,
        marks: List::EMPTY,
        last: i64::MIN,
        is_ascii: true,
        is_beyond_limit: false,
    };
    const BEYOND_LIMIT: Self = Self { is_beyond_limit: true, ..Self::EMPTY };

    #[inline(always)]
    fn push(
        &mut self,
        token: i64,
        text: &[u8],
        delimiter: &[u8],
        heap: &mut Heap,
    ) -> KernelResult<()> {
        self.bytes.push_bytes([text, delimiter], heap)?;
        self.marks
            .push(Mark { token, size: text.len() as u32 }, heap)?;
        self.last = if token < self.last {
            Self::UNORDERED
        } else {
            token
        };
        Ok(())
    }

    /// The bytes of the result, for delimiters of `delimiter` bytes.
    fn size(&self, delimiter: usize) -> usize {
        self.bytes.len().saturating_sub(delimiter)
    }

    /// The texts of both.
    fn merge(self, other: Self, heap: &mut Heap) -> KernelResult<Self> {
        if heap.reown_on_merge {
            if other.marks.is_empty() {
                return Ok(self);
            }
            let mut into = self;
            let was_empty = into.marks.is_empty();
            let next = other.marks.values().first().map(|mark| mark.token);
            into.bytes.append(other.bytes, heap)?;
            into.marks.append(other.marks, heap)?;
            into.last = if was_empty {
                other.last
            } else if next < Some(into.last) {
                Self::UNORDERED
            } else {
                other.last
            };
            into.is_ascii &= other.is_ascii;
            return Ok(into);
        }
        let (mut first, second) = match other.last < self.last {
            true => (other, self),
            false => (self, other),
        };
        if first.marks.is_empty() {
            return Ok(second);
        }
        let next = second.marks.values().first().map(|mark| mark.token);
        first.bytes.append(second.bytes, heap)?;
        first.marks.append(second.marks, heap)?;
        first.last = if next < Some(first.last) {
            Self::UNORDERED
        } else {
            second.last
        };
        first.is_ascii &= second.is_ascii;
        Ok(first)
    }

    /// The places of the texts with their delimiters of `delimiter` bytes.
    fn places(&self, delimiter: usize) -> impl Iterator<Item = Place> + '_ {
        let mut to = 0;
        self.marks.values().iter().map(move |mark| {
            let from = to;
            to += mark.size as usize + delimiter;
            Place { token: mark.token, from, to }
        })
    }

    #[inline(always)]
    fn prefetch_end(&self) {
        self.bytes.prefetch_end();
        self.marks.prefetch_end();
    }
}

/// Where a text of a group lies with the delimiter behind it, and the token of its row.
#[derive(Copy, Clone)]
struct Place {
    token: i64,
    from: usize,
    to: usize,
}

impl Placed for Place {
    fn token(&self) -> i64 {
        self.token
    }
}

/// Why texts of more than `max_bytes` bytes are none of the results of a `string_agg`.
#[cold]
pub(in crate::kernel) fn beyond_limit(max_bytes: i64) -> String {
    format!("string_agg() result exceeds max size of {max_bytes} bytes")
}

/// `string_agg`: the texts of a group with the delimiter between them, but for NULL ones,
/// over the texts of `V` in the encoding `E`.
pub struct StringAgg<E, V> {
    delimiter: [u8; 2],
    /// The bytes that the results of all groups together take at most, see
    /// [`Heap::limits_groups`].
    max_bytes: i64,
    /// Where the query has the call.
    position: i32,
    types: PhantomData<(E, V)>,
}

impl<E: Encoding, V: Source> StringAgg<E, V> {
    /// With the UTF-16 unit `delimiter`, of which UTF-8 texts take the low byte.
    pub fn new(delimiter: u16, max_bytes: i64, position: i32) -> Self {
        Self {
            delimiter: delimiter.to_le_bytes(),
            max_bytes,
            position,
            types: PhantomData,
        }
    }

    fn delimiter(&self) -> &[u8] {
        self.delimiter
            .get(..size_of::<E::Unit>())
            .unwrap_or(&self.delimiter)
    }

    /// The bytes that a call may bring to the groups of `heap`.
    fn room(&self, heap: &Heap) -> i64 {
        if heap.limits_groups || self.max_bytes == i64::MAX {
            i64::MAX
        } else {
            self.max_bytes.saturating_sub(heap.text_bytes)
        }
    }

    /// Adds a text, and returns the bytes by which the result grows, `added` those that the
    /// call brought before. Fails when they pass the `room` of the call: the rows of a batch may
    /// have far longer texts than the results of the query.
    #[inline(always)]
    fn add(
        &self,
        texts: &mut Joined,
        text: V,
        token: i64,
        (added, room): (i64, i64),
        heap: &mut Heap,
    ) -> KernelResult<i64> {
        if texts.is_beyond_limit {
            return Ok(added);
        }
        // SAFETY: the texts of the batch are readable for the call.
        let (bytes, is_ascii) = unsafe { text.text::<E>() }?;
        let delimiter = self.delimiter();
        let size = texts.size(delimiter.len());
        let growth = bytes.len().saturating_add(if texts.marks.is_empty() {
            0
        } else {
            delimiter.len()
        });
        let new_size = size.saturating_add(growth);
        let new_added = added.saturating_add(i64::try_from(growth).unwrap_or(i64::MAX));
        if new_added > room {
            return Err(KernelError::query(beyond_limit(self.max_bytes)));
        }
        if self.max_bytes != i64::MAX
            && i64::try_from(new_size).map_or(true, |n| n > self.max_bytes)
        {
            *texts = Joined::BEYOND_LIMIT;
            return Ok(new_added);
        }
        texts.push(token, bytes, delimiter, heap)?;
        texts.is_ascii &= is_ascii;
        Ok(new_added)
    }
}

impl<E: Encoding + Send + Sync, V: Source> Aggregate for StringAgg<E, V> {
    fn state_size(&self) -> usize {
        size_of::<Joined>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        // StreamDriver sets `heap.limits_groups = true`, so `StringAgg::add` records
        // `Joined::BEYOND_LIMIT` in the group state instead of failing updates with a query error.
        false
    }

    fn init(&self, states: States) {
        states.iter().for_each(|state| state.write(Joined::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let texts = Column::<V>::of(argument(args, 0)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        let (mut added, room) = (0, self.room(heap));
        each_element(
            states,
            sel,
            heap,
            #[inline(always)]
            |row| {
                let text = texts.at(row);
                Ok((!text.is_null()).then(|| (text, tokens.at(row))))
            },
            #[inline(always)]
            |state, _| state.read::<Joined>().prefetch_end(),
            #[inline(always)]
            |state, &(text, token), heap| {
                let mut texts = state.read();
                added = self.add(&mut texts, text, token, (added, room), heap)?;
                state.write(texts);
                Ok(())
            },
        )?;
        heap.text_bytes = heap.text_bytes.saturating_add(added);
        Ok(())
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<V>::of(argument(args, 0)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 1)?, sel)?;
        let mut texts = state.read();
        let (mut added, room) = (0, self.room(heap));
        sel.try_for_each(
            #[inline(always)]
            |row| {
                let text = values.at(row);
                if !text.is_null() {
                    added = self.add(&mut texts, text, tokens.at(row), (added, room), heap)?;
                }
                Ok(())
            },
        )?;
        state.write(texts);
        heap.text_bytes = heap.text_bytes.saturating_add(added);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        // the heaps have counted the texts of both, so what the merge brings are the delimiters
        // between them
        let delimiter = self.delimiter().len();
        let mut added = 0i64;
        each_pair(into, from, |into, from| {
            let (texts, other): (Joined, Joined) = (into.read(), from.read());
            let mut merged = Joined::BEYOND_LIMIT;
            if !texts.is_beyond_limit && !other.is_beyond_limit {
                let both = !texts.marks.is_empty() && !other.marks.is_empty();
                let delta = if both { delimiter } else { 0 };
                let merged_size = texts
                    .size(delimiter)
                    .saturating_add(other.size(delimiter))
                    .saturating_add(delta);
                added = added.saturating_add(delta as i64);
                if self.max_bytes == i64::MAX
                    || i64::try_from(merged_size).is_ok_and(|n| n <= self.max_bytes)
                {
                    merged = texts.merge(other, heap)?;
                }
            }
            into.write(merged);
            Ok(())
        })?;
        heap.text_bytes = heap.text_bytes.saturating_add(added);
        Ok(())
    }

    fn check_texts(&self, bytes: i64) -> KernelResult<()> {
        if self.max_bytes != i64::MAX && bytes > self.max_bytes {
            return Err(KernelError::query(beyond_limit(self.max_bytes)));
        }
        Ok(())
    }
}

impl<E: Encoding + Send + Sync, V: Source> Finish for StringAgg<E, V> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let delimiter = self.delimiter();
        let mut sorter = Sorter::new(heap);
        let mut sorted = AcVec::new_in(heap.allocator().clone());
        let (views, arena) = out.views(states.len())?;
        for (row, (state, view)) in states.iter().zip(views).enumerate() {
            let texts: Joined = state.read();
            if texts.is_beyond_limit {
                fail_cell(errors, row, self.position, &beyond_limit(self.max_bytes))?;
                *view = View::NULL;
                continue;
            }
            let is_ascii = texts.is_ascii && E::is_ascii(units_of::<E>(delimiter));
            let size = texts.size(delimiter.len());
            *view = if texts.marks.is_empty() {
                View::NULL
            } else if texts.last != Joined::UNORDERED {
                // the memory of the heap, which outlives the results
                let bytes = texts.bytes.values().get(..size).unwrap_or_default();
                View::of_encoded::<E>(bytes, is_ascii)?
            } else {
                sorted.clear();
                sorted.extend(texts.places(delimiter.len()))?;
                sorter.sort(&mut sorted)?;
                let mut room = arena.reserve(size, 1)?;
                for &Place { from, to, .. } in sorted.iter() {
                    // the last delimiter finds no room
                    let to = to.min(from + room.len());
                    let bytes = texts.bytes.values().get(from..to).unwrap_or_default();
                    if let Some(to) = room.split_off_mut(..bytes.len()) {
                        copy_bytes(bytes, to);
                    }
                }
                View::of_encoded::<E>(arena.commit(size)?, is_ascii)?
            };
        }
        Ok(())
    }
}
