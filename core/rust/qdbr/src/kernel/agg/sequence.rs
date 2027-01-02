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
use crate::kernel::agg::sets::{each_element, Block};
use crate::kernel::agg::types::{Source, LONG_NULL};
use crate::kernel::agg::{fail_cell, Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::array::{self, double, to_int, Array};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{copy_bytes, units_of, Encoding, View};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::SimdFloat;
use std::simd::{Simd, StdFloat};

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
#[repr(C)]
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

/// A contiguous token interval `[first_token ..= end_token]` of valid quotes folded into its
/// exact TWAP partial sums and endpoint quotes.
///
/// Any two rows within a strictly consecutive `+1` batch (or consecutive adjacent batches) can
/// never have a row from another worker strictly between them, so folding them in place collapses
/// a 65K-row morsel from ~1.5 MB of [`Quote`] entries into a single 80-byte segment.
#[derive(Copy, Clone)]
#[repr(C)]
struct TwapSegment {
    first_token: i64,
    end_token: i64,
    first_time: i64,
    last_time: i64,
    first_price: f64,
    last_price: f64,
    area: f64,
    prices: f64,
    covered: i64,
    count: u64,
}

impl Placed for TwapSegment {
    #[inline(always)]
    fn token(&self) -> i64 {
        self.first_token
    }
}

impl TwapSegment {
    #[inline(always)]
    fn of_quote(quote: Quote) -> Self {
        Self::new(quote.token, quote.token, quote.time, quote.price)
    }

    #[inline(always)]
    fn new(first_token: i64, end_token: i64, time: i64, price: f64) -> Self {
        Self {
            first_token,
            end_token,
            first_time: time,
            last_time: time,
            first_price: price,
            last_price: price,
            area: 0.0,
            prices: price,
            covered: 0,
            count: 1,
        }
    }

    #[inline(always)]
    fn push_valid(&mut self, time: i64, price: f64, end_token: i64) {
        let dt = time.wrapping_sub(self.last_time);
        self.area += self.last_price * dt as f64;
        self.covered = self.covered.wrapping_add(dt);
        self.prices += price;
        self.last_time = time;
        self.last_price = price;
        self.count += 1;
        self.end_token = end_token;
    }

    #[inline(always)]
    fn append_segment(&mut self, other: &Self) {
        let dt = other.first_time.wrapping_sub(self.last_time);
        self.area += self.last_price * dt as f64 + other.area;
        self.covered = self.covered.wrapping_add(dt).wrapping_add(other.covered);
        self.prices += other.prices;
        self.last_time = other.last_time;
        self.last_price = other.last_price;
        self.count += other.count;
        self.end_token = other.end_token;
    }

    #[inline(always)]
    fn finish(self) -> f64 {
        if self.count == 1 {
            self.first_price
        } else if self.covered > 0 {
            self.area / self.covered as f64
        } else {
            self.prices / self.count as f64
        }
    }
}

/// Bit 63 of [`TwapState::len`] marks `Block<TwapSegment>` mode; when 0, the block holds compact
/// 24-byte [`Quote`] entries for small or non-contiguous groups.
const TWAP_SEGMENTS_BIT: usize = 1 << 63;
/// Per-group quote count at which an active keyed group in a contiguous batch promotes from
/// `Quote` entries to folded [`TwapSegment`]s.
const TWAP_PROMOTE_QUOTES: usize = 8;

/// 16-byte state of `twap`, matching `List<Quote>` size so high-cardinality GROUP BY pays zero
/// extra state overhead.
#[derive(Copy, Clone)]
#[repr(C)]
struct TwapState {
    len: usize,
    block: Block<u8>,
}

impl TwapState {
    const EMPTY: Self = Self { len: 0, block: Block::NONE };

    #[inline(always)]
    fn is_segments(self) -> bool {
        self.len & TWAP_SEGMENTS_BIT != 0
    }

    #[inline(always)]
    fn count(self) -> usize {
        self.len & !TWAP_SEGMENTS_BIT
    }

    #[inline(always)]
    fn quote_block(self) -> Block<Quote> {
        Block::of_word(self.block.word())
    }

    #[inline(always)]
    fn segment_block(self) -> Block<TwapSegment> {
        Block::of_word(self.block.word())
    }

    #[inline(always)]
    fn quotes(&self) -> &[Quote] {
        debug_assert!(!self.is_segments());
        let len = self.count();
        if len == 0 {
            &[]
        } else {
            // SAFETY: `self.quote_block()` holds `len` initialized `Quote` values.
            unsafe { std::slice::from_raw_parts(self.quote_block().values(), len) }
        }
    }

    #[inline(always)]
    fn quotes_mut(&mut self) -> &mut [Quote] {
        debug_assert!(!self.is_segments());
        let len = self.count();
        if len == 0 {
            &mut []
        } else {
            // SAFETY: `self.quote_block()` holds `len` initialized `Quote` values.
            unsafe { std::slice::from_raw_parts_mut(self.quote_block().values(), len) }
        }
    }

    #[inline(always)]
    fn segments(&self) -> &[TwapSegment] {
        debug_assert!(self.is_segments());
        let len = self.count();
        if len == 0 {
            &[]
        } else {
            // SAFETY: `self.segment_block()` holds `len` initialized `TwapSegment` values.
            unsafe { std::slice::from_raw_parts(self.segment_block().values(), len) }
        }
    }

    #[inline(always)]
    fn segments_mut(&mut self) -> &mut [TwapSegment] {
        debug_assert!(self.is_segments());
        let len = self.count();
        if len == 0 {
            &mut []
        } else {
            // SAFETY: `self.segment_block()` holds `len` initialized `TwapSegment` values.
            unsafe { std::slice::from_raw_parts_mut(self.segment_block().values(), len) }
        }
    }

    #[inline(always)]
    fn prefetch_end(self) {
        let len = self.count();
        if self.is_segments() {
            crate::kernel::prefetch::prefetch_read(self.segment_block().values().wrapping_add(len));
        } else {
            crate::kernel::prefetch::prefetch_read(self.quote_block().values().wrapping_add(len));
        }
    }

    #[inline(always)]
    fn push_quote(&mut self, quote: Quote, heap: &mut Heap) -> KernelResult<()> {
        if self.is_segments() {
            return self.push_segment(TwapSegment::of_quote(quote), heap);
        }
        let len = self.count();
        let block = self.quote_block().with_room(len + 1, heap)?;
        // SAFETY: `block` has room for `len + 1` quotes.
        unsafe { block.values().add(len).write(quote) };
        self.block = Block::of_word(block.word());
        self.len = len + 1;
        Ok(())
    }

    #[inline(always)]
    fn push_segment(&mut self, seg: TwapSegment, heap: &mut Heap) -> KernelResult<()> {
        debug_assert!(self.is_segments());
        let len = self.count();
        let block = self.segment_block().with_room(len + 1, heap)?;
        // SAFETY: `block` has room for `len + 1` segments.
        unsafe { block.values().add(len).write(seg) };
        self.block = Block::of_word(block.word());
        self.len = TWAP_SEGMENTS_BIT | (len + 1);
        Ok(())
    }

    /// Promotes a `Quote`-mode state to `TwapSegment` mode, preserving every existing quote.
    #[cold]
    fn promote_to_segments(&mut self, heap: &mut Heap) -> KernelResult<()> {
        if self.is_segments() {
            return Ok(());
        }
        let len = self.count();
        if len == 0 {
            self.len = TWAP_SEGMENTS_BIT;
            self.block = Block::NONE;
            return Ok(());
        }
        let old_block = self.quote_block();
        let new_block = Block::<TwapSegment>::NONE.with_room(len, heap)?;
        // SAFETY: `old_block` holds `len` quotes and `new_block` has room for `len` segments.
        unsafe {
            let src = std::slice::from_raw_parts(old_block.values(), len);
            for (i, &q) in src.iter().enumerate() {
                new_block.values().add(i).write(TwapSegment::of_quote(q));
            }
        }
        old_block.free(heap);
        self.block = Block::of_word(new_block.word());
        self.len = TWAP_SEGMENTS_BIT | len;
        Ok(())
    }

    /// Appends or fuses a contiguous-batch segment `[batch_first ..= batch_last]`.
    #[inline(always)]
    fn fold_contiguous_segment(
        &mut self,
        seg: TwapSegment,
        batch_first: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if !self.is_segments() {
            self.promote_to_segments(heap)?;
        }
        if let Some(last) = self.segments_mut().last_mut() {
            if last.end_token.checked_add(1) == Some(batch_first) {
                last.append_segment(&seg);
                return Ok(());
            }
        }
        self.push_segment(seg, heap)
    }

    /// Extends the last segment's contiguous end token across an all-NULL batch when adjacent.
    #[inline(always)]
    fn advance_empty_contiguous(&mut self, batch_first: i64, batch_last: i64) {
        if self.is_segments() {
            if let Some(last) = self.segments_mut().last_mut() {
                if last.end_token.checked_add(1) == Some(batch_first) {
                    last.end_token = batch_last;
                }
            }
        }
    }

    fn append_quotes(&mut self, other: Self, heap: &mut Heap) -> KernelResult<()> {
        debug_assert!(!self.is_segments() && !other.is_segments());
        let other_len = other.count();
        if other_len == 0 {
            return Ok(());
        }
        let len = self.count();
        let block = self.quote_block().with_room(len + other_len, heap)?;
        // SAFETY: `block` has room for `len + other_len` quotes, disjoint from `other`.
        unsafe {
            std::ptr::copy_nonoverlapping(
                other.quote_block().values(),
                block.values().add(len),
                other_len,
            );
        }
        self.block = Block::of_word(block.word());
        self.len = len + other_len;
        other.quote_block().free(heap);
        Ok(())
    }

    fn append_segments(&mut self, other: Self, heap: &mut Heap) -> KernelResult<()> {
        debug_assert!(self.is_segments() && other.is_segments());
        let other_len = other.count();
        if other_len == 0 {
            return Ok(());
        }
        let len = self.count();
        let block = self.segment_block().with_room(len + other_len, heap)?;
        // SAFETY: `block` has room for `len + other_len` segments, disjoint from `other`.
        unsafe {
            std::ptr::copy_nonoverlapping(
                other.segment_block().values(),
                block.values().add(len),
                other_len,
            );
        }
        self.block = Block::of_word(block.word());
        self.len = TWAP_SEGMENTS_BIT | (len + other_len);
        other.segment_block().free(heap);
        Ok(())
    }

    fn append_quotes_as_segments(&mut self, other: Self, heap: &mut Heap) -> KernelResult<()> {
        debug_assert!(self.is_segments() && !other.is_segments());
        let other_len = other.count();
        if other_len == 0 {
            return Ok(());
        }
        let len = self.count();
        let block = self.segment_block().with_room(len + other_len, heap)?;
        // SAFETY: `block` has room for `len + other_len` segments and `other` holds `other_len` quotes.
        unsafe {
            let src = std::slice::from_raw_parts(other.quote_block().values(), other_len);
            for (i, &q) in src.iter().enumerate() {
                block.values().add(len + i).write(TwapSegment::of_quote(q));
            }
        }
        self.block = Block::of_word(block.word());
        self.len = TWAP_SEGMENTS_BIT | (len + other_len);
        other.quote_block().free(heap);
        Ok(())
    }

    fn merge(self, other: Self, heap: &mut Heap) -> KernelResult<Self> {
        if other.count() == 0 {
            return Ok(self);
        }
        if heap.reown_on_merge {
            let mut into = self;
            match (into.is_segments(), other.is_segments()) {
                (false, false) => into.append_quotes(other, heap)?,
                (true, true) => into.append_segments(other, heap)?,
                (false, true) => {
                    into.promote_to_segments(heap)?;
                    into.append_segments(other, heap)?;
                }
                (true, false) => into.append_quotes_as_segments(other, heap)?,
            }
            return Ok(into);
        }
        if self.count() == 0 {
            return Ok(other);
        }
        match (self.is_segments(), other.is_segments()) {
            (false, false) => {
                let (mut more, less) = if self.count() < other.count() {
                    (other, self)
                } else {
                    (self, other)
                };
                more.append_quotes(less, heap)?;
                Ok(more)
            }
            (true, true) => {
                let (mut more, less) = if self.count() < other.count() {
                    (other, self)
                } else {
                    (self, other)
                };
                more.append_segments(less, heap)?;
                Ok(more)
            }
            (true, false) => {
                let mut into = self;
                into.append_quotes_as_segments(other, heap)?;
                Ok(into)
            }
            (false, true) => {
                let mut into = other;
                into.append_quotes_as_segments(self, heap)?;
                Ok(into)
            }
        }
    }
}

struct ContiguousTokensTask<'a> {
    slice: &'a [i64],
    first: i64,
}

impl SimdTask for ContiguousTokensTask<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> bool {
        const STEP: Simd<i64, 8> = Simd::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
        let (chunks, tail) = self.slice.as_chunks::<8>();
        let mut expected = Simd::splat(self.first) + STEP;
        let eight = Simd::splat(8);
        for chunk in chunks {
            if Simd::from_array(*chunk).simd_ne(expected).any() {
                return false;
            }
            expected += eight;
        }
        if !tail.is_empty() {
            let tail_base = self.first + (chunks.len() * 8) as i64;
            for (i, &tok) in tail.iter().enumerate() {
                if tok != tail_base + i as i64 {
                    return false;
                }
            }
        }
        true
    }
}

/// Returns `Some((first, last))` when `sel` is dense (`Sel::All(n)` with `n >= 2`) and `tokens`
/// holds strictly consecutive `+1` integer tokens `first, first + 1, ..., last` without overflow.
#[inline]
fn contiguous_tokens(tier: Tier, tokens: &Column<i64>, sel: Sel) -> Option<(i64, i64)> {
    let (Sel::All(len), Some(slice)) = (sel, tokens.dense()) else {
        return None;
    };
    let slice = slice.get(..len)?;
    if len < 2 {
        return None;
    }
    let first = slice[0];
    let last = first.checked_add((len - 1) as i64)?;
    if slice[len - 1] != last {
        return None;
    }
    dispatch(tier, ContiguousTokensTask { slice, first }).then_some((first, last))
}

struct FoldTwapRunTask<'a> {
    ps: &'a [f64],
    ts: &'a [i64],
    first_token: i64,
    end_token: i64,
}

impl SimdTask for FoldTwapRunTask<'_> {
    type Output = Option<TwapSegment>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> Option<TwapSegment> {
        let Self { ps, ts, first_token, end_token } = self;
        let n = ps.len();
        debug_assert!(n >= 16 && n == ts.len());
        let p_ptr = ps.as_ptr();
        let t_ptr = ts.as_ptr();
        let null_ts = Simd::<i64, 8>::splat(LONG_NULL);
        let mut area_v = Simd::<f64, 8>::splat(0.0);
        let mut price_v = Simd::<f64, 8>::splat(0.0);
        let mut i = 0usize;
        while i + 8 < n {
            // SAFETY: `i + 8 < n` implies `i + 9 <= n == ps.len() == ts.len()`.
            let p = unsafe { p_ptr.add(i).cast::<Simd<f64, 8>>().read_unaligned() };
            let t0 = unsafe { t_ptr.add(i).cast::<Simd<i64, 8>>().read_unaligned() };
            let t1 = unsafe { t_ptr.add(i + 1).cast::<Simd<i64, 8>>().read_unaligned() };
            if (p.simd_ne(p) | t0.simd_eq(null_ts) | t1.simd_eq(null_ts)).any() {
                return None;
            }
            let dt_f = simd.i64_to_f64(t1 - t0);
            area_v = if S::HAS_FMA {
                p.mul_add(dt_f, area_v)
            } else {
                area_v + p * dt_f
            };
            price_v += p;
            i += 8;
        }
        let mut area = area_v.reduce_sum();
        let mut prices = price_v.reduce_sum();
        while i < n {
            let p = ps[i];
            let t = ts[i];
            if p.is_nan() || t == LONG_NULL {
                return None;
            }
            prices += p;
            if i + 1 < n {
                let t_next = ts[i + 1];
                if t_next == LONG_NULL {
                    return None;
                }
                area += p * t_next.wrapping_sub(t) as f64;
            }
            i += 1;
        }
        if !area.is_finite() || !prices.is_finite() {
            return None;
        }
        Some(TwapSegment {
            first_token,
            end_token,
            first_time: ts[0],
            last_time: ts[n - 1],
            first_price: ps[0],
            last_price: ps[n - 1],
            area,
            prices,
            covered: ts[n - 1].wrapping_sub(ts[0]),
            count: n as u64,
        })
    }
}

/// Folds a contiguous range `from..to` (with consecutive tokens `base_token + from..to`) into a
/// single [`TwapSegment`] in registers, returning `None` if all rows in the range are NULL.
#[inline(always)]
fn fold_run_segment(
    tier: Tier,
    prices: &Column<f64>,
    times: &Column<i64>,
    base_token: i64,
    from: usize,
    to: usize,
) -> Option<TwapSegment> {
    let end_token = base_token + (to - 1) as i64;
    if let (Some(p_slice), Some(t_slice)) = (prices.dense(), times.dense()) {
        if let (Some(ps), Some(ts)) = (p_slice.get(from..to), t_slice.get(from..to)) {
            if ps.len() >= 16 {
                if let Some(seg) = dispatch(
                    tier,
                    FoldTwapRunTask {
                        ps,
                        ts,
                        first_token: base_token + from as i64,
                        end_token,
                    },
                ) {
                    return Some(seg);
                }
            }
            let mut idx = 0usize;
            while idx < ps.len() {
                let price = ps[idx];
                let time = ts[idx];
                if !price.is_nan() && time != LONG_NULL {
                    let mut seg =
                        TwapSegment::new(base_token + (from + idx) as i64, end_token, time, price);
                    idx += 1;
                    while idx < ps.len() {
                        let p = ps[idx];
                        let t = ts[idx];
                        if !p.is_nan() && t != LONG_NULL {
                            let dt = t.wrapping_sub(seg.last_time);
                            seg.area += seg.last_price * dt as f64;
                            seg.covered = seg.covered.wrapping_add(dt);
                            seg.prices += p;
                            seg.last_time = t;
                            seg.last_price = p;
                            seg.count += 1;
                        }
                        idx += 1;
                    }
                    return Some(seg);
                }
                idx += 1;
            }
            return None;
        }
    }
    let mut seg: Option<TwapSegment> = None;
    for row in from..to {
        let price = prices.at(row);
        let time = times.at(row);
        if !price.is_nan() && time != LONG_NULL {
            match &mut seg {
                Some(s) => s.push_valid(time, price, end_token),
                None => {
                    seg = Some(TwapSegment::new(
                        base_token + row as i64,
                        end_token,
                        time,
                        price,
                    ))
                }
            }
        }
    }
    seg
}

/// `twap` of a DOUBLE price over a TIMESTAMP: the area under the prices, each of which
/// holds until the next one, over the time they cover, or their mean when that is none.
#[derive(Copy, Clone)]
pub struct Twap {
    tier: Tier,
}

impl Twap {
    pub fn new(tier: Tier) -> Self {
        Self { tier }
    }
}

impl Default for Twap {
    fn default() -> Self {
        Self { tier: Tier::detect() }
    }
}

impl Aggregate for Twap {
    fn state_size(&self) -> usize {
        size_of::<TwapState>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn init(&self, states: States) {
        states
            .iter()
            .for_each(|state| state.write(TwapState::EMPTY));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let prices = Column::<f64>::of(argument(args, 0)?, sel)?;
        let times = Column::<i64>::of(argument(args, 1)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 2)?, sel)?;
        if let Some((batch_first, batch_last)) = contiguous_tokens(self.tier, &tokens, sel) {
            states.check(sel.len())?;
            if states.has_runs() {
                let mut result = Ok(());
                states.for_each_run(|state, from, to| {
                    if result.is_err() {
                        return;
                    }
                    let run_first = batch_first + from as i64;
                    let run_last = batch_first + (to - 1) as i64;
                    let mut st: TwapState = state.read();
                    match fold_run_segment(self.tier, &prices, &times, batch_first, from, to) {
                        Some(seg) => {
                            result = st.fold_contiguous_segment(seg, run_first, heap);
                            state.write(st);
                        }
                        None => {
                            st.advance_empty_contiguous(run_first, run_last);
                            state.write(st);
                        }
                    }
                });
                return result;
            }
            return each_element(
                states,
                sel,
                heap,
                #[inline(always)]
                |row| {
                    let (price, time) = (prices.at(row), times.at(row));
                    Ok((!price.is_nan() && time != LONG_NULL).then(|| Quote {
                        token: batch_first + row as i64,
                        time,
                        price,
                    }))
                },
                #[inline(always)]
                |state, _| state.read::<TwapState>().prefetch_end(),
                #[inline(always)]
                |state, &quote, heap| {
                    let mut st: TwapState = state.read();
                    if st.is_segments() {
                        if let Some(last) = st.segments_mut().last_mut() {
                            if last.end_token == batch_last
                                || last.end_token.checked_add(1) == Some(batch_first)
                            {
                                last.push_valid(quote.time, quote.price, batch_last);
                                return Ok(());
                            }
                        }
                        st.push_segment(
                            TwapSegment::new(quote.token, batch_last, quote.time, quote.price),
                            heap,
                        )?;
                        state.write(st);
                        return Ok(());
                    }
                    if st.count() >= TWAP_PROMOTE_QUOTES {
                        st.promote_to_segments(heap)?;
                        st.push_segment(
                            TwapSegment::new(quote.token, batch_last, quote.time, quote.price),
                            heap,
                        )?;
                    } else {
                        st.push_quote(quote, heap)?;
                    }
                    state.write(st);
                    Ok(())
                },
            );
        }
        each_element(
            states,
            sel,
            heap,
            #[inline(always)]
            |row| {
                let (price, time) = (prices.at(row), times.at(row));
                Ok((!price.is_nan() && time != LONG_NULL).then(|| Quote {
                    token: tokens.at(row),
                    time,
                    price,
                }))
            },
            #[inline(always)]
            |state, _| state.read::<TwapState>().prefetch_end(),
            #[inline(always)]
            |state, &quote, heap| {
                let mut st: TwapState = state.read();
                st.push_quote(quote, heap)?;
                state.write(st);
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
        let prices = Column::<f64>::of(argument(args, 0)?, sel)?;
        let times = Column::<i64>::of(argument(args, 1)?, sel)?;
        let tokens = Column::<i64>::of(argument(args, 2)?, sel)?;
        let mut st: TwapState = state.read();
        if let Some((batch_first, batch_last)) = contiguous_tokens(self.tier, &tokens, sel) {
            match fold_run_segment(self.tier, &prices, &times, batch_first, 0, sel.len()) {
                Some(seg) => st.fold_contiguous_segment(seg, batch_first, heap)?,
                None => st.advance_empty_contiguous(batch_first, batch_last),
            }
            state.write(st);
            return Ok(());
        }
        sel.try_for_each(|row| {
            let (price, time) = (prices.at(row), times.at(row));
            if !price.is_nan() && time != LONG_NULL {
                st.push_quote(Quote { token: tokens.at(row), time, price }, heap)?;
            }
            Ok(())
        })?;
        state.write(st);
        Ok(())
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let merged = into.read::<TwapState>().merge(from.read(), heap)?;
            into.write(merged);
            Ok(())
        })
    }
}

impl Finish for Twap {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        _errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let mut quote_sorter = Sorter::<Quote>::new(heap);
        let mut seg_sorter = Sorter::<TwapSegment>::new(heap);
        let out = out.dense::<f64>(states.len())?;
        for (state, out) in states.iter().zip(out) {
            let mut st: TwapState = state.read();
            *out = if st.is_segments() {
                seg_sorter.sort(st.segments_mut())?;
                match st.segments() {
                    [] => f64::NAN,
                    [seg] => seg.finish(),
                    [first, rest @ ..] => {
                        let mut acc = *first;
                        for seg in rest {
                            acc.append_segment(seg);
                        }
                        acc.finish()
                    }
                }
            } else {
                quote_sorter.sort(st.quotes_mut())?;
                match st.quotes() {
                    [] => f64::NAN,
                    [quote] => quote.price,
                    quotes => twap(self.tier, quotes),
                }
            };
        }
        Ok(())
    }
}

struct TwapQuotesTask<'a> {
    quotes: &'a [Quote],
}

impl SimdTask for TwapQuotesTask<'_> {
    type Output = Option<f64>;

    #[inline(always)]
    fn run<S: IsaSimd>(self, simd: S) -> Option<f64> {
        let quotes = self.quotes;
        let n = quotes.len();
        let mut area_v = Simd::<f64, 8>::splat(0.0);
        let mut price_v = Simd::<f64, 8>::splat(0.0);
        let mut i = 0usize;
        while i + 8 < n {
            let p = Simd::from_array([
                quotes[i].price,
                quotes[i + 1].price,
                quotes[i + 2].price,
                quotes[i + 3].price,
                quotes[i + 4].price,
                quotes[i + 5].price,
                quotes[i + 6].price,
                quotes[i + 7].price,
            ]);
            let t0 = Simd::from_array([
                quotes[i].time,
                quotes[i + 1].time,
                quotes[i + 2].time,
                quotes[i + 3].time,
                quotes[i + 4].time,
                quotes[i + 5].time,
                quotes[i + 6].time,
                quotes[i + 7].time,
            ]);
            let t1 = Simd::from_array([
                quotes[i + 1].time,
                quotes[i + 2].time,
                quotes[i + 3].time,
                quotes[i + 4].time,
                quotes[i + 5].time,
                quotes[i + 6].time,
                quotes[i + 7].time,
                quotes[i + 8].time,
            ]);
            let dt_f = simd.i64_to_f64(t1 - t0);
            area_v = if S::HAS_FMA {
                p.mul_add(dt_f, area_v)
            } else {
                area_v + p * dt_f
            };
            price_v += p;
            i += 8;
        }
        let mut area = area_v.reduce_sum();
        let mut prices = price_v.reduce_sum();
        while i < n {
            prices += quotes[i].price;
            if i + 1 < n {
                let dt = quotes[i + 1].time.wrapping_sub(quotes[i].time);
                area += quotes[i].price * dt as f64;
            }
            i += 1;
        }
        if !area.is_finite() || !prices.is_finite() {
            return None;
        }
        let covered = quotes[n - 1].time.wrapping_sub(quotes[0].time);
        Some(match covered > 0 {
            true => area / covered as f64,
            false => prices / n as f64,
        })
    }
}

fn twap_scalar(quotes: &[Quote]) -> f64 {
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

fn twap(tier: Tier, quotes: &[Quote]) -> f64 {
    if quotes.len() >= 16 {
        if let Some(val) = dispatch(tier, TwapQuotesTask { quotes }) {
            return val;
        }
    }
    twap_scalar(quotes)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::agg::create::Function;
    use crate::kernel::expr::input::{layout, ColumnDesc};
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

    fn ref_twap(prices: &[f64], times: &[i64], keys: Option<&[i32]>) -> BTreeMap<i32, f64> {
        let mut by_key: BTreeMap<i32, Vec<(i64, f64)>> = BTreeMap::new();
        for i in 0..prices.len() {
            let k = keys.map_or(0, |ks| ks[i]);
            let entry = by_key.entry(k).or_default();
            if !prices[i].is_nan() && times[i] != LONG_NULL {
                entry.push((times[i], prices[i]));
            }
        }
        by_key
            .into_iter()
            .map(|(k, qs)| {
                let res = match qs.as_slice() {
                    [] => f64::NAN,
                    [(_, p)] => *p,
                    slice => {
                        let (mut area, mut sum_p, mut covered) = (0.0, 0.0, 0i64);
                        for (idx, &(t, p)) in slice.iter().enumerate() {
                            sum_p += p;
                            if let Some(&(nt, _)) = slice.get(idx + 1) {
                                let dt = nt.wrapping_sub(t);
                                area += p * dt as f64;
                                covered = covered.wrapping_add(dt);
                            }
                        }
                        if covered > 0 {
                            area / covered as f64
                        } else {
                            sum_p / slice.len() as f64
                        }
                    }
                };
                (k, res)
            })
            .collect()
    }

    fn run_twap_grouping(
        keys: Option<&[i32]>,
        prices: &[f64],
        times: &[i64],
        threads: usize,
        alloc: &crate::allocator::QdbAllocator,
    ) -> BTreeMap<i32, f64> {
        let rows = prices.len();
        let (p_col, t_col) = if keys.is_some() {
            (1u32, 2u32)
        } else {
            (0u32, 1u32)
        };
        let key_cols: Vec<(u32, SqlType)> = if keys.is_some() {
            vec![(0, SqlType::INT)]
        } else {
            vec![]
        };
        let calls = [AggregateCall {
            function: Function::Twap,
            args: &[(p_col, SqlType::DOUBLE), (t_col, SqlType::TIMESTAMP_MICRO)],
            result: SqlType::DOUBLE,
            params: &[],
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
                    let mut descs = Vec::with_capacity(3);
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
                                ty: SqlType::DOUBLE.code(),
                                data: prices.as_ptr() as u64,
                                data_size: (prices.len() * 8) as u64,
                                identity_start: first as i32,
                                identity_step: 1,
                                ..ColumnDesc::default()
                            });
                            descs.push(ColumnDesc {
                                layout: layout::FIXED,
                                ty: SqlType::TIMESTAMP_MICRO.code(),
                                data: times.as_ptr() as u64,
                                data_size: (times.len() * 8) as u64,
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
        loop {
            let tasks = grouping.next_round().unwrap();
            if tasks == 0 {
                break;
            }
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
                let rows_out = batch.rows();
                if rows_out > 0 {
                    let mut val_cr = ColumnReader::new(SqlType::DOUBLE, alloc).unwrap();
                    let val_col = usize::from(keys.is_some());
                    // SAFETY: `batch` owns readable data for the call.
                    unsafe {
                        val_cr.read(
                            &batch.columns()[val_col],
                            val_col as u32,
                            rows_out,
                            Tier::detect(),
                        )
                    }
                    .unwrap();
                    let vals = val_cr.vector().values::<f64>().unwrap();
                    if keys.is_some() {
                        let mut key_cr = ColumnReader::new(SqlType::INT, alloc).unwrap();
                        // SAFETY: `batch` owns readable data for the call.
                        unsafe { key_cr.read(&batch.columns()[0], 0, rows_out, Tier::detect()) }
                            .unwrap();
                        let ks = key_cr.vector().values::<i32>().unwrap();
                        for (&k, &val) in ks.iter().zip(vals) {
                            out_map.insert(k, val);
                        }
                    } else {
                        out_map.insert(0, vals[0]);
                    }
                }
                if p == Progress::NeedsInput {
                    break;
                }
            }
        }
        out_map
    }

    #[test]
    fn twap_segment_folding_parity_1t_4t_8t_and_reown() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let rows = 80_000usize;
            // Exact binary fractions so floating-point addition is exact across any split.
            let prices: Vec<f64> = (0..rows)
                .map(|r| {
                    if r % 19 == 0 {
                        f64::NAN
                    } else {
                        ((r % 64) as i64 - 32) as f64 * 0.25
                    }
                })
                .collect();
            let times: Vec<i64> = (0..rows)
                .map(|r| {
                    if r % 23 == 0 {
                        LONG_NULL
                    } else {
                        (r as i64) * 16
                    }
                })
                .collect();

            // 1. Ungrouped, 1-key (`k = 0`), 10-key (`k % 10`), and 5000-key (`k % 5000`).
            let exp_all = ref_twap(&prices, &times, None);
            for threads in [1, 4, 8] {
                let got = run_twap_grouping(None, &prices, &times, threads, &alloc);
                assert_eq!(
                    got[&0].to_bits(),
                    exp_all[&0].to_bits(),
                    "ungrouped {threads}T"
                );
            }

            let one_key = vec![0i32; rows];
            for threads in [1, 4, 8] {
                let got = run_twap_grouping(Some(&one_key), &prices, &times, threads, &alloc);
                assert_eq!(got[&0].to_bits(), exp_all[&0].to_bits(), "1-key {threads}T");
            }

            let ten_keys: Vec<i32> = (0..rows).map(|r| (r % 10) as i32).collect();
            let exp_ten = ref_twap(&prices, &times, Some(&ten_keys));
            for threads in [1, 4, 8] {
                let got = run_twap_grouping(Some(&ten_keys), &prices, &times, threads, &alloc);
                for k in 0..10i32 {
                    assert_eq!(
                        got[&k].to_bits(),
                        exp_ten[&k].to_bits(),
                        "10-key k={k} {threads}T"
                    );
                }
            }

            let many_keys: Vec<i32> = (0..rows).map(|r| (r % 5_000) as i32).collect();
            let exp_many = ref_twap(&prices, &times, Some(&many_keys));
            let got_many = run_twap_grouping(Some(&many_keys), &prices, &times, 4, &alloc);
            for k in 0..5_000i32 {
                assert_eq!(
                    got_many[&k].to_bits(),
                    exp_many[&k].to_bits(),
                    "5000-key k={k}"
                );
            }

            // 2. Special edge cases: all-NULL, single valid row, constant timestamps (covered == 0),
            //    backwards timestamps (covered < 0), and all-NULL middle batch.
            let mut spec_keys = Vec::new();
            let mut spec_prices = Vec::new();
            let mut spec_times = Vec::new();
            for r in 0..20_000usize {
                let g = (r % 4) as i32;
                spec_keys.push(g);
                match g {
                    0 => {
                        spec_prices.push(f64::NAN);
                        spec_times.push(r as i64 * 10);
                    }
                    1 => {
                        spec_prices.push(if r == 1 { 12.5 } else { f64::NAN });
                        spec_times.push(1_000);
                    }
                    2 => {
                        spec_prices.push(((r % 8) as f64) * 0.5);
                        spec_times.push(777); // constant timestamp -> covered == 0 -> mean
                    }
                    _ => {
                        spec_prices.push(((r % 8) as f64) * 0.5);
                        spec_times.push(100_000 - r as i64); // backwards -> covered < 0 -> mean
                    }
                }
            }
            let exp_spec = ref_twap(&spec_prices, &spec_times, Some(&spec_keys));
            let got_spec =
                run_twap_grouping(Some(&spec_keys), &spec_prices, &spec_times, 4, &alloc);
            assert!(got_spec[&0].is_nan());
            assert_eq!(got_spec[&1], 12.5);
            assert_eq!(got_spec[&2].to_bits(), exp_spec[&2].to_bits());
            assert_eq!(got_spec[&3].to_bits(), exp_spec[&3].to_bits());

            // 3. `reown_on_merge = true` across all 4 (Quotes/Segments) x (Quotes/Segments) pairs.
            for (dst_seg, src_seg) in [(false, false), (false, true), (true, false), (true, true)] {
                let mut h_dst = Heap::new(alloc.clone());
                let mut h_src = Heap::new(alloc.clone());
                let mut s_dst = TwapState::EMPTY;
                let mut s_src = TwapState::EMPTY;
                if dst_seg {
                    s_dst
                        .fold_contiguous_segment(TwapSegment::new(0, 1, 100, 2.0), 0, &mut h_dst)
                        .unwrap();
                } else {
                    s_dst
                        .push_quote(Quote { token: 0, time: 100, price: 2.0 }, &mut h_dst)
                        .unwrap();
                }
                if src_seg {
                    s_src
                        .fold_contiguous_segment(TwapSegment::new(2, 3, 200, 6.0), 2, &mut h_src)
                        .unwrap();
                } else {
                    s_src
                        .push_quote(Quote { token: 2, time: 200, price: 6.0 }, &mut h_src)
                        .unwrap();
                }
                h_dst.adopt_large(&mut h_src).unwrap();
                h_dst.reown_on_merge = true;
                let merged = s_dst.merge(s_src, &mut h_dst).unwrap();
                h_dst.reown_on_merge = false;
                // Drop source heap BEFORE reading merged state to prove zero dangling pointers!
                drop(h_src);
                let mut cell = merged;
                let addr = [(&mut cell as *mut TwapState) as u64];
                let mut out = OwnedVector::new(size_of::<f64>(), alloc.clone());
                let mut errs = CellErrors::new(alloc.clone());
                // SAFETY: `cell` holds a valid `TwapState`.
                Twap::default()
                    .finish(
                        unsafe { States::new(&addr, 0) },
                        &mut out,
                        &mut h_dst,
                        &mut errs,
                    )
                    .unwrap();
                assert_eq!(out.values::<f64>().unwrap()[0], 2.0);
            }

            // 4. `contiguous_tokens` boundary ending at `i64::MAX` with `len % 8 == 0` must not
            // overflow, and edge cases (pre-1970 timestamps, duplicate timestamps, 2-row, empty
            // dst -> non-empty src `reown_on_merge`, and `±Inf`) match the reference oracle.
            let max_toks: [i64; 8] = std::array::from_fn(|i| i64::MAX - 7 + i as i64);
            let mut tok_vec = Vector::new(size_of::<i64>());
            // SAFETY: `max_toks` stays live through `contiguous_tokens`.
            unsafe { tok_vec.borrow(max_toks.as_ptr() as *const u8, max_toks.len(), false) };
            let tok_col = Column::<i64>::of(&tok_vec, Sel::All(8)).unwrap();
            assert_eq!(
                contiguous_tokens(Tier::detect(), &tok_col, Sel::All(8)),
                Some((i64::MAX - 7, i64::MAX))
            );
            let edge_keys = [0i32, 0, 1, 1, 1, 2, 2];
            let edge_prices = [10.0, 20.0, 3.0, 9.0, 15.0, f64::INFINITY, 5.0];
            let edge_times = [-500_000i64, -100_000, 100, 100, 200, 10, 10];
            let exp_edge = ref_twap(&edge_prices, &edge_times, Some(&edge_keys));
            let got_edge =
                run_twap_grouping(Some(&edge_keys), &edge_prices, &edge_times, 4, &alloc);
            for k in 0..=2i32 {
                if exp_edge[&k].is_nan() {
                    assert!(got_edge[&k].is_nan(), "key {k}");
                } else {
                    assert_eq!(got_edge[&k].to_bits(), exp_edge[&k].to_bits(), "key {k}");
                }
            }
            // Empty dst -> non-empty src `reown_on_merge = true`.
            let mut h_dst = Heap::new(alloc.clone());
            let mut h_src = Heap::new(alloc.clone());
            let mut s_src = TwapState::EMPTY;
            s_src
                .fold_contiguous_segment(TwapSegment::new(0, 1, 100, 7.5), 0, &mut h_src)
                .unwrap();
            h_dst.reown_on_merge = true;
            let merged = TwapState::EMPTY.merge(s_src, &mut h_dst).unwrap();
            h_dst.reown_on_merge = false;
            drop(h_src);
            let mut cell = merged;
            let addr = [(&mut cell as *mut TwapState) as u64];
            let mut out = OwnedVector::new(size_of::<f64>(), alloc.clone());
            let mut errs = CellErrors::new(alloc.clone());
            Twap::default()
                .finish(
                    unsafe { States::new(&addr, 0) },
                    &mut out,
                    &mut h_dst,
                    &mut errs,
                )
                .unwrap();
            assert_eq!(out.values::<f64>().unwrap()[0], 7.5);
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn twap_simd_fma_run_and_quotes_match_scalar_all_tiers() {
        use crate::kernel::simd::Isa;

        for &len in &[16usize, 17, 24, 31, 32, 33, 100] {
            let ps: Vec<f64> = (0..len).map(|i| 10.0 + (i as f64) * 0.25).collect();
            let ts: Vec<i64> = (0..len).map(|i| 1_000 + (i as i64) * 15).collect();
            let quotes: Vec<Quote> = (0..len)
                .map(|i| Quote { token: i as i64, time: ts[i], price: ps[i] })
                .collect();
            let exp_twap = twap_scalar(&quotes);

            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                let got_q = twap(tier, &quotes);
                assert!(
                    (got_q - exp_twap).abs() <= 1e-11,
                    "twap quotes isa={isa:?} len={len}: got {got_q}, expected {exp_twap}"
                );
                let seg = dispatch(
                    tier,
                    FoldTwapRunTask {
                        ps: &ps,
                        ts: &ts,
                        first_token: 0,
                        end_token: (len - 1) as i64,
                    },
                )
                .expect("expected finite SIMD TwapSegment");
                assert!(
                    (seg.finish() - exp_twap).abs() <= 1e-11,
                    "FoldTwapRunTask isa={isa:?} len={len}: got {}, expected {exp_twap}",
                    seg.finish()
                );

                // Mid-run NaN / NULL timestamp must return None (triggering scalar fallback).
                let mut ps_nan = ps.clone();
                ps_nan[len / 2] = f64::NAN;
                assert!(dispatch(
                    tier,
                    FoldTwapRunTask {
                        ps: &ps_nan,
                        ts: &ts,
                        first_token: 0,
                        end_token: (len - 1) as i64,
                    },
                )
                .is_none());

                let mut ts_null = ts.clone();
                ts_null[len - 1] = LONG_NULL;
                assert!(dispatch(
                    tier,
                    FoldTwapRunTask {
                        ps: &ps,
                        ts: &ts_null,
                        first_token: 0,
                        end_token: (len - 1) as i64,
                    },
                )
                .is_none());
            }
        }
    }
}
