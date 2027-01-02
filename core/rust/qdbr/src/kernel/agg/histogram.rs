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

//! `approx_percentile` and `approx_median`: histograms of the values of a group, whose
//! buckets keep the first digits of a value, as those of HdrHistogram do.
//!
//! A bucket has as many linear slots as the precision needs, and covers twice the range of
//! the one before it. Values from 0 up count at the slot of their first digits. A
//! histogram of DOUBLE values scales them to integers by a power of 2 and moves its counts
//! when a value lies outside of its range, so the slots of two histograms are the same
//! ones, whatever ranges they cover.
//!
//! Most slots of a histogram are empty. So the counts are a map of the slots that have one,
//! until the map would take as much memory as all slots, or the histogram has half as many
//! values as slots: from there on a value counts faster than in the map.
//!
//! A number written as a double has its slot in its bits: the exponent and the first digits
//! after it, less a constant. So a dense column finds the slots of [`LANES`] values at once.
//! In ns per value on an Apple M4, with one NULL in 16 values, next to a count of leading
//! zeros and two shifts value by value:
//!
//! ```text
//!                      by value   by block
//! LONG, 1 digit          0.75       0.73
//! LONG, 3 digits         0.75       0.57
//! DOUBLE, 1 digit        1.60       1.02
//! DOUBLE, 3 digits       1.64       0.90
//! ```
//!
//! A block counts NULL as 0, and the slot of 0 gives these counts back at the end. When a
//! block with NULL goes value by value instead, a LONG takes 1.2 ns, as the CPU cannot
//! foresee the branch.
//!
//! On x86 a LONG takes 9.3 instructions with AVX2 and 4.5 with AVX-512, a DOUBLE 11.4 and 5.8,
//! where values one by one take 27 and 62: estimates of `llvm-mca`. SSE2 does not compare
//! lanes of 64 bits, for want of which blocks take 36 to 39 there, so values go one by one.

use crate::allocator::AcVec;
use crate::kernel::agg::fold::{argument, each_pair, each_run, neighbours, Column};
use crate::kernel::agg::heap::Heap;
use crate::kernel::agg::percentile::Percentiles;
use crate::kernel::agg::sets::{each_element, Block, Set, Slot};
use crate::kernel::agg::types::Nullable;
use crate::kernel::agg::{Aggregate, Finish, SharedStates, State, States};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellErrors;
use crate::kernel::expr::ops::text::format::float;
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::hash::hash_array;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use crate::kernel::sort::run::Loop;
use std::cell::RefCell;
use std::marker::PhantomData;
use std::mem::swap;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{Mask, Select, Simd, SimdElement};

/// The values of a dense column that find their slots together.
const LANES: usize = 8;
/// The range that a histogram covers before its first value: up to here for LONG values,
/// and for DOUBLE values from [`FIRST_LOWEST`] to as many times that.
const FIRST_RANGE: i64 = 1000;
/// 2^800.
const FIRST_LOWEST: f64 = f64::from_bits((1023 + 800) << 52);
/// The greatest DOUBLE that a histogram takes: 2^1022.
const GREATEST: f64 = f64::from_bits((1023 + 1022) << 52);
/// The widest range by which a histogram moves at once: 2^50.
const LONGEST_MOVE: f64 = (1u64 << 50) as f64;
/// The precisions up to which LEGACY has an array of the counts, which its errors name.
const MAX_FLAT_PRECISION: u32 = 2;
/// What a message of Java has in front when another one quotes it.
const QUOTED: &str = "[-1] ";

/// The slots of a call.
#[derive(Copy, Clone)]
pub struct Scale {
    /// The slots of a bucket that the one before it does not cover, a power of 2.
    pub(crate) half: i64,
    pub(crate) half_bits: u32,
    precision: u32,
}

impl Scale {
    /// For `precision` digits, up to 5.
    pub(crate) fn new(precision: u32) -> Self {
        // 1 and 2 more binary digits per decimal one, as many as resolve it
        let slots = (2 * 10u64.pow(precision)).next_power_of_two();
        Self {
            half: slots as i64 / 2,
            half_bits: slots.trailing_zeros() - 1,
            precision,
        }
    }

    /// The bucket of `value`, from 0 up.
    #[inline(always)]
    fn bucket(self, value: i64) -> u32 {
        let bits = 64 - (value | (2 * self.half - 1)).leading_zeros();
        bits - self.half_bits - 1
    }

    #[inline(always)]
    pub(crate) fn slot(self, value: i64) -> i64 {
        let bucket = self.bucket(value);
        ((bucket as i64) << self.half_bits) + (value >> bucket)
    }

    /// The lowest value of `slot`.
    pub(crate) fn lowest(self, slot: i64) -> i64 {
        let bucket = ((slot >> self.half_bits) - 1).max(0);
        (slot - (bucket << self.half_bits)) << bucket
    }

    /// The slots of doubles from `half` on. A double below 0 gets one that no histogram has.
    #[inline(always)]
    fn slots_of(self, values: Simd<f64, LANES>) -> Simd<i64, LANES> {
        const DIGITS: u32 = f64::MANTISSA_DIGITS - 1;
        const BIAS: i64 = f64::MAX_EXP as i64 - 1;
        let first = (BIAS + self.half_bits as i64 - 1) << self.half_bits;
        let digits = values.to_bits() >> Simd::splat((DIGITS - self.half_bits) as u64);
        digits.cast::<i64>() - Simd::splat(first)
    }

    /// The highest value of the slot of `value`.
    pub(crate) fn highest(self, value: i64) -> i64 {
        value | ((1 << self.bucket(value)) - 1)
    }

    /// The slots that cover the values up to `highest`.
    fn slots(self, highest: i64) -> i64 {
        ((self.bucket(highest) + 2) as i64) << self.half_bits
    }
}

/// The histogram of a group.
#[derive(Copy, Clone)]
pub struct Histogram {
    /// The slots, the first integer without one, and the highest value the histogram was
    /// made for.
    slots: i64,
    end: i64,
    highest: i64,
    counts: Counts,
    total: i64,
    /// For DOUBLE values: the count of 0, and the greatest value and the least one but 0,
    /// after the scaling.
    zeros: i64,
    max: i64,
    min: i64,
    range: Range,
}

/// The counts of the slots.
#[derive(Copy, Clone)]
enum Counts {
    All(Block<i64>),
    Some(Set<Count>),
}

/// The DOUBLE values that a histogram covers.
#[derive(Copy, Clone)]
pub struct Range {
    /// The value of the first slot of the upper half of the first bucket.
    lowest: f64,
    /// The first value above.
    limit: f64,
    /// The factor that makes integers of the values, a power of 2 or infinity.
    to_integer: f64,
    /// The configured ratio of the two.
    ratio: i64,
    /// The slots by which the counts moved.
    moved: i64,
}

/// The count of a slot that has one.
#[derive(Copy, Clone)]
struct Count {
    /// One more than the slot.
    key: i64,
    count: i64,
}

impl Slot for Count {
    const FREE: Self = Self { key: 0, count: 0 };

    #[inline(always)]
    fn is_free(&self) -> bool {
        self.key == 0
    }

    #[inline(always)]
    fn hash(&self) -> u64 {
        hash_array(&self.key.to_le_bytes())
    }

    #[inline(always)]
    fn is_same(&self, other: &Self) -> bool {
        self.key == other.key
    }

    #[inline(always)]
    fn combine(&mut self, other: &Self) {
        self.count += other.count;
    }
}

impl Histogram {
    fn new(scale: Scale) -> Self {
        Self::covering(scale, FIRST_RANGE)
    }

    /// A histogram without values that covers the integers up to `highest`.
    fn covering(scale: Scale, highest: i64) -> Self {
        let slots = scale.slots(highest);
        Self {
            slots,
            end: scale.lowest(slots),
            highest,
            counts: Counts::Some(Set::EMPTY),
            total: 0,
            zeros: 0,
            max: 0,
            min: i64::MAX,
            range: Range {
                lowest: 0.0,
                limit: 0.0,
                to_integer: 0.0,
                ratio: 0,
                moved: 0,
            },
        }
    }

    /// A histogram without values for DOUBLE ones: the ratio of the range is a power of 2
    /// above the configured one, and a factor of 2 for its upper end.
    fn of_doubles(scale: Scale) -> Self {
        let ratio = 1i64 << (binary_order(FIRST_RANGE) + 1);
        let mut histogram = Self::covering(scale, scale.half * ratio - 1);
        histogram.range.ratio = FIRST_RANGE;
        histogram.set_range(scale, FIRST_LOWEST, FIRST_LOWEST * ratio as f64);
        histogram
    }

    /// Adds `count` to the count of `slot`, one of the histogram.
    #[inline(always)]
    fn add(&mut self, slot: i64, count: i64, heap: &mut Heap) -> KernelResult<()> {
        if let Counts::Some(mut set) = self.counts {
            if self.stays_map(set, 1) {
                let row = Count { key: slot + 1, count };
                let is_added = set.add::<true>(&row, row.hash_seeded(heap.hash_seed()), heap);
                self.counts = Counts::Some(set);
                return is_added.map(|_| ());
            }
            self.flatten(set, heap)?;
        }
        if let Counts::All(block) = self.counts {
            debug_assert!((0..self.slots).contains(&slot));
            // SAFETY: the block has a count per slot, and the caller has one of them.
            unsafe { *block.values().add(slot as usize) += count };
        }
        Ok(())
    }

    /// Whether the counts stay in the map `set` as it takes `added` slots more.
    #[inline(always)]
    fn stays_map(&self, set: Set<Count>, added: usize) -> bool {
        // a slot of the map is as large as two counts
        let has_room = || !set.is_full(added) || 2 * set.grown_for(added) as i64 <= self.slots;
        2 * self.total < self.slots && has_room()
    }

    /// Deep-copies this histogram's counts buffer into `heap` so the source heap can be dropped.
    fn clone_into(&self, heap: &mut Heap) -> KernelResult<Self> {
        let counts = match self.counts {
            Counts::Some(set) => {
                let mut copy = Set::EMPTY;
                if set.count > 0 {
                    copy = copy.with_room(set.count, heap)?;
                    for held in set.iter() {
                        copy.add::<true>(held, held.hash_seeded(heap.hash_seed()), heap)?;
                    }
                }
                Counts::Some(copy)
            }
            Counts::All(block) => {
                let cap = block.capacity();
                let copy = Block::<i64>::allocate(cap, heap)?;
                // SAFETY: both blocks have `cap` i64 counts.
                unsafe { std::ptr::copy_nonoverlapping(block.values(), copy.values(), cap) };
                Counts::All(copy)
            }
        };
        Ok(Self { counts, ..*self })
    }

    /// Adds the counts of `other`, a histogram of the same scale, whose memory goes to the heap.
    fn absorb<T: Measured>(
        &mut self,
        scale: Scale,
        other: &mut Self,
        tier: Tier,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        // the counts of the wider one stay where they are. One with numbers other than 0 comes
        // first, as they tell its range
        let rank = |held: &Self| {
            let is_flat = matches!(held.counts, Counts::All(_));
            (held.total > held.zeros, is_flat, held.slots)
        };
        if rank(self) < rank(other) {
            if heap.reown_on_merge {
                let cloned = other.clone_into(heap)?;
                let old_self = std::mem::replace(self, cloned);
                match other.counts {
                    Counts::Some(set) => set.table.free(heap),
                    Counts::All(block) => block.free(heap),
                }
                *other = old_self;
            } else {
                swap(self, other);
            }
        }
        let orders = T::cover(self, other, scale, heap)?;
        let shift = orders << scale.half_bits;
        let has_numbers = other.total > other.zeros;
        self.total += other.total;
        self.zeros += other.zeros;
        let mut from = match other.counts {
            Counts::Some(set) => {
                // the slots come in the order of their hashes, which would pile up in the first
                // ones of a map that is to grow
                self.make_room(set.count, heap)?;
                for held in set.iter() {
                    let slot = held.key - 1;
                    self.add(if slot == 0 { 0 } else { slot + shift }, held.count, heap)?;
                }
                set.table.free(heap);
                return Ok(());
            }
            Counts::All(block) => block,
        };
        if let Counts::Some(set) = self.counts {
            self.flatten(set, heap)?;
        }
        if let Counts::All(mut into) = self.counts {
            // the slots between that of 0 and that of the least number have no count
            let numbers = match T::IS_DOUBLE {
                true => scale.slot(other.min) as usize..scale.slot(other.max) as usize + 1,
                false => 1..other.slots as usize,
            };
            let place = (numbers.start as i64).wrapping_add(shift) as usize;
            let (from, into) = (all(&mut from, other.slots), all(&mut into, self.slots));
            if let (Some(into), Some(from)) = (into.first_mut(), from.first()) {
                *into += from;
            }
            if has_numbers {
                let from = from.get(numbers).unwrap_or_default();
                let into = into.get_mut(place..place + from.len()).unwrap_or_default();
                debug_assert_eq!(from.len(), into.len());
                let task = Loop(
                    #[inline(always)]
                    || {
                        for (into, from) in into.iter_mut().zip(from) {
                            *into += from;
                        }
                    },
                );
                dispatch(tier, task);
            }
        }
        from.free(heap);
        Ok(())
    }

    /// Makes room for the counts of `added` more slots at once.
    fn make_room(&mut self, added: usize, heap: &mut Heap) -> KernelResult<()> {
        if let Counts::Some(set) = self.counts {
            match self.stays_map(set, added) {
                true => self.counts = Counts::Some(set.with_room(added, heap)?),
                false => self.flatten(set, heap)?,
            }
        }
        Ok(())
    }

    #[cold]
    fn flatten(&mut self, set: Set<Count>, heap: &mut Heap) -> KernelResult<()> {
        let mut block = zeros(self.slots, heap)?;
        let counts = all(&mut block, self.slots);
        for held in set.iter() {
            if let Some(count) = counts.get_mut(held.key as usize - 1) {
                *count = held.count;
            }
        }
        set.table.free(heap);
        self.counts = Counts::All(block);
        Ok(())
    }

    /// Counts a value that is not NULL.
    #[inline(always)]
    fn count<T: Measured>(&mut self, scale: Scale, value: T, heap: &mut Heap) -> KernelResult<()> {
        let (integer, is_covered) = value.integer(&self.range);
        match self.counts {
            Counts::All(block) if is_covered & ((integer as u64) < self.end as u64) => {
                // SAFETY: the block has a count per slot, and that of an integer below `end`
                // is one of them.
                unsafe { *block.values().add(scale.slot(integer) as usize) += 1 };
                self.total += 1;
                if T::IS_DOUBLE {
                    self.extend(integer, 1);
                }
                Ok(())
            }
            _ => value.add(self, scale, 1, heap),
        }
    }

    /// Records that a DOUBLE histogram counts the scaled value `integer` `count` times.
    #[inline(always)]
    fn extend(&mut self, integer: i64, count: i64) {
        self.max = self.max.max(integer);
        let is_zero = integer == 0;
        self.min = if is_zero {
            self.min
        } else {
            self.min.min(integer)
        };
        self.zeros += if is_zero { count } else { 0 };
    }

    /// Counts the first of `values`, up to the one that needs a move or a slot that the
    /// histogram does not have, and returns how many it took. NULL has no count.
    #[inline(always)]
    fn count_dense<S: IsaSimd, T: Measured>(&mut self, scale: Scale, values: &[T]) -> usize {
        let Counts::All(block) = self.counts else {
            return 0;
        };
        // the counts may lie anywhere for the compiler, so it would store and load a field
        // for each value
        let mut held = *self;
        let mut seen = Seen::NOTHING;
        let mut nulls = Simd::splat(0);
        let blocks = match S::COMPARES_WORDS {
            true => values.as_chunks::<LANES>().0,
            false => &[],
        };
        let mut taken = 0;
        for values in blocks {
            let values = Simd::from_array(*values);
            let is_null = T::nulls(values);
            let values = is_null.select(T::ZEROS, values);
            let Some(slots) = T::slots(values, &held, scale, &mut seen) else {
                break;
            };
            for slot in slots.to_array() {
                // SAFETY: the block has a count per slot of the histogram.
                unsafe { *block.values().add(slot as usize) += 1 };
            }
            nulls -= is_null.to_simd();
            taken += LANES;
        }
        // the rows with NULL counted as those with 0
        let nulls = nulls.reduce_sum();
        // SAFETY: as above, and every histogram has the slot of 0.
        unsafe { *block.values() -= nulls };
        held.total += taken as i64 - nulls;
        held.zeros += seen.zeros.reduce_sum() - nulls;
        held.max = held.max.max(seen.max.reduce_max() as i64);
        held.min = held.min.min(seen.min.reduce_min() as i64);
        while let Some(&value) = values.get(taken) {
            if !held.count_if_known(block, scale, value) {
                break;
            }
            taken += 1;
        }
        *self = held;
        taken
    }

    /// Counts `value` in `block`, the counts of all slots, unless it needs a move or a slot
    /// that the histogram does not have. NULL has no count.
    #[inline(always)]
    fn count_if_known<T: Measured>(&mut self, block: Block<i64>, scale: Scale, value: T) -> bool {
        let is_null = value.is_null();
        let (integer, is_covered) = value.integer(&self.range);
        let integer = if is_null { 0 } else { integer };
        if (integer as u64 >= self.end as u64) | !(is_covered | is_null) {
            return false;
        }
        let (slot, count) = (scale.slot(integer), !is_null as i64);
        // SAFETY: as in `count`.
        unsafe { *block.values().add(slot as usize) += count };
        self.total += count;
        if T::IS_DOUBLE {
            self.extend(integer, count);
        }
        true
    }

    #[inline(always)]
    fn add_long(
        &mut self,
        scale: Scale,
        value: i64,
        count: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if value < 0 {
            return Err(KernelError::query(
                "Histogram recorded value cannot be negative.",
            ));
        }
        let slot = scale.slot(value);
        if slot >= self.slots {
            self.resize(scale, value, heap)?;
        }
        self.total += count;
        self.add(slot, count, heap)
    }

    #[inline(always)]
    fn add_double(
        &mut self,
        scale: Scale,
        value: f64,
        count: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        if value < self.range.lowest || value >= self.range.limit {
            self.reach(scale, value, heap)?;
        }
        // an infinite factor, that of a range at the bottom of the DOUBLE values, makes the
        // greatest integer
        let (integer, _) = value.integer(&self.range);
        let slot = scale.slot(integer);
        if slot >= self.slots {
            return Err(self.outside(scale, integer, slot));
        }
        self.total += count;
        self.extend(integer, count);
        self.add(slot, count, heap)
    }

    fn set_range(&mut self, scale: Scale, lowest: f64, limit: f64) {
        let to_integer = 1.0 / (lowest / scale.half as f64);
        self.range = Range { lowest, limit, to_integer, ..self.range };
    }

    /// The DOUBLE that the integer 1 stands for.
    #[inline(always)]
    fn unit(&self, scale: Scale) -> f64 {
        self.range.lowest / scale.half as f64
    }

    #[cold]
    fn outside(&self, scale: Scale, integer: i64, slot: i64) -> KernelError {
        let cause = if self.range.moved != 0 {
            format!("{QUOTED}index out of covered value range")
        } else if scale.precision <= MAX_FLAT_PRECISION {
            format!("Array index out of range: {slot}")
        } else {
            let slots = self.slots;
            format!("{QUOTED}Attempting access at index {slot}, beyond virtualLength {slots}")
        };
        KernelError::query(format!(
            "BUG: Unexpected non-transient AIOOB Exception caused by:\n{QUOTED}value {integer} \
             outside of histogram covered range. Caused by: {cause}"
        ))
    }

    /// Makes the histogram cover the integers up to `highest`.
    #[cold]
    fn resize(&mut self, scale: Scale, highest: i64, heap: &mut Heap) -> KernelResult<()> {
        let slots = scale.slots(highest);
        if let Counts::All(block) = self.counts {
            let used = self.slots as usize;
            let block = block.with_room(slots as usize, heap)?;
            // SAFETY: the block has the room.
            unsafe {
                block
                    .values()
                    .add(used)
                    .write_bytes(0, slots as usize - used)
            };
            self.counts = Counts::All(block);
        }
        self.slots = slots;
        self.end = scale.lowest(slots);
        self.highest = highest;
        Ok(())
    }

    /// Moves the range of the histogram to `value`, which is outside.
    #[cold]
    fn reach(&mut self, scale: Scale, value: f64, heap: &mut Heap) -> KernelResult<()> {
        if value == 0.0 {
            return Ok(());
        }
        let error = match self.reach_out(scale, value, heap) {
            Err(error) if !error.is_out_of_memory() => error,
            result => return result,
        };
        let hint = match scale.precision {
            0 => "",
            _ => "\nOr lower the histogram precision (for example, use approx_median(x, 0))",
        };
        Err(KernelError::query(format!(
            "The value {} is out of bounds for histogram, current covered range [{}, {}) cannot \
             be extended any further.\nCaused by: {QUOTED}{}\nHint: Try normalizing your values \
             to fit into the covered range{hint}",
            text(value),
            text(self.range.lowest),
            text(self.range.limit),
            error.message(),
        )))
    }

    fn reach_out(&mut self, scale: Scale, value: f64, heap: &mut Heap) -> KernelResult<()> {
        if value < 0.0 {
            return Err(KernelError::query("Negative values cannot be recorded"));
        }
        if value > GREATEST {
            let greatest = text(GREATEST);
            return Err(KernelError::query(format!(
                "Values above {greatest} cannot be recorded"
            )));
        }
        if self.total == self.zeros {
            // no count moves, so the range goes where the steps below would end
            let Range { lowest, limit, .. } = self.range;
            let (width, power) = (limit / lowest, power_below(value));
            match value < lowest {
                true => self.set_range(scale, power, power * width),
                false => self.set_range(scale, 2.0 * power / width, 2.0 * power),
            }
            return Ok(());
        }
        // the steps of `DoubleHistogram`, whose errors tell the range that they reached
        while value < self.range.lowest {
            let orders = self.orders((self.range.lowest / value).ceil() - 1.0);
            self.reach_down(scale, orders, heap)?;
        }
        while value >= self.range.limit {
            // a multiple of the limit belongs with the next order
            let next = value + (value.next_up() - value);
            let orders = self.orders((next / self.range.limit).ceil() - 1.0);
            self.reach_up(scale, orders, heap)?;
        }
        Ok(())
    }

    /// The binary orders by which to move for a value `ratio` times outside.
    fn orders(&self, ratio: f64) -> u32 {
        if ratio > self.range.ratio as f64 {
            return self.range.ratio.ilog2();
        }
        if ratio > LONGEST_MOVE {
            return 50;
        }
        binary_order(ratio.ceil() as i64)
    }

    /// Moves the range down by `orders` binary orders. It gets wider by those that the greatest
    /// value leaves no room for, and by no more: so it is as wide as the values so far need, in
    /// whatever order they came, and whether it can cover them does not depend on that.
    /// `DoubleHistogram` gets wider by all of `orders`, and refuses some values for it.
    fn reach_down(&mut self, scale: Scale, orders: u32, heap: &mut Heap) -> KernelResult<()> {
        let factor = 1.0 / (1u64 << orders) as f64;
        let Range { lowest, mut limit, .. } = self.range;
        if self.total > self.zeros {
            let free = binary_order(self.highest) - binary_order(self.max);
            if orders > free {
                self.widen(
                    scale,
                    orders - free,
                    "Operation would overflow, would discard recorded value counts",
                    heap,
                )?;
                limit *= (1u64 << (orders - free)) as f64;
            }
            self.shift((orders as i64) << scale.half_bits, heap)?;
            self.max <<= orders;
            self.min <<= orders;
        }
        self.set_range(scale, lowest * factor, limit * factor);
        Ok(())
    }

    /// Moves the range up by `orders` binary orders, those that the least value leaves no room
    /// for by getting wider, see [`Self::reach_down`].
    fn reach_up(&mut self, scale: Scale, orders: u32, heap: &mut Heap) -> KernelResult<()> {
        let mut up = orders;
        if self.total > self.zeros {
            up = orders.min(binary_order(self.min) - scale.half_bits - 1);
            if orders > up {
                self.widen(
                    scale,
                    orders - up,
                    "Operation would underflow and lose precision of already recorded value counts",
                    heap,
                )?;
            }
            if up > 0 {
                self.shift(-((up as i64) << scale.half_bits), heap)?;
                self.max >>= up;
                self.min >>= up;
            }
        }
        let Range { lowest, limit, .. } = self.range;
        let factor = |orders: u32| (1u64 << orders) as f64;
        self.set_range(scale, lowest * factor(up), limit * factor(orders));
        Ok(())
    }

    /// Covers `orders` binary orders more, for the reason `cause`.
    fn widen(
        &mut self,
        scale: Scale,
        orders: u32,
        cause: &str,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let order = orders + binary_order(self.highest);
        if order > 63 {
            return Err(KernelError::query(format!(
                "Cannot resize histogram covered range beyond (1L << 63) / (1L << {}) - 1.\n\
                 Caused by: {QUOTED}{cause}",
                scale.half_bits
            )));
        }
        self.resize(scale, ((1u64 << order) - 1) as i64, heap)?;
        self.range.ratio <<= orders;
        Ok(())
    }

    /// Moves the counts of all values but 0 by `shift` slots. Those that leave no slot for
    /// a count are empty.
    fn shift(&mut self, shift: i64, heap: &mut Heap) -> KernelResult<()> {
        self.range.moved += shift;
        match &mut self.counts {
            Counts::All(block) => {
                let counts = all(block, self.slots);
                let (len, by) = (counts.len(), shift.unsigned_abs() as usize);
                if shift > 0 {
                    counts.copy_within(1..len - by, 1 + by);
                    counts[1..=by].fill(0);
                } else {
                    counts.copy_within(1 + by.., 1);
                    counts[len - by..].fill(0);
                }
            }
            Counts::Some(set) => {
                let mut moved = Set::EMPTY.with_room(set.count, heap)?;
                for held in set.iter() {
                    let key = if held.key == 1 { 1 } else { held.key + shift };
                    let count = Count { key, ..*held };
                    moved.add::<true>(&count, count.hash_seeded(heap.hash_seed()), heap)?;
                }
                set.table.free(heap);
                *set = moved;
            }
        }
        Ok(())
    }
}

/// The histogram of a group whose percentiles are read, and how far the last one got.
struct Reader {
    histogram: Histogram,
    /// The rank of the last value read. The slots, or counts of a map, before `place` have `seen`
    /// values, fewer than that.
    rank: i64,
    place: usize,
    seen: i64,
}

impl Reader {
    /// The highest value of the slot of `percent` of the values. `sorted` has the counts
    /// of a map, by slot.
    fn at_percent(&mut self, scale: Scale, percent: f64, sorted: &[Count]) -> i64 {
        let below = percent.next_down().clamp(0.0, 100.0);
        let total = self.histogram.total as f64;
        let rank = ((below * total / 100.0).ceil() as i64).max(1);
        if rank < self.rank {
            (self.place, self.seen) = (0, 0);
        }
        self.rank = rank;
        let slot = match &mut self.histogram.counts {
            Counts::All(block) => {
                const BLOCK: usize = 64;
                let counts = all(block, self.histogram.slots);
                for chunk in counts.get(self.place..).unwrap_or_default().chunks(BLOCK) {
                    let sum: i64 = chunk.iter().sum();
                    if self.seen + sum >= rank {
                        break;
                    }
                    self.seen += sum;
                    self.place += chunk.len();
                }
                for &count in counts.get(self.place..).unwrap_or_default() {
                    if self.seen + count >= rank {
                        break;
                    }
                    self.seen += count;
                    self.place += 1;
                }
                self.place
            }
            Counts::Some(_) => {
                for held in sorted.get(self.place..).unwrap_or_default() {
                    if self.seen + held.count >= rank {
                        break;
                    }
                    self.seen += held.count;
                    self.place += 1;
                }
                let held = sorted.get(self.place);
                held.map_or(0, |held| held.key as usize - 1)
            }
        };
        let lowest = scale.lowest(slot as i64);
        match percent == 0.0 {
            true => lowest,
            false => scale.highest(lowest),
        }
    }
}

/// A block of a count of 0 for each of `slots`.
fn zeros(slots: i64, heap: &mut Heap) -> KernelResult<Block<i64>> {
    let block = Block::<i64>::allocate((slots as usize).next_power_of_two(), heap)?;
    // SAFETY: the block has as many counts.
    unsafe { block.values().write_bytes(0, slots as usize) };
    Ok(block)
}

/// The counts of the first `slots` of a histogram.
fn all(block: &mut Block<i64>, slots: i64) -> &mut [i64] {
    // SAFETY: a histogram has a count in its block for each of its slots.
    unsafe { std::slice::from_raw_parts_mut(block.values(), slots as usize) }
}

/// The number of binary digits of `value`.
fn binary_order(value: i64) -> u32 {
    64 - value.leading_zeros()
}

/// The greatest power of 2 up to `value`, which is above 0.
fn power_below(value: f64) -> f64 {
    let bits = value.to_bits();
    let exponent = bits & f64::INFINITY.to_bits();
    f64::from_bits(match exponent {
        0 => 1 << bits.ilog2(),
        _ => exponent,
    })
}

fn text(value: f64) -> String {
    let text = float(value, value.is_sign_negative());
    String::from_utf8_lossy(text.as_bytes()).into_owned()
}

/// A value that a histogram counts: a LONG or a DOUBLE.
pub trait Measured: Nullable + SimdElement + Send + Sync {
    const IS_DOUBLE: bool;

    /// The integer that a histogram counts for the value, and whether `range` has it.
    fn integer(self, range: &Range) -> (i64, bool);

    const ZEROS: Simd<Self, LANES>;

    fn nulls(values: Simd<Self, LANES>) -> Mask<i64, LANES>;

    /// The slots in `histogram` of a block of values, which `seen` takes in, unless one has
    /// none. None of them is NULL.
    fn slots(
        values: Simd<Self, LANES>,
        histogram: &Histogram,
        scale: Scale,
        seen: &mut Seen,
    ) -> Option<Simd<i64, LANES>>;

    /// Makes `histogram`, which has values other than 0 if one of the two does, cover those of
    /// `other`, and returns how many binary orders further down its range starts.
    fn cover(
        histogram: &mut Histogram,
        other: &Histogram,
        scale: Scale,
        heap: &mut Heap,
    ) -> KernelResult<i64>;

    /// Counts the value `count` times, whatever the histogram covers.
    fn add(
        self,
        histogram: &mut Histogram,
        scale: Scale,
        count: i64,
        heap: &mut Heap,
    ) -> KernelResult<()>;
}

impl Measured for i64 {
    const IS_DOUBLE: bool = false;
    const ZEROS: Simd<i64, LANES> = Simd::splat(0);

    #[inline(always)]
    fn nulls(values: Simd<i64, LANES>) -> Mask<i64, LANES> {
        values.simd_eq(Simd::splat(i64::NULL))
    }

    #[inline(always)]
    fn integer(self, _range: &Range) -> (i64, bool) {
        (self, true)
    }

    #[inline(always)]
    fn slots(
        values: Simd<i64, LANES>,
        histogram: &Histogram,
        scale: Scale,
        _seen: &mut Seen,
    ) -> Option<Simd<i64, LANES>> {
        // the first bucket has a slot per number: the bits of a double have fewer below `half`
        let first = values.simd_min(Simd::splat(2 * scale.half - 1));
        // a number of more digits than a double has could round up to the next slot, which the
        // digit after those of the slot keeps from it when it is 0
        let numbers = values.cast::<u64>();
        let digits = numbers & !(numbers >> Simd::splat(scale.half_bits as u64 + 1));
        let slots = scale.slots_of(digits.cast::<i64>().cast()).simd_max(first);
        let has_slot = slots.simd_lt(Simd::splat(histogram.slots));
        has_slot.all().then_some(slots)
    }

    fn cover(
        histogram: &mut Histogram,
        other: &Histogram,
        scale: Scale,
        heap: &mut Heap,
    ) -> KernelResult<i64> {
        if histogram.slots < other.slots {
            histogram.resize(scale, other.highest, heap)?;
        }
        Ok(0)
    }

    #[inline(always)]
    fn add(
        self,
        histogram: &mut Histogram,
        scale: Scale,
        count: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        histogram.add_long(scale, self, count, heap)
    }
}

impl Measured for f64 {
    const IS_DOUBLE: bool = true;
    const ZEROS: Simd<f64, LANES> = Simd::splat(0.0);

    #[inline(always)]
    fn nulls(values: Simd<f64, LANES>) -> Mask<i64, LANES> {
        !values.is_finite()
    }

    #[inline(always)]
    fn integer(self, range: &Range) -> (i64, bool) {
        let is_covered = (self >= range.lowest) & (self < range.limit) | (self == 0.0);
        ((self * range.to_integer) as i64, is_covered)
    }

    #[inline(always)]
    fn slots(
        values: Simd<f64, LANES>,
        histogram: &Histogram,
        scale: Scale,
        seen: &mut Seen,
    ) -> Option<Simd<i64, LANES>> {
        let range = &histogram.range;
        // doubles from 0 up order like their bits
        let least = range.lowest.to_bits() as i64;
        let width = range.limit.to_bits() as i64 - least;
        let from_least = values.to_bits().cast::<i64>() - Simd::splat(least);
        let is_covered = from_least.cast::<u64>().simd_lt(Simd::splat(width as u64));
        let is_zero = values.simd_eq(Simd::splat(0.0));
        let numbers = values * Simd::splat(range.to_integer);
        let slots = is_zero.select(Simd::splat(0), scale.slots_of(numbers));
        let has_slot = slots.simd_lt(Simd::splat(histogram.slots));
        if !(has_slot & (is_covered | is_zero)).all() {
            return None;
        }
        let nonzero = is_zero.select(Simd::splat(f64::INFINITY), numbers);
        seen.zeros -= is_zero.to_simd();
        seen.max = numbers.simd_gt(seen.max).select(numbers, seen.max);
        seen.min = nonzero.simd_lt(seen.min).select(nonzero, seen.min);
        Some(slots)
    }

    fn cover(
        histogram: &mut Histogram,
        other: &Histogram,
        scale: Scale,
        heap: &mut Heap,
    ) -> KernelResult<i64> {
        if other.total == other.zeros {
            return Ok(0);
        }
        for integer in [other.min, other.max] {
            let value = scale.lowest(scale.slot(integer)) as f64 * other.unit(scale);
            if value < histogram.range.lowest || value >= histogram.range.limit {
                histogram.reach(scale, value, heap)?;
            }
            // a move for the other one leaves room for it
            let (integer, _) = value.integer(&histogram.range);
            histogram.extend(integer, 0);
        }
        let ratio = other.range.lowest / histogram.range.lowest;
        Ok((ratio.to_bits() >> (f64::MANTISSA_DIGITS - 1)) as i64 - (f64::MAX_EXP as i64 - 1))
    }

    #[inline(always)]
    fn add(
        self,
        histogram: &mut Histogram,
        scale: Scale,
        count: i64,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        histogram.add_double(scale, self, count, heap)
    }
}

/// What blocks of DOUBLE values add to the fields of a histogram, lane by lane.
pub struct Seen {
    zeros: Simd<i64, LANES>,
    max: Simd<f64, LANES>,
    min: Simd<f64, LANES>,
}

impl Seen {
    const NOTHING: Self = Self {
        zeros: Simd::splat(0),
        max: Simd::splat(0.0),
        min: Simd::splat(f64::INFINITY),
    };
}

/// Counts the first values of a dense column, up to one that the histogram does not cover,
/// and returns how many it took.
struct CountDense<'a, T> {
    histogram: &'a mut Histogram,
    scale: Scale,
    values: &'a [T],
}

impl<T: Measured> SimdTask for CountDense<'_, T> {
    type Output = usize;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> usize {
        self.histogram.count_dense::<S, T>(self.scale, self.values)
    }
}

/// `approx_percentile` of the values of type `T`. A group without values has no block.
pub struct ApproxPercentile<T> {
    scale: Scale,
    percentiles: Percentiles,
    tier: Tier,
    values: PhantomData<T>,
}

impl<T: Measured> ApproxPercentile<T> {
    /// With `precision` digits, from 0 to 5.
    pub fn new(precision: i64, percentiles: Percentiles, tier: Tier) -> KernelResult<Self> {
        if !(0..=5).contains(&precision) {
            return Err(KernelError::invalid(format!(
                "a histogram of {precision} digits"
            )));
        }
        let scale = Scale::new(precision as u32);
        Ok(Self { scale, percentiles, tier, values: PhantomData })
    }

    /// The histogram of a state, a new one for a group without values.
    #[inline(always)]
    fn histogram<'a>(&self, state: State, heap: &mut Heap) -> KernelResult<&'a mut Histogram> {
        let mut block: Block<Histogram> = state.read();
        if block.capacity() == 0 {
            block = self.start(heap)?;
            state.write(block);
        }
        // SAFETY: the block of a state holds its histogram, which no one else uses during
        // a call.
        Ok(unsafe { &mut *block.values() })
    }

    /// Counts `values` in the histogram of `state`. An error comes with the place of its value.
    fn count_run(
        &self,
        values: &[T],
        state: State,
        heap: &mut Heap,
    ) -> Result<(), (usize, KernelError)> {
        let mut index = 0;
        while let Some(&value) = values.get(index) {
            if !value.is_null() {
                let histogram = self
                    .histogram(state, heap)
                    .map_err(|error| (index, error))?;
                let counted = histogram.count(self.scale, value, heap);
                counted.map_err(|error| (index, error))?;
                if let Counts::All(_) = histogram.counts {
                    let values = values.get(index + 1..).unwrap_or_default();
                    let scale = self.scale;
                    index += dispatch(self.tier, CountDense { histogram, scale, values });
                }
            }
            index += 1;
        }
        Ok(())
    }

    #[cold]
    fn start(&self, heap: &mut Heap) -> KernelResult<Block<Histogram>> {
        let histogram = match T::IS_DOUBLE {
            true => Histogram::of_doubles(self.scale),
            false => Histogram::new(self.scale),
        };
        let block = Block::<Histogram>::allocate(1, heap)?;
        // SAFETY: the block has room for it.
        unsafe { block.values().write(histogram) };
        Ok(block)
    }
}

impl<T: Measured> Aggregate for ApproxPercentile<T> {
    fn state_size(&self) -> usize {
        size_of::<Block<Histogram>>()
    }

    fn grows(&self) -> bool {
        true
    }

    fn can_fail_update(&self) -> bool {
        true
    }

    fn init(&self, states: States) {
        states
            .iter()
            .for_each(|state| state.write(Block::<Histogram>::NONE));
    }

    fn update(
        &self,
        args: &[Vector],
        sel: Sel,
        states: States,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let values = Column::<T>::of(argument(args, 0)?, sel)?;
        each_element(
            states,
            sel,
            heap,
            #[inline(always)]
            |row| Ok(Some(values.at(row)).filter(|value| !value.is_null())),
            #[inline(always)]
            |state, _| {
                let block: Block<Histogram> = state.read();
                prefetch_read(block.values());
            },
            #[inline(always)]
            |state, &value, heap| self.histogram(state, heap)?.count(self.scale, value, heap),
        )
    }

    fn update_all(
        &self,
        args: &[Vector],
        sel: Sel,
        state: State,
        heap: &mut Heap,
    ) -> KernelResult<()> {
        let orig_sel = sel;
        let values = Column::<T>::of(argument(args, 0)?, sel)?;
        let (values, sel) = neighbours::<T>(&values, sel);
        if let (Sel::All(rows), Some(slice)) = (sel, values.dense()) {
            if let Some(slice) = slice.get(..rows) {
                return self
                    .count_run(slice, state, heap)
                    .map_err(|(place, error)| error.at_row(orig_sel.row(place)));
            }
        }
        let mut from = 0;
        each_run::<T>(
            &values,
            sel,
            #[inline(always)]
            |run| {
                let counted = self.count_run(run, state, heap);
                counted.map_err(|(place, error)| error.at_row(orig_sel.row(from + place)))?;
                from += run.len();
                Ok(())
            },
        )
    }

    fn merge(&self, into: States, from: SharedStates, heap: &mut Heap) -> KernelResult<()> {
        each_pair(into, from, |into, from| {
            let other: Block<Histogram> = from.read();
            if other.capacity() == 0 {
                return Ok(());
            }
            if into.read::<Block<Histogram>>().capacity() == 0 {
                if heap.reown_on_merge {
                    // SAFETY: `other` holds a valid `Histogram`.
                    let cloned = unsafe { &*other.values() }.clone_into(heap)?;
                    let dst = self.histogram(into, heap)?;
                    *dst = cloned;
                    other.free(heap);
                } else {
                    into.write(other);
                }
                return Ok(());
            }
            let histogram = self.histogram(into, heap)?;
            // SAFETY: as in `histogram`; the merge consumes the state.
            let other = unsafe { &mut *other.values() };
            histogram.absorb::<T>(self.scale, other, self.tier, heap)
        })
    }
}

impl<T: Measured> Finish for ApproxPercentile<T> {
    fn finish(
        &self,
        states: States,
        out: &mut OwnedVector,
        heap: &mut Heap,
        errors: &mut CellErrors,
    ) -> KernelResult<()> {
        let sorted = RefCell::new(AcVec::<Count>::new_in(heap.allocator().clone()));
        let groups = states.iter().map(|state| {
            let block: Block<Histogram> = state.read();
            (block.capacity() != 0).then(|| Reader {
                // SAFETY: the block of a state holds its histogram.
                histogram: unsafe { *block.values() },
                rank: 0,
                place: 0,
                seen: 0,
            })
        });
        self.percentiles.write(
            groups,
            out,
            errors,
            |reader| {
                let mut sorted = sorted.borrow_mut();
                sorted.clear();
                if let Counts::Some(set) = reader.histogram.counts {
                    sorted.extend(set.iter().copied())?;
                    sorted.sort_unstable_by_key(|held| held.key);
                }
                Ok(())
            },
            |reader, fraction| {
                let value = reader.at_percent(self.scale, fraction * 100.0, &sorted.borrow());
                match T::IS_DOUBLE {
                    true => value as f64 * reader.histogram.unit(self.scale),
                    false => value as f64,
                }
            },
        )
    }
}
