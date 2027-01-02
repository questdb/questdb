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

//! The ranges of keys that a sort cuts its rows into: a table that tells the range of a key
//! in a few instructions.
//!
//! [`Ranges::new`] makes the table of a sample of the rows. A node of it looks at one word
//! of the keys, the first in which the keys of the sample differ, and has a slot for each
//! value of its high bits. A slot tells the range of its keys, but for two kinds of them:
//!
//! - One key has most of its rows, more than a fourth of a range. The key, a *pivot*, is a
//!   range of its own, between one of the keys before it and one of those after it. Such a
//!   range needs no sort, however many rows it has.
//! - Its keys are many ranges, but none has that many rows. The slot has a node of its own,
//!   which looks at the word in which these keys differ.
//!
//! # Any sample gives the right order
//!
//! The number of a range depends on nothing but the key, so that equal keys share a range,
//! and it never falls as the keys rise: the slot of a node rises with the word it looks at,
//! keys that differ from those of the node in a word before go to its first or its last slot,
//! the ranges of the slots rise, and a pivot or a node only divides the keys of its slot. The
//! rows of the ranges, one range after the other, are therefore in order once each range is.
//! The sample decides how many rows a range has, and with that the speed alone.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::entry::{Entry, TAILS_AHEAD};
use std::cmp::Ordering;
use std::hint::select_unpredictable;
use std::ops::Range;
use std::simd::cmp::{SimdOrd, SimdPartialOrd};
use std::simd::num::SimdUint;
use std::simd::{Select, Simd as Vector};

/// The slots of a node for each range that its keys are worth, and the bits that count them.
/// The largest table stays in the nearest cache.
const SLOTS_PER_RANGE: usize = 32;
const MIN_SLOT_BITS: u32 = 6;
const MAX_SLOT_BITS: u32 = 12;
/// The keys whose slots a search computes at a time.
const STEP: usize = 8;
/// The most nodes on the way to a range.
const MAX_DEPTH: u32 = 16;
/// The marks of a slot whose other bits are the index of a pivot or of a node.
const PIVOT: u32 = 1 << 30;
const NODE: u32 = 1 << 31;

struct Node<E> {
    /// The word of the keys that tells their slots.
    word: usize,
    /// A key that has the words before in common with all keys of the node but those of the
    /// first and of the last slot.
    key: E,
    /// The word of the first key of the second slot, and the bits of a word that a slot does
    /// not look at.
    low: u64,
    shift: u32,
    /// The first and the last slot, which have the keys below and above the others.
    first: usize,
    last: usize,
}

impl<E: Entry> Node<E> {
    #[inline(always)]
    fn slot(&self, key: &E) -> usize {
        if E::WORDS > 1 && self.word > 0 {
            match key.compare_until(&self.key, self.word) {
                Ordering::Less => return self.first,
                Ordering::Greater => return self.last,
                Ordering::Equal => {}
            }
        }
        let (above, is_below) = key.key_word(self.word).overflowing_sub(self.low);
        let inner = (self.last - self.first - 1) as u64;
        let slot = self.first + 1 + (above >> self.shift).min(inner) as usize;
        select_unpredictable(is_below, self.first, slot)
    }

    /// [`Node::slot`] of each of `keys`, for a node that looks at the first word.
    #[inline(always)]
    fn slots(&self, keys: &[E; STEP]) -> [u64; STEP] {
        let words = Vector::from_array(keys.each_ref().map(|key| key.word(0)));
        let (first, low) = (self.first as u64, Vector::splat(self.low));
        let inner = Vector::splat((self.last - self.first - 1) as u64);
        let above = (words - low) >> Vector::splat(self.shift as u64);
        let slots = Vector::splat(first + 1) + above.simd_min(inner);
        let is_below = words.simd_lt(low);
        is_below.select(Vector::splat(first), slots).to_array()
    }
}

/// The ranges, whose numbers count up from 0 in the order of their keys.
pub struct Ranges<E> {
    nodes: AcVec<Node<E>>,
    /// The slots of all nodes: the number of a range, or a mark and an index.
    slots: AcVec<u32>,
    /// Each pivot with the range of the keys before it. The next one is its own, and the one
    /// after that has the keys after it.
    pivots: AcVec<(E, u32)>,
    /// Which ranges have one key at most.
    has_one_key: AcVec<bool>,
}

/// The range that takes the next keys of the sample.
#[derive(Default)]
struct Open {
    /// The rows of the sample that it has.
    rows: usize,
    /// Whether a slot or a pivot refers to it.
    is_used: bool,
}

impl<E: Entry> Ranges<E> {
    /// Cuts the keys into ranges of about `rows` rows of `sample`, whose keys are in order.
    pub fn new(sample: &[E], rows: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut ranges = Self {
            nodes: AcVec::new_in(allocator.clone()),
            slots: AcVec::new_in(allocator.clone()),
            pivots: AcVec::new_in(allocator.clone()),
            has_one_key: AcVec::new_in(allocator.clone()),
        };
        let mut open = Open::default();
        ranges.add_node(sample, rows.max(1), 0, &mut open)?;
        ranges.end_range(&mut open, false)?;
        // a range takes a part of the sample, or a slot
        if ranges.count() > u16::MAX as usize {
            return Err(KernelError::invalid("a sort of too many ranges"));
        }
        Ok(ranges)
    }

    pub fn count(&self) -> usize {
        self.has_one_key.len()
    }

    /// Whether all rows of the range `range` have the same key.
    pub fn has_one_key(&self, range: usize) -> bool {
        self.has_one_key[range]
    }

    /// The range of `key`.
    #[inline(always)]
    pub fn of(&self, key: &E) -> usize {
        let mut node = &self.nodes[0];
        loop {
            let at = node.slot(key);
            let slot = self.slots[at];
            let index = (slot & !(NODE | PIVOT)) as usize;
            if slot & NODE != 0 {
                node = &self.nodes[index];
            } else if slot & PIVOT != 0 {
                let (pivot, first) = &self.pivots[index];
                let is_inner = at != node.first && at != node.last;
                let order = key.compare_from(pivot, if is_inner { node.word } else { 0 });
                return (*first as i32 + 1 + order as i32) as usize;
            } else {
                return index;
            }
        }
    }

    /// Writes the ranges of `keys` to `ranges`, of the same size.
    pub fn find(&self, tier: Tier, keys: &[E], ranges: &mut [u16]) {
        assert_eq!(keys.len(), ranges.len());
        let has_one_step = self.nodes.len() == 1 && self.nodes[0].word == 0;
        if has_one_step {
            dispatch(tier, FindByWord { table: self, keys, ranges });
            return;
        }
        for (at, (range, key)) in ranges.iter_mut().zip(keys).enumerate() {
            if let Some(ahead) = keys.get(at + TAILS_AHEAD).filter(|_| E::HAS_TAIL) {
                ahead.prefetch(E::WORDS * 64);
            }
            *range = self.of(key) as u16;
        }
    }

    /// [`Ranges::find`] for one node that looks at the first word.
    #[inline(always)]
    fn find_by_word(&self, keys: &[E], ranges: &mut [u16]) {
        let node = &self.nodes[0];
        let (key_steps, last_keys) = keys.as_chunks::<STEP>();
        let (range_steps, last_ranges) = ranges.as_chunks_mut::<STEP>();
        for (keys, ranges) in key_steps.iter().zip(range_steps) {
            let slots = node.slots(keys);
            // SAFETY: a node has all slots from its first to its last one, which these are.
            let slots = slots.map(|slot| unsafe { *self.slots.get_unchecked(slot as usize) });
            let slots = Vector::from_array(slots);
            *ranges = slots.cast().to_array();
            if self.pivots.is_empty() || (slots & Vector::splat(PIVOT)).reduce_or() == 0 {
                continue;
            }
            for ((range, key), slot) in ranges.iter_mut().zip(keys).zip(slots.to_array()) {
                let has_pivot = slot & PIVOT != 0;
                if E::HAS_TAIL {
                    // Variable keys avoid reading tails for non-pivot lanes.
                    if has_pivot {
                        let (pivot, first) = &self.pivots[(slot & !PIVOT) as usize];
                        let order = key.compare_from(pivot, 0);
                        *range = (*first as i32 + 1 + order as i32) as u16;
                    }
                } else {
                    // Fixed keys compare branchlessly against a pivot (index 0 when non-pivot).
                    let index = select_unpredictable(has_pivot, slot & !PIVOT, 0);
                    let (pivot, first) = &self.pivots[index as usize];
                    let side = pivot.is_at_most(key) as u32 + !key.is_at_most(pivot) as u32;
                    *range = select_unpredictable(has_pivot, first + side, slot) as u16;
                }
            }
        }
        for (range, key) in last_ranges.iter_mut().zip(last_keys) {
            *range = self.of(key) as u16;
        }
    }
}

struct FindByWord<'a, E> {
    table: &'a Ranges<E>,
    keys: &'a [E],
    ranges: &'a mut [u16],
}

impl<E: Entry> SimdTask for FindByWord<'_, E> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        self.table.find_by_word(self.keys, self.ranges);
    }
}

impl<E: Entry> Ranges<E> {
    /// Adds a node for the keys of `sample`, whose first ones go to the open range, and
    /// returns its index. The open range takes the last ones.
    fn add_node(
        &mut self,
        sample: &[E],
        rows: usize,
        depth: u32,
        open: &mut Open,
    ) -> KernelResult<u32> {
        let (Some(&key), Some(last)) = (sample.first(), sample.last()) else {
            return Err(KernelError::invalid("ranges of no keys"));
        };
        let mut word = key.common_bits(last) / 64;
        if !E::HAS_TAIL {
            // the keys may all be equal
            word = word.min(E::WORDS - 1);
        }
        // the slots divide what all but the lowest and the highest keys have, so that a few
        // that lie far apart do not leave the others one slot
        let cut = if sample.len() > 2 * rows { rows } else { 0 };
        let low = sample[cut].key_word(word);
        let width = sample[sample.len() - 1 - cut].key_word(word) - low;
        let wanted = sample.len().div_ceil(rows) * SLOTS_PER_RANGE;
        let bits = wanted
            .next_power_of_two()
            .ilog2()
            .clamp(MIN_SLOT_BITS, MAX_SLOT_BITS);
        let mut shift = (u64::BITS - width.leading_zeros()).saturating_sub(bits);
        if width >> shift > (1 << bits) - 3 {
            shift += 1;
        }
        let (first, index) = (self.slots.len(), self.nodes.len());
        let last = first + (1 << bits) - 1;
        self.slots.resize(last + 1, 0)?;
        self.nodes
            .push(Node { word, key, low, shift, first, last })?;

        // the slots before it have their ranges
        let mut next = first;
        let mut rest = sample;
        while let Some(key) = rest.first() {
            let node = &self.nodes[index];
            let slot = node.slot(key);
            let count = rest.iter().take_while(|key| node.slot(key) == slot).count();
            let (keys, others) = rest.split_at(count);
            rest = others;
            // a key that has most rows has the one in the middle
            let key = keys[count / 2];
            let mut equal = 0..0;
            if 4 * count > rows {
                equal.start = keys.partition_point(|other| !key.is_at_most(other));
                equal.end = keys.partition_point(|other| other.is_at_most(&key));
            }
            // those on each side of a pivot are a range at most
            let others = equal.start.max(count - equal.end);
            let is_pivot =
                4 * equal.len() > rows && 2 * equal.len() > count && 2 * others <= 3 * rows;
            let is_node = !is_pivot && 2 * count > 3 * rows && depth < MAX_DEPTH;
            if open.rows > 0 && (is_pivot || is_node || 2 * (open.rows + count) > 3 * rows) {
                self.fill(next..slot, open);
                self.end_range(open, false)?;
                next = slot;
            }
            let is_inner = slot != first && slot != last;
            if is_pivot && !E::HAS_TAIL && word + 1 == E::WORDS && shift == 0 && is_inner {
                // the slot has no other key. The slots before it may
                self.fill(next..slot, open);
                if open.is_used {
                    self.end_range(open, false)?;
                }
                self.fill(slot..slot + 1, open);
                self.end_range(open, true)?;
            } else if is_pivot {
                self.fill(next..slot, open);
                self.slots[slot] = PIVOT | self.pivots.len() as u32;
                self.pivots.push((key, self.count() as u32))?;
                self.end_range(open, false)?;
                self.end_range(open, true)?;
                *open = Open { rows: count - equal.end, is_used: true };
            } else if is_node {
                self.fill(next..slot, open);
                self.slots[slot] = NODE | self.add_node(keys, rows, depth + 1, open)?;
            } else {
                self.fill(next..slot + 1, open);
                open.rows += count;
                if open.rows >= rows {
                    self.end_range(open, false)?;
                }
            }
            next = slot + 1;
        }
        self.fill(next..last + 1, open);
        Ok(index as u32)
    }

    /// Has the open range take the keys of `slots`.
    fn fill(&mut self, slots: Range<usize>, open: &mut Open) {
        open.is_used |= !slots.is_empty();
        let range = self.count() as u32;
        self.slots[slots].fill(range);
    }

    /// Ends the open range, and opens the next one.
    fn end_range(&mut self, open: &mut Open, has_one_key: bool) -> KernelResult<()> {
        *open = Open::default();
        Ok(self.has_one_key.push(has_one_key)?)
    }
}
