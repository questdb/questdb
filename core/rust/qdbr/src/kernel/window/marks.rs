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

//! Marked positions: the first of each partition, the first of each group of peers, the
//! values that are not NULL.
//!
//! A bit per position tells the marks, backed by a 3-level O(1) hierarchical bitset:
//!
//! - Level 0 (`bits`): 1 bit per row (`TASK_WORDS` `u64` words per task: 1024 in prod, 4 in test).
//! - Level 1 (`summary`): 1 bit per `u64` word of `bits` (`SUMMARY_WORDS` `u64` words per task:
//!   16 in prod, 1 in test).
//! - Level 2 (`task_mask`): 1 `u16` per task summarizing non-zero `summary` words.
//! - Level 3 (`before` / `last` / `next`): per-task totals and cross-task jump tables computed
//!   in [`Marks::link`].
//!
//! [`Marks::next`] and [`Marks::last_before`] resolve in O(1) (3-9 instructions, zero loops)
//! regardless of how many consecutive zeros separate two marks.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::window::memory::Shared;
use crate::kernel::window::{task_positions, tasks_of, Run, TASK};
use std::ops::Range;

const WORD: usize = 64;
pub(crate) const TASK_WORDS: usize = TASK / WORD;
pub(crate) const SUMMARY_WORDS: usize = TASK_WORDS.div_ceil(WORD);
const _: () = assert!(SUMMARY_WORDS <= u16::BITS as usize);

/// The bits of the first `count` positions of a word, 1 to 64.
#[inline(always)]
pub fn every(count: usize) -> u64 {
    u64::MAX >> (WORD - count)
}

/// A bit for each of up to 64 `flags`, that of the first in the lowest.
#[inline(always)]
pub fn bits_of(flags: impl Iterator<Item = bool>) -> u64 {
    flags
        .enumerate()
        .fold(0, |bits, (index, flag)| bits | (flag as u64) << index)
}

/// No position.
pub const NONE: usize = usize::MAX;

pub struct Marks {
    len: usize,
    bits: Shared<u64>,
    /// Level-1 summary: `SUMMARY_WORDS` words per task; bit `(w % 64)` of word `(w / 64)` is 1
    /// iff `bits[task * TASK_WORDS + w] != 0`.
    summary: Shared<u64>,
    /// Level-2 summary: 1 `u16` per task; bit `g` is 1 iff `summary[task * SUMMARY_WORDS + g] != 0`.
    task_mask: Shared<u16>,
    /// Per-task popcount populated during parallel marking so [`Marks::link`] runs in O(tasks).
    task_counts: Shared<u32>,
    /// By task, and one more for the end: the marks before its first position.
    before: AcVec<usize>,
    /// By task, and one more for the end: the last mark before its first position.
    last: AcVec<usize>,
    /// By task, and one more for the end: the first mark from its first position on.
    next: AcVec<usize>,
}

impl Marks {
    pub fn new(len: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let tasks = tasks_of(len);
        let slots = tasks + 1;
        let by_task = |none| {
            let mut slot = AcVec::new_in(allocator.clone());
            slot.resize(slots, none).map(|()| slot)
        };
        Ok(Self {
            len,
            bits: Shared::new(len.div_ceil(WORD), allocator)?,
            summary: Shared::new(tasks * SUMMARY_WORDS, allocator)?,
            task_mask: Shared::new(tasks, allocator)?,
            task_counts: Shared::new(tasks, allocator)?,
            before: by_task(0)?,
            last: by_task(NONE)?,
            next: by_task(NONE)?,
        })
    }

    /// The marks of `positions`, all smaller than `len`.
    pub fn of(
        len: usize,
        positions: impl Iterator<Item = usize>,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut marks = Self::new(len, allocator)?;
        let total_words = len.div_ceil(WORD);
        // SAFETY: nothing else has the marks yet.
        let bits = unsafe { marks.bits.write(0..total_words) }?;
        bits.fill(0);
        for position in positions {
            bits[position / WORD] |= 1 << (position % WORD);
        }
        let tasks = tasks_of(len);
        // SAFETY: nothing else has the marks yet.
        let summary = unsafe { marks.summary.write(0..tasks * SUMMARY_WORDS) }?;
        // SAFETY: nothing else has the marks yet.
        let task_mask = unsafe { marks.task_mask.write(0..tasks) }?;
        // SAFETY: nothing else has the marks yet.
        let task_counts = unsafe { marks.task_counts.write(0..tasks) }?;
        for (task, words) in bits.chunks(TASK_WORDS).enumerate() {
            let mut sum_buf = [0u64; SUMMARY_WORDS];
            let mut tcount = 0u32;
            for (w_idx, &word) in words.iter().enumerate() {
                tcount += word.count_ones();
                sum_buf[w_idx / WORD] |= u64::from(word != 0) << (w_idx % WORD);
            }
            let mut tmask = 0u16;
            for (g, &s) in sum_buf.iter().enumerate() {
                summary[task * SUMMARY_WORDS + g] = s;
                tmask |= u16::from(s != 0) << g;
            }
            task_mask[task] = tmask;
            task_counts[task] = tcount;
        }
        marks.link();
        Ok(marks)
    }

    /// Writes the marks of the positions of task `task`, 64 at a time: `word` makes those of the
    /// positions it takes, that of the first in the lowest bit.
    ///
    /// # Safety
    /// Nothing else uses the marks but calls for other tasks.
    #[inline(always)]
    pub unsafe fn mark(
        &self,
        task: usize,
        mut word: impl FnMut(Range<usize>) -> u64,
    ) -> KernelResult<()> {
        let positions = task_positions(task, self.len);
        let words = task * TASK_WORDS..positions.end.div_ceil(WORD);
        // SAFETY: no two tasks share a word; the rest is the caller's.
        let words = unsafe { self.bits.write(words) }?;
        let mut sum_buf = [0u64; SUMMARY_WORDS];
        let mut tcount = 0u32;
        for (w_idx, (first, bits)) in positions.clone().step_by(WORD).zip(words).enumerate() {
            let count = WORD.min(positions.end - first);
            let value = word(first..first + count) & every(count);
            *bits = value;
            tcount += value.count_ones();
            sum_buf[w_idx / WORD] |= u64::from(value != 0) << (w_idx % WORD);
        }
        // SAFETY: no two tasks share summary, task_mask, or task_counts slots.
        let sum_slice = unsafe {
            self.summary
                .write(task * SUMMARY_WORDS..(task + 1) * SUMMARY_WORDS)
        }?;
        let mut tmask = 0u16;
        for (g, (dst, &s)) in sum_slice.iter_mut().zip(&sum_buf).enumerate() {
            *dst = s;
            tmask |= u16::from(s != 0) << g;
        }
        // SAFETY: `task` owns `task_mask[task]` and `task_counts[task]`.
        unsafe {
            self.task_mask.put(task, tmask);
            self.task_counts.put(task, tcount);
        }
        Ok(())
    }

    /// Exposes the raw 64-bit word slice for `task` so tier-dispatched SIMD callers can populate
    /// marks directly inside `#[target_feature]` functions without capturing `Simd` in a closure.
    /// Call [`Self::finish_task_summary`] immediately after populating the words.
    ///
    /// # Safety
    /// Nothing else uses the marks except concurrent calls for other tasks.
    #[allow(clippy::mut_from_ref)]
    #[inline(always)]
    pub unsafe fn task_words_mut(&self, task: usize) -> KernelResult<&mut [u64]> {
        let positions = task_positions(task, self.len);
        let words = task * TASK_WORDS..positions.end.div_ceil(WORD);
        // SAFETY: no two tasks share a word; the rest is the caller's.
        unsafe { self.bits.write(words) }
    }

    /// Publishes Level-1 (`summary`), Level-2 (`task_mask`), and per-task popcount
    /// (`task_counts`) for `task` after writing its Level-0 words via [`Self::task_words_mut`].
    ///
    /// # Safety
    /// Nothing else writes `task`'s summary, task_mask, or task_counts slots.
    #[inline(always)]
    pub unsafe fn finish_task_summary(
        &self,
        task: usize,
        sum_buf: &[u64; SUMMARY_WORDS],
        task_count: u32,
    ) -> KernelResult<()> {
        // SAFETY: no two tasks share summary, task_mask, or task_counts slots.
        let sum_slice = unsafe {
            self.summary
                .write(task * SUMMARY_WORDS..(task + 1) * SUMMARY_WORDS)
        }?;
        let mut tmask = 0u16;
        for (g, (dst, &s)) in sum_slice.iter_mut().zip(sum_buf).enumerate() {
            *dst = s;
            tmask |= u16::from(s != 0) << g;
        }
        // SAFETY: `task` owns `task_mask[task]` and `task_counts[task]`.
        unsafe {
            self.task_mask.put(task, tmask);
            self.task_counts.put(task, task_count);
        }
        Ok(())
    }

    /// Adds up what the tasks have of each other, once all of them marked their positions, in
    /// O(tasks) time using per-task popcounts recorded during marking.
    pub fn link(&mut self) {
        // SAFETY: every task wrote its words, summary, task_mask, and task_counts, and none does any more.
        let bits = unsafe { self.bits.read() };
        let summary = unsafe { self.summary.read() };
        let task_mask = unsafe { self.task_mask.read() };
        let task_counts = unsafe { self.task_counts.read() };
        let tasks = task_mask.len();
        let mut count = 0;
        let mut last = NONE;
        for task in 0..tasks {
            count += task_counts[task] as usize;
            let tmask = task_mask[task];
            if tmask != 0 {
                let g = (u16::BITS - 1 - tmask.leading_zeros()) as usize;
                let s = summary[task * SUMMARY_WORDS + g];
                let w_in_task = g * WORD + (WORD - 1 - s.leading_zeros() as usize);
                let word = bits[task * TASK_WORDS + w_in_task];
                last = task * TASK + w_in_task * WORD + word.ilog2() as usize;
            }
            self.before[task + 1] = count;
            self.last[task + 1] = last;
        }
        let mut next = NONE;
        for task in (0..tasks).rev() {
            let tmask = task_mask[task];
            if tmask != 0 {
                let g = tmask.trailing_zeros() as usize;
                let s = summary[task * SUMMARY_WORDS + g];
                let w_in_task = g * WORD + s.trailing_zeros() as usize;
                let word = bits[task * TASK_WORDS + w_in_task];
                next = task * TASK + w_in_task * WORD + word.trailing_zeros() as usize;
            }
            self.next[task] = next;
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether some task starts between two marks.
    pub fn is_split(&self) -> bool {
        (1..tasks_of(self.len)).any(|task| !self.is_marked(task * TASK))
    }

    /// Whether `len` positions in a row, from a multiple of `len` on, have no mark: whether
    /// two marks are as far apart, roughly.
    pub fn has_gap(&self, len: usize) -> bool {
        let words = (len / WORD).max(1);
        let mut chunks = self.bits().chunks_exact(words);
        chunks.any(|bits| bits.iter().all(|&word| word == 0))
    }

    #[inline(always)]
    fn bits(&self) -> &[u64] {
        // SAFETY: `link` ended the stage that wrote the bits, as all but `mark` ask for.
        unsafe { self.bits.read() }
    }

    #[inline(always)]
    fn summary(&self) -> &[u64] {
        // SAFETY: `link` ended the stage that wrote the summaries.
        unsafe { self.summary.read() }
    }

    #[inline(always)]
    fn task_mask(&self) -> &[u16] {
        // SAFETY: `link` ended the stage that wrote the task masks.
        unsafe { self.task_mask.read() }
    }

    #[inline(always)]
    pub fn is_marked(&self, position: usize) -> bool {
        self.bits()[position / WORD] >> (position % WORD) & 1 != 0
    }

    /// The bits of the 64 positions from `64 * word` on.
    #[inline(always)]
    pub fn word(&self, word: usize) -> u64 {
        self.bits()[word]
    }

    /// The 8 bits of positions `position..position + 8` (bits past `self.len` are 0).
    #[inline(always)]
    pub fn byte_at(&self, position: usize) -> u8 {
        let bits = self.bits();
        let w = position / WORD;
        let off = position % WORD;
        let lo = bits[w] >> off;
        if off <= WORD - 8 {
            lo as u8
        } else {
            let hi = bits.get(w + 1).copied().unwrap_or(0);
            (lo | (hi << (WORD - off))) as u8
        }
    }

    /// The bits of the 64 positions from `position` on.
    #[inline(always)]
    pub fn word_from(&self, position: usize) -> u64 {
        let (word, shift) = (position / WORD, position % WORD);
        let bits = self.bits();
        let next = bits
            .get(word + 1)
            .map_or(0, |next| next << 1 << (WORD - 1 - shift));
        bits[word] >> shift | next
    }

    /// The marks before `position`, which is at most the number of positions.
    #[inline(always)]
    pub fn count_before(&self, position: usize) -> usize {
        let task = position / TASK;
        let words = &self.bits()[task * TASK_WORDS..position / WORD];
        let whole = words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum::<usize>();
        let rest = position % WORD;
        let part = if rest == 0 {
            0
        } else {
            (self.bits()[position / WORD] & ((1 << rest) - 1)).count_ones() as usize
        };
        self.before[task] + whole + part
    }

    /// The first mark from `position` on, or [`NONE`]. Resolves in O(1) with zero loops.
    #[inline(always)]
    pub fn next(&self, position: usize) -> usize {
        next_in_hierarchy::<TASK_WORDS, SUMMARY_WORDS>(
            self.len,
            self.bits(),
            self.summary(),
            self.task_mask(),
            &self.next,
            position,
        )
    }

    /// The last mark before `position`, or [`NONE`]. Resolves in O(1) with zero loops.
    #[inline(always)]
    pub fn last_before(&self, position: usize) -> usize {
        last_before_in_hierarchy::<TASK_WORDS, SUMMARY_WORDS>(
            self.len,
            self.bits(),
            self.summary(),
            self.task_mask(),
            &self.last,
            position,
        )
    }

    /// The last mark at `positions`.
    #[inline(always)]
    pub fn last_in(&self, positions: Range<usize>) -> Option<usize> {
        if positions.is_empty() {
            return None;
        }
        let pos = self.last_before(positions.end);
        (pos != NONE && pos >= positions.start).then_some(pos)
    }

    /// The position of mark `number`, counted from 0, or [`NONE`].
    pub fn position_of(&self, number: usize) -> usize {
        let task = self.before.partition_point(|&before| before <= number);
        if task == 0 || task == self.before.len() {
            return NONE;
        }
        let task = task - 1;
        let mut left = number - self.before[task];
        for (index, &word) in self.bits().iter().enumerate().skip(task * TASK_WORDS) {
            let count = word.count_ones() as usize;
            if left < count {
                let word = (0..left).fold(word, |word, _| word & (word - 1));
                return index * WORD + word.trailing_zeros() as usize;
            }
            left -= count;
        }
        NONE
    }

    /// Iterates over the part in `positions`, of one task, of each partition that starts at a
    /// mark without invoking a closure (preserving `#[target_feature]` inlining for SIMD loops).
    #[inline(always)]
    pub fn runs(&self, positions: Range<usize>) -> Runs<'_> {
        let lo = positions.start;
        let start = if lo < positions.end {
            self.last_before(lo + 1)
        } else {
            0
        };
        Runs { marks: self, lo, end: positions.end, start }
    }

    /// Calls `f` with the part in `positions`, of one task, of each partition that starts
    /// at a mark.
    #[inline(always)]
    pub fn for_each_run(
        &self,
        positions: Range<usize>,
        mut f: impl FnMut(Run) -> KernelResult<()>,
    ) -> KernelResult<()> {
        for run in self.runs(positions) {
            f(run)?;
        }
        Ok(())
    }
}

/// Zero-allocation iterator over partition runs intersecting a piece.
pub struct Runs<'a> {
    marks: &'a Marks,
    lo: usize,
    end: usize,
    start: usize,
}

impl Iterator for Runs<'_> {
    type Item = Run;

    #[inline(always)]
    fn next(&mut self) -> Option<Run> {
        if self.lo >= self.end {
            return None;
        }
        let part_end = self.marks.next(self.lo + 1).min(self.marks.len);
        let hi = part_end.min(self.end);
        let run = Run { start: self.start, end: part_end, lo: self.lo, hi };
        self.start = part_end;
        self.lo = hi;
        Some(run)
    }
}

/// Const-generic 3-level hierarchical forward mark lookup, parameterized over `TW` (words per
/// task) and `SW` (summary words per task) so unit tests directly cover Level-2 `task_mask`
/// (`SW > 1`) even when `cfg!(test)` uses small `TASK`.
#[inline(always)]
pub(crate) fn next_in_hierarchy<const TW: usize, const SW: usize>(
    len: usize,
    bits: &[u64],
    summary: &[u64],
    task_mask: &[u16],
    next_by_task: &[usize],
    position: usize,
) -> usize {
    const {
        assert!(SW <= u16::BITS as usize);
    }
    if position >= len {
        return NONE;
    }
    let w = position / WORD;
    let bit = position % WORD;
    // Level 0: remaining bits in the current 64-bit word.
    let masked = bits[w] >> bit;
    if masked != 0 {
        return position + masked.trailing_zeros() as usize;
    }
    let task = w / TW;
    let w_in_task = w % TW;
    let g = w_in_task / WORD;
    let bit_in_g = w_in_task % WORD;
    // Level 1: remaining words in the current 64-word summary group.
    if bit_in_g < WORD - 1 {
        let rem_sum = summary[task * SW + g] & (!0u64 << (bit_in_g + 1));
        if rem_sum != 0 {
            let w2 = task * TW + g * WORD + rem_sum.trailing_zeros() as usize;
            return w2 * WORD + bits[w2].trailing_zeros() as usize;
        }
    }
    // Level 2: remaining summary groups in this task.
    if SW > 1 && g + 1 < SW {
        let rem_task = task_mask[task] & (!0u16 << (g + 1));
        if rem_task != 0 {
            let g2 = rem_task.trailing_zeros() as usize;
            let w2 = task * TW + g2 * WORD + summary[task * SW + g2].trailing_zeros() as usize;
            return w2 * WORD + bits[w2].trailing_zeros() as usize;
        }
    }
    // Level 3: first mark in any subsequent task.
    next_by_task[task + 1]
}

/// Const-generic 3-level hierarchical backward mark lookup matching [`next_in_hierarchy`].
#[inline(always)]
pub(crate) fn last_before_in_hierarchy<const TW: usize, const SW: usize>(
    len: usize,
    bits: &[u64],
    summary: &[u64],
    task_mask: &[u16],
    last_by_task: &[usize],
    position: usize,
) -> usize {
    const {
        assert!(SW <= u16::BITS as usize);
    }
    let Some(pos) = position.min(len).checked_sub(1) else {
        return NONE;
    };
    let w = pos / WORD;
    let bit = pos % WORD;
    // Level 0: bits [0..=bit] in word w.
    let masked = bits[w] & (!0u64 >> (WORD - 1 - bit));
    if masked != 0 {
        return w * WORD + (WORD - 1 - masked.leading_zeros() as usize);
    }
    let task = w / TW;
    let w_in_task = w % TW;
    let g = w_in_task / WORD;
    let bit_in_g = w_in_task % WORD;
    // Level 1: earlier words [0..bit_in_g) in the current 64-word summary group.
    if bit_in_g > 0 {
        let rem_sum = summary[task * SW + g] & ((1u64 << bit_in_g) - 1);
        if rem_sum != 0 {
            let w2 = task * TW + g * WORD + (WORD - 1 - rem_sum.leading_zeros() as usize);
            return w2 * WORD + (WORD - 1 - bits[w2].leading_zeros() as usize);
        }
    }
    // Level 2: earlier summary groups [0..g) in this task.
    if SW > 1 && g > 0 {
        let rem_task = task_mask[task] & ((1u16 << g) - 1);
        if rem_task != 0 {
            let g2 = (u16::BITS - 1 - rem_task.leading_zeros()) as usize;
            let w2 = task * TW
                + g2 * WORD
                + (WORD - 1 - summary[task * SW + g2].leading_zeros() as usize);
            return w2 * WORD + (WORD - 1 - bits[w2].leading_zeros() as usize);
        }
    }
    // Level 3: last mark in any prior task.
    last_by_task[task]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn marks_link_uses_per_task_popcounts_across_mark_of_and_task_words() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let len = 4 * TASK + 37;
        // Include empty tasks (task 1), dense task (task 2), boundary bits, and partial final task.
        let mut expected = vec![false; len];
        for pos in [
            0,
            63,
            64,
            TASK - 1,
            2 * TASK,
            2 * TASK + 1,
            2 * TASK + 127,
            2 * TASK + 128,
            3 * TASK + 5,
            len - 1,
        ] {
            expected[pos] = true;
        }

        // Path 1: `Marks::of`
        let m_of = Marks::of(
            len,
            expected
                .iter()
                .enumerate()
                .filter_map(|(i, &b)| b.then_some(i)),
            &alloc,
        )
        .unwrap();

        // Path 2: `Marks::mark`
        let mut m_mark = Marks::new(len, &alloc).unwrap();
        for task in 0..tasks_of(len) {
            unsafe {
                m_mark
                    .mark(task, |range| bits_of(range.map(|p| expected[p])))
                    .unwrap();
            }
        }
        m_mark.link();

        // Path 3: `task_words_mut` + `finish_task_summary`
        let mut m_raw = Marks::new(len, &alloc).unwrap();
        for task in 0..tasks_of(len) {
            let positions = task_positions(task, len);
            let words = unsafe { m_raw.task_words_mut(task) }.unwrap();
            let mut sum_buf = [0u64; SUMMARY_WORDS];
            let mut tcount = 0u32;
            for (w_idx, first) in positions.clone().step_by(WORD).enumerate() {
                let end = (first + WORD).min(positions.end);
                let w = bits_of((first..end).map(|p| expected[p]));
                words[w_idx] = w;
                tcount += w.count_ones();
                if w != 0 {
                    sum_buf[w_idx / WORD] |= 1u64 << (w_idx % WORD);
                }
            }
            unsafe { m_raw.finish_task_summary(task, &sum_buf, tcount) }.unwrap();
        }
        m_raw.link();

        let mut running = 0usize;
        for (pos, &exp) in expected.iter().enumerate() {
            assert_eq!(m_of.count_before(pos), running);
            assert_eq!(m_mark.count_before(pos), running);
            assert_eq!(m_raw.count_before(pos), running);
            assert_eq!(m_of.next(pos), m_mark.next(pos));
            assert_eq!(m_of.next(pos), m_raw.next(pos));
            assert_eq!(m_of.last_before(pos), m_mark.last_before(pos));
            assert_eq!(m_of.last_before(pos), m_raw.last_before(pos));
            running += exp as usize;
        }
        assert_eq!(m_of.count_before(len), running);
        assert_eq!(m_mark.count_before(len), running);
        assert_eq!(m_raw.count_before(len), running);
    }
}
