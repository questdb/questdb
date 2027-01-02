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

//! The merge of sorted runs into the order of their rows: of the pieces of a range that each
//! come in order, of the stretches of a run, and of the inputs of a merge of streams, of which
//! [`split`] finds how many rows of each go before a rank.
//!
//! [`merge`] copies the rows of a run for as long as they go before those of every
//! other run. Where the runs overlap it takes a block of rows, a few hundred of
//! each run, which it merges in pairs of runs, then in pairs of what came out. A
//! merge of two has no branch that the data decides and works from both ends at
//! once, on two chains of instructions that do not wait for each other.
//!
//! # Measurements
//!
//! Nanoseconds per row of a million rows on an Apple M4 Pro, the lowest of five runs,
//! against a tournament, a tree of the runs in which the next row plays the winners of
//! the matches on its way up:
//!
//! | keys                            | 2 runs     | 10 runs     | 40 runs     |
//! |---------------------------------|------------|-------------|-------------|
//! | a word, random                  | 1.6 (5.0)  | 6.3 (8.3)   | 10.5 (12.5) |
//! | two words, random               | 2.0        | 7.6 (8.8)   |             |
//! | four words, random              | 6.0 (7.9)  | 22.6 (19.8) |             |
//! | texts of digits, random         | 3.0 (5.7)  | 8.4 (9.0)   | 10.9 (12.2) |
//! | texts of digits, 10,000 of them | 4.7        | 36 (31)     | 54 (31)     |
//! | texts of letters, 10,000        |            | 28.5 (40.6) | 37.5 (52)   |
//!
//! The tournament, in brackets, wins only where many runs share long keys, whose ties
//! both read from the memory of the texts. Merging whole entries instead of [`Item`]s
//! takes 62 to 97 ns for texts that begin alike, against 10 to 17.
//!
//! A merge of two takes 15 instructions and 5 cycles per row on x86 (llvm-mca, Zen 3). A
//! network of vectors that merges 2 items at a time with AVX2, or 4 with AVX-512, takes 18.5
//! and 17 instructions, and 9.5 and 15 cycles, as each step waits for the one before: an
//! item is a pair of words, and x86 compares pairs in 4 instructions and more. A vector of
//! NEON holds one item.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::sort::entry::{Entry, TAILS_AHEAD};
use crate::kernel::sort::take_most;
use std::hint::select_unpredictable;
use std::mem::{swap, take};

/// The rows of a run that go before those of every other one from which on the
/// merge copies them.
const MIN_STRETCH: usize = 32;
/// The most rows of a run in a block, and of a block of many runs, which stays in
/// the caches near the core.
const BLOCK_RUN_ROWS: usize = 512;
const BLOCK_ROWS: usize = 1 << 15;
/// The rows of a run in a block when the memory limit leaves no room for more.
const MIN_BLOCK_RUN_ROWS: usize = 2;
/// The steps from both ends that a merge of two takes at once at least.
const MIN_STEPS: usize = 4;

/// Moves `cuts`, one position per run, on to the entries that go before
/// `rank`: `rank` entries in all, before which no other entry goes. The cuts
/// are 0 or those of a lower rank, and `rank` is at most the number of entries.
/// `ends` and `middles` are room for a position per run.
pub fn split<E: Entry>(
    runs: &[&[E]],
    rank: usize,
    cuts: &mut [usize],
    ends: &mut [usize],
    middles: &mut [usize],
) {
    // the entries before the rank end between the cuts and the ends
    let mut before: usize = cuts.iter().sum();
    let mut between = 0;
    for (run, (cut, end)) in runs.iter().zip(cuts.iter().zip(ends.iter_mut())) {
        *end = run.len().min(cut + (rank - before));
        between += *end - cut;
    }
    while before < rank && before + between > rank {
        // the middle of the widest gap narrows all of them
        let widest = (0..runs.len())
            .max_by_key(|&at| ends[at] - cuts[at])
            .unwrap_or(0);
        let pivot = cuts[widest] + (ends[widest] - cuts[widest]) / 2;
        let entry = &runs[widest][pivot];
        let mut lower = 0;
        for (at, run) in runs.iter().enumerate() {
            middles[at] = if at == widest {
                pivot
            } else {
                cuts[at] + run[cuts[at]..ends[at]].partition_point(|other| other.is_before(entry))
            };
            lower += middles[at] - cuts[at];
        }
        if before + lower < rank {
            middles[widest] += 1;
            cuts.copy_from_slice(middles);
            before += lower + 1;
            between -= lower + 1;
        } else {
            ends.copy_from_slice(middles);
            between = lower;
        }
    }
    if before < rank {
        cuts.copy_from_slice(ends);
    }
}

/// The memory of a merge.
pub struct Room {
    items: AcVec<Item>,
    /// Where the runs of the block end in its items.
    ends: AcVec<usize>,
}

impl Renew for Room {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.items, &mut self.ends], excess);
    }
}

impl Room {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            items: AcVec::new_in(allocator.clone()),
            ends: AcVec::new_in(allocator),
        }
    }

    /// The bytes held by the merge buffers.
    pub fn allocated(&self) -> usize {
        self.items.capacity() * size_of::<Item>() + self.ends.capacity() * size_of::<usize>()
    }

    /// Makes room for the blocks of a merge of `runs` runs into `total` rows, and returns how
    /// many rows of each run fit.
    fn reserve(&mut self, runs: usize, total: usize) -> KernelResult<usize> {
        self.ends.resize(runs, 0)?;
        let rows = (BLOCK_ROWS.min(total) / runs).min(BLOCK_RUN_ROWS);
        take_most(rows, MIN_BLOCK_RUN_ROWS, |rows| {
            if self.items.len() < 2 * runs * rows {
                self.items.resize_with(2 * runs * rows, Item::default)?;
            }
            Ok(rows)
        })
    }
}

/// An entry in a block. The entry of a key of one word is what the item holds: the
/// word and the reference of the row. Of any other the item holds the 64 bits of
/// the key from the first one in which the merged keys differ, which decide most
/// comparisons, and the address.
#[derive(Copy, Clone, Default)]
struct Item {
    word: u64,
    entry: u64,
}

impl Item {
    /// The entry at the address of the item.
    ///
    /// # Safety
    /// The item holds the address of an entry that outlives what this returns.
    #[inline(always)]
    unsafe fn entry<'a, E>(&self) -> &'a E {
        unsafe { &*(self.entry as *const E) }
    }

    /// `a` when `is_a`, or else `b`, without a branch.
    #[inline(always)]
    fn select(is_a: bool, a: Self, b: Self) -> Self {
        Self {
            word: select_unpredictable(is_a, a.word, b.word),
            entry: select_unpredictable(is_a, a.entry, b.entry),
        }
    }
}

/// Whether the entry of `a` goes before that of `b`, for two items of the same word.
/// Apart from the loop of the merge, which has no registers left for it.
///
/// # Safety
/// As for [`Item::entry`].
#[inline(never)]
unsafe fn has_tie_break<E: Entry>(a: &Item, b: &Item) -> bool {
    unsafe { a.entry::<E>().is_before(b.entry()) }
}

/// Writes the rows of `runs`, each sorted, to `out` in their order. `out` is as long
/// as the runs together. Fails before it writes any when there is no memory for
/// `room`.
pub fn merge<E: Entry, R: Row<E>>(
    mut runs: &mut [&[E]],
    room: &mut Room,
    mut out: &mut [R],
) -> KernelResult<()> {
    let offset = common_bits(runs);
    let run_rows = room.reserve(runs.len().max(1), out.len())?;
    loop {
        let mut count = 0;
        for at in 0..runs.len() {
            if !runs[at].is_empty() {
                runs.swap(at, count);
                count += 1;
            }
        }
        runs = &mut runs[..count];
        let Some((first, limit)) = first_run(runs) else {
            return Ok(());
        };
        let stretch = stretch_len(runs[first], limit);
        if stretch > 0 {
            let (entries, rest) = runs[first].split_at(stretch);
            runs[first] = rest;
            for (row, entry) in take_front(&mut out, stretch).iter_mut().zip(entries) {
                *row = R::of(entry);
            }
        } else if E::WORDS == 1 && !E::HAS_TAIL {
            let before_len = out.len();
            let load = |entry: &E| Item { word: entry.word(0), entry: entry.row() };
            let before = |a: &Item, b: &Item| {
                (a.word as u128) << 64 | (a.entry as u128)
                    < (b.word as u128) << 64 | b.entry as u128
            };
            let row = |item: &Item| {
                let mut entry = E::default();
                *entry.word_mut(0) = item.word;
                entry.set_row(item.entry);
                R::of(&entry)
            };
            merge_block(runs, run_rows, offset, room, &mut out, load, before, row);
            if out.len() == before_len {
                return Err(KernelError::invalid("unsorted merge run"));
            }
        } else {
            let before_len = out.len();
            let load = |entry: &E| Item {
                word: entry.bits_from(offset),
                entry: (&raw const *entry) as u64,
            };
            let before = |a: &Item, b: &Item| {
                let is_less = a.word < b.word;
                if a.word == b.word {
                    // SAFETY: the items of entries of the runs, which outlive the block.
                    unsafe { has_tie_break::<E>(a, b) }
                } else {
                    is_less
                }
            };
            // SAFETY: as above.
            let row = |item: &Item| R::of(unsafe { item.entry::<E>() });
            merge_block(runs, run_rows, offset, room, &mut out, load, before, row);
            if out.len() == before_len {
                return Err(KernelError::invalid("unsorted merge run"));
            }
        }
    }
}

/// Merges the next block of `runs`, none of them empty, and takes it off them, at most
/// `run_rows` rows of each, and off `out` the place for its rows. `load` makes the item
/// of an entry, which reads its bits from `offset` on, `before` compares two items, and
/// `row` makes what the block writes of one.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn merge_block<E: Entry, R>(
    runs: &mut [&[E]],
    run_rows: usize,
    offset: usize,
    room: &mut Room,
    out: &mut &mut [R],
    load: impl Fn(&E) -> Item,
    before: impl Fn(&Item, &Item) -> bool + Copy,
    row: impl Fn(&Item) -> R + Copy,
) {
    let (mut items, mut others) = room.items.split_at_mut(runs.len() * run_rows);
    let ends = &mut room.ends[..];
    // the block ends with the lowest of the last rows that it could take of a run
    let last = runs.iter().filter_map(|run| run.get(run_rows - 1));
    let last = last.reduce(|a, b| if b.is_before(a) { b } else { a });
    let (mut len, mut count) = (0, 0);
    for run in runs.iter_mut() {
        let head = &run[..run_rows.min(run.len())];
        let taken = last.map_or(head.len(), |last| {
            head.partition_point(|entry| !last.is_before(entry))
        });
        if taken > 0 {
            let items = items[len..len + taken].iter_mut();
            for (at, (item, entry)) in items.zip(*run).enumerate() {
                if E::HAS_TAIL {
                    if let Some(ahead) = run.get(at + TAILS_AHEAD) {
                        ahead.prefetch(offset);
                    }
                }
                *item = load(entry);
            }
            *run = &run[taken..];
            if let Some(next) = run.first() {
                prefetch_read(next);
            }
            len += taken;
            ends[count] = len;
            count += 1;
        }
    }
    if count == 0 {
        return;
    }
    while count > 2 {
        let pairs = count.div_ceil(2);
        let mut from = 0;
        for pair in 0..pairs {
            // the last run of an odd number pairs with none
            let middle = ends[2 * pair];
            let to = ends[(2 * pair + 1).min(count - 1)];
            let (a, b) = (&items[from..middle], &items[middle..to]);
            merge_two(a, b, &mut others[from..to], before, |item| *item);
            ends[pair] = to;
            from = to;
        }
        count = pairs;
        swap(&mut items, &mut others);
    }
    let (a, b) = items[..len].split_at(ends[0]);
    merge_two(a, b, take_front(out, len), before, row);
}

/// Writes what `of` makes of `a` and `b`, each in the order of `before`, to `out` in
/// that order. `out` is as long as both.
#[inline(always)]
fn merge_two<'a, R>(
    mut a: &'a [Item],
    mut b: &'a [Item],
    mut out: &mut [R],
    before: impl Fn(&Item, &Item) -> bool,
    of: impl Fn(&Item) -> R,
) {
    assert_eq!(a.len() + b.len(), out.len());
    loop {
        // no step can use up `a` or `b`, whichever they take from
        let steps = a.len().min(b.len()) / 2;
        if steps < MIN_STEPS {
            break;
        }
        // SAFETY: each step takes one item from the front and one from the back, so
        // that all of them take at most `2 * steps` of `a`, of `b`, and of `out`,
        // which is no more than they have. The pointers stay in the slices, or go
        // one before the first item with the last step.
        unsafe {
            let (mut a_first, mut a_last) = (a.as_ptr(), a.as_ptr().add(a.len() - 1));
            let (mut b_first, mut b_last) = (b.as_ptr(), b.as_ptr().add(b.len() - 1));
            let front = out.as_mut_ptr();
            let back = front.add(out.len() - 1);
            for step in 0..steps {
                let (of_a, of_b) = (*a_first, *b_first);
                let is_b = before(&of_b, &of_a);
                front.add(step).write(of(&Item::select(is_b, of_b, of_a)));
                let (a_next, b_next) = (offset(a_first, 1), offset(b_first, 1));
                a_first = select_unpredictable(is_b, a_first, a_next);
                b_first = select_unpredictable(is_b, b_next, b_first);
                let (of_a, of_b) = (*a_last, *b_last);
                let is_a = before(&of_b, &of_a);
                back.sub(step).write(of(&Item::select(is_a, of_a, of_b)));
                let (a_next, b_next) = (offset(a_last, -1), offset(b_last, -1));
                a_last = select_unpredictable(is_a, a_next, a_last);
                b_last = select_unpredictable(is_a, b_last, b_next);
            }
            let a_from = a_first.offset_from_unsigned(a.as_ptr());
            let a_to = a_last.wrapping_add(1).offset_from_unsigned(a.as_ptr());
            let b_to = b_last.wrapping_add(1).offset_from_unsigned(b.as_ptr());
            a = &a[a_from..a_to];
            b = &b[steps - a_from..b_to];
        }
        let len = out.len();
        out = &mut take(&mut out)[steps..len - steps];
    }
    for row in out {
        let is_b = match (a.first(), b.first()) {
            (Some(a), Some(b)) => before(b, a),
            (a, _) => a.is_none(),
        };
        let from = if is_b { &mut b } else { &mut a };
        if let Some((item, rest)) = from.split_first() {
            *row = of(item);
            *from = rest;
        }
    }
}

/// `item.wrapping_offset(by)`, of which the compiler does not know that it lies `by` items
/// from `item`. It would else compute which of the two a merge goes on with, from the flags
/// of the comparison, which on x86 takes 4 instructions that wait for each other: a
/// selection is one.
#[inline(always)]
fn offset(item: *const Item, by: isize) -> *const Item {
    let mut to = item.wrapping_offset(by);
    if cfg!(not(miri)) {
        // SAFETY: a comment is no instruction.
        unsafe {
            std::arch::asm!(
                "/* {to} */",
                to = inout(reg) to,
                options(pure, readonly, nostack, preserves_flags)
            );
        }
    }
    to
}

/// The run whose first entry goes before those of the others, and the next of these.
fn first_run<'a, E: Entry>(runs: &[&'a [E]]) -> Option<(usize, Option<&'a E>)> {
    let mut heads = runs.iter().map(|run| &run[0]).enumerate();
    let (mut first, mut head) = heads.next()?;
    let mut limit = None;
    for (run, entry) in heads {
        if entry.is_before(head) {
            limit = Some(head);
            (first, head) = (run, entry);
        } else if limit.is_none_or(|limit| entry.is_before(limit)) {
            limit = Some(entry);
        }
    }
    Some((first, limit))
}

/// How many entries of `run` go before `limit`, 0 when they are fewer than
/// [`MIN_STRETCH`].
fn stretch_len<E: Entry>(run: &[E], limit: Option<&E>) -> usize {
    let Some(limit) = limit else {
        return run.len();
    };
    let mut to = MIN_STRETCH;
    while run.get(to - 1).is_some_and(|entry| entry.is_before(limit)) {
        to *= 2;
    }
    if to == MIN_STRETCH {
        return 0;
    }
    let (from, to) = (to / 2, to.min(run.len()));
    from + run[from..to].partition_point(|entry| entry.is_before(limit))
}

/// The bits that the keys of all runs have in common, see [`Entry::common_bits`].
fn common_bits<E: Entry>(runs: &[&[E]]) -> usize {
    let first = runs.iter().filter_map(|run| run.first());
    let last = runs.iter().filter_map(|run| run.last());
    let min = first.reduce(|a, b| if b.is_before(a) { b } else { a });
    let max = last.reduce(|a, b| if a.is_before(b) { b } else { a });
    match (min, max) {
        (Some(min), Some(max)) => min.common_bits(max),
        _ => 0,
    }
}

/// Cuts the first `len` rows off `rows`.
fn take_front<'a, R>(rows: &mut &'a mut [R], len: usize) -> &'a mut [R] {
    let (front, rest) = take(rows).split_at_mut(len);
    *rows = rest;
    front
}

/// What a merge writes of an entry: the entry, or the reference of its row as the
/// reader of the order takes it.
pub trait Row<E> {
    fn of(entry: &E) -> Self;
}

impl<E: Entry> Row<E> for E {
    #[inline(always)]
    fn of(entry: &E) -> Self {
        *entry
    }
}

impl<E: Entry> Row<E> for u32 {
    #[inline(always)]
    fn of(entry: &E) -> Self {
        entry.row() as u32
    }
}

impl<E: Entry> Row<E> for u64 {
    #[inline(always)]
    fn of(entry: &E) -> Self {
        entry.row()
    }
}
