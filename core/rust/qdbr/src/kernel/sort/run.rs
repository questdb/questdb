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

//! The sort of one run, the rows of a range or of a chunk: a stable radix sort between the
//! run and a scratch buffer of the same size.
//!
//! A sort goes by the bits in which the keys first differ, whatever their place, and by
//! as many as leave most entries alone: a few more than the size of the run has. Keys
//! that differ in few bits, such as those of a narrow range, take few passes, and equal
//! ones none. The passes go from the lowest of these bits to the highest, so that
//! each is one walk over all entries, whose counts one walk before all of them takes.
//! Entries that are still equal then sort by the bits that follow, few at a time, by
//! rank or by insertion.
//!
//! The passes keep the order of equal keys, and the rows of a run nearly always
//! come in the order of their references, which then need no sort.
//!
//! A run that consists of a few stretches in order, such as the rows of some
//! partitions, or of some sorted files, merges them.
//!
//! # Measurements
//!
//! Nanoseconds per row on an Apple M4 Pro that ran other work too, the lowest of seven
//! runs, for keys of one word with the reference of their row. *C++* is the sort that
//! this one replaces, *MSD* its in-place radix sort rewritten in Rust, *VQSort* that of
//! Highway for pairs of 128 bits, *vergesort* and ska sort those that DuckDB sorts with,
//! and the last two columns are the sorts of the standard library.
//!
//! | rows      | keys                  | this | C++  | MSD  | VQSort | vergesort | stable | unstable |
//! |-----------|-----------------------|------|------|------|--------|-----------|--------|----------|
//! | 16        | random                | 6.6  | 22.7 | 8.2  | 3.2    | 7.0       | 7.2    | 8.0      |
//! | 48        | random                | 6.6  | 17.6 | 8.3  | 11.5   | 12.9      | 8.0    | 7.2      |
//! | 48        | 1 of 100 out of place | 6.4  | 6.0  | 5.6  | 8.8    | 1.5       | 4.7    | 3.8      |
//! | 300       | random                | 2.6  | 11.7 | 7.2  | 19.5   | 13.5      | 8.8    | 12.3     |
//! | 100,000   | random                | 2.7  | 19.4 | 7.9  | 45.5   | 14.5      | 15.6   | 15.0     |
//! | 100,000   | 100 distinct          | 1.5  | 45.2 | 1.6  | 39.4   | 19.2      | 6.1    | 14.0     |
//! | 100,000   | skewed                | 5.5  | 49.8 | 10.1 | 40.6   | 24.9      | 3.9    | 12.7     |
//! | 1,048,576 | random                | 4.1  | 21.4 | 10.3 | 47.2   | 11.9      | 17.5   | 14.3     |
//! | 1,048,576 | sorted                | 0.3  | 0.5  | 0.2  | 0.5    | 0.4       | 0.4    | 0.5      |
//! | 1,048,576 | reversed              | 0.5  | 0.8  | 0.5  | 19.7   | 0.9       | 0.6    | 0.7      |
//! | 1,048,576 | 10 stretches          | 6.8  | 29.5 | 8.1  | 29.4   | 4.4       | 8.9    | 15.1     |
//! | 1,048,576 | 1,000 stretches       | 3.6  | 46.7 | 5.4  | 56.3   | 26.5      | 27.7   | 24.4     |
//! | 1,048,576 | 1 of 100 out of place | 5.3  | 25.6 | 8.5  | 28.2   | 28.0      | 17.8   | 15.6     |
//!
//! Between 49 and about 100 rows, keys that rise but for the order within groups of
//! eight take 8 ns against 6 of the C++ sort, the only shape found to be slower.
//!
//! What lost besides: passes over all bytes of the key, as ClickHouse makes them (18 ns
//! for sorted keys, 15 for ten stretches), sorting the bytes of rows by comparison, as
//! DataFusion does (59 ns for random keys), entries of 8 bytes for keys of up to 4 (4.2
//! against 2.8), buffers between the parts and the caches (9 against 4.6), passes of 11
//! bits (no faster than 10), and a limit for the sort by rank of 32 (near-sorted ranges
//! up to 1.5 times slower) or 64 (random ones twice as slow).
//!
//! The walks of a pass are scalar. Vectors of AVX-512 would gather the counts of 8 rows, find
//! those of equal digits (`vpconflictq`) and scatter the sums: 17.6 cycles for 8 rows on
//! Skylake and 13.4 on Ice Lake against 16.4 of 8 scalar steps, and to move 8 entries 28.2
//! and 21.7 against 20.6. Those are estimates of llvm-mca, which know neither of the
//! microcode that makes gathers slow on both (GDS), nor that a gather waits for the scatter
//! before it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::sort::codes::sort_by_codes;
use crate::kernel::sort::entry::{Entry, TAILS_AHEAD};
use crate::kernel::sort::merge::{merge, Room};
use crate::kernel::sort::take_most;
use std::cmp::Ordering;
use std::mem::{replace, swap};
use std::simd::cmp::SimdPartialOrd;
use std::simd::num::SimdInt;
use std::simd::Simd as Vector64;

/// Ranges up to this size sort by insertion, which the stable sort of the standard
/// library does for them.
const INSERTION_MAX: usize = 4;
/// Ranges up to this size sort by rank.
const RANK_MAX: usize = 48;
/// The most passes.
const MAX_PASSES: u32 = 3;
/// How many bits more than the number of entries has the passes sort by, when the
/// keys differ in as many: one in 2^SPARE_BITS entries is then equal to another one.
const SPARE_BITS: u32 = 3;
/// The pairs of entries that one step of a walk over neighbours compares.
pub const PAIR_BLOCK: usize = 64;
/// The most stretches in order that a run merges instead of sorting.
const MAX_STRETCHES: usize = 16;
/// How often a sort of texts moves on to the next bytes, which takes a call within the
/// call before. Past these bytes it compares: long texts would use up the stack.
const MAX_DESCENTS: u32 = 16;

/// What a driver noticed of the order of keys as it took their rows.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum KeyOrder {
    /// No key is less than the one before.
    Rising,
    /// Every key is less than the one before.
    Falling,
    Unknown,
}

/// The memory that the sort of a run takes besides it.
pub struct Scratch<E> {
    tier: Tier,
    entries: AcVec<E>,
    pub room: Room,
    /// The rows of the longest run to come, for which it makes room at once.
    pub longest: usize,
}

impl<E> Renew for Scratch<E> {
    fn renew(&mut self, excess: &mut Excess) {
        self.longest = 0;
        renew_all(&mut [&mut self.entries, &mut self.room], excess);
    }
}

impl<E: Entry> Scratch<E> {
    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            tier,
            entries: AcVec::new_in(allocator.clone()),
            room: Room::new(allocator),
            longest: 0,
        }
    }

    pub fn tier(&self) -> Tier {
        self.tier
    }

    /// The bytes held by the sort scratch buffers.
    pub fn allocated(&self) -> usize {
        self.entries.capacity() * size_of::<E>() + self.room.allocated()
    }

    /// Makes room for `rows` entries, and tells whether there is memory for that.
    fn reserve(&mut self, rows: usize) -> bool {
        if self.entries.len() >= rows {
            return true;
        }
        // nothing of the old content is worth a copy
        self.entries.clear();
        let reserved = take_most(self.longest, rows, |rows| {
            Ok(self.entries.resize_with(rows, E::default)?)
        });
        reserved.is_ok()
    }
}

/// Sorts `run`. A run that is not in order yet takes `scratch`, which grows to its
/// size, or sorts in place, slower, when the memory limit leaves no room for that.
/// `is_row_order` tells that the rows of the run come in the order of their
/// references, and `key_order` what is known of its keys.
pub fn sort_run<E: Entry>(
    run: &mut [E],
    scratch: &mut Scratch<E>,
    is_row_order: bool,
    key_order: KeyOrder,
) {
    let is_sorted = match key_order {
        KeyOrder::Rising => true,
        KeyOrder::Falling => {
            run.reverse();
            true
        }
        KeyOrder::Unknown => sort_ordered(scratch.tier, run),
    };
    if !is_sorted {
        if !scratch.reserve(run.len()) {
            sort_by_comparison(run);
            return;
        }
        let Scratch { tier, entries, room, .. } = scratch;
        if let Some(entries) = entries.get_mut(..run.len()) {
            if !(is_row_order && merge_stretches(*tier, run, entries, room)) {
                sort_range(*tier, run, entries, 0, 0, true);
            }
        }
    }
    if !is_row_order {
        order_ties(run);
    }
}

/// Whether the keys of `run` are [`KeyOrder::Rising`].
pub fn is_rising<E: Entry>(tier: Tier, run: &[E]) -> bool {
    all_pairs(
        tier,
        run,
        #[inline(always)]
        |a, b| a.is_at_most(b),
    )
}

/// Whether the keys of `run` are [`KeyOrder::Falling`].
pub fn is_falling<E: Entry>(tier: Tier, run: &[E]) -> bool {
    all_pairs(
        tier,
        run,
        #[inline(always)]
        |a, b| !a.is_at_most(b),
    )
}

/// Whether no key of `run` is above the one before.
pub fn never_rises<E: Entry>(tier: Tier, run: &[E]) -> bool {
    all_pairs(
        tier,
        run,
        #[inline(always)]
        |a, b| b.is_at_most(a),
    )
}

/// Sorts a run whose keys only rise or only fall, and tells whether they do.
fn sort_ordered<E: Entry>(tier: Tier, run: &mut [E]) -> bool {
    if is_rising(tier, run) {
        return true;
    }
    if is_falling(tier, run) {
        run.reverse();
        return true;
    }
    if !never_rises(tier, run) {
        return false;
    }
    run.reverse();
    // equal keys go back to the order they came in
    let mut lo = 0;
    for i in 1..=run.len() {
        if i == run.len() || run[i].compare_from(&run[lo], 0) != Ordering::Equal {
            run[lo..i].reverse();
            lo = i;
        }
    }
    true
}

/// A loop that [`dispatch`] compiles for each tier. Pass an `#[inline(always)]` `FnMut`
/// closure (never `FnOnce`, whose `call_once` shim lacks the attribute and drops back to
/// baseline SSE2 on x86-64); closures that consume captures should implement [`SimdTask`].
pub struct Loop<F>(pub F);

impl<T, F: FnMut() -> T> SimdTask for Loop<F> {
    type Output = T;

    #[inline(always)]
    fn run<S: Simd>(mut self, _simd: S) -> T {
        (self.0)()
    }
}

/// Whether `test` holds for each entry with the next one, a block of pairs at a
/// time.
#[inline(always)]
fn all_pairs<E: Entry>(tier: Tier, run: &[E], test: impl Fn(&E, &E) -> bool) -> bool {
    let next = run.get(1..).unwrap_or(&[]);
    let holds = #[inline(always)]
    || {
        for (a, b) in run.chunks(PAIR_BLOCK).zip(next.chunks(PAIR_BLOCK)) {
            let mut is_ok = true;
            for (a, b) in a.iter().zip(b) {
                is_ok &= test(a, b);
            }
            if !is_ok {
                return false;
            }
        }
        true
    };
    dispatch(tier, Loop(holds))
}

/// The pairs of neighbours of `entries`, at most [`PAIR_BLOCK`], for which `test`
/// holds, by the bit of the first of the two.
#[inline(always)]
pub fn pairs<E: Entry>(tier: Tier, entries: &[E], test: impl Fn(&E, &E) -> bool) -> u64 {
    let bits = #[inline(always)]
    || {
        let len = entries.len().saturating_sub(1).min(PAIR_BLOCK);
        let mut mask = 0u64;
        for at in 0..len {
            mask |= (test(&entries[at], &entries[at + 1]) as u64) << at;
        }
        mask
    };
    dispatch(tier, Loop(bits))
}

/// Merges the stretches of `run` whose keys do not fall, if they are few for its size.
/// Tells whether it did, with the rows of `run` in the order of their references.
fn merge_stretches<E: Entry>(tier: Tier, run: &mut [E], other: &mut [E], room: &mut Room) -> bool {
    // a merge takes a comparison more per doubling of the stretches, and the passes of
    // a sort cost more the less of the run the caches hold
    let max = MAX_STRETCHES.min((run.len() / 256).isqrt());
    let mut stretches: [&[E]; MAX_STRETCHES] = [&[]; MAX_STRETCHES];
    let (mut count, mut from) = (0, 0);
    for block in (0..run.len()).step_by(PAIR_BLOCK) {
        let mut falls = pairs(
            tier,
            &run[block..],
            #[inline(always)]
            |a, b| !a.is_at_most(b),
        );
        if count + falls.count_ones() as usize >= max {
            return false;
        }
        while falls != 0 {
            let to = block + falls.trailing_zeros() as usize + 1;
            stretches[count] = &run[from..to];
            count += 1;
            from = to;
            falls &= falls - 1;
        }
    }
    stretches[count] = &run[from..];
    if merge(&mut stretches[..=count], room, other).is_err() {
        return false;
    }
    run.copy_from_slice(other);
    true
}

/// Sorts `entries`, those of equal keys by their row references.
pub fn sort_by_comparison<E: Entry>(entries: &mut [E]) {
    entries.sort_unstable_by(order_of);
}

/// The order of two entries: that of their keys, and then of their row references.
#[inline(always)]
pub fn order_of<E: Entry>(a: &E, b: &E) -> Ordering {
    a.compare_from(b, 0).then(a.row().cmp(&b.row()))
}

/// Orders the equal keys of a sorted run by their row references.
fn order_ties<E: Entry>(run: &mut [E]) {
    let mut lo = 0;
    while lo < run.len() {
        let len = run[lo..]
            .iter()
            .position(|entry| entry.compare_from(&run[lo], 0) != Ordering::Equal)
            .unwrap_or(run.len() - lo);
        if len > 1 {
            run[lo..lo + len].sort_unstable_by_key(E::row);
        }
        lo += len;
    }
}

/// Sorts `entries`, whose keys are equal in the words before `word`, into
/// themselves with `is_home`, or into `other`, of the same size. `descents` tells how
/// often their words moved on in the keys.
fn sort_range<E: Entry>(
    tier: Tier,
    entries: &mut [E],
    other: &mut [E],
    mut word: usize,
    descents: u32,
    is_home: bool,
) {
    let len = entries.len();
    if len <= INSERTION_MAX {
        entries.sort_by(|a, b| a.compare_from(b, word));
        if !is_home {
            other.copy_from_slice(entries);
        }
        return;
    }
    // the bits in which the keys differ in the first word in which they do
    let mut differing = 0;
    while word < E::WORDS {
        differing = differing_bits(tier, entries, word);
        if differing != 0 {
            break;
        }
        word += 1;
    }
    if differing == 0 {
        if E::HAS_TAIL {
            sort_tails(tier, entries, other, descents, is_home);
        } else if !is_home {
            other.copy_from_slice(entries);
        }
        return;
    }
    let (is_other, low) = if len <= RANK_MAX {
        sort_by_rank(tier, entries, other, word);
        (true, 0)
    } else {
        sort_by_bits(tier, entries, other, word, differing)
    };
    let (sorted, other) = if is_other {
        (other, entries)
    } else {
        (entries, other)
    };
    if is_home == is_other {
        other.copy_from_slice(sorted);
    }
    if low > 0 || word + 1 < E::WORDS || E::HAS_TAIL {
        let is_home = is_home != is_other;
        sort_ties(tier, sorted, other, word, low, descents, is_home);
    }
}

/// The bits in which the words `word` of `entries` differ.
fn differing_bits<E: Entry>(tier: Tier, entries: &[E], word: usize) -> u64 {
    let first = entries[0].word(word);
    let differing = #[inline(always)]
    || {
        // checked here, the word needs no check in the loop, which would keep it scalar
        assert!(word < E::WORDS);
        let mut bits = 0u64;
        for entry in entries {
            bits |= entry.word(word) ^ first;
        }
        bits
    };
    dispatch(tier, Loop(differing))
}

/// Sorts `entries` by the highest bits of `differing`, those in which their words `word`
/// differ. Returns whether they are in `other` then, and the lowest bit of the word
/// from which on they are sorted.
///
/// Never a part of [`sort_range`], which calls itself: the counts take 24 KB of the stack.
#[inline(never)]
fn sort_by_bits<E: Entry>(
    tier: Tier,
    entries: &mut [E],
    other: &mut [E],
    word: usize,
    differing: u64,
) -> (bool, u32) {
    // in a short range the counts would cost more than the moves
    let pass_bits = match entries.len() {
        ..256 => 6,
        256..4096 => 8,
        _ => 10,
    };
    let (top, bottom) = (64 - differing.leading_zeros(), differing.trailing_zeros());
    let wanted = entries.len().ilog2() + 1 + SPARE_BITS;
    let mut wanted = wanted.min(MAX_PASSES * pass_bits);
    let mut passes = wanted.div_ceil(pass_bits);
    if top - bottom <= (passes + 1).min(MAX_PASSES) * pass_bits {
        // one pass more costs less than the ties that remain without it
        wanted = top - bottom;
        passes = wanted.div_ceil(pass_bits);
    } else if E::HAS_TAIL {
        // the bits of a text that vary lie apart
        let mut mask = differing;
        while mask.count_ones() > wanted {
            mask &= mask - 1;
        }
        if mask.trailing_zeros() < top - wanted {
            sort_by_codes(tier, entries, other, word, mask, pass_bits);
            let is_whole = mask == differing;
            return (true, if is_whole { 0 } else { mask.trailing_zeros() });
        }
    }
    let digit = Digit::of(wanted.div_ceil(passes));
    let low = top.saturating_sub(passes * digit.bits()).max(bottom);
    let bits = #[inline(always)]
    move |entry: &E| entry.word(word) >> low;
    let is_other = radix(tier, entries, other, bits, digit, passes);
    (is_other, if low == bottom { 0 } else { low })
}

/// The bits that a pass sorts by. Their number is a constant of the loops, which saves
/// them a third of their instructions.
#[derive(Copy, Clone)]
pub enum Digit {
    Six,
    Eight,
    Ten,
}

impl Digit {
    /// The digit of at least `bits` bits, or the longest one.
    pub fn of(bits: u32) -> Self {
        match bits {
            0..=6 => Self::Six,
            7..=8 => Self::Eight,
            _ => Self::Ten,
        }
    }

    pub fn bits(self) -> u32 {
        match self {
            Self::Six => 6,
            Self::Eight => 8,
            Self::Ten => 10,
        }
    }
}

struct Radix<'a, T, F, const P: usize, const PARTS: usize> {
    from: &'a mut [T],
    to: &'a mut [T],
    bits: F,
}

impl<T: Copy, F: Fn(&T) -> u64, const P: usize, const PARTS: usize> SimdTask
    for Radix<'_, T, F, P, PARTS>
{
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        passes_of::<T, P, PARTS>(self.from, self.to, self.bits)
    }
}

/// Sorts `from` by the lowest `passes` digits of what `bits` makes of an item, into
/// itself or into `to`, of the same size: returns whether into `to`. There are at most
/// [`MAX_PASSES`] passes, each of which keeps the order of equal items.
pub fn radix<T: Copy>(
    tier: Tier,
    from: &mut [T],
    to: &mut [T],
    bits: impl Fn(&T) -> u64,
    digit: Digit,
    passes: u32,
) -> bool {
    match (passes, digit) {
        (1, Digit::Six) => dispatch(tier, Radix::<T, _, 1, 64> { from, to, bits }),
        (1, Digit::Eight) => dispatch(tier, Radix::<T, _, 1, 256> { from, to, bits }),
        (1, Digit::Ten) => dispatch(tier, Radix::<T, _, 1, 1024> { from, to, bits }),
        (2, Digit::Six) => dispatch(tier, Radix::<T, _, 2, 64> { from, to, bits }),
        (2, Digit::Eight) => dispatch(tier, Radix::<T, _, 2, 256> { from, to, bits }),
        (2, Digit::Ten) => dispatch(tier, Radix::<T, _, 2, 1024> { from, to, bits }),
        (_, Digit::Six) => dispatch(tier, Radix::<T, _, 3, 64> { from, to, bits }),
        (_, Digit::Eight) => dispatch(tier, Radix::<T, _, 3, 256> { from, to, bits }),
        (_, Digit::Ten) => dispatch(tier, Radix::<T, _, 3, 1024> { from, to, bits }),
    }
}

/// [`radix`] with `P` passes, each to `PARTS` parts, a power of two.
#[inline(always)]
fn passes_of<'a, T: Copy, const P: usize, const PARTS: usize>(
    mut from: &'a mut [T],
    mut to: &'a mut [T],
    bits: impl Fn(&T) -> u64,
) -> bool {
    assert!(from.len() == to.len() && !from.is_empty() && from.len() < u32::MAX as usize);
    let part = #[inline(always)]
    |bits: u64, shift: u32| (bits >> shift) as usize % PARTS;
    let mut counts = [[0u32; PARTS]; P];
    let mut counts_b = [[0u32; PARTS]; P];
    let (pairs, rest) = from.as_chunks::<2>();
    for [a, b] in pairs {
        let bits_a = bits(a);
        let bits_b = bits(b);
        for pass in 0..P {
            let shift = pass as u32 * PARTS.ilog2();
            counts[pass][part(bits_a, shift)] += 1;
            counts_b[pass][part(bits_b, shift)] += 1;
        }
    }
    for item in rest {
        let bits = bits(item);
        for (pass, count) in counts.iter_mut().enumerate() {
            let shift = pass as u32 * PARTS.ilog2();
            count[part(bits, shift)] += 1;
        }
    }
    for pass in 0..P {
        for slot in 0..PARTS {
            counts[pass][slot] += counts_b[pass][slot];
        }
    }
    let mut is_other = false;
    for (pass, starts) in counts.iter_mut().enumerate() {
        let shift = pass as u32 * PARTS.ilog2();
        if starts[part(bits(&from[0]), shift)] as usize == from.len() {
            continue;
        }
        let mut start = 0;
        for count in starts.iter_mut() {
            start += replace(count, start);
        }
        let to_ptr = to.as_mut_ptr();
        for item in from.iter() {
            let next = &mut starts[part(bits(item), shift)];
            // SAFETY: the starts of the parts and their sizes, which this loop adds one
            // by one, sum up to at most the size of `from`, which is that of `to`.
            unsafe { *to_ptr.add(*next as usize) = *item };
            *next += 1;
        }
        swap(&mut from, &mut to);
        is_other = !is_other;
    }
    is_other
}

/// Sorts `entries`, at most [`RANK_MAX`], by their words `word` into `other`: counts for
/// each how many go before it. Unlike a sort by insertion it has no branch that the data
/// decides, and it compares many words at once.
fn sort_by_rank<E: Entry>(tier: Tier, entries: &[E], other: &mut [E], word: usize) {
    let mut ranks = [0; RANK_MAX];
    dispatch(tier, Rank { entries, word, ranks: &mut ranks });
    for (entry, &rank) in entries.iter().zip(&ranks) {
        other[rank as usize] = *entry;
    }
}

/// Writes the ranks of the first [`RANK_MAX`] of `entries` by their words `word`, those of
/// equal ones in their order, over zeros.
struct Rank<'a, E> {
    entries: &'a [E],
    word: usize,
    ranks: &'a mut [i64; RANK_MAX],
}

impl<E: Entry> SimdTask for Rank<'_, E> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        /// The words that a step compares.
        const LANES: usize = 8;
        // as signed integers, which all tiers compare, and no word goes after those of
        // the entries still to come
        let mut words = [i64::MIN; RANK_MAX];
        for (at, entry) in self.entries.iter().enumerate().take(RANK_MAX) {
            let new = (entry.word(self.word) ^ 1 << 63) as i64;
            let new_lanes = Vector64::<i64, LANES>::splat(new);
            let mut after = Vector64::splat(0);
            let (words_before, _) = words.as_chunks::<LANES>();
            let (ranks_before, _) = self.ranks.as_chunks_mut::<LANES>();
            let steps = ranks_before.iter_mut().zip(words_before);
            for (ranks, words) in steps.take(at.div_ceil(LANES)) {
                let is_after = Vector64::from_array(*words).simd_gt(new_lanes);
                *ranks = simd
                    .add_mask(Vector64::from_array(*ranks), is_after)
                    .to_array();
                after = simd.add_mask(after, is_after);
            }
            words[at] = new;
            self.ranks[at] = at as i64 - after.reduce_sum();
        }
    }
}

/// Sorts the entries of `sorted` that are equal in word `word` from bit `low` on by what
/// follows, into themselves with `is_home`, or into `other`, which holds the same.
fn sort_ties<E: Entry>(
    tier: Tier,
    sorted: &mut [E],
    other: &mut [E],
    word: usize,
    low: u32,
    descents: u32,
    is_home: bool,
) {
    let is_tie = |a: &E, b: &E| (a.word(word) ^ b.word(word)) >> low == 0;
    let mut at = 0;
    while at < sorted.len() {
        let mut ties = pairs(tier, &sorted[at..], is_tie);
        let mut next = at + PAIR_BLOCK;
        while ties != 0 {
            let first = ties.trailing_zeros();
            let last = first + (ties >> first).trailing_ones();
            let (from, mut to) = (at + first as usize, at + last as usize + 1);
            if last as usize == PAIR_BLOCK {
                // the ties go on in the next blocks
                let tie = sorted[from];
                let rest = sorted[to..].iter();
                to += rest.take_while(|entry| is_tie(&tie, entry)).count();
                next = to;
            }
            sort_range(
                tier,
                &mut sorted[from..to],
                &mut other[from..to],
                word,
                descents,
                is_home,
            );
            ties &= u64::MAX.unbounded_shl(last);
        }
        at = next;
    }
}

/// Sorts `entries`, whose keys are equal in all their words, by what follows,
/// see [`sort_range`].
fn sort_tails<E: Entry>(
    tier: Tier,
    entries: &mut [E],
    other: &mut [E],
    descents: u32,
    is_home: bool,
) {
    let has_more = entries.iter().any(E::has_more);
    if has_more && descents < MAX_DESCENTS {
        let parent = entries[0];
        for at in 0..entries.len() {
            if let Some(ahead) = entries.get(at + TAILS_AHEAD) {
                ahead.prefetch(E::WORDS * 64);
            }
            entries[at].descend();
        }
        sort_range(tier, entries, other, 0, descents + 1, is_home);
        let sorted = if is_home { entries } else { other };
        sorted.iter_mut().for_each(|entry| entry.ascend(&parent));
        return;
    }
    if has_more {
        sort_by_comparison(entries);
    }
    if !is_home {
        other.copy_from_slice(entries);
    }
}
