/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! The numbers of integer keys of a small range: an array.

use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::key_columns::{with_word, KeyForm, StoredWord};
use crate::kernel::key_map::{Chunk, Open};
use crate::kernel::lists::Excess;
use crate::kernel::row_store::{Block, RowArray};
use crate::kernel::simd::{KeyRange, Simd, SimdTask, CHUNK};
use std::hint::select_unpredictable;
use std::simd::cmp::SimdPartialEq;
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{i32x8, mask64x8, u32x8, u64x8, Select};

/// The entries of the first array.
const MIN_LEN: u64 = 1 << 6;
/// The fast-start ceiling (4 MiB) where the per-row budget alone justifies an array.
const BASE_MAX_LEN: u64 = 1 << 20;
/// Hard safety ceiling (16M entries = 64 MiB) so an adversarial wide range cannot exhaust memory.
const ABS_MAX_LEN: u64 = 1 << 24;
/// An array up to [`BASE_MAX_LEN`] takes at most this part of the query memory limit.
const BASE_LIMIT_SHARE: usize = 64;
/// Larger dense arrays (when cheaper in bytes than hash lines for the present keys) take at most
/// this share of the query memory limit across all drivers.
const DENSE_LIMIT_SHARE: usize = 16;
/// The entries that a row which looks for its key pays for. Each takes about 0.2 ns: to clear it, to
/// copy it when the array grows and to give its page back. In an array a row takes about 2 ns less
/// than in lines when its key is known, and 9 ns less when it is new.
const ROW_LEN: u64 = 32;

/// Read-only view of a dense integer [`Array`] index for parallel range-sliced merges.
#[derive(Copy, Clone)]
pub(crate) struct ArrayView<'a> {
    /// Tickets for `[first, first + tickets.len())`: `0` = absent, `t > 0` => group `t - 1`.
    pub tickets: &'a [u32],
    /// Signed integer key corresponding to `tickets[0]`.
    pub first: i64,
    /// Sentinel integer key (NULL).
    pub sentinel: i64,
    /// Ticket for `sentinel` (`0` = absent, `t > 0` => group `t - 1`).
    pub sentinel_ticket: u32,
}

/// A ticket for each integer from a first one on: the number of its key plus 1, or 0. Two
/// more entries follow: one that is always 0, for every word outside the array, and that of
/// the sentinel, which may lie far from the other keys. Before the first key there is none.
pub(super) struct Array {
    tickets: Block,
    first: i64,
    /// The number of integers, a power of 2, or 0 before the first key.
    len: u64,
    sentinel: i64,
    /// The arrays that share [`LIMIT_SHARE`].
    count: usize,
    /// Half-open occupied non-sentinel slot range `[min_touched, max_touched)` inside `0..len`.
    /// Empty when `min_touched >= max_touched`.
    min_touched: usize,
    max_touched: usize,
}

impl Array {
    pub fn new(sentinel: i64, allocator: &QdbAllocator) -> Self {
        Self {
            tickets: Block::empty(allocator),
            first: 0,
            len: 0,
            sentinel,
            count: 1,
            min_touched: usize::MAX,
            max_touched: 0,
        }
    }

    /// Returns a read-only view of this dense integer array index.
    pub fn view(&self) -> ArrayView<'_> {
        if self.tickets.size() == 0 {
            return ArrayView {
                tickets: &[],
                first: self.first,
                sentinel: self.sentinel,
                sentinel_ticket: 0,
            };
        }
        let ptr = self.tickets.ptr() as *const u32;
        let len = self.len as usize;
        // SAFETY: `tickets(len)` allocates `(len + 2) * size_of::<u32>()` bytes whenever
        // `self.tickets.size() > 0`.
        unsafe {
            ArrayView {
                tickets: std::slice::from_raw_parts(ptr, len),
                first: self.first,
                sentinel: self.sentinel,
                sentinel_ticket: *ptr.add(len + 1),
            }
        }
    }

    /// Returns a read-only view trimmed in O(1) to the exact occupied non-sentinel slot range
    /// `[lo, hi)` using the tracked `(min_touched, max_touched)` bounds.
    #[inline(always)]
    pub fn view_trimmed(&self) -> (ArrayView<'_>, usize, usize) {
        let mut view = self.view();
        if self.min_touched < self.max_touched && self.max_touched <= view.tickets.len() {
            let (lo, hi) = (self.min_touched, self.max_touched);
            debug_assert_ne!(view.tickets[lo], 0);
            debug_assert_ne!(view.tickets[hi - 1], 0);
            view.tickets = &view.tickets[lo..hi];
            view.first = view.first.wrapping_add(lo as i64);
            (view, lo, hi)
        } else {
            view.tickets = &[];
            (view, 0, 0)
        }
    }

    /// Has the array be one of `count` that share the memory of the query.
    pub fn share_limit(&mut self, count: usize) {
        self.count = count.max(1);
    }

    pub fn sentinel(&self) -> i64 {
        self.sentinel
    }

    /// The distance of two integers beyond which [`Array::cover`] fails.
    pub fn most(&self, allocator: &QdbAllocator) -> u64 {
        max_len(self.count, allocator).max(self.len)
    }

    /// Makes the integers of the array those of `range` and, unless it `is_empty`, those
    /// it has, when enough of `rows`, all that looked for a key yet, share its cost and (above
    /// [`BASE_MAX_LEN`]) the array costs no more bytes than hash lines for `present_keys`.
    /// Otherwise returns the number of rows that would be enough, or [`usize::MAX`] when the
    /// integers lie too far apart for any.
    pub fn cover(
        &mut self,
        range: KeyRange,
        is_empty: bool,
        present_keys: usize,
        rows: usize,
        form: KeyForm,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<usize>> {
        if range.is_empty() || self.holds(range) {
            if self.tickets.size() == 0 {
                self.tickets = tickets(0, allocator)?;
            }
            return Ok(None);
        }
        let own = KeyRange {
            min: self.first,
            max: self.first.wrapping_add(self.len as i64 - 1),
            has_sentinel: false,
        };
        let has_integers = !is_empty && self.len > 0;
        let all = if has_integers {
            own.merge(range)
        } else {
            range
        };
        let distance = all.distance();
        let cap = max_len(self.count, allocator);
        if distance >= cap {
            return Ok(Some(usize::MAX));
        }
        if is_empty && distance < self.len {
            // every entry is 0
            self.first = first_of(range.min, self.len);
            self.min_touched = usize::MAX;
            self.max_touched = 0;
            return Ok(None);
        }
        let len = (distance + 1).next_power_of_two().max(MIN_LEN);
        if len > MIN_LEN && len > rows as u64 * ROW_LEN {
            return Ok(Some((len / ROW_LEN) as usize));
        }
        let base_cap = base_max_len(self.count, allocator);
        if len > base_cap {
            // Above the base query-limit share (up to 4 MiB), require the array to cost no more
            // memory than hash lines for the present keys and to stay within the dense share.
            let dense_cap = dense_max_len(self.count, allocator);
            if len > dense_cap {
                return Ok(Some(usize::MAX));
            }
            let array_bytes = (len as usize).saturating_mul(size_of::<u32>());
            if array_bytes > lines_bytes_for(form, present_keys) {
                let needed = needed_keys_for_array(form, len).max((len / ROW_LEN) as usize);
                // If enough rows already passed without filling the range densely, back off
                // exponentially so sparse adversarial ranges stay in hash lines with O(log N) checks.
                let retry = if rows >= needed {
                    rows.max(1).saturating_mul(2)
                } else {
                    needed
                };
                return Ok(Some(retry));
            }
        }
        // the free entries go to the side on which the range grew
        let first = if has_integers && range.min < self.first {
            all.max.saturating_sub(len as i64 - 1)
        } else {
            first_of(all.min, len)
        };
        let grown = tickets(len, allocator)?;
        let shift = if has_integers {
            self.first.wrapping_sub(first) as usize
        } else {
            0
        };
        // SAFETY: the integers of the old array are among those of the new one, and each
        // array has the entry of the sentinel after its integers.
        unsafe {
            let (old, new) = (self.tickets.ptr() as *const u32, grown.ptr() as *mut u32);
            if has_integers {
                old.copy_to_nonoverlapping(new.add(shift), self.len as usize);
            }
            if self.tickets.size() > 0 {
                let sentinel = *old.add(self.len as usize + 1);
                new.add(len as usize + 1).write(sentinel);
            }
        }
        if has_integers && self.min_touched < self.max_touched {
            self.min_touched += shift;
            self.max_touched += shift;
        } else {
            self.min_touched = usize::MAX;
            self.max_touched = 0;
        }
        (self.tickets, self.first, self.len) = (grown, first, len);
        Ok(None)
    }

    /// Whether the integers of `range`, which has some, are all among those of the array.
    fn holds(&self, range: KeyRange) -> bool {
        self.has(range.min) && self.has(range.max)
    }

    /// Whether `integer` is among those of the array.
    fn has(&self, integer: i64) -> bool {
        (integer.wrapping_sub(self.first) as u64) < self.len
    }

    /// The position of the entry of `word`.
    #[inline(always)]
    fn place(&self, word: u64) -> u32 {
        let at = word.wrapping_sub(self.first as u64);
        let at = if at < self.len { at } else { self.len };
        let is_sentinel = word == self.sentinel as u64;
        (if is_sentinel { self.len + 1 } else { at }) as u32
    }

    /// The entry of `word`.
    #[inline(always)]
    fn entry(&self, word: u64) -> *mut u32 {
        // SAFETY: the array holds `len + 2` entries.
        unsafe { (self.tickets.ptr() as *mut u32).add(self.place(word) as usize) }
    }

    /// The number of the key `word`, or `None`.
    fn number(&self, word: u64) -> Option<u32> {
        // SAFETY: the entry lies in the array.
        unsafe { *self.entry(word) }.checked_sub(1)
    }

    /// Finds or adds the keys of the `open` rows of a chunk, and puts those with a new key
    /// into `new`. The array covers them, and `next` is the number of the next new key.
    pub fn add(&mut self, chunk: &mut Chunk, open: &Open, mut next: u32, new: &mut Open) {
        for &row in open.rows() {
            let word = chunk.word(row);
            let known = self.number(word);
            let number = known.unwrap_or(next);
            self.put(word, number);
            chunk.set(row, number);
            new.put(row, known.is_none());
            next += known.is_none() as u32;
        }
    }

    /// Gives the key `word`, which the array covers, a number.
    fn put(&mut self, word: u64, number: u32) {
        let place = self.place(word) as usize;
        if place < self.len as usize {
            self.min_touched = self.min_touched.min(place);
            self.max_touched = self.max_touched.max(place + 1);
        }
        // SAFETY: the entry lies in the array, which is borrowed for this call alone.
        unsafe { *(self.tickets.ptr() as *mut u32).add(place) = number + 1 };
    }

    /// Gives the keys of `rows` the numbers of their rows, each of which starts with its
    /// word. The array has no key yet, and covered all of these. It moves to have as much
    /// room below them as above: a map that drops old keys of a rising sequence would
    /// otherwise grow with all that it ever had.
    pub fn put_all(&mut self, form: KeyForm, rows: &RowArray) {
        self.min_touched = usize::MAX;
        self.max_touched = 0;
        let range = self.range_of(form, rows);
        if !range.is_empty() {
            let free = self.len - 1 - range.distance();
            self.first = first_of(range.min.saturating_sub((free / 2) as i64), self.len);
        }
        with_word!(form, W => {
            for number in 0..rows.len() {
                // SAFETY: the row starts with its word.
                self.put(unsafe { W::read(rows.row(number)) }.word(), number as u32);
            }
        });
    }

    /// The range of the keys that `rows` start with.
    pub fn range_of(&self, form: KeyForm, rows: &RowArray) -> KeyRange {
        with_word!(form, W => {
            // SAFETY: the row starts with its word.
            let words = (0..rows.len()).map(|number| unsafe { W::read(rows.row(number)) }.word());
            words.fold(KeyRange::EMPTY, |range, word| match word as i64 {
                word if word == self.sentinel => KeyRange { has_sentinel: true, ..range },
                word => KeyRange { min: range.min.min(word), max: range.max.max(word), ..range },
            })
        })
    }

    /// Forgets the keys of `rows`, which are all it has.
    pub fn forget(&mut self, form: KeyForm, rows: &RowArray) {
        with_word!(form, W => {
            for number in 0..rows.len() {
                // SAFETY: the row starts with its word, whose entry lies in the array.
                unsafe { *self.entry(W::read(rows.row(number)).word()) = 0 };
            }
        });
        self.min_touched = usize::MAX;
        self.max_touched = 0;
    }

    /// Forgets all keys, for those of another execution.
    pub fn renew(&mut self, excess: &mut Excess) {
        if excess.takes(self.tickets.size()) {
            self.tickets.free();
            self.len = 0;
            self.min_touched = usize::MAX;
            self.max_touched = 0;
        } else {
            self.reset();
        }
    }

    /// Forgets all keys, whatever they are.
    pub fn reset(&mut self) {
        // SAFETY: the block has this size.
        unsafe { self.tickets.ptr().write_bytes(0, self.tickets.size()) };
        self.min_touched = usize::MAX;
        self.max_touched = 0;
    }
}

/// The first integer of an array of `len` that starts at `min`, or before it where the
/// integers end.
fn first_of(min: i64, len: u64) -> i64 {
    min.min(i64::MAX - (len as i64 - 1))
}

/// The bytes hash lines allocate for `keys` keys of `form` (~16-32 B/key for 32-bit words,
/// ~21-42 B/key for 64-bit words).
pub(super) fn lines_bytes_for(form: KeyForm, keys: usize) -> usize {
    if keys == 0 {
        return 0;
    }
    let per_line = if form == KeyForm::Word32 {
        4usize
    } else {
        3usize
    };
    let lines = keys.div_ceil(per_line).next_power_of_two();
    lines.saturating_mul(64)
}

/// The fewest distinct keys whose hash lines take at least `4 * len` bytes.
fn needed_keys_for_array(form: KeyForm, len: u64) -> usize {
    let per_line = if form == KeyForm::Word32 {
        4usize
    } else {
        3usize
    };
    let lines = ((len as usize).saturating_mul(size_of::<u32>())).div_ceil(64);
    (lines / 2).saturating_mul(per_line).saturating_add(1)
}

/// Whether a dense integer range of `distance` fits an array whose memory is at most that of
/// hash lines for `estimated_keys` within the query memory limit of `count` arrays.
pub(super) fn fits_dense(
    distance: u64,
    estimated_keys: usize,
    form: KeyForm,
    count: usize,
    allocator: &QdbAllocator,
) -> bool {
    let cap = max_len(count, allocator);
    if distance >= cap {
        return false;
    }
    let len = (distance + 1).next_power_of_two().max(MIN_LEN);
    let base_cap = base_max_len(count, allocator);
    if len <= base_cap {
        return true;
    }
    len <= dense_max_len(count, allocator)
        && (len as usize).saturating_mul(size_of::<u32>()) <= lines_bytes_for(form, estimated_keys)
}

fn base_max_len(count: usize, allocator: &QdbAllocator) -> u64 {
    let share = |limit| (limit / BASE_LIMIT_SHARE / count.max(1) / size_of::<u32>()) as u64;
    let len = allocator.query_limit().map_or(BASE_MAX_LEN, share);
    1u64 << len.clamp(MIN_LEN, BASE_MAX_LEN).ilog2()
}

fn dense_max_len(count: usize, allocator: &QdbAllocator) -> u64 {
    let share = |limit| (limit / DENSE_LIMIT_SHARE / count.max(1) / size_of::<u32>()) as u64;
    let len = allocator.query_limit().map_or(ABS_MAX_LEN, share);
    1u64 << len.clamp(MIN_LEN, ABS_MAX_LEN).ilog2()
}

/// The most entries of each of `count` arrays in the query of `allocator`, a power of 2 so
/// `cover` never allocates beyond the shared part of the limit.
fn max_len(count: usize, allocator: &QdbAllocator) -> u64 {
    base_max_len(count, allocator).max(dense_max_len(count, allocator))
}

/// `len` entries and the two after them, all 0.
fn tickets(len: u64, allocator: &QdbAllocator) -> KernelResult<Block> {
    Block::zeroed((len as usize + 2) * size_of::<u32>(), allocator)
}

/// What a search in an array need not ask of the words of a batch.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Reach {
    /// All are integers of the array, and none is the sentinel.
    Inside,
    /// All are integers of the array or the sentinel.
    InsideOrNull,
    Anywhere,
}

/// Tells the [`Reach`] of a batch of words.
pub(super) struct FindReach<'a> {
    pub array: &'a Array,
    pub words: &'a [u64],
}

impl SimdTask for FindReach<'_> {
    type Output = Reach;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> Reach {
        let Self { array, words } = self;
        let (first, sentinel) = (array.first as u64, array.sentinel as u64);
        // Single fused 8-lane SIMD pass: `array.len` is a power of 2, so any non-sentinel word
        // outside `[first, first + len)` sets a bit at or above `array.len` in `places`.
        let (chunks, tail) = words.as_chunks::<8>();
        let first_v = u64x8::splat(first);
        let sentinel_v = u64x8::splat(sentinel);
        let zero_v = u64x8::splat(0);
        let mut places_v = zero_v;
        let mut has_null_v = mask64x8::splat(false);
        for chunk in chunks {
            let w = u64x8::from_array(*chunk);
            let is_null = w.simd_eq(sentinel_v);
            has_null_v |= is_null;
            let place = w - first_v;
            places_v |= is_null.select(zero_v, place);
        }
        let mut places = places_v.reduce_or();
        let mut any_null = has_null_v.any();
        for &word in tail {
            let is_null = word == sentinel;
            any_null |= is_null;
            let place = word.wrapping_sub(first);
            places |= select_unpredictable(is_null, 0, place);
        }
        if places < array.len {
            if any_null {
                Reach::InsideOrNull
            } else {
                Reach::Inside
            }
        } else {
            Reach::Anywhere
        }
    }
}

/// Finds the tickets of a chunk of keys. Leaves the rows without one open.
pub(super) struct FindInArray<'a, 'b> {
    pub array: &'a Array,
    pub reach: Reach,
    pub chunk: &'a mut Chunk<'b>,
    pub open: &'a mut Open,
}

impl SimdTask for FindInArray<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { array, reach, chunk, open } = self;
        let entries = array.tickets.ptr() as *const u32;
        // the entry of the integer 0, if the array had it
        let zero = entries.wrapping_sub(array.first as usize);
        let words = chunk.tickets.iter_mut().zip(chunk.words);
        match reach {
            Reach::Inside => {
                for (ticket, &word) in words {
                    // SAFETY: the integers of the array are `first` and those after it.
                    *ticket = unsafe { *zero.wrapping_add(word as usize) };
                }
            }
            Reach::InsideOrNull => {
                let sentinel = array.sentinel as u64;
                // the integer that has the place of the sentinel
                let null = (array.first as u64).wrapping_add(array.len + 1);
                for (ticket, &word) in words {
                    let word = select_unpredictable(word == sentinel, null, word);
                    // SAFETY: as above.
                    *ticket = unsafe { *zero.wrapping_add(word as usize) };
                }
            }
            Reach::Anywhere => {
                // two loops, as the first one runs on vectors
                let mut places = [0; CHUNK];
                for (place, &word) in places.iter_mut().zip(chunk.words) {
                    *place = array.place(word);
                }
                for (ticket, &place) in chunk.tickets.iter_mut().zip(&places) {
                    // SAFETY: the array has this entry.
                    *ticket = unsafe { *entries.add(place as usize) };
                }
            }
        }
        open.list(simd, chunk.tickets);
    }
}

/// Finds the numbers of the integers of a whole batch, see [`KeyMap::find_integers`], and returns
/// whether all have one.
///
/// [`KeyMap::find_integers`]: super::KeyMap::find_integers
pub(super) struct FindIntegers<'a> {
    pub array: &'a Array,
    pub integers: &'a [i32],
    pub numbers: &'a mut [u32],
}

impl SimdTask for FindIntegers<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { array, integers, numbers } = self;
        if array.len == 0 || integers.len() != numbers.len() {
            return false;
        }
        // The places wrap around at 32 bits. An integer that gets the place of one that has more
        // bits finds no number there, as no key is that one.
        let first = array.first as i32;
        let entries = array.tickets.ptr() as *const u32;
        let (int_chunks, int_tail) = integers.as_chunks::<8>();
        let first_v = u32x8::splat(first as u32);
        let mut places_v = u32x8::splat(0);
        for chunk in int_chunks {
            let v = i32x8::from_array(*chunk).cast::<u32>() - first_v;
            places_v |= v;
        }
        let mut places = places_v.reduce_or();
        for &integer in int_tail {
            places |= integer.wrapping_sub(first) as u32;
        }
        let sentinel = i32::try_from(array.sentinel).ok();
        let has_sentinel_in_range =
            sentinel.is_some_and(|s| (s.wrapping_sub(first) as u32 as u64) < array.len);
        let mut missing = 0u32;
        if (places as u64) < array.len && !has_sentinel_in_range {
            for (number, &integer) in numbers.iter_mut().zip(integers) {
                let place = integer.wrapping_sub(first) as u32;
                // SAFETY: the length is a power of 2, and no place has a bit from there on.
                let ticket = unsafe { *entries.add(place as usize) };
                missing |= u32::from(ticket == 0);
                *number = ticket.wrapping_sub(1);
            }
        } else {
            let Some(sentinel) = sentinel else {
                return false;
            };
            let sentinel_v = i32x8::splat(sentinel);
            let zero_v = u32x8::splat(0);
            let mut places_v = zero_v;
            for chunk in int_chunks {
                let raw = i32x8::from_array(*chunk);
                let place = raw.cast::<u32>() - first_v;
                places_v |= raw.simd_eq(sentinel_v).select(zero_v, place);
            }
            let mut places = places_v.reduce_or();
            for &integer in int_tail {
                let place = integer.wrapping_sub(first) as u32;
                places |= select_unpredictable(integer == sentinel, 0, place);
            }
            if places as u64 >= array.len {
                return false;
            }
            let null = array.len as u32 + 1;
            for (number, &integer) in numbers.iter_mut().zip(integers) {
                let place = integer.wrapping_sub(first) as u32;
                let place = select_unpredictable(integer == sentinel, null, place);
                // SAFETY: as above, and the array has the entry of the sentinel.
                let ticket = unsafe { *entries.add(place as usize) };
                missing |= u32::from(ticket == 0);
                *number = ticket.wrapping_sub(1);
            }
        }
        missing == 0
    }
}

/// Finds the numbers of `integers` in `array`, writing [`NO_NUMBER`] for any absent or
/// out-of-range integer. Returns `true` when `array` handled the lookup directly.
pub(super) struct FindIntegersAny<'a> {
    pub array: &'a Array,
    pub integers: &'a [i32],
    pub numbers: &'a mut [u32],
}

impl SimdTask for FindIntegersAny<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let Self { array, integers, numbers } = self;
        if array.len == 0 || integers.len() != numbers.len() {
            return false;
        }
        let entries = array.tickets.ptr() as *const u32;
        let len = array.len;
        let first = array.first;
        let outside = len as u32;
        let null_idx = len as u32 + 1;
        let sentinel = i32::try_from(array.sentinel).ok();
        // SAFETY: `array.tickets` holds `len + 2` entries whenever `len > 0`.
        let has_sentinel_ticket =
            sentinel.is_some() && unsafe { *entries.add(null_idx as usize) } != 0;

        // Fast path when all values lie in `[first, first + len)` and the sentinel is not admitted:
        // `put()` never writes the sentinel into `0..len`, so an unadmitted sentinel inside the
        // range reads 0 and becomes `NO_NUMBER`.
        let mut places = 0u64;
        for &integer in integers {
            places |= (integer as i64).wrapping_sub(first) as u64;
        }
        if places < len && !has_sentinel_ticket {
            for (number, &integer) in numbers.iter_mut().zip(integers) {
                let place = (integer as i64).wrapping_sub(first) as usize;
                // SAFETY: `len` is a power of 2 and `places < len` guarantees `place < len`.
                *number = unsafe { *entries.add(place) }.wrapping_sub(1);
            }
            return true;
        }

        if has_sentinel_ticket {
            let s = sentinel.unwrap_or(0);
            for (number, &integer) in numbers.iter_mut().zip(integers) {
                let place = (integer as i64).wrapping_sub(first) as u64;
                let idx = select_unpredictable(place < len, place as u32, outside);
                let idx = select_unpredictable(integer == s, null_idx, idx);
                // SAFETY: `idx <= len + 1` and `array.tickets` holds `len + 2` entries.
                *number = unsafe { *entries.add(idx as usize) }.wrapping_sub(1);
            }
        } else {
            for (number, &integer) in numbers.iter_mut().zip(integers) {
                let place = (integer as i64).wrapping_sub(first) as u64;
                let idx = select_unpredictable(place < len, place as u32, outside);
                // SAFETY: `idx <= len` and `array.tickets` holds `len + 2` entries.
                *number = unsafe { *entries.add(idx as usize) }.wrapping_sub(1);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::{dispatch, Isa, Tier};

    fn linear_trim(array: &Array) -> (usize, usize, i64) {
        let view = array.view();
        if let Some(lo) = view.tickets.iter().position(|&t| t != 0) {
            let hi = view.tickets.iter().rposition(|&t| t != 0).unwrap_or(lo) + 1;
            (lo, hi, view.first.wrapping_add(lo as i64))
        } else {
            (0, 0, view.first)
        }
    }

    #[test]
    fn find_reach_fused_simd_matches_all_cases_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        // Test both sentinel outside range (`i64::MIN`) and sentinel inside range (`0`, like IPV4).
        for sentinel in [i64::MIN, 0i64] {
            let mut array = Array::new(sentinel, &alloc);
            let range = KeyRange { min: -16, max: 16, has_sentinel: false };
            assert_eq!(
                array
                    .cover(range, true, 0, 1000, KeyForm::Word32, &alloc)
                    .unwrap(),
                None
            );
            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else { continue };
                for len in [1usize, 7, 8, 9, 17, 33] {
                    // All inside, none sentinel
                    let inside: Vec<u64> = (0..len)
                        .map(|i| {
                            let v = (i as i64 % 15) + 1;
                            v as u64
                        })
                        .collect();
                    assert_eq!(
                        dispatch(tier, FindReach { array: &array, words: &inside }),
                        Reach::Inside,
                        "isa={} sentinel={sentinel} len={len}",
                        isa.name()
                    );

                    // Inside plus sentinel in last position (tests both vector and scalar tail)
                    let mut with_null = inside.clone();
                    with_null[len - 1] = sentinel as u64;
                    assert_eq!(
                        dispatch(tier, FindReach { array: &array, words: &with_null }),
                        Reach::InsideOrNull,
                        "isa={} sentinel={sentinel} len={len}",
                        isa.name()
                    );

                    // Outside range
                    let mut outside = inside.clone();
                    outside[len / 2] = 10_000u64;
                    assert_eq!(
                        dispatch(tier, FindReach { array: &array, words: &outside }),
                        Reach::Anywhere,
                        "isa={} sentinel={sentinel} len={len}",
                        isa.name()
                    );
                }
            }
        }
    }

    #[test]
    fn array_view_trimmed_tracks_exact_bounds_in_o1_across_growth_and_resets() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut array = Array::new(i64::MIN, &alloc);

        // Empty array
        let (v, lo, hi) = array.view_trimmed();
        assert!(v.tickets.is_empty());
        assert_eq!((lo, hi), (0, 0));

        // Cover [100, 120] and insert sentinel only -> trimmed tickets still empty
        let r1 = KeyRange { min: 100, max: 120, has_sentinel: true };
        assert_eq!(
            array
                .cover(r1, true, 0, 1000, KeyForm::Word32, &alloc)
                .unwrap(),
            None
        );
        array.put(i64::MIN as u64, 0);
        let (v, lo, hi) = array.view_trimmed();
        assert!(v.tickets.is_empty());
        assert_eq!(v.sentinel_ticket, 1);
        assert_eq!((lo, hi), (0, 0));

        // Insert keys 105 and 115
        array.put(105u64, 1);
        array.put(115u64, 2);
        let (v, lo, hi) = array.view_trimmed();
        assert_eq!((lo, hi, v.first), linear_trim(&array));
        assert_eq!(v.tickets.len(), 11);
        assert_eq!(v.tickets[0], 2);
        assert_eq!(v.tickets[10], 3);

        // Grow to the left (key 10 < first) -> min_touched/max_touched must shift cleanly
        let r_left = KeyRange { min: 10, max: 10, has_sentinel: false };
        assert_eq!(
            array
                .cover(r_left, false, 3, 10_000, KeyForm::Word32, &alloc)
                .unwrap(),
            None
        );
        let (v, lo, hi) = array.view_trimmed();
        assert_eq!((lo, hi, v.first), linear_trim(&array));
        array.put(10u64, 3);
        let (v, lo, hi) = array.view_trimmed();
        assert_eq!((lo, hi, v.first), linear_trim(&array));
        assert_eq!(v.first, 10);
        assert_eq!(v.tickets.len(), 106);

        // Grow to the right (key 500)
        let r_right = KeyRange { min: 500, max: 500, has_sentinel: false };
        assert_eq!(
            array
                .cover(r_right, false, 4, 100_000, KeyForm::Word32, &alloc)
                .unwrap(),
            None
        );
        array.put(500u64, 4);
        let (v, lo, hi) = array.view_trimmed();
        assert_eq!((lo, hi, v.first), linear_trim(&array));
        assert_eq!(v.first, 10);
        assert_eq!(v.tickets.len(), 491);

        // Reset clears tracked bounds
        array.reset();
        let (v, lo, hi) = array.view_trimmed();
        assert!(v.tickets.is_empty());
        assert_eq!((lo, hi), (0, 0));
    }
}
