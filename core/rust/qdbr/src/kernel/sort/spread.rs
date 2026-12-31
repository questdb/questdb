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

//! Spreads the rows of a sort to their ranges, a piece of a driver's rows at a time.
//!
//! A piece moves into spare memory of the same size, its ranges one after the other and the
//! rows of each in the order they had, and leaves its own memory as the spare of the next
//! one: no row moves twice, and all pieces together take no memory but that of one piece for
//! each call at a time. A piece whose keys rise or fall stays where it is, as its ranges
//! follow each other already.
//!
//! What a piece has of a range is a [`Cut`]. Where the references of each driver rise, the rows of
//! a range go in the order of these, see [`Slices`]: slices of the cuts of all drivers, any number
//! of them, which are never listed.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::per_driver::PerDriver;
use crate::kernel::simd::Tier;
use crate::kernel::sort::driver::Driver;
use crate::kernel::sort::encode::rank_symbols;
use crate::kernel::sort::entry::Entry;
use crate::kernel::sort::in_place::{sort_in_place, InPlace};
use crate::kernel::sort::keys::SortKeys;
use crate::kernel::sort::make_room;
use crate::kernel::sort::merge::merge;
use crate::kernel::sort::ranges::Ranges;
use crate::kernel::sort::run::{is_rising, never_rises, sort_run, KeyOrder, Scratch};
use std::cell::UnsafeCell;
use std::mem::replace;
use std::ops::Range;
use std::ptr::null_mut;
use std::simd::Simd as Vector;
use std::slice;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

/// The rows of the sample for each range that a sort wants: with fewer the largest range
/// gets longer.
const SAMPLE_PER_RANGE: usize = 32;
/// The most stretches in order that a range merges instead of sorting them.
const MAX_MERGED: usize = 32;
/// The rows that a move compares at a time, and those that a count takes at a time.
const STEP: usize = 8;
const LANES: usize = 4;

/// A piece of a chunk of a driver.
struct Piece<E> {
    entries: *mut E,
    len: usize,
    key_order: KeyOrder,
    /// Whether no key is above the one before, so that the last rows go first.
    falls: bool,
    holds_symbols: bool,
}

/// The rows of a piece, or a part of them, that belong to one range.
pub struct Cut<E> {
    pub entries: *mut E,
    pub len: usize,
    pub key_order: KeyOrder,
}

impl<E> Copy for Cut<E> {}

impl<E> Clone for Cut<E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: Entry> Cut<E> {
    /// # Safety
    /// Nobody changes the entries for `'a`.
    #[inline(always)]
    pub unsafe fn entries<'a>(&self) -> &'a [E] {
        // SAFETY: the entries of a piece, and the rest is the caller's.
        unsafe { slice::from_raw_parts(self.entries, self.len) }
    }

    /// Takes the first `len` entries off the cut.
    fn take(&mut self, len: usize) -> Self {
        let first = Self { len, ..*self };
        self.entries = self.entries.wrapping_add(len);
        self.len -= len;
        first
    }
}

/// What a driver still has of a range: the cut at hand, and those at `rest`.
struct Head<E> {
    cut: Cut<E>,
    rest: Range<usize>,
}

/// The memory of a call that spreads a piece or sorts a range.
pub struct Desk<E> {
    /// The memory that the desk took. A piece may have left its rows there for its own.
    owned: AcVec<AcVec<E>>,
    /// Room for `rows` entries.
    room: *mut E,
    rows: usize,
    /// The range of each row of a piece, the rows of each range, counted in lanes that do not
    /// wait for each other, and the place of its next row.
    ranges: AcVec<u16>,
    counts: AcVec<[u32; LANES]>,
    nexts: AcVec<u32>,
    pub range: RangeRows<E>,
    pub scratch: Scratch<E>,
}

/// The rows of the range that a call sorts.
pub struct RangeRows<E> {
    /// What the pieces have of it, a cut each at most, and the cuts of each driver that has some.
    pub cuts: AcVec<Cut<E>>,
    runs: AcVec<Range<usize>>,
    /// Whether the rows go in the order of their references, rather than one cut after the other.
    is_row_order: bool,
    /// Where the rows are if they left the cuts.
    pub moved: Option<Cut<E>>,
    /// What [`RangeRows::slices`] goes through.
    heads: AcVec<Head<E>>,
}

impl<E: Entry> Desk<E> {
    pub fn new(allocator: QdbAllocator, tier: Tier) -> Self {
        Self {
            owned: AcVec::new_in(allocator.clone()),
            room: null_mut(),
            rows: 0,
            ranges: AcVec::new_in(allocator.clone()),
            counts: AcVec::new_in(allocator.clone()),
            nexts: AcVec::new_in(allocator.clone()),
            range: RangeRows {
                cuts: AcVec::new_in(allocator.clone()),
                runs: AcVec::new_in(allocator.clone()),
                is_row_order: false,
                moved: None,
                heads: AcVec::new_in(allocator.clone()),
            },
            scratch: Scratch::new(allocator, tier),
        }
    }

    /// The memory of a desk, and of its place in the lists of them, whose calls move pieces of
    /// `spread` to their ranges and sort as many rows.
    pub fn bytes(spread: &Spread<E>) -> usize {
        size_of::<(Self, usize)>()
            // a list starts with room for four
            + 4 * size_of::<AcVec<E>>()
            + spread.piece_rows * (size_of::<E>() + size_of::<u16>())
            + Self::scratch_bytes(spread.piece_rows)
            + spread.pieces.len() * size_of::<Cut<E>>()
            + spread.drivers.len() * size_of::<(Range<usize>, Head<E>)>()
            + spread.ranges() * size_of::<[u32; LANES + 1]>()
    }

    /// The rows that the desk has room for.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The memory that a call sorts `rows` rows with besides the room.
    pub fn scratch_bytes(rows: usize) -> usize {
        rows * size_of::<E>()
    }

    /// Room for `rows` entries, which hold anything.
    pub fn reserve(&mut self, rows: usize) -> KernelResult<*mut E> {
        if self.rows < rows {
            let mut room = AcVec::new_in(self.owned.allocator().clone());
            room.resize_with(rows, E::default)?;
            let address = room.as_mut_ptr();
            self.owned.push(room)?;
            (self.room, self.rows) = (address, rows);
        }
        Ok(self.room)
    }

    /// Frees what the calls that spread pieces needed, and makes room for the lists of those
    /// that sort the ranges of `spread`.
    pub fn begin_parts(&mut self, spread: &Spread<E>) -> KernelResult<()> {
        self.free_all_but_rooms();
        let RangeRows { cuts, runs, heads, .. } = &mut self.range;
        make_room(cuts, spread.pieces.len())?;
        make_room(runs, spread.drivers.len())?;
        make_room(heads, spread.drivers.len())
    }

    /// Frees all but the room, and the memory in which the rows of a piece may be.
    pub fn free_all_but_rooms(&mut self) {
        let new = Self::new(self.owned.allocator().clone(), self.scratch.tier());
        let Self { owned, room, rows, .. } = replace(self, new);
        (self.owned, self.room, self.rows) = (owned, room, rows);
    }

    /// Merges the rows to `to`, which has place for all, if they are a few slices in order, and
    /// tells whether they were.
    fn merge(&mut self, to: &mut [E]) -> KernelResult<bool> {
        if self.range.cuts.len() > MAX_MERGED || !self.range.has_order() {
            return Ok(false);
        }
        let mut runs: [&[E]; MAX_MERGED] = [&[]; MAX_MERGED];
        let mut count = 0;
        for rows in self.range.slices(0, usize::MAX)? {
            let Some(run) = runs.get_mut(count) else {
                return Ok(false);
            };
            *run = rows;
            count += 1;
        }
        Ok(merge(&mut runs[..count], &mut self.scratch.room, to).is_ok())
    }
}

impl<E: Entry> RangeRows<E> {
    /// The rows of the range in their order but for the first `skip`, `rows` of them at most.
    pub fn slices(&mut self, skip: usize, rows: usize) -> KernelResult<Slices<'_, E>> {
        let Self { cuts, runs, moved, heads, .. } = self;
        heads.clear();
        let mut listed = moved.as_ref().map_or(&cuts[..], slice::from_ref);
        if self.is_row_order && moved.is_none() {
            for run in runs.iter() {
                let rest = run.start + 1..run.end;
                heads.push(Head { cut: cuts[run.start], rest })?;
            }
            listed = &[];
        }
        Ok(Slices { cuts, heads, listed: listed.iter(), skip, rows })
    }

    /// Whether the rows of each cut are in order, and those of equal keys in all of them.
    fn has_order(&self) -> bool {
        let mut cuts = self.cuts.iter();
        self.is_row_order && cuts.all(|cut| cut.key_order == KeyOrder::Rising)
    }

    /// Whether the rows are in order where they are.
    fn is_sorted(&mut self) -> KernelResult<bool> {
        if !self.has_order() {
            return Ok(false);
        }
        let mut last: Option<&E> = None;
        Ok(self.slices(0, usize::MAX)?.all(|rows| {
            let follows = last.is_none_or(|last| last.is_at_most(&rows[0]));
            last = rows.last();
            follows
        }))
    }

    /// Sorts the rows in the cuts.
    ///
    /// # Safety
    /// No other call uses them.
    pub unsafe fn sort_in_place(&mut self) {
        // SAFETY: forwarded to the caller.
        unsafe { sort_in_place(&self.cuts) };
        self.is_row_order = false;
    }
}

/// The rows of a range in their order, slice by slice: those of the cuts of all drivers in the
/// order of their references, or one cut after the other.
pub struct Slices<'a, E> {
    cuts: &'a [Cut<E>],
    /// What the drivers still have, one each.
    heads: &'a mut AcVec<Head<E>>,
    /// The cuts to go through one after the other.
    listed: slice::Iter<'a, Cut<E>>,
    /// The rows to leave out, and those that come then.
    skip: usize,
    rows: usize,
}

impl<E: Entry> Slices<'_, E> {
    fn next_cut(&mut self) -> Option<Cut<E>> {
        let Self { cuts, heads, listed, .. } = self;
        if heads.is_empty() {
            return listed.next().copied();
        }
        // the head that has the first row, and the first row of the others
        let (mut first, mut row, mut limit) = (0, u64::MAX, u64::MAX);
        if heads.len() > 1 {
            for (at, head) in heads.iter().enumerate() {
                // SAFETY: a cut that has rows, which stay as they are, here and below.
                let other = unsafe { &*head.cut.entries }.row();
                if other < row {
                    (first, row, limit) = (at, other, row);
                } else {
                    limit = limit.min(other);
                }
            }
        }
        let head = &mut heads[first];
        let len = match limit {
            u64::MAX => head.cut.len,
            _ if row == limit => rows_below(unsafe { head.cut.entries() }, limit + 1).max(1),
            _ => rows_below(unsafe { head.cut.entries() }, limit).max(1),
        };
        let next = head.cut.take(len);
        if head.cut.len == 0 {
            match head.rest.next() {
                Some(cut) => head.cut = cuts[cut],
                None => {
                    let last = heads.len() - 1;
                    heads.swap(first, last);
                    heads.truncate(last);
                }
            }
        }
        Some(next)
    }
}

impl<'a, E: Entry> Iterator for Slices<'a, E> {
    type Item = &'a [E];

    fn next(&mut self) -> Option<&'a [E]> {
        while self.rows > 0 {
            // SAFETY: nobody changes the rows for as long as the desk goes through them.
            let entries = unsafe { self.next_cut()?.entries() };
            let from = self.skip.min(entries.len());
            let to = entries.len().min(from.saturating_add(self.rows));
            self.skip -= from;
            self.rows -= to - from;
            if from < to {
                return Some(&entries[from..to]);
            }
        }
        None
    }
}

/// The rows of a sort, in pieces, and what each piece has of each range.
pub struct Spread<E> {
    tier: Tier,
    /// The call that spreads a piece is the only one that uses it.
    pieces: AcVec<UnsafeCell<Piece<E>>>,
    /// The first piece of each driver, and then the number of pieces.
    drivers: AcVec<usize>,
    /// The rows of the longest piece.
    piece_rows: usize,
    /// Whether the references of the rows of each driver rise.
    is_row_order: bool,
    /// Whether the rows are in order, piece after piece.
    is_sorted: bool,
    /// None for one range of all rows.
    ranges: Option<Ranges<E>>,
    /// How many rows of a piece go before a range, by the range and then the piece.
    starts: AcVec<AtomicU32>,
}

impl<E: Entry> Spread<E> {
    /// No rows, one range.
    pub fn new(allocator: &QdbAllocator, tier: Tier) -> Self {
        Self {
            tier,
            pieces: AcVec::new_in(allocator.clone()),
            drivers: AcVec::new_in(allocator.clone()),
            piece_rows: 0,
            is_row_order: true,
            is_sorted: false,
            ranges: None,
            starts: AcVec::new_in(allocator.clone()),
        }
    }

    /// Takes the rows of `drivers`, each in its order, in pieces of `piece_rows` rows. They
    /// are one range up to a call of [`Spread::cut`].
    pub fn take_chunks(
        &mut self,
        drivers: &mut PerDriver<Driver<E>>,
        piece_rows: usize,
    ) -> KernelResult<()> {
        let chunks = drivers.iter_mut();
        let chunks = chunks.flat_map(|(_, driver)| driver.chunks.iter());
        let pieces = chunks.map(|chunk| chunk.entries.len().div_ceil(piece_rows));
        make_room(&mut self.pieces, pieces.sum())?;
        make_room(&mut self.drivers, drivers.drivers() + 1)?;
        for (_, driver) in drivers.iter_mut() {
            self.drivers.push(self.pieces.len())?;
            for chunk in driver.chunks.iter_mut() {
                self.is_row_order &= chunk.is_row_order;
                for entries in chunk.entries.chunks_mut(piece_rows) {
                    self.piece_rows = self.piece_rows.max(entries.len());
                    self.pieces.push(UnsafeCell::new(Piece {
                        entries: entries.as_mut_ptr(),
                        len: entries.len(),
                        key_order: chunk.key_order,
                        falls: false,
                        holds_symbols: chunk.holds_symbols,
                    }))?;
                }
            }
        }
        Ok(self.drivers.push(self.pieces.len())?)
    }

    /// Puts the ranks of the symbols that the entries of piece `piece` hold in their place.
    ///
    /// # Safety
    /// No other call uses the piece.
    pub unsafe fn rank(&self, keys: &SortKeys, piece: usize) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, here and below.
        let piece = unsafe { &mut *self.piece(piece)?.get() };
        unsafe { piece.rank(self.tier, keys) };
        Ok(())
    }

    /// The sort of the rows of all pieces where they are, after which these are one range that
    /// needs no sort.
    pub fn in_place(&mut self) -> KernelResult<InPlace<E>> {
        let mut cuts = AcVec::with_capacity_in(self.pieces.len(), self.pieces.allocator().clone())?;
        for piece in self.pieces.iter_mut() {
            let Piece { entries, len, key_order, .. } = *piece.get_mut();
            cuts.push(Cut { entries, len, key_order })?;
        }
        (self.is_row_order, self.is_sorted) = (false, true);
        InPlace::new(cuts)
    }

    fn piece(&self, piece: usize) -> KernelResult<&UnsafeCell<Piece<E>>> {
        let count = self.pieces.len();
        let piece = self.pieces.get(piece);
        piece.ok_or_else(|| KernelError::invalid(format!("no such piece among {count}")))
    }

    /// Cuts the keys into about `count` ranges, to which [`Spread::spread`] moves the rows. The
    /// sample has the rows of a piece at most.
    pub fn cut(&mut self, keys: &SortKeys, count: usize) -> KernelResult<()> {
        let allocator = self.pieces.allocator();
        let mut sample = AcVec::new_in(allocator.clone());
        let most = self.piece_rows.min(count * SAMPLE_PER_RANGE);
        sample.resize_with(most, E::default)?;
        let rows = self.sample(keys, &mut sample);
        let sample = &mut sample[..rows];
        // it does not matter which one of equal keys goes first
        let mut scratch = Scratch::new(allocator.clone(), self.tier);
        sort_run(sample, &mut scratch, true, KeyOrder::Unknown);
        let ranges = Ranges::new(sample, rows / count, allocator)?;
        let starts = (ranges.count() + 1) * self.pieces.len();
        self.starts.resize_with(starts, AtomicU32::default)?;
        self.ranges = Some(ranges);
        Ok(())
    }

    /// Copies rows from places all over the pieces to `sample`, as many as it has place for or
    /// a few less, and returns their number.
    fn sample(&self, keys: &SortKeys, sample: &mut [E]) -> usize {
        // SAFETY: no call uses the rows yet.
        let pieces = || self.pieces.iter().map(|piece| unsafe { &*piece.get() });
        let rows: usize = pieces().map(|piece| piece.len).sum();
        let step = rows.div_ceil(sample.len().max(1)).max(1);
        let (mut from, mut count) = (0, 0);
        for piece in pieces() {
            // SAFETY: as above.
            let entries = unsafe { slice::from_raw_parts(piece.entries, piece.len) };
            let first = count;
            while from < entries.len() {
                // no fixed distance, which the data may have as well: the fractions of the
                // multiples of the golden ratio lie apart
                let fraction = (count as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                let place = from + ((fraction as u128 * step as u128) >> 64) as usize;
                sample[count] = entries[place.min(entries.len() - 1)];
                count += 1;
                from += step;
            }
            from -= entries.len();
            if piece.holds_symbols {
                rank_symbols(self.tier, keys, &mut sample[first..count]);
            }
        }
        count
    }

    /// The rows of the longest piece.
    pub fn piece_rows(&self) -> usize {
        self.piece_rows
    }

    pub fn pieces(&self) -> usize {
        self.pieces.len()
    }

    pub fn ranges(&self) -> usize {
        self.ranges.as_ref().map_or(1, Ranges::count)
    }

    /// Whether the range `range` needs no sort, whatever its rows: they are sorted, or have the
    /// same key and go in the order of their references.
    pub fn needs_no_sort(&self, range: usize) -> bool {
        let ranges = self.ranges.as_ref();
        self.is_sorted
            || self.is_row_order && ranges.is_some_and(|ranges| ranges.has_one_key(range))
    }

    /// Puts the rows of the range `range`, whose cuts `desk` has, in order: in the memory of the
    /// desk, or, where they are few enough already, or there is no memory, in the cuts.
    ///
    /// # Safety
    /// No other call uses the range, unless it needs no sort.
    pub unsafe fn sort(&self, range: usize, desk: &mut Desk<E>) -> KernelResult<()> {
        if self.needs_no_sort(range) {
            return Ok(());
        }
        if let [cut] = desk.range.cuts[..] {
            // SAFETY: forwarded to the caller.
            let run = unsafe { slice::from_raw_parts_mut(cut.entries, cut.len) };
            sort_run(run, &mut desk.scratch, self.is_row_order, cut.key_order);
            return Ok(());
        }
        if desk.range.is_sorted()? {
            return Ok(());
        }
        let rows = desk.range.cuts.iter().map(|cut| cut.len).sum();
        let Ok(room) = desk.reserve(rows) else {
            // SAFETY: forwarded to the caller.
            unsafe { desk.range.sort_in_place() };
            return Ok(());
        };
        // SAFETY: the room has place for as many rows, and no cut is there.
        let run = unsafe { slice::from_raw_parts_mut(room, rows) };
        if !desk.merge(run)? {
            let mut rest = &mut *run;
            for rows in desk.range.slices(0, usize::MAX)? {
                let (to, others) = rest.split_at_mut(rows.len());
                to.copy_from_slice(rows);
                rest = others;
            }
            sort_run(run, &mut desk.scratch, self.is_row_order, KeyOrder::Unknown);
        }
        desk.range.moved = Some(Cut {
            entries: room,
            len: rows,
            key_order: KeyOrder::Rising,
        });
        Ok(())
    }

    /// How many rows are in the range `range`, and how many pieces have some of them, once every
    /// piece is spread.
    pub fn extent(&mut self, range: usize) -> (usize, usize) {
        let pieces = self.pieces.len();
        if self.ranges.is_none() {
            let rows = self.pieces.iter_mut().map(|piece| piece.get_mut().len);
            return (rows.sum(), pieces);
        }
        let starts = &mut self.starts[range * pieces..(range + 2) * pieces];
        let (starts, ends) = starts.split_at_mut(pieces);
        let rows = starts
            .iter_mut()
            .zip(ends)
            .map(|(start, end)| *end.get_mut() - *start.get_mut());
        let (rows, pieces) = rows.fold((0, 0), |(all, pieces), rows| {
            (all + rows as u64, pieces + (rows > 0) as u64)
        });
        (rows as usize, pieces as usize)
    }

    /// Moves the rows of piece `piece` to their ranges.
    ///
    /// # Safety
    /// No other call uses the piece.
    pub unsafe fn spread(
        &self,
        keys: &SortKeys,
        piece: usize,
        desk: &mut Desk<E>,
    ) -> KernelResult<()> {
        let own = self.piece(piece)?;
        let Some(ranges) = &self.ranges else {
            return Err(KernelError::invalid("a spread to one range"));
        };
        let count = ranges.count();
        let start = |range: usize, rows: usize| {
            self.starts[range * self.pieces.len() + piece].store(rows as u32, Relaxed);
        };
        // SAFETY: forwarded to the caller. The rows are those of a chunk, which no push
        // changes any more, or in the memory of a desk, which no desk uses.
        let own = unsafe { &mut *own.get() };
        // SAFETY: forwarded to the caller. Ranking completes before `entries` borrows the
        // buffer, eliminating mutable aliasing and letting ordered symbol pieces take the
        // zero-copy path below.
        unsafe { own.rank(self.tier, keys) };
        // SAFETY: as above; `own.rank` no longer holds a reference to the entries.
        let entries = unsafe { slice::from_raw_parts_mut(own.entries, own.len) };
        own.notice_order(self.tier, entries);
        if own.key_order == KeyOrder::Rising || own.falls {
            // the ranges follow each other, and few of them have rows
            let range = |entry: Option<&E>| entry.map_or(0, |entry| ranges.of(entry));
            let (first, last) = (range(entries.first()), range(entries.last()));
            let (lowest, highest) = (first.min(last), first.max(last));
            start(0, 0);
            for range in 1..=count {
                start(
                    range,
                    match range {
                        _ if range <= lowest => 0,
                        _ if range > highest => own.len,
                        _ if own.falls => {
                            own.len - entries.partition_point(|entry| ranges.of(entry) >= range)
                        }
                        _ => entries.partition_point(|entry| ranges.of(entry) < range),
                    },
                );
            }
            return Ok(());
        }

        let to = desk.reserve(self.piece_rows)?;
        let Desk { ranges: found, counts, nexts, .. } = desk;
        if found.len() < self.piece_rows {
            found.resize(self.piece_rows, 0)?;
        }
        counts.clear();
        counts.resize(count, [0; LANES])?;
        nexts.clear();
        nexts.resize(count, 0)?;
        let found = &mut found[..entries.len()];
        ranges.find(self.tier, entries, found);
        let (steps, rest) = found.as_chunks::<LANES>();
        for step in steps {
            for (lane, &range) in step.iter().enumerate() {
                counts[range as usize][lane] += 1;
            }
        }
        for &range in rest {
            counts[range as usize][0] += 1;
        }
        let mut before = 0;
        for (range, (counts, next)) in counts.iter().zip(nexts.iter_mut()).enumerate() {
            start(range, before as usize);
            *next = before;
            before += counts.iter().sum::<u32>();
        }
        start(count, before as usize);
        // SAFETY: the room has place for as many rows as a piece. The counts are those of
        // the ranges found, so that each row gets a place of its own among as many.
        unsafe { move_rows(entries, found, nexts, to) };
        if own.len == self.piece_rows {
            (own.entries, desk.room) = (to, own.entries);
            desk.rows = own.len;
        } else {
            // the room stays as large as a piece
            entries.copy_from_slice(unsafe { slice::from_raw_parts(to, own.len) });
        }
        Ok(())
    }

    /// Lists in `desk` what the pieces have of range `range`, once every piece is spread.
    pub fn cuts(&self, range: usize, desk: &mut Desk<E>) -> KernelResult<()> {
        let RangeRows { cuts, runs, .. } = &mut desk.range;
        cuts.clear();
        runs.clear();
        for pieces in self.drivers.windows(2) {
            let first = cuts.len();
            for piece in pieces[0]..pieces[1] {
                let cut = self.cut_of(range, piece);
                if cut.len > 0 {
                    cuts.push(cut)?;
                }
            }
            if first < cuts.len() {
                runs.push(first..cuts.len())?;
            }
        }
        (desk.range.is_row_order, desk.range.moved) = (self.is_row_order, None);
        Ok(())
    }

    /// The rows of the range `range` in piece `piece`.
    fn cut_of(&self, range: usize, piece: usize) -> Cut<E> {
        let count = self.pieces.len();
        let start = |range: usize| self.starts[range * count + piece].load(Relaxed) as usize;
        // SAFETY: no call changes a piece any more.
        let own = unsafe { &*self.pieces[piece].get() };
        let (from, to) = match self.ranges {
            Some(_) => (start(range), start(range + 1)),
            None => (0, own.len),
        };
        let first = if own.falls { own.len - to } else { from };
        Cut {
            entries: own.entries.wrapping_add(first),
            len: to - from,
            key_order: own.key_order,
        }
    }
}

impl<E: Entry> Piece<E> {
    /// Puts the ranks of the symbols that the entries hold in their place.
    ///
    /// # Safety
    /// No other call uses the entries.
    unsafe fn rank(&mut self, tier: Tier, keys: &SortKeys) {
        if replace(&mut self.holds_symbols, false) {
            // SAFETY: the entries of the piece, and the rest is the caller's.
            rank_symbols(tier, keys, unsafe {
                slice::from_raw_parts_mut(self.entries, self.len)
            });
        }
    }

    /// Finds out whether the keys of `entries`, those of the piece, rise or fall, unless the
    /// driver noticed.
    fn notice_order(&mut self, tier: Tier, entries: &[E]) {
        if self.key_order == KeyOrder::Unknown {
            if is_rising(tier, entries) {
                self.key_order = KeyOrder::Rising;
            } else {
                self.falls = never_rises(tier, entries);
            }
        } else {
            self.falls = self.key_order == KeyOrder::Falling;
        }
    }
}

/// Writes each of `entries` to the next place of its range, one of `ranges`, which `nexts`
/// has, in the memory at `to`.
///
/// # Safety
/// Every range is one of `nexts`, whose places, for as many entries as the range has, are in
/// the memory at `to` and in no other range.
unsafe fn move_rows<E: Entry>(entries: &[E], ranges: &[u16], nexts: &mut [u32], to: *mut E) {
    let next = |nexts: &mut [u32], range: u16, count: usize| {
        // SAFETY: forwarded to the caller.
        let next = unsafe { nexts.get_unchecked_mut(range as usize) };
        let place = *next as usize;
        *next += count as u32;
        // SAFETY: as above.
        unsafe { to.add(place) }
    };
    let (range_steps, last_ranges) = ranges.as_chunks::<STEP>();
    let (entry_steps, last_entries) = entries.as_chunks::<STEP>();
    for (ranges, entries) in range_steps.iter().zip(entry_steps) {
        // rows of one range, as many keys in a row are in some data, move at once
        if Vector::from_array(*ranges) == Vector::splat(ranges[0]) {
            unsafe {
                next(nexts, ranges[0], STEP)
                    .cast::<[E; STEP]>()
                    .write(*entries)
            };
        } else {
            for (&range, entry) in ranges.iter().zip(entries) {
                unsafe { next(nexts, range, 1).write(*entry) };
            }
        }
    }
    for (&range, entry) in last_ranges.iter().zip(last_entries) {
        unsafe { next(nexts, range, 1).write(*entry) };
    }
}

/// How many of `entries`, whose references rise, have a reference below `limit`: a few steps
/// when they are few, as when the rows of several drivers alternate.
fn rows_below<E: Entry>(entries: &[E], limit: u64) -> usize {
    let is_below = |entry: &E| entry.row() < limit;
    if entries.last().is_some_and(is_below) {
        return entries.len();
    }
    let mut to = 1;
    while entries.get(to - 1).is_some_and(is_below) {
        to *= 2;
    }
    let from = to / 2;
    from + entries[from..to.min(entries.len())].partition_point(is_below)
}
