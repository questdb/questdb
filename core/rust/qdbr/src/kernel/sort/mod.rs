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

//! Sorts rows by their keys on many threads.
//!
//! - [`keys`]: what an ORDER BY sorts by; [`encode`]: the bytes of a key, and [`decode`] back
//!   again; [`row_keys`]: those of the keys with texts.
//! - [`entry`]: the key and the reference of a row, which are all that moves; the
//!   rows stay where Java keeps them.
//! - [`driver`]: the rows a driver takes, with a LIMIT only the best of them.
//! - [`ranks`]: the ranks of symbols, for keys that hold them in place of the texts.
//! - [`ranges`]: the ranges of keys that the rows are cut into, and [`spread`]: the rows of
//!   each driver on their way there.
//! - [`run`]: the sort of the rows of a range, with [`codes`] for texts; [`merge`]: the merge
//!   of rows that are sorted in stretches; [`in_place`]: the sort without memory; [`order`]: the
//!   references of the sorted rows.
//! - [`streams`]: the merge of inputs that are in order already.
//!
//! A sort takes the batches of its drivers with [`Sort::push`], whose calls may overlap, one
//! per driver at a time, until [`Sort::begin`] ends the input. The work after that goes in
//! rounds: [`Sort::begin`] and then [`Sort::next_round`] tell how many calls of [`Sort::run`]
//! the next round has, which may overlap, and 0 when the rows are in order:
//!
//! 1. The rows of each driver spread, piece by piece, to ranges of keys, each of which has
//!    about as many rows as the cache near a core holds. A few rows are one range, and need no
//!    such round.
//! 2. Each range gets its rows from all pieces, and sorts them. A range that no row of the
//!    result is in stays as it is, and so does one of a single key, or whose rows come in
//!    order.
//!
//! The rows of one chunk need no round if they are few or there is one thread: [`Sort::begin`]
//! sorts them. [`Sort::finish`] ends the sort, and any number of threads read the order.
//!
//! The order is total, as the references of the rows break the ties of equal keys, so
//! it depends neither on the number of drivers nor on which driver took a row. Nor does it
//! depend on the ranges, see [`ranges`]. Where the references of each driver rise, a range
//! takes its rows in the order of these, and a stable sort, which compares none, keeps it.
//!
//! A call is bounded: a push by its batch, the others by a piece, a range or a step.
//!
//! # Memory
//!
//! Besides the entries, each call at a time takes the memory of a piece, and as much again
//! to sort a range with. The references of the rows go into an array, or, where there is no
//! memory for one, to where the entries were. The memory at the end of the input decides how
//! many calls go at a time, and how large the pieces are. Where there is none, all rows are
//! sorted where they are, see [`in_place`], in rounds of one step, as a call does with a range
//! that finds no memory.
//!
//! # x86
//!
//! What the loops cost there, per row, in instructions and in cycles of a core with AVX2
//! (Zen 3) and of one with AVX-512 (Zen 4). These are estimates of llvm-mca for data in
//! the nearest cache, not measurements. The last column is what the work needs at least.
//!
//! | loop                        | SSE2 | AVX2       | AVX-512    | least |
//! |-----------------------------|------|------------|------------|-------|
//! | encode a LONG               | 1.5  | 0.5 (0.25) | 0.25 (0.13)| 0.25  |
//! | entry of a word and a row   | 4.0  | 3.0 (1.0)  | 1.6 (0.5)  | 1.1   |
//! | rising?                     | 3.9  | 3.9 (1.0)  | 2.1 (0.7)  | 0.75  |
//! | bits that differ            | 3.0  | 1.6 (0.4)  | 0.5 (0.13) | 0.5   |
//! | equal to the row before?    | 6.9  | 3.3 (0.9)  | 2.6 (1.0)  | 1.0   |
//! | count for two passes        | 8    | 8 (1.7)    | 8          | 8     |
//! | count for three passes      | 12   | 12 (2.6)   | 12         | 12    |
//! | move of a pass              | 10   | 10 (2.1)   | 10         | 9     |
//! | rank, per pair of entries   | 7.0  | 1.5 (0.38) | 0.75 (0.19)| 0.75  |
//! | code of a text              | 20.9 | 10.9 (3.1) | 4.1 (1.6)  | 2     |
//! | place of a text             | 13   | 13 (2.3)   | 13         | 11    |
//! | encode a text of 17 to 64 B | 57   | 55 (9.4)   | 55         | 36    |
//! | entry of a text             | 29   | 23 (4.4)   | 23         | 18    |
//! | first word of a text        | 27   | 9.0 (2.9)  | 3.4 (1.2)  | 2     |
//! | merge of two, one row       | 15   | 15 (5.0)   | 15 (5.0)   | 14    |
//! | first word past the bar?    | 9.6  | 1.4 (0.26) | 0.6 (0.1)  | 0.5   |
//! | row of a selection          | 3.5  | 3.5 (1.5)  | 3.5        | 3.5   |
//! | rank of a waiting symbol    | 17   | 16 (2.6)   | 15         | 9     |
//!
//! The C++ sort counts one byte per walk, 4 instructions, as many as a pass here, and
//! swaps an entry per byte in 12, which wait for each other: 13 cycles. What stays above
//! the least: a word lies next to a reference, so that comparing neighbours takes the
//! words together first; AVX2 and AVX-512 tiers enable BMI2 (`shrx`/`shlx` in radix
//! passes and symbol ranking), while [`codes`] uses portable SWAR bit-packing rather
//! than x86-only `pext`. A text is looked up by
//! its row for its place and again for its bytes, and its length has to pick among sizes
//! of blocks and be NULL or not before four blocks of 16 bytes cover it. The rank of a
//! symbol replaces it in its entry, one entry at a time, with a check for NULL: the same in
//! blocks of 64 that vectors compute, but for the look-ups, takes 0.84 ns per entry on an
//! Apple M4 Pro against 0.51, as the words leave the entries and go back.

mod codes;
mod decode;
pub(crate) mod driver;
pub(crate) mod encode;
pub(crate) mod entry;
mod in_place;
pub(crate) mod keys;
pub(crate) mod merge;
mod order;
mod peers;
mod ranges;
pub(crate) mod ranks;
mod row_keys;
pub(crate) mod run;
mod spread;
mod streams;

#[cfg(feature = "jni-exports")]
mod ffi;
#[cfg(test)]
pub(crate) mod tests;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::vector::OwnedVector;
use crate::kernel::lists::pop;
use crate::kernel::per_driver::PerDriver;
use crate::kernel::rounds::{lock, lock_mut};
use crate::kernel::simd::Tier;
use crate::kernel::sort::decode::{decode, Run};
use crate::kernel::sort::driver::{
    Assemble, Bar, Driver, Growth, Limit, Pushed, Refs, CHUNK_ENTRIES,
};
use crate::kernel::sort::encode::{rank_symbols, symbol_of, Input};
use crate::kernel::sort::entry::{Fixed, Variable};
use crate::kernel::sort::in_place::InPlace;
use crate::kernel::sort::keys::{is_dense, SortKeys};
use crate::kernel::sort::merge::Row;
use crate::kernel::sort::order::{Order, Segment, Segments};
use crate::kernel::sort::peers::{Peer, Peers};
use crate::kernel::sort::ranks::ranks;
use crate::kernel::sort::run::{sort_run, Scratch};
use crate::kernel::sort::spread::{Desk, Spread};
use crate::kernel::BATCH_ROWS;
use std::cell::UnsafeCell;
use std::iter::once;
use std::mem::replace;
use std::ops::Range;
use std::ptr::{null, null_mut};
use std::sync::Mutex;

/// How many times fewer rows the limits below have in tests.
const SMALLER: usize = if cfg!(test) { 64 } else { 1 };
/// The rows up to which a sort takes them as one range.
const MAX_SMALL_ROWS: usize = (1 << 15) / SMALLER;
/// The most rows of a piece: the table of the ranges, and the places to which the rows of
/// each go, stay in the caches near the core besides it.
const PIECE_ROWS: usize = (1 << 16) / SMALLER;
/// The fewest rows of a piece that are worth a call, where there is memory for more.
const MIN_PIECE_ROWS: usize = (1 << 12) / SMALLER;
/// The rows of a range that a sort aims at: these and the memory they sort with stay in the
/// cache near the core. They are no more than half a piece: a range gets some more rows than it
/// should, and finds place in the room of a piece.
const RANGE_ROWS: usize = (1 << 15) / SMALLER;
/// The most ranges that a sort aims at, as the rows of a piece go to all of them.
const MAX_RANGES: usize = 1 << 10;
/// The pieces per thread at least: a thread that ends early takes another one.
const PIECES_PER_WORKER: usize = 4;

/// Where a sort leaves the references of the rows.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Output {
    /// In an array of ints, or of longs, which [`Sort::finish`] returns.
    Ints,
    Longs,
    /// Where there is memory for them, from where [`Sort::read`] copies them.
    Anywhere,
    /// As [`Output::Anywhere`], with the keys of the rows, of a fixed size, for
    /// [`Sort::read_key`].
    WithKeys,
}

/// The rows of one execution of an ORDER BY, and their order.
pub struct Sort {
    allocator: QdbAllocator,
    phases: Box<dyn Phases, QdbAllocator>,
}

impl Sort {
    /// A sort of the rows of `drivers` drivers by `keys`. `expected_rows` is how many
    /// rows a driver takes at most, or 0 when nothing tells.
    pub fn new(
        allocator: QdbAllocator,
        keys: &SortKeys,
        drivers: usize,
        limit: Limit,
        expected_rows: u64,
    ) -> KernelResult<Self> {
        fn phases<E: Assemble + Peer>(
            allocator: QdbAllocator,
            drivers: usize,
            limit: Limit,
            growth: Growth,
        ) -> KernelResult<Box<dyn Phases, QdbAllocator>> {
            let sorter = Sorter::<E>::new(allocator.clone(), drivers, limit, growth)?;
            Ok(Box::try_new_in(sorter, allocator)?)
        }
        let new = match keys.words() {
            Some(1) => phases::<Fixed<1>>,
            Some(2) => phases::<Fixed<2>>,
            Some(3) => phases::<Fixed<3>>,
            Some(_) => phases::<Fixed<4>>,
            None => phases::<Variable>,
        };
        let growth = Growth { expected_rows, rooms: 0 };
        Ok(Self {
            phases: new(allocator.clone(), drivers, limit, growth)?,
            allocator,
        })
    }

    pub fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }

    /// Has each driver of a sort without a LIMIT make room for at most one of `rooms` parts of the
    /// free memory at a time for its entries, and as much for long texts: what it does not fill,
    /// no other driver can use.
    pub fn limit_chunks(&mut self, rooms: usize) {
        self.phases.limit_chunks(rooms);
    }

    /// Forgets the rows for those of another sort by the same keys.
    pub fn clear(&mut self) {
        self.phases.clear();
    }

    /// Drops every driver slot not selected by `keep`, keeping active drivers and sort state intact.
    pub fn retain_drivers(&mut self, keep: &dyn Fn(usize) -> bool) {
        self.phases.retain_drivers(keep);
    }

    /// As [`Sort::clear`], for a sort with another limit and other `expected_rows`, see
    /// [`Sort::new`].
    pub fn renew(&mut self, limit: Limit, expected_rows: u64) {
        self.phases.renew(limit, expected_rows);
    }

    /// The current atomic Top-K bar word, or `None` when no driver has compacted `limit` rows yet.
    pub fn bar_word(&self) -> Option<u64> {
        self.phases.bar_word()
    }

    /// The rows the drivers hold.
    pub fn row_count(&mut self) -> usize {
        self.phases.row_count()
    }

    /// Has the sort tell, for each number of keys in `columns`, which rows of the order
    /// have as many first keys in common with the row before them, see [`Sort::peers`].
    /// It holds for every order that [`Sort::begin`] begins after it.
    pub fn mark_peers(&mut self, keys: &SortKeys, columns: &[usize]) -> KernelResult<()> {
        self.phases.peers().ask(keys, columns)
    }

    /// The bits of the rows of the order, from the lowest bit of the first word on, that
    /// tell the peers for the number of keys at `index`: they last as long as the order.
    /// The first row has no peer before it.
    pub fn peers(&mut self, index: usize) -> &[u64] {
        self.phases.peers().bits(index)
    }

    /// Has driver `driver` take the rows of `input`. What it returns lasts until the
    /// next push of the driver.
    ///
    /// # Safety
    /// No other call uses the driver, and the sort is in its first phase. The rest as
    /// for [`Encoder::load`](encode::Encoder::load).
    pub unsafe fn push(
        &self,
        keys: &SortKeys,
        driver: usize,
        input: &Input,
        refs: Refs,
    ) -> KernelResult<*const Pushed> {
        // SAFETY: forwarded to the caller, here and below.
        unsafe { self.phases.push(keys, driver, input, refs) }
    }

    /// Has driver `driver`, of a sort with a LIMIT, drop the rows past it. With `slots`, the
    /// references of its rows are places in a list from a base on: it numbers those that
    /// stay anew, see [`Driver::renumber`].
    ///
    /// # Safety
    /// No other call uses the driver, and the sort is in its first phase.
    pub unsafe fn compact(
        &self,
        keys: &SortKeys,
        driver: usize,
        slots: Option<(u64, &mut [i32])>,
    ) -> KernelResult<()> {
        unsafe { self.phases.compact(keys, driver, slots) }
    }

    /// Whether a sort that keeps the first rows of a presorted input, see
    /// [`Limit::is_presorted`], needs no row after the last one that driver `driver` saw, whose
    /// key may have failed: as many rows as it keeps have a lower first key.
    ///
    /// # Safety
    /// No other call uses the sort, and every driver dropped its rows past the LIMIT, see
    /// [`Sort::compact`].
    pub unsafe fn is_past(&self, driver: usize) -> KernelResult<bool> {
        unsafe { self.phases.is_past(driver) }
    }

    /// The ranks for the key at `index`, which waits for them, see
    /// [`SortKeys::set_ranks`]: those that a sort of these rows needs. Calls for several
    /// keys may overlap.
    ///
    /// # Safety
    /// The first phase took all rows. `symbols` holds what its descriptor says.
    pub unsafe fn rank(
        &self,
        keys: &SortKeys,
        index: usize,
        symbols: &Symbols,
    ) -> KernelResult<AcVec<u32>> {
        unsafe { self.phases.rank(keys, index, symbols) }
    }

    /// Ends the first phase: the sort is to leave the references of the rows `rows` of the order
    /// in `output`. No key waits for its ranks any more. Returns how many calls of
    /// [`Sort::run`] the first round has for `workers` threads, 0 when the rows are in order.
    pub fn begin(
        &mut self,
        keys: &SortKeys,
        rows: Range<usize>,
        workers: usize,
        output: Output,
    ) -> KernelResult<usize> {
        self.phases.begin(keys, rows, workers, output)
    }

    /// Ends a round, whose calls returned, and returns how many calls the next one has, 0 when
    /// the rows are in order.
    pub fn next_round(&mut self) -> KernelResult<usize> {
        self.phases.next_round()
    }

    /// Does the work of call `call` of the round.
    ///
    /// # Safety
    /// No other call of the round has the number, and no more calls overlap than the sort has
    /// drivers.
    pub unsafe fn run(&self, keys: &SortKeys, call: usize) -> KernelResult<()> {
        unsafe { self.phases.run(keys, call) }
    }

    /// Ends the sort after its last round, and frees what only the rounds need. Returns the
    /// array of the references of the rows in their order, which lasts as long as the sort, up
    /// to its next [`Sort::clear`], or null for no rows and for [`Output::Anywhere`].
    pub fn finish(&mut self) -> KernelResult<*const u8> {
        self.phases.finish()
    }

    /// Copies the references of the sorted rows from row `from` on, as many as `to` has place
    /// for, after the last round of a sort to [`Output::Anywhere`] or [`Output::WithKeys`].
    pub fn read(&self, from: usize, to: &mut [u64]) -> KernelResult<()> {
        self.phases.read(from, to)
    }

    /// Makes `values` those of the key at `index` in the sorted rows `rows`, after the last round
    /// of a sort to [`Output::WithKeys`]. The key [has its value](Key::has_value).
    pub fn read_key(
        &self,
        keys: &SortKeys,
        index: usize,
        rows: Range<usize>,
        tier: Tier,
        values: &mut OwnedVector,
    ) -> KernelResult<()> {
        let key = keys.keys().get(index).filter(|key| key.has_value());
        let (Some(key), Some(_)) = (key, keys.words()) else {
            return Err(KernelError::invalid(format!("no values of key {index}")));
        };
        let runs = |each: &mut dyn FnMut(Run)| self.phases.runs(rows.clone(), each);
        // SAFETY: the runs are of entries that hold every key whole.
        unsafe { decode(key, tier, rows.len(), values, runs) }
    }

    /// Does what follows the first phase at once, for a sort of a few rows.
    pub fn order(
        &mut self,
        keys: &SortKeys,
        rows: Range<usize>,
        output: Output,
    ) -> KernelResult<*const u8> {
        let mut calls = self.begin(keys, rows, 1, output)?;
        while calls > 0 {
            for call in 0..calls {
                // SAFETY: the calls follow each other.
                unsafe { self.run(keys, call) }?;
            }
            calls = self.next_round()?;
        }
        self.finish()
    }
}

/// What `take` returns for `most`, or, for as long as there is no memory for it, for half as
/// much, down to `least`.
fn take_most<T>(
    most: usize,
    least: usize,
    mut take: impl FnMut(usize) -> KernelResult<T>,
) -> KernelResult<T> {
    let mut size = most.max(least);
    loop {
        match take(size) {
            Err(error) if error.is_out_of_memory() && size > least => size = (size / 2).max(least),
            taken => return taken,
        }
    }
}

/// Fails where there is no memory for `bytes` bytes, and takes none.
fn probe(bytes: usize, allocator: &QdbAllocator) -> KernelResult<()> {
    AcVec::<u8>::with_capacity_in(bytes, allocator.clone())?;
    Ok(())
}

/// Empties `list`, and makes room for `count` values, and for no more where it had none for
/// them: a list that grows starts with room for four.
fn make_room<T>(list: &mut AcVec<T>, count: usize) -> KernelResult<()> {
    list.clear();
    if list.capacity() < count {
        *list = AcVec::with_capacity_in(count, list.allocator().clone())?;
    }
    Ok(())
}

/// What [`Sort`] does, for the entries of its keys. The safety conditions are those of
/// its methods.
trait Phases {
    fn limit_chunks(&mut self, rooms: usize);
    fn clear(&mut self);
    fn retain_drivers(&mut self, keep: &dyn Fn(usize) -> bool);
    fn renew(&mut self, limit: Limit, expected_rows: u64);
    fn peers(&mut self) -> &mut Peers;
    fn row_count(&mut self) -> usize;
    fn bar_word(&self) -> Option<u64>;
    unsafe fn push(
        &self,
        keys: &SortKeys,
        driver: usize,
        input: &Input,
        refs: Refs,
    ) -> KernelResult<*const Pushed>;
    unsafe fn compact(
        &self,
        keys: &SortKeys,
        driver: usize,
        slots: Option<(u64, &mut [i32])>,
    ) -> KernelResult<()>;
    unsafe fn is_past(&self, driver: usize) -> KernelResult<bool>;
    unsafe fn rank(
        &self,
        keys: &SortKeys,
        index: usize,
        symbols: &Symbols,
    ) -> KernelResult<AcVec<u32>>;
    fn begin(
        &mut self,
        keys: &SortKeys,
        rows: Range<usize>,
        workers: usize,
        output: Output,
    ) -> KernelResult<usize>;
    fn next_round(&mut self) -> KernelResult<usize>;
    unsafe fn run(&self, keys: &SortKeys, call: usize) -> KernelResult<()>;
    fn finish(&mut self) -> KernelResult<*const u8>;
    fn read(&self, from: usize, to: &mut [u64]) -> KernelResult<()>;
    fn runs(&self, rows: Range<usize>, each: &mut dyn FnMut(Run)) -> KernelResult<()>;
}

/// What the calls of a sort do.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Step {
    Push,
    /// Each spreads a piece to the ranges.
    Spread,
    /// Each puts the ranks of symbols in the place of these in a piece.
    Rank,
    /// The only one goes on with a sort without memory.
    InPlace,
    /// Each sorts a part of the order.
    Sort,
    Done,
}

struct Sorter<E> {
    tier: Tier,
    /// Each driver is used by one call at a time.
    drivers: PerDriver<Driver<E>>,
    limit: Limit,
    bar: Bar,
    growth: Growth,
    step: Step,
    /// The pieces or the parts that the calls of the round have, one each.
    round: Range<usize>,
    /// The memory of the calls, as many as a round has at most: no two of them have the same
    /// desk.
    desks: AcVec<UnsafeCell<Desk<E>>>,
    /// The desks that no call has.
    idle: Mutex<AcVec<usize>>,
    spread: Spread<E>,
    /// The sort without memory, up to its end.
    in_place: Mutex<Option<InPlace<E>>>,
    parts: AcVec<Part<E>>,
    /// The list of the only part of the last sort, for the next one.
    segments: Option<Segments>,
    /// The scratch of the last sort of a few rows, for the next one.
    scratch: Option<Scratch<E>>,
    /// The rows of the order that the sort leaves in the output.
    rows: Range<usize>,
    output: Output,
    /// The array of the references, and its address for the calls that write them. There is none
    /// where they go to the place of the entries.
    order: Option<Order>,
    array: *mut u8,
    peers: Peers,
}

/// The rows of the order that one call sorts: those of a range that the output has, or some of
/// them when all have the same key.
struct Part<E> {
    range: usize,
    /// How many rows of the range go before them.
    skip: usize,
    /// Their places in the output.
    rows: Range<usize>,
    /// What the call that sorts the part, the only one that uses it, leaves.
    sorted: UnsafeCell<Sorted<E>>,
}

struct Sorted<E> {
    /// Where the references are that are in no array.
    segments: Segments,
    /// The first and the last entry, for a sort that tells the peers.
    ends: (E, E),
}

impl<E: Assemble + Peer> Sorter<E> {
    fn new(
        allocator: QdbAllocator,
        drivers: usize,
        limit: Limit,
        growth: Growth,
    ) -> KernelResult<Self> {
        let tier = Tier::detect();
        Ok(Self {
            tier,
            drivers: PerDriver::new(drivers, &allocator)?,
            bar: Bar::new(&limit),
            limit,
            growth,
            step: Step::Push,
            round: 0..0,
            desks: AcVec::new_in(allocator.clone()),
            idle: Mutex::new(AcVec::new_in(allocator.clone())),
            spread: Spread::new(&allocator, tier),
            in_place: Mutex::new(None),
            parts: AcVec::new_in(allocator.clone()),
            segments: None,
            scratch: None,
            rows: 0..0,
            output: Output::Anywhere,
            order: None,
            array: null_mut(),
            peers: Peers::new(allocator),
        })
    }

    /// Sorts the rows of the only chunk that has any. For a few rows the rounds would cost more
    /// than the sort. The references of a batch of them stay among the entries, whose memory
    /// the next sort uses.
    fn sort_chunk(&mut self, keys: &SortKeys) -> KernelResult<()> {
        let allocator = self.parts.allocator().clone();
        let mut chunks = self
            .drivers
            .iter_mut()
            .flat_map(|(_, driver)| driver.chunks.iter_mut());
        let Some(chunk) = chunks.find(|chunk| !chunk.entries.is_empty()) else {
            return Ok(());
        };
        let entries = &mut chunk.entries;
        if chunk.holds_symbols {
            rank_symbols(self.tier, keys, entries);
        }
        let is_small = entries.len() <= BATCH_ROWS;
        let spare = self.scratch.take();
        let mut scratch = spare.unwrap_or_else(|| Scratch::new(allocator.clone(), self.tier));
        sort_run(entries, &mut scratch, chunk.is_row_order, chunk.key_order);
        self.scratch = is_small.then_some(scratch);
        let rows = entries.get(self.rows.clone()).unwrap_or(&[]);
        if self.peers.is_asked() {
            self.peers.mark(self.tier, 0, once(rows));
        }
        if self.output == Output::WithKeys || self.output == Output::Anywhere && is_small {
            let spare = self.segments.take();
            let mut segments = spare.unwrap_or_else(|| Segments::new(allocator));
            segments.list(once(rows))?;
            let rows = 0..rows.len();
            let ends = (E::default(), E::default());
            let sorted = UnsafeCell::new(Sorted { segments, ends });
            self.parts.push(Part { range: 0, skip: 0, rows, sorted })?;
        } else {
            let entries = replace(entries, AcVec::new_in(allocator));
            let is_wide = self.output != Output::Ints;
            self.order = Some(Order::of(entries, self.rows.clone(), is_wide)?);
        }
        Ok(())
    }

    /// Begins the round that spreads the `held` rows to their ranges, with as many calls at a time
    /// as there is memory for. Fails where that is none.
    fn begin_spread(
        &mut self,
        keys: &SortKeys,
        held: usize,
        workers: usize,
    ) -> KernelResult<usize> {
        let share = held.div_ceil(PIECES_PER_WORKER * workers.max(1));
        let most = share.clamp(MIN_PIECE_ROWS, PIECE_ROWS);
        // what is kept for each piece and range takes more memory the smaller they are, and
        // from here on more than the rooms save
        let least = (held as f64).cbrt().powi(2) as usize;
        let array = match self.output {
            Output::Ints => self.rows.len() * size_of::<u32>(),
            Output::Longs => self.rows.len() * size_of::<u64>(),
            Output::Anywhere | Output::WithKeys => 0,
        };
        let allocator = self.parts.allocator();
        let (spread, drivers) = (&mut self.spread, &mut self.drivers);
        let calls = take_most(most, least.min(most), |piece_rows| {
            // an earlier try leaves its memory to this one
            *spread = Spread::new(allocator, self.tier);
            spread.take_chunks(drivers, piece_rows)?;
            let ranges = held.div_ceil((piece_rows / 2).clamp(1, RANGE_ROWS));
            spread.cut(keys, ranges.min(MAX_RANGES))?;
            // what the calls and the next step still take
            let part = size_of::<Part<E>>() + spread.pieces() * size_of::<Segment>();
            let shared = array + spread.ranges() * part;
            let own = Desk::bytes(spread);
            take_most(drivers.drivers(), 1, |calls| {
                probe(shared + calls * own, allocator)?;
                Ok(calls)
            })
        })?;
        self.begin_desks(calls)?;
        (self.step, self.round) = (Step::Spread, 0..0);
        self.next_round()
    }

    fn begin_desks(&mut self, count: usize) -> KernelResult<()> {
        let idle = lock_mut(&mut self.idle)?;
        make_room(&mut self.desks, count)?;
        make_room(idle, count)?;
        for desk in 0..count {
            let own = Desk::new(self.parts.allocator().clone(), self.tier);
            self.desks.push(UnsafeCell::new(own))?;
            idle.push(desk)?;
        }
        Ok(())
    }

    /// Begins the sort of the rows of all pieces where they are.
    fn begin_in_place(&mut self) -> KernelResult<usize> {
        self.in_place = Mutex::new(Some(self.spread.in_place()?));
        self.step = Step::InPlace;
        self.next_round()
    }

    /// Cuts the rows of the output into parts, once each row is with its range, and begins the
    /// round that sorts them.
    fn begin_parts(&mut self) -> KernelResult<usize> {
        let allocator = self.parts.allocator().clone();
        // a call that takes memory it can do without leaves the others their lists
        for desk in self.desks.iter_mut() {
            desk.get_mut().begin_parts(&self.spread)?;
        }
        make_room(&mut self.parts, self.spread.ranges())?;
        self.begin_array()?;
        let Self { spread, parts, rows, .. } = self;
        let has_array = self.order.is_some();
        let (mut before, mut room_rows) = (0, 0);
        for range in 0..spread.ranges() {
            let (range_rows, pieces) = spread.extent(range);
            let end = before + range_rows;
            let (from, to) = (before.max(rows.start), end.min(rows.end));
            // a range that needs no sort is any number of rows to copy
            let is_divisible = has_array && spread.needs_no_sort(range);
            let part_rows = if is_divisible { PIECE_ROWS } else { usize::MAX };
            for from in (from..to).step_by(part_rows) {
                let to = to.min(from.saturating_add(part_rows));
                let mut segments = Segments::new(allocator.clone());
                if !has_array {
                    segments.begin(pieces)?;
                }
                parts.push(Part {
                    range,
                    skip: from - before,
                    rows: from - rows.start..to - rows.start,
                    sorted: UnsafeCell::new(Sorted {
                        segments,
                        ends: (E::default(), E::default()),
                    }),
                })?;
                if !is_divisible {
                    room_rows = room_rows.max(range_rows);
                }
            }
            before = end;
        }
        for desk in self.desks.iter_mut() {
            desk.get_mut().scratch.longest = room_rows;
        }
        (self.step, self.round) = (Step::Sort, 0..0);
        self.next_round()
    }

    /// Makes the array of the references. The caller may do without, and then the memory that the
    /// calls sort with is worth more.
    fn begin_array(&mut self) -> KernelResult<()> {
        if self.output == Output::WithKeys {
            return Ok(());
        }
        let allocator = self.parts.allocator();
        let mut order = Order::new(
            self.rows.len(),
            self.output != Output::Ints,
            allocator.clone(),
        );
        if self.output == Output::Anywhere {
            let scratch = self.desks.len() * Desk::<E>::scratch_bytes(self.spread.piece_rows());
            order = order.and_then(|order| probe(scratch, allocator).map(|()| order));
        }
        match order {
            Ok(order) => self.array = self.order.insert(order).address(),
            Err(error) if self.output == Output::Anywhere && error.is_out_of_memory() => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// Takes the desk with the most room of those that no call has.
    fn take_desk(&self) -> KernelResult<usize> {
        let mut idle = lock(&self.idle)?;
        // SAFETY: no call has these desks.
        let rows = |desk: usize| unsafe { (*self.desks[desk].get()).rows() };
        let best = (0..idle.len()).max_by_key(|&at| rows(idle[at]));
        let best = best.ok_or_else(|| KernelError::invalid("more calls of a sort than drivers"))?;
        let last = idle.len() - 1;
        idle.swap(best, last);
        let desk = idle[last];
        idle.truncate(last);
        Ok(desk)
    }

    /// Sorts the rows of `part`, and leaves their references where the output has them.
    ///
    /// # Safety
    /// No other call sorts the part.
    unsafe fn sort_part(&self, part: &Part<E>, desk: &mut Desk<E>) -> KernelResult<()> {
        self.spread.cuts(part.range, desk)?;
        // SAFETY: the rows of the range are those of this call, but for one that needs no
        // sort, whose calls change none.
        unsafe { self.spread.sort(part.range, desk) }?;
        let range = &mut desk.range;
        // SAFETY: forwarded to the caller.
        let Sorted { segments, ends } = unsafe { &mut *part.sorted.get() };
        let (skip, rows) = (part.skip, part.rows.len());
        if self.peers.is_asked() {
            let sorted = range.slices(skip, rows)?;
            *ends = self.peers.mark(self.tier, part.rows.start, sorted);
        }
        // SAFETY: the array has the rows of the output, of which the part has its own. Without
        // an array a range is one part, and rows that moved leave the entries of the cuts unused.
        unsafe {
            match (self.output, range.moved) {
                (Output::Ints, _) => self.write::<u32>(part, range.slices(skip, rows)?),
                _ if !self.array.is_null() => self.write::<u64>(part, range.slices(skip, rows)?),
                (output, Some(moved)) => {
                    let sorted = moved.entries().get(skip..skip + rows).unwrap_or(&[]);
                    match output {
                        Output::WithKeys => segments.write::<E, E>(&range.cuts, sorted),
                        _ => segments.write::<E, u64>(&range.cuts, sorted),
                    }
                }
                _ => match segments.list(range.slices(skip, rows)?) {
                    Err(error) if error.is_out_of_memory() => {
                        // drivers whose rows alternate have more slices than there is room for
                        range.sort_in_place();
                        segments.list(range.slices(skip, rows)?)
                    }
                    listed => listed,
                },
            }
        }
    }

    /// Writes the references of `sorted`, the rows of `part`, to the array.
    ///
    /// # Safety
    /// The array is one of type `R`, and no other call sorts the part.
    unsafe fn write<'a, R: Row<E>>(
        &self,
        part: &Part<E>,
        sorted: impl Iterator<Item = &'a [E]>,
    ) -> KernelResult<()> {
        // SAFETY: the array has place for all rows, and no other part writes these.
        let mut to = unsafe { self.array.cast::<R>().add(part.rows.start) };
        for entries in sorted {
            for (at, entry) in entries.iter().enumerate() {
                // SAFETY: as above.
                unsafe { to.add(at).write(R::of(entry)) };
            }
            to = to.wrapping_add(entries.len());
        }
        Ok(())
    }

    /// Checks that the rows `rows` of the order are there to read.
    fn check_read(&self, rows: &Range<usize>) -> KernelResult<()> {
        let is_read = matches!(self.output, Output::Anywhere | Output::WithKeys);
        if self.step == Step::Done
            && is_read
            && rows.start <= rows.end
            && rows.end <= self.rows.len()
        {
            return Ok(());
        }
        let held = self.rows.len();
        Err(KernelError::invalid(format!(
            "rows {rows:?} of an order of {held}"
        )))
    }

    /// Hands out where the references of the rows `rows` of the order are among the entries: the
    /// first of a piece, their number, and the bytes from one to the next.
    fn visit(&self, mut rows: Range<usize>, mut each: impl FnMut(*const u8, usize, usize)) {
        let first = self
            .parts
            .partition_point(|part| part.rows.end <= rows.start);
        for part in &self.parts[first..] {
            if rows.is_empty() {
                break;
            }
            // SAFETY: no call changes the parts any more.
            let segments = unsafe { &(*part.sorted.get()).segments };
            let begin = part.rows.start;
            rows.start += segments.visit(rows.start - begin..rows.end - begin, |first, rows| {
                each(first, rows, segments.distance());
            });
        }
    }
}

impl<E: Assemble + Peer> Phases for Sorter<E> {
    fn peers(&mut self) -> &mut Peers {
        &mut self.peers
    }

    fn limit_chunks(&mut self, rooms: usize) {
        self.growth.rooms = rooms;
    }

    fn clear(&mut self) {
        self.step = Step::Push;
        self.spread = Spread::new(self.parts.allocator(), self.tier);
        self.in_place = Mutex::new(None);
        if self.parts.len() == 1 {
            self.segments = pop(&mut self.parts).map(|part| part.sorted.into_inner().segments);
        }
        self.parts.clear();
        self.desks.clear();
        if let Ok(idle) = self.idle.get_mut() {
            idle.clear();
        } else {
            self.idle = Mutex::new(AcVec::new_in(self.parts.allocator().clone()));
        }
        self.order = None;
        self.array = null_mut();
        self.peers.clear();
        self.bar.clear(&self.limit);
        self.drivers
            .iter_mut()
            .for_each(|(_, driver)| driver.clear());
    }

    fn retain_drivers(&mut self, keep: &dyn Fn(usize) -> bool) {
        self.drivers.retain_by_index(keep);
    }

    fn renew(&mut self, limit: Limit, expected_rows: u64) {
        (self.limit, self.growth.expected_rows) = (limit, expected_rows);
        self.clear();
    }

    fn row_count(&mut self) -> usize {
        let drivers = self.drivers.iter_mut();
        drivers.map(|(_, driver)| driver.row_count()).sum()
    }

    fn bar_word(&self) -> Option<u64> {
        self.bar.word(&self.limit)
    }

    unsafe fn push(
        &self,
        keys: &SortKeys,
        driver: usize,
        input: &Input,
        refs: Refs,
    ) -> KernelResult<*const Pushed> {
        let make = || Ok(Driver::new(self.parts.allocator().clone(), self.tier));
        // SAFETY: forwarded to the caller.
        unsafe {
            let driver = self.drivers.get_or_make(driver, make)?;
            let pushed = driver.push(keys, &self.limit, &self.bar, input, refs, self.growth)?;
            Ok(pushed)
        }
    }

    unsafe fn compact(
        &self,
        keys: &SortKeys,
        driver: usize,
        slots: Option<(u64, &mut [i32])>,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let Some(driver) = unsafe { self.drivers.get(driver) }? else {
            return Ok(());
        };
        driver.compact(keys, &self.limit, &self.bar)?;
        match slots {
            Some((base, slots)) => driver.renumber(base, slots),
            None => Ok(()),
        }
    }

    unsafe fn is_past(&self, driver: usize) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller. Copy `last_word` out so the exclusive borrow from
        // `drivers.get` ends before `drivers.iter` creates shared borrows across all drivers.
        let last_word = unsafe { self.drivers.get(driver) }?.and_then(|driver| driver.last_word());
        let Some(word) = last_word else {
            return Ok(false);
        };
        // SAFETY: as above.
        let count = unsafe { self.drivers.iter() }
            .flat_map(|driver| driver.chunks.iter())
            .flat_map(|chunk| chunk.entries.iter())
            .filter(|entry| entry.word(0) < word)
            .count() as u64;
        Ok(count >= self.limit.rows)
    }

    unsafe fn rank(
        &self,
        keys: &SortKeys,
        index: usize,
        symbols: &Symbols,
    ) -> KernelResult<AcVec<u32>> {
        // SAFETY: no call changes the drivers any more (caller).
        let drivers = unsafe { self.drivers.iter() };
        let rows = drivers.clone().map(Driver::row_count).sum::<usize>();
        let allocator = keys.allocator();
        let key = keys
            .keys()
            .get(index)
            .filter(|_| !is_dense(symbols.count() as usize, rows as u64));
        // SAFETY: forwarded to the caller.
        unsafe {
            match key {
                Some(key) => {
                    let chunks = drivers.flat_map(|driver| driver.chunks.iter());
                    let entries = chunks.flat_map(|chunk| chunk.entries.iter());
                    ranks(
                        symbols,
                        entries.map(|entry| symbol_of(key, entry) as i32),
                        allocator,
                    )
                }
                None => ranks(symbols, 0..symbols.count() as i32, allocator),
            }
        }
    }

    fn begin(
        &mut self,
        keys: &SortKeys,
        rows: Range<usize>,
        workers: usize,
        output: Output,
    ) -> KernelResult<usize> {
        if self.step != Step::Push {
            return Err(KernelError::invalid("a second order of a sort"));
        }
        let held = self.row_count();
        if rows.start > rows.end || rows.end > held {
            return Err(KernelError::invalid(format!(
                "rows {rows:?} of a sort of {held}"
            )));
        }
        let (mut chunks, mut holds_symbols) = (0, false);
        for (_, driver) in self.drivers.iter_mut() {
            driver.free_spare_tails();
            for chunk in driver.chunks.iter() {
                if chunk.holds_symbols && keys.is_pending() {
                    return Err(KernelError::invalid("a sort by symbols without ranks"));
                }
                chunks += !chunk.entries.is_empty() as usize;
                holds_symbols |= chunk.holds_symbols;
            }
        }
        let allocator = self.parts.allocator().clone();
        self.peers.begin(rows.len())?;
        (self.rows, self.output) = (rows, output);
        if self.rows.is_empty() {
            self.step = Step::Done;
            return Ok(0);
        }
        let is_small = held <= MAX_SMALL_ROWS;
        if chunks == 1 && (is_small || workers <= 1 && held <= CHUNK_ENTRIES) {
            self.sort_chunk(keys)?;
            self.step = Step::Done;
            return Ok(0);
        }
        if !is_small {
            match self.begin_spread(keys, held, workers) {
                Err(error) if error.is_out_of_memory() => {}
                begun => return begun,
            }
        }
        self.spread = Spread::new(&allocator, self.tier);
        self.spread.take_chunks(&mut self.drivers, usize::MAX)?;
        self.begin_desks(1)?;
        if !is_small {
            (self.step, self.round) = (Step::Rank, 0..0);
            return if holds_symbols {
                self.next_round()
            } else {
                self.begin_in_place()
            };
        }
        for piece in 0..self.spread.pieces() {
            // SAFETY: there are no calls yet.
            unsafe { self.spread.rank(keys, piece) }?;
        }
        self.begin_parts()
    }

    fn next_round(&mut self) -> KernelResult<usize> {
        let count = match self.step {
            Step::Push => return Err(KernelError::invalid("a round before the first one")),
            Step::Spread | Step::Rank => self.spread.pieces(),
            Step::InPlace => {
                let sort = lock_mut(&mut self.in_place)?;
                if sort.as_ref().is_some_and(|sort| !sort.is_done()) {
                    self.round = 0..1;
                    return Ok(1);
                }
                *sort = None;
                return self.begin_parts();
            }
            Step::Sort => self.parts.len(),
            Step::Done => return Ok(0),
        };
        // no more calls overlap than there are drivers, and those that rank need no desk
        let has_desks = self.desks.len() == self.drivers.drivers() || self.step == Step::Rank;
        let most = if has_desks { count } else { self.desks.len() };
        let first = self.round.end;
        self.round = first..count.min(first + most);
        match (self.round.len(), self.step) {
            (0, Step::Spread) => self.begin_parts(),
            (0, Step::Rank) => self.begin_in_place(),
            (0, _) => {
                self.step = Step::Done;
                Ok(0)
            }
            (calls, _) => Ok(calls),
        }
    }

    unsafe fn run(&self, keys: &SortKeys, call: usize) -> KernelResult<()> {
        let calls = self.round.len();
        if call >= calls {
            return Err(KernelError::invalid(format!("call {call} of {calls}")));
        }
        let work = self.round.start + call;
        // SAFETY: forwarded to the caller, here and below.
        match self.step {
            Step::Rank => return unsafe { self.spread.rank(keys, work) },
            Step::InPlace => {
                let mut sort = lock(&self.in_place)?;
                return sort.as_mut().map_or(Ok(()), |sort| unsafe { sort.go_on() });
            }
            _ => {}
        }
        let at = self.take_desk()?;
        // SAFETY: no other call has the desk.
        let done = unsafe {
            let desk = &mut *self.desks[at].get();
            match self.step {
                Step::Spread => self.spread.spread(keys, work, desk),
                Step::Sort => self.sort_part(&self.parts[work], desk),
                _ => Err(KernelError::invalid("a call of no round")),
            }
        };
        lock(&self.idle)?.push(at)?;
        done
    }

    fn finish(&mut self) -> KernelResult<*const u8> {
        if self.step != Step::Done {
            return Err(KernelError::invalid(
                "the end of a sort before its last round",
            ));
        }
        if self.peers.is_asked() {
            for pair in self.parts.windows(2) {
                // SAFETY: no call is left.
                let (last, first) = unsafe {
                    (
                        (*pair[0].sorted.get()).ends.1,
                        (*pair[1].sorted.get()).ends.0,
                    )
                };
                let from = pair[1].rows.start - 1;
                let _ = self
                    .peers
                    .mark(self.tier, from, [&[last, first][..]].into_iter());
            }
        }
        let held = self.row_count();
        self.spread = Spread::new(self.parts.allocator(), self.tier);
        let Some(order) = &mut self.order else {
            // the references are among the entries, and nothing reads the keys any more: few of
            // them stay, whose memory the next sort uses
            if held > BATCH_ROWS {
                self.drivers
                    .iter_mut()
                    .for_each(|(_, driver)| driver.free_tails());
            }
            self.desks
                .iter_mut()
                .for_each(|desk| desk.get_mut().free_all_but_rooms());
            return Ok(null());
        };
        self.parts.clear();
        self.desks.clear();
        self.drivers
            .iter_mut()
            .for_each(|(_, driver)| driver.release());
        Ok(match self.output {
            Output::Anywhere | Output::WithKeys => null(),
            _ => order.address(),
        })
    }

    fn read(&self, from: usize, to: &mut [u64]) -> KernelResult<()> {
        let rows = from..from.saturating_add(to.len());
        self.check_read(&rows)?;
        if let Some(Order::Wide(order)) = &self.order {
            for (to, row) in to.iter_mut().zip(&order[rows]) {
                // SAFETY: the array has the references of all rows.
                *to = unsafe { row.assume_init() };
            }
            return Ok(());
        }
        let mut to = to.iter_mut();
        self.visit(rows, |first, rows, distance| {
            for (at, to) in (0..rows).zip(&mut to) {
                // SAFETY: the references are where the parts put them until the sort is cleared.
                *to = unsafe { first.add(at * distance).cast::<u64>().read() };
            }
        });
        Ok(())
    }

    fn runs(&self, rows: Range<usize>, each: &mut dyn FnMut(Run)) -> KernelResult<()> {
        self.check_read(&rows)?;
        if self.output != Output::WithKeys {
            return Err(KernelError::invalid("the keys of a sort without them"));
        }
        self.visit(rows, |first, rows, distance| {
            let words = first.wrapping_sub(E::ROW_BYTES).cast();
            each(Run { words, rows, distance: distance / size_of::<u64>() });
        });
        Ok(())
    }
}
