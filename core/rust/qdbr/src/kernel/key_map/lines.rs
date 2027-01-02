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

//! The numbers of keys by their hash: a table of cache lines.

use crate::allocator::QdbAllocator;
use crate::kernel::error::KernelResult;
use crate::kernel::key_columns::{hash_rows, read_pair, with_word, KeyForm, StoredWord};
use crate::kernel::key_map::{Chunk, Open, FAR_BYTES};
use crate::kernel::lists::Excess;
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{Block, RowArray};
use crate::kernel::simd::{Simd, SimdTask, Tier, CHUNK};
use std::marker::PhantomData;
use std::simd::cmp::SimdPartialEq;
use std::simd::u32x8;

/// A cache line: the words of a few keys, then as many tickets, then one that is always 0.
/// The ticket of a key is its number plus 1, and that of a free place is 0. A line fills
/// from its front.
type Line = [u32; 16];

const LINE_BYTES: usize = size_of::<Line>();
/// The lines of an empty table.
const MIN_BITS: u32 = 3;
/// A table forgets its keys one by one when it has more lines than this per key.
const FEW_KEYS: usize = 8;
/// Sliding-window prefetch lead distance (fits comfortably within CPU Line Fill Buffers).
const PREFETCH_DIST: usize = 8;

/// A key as a line holds it: its word, or a pair of words.
pub(super) trait LineKey: Copy + Eq {
    /// The keys of a line.
    const PLACES: usize;
    /// The keys per line up to which a table fills on average. Few lines are full then, so
    /// nearly every search ends at its first one.
    const LOAD: usize;
    /// The position of the first ticket in a line.
    const TICKETS_AT: usize;
    /// What a chunk has for each of its rows to make the key of.
    type Source: Copy;

    fn sources<'a>(chunk: &Chunk<'a>) -> &'a [Self::Source];

    fn of(source: Self::Source) -> Self;

    /// The key with `hash`.
    ///
    /// # Safety
    /// Its row lies at `row`.
    unsafe fn of_stored(row: u64, hash: u64) -> Self;

    /// The key of `row` in `chunk`.
    #[inline(always)]
    fn of_row(chunk: &Chunk, row: u32) -> Option<Self> {
        Self::sources(chunk)
            .get(row as usize)
            .copied()
            .map(Self::of)
    }

    /// The ticket beside this key in `line`, or 0.
    fn ticket<S: Simd>(self, simd: S, line: &Line) -> u32;

    /// The number of keys in `line`, which is the position of its first free place.
    #[inline(always)]
    fn keys(line: &Line) -> usize {
        // the last ticket is always 0
        let tickets = u32x8::from_slice(&line[8..]);
        let free = tickets.simd_eq(u32x8::splat(0)).to_bitmask();
        (free >> (Self::TICKETS_AT - 8)).trailing_zeros() as usize
    }
}

impl LineKey for u64 {
    const PLACES: usize = 5;
    const LOAD: usize = 3;
    const TICKETS_AT: usize = 10;
    type Source = u64;

    #[inline(always)]
    fn sources<'a>(chunk: &Chunk<'a>) -> &'a [u64] {
        chunk.words
    }

    #[inline(always)]
    fn of(source: u64) -> Self {
        source
    }

    #[inline(always)]
    unsafe fn of_stored(row: u64, _hash: u64) -> Self {
        // SAFETY: forwarded to the caller.
        unsafe { u64::read(row) }
    }

    #[inline(always)]
    fn ticket<S: Simd>(self, simd: S, line: &Line) -> u32 {
        simd.number_of_u64(line, self)
    }
}

impl LineKey for u32 {
    const PLACES: usize = 7;
    const LOAD: usize = 4;
    const TICKETS_AT: usize = 8;
    type Source = u64;

    #[inline(always)]
    fn sources<'a>(chunk: &Chunk<'a>) -> &'a [u64] {
        chunk.words
    }

    #[inline(always)]
    fn of(source: u64) -> Self {
        source as u32
    }

    #[inline(always)]
    unsafe fn of_stored(row: u64, _hash: u64) -> Self {
        // SAFETY: forwarded to the caller.
        unsafe { u32::read(row) }
    }

    #[inline(always)]
    fn ticket<S: Simd>(self, simd: S, line: &Line) -> u32 {
        simd.number_of_u32(line, self)
    }
}

impl LineKey for [u64; 2] {
    const PLACES: usize = 3;
    const LOAD: usize = 2;
    const TICKETS_AT: usize = 12;
    type Source = [u64; 2];

    #[inline(always)]
    fn sources<'a>(chunk: &Chunk<'a>) -> &'a [[u64; 2]] {
        chunk.pairs
    }

    #[inline(always)]
    fn of(source: [u64; 2]) -> Self {
        source
    }

    #[inline(always)]
    unsafe fn of_stored(row: u64, _hash: u64) -> Self {
        // SAFETY: forwarded to the caller.
        unsafe { read_pair(row) }
    }

    #[inline(always)]
    fn ticket<S: Simd>(self, simd: S, line: &Line) -> u32 {
        simd.number_of_pair(line, self)
    }
}

/// The bits of a hash that do not pick a line, but for a very large table.
#[derive(Copy, Clone, PartialEq, Eq)]
#[repr(transparent)]
struct Tag(u32);

impl LineKey for Tag {
    const PLACES: usize = 7;
    /// Nearly full lines: they are there to save memory.
    const LOAD: usize = 6;
    const TICKETS_AT: usize = 8;
    type Source = u64;

    #[inline(always)]
    fn sources<'a>(chunk: &Chunk<'a>) -> &'a [u64] {
        chunk.hashes
    }

    #[inline(always)]
    fn of(hash: u64) -> Self {
        Self((hash >> 32) as u32)
    }

    #[inline(always)]
    unsafe fn of_stored(_row: u64, hash: u64) -> Self {
        Self::of(hash)
    }

    #[inline(always)]
    fn ticket<S: Simd>(self, simd: S, line: &Line) -> u32 {
        simd.number_of_u32(line, self.0)
    }
}

/// What the lines of a table hold of each key.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) enum Held {
    /// Its word.
    Word,
    /// Its values, a pair of words, whose hash is the word of its row.
    Pair,
    /// Some bits of its hash, which take the least memory. A search has to compare the keys.
    Tag,
}

/// Runs `$body` with `$K` as the key that the lines of `$lines` hold.
macro_rules! with_key {
    ($lines:expr, $K:ident => $body:expr) => {
        match $lines.held {
            Held::Word => with_word!($lines.form, $K => $body),
            Held::Pair => {
                type $K = [u64; 2];
                $body
            }
            Held::Tag => {
                type $K = Tag;
                $body
            }
        }
    };
}

/// A place of a table: one of the line at an offset, see [`Table`].
#[derive(Copy, Clone)]
struct Place {
    line: usize,
    at: usize,
}

/// What a search for one key met.
pub(super) enum Met {
    /// The key, with this number.
    Number(u32),
    /// The first free place, where the key belongs.
    Free(FreePlace),
}

/// A free place of a table, until the next key takes it.
pub(super) struct FreePlace(Place);

/// Open addressing over [`Line`]s: a key lies in the line that low bits of its hash pick,
/// or, when that one is full, in the next one with a free place. The top bits tell nothing
/// apart in a partition, whose keys share them.
pub(super) struct Lines {
    /// The lines in use, then others that are all 0. None before the first key.
    block: Block,
    bits: u32,
    /// The keys that the lines in use have room for.
    capacity: usize,
    form: KeyForm,
    held: Held,
}

impl Lines {
    /// A table for keys whose words are of `form`. It has none yet.
    pub fn new(form: KeyForm, held: Held, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            block: Block::new(0, allocator)?,
            bits: 0,
            capacity: 0,
            form,
            held,
        })
    }

    /// Whether the table has room for `keys` keys.
    #[inline(always)]
    pub fn has_room(&self, keys: usize) -> bool {
        keys <= self.capacity
    }

    /// Whether the table, which has no memory to grow, still takes `keys` keys: more than fit
    /// it well, so that searches get longer. They end at a free place, and an eighth of the
    /// places stays free for that.
    pub fn squeeze(&mut self, keys: usize) -> bool {
        let is_fitting = self.fits(keys);
        if is_fitting {
            self.capacity = self.most_keys();
        }
        is_fitting
    }

    /// Whether [`Lines::squeeze`] makes the table take `keys` keys.
    fn fits(&self, keys: usize) -> bool {
        self.capacity > 0 && keys <= self.most_keys()
    }

    fn most_keys(&self) -> usize {
        (with_key!(self, K => K::PLACES) << self.bits) / 8 * 7
    }

    /// Has the lines hold tags. The table has no key until the next [`Lines::rebuild`].
    pub fn hold_tags(&mut self) {
        self.reset();
        self.held = Held::Tag;
        self.capacity = 0;
    }

    /// Forgets all keys, for those of another execution, of which the lines hold what `held`
    /// says.
    pub fn renew(&mut self, held: Held, excess: &mut Excess) {
        self.held = held;
        if excess.takes(self.block.size()) {
            self.free();
        } else {
            self.reset();
        }
    }

    fn free(&mut self) {
        self.block.free();
        (self.bits, self.capacity) = (0, 0);
    }

    /// Forgets all keys, whatever they are.
    pub fn reset(&mut self) {
        if self.capacity > 0 {
            // SAFETY: the block holds the lines in use.
            unsafe { self.block.ptr().write_bytes(0, LINE_BYTES << self.bits) };
            self.set_bits(self.bits);
        }
    }

    /// Uses `1 << bits` lines, which the block holds.
    fn set_bits(&mut self, bits: u32) {
        self.bits = bits;
        self.capacity = with_key!(self, K => K::LOAD) << bits;
    }

    /// Forgets the keys of `rows`, which are all it has, and makes the table fit about as
    /// many others.
    pub fn forget(&mut self, rows: &RowArray, tier: Tier) {
        if rows.is_empty() || self.capacity == 0 {
            return;
        }
        if rows.len() * FEW_KEYS < 1 << self.bits {
            for_each_hash(self.form, rows, tier, |hashes, _| {
                for &hash in hashes {
                    self.empty_from(hash);
                }
            });
        } else {
            self.reset();
        }
        self.set_bits(self.bits.min(self.bits_for(rows.len())));
    }

    /// Uses no more lines than `keys` keys need, and holds what `held` says. The table has no key.
    pub fn shrink(&mut self, held: Held, keys: usize) {
        if self.held != held {
            self.free();
            self.held = held;
        }
        if self.capacity > 0 {
            self.set_bits(self.bits.min(self.bits_for(keys)));
        }
    }

    /// Empties the first line for `hash` and those that the keys of a full one went on to.
    fn empty_from(&mut self, hash: u64) {
        let table = self.table();
        let mut line = table.first(hash);
        loop {
            // SAFETY: the table is borrowed for this call alone.
            let old = unsafe { table.line_at(line).replace([0; 16]) };
            if old.get(self.last_ticket()) == Some(&0) {
                return;
            }
            line = table.next(line);
        }
    }

    /// The position of the ticket in a line that is set when the line is full.
    #[inline(always)]
    fn last_ticket(&self) -> usize {
        with_key!(self, K => K::TICKETS_AT + K::PLACES - 1)
    }

    /// The number of lines for `keys` keys, as a power of two.
    fn bits_for(&self, keys: usize) -> u32 {
        let lines = keys.div_ceil(with_key!(self, K => K::LOAD));
        lines.next_power_of_two().trailing_zeros().max(MIN_BITS)
    }

    /// The bytes of a table for `keys` keys.
    pub fn size_for(&self, keys: usize) -> usize {
        LINE_BYTES << self.bits_for(keys)
    }

    /// Makes the table that of `rows`, each of which starts with its key and has the
    /// number of its place, with room for `more` keys.
    pub fn rebuild(
        &mut self,
        rows: &RowArray,
        more: usize,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<()> {
        let keys = rows.len() + more;
        let bits = self.bits_for(keys);
        if LINE_BYTES << bits > self.block.size() {
            if !self.fits(keys) {
                // no one needs the old lines, whether there is memory for the new ones or not
                self.free();
            }
            self.block = Block::zeroed_aligned(LINE_BYTES << bits, allocator)?;
        } else {
            self.reset();
        }
        self.set_bits(bits);
        let is_far = self.is_far();
        let table = self.table();
        for_each_hash(self.form, rows, tier, |hashes, first| {
            if is_far {
                for &hash in hashes.iter().take(PREFETCH_DIST) {
                    prefetch_read(table.line_at(table.first(hash)) as *const u8);
                }
            }
            with_key!(self, K => {
                for (i, &hash) in hashes.iter().enumerate() {
                    if is_far && i + PREFETCH_DIST < hashes.len() {
                        prefetch_read(
                            table.line_at(table.first(hashes[i + PREFETCH_DIST])) as *const u8,
                        );
                    }
                    let number = first + i;
                    // SAFETY: the row is that of a key, and the table is borrowed for this call
                    // alone.
                    unsafe {
                        let key = K::of_stored(rows.row(number), hash);
                        table.put(table.free_place::<K>(hash), key, number as u32);
                    }
                }
            });
        });
        Ok(())
    }

    /// The lines in use.
    #[inline(always)]
    fn table(&self) -> Table<'_> {
        Table {
            lines: PhantomData,
            start: self.block.ptr(),
            mask: (LINE_BYTES << self.bits) - LINE_BYTES,
        }
    }

    /// The address of the backing block of lines, for alignment tests.
    #[cfg(test)]
    pub(super) fn block_ptr(&self) -> *const u8 {
        self.block.ptr()
    }

    /// Whether the hash table exceeds L2/near-cache size and benefits from software prefetching.
    #[inline(always)]
    pub(super) fn is_far(&self) -> bool {
        LINE_BYTES << self.bits > FAR_BYTES
    }

    /// Searches, among the keys with `hash`, the one that `is_it` confirms by its number.
    /// The lines hold hashes, or tags.
    pub fn search(
        &self,
        hash: u64,
        is_it: impl FnMut(u32) -> KernelResult<bool>,
    ) -> KernelResult<Met> {
        match self.held {
            Held::Tag => self.search_key(Tag::of(hash), hash, is_it),
            _ => self.search_key(hash, hash, is_it),
        }
    }

    fn search_key<K: LineKey>(
        &self,
        key: K,
        hash: u64,
        mut is_it: impl FnMut(u32) -> KernelResult<bool>,
    ) -> KernelResult<Met> {
        let table = self.table();
        let mut place = Place { line: table.first(hash), at: 0 };
        loop {
            let line = table.line(place.line);
            for at in 0..K::PLACES {
                let ticket = line[K::TICKETS_AT + at];
                if ticket == 0 {
                    return Ok(Met::Free(FreePlace(Place { at, ..place })));
                }
                // SAFETY: the place lies in the line.
                let other = unsafe { *(line as *const Line as *const K).add(at) };
                if other == key && is_it(ticket - 1)? {
                    return Ok(Met::Number(ticket - 1));
                }
            }
            place.line = table.next(place.line);
        }
    }

    /// Gives the key with `hash` the free place that its search met.
    pub fn take(&mut self, FreePlace(place): FreePlace, hash: u64, number: u32) {
        let table = self.table();
        // SAFETY: the table is borrowed for this call alone.
        unsafe {
            match self.held {
                Held::Tag => table.put(place, Tag::of(hash), number),
                _ => table.put(place, hash, number),
            }
        }
    }
}

/// The lines in use, each by its offset in bytes. A loop keeps this in registers, where it would
/// read the parts of [`Lines`] again after each store.
#[derive(Copy, Clone)]
struct Table<'a> {
    lines: PhantomData<&'a Lines>,
    start: *mut u8,
    /// The bits of a hash that are the offset of its first line.
    mask: usize,
}

impl<'a> Table<'a> {
    /// The line where the search for a key with `hash` starts.
    #[inline(always)]
    fn first(self, hash: u64) -> usize {
        hash as usize & self.mask
    }

    /// The line after `line`, which is the first one after the last.
    #[inline(always)]
    fn next(self, line: usize) -> usize {
        (line + LINE_BYTES) & self.mask
    }

    #[inline(always)]
    fn line_at(self, line: usize) -> *mut Line {
        debug_assert_eq!(line & self.mask, line);
        // SAFETY: the offsets that `first` and `next` make are those of lines of the block.
        unsafe { self.start.add(line) as *mut Line }
    }

    #[inline(always)]
    fn line(self, line: usize) -> &'a Line {
        // SAFETY: the line is one of the block, which is aligned to its size, and whoever
        // changes one has the table for itself.
        unsafe { &*self.line_at(line) }
    }

    /// The free place for a key with `hash` that the table lacks.
    #[inline(always)]
    fn free_place<K: LineKey>(self, hash: u64) -> Place {
        let mut line = self.first(hash);
        loop {
            let at = K::keys(self.line(line));
            if at < K::PLACES {
                return Place { line, at };
            }
            line = self.next(line);
        }
    }

    /// Gives `key` a free place and a number.
    ///
    /// # Safety
    /// The caller has the table for itself, and holds no line of it.
    #[inline(always)]
    unsafe fn put<K: LineKey>(self, place: Place, key: K, number: u32) {
        debug_assert!(place.at < K::PLACES);
        let line = self.line_at(place.line);
        // SAFETY: the place lies in the line, and the rest is forwarded to the caller.
        unsafe {
            (line as *mut K).add(place.at).write(key);
            (line as *mut u32)
                .add(K::TICKETS_AT + place.at)
                .write(number + 1);
        }
    }
}

/// Calls `each` with the hashes of a chunk of `rows` after the other, and with the number
/// of its first row. The rows start with their word.
fn for_each_hash(form: KeyForm, rows: &RowArray, tier: Tier, mut each: impl FnMut(&[u64], usize)) {
    let mut hashes = [0; CHUNK];
    for first in (0..rows.len()).step_by(CHUNK) {
        let len = CHUNK.min(rows.len() - first);
        let (start, stride) = (rows.row(first), rows.stride());
        // SAFETY: `len` rows from `first` on are in the array.
        unsafe { hash_rows(form, tier, start, stride, len, &mut hashes) };
        each(hashes.get(..len).unwrap_or_default(), first);
    }
}

/// Finds the tickets of a chunk of keys in the first line of each. Leaves the rows that are
/// still open: those whose first line is full of other keys, and with `ADDS` also those
/// whose key the table lacks.
pub(super) struct FindInLines<'a, 'b, const ADDS: bool> {
    pub lines: &'a Lines,
    pub chunk: &'a mut Chunk<'b>,
    pub open: &'a mut Open,
}

impl<const ADDS: bool> SimdTask for FindInLines<'_, '_, ADDS> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        with_key!(self.lines, K => self.find::<K, S>(simd))
    }
}

impl<const ADDS: bool> FindInLines<'_, '_, ADDS> {
    #[inline(always)]
    fn find<K: LineKey, S: Simd>(self, simd: S) {
        let Self { lines, chunk, open } = self;
        let hashes = chunk.hashes.get(..chunk.tickets.len()).unwrap_or_default();
        let is_far = lines.is_far();
        let table = lines.table();
        let keys = K::sources(chunk);
        let n = chunk.tickets.len().min(keys.len()).min(hashes.len());
        if is_far {
            for &hash in &hashes[..PREFETCH_DIST.min(n)] {
                prefetch_read(table.line_at(table.first(hash)) as *const u8);
            }
        }
        for i in 0..n {
            if is_far && i + PREFETCH_DIST < n {
                prefetch_read(table.line_at(table.first(hashes[i + PREFETCH_DIST])) as *const u8);
            }
            chunk.tickets[i] = K::of(keys[i]).ticket(simd, table.line(table.first(hashes[i])));
        }
        open.list(simd, chunk.tickets);
        if !ADDS {
            for at in 0..std::mem::replace(&mut open.len, 0) {
                let row = open.rows[at % CHUNK];
                let line = table.line(table.first(chunk.hash(row)));
                open.put(row, line[K::TICKETS_AT + K::PLACES - 1] != 0);
            }
        }
    }
}

/// Finds the open rows of a chunk in all lines that may have their key.
pub(super) struct FindRest<'a, 'b> {
    pub lines: &'a Lines,
    pub chunk: &'a mut Chunk<'b>,
    pub open: &'a Open,
}

impl SimdTask for FindRest<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        with_key!(self.lines, K => self.find::<K, S>(simd))
    }
}

impl FindRest<'_, '_> {
    #[inline(always)]
    fn find<K: LineKey, S: Simd>(self, simd: S) {
        let Self { lines, chunk, open } = self;
        let is_far = lines.is_far();
        let table = lines.table();
        let open_rows = open.rows();
        if is_far {
            for &row in open_rows.iter().take(PREFETCH_DIST) {
                prefetch_read(table.line_at(table.first(chunk.hash(row))) as *const u8);
            }
        }
        for (i, &row) in open_rows.iter().enumerate() {
            if is_far && i + PREFETCH_DIST < open_rows.len() {
                let pf_row = open_rows[i + PREFETCH_DIST];
                prefetch_read(table.line_at(table.first(chunk.hash(pf_row))) as *const u8);
            }
            let Some(key) = K::of_row(chunk, row) else {
                break;
            };
            let mut at = table.first(chunk.hash(row));
            loop {
                let line = table.line(at);
                let ticket = key.ticket(simd, line);
                if ticket != 0 {
                    chunk.set(row, ticket - 1);
                    break;
                }
                if line[K::TICKETS_AT + K::PLACES - 1] == 0 {
                    break;
                }
                at = table.next(at);
            }
        }
    }
}

/// Finds or adds the keys of the open rows of a chunk, by what the lines hold of them
/// alone. The table has room for all.
pub(super) struct AddToLines<'a, 'b> {
    pub lines: &'a mut Lines,
    pub chunk: &'a mut Chunk<'b>,
    pub open: &'a Open,
    /// The number of the next new key.
    pub next: u32,
    /// The rows of the chunk with a new key.
    pub new: &'a mut Open,
}

impl SimdTask for AddToLines<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        with_key!(self.lines, K => self.add::<K, S>(simd))
    }
}

impl AddToLines<'_, '_> {
    #[inline(always)]
    fn add<K: LineKey, S: Simd>(self, simd: S) {
        let Self { lines, chunk, open, next: first, new } = self;
        new.len = 0;
        let is_far = lines.is_far();
        let table = lines.table();
        let rows = chunk.tickets.len();
        // lists of one length take one check of a row
        let keys = K::sources(chunk).get(..rows);
        let (Some(keys), Some(hashes)) = (keys, chunk.hashes.get(..rows)) else {
            return;
        };
        let open_rows = open.rows();
        let mut next = first;
        let max_row = open_rows.iter().fold(0u32, |max, &row| max.max(row)) as usize;
        if max_row < rows && open_rows.len() <= new.rows.len() {
            let tickets_ptr = chunk.tickets.as_mut_ptr();
            let keys_ptr = keys.as_ptr();
            let hashes_ptr = hashes.as_ptr();
            let new_ptr = new.rows.as_mut_ptr();
            if is_far {
                for &row in open_rows.iter().take(PREFETCH_DIST) {
                    // SAFETY: `max_row < rows` proves `(row as usize) < hashes.len()`.
                    let pf_hash = unsafe { *hashes_ptr.add(row as usize) };
                    prefetch_read(table.line_at(table.first(pf_hash)) as *const u8);
                }
            }
            let mut new_count = 0usize;
            for (i, &row) in open_rows.iter().enumerate() {
                if is_far && i + PREFETCH_DIST < open_rows.len() {
                    let pf_row = open_rows[i + PREFETCH_DIST] as usize;
                    // SAFETY: `max_row < rows` proves `pf_row < hashes.len()`.
                    let pf_hash = unsafe { *hashes_ptr.add(pf_row) };
                    prefetch_read(table.line_at(table.first(pf_hash)) as *const u8);
                }
                let at = row as usize;
                // SAFETY: `max_row < rows` proves `at < chunk.tickets.len()`, `keys.len()`, and
                // `hashes.len()`; `new_count < open_rows.len() <= new.rows.len()`.
                let (key, hash) = unsafe { (K::of(*keys_ptr.add(at)), *hashes_ptr.add(at)) };
                let mut line = table.first(hash);
                let ticket = loop {
                    let entry = table.line(line);
                    let ticket = key.ticket(simd, entry);
                    if ticket != 0 {
                        break ticket;
                    }
                    let slot = K::keys(entry);
                    if slot < K::PLACES {
                        // SAFETY: the table is borrowed for this call alone, and `new_count < new.rows.len()`.
                        unsafe {
                            table.put(Place { line, at: slot }, key, next);
                            *new_ptr.add(new_count) = row;
                        }
                        new_count += 1;
                        next += 1;
                        break next;
                    }
                    line = table.next(line);
                };
                // SAFETY: `at < chunk.tickets.len()`.
                unsafe { *tickets_ptr.add(at) = ticket };
            }
            new.len = new_count;
            return;
        }
        for &row in open_rows {
            let at = row as usize;
            let (Some(ticket), Some(&key), Some(&hash)) =
                (chunk.tickets.get_mut(at), keys.get(at), hashes.get(at))
            else {
                break;
            };
            let key = K::of(key);
            let mut line = table.first(hash);
            *ticket = loop {
                let ticket = key.ticket(simd, table.line(line));
                if ticket != 0 {
                    break ticket;
                }
                let at = K::keys(table.line(line));
                if at < K::PLACES {
                    // SAFETY: the table is borrowed for this call alone.
                    unsafe { table.put(Place { line, at }, key, next) };
                    if let Some(new) = new.rows.get_mut((next - first) as usize) {
                        *new = row;
                    }
                    next += 1;
                    break next;
                }
                line = table.next(line);
            };
        }
        new.len = (next - first) as usize;
    }
}
