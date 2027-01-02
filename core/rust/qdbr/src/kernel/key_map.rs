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

//! A map that numbers keys, batch by batch.
//!
//! One driver owns a [`KeyMap`]. [`KeyMap::number`] gives each key it meets for the first
//! time the next number, from 0 on, and writes the number of every row of a batch;
//! [`KeyMap::find`] does the same without adding a key. The map keeps nothing else: its owner
//! has arrays of its own by number, such as the states of the aggregates of a group.
//!
//! Inputs with other columns share a map when their keys have the same [`KeyShape`]: each
//! has a [`KeyReader`](crate::kernel::key_columns::KeyReader). Two SYMBOL columns with
//! dictionaries of their own are read with
//! [`SymbolKeys::Interned`](crate::kernel::key_columns::SymbolKeys), and the interners stay
//! with the driver, so that a map which empties for every morsel translates each symbol
//! once.
//!
//! # How a key finds its number
//!
//! - **An array** (`array`) from the integer to the number, as long as the words of the keys
//!   ([`crate::kernel::key_columns`]) lie within about a million of each other: SYMBOL keys,
//!   small integers, short values side by side. It needs no hash. An array takes memory for the
//!   integers between the keys too, so it has at most 32 for each row that looked for its key.
//!   Fewer rows find theirs in lines, and move to an array once there are enough.
//! - **A table of cache lines** (`lines`) for other words. A line has the words of 5 keys
//!   (7 when they take 4 bytes), their numbers, and a number that is always 0: comparing
//!   all words of the first line of a key gives its number or 0, without a branch.
//!   Longer keys whose values fill two words, such as a SYMBOL and a TIMESTAMP or a UUID, lie
//!   there whole, 3 in a line. Of all others the line has the hash, and a search compares
//!   their columns too, a chunk of rows at a time.
//!
//! Every search takes a chunk of rows through each step before the next step starts. The
//! rows left after that go one by one: those with a new key, and the few whose first line is
//! full of other keys. When most keys of a chunk were new, all rows of the next one go one by one,
//! since the search would find little and the insertion looks for each key as well.
//!
//! Neighbouring rows with one key are a [run](crate::kernel::key_runs): in a chunk with at most
//! half as many runs as rows, only the first row of each looks for its key.
//!
//! # Why these
//!
//! Prototypes of each layout with the same search code and 8-byte keys, on an M4 Pro under
//! load: nanoseconds per row when the table has every key / has none of them, by the number
//! of keys. The last column has 8 threads with a table each.
//!
//! | layout | 1,000 | 10,000 | 100,000 | 1m | 5m | 1m, 8 threads |
//! |---|---|---|---|---|---|---|
//! | **array** | 0.4 | 0.4 | 0.7 | 0.9 | 1.7 | 1.5 |
//! | **line of 5 keys, up to 60% full** | 1.8 / 1.9 | 2.1 / 2.5 | 2.3 / 2.5 | 3.5 / 3.4 | 6.2 / 6.3 | 6.6 / 6.6 |
//! | line of 5 keys, up to 80% full | 1.8 / 1.9 | 2.2 / 2.6 | 2.6 / 4.3 | 4.7 / 13.0 | 5.4 / 7.4 | 9.2 / 27.9 |
//! | key and number in a slot of 16 bytes, half full | 1.6 / 1.6 | 2.5 / 2.8 | 2.9 / 3.9 | 5.7 / 8.7 | 7.2 / 10.5 | 10.2 / 16.8 |
//! | the same, row by row, three quarters full | 1.6 / 2.6 | 4.6 / 8.8 | | | | |
//! | slots of 12 bytes, half full | 1.5 / 1.6 | 2.3 / 3.3 | 3.0 / 4.1 | 5.2 / 7.1 | 9.4 / 10.9 | |
//! | tag and number in 8 bytes, keys apart (DuckDB, DataFusion) | 1.4 / 1.3 | 2.6 / 3.3 | 3.7 / 5.2 | 7.2 / 10.5 | 8.8 / 7.7 | 13.3 / 15.6 |
//! | 16 tags, keys in slots (SwissTable) | 2.0 / 3.0 | 2.4 / 4.1 | 3.2 / 8.4 | 4.0 / 5.7 | 7.1 / 8.0 | 8.4 / 9.0 |
//! | 16 tags, keys apart (Velox) | 2.0 / 3.0 | 2.9 / 4.3 | 4.0 / 9.6 | | | |
//!
//! A slot wins by a quarter while the table lies in the first-level cache, and loses from
//! there on: it brings one key per miss where the line brings five, and a search that lacks
//! its key ends in the line it began with. Tags cost a second line, that of the key. They
//! pay when keys are long and compared by their bytes, and there the hash in the line does
//! the same with 64 bits instead of 7.
//!
//! # On x86
//!
//! Instructions per row of each loop that runs over all rows, counted in the compiled code.
//! These are estimates: nobody measured them.
//!
//! | loop | SSE2 | AVX2 | AVX-512 |
//! |---|---|---|---|
//! | is every key an integer in range | 2.3 | 0.9 | 0.5 |
//! | array, when they are | 6 | 6 | 6 |
//! | array with a NULL | 6 | 6 | 6 |
//! | array, when some lie outside: the place, then the entry | 8.0 + 3 | 2.1 + 3 | 0.8 + 0.6 |
//! | line of 8-byte keys | 28 | 17 | 14 |
//! | line of 4-byte keys | 19 | 14 | 14 |
//! | line of pairs of words | 28 | 21 | 18 |
//! | hint for the line | 3.4 | 3.4 | 3.4 |
//! | list of the rows left open, when some of every 64 are | 2.9 | 2.0 | 0.9 |
//!
//! A line needs at least the load of the word and the hash, the address of the line, one
//! comparison per vector of it, the mask, the first set bit, the load of the number and its
//! store. AVX-512 is at this bound; AVX2 compares two vectors and joins their masks, and SSE2
//! has no comparison of 64 bits, so it joins those of the halves. A row touches one cache
//! line, in the array as in the table, and one more for the key when the line has only its
//! hash.

mod array;
mod few;
mod lines;
#[cfg(test)]
mod tests;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::key_columns::{
    is_pair, with_word, FoldRange, KeyCodes, KeyForm, KeyShape, KeyWords, Keys, StoredWord,
};
pub(crate) use crate::kernel::key_map::array::ArrayView;
use crate::kernel::key_map::array::{
    Array, FindInArray, FindIntegers, FindIntegersAny, FindReach, Reach,
};
use crate::kernel::key_map::few::{FewKeys, MAX_CODES};
use crate::kernel::key_map::lines::{AddToLines, FindInLines, FindRest, Held, Lines, Met};
use crate::kernel::key_runs::{RunKeys, Starts, Told};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{RowArray, RowLayout};
use crate::kernel::simd::{dispatch, KeyRange, RowList, Simd, SimdTask, Tier, CHUNK, WORD};
use std::hint::select_unpredictable;

/// The number of a row whose key the map lacks.
pub const NO_NUMBER: u32 = u32::MAX;

/// The size from which a search asks for the lines and the keys it reads ahead: they no
/// longer lie in the first-level cache, and a few may lie outside the second.
const FAR_BYTES: usize = 1 << 19;
/// What the text of a key takes in the caches: the line in which it begins.
const TEXT_BYTES: usize = 64;

/// A chunk of the keys of a batch. A search writes their tickets: the number of the key plus
/// 1, or 0 for a key without one.
struct Chunk<'a> {
    /// The row of the batch that the chunk starts with.
    first: usize,
    words: &'a [u64; CHUNK],
    /// Empty when the index needs no hash.
    hashes: &'a [u64],
    /// Empty unless the index holds them.
    pairs: &'a [[u64; 2]],
    tickets: &'a mut [u32],
}

/// The words of the chunk `at` of `batch`.
fn words_of(batch: &KeyWords, at: usize) -> KernelResult<&[u64; CHUNK]> {
    let words = batch.chunks().get(at);
    let words = words.ok_or_else(|| KernelError::invalid(format!("no chunk {at} of keys")))?;
    Ok(&words.0)
}

/// The pairs of the chunk `at` of `batch`.
fn pairs_of(batch: &KeyWords, at: usize) -> KernelResult<&[[u64; 2]; CHUNK]> {
    let pairs = batch.pairs().as_chunks().0.get(at);
    pairs.ok_or_else(|| KernelError::invalid(format!("no chunk {at} of pairs")))
}

impl<'a> Chunk<'a> {
    /// The chunk `at` of `batch`.
    fn of(batch: &'a KeyWords, at: usize, tickets: &'a mut [u32]) -> KernelResult<Self> {
        let words = words_of(batch, at)?;
        let hashes = batch.hash_chunks().get(at);
        let first = at * CHUNK;
        Ok(Self {
            first,
            words,
            hashes: hashes.map_or(&[], |hashes| &hashes.0),
            pairs: batch.pairs().get(first..).unwrap_or_default(),
            tickets,
        })
    }

    #[inline(always)]
    fn word(&self, row: u32) -> u64 {
        self.words.get(row as usize).copied().unwrap_or(0)
    }

    /// The hash of `row`, or 0 when the index needs none.
    #[inline(always)]
    fn hash(&self, row: u32) -> u64 {
        self.hashes.get(row as usize).copied().unwrap_or(0)
    }

    /// Notes the number of the key of `row`, or that it has none.
    #[inline(always)]
    fn set(&mut self, row: u32, number: u32) {
        if let Some(ticket) = self.tickets.get_mut(row as usize) {
            *ticket = number.wrapping_add(1);
        }
    }

    /// Takes the rows that are `is_unequal` from the `open` ones and leaves them without a
    /// ticket.
    fn leave_out(&mut self, is_unequal: &[bool], open: &mut Open) {
        let rows = open.rows;
        let len = std::mem::replace(&mut open.len, 0);
        for &row in rows.iter().take(len) {
            open.put(row, is_unequal.get(row as usize) == Some(&false));
        }
        for (ticket, &is_unequal) in self.tickets.iter_mut().zip(is_unequal) {
            *ticket = select_unpredictable(is_unequal, 0, *ticket);
        }
    }

    /// Turns the numbers into tickets, as [`Chunk::end`] turns them back.
    fn begin(&mut self) {
        for ticket in self.tickets.iter_mut() {
            *ticket = ticket.wrapping_add(1);
        }
    }

    /// Turns the tickets into numbers, 0 into [`NO_NUMBER`].
    fn end(self) {
        for ticket in self.tickets {
            *ticket = ticket.wrapping_sub(1);
        }
    }
}

static ALL_ROWS: [u32; CHUNK] = {
    let mut rows = [0; CHUNK];
    let mut row = 0;
    while row < CHUNK {
        rows[row] = row as u32;
        row += 1;
    }
    rows
};

/// Rows of a chunk that a search left for later, ascending.
struct Open {
    rows: [u32; CHUNK],
    len: usize,
}

impl Open {
    fn new() -> Self {
        Self { rows: [0; CHUNK], len: 0 }
    }

    /// Adds `row` if it `is_open`. A chunk puts each of its rows once.
    #[inline(always)]
    fn put(&mut self, row: u32, is_open: bool) {
        if let Some(slot) = self.rows.get_mut(self.len) {
            *slot = row;
        }
        self.len += is_open as usize;
    }

    /// Lists the rows that have no ticket.
    #[inline(always)]
    fn list<S: Simd>(&mut self, simd: S, tickets: &[u32]) {
        let (words, rest) = tickets.as_chunks::<WORD>();
        let mut rows = RowList::new(&mut self.rows);
        for (at, tickets) in words.iter().enumerate() {
            rows.put(simd, !simd.ne_mask_u32_64(tickets, 0), WORD * at);
        }
        self.len = rows.count();
        for (row, &ticket) in ((WORD * words.len()) as u32..).zip(rest) {
            self.put(row, ticket == 0);
        }
    }

    fn rows(&self) -> &[u32] {
        self.rows.get(..self.len).unwrap_or_default()
    }
}

/// Rows of a chunk, a bit for each.
#[derive(Clone, Copy)]
struct RowSet([u64; CHUNK / 64]);

impl RowSet {
    const ALL: Self = Self([u64::MAX; CHUNK / 64]);

    /// Those of `rows`.
    fn of(rows: &[u32]) -> Self {
        let mut set = Self([0; CHUNK / 64]);
        for &row in rows {
            if let Some(bits) = set.0.get_mut(row as usize / 64) {
                *bits |= 1 << (row % 64);
            }
        }
        set
    }

    fn remove(&mut self, row: u32) {
        if let Some(bits) = self.0.get_mut(row as usize / 64) {
            *bits &= !(1 << (row % 64));
        }
    }
}

/// Lists those of the rows `among` a chunk that have a ticket, as rows of the batch, with the
/// addresses of the keys that the tickets name, and returns how many there are.
///
/// Where all 64 rows of a word have a ticket, which is the rule, a row takes 3.4 instructions with
/// AVX2, 1.9 with AVX-512 and 6.0 with SSE2, and elsewhere 7 with AVX2.
struct ListKeys<'a> {
    first: usize,
    tickets: &'a [u32],
    among: RowSet,
    /// The address of the key 0, and the bytes from one to the next.
    start: u64,
    stride: usize,
    rows: &'a mut [u32; CHUNK],
    keys: &'a mut [u64; CHUNK],
}

impl SimdTask for ListKeys<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { first, tickets, among, start, stride, rows, keys } = self;
        let mut all_tickets = [0; CHUNK];
        for (to, &ticket) in all_tickets.iter_mut().zip(tickets) {
            *to = ticket;
        }
        // the key of the ticket 0, which no row has
        let before = start.wrapping_sub(stride as u64);
        let key_of = |ticket: u32| before.wrapping_add(ticket as u64 * stride as u32 as u64);
        let mut len = 0;
        for (at, (tickets, among)) in all_tickets.as_chunks().0.iter().zip(among.0).enumerate() {
            let listed = among & simd.ne_mask_u32_64(tickets, 0);
            let (Some(rows), Some(keys)) = (rows.get_mut(len..), keys.get_mut(len..)) else {
                break;
            };
            let block = (first + 64 * at) as u32;
            debug_assert!(rows.len() >= 64);
            // SAFETY: at most 64 rows for each block went before, and the list has room for those
            // of all.
            let more = unsafe { simd.write_rows(listed, block, rows.as_mut_ptr()) };
            if listed == u64::MAX {
                for (key, &ticket) in keys.iter_mut().zip(tickets) {
                    *key = key_of(ticket);
                }
            } else {
                let rows = rows.get(..more).unwrap_or_default();
                for (key, &row) in keys.iter_mut().zip(rows) {
                    // the row in its block, as chunks begin at multiples of their size
                    *key = key_of(tickets[row as usize % 64]);
                }
            }
            len += more;
        }
        len
    }
}

enum Index {
    Array(Array),
    Lines(Lines),
}

/// What the index of a map tells keys apart by.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum IndexKind {
    /// Their words.
    Word,
    /// Their values, which are a pair of words.
    Pair,
    /// Their hashes alone, so that a search compares the keys too.
    Hash,
}

impl IndexKind {
    /// That of keys whose rows have `layout`, as long as the query has memory for it.
    fn of(form: KeyForm, layout: &RowLayout) -> Self {
        match form {
            KeyForm::Hash if is_pair(layout) => Self::Pair,
            KeyForm::Hash => Self::Hash,
            _ => Self::Word,
        }
    }

    fn held(self) -> Held {
        match self {
            Self::Pair => Held::Pair,
            _ => Held::Word,
        }
    }
}

pub struct KeyMap {
    form: KeyForm,
    /// The rows of the keys: the word, and behind a word that is a hash the values.
    layout: RowLayout,
    /// The key of each number.
    keys: RowArray,
    /// The texts of the keys.
    texts: Arena,
    /// Empty: the texts move here when keys are dropped.
    other_texts: Arena,
    index: Index,
    kind: IndexKind,
    /// The sentinel of keys that an array may hold.
    sentinel: Option<i64>,
    /// The arrays that share the memory limit of the query.
    array_count: usize,
    /// The rows that looked for a key, but for those that found it by its code or its integer.
    rows: usize,
    /// The number of them from which on the keys try to move from lines to an array.
    array_from: usize,
    /// The integer key range observed so far when `sentinel.is_some()`.
    observed_range: KeyRange,
    /// The number of keys from which on a search asks for the memory of those it compares.
    far_keys: usize,
    /// The rows of the last batch that brought a new key, ascending.
    added: AcVec<u32>,
    /// The numbers of keys by their codes, see [`KeyMap::find_codes`].
    few: FewKeys,
    /// Whether most of the keys that the last chunk looked for were new.
    is_filling: bool,
    /// See [`KeyMap::grow_little`].
    is_frugal: bool,
    tier: Tier,
}

impl Renew for KeyMap {
    fn renew(&mut self, excess: &mut Excess) {
        self.kind = IndexKind::of(self.form, &self.layout);
        self.is_filling = false;
        (self.rows, self.array_from) = (0, usize::MAX);
        self.observed_range = KeyRange::EMPTY;
        match (&mut self.index, self.sentinel) {
            (Index::Array(array), _) => array.renew(excess),
            // the next keys may lie closer
            (Index::Lines(_), Some(sentinel)) => {
                self.index = Index::Array(self.new_array(sentinel));
            }
            (Index::Lines(lines), None) => lines.renew(self.kind.held(), excess),
        }
        self.keys.renew(excess);
        self.texts.renew(excess);
        self.other_texts.renew(excess);
        self.added.renew(excess);
        self.few.renew(excess);
    }
}

impl KeyMap {
    pub fn new(shape: &KeyShape, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        let sentinel = match shape.form() {
            KeyForm::Hash => None,
            _ => Some(shape.sentinel()),
        };
        Self::with_array(sentinel, shape, tier, allocator)
    }

    /// A map for the keys of a partition by hash, which no array holds: they lie apart
    /// however close all keys lie.
    pub fn of_partition(
        shape: &KeyShape,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::with_array(None, shape, tier, allocator)
    }

    /// A map that begins with an array for keys with a `sentinel`, or else with lines.
    fn with_array(
        sentinel: Option<i64>,
        shape: &KeyShape,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let (form, layout) = (shape.form(), shape.layout(allocator)?);
        let kind = IndexKind::of(form, &layout);
        let index = match sentinel {
            Some(sentinel) => Index::Array(Array::new(sentinel, allocator)),
            None => Index::Lines(Lines::new(form, kind.held(), allocator)?),
        };
        let texts = layout
            .fields()
            .iter()
            .filter(|field| field.ty.is_variable());
        let far_keys = FAR_BYTES / (layout.stride() + TEXT_BYTES * texts.count());
        Ok(Self {
            form,
            keys: RowArray::new(layout.stride(), allocator)?,
            layout,
            texts: Arena::new(allocator.clone()),
            other_texts: Arena::new(allocator.clone()),
            index,
            kind,
            sentinel,
            array_count: 1,
            rows: 0,
            array_from: usize::MAX,
            observed_range: KeyRange::EMPTY,
            far_keys,
            added: AcVec::new_in(allocator.clone()),
            few: FewKeys::new(allocator),
            is_filling: false,
            is_frugal: false,
            tier,
        })
    }

    /// The number of keys.
    pub fn len(&self) -> usize {
        self.keys.len()
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// The rows of the last batch of [`KeyMap::number`] that brought a new key, ascending:
    /// one for each number that it gave. The numbers ascend as well, but for keys whose
    /// hashes are equal.
    pub fn added(&self) -> &[u32] {
        &self.added
    }

    /// The key of each number: a row of [`KeyMap::layout`], which starts with the word.
    pub fn keys(&self) -> &RowArray {
        &self.keys
    }

    pub fn layout(&self) -> &RowLayout {
        &self.layout
    }

    pub fn form(&self) -> KeyForm {
        self.form
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.added.allocator()
    }

    /// Has the map be one of `count` that share the memory of the query, of which each takes
    /// at most `ahead` bytes for texts that are not there yet.
    pub fn share_limit(&mut self, count: usize, ahead: usize) {
        self.array_count = count.max(1);
        if let Index::Array(array) = &mut self.index {
            array.share_limit(self.array_count);
        }
        self.texts.limit_chunks(ahead);
    }

    /// As [`RowArray::grow_little`]: the map makes little room for keys ahead.
    pub fn grow_little(&mut self) {
        self.is_frugal = true;
        self.keys.grow_little();
    }

    /// Whether the map has room for `more` keys, but for their texts.
    pub fn has_room(&self, more: usize) -> bool {
        let keys = self.keys.len() + more;
        let has_index = match &self.index {
            Index::Array(_) => true,
            Index::Lines(lines) => lines.has_room(keys),
        };
        has_index && keys <= self.keys.capacity()
    }

    /// The most bytes that [`KeyMap::reserve`] takes.
    pub fn room_size(&self, keys: usize) -> usize {
        let index = match &self.index {
            Index::Array(_) => 0,
            Index::Lines(lines) => lines.size_for(keys),
        };
        keys * self.keys.stride() + index
    }

    /// The bytes of the keys and their texts.
    pub fn size(&self) -> usize {
        self.keys.len() * self.keys.stride() + self.texts.taken()
    }

    /// Whether the keys point at texts of the map.
    pub fn has_texts(&self) -> bool {
        self.texts.taken() > 0
    }

    /// Makes room for `keys` keys, those it has included, so that adding them moves nothing.
    /// An error leaves an empty map.
    pub fn reserve(&mut self, keys: usize) -> KernelResult<()> {
        let result = self
            .keys
            .reserve(keys)
            .and_then(|()| self.make_room(keys.saturating_sub(self.keys.len()), false));
        if result.is_err() {
            self.reset();
        }
        result
    }

    /// Writes the number of each row's key to `numbers`, after giving every new key one. A
    /// row whose key equals none, because of a NULL, gets [`NO_NUMBER`]. An error leaves an
    /// empty map.
    ///
    /// # Safety
    /// `batch` holds keys of the shape of the map, and the memory of its batch is still
    /// readable.
    pub unsafe fn number(
        &mut self,
        batch: &mut impl Keys,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        self.check(batch, numbers)?;
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.number_chunks(batch, numbers) };
        if result.is_err() {
            self.reset();
        }
        result
    }

    /// Writes the number of each of `integers` to `numbers` as [`KeyMap::number`] does, but without
    /// their words. Returns false when it does not have all of them in an array, or when it expects
    /// new ones, as the last batch brought some.
    pub fn find_integers(&self, integers: &[i32], numbers: &mut [u32]) -> bool {
        match &self.index {
            Index::Array(array) if self.added.is_empty() && self.form == KeyForm::Word32 => {
                dispatch(self.tier, FindIntegers { array, integers, numbers })
            }
            _ => false,
        }
    }

    /// Writes the number of each of `integers` to `numbers`, or [`NO_NUMBER`] for any absent or
    /// out-of-range integer, using the direct array without computing key words. Returns `false`
    /// when the map is not backed by an array for 32-bit words.
    pub fn find_integers_any(&self, integers: &[i32], numbers: &mut [u32]) -> bool {
        match &self.index {
            Index::Array(array) if self.form == KeyForm::Word32 => {
                dispatch(self.tier, FindIntegersAny { array, integers, numbers })
            }
            _ => false,
        }
    }

    /// Whether [`KeyMap::find_codes`] may find the keys of the next batch, once it learned them:
    /// not when they are too many, nor when [`KeyMap::find_integers`] finds them. No key is there
    /// before the first batch, which often is the only one.
    pub fn takes_codes(&self) -> bool {
        let is_few = (1..=MAX_CODES).contains(&self.len());
        is_few && self.form != KeyForm::Word32 && self.few.takes_codes()
    }

    /// Writes the number of each row's key to `numbers` as [`KeyMap::number`] does, but by its
    /// code alone. Returns false when it does not [know](KeyMap::learn_codes) all of them.
    pub fn find_codes(&mut self, codes: &KeyCodes, numbers: &mut [u32]) -> bool {
        let is_found = self.few.find(codes, numbers);
        if is_found {
            self.added.clear();
        }
        is_found
    }

    /// Remembers the codes of a batch, whose rows have the keys `numbers`, unless they are too
    /// many. Returns whether some text was too long to be known by its code.
    pub fn learn_codes(&mut self, codes: &KeyCodes, numbers: &[u32]) -> KernelResult<bool> {
        self.few.learn(codes, numbers)
    }

    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn number_chunks(
        &mut self,
        batch: &mut impl Keys,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        // an array finds a key faster than a run, but it does not add one faster
        let is_adding = !self.added.is_empty() || matches!(self.index, Index::Lines(_));
        self.added.clear();
        let reach = self.cover(batch)?;
        let mut has_runs = is_adding && batch.unequal().is_none();
        let mut is_prepared = self.kind == IndexKind::Pair;
        if is_prepared {
            self.prepare(batch)?;
        }
        let (mut open, mut starts, mut keys) = (Open::new(), Starts::new(), None);
        for (at, tickets) in numbers.chunks_mut(CHUNK).enumerate() {
            let rows = tickets.len();
            if has_runs {
                let keys = match self.kind {
                    IndexKind::Pair => Told::Pairs(pairs_of(batch, at)?),
                    _ => Told::Words(words_of(batch, at)?),
                };
                starts.find(self.tier, keys, rows);
                has_runs = 2 * starts.rows().len() <= rows;
            }
            let searched = if has_runs { starts.rows().len() } else { rows };
            // a run of one hash may have many keys
            let is_exact = self.kind != IndexKind::Hash;
            self.make_room(if is_exact { searched } else { rows }, self.is_frugal)?;
            // the search of a run hashes its own, but not the look at keys with equal hashes
            if !is_prepared && (!has_runs || self.kind == IndexKind::Hash) {
                self.prepare(batch)?;
                is_prepared = true;
            }
            let mut chunk = Chunk::of(batch, at, tickets)?;
            let known = self.added.len();
            if has_runs {
                let keys = keys.get_or_insert_with(RunKeys::new);
                // SAFETY: forwarded to the caller.
                unsafe { self.number_runs(batch, reach, &mut chunk, &starts, keys) }?;
            } else {
                self.find_known(reach, &mut chunk, &mut open);
                if let Some(is_unequal) = batch.unequal() {
                    chunk.leave_out(is_unequal.get(chunk.first..).unwrap_or_default(), &mut open);
                }
                // SAFETY: forwarded to the caller.
                unsafe { self.add(batch, &mut chunk, &open, None) }?;
            }
            self.is_filling = 4 * (self.added.len() - known) >= 3 * searched;
            if self.kind == IndexKind::Hash {
                // SAFETY: forwarded to the caller.
                unsafe { self.add_differing(batch, &mut chunk, RowSet::ALL, known) }?;
            }
            chunk.end();
        }
        Ok(())
    }

    /// Finds or adds the keys of the runs that begin at the rows `starts` of a chunk, and sets the
    /// tickets of all its rows.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn number_runs(
        &mut self,
        batch: &impl Keys,
        reach: Reach,
        chunk: &mut Chunk,
        starts: &Starts,
        keys: &mut RunKeys,
    ) -> KernelResult<()> {
        let pairs = match self.kind {
            IndexKind::Pair => Some(pairs_of(batch, chunk.first / CHUNK)?),
            _ => None,
        };
        let has_hashes = self.form == KeyForm::Hash;
        let needs_hashes = !has_hashes && matches!(self.index, Index::Lines(_));
        keys.take(self.tier, chunk.words, pairs, needs_hashes, starts);
        let mut tickets = [0; CHUNK];
        let mut runs = Chunk {
            first: chunk.first,
            words: keys.words(),
            hashes: if has_hashes {
                keys.words()
            } else {
                keys.hashes()
            },
            pairs: keys.pairs(),
            tickets: tickets.get_mut(..starts.rows().len()).unwrap_or_default(),
        };
        let mut open = Open::new();
        self.find_known(reach, &mut runs, &mut open);
        // SAFETY: forwarded to the caller.
        unsafe { self.add(batch, &mut runs, &open, Some(starts.rows())) }?;
        starts.spread(&tickets, chunk.tickets);
        Ok(())
    }

    /// Writes the number of each row's key to `numbers`, or [`NO_NUMBER`] for a key that the
    /// map lacks or that equals none.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    pub unsafe fn find(&self, batch: &mut impl Keys, numbers: &mut [u32]) -> KernelResult<()> {
        self.check(batch, numbers)?;
        if self.is_empty() {
            numbers.fill(NO_NUMBER);
            return Ok(());
        }
        let reach = match &self.index {
            Index::Array(array) => dispatch(self.tier, FindReach { array, words: batch.words() }),
            Index::Lines(_) => Reach::Anywhere,
        };
        self.prepare(batch)?;
        let mut open = Open::new();
        for (at, tickets) in numbers.chunks_mut(CHUNK).enumerate() {
            let mut chunk = Chunk::of(batch, at, tickets)?;
            self.find_chunk::<false>(reach, &mut chunk, &mut open);
            if let Some(is_unequal) = batch.unequal() {
                chunk.leave_out(is_unequal.get(chunk.first..).unwrap_or_default(), &mut open);
            }
            if let Index::Lines(lines) = &self.index {
                if !open.rows().is_empty() {
                    let (chunk, open) = (&mut chunk, &open);
                    dispatch(self.tier, FindRest { lines, chunk, open });
                }
            }
            if self.kind == IndexKind::Hash {
                // SAFETY: forwarded to the caller.
                unsafe { self.find_differing(batch, &mut chunk) }?;
            }
            chunk.end();
        }
        Ok(())
    }

    /// Gives the keys that have [`NO_NUMBER`] in `numbers` one, those that others have not added
    /// since [`KeyMap::find`] wrote it. All rows have a key that equals itself. An error leaves
    /// an empty map.
    ///
    /// # Safety
    /// As for [`KeyMap::number`]. The other numbers are those of the map.
    pub unsafe fn number_missing(
        &mut self,
        batch: &mut impl Keys,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        self.check(batch, numbers)?;
        // SAFETY: forwarded to the caller.
        let result = unsafe { self.number_open(batch, numbers) };
        if result.is_err() {
            self.reset();
        }
        result
    }

    /// # Safety
    /// As for [`KeyMap::number_missing`].
    unsafe fn number_open(
        &mut self,
        batch: &mut impl Keys,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        self.added.clear();
        self.cover(batch)?;
        self.prepare(batch)?;
        for (at, tickets) in numbers.chunks_mut(CHUNK).enumerate() {
            let mut open = Open::new();
            for (row, &number) in (0..).zip(tickets.iter()) {
                open.put(row, number == NO_NUMBER);
            }
            if open.rows().is_empty() {
                continue;
            }
            let mut chunk = Chunk::of(batch, at, tickets)?;
            chunk.begin();
            self.make_room(open.rows().len(), self.is_frugal)?;
            let known = self.added.len();
            // SAFETY: forwarded to the caller, in both calls.
            unsafe {
                self.add(batch, &mut chunk, &open, None)?;
                if self.kind == IndexKind::Hash {
                    self.add_differing(batch, &mut chunk, RowSet::of(open.rows()), known)?;
                }
            }
            chunk.end();
        }
        Ok(())
    }

    /// Drops the keys whose flag in `is_kept`, which has one for each number, is not set.
    /// The others get new numbers in the order of their old ones. An error leaves an empty
    /// map.
    pub fn retain(&mut self, is_kept: &[bool]) -> KernelResult<()> {
        if is_kept.len() != self.len() {
            return Err(KernelError::invalid(format!(
                "{} flags for {} keys",
                is_kept.len(),
                self.len()
            )));
        }
        if let Index::Array(array) = &mut self.index {
            array.forget(self.form, &self.keys);
        }
        self.added.clear();
        self.few.forget();
        self.keys.retain(is_kept);
        let result = self.move_texts().and_then(|()| match &mut self.index {
            Index::Array(array) => {
                array.put_all(self.form, &self.keys);
                Ok(())
            }
            Index::Lines(lines) => lines.rebuild(&self.keys, 0, self.tier, self.added.allocator()),
        });
        if result.is_err() {
            self.reset();
        }
        result
    }

    /// Drops all keys, for about as many others, and keeps the memory.
    pub fn clear(&mut self) {
        self.clear_keys();
        self.clear_texts();
    }

    /// Drops all keys as [`KeyMap::clear`] does, but not their texts: copies of the keys may point
    /// at them, until [`KeyMap::clear_texts`].
    pub fn clear_keys(&mut self) {
        self.forget_keys();
        self.drop_keys();
    }

    /// Drops the texts of the keys that the map had. It has none.
    pub fn clear_texts(&mut self) {
        debug_assert!(self.is_empty());
        self.texts.clear();
        self.other_texts.clear();
    }

    /// Where the map keeps the texts of its keys, for copies of others that last as long.
    pub fn texts(&mut self) -> &mut Arena {
        &mut self.texts
    }

    /// Takes the keys, which are all it has, out of the index.
    fn forget_keys(&mut self) {
        match &mut self.index {
            Index::Array(array) => array.forget(self.form, &self.keys),
            Index::Lines(lines) => lines.forget(&self.keys, self.tier),
        }
    }

    /// Whether the map currently uses an integer array index.
    pub fn is_array(&self) -> bool {
        matches!(self.index, Index::Array(_))
    }

    /// Returns a read-only view of the backing dense integer [`Array`] without scanning or
    /// trimming empty edge slots, or `None` when the map uses hash lines.
    #[inline(always)]
    pub(crate) fn array_view_raw(&self) -> Option<ArrayView<'_>> {
        match &self.index {
            Index::Array(array) => Some(array.view()),
            Index::Lines(_) => None,
        }
    }

    /// Returns a read-only view of the backing dense integer [`Array`] trimmed to its exact
    /// occupied non-sentinel key range along with its `(lo, hi)` offsets into the raw ticket
    /// array, or `None` when the map uses hash lines.
    pub(crate) fn array_view_trimmed(&self) -> Option<(ArrayView<'_>, usize, usize)> {
        match &self.index {
            Index::Array(array) => {
                let mut view = array.view();
                let (lo, hi) = if !view.tickets.is_empty() {
                    if let Some(lo) = view.tickets.iter().position(|&t| t != 0) {
                        let hi = view.tickets.iter().rposition(|&t| t != 0).unwrap_or(lo) + 1;
                        view.tickets = &view.tickets[lo..hi];
                        view.first = view.first.wrapping_add(lo as i64);
                        (lo, hi)
                    } else {
                        view.tickets = &[];
                        (0, 0)
                    }
                } else {
                    (0, 0)
                };
                Some((view, lo, hi))
            }
            Index::Lines(_) => None,
        }
    }

    /// Whether the map currently stores 16-byte key pairs directly in its hash lines.
    #[inline(always)]
    pub fn is_pair_index(&self) -> bool {
        self.kind == IndexKind::Pair
    }

    /// Whether the map uses an integer array or has observed an integer range that will switch to
    /// an array once `estimated_keys` keys are present.
    pub fn is_array_candidate(&self, estimated_keys: usize) -> bool {
        if self.is_array() {
            return true;
        }
        if self.sentinel.is_none() || self.array_from == usize::MAX {
            return false;
        }
        !self.observed_range.is_empty()
            && array::fits_dense(
                self.observed_range.distance(),
                estimated_keys.max(self.keys.len()),
                self.form,
                self.array_count,
                self.added.allocator(),
            )
    }

    /// The keys by number, and their texts, leaving an empty map whose index stays allocated.
    pub fn take_with_texts(&mut self) -> KernelResult<(RowArray, Arena)> {
        let texts = std::mem::replace(&mut self.texts, Arena::new(self.added.allocator().clone()));
        let keys = self.take()?;
        Ok((keys, texts))
    }

    /// Hands over the keys by number, whose texts are not the map's, as with
    /// [`StoredKeys`](crate::kernel::key_columns::StoredKeys), putting `replacement` in their
    /// place. The map is empty then, and keeps the memory of its index.
    pub fn take_with(&mut self, mut replacement: RowArray) -> KernelResult<RowArray> {
        debug_assert!(!self.has_texts());
        debug_assert_eq!(replacement.stride(), self.keys.stride());
        replacement.clear();
        self.forget_keys();
        let keys = std::mem::replace(&mut self.keys, replacement);
        self.drop_keys();
        self.clear_texts();
        Ok(keys)
    }

    /// Hands over the keys by number, whose texts are not the map's, as with
    /// [`StoredKeys`](crate::kernel::key_columns::StoredKeys). The map is empty then, and keeps
    /// the memory of its index.
    pub fn take(&mut self) -> KernelResult<RowArray> {
        let empty = RowArray::new(self.keys.stride(), self.added.allocator())?;
        self.take_with(empty)
    }

    /// Frees the memory that only batches need, for a map that waits for its next one.
    pub fn rest(&mut self) {
        self.added = AcVec::new_in(self.added.allocator().clone());
    }

    /// Has the index of the map, which has no key, begin with no more lines than `keys` keys take,
    /// however many it had before: the next ones find it in the caches.
    pub fn shrink_index(&mut self, keys: usize) {
        debug_assert!(self.is_empty());
        self.kind = IndexKind::of(self.form, &self.layout);
        if let Index::Lines(lines) = &mut self.index {
            lines.shrink(self.kind.held(), keys);
        }
    }

    /// The keys by number, and their texts.
    pub fn into_keys(self) -> (RowArray, Arena) {
        (self.keys, self.texts)
    }

    /// Frees the index: until the next [`Renew::renew`] no one looks for a key.
    pub fn free_index(&mut self) {
        let all = &mut Excess::new(usize::MAX);
        match &mut self.index {
            Index::Array(array) => array.renew(all),
            Index::Lines(lines) => lines.renew(self.kind.held(), all),
        }
    }

    /// Frees the keys and the index as [`KeyMap::free_index`] does, but not the texts of the keys.
    pub fn free_keys(&mut self) {
        self.free_index();
        self.keys.renew(&mut Excess::new(usize::MAX));
    }

    /// Drops all keys when the index may have others than the map.
    fn reset(&mut self) {
        match &mut self.index {
            Index::Array(array) => array.reset(),
            Index::Lines(lines) => lines.reset(),
        }
        self.drop_keys();
        self.clear_texts();
    }

    fn drop_keys(&mut self) {
        self.keys.clear();
        self.added.clear();
        self.few.forget();
        self.observed_range = KeyRange::EMPTY;
    }

    fn check(&self, batch: &KeyWords, numbers: &[u32]) -> KernelResult<()> {
        if numbers.len() != batch.rows() || batch.form() != self.form {
            return Err(KernelError::invalid(format!(
                "{} numbers of {:?} keys for {} rows of {:?} keys",
                numbers.len(),
                self.form,
                batch.rows(),
                batch.form()
            )));
        }
        if self.len() + batch.rows() >= NO_NUMBER as usize {
            return Err(KernelError::query("too many distinct keys"));
        }
        Ok(())
    }

    /// Makes what the index needs of the keys of `batch`.
    fn prepare(&self, batch: &mut impl Keys) -> KernelResult<()> {
        if matches!(self.index, Index::Lines(_)) {
            batch.hash(self.tier)?;
        }
        match self.kind {
            IndexKind::Pair => batch.read_pairs(&self.layout, self.tier),
            _ => Ok(()),
        }
    }

    /// An array without a key.
    fn new_array(&self, sentinel: i64) -> Array {
        let mut array = Array::new(sentinel, self.added.allocator());
        array.share_limit(self.array_count);
        array
    }

    /// Moves the keys from lines to an array, if so many rows looked for one that it pays.
    fn begin_array(&mut self) -> KernelResult<()> {
        self.array_from = usize::MAX;
        let Some(sentinel) = self.sentinel else {
            return Ok(());
        };
        let mut array = self.new_array(sentinel);
        let range = array.range_of(self.form, &self.keys);
        self.observed_range = self.observed_range.merge(range);
        // with rows for an array twice as long, so that the next keys do not send these back
        match array.cover(
            range,
            true,
            self.keys.len(),
            self.rows / 2,
            self.form,
            self.added.allocator(),
        ) {
            Ok(None) => {
                array.put_all(self.form, &self.keys);
                self.index = Index::Array(array);
            }
            Ok(Some(rows)) => self.array_from = rows.saturating_mul(2),
            // the lines have all keys as well
            Err(error) if error.is_out_of_memory() => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// Makes the array cover the keys of `batch`, or gives it up for lines, as long as it takes too
    /// much for the rows that look for a key or for good.
    fn cover(&mut self, batch: &KeyWords) -> KernelResult<Reach> {
        self.rows += batch.rows();
        if self.rows >= self.array_from {
            self.begin_array()?;
        }
        let Index::Array(array) = &mut self.index else {
            return Ok(Reach::Anywhere);
        };
        let reach = dispatch(self.tier, FindReach { array, words: batch.words() });
        if reach != Reach::Anywhere {
            return Ok(reach);
        }
        let allocator = self.added.allocator();
        let mut range = KeyRange::EMPTY;
        let fold = FoldRange {
            words: batch.chunks(),
            rows: batch.rows(),
            sentinel: array.sentinel(),
            limit: array.most(allocator),
            range: &mut range,
        };
        dispatch(self.tier, fold);
        self.observed_range = self.observed_range.merge(range);
        let is_empty = self.keys.is_empty();
        let Some(rows) = array.cover(
            range,
            is_empty,
            self.keys.len(),
            self.rows,
            self.form,
            allocator,
        )?
        else {
            return Ok(Reach::InsideOrNull);
        };
        // more than twice as many as yet, so all tries together cost less than the rows
        self.array_from = rows.saturating_mul(2);
        let mut lines = Lines::new(self.form, Held::Word, allocator)?;
        lines.rebuild(&self.keys, batch.rows(), self.tier, allocator)?;
        self.index = Index::Lines(lines);
        Ok(Reach::Anywhere)
    }

    /// Makes room for `more` keys: with no memory as long as there are free places, when
    /// `is_frugal` or when more lines would leave less than as much again of the memory of the
    /// query. In the last case the lines hold no more than tags from then on. An array has room
    /// already.
    fn make_room(&mut self, more: usize, is_frugal: bool) -> KernelResult<()> {
        let keys = self.keys.len() + more;
        match &mut self.index {
            Index::Lines(lines) if !lines.has_room(keys) => {
                let allocator = self.added.allocator();
                let is_scarce = !allocator.has_room(
                    lines
                        .size_for(keys)
                        .saturating_mul(2)
                        .saturating_mul(self.array_count),
                );
                if (is_frugal || is_scarce) && lines.squeeze(keys) {
                    return Ok(());
                }
                if is_scarce && self.form != KeyForm::Word32 {
                    lines.hold_tags();
                    self.kind = IndexKind::Hash;
                    self.array_from = usize::MAX;
                }
                match lines.rebuild(&self.keys, more, self.tier, allocator) {
                    // slower searches rather than a query that fails for want of a larger table
                    Err(error) if error.is_out_of_memory() && lines.squeeze(keys) => Ok(()),
                    built => built,
                }
            }
            _ => Ok(()),
        }
    }

    /// Finds the tickets of a chunk, but for the rows it leaves `open`, see [`FindInArray`]
    /// and [`FindInLines`].
    fn find_chunk<const ADDS: bool>(&self, reach: Reach, chunk: &mut Chunk, open: &mut Open) {
        match &self.index {
            Index::Array(array) => dispatch(self.tier, FindInArray { array, reach, chunk, open }),
            Index::Lines(lines) => dispatch(self.tier, FindInLines::<ADDS> { lines, chunk, open }),
        }
    }

    /// Finds the tickets of a chunk as [`KeyMap::find_chunk`] does, or leaves all its rows `open`
    /// when most of them have a new key: [`KeyMap::add`] looks for each key as well.
    fn find_known(&self, reach: Reach, chunk: &mut Chunk, open: &mut Open) {
        if !self.is_filling {
            return self.find_chunk::<true>(reach, chunk, open);
        }
        (open.rows, open.len) = (ALL_ROWS, chunk.tickets.len());
        if let Index::Lines(lines) = &self.index {
            lines.prefetch(chunk.hashes.get(..open.len).unwrap_or_default());
        }
    }

    /// Finds or adds the keys of the `open` rows. In an index by hash a key passes for the first
    /// one with its hash, see [`KeyMap::add_differing`]. The rows are places in `starts`, the rows
    /// of the chunk that are searched, if not all are.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn add(
        &mut self,
        batch: &impl Keys,
        chunk: &mut Chunk,
        open: &Open,
        starts: Option<&[u32]>,
    ) -> KernelResult<()> {
        if open.rows().is_empty() {
            return Ok(());
        }
        let (known, next) = (self.added.len(), self.keys.len() as u32);
        let mut new = Open::new();
        match &mut self.index {
            Index::Array(array) => array.add(chunk, open, next, &mut new),
            Index::Lines(lines) => {
                let task = AddToLines { lines, chunk, open, next, new: &mut new };
                dispatch(self.tier, task)
            }
        }
        let first = chunk.first as u32;
        self.added.resize(known + new.rows().len(), 0)?;
        let added = self.added.get_mut(known..).unwrap_or_default();
        let added = added.iter_mut().zip(new.rows());
        match starts {
            None => added.for_each(|(added, row)| *added = first + row),
            Some(starts) => added.for_each(|(added, &at)| {
                *added = first + starts.get(at as usize).copied().unwrap_or(0);
            }),
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.write_keys(batch, known) }
    }

    /// Writes the keys of the rows `added[known..]` behind those the map has.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn write_keys(&mut self, batch: &impl Keys, known: usize) -> KernelResult<()> {
        let added = self.added.get(known..).unwrap_or_default();
        let first = self.keys.len();
        self.keys.extend(added.len())?;
        let mut rows = [0; CHUNK];
        for (at, added) in added.chunks(CHUNK).enumerate() {
            let rows = rows.get_mut(..added.len()).unwrap_or_default();
            for (row, number) in rows.iter_mut().zip(first + at * CHUNK..) {
                *row = self.keys.row(number);
            }
            // SAFETY: the rows are the new ones; the rest is forwarded to the caller.
            unsafe { batch.store(&self.layout, added, rows, Some(&mut self.texts)) }?;
        }
        Ok(())
    }

    /// Those of the rows `among` a chunk whose key differs from the one that their ticket names.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn differing(
        &self,
        batch: &impl Keys,
        chunk: &Chunk,
        among: RowSet,
    ) -> KernelResult<Open> {
        let mut differing = Open::new();
        let (mut rows, mut keys) = ([0; CHUNK], [0; CHUNK]);
        let list = ListKeys {
            first: chunk.first,
            tickets: chunk.tickets,
            among,
            start: self.keys.row(0),
            stride: self.keys.stride(),
            rows: &mut rows,
            keys: &mut keys,
        };
        let len = dispatch(self.tier, list);
        let rows = rows.get(..len).unwrap_or_default();
        let keys = keys.get(..len).unwrap_or_default();
        let mut is_equal = [true; CHUNK];
        let is_equal = is_equal.get_mut(..len).unwrap_or_default();
        // SAFETY: the rows are keys of the map; the rest is forwarded to the caller.
        unsafe { self.compare(batch, rows, keys, is_equal) }?;
        // most of the time there is none
        if !is_equal.iter().fold(true, |all, &is_equal| all & is_equal) {
            for (&row, &mut is_equal) in rows.iter().zip(is_equal) {
                differing.put(row - chunk.first as u32, !is_equal);
            }
        }
        Ok(differing)
    }

    /// Clears `is_equal[i]` where the key of the row `at[i]` of the batch differs from the one
    /// at `keys[i]`.
    ///
    /// # Safety
    /// As for [`KeyMap::number`], and `keys` are those of the map.
    unsafe fn compare(
        &self,
        batch: &impl Keys,
        at: &[u32],
        keys: &[u64],
        is_equal: &mut [bool],
    ) -> KernelResult<()> {
        if self.form == KeyForm::Hash {
            // SAFETY: forwarded to the caller, in both calls.
            return unsafe {
                if self.keys.len() > self.far_keys {
                    keys.iter().for_each(|&key| prefetch_read(key as *const u8));
                    batch.compare_far(&self.layout, self.tier, at, keys, is_equal)
                } else {
                    batch.compare(&self.layout, self.tier, at, keys, is_equal)
                }
            };
        }
        let words = batch.words();
        with_word!(self.form, W => {
            for ((&at, &key), is_equal) in at.iter().zip(keys).zip(is_equal) {
                let word = words.get(at as usize).copied().unwrap_or_default();
                // SAFETY: the row of a key starts with its word.
                *is_equal = W::of(word) == unsafe { W::read(key) };
            }
        });
        Ok(())
    }

    /// Searches the key of `row`, which is not the first one with its hash.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    #[cold]
    unsafe fn search(
        &self,
        lines: &Lines,
        batch: &impl Keys,
        chunk: &Chunk,
        row: u32,
    ) -> KernelResult<Met> {
        lines.search(chunk.hash(row), |number| {
            let mut is_equal = [true];
            let (row, key) = (chunk.first as u32 + row, self.keys.row(number as usize));
            // SAFETY: the row is a key of the map; the rest is forwarded to the caller.
            unsafe { self.compare(batch, &[row], &[key], &mut is_equal) }?;
            Ok(is_equal[0])
        })
    }

    /// Finds the keys that only share their hash with the one their ticket names.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn find_differing(&self, batch: &impl Keys, chunk: &mut Chunk) -> KernelResult<()> {
        let Index::Lines(lines) = &self.index else {
            return Ok(());
        };
        // SAFETY: forwarded to the caller, in both calls.
        let differing = unsafe { self.differing(batch, chunk, RowSet::ALL) }?;
        for &row in differing.rows() {
            let number = match unsafe { self.search(lines, batch, chunk, row) }? {
                Met::Number(number) => number,
                Met::Free(_) => NO_NUMBER,
            };
            chunk.set(row, number);
        }
        Ok(())
    }

    /// Finds or adds the keys of the rows `among` a chunk, but for those of `added[known..]`, that
    /// only share their hash with the one their ticket names.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    unsafe fn add_differing(
        &mut self,
        batch: &impl Keys,
        chunk: &mut Chunk,
        mut among: RowSet,
        known: usize,
    ) -> KernelResult<()> {
        let new = self.added.get(known..).unwrap_or_default();
        if new.len() == chunk.tickets.len() {
            return Ok(());
        }
        for &row in new {
            among.remove(row.wrapping_sub(chunk.first as u32));
        }
        // SAFETY: forwarded to the caller, in all calls.
        let differing = unsafe { self.differing(batch, chunk, among) }?;
        let known = self.added.len();
        for &row in differing.rows() {
            let Index::Lines(lines) = &self.index else {
                break;
            };
            let met = unsafe { self.search(lines, batch, chunk, row) }?;
            let number = match met {
                Met::Number(number) => number,
                Met::Free(place) => {
                    let number = self.keys.len() as u32;
                    if let Index::Lines(lines) = &mut self.index {
                        lines.take(place, chunk.hash(row), number);
                    }
                    self.added.push(chunk.first as u32 + row)?;
                    unsafe { self.write_keys(batch, self.added.len() - 1) }?;
                    number
                }
            };
            chunk.set(row, number);
        }
        if self.added.len() > known {
            self.added.sort_unstable();
        }
        Ok(())
    }

    /// Copies the texts of the keys that the last batch added to the map, for a batch of
    /// [`StoredKeys`](crate::kernel::key_columns::StoredKeys), at whose texts the map points.
    pub fn keep_added(&mut self) -> KernelResult<()> {
        if !self.layout.has_texts() {
            return Ok(());
        }
        let known = self.keys.len() - self.added.len();
        for number in known..self.keys.len() {
            // SAFETY: the caller's texts are still there.
            unsafe {
                self.layout
                    .copy_texts(self.keys.row(number), &mut self.texts)
            }?;
        }
        Ok(())
    }

    /// Copies the texts of the keys together, so that those of dropped keys take no memory.
    fn move_texts(&mut self) -> KernelResult<()> {
        for number in 0..self.keys.len() {
            let (row, texts) = (self.keys.row(number), &mut self.other_texts);
            // SAFETY: the map owns the rows of its keys and their texts.
            unsafe { self.layout.copy_texts(row, texts) }?;
        }
        std::mem::swap(&mut self.texts, &mut self.other_texts);
        self.other_texts.clear();
        Ok(())
    }
}
