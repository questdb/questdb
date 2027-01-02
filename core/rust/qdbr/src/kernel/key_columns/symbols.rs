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

//! The keys of SYMBOL columns whose two sides have a dictionary each.
//!
//! A [`Translation`] gives each key of a batch the key that its text has in the other
//! dictionary. It looks a key up once, by its text, and the drivers of a plan share what they
//! found, see [`Translator`]. So a query hashes each text once, and reads one number per row.
//!
//! With many symbols the lookups take most of the time, as nearly each of their steps misses the
//! caches: the place of the text and the text, a slot of the index, and the place and the
//! text of the key in it. That is why they run for a [`GROUP`] of keys at a time, where each
//! step asks for the memory of the next one, for all keys, before it reads any of it.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::dictionary::{Interner, GROUP, NULL_KEY};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::symbols::{Symbols, NO_GENERATION};
use crate::kernel::expr::view::{Encoding, Utf16};
use crate::kernel::held::shared;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::Block;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::symbol_map::SymbolMap;
use crate::kernel::text_words::{equal_texts, hash_text, Lengths};
use crate::kernel::BATCH_ROWS;
use std::hint::select_unpredictable;
use std::ops::{Deref, RangeInclusive};
use std::slice;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

/// The least places of a [`Known`] when not every key has one, and the part of the
/// memory limit of the query that they take at most.
const MIN_PLACES: usize = 1 << 10;
const LIMIT_SHARE: usize = 64;
/// The key of a text that the right side of a join lacks, which no row there has.
const MISSING: i32 = -1;
/// The mark of a key that no row had yet.
const UNKNOWN: i32 = -2;

/// Calls `$run::<SIZE, COUNT>` with the words that cover most of the `$texts`, which may be NULL.
macro_rules! by_words {
    ($texts:expr, $run:ident $args:tt) => {{
        let mut lengths = Lengths::NONE;
        $texts.iter().flatten().for_each(|text| lengths.add(text.len()));
        match lengths {
            Lengths { shortest: 8.., longest: ..=16 } => $run::<8, 2> $args,
            Lengths { longest: ..=8, .. } => $run::<4, 2> $args,
            Lengths { longest: ..=16, .. } => $run::<4, 4> $args,
            _ => $run::<8, 4> $args,
        }
    }};
}

/// Lookup for the build side's SYMBOL key dictionary: either a compact in-memory hash index over
/// the build's seen symbols, or the table's pre-built on-disk [`SymbolMap`] when large.
pub enum BuildSymbols {
    Indexed(SymbolIndex),
    Mapped(SymbolMap),
}

impl BuildSymbols {
    pub fn symbols(&self) -> &Symbols {
        match self {
            Self::Indexed(index) => index.symbols(),
            Self::Mapped(map) => map.symbols(),
        }
    }

    pub fn index(&self) -> Option<&SymbolIndex> {
        match self {
            Self::Indexed(index) => Some(index),
            Self::Mapped(_) => None,
        }
    }

    /// Number of distinct non-NULL symbols known to the build side.
    pub fn key_count(&self) -> usize {
        match self {
            Self::Indexed(index) => index.key_count(),
            Self::Mapped(map) => map.symbols().count() as usize,
        }
    }

    /// Visits every distinct non-NULL build symbol key.
    pub fn for_each_key(&self, mut f: impl FnMut(u32)) {
        match self {
            Self::Indexed(index) => index.for_each_key(f),
            Self::Mapped(map) => {
                for key in 0..map.symbols().count() {
                    f(key);
                }
            }
        }
    }

    pub fn find_all(&self, texts: &[Option<&[u8]>], keys: &mut [i32]) -> KernelResult<()> {
        match self {
            Self::Indexed(index) => index.find_all(texts, keys),
            Self::Mapped(map) => map.find_all(texts, keys, MISSING),
        }
    }

    /// Writes the key in the build side's dictionary of each of at most [`GROUP`] keys of `own`:
    /// a negative one where no build row has the text, and [`NULL_KEY`] for NULL.
    ///
    /// # Safety
    /// The memory of both dictionaries holds what their descriptors say.
    pub unsafe fn translate(
        &self,
        own: &Symbols,
        own_keys: &[u32],
        keys: &mut [i32],
    ) -> KernelResult<()> {
        let mut texts = [None; GROUP];
        let texts = &mut texts[..own_keys.len()];
        // SAFETY: forwarded to the caller.
        unsafe { own.units_of(own_keys, texts) }?;
        self.find_all(texts, keys)
    }
}

/// The dictionary that the keys of SYMBOL columns refer to, for each key column.
pub enum SymbolKeys<'a> {
    /// That of the batch: all batches of the kernel have the same.
    Own,
    /// That of the build side of a join, which holds no text twice
    /// ([`Symbols::is_unique`]). `None` for a column whose keys stay.
    Indexed(&'a [Option<Translator<BuildSymbols>>]),
    /// That of a table whose frames a join reads in place. `None` for a column whose keys stay.
    Mapped(&'a [Option<Translator<SymbolMap>>]),
    /// One that the drivers make of the texts they meet, for inputs with a dictionary
    /// each. `None` for a column whose keys stay.
    Interned(&'a mut [Option<Interner>]),
}

/// The keys of one SYMBOL column in another dictionary, as one driver reads them.
pub struct Translation {
    /// What is known of the dictionary of the last batch whose keys needed it.
    known: Option<Arc<Known, QdbAllocator>>,
    /// The keys of the batch in the other dictionary, unless both are the same.
    keys: AcVec<i32>,
    is_applied: bool,
    /// The rows of the batch whose keys no row had before.
    unknown: AcVec<u32>,
}

/// The dictionary `T` of one side of a join, by text, and the keys that it has for those of the
/// other side: all drivers that look for them share what one of them found.
pub struct Translator<T> {
    to: T,
    /// A table for each dictionary that a batch had, the largest one that a driver asked for.
    known: Mutex<AcVec<Arc<Known, QdbAllocator>>>,
}

/// See [`Symbols::name`].
pub type Name = (u64, i64, i64);

/// The names of a dictionary, and of the one its keys translate to.
type Pair = [Name; 2];

/// The keys of one dictionary in another one, as far as rows had them. Any number of threads
/// read and add them at once, without a lock: whoever looks a key up finds the same.
struct Known {
    of: Pair,
    /// A place for each key that a row had, by the low bits of the key: the key plus 1, and the
    /// other dictionary's key in the lower half. An unused place is 0, and its memory is not
    /// touched. Their number is a power of 2. Two keys share a place when the query has too
    /// little memory for one each: then the last one has it.
    places: Block,
}

/// The keys of the build side's dictionary that its rows have, by text.
///
/// Any number of threads fill it at once, without a lock: no two keys have the same text, so
/// a key takes the first free slot that it finds, whatever the others hold.
pub struct SymbolIndex {
    symbols: Symbols,
    /// The slots of open addressing, at most two thirds full: a key plus one, or 0, in the bits
    /// that the largest key needs, and above them as many of the hash of its text as there is
    /// room for. A search that meets another key reads none of its text.
    slots: Block,
    /// The number of slots, a power of 2, less one.
    last: usize,
    /// The bits of a slot that hold the key.
    key_mask: u32,
    /// Number of occupied slots; capped strictly below `last + 1` so at least one empty `0` slot
    /// always terminates linear probing.
    occupied: AtomicUsize,
}

impl Renew for Translation {
    fn renew(&mut self, excess: &mut Excess) {
        // the table of a [`Translator`] goes with the execution whose memory it is in
        let own = self.keys.allocator();
        let known = self.known.take();
        let known = known.filter(|known| Arc::allocator(known).shares_accounts(own));
        self.known = known.and_then(|known| Known::renewed(known, excess));
        self.keys.renew(excess);
        self.unknown.renew(excess);
        self.is_applied = false;
    }
}

impl Translation {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            known: None,
            keys: AcVec::new_in(allocator.clone()),
            is_applied: false,
            unknown: AcVec::new_in(allocator.clone()),
        }
    }

    /// Forgets the keys it knows, before the first batch that probes another table.
    pub fn forget(&mut self) {
        self.known = None;
    }

    /// Begins a batch, whose keys stay as they are until [`Translation::read`].
    pub fn begin(&mut self) {
        self.is_applied = false;
    }

    /// The keys of the batch in the other dictionary, or `None` when they stay.
    pub fn keys(&self) -> Option<&[u32]> {
        self.is_applied.then(|| as_words(&self.keys))
    }

    /// Marks the rows whose text the other dictionary lacks, and returns whether there are any.
    pub fn mark_missing(&self, is_missing: &mut [bool], tier: Tier) -> bool {
        dispatch(tier, MarkMissing { keys: &self.keys, is_missing })
    }

    /// Translates `keys`, those of the key column `at` in the dictionary `own`, to that of
    /// `symbols`, unless both are the same. Returns whether that one may lack some.
    ///
    /// # Safety
    /// `own` is the dictionary of the current batch.
    pub unsafe fn read(
        &mut self,
        at: usize,
        keys: &[u32],
        own: &Symbols,
        symbols: &mut SymbolKeys,
    ) -> KernelResult<bool> {
        // SAFETY: forwarded to the caller, and the texts are those of `own`, in every arm.
        unsafe {
            match symbols {
                SymbolKeys::Own => {}
                SymbolKeys::Indexed(indexes) => {
                    if let Some(Some(index)) = indexes.get(at) {
                        let known = |former, of, places| index.known(former, of, places);
                        let find =
                            |texts: &[Option<&[u8]>], keys: &mut [i32]| index.find_all(texts, keys);
                        self.apply(keys, own, index.symbols(), known, find)?;
                    }
                }
                SymbolKeys::Mapped(maps) => {
                    if let Some(Some(map)) = maps.get(at) {
                        let known = |former, of, places| map.known(former, of, places);
                        let find = |texts: &[Option<&[u8]>], keys: &mut [i32]| {
                            map.find_all(texts, keys, MISSING)
                        };
                        self.apply(keys, own, map.symbols(), known, find)?;
                        return Ok(self.is_applied);
                    }
                }
                SymbolKeys::Interned(interners) => {
                    if let Some(Some(interner)) = interners.get_mut(at) {
                        let to = &Symbols::of(interner.dictionary());
                        let allocator = self.keys.allocator().clone();
                        let known =
                            |former, of, places| Known::after(former, of, places, &allocator);
                        let find = |texts: &[Option<&[u8]>], keys: &mut [i32]| {
                            interner.intern_all(texts, keys)
                        };
                        self.apply(keys, own, to, known, find)?;
                    }
                }
            }
        }
        Ok(false)
    }

    /// Translates the keys of a batch from the dictionary `own` to that of `to`, unless
    /// they are the same. `known` finds the table of two dictionaries, given that of the batch
    /// before and the places it needs at least, and `find` tells the keys that at most [`GROUP`]
    /// texts have in `to`: [`NULL_KEY`] for NULL.
    ///
    /// # Safety
    /// `own` is the dictionary of the current batch.
    unsafe fn apply(
        &mut self,
        keys: &[u32],
        own: &Symbols,
        to: &Symbols,
        known: impl FnOnce(
            Option<Arc<Known, QdbAllocator>>,
            Pair,
            usize,
        ) -> KernelResult<Arc<Known, QdbAllocator>>,
        mut find: impl FnMut(&[Option<&[u8]>], &mut [i32]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        if own.has_name_of(to) {
            return Ok(());
        }
        let of = [own, to].map(Symbols::name);
        let allocator = self.keys.allocator();
        let count = own.count() as usize;
        let former = self.known.take();
        let known = if own.is_stable() {
            let places = Known::places_for(count, allocator);
            match former {
                Some(former) if former.is_of(of) && former.places().0.len() >= places => former,
                former => known(former, of, places)?,
            }
        } else {
            // the next batch may have other texts
            let places = Known::places_for(count.min(2 * BATCH_ROWS), allocator);
            Known::after(former, of, places, allocator)?
        };
        self.is_applied = true;
        self.keys.resize(keys.len(), 0)?;
        let mut has_unknown = false;
        for (found, &key) in self.keys.iter_mut().zip(keys) {
            *found = known.look(key, own.count());
            has_unknown |= *found == UNKNOWN;
        }
        if has_unknown {
            // SAFETY: forwarded to the caller.
            unsafe { self.find_unknown(keys, own, &known, &mut find) }?;
        }
        self.known = Some(known);
        Ok(())
    }

    /// Looks up the keys that are [`UNKNOWN`], see [`Translation::apply`].
    ///
    /// # Safety
    /// As for [`Translation::apply`].
    unsafe fn find_unknown(
        &mut self,
        keys: &[u32],
        own: &Symbols,
        known: &Known,
        find: &mut impl FnMut(&[Option<&[u8]>], &mut [i32]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let Self { keys: found, unknown, .. } = self;
        unknown.clear();
        unknown.reserve(keys.len())?;
        unknown.extend(
            (0..)
                .zip(&**found)
                .filter(|&(_, &key)| key == UNKNOWN)
                .map(|(row, _)| row),
        )?;
        let mut unknown = &**unknown;
        while !unknown.is_empty() {
            // the rows of a group have different keys, unless one of them comes for the first time
            let mut rows = [0; GROUP];
            let mut own_keys = [0; GROUP];
            let mut count = 0;
            let mut taken = 0;
            for &row in unknown {
                if count == GROUP {
                    break;
                }
                taken += 1;
                let key = keys[row as usize];
                // a row of a group before may have the key too
                let to = known.look(key, own.count());
                found[row as usize] = to;
                (rows[count], own_keys[count]) = (row, key);
                count += (to == UNKNOWN) as usize;
            }
            unknown = &unknown[taken..];
            let mut texts = [None; GROUP];
            let mut others = [0; GROUP];
            // SAFETY: forwarded to the caller.
            unsafe { own.units_of(&own_keys[..count], &mut texts[..count]) }?;
            find(&texts[..count], &mut others[..count])?;
            for ((&row, &key), &other) in rows[..count].iter().zip(&own_keys).zip(&others) {
                found[row as usize] = other;
                known.put(key, other);
            }
        }
        Ok(())
    }
}

fn as_words(keys: &[i32]) -> &[u32] {
    // SAFETY: the types have the same size, alignment and bit patterns.
    unsafe { slice::from_raw_parts(keys.as_ptr() as *const u32, keys.len()) }
}

/// Marks each key that is [`MISSING`].
struct MarkMissing<'a> {
    keys: &'a [i32],
    is_missing: &'a mut [bool],
}

impl SimdTask for MarkMissing<'_> {
    /// Whether any key is missing.
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> bool {
        let mut has_missing = false;
        for (&key, is_missing) in self.keys.iter().zip(self.is_missing) {
            *is_missing |= key == MISSING;
            has_missing |= key == MISSING;
        }
        has_missing
    }
}

impl Known {
    /// A table of `places` places for the dictionaries `of`, with what `former` knows, a table of
    /// the same ones.
    fn new(
        former: Option<&Self>,
        of: Pair,
        places: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Arc<Self, QdbAllocator>> {
        let places = Block::zeroed(places * size_of::<AtomicU64>(), allocator)?;
        let known = Self { of, places };
        let (places, last) = known.places();
        for place in former.iter().flat_map(|former| former.places().0) {
            let place = place.load(Ordering::Relaxed);
            if let Some(key) = (place >> 32).checked_sub(1) {
                places[key as usize & last].store(place, Ordering::Relaxed);
            }
        }
        shared(known, allocator)
    }

    /// A table of `places` places or more for the dictionaries `of`, when `former` has fewer or
    /// is of others: with what it knows of the same ones, or in its memory if that has room and
    /// no one else reads it.
    fn after(
        former: Option<Arc<Self, QdbAllocator>>,
        of: Pair,
        places: usize,
        allocator: &QdbAllocator,
    ) -> KernelResult<Arc<Self, QdbAllocator>> {
        let Some(mut former) = former else {
            return Self::new(None, of, places, allocator);
        };
        match Arc::get_mut(&mut former) {
            Some(own) if own.places().0.len() >= places => {
                own.of = of;
                // SAFETY: the block has this size.
                unsafe { own.places.ptr().write_bytes(0, own.places.size()) };
                Ok(former)
            }
            _ => {
                let same = Some(&*former).filter(|former| former.is_of(of));
                Self::new(same, of, places, allocator)
            }
        }
    }

    /// The memory of `former` for the next execution, unless others read it or it is `excess`.
    fn renewed(
        mut former: Arc<Self, QdbAllocator>,
        excess: &mut Excess,
    ) -> Option<Arc<Self, QdbAllocator>> {
        let own = Arc::get_mut(&mut former)?;
        own.of = [(0, 0, NO_GENERATION); 2];
        (!excess.takes(own.places.size())).then_some(former)
    }

    /// Whether it knows keys of the dictionaries `of`: texts without a generation may change.
    fn is_of(&self, of: Pair) -> bool {
        self.of == of
            && of
                .iter()
                .all(|&(.., generation)| generation != NO_GENERATION)
    }

    /// The number of places for the keys of a dictionary with `count` of them.
    fn places_for(count: usize, allocator: &QdbAllocator) -> usize {
        let most = allocator.query_limit().map_or(usize::MAX, |limit| {
            (limit / LIMIT_SHARE / size_of::<AtomicU64>()).max(MIN_PLACES)
        });
        count.min(most).next_power_of_two()
    }

    /// The key in the other dictionary of `key`, one of a dictionary with `count` keys, or
    /// [`UNKNOWN`]. NULL stays NULL, and a key that its dictionary lacks reads as NULL.
    #[inline(always)]
    fn look(&self, key: u32, count: u32) -> i32 {
        let (places, last) = self.places();
        let place = places[key as usize & last].load(Ordering::Relaxed);
        let unknown = select_unpredictable(key < count, UNKNOWN, NULL_KEY);
        let is_known = (key < count) & ((place >> 32) as u32 == key.wrapping_add(1));
        select_unpredictable(is_known, place as i32, unknown)
    }

    fn put(&self, key: u32, other: i32) {
        let (places, last) = self.places();
        let place = (key as u64 + 1) << 32 | other as u32 as u64;
        places[key as usize & last].store(place, Ordering::Relaxed);
    }

    /// The places, and the last one's number, which masks a key.
    fn places(&self) -> (&[AtomicU64], usize) {
        let count = self.places.size() / size_of::<AtomicU64>();
        // SAFETY: the block holds so many of them, from its start, a multiple of 16.
        let places = unsafe { slice::from_raw_parts(self.places.ptr() as *const _, count) };
        (places, count - 1)
    }
}

/// Whether the memory limit of the query leaves room for a table with a place for each of the
/// `count` keys of a dictionary, which every row then finds by its key.
pub fn has_place_for_each(count: usize, allocator: &QdbAllocator) -> bool {
    let bytes = count
        .saturating_add(1)
        .saturating_mul(size_of::<AtomicU64>());
    let most = allocator.query_limit().map_or(usize::MAX, |limit| {
        (limit / LIMIT_SHARE / size_of::<AtomicU64>()).max(MIN_PLACES)
    });
    count <= most && allocator.has_room(bytes)
}

impl<T> Translator<T> {
    pub fn new(to: T, allocator: &QdbAllocator) -> Self {
        Self {
            to,
            known: Mutex::new(AcVec::new_in(allocator.clone())),
        }
    }

    /// The table for the dictionaries `of`, which has `places` places or more.
    fn known(
        &self,
        former: Option<Arc<Known, QdbAllocator>>,
        of: Pair,
        places: usize,
    ) -> KernelResult<Arc<Known, QdbAllocator>> {
        // a thread that panicked left whole tables
        let mut all = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        let allocator = all.allocator().clone();
        let Some(known) = all.iter_mut().find(|known| known.of == of) else {
            let reusable = former.filter(|k| Arc::allocator(k).shares_accounts(&allocator));
            let known = Known::after(reusable, of, places, &allocator)?;
            all.push(Arc::clone(&known))?;
            return Ok(known);
        };
        if known.places().0.len() < places {
            *known = Known::new(Some(known), of, places, &allocator)?;
        }
        Ok(Arc::clone(known))
    }
}

impl<T> Deref for Translator<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.to
    }
}

impl SymbolIndex {
    /// An index with room for `count` keys.
    pub fn new(symbols: Symbols, count: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        if !symbols.is_unique() {
            return Err(KernelError::invalid(
                "a SYMBOL key whose dictionary holds a text twice",
            ));
        }
        let slots = (count + count / 2 + 2).next_power_of_two();
        Ok(Self {
            symbols,
            slots: Block::zeroed(slots * size_of::<AtomicU32>(), allocator)?,
            last: slots - 1,
            // a key plus one is at most the number of keys, which is 0 where each row has NULL
            key_mask: u32::MAX
                .checked_shr(symbols.count().leading_zeros())
                .unwrap_or(0),
            occupied: AtomicUsize::new(0),
        })
    }

    /// The dictionary of the build side.
    pub fn symbols(&self) -> &Symbols {
        &self.symbols
    }

    /// Number of distinct non-NULL symbols stored in this index.
    pub fn key_count(&self) -> usize {
        self.occupied.load(Ordering::Relaxed)
    }

    /// Visits every distinct non-NULL symbol key stored in this index.
    pub fn for_each_key(&self, mut f: impl FnMut(u32)) {
        for at in 0..=self.last {
            let entry = self.slot(at).load(Ordering::Relaxed);
            if entry != 0 {
                f((entry & self.key_mask) - 1);
            }
        }
    }

    /// Writes the key in the build side's dictionary of each of at most [`GROUP`] keys of `own`:
    /// a negative one where no build row has the text, and [`NULL_KEY`] for NULL.
    ///
    /// # Safety
    /// The memory of both dictionaries holds what their descriptors say.
    pub unsafe fn translate(
        &self,
        own: &Symbols,
        own_keys: &[u32],
        keys: &mut [i32],
    ) -> KernelResult<()> {
        let mut texts = [None; GROUP];
        let texts = &mut texts[..own_keys.len()];
        // SAFETY: forwarded to the caller.
        unsafe { own.units_of(own_keys, texts) }?;
        self.find_all(texts, keys)
    }

    /// Adds the keys whose bits `seen` has, which start at the key `64 * first`. All calls
    /// together add each key once, and no more than there is room for.
    ///
    /// # Safety
    /// The memory of the dictionary holds what its descriptor says for as long as the
    /// index lives.
    pub unsafe fn add(&self, first: usize, seen: &[u64]) -> KernelResult<()> {
        let mut keys = [0u32; GROUP];
        let mut count = 0;
        for (at, &word) in (first..).zip(seen) {
            let mut bits = word;
            while bits != 0 {
                keys[count] = (at * 64) as u32 + bits.trailing_zeros();
                bits &= bits - 1;
                count += 1;
                if count == GROUP {
                    // SAFETY: forwarded to the caller.
                    unsafe { self.add_group(&keys) }?;
                    count = 0;
                }
            }
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.add_group(&keys[..count]) }
    }

    /// Adds at most [`GROUP`] keys.
    ///
    /// # Safety
    /// As for [`SymbolIndex::add`].
    unsafe fn add_group(&self, keys: &[u32]) -> KernelResult<()> {
        let mut texts = [None; GROUP];
        let texts = &mut texts[..keys.len()];
        // SAFETY: forwarded to the caller.
        unsafe { self.symbols.units_of(keys, texts) }?;
        let mut hashes = [0; GROUP];
        by_words!(texts, hash_all(texts, &mut hashes));
        hashes
            .iter()
            .for_each(|&hash| prefetch_read(self.slot(hash as usize)));
        for ((text, &key), &hash) in texts.iter().zip(keys).zip(&hashes) {
            if text.is_none() {
                continue;
            }
            if self.occupied.fetch_add(1, Ordering::Relaxed) >= self.last {
                self.occupied.fetch_sub(1, Ordering::Relaxed);
                return Err(KernelError::invalid("more symbols than there is room for"));
            }
            let own = self.tag(hash) | (key + 1);
            let is_taken = |at| {
                self.slot(at)
                    .compare_exchange(0, own, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
            };
            if !self.slots_from(hash as usize).any(is_taken) {
                self.occupied.fetch_sub(1, Ordering::Relaxed);
                return Err(KernelError::invalid("more symbols than there is room for"));
            }
        }
        Ok(())
    }

    /// Writes the key in the build side's dictionary of each of at most [`GROUP`] texts:
    /// [`MISSING`] for one that no row there has, and [`NULL_KEY`] for NULL.
    fn find_all(&self, texts: &[Option<&[u8]>], keys: &mut [i32]) -> KernelResult<()> {
        by_words!(texts, find_by(self, texts, keys))
    }

    #[inline(always)]
    fn slot(&self, at: usize) -> &AtomicU32 {
        // SAFETY: the block holds one more than `last`, from its start.
        unsafe { &*(self.slots.ptr() as *const AtomicU32).add(at & self.last) }
    }

    /// All slots, from `at` on, of which the low bits count.
    #[inline(always)]
    fn slots_from(&self, at: usize) -> RangeInclusive<usize> {
        let first = at & self.last;
        first..=first + self.last
    }

    /// What the slot of a text with this hash has besides the key.
    #[inline(always)]
    fn tag(&self, hash: u64) -> u32 {
        (hash >> 32) as u32 & !self.key_mask
    }

    /// The next key from slot `at` on whose text may have the hash, or [`MISSING`], and the slot
    /// behind it.
    #[inline(always)]
    fn search(&self, hash: u64, at: usize) -> (i32, usize) {
        let tag = self.tag(hash);
        for at in self.slots_from(at) {
            let slot = self.slot(at).load(Ordering::Relaxed);
            if slot == 0 || slot & !self.key_mask == tag {
                return ((slot & self.key_mask) as i32 - 1, at + 1);
            }
        }
        (MISSING, at)
    }
}

/// Writes the hash of each text, see [`by_words`]. That of NULL is anything.
#[inline(always)]
fn hash_all<const SIZE: usize, const COUNT: usize>(
    texts: &[Option<&[u8]>],
    hashes: &mut [u64; GROUP],
) {
    for (text, hash) in texts.iter().zip(hashes) {
        *hash = text.map_or(0, hash_text::<SIZE, COUNT>);
    }
}

/// See [`SymbolIndex::find_all`].
fn find_by<const SIZE: usize, const COUNT: usize>(
    index: &SymbolIndex,
    texts: &[Option<&[u8]>],
    keys: &mut [i32],
) -> KernelResult<()> {
    let symbols = &index.symbols;
    let mut hashes = [0; GROUP];
    hash_all::<SIZE, COUNT>(texts, &mut hashes);
    let hashes = &hashes[..texts.len()];
    hashes
        .iter()
        .for_each(|&hash| prefetch_read(index.slot(hash as usize)));
    let mut candidates = [(MISSING, 0); GROUP];
    for (candidate, &hash) in candidates.iter_mut().zip(hashes) {
        *candidate = index.search(hash, hash as usize);
        symbols.prefetch(candidate.0);
    }
    let candidates = &candidates[..texts.len()];
    for candidate in candidates {
        // SAFETY: the dictionary outlives the index, here and below.
        unsafe { symbols.prefetch_text(candidate.0) };
    }
    for (((text, key), &hash), &(mut candidate, mut at)) in
        texts.iter().zip(keys).zip(hashes).zip(candidates)
    {
        let Some(units) = text else {
            *key = NULL_KEY;
            continue;
        };
        let mut steps = 0usize;
        while candidate != MISSING {
            let text = Utf16::bytes(unsafe { symbols.text(candidate)?.units::<Utf16>() });
            if text.len() == units.len() && equal_texts::<SIZE, COUNT>(text, units) {
                break;
            }
            steps += 1;
            if steps > index.last {
                candidate = MISSING;
                break;
            }
            (candidate, at) = index.search(hash, at);
        }
        *key = candidate;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::dictionary;
    use crate::kernel::expr::symbols::{SymbolsDesc, FLAG_FILES, FLAG_UNIQUE};
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::fixtures::Dictionary;
    use crate::kernel::test_seed;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    /// Texts of `len` units and more, of which two differ in one place.
    fn texts(len: usize, count: usize) -> Vec<Vec<u8>> {
        (0..count).map(|n| utf16(&format!("{n:0len$}"))).collect()
    }

    /// A query with little memory has fewer places than the dictionary has keys, and a dictionary
    /// that grows gets more. One driver finds what the other one looked up.
    #[test]
    fn a_translation_is_that_of_the_text_whatever_the_places() {
        let state = TestAllocatorState::new().with_memory_tracker();
        let own = Dictionary::new(texts(1, 5_000), 1);
        let to = Dictionary::new(texts(1, 5_000).into_iter().rev().take(4_000).collect(), 2);
        let mut rng = StdRng::seed_from_u64(test_seed());
        for (limit, most) in [(0, 8_192), (1 << 16, 1_024), (1 << 20, 2_048)] {
            state.set_tracker_limit(limit);
            let mut drivers = [(); 2].map(|_| Translation::new(&state.allocator()));
            // SAFETY: the dictionary and its index live to the end of the test.
            let map = unsafe { SymbolMap::at(&to.map()) }.unwrap().unwrap();
            let map = Translator::new(map, &state.allocator());
            for count in [10, 1_000, 1_100, 5_000, 5_000, 5_000] {
                let keys: Vec<_> = (0..2_048)
                    .map(|_| match rng.random_range(0..20) {
                        0 => i32::MIN as u32,
                        1 => count,
                        _ => rng.random_range(0..count),
                    })
                    .collect();
                let desc = SymbolsDesc { count: count as i32, ..*own.desc };
                let mut looked_up = [0; 2];
                for (id, (translation, looked_up)) in
                    (10..).zip(drivers.iter_mut().zip(&mut looked_up))
                {
                    // each driver describes the symbol map itself
                    let flags = FLAG_UNIQUE | FLAG_FILES;
                    let desc = SymbolsDesc { id, flags, ..desc };
                    // SAFETY: as above.
                    unsafe {
                        let own = Symbols::at(&raw const desc as u64).unwrap().unwrap();
                        let known = |former, of, places| map.known(former, of, places);
                        let find = |texts: &[Option<&[u8]>], keys: &mut [i32]| {
                            *looked_up += texts.len();
                            map.find_all(texts, keys, MISSING)
                        };
                        let to = map.symbols();
                        translation.apply(&keys, &own, to, known, find).unwrap();
                    }
                    let expected = keys.iter().map(|&key| match 4_999 - key as i64 {
                        _ if key >= count => i32::MIN,
                        other if other < 4_000 => other as i32,
                        _ => MISSING,
                    });
                    let found = translation.keys().unwrap().iter();
                    assert!(found.map(|&key| key as i32).eq(expected), "{limit} {count}");
                }
                if count as usize <= most {
                    assert_eq!(looked_up[1], 0, "{limit} {count}");
                }
            }
            let known = drivers.map(|translation| translation.known.unwrap());
            assert!(Arc::ptr_eq(&known[0], &known[1]));
            assert_eq!(known[0].places().0.len(), most);
        }
    }

    /// A key that comes for the first time in many rows of a batch is looked up for the rows of
    /// one group, and no more.
    #[test]
    fn rows_of_the_same_key_look_it_up_once() {
        let state = TestAllocatorState::new();
        let own = Dictionary::new(texts(1, 3), 1);
        let to = Dictionary::new(texts(1, 3), 2);
        let mut translation = Translation::new(&state.allocator());
        let mut looked_up = 0;
        // SAFETY: the dictionaries live to the end of the test.
        unsafe {
            let own = Symbols::at(own.address()).unwrap().unwrap();
            let map = SymbolMap::at(&to.map()).unwrap().unwrap();
            let find = |texts: &[Option<&[u8]>], keys: &mut [i32]| {
                looked_up += texts.len();
                map.find_all(texts, keys, MISSING)
            };
            let known = |_, of, places| Known::new(None, of, places, &state.allocator());
            let keys: Vec<_> = (0..2_000).map(|row| row % 3).collect();
            translation
                .apply(&keys, &own, map.symbols(), known, find)
                .unwrap();
            assert_eq!(translation.keys().unwrap(), keys);
        }
        assert_eq!(looked_up, GROUP);
    }

    /// A dictionary whose texts change from batch to batch under the same keys.
    #[test]
    fn a_translation_forgets_texts_that_may_change() {
        let state = TestAllocatorState::new();
        let from = |first: usize| texts(1, 150)[first..first + 100].to_vec();
        let to = Dictionary::new(from(0), 1);
        let mut translation = Translation::new(&state.allocator());
        let mut memory = None;
        for first in [0, 1, 50] {
            let own = Dictionary::new(from(first), 2);
            let desc = SymbolsDesc { generation: NO_GENERATION, ..*own.desc };
            // SAFETY: the dictionaries and the index live to the end of the test.
            unsafe {
                let own = Symbols::at(&raw const desc as u64).unwrap().unwrap();
                let map = SymbolMap::at(&to.map()).unwrap().unwrap();
                let find =
                    |texts: &[Option<&[u8]>], keys: &mut [i32]| map.find_all(texts, keys, MISSING);
                let known = |_, _, _| Err(KernelError::invalid("nothing to share"));
                translation
                    .apply(&[0, 3, 0], &own, map.symbols(), known, find)
                    .unwrap();
            }
            let first = first as u32;
            assert_eq!(translation.keys().unwrap(), [first, first + 3, first]);
            // the first batch took the memory of all
            let places = translation.known.as_ref().unwrap().places.ptr();
            assert_eq!(*memory.get_or_insert(places), places);
        }
        for (excess, is_kept) in [(0, true), (1, false)] {
            translation.renew(&mut Excess::new(excess));
            assert!(translation.keys().is_none());
            assert_eq!(translation.known.is_some(), is_kept);
        }
    }

    /// An index finds each text that was added, whatever texts it is looked up with, and none
    /// besides. Its slots may have many or few bits of the hash.
    #[test]
    fn an_index_of_symbols_finds_those_that_were_added() {
        let state = TestAllocatorState::new();
        let mut rng = StdRng::seed_from_u64(test_seed());
        for (len, count) in [
            (1, 1),
            (1, 200),
            (1, 3_000),
            (9, 3_000),
            (15, 500),
            (40, 3_000),
            (99, 70),
        ] {
            let mut texts = texts(len, count);
            // texts of any length side by side
            texts.extend(["", "a", "bc", "def"].map(utf16));
            texts.push(utf16(&"long ".repeat(rng.random_range(4..60))));
            let own = Dictionary::new(texts, 1);
            let keys: Vec<u32> = (0..=own.desc.count as u32).collect();
            let mut seen = vec![0u64; keys.len().div_ceil(64)];
            let is_added: Vec<_> = keys[1..]
                .iter()
                .map(|_| rng.random_range(0..3) > 0)
                .collect();
            for (key, _) in is_added
                .iter()
                .enumerate()
                .filter(|&(_, &is_added)| is_added)
            {
                seen[key / 64] |= 1 << (key % 64);
            }
            // SAFETY: the dictionary lives to the end of the test, in this block.
            unsafe {
                let symbols = Symbols::at(own.address()).unwrap().unwrap();
                let added = is_added.iter().filter(|&&is_added| is_added).count();
                let index = SymbolIndex::new(symbols, added, &state.allocator()).unwrap();
                // two threads have a part each
                let (first, second) = seen.split_at(rng.random_range(0..=seen.len()));
                index.add(first.len(), second).unwrap();
                index.add(0, first).unwrap();
                let mut units = vec![None; keys.len()];
                symbols.units_of(&keys, &mut units).unwrap();
                for (units, keys) in units.chunks(GROUP).zip(keys.chunks(GROUP)) {
                    let mut found = [0; GROUP];
                    index.find_all(units, &mut found[..units.len()]).unwrap();
                    for (&key, found) in keys.iter().zip(found) {
                        let expected = match is_added.get(key as usize) {
                            Some(true) => key as i32,
                            Some(false) => MISSING,
                            None => NULL_KEY,
                        };
                        assert_eq!(found, expected, "{len} {count}");
                    }
                }
            }
        }
    }

    /// A table whose rows all have NULL in the column has no text.
    #[test]
    fn an_index_of_no_symbols_finds_none() {
        let state = TestAllocatorState::new();
        let dictionary = Dictionary::new(vec![], 1);
        // SAFETY: the dictionary lives to the end of the test, in this block.
        unsafe {
            let symbols = Symbols::at(dictionary.address()).unwrap().unwrap();
            let index = SymbolIndex::new(symbols, 0, &state.allocator()).unwrap();
            index.add(0, &[]).unwrap();
            let mut found = [0; 3];
            index
                .find_all(&[Some(&utf16("a")), None, Some(&[])], &mut found)
                .unwrap();
            assert_eq!(found, [MISSING, NULL_KEY, MISSING]);
            // the bits of a hash do not run over
            assert_eq!(index.search(u64::MAX, usize::MAX).0, MISSING);
        }
    }

    #[test]
    fn an_index_of_symbols_has_room_for_those_that_were_seen() {
        let state = TestAllocatorState::new();
        let dictionary = Dictionary::new(texts(1, 200), 1);
        // SAFETY: the dictionary lives to the end of the test, in this block.
        unsafe {
            let symbols = Symbols::at(dictionary.address()).unwrap().unwrap();
            let index = SymbolIndex::new(symbols, 3, &state.allocator()).unwrap();
            index.add(1, &[1 << 3]).unwrap();
            index.add(0, &[1 << 63, 0, 1]).unwrap();
            let error = index.add(0, &[0b11_1111_1111]).unwrap_err();
            assert_eq!(error.message(), "more symbols than there is room for");
            let desc = SymbolsDesc { flags: 0, ..*dictionary.desc };
            let symbols = Symbols::new(desc).unwrap();
            let error = SymbolIndex::new(symbols, 3, &state.allocator()).err();
            assert_eq!(
                error.unwrap().message(),
                "a SYMBOL key whose dictionary holds a text twice"
            );
        }
    }

    /// Two inputs whose texts one dictionary gets.
    #[test]
    fn interned_symbols_have_the_key_of_their_text() {
        let state = TestAllocatorState::new();
        let allocator = &state.allocator();
        let shared = dictionary::Dictionary::new(allocator).unwrap();
        let mut interners = [Some(Interner::new(Arc::clone(&shared)))];
        let inputs = [
            Dictionary::new(texts(1, 300), 1),
            Dictionary::new(texts(3, 300), 2),
        ];
        let mut translation = Translation::new(allocator);
        // SAFETY: the dictionaries live to the end of the test, in this block.
        unsafe {
            for input in inputs.iter().chain(&inputs) {
                let own = Symbols::at(input.address()).unwrap().unwrap();
                let keys: Vec<u32> = (0..=300).collect();
                translation.begin();
                let mut symbols = SymbolKeys::Interned(&mut interners);
                assert!(!translation.read(0, &keys, &own, &mut symbols).unwrap());
                let found = translation.keys().unwrap();
                assert_eq!(found[300] as i32, NULL_KEY);
                let mut texts = [[None; 301]; 2];
                own.units_of(&keys, &mut texts[0]).unwrap();
                Symbols::of(&shared).units_of(found, &mut texts[1]).unwrap();
                assert_eq!(texts[0], texts[1]);
            }
        }
        // the numbers from 100 on are the same texts in both
        assert!(shared.directory().count() < 600);
    }

    /// `Known::look(u32::MAX, count)` on a fresh zeroed table must return `NULL_KEY`, never
    /// mis-translating `u32::MAX` (`-1`, Java `VALUE_IS_NULL`) as symbol `0` (S6-H2).
    #[test]
    fn known_look_returns_null_for_u32_max_on_fresh_zeroed_table() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let pair = [(1, 0, 0), (2, 0, 0)];
        let known = Known::new(None, pair, 16, &allocator).unwrap();
        assert_eq!(known.look(u32::MAX, 16), NULL_KEY);
        assert_eq!(known.look(u32::MAX, 0), NULL_KEY);
        assert_eq!(known.look(16, 16), NULL_KEY);
        assert_eq!(known.look(0, 16), UNKNOWN);
        known.put(0, 42);
        assert_eq!(known.look(0, 16), 42);
        assert_eq!(known.look(u32::MAX, 16), NULL_KEY);
    }

    /// Filling a `SymbolIndex` stops at `slots - 1` (keeping at least one empty sentinel) and
    /// looking up a missing text with a colliding hash/tag always terminates cleanly (S6-H7).
    #[test]
    fn symbol_index_caps_occupancy_and_terminates_on_full_table_lookup() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let dictionary = Dictionary::new(texts(1, 32), 1);
        // SAFETY: `dictionary` lives to the end of the test.
        unsafe {
            let symbols = Symbols::at(dictionary.address()).unwrap().unwrap();
            // `count = 3` -> `slots = (3 + 1 + 2).next_power_of_two() = 8`, `last = 7`.
            let index = SymbolIndex::new(symbols, 3, &allocator).unwrap();
            // Insert exactly `last = 7` symbols (keys 0..7) -> succeeds
            index.add(0, &[(1u64 << 7) - 1]).unwrap();
            // Inserting an 8th symbol must fail cleanly instead of filling the last 0 sentinel
            let err = index.add(0, &[1u64 << 7]).unwrap_err();
            assert_eq!(err.message(), "more symbols than there is room for");
            // Looking up every missing key (including colliding tags) must terminate with MISSING
            let missing_texts: Vec<Vec<u8>> =
                (100..140).map(|i| utf16(&format!("miss_{i}"))).collect();
            let queries: Vec<Option<&[u8]>> =
                missing_texts.iter().map(|t| Some(t.as_slice())).collect();
            for chunk in queries.chunks(GROUP) {
                let mut found = [0i32; GROUP];
                index.find_all(chunk, &mut found[..chunk.len()]).unwrap();
                assert!(found[..chunk.len()].iter().all(|&k| k == MISSING));
            }
        }
    }
}
