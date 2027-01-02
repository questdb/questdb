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

//! The newest rows of keys that are symbols of a table, by the keys of the symbols: an array
//! that all drivers share, and no hash.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::latest::spec::Order;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::{Block, ColumnReader};
use crate::kernel::simd::{dispatch, Simd as IsaSimd, SimdTask, Tier};
use std::hint::select_unpredictable;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{Select, Simd};
use std::slice;
use std::sync::atomic::{AtomicI64, AtomicU32, Ordering};

/// Rows of a batch that go through the loops together.
const BLOCK: usize = 64;
/// The places that a driver may read for each row to learn which morsels matter no more.
const PLACES_PER_ROW: usize = 8;
/// The most symbols of a column that has a place for each of them, whatever keys the query lists:
/// an array of as many stays near.
const NEAR_SYMBOLS: usize = 1 << 12;
/// The keys that a bucket has places for.
const WAYS: usize = 8;
/// No key.
const NO_KEY: u32 = u32::MAX;

/// A row that won against the rows of its key until then.
#[derive(Copy, Clone)]
pub(super) struct Winner {
    /// The row of the batch.
    pub row: u32,
    /// The place of its key.
    pub place: u32,
}

/// The keys that the input of a LATEST ON can have.
#[derive(Copy, Clone)]
pub struct Keys<'a> {
    /// The number of symbols of each column.
    pub symbols: &'a [u32],
    /// How many there are, or more. The input ends once as many have a row, and the output
    /// has those whose rows are the newest.
    pub count: u64,
    /// The symbols of the only column that the query asks for, or that it leaves out.
    pub listed: Option<Listed<'a>>,
}

#[derive(Copy, Clone)]
pub struct Listed<'a> {
    /// Below 0 for NULL.
    pub symbols: &'a [i32],
    pub is_excluded: bool,
}

/// The age of the newest morsel with a row of each key, in an input that comes newest first.
pub(super) struct Symbols {
    tier: Tier,
    /// The number of symbols of each column.
    symbols: AcVec<u32>,
    /// The keys that have a place, or `None` when all have one.
    listed: Option<ListedKeys>,
    count: usize,
    /// Whether more keys may win than `count`, so [`Order::Listed`] needs row ranks to trim oldest.
    can_exceed_count: bool,
    /// By the place of a key where it is in the list, for [`Order::Listed`].
    ranks: AcVec<u32>,
    /// By the place of a key how new its row is, see [`newness`], or 0 without a row. No row
    /// is newer than those of a key that the query leaves out.
    newest: Block,
    places: usize,
    /// The keys that have no row yet.
    missing: AtomicI64,
    /// How new the oldest row is that ever won.
    oldest: AtomicU32,
    /// How new the newest morsel is of which no other row wins, or 0.
    end: AtomicU32,
}

/// The few keys that a query lists of the many that a column has. One comparison with all keys of
/// a bucket finds the place of a key: 0 for one that is not listed, and then those of the first
/// bucket.
struct ListedKeys {
    /// A power of two of them, with [`NO_KEY`] in the free places.
    buckets: AcVec<[u32; WAYS]>,
    /// `63 - buckets.len().trailing_zeros()`, precomputed for bucket selection.
    shift: u32,
}

/// What a driver did since it last read the rows of all keys, see [`Symbols::end`].
#[derive(Default)]
pub(super) struct SinceEnd {
    rows: usize,
    has_won: bool,
}

/// How new the rows are whose order tokens start with `token`: more than all rows of a later
/// morsel. A morsel has one driver, which meets its rows newest first, so between two rows of
/// a key the newness of their morsels tells the newer one, or else the first.
pub(super) fn newness(token: u64) -> u32 {
    u32::MAX - morsel_of(token)
}

/// The ordinal of the morsel whose rows have order tokens that start with `token`.
pub(super) fn morsel_of(token: u64) -> u32 {
    (token >> 32) as u32
}

/// The places of the symbols of a column, and of NULL.
fn places_of(symbols: u32) -> u32 {
    symbols.saturating_add(1)
}

/// The place of a symbol: NULL comes before the others.
#[inline(always)]
fn place_of(symbol: i32) -> u32 {
    if symbol < 0 {
        0
    } else {
        (symbol as u32).saturating_add(1)
    }
}

impl ListedKeys {
    /// `None` when these would take more memory than a place for each of `all` keys.
    fn new(symbols: &[i32], all: usize, allocator: &QdbAllocator) -> KernelResult<Option<Self>> {
        let mut buckets = AcVec::new_in(allocator.clone());
        let mut count = symbols.len().div_ceil(WAYS).next_power_of_two();
        // a bucket has the keys, and `Symbols` how new their rows are
        while all > NEAR_SYMBOLS.max(2 * count * WAYS) {
            buckets.clear();
            buckets.resize(count, [NO_KEY; WAYS])?;
            let shift = 63 - count.trailing_zeros();
            let mut own = Self { buckets, shift };
            if symbols.iter().all(|&symbol| {
                let place = place_of(symbol);
                (place as usize) < all && own.add(place)
            }) {
                return Ok(Some(own));
            }
            if symbols
                .iter()
                .any(|&symbol| (place_of(symbol) as usize) >= all)
            {
                return Err(unknown());
            }
            // a bucket has too many keys
            buckets = own.buckets;
            count *= 2;
        }
        Ok(None)
    }

    /// Whether the bucket of a key has a place for it.
    fn add(&mut self, key: u32) -> bool {
        let bucket = self.bucket_of(key);
        let own = self.buckets.get_mut(bucket);
        let place = own.and_then(|own| own.iter_mut().find(|own| **own == NO_KEY || **own == key));
        place.map(|place| *place = key).is_some()
    }

    #[inline(always)]
    fn bucket_of(&self, key: u32) -> usize {
        let hash = (key as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        // the highest bits, none for one bucket
        ((hash >> 1) >> self.shift) as usize
    }

    /// Scalar lookup for single-symbol setup in `reopen` / `leave_out` (never emits SIMD outside
    /// `dispatch`).
    #[inline(always)]
    fn place_scalar(&self, key: u32) -> u32 {
        let bucket = self.bucket_of(key);
        // SAFETY: `self.buckets.len()` is a power of two and `self.shift = 63 - log2(len)`,
        // so `bucket < self.buckets.len()`.
        let keys = unsafe { *self.buckets.get_unchecked(bucket) };
        for (idx, &slot) in keys.iter().enumerate() {
            if slot == key {
                return (bucket * WAYS + idx + 1) as u32;
            }
        }
        0
    }

    /// Vectorized 8-way bucket lookup; call ONLY inside a [`SimdTask`].
    #[inline(always)]
    fn place_simd(&self, key: u32) -> u32 {
        let bucket = self.bucket_of(key);
        // SAFETY: `self.buckets.len()` is a power of two and `self.shift = 63 - log2(len)`,
        // so `bucket < self.buckets.len()`.
        let keys = unsafe { *self.buckets.get_unchecked(bucket) };
        let mask = Simd::from_array(keys)
            .simd_eq(Simd::splat(key))
            .to_bitmask();
        let at = mask.trailing_zeros() + 1;
        select_unpredictable(mask == 0, 0, (bucket * WAYS) as u32 + at)
    }

    fn places(&self) -> usize {
        1 + self.buckets.len() * WAYS
    }
}

impl Renew for Symbols {
    fn renew(&mut self, excess: &mut Excess) {
        self.count = 0;
        self.can_exceed_count = false;
        self.missing.store(0, Ordering::Relaxed);
        self.oldest.store(u32::MAX, Ordering::Relaxed);
        self.end.store(0, Ordering::Relaxed);
        self.ranks.renew(excess);
        if let Some(listed) = &mut self.listed {
            if excess.takes(listed.buckets.capacity() * size_of::<[u32; WAYS]>()) {
                self.listed = None;
            }
        }
        if excess.takes(self.newest.size()) {
            self.newest.free();
            self.places = 0;
        }
    }
}

impl Symbols {
    pub fn new(keys: &Keys, order: Order, allocator: &QdbAllocator) -> KernelResult<Self> {
        let mut own = Self {
            tier: Tier::detect(),
            symbols: AcVec::new_in(allocator.clone()),
            listed: None,
            count: 0,
            can_exceed_count: false,
            ranks: AcVec::new_in(allocator.clone()),
            newest: Block::new(0, allocator)?,
            places: 0,
            missing: AtomicI64::new(0),
            oldest: AtomicU32::new(u32::MAX),
            end: AtomicU32::new(0),
        };
        own.reopen(keys, order)?;
        Ok(own)
    }

    /// Re-initializes the symbol array for a new execution, reusing its buffers when large enough.
    pub fn reopen(&mut self, keys: &Keys, order: Order) -> KernelResult<()> {
        let allocator = self.symbols.allocator().clone();
        let all = keys
            .symbols
            .iter()
            .try_fold(1u32, |places, &symbols| {
                places.checked_mul(places_of(symbols))
            })
            .ok_or_else(|| KernelError::invalid("too many symbols for an array"))?
            as usize;
        let own = keys
            .listed
            .filter(|own| !own.is_excluded && keys.symbols.len() == 1);
        let listed = own.map(|own| ListedKeys::new(own.symbols, all, &allocator));
        let listed = listed.transpose()?.flatten();
        let places = listed.as_ref().map_or(all, ListedKeys::places);
        self.symbols.clear();
        self.symbols.extend_from_slice(keys.symbols)?;
        self.listed = listed;
        let bytes = places * size_of::<AtomicU32>();
        if self.newest.size() < bytes {
            self.newest = Block::zeroed(bytes, &allocator)?;
        } else if bytes > 0 && !keys.listed.is_some_and(|l| !l.is_excluded) {
            // SAFETY: `self.newest` owns at least `bytes` writable bytes and `&mut self` is exclusive.
            unsafe { self.newest.ptr().write_bytes(0, bytes) };
        }
        self.places = places;
        self.count = keys.count.min(isize::MAX as u64) as usize;
        self.can_exceed_count = match keys.listed {
            Some(listed) if !listed.is_excluded => listed.symbols.len() > self.count,
            _ => self.places > self.count,
        };
        self.missing.store(self.count as i64, Ordering::Relaxed);
        self.oldest.store(u32::MAX, Ordering::Relaxed);
        self.end.store(0, Ordering::Relaxed);
        self.ranks.clear();
        if let Some(listed) = keys.listed {
            self.leave_out(listed)?;
            if order == Order::Listed {
                self.ranks.resize(self.places, 0)?;
                for (rank, &symbol) in (0u32..).zip(listed.symbols) {
                    let place = self.place(symbol);
                    *self.ranks.get_mut(place).ok_or_else(unknown)? = rank;
                }
            }
        }
        Ok(())
    }

    /// Lets the keys that the query does not ask for lose against every row.
    fn leave_out(&self, listed: Listed) -> KernelResult<()> {
        let (others, own) = if listed.is_excluded {
            (0, u32::MAX)
        } else {
            (u32::MAX, 0)
        };
        let newest = self.newest();
        if others != 0 {
            for newest in newest {
                newest.store(others, Ordering::Relaxed);
            }
        }
        if listed.symbols.is_empty() {
            if self.symbols.len() != 1 {
                return Err(unknown());
            }
            return Ok(());
        }
        for &symbol in listed.symbols {
            let newest = newest.get(self.place(symbol));
            let newest = newest.filter(|_| self.symbols.len() == 1);
            newest.ok_or_else(unknown)?.store(own, Ordering::Relaxed);
        }
        Ok(())
    }

    /// The place of a key of one column.
    fn place(&self, symbol: i32) -> usize {
        let key = place_of(symbol);
        let place = self.listed.as_ref().map(|listed| listed.place_scalar(key));
        place.unwrap_or(key) as usize
    }

    /// The place of a listed key among the listed ones.
    #[inline(always)]
    pub fn rank(&self, place: u32) -> u32 {
        self.ranks.get(place as usize).copied().unwrap_or_default()
    }

    /// The number of keys that the output has, or more.
    pub fn count(&self) -> usize {
        self.count
    }

    /// The rows that a driver reads at first: no fewer can have all keys, and those that go
    /// through the loops together cost little more than one.
    pub fn least_rows(&self) -> usize {
        self.count.max(1).next_multiple_of(BLOCK)
    }

    /// Whether more keys can win than [`Self::count`].
    pub fn can_exceed_count(&self) -> bool {
        self.can_exceed_count
    }

    fn newest(&self) -> &[AtomicU32] {
        // SAFETY: the block has a zeroed `u32` for each place and is only read this way.
        unsafe { slice::from_raw_parts(self.newest.ptr() as *const AtomicU32, self.places) }
    }

    /// Adds the rows of a batch that win to `winners`. `columns` has the symbols of its keys,
    /// and `own` how new its rows are.
    pub fn compete(
        &self,
        columns: &[ColumnReader],
        rows: usize,
        own: u32,
        winners: &mut AcVec<Winner>,
    ) -> KernelResult<()> {
        if rows == 0 || self.count == 0 {
            return Ok(());
        }
        let missing = self.missing.load(Ordering::Acquire);
        if missing <= 0
            && (self.oldest.load(Ordering::Relaxed) >= own
                || self.end.load(Ordering::Relaxed) >= own)
        {
            return Ok(());
        }
        let newest = self.newest();
        let (mut found, mut won) = (0i64, 0usize);
        winners.reserve(rows.min(self.count))?;
        for first in (0..rows).step_by(BLOCK) {
            let mut places = [0u32; BLOCK];
            let places = &mut places[..BLOCK.min(rows - first)];
            self.find_places(columns, first, places)?;
            const PREFETCH_AHEAD: usize = 16;
            let n_places = places.len();
            let mut older = 0u32;
            if self.places > NEAR_SYMBOLS {
                let pf = PREFETCH_AHEAD.min(n_places);
                for &p in &places[..pf] {
                    // SAFETY: `p < self.places == newest.len()`.
                    prefetch_read(unsafe { newest.as_ptr().add(p as usize) });
                }
                for i in 0..n_places {
                    if i + pf < n_places {
                        // SAFETY: `places[i + pf] < self.places == newest.len()`.
                        prefetch_read(unsafe { newest.as_ptr().add(places[i + pf] as usize) });
                    }
                    // SAFETY: the number is that of a place.
                    let entry = unsafe { newest.get_unchecked(places[i] as usize) };
                    older += (entry.load(Ordering::Relaxed) < own) as u32;
                }
            } else {
                for &place in places.iter() {
                    // SAFETY: the number is that of a place.
                    let entry = unsafe { newest.get_unchecked(place as usize) };
                    older += (entry.load(Ordering::Relaxed) < own) as u32;
                }
            }
            if older == 0 {
                continue;
            }
            for (row, &place) in (first as u32..).zip(places.iter()) {
                let Some(newest) = newest.get(place as usize) else {
                    continue;
                };
                if newest.load(Ordering::Relaxed) < own {
                    let before = newest.fetch_max(own, Ordering::Relaxed);
                    if before < own {
                        winners.push(Winner { row, place })?;
                        found += (before == 0) as i64;
                        won += 1;
                    }
                }
            }
            // No later row of this batch can win once `self.count` keys have a row at `own` or
            // newer: either this call won that many distinct keys, or the keys it just found
            // complete those that earlier morsels already saw at `oldest >= own`.
            if won >= self.count || (found >= missing && self.oldest.load(Ordering::Relaxed) >= own)
            {
                break;
            }
        }
        if found > 0 {
            self.oldest.fetch_min(own, Ordering::Relaxed);
            // a driver that finds no key missing sees the rows of all keys
            self.missing.fetch_sub(found, Ordering::Release);
        }
        if won >= self.count {
            self.end.fetch_max(own, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Writes the places of the keys of the rows from `first` on, each below
    /// [`Symbols::places`].
    fn find_places(
        &self,
        columns: &[ColumnReader],
        first: usize,
        places: &mut [u32],
    ) -> KernelResult<()> {
        for (column, &symbols) in columns.iter().zip(self.symbols.iter()) {
            let keys: &[i32] = column.vector().values()?;
            let slice = keys.get(first..).unwrap_or_default();
            let len = places.len().min(slice.len());
            let count = places_of(symbols);
            let last = if let Some(listed) = &self.listed {
                // the only column
                dispatch(
                    self.tier,
                    FindListedPlaces {
                        listed,
                        keys: &slice[..len],
                        places: &mut places[..len],
                    },
                )
            } else {
                dispatch(
                    self.tier,
                    FindSymbolPlaces {
                        keys: &slice[..len],
                        places: &mut places[..len],
                        count,
                    },
                )
            };
            if last >= count {
                return Err(KernelError::invalid(format!(
                    "the symbol {} of a table with {}",
                    last - 1,
                    count - 1
                )));
            }
        }
        Ok(())
    }

    /// The first morsel of which no row wins besides those that a driver read before, or
    /// `None` while a key has no row. For a driver that read a batch of `rows` rows, of which
    /// `won` won.
    pub fn end(&self, since: &mut SinceEnd, rows: usize, won: usize) -> Option<u32> {
        since.rows += rows;
        since.has_won |= won > 0;
        if self.missing.load(Ordering::Acquire) > 0 {
            return None;
        }
        let mut end = self.oldest.load(Ordering::Relaxed);
        // the drivers of newer morsels may have found newer rows of all keys since
        if won == 0 && since.has_won && since.rows * PLACES_PER_ROW >= self.places {
            *since = SinceEnd::default();
            // a key without a row has 0
            let newest = self.newest().iter();
            let newest = newest.map(|newest| newest.load(Ordering::Relaxed).wrapping_sub(1));
            end = end.max(newest.min().map_or(0, |oldest| oldest.wrapping_add(1)));
        }
        let end = self.end.fetch_max(end, Ordering::Relaxed).max(end);
        Some(u32::MAX - end)
    }

    /// Whether a row that won is still the newest of its key, once all drivers ended.
    pub fn is_newest(&self, place: u32, own: u32) -> bool {
        let newest = self.newest().get(place as usize);
        newest.is_some_and(|newest| newest.load(Ordering::Relaxed) == own)
    }
}

#[cold]
fn unknown() -> KernelError {
    KernelError::invalid("a list of keys that the table has not")
}

struct FindListedPlaces<'a> {
    listed: &'a ListedKeys,
    keys: &'a [i32],
    places: &'a mut [u32],
}

impl SimdTask for FindListedPlaces<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> u32 {
        let Self { listed, keys, places } = self;
        let len = keys.len().min(places.len());
        let zero_i = Simd::<i32, 16>::splat(0);
        let zero_u = Simd::<u32, 16>::splat(0);
        let one_u = Simd::<u32, 16>::splat(1);
        let k_ptr = keys.as_ptr();
        let mut max_v = zero_u;
        let mut i = 0usize;
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len <= keys.len().min(places.len())`.
            let k = unsafe { k_ptr.add(i).cast::<Simd<i32, 16>>().read_unaligned() };
            let at = k.simd_lt(zero_i).select(zero_u, k.cast::<u32>() + one_u);
            max_v = max_v.simd_max(at);
            let ats = at.to_array();
            for lane in 0..16 {
                places[i + lane] = listed.place_simd(ats[lane]);
            }
            i += 16;
        }
        let mut last = max_v.reduce_max();
        while i < len {
            let at = place_of(keys[i]);
            last = last.max(at);
            places[i] = listed.place_simd(at);
            i += 1;
        }
        last
    }
}

struct FindSymbolPlaces<'a> {
    keys: &'a [i32],
    places: &'a mut [u32],
    count: u32,
}

impl SimdTask for FindSymbolPlaces<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: IsaSimd>(self, _simd: S) -> u32 {
        let Self { keys, places, count } = self;
        let len = keys.len().min(places.len());
        let zero_i = Simd::<i32, 16>::splat(0);
        let zero_u = Simd::<u32, 16>::splat(0);
        let one_u = Simd::<u32, 16>::splat(1);
        let count_v = Simd::<u32, 16>::splat(count);
        let k_ptr = keys.as_ptr();
        let p_ptr = places.as_mut_ptr();
        let mut max_v = zero_u;
        let mut i = 0usize;
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len <= keys.len().min(places.len())`.
            let k = unsafe { k_ptr.add(i).cast::<Simd<i32, 16>>().read_unaligned() };
            let at = k.simd_lt(zero_i).select(zero_u, k.cast::<u32>() + one_u);
            max_v = max_v.simd_max(at);
            // SAFETY: `i + 16 <= len <= places.len()`.
            let prev = unsafe { p_ptr.add(i).cast::<Simd<u32, 16>>().read_unaligned() };
            let next = prev * count_v + at;
            // SAFETY: `i + 16 <= len <= places.len()`.
            unsafe { p_ptr.add(i).cast::<Simd<u32, 16>>().write_unaligned(next) };
            i += 16;
        }
        let mut last = max_v.reduce_max();
        while i < len {
            let at = place_of(keys[i]);
            last = last.max(at);
            places[i] = places[i].wrapping_mul(count).wrapping_add(at);
            i += 1;
        }
        last
    }
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::simd::Isa;

    #[test]
    fn find_symbol_and_listed_places_simd_match_scalar_all_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let listed_syms = [-1i32, 0, 7, 42, 1_000, 9_999];
        let listed = ListedKeys::new(&listed_syms, 20_000, &alloc)
            .unwrap()
            .expect("expected ListedKeys table for 20,000 symbols");

        for &len in &[0usize, 1, 7, 15, 16, 17, 31, 32, 64] {
            let keys: Vec<i32> = (0..len)
                .map(|i| match i % 7 {
                    0 => -1,
                    1 => i32::MIN,
                    2 => 0,
                    3 => 42,
                    4 => 9_999,
                    5 => 12_345,
                    _ => i as i32,
                })
                .collect();
            let init_places: Vec<u32> = (0..len).map(|i| (i % 5) as u32).collect();
            let count = 20_000u32;

            // Scalar oracles.
            let mut exp_sym = init_places.clone();
            let mut exp_sym_last = 0u32;
            for (p, &k) in exp_sym.iter_mut().zip(&keys) {
                let at = place_of(k);
                exp_sym_last = exp_sym_last.max(at);
                *p = p.wrapping_mul(count).wrapping_add(at);
            }
            let mut exp_list = vec![0u32; len];
            let mut exp_list_last = 0u32;
            for (p, &k) in exp_list.iter_mut().zip(&keys) {
                let at = place_of(k);
                exp_list_last = exp_list_last.max(at);
                *p = listed.place_scalar(at);
            }

            for &isa in Isa::ALL {
                let Ok(tier) = Tier::new(isa) else {
                    continue;
                };
                let mut got_sym = init_places.clone();
                let got_sym_last = dispatch(
                    tier,
                    FindSymbolPlaces { keys: &keys, places: &mut got_sym, count },
                );
                assert_eq!(
                    (got_sym_last, got_sym),
                    (exp_sym_last, exp_sym.clone()),
                    "FindSymbolPlaces isa={isa:?} len={len}"
                );

                let mut got_list = vec![0u32; len];
                let got_list_last = dispatch(
                    tier,
                    FindListedPlaces {
                        listed: &listed,
                        keys: &keys,
                        places: &mut got_list,
                    },
                );
                assert_eq!(
                    (got_list_last, got_list),
                    (exp_list_last, exp_list.clone()),
                    "FindListedPlaces isa={isa:?} len={len}"
                );
            }
        }
        drop((listed, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
