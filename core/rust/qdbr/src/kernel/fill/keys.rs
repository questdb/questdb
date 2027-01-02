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
//! The keys of a FILL and their numbers in its output.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::KernelResult;
use crate::kernel::key_columns::{hash_rows, KeyForm, KeyReader, KeyShape, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::partition::{Partitioning, Spread};
use crate::kernel::row_store::{copy_row, RowBuffer, RowRun};
use crate::kernel::simd::{Tier, CHUNK};
use crate::kernel::BATCH_ROWS;
use alloc_checked::claim::Claim;
use std::hint::select_unpredictable;

/// Minimum total driver keys before switching from single-threaded `number_few` to parallel
/// `Spread + Number`, scaled by active driver count and key form so multi-driver fills do not
/// stall on 1T hashing up to 65K entries while keeping fast fixed-width / tiny inputs inline.
#[inline]
fn many_keys_threshold(shape: &KeyShape, drivers: usize) -> usize {
    match drivers {
        0 | 1 => usize::MAX,
        2 => match shape.form() {
            KeyForm::Hash => 16_384,
            _ => 32_768,
        },
        3 => match shape.form() {
            KeyForm::Hash => 12_288,
            _ => 24_576,
        },
        _ => match shape.form() {
            KeyForm::Hash => 8_192,
            _ => 16_384,
        },
    }
}
/// The keys from which on they have no order in the output: fewer have that of their first rows,
/// which each driver keeps for each of its keys.
const ORDERED_KEYS: usize = BATCH_ROWS;

/// The first row of a key, which gives it its place in the output.
#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct First {
    bucket: i64,
    token: u64,
}

impl Claim for First {}

const NO_ROW: First = First { bucket: i64::MAX, token: u64::MAX };

/// The keys that a driver met, by its own numbers.
pub(super) struct DriverKeys {
    pub map: KeyMap,
    /// The first row of each key, as long as there are few.
    firsts: AcVec<First>,
    /// Whether each row came behind all rows of earlier buckets and lower tokens.
    is_ordered: bool,
    last_bucket: i64,
    next_token: u64,
}

/// A number in the output: the partition of the key above its number there.
pub(super) type Place = u64;

/// The numbers that the keys have in the output.
pub(super) struct KeyNumbers {
    /// By driver and by its own number the place of a key, or empty when the output has the
    /// numbers of the driver.
    places: AcVec<AcVec<Place>>,
    /// The number of the first key of each partition.
    firsts: AcVec<u32>,
    /// The address of each key.
    pub keys: AcVec<u64>,
}

/// A key on the way to its partition, behind which lies this.
#[derive(Copy, Clone)]
#[repr(C)]
struct Entry {
    /// The address of its own copy.
    key: u64,
    /// That of its place in [`KeyNumbers::places`].
    place: u64,
}

/// What a thread needs to number the keys of a partition.
pub(super) struct Numberer {
    map: KeyMap,
    stored: StoredKeys,
    numbers: AcVec<u32>,
}

impl Renew for DriverKeys {
    fn renew(&mut self, excess: &mut Excess) {
        self.map.renew(excess);
        self.firsts.renew(excess);
        self.is_ordered = true;
        self.last_bucket = i64::MIN;
        self.next_token = 0;
    }
}

impl DriverKeys {
    /// Those of one of `drivers` drivers, whose texts take at most `ahead` bytes before they come.
    pub fn new(
        shape: &KeyShape,
        tier: Tier,
        (drivers, ahead): (usize, usize),
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut map = KeyMap::new(shape, tier, allocator)?;
        map.share_limit(drivers, ahead);
        Ok(Self {
            map,
            firsts: AcVec::new_in(allocator.clone()),
            is_ordered: true,
            last_bucket: i64::MIN,
            next_token: 0,
        })
    }

    pub fn share_limit(&mut self, drivers: usize, ahead: usize) {
        self.map.share_limit(drivers, ahead);
    }

    /// Whether the rows came [in order](Self::is_ordered).
    pub fn is_ordered(&self) -> bool {
        self.is_ordered
    }

    /// Writes the number of the key of each row to `numbers`. The rows lie in `buckets`, and
    /// their tokens count up from `token`.
    ///
    /// # Safety
    /// As for [`KeyMap::number`].
    pub unsafe fn number(
        &mut self,
        keys: &mut KeyReader,
        buckets: &[i64],
        token: u64,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.map.number(keys, numbers) }?;
        let starts_later = buckets
            .first()
            .is_none_or(|&first| first >= self.last_bucket);
        let rises = |is_rising, pair: &[i64]| is_rising & (pair[0] <= pair[1]);
        self.is_ordered &= starts_later & (token >= self.next_token);
        self.is_ordered &= buckets.windows(2).fold(true, rises);
        self.last_bucket = buckets.last().copied().unwrap_or(self.last_bucket);
        self.next_token = token + buckets.len() as u64;
        if self.map.len() >= ORDERED_KEYS {
            self.firsts.clear();
            return Ok(());
        }
        self.firsts.resize(self.map.len(), NO_ROW)?;
        if self.is_ordered {
            // the row that brought a key is its first one
            for &row in self.map.added() {
                let row = row as usize;
                let place = numbers
                    .get(row)
                    .and_then(|&key| self.firsts.get_mut(key as usize));
                if let (Some(first), Some(&bucket)) = (place, buckets.get(row)) {
                    *first = First { bucket, token: token + row as u64 };
                }
            }
            return Ok(());
        }
        let rows = buckets.iter().zip(token..);
        for (&number, (&bucket, token)) in numbers.iter().zip(rows) {
            if let Some(first) = self.firsts.get_mut(number as usize) {
                // Compare full `(bucket, token)` order so `NO_ROW` (`i64::MAX`, `u64::MAX`) is
                // replaced even when a key's first or only row lies in bucket `i64::MAX`.
                let is_before =
                    bucket < first.bucket || (bucket == first.bucket && token < first.token);
                first.token = select_unpredictable(is_before, token, first.token);
                first.bucket = bucket.min(first.bucket);
            }
        }
        Ok(())
    }

    /// The bytes of a key and its [`Entry`].
    pub fn entry_size(&self) -> usize {
        self.map.keys().stride() + size_of::<Entry>()
    }

    /// The address of each key.
    fn rows(&self) -> impl ExactSizeIterator<Item = u64> + Clone + '_ {
        (0..self.map.len()).map(|number| self.map.keys().row(number))
    }
}

/// The numbers in the output of the keys of one driver.
#[derive(Copy, Clone)]
pub(super) struct Renumbering<'a> {
    places: &'a [Place],
    firsts: &'a [u32],
}

impl Renumbering<'_> {
    #[inline(always)]
    pub fn of(self, number: u32) -> u32 {
        let Some(&place) = self.places.get(number as usize) else {
            return number;
        };
        number_at(self.firsts, place)
    }

    /// Adds the number of each of `keys` to `target`.
    pub fn append(self, keys: &[u32], target: &mut AcVec<u32>) -> KernelResult<()> {
        match self.places {
            [] => target.extend_from_slice(keys)?,
            _ => target.extend(keys.iter().map(|&key| self.of(key)))?,
        }
        Ok(())
    }
}

/// The number of the key at `place`, where `firsts` has that of the first key of each partition.
#[inline(always)]
fn number_at(firsts: &[u32], place: Place) -> u32 {
    let first = firsts.get((place >> 32) as usize);
    first.copied().unwrap_or(0) + place as u32
}

impl KeyNumbers {
    /// Those of the keys of `drivers`, or `None` when several threads should find them, see
    /// [`KeyNumbers::spread`]. When `!allow_parallel` (small fill that executes inline on 1 thread),
    /// skips redundant `Spread` copies and numbers directly in `number_few`.
    pub fn new(
        shape: &KeyShape,
        drivers: &[DriverKeys],
        allow_parallel: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Self>> {
        let mut own = Self {
            places: AcVec::new_in(allocator.clone()),
            firsts: AcVec::new_in(allocator.clone()),
            keys: AcVec::new_in(allocator.clone()),
        };
        own.firsts.push(0)?;
        let count: usize = drivers.iter().map(|driver| driver.map.len()).sum();
        let threshold = if allow_parallel {
            many_keys_threshold(shape, drivers.len())
        } else {
            usize::MAX
        };
        match drivers {
            // in order the keys have the numbers that they have in the output
            [driver] if driver.is_ordered || count >= ORDERED_KEYS => {
                own.keys.extend(driver.rows())?
            }
            _ if count < threshold => own.number_few(shape, drivers)?,
            _ => return Ok(None),
        }
        Ok(Some(own))
    }

    /// Numbers the keys on this thread.
    fn number_few(&mut self, shape: &KeyShape, drivers: &[DriverKeys]) -> KernelResult<()> {
        let allocator = self.keys.allocator().clone();
        let mut all = KeyMap::new(shape, Tier::detect(), &allocator)?;
        if drivers.len() > 1 && allocator.query_limit().is_none() {
            let max_driver = drivers.iter().map(|d| d.map.len()).max().unwrap_or(0);
            if max_driver > 64 {
                all.reserve(max_driver)?;
            }
        }
        let mut stored = StoredKeys::new(shape.form(), &allocator);
        let mut numbers = AcVec::new_in(allocator.clone());
        for driver in drivers {
            let count = driver.map.len();
            numbers.clear();
            if drivers.len() == 1 {
                numbers.extend(0..count as u32)?;
                self.keys.resize(count, 0)?;
            } else {
                numbers.resize(count, 0)?;
                for (at, numbers) in numbers.chunks_mut(BATCH_ROWS).enumerate() {
                    let keys = driver.map.keys();
                    let start = keys.row(at * BATCH_ROWS);
                    // SAFETY: the map of the driver has as many keys, whose texts it keeps.
                    unsafe {
                        stored.read(start, keys.stride(), numbers.len())?;
                        all.number(&mut stored, numbers)?;
                    }
                }
                self.keys.resize(all.len(), 0)?;
            }
            for (&number, row) in numbers.iter().zip(driver.rows()) {
                if let Some(key) = self.keys.get_mut(number as usize) {
                    *key = row;
                }
            }
            let mut places = AcVec::with_capacity_in(count, allocator.clone())?;
            places.extend(numbers.iter().map(|&number| number as Place))?;
            self.places.push(places)?;
        }
        self.order(drivers)
    }

    /// Those of several drivers with many keys, from what [`KeyNumbers::spread`] made of each
    /// and [`Numberer::number`] of each partition.
    pub fn join(
        drivers: &[DriverKeys],
        places: AcVec<AcVec<Place>>,
        partitions: &[AcVec<u64>],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let count = partitions.iter().map(|keys| keys.len()).sum();
        let mut keys = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut firsts = AcVec::with_capacity_in(partitions.len(), allocator.clone())?;
        for own in partitions {
            firsts.push(keys.len() as u32)?;
            keys.extend_from_slice(own)?;
        }
        let mut own = Self { places, firsts, keys };
        own.order(drivers)?;
        Ok(own)
    }

    /// Gives the keys the order of their first rows, unless there are too many.
    fn order(&mut self, drivers: &[DriverKeys]) -> KernelResult<()> {
        let count = self.keys.len();
        if count >= ORDERED_KEYS {
            return Ok(());
        }
        let allocator = self.keys.allocator().clone();
        let mut order = AcVec::with_capacity_in(count, allocator.clone())?;
        order.extend((0..count as u32).map(|number| (NO_ROW, number)))?;
        for (at, driver) in drivers.iter().enumerate() {
            let numbers = self.of(at);
            for (number, &first) in (0..).zip(driver.firsts.iter()) {
                if let Some(own) = order.get_mut(numbers.of(number) as usize) {
                    own.0 = first.min(own.0);
                }
            }
        }
        order.sort_unstable();
        let mut keys = AcVec::with_capacity_in(count, allocator.clone())?;
        let mut ranks: AcVec<Place> = AcVec::new_in(allocator);
        ranks.resize(count, 0)?;
        for (rank, &(_, number)) in (0..).zip(order.iter()) {
            let number = number as usize;
            if let (Some(own), Some(&key)) = (ranks.get_mut(number), self.keys.get(number)) {
                *own = rank;
                keys.push(key)?;
            }
        }
        self.keys = keys;
        for place in self.places.iter_mut().flat_map(|places| places.iter_mut()) {
            let number = number_at(&self.firsts, *place) as usize;
            *place = ranks.get(number).copied().unwrap_or(0);
        }
        self.firsts.truncate(1);
        Ok(())
    }

    pub fn of(&self, driver: usize) -> Renumbering<'_> {
        Renumbering {
            places: self.places.get(driver).map_or(&[], |places| places),
            firsts: &self.firsts,
        }
    }

    /// The partitions of all keys of `drivers`, sized for parallel numbering without
    /// over-fragmenting medium key counts or collapsing to 1 partition below 65K entries.
    pub fn partitioning(drivers: &[DriverKeys]) -> KernelResult<Partitioning> {
        let count: usize = drivers.iter().map(|driver| driver.map.len()).sum();
        let size = drivers.first().map_or(0, |driver| driver.entry_size());
        let mut part = Partitioning::new(count as u64, size, 0)?;
        let bytes = (count as u64).saturating_mul(size as u64);
        let want = (bytes.div_ceil(1 << 18) as usize).max(drivers.len().next_power_of_two() * 2);
        let bits = (usize::BITS - want.saturating_sub(1).leading_zeros()).clamp(2, 10);
        part.bits = if part.bits == 0 {
            bits
        } else {
            part.bits.min(bits)
        };
        Ok(part)
    }

    /// Takes the keys of a driver to their partitions, each with an [`Entry`] behind it, and
    /// returns them with the places that [`Numberer::number`] fills.
    pub fn spread(
        driver: &DriverKeys,
        partitioning: Partitioning,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<(Spread, AcVec<Place>)> {
        let (keys, form) = (driver.map.keys(), driver.map.form());
        let (size, stride) = (keys.stride(), driver.entry_size());
        let mut places: AcVec<Place> = AcVec::new_in(allocator.clone());
        places.resize(keys.len(), 0)?;
        let all = RowRun { start: keys.row(0) as *const u8, rows: keys.len() };
        // SAFETY: the map has as many keys, here and below.
        let spread =
            unsafe { Spread::of_keys(partitioning, form, tier, all, (size, stride), allocator) };
        let mut spread = spread?;
        let (mut hashes, mut targets) = ([0; CHUNK], [0; CHUNK]);
        for (at, places) in places.chunks_mut(CHUNK).enumerate() {
            let start = keys.row(at * CHUNK);
            unsafe { hash_rows(form, tier, start, size, places.len(), &mut hashes) };
            let targets = targets.get_mut(..places.len()).unwrap_or_default();
            spread.place(partitioning, &hashes, stride, targets)?;
            for (at, (place, &mut target)) in places.iter_mut().zip(targets).enumerate() {
                let key = start + (at * size) as u64;
                let entry = Entry { key, place: &raw mut *place as u64 };
                // SAFETY: the target has room for a key and its entry.
                unsafe {
                    copy_row(key, target, size);
                    ((target as usize + size) as *mut Entry).write_unaligned(entry);
                }
            }
        }
        Ok((spread, places))
    }
}

impl Renew for Numberer {
    fn renew(&mut self, excess: &mut Excess) {
        self.map.renew(excess);
        self.stored.renew(excess);
        self.numbers.renew(excess);
    }
}

impl Numberer {
    pub fn new(shape: &KeyShape, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            map: KeyMap::of_partition(shape, tier, allocator)?,
            stored: StoredKeys::new(shape.form(), allocator),
            numbers: AcVec::new_in(allocator.clone()),
        })
    }

    /// Numbers the keys of the partition `at`, writes their places, and returns the address of
    /// each key.
    ///
    /// # Safety
    /// [`KeyNumbers::spread`] made `buffers`, all of this partition, and no one else reads the
    /// places of these keys. Its drivers are still there.
    pub unsafe fn number(
        &mut self,
        at: usize,
        mut buffers: AcVec<RowBuffer>,
    ) -> KernelResult<AcVec<u64>> {
        let Self { map, stored, numbers } = self;
        let allocator = buffers.allocator().clone();
        let size = map.keys().stride();
        let stride = size + size_of::<Entry>();
        let mut runs = AcVec::new_in(allocator.clone());
        let mut total_entries = 0usize;
        for buffer in buffers.iter_mut() {
            let before = runs.len();
            buffer.runs(stride, &mut runs)?;
            for run in &runs[before..] {
                total_entries += run.rows;
            }
        }
        map.clear();
        if map.allocator().query_limit().is_none() && total_entries > 64 {
            map.reserve((total_entries / 2).clamp(64, 1 << 16))?;
        }
        let mut keys = AcVec::new_in(allocator);
        for run in runs.iter() {
            let run: &RowRun = run;
            for first in (0..run.rows).step_by(BATCH_ROWS) {
                let start = run.start as u64 + (first * stride) as u64;
                numbers.resize(BATCH_ROWS.min(run.rows - first), 0)?;
                // SAFETY: forwarded to the caller, in the whole function.
                unsafe {
                    stored.read(start, stride, numbers.len())?;
                    map.number(stored, numbers)?;
                }
                keys.resize(map.len(), 0)?;
                for (row, &number) in numbers.iter().enumerate() {
                    let entry = start as usize + row * stride + size;
                    let entry = unsafe { (entry as *const Entry).read_unaligned() };
                    unsafe { (entry.place as *mut Place).write((at as u64) << 32 | number as u64) };
                    if let Some(key) = keys.get_mut(number as usize) {
                        *key = entry.key;
                    }
                }
            }
        }
        Ok(keys)
    }
}

#[cfg(test)]
mod scaling_tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::input::{layout, ColumnDesc};
    use crate::kernel::expr::types::SqlType;
    use crate::kernel::key_columns::{KeyPart, SymbolKeys};
    use std::collections::HashSet;
    use std::thread;

    #[test]
    fn w_aware_threshold_and_parallel_numbering_match_inline_oracle() {
        let tas = TestAllocatorState::new();
        {
            let alloc = tas.allocator();
            let long_shape = KeyShape::new(
                &[KeyPart { ty: SqlType::LONG, is_null_equal: true }],
                &alloc,
            )
            .unwrap();
            let hash_shape = KeyShape::new(
                &[
                    KeyPart { ty: SqlType::LONG, is_null_equal: true },
                    KeyPart { ty: SqlType::LONG, is_null_equal: true },
                ],
                &alloc,
            )
            .unwrap();
            assert_eq!(many_keys_threshold(&long_shape, 1), usize::MAX);
            assert_eq!(many_keys_threshold(&long_shape, 2), 32_768);
            assert_eq!(many_keys_threshold(&long_shape, 4), 16_384);
            assert_eq!(many_keys_threshold(&hash_shape, 2), 16_384);
            assert_eq!(many_keys_threshold(&hash_shape, 4), 8_192);

            // 8 drivers x 3,000 keys = 24,000 total entries (> 16,384 threshold for 8T LONG).
            let tier = Tier::detect();
            let n_drv = 8usize;
            let per_drv = 3_000usize;
            let mut drivers = Vec::with_capacity(n_drv);
            let mut expected_keys = HashSet::new();
            for d in 0..n_drv {
                let mut dk = DriverKeys::new(&long_shape, tier, (n_drv, 0), &alloc).unwrap();
                let mut kr = KeyReader::new(&long_shape, &alloc).unwrap();
                let ks: Vec<i64> = (0..per_drv)
                    .map(|i| ((d * 1_000 + i) % 10_000) as i64)
                    .collect();
                for &k in &ks {
                    expected_keys.insert(k);
                }
                let buckets: Vec<i64> = vec![1_000; per_drv];
                let mut nums = vec![0u32; per_drv];
                let desc = ColumnDesc {
                    layout: layout::FIXED,
                    ty: SqlType::LONG.code(),
                    data: ks.as_ptr() as u64,
                    data_size: std::mem::size_of_val(ks.as_slice()) as u64,
                    identity_start: 0,
                    identity_step: 1,
                    ..ColumnDesc::default()
                };
                unsafe {
                    kr.read(&long_shape, &[desc], &[0], per_drv, SymbolKeys::Own, tier)
                        .unwrap();
                    dk.number(&mut kr, &buckets, (d * per_drv) as u64, &mut nums)
                        .unwrap();
                }
                drivers.push(dk);
            }

            // `allow_parallel = false` forces inline `number_few`.
            let inline = KeyNumbers::new(&long_shape, &drivers, false, &alloc)
                .unwrap()
                .expect("allow_parallel=false must number inline");
            assert_eq!(inline.keys.len(), expected_keys.len());

            // `allow_parallel = true` switches to parallel `Spread + Number` at 24K keys on 8T.
            assert!(KeyNumbers::new(&long_shape, &drivers, true, &alloc)
                .unwrap()
                .is_none());
            let part = KeyNumbers::partitioning(&drivers).unwrap();
            assert!(
                part.bits >= 2,
                "expected parallel partitions, got {}",
                part.bits
            );
            let (mut spreads, places): (Vec<_>, Vec<_>) = thread::scope(|s| {
                let mut hs = Vec::new();
                for dk in &drivers {
                    let alloc = alloc.clone();
                    hs.push(s.spawn(move || KeyNumbers::spread(dk, part, tier, &alloc).unwrap()));
                }
                hs.into_iter().map(|h| h.join().unwrap()).unzip()
            });
            let size = drivers[0].entry_size();
            let mut out_parts = Vec::with_capacity(part.count());
            let mut num = Numberer::new(&long_shape, tier, &alloc).unwrap();
            for at in 0..part.count() {
                let mut bufs = AcVec::new_in(alloc.clone());
                for sp in &mut spreads {
                    sp.take(part, at, size, &mut bufs).unwrap();
                }
                out_parts.push(unsafe { num.number(at, bufs).unwrap() });
            }
            let mut ac_places = AcVec::new_in(alloc.clone());
            for p in places {
                ac_places.push(p).unwrap();
            }
            let parallel = KeyNumbers::join(&drivers, ac_places, &out_parts, &alloc).unwrap();
            assert_eq!(parallel.keys.len(), expected_keys.len());
            // Verify every driver's per-key number maps to the exact same key value across both paths.
            for (d, drv) in drivers.iter().enumerate() {
                let n = drv.map.len();
                let in_renum = inline.of(d);
                let par_renum = parallel.of(d);
                for k_idx in 0..n as u32 {
                    let in_num = in_renum.of(k_idx) as usize;
                    let par_num = par_renum.of(k_idx) as usize;
                    let in_val = unsafe { *(inline.keys[in_num] as *const i64) };
                    let par_val = unsafe { *(parallel.keys[par_num] as *const i64) };
                    assert_eq!(
                        par_val, in_val,
                        "key value mismatch at driver {d} key {k_idx}"
                    );
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
