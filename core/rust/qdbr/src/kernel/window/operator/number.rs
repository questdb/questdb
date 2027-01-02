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

//! Numbers for the partitions of a group.
//!
//! One pass over the rows gives each of them the number of its partition, and counts the rows
//! of each. From the counts follows where every partition starts, whatever the ORDER BY: all
//! orders have the partitions one after another by their number. No later step compares a key.
//!
//! For windows that keep the order of the input, the counts replace the sort: a second pass
//! puts each row at the next place of its partition. For the others the number, a small
//! integer, is the first key of the sort.
//!
//! The calls for a large group number the keys of their own rows, one without the others.
//! [`Numbering::link`] then numbers the keys of all calls.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::{KeyShape, StoredKeys};
use crate::kernel::key_map::KeyMap;
use crate::kernel::row_store::RowArray;
use crate::kernel::simd::Tier;
use crate::kernel::window::marks::Marks;
use crate::kernel::window::memory::Shared;
use crate::kernel::window::operator::order::Sources;
use crate::kernel::BATCH_ROWS;
use std::ops::Range;
use std::simd::cmp::SimdPartialEq;
use std::simd::Simd;
use std::sync::{Mutex, PoisonError};

/// The most partitions for which each has a pass of its own over the rows. One pass for all
/// adds to the same few counters over and over, and each addition waits for the one before
/// it. Counting and placing a row takes, in nanoseconds on an ARM core:
///
/// | partitions | a pass each | one pass |
/// |-----------:|------------:|---------:|
/// |          1 |        0.45 |     2.61 |
/// |          2 |        0.84 |     3.05 |
/// |          3 |        1.22 |     2.24 |
/// |          4 |        1.58 |     1.68 |
/// |          8 |        3.05 |     1.27 |
/// |        100 |           - |     0.81 |
const FEW: usize = 3;

/// What a thread numbers keys with.
pub(super) struct Numberer {
    map: KeyMap,
    keys: StoredKeys,
}

impl Numberer {
    pub fn new(shape: &KeyShape, tier: Tier, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            map: KeyMap::of_partition(shape, tier, allocator)?,
            keys: StoredKeys::new(shape.form(), allocator),
        })
    }

    /// Writes the numbers of the keys of rows from `start` on, one for each of `numbers`,
    /// which are at most [`BATCH_ROWS`].
    ///
    /// # Safety
    /// The rows lie `stride` bytes apart, start with a key, and their texts last as long as
    /// the numbers.
    unsafe fn number(
        &mut self,
        start: u64,
        stride: usize,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in both calls.
        unsafe {
            self.keys.read(start, stride, numbers.len())?;
            self.map.number(&mut self.keys, numbers)
        }
    }
}

/// The partitions of the rows of a call.
struct Part {
    /// The keys, unless one call has all rows.
    keys: RowArray,
    /// By number of the call: the number of the partition in the group.
    numbers: AcVec<u32>,
    /// By number of the call: how many rows it has, and from [`Numbering::link`] on the place
    /// of the next one of them.
    places: AcVec<usize>,
}

/// The partition of each row of a group.
pub(super) struct Numbering {
    rows: usize,
    calls: usize,
    /// By row: the number of its partition among those of its call, or in the group once it is
    /// translated.
    numbers: Shared<u32>,
    parts: AcVec<Mutex<Part>>,
    /// The addresses of the rows by partition, once they are placed.
    placed: Shared<u64>,
}

impl Numbering {
    pub fn new(allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            rows: 0,
            calls: 0,
            numbers: Shared::new(0, allocator)?,
            parts: AcVec::new_in(allocator.clone()),
            placed: Shared::new(0, allocator)?,
        })
    }

    /// Begins with another group, of `rows` rows, which `calls` calls share: one, or as many as
    /// the rows have tasks. `is_placed`: [`Numbering::place`] follows.
    pub fn begin(&mut self, rows: usize, calls: usize, is_placed: bool) -> KernelResult<()> {
        let allocator = self.parts.allocator().clone();
        self.numbers.reserve(rows, &allocator)?;
        if is_placed {
            self.placed.reserve(rows, &allocator)?;
        }
        (self.rows, self.calls) = (rows, calls);
        for part in self.parts.iter_mut() {
            let part = part.get_mut().unwrap_or_else(PoisonError::into_inner);
            part.numbers.clear();
            part.places.clear();
        }
        while self.parts.len() < calls {
            self.parts.push(Mutex::new(Part {
                keys: RowArray::new(8, &allocator)?,
                numbers: AcVec::new_in(allocator.clone()),
                places: AcVec::new_in(allocator.clone()),
            }))?;
        }
        Ok(())
    }

    pub fn calls(&self) -> usize {
        self.calls
    }

    fn rows_of(&self, call: usize) -> Range<usize> {
        match self.calls {
            1 => 0..self.rows,
            calls => {
                let start = ((call as u128 * self.rows as u128) / calls as u128) as usize;
                let end = (((call + 1) as u128 * self.rows as u128) / calls as u128) as usize;
                start..end
            }
        }
    }

    /// Numbers the keys of the rows of call `call`.
    ///
    /// # Safety
    /// The rows are written, and their texts readable. No other call has the same number.
    pub unsafe fn number(
        &self,
        numberer: &mut Numberer,
        sources: &Sources,
        call: usize,
    ) -> KernelResult<()> {
        let mut part = self.parts[call]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (stride, mut row) = (sources.stride(), self.rows_of(call).start);
        numberer.map.clear();
        sources.for_each_run(self.rows_of(call), |start, rows| {
            for from in (0..rows).step_by(BATCH_ROWS) {
                let len = BATCH_ROWS.min(rows - from);
                // SAFETY: the rows are those of the call; the rest is forwarded to the caller.
                let numbers = unsafe {
                    let numbers = self.numbers.write(row..row + len)?;
                    numberer.number(start + (from * stride) as u64, stride, numbers)?;
                    numbers
                };
                part.places.resize(numberer.map.len(), 0)?;
                count(numbers, &mut part.places);
                row += len;
            }
            Ok(())
        })?;
        if self.calls > 1 {
            // the texts of the keys are those of the rows
            part.keys = numberer.map.take()?;
        }
        Ok(())
    }

    /// Numbers the partitions of all calls, once these ended, and returns where they start.
    /// `numberer` makes one for the keys of several calls.
    ///
    /// # Safety
    /// The texts of the rows are readable.
    pub unsafe fn link(
        &mut self,
        numberer: impl FnOnce() -> KernelResult<Numberer>,
    ) -> KernelResult<Marks> {
        let mut owned = if self.calls > 1 {
            Some(numberer()?)
        } else {
            None
        };
        // SAFETY: forwarded to the caller.
        unsafe { self.link_with(owned.as_mut()) }
    }

    /// Numbers the partitions of all calls using an optional reusable `numberer` (required when
    /// `self.calls > 1`), clearing its map first.
    ///
    /// # Safety
    /// The texts of the rows are readable.
    pub unsafe fn link_with(&mut self, mut numberer: Option<&mut Numberer>) -> KernelResult<Marks> {
        let allocator = self.parts.allocator().clone();
        if let Some(numberer) = numberer.as_deref_mut() {
            numberer.map.clear();
        }
        let mut counts = AcVec::new_in(allocator.clone());
        for part in self.parts[..self.calls].iter_mut() {
            let part = part.get_mut().unwrap_or_else(PoisonError::into_inner);
            let keys = part.places.len();
            match numberer.as_deref_mut() {
                None => {
                    part.numbers.extend(0..keys as u32)?;
                    counts.resize(keys, 0)?;
                }
                Some(numberer) => {
                    part.numbers.resize(keys, 0)?;
                    for (at, numbers) in part.numbers.chunks_mut(BATCH_ROWS).enumerate() {
                        let first = part.keys.row(at * BATCH_ROWS);
                        // SAFETY: the rows of the array are keys, whose texts are readable.
                        unsafe { numberer.number(first, part.keys.stride(), numbers) }?;
                    }
                    counts.resize(numberer.map.len(), 0)?;
                }
            }
            for (&number, rows) in part.numbers.iter().zip(part.places.iter()) {
                counts[number as usize] += rows;
            }
        }
        if i32::try_from(counts.len()).is_err() {
            return Err(KernelError::invalid(
                "more partitions than a sort can tell apart",
            ));
        }
        let mut next = 0;
        for count in counts.iter_mut() {
            next += std::mem::replace(count, next);
        }
        let mut starts = counts;
        let partitions = Marks::of(self.rows, starts.iter().copied(), &allocator)?;
        for part in self.parts[..self.calls].iter_mut() {
            let part = part.get_mut().unwrap_or_else(PoisonError::into_inner);
            for (&number, place) in part.numbers.iter().zip(part.places.iter_mut()) {
                let start = &mut starts[number as usize];
                let rows = std::mem::replace(place, *start);
                *start += rows;
            }
        }
        Ok(partitions)
    }

    /// Puts the rows of call `call` at the places of their partitions, in their order.
    ///
    /// # Safety
    /// The group began with places and is linked. The call has the rows that it numbered, and
    /// no other call has its number.
    pub unsafe fn place(&self, sources: &Sources, call: usize) -> KernelResult<()> {
        let mut part = self.parts[call]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (stride, mut row) = (sources.stride(), self.rows_of(call).start);
        sources.for_each_run(self.rows_of(call), |start, rows| {
            // SAFETY: the call wrote these numbers, and nothing else uses them.
            let numbers = unsafe { self.numbers.write(row..row + rows) }?;
            // SAFETY: the counts of all partitions add up to the rows, so there is a place of
            // its own for each row.
            unsafe { place(numbers, start, stride, &mut part.places, &self.placed) };
            row += rows;
            Ok(())
        })
    }

    /// Replaces the numbers of the rows of call `call` by those in the group.
    ///
    /// # Safety
    /// As for [`Numbering::place`], after which this may come.
    pub unsafe fn translate(&self, call: usize) -> KernelResult<()> {
        if self.calls == 1 {
            return Ok(());
        }
        let part = self.parts[call]
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if is_identity_u32(&part.numbers) {
            return Ok(());
        }
        // SAFETY: the call wrote these numbers, and nothing else uses them.
        for number in unsafe { self.numbers.write(self.rows_of(call)) }? {
            *number = part.numbers[*number as usize];
        }
        Ok(())
    }

    /// The numbers of the partitions of the rows.
    ///
    /// # Safety
    /// They are translated, and nothing writes them any more.
    pub unsafe fn numbers(&self) -> &[u32] {
        // SAFETY: forwarded to the caller.
        unsafe { self.numbers.first(self.rows) }
    }

    /// The addresses of the rows by partition.
    ///
    /// # Safety
    /// The rows are placed.
    pub unsafe fn placed(&self) -> &[u64] {
        // SAFETY: forwarded to the caller.
        unsafe { self.placed.first(self.rows) }
    }
}

/// Returns `true` iff `numbers[i] == i as u32` for every element, using 8-lane SIMD.
fn is_identity_u32(numbers: &[u32]) -> bool {
    let mut expected = Simd::<u32, 8>::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
    let step = Simd::<u32, 8>::splat(8);
    let (chunks, tail) = numbers.as_chunks::<8>();
    for chunk in chunks {
        if !Simd::from_array(*chunk).simd_eq(expected).all() {
            return false;
        }
        expected += step;
    }
    let base = chunks.len() * 8;
    for (i, &val) in tail.iter().enumerate() {
        if val != (base + i) as u32 {
            return false;
        }
    }
    true
}

/// Up to this many partitions, histogram counting uses 4 independent stack arrays to avoid
/// store-to-load forwarding stalls on repeated partition numbers, and placement keeps cursors in
/// a local stack array.
const SMALL_HIST: usize = 16;

/// Adds the rows of each partition to `rows`.
fn count(numbers: &[u32], rows: &mut [usize]) {
    let n = rows.len();
    if n == 1 {
        rows[0] += numbers.len();
        return;
    }
    if n <= SMALL_HIST {
        let mut h0 = [0usize; SMALL_HIST];
        let mut h1 = [0usize; SMALL_HIST];
        let mut h2 = [0usize; SMALL_HIST];
        let mut h3 = [0usize; SMALL_HIST];
        let (chunks, rest) = numbers.as_chunks::<4>();
        for &[a, b, c, d] in chunks {
            h0[a as usize] += 1;
            h1[b as usize] += 1;
            h2[c as usize] += 1;
            h3[d as usize] += 1;
        }
        for &number in rest {
            h0[number as usize] += 1;
        }
        for (i, slot) in rows.iter_mut().enumerate() {
            *slot += h0[i] + h1[i] + h2[i] + h3[i];
        }
        return;
    }
    for &number in numbers {
        rows[number as usize] += 1;
    }
}

/// Writes the addresses of the rows from `start` on, `stride` bytes apart, to the next places
/// of their partitions.
///
/// # Safety
/// The places are positions of `placed` that nothing else uses.
unsafe fn place(
    numbers: &[u32],
    start: u64,
    stride: usize,
    places: &mut [usize],
    placed: &Shared<u64>,
) {
    if places.len() == 1 {
        let place = &mut places[0];
        let base = *place;
        let step = stride as u64;
        for at in 0..numbers.len() {
            // SAFETY: forwarded to the caller.
            unsafe { placed.put(base + at, start + at as u64 * step) };
        }
        *place = base + numbers.len();
        return;
    }
    if places.len() > FEW {
        if places.len() <= SMALL_HIST {
            let mut local = [0usize; SMALL_HIST];
            local[..places.len()].copy_from_slice(places);
            for (at, &number) in numbers.iter().enumerate() {
                let place = &mut local[number as usize];
                // SAFETY: forwarded to the caller.
                unsafe { placed.put(*place, start + (at * stride) as u64) };
                *place += 1;
            }
            places.copy_from_slice(&local[..places.len()]);
            return;
        }
        for (at, &number) in numbers.iter().enumerate() {
            let place = &mut places[number as usize];
            // SAFETY: forwarded to the caller, here and below.
            unsafe { placed.put(*place, start + (at * stride) as u64) };
            *place += 1;
        }
        return;
    }
    const CHUNK: usize = 256;
    let mut own = [0; CHUNK];
    for (own_number, place) in (0..).zip(places) {
        for (chunk, numbers) in numbers.chunks(CHUNK).enumerate() {
            let first = start + (chunk * CHUNK * stride) as u64;
            let mut rows = 0;
            for (at, &number) in numbers.iter().enumerate() {
                // the next row of the partition writes over one of another
                own[rows % CHUNK] = first + (at * stride) as u64;
                rows += (number == own_number) as usize;
            }
            for (at, &row) in own[..rows].iter().enumerate() {
                unsafe { placed.put(*place + at, row) };
            }
            *place += rows;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn is_identity_u32_and_rows_of_cover_boundaries() {
        for len in 0..=33 {
            let mut v: Vec<u32> = (0..len as u32).collect();
            assert!(is_identity_u32(&v), "len {len}");
            for bad in 0..len {
                v[bad] = bad as u32 + 1;
                assert!(!is_identity_u32(&v), "len {len} bad {bad}");
                v[bad] = bad as u32;
            }
        }

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut numbering = Numbering::new(&alloc).unwrap();
        for rows in [0usize, 1, 7, 100, 1_009] {
            for calls in 1..=16 {
                numbering.begin(rows, calls, false).unwrap();
                let mut cursor = 0;
                for c in 0..calls {
                    let r = numbering.rows_of(c);
                    assert_eq!(r.start, cursor);
                    assert!(r.start <= r.end && r.end <= rows);
                    cursor = r.end;
                }
                assert_eq!(cursor, rows);
            }
        }
        drop((numbering, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
