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

//! Partitions by the hash of a key: how many, which one a row goes to, and the rows of
//! one driver by partition.
//!
//! Every blocking kernel that brings the rows of a key together works in the same two
//! phases. Drivers collect rows without a lock, each into a [`Spread`] of its own, and
//! then threads take a partition each, from the spreads of all drivers. The rows of a key
//! meet in one partition because all kernels hash a key alike, see
//! [`key_columns`](crate::kernel::key_columns): so the result of a kernel, partition by
//! partition, is already partitioned for the next one with the same key.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::key_columns::{hash_rows, KeyForm};
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{copy_row, RowBuffer, RowRun};
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, CHUNK};

/// The bytes of rows that a partition should have: the second-level cache of a core
/// holds them with an index over them.
const PARTITION_BYTES: usize = 1 << 18;
const MIN_BITS: u32 = 6;
const MAX_BITS: u32 = 10;
/// The partitions of an input of which nothing tells the size.
const DEFAULT_BITS: u32 = 8;
const MAX_PRIOR_BITS: u32 = 16;
/// The rows of all drivers together below which one thread is faster than several.
const PARALLEL_ROWS: usize = 1 << 16;
/// The same for drivers that run already, so that no thread has to start.
const SHARED_ROWS: usize = 1 << 14;
/// The rows of a partition that take a thread longer than to get hold of it.
const PARTITION_ROWS: usize = 1 << 11;
/// The rows from which a driver spreads what it collects. One that ends with fewer leaves
/// them in one buffer, for a task to spread when all drivers together have many rows.
const SPREAD_ROWS: usize = 1 << 14;

/// How the hash of a key picks the partition of a row.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Partitioning {
    /// The top bits that the hashes of all rows share, because the input was
    /// partitioned by them.
    pub prior_bits: u32,
    /// The bits below those that pick the partition of a row.
    pub bits: u32,
}

impl Partitioning {
    /// Partitions for about `rows` rows of `stride` bytes, or 0 rows when nothing tells.
    pub fn new(rows: u64, stride: usize, prior_bits: u32) -> KernelResult<Self> {
        if prior_bits > MAX_PRIOR_BITS {
            return Err(KernelError::invalid(format!(
                "an input in 2^{prior_bits} parts"
            )));
        }
        let bits = if rows == 0 {
            DEFAULT_BITS
        } else {
            let bytes = rows.saturating_mul(stride as u64);
            let parts = (bytes / PARTITION_BYTES as u64).max(1);
            (u64::BITS - (parts - 1).leading_zeros()).clamp(MIN_BITS, MAX_BITS)
        };
        Ok(Self { prior_bits, bits })
    }

    /// The same, or a single partition when `rows`, the rows of all drivers, are few.
    pub fn for_rows(self, rows: usize) -> Self {
        let bits = if rows < PARALLEL_ROWS { 0 } else { self.bits };
        Self { bits, ..self }
    }

    /// As [`Partitioning::for_rows`], for rows that `drivers` drivers take by partition at once, or
    /// fewer partitions, see [`Partitioning::most_bits`].
    pub fn for_drivers(self, rows: usize, drivers: usize) -> Self {
        let is_parallel = rows >= PARALLEL_ROWS || drivers > 1 && rows >= SHARED_ROWS;
        let bits = if is_parallel {
            self.bits.min(Self::most_bits(rows))
        } else {
            0
        };
        Self { bits, ..self }
    }

    /// The bits of the most partitions of `rows` rows that are worth a task each.
    pub fn most_bits(rows: usize) -> u32 {
        (rows / PARTITION_ROWS).checked_ilog2().unwrap_or(0)
    }

    /// The number of partitions.
    pub fn count(self) -> usize {
        1 << self.bits
    }

    #[inline(always)]
    pub fn of(self, hash: u64) -> usize {
        // of 64 bits no partition needs any: the shift wraps to 0, and the mask keeps none
        let shift = u64::BITS - self.prior_bits - self.bits;
        hash.wrapping_shr(shift) as usize & (self.count() - 1)
    }
}

/// One partition's [`RowBuffer`], padded to 64 bytes so `parts[part]` indexes by a shift instead
/// of multiplying by 56 and each partition occupies its own cache line.
#[repr(align(64))]
struct Part(RowBuffer);

const _: () = assert!(size_of::<Part>() == 64);

impl std::ops::Deref for Part {
    type Target = RowBuffer;

    #[inline(always)]
    fn deref(&self) -> &RowBuffer {
        &self.0
    }
}

impl std::ops::DerefMut for Part {
    #[inline(always)]
    fn deref_mut(&mut self) -> &mut RowBuffer {
        &mut self.0
    }
}

/// The rows of one driver, each of which starts with the word of its key: in one buffer
/// as long as there are few, then in one per partition. Rows of `stride` bytes, the same
/// for all calls.
pub struct Spread {
    /// None before the first row.
    parts: AcVec<Part>,
    rows: usize,
}

impl Renew for Spread {
    fn renew(&mut self, excess: &mut Excess) {
        for part in self.parts.iter().skip(1) {
            excess.takes(part.allocated_bytes());
        }
        self.parts.truncate(1);
        self.parts.iter_mut().for_each(|part| part.renew(excess));
        if self.parts.first().is_none_or(|part| !part.has_memory())
            && excess.takes(self.parts.capacity() * size_of::<Part>())
        {
            self.parts = AcVec::new_in(self.parts.allocator().clone());
        }
        self.rows = 0;
    }
}

impl Spread {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self { parts: AcVec::new_in(allocator.clone()), rows: 0 }
    }

    /// One whose rows go to their partitions at once.
    pub fn of_partitions(
        partitioning: Partitioning,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Self::of_partitions_fixed_chunk(partitioning, 0, allocator)
    }

    /// One whose rows go to their partitions at once, capping each partition's subsequent chunks
    /// at `fixed_chunk` bytes when non-zero (used by Grouping Guard 2 when `bits >= 10`).
    pub fn of_partitions_fixed_chunk(
        partitioning: Partitioning,
        fixed_chunk: u32,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            parts: empty_parts_fixed_chunk(partitioning.count(), fixed_chunk, allocator)?,
            rows: 0,
        })
    }

    /// The number of partition slots currently held by this spread.
    #[inline(always)]
    pub fn part_count(&self) -> usize {
        self.parts.len()
    }

    /// Reserves 64 contiguous bytes in partition `part_idx` for a full SWWC cache-line flush
    /// without touching `self.rows` (caller commits the batch total via [`Spread::add_rows`] once
    /// after the scatter loop).
    ///
    /// # Safety
    /// `part_idx < self.part_count()`.
    #[inline(always)]
    pub unsafe fn add_line_64_raw_unchecked(&mut self, part_idx: usize) -> KernelResult<*mut u8> {
        debug_assert!(part_idx < self.parts.len());
        // SAFETY: caller guarantees `part_idx < self.parts.len()`.
        unsafe { self.parts.get_unchecked_mut(part_idx) }.add_line_64()
    }

    /// Reserves `burst_bytes` contiguous bytes in partition `part_idx` for a multi-line SWWC burst
    /// flush (`burst_bytes` is a non-zero multiple of 64) without touching `self.rows` (caller
    /// commits the batch total via [`Spread::add_rows`] once after the scatter loop).
    ///
    /// # Safety
    /// `part_idx < self.part_count()`.
    #[inline(always)]
    pub unsafe fn add_burst_raw_unchecked(
        &mut self,
        part_idx: usize,
        burst_bytes: usize,
    ) -> KernelResult<*mut u8> {
        debug_assert!(part_idx < self.parts.len());
        // SAFETY: caller guarantees `part_idx < self.parts.len()`.
        unsafe { self.parts.get_unchecked_mut(part_idx) }.add_burst(burst_bytes)
    }

    /// Advances `self.rows` by `rows` after batched [`Spread::add_line_64_raw_unchecked`] or
    /// [`Spread::add_burst_raw_unchecked`] writes.
    #[inline(always)]
    pub fn add_rows(&mut self, rows: usize) {
        self.rows += rows;
    }

    /// Reserves room for `rows` contiguous rows of `stride` bytes in partition `part_idx`
    /// (for flushing partial SWWC cache lines), advancing `self.rows`.
    pub fn add_run_part(
        &mut self,
        part_idx: usize,
        stride: usize,
        rows: usize,
    ) -> KernelResult<*mut u8> {
        let part = self.parts.get_mut(part_idx).ok_or_else(no_partition)?;
        let ptr = part.add_run(stride, rows)?;
        self.rows += rows;
        Ok(ptr)
    }

    /// One for a row of `stride` bytes for each of `keys`, rows of `key_stride` bytes that start
    /// with their key: each partition has room for its own, and no more.
    ///
    /// # Safety
    /// The keys are written.
    pub unsafe fn of_keys(
        partitioning: Partitioning,
        form: KeyForm,
        tier: Tier,
        keys: RowRun,
        (key_stride, stride): (usize, usize),
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut rows = [0; 1 << MAX_BITS];
        let mut hashes = [0; CHUNK];
        for from in (0..keys.rows).step_by(CHUNK) {
            let count = CHUNK.min(keys.rows - from);
            let start = keys.start as u64 + (from * key_stride) as u64;
            // SAFETY: forwarded to the caller.
            unsafe { hash_rows(form, tier, start, key_stride, count, &mut hashes) };
            for &hash in hashes.iter().take(count) {
                if let Some(rows) = rows.get_mut(partitioning.of(hash)) {
                    *rows += 1;
                }
            }
        }
        let mut parts = AcVec::with_capacity_in(partitioning.count(), allocator.clone())?;
        for &rows in rows.iter().take(partitioning.count()) {
            parts.push(Part(RowBuffer::with_rows(stride, rows, allocator)?))?;
        }
        Ok(Self { parts, rows: 0 })
    }

    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Total memory currently held by this spread's row buffers.
    pub fn allocated_bytes(&self) -> usize {
        self.parts.iter().map(|part| part.allocated_bytes()).sum()
    }

    /// Moves everything out, for a task that splits the rows.
    pub fn take_all(&mut self) -> Self {
        let allocator = self.parts.allocator().clone();
        Self {
            parts: std::mem::replace(&mut self.parts, AcVec::new_in(allocator)),
            rows: std::mem::take(&mut self.rows),
        }
    }

    pub fn is_partitioned(&self) -> bool {
        self.parts.len() > 1
    }

    /// Adds the runs of all rows to `runs`.
    pub fn runs(&mut self, stride: usize, runs: &mut AcVec<RowRun>) -> KernelResult<()> {
        self.parts
            .iter_mut()
            .try_for_each(|part| part.runs(stride, runs))
    }

    /// Makes room for a row for each of `targets`, and writes its address there. `hashes` has
    /// the hash of each row once the driver spreads them.
    pub fn place(
        &mut self,
        partitioning: Partitioning,
        hashes: &[u64],
        stride: usize,
        targets: &mut [u64],
    ) -> KernelResult<()> {
        if let Some(part) = self.only_part()? {
            let result = part.add_each(stride, targets);
            self.rows = part.count(stride);
            return result;
        }
        if hashes.len() < targets.len() {
            return Err(KernelError::invalid("fewer hashes than rows to place"));
        }
        if !targets.is_empty() && stride == 0 {
            return Err(KernelError::invalid("row buffer stride must not be zero"));
        }
        let mut placed = 0usize;
        let shift = u64::BITS - partitioning.prior_bits - partitioning.bits;
        let mask = partitioning.count() - 1;
        let result = (|| -> KernelResult<()> {
            let parts = self.parts_of(partitioning)?;
            for (target, &hash) in targets.iter_mut().zip(hashes) {
                let idx = hash.wrapping_shr(shift) as usize & mask;
                // SAFETY: `idx < partitioning.count() == parts.len()`.
                let part = unsafe { parts.get_unchecked_mut(idx) };
                *target = part.add_nonzero(stride)? as u64;
                placed += 1;
            }
            Ok(())
        })();
        self.rows += placed;
        result
    }

    /// As [`Spread::place`], but a row whose flag in `is_left_out` is set gets the address
    /// `dump`.
    pub fn place_some(
        &mut self,
        partitioning: Partitioning,
        hashes: &[u64],
        stride: usize,
        is_left_out: &[bool],
        dump: u64,
        targets: &mut [u64],
    ) -> KernelResult<()> {
        if is_left_out.len() < targets.len() {
            return Err(KernelError::invalid(
                "fewer filter flags than rows to place",
            ));
        }
        let mut placed = 0usize;
        if self.parts.len() <= 1 {
            let result = (|| -> KernelResult<()> {
                if let Some(part) = self.only_part()? {
                    for (target, &is_left_out) in targets.iter_mut().zip(is_left_out) {
                        *target = if is_left_out {
                            dump
                        } else {
                            let row = part.add(stride)? as u64;
                            placed += 1;
                            row
                        };
                    }
                }
                Ok(())
            })();
            self.rows += placed;
            return result;
        }
        if hashes.len() < targets.len() {
            return Err(KernelError::invalid("fewer hashes than rows to place"));
        }
        let result = (|| -> KernelResult<()> {
            let parts = self.parts_of(partitioning)?;
            for ((target, &is_left_out), &hash) in targets.iter_mut().zip(is_left_out).zip(hashes) {
                *target = if is_left_out {
                    dump
                } else {
                    // SAFETY: a hash has one of the partitions.
                    let part = unsafe { parts.get_unchecked_mut(partitioning.of(hash)) };
                    let row = part.add(stride)? as u64;
                    placed += 1;
                    row
                };
            }
            Ok(())
        })();
        self.rows += placed;
        result
    }

    /// The one buffer of all rows, until they are in those of their partitions.
    fn only_part(&mut self) -> KernelResult<Option<&mut RowBuffer>> {
        if self.parts.is_empty() {
            let part = Part(RowBuffer::new(self.parts.allocator()));
            self.parts.push(part)?;
        }
        Ok(match &mut *self.parts {
            [part] => Some(&mut part.0),
            _ => None,
        })
    }

    /// The buffers of the partitions, once the rows are in them.
    fn parts_of(&mut self, partitioning: Partitioning) -> KernelResult<&mut [Part]> {
        let parts = self.parts.get_mut(..partitioning.count());
        parts.ok_or_else(no_partition)
    }

    /// Whether to [`Spread::split`] the rows now.
    pub fn is_due(&self, partitioning: Partitioning) -> bool {
        !self.is_partitioned() && partitioning.bits > 0 && self.rows >= SPREAD_ROWS
    }

    /// Moves the rows from one buffer into those of their partitions, and calls `moved`
    /// with the old and the new address of each.
    pub fn split(
        &mut self,
        partitioning: Partitioning,
        form: KeyForm,
        tier: Tier,
        stride: usize,
        moved: impl FnMut(u64, u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let part_of = |start, len, parts: &mut [u64; CHUNK]| {
            // SAFETY: the rows are written and start with their word.
            unsafe { hash_rows(form, tier, start, stride, len, parts) };
            for part in parts.iter_mut().take(len) {
                *part = partitioning.of(*part) as u64;
            }
        };
        self.split_by(partitioning.count(), stride, tier, part_of, moved)
    }

    /// As [`Spread::split`], into `count` partitions, from whichever the rows are in.
    /// `part_of` writes the partitions of a number of rows from an address on.
    ///
    /// When memory headroom allows, rows are counted per partition first so each partition gets
    /// one exact chunk (cutting cross-thread allocator contention when other threads free them).
    pub fn split_by(
        &mut self,
        count: usize,
        stride: usize,
        tier: Tier,
        part_of: impl Fn(u64, usize, &mut [u64; CHUNK]),
        mut moved: impl FnMut(u64, u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        let allocator = self.parts.allocator().clone();
        let mut runs = AcVec::new_in(allocator.clone());
        self.runs(stride, &mut runs)?;
        let count_bytes = self
            .rows
            .saturating_mul(size_of::<u16>())
            .saturating_add(count.saturating_mul(2 * size_of::<usize>()));
        let needed = count_bytes
            .saturating_add(self.rows.saturating_mul(stride))
            .saturating_add(count.saturating_mul(size_of::<Part>()));
        if count <= u16::MAX as usize + 1 && allocator.has_room(needed) {
            match self.prepare_counted(count, stride, &runs, &part_of, &allocator) {
                Ok((own, parts, mut next)) => {
                    let mut own = &own[..];
                    for run in runs.iter() {
                        let run: &RowRun = run;
                        let (parts, rest) = own.split_at(run.rows);
                        own = rest;
                        // SAFETY: `count_parts` validated every partition index and exact row count.
                        dispatch(
                            tier,
                            MoveRows {
                                run,
                                stride,
                                parts,
                                next: &mut next,
                                moved: &mut moved,
                            },
                        )?;
                    }
                    self.parts = parts;
                    return Ok(());
                }
                Err(err) if err.is_out_of_memory() => {
                    // Concurrent workers may have consumed headroom between `has_room` and scratch
                    // allocation; fall back cleanly to the streaming split path.
                }
                Err(err) => return Err(err),
            }
        }
        let mut parts = empty_parts(count, &allocator)?;
        let mut own = [0; CHUNK];
        for run in runs.iter() {
            let run: &RowRun = run;
            for from in (0..run.rows).step_by(CHUNK) {
                let len = CHUNK.min(run.rows - from);
                let start = run.start as u64 + (from * stride) as u64;
                part_of(start, len, &mut own);
                for (i, &part) in own.iter().take(len).enumerate() {
                    let from = start + (i * stride) as u64;
                    let part = parts.get_mut(part as usize);
                    let to = part.ok_or_else(no_partition)?.add(stride)?;
                    // SAFETY: both rows are `stride` bytes, of different buffers.
                    unsafe { copy_row(from, to as u64, stride) };
                    moved(from, to as u64)?;
                }
            }
        }
        self.parts = parts;
        Ok(())
    }

    /// Pre-counts partition assignments and sizes one contiguous run per partition.
    fn prepare_counted(
        &self,
        count: usize,
        stride: usize,
        runs: &[RowRun],
        part_of: &impl Fn(u64, usize, &mut [u64; CHUNK]),
        allocator: &QdbAllocator,
    ) -> KernelResult<(AcVec<u16>, AcVec<Part>, AcVec<u64>)> {
        let mut own = AcVec::with_capacity_in(self.rows, allocator.clone())?;
        let mut rows = AcVec::new_in(allocator.clone());
        rows.resize(count, 0usize)?;
        for run in runs.iter() {
            count_parts(*run, stride, part_of, &mut own, &mut rows)?;
        }
        let mut parts = empty_parts(count, allocator)?;
        let mut next = AcVec::with_capacity_in(count, allocator.clone())?;
        for (part, &rows) in parts.iter_mut().zip(rows.iter()) {
            next.push(part.add_run(stride, rows)? as u64)?;
        }
        drop(rows);
        Ok((own, parts, next))
    }

    /// Moves the buffers with the rows of the partition `at` to `buffers`, and returns
    /// their number of rows. With a single partition those are all rows, however the
    /// driver spread them.
    pub fn take(
        &mut self,
        partitioning: Partitioning,
        at: usize,
        stride: usize,
        buffers: &mut AcVec<RowBuffer>,
    ) -> KernelResult<usize> {
        self.take_of(partitioning.count(), at, stride, buffers)
    }

    /// As [`Spread::take`], of `count` partitions. A driver may have spread its rows to a multiple
    /// of them, by more bits of the hash.
    pub fn take_of(
        &mut self,
        count: usize,
        at: usize,
        stride: usize,
        buffers: &mut AcVec<RowBuffer>,
    ) -> KernelResult<usize> {
        let parts = self.parts.len() / count;
        debug_assert!(parts > 0 || self.rows == 0, "rows without a partition");
        let own = at * parts..(at + 1) * parts;
        let allocator = self.parts.allocator().clone();
        let mut rows = 0;
        for part in self.parts.get_mut(own).unwrap_or_default() {
            let fixed = part.0.fixed_chunk();
            let buffer =
                std::mem::replace(&mut part.0, RowBuffer::new_fixed_chunk(fixed, &allocator));
            let count = buffer.count(stride);
            if count > 0 {
                rows += count;
                buffers.push(buffer)?;
            }
        }
        self.rows -= rows;
        Ok(rows)
    }

    /// Replaces an empty partition slot (previously drained by [`Spread::take`]) with `buffer`
    /// holding `rows` packed rows.
    pub fn put_part(
        &mut self,
        partitioning: Partitioning,
        partition: usize,
        buffer: RowBuffer,
        rows: usize,
    ) -> KernelResult<()> {
        let parts = self.parts_of(partitioning)?;
        let part = parts.get_mut(partition).ok_or_else(no_partition)?;
        debug_assert!(part.0.allocated_bytes() == 0);
        part.0 = buffer;
        self.rows += rows;
        Ok(())
    }
}

/// Adds the partition of each row of `run` to `own`, and one to its `rows` for each.
fn count_parts(
    run: RowRun,
    stride: usize,
    part_of: impl Fn(u64, usize, &mut [u64; CHUNK]),
    own: &mut AcVec<u16>,
    rows: &mut [usize],
) -> KernelResult<()> {
    let mut parts = [0; CHUNK];
    for from in (0..run.rows).step_by(CHUNK) {
        let len = CHUNK.min(run.rows - from);
        part_of(run.start as u64 + (from * stride) as u64, len, &mut parts);
        for &part in parts.iter().take(len) {
            *rows.get_mut(part as usize).ok_or_else(no_partition)? += 1;
        }
        let parts = parts.map(|part| part as u16);
        own.extend_from_slice(parts.get(..len).unwrap_or_default())?;
    }
    Ok(())
}

/// Moves a run of rows into per-partition buffers, compiled for the active SIMD tier.
struct MoveRows<'a, F> {
    run: &'a RowRun,
    stride: usize,
    parts: &'a [u16],
    next: &'a mut [u64],
    moved: &'a mut F,
}

impl<F: FnMut(u64, u64) -> KernelResult<()>> SimdTask for MoveRows<'_, F> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> KernelResult<()> {
        // SAFETY: `Spread::split_by` constructs `MoveRows` only after `prepare_counted`
        // validated every partition index and allocated exact room for every run's rows.
        unsafe { move_rows(self.run, self.stride, self.parts, self.next, self.moved) }
    }
}

/// Moves each row of `run` to the address that its partition in `parts` has in `next`, and that
/// one behind the row.
///
/// # Safety
/// `next` has an address for each partition, with room for its rows, which are `stride` bytes.
#[inline(always)]
unsafe fn move_rows(
    run: &RowRun,
    stride: usize,
    parts: &[u16],
    next: &mut [u64],
    moved: &mut impl FnMut(u64, u64) -> KernelResult<()>,
) -> KernelResult<()> {
    /// Rows of `SIZE` bytes, in a loop that knows their size.
    ///
    /// # Safety
    /// As for [`move_rows`].
    #[inline(always)]
    unsafe fn each<const SIZE: usize>(
        mut from: u64,
        parts: &[u16],
        next: &mut [u64],
        moved: &mut impl FnMut(u64, u64) -> KernelResult<()>,
    ) -> KernelResult<()> {
        for &part in parts {
            // SAFETY: forwarded to the caller.
            let to = unsafe {
                let next = next.get_unchecked_mut(part as usize);
                let to = *next;
                copy_row(from, to, SIZE);
                *next = to + SIZE as u64;
                to
            };
            moved(from, to)?;
            from += SIZE as u64;
        }
        Ok(())
    }
    let from = run.start as u64;
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match stride {
            8 => each::<8>(from, parts, next, moved),
            16 => each::<16>(from, parts, next, moved),
            24 => each::<24>(from, parts, next, moved),
            32 => each::<32>(from, parts, next, moved),
            40 => each::<40>(from, parts, next, moved),
            48 => each::<48>(from, parts, next, moved),
            56 => each::<56>(from, parts, next, moved),
            64 => each::<64>(from, parts, next, moved),
            72 => each::<72>(from, parts, next, moved),
            80 => each::<80>(from, parts, next, moved),
            88 => each::<88>(from, parts, next, moved),
            96 => each::<96>(from, parts, next, moved),
            104 => each::<104>(from, parts, next, moved),
            112 => each::<112>(from, parts, next, moved),
            120 => each::<120>(from, parts, next, moved),
            128 => each::<128>(from, parts, next, moved),
            _ => {
                for (at, &part) in parts.iter().enumerate() {
                    let from = from + (at * stride) as u64;
                    let next = next.get_unchecked_mut(part as usize);
                    let to = std::mem::replace(next, *next + stride as u64);
                    copy_row(from, to, stride);
                    moved(from, to)?;
                }
                Ok(())
            }
        }
    }
}

fn empty_parts(count: usize, allocator: &QdbAllocator) -> KernelResult<AcVec<Part>> {
    empty_parts_fixed_chunk(count, 0, allocator)
}

fn empty_parts_fixed_chunk(
    count: usize,
    fixed_chunk: u32,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<Part>> {
    let mut parts = AcVec::with_capacity_in(count, allocator.clone())?;
    parts.resize_with(count, || {
        Part(RowBuffer::new_fixed_chunk(fixed_chunk, allocator))
    })?;
    Ok(parts)
}

#[cold]
fn no_partition() -> KernelError {
    KernelError::invalid("a row of no partition")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::hash::hash_word;
    use std::collections::HashMap;

    const STRIDE: usize = 16;

    #[test]
    fn partitions_fit_the_rows() {
        let bits = |rows, stride| Partitioning::new(rows, stride, 0).unwrap().bits;
        // nothing tells the rows
        assert_eq!(bits(0, 16), 8);
        // 256 KB of rows a partition, between 64 and 1,024 partitions
        assert_eq!(bits(1, 16), 6);
        assert_eq!(bits(1 << 20, 16), 6);
        assert_eq!(bits((1 << 20) + (1 << 14), 16), 7);
        assert_eq!(bits(1 << 22, 16), 8);
        assert_eq!(bits(1 << 40, 16), 10);
        assert_eq!(bits(u64::MAX, usize::MAX), 10);

        let partitioning = Partitioning::new(1 << 22, 16, 3).unwrap();
        assert_eq!(partitioning.for_rows((1 << 16) - 1).count(), 1);
        assert_eq!(partitioning.for_rows(1 << 16), partitioning);
        // drivers that run already share fewer rows, 2,048 of them or more a partition
        let bits = |rows, drivers| {
            let partitioning = Partitioning { prior_bits: 3, bits: 8 };
            let own = partitioning.for_drivers(rows, drivers);
            assert_eq!(own.prior_bits, 3);
            own.bits
        };
        assert_eq!([bits(0, 14), bits((1 << 14) - 1, 14)], [0, 0]);
        assert_eq!([bits(1 << 14, 1), bits((1 << 16) - 1, 1)], [0, 0]);
        assert_eq!([bits(1 << 14, 2), bits((1 << 15) - 1, 14)], [3, 3]);
        assert_eq!([bits(1 << 16, 1), bits(1 << 16, 14)], [5, 5]);
        assert_eq!([bits((1 << 19) - 1, 2), bits(1 << 19, 2)], [7, 8]);
        assert_eq!(bits(1 << 30, 14), 8);
        let error = Partitioning::new(1, 1, 17).unwrap_err();
        assert_eq!(error.to_string(), "an input in 2^17 parts");
    }

    #[test]
    fn a_partition_is_the_bits_below_the_prior_ones() {
        let partitioning = Partitioning { prior_bits: 4, bits: 6 };
        let hash = 0xABCD_EF01_2345_6789u64;
        assert_eq!(partitioning.of(hash), (hash << 4 >> 58) as usize);
        assert_eq!(partitioning.for_rows(1).of(hash), 0);
    }

    #[test]
    fn a_split_keeps_each_row_in_the_partition_of_its_hash() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let partitioning = Partitioning { prior_bits: 0, bits: 6 };
        let mut spread = Spread::new(&allocator);
        // the first rows go to one buffer, those after the split to their partitions
        let keys: Vec<u64> = (0..30_000).map(|i| i * 7 % 3_000).collect();
        let mut dump = [0u64; STRIDE / 8];
        let mut rows = 0;
        // of every other batch a tenth of the rows
        let is_dropped = |batch: usize, key: u64| batch % 2 == 1 && key % 10 == 3;
        for (at, batch) in keys.chunks(1_000).enumerate() {
            assert_eq!(spread.is_due(partitioning), at == 18);
            if at == 18 {
                assert!(!spread.is_due(partitioning.for_rows(1)));
                let mut moved = 0;
                spread
                    .split(
                        partitioning,
                        KeyForm::Word64,
                        Tier::detect(),
                        STRIDE,
                        |from, to| {
                            moved += 1;
                            // SAFETY: both are rows of two words.
                            let read = |row: u64| unsafe { *(row as *const [u64; 2]) };
                            assert_eq!(read(from), read(to));
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(moved, spread.rows());
                assert!(spread.is_partitioned() && !spread.is_due(partitioning));
            }
            let hashes: Vec<u64> = batch.iter().map(|&key| hash_word(key)).collect();
            let is_left_out: Vec<bool> = batch.iter().map(|&key| is_dropped(at, key)).collect();
            let mut targets = vec![0; batch.len()];
            let dump = dump.as_mut_ptr() as u64;
            if is_left_out.contains(&true) {
                let (left_out, targets) = (&is_left_out, &mut targets);
                spread.place_some(partitioning, &hashes, STRIDE, left_out, dump, targets)
            } else {
                spread.place(partitioning, &hashes, STRIDE, &mut targets)
            }
            .unwrap();
            for (i, (&key, &target)) in batch.iter().zip(&targets).enumerate() {
                assert_eq!(target == dump, is_left_out[i]);
                // SAFETY: the row, or the dump, has two words.
                unsafe { *(target as *mut [u64; 2]) = [key, (at * 1_000 + i) as u64] };
                rows += !is_left_out[i] as usize;
            }
            assert_eq!(spread.rows(), rows);
        }

        let mut runs = AcVec::new_in(allocator.clone());
        spread.runs(STRIDE, &mut runs).unwrap();
        let used = state.rss_mem_used();
        for run in runs.iter() {
            let (form, sizes) = (KeyForm::Word64, (STRIDE, STRIDE));
            // SAFETY: the rows are written and start with their word.
            let own = unsafe {
                Spread::of_keys(partitioning, form, Tier::detect(), *run, sizes, &allocator)
            };
            let mut own = own.unwrap();
            for at in 0..run.rows {
                // SAFETY: as above.
                let key = unsafe { *(run.start.add(at * STRIDE) as *const u64) };
                own.place(partitioning, &[hash_word(key)], STRIDE, &mut [0])
                    .unwrap();
            }
            // the rows and what describes the buffers
            let most = run.rows * STRIDE + partitioning.count() * 128;
            assert!(state.rss_mem_used() - used <= most);
        }

        let mut found = HashMap::new();
        let mut taken = 0;
        for at in 0..partitioning.count() {
            let mut buffers = AcVec::new_in(allocator.clone());
            let count = spread.take(partitioning, at, STRIDE, &mut buffers).unwrap();
            let mut runs = AcVec::new_in(allocator.clone());
            for buffer in buffers.iter_mut() {
                buffer.runs(STRIDE, &mut runs).unwrap();
            }
            assert_eq!(runs.iter().map(|run| run.rows).sum::<usize>(), count);
            for run in runs.iter() {
                for i in 0..run.rows {
                    // SAFETY: the run has that many rows of two words.
                    let [key, id] = unsafe { *(run.start as *const [u64; 2]).add(i) };
                    assert_eq!(partitioning.of(hash_word(key)), at);
                    assert_eq!(found.insert(id, key), None);
                }
            }
            taken += count;
            assert_eq!(spread.rows(), rows - taken);
            // a partition is taken once
            let count = spread.take(partitioning, at, STRIDE, &mut buffers).unwrap();
            assert_eq!(count, 0);
        }
        let expected: HashMap<u64, u64> = (0..)
            .zip(&keys)
            .filter(|(id, key)| !is_dropped(*id as usize / 1_000, **key))
            .map(|(id, &key)| (id, key))
            .collect();
        assert_eq!(found, expected);
    }

    /// A driver spreads its rows before anyone knows how many there are, and to more partitions
    /// than they turn out to need.
    #[test]
    fn a_partition_has_the_rows_of_all_that_a_driver_made_of_it() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let fine = Partitioning { prior_bits: 2, bits: 6 };
        for bits in [0, 1, 4, 6] {
            let coarse = Partitioning { bits, ..fine };
            let mut spread = Spread::of_partitions(fine, &allocator).unwrap();
            let keys: Vec<u64> = (0..2_000).collect();
            let hashes: Vec<u64> = keys.iter().map(|&key| hash_word(key)).collect();
            let mut targets = vec![0; keys.len()];
            spread.place(fine, &hashes, STRIDE, &mut targets).unwrap();
            for (&key, &target) in keys.iter().zip(&targets) {
                // SAFETY: the row has two words.
                unsafe { *(target as *mut [u64; 2]) = [key, 0] };
            }
            for at in 0..coarse.count() {
                let mut buffers = AcVec::new_in(allocator.clone());
                let count = spread.take(coarse, at, STRIDE, &mut buffers).unwrap();
                let mut runs = AcVec::new_in(allocator.clone());
                for buffer in buffers.iter_mut() {
                    buffer.runs(STRIDE, &mut runs).unwrap();
                }
                let rows = runs.iter().flat_map(|run| {
                    // SAFETY: the run has that many rows of two words.
                    (0..run.rows).map(|i| unsafe { *(run.start as *const [u64; 2]).add(i) }[0])
                });
                let mut found: Vec<u64> = rows.collect();
                found.sort_unstable();
                let is_own = |key: &&u64| coarse.of(hash_word(**key)) == at;
                let expected: Vec<u64> = keys.iter().filter(is_own).copied().collect();
                assert_eq!((&found, count), (&expected, expected.len()));
            }
            assert_eq!(spread.rows(), 0);
        }
    }

    #[test]
    fn renew_frees_and_reuses_partitions() {
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        let partitioning = Partitioning { prior_bits: 0, bits: 6 };
        let stride = size_of::<[u64; 2]>();
        let value_of = |round: usize, id: usize| (round * 1_000 + id) as u64;

        let mut spread = Spread::of_partitions(partitioning, &allocator).unwrap();
        let base_used = state.rss_mem_used();
        let fill = |spread: &mut Spread, round: usize| {
            let values: Vec<u64> = (0..400).map(|id| value_of(round, id)).collect();
            let hashes: Vec<u64> = values.iter().map(|&value| hash_word(value)).collect();
            let mut rows = vec![0u64; 400];
            spread
                .place(partitioning, &hashes, stride, &mut rows)
                .unwrap();
            for ((&row, &value), id) in rows.iter().zip(&values).zip(0u64..) {
                // SAFETY: `row` has room for two words.
                unsafe { (row as *mut [u64; 2]).write_unaligned([value, id]) };
            }
        };

        // Round 0: populate partitions, then renew(0)
        fill(&mut spread, 0);
        assert!(spread.is_partitioned());
        assert_eq!(spread.rows(), 400);
        let peak = state.rss_mem_used();
        assert!(peak > base_used);

        let mut excess_zero = Excess::new(0);
        spread.renew(&mut excess_zero);
        assert_eq!(spread.rows(), 0);
        assert!(!spread.is_partitioned());
        assert!(state.rss_mem_used() < peak);

        // Reuse the SAME spread after renew(0): place + read back
        let verify_readback = |spread: &mut Spread, round: usize| {
            let mut found = vec![false; 400];
            let mut buffers = AcVec::new_in(allocator.clone());
            let single = Partitioning { prior_bits: 0, bits: 0 };
            let taken = spread.take(single, 0, stride, &mut buffers).unwrap();
            assert_eq!(taken, 400);
            let mut runs = AcVec::new_in(allocator.clone());
            for buffer in buffers.iter_mut() {
                buffer.runs(stride, &mut runs).unwrap();
            }
            for run in runs.iter() {
                for i in 0..run.rows {
                    // SAFETY: the run has rows of two words.
                    let [value, id] = unsafe { *(run.start as *const [u64; 2]).add(i) };
                    assert_eq!(value, value_of(round, id as usize));
                    found[id as usize] = true;
                }
            }
            assert!(found.iter().all(|&seen| seen));
        };
        fill(&mut spread, 1);
        assert_eq!(spread.rows(), 400);
        verify_readback(&mut spread, 1);

        // Repopulate partitions, then renew with exact excess accounting
        spread = Spread::of_partitions(partitioning, &allocator).unwrap();
        fill(&mut spread, 2);
        let parts_tail_bytes: usize = spread.parts[1..]
            .iter()
            .map(|part| part.allocated_bytes())
            .sum();
        assert!(parts_tail_bytes > 0);
        let peak_before_partial = state.rss_mem_used();
        let budget = parts_tail_bytes + 1;
        let mut excess = Excess::new(budget);
        spread.renew(&mut excess);
        assert_eq!(spread.rows(), 0);
        assert!(!spread.is_partitioned());
        assert!(state.rss_mem_used() < peak_before_partial);
        // Freed `parts[1..]` bytes must have been credited against `excess`.
        assert!(
            !excess.takes(parts_tail_bytes),
            "expected excess to be reduced by at least parts[1..] bytes ({parts_tail_bytes})"
        );

        // Reuse the SAME spread after renew(&mut excess): place + read back
        fill(&mut spread, 3);
        assert_eq!(spread.rows(), 400);
        verify_readback(&mut spread, 3);

        // Renew with usize::MAX must release all buffers
        spread.renew(&mut Excess::new(usize::MAX));
        assert_eq!(spread.rows(), 0);
        assert_eq!(spread.parts.capacity(), 0);

        // Reuse cleanly after full release
        fill(&mut spread, 4);
        assert_eq!(spread.rows(), 400);
        verify_readback(&mut spread, 4);
        drop(spread);
        assert_eq!(state.rss_mem_used(), 0);
    }

    #[test]
    fn split_by_streaming_fallback_oom_error_and_bounds() {
        let stride = 16usize;
        let populate = |rows: usize, allocator: &QdbAllocator| {
            let mut spread = Spread::new(allocator);
            let mut addrs = vec![0u64; rows];
            let hashes = vec![0u64; rows];
            spread
                .place(
                    Partitioning { prior_bits: 0, bits: 0 },
                    &hashes,
                    stride,
                    &mut addrs,
                )
                .unwrap();
            for (i, &addr) in addrs.iter().enumerate() {
                // SAFETY: each row has 16 bytes.
                unsafe {
                    (addr as *mut u64).write_unaligned(i as u64);
                    ((addr + 8) as *mut u64).write_unaligned((i as u64) ^ 0x55AA);
                }
            }
            spread
        };

        // 1. Tight memory limit: pre-counted headroom check fails, streaming fallback runs cleanly.
        {
            let state = TestAllocatorState::new().with_memory_tracker();
            let allocator = state.allocator();
            let row_count = 4_000;
            let mut spread = populate(row_count, &allocator);
            let used_before = state.tracker_used();
            let count = 16usize;
            let counted_extra = row_count * size_of::<u16>()
                + count * 2 * size_of::<usize>()
                + row_count * stride
                + count * size_of::<RowBuffer>();
            let limit = used_before + counted_extra - 1;
            state.set_tracker_limit(limit);
            let part_of = |start: u64, len: usize, out: &mut [u64; CHUNK]| {
                for (i, slot) in out.iter_mut().take(len).enumerate() {
                    // SAFETY: each row starts with its u64 id.
                    let id =
                        unsafe { ((start as usize + i * stride) as *const u64).read_unaligned() };
                    *slot = id % count as u64;
                }
            };
            let mut moved_rows = 0usize;
            assert!(!allocator.has_room(counted_extra));
            let res = spread.split_by(count, stride, Tier::detect(), part_of, |_, _| {
                moved_rows += 1;
                Ok(())
            });
            match res {
                Ok(()) => {
                    assert_eq!(moved_rows, row_count);
                    assert_eq!(spread.parts.len(), count);
                }
                Err(err) => {
                    assert!(err.is_out_of_memory());
                }
            }
            drop(spread);
            assert_eq!(state.rss_mem_used(), 0);
        }

        // 2. Explicit streaming fallback success: `!has_room(needed)` while streaming fits comfortably.
        {
            let state = TestAllocatorState::new().with_memory_tracker();
            let allocator = state.allocator();
            let row_count = 16_000;
            let count = 4usize;
            let mut spread = populate(row_count, &allocator);
            let used_before = state.tracker_used();
            let counted_extra = row_count * size_of::<u16>()
                + count * 2 * size_of::<usize>()
                + row_count * stride
                + count * size_of::<RowBuffer>();
            // Streaming takes ~row_count * stride + small chunk rounding, while counted adds
            // `row_count * 2` = 32 KiB scratch. Place limit strictly below `used + counted_extra`
            // but above streaming requirement.
            state.set_tracker_limit(used_before + counted_extra - 1_024);
            assert!(!allocator.has_room(counted_extra));
            let part_of = |start: u64, len: usize, out: &mut [u64; CHUNK]| {
                for (i, slot) in out.iter_mut().take(len).enumerate() {
                    // SAFETY: each row starts with its u64 id.
                    let id =
                        unsafe { ((start as usize + i * stride) as *const u64).read_unaligned() };
                    *slot = id % count as u64;
                }
            };
            let mut moved_rows = 0usize;
            spread
                .split_by(count, stride, Tier::detect(), part_of, |_, _| {
                    moved_rows += 1;
                    Ok(())
                })
                .unwrap();
            assert_eq!(moved_rows, row_count);
            assert_eq!(spread.parts.len(), count);
            drop(spread);
            assert_eq!(state.rss_mem_used(), 0);
        }

        // 3. `count > 65_536` forces streaming path (`count <= u16::MAX + 1` is false).
        {
            let state = TestAllocatorState::new();
            let allocator = state.allocator();
            let mut spread = populate(128, &allocator);
            let count = (u16::MAX as usize) + 2;
            let part_of = |start: u64, len: usize, out: &mut [u64; CHUNK]| {
                for (i, slot) in out.iter_mut().take(len).enumerate() {
                    // SAFETY: each row starts with its u64 id.
                    let id =
                        unsafe { ((start as usize + i * stride) as *const u64).read_unaligned() };
                    *slot = (id * 997) % count as u64;
                }
            };
            let mut moved_rows = 0usize;
            spread
                .split_by(count, stride, Tier::detect(), part_of, |_, _| {
                    moved_rows += 1;
                    Ok(())
                })
                .unwrap();
            assert_eq!(moved_rows, 128);
            assert_eq!(spread.parts.len(), count);
            drop(spread);
            assert_eq!(state.rss_mem_used(), 0);
        }

        // 4. `moved` error mid-split (counted path AND streaming path) leaves zero leaks.
        for use_streaming in [false, true] {
            let state = TestAllocatorState::new();
            let allocator = state.allocator();
            let mut spread = populate(200, &allocator);
            let count = if use_streaming {
                (u16::MAX as usize) + 2
            } else {
                8
            };
            let part_of = |start: u64, len: usize, out: &mut [u64; CHUNK]| {
                for (i, slot) in out.iter_mut().take(len).enumerate() {
                    // SAFETY: each row starts with its u64 id.
                    let id =
                        unsafe { ((start as usize + i * stride) as *const u64).read_unaligned() };
                    *slot = id % count as u64;
                }
            };
            let mut seen = 0usize;
            let err = spread
                .split_by(count, stride, Tier::detect(), part_of, |_, _| {
                    seen += 1;
                    if seen == 50 {
                        Err(KernelError::invalid("stop mid-split"))
                    } else {
                        Ok(())
                    }
                })
                .unwrap_err();
            assert_eq!(err.message(), "stop mid-split");
            drop(spread);
            assert_eq!(state.rss_mem_used(), 0);
        }

        // 5. Out-of-range partition index in `count_parts` returns `no_partition` error.
        {
            let state = TestAllocatorState::new();
            let allocator = state.allocator();
            let mut spread = populate(32, &allocator);
            let count = 8usize;
            let part_of = |_: u64, len: usize, out: &mut [u64; CHUNK]| {
                for slot in out.iter_mut().take(len) {
                    *slot = count as u64; // out of range
                }
            };
            let err = spread
                .split_by(count, stride, Tier::detect(), part_of, |_, _| Ok(()))
                .unwrap_err();
            assert_eq!(err.message(), "a row of no partition");
            drop(spread);
            assert_eq!(state.rss_mem_used(), 0);
        }
    }

    /// Rows of every width move whole and in their order, and each move is told once.
    #[test]
    fn rows_of_every_width_move_to_their_partition() {
        const PARTS: u64 = 7;
        let state = TestAllocatorState::new();
        let allocator = state.allocator();
        for stride in [8usize, 16, 24, 32, 40, 48, 56, 72] {
            let rows = 3_000;
            let word = |row: u64, at: usize| row + (at as u64) * 1_000_003;
            let mut spread = Spread::new(&allocator);
            let mut addresses = vec![0u64; rows];
            let single = Partitioning { prior_bits: 0, bits: 0 };
            spread.place(single, &[], stride, &mut addresses).unwrap();
            for (row, &address) in addresses.iter().enumerate() {
                for at in 0..stride / 8 {
                    // SAFETY: a row has `stride` bytes.
                    unsafe { *(address as *mut u64).add(at) = word(row as u64, at) };
                }
            }
            let part_of = |start: u64, len: usize, parts: &mut [u64; CHUNK]| {
                for (at, part) in parts.iter_mut().take(len).enumerate() {
                    // SAFETY: a row starts with its number.
                    *part = unsafe { *((start as usize + at * stride) as *const u64) } % PARTS;
                }
            };
            let mut targets = HashMap::new();
            let moved = |from, to| {
                assert!(targets.insert(from, to).is_none());
                Ok(())
            };
            spread
                .split_by(PARTS as usize, stride, Tier::detect(), part_of, moved)
                .unwrap();
            assert_eq!(targets.len(), rows);
            for part in 0..PARTS {
                let mut runs = AcVec::new_in(allocator.clone());
                spread.parts[part as usize].runs(stride, &mut runs).unwrap();
                let starts = runs.iter().flat_map(|run| {
                    let start = run.start as u64;
                    (0..run.rows).map(move |at| start + (at * stride) as u64)
                });
                let mut expected = (part..rows as u64).step_by(PARTS as usize);
                for to in starts {
                    let row = expected.next().unwrap();
                    assert_eq!(targets[&addresses[row as usize]], to);
                    for at in 0..stride / 8 {
                        // SAFETY: the row is one of the partition.
                        let own = unsafe { *(to as *const u64).add(at) };
                        assert_eq!(own, word(row, at), "stride {stride}, row {row}");
                    }
                }
                assert_eq!(expected.next(), None);
            }
        }
    }

    /// When single-partition `Spread::place` hits OOM partway through `part.add_each`,
    /// `self.rows` must remain in exact sync with `part.count(stride)` and leak nothing on drop.
    #[test]
    fn place_single_partition_oom_keeps_row_count_in_sync() {
        let stride = 64usize;
        let state = TestAllocatorState::new().with_memory_tracker();
        let allocator = state.allocator();
        let single = Partitioning { prior_bits: 0, bits: 0 };
        assert_eq!(single.count(), 1);
        let mut spread = Spread::new(&allocator);
        let mut targets = vec![0u64; 256];
        // Prime the first chunk, then cap memory right above current usage so the next chunk fails.
        spread
            .place(single, &[], stride, &mut targets[..1])
            .unwrap();
        assert_eq!(spread.rows(), 1);
        let cap = state.tracker_used() + 512;
        state.set_tracker_limit(cap);
        loop {
            let before = spread.rows();
            match spread.place(single, &[], stride, &mut targets) {
                Ok(()) => assert_eq!(spread.rows(), before + targets.len()),
                Err(err) => {
                    assert!(err.is_out_of_memory(), "unexpected error: {err}");
                    assert_eq!(spread.rows(), spread.parts[0].count(stride));
                    assert!(
                        spread.rows() > before && spread.rows() < before + targets.len(),
                        "expected partial write before OOM: before={before}, after={}",
                        spread.rows()
                    );
                    break;
                }
            }
        }
        drop(spread);
        assert_eq!(state.rss_mem_used(), 0);
    }

    /// Exercises `move_rows` across every wide const-specialized stride (`56..=128`), inline
    /// `copy_row` strides (`136..=256`), non-multiple-of-8 strides, and `> 256` fallback across
    /// all available SIMD tiers.
    #[test]
    fn move_rows_wide_strides_exact_across_tiers() {
        use crate::kernel::simd::Isa;
        const PARTS: u64 = 16;
        let rows = 317usize;
        let strides = [
            56usize, 57, 64, 72, 80, 88, 96, 104, 112, 120, 128, 136, 192, 248, 256, 300, 304, 60,
            100,
        ];
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let byte_val = |row: usize, off: usize| -> u8 {
            ((row.wrapping_mul(131) ^ off.wrapping_mul(37) ^ 0x5A) & 0xFF) as u8
        };
        for &isa in Isa::ALL {
            let Ok(tier) = Tier::new(isa) else {
                continue;
            };
            for &stride in &strides {
                let mut spread = Spread::new(&allocator);
                let mut addresses = vec![0u64; rows];
                spread
                    .place(
                        Partitioning { prior_bits: 0, bits: 0 },
                        &[],
                        stride,
                        &mut addresses,
                    )
                    .unwrap();
                for (row, &addr) in addresses.iter().enumerate() {
                    // SAFETY: `addr` holds `stride` writable bytes owned by `spread`.
                    unsafe {
                        let dst = std::slice::from_raw_parts_mut(addr as *mut u8, stride);
                        for (off, slot) in dst.iter_mut().enumerate() {
                            *slot = byte_val(row, off);
                        }
                    }
                }
                let part_of = |start: u64, count: usize, parts: &mut [u64; CHUNK]| {
                    for (at, part) in parts.iter_mut().take(count).enumerate() {
                        let addr = start + (at * stride) as u64;
                        let row = addresses.iter().position(|&a| a == addr).unwrap();
                        *part = (row as u64) % PARTS;
                    }
                };
                let mut targets = HashMap::new();
                spread
                    .split_by(PARTS as usize, stride, tier, part_of, |from, to| {
                        assert!(targets.insert(from, to).is_none());
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(targets.len(), rows);
                for part in 0..PARTS as usize {
                    let mut runs = AcVec::new_in(allocator.clone());
                    spread.parts[part].runs(stride, &mut runs).unwrap();
                    let starts = runs.iter().flat_map(|run| {
                        let start = run.start as u64;
                        (0..run.rows).map(move |at| start + (at * stride) as u64)
                    });
                    let mut expected = (part..rows).step_by(PARTS as usize);
                    for to in starts {
                        let row = expected.next().unwrap();
                        assert_eq!(targets[&addresses[row]], to);
                        // SAFETY: `to` holds `stride` readable bytes owned by `spread`.
                        let bytes = unsafe { std::slice::from_raw_parts(to as *const u8, stride) };
                        for (off, &b) in bytes.iter().enumerate() {
                            assert_eq!(
                                b,
                                byte_val(row, off),
                                "tier={tier:?} stride={stride} row={row} off={off}"
                            );
                        }
                    }
                    assert_eq!(expected.next(), None);
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
