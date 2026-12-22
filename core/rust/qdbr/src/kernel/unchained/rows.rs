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

//! KEYROWS ([`super::Content::Rows`]): SEMI and ANTI joins whose ON clause
//! holds a residual condition besides the equi-keys.
//!
//! Only Java can evaluate an arbitrary residual, so the set keeps every
//! build row: its key and a row reference, an opaque `u64` that Java packs
//! its own build-store address into (for example chunk and row). Duplicate
//! keys stay, one tuple per row.
//!
//! A probe ([`KeySet::probe_rows`]) emits candidate pairs, a probe row and
//! the reference of a build row with the same key, into Java's buffers. Java
//! evaluates the residual over the pairs and records each decided probe row
//! in a "done" bitmap: for SEMI a row is decided by its first passing pair,
//! for ANTI too (one passing pair excludes the row). The probe skips decided
//! rows, so their remaining candidates never materialize. After the last
//! call the bitmap is the result: SEMI keeps the rows whose bit is set, ANTI
//! the others, rows without any candidate included.
//!
//! The probe is resumable: when the buffers fill up mid-batch, the call
//! records in a [`RowCursor`] the probe row and the candidate it stopped at,
//! and the next call continues exactly there.
//!
//! A row's candidates come in the order the lanes collected them, lane by
//! lane, in either layout: a build of one lane pairs a probe row with its
//! build rows in their own order.
//!
//! # Layouts
//!
//! - **UNCHAINED**: the hash table of [`super`], with one tuple per build
//!   row and the row references in an array beside the keys. A probe finds
//!   a row's candidates by scanning its slot with the tier's `find`
//!   primitive, one match at a time.
//! - **DENSE**: compressed sparse rows over the integer key range. Each key
//!   of the range has an entry `begin | end << 32`, the span of its rows in
//!   one reference array; a probe reads the entry and copies the span.
//!   Finalizing a partition counts its keys' rows, then gives each key a
//!   block of the partition's share of the reference array and fills it from
//!   the end, last row first. Keys belong to one partition, so
//!   no two finalize calls write one entry, and the blocks of distinct
//!   partitions do not overlap.

use super::dense::{zeroed_entries, DenseIndex, PREFETCH_MIN_BYTES};
use super::{
    check_batch_width, wrong_content, Basis, Chunk, Content, KeyOps, KeySet, Lane, Layout,
};
use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::keys::{sign_extend, Keys};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, RowMask, SetBits, Simd, SimdTask, Words, CHUNK, MASK_WORDS};
use std::mem::{offset_of, size_of, size_of_val};
use std::sync::atomic::{AtomicU64, Ordering};

/// Where a [`KeySet::probe_rows`] call stopped, so that the next call on
/// the same batch continues there. Java owns it in native memory, zeroes it
/// for each new batch and leaves it alone between the calls on one batch.
///
/// Layout (little-endian, 16 bytes, 8-byte aligned):
///
/// | offset | field      | type  | meaning                                             |
/// |--------|------------|-------|-----------------------------------------------------|
/// | 0      | `row`      | `u32` | the next probe row; the batch's row count once the batch is finished |
/// | 4      | `reserved` | `u32` | zero                                                |
/// | 8      | `position` | `u64` | where row `row`'s candidates continue; 0 for a row's first candidate |
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RowCursor {
    pub row: u32,
    pub reserved: u32,
    pub position: u64,
}

// Pin the layout documented above: Java hard-codes these offsets.
const _: () = {
    assert!(offset_of!(RowCursor, row) == 0);
    assert!(offset_of!(RowCursor, reserved) == 4);
    assert!(offset_of!(RowCursor, position) == 8);
    assert!(size_of::<RowCursor>() == 16);
};

/// Bits `base..base + CHUNK` of the done bitmap: bit `i` of the mask is row
/// `base + i`. Rows past the bitmap read as not done.
#[inline(always)]
fn done_mask(done: Option<&[u64]>, base: usize) -> RowMask {
    let mut mask = [0u64; MASK_WORDS];
    if let Some(done) = done {
        let (first, shift) = (base / 64, base % 64);
        for (w, bits) in mask.iter_mut().enumerate() {
            let low = done.get(first + w).copied().unwrap_or(0);
            *bits = if shift == 0 {
                low
            } else {
                let high = done.get(first + w + 1).copied().unwrap_or(0);
                low >> shift | high << (64 - shift)
            };
        }
    }
    mask
}

/// The output of one [`KeySet::probe_rows`] call.
struct Pairs<'o> {
    rows: &'o mut [i32],
    refs: &'o mut [u64],
    written: usize,
}

impl Pairs<'_> {
    #[inline(always)]
    fn is_full(&self) -> bool {
        self.written == self.rows.len()
    }

    /// Appends a pair; the caller checked that the output is not full.
    #[inline(always)]
    fn push(&mut self, row: usize, reference: u64) {
        if let (Some(r), Some(f)) = (
            self.rows.get_mut(self.written),
            self.refs.get_mut(self.written),
        ) {
            *r = row as i32;
            *f = reference;
            self.written += 1;
        }
    }
}

/// [`KeySet::probe_rows`] as a [`SimdTask`].
struct RowsTask<'s, 'k, 'a, 'o> {
    set: &'s KeySet,
    layout: &'s Layout,
    keys: &'k Keys<'a>,
    cursor: &'o mut RowCursor,
    done: Option<&'o [u64]>,
    pairs: Pairs<'o>,
}

impl SimdTask for RowsTask<'_, '_, '_, '_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Self::Output {
        let Self { set, layout, keys, cursor, done, mut pairs } = self;
        let row = match layout {
            Layout::Unchained => with_key_ops!(set.shape, |ops| set
                .probe_rows_unchained(simd, ops, keys, cursor, done, &mut pairs)),
            Layout::Rows(rows) => with_word_width!(
                set.shape,
                W => rows.probe::<W>(keys, cursor, done, &mut pairs),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
            Layout::Bitmap(_) | Layout::Summaries(_) => Err(wrong_content("row references")),
        }?;
        // Stopped at a pending pair, or finished: `row` is the batch's count.
        *cursor = match row {
            Some((row, position)) => RowCursor { row: row as u32, reserved: 0, position },
            None => RowCursor { row: keys.count() as u32, reserved: 0, position: 0 },
        };
        Ok(pairs.written)
    }
}

impl KeySet {
    /// Emits the candidate pairs of a KEYROWS probe. For each row of `keys`
    /// from `cursor` on, in ascending order, and for every build row of the
    /// same key, writes the probe row's index to `out_rows` and the build
    /// row's reference to `out_refs`. Skips the rows whose bit is set in
    /// `done`: bit `r % 64` of word `r / 64` for row `r`, at least
    /// `ceil(count / 64)` words.
    ///
    /// When the outputs fill up, the call stops at the next pending pair and
    /// records it in `cursor`; a call with the same batch, cursor and done
    /// bitmap continues exactly there. So `cursor.row` equals the batch's
    /// row count exactly when the batch is finished, and a call that writes
    /// fewer pairs than the capacity has always finished it. Zero the cursor
    /// for a new batch.
    ///
    /// Returns the pairs written. Pairs of one probe row come in the order
    /// of the table; across rows, in row order. `out_rows` and `out_refs`
    /// have the same length, the capacity, at least 1. Allocates nothing.
    pub fn probe_rows(
        &self,
        keys: &Keys<'_>,
        cursor: &mut RowCursor,
        done: Option<&[u64]>,
        out_rows: &mut [i32],
        out_refs: &mut [u64],
    ) -> KernelResult<usize> {
        let layout = self.finalized_layout("row references", self.content == Content::Rows)?;
        check_batch_width(self.shape, keys)?;
        let count = keys.count();
        if cursor.row as usize > count {
            return Err(KernelError::invalid(format!(
                "probe cursor is past the batch [row={}, count={count}]",
                cursor.row
            )));
        }
        if out_rows.len() != out_refs.len() || out_rows.is_empty() {
            return Err(KernelError::invalid(format!(
                "probe outputs must have the same, positive capacity [rows={}, refs={}]",
                out_rows.len(),
                out_refs.len()
            )));
        }
        if let Some(done) = done {
            if done.len() < count.div_ceil(64) {
                return Err(KernelError::invalid(format!(
                    "done bitmap is shorter than the batch [words={}, rows={count}]",
                    done.len()
                )));
            }
        }
        dispatch(
            self.tier,
            RowsTask {
                set: self,
                layout,
                keys,
                cursor,
                done,
                pairs: Pairs { rows: out_rows, refs: out_refs, written: 0 },
            },
        )
    }

    /// The UNCHAINED KEYROWS probe. Returns the row and position of the
    /// pending pair it stopped at, or `None` when it finished the batch.
    #[inline(always)]
    fn probe_rows_unchained<S: Simd, K: KeyOps>(
        &self,
        simd: S,
        ops: K,
        keys: &Keys<'_>,
        cursor: &RowCursor,
        done: Option<&[u64]>,
        pairs: &mut Pairs<'_>,
    ) -> KernelResult<Option<(usize, u64)>> {
        let is_prefetching = self.is_prefetching();
        let mut chunk = Chunk::new();
        let mut dirs = [std::ptr::null(); CHUNK];
        let mut partitions = [0u16; CHUNK];
        let count = keys.count();
        let mut base = cursor.row as usize;
        // Applies to the first row of the first chunk only: the cursor's row.
        let mut resume = cursor.position as usize;
        while base < count {
            let len = (count - base).min(CHUNK);
            let mut candidates = self.locate(
                simd,
                ops,
                keys,
                base,
                len,
                is_prefetching,
                &mut chunk,
                &mut dirs,
                &mut partitions,
            )?;
            for (candidate, done) in candidates.iter_mut().zip(done_mask(done, base)) {
                *candidate &= !done;
            }
            if is_prefetching {
                self.prefetch_slots::<S, K>(ops, &dirs, &partitions, &candidates, size_of::<u64>());
            }

            // Stage 4: emit every match of each candidate's slot.
            for i in SetBits::new(&candidates) {
                let i = i % CHUNK;
                let (begin, end, table) = self.slot(&dirs, &partitions, i);
                let mut pos = if i == 0 { begin.max(resume) } else { begin };
                loop {
                    pos = ops.find(simd, table, pos, end, &chunk, i);
                    if pos >= end {
                        break;
                    }
                    if pairs.is_full() {
                        return Ok(Some((base + i, pos as u64)));
                    }
                    pairs.push(base + i, table.refs.get(pos).copied().unwrap_or(0));
                    pos += 1;
                }
            }
            resume = 0;
            base += len;
        }
        Ok(None)
    }
}

/// A DENSE KEYROWS set: the row ranges of the keys over one reference
/// array. See the module documentation.
pub(super) struct DenseRows {
    index: DenseIndex,
    /// Per entry of `index`: `begin | end << 32`, the entry's rows in
    /// `refs`. Zero for a key without rows.
    entries: Box<[AtomicU64], QdbAllocator>,
    refs: Box<[AtomicU64], QdbAllocator>,
    /// Partition `p`'s rows fill `refs[starts[p]..starts[p + 1]]`.
    starts: AcVec<u64>,
}

/// The low half of a DENSE row range: its begin, or while finalize fills
/// the range, its next free slot from the end.
const LOW_HALF: u64 = u32::MAX as u64;

impl DenseRows {
    /// Empty row ranges for `entries` entries over `basis`'s keys of
    /// `width` bytes, and a reference array split into one block per
    /// partition, sized by what `lanes` collected for it.
    pub(super) fn new(
        entries: usize,
        basis: &Basis,
        width: usize,
        partitions: usize,
        lanes: &[&Lane],
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        let mut starts = AcVec::with_capacity_in(partitions + 1, allocator.clone())?;
        let mut start = 0u64;
        starts.push(start)?;
        for partition in 0..partitions {
            start += lanes
                .iter()
                // SAFETY: this call chooses the layout, see `KeySet::decide`.
                .map(|lane| unsafe { lane.partition(partition) }.len() as u64)
                .sum::<u64>();
            starts.push(start)?;
        }
        Ok(Self {
            index: DenseIndex::new(basis, width, entries),
            entries: zeroed_entries(entries, allocator)?,
            refs: zeroed_entries(basis.rows as usize, allocator)?,
            starts,
        })
    }

    /// Fills the row ranges of the keys every lane collected for
    /// `partition` and returns the partition's row count. Fails only when
    /// the lanes differ from those the set was sized for, which leaves the
    /// set unusable.
    pub(super) fn insert<const W: usize>(
        &self,
        partition: usize,
        lanes: &[&Lane],
    ) -> KernelResult<u64> {
        let (Some(&start), Some(&end)) =
            (self.starts.get(partition), self.starts.get(partition + 1))
        else {
            return Err(KernelError::invalid(format!(
                "partition out of range [partition={partition}]"
            )));
        };
        // 1. Count each key's rows into the low half of its entry.
        for lane in lanes {
            // SAFETY: this call builds `partition`, see `finalize_partition`.
            for key in unsafe { lane.partition(partition) }.data.as_chunks::<W>().0 {
                let entry = self.entry(sign_extend(*key))?;
                entry.store(entry.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
            }
        }
        // 2. At the first row of a key it meets, give the key the next block of
        //    the partition's share; fill each block from its end, so that the
        //    low half ends at the block's begin. Read the rows last to first,
        //    so that a block holds them in the order the lanes collected them.
        let mut next = start;
        for lane in lanes.iter().rev() {
            // SAFETY: as above.
            let source = unsafe { lane.partition(partition) };
            let keys = source.data.as_chunks::<W>().0;
            for (key, &reference) in keys.iter().zip(source.payload.iter()).rev() {
                let entry = self.entry(sign_extend(*key))?;
                let range = entry.load(Ordering::Relaxed);
                let (mut fill, mut block_end) = (range & LOW_HALF, range >> 32);
                if block_end == 0 {
                    // The block is new: `fill` holds the key's row count, at
                    // least 1, so the block's end is never 0 again.
                    block_end = next + fill;
                    if block_end > end {
                        return Err(lanes_changed(partition));
                    }
                    next = block_end;
                    fill = block_end;
                }
                fill -= 1;
                let Some(slot) = self.refs.get(fill as usize) else {
                    return Err(lanes_changed(partition));
                };
                slot.store(reference, Ordering::Relaxed);
                entry.store(fill | block_end << 32, Ordering::Relaxed);
            }
        }
        Ok(end - start)
    }

    #[inline(always)]
    fn entry(&self, key: u64) -> KernelResult<&AtomicU64> {
        let index = self.index.of_build_key(key)?;
        self.entries
            .get(index)
            .ok_or_else(|| KernelError::invalid("dense row range out of bounds"))
    }

    /// The DENSE KEYROWS probe. Returns the row and position of the pending
    /// pair it stopped at, or `None` when it finished the batch.
    #[inline(always)]
    fn probe<const W: usize>(
        &self,
        keys: &Keys<'_>,
        cursor: &RowCursor,
        done: Option<&[u64]>,
        pairs: &mut Pairs<'_>,
    ) -> KernelResult<Option<(usize, u64)>> {
        let entries = &*self.entries;
        let is_prefetching = size_of_val(entries) >= PREFETCH_MIN_BYTES;
        let mut words = Words::new();
        let mut ranges = [0u64; CHUNK];
        let count = keys.count();
        let mut base = cursor.row as usize;
        let mut resume = cursor.position;
        while base < count {
            let len = (count - base).min(CHUNK);
            keys.load_words::<W>(base, len, &mut words)?;
            let keys = &words.0[..len];
            if is_prefetching {
                for &key in keys {
                    prefetch_read(entries.as_ptr().wrapping_add(self.index.of(key)));
                }
            }
            // An entry index is below `span + 2`, the array's length.
            for (range, &key) in ranges.iter_mut().zip(keys) {
                *range = entries
                    .get(self.index.of(key))
                    .map_or(0, |entry| entry.load(Ordering::Relaxed));
            }
            if is_prefetching {
                for &range in &ranges[..len] {
                    prefetch_read(self.refs.as_ptr().wrapping_add((range & LOW_HALF) as usize));
                }
            }
            let done = done_mask(done, base);
            for (i, &range) in ranges[..len].iter().enumerate() {
                if done[i / 64] >> (i % 64) & 1 != 0 {
                    continue;
                }
                let (begin, end) = (range & LOW_HALF, range >> 32);
                let mut pos = if i == 0 { begin.max(resume) } else { begin };
                while pos < end {
                    if pairs.is_full() {
                        return Ok(Some((base + i, pos)));
                    }
                    let reference = self
                        .refs
                        .get(pos as usize)
                        .map_or(0, |slot| slot.load(Ordering::Relaxed));
                    pairs.push(base + i, reference);
                    pos += 1;
                }
            }
            resume = 0;
            base += len;
        }
        Ok(None)
    }

    pub(super) fn memory_used(&self) -> usize {
        size_of_val(&*self.entries)
            + size_of_val(&*self.refs)
            + self.starts.capacity() * size_of::<u64>()
    }
}

#[cold]
fn lanes_changed(partition: usize) -> KernelError {
    KernelError::invalid(format!(
        "finalize got other lanes than the dense key set was sized for [partition={partition}]"
    ))
}
