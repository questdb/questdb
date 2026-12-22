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

//! The per-key summaries of a SUMMARY set ([`super::Content::Summary`]).
//!
//! A SEMI or ANTI join whose ON clause adds one comparison
//! `build_value OP probe_value` to its equi-keys, such as TPC-H Q21's
//! `l2.l_suppkey <> l1.l_suppkey`, asks per probe row whether some build row
//! of the same key passes the comparison. One small [`Summary`] of the build
//! values of each key answers that in O(1), for any probe value: the probe
//! never visits build rows, and no (probe, build) pair ever materializes.
//!
//! # NULL semantics
//!
//! Values are little-endian signed integers of 1, 2, 4 or 8 bytes. When
//! the set says so ([`SummarySpec::value_has_null`]), the type's smallest
//! value is NULL, as QuestDB's INT, LONG, DATE and TIMESTAMP store it. The
//! comparisons follow QuestDB's `Numbers.lessThan` and its kin:
//!
//! | `b OP p` | NULL handling                                   | EXISTS over the key's rows                          |
//! |----------|-------------------------------------------------|-----------------------------------------------------|
//! | `<>`     | NULL is an ordinary value: `NULL <> NULL` is false, `x <> NULL` true | a value other than `p`         |
//! | `<`      | false when either side is NULL                  | `p` not NULL and min of non-NULL `b` < `p`           |
//! | `>`      | false when either side is NULL                  | `p` not NULL and max of non-NULL `b` > `p`           |
//! | `<=`     | true when both are NULL, false when one is      | `p` NULL: a NULL `b`; else min of non-NULL `b` <= `p` |
//! | `>=`     | true when both are NULL, false when one is      | `p` NULL: a NULL `b`; else max of non-NULL `b` >= `p` |
//!
//! So `<>` keeps the first value and whether a second, distinct value
//! followed; `<` and `<=` keep the minimum of the non-NULL values, `>` and
//! `>=` the maximum, and `<=` and `>=` also whether a NULL occurred.

use super::dense::{zeroed_entries, DenseIndex, Entry, PREFETCH_MIN_BYTES};
use super::{
    check_batch_width, check_selection_capacity, keep_mask, wrong_content, Basis, Chunk, KeyOps,
    KeySet, Lane, Layout, ProbeMode,
};
use crate::allocator::QdbAllocator;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::keys::{sign_extend, Keys};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, SetBits, Simd, SimdTask, Words, CHUNK, MASK_WORDS};
use alloc_checked::claim::Claim;
use std::mem::{size_of, size_of_val};
use std::sync::atomic::{AtomicU64, Ordering};

/// The comparison `build_value OP probe_value` a SUMMARY set answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum CompareOp {
    Ne = 0,
    Lt = 1,
    Le = 2,
    Gt = 3,
    Ge = 4,
}

impl CompareOp {
    pub fn from_i32(op: i32) -> KernelResult<Self> {
        match op {
            0 => Ok(Self::Ne),
            1 => Ok(Self::Lt),
            2 => Ok(Self::Le),
            3 => Ok(Self::Gt),
            4 => Ok(Self::Ge),
            _ => Err(KernelError::invalid(format!(
                "invalid comparison operator [op={op}]"
            ))),
        }
    }
}

/// What a SUMMARY set summarizes: one value column under one comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SummarySpec {
    op: CompareOp,
    value_width: u32,
    value_has_null: bool,
    /// The NULL value, sign-extended: the type's smallest value.
    null: i64,
}

impl SummarySpec {
    /// Values of `value_width` = 1, 2, 4 or 8 bytes; `value_has_null` says
    /// whether the type's smallest value is NULL (INT, LONG, DATE,
    /// TIMESTAMP) or an ordinary value (BYTE, SHORT, BOOLEAN).
    pub fn new(op: CompareOp, value_width: u32, value_has_null: bool) -> KernelResult<Self> {
        if !matches!(value_width, 1 | 2 | 4 | 8) {
            return Err(KernelError::invalid(format!(
                "summary values must be 1, 2, 4 or 8 bytes wide [width={value_width}]"
            )));
        }
        Ok(Self {
            op,
            value_width,
            value_has_null,
            null: i64::MIN >> (64 - 8 * value_width),
        })
    }

    pub fn op(&self) -> CompareOp {
        self.op
    }

    pub fn value_width(&self) -> u32 {
        self.value_width
    }

    pub fn value_has_null(&self) -> bool {
        self.value_has_null
    }

    #[inline(always)]
    fn is_null(&self, value: i64) -> bool {
        self.value_has_null & (value == self.null)
    }
}

/// The key has a build row.
const HAS_ROWS: u64 = 1;
/// `value` holds the minimum (`<`, `<=`) or maximum (`>`, `>=`) of the
/// key's non-NULL values.
const HAS_VALUE: u64 = 2;
/// A row of the key has a NULL value.
const HAS_NULL: u64 = 4;
/// `<>`: the key's rows hold two distinct values.
const HAS_SECOND: u64 = 8;

/// The build values of one key, as far as one comparison needs them. The
/// default, no flags, is a key without rows: no probe value passes.
#[repr(C)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Summary {
    /// `<>`: the first value. Others: see [`HAS_VALUE`].
    value: i64,
    flags: u64,
}

impl Claim for Summary {}

impl Summary {
    /// Adds one build row's value, sign-extended.
    #[inline(always)]
    pub(super) fn fold(&mut self, spec: &SummarySpec, value: i64) {
        match spec.op {
            CompareOp::Ne => {
                if self.flags & HAS_ROWS == 0 {
                    self.value = value;
                } else if value != self.value {
                    self.flags |= HAS_SECOND;
                }
            }
            CompareOp::Lt | CompareOp::Le => {
                if spec.is_null(value) {
                    self.flags |= HAS_NULL;
                } else if self.flags & HAS_VALUE == 0 || value < self.value {
                    self.value = value;
                    self.flags |= HAS_VALUE;
                }
            }
            CompareOp::Gt | CompareOp::Ge => {
                if spec.is_null(value) {
                    self.flags |= HAS_NULL;
                } else if self.flags & HAS_VALUE == 0 || value > self.value {
                    self.value = value;
                    self.flags |= HAS_VALUE;
                }
            }
        }
        self.flags |= HAS_ROWS;
    }

    /// Whether some build row of the key passes `build_value OP probe`,
    /// `probe` sign-extended.
    #[inline(always)]
    pub(super) fn exists(&self, spec: &SummarySpec, probe: i64) -> bool {
        let flags = self.flags;
        let has_value = flags & HAS_VALUE != 0;
        let is_null = spec.is_null(probe);
        match spec.op {
            CompareOp::Ne => {
                flags & HAS_ROWS != 0 && (flags & HAS_SECOND != 0 || self.value != probe)
            }
            CompareOp::Lt => !is_null & has_value & (self.value < probe),
            CompareOp::Gt => !is_null & has_value & (self.value > probe),
            CompareOp::Le => {
                if is_null {
                    flags & HAS_NULL != 0
                } else {
                    has_value & (self.value <= probe)
                }
            }
            CompareOp::Ge => {
                if is_null {
                    flags & HAS_NULL != 0
                } else {
                    has_value & (self.value >= probe)
                }
            }
        }
    }

    fn has_rows(&self) -> bool {
        self.flags & HAS_ROWS != 0
    }
}

/// A [`Summary`] that the finalize calls of a DENSE set write without
/// locks: each key belongs to one partition, so one call writes its cell,
/// and probes read it after every finalize published its writes.
struct SummaryCell {
    value: AtomicU64,
    flags: AtomicU64,
}

// SAFETY: atomic integers may hold any bits, and zeros are `Summary::default`.
unsafe impl Entry for SummaryCell {}

impl SummaryCell {
    #[inline(always)]
    fn load(&self) -> Summary {
        Summary {
            value: self.value.load(Ordering::Relaxed) as i64,
            flags: self.flags.load(Ordering::Relaxed),
        }
    }

    #[inline(always)]
    fn store(&self, summary: Summary) {
        self.value.store(summary.value as u64, Ordering::Relaxed);
        self.flags.store(summary.flags, Ordering::Relaxed);
    }
}

/// A DENSE SUMMARY set: one summary per key of the integer key range.
pub(super) struct DenseSummaries {
    index: DenseIndex,
    spec: SummarySpec,
    /// Per entry of `index`.
    cells: Box<[SummaryCell], QdbAllocator>,
}

impl DenseSummaries {
    /// Empty summaries for `entries` entries over `basis`'s keys of `width`
    /// bytes.
    pub(super) fn new(
        entries: usize,
        basis: &Basis,
        width: usize,
        spec: SummarySpec,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            index: DenseIndex::new(basis, width, entries),
            spec,
            cells: zeroed_entries(entries, allocator)?,
        })
    }

    /// Folds the values every lane collected for `partition` into their
    /// keys' summaries, and returns how many keys were new. A key's rows all
    /// hash to one partition, so only this call writes its cell. Fails only
    /// when the lanes differ from those the set was sized for, which leaves
    /// the set unusable.
    pub(super) fn insert<const W: usize>(
        &self,
        partition: usize,
        lanes: &[&Lane],
    ) -> KernelResult<u64> {
        let mut added = 0;
        for lane in lanes {
            // SAFETY: this call builds `partition`, see `finalize_partition`.
            let source = unsafe { lane.partition(partition) };
            let keys = source.data.as_chunks::<W>().0;
            for (key, &value) in keys.iter().zip(source.payload.iter()) {
                let index = self.index.of_build_key(sign_extend(*key))?;
                let Some(cell) = self.cells.get(index) else {
                    return Err(KernelError::invalid("dense summary out of bounds"));
                };
                let mut summary = cell.load();
                added += !summary.has_rows() as u64;
                summary.fold(&self.spec, value as i64);
                cell.store(summary);
            }
        }
        Ok(added)
    }

    /// The probe of a DENSE SUMMARY set: reads a chunk of keys and values,
    /// tests one summary per row, and emits the kept rows.
    #[inline(always)]
    fn probe<S: Simd, const W: usize>(
        &self,
        simd: S,
        keys: &Keys<'_>,
        values: &Keys<'_>,
        keep_matches: bool,
        out: &mut [i32],
    ) -> KernelResult<usize> {
        let cells = &*self.cells;
        let is_prefetching = size_of_val(cells) >= PREFETCH_MIN_BYTES;
        let mut words = Words::new();
        let mut probe_values = Words::new();
        let count = keys.count();
        let mut written = 0usize;
        let mut base = 0usize;
        while base < count {
            let len = (count - base).min(CHUNK);
            keys.load_words::<W>(base, len, &mut words)?;
            values.load_column_words(base, len, &mut probe_values)?;
            if is_prefetching {
                for &key in &words.0[..len] {
                    prefetch_read(cells.as_ptr().wrapping_add(self.index.of(key)));
                }
            }
            let mut found = [0u64; MASK_WORDS];
            for (i, (&key, &value)) in words.0[..len].iter().zip(&probe_values.0).enumerate() {
                // An entry index is below `span + 2`, the array's length.
                let is_hit = cells
                    .get(self.index.of(key))
                    .is_some_and(|cell| cell.load().exists(&self.spec, value as i64));
                found[i / 64] |= (is_hit as u64) << (i % 64);
            }
            written = simd.compress(&keep_mask(&found, keep_matches, len), base, out, written);
            base += len;
        }
        Ok(written)
    }

    pub(super) fn memory_used(&self) -> usize {
        size_of_val(&*self.cells)
    }
}

/// [`KeySet::probe_summary`] as a [`SimdTask`].
struct SummaryTask<'s, 'k, 'a, 'o> {
    set: &'s KeySet,
    layout: &'s Layout,
    spec: SummarySpec,
    keys: &'k Keys<'a>,
    values: &'k Keys<'a>,
    keep_matches: bool,
    out: &'o mut [i32],
}

impl SimdTask for SummaryTask<'_, '_, '_, '_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Self::Output {
        let Self { set, layout, spec, keys, values, keep_matches, out } = self;
        match layout {
            Layout::Unchained => with_key_ops!(set.shape, |ops| set.probe_summary_unchained(
                simd,
                ops,
                keys,
                values,
                &spec,
                keep_matches,
                out
            )),
            Layout::Summaries(summaries) => with_word_width!(
                set.shape,
                W => summaries.probe::<S, W>(simd, keys, values, keep_matches, out),
                Err(KernelError::invalid("dense key set of non-integer keys"))
            ),
            Layout::Bitmap(_) | Layout::Rows(_) => Err(wrong_content("summaries")),
        }
    }
}

impl KeySet {
    /// Writes to `out` the indexes of the batch rows for which some build
    /// row of the same key passes `build_value OP probe_value`
    /// ([`ProbeMode::Semi`]), or none does ([`ProbeMode::Anti`]: rows whose
    /// key the set lacks included), in ascending order, and returns how many
    /// it wrote. `values` holds the probe value of each row of
    /// the batch, of the set's value width. `out` must hold at
    /// least `keys.count()` entries; entries after the returned count may
    /// change. Allocates nothing. SUMMARY only.
    pub fn probe_summary(
        &self,
        keys: &Keys<'_>,
        values: &Keys<'_>,
        mode: ProbeMode,
        out: &mut [i32],
    ) -> KernelResult<usize> {
        let spec = self.content.summary_spec()?;
        let layout = self.finalized_layout("summaries", true)?;
        check_batch_width(self.shape, keys)?;
        if values.width() != spec.value_width() as usize || values.count() != keys.count() {
            return Err(KernelError::invalid(format!(
                "probe value column does not match the key set and batch [width={}, expectedWidth={}, rows={}, batchRows={}]",
                values.width(),
                spec.value_width(),
                values.count(),
                keys.count()
            )));
        }
        check_selection_capacity(keys, out)?;
        dispatch(
            self.tier,
            SummaryTask {
                set: self,
                layout,
                spec,
                keys,
                values,
                keep_matches: mode == ProbeMode::Semi,
                out,
            },
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    fn probe_summary_unchained<S: Simd, K: KeyOps>(
        &self,
        simd: S,
        ops: K,
        keys: &Keys<'_>,
        values: &Keys<'_>,
        spec: &SummarySpec,
        keep_matches: bool,
        out: &mut [i32],
    ) -> KernelResult<usize> {
        let is_prefetching = self.is_prefetching();
        let mut chunk = Chunk::new();
        let mut dirs = [std::ptr::null(); CHUNK];
        let mut partitions = [0u16; CHUNK];
        let mut probe_values = Words::new();
        let count = keys.count();
        let mut written = 0usize;
        let mut base = 0usize;
        while base < count {
            let len = (count - base).min(CHUNK);
            let candidates = self.locate(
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
            values.load_column_words(base, len, &mut probe_values)?;
            if is_prefetching {
                self.prefetch_slots::<S, K>(
                    ops,
                    &dirs,
                    &partitions,
                    &candidates,
                    size_of::<Summary>(),
                );
            }

            // Stage 4: find each candidate's key, then test its summary.
            let mut found = [0u64; MASK_WORDS];
            for i in SetBits::new(&candidates) {
                let i = i % CHUNK;
                let (begin, end, table) = self.slot(&dirs, &partitions, i);
                let pos = ops.find(simd, table, begin, end, &chunk, i);
                // A miss returns `end`: the next slot's first tuple, whose
                // summary belongs to another key.
                let is_hit = pos < end
                    && table
                        .summaries
                        .get(pos)
                        .is_some_and(|summary| summary.exists(spec, probe_values.0[i] as i64));
                found[i / 64] |= (is_hit as u64) << (i % 64);
            }

            written = simd.compress(&keep_mask(&found, keep_matches, len), base, out, written);
            base += len;
        }
        Ok(written)
    }
}
