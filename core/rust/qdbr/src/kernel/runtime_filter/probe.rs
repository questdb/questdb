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

//! Vectorized SIMD batch probing (`CHUNK = 256` -> 4 x 64-row `u64` masks -> [`RowList`]) and
//! Parquet dictionary slice probing for [`RuntimeFilter`].

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, Mapping};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{nulls, tag, SqlType};
use crate::kernel::expr::vector::Sel;
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::hash::{
    finish_columns, finish_hashes, fold_word, fold_words, hash_var, hash_word, COLUMNS_SEED,
};
use crate::kernel::key_columns::hash_array;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{compose, ColumnReader};
use crate::kernel::runtime_filter::bloom::WordBloom;
use crate::kernel::runtime_filter::minmax::{
    cmp_decimal256, decimal128_to_i128, is_decimal256_null, is_long256_null, is_nullable_type,
    is_uuid_null, micro_to_exact_nano, nano_to_exact_micro, utf16_bytes_to_canonical_utf8, MinMax,
    INV_125, MAX_MICRO_FOR_NANO, MIN_MICRO_FOR_NANO,
};
use crate::kernel::runtime_filter::symbol::{match_utf8_bytes, ProbeSymbolCache};
use crate::kernel::runtime_filter::{
    hash_pair_words, hash_quad_words, FilterData, FilterState, RuntimeFilter, RuntimeFilterKeySpec,
    COMPOSITE_NULL_WORD,
};
use crate::kernel::simd::{
    dispatch, first_rows, RowList, Simd, SimdTask, Tier, Words, CHUNK, WORD,
};
use std::cmp::Ordering;
use std::mem::{align_of, size_of};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{
    f32x16, f32x8, f64x8, i16x8, i32x16, i32x8, i64x8, i8x8, mask32x16, mask64x8, u16x32, u16x8,
    u32x16, u32x8, u64x8, u8x64, u8x8, Select,
};
use std::slice;

/// Maximum dictionary entries cached per `(filter, dict_id)` in [`ProbeScratch`].
const MAX_DICT_CACHE_ENTRIES: u32 = 65_536;
/// Number of small LRU/ring slots for `layout::DICT` passing-code bitsets on [`ProbeScratch`].
const DICT_CACHE_SLOTS: usize = 4;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct DictCacheKey {
    filter_ptr: usize,
    filter_gen: u64,
    dict_id: u64,
    dict_len: u32,
    probe_ty: SqlType,
}

impl DictCacheKey {
    const EMPTY: Self = Self {
        filter_ptr: 0,
        filter_gen: 0,
        dict_id: 0,
        dict_len: 0,
        probe_ty: SqlType::UNDEFINED,
    };
}

struct DictCacheEntry {
    key: DictCacheKey,
    all_miss: bool,
    all_hit: bool,
    words: AcVec<u64>,
}

impl DictCacheEntry {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            key: DictCacheKey::EMPTY,
            all_miss: false,
            all_hit: false,
            words: AcVec::new_in(allocator.clone()),
        }
    }

    fn renew(&mut self, excess: &mut Excess) {
        self.key = DictCacheKey::EMPTY;
        self.all_miss = false;
        self.all_hit = false;
        self.words.renew(excess);
    }
}

/// Reusable per-driver scratch space for [`RuntimeFilter::probe_batch`].
pub struct ProbeScratch {
    allocator: QdbAllocator,
    readers: AcVec<ColumnReader>,
    composed: AcVec<u32>,
    utf8_buf: AcVec<u8>,
    /// Composite-key reusable per-batch buffers (zero per-batch heap allocations).
    comp_acc: AcVec<u64>,
    comp_cand: AcVec<u64>,
    comp_err: AcVec<u64>,
    /// Per-`(filter, generation, dict_id)` cached passing-code bitsets for `layout::DICT`.
    dict_cache: [DictCacheEntry; DICT_CACHE_SLOTS],
    dict_cache_next: usize,
    words: Words,
    hashes: [u64; CHUNK],
}

impl Renew for ProbeScratch {
    fn renew(&mut self, excess: &mut Excess) {
        for r in self.readers.iter_mut() {
            r.renew(excess);
        }
        self.composed.renew(excess);
        self.utf8_buf.renew(excess);
        self.comp_acc.renew(excess);
        self.comp_cand.renew(excess);
        self.comp_err.renew(excess);
        for slot in &mut self.dict_cache {
            slot.renew(excess);
        }
        self.dict_cache_next = 0;
    }
}

impl ProbeScratch {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            allocator: allocator.clone(),
            readers: AcVec::new_in(allocator.clone()),
            composed: AcVec::new_in(allocator.clone()),
            utf8_buf: AcVec::new_in(allocator.clone()),
            comp_acc: AcVec::new_in(allocator.clone()),
            comp_cand: AcVec::new_in(allocator.clone()),
            comp_err: AcVec::new_in(allocator.clone()),
            dict_cache: std::array::from_fn(|_| DictCacheEntry::new(allocator)),
            dict_cache_next: 0,
            words: Words::new(),
            hashes: [0u64; CHUNK],
        }
    }

    fn reader_for(&mut self, index: usize, ty: SqlType) -> KernelResult<&mut ColumnReader> {
        while self.readers.len() <= index {
            self.readers.push(ColumnReader::new(ty, &self.allocator)?)?;
        }
        let reader = &mut self.readers[index];
        reader.set_type(ty)?;
        Ok(reader)
    }
}

/// Validates basic descriptor invariants before accessing raw memory.
fn validate_column_desc(desc: &ColumnDesc, column: u32, rows: usize) -> KernelResult<()> {
    if desc.data_size > isize::MAX as u64 {
        return Err(KernelError::invalid(format!(
            "column {column} data size {} exceeds isize::MAX",
            desc.data_size
        )));
    }
    if desc.aux_size > isize::MAX as u64 {
        return Err(KernelError::invalid(format!(
            "column {column} aux size {} exceeds isize::MAX",
            desc.aux_size
        )));
    }
    if desc.error_count > isize::MAX as u64 {
        return Err(KernelError::invalid(format!(
            "column {column} error count {} exceeds isize::MAX",
            desc.error_count
        )));
    }
    if desc.index != 0 && rows > 0 && !(desc.index as usize).is_multiple_of(align_of::<i32>()) {
        return Err(KernelError::invalid(format!(
            "column {column} index pointer is misaligned"
        )));
    }
    Ok(())
}

/// Returns whether a probe column of `probe_ty` can legally probe a filter key of `filter_ty`.
pub(crate) fn are_key_types_compatible(filter_ty: SqlType, probe_ty: SqlType) -> bool {
    if filter_ty == probe_ty {
        return true;
    }
    // Cross-precision TIMESTAMP (`TIMESTAMP_MICRO <-> TIMESTAMP_NANO`).
    if filter_ty.tag() == tag::TIMESTAMP && probe_ty.tag() == tag::TIMESTAMP {
        return true;
    }
    // Text types share canonical UTF-8 semantics (`VARCHAR`, `VARCHAR_SLICE`, `STRING`, `SYMBOL`).
    if filter_ty.is_text() && probe_ty.is_text() {
        return true;
    }
    // Lossless signed integer widening / narrowing among `{BYTE, SHORT, INT, LONG}`.
    let is_plain_signed_int =
        |t: SqlType| matches!(t.tag(), tag::BYTE | tag::SHORT | tag::INT | tag::LONG);
    is_plain_signed_int(filter_ty) && is_plain_signed_int(probe_ty)
}

/// Returns a zero-copy borrowed slice over `desc` when it is a contiguous, aligned, error-free
/// `layout::FIXED` run of `rows` elements of type `T`.
///
/// # Safety
/// `desc.data` points to `desc.data_size` readable bytes for `'a`.
#[inline]
unsafe fn try_contiguous_slice<'a, T>(desc: &ColumnDesc, rows: usize) -> Option<&'a [T]> {
    if desc.layout != layout::FIXED
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.error_count != 0
        || desc.data == 0
    {
        return None;
    }
    let width = size_of::<T>() as u64;
    let start_bytes = (desc.identity_start as u64).checked_mul(width)?;
    let len_bytes = (rows as u64).checked_mul(width)?;
    let end_bytes = start_bytes.checked_add(len_bytes)?;
    if end_bytes > desc.data_size {
        return None;
    }
    let ptr_addr = desc.data.checked_add(start_bytes)?;
    if !(ptr_addr as usize).is_multiple_of(align_of::<T>()) {
        return None;
    }
    // SAFETY: forwarded to caller; bounds, non-null, and alignment verified above.
    Some(unsafe { slice::from_raw_parts(ptr_addr as *const T, rows) })
}

/// Composes `desc` with `input_selection` (every index already verified `< rows`), returning a
/// descriptor of length `input_selection.len()` whose `index` points into `composed_buf` if needed.
///
/// # Safety
/// `desc.index` (if non-zero) points to at least `rows` readable `u32` values.
unsafe fn compose_desc_for_selection(
    desc: &ColumnDesc,
    selection: &[u32],
    composed_buf: &mut AcVec<u32>,
) -> KernelResult<ColumnDesc> {
    if desc.layout == layout::ABSENT || (desc.index == 0 && desc.identity_step == 0) {
        return Ok(*desc);
    }
    composed_buf.clear();
    composed_buf.resize(selection.len(), 0)?;
    let mapping = (desc.index, desc.identity_start, desc.identity_step);
    // SAFETY: forwarded to caller; every `selection[i] < rows`.
    unsafe { compose(mapping, selection, composed_buf) };
    Ok(ColumnDesc {
        index: composed_buf.as_ptr() as u64,
        identity_start: 0,
        identity_step: 0,
        ..*desc
    })
}

/// Builds a 64-bit bitmask of rows in `[base, base + len)` that carry a [`CellError`], advancing
/// `err_cursor` monotonically through the sorted `errors` slice.
#[inline(always)]
fn error_mask_for_word(
    errors: &[CellError],
    err_cursor: &mut usize,
    base: usize,
    len: usize,
) -> u64 {
    if *err_cursor >= errors.len() {
        return 0;
    }
    let end = base + len;
    let mut mask = 0u64;
    while *err_cursor < errors.len() {
        let r = errors[*err_cursor].row as usize;
        if r < base {
            *err_cursor += 1;
            continue;
        }
        if r >= end {
            break;
        }
        mask |= 1u64 << (r - base);
        *err_cursor += 1;
    }
    mask
}

/// Emits passing rows of a 64-row word starting at `base` into `out_list`, mapping through
/// `input_selection` if present.
#[inline(always)]
fn emit_word<S: Simd>(
    simd: S,
    out_list: &mut RowList,
    mask: u64,
    base: usize,
    len: usize,
    input_selection: Option<&[u32]>,
) {
    let valid_mask = mask & first_rows(len);
    match input_selection {
        None => out_list.put(simd, valid_mask, base),
        Some(sel) => out_list.put_kept(simd, valid_mask, &sel[base..base + len]),
    }
}

/// Emits all `count` rows (either `input_selection` or `0..count`) into `out_selection`.
#[inline]
fn emit_all(
    count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
) -> KernelResult<usize> {
    let dst = out_selection
        .get_mut(..count)
        .ok_or_else(|| KernelError::invalid("output selection buffer too small"))?;
    match input_selection {
        Some(sel) => dst.copy_from_slice(&sel[..count]),
        None => {
            for (i, slot) in dst.iter_mut().enumerate() {
                *slot = i as u32;
            }
        }
    }
    Ok(count)
}

impl RuntimeFilter {
    /// Validates `columns` and `key_columns` against this filter's spec (used by both
    /// [`Self::probe_batch`] and `Pipeline::dynamic_filter` before inspecting `state`).
    pub(crate) fn validate_probe_inputs(
        &self,
        columns: &[ColumnDesc],
        key_columns: &[u32],
        rows: usize,
    ) -> KernelResult<()> {
        if key_columns.len() != self.spec.key_count() {
            return Err(KernelError::invalid(format!(
                "runtime filter expects {} key column(s), got {}",
                self.spec.key_count(),
                key_columns.len()
            )));
        }
        for (&col_idx, key_spec) in key_columns.iter().zip(self.spec.keys()) {
            let desc = columns.get(col_idx as usize).ok_or_else(|| {
                KernelError::invalid(format!(
                    "runtime filter key column {col_idx} out of bounds ({} columns)",
                    columns.len()
                ))
            })?;
            validate_column_desc(desc, col_idx, rows)?;
            if desc.layout != layout::ABSENT || desc.ty != 0 {
                let probe_ty = SqlType::of(desc.ty);
                if !are_key_types_compatible(key_spec.ty, probe_ty) {
                    return Err(KernelError::invalid(format!(
                        "incompatible probe key type {probe_ty} for filter key type {}",
                        key_spec.ty
                    )));
                }
            }
        }
        Ok(())
    }

    /// Probes a batch of `rows` rows described by `columns` using the key columns in `key_columns`,
    /// writing passing original row indices into `out_selection` and returning how many passed.
    ///
    /// - When `input_selection` is `Some(sel)`, only rows in `sel` (each validated `< rows`) are
    ///   probed, and passing row indices from `sel` are written to `out_selection` in ascending
    ///   order.
    /// - Rows with a pending [`CellError`] in any key column are always preserved so downstream
    ///   operators report errors in exact row order.
    ///
    /// # Safety
    /// Every referenced [`ColumnDesc`] describes readable memory valid for the duration of the
    /// call, and any `SYMBOL` column's `symbols` descriptor is live and valid.
    pub unsafe fn probe_batch(
        &self,
        columns: &[ColumnDesc],
        key_columns: &[u32],
        rows: usize,
        input_selection: Option<&[u32]>,
        out_selection: &mut [u32],
        scratch: &mut ProbeScratch,
    ) -> KernelResult<usize> {
        self.validate_probe_inputs(columns, key_columns, rows)?;
        let active_count = match input_selection {
            Some(sel) => {
                if let Some(&bad) = sel.iter().find(|&&r| r as usize >= rows) {
                    return Err(KernelError::invalid(format!(
                        "input selection row {bad} out of bounds for batch of {rows} rows"
                    )));
                }
                sel.len()
            }
            None => rows,
        };
        if out_selection.len() < active_count {
            return Err(KernelError::invalid(format!(
                "output selection buffer ({}) smaller than active row count ({active_count})",
                out_selection.len()
            )));
        }

        let state = self.state();
        match state {
            FilterState::Unbuilt => {
                return Err(KernelError::invalid("probing an unbuilt runtime filter"));
            }
            FilterState::Empty => {
                if active_count == 0 {
                    return Ok(0);
                }
                let has_any_error = key_columns
                    .iter()
                    .any(|&c| columns[c as usize].error_count > 0);
                if !has_any_error {
                    return Ok(0);
                }
                // SAFETY: forwarded to caller.
                return unsafe {
                    self.collect_errored_rows_only(
                        columns,
                        key_columns,
                        active_count,
                        input_selection,
                        out_selection,
                        scratch,
                    )
                };
            }
            FilterState::Bypassed => {
                return emit_all(active_count, input_selection, out_selection);
            }
            FilterState::Ready | FilterState::MinMaxOnly => {}
        }

        if active_count == 0 {
            return Ok(0);
        }

        // SAFETY: `state` Acquire load observed `Ready` or `MinMaxOnly` publication.
        let data = unsafe { self.published_data() };
        if self.spec.is_single_key() {
            let col_idx = key_columns[0];
            let desc = &columns[col_idx as usize];
            let key_spec = self.spec.keys()[0];
            // SAFETY: caller of `probe_batch` guaranteed valid descriptors.
            unsafe {
                probe_single_key(
                    self.tier,
                    self,
                    data,
                    key_spec,
                    desc,
                    col_idx,
                    active_count,
                    input_selection,
                    out_selection,
                    scratch,
                )
            }
        } else {
            dispatch(
                self.tier,
                ProbeCompositeTask {
                    filter: self,
                    data,
                    columns,
                    key_columns,
                    active_count,
                    input_selection,
                    out_selection,
                    scratch,
                },
            )
        }
    }

    /// Collects only rows that carry a key-column cell error when the filter is `Empty`.
    ///
    /// # Safety
    /// Same as [`Self::probe_batch`].
    unsafe fn collect_errored_rows_only(
        &self,
        columns: &[ColumnDesc],
        key_columns: &[u32],
        active_count: usize,
        input_selection: Option<&[u32]>,
        out_selection: &mut [u32],
        scratch: &mut ProbeScratch,
    ) -> KernelResult<usize> {
        let mut errored = AcVec::new_in(self.allocator.clone());
        errored.resize(active_count.div_ceil(64), 0u64)?;
        for (k, &col_idx) in key_columns.iter().enumerate() {
            let desc = &columns[col_idx as usize];
            if desc.error_count == 0 {
                continue;
            }
            let effective = match input_selection {
                Some(sel) => {
                    unsafe { compose_desc_for_selection(desc, sel, &mut scratch.composed) }?
                }
                None => *desc,
            };
            let probe_ty = if effective.layout == layout::ABSENT && effective.ty == 0 {
                self.spec.keys()[k].ty
            } else {
                SqlType::of(effective.ty)
            };
            let reader = scratch.reader_for(k, probe_ty)?;
            // SAFETY: forwarded to caller.
            unsafe { reader.load(&effective, col_idx, active_count, self.tier) }?;
            for err in reader.errors() {
                let r = err.row as usize;
                if r < active_count {
                    errored[r >> 6] |= 1u64 << (r & 63);
                }
            }
        }
        let mut count = 0usize;
        for (w_idx, &word) in errored.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let idx = w_idx * 64 + bit;
                if idx < active_count {
                    out_selection[count] = match input_selection {
                        Some(sel) => sel[idx],
                        None => idx as u32,
                    };
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    // -------------------------------------------------------------------------
    // Direct dictionary-slice probe helpers (unit-test surface)
    // -------------------------------------------------------------------------

    /// Probes a slice of `i32`-backed Parquet dictionary values (`BOOLEAN`, `BYTE`, `SHORT`,
    /// `CHAR`, `INT`, `IPV4`, `DECIMAL8/16/32`, `GEOBYTE/SHORT/INT`, or narrowed integers against
    /// a wider integer filter), writing a packed bitmask into `out_bits` and returning passing
    /// count.
    #[cfg(test)]
    pub fn probe_i32_slice(
        &self,
        probe_ty: SqlType,
        values: &[i32],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::BOOLEAN
                | tag::BYTE
                | tag::SHORT
                | tag::CHAR
                | tag::INT
                | tag::IPV4
                | tag::DECIMAL8
                | tag::DECIMAL16
                | tag::DECIMAL32
                | tag::GEOBYTE
                | tag::GEOSHORT
                | tag::GEOINT
        ) {
            return Err(KernelError::invalid(format!(
                "probe_i32_slice does not accept type {probe_ty}"
            )));
        }
        validate_dict_probe(self, probe_ty, values.len(), out_bits)?;
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, values.len());
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, values.len())),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeI32 { filter: self, data, probe_ty, values, out_bits },
                ))
            }
        }
    }

    /// Probes a slice of `i64`-backed Parquet dictionary values (`LONG`, `DATE`, `TIMESTAMP_MICRO`,
    /// `TIMESTAMP_NANO`, `DECIMAL64`, `GEOLONG`, including cross-precision timestamps).
    #[cfg(test)]
    pub fn probe_i64_slice(
        &self,
        probe_ty: SqlType,
        values: &[i64],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 | tag::GEOLONG
        ) {
            return Err(KernelError::invalid(format!(
                "probe_i64_slice does not accept type {probe_ty}"
            )));
        }
        validate_dict_probe(self, probe_ty, values.len(), out_bits)?;
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, values.len());
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, values.len())),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeI64 { filter: self, data, probe_ty, values, out_bits },
                ))
            }
        }
    }

    /// Probes a slice of `f32` Parquet dictionary values (`FLOAT`).
    #[cfg(test)]
    pub fn probe_f32_slice(&self, values: &[f32], out_bits: &mut [u64]) -> KernelResult<usize> {
        validate_dict_probe(self, SqlType::FLOAT, values.len(), out_bits)?;
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, values.len());
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, values.len())),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeF32 { filter: self, data, values, out_bits },
                ))
            }
        }
    }

    /// Probes a slice of `f64` Parquet dictionary values (`DOUBLE`).
    #[cfg(test)]
    pub fn probe_f64_slice(&self, values: &[f64], out_bits: &mut [u64]) -> KernelResult<usize> {
        validate_dict_probe(self, SqlType::DOUBLE, values.len(), out_bits)?;
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, values.len());
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, values.len())),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeF64 { filter: self, data, values, out_bits },
                ))
            }
        }
    }

    /// Probes a slice of optional UTF-8 byte slices (Parquet `VARCHAR` / `STRING` / `SYMBOL`
    /// dictionary values), writing a packed bitmask into `out_bits` and returning passing count.
    #[cfg(test)]
    pub fn probe_utf8_slices(
        &self,
        values: &[Option<&[u8]>],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        validate_dict_probe(self, SqlType::VARCHAR, values.len(), out_bits)?;
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, values.len());
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, values.len())),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeUtf8 { filter: self, data, values, out_bits },
                ))
            }
        }
    }

    /// Probes a contiguous byte slice of wide fixed-width elements (`DECIMAL128`, `UUID`,
    /// `LONG128`, `INTERVAL`, `DECIMAL256`, `LONG256`), writing a packed bitmask into `out_bits`
    /// and returning passing count.
    #[cfg(test)]
    pub fn probe_fixed_bytes_slice(
        &self,
        probe_ty: SqlType,
        elem_width: usize,
        bytes: &[u8],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        if !matches!(
            probe_ty.tag(),
            tag::DECIMAL128
                | tag::UUID
                | tag::LONG128
                | tag::INTERVAL
                | tag::DECIMAL256
                | tag::LONG256
        ) {
            return Err(KernelError::invalid(format!(
                "probe_fixed_bytes_slice does not accept type {probe_ty}"
            )));
        }
        if elem_width == 0 || !bytes.len().is_multiple_of(elem_width) {
            return Err(KernelError::invalid(format!(
                "invalid fixed-width slice length {} for width {elem_width}",
                bytes.len()
            )));
        }
        let count = bytes.len() / elem_width;
        validate_dict_probe(self, probe_ty, count, out_bits)?;
        if probe_ty.fixed_width() != Some(elem_width) {
            return Err(KernelError::invalid(format!(
                "type {probe_ty} does not have fixed width {elem_width}"
            )));
        }
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                clear_words(out_bits, count);
                Ok(0)
            }
            FilterState::Bypassed => Ok(fill_all_bits(out_bits, count)),
            FilterState::Ready | FilterState::MinMaxOnly => {
                // SAFETY: state Acquire load observed publication.
                let data = unsafe { self.published_data() };
                Ok(dispatch(
                    self.tier,
                    DictProbeFixedBytes {
                        filter: self,
                        data,
                        probe_ty,
                        elem_width,
                        bytes,
                        count,
                        out_bits,
                    },
                ))
            }
        }
    }
}

#[cfg(test)]
fn validate_dict_probe(
    filter: &RuntimeFilter,
    probe_ty: SqlType,
    count: usize,
    out_bits: &[u64],
) -> KernelResult<()> {
    if !filter.spec.is_single_key() {
        return Err(KernelError::invalid(
            "dictionary slice probe requires a single-key runtime filter",
        ));
    }
    if !are_key_types_compatible(filter.spec.primary_type(), probe_ty) {
        return Err(KernelError::invalid(format!(
            "incompatible dictionary probe type {probe_ty} for filter key type {}",
            filter.spec.primary_type()
        )));
    }
    let words_needed = count.div_ceil(64);
    if out_bits.len() < words_needed {
        return Err(KernelError::invalid(format!(
            "output bitmask ({} words) smaller than required ({words_needed})",
            out_bits.len()
        )));
    }
    Ok(())
}

#[cfg(test)]
fn clear_words(out_bits: &mut [u64], count: usize) {
    let words = count.div_ceil(64);
    out_bits[..words].fill(0);
}

#[cfg(test)]
fn fill_all_bits(out_bits: &mut [u64], count: usize) -> usize {
    let full = count / 64;
    let rem = count % 64;
    out_bits[..full].fill(u64::MAX);
    if rem > 0 {
        out_bits[full] = first_rows(rem);
    }
    count
}

// =============================================================================
// Per-type SIMD-dispatched batch probe tasks (small frames + clean #[target_feature])
// =============================================================================

struct ProbeCompositeTask<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    columns: &'a [ColumnDesc],
    key_columns: &'a [u32],
    active_count: usize,
    input_selection: Option<&'a [u32]>,
    out_selection: &'a mut [u32],
    scratch: &'a mut ProbeScratch,
}

impl SimdTask for ProbeCompositeTask<'_> {
    type Output = KernelResult<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<usize> {
        // SAFETY: caller of `probe_batch` guaranteed valid descriptors.
        unsafe {
            probe_composite_key(
                simd,
                self.filter,
                self.data,
                self.columns,
                self.key_columns,
                self.active_count,
                self.input_selection,
                self.out_selection,
                self.scratch,
            )
        }
    }
}

struct ProbeSingleI64ScalarTask<'a> {
    data: &'a FilterData,
    value: i64,
    null_sentinel: Option<i64>,
    pass_null: bool,
}

impl SimdTask for ProbeSingleI64ScalarTask<'_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        probe_single_i64_scalar(self.data, self.value, self.null_sentinel, self.pass_null)
    }
}

macro_rules! def_slice_task {
    ($name:ident, $val:ty, $func:ident) => {
        struct $name<'a, 'o> {
            data: &'a FilterData,
            vals: &'a [$val],
            pass_null: bool,
            errors: &'a [CellError],
            input_selection: Option<&'a [u32]>,
            out: &'a mut RowList<'o>,
            words: &'a mut Words,
            hashes: &'a mut [u64; CHUNK],
        }

        impl SimdTask for $name<'_, '_> {
            type Output = ();

            #[inline(always)]
            fn run<S: Simd>(self, simd: S) {
                $func(
                    simd,
                    self.data,
                    self.vals,
                    self.pass_null,
                    self.errors,
                    self.input_selection,
                    self.out,
                    self.words,
                    self.hashes,
                );
            }
        }
    };
    ($name:ident, $val:ty, $func:ident, sentinel) => {
        struct $name<'a, 'o> {
            data: &'a FilterData,
            vals: &'a [$val],
            null_sentinel: Option<$val>,
            pass_null: bool,
            errors: &'a [CellError],
            input_selection: Option<&'a [u32]>,
            out: &'a mut RowList<'o>,
            words: &'a mut Words,
            hashes: &'a mut [u64; CHUNK],
        }

        impl SimdTask for $name<'_, '_> {
            type Output = ();

            #[inline(always)]
            fn run<S: Simd>(self, simd: S) {
                $func(
                    simd,
                    self.data,
                    self.vals,
                    self.null_sentinel,
                    self.pass_null,
                    self.errors,
                    self.input_selection,
                    self.out,
                    self.words,
                    self.hashes,
                );
            }
        }
    };
}

def_slice_task!(ProbeI64SliceTask, i64, probe_i64_slice_simd, sentinel);
def_slice_task!(ProbeI32SliceTask, i32, probe_i32_slice_simd, sentinel);
def_slice_task!(ProbeI16SliceTask, i16, probe_i16_slice_simd, sentinel);
def_slice_task!(ProbeI8SliceTask, i8, probe_i8_slice_simd, sentinel);
def_slice_task!(ProbeU32SliceTask, u32, probe_u32_slice_simd);
def_slice_task!(ProbeU16SliceTask, u16, probe_u16_slice_simd);
def_slice_task!(ProbeF32SliceTask, f32, probe_f32_slice_simd);
def_slice_task!(ProbeF64SliceTask, f64, probe_f64_slice_simd);
def_slice_task!(ProbeGeoByteSliceTask, i8, probe_geobyte_slice_simd);
def_slice_task!(ProbeGeoShortSliceTask, i16, probe_geoshort_slice_simd);
def_slice_task!(ProbeGeoIntSliceTask, i32, probe_geoint_slice_simd);
def_slice_task!(ProbeGeoLongSliceTask, i64, probe_geolong_slice_simd);

struct ProbeBoolSliceTask<'a, 'o> {
    data: &'a FilterData,
    vals: &'a [u8],
    errors: &'a [CellError],
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
}

impl SimdTask for ProbeBoolSliceTask<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        probe_bool_slice_simd(
            simd,
            self.data,
            self.vals,
            self.errors,
            self.input_selection,
            self.out,
        );
    }
}

struct ProbeCrossTsSliceTask<'a, 'o> {
    data: &'a FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    vals: &'a [i64],
    pass_null: bool,
    errors: &'a [CellError],
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
    words: &'a mut Words,
    hashes: &'a mut [u64; CHUNK],
}

impl SimdTask for ProbeCrossTsSliceTask<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        probe_cross_timestamp_slice(
            simd,
            self.data,
            self.filter_ty,
            self.probe_ty,
            self.vals,
            self.pass_null,
            self.errors,
            self.input_selection,
            self.out,
            self.words,
            self.hashes,
        );
    }
}

struct ProbeSymbolSliceTask<'a, 'o> {
    data: &'a FilterData,
    vals: &'a [i32],
    symbols: Option<Symbols>,
    pass_null: bool,
    errors: &'a [CellError],
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
    utf8_buf: &'a mut AcVec<u8>,
}

impl SimdTask for ProbeSymbolSliceTask<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: caller guarantees valid `symbols`.
        unsafe {
            probe_symbol_slice(
                simd,
                self.data,
                self.vals,
                self.symbols,
                self.pass_null,
                self.errors,
                self.input_selection,
                self.out,
                self.utf8_buf,
            )
        }
    }
}

struct ProbeWideDenseTask<'a, 'o> {
    data: &'a FilterData,
    probe_ty: SqlType,
    vec: &'a crate::kernel::expr::vector::Vector,
    pass_null: bool,
    rows: usize,
    errors: &'a [CellError],
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
    hashes: &'a mut [u64; CHUNK],
    utf8_buf: &'a mut AcVec<u8>,
}

impl SimdTask for ProbeWideDenseTask<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        // SAFETY: caller guarantees `vec` holds `rows` valid elements of `probe_ty`.
        unsafe {
            probe_wide_dense_vector(
                simd,
                self.data,
                self.probe_ty,
                self.vec,
                self.pass_null,
                self.rows,
                self.errors,
                self.input_selection,
                self.out,
                self.hashes,
                self.utf8_buf,
            )
        }
    }
}

/// Probes a single-key filter across all supported QuestDB types, layouts, and mappings.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_single_key(
    tier: Tier,
    filter: &RuntimeFilter,
    data: &FilterData,
    key_spec: RuntimeFilterKeySpec,
    desc: &ColumnDesc,
    col_idx: u32,
    active_count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<usize> {
    let filter_ty = key_spec.ty;
    let pass_null = key_spec.is_null_equal && data.has_null;

    // ABSENT column fast path: all rows hold the type's default/NULL value.
    if desc.layout == layout::ABSENT {
        let probe_ty = if desc.ty != 0 {
            SqlType::of(desc.ty)
        } else {
            filter_ty
        };
        let passes = if is_nullable_type(probe_ty) {
            pass_null
        } else {
            // Non-nullable BOOLEAN / BYTE / SHORT absent column reads as 0.
            dispatch(
                tier,
                ProbeSingleI64ScalarTask { data, value: 0, null_sentinel: None, pass_null },
            )
        };
        if passes {
            return emit_all(active_count, input_selection, out_selection);
        }
        if desc.error_count == 0 {
            return Ok(0);
        }
        // SAFETY: forwarded to caller.
        return unsafe {
            filter.collect_errored_rows_only(
                slice::from_ref(desc),
                &[0],
                active_count,
                input_selection,
                out_selection,
                scratch,
            )
        };
    }

    let probe_ty = SqlType::of(desc.ty);

    // Cached `layout::DICT` fast path: evaluate `dict_len` unique dictionary entries once per
    // `(filter, generation, dict_id)` and probe rows via SIMD code validation + bitset lookup.
    if desc.layout == layout::DICT
        && DictInput::is_cache_eligible(desc, probe_ty, MAX_DICT_CACHE_ENTRIES)
    {
        if let Some(passed) = unsafe {
            try_probe_single_dict_cached(
                tier,
                filter,
                data,
                filter_ty,
                probe_ty,
                desc,
                col_idx,
                pass_null,
                active_count,
                input_selection,
                out_selection,
                scratch,
            )?
        } {
            return Ok(passed);
        }
    }

    // Zero-copy contiguous fast path (no input_selection, contiguous FIXED, no errors).
    if input_selection.is_none() && desc.layout == layout::FIXED && desc.error_count == 0 {
        if let Some(passed) = unsafe {
            try_probe_single_contiguous(
                tier,
                data,
                filter_ty,
                probe_ty,
                desc,
                pass_null,
                active_count,
                out_selection,
                scratch,
            )?
        } {
            return Ok(passed);
        }
    }

    // General path: compose with `input_selection` if present, load through `ColumnReader::load`.
    let effective = match input_selection {
        Some(sel) => unsafe { compose_desc_for_selection(desc, sel, &mut scratch.composed) }?,
        None => *desc,
    };
    {
        let reader = scratch.reader_for(0, probe_ty)?;
        // SAFETY: forwarded to caller.
        unsafe { reader.load(&effective, col_idx, active_count, filter.tier) }?;
    }

    let probe_symbols = if probe_ty == SqlType::SYMBOL && effective.symbols != 0 {
        // SAFETY: forwarded to caller; `effective.layout != layout::ABSENT` and `ty == SYMBOL`.
        unsafe { Symbols::at(effective.symbols) }?
    } else {
        None
    };

    let ProbeScratch { readers, utf8_buf, words, hashes, .. } = scratch;
    let reader = &readers[0];
    let vec = reader.vector();
    let errors = reader.errors();

    // Constant / scalar column fast path: test 1 value -> emit all or only errored rows.
    if vec.is_scalar() {
        // SAFETY: caller guarantees valid vector and symbol descriptor.
        let passes = unsafe {
            probe_scalar_vector_value(
                data,
                filter_ty,
                probe_ty,
                vec,
                probe_symbols,
                pass_null,
                utf8_buf,
            )
        }?;
        if passes {
            return emit_all(active_count, input_selection, out_selection);
        }
        if errors.is_empty() {
            return Ok(0);
        }
        let mut count = 0usize;
        for err in errors {
            let r = err.row as usize;
            if r < active_count {
                out_selection[count] = match input_selection {
                    Some(sel) => sel[r],
                    None => r as u32,
                };
                count += 1;
            }
        }
        return Ok(count);
    }

    let mut out_list = RowList::new(out_selection);
    // SAFETY: `vec` holds `active_count` valid elements of `probe_ty`.
    unsafe {
        probe_dense_vector(
            tier,
            data,
            filter_ty,
            probe_ty,
            vec,
            probe_symbols,
            pass_null,
            active_count,
            errors,
            input_selection,
            &mut out_list,
            words,
            hashes,
            utf8_buf,
        )?;
    }
    Ok(out_list.count())
}

// =============================================================================
// Cached `layout::DICT` single-key fast path (per-`(filter, gen, dict_id)` bitset)
// =============================================================================

struct BuildDictCacheTask<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    probe_ty: SqlType,
    col_idx: u32,
    dict: &'a DictInput<'a>,
    pass_null: bool,
    out_bits: &'a mut [u64],
}

impl SimdTask for BuildDictCacheTask<'_> {
    type Output = Option<usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Option<usize> {
        let Self {
            filter,
            data,
            probe_ty,
            col_idx,
            dict,
            pass_null,
            out_bits,
        } = self;
        let dict_len = dict.dict_len as usize;
        if dict_len == 0 {
            return Some(0);
        }
        let bloom_opt = data.bloom.is_active().then_some(&data.bloom);
        match probe_ty.tag() {
            tag::VARCHAR => {
                let mut passed = 0usize;
                let mut base = 0usize;
                let mut w_idx = 0usize;
                while base < dict_len {
                    let len = WORD.min(dict_len - base);
                    let mut mask = 0u64;
                    for i in 0..len {
                        let code = (base + i) as u32;
                        // SAFETY: `code < dict.dict_len` and `dict` is a validated VARCHAR dict.
                        let Ok(view) = (unsafe { dict.view_of_entry(code, col_idx) }) else {
                            // Unreferenced malformed dictionary entry: bail out to `ColumnReader`
                            // so an error only triggers if a batch row actually references it.
                            return None;
                        };
                        let hit = if view.is_null() {
                            pass_null
                        } else if !data.has_non_null {
                            false
                        } else {
                            // SAFETY: `view` is a live non-NULL VARCHAR view.
                            let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
                            match_utf8_bytes(bytes, &data.minmax, &data.exact_values, bloom_opt)
                        };
                        mask |= (hit as u64) << i;
                    }
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                    base += len;
                    w_idx += 1;
                }
                Some(passed)
            }
            tag::BOOLEAN => {
                // SAFETY: `dict.aux` holds `dict_len` readable `u8` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const u8, dict_len) };
                let pass_false = probe_single_i64_scalar(data, 0, None, false);
                let pass_true = probe_single_i64_scalar(data, 1, None, false);
                let mut passed = 0usize;
                for (w_idx, chunk) in vals.chunks(WORD).enumerate() {
                    let len = chunk.len();
                    let mask = match (pass_false, pass_true) {
                        (true, true) => first_rows(len),
                        (false, false) => 0,
                        _ => {
                            let mut m = 0u64;
                            for (i, &b) in chunk.iter().enumerate() {
                                let hit = if b != 0 { pass_true } else { pass_false };
                                m |= (hit as u64) << i;
                            }
                            m
                        }
                    };
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
                Some(passed)
            }
            tag::BYTE | tag::DECIMAL8 | tag::GEOBYTE => {
                // SAFETY: `dict.aux` holds `dict_len` readable `i8` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const i8, dict_len) };
                let mut passed = 0usize;
                for (w_idx, chunk) in vals.chunks(WORD).enumerate() {
                    let mut mask = 0u64;
                    for (i, &v) in chunk.iter().enumerate() {
                        let hit = match probe_ty.tag() {
                            tag::BYTE => probe_single_i64_scalar(data, v as i64, None, false),
                            tag::DECIMAL8 => probe_single_i64_scalar(
                                data,
                                v as i64,
                                Some(i8::MIN as i64),
                                pass_null,
                            ),
                            _ => probe_geohash_scalar(data, v as i64, pass_null),
                        };
                        mask |= (hit as u64) << i;
                    }
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
                Some(passed)
            }
            tag::SHORT | tag::DECIMAL16 | tag::GEOSHORT => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned `i16` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const i16, dict_len) };
                let mut passed = 0usize;
                for (w_idx, chunk) in vals.chunks(WORD).enumerate() {
                    let mut mask = 0u64;
                    for (i, &v) in chunk.iter().enumerate() {
                        let hit = match probe_ty.tag() {
                            tag::SHORT => probe_single_i64_scalar(data, v as i64, None, false),
                            tag::DECIMAL16 => probe_single_i64_scalar(
                                data,
                                v as i64,
                                Some(i16::MIN as i64),
                                pass_null,
                            ),
                            _ => probe_geohash_scalar(data, v as i64, pass_null),
                        };
                        mask |= (hit as u64) << i;
                    }
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
                Some(passed)
            }
            tag::CHAR => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned `u16` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const u16, dict_len) };
                let mut passed = 0usize;
                for (w_idx, chunk) in vals.chunks(WORD).enumerate() {
                    let mut mask = 0u64;
                    for (i, &v) in chunk.iter().enumerate() {
                        let hit = probe_single_u32_scalar(data, v as u32, pass_null);
                        mask |= (hit as u64) << i;
                    }
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
                Some(passed)
            }
            tag::INT | tag::DECIMAL32 | tag::GEOINT | tag::IPV4 => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned 4-byte entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const i32, dict_len) };
                Some(DictProbeI32 { filter, data, probe_ty, values: vals, out_bits }.run(simd))
            }
            tag::LONG | tag::DATE | tag::TIMESTAMP | tag::DECIMAL64 | tag::GEOLONG => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned `i64` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const i64, dict_len) };
                Some(DictProbeI64 { filter, data, probe_ty, values: vals, out_bits }.run(simd))
            }
            tag::FLOAT => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned `f32` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const f32, dict_len) };
                Some(DictProbeF32 { filter, data, values: vals, out_bits }.run(simd))
            }
            tag::DOUBLE => {
                // SAFETY: `dict.aux` holds `dict_len` readable aligned `f64` entries.
                let vals = unsafe { slice::from_raw_parts(dict.aux as *const f64, dict_len) };
                Some(DictProbeF64 { filter, data, values: vals, out_bits }.run(simd))
            }
            tag::DECIMAL128
            | tag::UUID
            | tag::LONG128
            | tag::INTERVAL
            | tag::DECIMAL256
            | tag::LONG256 => {
                // SAFETY: `dict.aux` holds `dict_len * dict.entry_size` readable bytes.
                let bytes = unsafe {
                    slice::from_raw_parts(dict.aux as *const u8, dict_len * dict.entry_size)
                };
                Some(
                    DictProbeFixedBytes {
                        filter,
                        data,
                        probe_ty,
                        elem_width: dict.entry_size,
                        bytes,
                        count: dict_len,
                        out_bits,
                    }
                    .run(simd),
                )
            }
            _ => None,
        }
    }
}

/// Validates up to 64 `layout::DICT` `i32` codes via SIMD `i32x16`/`u32x16` and looks up passing
/// bits directly from `words` (zero second load of `codes`). Returns `Err((lane, bad_code))` on
/// the first out-of-range code (`code != -1 && (code as u32) >= dict_len`).
#[inline(always)]
fn eval_dict_codes_word(
    codes: &[i32],
    dict_len: u32,
    words: &[u64],
    all_miss: bool,
    all_hit: bool,
    pass_neg1: bool,
) -> Result<u64, (usize, i32)> {
    let len = codes.len();
    if len == WORD {
        let vneg1 = i32x16::splat(-1);
        let vlen = u32x16::splat(dict_len);
        let vzero = u32x16::splat(0);
        let words_ptr = words.as_ptr();
        let mut hits = 0u64;
        for (c_idx, ch) in codes.as_chunks::<16>().0.iter().enumerate() {
            let vi = i32x16::from_array(*ch);
            let vu = vi.cast::<u32>();
            let is_neg1 = vi.simd_eq(vneg1);
            let in_bounds = vu.simd_lt(vlen);
            let bad = !(in_bounds | is_neg1);
            if bad.any() {
                let j = bad.to_bitmask().trailing_zeros() as usize;
                return Err((c_idx * 16 + j, ch[j]));
            }
            if all_miss {
                if pass_neg1 {
                    hits |= is_neg1.to_bitmask() << (c_idx * 16);
                }
            } else if all_hit {
                if pass_neg1 {
                    hits |= 0xFFFFu64 << (c_idx * 16);
                } else {
                    hits |= in_bounds.to_bitmask() << (c_idx * 16);
                }
            } else {
                let ok_mask = in_bounds.to_bitmask();
                if ok_mask != 0 {
                    let mut h = 0u64;
                    if ok_mask.count_ones() <= 4 {
                        let mut rem = ok_mask;
                        while rem != 0 {
                            let j = rem.trailing_zeros() as usize;
                            rem &= rem - 1;
                            let code = ch[j] as u32;
                            // SAFETY: `in_bounds` guarantees `code < dict_len`, so `(code >> 6) < words.len()`.
                            let w = unsafe { *words_ptr.add((code >> 6) as usize) };
                            h |= ((w >> (code & 63)) & 1) << j;
                        }
                    } else {
                        let c_safe = in_bounds.select(vu, vzero).to_array();
                        let mut j = 0usize;
                        while j < 16 {
                            // SAFETY: `!all_miss && !all_hit` implies `dict_len > 0` (`words` non-empty)
                            // and every `c_safe` lane is `< dict_len`.
                            unsafe {
                                let c0 = *c_safe.get_unchecked(j);
                                let c1 = *c_safe.get_unchecked(j + 1);
                                let c2 = *c_safe.get_unchecked(j + 2);
                                let c3 = *c_safe.get_unchecked(j + 3);
                                let b0 = (*words_ptr.add((c0 >> 6) as usize) >> (c0 & 63)) & 1;
                                let b1 = (*words_ptr.add((c1 >> 6) as usize) >> (c1 & 63)) & 1;
                                let b2 = (*words_ptr.add((c2 >> 6) as usize) >> (c2 & 63)) & 1;
                                let b3 = (*words_ptr.add((c3 >> 6) as usize) >> (c3 & 63)) & 1;
                                h |= (b0 | (b1 << 1) | (b2 << 2) | (b3 << 3)) << j;
                            }
                            j += 4;
                        }
                        h &= ok_mask;
                    }
                    hits |= h << (c_idx * 16);
                }
                if pass_neg1 {
                    hits |= is_neg1.to_bitmask() << (c_idx * 16);
                }
            }
        }
        return Ok(hits);
    }

    let mut hits = 0u64;
    for (i, &code) in codes.iter().enumerate() {
        if code == -1 {
            if pass_neg1 {
                hits |= 1u64 << i;
            }
        } else if (code as u32) < dict_len {
            let hit = if all_miss {
                false
            } else if all_hit {
                true
            } else {
                let c = code as usize;
                ((words[c >> 6] >> (c & 63)) & 1) != 0
            };
            hits |= (hit as u64) << i;
        } else {
            return Err((i, code));
        }
    }
    Ok(hits)
}

struct ProbeDictCodesTask<'a, 'o> {
    dict: &'a DictInput<'a>,
    col_idx: u32,
    active_count: usize,
    words: &'a [u64],
    all_miss: bool,
    all_hit: bool,
    pass_neg1: bool,
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
}

impl SimdTask for ProbeDictCodesTask<'_, '_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            dict,
            col_idx,
            active_count,
            words,
            all_miss,
            all_hit,
            pass_neg1,
            input_selection,
            out,
        } = self;
        let dict_len = dict.dict_len;
        match dict.mapping {
            Mapping::Empty => Ok(()),
            Mapping::Shared(_) => Ok(()),
            Mapping::Run { start, step: 1 } => {
                let codes = dict.codes_slice(start as usize, active_count);
                let mut base = 0usize;
                while base < active_count {
                    let len = WORD.min(active_count - base);
                    let mask = eval_dict_codes_word(
                        &codes[base..base + len],
                        dict_len,
                        words,
                        all_miss,
                        all_hit,
                        pass_neg1,
                    )
                    .map_err(|(lane, bad)| {
                        DictInput::invalid_code(
                            col_idx,
                            start as usize + base + lane,
                            bad,
                            dict_len,
                        )
                    })?;
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                Ok(())
            }
            _ => {
                let mut code_buf = [0i32; WORD];
                let mut base = 0usize;
                while base < active_count {
                    let len = WORD.min(active_count - base);
                    for (i, slot) in code_buf[..len].iter_mut().enumerate() {
                        *slot = dict.code_at_physical(dict.mapping.physical(base + i));
                    }
                    let mask = eval_dict_codes_word(
                        &code_buf[..len],
                        dict_len,
                        words,
                        all_miss,
                        all_hit,
                        pass_neg1,
                    )
                    .map_err(|(lane, bad)| {
                        DictInput::invalid_code(
                            col_idx,
                            dict.mapping.physical(base + lane),
                            bad,
                            dict_len,
                        )
                    })?;
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                Ok(())
            }
        }
    }
}

/// Probing fast path for `layout::DICT` columns: evaluates the `dict_len` unique entries once per
/// `(filter, generation, dict_id)` into a cached L1 bitset on `ProbeScratch`, then scans batch
/// codes directly without decompressing, hashing, or re-probing repeated dictionary values.
///
/// Returns `Ok(None)` to fall back transparently to `ColumnReader::load` on OOM or on a malformed
/// unreferenced `VARCHAR` dictionary entry.
#[allow(clippy::too_many_arguments)]
unsafe fn try_probe_single_dict_cached(
    tier: Tier,
    filter: &RuntimeFilter,
    data: &FilterData,
    _filter_ty: SqlType,
    probe_ty: SqlType,
    desc: &ColumnDesc,
    col_idx: u32,
    pass_null: bool,
    active_count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<Option<usize>> {
    let effective = match input_selection {
        Some(sel) => unsafe { compose_desc_for_selection(desc, sel, &mut scratch.composed) }?,
        None => *desc,
    };
    // SAFETY: forwarded to caller; `DictInput::parse` validates all descriptor bounds & mapping.
    let dict = unsafe {
        DictInput::parse(
            &effective,
            col_idx,
            probe_ty,
            active_count,
            Sel::All(active_count),
        )
    }?;
    // For non-nullable `BOOLEAN` / `BYTE` / `SHORT`, `code == -1` materializes as `0`/`false`.
    let pass_neg1 = if is_nullable_type(probe_ty) {
        pass_null
    } else {
        filter.passes_zero_value()
    };

    let key = DictCacheKey {
        filter_ptr: filter as *const RuntimeFilter as usize,
        filter_gen: filter.generation(),
        dict_id: dict.dict_id,
        dict_len: dict.dict_len,
        probe_ty,
    };

    let slot_idx = if let Some(idx) = scratch.dict_cache.iter().position(|e| e.key == key) {
        idx
    } else {
        let idx = scratch.dict_cache_next;
        scratch.dict_cache_next = (idx + 1) % DICT_CACHE_SLOTS;
        let slot = &mut scratch.dict_cache[idx];
        slot.key = DictCacheKey::EMPTY;
        slot.all_miss = false;
        slot.all_hit = false;
        let dict_len = dict.dict_len as usize;
        if dict_len == 0 {
            slot.words.clear();
            slot.all_miss = true;
            slot.key = key;
        } else {
            let words_needed = dict_len.div_ceil(WORD);
            slot.words.clear();
            if slot.words.resize(words_needed, 0).is_err() {
                let _ = take_last_alloc_error();
                return Ok(None);
            }
            let Some(passed) = dispatch(
                tier,
                BuildDictCacheTask {
                    filter,
                    data,
                    probe_ty,
                    col_idx,
                    dict: &dict,
                    pass_null,
                    out_bits: &mut slot.words,
                },
            ) else {
                return Ok(None);
            };
            slot.all_miss = passed == 0;
            slot.all_hit = passed == dict_len;
            slot.key = key;
        }
        idx
    };

    let slot = &scratch.dict_cache[slot_idx];
    if let Mapping::Shared(physical) = dict.mapping {
        let code = dict.code_at_physical(physical);
        if code != -1 && (code as u32) >= dict.dict_len {
            return Err(DictInput::invalid_code(
                col_idx,
                physical,
                code,
                dict.dict_len,
            ));
        }
        let passes = if code == -1 {
            pass_neg1
        } else if slot.all_miss {
            false
        } else if slot.all_hit {
            true
        } else {
            let c = code as usize;
            ((slot.words[c >> 6] >> (c & 63)) & 1) != 0
        };
        return if passes {
            Ok(Some(emit_all(
                active_count,
                input_selection,
                out_selection,
            )?))
        } else {
            Ok(Some(0))
        };
    }

    let mut out = RowList::new(out_selection);
    dispatch(
        tier,
        ProbeDictCodesTask {
            dict: &dict,
            col_idx,
            active_count,
            words: &slot.words,
            all_miss: slot.all_miss,
            all_hit: slot.all_hit,
            pass_neg1,
            input_selection,
            out: &mut out,
        },
    )?;
    Ok(Some(out.count()))
}

/// Zero-copy contiguous fast path for fixed-width columns (`index == 0, step == 1, no errors`).
#[allow(clippy::too_many_arguments)]
unsafe fn try_probe_single_contiguous(
    tier: Tier,
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    desc: &ColumnDesc,
    pass_null: bool,
    rows: usize,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<Option<usize>> {
    match probe_ty.tag() {
        tag::LONG | tag::DATE | tag::DECIMAL64 => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i64>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI64SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(nulls::LONG),
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::TIMESTAMP => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i64>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            if filter_ty == probe_ty {
                dispatch(
                    tier,
                    ProbeI64SliceTask {
                        data,
                        vals,
                        null_sentinel: Some(nulls::LONG),
                        pass_null,
                        errors: &[],
                        input_selection: None,
                        out: &mut out,
                        words: &mut scratch.words,
                        hashes: &mut scratch.hashes,
                    },
                );
            } else {
                dispatch(
                    tier,
                    ProbeCrossTsSliceTask {
                        data,
                        filter_ty,
                        probe_ty,
                        vals,
                        pass_null,
                        errors: &[],
                        input_selection: None,
                        out: &mut out,
                        words: &mut scratch.words,
                        hashes: &mut scratch.hashes,
                    },
                );
            }
            Ok(Some(out.count()))
        }
        tag::INT | tag::DECIMAL32 => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i32>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI32SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(nulls::INT),
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::SHORT => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i16>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI16SliceTask {
                    data,
                    vals,
                    null_sentinel: None,
                    pass_null: false,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::DECIMAL16 => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i16>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI16SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(i16::MIN),
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::BYTE => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i8>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI8SliceTask {
                    data,
                    vals,
                    null_sentinel: None,
                    pass_null: false,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::DECIMAL8 => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i8>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeI8SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(i8::MIN),
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::BOOLEAN => {
            let Some(vals) = (unsafe { try_contiguous_slice::<u8>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeBoolSliceTask {
                    data,
                    vals,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                },
            );
            Ok(Some(out.count()))
        }
        tag::IPV4 => {
            let Some(vals) = (unsafe { try_contiguous_slice::<u32>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeU32SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::CHAR => {
            let Some(vals) = (unsafe { try_contiguous_slice::<u16>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeU16SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::FLOAT => {
            let Some(vals) = (unsafe { try_contiguous_slice::<f32>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeF32SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::DOUBLE => {
            let Some(vals) = (unsafe { try_contiguous_slice::<f64>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeF64SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::GEOBYTE => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i8>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeGeoByteSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::GEOSHORT => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i16>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeGeoShortSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::GEOINT => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i32>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeGeoIntSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::GEOLONG => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i64>(desc, rows) }) else {
                return Ok(None);
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeGeoLongSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                },
            );
            Ok(Some(out.count()))
        }
        tag::SYMBOL => {
            let Some(vals) = (unsafe { try_contiguous_slice::<i32>(desc, rows) }) else {
                return Ok(None);
            };
            let symbols = if desc.symbols != 0 {
                // SAFETY: forwarded to caller.
                unsafe { Symbols::at(desc.symbols) }?
            } else {
                None
            };
            let mut out = RowList::new(out_selection);
            dispatch(
                tier,
                ProbeSymbolSliceTask {
                    data,
                    vals,
                    symbols,
                    pass_null,
                    errors: &[],
                    input_selection: None,
                    out: &mut out,
                    utf8_buf: &mut scratch.utf8_buf,
                },
            )?;
            Ok(Some(out.count()))
        }
        _ => Ok(None),
    }
}

/// Scalar single-key membership test for one `i64` value.
#[inline(always)]
fn probe_single_i64_scalar(
    data: &FilterData,
    val: i64,
    null_sentinel: Option<i64>,
    pass_null: bool,
) -> bool {
    if null_sentinel == Some(val) {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if data.exact_bitset.is_active() {
        return data.exact_bitset.contains_raw(val as u64);
    }
    if let MinMax::Signed64 { min, max } = data.minmax {
        if val < min || val > max {
            return false;
        }
    }
    if data.bloom.is_active() {
        data.bloom
            .probe_hash(crate::kernel::hash::hash_word(val as u64))
    } else {
        true
    }
}

// =============================================================================
// CHUNK = 256 cross-word Bloom prefetch + sparse bypass + zero-copy 64-bit hash
// =============================================================================

/// Hashes a 64-bit word slice directly in 8-wide SIMD (`u64x8`) without copying into `Words`.
/// Matches [`hash_word`] bit for bit across all SIMD tiers.
#[inline(always)]
fn hash_u64_slice_direct(src: &[u64], hashes: &mut [u64; CHUNK]) {
    let seed = u64x8::splat(COLUMNS_SEED);
    let len = src.len();
    let (src_chunks, src_tail) = src.as_chunks::<8>();
    let (dst_chunks, _) = hashes[..len].as_chunks_mut::<8>();
    for (dst, ch) in dst_chunks.iter_mut().zip(src_chunks) {
        let folded = fold_words::<8>(seed, u64x8::from_array(*ch));
        *dst = finish_hashes::<8>(folded).to_array();
    }
    let tail_base = src_chunks.len() * 8;
    for (i, &w) in src_tail.iter().enumerate() {
        hashes[tail_base + i] = hash_word(w);
    }
}

/// Sealed helper enabling zero-copy 64-bit direct hashing (`i64`, `f64`) inside
/// [`eval_bloom_chunk_256`] while widening narrower keys into `Words`.
trait BloomKey: Copy {
    fn to_u64(self) -> u64;
    #[inline(always)]
    fn as_u64_slice(_slice: &[Self]) -> Option<&[u64]> {
        None
    }
}

impl BloomKey for i64 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as u64
    }
    #[inline(always)]
    fn as_u64_slice(slice: &[Self]) -> Option<&[u64]> {
        // SAFETY: `i64` and `u64` share identical size, alignment, and valid bit patterns.
        Some(unsafe { slice::from_raw_parts(slice.as_ptr() as *const u64, slice.len()) })
    }
}

impl BloomKey for f64 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self.to_bits()
    }
    #[inline(always)]
    fn as_u64_slice(slice: &[Self]) -> Option<&[u64]> {
        // SAFETY: `f64` and `u64` share identical size and alignment; every bit pattern is valid `u64`.
        Some(unsafe { slice::from_raw_parts(slice.as_ptr() as *const u64, slice.len()) })
    }
}

impl BloomKey for i32 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as i64 as u64
    }
}

impl BloomKey for i16 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as i64 as u64
    }
}

impl BloomKey for i8 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as i64 as u64
    }
}

impl BloomKey for u32 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as u64
    }
}

impl BloomKey for u16 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self as u64
    }
}

impl BloomKey for f32 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self.to_bits() as u64
    }
}

/// Evaluates up to `CHUNK` (256) rows across `n_words` (1..=4) 64-row words against `bloom`,
/// using:
/// - **All-zero bypass**: skips hashing & Bloom completely when `in_range` is empty across the
///   chunk.
/// - **Sparse bypass**: compacts and hashes ONLY the passing candidate positions when
///   `total_cand <= 8 * n_words` (L3/prefetch Bloom) or `<= 4 * n_words` (L1/L2 Bloom).
/// - **Dense 256-row cross-word prefetch**: hashes 64-bit keys directly with zero copy into
///   `Words`, or widens narrower keys once via `simd.hash_words`, and passes
///   `&hashes[w * WORD..chunk_len]` into `bloom.probe_word` so that it prefetches
///   the words of the first keys behind the 64 it probes.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn eval_bloom_chunk_256<S: Simd, T: BloomKey>(
    simd: S,
    bloom: &WordBloom,
    chunk: &[T],
    in_range: &[u64; 4],
    null_mask: &[u64; 4],
    n_words: usize,
    base: usize,
    errors: &[CellError],
    err_cur: &mut usize,
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
) {
    let chunk_len = chunk.len();
    let mut total_cand = 0u32;
    for &ir in in_range.iter().take(n_words) {
        total_cand += ir.count_ones();
    }

    if total_cand == 0 {
        for (w, &nm) in null_mask.iter().enumerate().take(n_words) {
            let w_off = w * WORD;
            let w_len = WORD.min(chunk_len - w_off);
            let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
            emit_word(
                simd,
                out,
                nm | err_mask,
                base + w_off,
                w_len,
                input_selection,
            );
        }
        return;
    }

    // Sparse Bloom bypass for both L1/L2 (`<= 4 * n_words`) and L3 (`<= 8 * n_words`) Blooms.
    let sparse_limit = if bloom.needs_prefetch() {
        8 * n_words
    } else {
        4 * n_words
    };
    if (total_cand as usize) <= sparse_limit {
        let mut packed_pos = [0u16; 32];
        let mut k = 0usize;
        for (w, &ir) in in_range.iter().take(n_words).enumerate() {
            let mut rem = ir;
            let w_off = w * WORD;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                let idx = w_off + bit;
                // SAFETY: `idx < chunk_len` and `k < total_cand <= 32`.
                unsafe {
                    *words.0.get_unchecked_mut(k) = chunk.get_unchecked(idx).to_u64();
                    *packed_pos.get_unchecked_mut(k) = idx as u16;
                }
                k += 1;
            }
        }
        words.pad(k);
        simd.hash_words(words, hashes, k);
        let hit_bits = bloom.probe_word(&hashes[..k], k);
        let mut bloom_masks = [0u64; 4];
        let mut rem = hit_bits;
        while rem != 0 {
            let j = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let pos = packed_pos[j] as usize;
            bloom_masks[pos >> 6] |= 1u64 << (pos & 63);
        }
        for w in 0..n_words {
            let w_off = w * WORD;
            let w_len = WORD.min(chunk_len - w_off);
            let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
            let mask = (bloom_masks[w] & in_range[w]) | null_mask[w] | err_mask;
            emit_word(simd, out, mask, base + w_off, w_len, input_selection);
        }
        return;
    }

    // Dense 256-row chunk: zero-copy direct hash for 64-bit keys, or `simd.hash_words` + cross-word
    // prefetched `bloom.probe_word`!
    if let Some(u64_slice) = T::as_u64_slice(chunk) {
        hash_u64_slice_direct(u64_slice, hashes);
    } else {
        for (dst, &v) in words.0[..chunk_len].iter_mut().zip(chunk) {
            *dst = v.to_u64();
        }
        words.pad(chunk_len);
        simd.hash_words(words, hashes, chunk_len);
    }
    for w in 0..n_words {
        let w_off = w * WORD;
        let w_len = WORD.min(chunk_len - w_off);
        let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
        let mask = if in_range[w] == 0 {
            null_mask[w] | err_mask
        } else {
            // the hashes behind the 64 of the word are there to be prefetched
            let b_mask = bloom.probe_word(&hashes[w_off..chunk_len], w_len);
            (b_mask & in_range[w]) | null_mask[w] | err_mask
        };
        emit_word(simd, out, mask, base + w_off, w_len, input_selection);
    }
}

/// Evaluates up to `CHUNK` (256) pre-hashed rows (`hashes[..chunk_len]`) against `bloom` with
/// all-zero bypass, sparse bypass, and prefetches for the keys behind each 64.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn eval_prehashed_bloom_chunk_256<S: Simd>(
    simd: S,
    bloom: &WordBloom,
    hashes: &[u64],
    in_range: &[u64; 4],
    null_mask: &[u64; 4],
    n_words: usize,
    chunk_len: usize,
    base: usize,
    errors: &[CellError],
    err_cur: &mut usize,
    input_selection: Option<&[u32]>,
    out: &mut RowList,
) {
    let mut total_cand = 0u32;
    for &ir in in_range.iter().take(n_words) {
        total_cand += ir.count_ones();
    }

    if total_cand == 0 {
        for (w, &nm) in null_mask.iter().enumerate().take(n_words) {
            let w_off = w * WORD;
            let w_len = WORD.min(chunk_len - w_off);
            let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
            emit_word(
                simd,
                out,
                nm | err_mask,
                base + w_off,
                w_len,
                input_selection,
            );
        }
        return;
    }

    let sparse_limit = if bloom.needs_prefetch() {
        8 * n_words
    } else {
        4 * n_words
    };
    if (total_cand as usize) <= sparse_limit {
        let mut packed_hashes = [0u64; 32];
        let mut packed_pos = [0u16; 32];
        let mut k = 0usize;
        for (w, &ir) in in_range.iter().take(n_words).enumerate() {
            let mut rem = ir;
            let w_off = w * WORD;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                let idx = w_off + bit;
                // SAFETY: `idx < chunk_len <= hashes.len()` and `k < total_cand <= 32`.
                unsafe {
                    *packed_hashes.get_unchecked_mut(k) = *hashes.get_unchecked(idx);
                    *packed_pos.get_unchecked_mut(k) = idx as u16;
                }
                k += 1;
            }
        }
        let hit_bits = bloom.probe_word(&packed_hashes[..k], k);
        let mut bloom_masks = [0u64; 4];
        let mut rem = hit_bits;
        while rem != 0 {
            let j = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let pos = packed_pos[j] as usize;
            bloom_masks[pos >> 6] |= 1u64 << (pos & 63);
        }
        for w in 0..n_words {
            let w_off = w * WORD;
            let w_len = WORD.min(chunk_len - w_off);
            let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
            let mask = (bloom_masks[w] & in_range[w]) | null_mask[w] | err_mask;
            emit_word(simd, out, mask, base + w_off, w_len, input_selection);
        }
        return;
    }

    for w in 0..n_words {
        let w_off = w * WORD;
        let w_len = WORD.min(chunk_len - w_off);
        let err_mask = error_mask_for_word(errors, err_cur, base + w_off, w_len);
        let mask = if in_range[w] == 0 {
            null_mask[w] | err_mask
        } else {
            let b_mask = bloom.probe_word(&hashes[w_off..chunk_len], w_len);
            (b_mask & in_range[w]) | null_mask[w] | err_mask
        };
        emit_word(simd, out, mask, base + w_off, w_len, input_selection);
    }
}

// =============================================================================
// 2-op unsigned-shifted SIMD range / null-mask helpers
// =============================================================================

macro_rules! impl_signed_range_masks {
    ($fn_name:ident, $signed:ty, $unsigned:ty, $vec:ty, $lanes:literal) => {
        #[inline(always)]
        fn $fn_name(
            slice: &[$signed],
            range: Option<($signed, $signed)>,
            null_sentinel: Option<$signed>,
            pass_null: bool,
        ) -> (u64, u64) {
            let len = slice.len();
            // SAFETY: `$signed` and `$unsigned` have identical size, alignment, and valid bits.
            let u_slice = unsafe { slice::from_raw_parts(slice.as_ptr() as *const $unsigned, len) };
            let mut in_range = 0u64;
            let mut null_mask = 0u64;

            if len == WORD {
                let (chunks, _) = u_slice.as_chunks::<$lanes>();
                match range {
                    Some((min, max)) => {
                        // Clamp `lo` above `T::MIN` when `T::MIN` is the NULL sentinel so
                        // `(v - lo) <= span` excludes NULL in 2 SIMD ops with no `& !is_null`!
                        let lo = if null_sentinel == Some(<$signed>::MIN) && min == <$signed>::MIN {
                            if max == <$signed>::MIN {
                                if pass_null {
                                    let vnull = <$vec>::splat(<$signed>::MIN as $unsigned);
                                    for (i, ch) in chunks.iter().enumerate() {
                                        null_mask |=
                                            <$vec>::from_array(*ch).simd_eq(vnull).to_bitmask()
                                                << (i * $lanes);
                                    }
                                }
                                return (0, null_mask);
                            }
                            min + 1
                        } else {
                            min
                        };
                        if lo > max {
                            if pass_null {
                                if let Some(s) = null_sentinel {
                                    let vnull = <$vec>::splat(s as $unsigned);
                                    for (i, ch) in chunks.iter().enumerate() {
                                        null_mask |=
                                            <$vec>::from_array(*ch).simd_eq(vnull).to_bitmask()
                                                << (i * $lanes);
                                    }
                                }
                            }
                            return (0, null_mask);
                        }
                        let u_min = lo as $unsigned;
                        let u_span = (max as $unsigned).wrapping_sub(u_min);
                        let vmin = <$vec>::splat(u_min);
                        let vspan = <$vec>::splat(u_span);
                        let interior_null = match null_sentinel {
                            Some(s) if s >= lo && s <= max => Some(s as $unsigned),
                            _ => None,
                        };
                        if let Some(su) = interior_null {
                            let vnull = <$vec>::splat(su);
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let is_null = vu.simd_eq(vnull);
                                let ok = (vu - vmin).simd_le(vspan) & !is_null;
                                in_range |= ok.to_bitmask() << (i * $lanes);
                                if pass_null {
                                    null_mask |= is_null.to_bitmask() << (i * $lanes);
                                }
                            }
                        } else if pass_null {
                            if let Some(s) = null_sentinel {
                                let vnull = <$vec>::splat(s as $unsigned);
                                for (i, ch) in chunks.iter().enumerate() {
                                    let vu = <$vec>::from_array(*ch);
                                    in_range |=
                                        (vu - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                                    null_mask |= vu.simd_eq(vnull).to_bitmask() << (i * $lanes);
                                }
                            } else {
                                for (i, ch) in chunks.iter().enumerate() {
                                    let vu = <$vec>::from_array(*ch);
                                    in_range |=
                                        (vu - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                                }
                            }
                        } else {
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                in_range |= (vu - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                            }
                        }
                    }
                    None => match null_sentinel {
                        Some(s) => {
                            let vnull = <$vec>::splat(s as $unsigned);
                            for (i, ch) in chunks.iter().enumerate() {
                                let vu = <$vec>::from_array(*ch);
                                let is_null = vu.simd_eq(vnull);
                                in_range |= (!is_null).to_bitmask() << (i * $lanes);
                                if pass_null {
                                    null_mask |= is_null.to_bitmask() << (i * $lanes);
                                }
                            }
                        }
                        None => {
                            in_range = u64::MAX;
                        }
                    },
                }
                return (in_range, null_mask);
            }

            for (i, &v) in slice.iter().enumerate() {
                if null_sentinel == Some(v) {
                    if pass_null {
                        null_mask |= 1u64 << i;
                    }
                } else if range.is_none_or(|(min, max)| v >= min && v <= max) {
                    in_range |= 1u64 << i;
                }
            }
            (in_range, null_mask)
        }
    };
}

macro_rules! impl_unsigned_range_masks {
    ($fn_name:ident, $unsigned:ty, $vec:ty, $lanes:literal) => {
        #[inline(always)]
        fn $fn_name(
            slice: &[$unsigned],
            range: Option<($unsigned, $unsigned)>,
            pass_null: bool,
        ) -> (u64, u64) {
            let len = slice.len();
            let (mut in_range, mut null_mask) = (0u64, 0u64);
            if len == WORD {
                let (chunks, _) = slice.as_chunks::<$lanes>();
                let vzero = <$vec>::splat(0);
                match range {
                    Some((min, max)) => {
                        let lo = min.max(1);
                        if lo > max {
                            if pass_null {
                                for (i, ch) in chunks.iter().enumerate() {
                                    null_mask |=
                                        <$vec>::from_array(*ch).simd_eq(vzero).to_bitmask()
                                            << (i * $lanes);
                                }
                            }
                            return (0, null_mask);
                        }
                        let vmin = <$vec>::splat(lo);
                        let vspan = <$vec>::splat(max - lo);
                        if pass_null {
                            for (i, ch) in chunks.iter().enumerate() {
                                let v = <$vec>::from_array(*ch);
                                in_range |= (v - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                                null_mask |= v.simd_eq(vzero).to_bitmask() << (i * $lanes);
                            }
                        } else {
                            for (i, ch) in chunks.iter().enumerate() {
                                let v = <$vec>::from_array(*ch);
                                in_range |= (v - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                            }
                        }
                    }
                    None => {
                        for (i, ch) in chunks.iter().enumerate() {
                            let v = <$vec>::from_array(*ch);
                            let is_null = v.simd_eq(vzero);
                            in_range |= (!is_null).to_bitmask() << (i * $lanes);
                            if pass_null {
                                null_mask |= is_null.to_bitmask() << (i * $lanes);
                            }
                        }
                    }
                }
                return (in_range, null_mask);
            }
            for (i, &v) in slice.iter().enumerate() {
                if v == 0 {
                    if pass_null {
                        null_mask |= 1u64 << i;
                    }
                } else if range.is_none_or(|(min, max)| v >= min && v <= max) {
                    in_range |= 1u64 << i;
                }
            }
            (in_range, null_mask)
        }
    };
}

impl_signed_range_masks!(i64_range_and_null_masks, i64, u64, u64x8, 8);
impl_signed_range_masks!(i32_range_and_null_masks, i32, u32, u32x16, 16);
impl_signed_range_masks!(i16_range_and_null_masks, i16, u16, u16x32, 32);
impl_signed_range_masks!(i8_range_and_null_masks, i8, u8, u8x64, 64);
impl_unsigned_range_masks!(u32_range_and_null_masks, u32, u32x16, 16);
impl_unsigned_range_masks!(u16_range_and_null_masks, u16, u16x32, 32);

/// Vectorized `f32x16` Min/Max + infinity + NaN mask computation (zero branches per row!).
#[inline(always)]
fn f32_range_and_null_masks(
    slice: &[f32],
    minmax: &MinMax,
    has_non_null: bool,
    pass_null: bool,
) -> (u64, u64) {
    let len = slice.len();
    let (mut in_range, mut null_mask) = (0u64, 0u64);

    if len == WORD {
        let (chunks, _) = slice.as_chunks::<16>();
        if !has_non_null {
            if pass_null {
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f32x16::from_array(*ch);
                    null_mask |= v.simd_ne(v).to_bitmask() << (i * 16);
                }
            }
            return (0, null_mask);
        }
        match *minmax {
            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                // Outward-rounded f32 bounds preserve 0 false negatives even for arbitrary f64.
                let mut min_f = min as f32;
                if (min_f as f64) > min {
                    min_f = min_f.next_down();
                }
                let mut max_f = max as f32;
                if (max_f as f64) < max {
                    max_f = max_f.next_up();
                }
                let vmin = f32x16::splat(min_f);
                let vmax = f32x16::splat(max_f);
                let vneg_inf = f32x16::splat(f32::NEG_INFINITY);
                let vpos_inf = f32x16::splat(f32::INFINITY);
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f32x16::from_array(*ch);
                    let mut ok: mask32x16 = if has_finite {
                        v.simd_ge(vmin) & v.simd_le(vmax)
                    } else {
                        mask32x16::splat(false)
                    };
                    if has_neg_inf {
                        ok |= v.simd_eq(vneg_inf);
                    }
                    if has_pos_inf {
                        ok |= v.simd_eq(vpos_inf);
                    }
                    in_range |= ok.to_bitmask() << (i * 16);
                    if pass_null {
                        null_mask |= v.simd_ne(v).to_bitmask() << (i * 16);
                    }
                }
            }
            _ => {
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f32x16::from_array(*ch);
                    let is_nan = v.simd_ne(v);
                    in_range |= (!is_nan).to_bitmask() << (i * 16);
                    if pass_null {
                        null_mask |= is_nan.to_bitmask() << (i * 16);
                    }
                }
            }
        }
        return (in_range, null_mask);
    }

    for (i, &f) in slice.iter().enumerate() {
        if f.is_nan() {
            if pass_null {
                null_mask |= 1u64 << i;
            }
        } else if has_non_null && minmax.contains_float64(f as f64) {
            in_range |= 1u64 << i;
        }
    }
    (in_range, null_mask)
}

/// Vectorized `f64x8` Min/Max + infinity + NaN mask computation (zero branches per row!).
#[inline(always)]
fn f64_range_and_null_masks(
    slice: &[f64],
    minmax: &MinMax,
    has_non_null: bool,
    pass_null: bool,
) -> (u64, u64) {
    let len = slice.len();
    let (mut in_range, mut null_mask) = (0u64, 0u64);

    if len == WORD {
        let (chunks, _) = slice.as_chunks::<8>();
        if !has_non_null {
            if pass_null {
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f64x8::from_array(*ch);
                    null_mask |= v.simd_ne(v).to_bitmask() << (i * 8);
                }
            }
            return (0, null_mask);
        }
        match *minmax {
            MinMax::Float64 { min, max, has_finite, has_neg_inf, has_pos_inf } => {
                let vmin = f64x8::splat(min);
                let vmax = f64x8::splat(max);
                let vneg_inf = f64x8::splat(f64::NEG_INFINITY);
                let vpos_inf = f64x8::splat(f64::INFINITY);
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f64x8::from_array(*ch);
                    let mut ok: mask64x8 = if has_finite {
                        v.simd_ge(vmin) & v.simd_le(vmax)
                    } else {
                        mask64x8::splat(false)
                    };
                    if has_neg_inf {
                        ok |= v.simd_eq(vneg_inf);
                    }
                    if has_pos_inf {
                        ok |= v.simd_eq(vpos_inf);
                    }
                    in_range |= ok.to_bitmask() << (i * 8);
                    if pass_null {
                        null_mask |= v.simd_ne(v).to_bitmask() << (i * 8);
                    }
                }
            }
            _ => {
                for (i, ch) in chunks.iter().enumerate() {
                    let v = f64x8::from_array(*ch);
                    let is_nan = v.simd_ne(v);
                    in_range |= (!is_nan).to_bitmask() << (i * 8);
                    if pass_null {
                        null_mask |= is_nan.to_bitmask() << (i * 8);
                    }
                }
            }
        }
        return (in_range, null_mask);
    }

    for (i, &f) in slice.iter().enumerate() {
        if f.is_nan() {
            if pass_null {
                null_mask |= 1u64 << i;
            }
        } else if has_non_null && minmax.contains_float64(f) {
            in_range |= 1u64 << i;
        }
    }
    (in_range, null_mask)
}

// =============================================================================
// SIMD 256-row-chunked slice kernels (2-op range + ExactBitset / WordBloom)
// =============================================================================

macro_rules! impl_signed_slice_probe {
    ($fn_name:ident, $ty:ty, $bitset_fn:ident, $range_fn:ident) => {
        #[allow(clippy::too_many_arguments)]
        #[inline(always)]
        fn $fn_name<S: Simd>(
            simd: S,
            data: &FilterData,
            vals: &[$ty],
            null_sentinel: Option<$ty>,
            pass_null: bool,
            errors: &[CellError],
            input_selection: Option<&[u32]>,
            out: &mut RowList,
            words: &mut Words,
            hashes: &mut [u64; CHUNK],
        ) {
            let mut err_cur = 0usize;
            let total = vals.len();

            if !data.has_non_null {
                if !pass_null && errors.is_empty() {
                    return;
                }
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let (_, null_mask) =
                        $range_fn(&vals[base..base + len], None, null_sentinel, pass_null);
                    emit_word(simd, out, null_mask | err_mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            let narrowed: Option<Option<($ty, $ty)>> = match data.minmax {
                MinMax::Signed64 { min, max } => {
                    let type_lo = if null_sentinel == Some(<$ty>::MIN) {
                        <$ty>::MIN as i64 + 1
                    } else {
                        <$ty>::MIN as i64
                    };
                    let lo = min.max(type_lo);
                    let hi = max.min(<$ty>::MAX as i64);
                    if lo > hi {
                        Some(None)
                    } else {
                        Some(Some((lo as $ty, hi as $ty)))
                    }
                }
                _ => None,
            };

            if matches!(narrowed, Some(None)) {
                if !pass_null && errors.is_empty() {
                    return;
                }
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let (_, null_mask) =
                        $range_fn(&vals[base..base + len], None, null_sentinel, pass_null);
                    emit_word(simd, out, null_mask | err_mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            if data.exact_bitset.is_active() {
                let reg = data.exact_bitset.reg_bitset::<S>();
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let mask = data.exact_bitset.$bitset_fn(
                        simd,
                        reg.as_ref(),
                        &vals[base..base + len],
                        null_sentinel,
                        pass_null,
                    ) | err_mask;
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            let range = narrowed.flatten();
            let use_bloom = data.bloom.is_active();
            let mut base = 0;
            while base < total {
                let chunk_len = if use_bloom {
                    CHUNK.min(total - base)
                } else {
                    WORD.min(total - base)
                };
                let chunk = &vals[base..base + chunk_len];
                let n_words = chunk_len.div_ceil(WORD);
                let mut in_range = [0u64; 4];
                let mut null_mask = [0u64; 4];
                for w in 0..n_words {
                    let off = w * WORD;
                    let w_len = WORD.min(chunk_len - off);
                    let (ir, nm) =
                        $range_fn(&chunk[off..off + w_len], range, null_sentinel, pass_null);
                    in_range[w] = ir;
                    null_mask[w] = nm;
                }
                if !use_bloom {
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
                    emit_word(
                        simd,
                        out,
                        in_range[0] | null_mask[0] | err_mask,
                        base,
                        chunk_len,
                        input_selection,
                    );
                } else {
                    eval_bloom_chunk_256(
                        simd,
                        &data.bloom,
                        chunk,
                        &in_range,
                        &null_mask,
                        n_words,
                        base,
                        errors,
                        &mut err_cur,
                        input_selection,
                        out,
                        words,
                        hashes,
                    );
                }
                base += chunk_len;
            }
        }
    };
}

impl_signed_slice_probe!(
    probe_i64_slice_simd,
    i64,
    probe_i64_word_simd,
    i64_range_and_null_masks
);
impl_signed_slice_probe!(
    probe_i32_slice_simd,
    i32,
    probe_i32_word_simd,
    i32_range_and_null_masks
);
impl_signed_slice_probe!(
    probe_i16_slice_simd,
    i16,
    probe_i16_word_simd,
    i16_range_and_null_masks
);
impl_signed_slice_probe!(
    probe_i8_slice_simd,
    i8,
    probe_i8_word_simd,
    i8_range_and_null_masks
);

/// Vectorized `u8x64` `BOOLEAN` probe (`2` SIMD ops per 64 rows!).
#[inline(always)]
fn probe_bool_slice_simd<S: Simd>(
    simd: S,
    data: &FilterData,
    vals: &[u8],
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
) {
    let pass_false = probe_single_i64_scalar(data, 0, None, false);
    let pass_true = probe_single_i64_scalar(data, 1, None, false);
    let mut err_cur = 0usize;
    let total = vals.len();
    let vzero = u8x64::splat(0);
    let mut base = 0;
    while base < total {
        let len = WORD.min(total - base);
        let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
        let mask = match (pass_false, pass_true) {
            (true, true) => first_rows(len),
            (false, false) => err_mask,
            (false, true) => {
                let m = if len == WORD {
                    u8x64::from_slice(&vals[base..base + WORD])
                        .simd_ne(vzero)
                        .to_bitmask()
                } else {
                    let mut m = 0u64;
                    for (i, &b) in vals[base..base + len].iter().enumerate() {
                        m |= ((b != 0) as u64) << i;
                    }
                    m
                };
                m | err_mask
            }
            (true, false) => {
                let m = if len == WORD {
                    u8x64::from_slice(&vals[base..base + WORD])
                        .simd_eq(vzero)
                        .to_bitmask()
                } else {
                    let mut m = 0u64;
                    for (i, &b) in vals[base..base + len].iter().enumerate() {
                        m |= ((b == 0) as u64) << i;
                    }
                    m
                };
                m | err_mask
            }
        };
        emit_word(simd, out, mask, base, len, input_selection);
        base += len;
    }
}

macro_rules! impl_unsigned_slice_probe {
    ($fn_name:ident, $ty:ty, $bitset_fn:ident, $range_fn:ident) => {
        #[allow(clippy::too_many_arguments)]
        #[inline(always)]
        fn $fn_name<S: Simd>(
            simd: S,
            data: &FilterData,
            vals: &[$ty],
            pass_null: bool,
            errors: &[CellError],
            input_selection: Option<&[u32]>,
            out: &mut RowList,
            words: &mut Words,
            hashes: &mut [u64; CHUNK],
        ) {
            let mut err_cur = 0usize;
            let total = vals.len();

            if !data.has_non_null {
                if !pass_null && errors.is_empty() {
                    return;
                }
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let (_, null_mask) = $range_fn(&vals[base..base + len], None, pass_null);
                    emit_word(simd, out, null_mask | err_mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            if data.exact_bitset.is_active() {
                let reg = data.exact_bitset.reg_bitset::<S>();
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let mask = data.exact_bitset.$bitset_fn(
                        simd,
                        reg.as_ref(),
                        &vals[base..base + len],
                        pass_null,
                    ) | err_mask;
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            let narrowed: Option<Option<($ty, $ty)>> = match data.minmax {
                MinMax::Unsigned32 { min, max } => {
                    let lo = min.max(1);
                    let hi = max.min(<$ty>::MAX as u32);
                    if lo > hi {
                        Some(None)
                    } else {
                        Some(Some((lo as $ty, hi as $ty)))
                    }
                }
                _ => None,
            };

            if matches!(narrowed, Some(None)) {
                if !pass_null && errors.is_empty() {
                    return;
                }
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let (_, null_mask) = $range_fn(&vals[base..base + len], None, pass_null);
                    emit_word(simd, out, null_mask | err_mask, base, len, input_selection);
                    base += len;
                }
                return;
            }

            let range = narrowed.flatten();
            let use_bloom = data.bloom.is_active();
            let mut base = 0;
            while base < total {
                let chunk_len = if use_bloom {
                    CHUNK.min(total - base)
                } else {
                    WORD.min(total - base)
                };
                let chunk = &vals[base..base + chunk_len];
                let n_words = chunk_len.div_ceil(WORD);
                let mut in_range = [0u64; 4];
                let mut null_mask = [0u64; 4];
                for w in 0..n_words {
                    let off = w * WORD;
                    let w_len = WORD.min(chunk_len - off);
                    let (ir, nm) = $range_fn(&chunk[off..off + w_len], range, pass_null);
                    in_range[w] = ir;
                    null_mask[w] = nm;
                }
                if !use_bloom {
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
                    emit_word(
                        simd,
                        out,
                        in_range[0] | null_mask[0] | err_mask,
                        base,
                        chunk_len,
                        input_selection,
                    );
                } else {
                    eval_bloom_chunk_256(
                        simd,
                        &data.bloom,
                        chunk,
                        &in_range,
                        &null_mask,
                        n_words,
                        base,
                        errors,
                        &mut err_cur,
                        input_selection,
                        out,
                        words,
                        hashes,
                    );
                }
                base += chunk_len;
            }
        }
    };
}

impl_unsigned_slice_probe!(
    probe_u32_slice_simd,
    u32,
    probe_u32_word_simd,
    u32_range_and_null_masks
);
impl_unsigned_slice_probe!(
    probe_u16_slice_simd,
    u16,
    probe_u16_word_simd,
    u16_range_and_null_masks
);

/// Vectorized `i64x8` cross-precision timestamp conversion (`TIMESTAMP_MICRO <-> TIMESTAMP_NANO`)
/// writing converted values into `out_conv[..len]` and returning `(valid_in_range_mask,
/// null_mask)`.
#[inline(always)]
fn cross_timestamp_convert_word(
    slice: &[i64],
    filter_is_micro: bool,
    range: Option<(i64, i64)>,
    has_non_null: bool,
    pass_null: bool,
    out_conv: &mut [i64; WORD],
) -> (u64, u64) {
    let len = slice.len();
    let (mut valid_mask, mut null_mask) = (0u64, 0u64);

    if len == WORD {
        let vnull = i64x8::splat(nulls::LONG);
        let (chunks, _) = slice.as_chunks::<8>();
        if !has_non_null {
            if pass_null {
                for (i, ch) in chunks.iter().enumerate() {
                    null_mask |= i64x8::from_array(*ch).simd_eq(vnull).to_bitmask() << (i * 8);
                }
            }
            return (0, null_mask);
        }
        let vmin = range.map(|(min, _)| i64x8::splat(min));
        let vmax = range.map(|(_, max)| i64x8::splat(max));
        if filter_is_micro {
            // Probe is NANO -> convert to exact MICRO via `i64x8` SIMD!
            let v7 = i64x8::splat(7);
            let vzero = i64x8::splat(0);
            let vinv = i64x8::splat(INV_125);
            let vneg_max = i64x8::splat(-MAX_MICRO_FOR_NANO);
            let vmax_m = i64x8::splat(MAX_MICRO_FOR_NANO);
            for (i, ch) in chunks.iter().enumerate() {
                let v = i64x8::from_array(*ch);
                let is_null = v.simd_eq(vnull);
                let micros = (v >> i64x8::splat(3)) * vinv;
                let mut ok = !is_null
                    & (v & v7).simd_eq(vzero)
                    & micros.simd_ge(vneg_max)
                    & micros.simd_le(vmax_m);
                if let (Some(lo), Some(hi)) = (vmin, vmax) {
                    ok &= micros.simd_ge(lo) & micros.simd_le(hi);
                }
                out_conv[i * 8..i * 8 + 8].copy_from_slice(&micros.to_array());
                valid_mask |= ok.to_bitmask() << (i * 8);
                if pass_null {
                    null_mask |= is_null.to_bitmask() << (i * 8);
                }
            }
        } else {
            // Probe is MICRO -> convert to NANO via `i64x8` SIMD!
            let vmin_m = i64x8::splat(MIN_MICRO_FOR_NANO);
            let vmax_m = i64x8::splat(MAX_MICRO_FOR_NANO);
            let v1000 = i64x8::splat(1_000);
            for (i, ch) in chunks.iter().enumerate() {
                let v = i64x8::from_array(*ch);
                let is_null = v.simd_eq(vnull);
                let nanos = v * v1000;
                let mut ok = !is_null & v.simd_ge(vmin_m) & v.simd_le(vmax_m);
                if let (Some(lo), Some(hi)) = (vmin, vmax) {
                    ok &= nanos.simd_ge(lo) & nanos.simd_le(hi);
                }
                out_conv[i * 8..i * 8 + 8].copy_from_slice(&nanos.to_array());
                valid_mask |= ok.to_bitmask() << (i * 8);
                if pass_null {
                    null_mask |= is_null.to_bitmask() << (i * 8);
                }
            }
        }
        return (valid_mask, null_mask);
    }

    for (i, &raw) in slice.iter().enumerate() {
        if raw == nulls::LONG {
            if pass_null {
                null_mask |= 1u64 << i;
            }
            out_conv[i] = 0;
            continue;
        }
        if !has_non_null {
            out_conv[i] = 0;
            continue;
        }
        let converted = if filter_is_micro {
            nano_to_exact_micro(raw)
        } else {
            micro_to_exact_nano(raw)
        };
        if let Some(v) = converted {
            out_conv[i] = v;
            if range.is_none_or(|(min, max)| v >= min && v <= max) {
                valid_mask |= 1u64 << i;
            }
        } else {
            out_conv[i] = 0;
        }
    }
    (valid_mask, null_mask)
}

/// Vectorized cross-precision `TIMESTAMP_MICRO <-> TIMESTAMP_NANO` probe with 256-row cross-word
/// Bloom prefetching and zero-copy 64-bit hashing.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn probe_cross_timestamp_slice<S: Simd>(
    simd: S,
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    vals: &[i64],
    pass_null: bool,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
) {
    let filter_is_micro = filter_ty == SqlType::TIMESTAMP_MICRO;
    debug_assert_ne!(filter_ty, probe_ty);
    let mut err_cur = 0usize;
    let total = vals.len();
    let range = match data.minmax {
        MinMax::Signed64 { min, max } => Some((min, max)),
        _ => None,
    };
    let use_bitset = data.exact_bitset.is_active();
    let reg_bitset = if use_bitset {
        data.exact_bitset.reg_bitset::<S>()
    } else {
        None
    };
    let use_bloom = !use_bitset && data.bloom.is_active();
    let mut conv_buf = [0i64; CHUNK];

    let mut base = 0;
    while base < total {
        let chunk_len = if use_bloom {
            CHUNK.min(total - base)
        } else {
            WORD.min(total - base)
        };
        let chunk = &vals[base..base + chunk_len];
        let n_words = chunk_len.div_ceil(WORD);
        let mut in_range = [0u64; 4];
        let mut null_mask = [0u64; 4];
        {
            let (conv_words, _) = conv_buf.as_chunks_mut::<WORD>();
            for w in 0..n_words {
                let off = w * WORD;
                let w_len = WORD.min(chunk_len - off);
                let (cm, nm) = cross_timestamp_convert_word(
                    &chunk[off..off + w_len],
                    filter_is_micro,
                    range,
                    data.has_non_null,
                    pass_null,
                    &mut conv_words[w],
                );
                in_range[w] = cm;
                null_mask[w] = nm;
            }
        }
        if use_bloom {
            eval_bloom_chunk_256(
                simd,
                &data.bloom,
                &conv_buf[..chunk_len],
                &in_range,
                &null_mask,
                n_words,
                base,
                errors,
                &mut err_cur,
                input_selection,
                out,
                words,
                hashes,
            );
        } else {
            let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
            let mask = if in_range[0] == 0 {
                null_mask[0] | err_mask
            } else if use_bitset {
                let bs_mask = data.exact_bitset.probe_i64_word_simd(
                    simd,
                    reg_bitset.as_ref(),
                    &conv_buf[..chunk_len],
                    Some(nulls::LONG),
                    false,
                );
                (bs_mask & in_range[0]) | null_mask[0] | err_mask
            } else {
                in_range[0] | null_mask[0] | err_mask
            };
            emit_word(simd, out, mask, base, chunk_len, input_selection);
        }
        base += chunk_len;
    }
}

/// Vectorized `FLOAT` probe (`f32x16` Min/Max + infinity + NaN + 256-row cross-word Bloom).
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn probe_f32_slice_simd<S: Simd>(
    simd: S,
    data: &FilterData,
    vals: &[f32],
    pass_null: bool,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
) {
    let mut err_cur = 0usize;
    let total = vals.len();
    let use_bloom = data.bloom.is_active();
    let mut base = 0;
    while base < total {
        let chunk_len = if use_bloom {
            CHUNK.min(total - base)
        } else {
            WORD.min(total - base)
        };
        let chunk = &vals[base..base + chunk_len];
        let n_words = chunk_len.div_ceil(WORD);
        let mut in_range = [0u64; 4];
        let mut null_mask = [0u64; 4];
        for w in 0..n_words {
            let off = w * WORD;
            let w_len = WORD.min(chunk_len - off);
            let (ir, nm) = f32_range_and_null_masks(
                &chunk[off..off + w_len],
                &data.minmax,
                data.has_non_null,
                pass_null,
            );
            in_range[w] = ir;
            null_mask[w] = nm;
        }
        if !use_bloom {
            let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
            emit_word(
                simd,
                out,
                in_range[0] | null_mask[0] | err_mask,
                base,
                chunk_len,
                input_selection,
            );
        } else {
            eval_bloom_chunk_256(
                simd,
                &data.bloom,
                chunk,
                &in_range,
                &null_mask,
                n_words,
                base,
                errors,
                &mut err_cur,
                input_selection,
                out,
                words,
                hashes,
            );
        }
        base += chunk_len;
    }
}

/// Vectorized `DOUBLE` probe (`f64x8` Min/Max + infinity + NaN + 256-row cross-word Bloom).
#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn probe_f64_slice_simd<S: Simd>(
    simd: S,
    data: &FilterData,
    vals: &[f64],
    pass_null: bool,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
) {
    let mut err_cur = 0usize;
    let total = vals.len();
    let use_bloom = data.bloom.is_active();
    let mut base = 0;
    while base < total {
        let chunk_len = if use_bloom {
            CHUNK.min(total - base)
        } else {
            WORD.min(total - base)
        };
        let chunk = &vals[base..base + chunk_len];
        let n_words = chunk_len.div_ceil(WORD);
        let mut in_range = [0u64; 4];
        let mut null_mask = [0u64; 4];
        for w in 0..n_words {
            let off = w * WORD;
            let w_len = WORD.min(chunk_len - off);
            let (ir, nm) = f64_range_and_null_masks(
                &chunk[off..off + w_len],
                &data.minmax,
                data.has_non_null,
                pass_null,
            );
            in_range[w] = ir;
            null_mask[w] = nm;
        }
        if !use_bloom {
            let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
            emit_word(
                simd,
                out,
                in_range[0] | null_mask[0] | err_mask,
                base,
                chunk_len,
                input_selection,
            );
        } else {
            eval_bloom_chunk_256(
                simd,
                &data.bloom,
                chunk,
                &in_range,
                &null_mask,
                n_words,
                base,
                errors,
                &mut err_cur,
                input_selection,
                out,
                words,
                hashes,
            );
        }
        base += chunk_len;
    }
}

macro_rules! impl_geohash_slice_probe {
    ($fn_name:ident, $ty:ty, $range_fn:ident) => {
        #[allow(clippy::too_many_arguments)]
        #[inline(always)]
        fn $fn_name<S: Simd>(
            simd: S,
            data: &FilterData,
            vals: &[$ty],
            pass_null: bool,
            errors: &[CellError],
            input_selection: Option<&[u32]>,
            out: &mut RowList,
            words: &mut Words,
            hashes: &mut [u64; CHUNK],
        ) {
            let mut err_cur = 0usize;
            let total = vals.len();
            let use_bloom = data.has_non_null && data.bloom.is_active();
            let mut base = 0;
            while base < total {
                let chunk_len = if use_bloom {
                    CHUNK.min(total - base)
                } else {
                    WORD.min(total - base)
                };
                let chunk = &vals[base..base + chunk_len];
                let n_words = chunk_len.div_ceil(WORD);
                let mut in_range = [0u64; 4];
                let mut null_mask = [0u64; 4];
                for w in 0..n_words {
                    let off = w * WORD;
                    let w_len = WORD.min(chunk_len - off);
                    let (ir, nm) = $range_fn(&chunk[off..off + w_len], None, Some(-1), pass_null);
                    in_range[w] = if data.has_non_null { ir } else { 0 };
                    null_mask[w] = nm;
                }
                if !use_bloom {
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
                    emit_word(
                        simd,
                        out,
                        in_range[0] | null_mask[0] | err_mask,
                        base,
                        chunk_len,
                        input_selection,
                    );
                } else {
                    eval_bloom_chunk_256(
                        simd,
                        &data.bloom,
                        chunk,
                        &in_range,
                        &null_mask,
                        n_words,
                        base,
                        errors,
                        &mut err_cur,
                        input_selection,
                        out,
                        words,
                        hashes,
                    );
                }
                base += chunk_len;
            }
        }
    };
}

impl_geohash_slice_probe!(probe_geobyte_slice_simd, i8, i8_range_and_null_masks);
impl_geohash_slice_probe!(probe_geoshort_slice_simd, i16, i16_range_and_null_masks);
impl_geohash_slice_probe!(probe_geoint_slice_simd, i32, i32_range_and_null_masks);
impl_geohash_slice_probe!(probe_geolong_slice_simd, i64, i64_range_and_null_masks);

/// Two-tier `SYMBOL` probe:
/// 1. Same unique dictionary owned `seen` bitset (0% FPP, 0 text lookups)
/// 2. Tier 1 eager dense probe-ID bitset (`<= 65_536` non-shared probe symbols, O(1) `all_miss`)
/// 3. Tier 2 lazy atomic byte cache (`> 65_536` or `FLAG_SHARED` probe symbols)
/// 4. Direct per-row UTF-8 fallback (OOM or unstable dictionary)
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn probe_symbol_slice<S: Simd>(
    simd: S,
    data: &FilterData,
    keys: &[i32],
    probe_symbols: Option<Symbols>,
    pass_null: bool,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    let mut err_cur = 0usize;
    let total = keys.len();

    // Null-only filter fast path (checks sentinel, OOB IDs, unassigned shared slots, and NULL
    // dictionary entries!).
    if !data.has_non_null {
        if !pass_null && errors.is_empty() {
            return Ok(());
        }
        let sym_count = probe_symbols.map_or(0, |s| s.count());
        let is_shared = probe_symbols.is_some_and(|s| s.is_shared());
        let mut base = 0;
        while base < total {
            let len = WORD.min(total - base);
            let mut mask = error_mask_for_word(errors, &mut err_cur, base, len);
            if pass_null {
                for (i, &k) in keys[base..base + len].iter().enumerate() {
                    let is_null = if k < 0 || (k as u32) >= sym_count {
                        true
                    } else if let Some(symbols) = probe_symbols {
                        if is_shared && !unsafe { symbols.has_text(k) } {
                            true
                        } else {
                            // SAFETY: `0 <= k < symbols.count()` and `symbols` is valid.
                            unsafe { symbols.text(k) }?.is_null()
                        }
                    } else {
                        true
                    };
                    if is_null {
                        mask |= 1u64 << i;
                    }
                }
            }
            emit_word(simd, out, mask, base, len, input_selection);
            base += len;
        }
        return Ok(());
    }

    let Some(symbols) = probe_symbols else {
        if pass_null || !errors.is_empty() {
            let mut base = 0;
            while base < total {
                let len = WORD.min(total - base);
                let mask = if pass_null {
                    first_rows(len)
                } else {
                    error_mask_for_word(errors, &mut err_cur, base, len)
                };
                emit_word(simd, out, mask, base, len, input_selection);
                base += len;
            }
        }
        return Ok(());
    };

    // Fast path 1: probe shares exact unique non-shared build dictionary identity (when !pass_null).
    if let Some((seen_words, build_count)) = data.symbol_cache.same_dict_bitset(&symbols, pass_null)
    {
        let probe_count = symbols.count();
        let mut base = 0;
        while base < total {
            let len = WORD.min(total - base);
            let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
            let mask = ProbeSymbolCache::probe_dense_word(
                seen_words,
                build_count,
                probe_count,
                &keys[base..base + len],
                pass_null,
            ) | err_mask;
            emit_word(simd, out, mask, base, len, input_selection);
            base += len;
        }
        return Ok(());
    }

    let bloom_opt = data.bloom.is_active().then_some(&data.bloom);

    // Fast path 2 & 3: Tier 1 dense bitset or Tier 2 lazy atomic cache.
    // SAFETY: `symbols` is live per caller.
    let cached = unsafe {
        data.symbol_cache.get_or_build(
            &symbols,
            pass_null,
            &data.minmax,
            &data.exact_values,
            bloom_opt,
            utf8_buf,
        )?
    };
    if let Some(cache) = cached {
        match &*cache {
            ProbeSymbolCache::Dense { symbol_count, all_miss, words, .. } => {
                if *all_miss && !pass_null && errors.is_empty() {
                    return Ok(());
                }
                let probe_count = symbols.count();
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    let mask = if *all_miss {
                        let mut m = err_mask;
                        if pass_null {
                            for (i, &k) in keys[base..base + len].iter().enumerate() {
                                if k < 0 || (k as u32) >= probe_count {
                                    m |= 1u64 << i;
                                }
                            }
                        }
                        m
                    } else {
                        ProbeSymbolCache::probe_dense_word(
                            words,
                            *symbol_count,
                            probe_count,
                            &keys[base..base + len],
                            pass_null,
                        ) | err_mask
                    };
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                return Ok(());
            }
            ProbeSymbolCache::Lazy { symbol_count, entries, .. } => {
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
                    // SAFETY: `symbols` valid per caller.
                    let mask = unsafe {
                        ProbeSymbolCache::probe_lazy_word(
                            entries,
                            *symbol_count,
                            &symbols,
                            &keys[base..base + len],
                            pass_null,
                            &data.minmax,
                            &data.exact_values,
                            bloom_opt,
                            utf8_buf,
                        )?
                    } | err_mask;
                    emit_word(simd, out, mask, base, len, input_selection);
                    base += len;
                }
                return Ok(());
            }
        }
    }

    // Fallback: unstable dictionary or OOM -> direct UTF-8 lookup per row.
    let sym_count = symbols.count();
    let is_shared = symbols.is_shared();
    let mut base = 0;
    while base < total {
        let len = WORD.min(total - base);
        let err_mask = error_mask_for_word(errors, &mut err_cur, base, len);
        let mut mask = err_mask;
        for (i, &k) in keys[base..base + len].iter().enumerate() {
            let hit = if k < 0
                || (k as u32) >= sym_count
                || (is_shared && !unsafe { symbols.has_text(k) })
            {
                pass_null
            } else {
                // SAFETY: `symbols` valid per caller.
                let view = unsafe { symbols.text(k) }?;
                if view.is_null() {
                    pass_null
                } else {
                    // SAFETY: `view` is a live UTF-16 slice into `symbols`.
                    let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                    utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                    match_utf8_bytes(utf8_buf, &data.minmax, &data.exact_values, bloom_opt)
                }
            };
            mask |= (hit as u64) << i;
        }
        emit_word(simd, out, mask, base, len, input_selection);
        base += len;
    }
    Ok(())
}

/// Evaluates a single scalar (constant) vector element against a single-key filter.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_scalar_vector_value(
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    vec: &crate::kernel::expr::vector::Vector,
    probe_symbols: Option<Symbols>,
    pass_null: bool,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<bool> {
    let bloom_opt = data.bloom.is_active().then_some(&data.bloom);
    match probe_ty.tag() {
        tag::BOOLEAN => {
            let v = (vec.first::<u8>()? != 0) as i64;
            Ok(probe_single_i64_scalar(data, v, None, false))
        }
        tag::BYTE => {
            let v = vec.first::<i8>()? as i64;
            Ok(probe_single_i64_scalar(data, v, None, false))
        }
        tag::SHORT => {
            let v = vec.first::<i16>()? as i64;
            Ok(probe_single_i64_scalar(data, v, None, false))
        }
        tag::DECIMAL8 => {
            let v = vec.first::<i8>()? as i64;
            Ok(probe_single_i64_scalar(
                data,
                v,
                Some(i8::MIN as i64),
                pass_null,
            ))
        }
        tag::DECIMAL16 => {
            let v = vec.first::<i16>()? as i64;
            Ok(probe_single_i64_scalar(
                data,
                v,
                Some(i16::MIN as i64),
                pass_null,
            ))
        }
        tag::INT | tag::DECIMAL32 => {
            let v = vec.first::<i32>()? as i64;
            Ok(probe_single_i64_scalar(
                data,
                v,
                Some(i32::MIN as i64),
                pass_null,
            ))
        }
        tag::LONG | tag::DATE | tag::DECIMAL64 => {
            let v = vec.first::<i64>()?;
            Ok(probe_single_i64_scalar(
                data,
                v,
                Some(nulls::LONG),
                pass_null,
            ))
        }
        tag::TIMESTAMP => {
            let raw = vec.first::<i64>()?;
            if raw == nulls::LONG {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            let v = if filter_ty == probe_ty {
                raw
            } else if filter_ty == SqlType::TIMESTAMP_MICRO {
                let Some(us) = nano_to_exact_micro(raw) else {
                    return Ok(false);
                };
                us
            } else {
                let Some(ns) = micro_to_exact_nano(raw) else {
                    return Ok(false);
                };
                ns
            };
            Ok(probe_single_i64_scalar(
                data,
                v,
                Some(nulls::LONG),
                pass_null,
            ))
        }
        tag::IPV4 => {
            let v = vec.first::<u32>()?;
            Ok(probe_single_u32_scalar(data, v, pass_null))
        }
        tag::CHAR => {
            let v = vec.first::<u16>()? as u32;
            Ok(probe_single_u32_scalar(data, v, pass_null))
        }
        tag::FLOAT => {
            let f = vec.first::<f32>()?;
            if f.is_nan() {
                return Ok(pass_null);
            }
            if !data.has_non_null || !data.minmax.contains_float64(f as f64) {
                return Ok(false);
            }
            Ok(bloom_opt
                .is_none_or(|b| b.probe_hash(crate::kernel::hash::hash_word(f.to_bits() as u64))))
        }
        tag::DOUBLE => {
            let f = vec.first::<f64>()?;
            if f.is_nan() {
                return Ok(pass_null);
            }
            if !data.has_non_null || !data.minmax.contains_float64(f) {
                return Ok(false);
            }
            Ok(bloom_opt.is_none_or(|b| b.probe_hash(crate::kernel::hash::hash_word(f.to_bits()))))
        }
        tag::GEOBYTE => {
            let v = vec.first::<i8>()?;
            Ok(probe_geohash_scalar(data, v as i64, pass_null))
        }
        tag::GEOSHORT => {
            let v = vec.first::<i16>()?;
            Ok(probe_geohash_scalar(data, v as i64, pass_null))
        }
        tag::GEOINT => {
            let v = vec.first::<i32>()?;
            Ok(probe_geohash_scalar(data, v as i64, pass_null))
        }
        tag::GEOLONG => {
            let v = vec.first::<i64>()?;
            Ok(probe_geohash_scalar(data, v, pass_null))
        }
        tag::DECIMAL128 => {
            let w = vec.first::<[u64; 2]>()?;
            Ok(probe_decimal128_scalar(data, w, pass_null))
        }
        tag::UUID | tag::LONG128 => {
            let w = vec.first::<[u64; 2]>()?;
            Ok(probe_uuid_scalar(data, w, pass_null))
        }
        tag::INTERVAL => {
            let w = vec.first::<[u64; 2]>()?;
            if is_uuid_null(w) {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            Ok(bloom_opt.is_none_or(|b| b.probe_hash(hash_pair_words(w))))
        }
        tag::DECIMAL256 => {
            let w = vec.first::<[u64; 4]>()?;
            Ok(probe_decimal256_scalar(data, w, pass_null))
        }
        tag::LONG256 => {
            let w = vec.first::<[u64; 4]>()?;
            if is_long256_null(w) {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            Ok(bloom_opt.is_none_or(|b| b.probe_hash(hash_quad_words(w))))
        }
        tag::VARCHAR | tag::VARCHAR_SLICE => {
            let view = vec.first::<View>()?;
            if view.is_null() {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            // SAFETY: `view` is a valid non-NULL VARCHAR view from `ColumnReader`.
            let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
            Ok(match_utf8_bytes(
                bytes,
                &data.minmax,
                &data.exact_values,
                bloom_opt,
            ))
        }
        tag::STRING => {
            let view = vec.first::<View>()?;
            if view.is_null() {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            // SAFETY: `view` is a valid non-NULL STRING view from `ColumnReader`.
            let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
            utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
            Ok(match_utf8_bytes(
                utf8_buf,
                &data.minmax,
                &data.exact_values,
                bloom_opt,
            ))
        }
        tag::SYMBOL => {
            let k = vec.first::<i32>()?;
            let Some(symbols) = probe_symbols else {
                return Ok(pass_null);
            };
            if k < 0 || (k as u32) >= symbols.count() {
                return Ok(pass_null);
            }
            if symbols.is_shared() && !unsafe { symbols.has_text(k) } {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                // SAFETY: `0 <= k < symbols.count()`.
                let view = unsafe { symbols.text(k) }?;
                return Ok(view.is_null() && pass_null);
            }
            // SAFETY: `symbols` valid per caller.
            let view = unsafe { symbols.text(k) }?;
            if view.is_null() {
                return Ok(pass_null);
            }
            // SAFETY: `view` is live UTF-16 inside `symbols`.
            let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
            utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
            Ok(match_utf8_bytes(
                utf8_buf,
                &data.minmax,
                &data.exact_values,
                bloom_opt,
            ))
        }
        tag::BINARY => {
            let view = vec.first::<View>()?;
            if view.is_null() {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            // SAFETY: `view` is valid BINARY from `ColumnReader`.
            let bytes = unsafe { view.bytes(SqlType::BINARY) };
            Ok(bloom_opt.is_none_or(|b| b.probe_hash(hash_var(bytes))))
        }
        tag::ARRAY => {
            let view = vec.first::<View>()?;
            if view.is_null() {
                return Ok(pass_null);
            }
            if !data.has_non_null {
                return Ok(false);
            }
            // SAFETY: `view` is valid ARRAY from `ColumnReader`.
            let h = unsafe { hash_array(view, probe_ty) };
            Ok(bloom_opt.is_none_or(|b| b.probe_hash(h)))
        }
        tag::NULL => Ok(pass_null),
        _ => Ok(true),
    }
}

#[inline(always)]
fn probe_single_u32_scalar(data: &FilterData, v: u32, pass_null: bool) -> bool {
    if v == 0 {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if data.exact_bitset.is_active() {
        return data.exact_bitset.contains_raw(v as u64);
    }
    if let MinMax::Unsigned32 { min, max } = data.minmax {
        if v < min || v > max {
            return false;
        }
    }
    if data.bloom.is_active() {
        data.bloom
            .probe_hash(crate::kernel::hash::hash_word(v as u64))
    } else {
        true
    }
}

#[inline(always)]
fn probe_geohash_scalar(data: &FilterData, v: i64, pass_null: bool) -> bool {
    if v == -1 {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if data.bloom.is_active() {
        data.bloom
            .probe_hash(crate::kernel::hash::hash_word(v as u64))
    } else {
        true
    }
}

#[inline(always)]
fn probe_decimal128_scalar(data: &FilterData, w: [u64; 2], pass_null: bool) -> bool {
    let val = decimal128_to_i128(w);
    if val == i128::MIN {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if let MinMax::Signed128 { min, max } = data.minmax {
        if val < min || val > max {
            return false;
        }
    }
    if data.bloom.is_active() {
        data.bloom.probe_hash(hash_pair_words(w))
    } else {
        true
    }
}

#[inline(always)]
fn probe_uuid_scalar(data: &FilterData, w: [u64; 2], pass_null: bool) -> bool {
    if is_uuid_null(w) {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if let MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo } = data.minmax {
        let cur = (w[1], w[0]);
        if cur < (min_hi, min_lo) || cur > (max_hi, max_lo) {
            return false;
        }
    }
    if data.bloom.is_active() {
        data.bloom.probe_hash(hash_pair_words(w))
    } else {
        true
    }
}

#[inline(always)]
fn probe_decimal256_scalar(data: &FilterData, w: [u64; 4], pass_null: bool) -> bool {
    if is_decimal256_null(w) {
        return pass_null;
    }
    if !data.has_non_null {
        return false;
    }
    if let MinMax::Signed256 { min, max } = data.minmax {
        if cmp_decimal256(w, min) == Ordering::Less || cmp_decimal256(w, max) == Ordering::Greater {
            return false;
        }
    }
    if data.bloom.is_active() {
        data.bloom.probe_hash(hash_quad_words(w))
    } else {
        true
    }
}

/// Probes a dense vector loaded by `ColumnReader` across every QuestDB column type.
#[allow(clippy::too_many_arguments)]
unsafe fn probe_dense_vector(
    tier: Tier,
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    vec: &crate::kernel::expr::vector::Vector,
    probe_symbols: Option<Symbols>,
    pass_null: bool,
    rows: usize,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    match probe_ty.tag() {
        tag::BOOLEAN => {
            let vals = &vec.values::<u8>()?[..rows];
            dispatch(
                tier,
                ProbeBoolSliceTask { data, vals, errors, input_selection, out },
            );
        }
        tag::BYTE => {
            let vals = &vec.values::<i8>()?[..rows];
            dispatch(
                tier,
                ProbeI8SliceTask {
                    data,
                    vals,
                    null_sentinel: None,
                    pass_null: false,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::DECIMAL8 => {
            let vals = &vec.values::<i8>()?[..rows];
            dispatch(
                tier,
                ProbeI8SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(i8::MIN),
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::SHORT => {
            let vals = &vec.values::<i16>()?[..rows];
            dispatch(
                tier,
                ProbeI16SliceTask {
                    data,
                    vals,
                    null_sentinel: None,
                    pass_null: false,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::DECIMAL16 => {
            let vals = &vec.values::<i16>()?[..rows];
            dispatch(
                tier,
                ProbeI16SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(i16::MIN),
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::INT | tag::DECIMAL32 => {
            let vals = &vec.values::<i32>()?[..rows];
            dispatch(
                tier,
                ProbeI32SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(nulls::INT),
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::LONG | tag::DATE | tag::DECIMAL64 => {
            let vals = &vec.values::<i64>()?[..rows];
            dispatch(
                tier,
                ProbeI64SliceTask {
                    data,
                    vals,
                    null_sentinel: Some(nulls::LONG),
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::TIMESTAMP => {
            let vals = &vec.values::<i64>()?[..rows];
            if filter_ty == probe_ty {
                dispatch(
                    tier,
                    ProbeI64SliceTask {
                        data,
                        vals,
                        null_sentinel: Some(nulls::LONG),
                        pass_null,
                        errors,
                        input_selection,
                        out,
                        words,
                        hashes,
                    },
                );
            } else {
                dispatch(
                    tier,
                    ProbeCrossTsSliceTask {
                        data,
                        filter_ty,
                        probe_ty,
                        vals,
                        pass_null,
                        errors,
                        input_selection,
                        out,
                        words,
                        hashes,
                    },
                );
            }
        }
        tag::IPV4 => {
            let vals = &vec.values::<u32>()?[..rows];
            dispatch(
                tier,
                ProbeU32SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::CHAR => {
            let vals = &vec.values::<u16>()?[..rows];
            dispatch(
                tier,
                ProbeU16SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::FLOAT => {
            let vals = &vec.values::<f32>()?[..rows];
            dispatch(
                tier,
                ProbeF32SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::DOUBLE => {
            let vals = &vec.values::<f64>()?[..rows];
            dispatch(
                tier,
                ProbeF64SliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::SYMBOL => {
            let vals = &vec.values::<i32>()?[..rows];
            dispatch(
                tier,
                ProbeSymbolSliceTask {
                    data,
                    vals,
                    symbols: probe_symbols,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    utf8_buf,
                },
            )?;
        }
        tag::GEOBYTE => {
            let vals = &vec.values::<i8>()?[..rows];
            dispatch(
                tier,
                ProbeGeoByteSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::GEOSHORT => {
            let vals = &vec.values::<i16>()?[..rows];
            dispatch(
                tier,
                ProbeGeoShortSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::GEOINT => {
            let vals = &vec.values::<i32>()?[..rows];
            dispatch(
                tier,
                ProbeGeoIntSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        tag::GEOLONG => {
            let vals = &vec.values::<i64>()?[..rows];
            dispatch(
                tier,
                ProbeGeoLongSliceTask {
                    data,
                    vals,
                    pass_null,
                    errors,
                    input_selection,
                    out,
                    words,
                    hashes,
                },
            );
        }
        _ => {
            dispatch(
                tier,
                ProbeWideDenseTask {
                    data,
                    probe_ty,
                    vec,
                    pass_null,
                    rows,
                    errors,
                    input_selection,
                    out,
                    hashes,
                    utf8_buf,
                },
            )?;
        }
    }
    Ok(())
}

/// Probes wide fixed-width (`DECIMAL128`, `UUID`, `INTERVAL`, `DECIMAL256`, `LONG256`) and
/// variable-width (`VARCHAR`, `STRING`, `BINARY`, `ARRAY`, `NULL`) dense vectors in `CHUNK = 256`
/// batches with cross-word Bloom prefetching and sparse bypass.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn probe_wide_dense_vector<S: Simd>(
    simd: S,
    data: &FilterData,
    probe_ty: SqlType,
    vec: &crate::kernel::expr::vector::Vector,
    pass_null: bool,
    rows: usize,
    errors: &[CellError],
    input_selection: Option<&[u32]>,
    out: &mut RowList,
    hashes: &mut [u64; CHUNK],
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    macro_rules! run_wide_chunked {
        ($use_bloom:expr, $slice:expr, |$idx:ident, $item:ident, $in_range:ident, $null_mask:ident, $bit:ident, $h_slot:ident| $body:block) => {{
            let use_bloom = $use_bloom;
            let mut err_cur = 0usize;
            let mut base = 0usize;
            while base < rows {
                let chunk_len = if use_bloom {
                    CHUNK.min(rows - base)
                } else {
                    WORD.min(rows - base)
                };
                let n_words = chunk_len.div_ceil(WORD);
                let mut cand_arr = [0u64; 4];
                let mut null_arr = [0u64; 4];
                for w in 0..n_words {
                    let w_off = w * WORD;
                    let w_len = WORD.min(chunk_len - w_off);
                    let mut $in_range = 0u64;
                    let mut $null_mask = 0u64;
                    for ($idx, &$item) in $slice[base + w_off..base + w_off + w_len]
                        .iter()
                        .enumerate()
                    {
                        let $bit = 1u64 << $idx;
                        let $h_slot = &mut hashes[w_off + $idx];
                        $body
                    }
                    cand_arr[w] = $in_range;
                    null_arr[w] = $null_mask;
                }
                if !use_bloom {
                    let err_mask = error_mask_for_word(errors, &mut err_cur, base, chunk_len);
                    emit_word(
                        simd,
                        out,
                        cand_arr[0] | null_arr[0] | err_mask,
                        base,
                        chunk_len,
                        input_selection,
                    );
                } else {
                    eval_prehashed_bloom_chunk_256(
                        simd,
                        &data.bloom,
                        hashes,
                        &cand_arr,
                        &null_arr,
                        n_words,
                        chunk_len,
                        base,
                        errors,
                        &mut err_cur,
                        input_selection,
                        out,
                    );
                }
                base += chunk_len;
            }
        }};
    }

    match probe_ty.tag() {
        tag::DECIMAL128 => {
            let vals = &vec.values::<[u64; 2]>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(
                bloom_active,
                vals,
                |i, w, in_range, null_mask, bit, h_slot| {
                    let v = decimal128_to_i128(w);
                    if v == i128::MIN {
                        if pass_null {
                            null_mask |= bit;
                        }
                        *h_slot = 0;
                    } else if data.has_non_null
                        && !matches!(data.minmax, MinMax::Signed128 { min, max } if v < min || v > max)
                    {
                        in_range |= bit;
                        if bloom_active {
                            *h_slot = hash_pair_words(w);
                        }
                    } else {
                        *h_slot = 0;
                    }
                }
            );
        }
        tag::UUID | tag::LONG128 => {
            let vals = &vec.values::<[u64; 2]>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(
                bloom_active,
                vals,
                |i, w, in_range, null_mask, bit, h_slot| {
                    if is_uuid_null(w) {
                        if pass_null {
                            null_mask |= bit;
                        }
                        *h_slot = 0;
                    } else if data.has_non_null
                        && !matches!(
                            data.minmax,
                            MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo }
                                if (w[1], w[0]) < (min_hi, min_lo) || (w[1], w[0]) > (max_hi, max_lo)
                        )
                    {
                        in_range |= bit;
                        if bloom_active {
                            *h_slot = hash_pair_words(w);
                        }
                    } else {
                        *h_slot = 0;
                    }
                }
            );
        }
        tag::INTERVAL => {
            let vals = &vec.values::<[u64; 2]>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(bloom_active, vals, |i, w, cand, null_mask, bit, h_slot| {
                if is_uuid_null(w) {
                    if pass_null {
                        null_mask |= bit;
                    }
                    *h_slot = 0;
                } else if data.has_non_null {
                    cand |= bit;
                    if bloom_active {
                        *h_slot = hash_pair_words(w);
                    }
                } else {
                    *h_slot = 0;
                }
            });
        }
        tag::DECIMAL256 => {
            let vals = &vec.values::<[u64; 4]>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(
                bloom_active,
                vals,
                |i, w, in_range, null_mask, bit, h_slot| {
                    if is_decimal256_null(w) {
                        if pass_null {
                            null_mask |= bit;
                        }
                        *h_slot = 0;
                    } else if data.has_non_null
                        && !matches!(
                            data.minmax,
                            MinMax::Signed256 { min, max }
                                if cmp_decimal256(w, min) == Ordering::Less
                                    || cmp_decimal256(w, max) == Ordering::Greater
                        )
                    {
                        in_range |= bit;
                        if bloom_active {
                            *h_slot = hash_quad_words(w);
                        }
                    } else {
                        *h_slot = 0;
                    }
                }
            );
        }
        tag::LONG256 => {
            let vals = &vec.values::<[u64; 4]>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(bloom_active, vals, |i, w, cand, null_mask, bit, h_slot| {
                if is_long256_null(w) {
                    if pass_null {
                        null_mask |= bit;
                    }
                    *h_slot = 0;
                } else if data.has_non_null {
                    cand |= bit;
                    if bloom_active {
                        *h_slot = hash_quad_words(w);
                    }
                } else {
                    *h_slot = 0;
                }
            });
        }
        tag::VARCHAR | tag::VARCHAR_SLICE => {
            let views = &vec.values::<View>()?[..rows];
            let use_exact = data.exact_values.is_valid() && data.exact_values.count() > 0;
            let use_bloom = !use_exact && data.bloom.is_active();
            run_wide_chunked!(use_bloom, views, |i, view, cand, null_mask, bit, h_slot| {
                if view.is_null() {
                    if pass_null {
                        null_mask |= bit;
                    }
                    *h_slot = 0;
                } else if data.has_non_null {
                    // SAFETY: `view` is live VARCHAR from `ColumnReader`.
                    let bytes = unsafe { view.bytes(SqlType::VARCHAR) };
                    if use_exact {
                        if data.exact_values.contains_utf8(bytes) {
                            cand |= bit;
                        }
                    } else if data.minmax.contains_utf8(bytes) {
                        cand |= bit;
                        if use_bloom {
                            *h_slot = hash_var(bytes);
                        }
                    } else {
                        *h_slot = 0;
                    }
                } else {
                    *h_slot = 0;
                }
            });
        }
        tag::STRING => {
            let views = &vec.values::<View>()?[..rows];
            let use_exact = data.exact_values.is_valid() && data.exact_values.count() > 0;
            let use_bloom = !use_exact && data.bloom.is_active();
            run_wide_chunked!(use_bloom, views, |i, view, cand, null_mask, bit, h_slot| {
                if view.is_null() {
                    if pass_null {
                        null_mask |= bit;
                    }
                    *h_slot = 0;
                } else if data.has_non_null {
                    // SAFETY: `view` is live STRING from `ColumnReader`.
                    let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                    utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                    if use_exact {
                        if data.exact_values.contains_utf8(utf8_buf) {
                            cand |= bit;
                        }
                    } else if data.minmax.contains_utf8(utf8_buf) {
                        cand |= bit;
                        if use_bloom {
                            *h_slot = hash_var(utf8_buf);
                        }
                    } else {
                        *h_slot = 0;
                    }
                } else {
                    *h_slot = 0;
                }
            });
        }
        tag::BINARY => {
            let views = &vec.values::<View>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(
                bloom_active,
                views,
                |i, view, cand, null_mask, bit, h_slot| {
                    if view.is_null() {
                        if pass_null {
                            null_mask |= bit;
                        }
                        *h_slot = 0;
                    } else if data.has_non_null {
                        cand |= bit;
                        if bloom_active {
                            // SAFETY: `view` is live BINARY from `ColumnReader`.
                            *h_slot = hash_var(unsafe { view.bytes(SqlType::BINARY) });
                        }
                    } else {
                        *h_slot = 0;
                    }
                }
            );
        }
        tag::ARRAY => {
            let views = &vec.values::<View>()?[..rows];
            let bloom_active = data.bloom.is_active();
            run_wide_chunked!(
                bloom_active,
                views,
                |i, view, cand, null_mask, bit, h_slot| {
                    if view.is_null() {
                        if pass_null {
                            null_mask |= bit;
                        }
                        *h_slot = 0;
                    } else if data.has_non_null {
                        cand |= bit;
                        if bloom_active {
                            // SAFETY: `view` is live ARRAY from `ColumnReader`.
                            *h_slot = unsafe { hash_array(view, probe_ty) };
                        }
                    } else {
                        *h_slot = 0;
                    }
                }
            );
        }
        tag::NULL => {
            let mut err_cur = 0;
            let mut base = 0;
            while base < rows {
                let len = WORD.min(rows - base);
                let mask = if pass_null {
                    first_rows(len)
                } else {
                    error_mask_for_word(errors, &mut err_cur, base, len)
                };
                emit_word(simd, out, mask, base, len, input_selection);
                base += len;
            }
        }
        _ => {
            let mut base = 0;
            while base < rows {
                let len = WORD.min(rows - base);
                emit_word(simd, out, first_rows(len), base, len, input_selection);
                base += len;
            }
        }
    }
    Ok(())
}

// =============================================================================
// Composite-key batch probe (`key_count >= 2`) with SIMD `fold_words` + `finish_hashes`
// =============================================================================

/// Applies `fold_words::<8>` in SIMD over 8-element blocks of `acc` and `src`.
#[inline(always)]
fn fold_acc_words_simd(acc: &mut [u64], src: &[u64]) {
    let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
    let (src_ch, src_tail) = src.as_chunks::<8>();
    for (a, s) in acc_ch.iter_mut().zip(src_ch) {
        let folded = fold_words::<8>(u64x8::from_array(*a), u64x8::from_array(*s));
        *a = folded.to_array();
    }
    for (a, &s) in acc_tail.iter_mut().zip(src_tail) {
        *a = fold_word(*a, s);
    }
}

/// Applies `finish_hashes::<8>` in SIMD over 8-element blocks of `acc`.
#[inline(always)]
fn finish_acc_simd(acc: &mut [u64]) {
    let (chunks, tail) = acc.as_chunks_mut::<8>();
    for ch in chunks {
        *ch = finish_hashes::<8>(u64x8::from_array(*ch)).to_array();
    }
    for h in tail {
        *h = finish_columns(*h);
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn probe_composite_key<S: Simd>(
    simd: S,
    filter: &RuntimeFilter,
    data: &FilterData,
    columns: &[ColumnDesc],
    key_columns: &[u32],
    active_count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<usize> {
    if !data.bloom.is_active() {
        return emit_all(active_count, input_selection, out_selection);
    }

    let keys = filter.spec.keys();

    // Upfront layout check before any column short-circuiting so hostile `(SYMBOL, layout::DICT)`
    // descriptors always fail without touching `desc.symbols`.
    for (&col_idx, key_spec) in key_columns.iter().zip(keys) {
        let desc = &columns[col_idx as usize];
        let probe_ty = if desc.layout == layout::ABSENT && desc.ty == 0 {
            key_spec.ty
        } else {
            SqlType::of(desc.ty)
        };
        if probe_ty == SqlType::SYMBOL && desc.layout == layout::DICT {
            return Err(KernelError::invalid(format!(
                "column {col_idx} has unsupported layout DICT for SYMBOL"
            )));
        }
    }

    let total_words = active_count.div_ceil(WORD);
    scratch.comp_cand.clear();
    scratch.comp_cand.resize(total_words, u64::MAX)?;
    if total_words > 0 {
        let last_len = active_count - (total_words - 1) * WORD;
        scratch.comp_cand[total_words - 1] = first_rows(last_len);
    }
    scratch.comp_err.clear();
    scratch.comp_err.resize(total_words, 0)?;
    scratch.comp_acc.clear();
    scratch.comp_acc.resize(active_count, COLUMNS_SEED)?;

    let mut any_cand = active_count > 0;
    let mut last_composed: Option<(u64, i32, i32)> = None;

    // Column-at-a-time processing:
    // - Reuses a single `ColumnReader` and `ProbeScratch` buffers (zero per-batch heap allocs).
    // - Reuses composed selection indices when consecutive columns share mapping.
    // - Short-circuits error-free columns as soon as `comp_cand` is empty.
    for (&col_idx, key_spec) in key_columns.iter().zip(keys) {
        let desc = &columns[col_idx as usize];
        if !any_cand && desc.error_count == 0 {
            continue;
        }
        let effective = match input_selection {
            Some(sel) => {
                if desc.layout == layout::ABSENT || (desc.index == 0 && desc.identity_step == 0) {
                    *desc
                } else {
                    let mapping = (desc.index, desc.identity_start, desc.identity_step);
                    if last_composed != Some(mapping) {
                        scratch.composed.clear();
                        scratch.composed.resize(sel.len(), 0)?;
                        // SAFETY: forwarded to caller; every `sel[i] < rows`.
                        unsafe { compose(mapping, sel, &mut scratch.composed) };
                        last_composed = Some(mapping);
                    }
                    ColumnDesc {
                        index: scratch.composed.as_ptr() as u64,
                        identity_start: 0,
                        identity_step: 0,
                        ..*desc
                    }
                }
            }
            None => *desc,
        };
        // Preserve declared `desc.ty` on `layout::ABSENT` so non-nullable BYTE/SHORT/BOOLEAN
        // read as 0 instead of taking a wider nullable `key_spec.ty` NULL sentinel!
        let probe_ty = if effective.layout == layout::ABSENT && effective.ty == 0 {
            key_spec.ty
        } else {
            SqlType::of(effective.ty)
        };
        {
            let reader = scratch.reader_for(0, probe_ty)?;
            // SAFETY: forwarded to caller.
            unsafe { reader.read(&effective, col_idx, active_count, filter.tier) }?;
        }
        let sym = if any_cand
            && probe_ty == SqlType::SYMBOL
            && effective.layout != layout::ABSENT
            && effective.layout != layout::DICT
            && effective.symbols != 0
        {
            // SAFETY: forwarded to caller.
            unsafe { Symbols::at(effective.symbols) }?
        } else {
            None
        };

        let ProbeScratch {
            readers,
            comp_acc,
            comp_cand,
            comp_err,
            utf8_buf,
            words,
            ..
        } = scratch;
        let reader = &readers[0];
        for err in reader.errors() {
            let r = err.row as usize;
            if r < active_count {
                comp_err[r >> 6] |= 1u64 << (r & 63);
            }
        }
        if !any_cand {
            continue;
        }
        let vec = reader.vector();
        let mut live_any = false;
        for (w, cand) in comp_cand.iter_mut().enumerate().take(total_words) {
            if *cand == 0 {
                continue;
            }
            let w_off = w * WORD;
            let w_len = WORD.min(active_count - w_off);
            // SAFETY: `vec` holds `active_count` valid elements of `probe_ty`.
            let drop_mask = unsafe {
                fold_composite_vector_word(
                    &mut comp_acc[w_off..w_off + w_len],
                    &mut words.0[..w_len],
                    vec,
                    w_off,
                    w_len,
                    key_spec.ty,
                    probe_ty,
                    key_spec.is_null_equal,
                    sym,
                    utf8_buf,
                )?
            };
            *cand &= !drop_mask;
            if *cand != 0 {
                live_any = true;
            }
        }
        any_cand = live_any;
    }

    let mut out_list = RowList::new(out_selection);
    if !any_cand {
        for (w, &em) in scratch.comp_err.iter().enumerate().take(total_words) {
            let w_off = w * WORD;
            let w_len = WORD.min(active_count - w_off);
            emit_word(simd, &mut out_list, em, w_off, w_len, input_selection);
        }
        return Ok(out_list.count());
    }

    let mut err_cur = 0usize;
    let mut base = 0usize;
    while base < active_count {
        let chunk_len = CHUNK.min(active_count - base);
        let n_words = chunk_len.div_ceil(WORD);
        let w_base = base / WORD;
        let mut cand_arr = [0u64; 4];
        let mut err_arr = [0u64; 4];
        let mut chunk_has_cand = false;
        for w in 0..n_words {
            cand_arr[w] = scratch.comp_cand[w_base + w];
            err_arr[w] = scratch.comp_err[w_base + w];
            chunk_has_cand |= cand_arr[w] != 0;
        }
        if chunk_has_cand {
            finish_acc_simd(&mut scratch.comp_acc[base..base + chunk_len]);
        }
        eval_prehashed_bloom_chunk_256(
            simd,
            &data.bloom,
            &scratch.comp_acc[base..base + chunk_len],
            &cand_arr,
            &err_arr,
            n_words,
            chunk_len,
            base,
            &[],
            &mut err_cur,
            input_selection,
            &mut out_list,
        );
        base += chunk_len;
    }

    Ok(out_list.count())
}

/// Folds one key column of a composite key into `acc[0..len]` using 8-lane SIMD widening and
/// `fold_words::<8>` for all fixed-width columns, returning a bitmask of rows in `0..len` that
/// MUST be dropped.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn fold_composite_vector_word(
    acc: &mut [u64],
    tmp: &mut [u64],
    vec: &crate::kernel::expr::vector::Vector,
    base: usize,
    len: usize,
    filter_ty: SqlType,
    probe_ty: SqlType,
    is_null_equal: bool,
    sym: Option<Symbols>,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<u64> {
    let mut drop_mask = 0u64;
    let vnull_word = u64x8::splat(COMPOSITE_NULL_WORD);

    macro_rules! fold_signed_nullable_8 {
        ($ty:ty, $vec_ty:ty, $sentinel:expr) => {{
            let vals = &vec.values::<$ty>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            let vsent = <$vec_ty>::splat($sentinel);
            for (c_idx, (a, v_arr)) in acc_ch.iter_mut().zip(val_ch).enumerate() {
                let vi = <$vec_ty>::from_array(*v_arr);
                let is_null = vi.simd_eq(vsent);
                if !is_null_equal {
                    drop_mask |= is_null.to_bitmask() << (c_idx * 8);
                }
                let widened = vi.cast::<i64>().cast::<u64>();
                let w = is_null.cast::<i64>().select(vnull_word, widened);
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            let tail_base = val_ch.len() * 8;
            for (i, (a, &v)) in acc_tail.iter_mut().zip(val_tail).enumerate() {
                if v == $sentinel {
                    if !is_null_equal {
                        drop_mask |= 1u64 << (tail_base + i);
                    }
                    *a = fold_word(*a, COMPOSITE_NULL_WORD);
                } else {
                    *a = fold_word(*a, v as i64 as u64);
                }
            }
        }};
    }

    macro_rules! fold_unsigned_zero_null_8 {
        ($ty:ty, $vec_ty:ty) => {{
            let vals = &vec.values::<$ty>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            let vzero = <$vec_ty>::splat(0);
            for (c_idx, (a, v_arr)) in acc_ch.iter_mut().zip(val_ch).enumerate() {
                let vu = <$vec_ty>::from_array(*v_arr);
                let is_null = vu.simd_eq(vzero);
                if !is_null_equal {
                    drop_mask |= is_null.to_bitmask() << (c_idx * 8);
                }
                let widened = vu.cast::<u64>();
                let w = is_null.cast::<i64>().select(vnull_word, widened);
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            let tail_base = val_ch.len() * 8;
            for (i, (a, &v)) in acc_tail.iter_mut().zip(val_tail).enumerate() {
                if v == 0 {
                    if !is_null_equal {
                        drop_mask |= 1u64 << (tail_base + i);
                    }
                    *a = fold_word(*a, COMPOSITE_NULL_WORD);
                } else {
                    *a = fold_word(*a, v as u64);
                }
            }
        }};
    }

    match probe_ty.tag() {
        tag::BOOLEAN => {
            let vals = &vec.values::<u8>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            let vzero = u8x8::splat(0);
            let vone = u64x8::splat(1);
            let vzero64 = u64x8::splat(0);
            for (a, v_arr) in acc_ch.iter_mut().zip(val_ch) {
                let w = u8x8::from_array(*v_arr)
                    .simd_ne(vzero)
                    .cast::<i64>()
                    .select(vone, vzero64);
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            for (a, &v) in acc_tail.iter_mut().zip(val_tail) {
                *a = fold_word(*a, (v != 0) as u64);
            }
        }
        tag::BYTE => {
            let vals = &vec.values::<i8>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            for (a, v_arr) in acc_ch.iter_mut().zip(val_ch) {
                let w = i8x8::from_array(*v_arr).cast::<i64>().cast::<u64>();
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            for (a, &v) in acc_tail.iter_mut().zip(val_tail) {
                *a = fold_word(*a, v as i64 as u64);
            }
        }
        tag::SHORT => {
            let vals = &vec.values::<i16>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            for (a, v_arr) in acc_ch.iter_mut().zip(val_ch) {
                let w = i16x8::from_array(*v_arr).cast::<i64>().cast::<u64>();
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            for (a, &v) in acc_tail.iter_mut().zip(val_tail) {
                *a = fold_word(*a, v as i64 as u64);
            }
        }
        tag::DECIMAL8 => fold_signed_nullable_8!(i8, i8x8, i8::MIN),
        tag::DECIMAL16 => fold_signed_nullable_8!(i16, i16x8, i16::MIN),
        tag::CHAR => fold_unsigned_zero_null_8!(u16, u16x8),
        tag::INT | tag::DECIMAL32 => fold_signed_nullable_8!(i32, i32x8, nulls::INT),
        tag::LONG | tag::DATE | tag::DECIMAL64 => fold_signed_nullable_8!(i64, i64x8, nulls::LONG),
        tag::TIMESTAMP => {
            if filter_ty == probe_ty {
                fold_signed_nullable_8!(i64, i64x8, nulls::LONG);
            } else {
                let vals = &vec.values::<i64>()?[base..base + len];
                let filter_is_micro = filter_ty == SqlType::TIMESTAMP_MICRO;
                let mut conv_buf = [0i64; WORD];
                let (valid_mask, null_mask) = cross_timestamp_convert_word(
                    vals,
                    filter_is_micro,
                    None,
                    true,
                    true,
                    &mut conv_buf,
                );
                let all_bits = first_rows(len);
                let non_exact_drop = all_bits & !valid_mask & !null_mask;
                drop_mask |= non_exact_drop;
                if !is_null_equal {
                    drop_mask |= null_mask;
                }
                for i in 0..len {
                    tmp[i] = if (null_mask & (1u64 << i)) != 0 {
                        COMPOSITE_NULL_WORD
                    } else {
                        conv_buf[i] as u64
                    };
                }
                fold_acc_words_simd(acc, tmp);
            }
        }
        tag::IPV4 => fold_unsigned_zero_null_8!(u32, u32x8),
        tag::FLOAT => {
            let vals = &vec.values::<f32>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            for (c_idx, (a, v_arr)) in acc_ch.iter_mut().zip(val_ch).enumerate() {
                let vf = f32x8::from_array(*v_arr);
                let is_nan = vf.simd_ne(vf);
                if !is_null_equal {
                    drop_mask |= is_nan.to_bitmask() << (c_idx * 8);
                }
                let bits = vf.to_bits().cast::<u64>();
                let w = is_nan.cast::<i64>().select(vnull_word, bits);
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            let tail_base = val_ch.len() * 8;
            for (i, (a, &f)) in acc_tail.iter_mut().zip(val_tail).enumerate() {
                if f.is_nan() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << (tail_base + i);
                    }
                    *a = fold_word(*a, COMPOSITE_NULL_WORD);
                } else {
                    *a = fold_word(*a, f.to_bits() as u64);
                }
            }
        }
        tag::DOUBLE => {
            let vals = &vec.values::<f64>()?[base..base + len];
            let (acc_ch, acc_tail) = acc.as_chunks_mut::<8>();
            let (val_ch, val_tail) = vals.as_chunks::<8>();
            for (c_idx, (a, v_arr)) in acc_ch.iter_mut().zip(val_ch).enumerate() {
                let vf = f64x8::from_array(*v_arr);
                let is_nan = vf.simd_ne(vf);
                if !is_null_equal {
                    drop_mask |= is_nan.to_bitmask() << (c_idx * 8);
                }
                let w = is_nan.select(vnull_word, vf.to_bits());
                *a = fold_words::<8>(u64x8::from_array(*a), w).to_array();
            }
            let tail_base = val_ch.len() * 8;
            for (i, (a, &f)) in acc_tail.iter_mut().zip(val_tail).enumerate() {
                if f.is_nan() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << (tail_base + i);
                    }
                    *a = fold_word(*a, COMPOSITE_NULL_WORD);
                } else {
                    *a = fold_word(*a, f.to_bits());
                }
            }
        }
        tag::GEOBYTE => fold_signed_nullable_8!(i8, i8x8, -1),
        tag::GEOSHORT => fold_signed_nullable_8!(i16, i16x8, -1),
        tag::GEOINT => fold_signed_nullable_8!(i32, i32x8, -1),
        tag::GEOLONG => fold_signed_nullable_8!(i64, i64x8, -1),
        tag::DECIMAL128 => {
            let vals = &vec.values::<[u64; 2]>()?[base..base + len];
            for (i, (slot, &w)) in acc.iter_mut().zip(vals).enumerate() {
                if decimal128_to_i128(w) == i128::MIN {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *slot = fold_word(*slot, COMPOSITE_NULL_WORD);
                } else {
                    *slot = fold_word(fold_word(*slot, w[0]), w[1]);
                }
            }
        }
        tag::UUID | tag::LONG128 | tag::INTERVAL => {
            let vals = &vec.values::<[u64; 2]>()?[base..base + len];
            for (i, (slot, &w)) in acc.iter_mut().zip(vals).enumerate() {
                if is_uuid_null(w) {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *slot = fold_word(*slot, COMPOSITE_NULL_WORD);
                } else {
                    *slot = fold_word(fold_word(*slot, w[0]), w[1]);
                }
            }
        }
        tag::DECIMAL256 => {
            let vals = &vec.values::<[u64; 4]>()?[base..base + len];
            for (i, (slot, &w)) in acc.iter_mut().zip(vals).enumerate() {
                if is_decimal256_null(w) {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *slot = fold_word(*slot, COMPOSITE_NULL_WORD);
                } else {
                    let half = fold_word(fold_word(*slot, w[0]), w[1]);
                    *slot = fold_word(fold_word(half, w[2]), w[3]);
                }
            }
        }
        tag::LONG256 => {
            let vals = &vec.values::<[u64; 4]>()?[base..base + len];
            for (i, (slot, &w)) in acc.iter_mut().zip(vals).enumerate() {
                if is_long256_null(w) {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *slot = fold_word(*slot, COMPOSITE_NULL_WORD);
                } else {
                    let half = fold_word(fold_word(*slot, w[0]), w[1]);
                    *slot = fold_word(fold_word(half, w[2]), w[3]);
                }
            }
        }
        tag::VARCHAR | tag::VARCHAR_SLICE => {
            let views = &vec.values::<View>()?[base..base + len];
            for (i, (dst, &view)) in tmp.iter_mut().zip(views).enumerate() {
                if view.is_null() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                } else {
                    // SAFETY: `view` is live VARCHAR from `ColumnReader`.
                    *dst = hash_var(unsafe { view.bytes(SqlType::VARCHAR) });
                }
            }
            fold_acc_words_simd(acc, tmp);
        }
        tag::STRING => {
            let views = &vec.values::<View>()?[base..base + len];
            for (i, (dst, &view)) in tmp.iter_mut().zip(views).enumerate() {
                if view.is_null() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                } else {
                    // SAFETY: `view` is live STRING from `ColumnReader`.
                    let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                    utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                    *dst = hash_var(utf8_buf);
                }
            }
            fold_acc_words_simd(acc, tmp);
        }
        tag::SYMBOL => {
            let vals = &vec.values::<i32>()?[base..base + len];
            let is_shared = sym.is_some_and(|s| s.is_shared());
            for (i, (dst, &k)) in tmp.iter_mut().zip(vals).enumerate() {
                let Some(symbols) = sym else {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                    continue;
                };
                if k < 0
                    || (k as u32) >= symbols.count()
                    || (is_shared && !unsafe { symbols.has_text(k) })
                {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                } else {
                    // SAFETY: `symbols` valid per caller and `0 <= k < symbols.count()`.
                    let view = unsafe { symbols.text(k) }?;
                    if view.is_null() {
                        if !is_null_equal {
                            drop_mask |= 1u64 << i;
                        }
                        *dst = COMPOSITE_NULL_WORD;
                    } else {
                        // SAFETY: `view` is live UTF-16 in `symbols`.
                        let units = Utf16::bytes(unsafe { view.units::<Utf16>() });
                        utf16_bytes_to_canonical_utf8(units, utf8_buf)?;
                        *dst = hash_var(utf8_buf);
                    }
                }
            }
            fold_acc_words_simd(acc, tmp);
        }
        tag::BINARY => {
            let views = &vec.values::<View>()?[base..base + len];
            for (i, (dst, &view)) in tmp.iter_mut().zip(views).enumerate() {
                if view.is_null() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                } else {
                    // SAFETY: `view` is live BINARY from `ColumnReader`.
                    *dst = hash_var(unsafe { view.bytes(SqlType::BINARY) });
                }
            }
            fold_acc_words_simd(acc, tmp);
        }
        tag::ARRAY => {
            let views = &vec.values::<View>()?[base..base + len];
            for (i, (dst, &view)) in tmp.iter_mut().zip(views).enumerate() {
                if view.is_null() {
                    if !is_null_equal {
                        drop_mask |= 1u64 << i;
                    }
                    *dst = COMPOSITE_NULL_WORD;
                } else {
                    // SAFETY: `view` is live ARRAY from `ColumnReader`.
                    *dst = unsafe { hash_array(view, probe_ty) };
                }
            }
            fold_acc_words_simd(acc, tmp);
        }
        tag::NULL => {
            if !is_null_equal {
                drop_mask = first_rows(len);
            }
            tmp.fill(COMPOSITE_NULL_WORD);
            fold_acc_words_simd(acc, tmp);
        }
        _ => {}
    }
    Ok(drop_mask)
}

// =============================================================================
// Vectorized SIMD tasks for Parquet DictionaryFilter slice helpers
// =============================================================================

struct DictProbeI32<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    probe_ty: SqlType,
    values: &'a [i32],
    out_bits: &'a mut [u64],
}

impl SimdTask for DictProbeI32<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { filter, data, probe_ty, values, out_bits } = self;
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let mut passed = 0usize;
        let mut words = Words::new();
        let mut hashes = [0u64; CHUNK];

        match probe_ty.tag() {
            tag::BOOLEAN => {
                let pass_false = probe_single_i64_scalar(data, 0, None, false);
                let pass_true = probe_single_i64_scalar(data, 1, None, false);
                for (w_idx, chunk) in values.chunks(WORD).enumerate() {
                    let len = chunk.len();
                    let mask = match (pass_false, pass_true) {
                        (true, true) => first_rows(len),
                        (false, false) => 0,
                        _ => {
                            let mut m = 0u64;
                            for (i, &v) in chunk.iter().enumerate() {
                                let hit = if v != 0 { pass_true } else { pass_false };
                                m |= (hit as u64) << i;
                            }
                            m
                        }
                    };
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
            }
            tag::IPV4 | tag::CHAR => {
                let range = match data.minmax {
                    MinMax::Unsigned32 { min, max } => Some((min, max)),
                    _ => None,
                };
                let reg_bitset = data.exact_bitset.reg_bitset::<S>();
                for (w_idx, chunk) in values.chunks(WORD).enumerate() {
                    let len = chunk.len();
                    let mut u32_buf = [0u32; WORD];
                    let mask_bits = if probe_ty.tag() == tag::CHAR {
                        0xFFFFu32
                    } else {
                        u32::MAX
                    };
                    for (dst, &v) in u32_buf[..len].iter_mut().zip(chunk) {
                        *dst = (v as u32) & mask_bits;
                    }
                    let mask = if !data.has_non_null {
                        u32_range_and_null_masks(&u32_buf[..len], None, pass_null).1
                    } else if data.exact_bitset.is_active() {
                        data.exact_bitset.probe_u32_word_simd(
                            simd,
                            reg_bitset.as_ref(),
                            &u32_buf[..len],
                            pass_null,
                        )
                    } else {
                        let (in_range, null_mask) =
                            u32_range_and_null_masks(&u32_buf[..len], range, pass_null);
                        if !data.bloom.is_active() {
                            in_range | null_mask
                        } else if in_range == 0 {
                            null_mask
                        } else {
                            for (dst, &v) in words.0[..len].iter_mut().zip(&u32_buf[..len]) {
                                *dst = v as u64;
                            }
                            words.pad(len);
                            simd.hash_words(&words, &mut hashes, len);
                            (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
                        }
                    } & first_rows(len);
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
            }
            tag::GEOBYTE | tag::GEOSHORT | tag::GEOINT => {
                for (w_idx, chunk) in values.chunks(WORD).enumerate() {
                    let len = chunk.len();
                    let (mut cand, null_mask) =
                        i32_range_and_null_masks(chunk, None, Some(-1i32), pass_null);
                    if !data.has_non_null {
                        cand = 0;
                    }
                    let mask = if !data.bloom.is_active() {
                        cand | null_mask
                    } else if cand == 0 {
                        null_mask
                    } else {
                        for (dst, &v) in words.0[..len].iter_mut().zip(chunk) {
                            *dst = v as i64 as u64;
                        }
                        words.pad(len);
                        simd.hash_words(&words, &mut hashes, len);
                        (data.bloom.probe_word(&hashes[..len], len) & cand) | null_mask
                    } & first_rows(len);
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
            }
            _ => {
                // Signed integer / decimal stored in i32: BYTE, SHORT, INT, DECIMAL8/16/32.
                let null_sentinel: Option<i32> = match probe_ty.tag() {
                    tag::BYTE | tag::SHORT => None,
                    tag::DECIMAL8 => Some(i8::MIN as i32),
                    tag::DECIMAL16 => Some(i16::MIN as i32),
                    _ => Some(nulls::INT),
                };
                let (type_lo, type_hi) = match probe_ty.tag() {
                    tag::BYTE => (i8::MIN as i64, i8::MAX as i64),
                    tag::SHORT => (i16::MIN as i64, i16::MAX as i64),
                    tag::DECIMAL8 => (i8::MIN as i64 + 1, i8::MAX as i64),
                    tag::DECIMAL16 => (i16::MIN as i64 + 1, i16::MAX as i64),
                    _ => (i32::MIN as i64 + 1, i32::MAX as i64),
                };
                let range: Option<Option<(i32, i32)>> = match data.minmax {
                    MinMax::Signed64 { min, max } => {
                        let lo = min.max(type_lo);
                        let hi = max.min(type_hi);
                        if lo > hi {
                            Some(None)
                        } else {
                            Some(Some((lo as i32, hi as i32)))
                        }
                    }
                    _ => None,
                };
                let effective_pass_null = null_sentinel.is_some() && pass_null;
                let reg_bitset = data.exact_bitset.reg_bitset::<S>();
                for (w_idx, chunk) in values.chunks(WORD).enumerate() {
                    let len = chunk.len();
                    let mask = if !data.has_non_null || matches!(range, Some(None)) {
                        i32_range_and_null_masks(chunk, None, null_sentinel, effective_pass_null).1
                    } else if data.exact_bitset.is_active() {
                        data.exact_bitset.probe_i32_word_simd(
                            simd,
                            reg_bitset.as_ref(),
                            chunk,
                            null_sentinel,
                            effective_pass_null,
                        )
                    } else {
                        let (in_range, null_mask) = i32_range_and_null_masks(
                            chunk,
                            range.flatten(),
                            null_sentinel,
                            effective_pass_null,
                        );
                        if !data.bloom.is_active() {
                            in_range | null_mask
                        } else if in_range == 0 {
                            null_mask
                        } else {
                            for (dst, &v) in words.0[..len].iter_mut().zip(chunk) {
                                *dst = v as i64 as u64;
                            }
                            words.pad(len);
                            simd.hash_words(&words, &mut hashes, len);
                            (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
                        }
                    } & first_rows(len);
                    out_bits[w_idx] = mask;
                    passed += mask.count_ones() as usize;
                }
            }
        }
        passed
    }
}

struct DictProbeI64<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    probe_ty: SqlType,
    values: &'a [i64],
    out_bits: &'a mut [u64],
}

impl SimdTask for DictProbeI64<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { filter, data, probe_ty, values, out_bits } = self;
        let filter_ty = filter.spec.primary_type();
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let mut passed = 0usize;
        let mut words = Words::new();
        let mut hashes = [0u64; CHUNK];
        let mut conv_buf = [0i64; WORD];
        let cross_ts = probe_ty.tag() == tag::TIMESTAMP && filter_ty != probe_ty;
        let filter_is_micro = filter_ty == SqlType::TIMESTAMP_MICRO;
        let range = match data.minmax {
            MinMax::Signed64 { min, max } => Some((min, max)),
            _ => None,
        };

        let reg_bitset = data.exact_bitset.reg_bitset::<S>();
        for (w_idx, chunk) in values.chunks(WORD).enumerate() {
            let len = chunk.len();
            let mask = if probe_ty.tag() == tag::GEOLONG {
                let (mut cand, null_mask) =
                    i64_range_and_null_masks(chunk, None, Some(-1i64), pass_null);
                if !data.has_non_null {
                    cand = 0;
                }
                if !data.bloom.is_active() {
                    cand | null_mask
                } else if cand == 0 {
                    null_mask
                } else {
                    for (dst, &v) in words.0[..len].iter_mut().zip(chunk) {
                        *dst = v as u64;
                    }
                    words.pad(len);
                    simd.hash_words(&words, &mut hashes, len);
                    (data.bloom.probe_word(&hashes[..len], len) & cand) | null_mask
                }
            } else if cross_ts {
                let (cand, null_mask) = cross_timestamp_convert_word(
                    chunk,
                    filter_is_micro,
                    range,
                    data.has_non_null,
                    pass_null,
                    &mut conv_buf,
                );
                if cand == 0 {
                    null_mask
                } else if data.exact_bitset.is_active() {
                    (data.exact_bitset.probe_i64_word_simd(
                        simd,
                        reg_bitset.as_ref(),
                        &conv_buf[..len],
                        Some(nulls::LONG),
                        false,
                    ) & cand)
                        | null_mask
                } else if !data.bloom.is_active() {
                    cand | null_mask
                } else {
                    for (dst, &v) in words.0[..len].iter_mut().zip(&conv_buf[..len]) {
                        *dst = v as u64;
                    }
                    words.pad(len);
                    simd.hash_words(&words, &mut hashes, len);
                    (data.bloom.probe_word(&hashes[..len], len) & cand) | null_mask
                }
            } else if !data.has_non_null {
                i64_range_and_null_masks(chunk, None, Some(nulls::LONG), pass_null).1
            } else if data.exact_bitset.is_active() {
                data.exact_bitset.probe_i64_word_simd(
                    simd,
                    reg_bitset.as_ref(),
                    chunk,
                    Some(nulls::LONG),
                    pass_null,
                )
            } else {
                let (in_range, null_mask) =
                    i64_range_and_null_masks(chunk, range, Some(nulls::LONG), pass_null);
                if !data.bloom.is_active() {
                    in_range | null_mask
                } else if in_range == 0 {
                    null_mask
                } else {
                    for (dst, &v) in words.0[..len].iter_mut().zip(chunk) {
                        *dst = v as u64;
                    }
                    words.pad(len);
                    simd.hash_words(&words, &mut hashes, len);
                    (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
                }
            } & first_rows(len);
            out_bits[w_idx] = mask;
            passed += mask.count_ones() as usize;
        }
        passed
    }
}

struct DictProbeF32<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    values: &'a [f32],
    out_bits: &'a mut [u64],
}

impl SimdTask for DictProbeF32<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { filter, data, values, out_bits } = self;
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let mut passed = 0usize;
        let mut words = Words::new();
        let mut hashes = [0u64; CHUNK];
        for (w_idx, chunk) in values.chunks(WORD).enumerate() {
            let len = chunk.len();
            let (in_range, null_mask) =
                f32_range_and_null_masks(chunk, &data.minmax, data.has_non_null, pass_null);
            let mask = if !data.bloom.is_active() {
                in_range | null_mask
            } else if in_range == 0 {
                null_mask
            } else {
                for (dst, &f) in words.0[..len].iter_mut().zip(chunk) {
                    *dst = f.to_bits() as u64;
                }
                words.pad(len);
                simd.hash_words(&words, &mut hashes, len);
                (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
            } & first_rows(len);
            out_bits[w_idx] = mask;
            passed += mask.count_ones() as usize;
        }
        passed
    }
}

struct DictProbeF64<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    values: &'a [f64],
    out_bits: &'a mut [u64],
}

impl SimdTask for DictProbeF64<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { filter, data, values, out_bits } = self;
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let mut passed = 0usize;
        let mut words = Words::new();
        let mut hashes = [0u64; CHUNK];
        for (w_idx, chunk) in values.chunks(WORD).enumerate() {
            let len = chunk.len();
            let (in_range, null_mask) =
                f64_range_and_null_masks(chunk, &data.minmax, data.has_non_null, pass_null);
            let mask = if !data.bloom.is_active() {
                in_range | null_mask
            } else if in_range == 0 {
                null_mask
            } else {
                for (dst, &f) in words.0[..len].iter_mut().zip(chunk) {
                    *dst = f.to_bits();
                }
                words.pad(len);
                simd.hash_words(&words, &mut hashes, len);
                (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
            } & first_rows(len);
            out_bits[w_idx] = mask;
            passed += mask.count_ones() as usize;
        }
        passed
    }
}

#[cfg(test)]
struct DictProbeUtf8<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    values: &'a [Option<&'a [u8]>],
    out_bits: &'a mut [u64],
}

#[cfg(test)]
impl SimdTask for DictProbeUtf8<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> usize {
        let Self { filter, data, values, out_bits } = self;
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let exact = &data.exact_values;
        let use_exact = exact.is_valid() && exact.count() > 0;
        let use_bloom = !use_exact && data.bloom.is_active();
        let mut hashes = [0u64; WORD];
        let mut passed = 0usize;
        for (w_idx, chunk) in values.chunks(WORD).enumerate() {
            let len = chunk.len();
            let (mut cand, mut null_mask) = (0u64, 0u64);
            for (i, entry) in chunk.iter().enumerate() {
                match entry {
                    None => {
                        if pass_null {
                            null_mask |= 1u64 << i;
                        }
                        hashes[i] = 0;
                    }
                    Some(bytes) if data.has_non_null => {
                        if use_exact {
                            if exact.contains_utf8(bytes) {
                                cand |= 1u64 << i;
                            }
                        } else if data.minmax.contains_utf8(bytes) {
                            cand |= 1u64 << i;
                            if use_bloom {
                                hashes[i] = hash_var(bytes);
                            }
                        } else {
                            hashes[i] = 0;
                        }
                    }
                    Some(_) => hashes[i] = 0,
                }
            }
            let mask = if !use_bloom {
                cand | null_mask
            } else if cand == 0 {
                null_mask
            } else {
                (data.bloom.probe_word(&hashes[..len], len) & cand) | null_mask
            };
            out_bits[w_idx] = mask;
            passed += mask.count_ones() as usize;
        }
        passed
    }
}

struct DictProbeFixedBytes<'a> {
    filter: &'a RuntimeFilter,
    data: &'a FilterData,
    probe_ty: SqlType,
    elem_width: usize,
    bytes: &'a [u8],
    count: usize,
    out_bits: &'a mut [u64],
}

impl SimdTask for DictProbeFixedBytes<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> usize {
        let Self {
            filter,
            data,
            probe_ty,
            elem_width,
            bytes,
            count,
            out_bits,
        } = self;
        let pass_null = filter.spec.primary_is_null_equal() && data.has_null;
        let use_bloom = data.bloom.is_active();
        let mut hashes = [0u64; WORD];
        let mut passed = 0usize;
        let mut base = 0usize;
        let mut w_idx = 0usize;
        while base < count {
            let len = WORD.min(count - base);
            let (mut in_range, mut null_mask) = (0u64, 0u64);
            for (i, h_slot) in hashes.iter_mut().enumerate().take(len) {
                let off = (base + i) * elem_width;
                let elem = &bytes[off..off + elem_width];
                match probe_ty.tag() {
                    tag::DECIMAL128 => {
                        let w = [
                            u64::from_le_bytes(elem[0..8].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[8..16].try_into().unwrap_or([0; 8])),
                        ];
                        let val = decimal128_to_i128(w);
                        if val == i128::MIN {
                            if pass_null {
                                null_mask |= 1u64 << i;
                            }
                            *h_slot = 0;
                        } else if data.has_non_null
                            && !matches!(data.minmax, MinMax::Signed128 { min, max } if val < min || val > max)
                        {
                            in_range |= 1u64 << i;
                            *h_slot = hash_pair_words(w);
                        } else {
                            *h_slot = 0;
                        }
                    }
                    tag::UUID | tag::LONG128 => {
                        let w = [
                            u64::from_le_bytes(elem[0..8].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[8..16].try_into().unwrap_or([0; 8])),
                        ];
                        if is_uuid_null(w) {
                            if pass_null {
                                null_mask |= 1u64 << i;
                            }
                            *h_slot = 0;
                        } else if data.has_non_null
                            && !matches!(
                                data.minmax,
                                MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo }
                                    if (w[1], w[0]) < (min_hi, min_lo) || (w[1], w[0]) > (max_hi, max_lo)
                            )
                        {
                            in_range |= 1u64 << i;
                            *h_slot = hash_pair_words(w);
                        } else {
                            *h_slot = 0;
                        }
                    }
                    tag::INTERVAL => {
                        let w = [
                            u64::from_le_bytes(elem[0..8].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[8..16].try_into().unwrap_or([0; 8])),
                        ];
                        if is_uuid_null(w) {
                            if pass_null {
                                null_mask |= 1u64 << i;
                            }
                            *h_slot = 0;
                        } else if data.has_non_null {
                            in_range |= 1u64 << i;
                            *h_slot = hash_pair_words(w);
                        } else {
                            *h_slot = 0;
                        }
                    }
                    tag::DECIMAL256 => {
                        let w = [
                            u64::from_le_bytes(elem[0..8].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[8..16].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[16..24].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[24..32].try_into().unwrap_or([0; 8])),
                        ];
                        if is_decimal256_null(w) {
                            if pass_null {
                                null_mask |= 1u64 << i;
                            }
                            *h_slot = 0;
                        } else if data.has_non_null
                            && !matches!(
                                data.minmax,
                                MinMax::Signed256 { min, max }
                                    if cmp_decimal256(w, min) == Ordering::Less
                                        || cmp_decimal256(w, max) == Ordering::Greater
                            )
                        {
                            in_range |= 1u64 << i;
                            *h_slot = hash_quad_words(w);
                        } else {
                            *h_slot = 0;
                        }
                    }
                    tag::LONG256 => {
                        let w = [
                            u64::from_le_bytes(elem[0..8].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[8..16].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[16..24].try_into().unwrap_or([0; 8])),
                            u64::from_le_bytes(elem[24..32].try_into().unwrap_or([0; 8])),
                        ];
                        if is_long256_null(w) {
                            if pass_null {
                                null_mask |= 1u64 << i;
                            }
                            *h_slot = 0;
                        } else if data.has_non_null {
                            in_range |= 1u64 << i;
                            *h_slot = hash_quad_words(w);
                        } else {
                            *h_slot = 0;
                        }
                    }
                    _ => {}
                }
            }
            let mask = if !use_bloom {
                in_range | null_mask
            } else if in_range == 0 {
                null_mask
            } else {
                (data.bloom.probe_word(&hashes[..len], len) & in_range) | null_mask
            };
            out_bits[w_idx] = mask;
            passed += mask.count_ones() as usize;
            base += len;
            w_idx += 1;
        }
        passed
    }
}
