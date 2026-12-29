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

//! Vectorized SIMD batch probing (`CHUNK = 256` -> 4 x 64-row `u64` masks -> [`RowList`]) and
//! Parquet dictionary slice probing for [`RuntimeFilter`].

use crate::allocator::{take_last_alloc_error, AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc, DictInput, Mapping};
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{null_bytes, nulls, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{Encoding, Utf16, View};
use crate::kernel::hash::{
    finish_columns, finish_hashes, fold_word, fold_words, hash_lanes, hash_var, hash_word,
    COLUMNS_SEED,
};
use crate::kernel::key_columns::{
    hash_array, hash_utf8, hash_utf8_chunk, KeyForm, KeyPart, KeyReader, KeyShape, Keys, SymbolKeys,
};
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::{compose, ColumnReader};
use crate::kernel::runtime_filter::bloom::{lookup_chunk, WordBloom};
use crate::kernel::runtime_filter::minmax::{
    cmp_decimal256, decimal128_to_i128, i128_to_decimal128, is_decimal256_null, is_long256_null,
    is_nullable_type, is_uuid_null, micro_to_exact_nano, nano_to_exact_micro,
    utf16_bytes_to_canonical_utf8, MinMax, INV_125, MAX_MICRO_FOR_NANO, MIN_MICRO_FOR_NANO,
};
use crate::kernel::runtime_filter::symbol::{match_utf8_bytes, ProbeSymbolCache};
use crate::kernel::runtime_filter::{
    fold_row_field, hash_pair_words, hash_quad_words, FilterData, FilterState, RuntimeFilter,
    RuntimeFilterKeySpec,
};
use crate::kernel::simd::{
    dispatch, first_rows, RowList, Simd, SimdTask, Tier, Words, CHUNK, WORD,
};
use crate::kernel::BATCH_ROWS;
use std::cmp::Ordering;
use std::mem::{align_of, size_of};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdFloat, SimdInt, SimdUint};
use std::simd::{
    f32x16, f64x8, i32x16, i64x8, mask32x16, mask64x8, u16x32, u32x16, u64x8, u8x64, Select,
};
use std::slice;

const MAX_DICT_CACHE_ENTRIES: u32 = 65_536;
const DICT_CACHE_SLOTS: usize = 4;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
struct DictCacheKey {
    filter_gen: u64,
    dict_id: u64,
    dict_len: u32,
    probe_ty: SqlType,
}
impl DictCacheKey {
    const EMPTY: Self = Self {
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
    fn new(a: &QdbAllocator) -> Self {
        Self {
            key: DictCacheKey::EMPTY,
            all_miss: false,
            all_hit: false,
            words: AcVec::new_in(a.clone()),
        }
    }
    fn renew(&mut self, excess: &mut Excess) {
        (self.key, self.all_miss, self.all_hit) = (DictCacheKey::EMPTY, false, false);
        self.words.renew(excess);
    }
}

struct CachedKeyReader {
    filter_gen: u64,
    shape: KeyShape,
    reader: Box<KeyReader, QdbAllocator>,
}

/// Reusable per-driver scratch space for [`RuntimeFilter::probe_batch`].
pub struct ProbeScratch {
    allocator: QdbAllocator,
    readers: AcVec<ColumnReader>,
    composed: AcVec<u32>,
    utf8_buf: AcVec<u8>,
    comp_acc: AcVec<u64>,
    comp_cand: AcVec<u64>,
    comp_err: AcVec<u64>,
    comp_descs: AcVec<ColumnDesc>,
    comp_indices: AcVec<u32>,
    comp_key_reader: Option<CachedKeyReader>,
    dict_cache: [DictCacheEntry; DICT_CACHE_SLOTS],
    dict_cache_next: usize,
    words: Words,
    hashes: [u64; CHUNK],
}

impl Renew for ProbeScratch {
    fn renew(&mut self, excess: &mut Excess) {
        self.readers.iter_mut().for_each(|r| r.renew(excess));
        renew_all(
            &mut [
                &mut self.composed,
                &mut self.utf8_buf,
                &mut self.comp_acc,
                &mut self.comp_cand,
                &mut self.comp_err,
                &mut self.comp_descs,
                &mut self.comp_indices,
            ],
            excess,
        );
        if let Some(c) = &mut self.comp_key_reader {
            c.reader.renew(excess);
            if excess.takes(c.reader.base_bytes() + std::mem::size_of_val(c.shape.columns())) {
                self.comp_key_reader = None;
            }
        }
        self.dict_cache.iter_mut().for_each(|s| s.renew(excess));
        self.dict_cache_next = 0;
    }
}

impl ProbeScratch {
    pub fn new(a: &QdbAllocator) -> Self {
        Self {
            allocator: a.clone(),
            readers: AcVec::new_in(a.clone()),
            composed: AcVec::new_in(a.clone()),
            utf8_buf: AcVec::new_in(a.clone()),
            comp_acc: AcVec::new_in(a.clone()),
            comp_cand: AcVec::new_in(a.clone()),
            comp_err: AcVec::new_in(a.clone()),
            comp_descs: AcVec::new_in(a.clone()),
            comp_indices: AcVec::new_in(a.clone()),
            comp_key_reader: None,
            dict_cache: std::array::from_fn(|_| DictCacheEntry::new(a)),
            dict_cache_next: 0,
            words: Words::new(),
            hashes: [0u64; CHUNK],
        }
    }

    fn reader_for(&mut self, index: usize, ty: SqlType) -> KernelResult<&mut ColumnReader> {
        while self.readers.len() <= index {
            self.readers.push(ColumnReader::new(ty, &self.allocator)?)?;
        }
        let r = &mut self.readers[index];
        r.set_type(ty)?;
        Ok(r)
    }

    fn ensure_key_reader(&mut self, filter: &RuntimeFilter) -> KernelResult<()> {
        let gen_id = filter.generation();
        if self
            .comp_key_reader
            .as_ref()
            .is_some_and(|c| c.filter_gen == gen_id)
        {
            return Ok(());
        }
        self.comp_key_reader = None;
        let mut parts = AcVec::with_capacity_in(filter.spec.key_count(), self.allocator.clone())?;
        for k in filter.spec.keys() {
            parts.push(KeyPart { ty: k.ty, is_null_equal: k.is_null_equal })?;
        }
        let shape = KeyShape::of(parts)?;
        let reader = Box::try_new_in(
            KeyReader::new(&shape, &self.allocator)?,
            self.allocator.clone(),
        )?;
        self.comp_key_reader = Some(CachedKeyReader { filter_gen: gen_id, shape, reader });
        Ok(())
    }
}

trait MaskSink {
    fn has_errors(&self) -> bool;
    fn emit<S: Simd>(&mut self, simd: S, mask: u64, base: usize, len: usize);
}

struct RowSink<'a, 'o> {
    errors: &'a [CellError],
    err_cur: usize,
    input_selection: Option<&'a [u32]>,
    out: &'a mut RowList<'o>,
}
impl MaskSink for RowSink<'_, '_> {
    #[inline(always)]
    fn has_errors(&self) -> bool {
        !self.errors.is_empty()
    }
    #[inline(always)]
    fn emit<S: Simd>(&mut self, simd: S, mask: u64, base: usize, len: usize) {
        let (end, mut err) = (base + len, 0u64);
        while self.err_cur < self.errors.len() {
            let r = self.errors[self.err_cur].row as usize;
            if r < base {
                self.err_cur += 1;
                continue;
            }
            if r >= end {
                break;
            }
            err |= 1u64 << (r - base);
            self.err_cur += 1;
        }
        emit_word(simd, self.out, mask | err, base, len, self.input_selection);
    }
}

struct BitSink<'a> {
    out_bits: &'a mut [u64],
    passed: usize,
}
impl MaskSink for BitSink<'_> {
    #[inline(always)]
    fn has_errors(&self) -> bool {
        false
    }
    #[inline(always)]
    fn emit<S: Simd>(&mut self, _simd: S, mask: u64, base: usize, len: usize) {
        let valid = mask & first_rows(len);
        self.out_bits[base >> 6] = valid;
        self.passed += valid.count_ones() as usize;
    }
}

struct ProbeCtx<'a, M: MaskSink> {
    data: &'a FilterData,
    pass_null: bool,
    sink: &'a mut M,
    words: &'a mut Words,
    hashes: &'a mut [u64; CHUNK],
}

impl<M: MaskSink> ProbeCtx<'_, M> {
    #[inline(always)]
    fn eval_bloom_raw<S: Simd, T: BloomKey>(
        &mut self,
        simd: S,
        chunk: &[T],
        in_range: &[u64; 4],
        null_mask: &[u64; 4],
        base: usize,
    ) {
        let (bloom, chunk_len) = (&self.data.bloom, chunk.len());
        let n_words = chunk_len.div_ceil(WORD);
        let total_cand: u32 = in_range[..n_words].iter().map(|ir| ir.count_ones()).sum();
        if total_cand == 0 {
            for (w, &nm) in null_mask[..n_words].iter().enumerate() {
                self.sink
                    .emit(simd, nm, base + w * WORD, WORD.min(chunk_len - w * WORD));
            }
            return;
        }
        let sparse_limit = if bloom.needs_prefetch() {
            8 * n_words
        } else {
            4 * n_words
        };
        if (total_cand as usize) <= sparse_limit {
            let (mut packed_pos, mut k) = ([0u16; 32], 0usize);
            for (w, &ir) in in_range[..n_words].iter().enumerate() {
                let (mut rem, w_off) = (ir, w * WORD);
                while rem != 0 {
                    let idx = w_off + rem.trailing_zeros() as usize;
                    rem &= rem - 1;
                    // SAFETY: `idx < chunk_len` and `k < total_cand <= 32`.
                    unsafe {
                        *self.words.0.get_unchecked_mut(k) = chunk.get_unchecked(idx).to_u64();
                        *packed_pos.get_unchecked_mut(k) = idx as u16;
                    }
                    k += 1;
                }
            }
            self.words.pad(k);
            simd.hash_words(self.words, self.hashes, k);
            emit_bloom_masks(
                simd,
                bloom,
                self.hashes,
                in_range,
                null_mask,
                n_words,
                chunk_len,
                base,
                self.sink,
                Some((&packed_pos, k)),
            );
            return;
        }
        if let Some(u64_slice) = T::as_u64_slice(chunk) {
            hash_u64_slice_direct(u64_slice, self.hashes);
        } else {
            for (dst, &v) in self.words.0[..chunk_len].iter_mut().zip(chunk) {
                *dst = v.to_u64();
            }
            self.words.pad(chunk_len);
            simd.hash_words(self.words, self.hashes, chunk_len);
        }
        emit_bloom_masks(
            simd,
            bloom,
            self.hashes,
            in_range,
            null_mask,
            n_words,
            chunk_len,
            base,
            self.sink,
            None,
        );
    }

    #[inline(always)]
    fn eval_bloom_prehashed<S: Simd>(
        &mut self,
        simd: S,
        in_range: &[u64; 4],
        null_mask: &[u64; 4],
        chunk_len: usize,
        base: usize,
    ) {
        eval_prehashed_bloom(
            simd,
            &self.data.bloom,
            self.hashes,
            in_range,
            null_mask,
            chunk_len,
            base,
            self.sink,
        );
    }
}

fn validate_column_desc(desc: &ColumnDesc, column: u32, rows: usize) -> KernelResult<()> {
    if desc.data_size > isize::MAX as u64
        || desc.aux_size > isize::MAX as u64
        || desc.error_count > isize::MAX as u64
    {
        return Err(KernelError::invalid(format!(
            "column {column} size exceeds isize::MAX"
        )));
    }
    if desc.index != 0 && rows > 0 && !(desc.index as usize).is_multiple_of(align_of::<i32>()) {
        return Err(KernelError::invalid(format!(
            "column {column} index pointer is misaligned"
        )));
    }
    Ok(())
}

pub(crate) fn are_key_types_compatible(filter_ty: SqlType, probe_ty: SqlType) -> bool {
    filter_ty == probe_ty
        || (filter_ty.tag() == tag::TIMESTAMP && probe_ty.tag() == tag::TIMESTAMP)
        || (filter_ty.is_text() && probe_ty.is_text())
        || (matches!(
            filter_ty.tag(),
            tag::BYTE | tag::SHORT | tag::INT | tag::LONG
        ) && matches!(
            probe_ty.tag(),
            tag::BYTE | tag::SHORT | tag::INT | tag::LONG
        ))
}

#[inline]
fn try_contiguous_ptr(
    desc: &ColumnDesc,
    width: usize,
    align: usize,
    rows: usize,
) -> Option<*const u8> {
    if desc.layout != layout::FIXED
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.error_count != 0
        || desc.data == 0
    {
        return None;
    }
    let start = (desc.identity_start as u64).checked_mul(width as u64)?;
    let end = start.checked_add((rows as u64).checked_mul(width as u64)?)?;
    let addr = desc.data.checked_add(start)?;
    (end <= desc.data_size && (addr as usize).is_multiple_of(align)).then_some(addr as *const u8)
}

unsafe fn compose_desc_for_selection(
    desc: &ColumnDesc,
    selection: &[u32],
    buf: &mut AcVec<u32>,
) -> KernelResult<ColumnDesc> {
    if desc.layout == layout::ABSENT || (desc.index == 0 && desc.identity_step == 0) {
        return Ok(*desc);
    }
    buf.clear();
    buf.resize(selection.len(), 0)?;
    // SAFETY: caller verified every `selection[i] < rows`.
    unsafe {
        compose(
            (desc.index, desc.identity_start, desc.identity_step),
            selection,
            buf,
        )
    };
    Ok(ColumnDesc {
        index: buf.as_ptr() as u64,
        identity_start: 0,
        identity_step: 0,
        ..*desc
    })
}

#[inline(always)]
fn emit_word<S: Simd>(
    simd: S,
    out: &mut RowList,
    mask: u64,
    base: usize,
    len: usize,
    sel: Option<&[u32]>,
) {
    let valid = mask & first_rows(len);
    match sel {
        None => out.put(simd, valid, base),
        Some(s) => out.put_kept(simd, valid, &s[base..base + len]),
    }
}

#[inline]
fn emit_all(count: usize, sel: Option<&[u32]>, out: &mut [u32]) -> KernelResult<usize> {
    let dst = out
        .get_mut(..count)
        .ok_or_else(|| KernelError::invalid("output selection buffer too small"))?;
    match sel {
        Some(s) => dst.copy_from_slice(&s[..count]),
        None => {
            for (i, slot) in dst.iter_mut().enumerate() {
                *slot = i as u32;
            }
        }
    }
    Ok(count)
}

impl RuntimeFilter {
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
        for (&col_idx, ks) in key_columns.iter().zip(self.spec.keys()) {
            let desc = columns.get(col_idx as usize).ok_or_else(|| {
                KernelError::invalid(format!(
                    "runtime filter key column {col_idx} out of bounds ({} columns)",
                    columns.len()
                ))
            })?;
            validate_column_desc(desc, col_idx, rows)?;
            if desc.layout != layout::ABSENT || desc.ty != 0 {
                let pty = SqlType::of(desc.ty);
                if !are_key_types_compatible(ks.ty, pty) {
                    return Err(KernelError::invalid(format!(
                        "incompatible probe key type {pty} for filter key type {}",
                        ks.ty
                    )));
                }
            }
        }
        Ok(())
    }

    /// # Safety
    /// Every referenced [`ColumnDesc`] and `SYMBOL` dictionary is readable for this call.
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
        match self.state() {
            FilterState::Unbuilt => {
                return Err(KernelError::invalid("probing an unbuilt runtime filter"))
            }
            FilterState::Empty => {
                if active_count == 0
                    || !key_columns
                        .iter()
                        .any(|&c| columns[c as usize].error_count > 0)
                {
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
            FilterState::Bypassed => return emit_all(active_count, input_selection, out_selection),
            FilterState::Ready | FilterState::MinMaxOnly => {}
        }
        if active_count == 0 {
            return Ok(0);
        }
        // SAFETY: `state` Acquire load observed publication.
        let data = unsafe { self.published_data() };
        if self.spec.is_single_key() {
            let c = key_columns[0];
            // SAFETY: forwarded to caller.
            unsafe {
                self.probe_single(
                    data,
                    &columns[c as usize],
                    c,
                    active_count,
                    input_selection,
                    out_selection,
                    scratch,
                )
            }
        } else {
            // SAFETY: forwarded to caller.
            unsafe {
                probe_composite_key(
                    self,
                    data,
                    columns,
                    key_columns,
                    active_count,
                    input_selection,
                    out_selection,
                    scratch,
                )
            }
        }
    }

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
            let eff = match input_selection {
                Some(s) => unsafe { compose_desc_for_selection(desc, s, &mut scratch.composed) }?,
                None => *desc,
            };
            let pty = if eff.layout == layout::ABSENT && eff.ty == 0 {
                self.spec.keys()[k].ty
            } else {
                SqlType::of(eff.ty)
            };
            let r = scratch.reader_for(k, pty)?;
            unsafe { r.load(&eff, col_idx, active_count, self.tier) }?;
            for e in r.errors() {
                let row = e.row as usize;
                if row < active_count {
                    errored[row >> 6] |= 1u64 << (row & 63);
                }
            }
        }
        let mut count = 0;
        for (w_idx, &word) in errored.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                let idx = w_idx * 64 + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                if idx < active_count {
                    out_selection[count] = match input_selection {
                        Some(s) => s[idx],
                        None => idx as u32,
                    };
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    #[cfg(test)]
    fn begin_dict_probe(
        &self,
        probe_ty: SqlType,
        count: usize,
        out_bits: &mut [u64],
    ) -> KernelResult<Result<&FilterData, usize>> {
        if !self.spec.is_single_key() {
            return Err(KernelError::invalid(
                "dictionary slice probe requires a single-key runtime filter",
            ));
        }
        if !are_key_types_compatible(self.spec.primary_type(), probe_ty) {
            return Err(KernelError::invalid(format!(
                "incompatible dictionary probe type {probe_ty} for filter key type {}",
                self.spec.primary_type()
            )));
        }
        let words_needed = count.div_ceil(64);
        if out_bits.len() < words_needed {
            return Err(KernelError::invalid(format!(
                "output bitmask ({} words) smaller than required ({words_needed})",
                out_bits.len()
            )));
        }
        match self.state() {
            FilterState::Unbuilt => Err(KernelError::invalid("probing an unbuilt runtime filter")),
            FilterState::Empty => {
                out_bits[..words_needed].fill(0);
                Ok(Err(0))
            }
            FilterState::Bypassed => {
                out_bits[..count / 64].fill(u64::MAX);
                if !count.is_multiple_of(64) {
                    out_bits[count / 64] = first_rows(count % 64);
                }
                Ok(Err(count))
            }
            // SAFETY: `state` Acquire load observed publication.
            FilterState::Ready | FilterState::MinMaxOnly => {
                Ok(Ok(unsafe { self.published_data() }))
            }
        }
    }

    #[cfg(test)]
    unsafe fn probe_raw_bits(
        &self,
        probe_ty: SqlType,
        ptr: *const u8,
        count: usize,
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        let data = match self.begin_dict_probe(probe_ty, count, out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (mut words, mut hashes, mut sink) =
            (Words::new(), [0u64; CHUNK], BitSink { out_bits, passed: 0 });
        let ctx = ProbeCtx {
            data,
            pass_null: self.spec.primary_is_null_equal() && data.has_null,
            sink: &mut sink,
            words: &mut words,
            hashes: &mut hashes,
        };
        // SAFETY: forwarded to caller.
        unsafe {
            probe_typed_raw_slice(
                self.tier,
                ctx,
                self.spec.primary_type(),
                probe_ty,
                ptr,
                count,
            )
        };
        Ok(sink.passed)
    }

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
        let data = match self.begin_dict_probe(probe_ty, values.len(), out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (mut words, mut hashes, mut sink) =
            (Words::new(), [0u64; CHUNK], BitSink { out_bits, passed: 0 });
        let ctx = ProbeCtx {
            data,
            pass_null: self.spec.primary_is_null_equal() && data.has_null,
            sink: &mut sink,
            words: &mut words,
            hashes: &mut hashes,
        };
        match probe_ty.tag() {
            tag::BOOLEAN => {
                let (pf, pt) = (
                    probe_single_i64_scalar(data, 0),
                    probe_single_i64_scalar(data, 1),
                );
                for (w, ch) in values.chunks(WORD).enumerate() {
                    let m = ch.iter().enumerate().fold(0u64, |acc, (i, &v)| {
                        acc | ((if v != 0 { pt } else { pf } as u64) << i)
                    });
                    sink.out_bits[w] = m;
                    sink.passed += m.count_ones() as usize;
                }
            }
            tag::CHAR | tag::IPV4 => dispatch(
                self.tier,
                SliceTaskU32(ctx, unsafe {
                    slice::from_raw_parts(values.as_ptr() as *const u32, values.len())
                }),
            ),
            t => {
                let (null_s, pn) = match t {
                    tag::BYTE | tag::SHORT => (None, false),
                    tag::DECIMAL8 => (Some(i8::MIN as i32), ctx.pass_null),
                    tag::DECIMAL16 => (Some(i16::MIN as i32), ctx.pass_null),
                    tag::INT | tag::DECIMAL32 => (Some(nulls::INT), ctx.pass_null),
                    _ => (Some(-1), ctx.pass_null),
                };
                dispatch(
                    self.tier,
                    SliceTaskI32(ProbeCtx { pass_null: pn, ..ctx }, values, null_s),
                );
            }
        }
        Ok(sink.passed)
    }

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
        unsafe {
            self.probe_raw_bits(
                probe_ty,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    #[cfg(test)]
    pub fn probe_f32_slice(&self, values: &[f32], out_bits: &mut [u64]) -> KernelResult<usize> {
        unsafe {
            self.probe_raw_bits(
                SqlType::FLOAT,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    #[cfg(test)]
    pub fn probe_f64_slice(&self, values: &[f64], out_bits: &mut [u64]) -> KernelResult<usize> {
        unsafe {
            self.probe_raw_bits(
                SqlType::DOUBLE,
                values.as_ptr() as *const u8,
                values.len(),
                out_bits,
            )
        }
    }

    #[cfg(test)]
    pub fn probe_utf8_slices(
        &self,
        values: &[Option<&[u8]>],
        out_bits: &mut [u64],
    ) -> KernelResult<usize> {
        let data = match self.begin_dict_probe(SqlType::VARCHAR, values.len(), out_bits)? {
            Ok(d) => d,
            Err(n) => return Ok(n),
        };
        let (pass_null, bloom, mut passed) = (
            self.spec.primary_is_null_equal() && data.has_null,
            data.bloom.is_active().then_some(&data.bloom),
            0,
        );
        for (w, ch) in values.chunks(WORD).enumerate() {
            let m = ch.iter().enumerate().fold(0u64, |acc, (i, item)| {
                let hit = match item {
                    None => pass_null,
                    Some(b) if data.has_non_null => {
                        match_utf8_bytes(b, &data.minmax, &data.exact_values, bloom)
                    }
                    Some(_) => false,
                };
                acc | ((hit as u64) << i)
            });
            out_bits[w] = m;
            passed += m.count_ones() as usize;
        }
        Ok(passed)
    }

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
        ) || elem_width == 0
            || !bytes.len().is_multiple_of(elem_width)
            || probe_ty.fixed_width() != Some(elem_width)
        {
            return Err(KernelError::invalid(format!(
                "invalid fixed-width slice for type {probe_ty} width {elem_width}"
            )));
        }
        unsafe { self.probe_raw_bits(probe_ty, bytes.as_ptr(), bytes.len() / elem_width, out_bits) }
    }

    #[allow(clippy::too_many_arguments)]
    unsafe fn probe_single(
        &self,
        data: &FilterData,
        desc: &ColumnDesc,
        col_idx: u32,
        active_count: usize,
        input_selection: Option<&[u32]>,
        out_selection: &mut [u32],
        scratch: &mut ProbeScratch,
    ) -> KernelResult<usize> {
        let key_spec = self.spec.keys()[0];
        let (tier, filter_ty, pass_null) = (
            self.tier,
            key_spec.ty,
            key_spec.is_null_equal && data.has_null,
        );
        if desc.layout == layout::ABSENT {
            let pty = if desc.ty != 0 {
                SqlType::of(desc.ty)
            } else {
                filter_ty
            };
            if if is_nullable_type(pty) {
                pass_null
            } else {
                probe_single_i64_scalar(data, 0)
            } {
                return emit_all(active_count, input_selection, out_selection);
            }
            if desc.error_count == 0 {
                return Ok(0);
            }
            return unsafe {
                self.collect_errored_rows_only(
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
        if desc.layout == layout::DICT
            && DictInput::is_cache_eligible(desc, probe_ty, MAX_DICT_CACHE_ENTRIES)
        {
            if let Some(n) = unsafe {
                try_probe_single_dict_cached(
                    self,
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
                return Ok(n);
            }
        }
        if input_selection.is_none() && desc.layout == layout::FIXED && desc.error_count == 0 {
            if let Some(ptr) = probe_ty
                .fixed_width()
                .and_then(|w| try_contiguous_ptr(desc, w, w.min(8), active_count))
            {
                let mut out_list = RowList::new(out_selection);
                let mut sink = RowSink {
                    errors: &[],
                    err_cur: 0,
                    input_selection: None,
                    out: &mut out_list,
                };
                if probe_ty == SqlType::SYMBOL {
                    let syms = if desc.symbols != 0 {
                        unsafe { Symbols::at(desc.symbols) }?
                    } else {
                        None
                    };
                    let keys = unsafe { slice::from_raw_parts(ptr as *const i32, active_count) };
                    dispatch(
                        tier,
                        ProbeSymbolSliceTask(
                            data,
                            keys,
                            syms,
                            pass_null,
                            &mut sink,
                            &mut scratch.utf8_buf,
                        ),
                    )?;
                    return Ok(out_list.count());
                }
                let ctx = ProbeCtx {
                    data,
                    pass_null,
                    sink: &mut sink,
                    words: &mut scratch.words,
                    hashes: &mut scratch.hashes,
                };
                if unsafe {
                    probe_typed_raw_slice(tier, ctx, filter_ty, probe_ty, ptr, active_count)
                } {
                    return Ok(out_list.count());
                }
            }
        }
        let eff = match input_selection {
            Some(s) => unsafe { compose_desc_for_selection(desc, s, &mut scratch.composed) }?,
            None => *desc,
        };
        {
            let r = scratch.reader_for(0, probe_ty)?;
            unsafe { r.load(&eff, col_idx, active_count, tier) }?;
        }
        let syms = if probe_ty == SqlType::SYMBOL && eff.symbols != 0 {
            unsafe { Symbols::at(eff.symbols) }?
        } else {
            None
        };
        let ProbeScratch { readers, utf8_buf, words, hashes, .. } = scratch;
        let (vec, errors) = (readers[0].vector(), readers[0].errors());
        if vec.is_scalar() {
            let mut bit = [0u64; 1];
            let mut b_sink = BitSink { out_bits: &mut bit, passed: 0 };
            let ctx = ProbeCtx { data, pass_null, sink: &mut b_sink, words, hashes };
            probe_typed_vector(tier, ctx, filter_ty, probe_ty, vec, syms, 1, utf8_buf)?;
            if (bit[0] & 1) != 0 {
                return emit_all(active_count, input_selection, out_selection);
            }
            let mut count = 0;
            for e in errors {
                let r = e.row as usize;
                if r < active_count {
                    out_selection[count] = match input_selection {
                        Some(s) => s[r],
                        None => r as u32,
                    };
                    count += 1;
                }
            }
            return Ok(count);
        }
        let mut out_list = RowList::new(out_selection);
        let mut sink = RowSink {
            errors,
            err_cur: 0,
            input_selection,
            out: &mut out_list,
        };
        let ctx = ProbeCtx { data, pass_null, sink: &mut sink, words, hashes };
        probe_typed_vector(
            tier,
            ctx,
            filter_ty,
            probe_ty,
            vec,
            syms,
            active_count,
            utf8_buf,
        )?;
        Ok(out_list.count())
    }
}

// =============================================================================
// Core SIMD Bloom evaluators & native-width slice probers
// =============================================================================

#[inline(always)]
fn hash_u64_slice_direct(src: &[u64], hashes: &mut [u64; CHUNK]) {
    let (src_chunks, src_tail) = src.as_chunks::<8>();
    for (dst, ch) in hashes[..src.len()]
        .as_chunks_mut::<8>()
        .0
        .iter_mut()
        .zip(src_chunks)
    {
        *dst = hash_lanes(ch);
    }
    let tb = src_chunks.len() * 8;
    for (i, &w) in src_tail.iter().enumerate() {
        hashes[tb + i] = hash_word(w);
    }
}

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
    fn as_u64_slice(s: &[Self]) -> Option<&[u64]> {
        Some(unsafe { slice::from_raw_parts(s.as_ptr() as *const u64, s.len()) })
    }
}
impl BloomKey for f64 {
    #[inline(always)]
    fn to_u64(self) -> u64 {
        self.to_bits()
    }
    #[inline(always)]
    fn as_u64_slice(s: &[Self]) -> Option<&[u64]> {
        Some(unsafe { slice::from_raw_parts(s.as_ptr() as *const u64, s.len()) })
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

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn emit_bloom_masks<S: Simd, M: MaskSink>(
    simd: S,
    bloom: &WordBloom,
    hashes: &[u64],
    in_range: &[u64; 4],
    null_mask: &[u64; 4],
    n_words: usize,
    chunk_len: usize,
    base: usize,
    sink: &mut M,
    sparse: Option<(&[u16; 32], usize)>,
) {
    if let Some((packed_pos, k)) = sparse {
        let (mut rem, mut bm) = (bloom.probe_word(&hashes[..k], k), [0u64; 4]);
        while rem != 0 {
            let pos = packed_pos[rem.trailing_zeros() as usize] as usize;
            rem &= rem - 1;
            bm[pos >> 6] |= 1u64 << (pos & 63);
        }
        for w in 0..n_words {
            sink.emit(
                simd,
                (bm[w] & in_range[w]) | null_mask[w],
                base + w * WORD,
                WORD.min(chunk_len - w * WORD),
            );
        }
        return;
    }
    for w in 0..n_words {
        let (w_off, w_len) = (w * WORD, WORD.min(chunk_len - w * WORD));
        let m = if in_range[w] == 0 {
            null_mask[w]
        } else {
            (bloom.probe_word(&hashes[w_off..chunk_len], w_len) & in_range[w]) | null_mask[w]
        };
        sink.emit(simd, m, base + w_off, w_len);
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn eval_prehashed_bloom<S: Simd, M: MaskSink>(
    simd: S,
    bloom: &WordBloom,
    hashes: &[u64],
    in_range: &[u64; 4],
    null_mask: &[u64; 4],
    chunk_len: usize,
    base: usize,
    sink: &mut M,
) {
    let n_words = chunk_len.div_ceil(WORD);
    let total_cand: u32 = in_range[..n_words].iter().map(|ir| ir.count_ones()).sum();
    if total_cand == 0 {
        for (w, &nm) in null_mask[..n_words].iter().enumerate() {
            sink.emit(simd, nm, base + w * WORD, WORD.min(chunk_len - w * WORD));
        }
        return;
    }
    let sparse_limit = if bloom.needs_prefetch() {
        8 * n_words
    } else {
        4 * n_words
    };
    if (total_cand as usize) <= sparse_limit {
        let (mut ph, mut pp, mut k) = ([0u64; 32], [0u16; 32], 0usize);
        for (w, &ir) in in_range[..n_words].iter().enumerate() {
            let (mut rem, w_off) = (ir, w * WORD);
            while rem != 0 {
                let idx = w_off + rem.trailing_zeros() as usize;
                rem &= rem - 1;
                // SAFETY: `idx < chunk_len <= hashes.len()` and `k < total_cand <= 32`.
                unsafe {
                    *ph.get_unchecked_mut(k) = *hashes.get_unchecked(idx);
                    *pp.get_unchecked_mut(k) = idx as u16;
                }
                k += 1;
            }
        }
        emit_bloom_masks(
            simd,
            bloom,
            &ph,
            in_range,
            null_mask,
            n_words,
            chunk_len,
            base,
            sink,
            Some((&pp, k)),
        );
        return;
    }
    emit_bloom_masks(
        simd, bloom, hashes, in_range, null_mask, n_words, chunk_len, base, sink, None,
    );
}

macro_rules! probe_int_core {
    ($simd:expr, $ctx:expr, $values:expr, $bounds:expr, $null_u:expr, $unsigned:ty, $vec:ty, $lanes:literal, $bitset_fn:ident $(, $bs_null:expr)?) => {{
        let (mut ctx, total) = ($ctx, $values.len());
        if ctx.data.has_non_null && ctx.data.exact_bitset.is_active() {
            if let Some(reg) = ctx.data.exact_bitset.reg_bitset::<S>() {
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let m = ctx.data.exact_bitset.$bitset_fn($simd, Some(&reg), &$values[base..base + len], $($bs_null,)? ctx.pass_null);
                    ctx.sink.emit($simd, m, base, len);
                    base += len;
                }
            } else {
                let mut base = 0;
                while base < total {
                    let len = WORD.min(total - base);
                    let m = ctx.data.exact_bitset.$bitset_fn($simd, None, &$values[base..base + len], $($bs_null,)? ctx.pass_null);
                    ctx.sink.emit($simd, m, base, len);
                    base += len;
                }
            }
            return;
        }
        let Some((u_min, u_span, null_check, exclude_null)) = $bounds else {
            let mut base = 0;
            while base < total {
                let (len, mut m) = (WORD.min(total - base), 0u64);
                if let Some(su) = $null_u {
                    // SAFETY: `$values` and `$unsigned` share layout.
                    let u = unsafe { slice::from_raw_parts($values.as_ptr().add(base) as *const $unsigned, len) };
                    if len == WORD {
                        let vn = <$vec>::splat(su);
                        for (i, ch) in u.as_chunks::<$lanes>().0.iter().enumerate() { m |= <$vec>::from_array(*ch).simd_eq(vn).to_bitmask() << (i * $lanes); }
                    } else {
                        for (i, &vu) in u.iter().enumerate() { m |= ((vu == su) as u64) << i; }
                    }
                }
                ctx.sink.emit($simd, m, base, len);
                base += len;
            }
            return;
        };
        let (use_bloom, pass_null) = (ctx.data.bloom.is_active(), ctx.pass_null);
        let (vmin, vspan) = (<$vec>::splat(u_min), <$vec>::splat(u_span));
        let mut base = 0;
        while base < total {
            let chunk_len = if use_bloom { CHUNK } else { WORD }.min(total - base);
            let n_words = chunk_len.div_ceil(WORD);
            let (mut in_range, mut null_mask) = ([0u64; 4], [0u64; 4]);
            for w in 0..n_words {
                let (w_off, w_len) = (w * WORD, WORD.min(chunk_len - w * WORD));
                // SAFETY: `$values` and `$unsigned` share layout.
                let u = unsafe { slice::from_raw_parts($values.as_ptr().add(base + w_off) as *const $unsigned, w_len) };
                let (mut ir, mut nm) = (0u64, 0u64);
                if w_len == WORD {
                    if let Some(su) = null_check {
                        let vnull = <$vec>::splat(su);
                        for (i, ch) in u.as_chunks::<$lanes>().0.iter().enumerate() {
                            let vu = <$vec>::from_array(*ch);
                            let is_n = vu.simd_eq(vnull);
                            let mut ok = (vu - vmin).simd_le(vspan);
                            if exclude_null { ok &= !is_n; }
                            if pass_null { nm |= is_n.to_bitmask() << (i * $lanes); }
                            ir |= ok.to_bitmask() << (i * $lanes);
                        }
                    } else {
                        for (i, ch) in u.as_chunks::<$lanes>().0.iter().enumerate() {
                            ir |= (<$vec>::from_array(*ch) - vmin).simd_le(vspan).to_bitmask() << (i * $lanes);
                        }
                    }
                } else {
                    for (i, &vu) in u.iter().enumerate() {
                        if null_check == Some(vu) { if pass_null { nm |= 1u64 << i; } }
                        else if vu.wrapping_sub(u_min) <= u_span { ir |= 1u64 << i; }
                    }
                }
                (in_range[w], null_mask[w]) = (ir, nm);
            }
            if use_bloom { ctx.eval_bloom_raw($simd, &$values[base..base + chunk_len], &in_range, &null_mask, base); }
            else { ctx.sink.emit($simd, in_range[0] | null_mask[0], base, chunk_len); }
            base += chunk_len;
        }
    }};
}

macro_rules! impl_int_probe {
    (signed, $task:ident, $signed:ty, $unsigned:ty, $vec:ty, $lanes:literal, $bitset_fn:ident) => {
        struct $task<'a, M: MaskSink>(ProbeCtx<'a, M>, &'a [$signed], Option<$signed>);
        impl<M: MaskSink> SimdTask for $task<'_, M> {
            type Output = ();
            #[inline(always)]
            fn run<S: Simd>(self, simd: S) {
                let Self(ctx, values, null_sentinel) = self;
                let type_lo =
                    <$signed>::MIN as i64 + i64::from(null_sentinel == Some(<$signed>::MIN));
                let mut bounds = None;
                if ctx.data.has_non_null {
                    let (lo, hi) = match ctx.data.minmax {
                        MinMax::Signed64 { min, max } => {
                            (min.max(type_lo), max.min(<$signed>::MAX as i64))
                        }
                        _ => (type_lo, <$signed>::MAX as i64),
                    };
                    if lo <= hi {
                        let u_min = (lo as $signed) as $unsigned;
                        let u_span = ((hi as $signed) as $unsigned).wrapping_sub(u_min);
                        let (mut interior, mut null_check) = (false, None);
                        if let Some(s) = null_sentinel {
                            if (s as i64) >= lo && (s as i64) <= hi {
                                (interior, null_check) = (true, Some(s as $unsigned));
                            } else if ctx.pass_null {
                                null_check = Some(s as $unsigned);
                            }
                        }
                        bounds = Some((u_min, u_span, null_check, interior));
                    }
                }
                let null_u = match null_sentinel {
                    Some(s) if ctx.pass_null => Some(s as $unsigned),
                    _ => None,
                };
                probe_int_core!(
                    simd,
                    ctx,
                    values,
                    bounds,
                    null_u,
                    $unsigned,
                    $vec,
                    $lanes,
                    $bitset_fn,
                    null_sentinel
                );
            }
        }
    };
    (unsigned, $task:ident, $unsigned:ty, $vec:ty, $lanes:literal, $bitset_fn:ident) => {
        struct $task<'a, M: MaskSink>(ProbeCtx<'a, M>, &'a [$unsigned]);
        impl<M: MaskSink> SimdTask for $task<'_, M> {
            type Output = ();
            #[inline(always)]
            fn run<S: Simd>(self, simd: S) {
                let Self(ctx, values) = self;
                let mut bounds = None;
                if ctx.data.has_non_null {
                    let (lo, hi) = match ctx.data.minmax {
                        MinMax::Unsigned32 { min, max } => {
                            (min.max(1), max.min(<$unsigned>::MAX as u32))
                        }
                        _ => (1, <$unsigned>::MAX as u32),
                    };
                    if lo <= hi {
                        bounds = Some((
                            lo as $unsigned,
                            (hi - lo) as $unsigned,
                            ctx.pass_null.then_some(0 as $unsigned),
                            false,
                        ));
                    }
                }
                let null_u = if ctx.pass_null {
                    Some(0 as $unsigned)
                } else {
                    None
                };
                probe_int_core!(
                    simd, ctx, values, bounds, null_u, $unsigned, $vec, $lanes, $bitset_fn
                );
            }
        }
    };
}

macro_rules! impl_float_probe {
    ($task:ident, $float:ty, $vec:ty, $mask_ty:ty, $lanes:literal) => {
        struct $task<'a, M: MaskSink>(ProbeCtx<'a, M>, &'a [$float]);
        impl<M: MaskSink> SimdTask for $task<'_, M> {
            type Output = ();
            #[inline(always)]
            fn run<S: Simd>(self, simd: S) {
                let Self(mut ctx, values) = self;
                let (total, use_bloom, pass_null, has_nn) = (
                    values.len(),
                    ctx.data.bloom.is_active(),
                    ctx.pass_null,
                    ctx.data.has_non_null,
                );
                let (fmin, fmax, has_fin, has_ni, has_pi) = if !has_nn {
                    (0.0, 0.0, false, false, false)
                } else {
                    match ctx.data.minmax {
                        MinMax::Float64 {
                            min,
                            max,
                            has_finite,
                            has_neg_inf,
                            has_pos_inf,
                        } => (
                            min as $float,
                            max as $float,
                            has_finite,
                            has_neg_inf,
                            has_pos_inf,
                        ),
                        _ => (<$float>::MIN, <$float>::MAX, true, true, true),
                    }
                };
                let (vmin, vmax, vni, vpi) = (
                    <$vec>::splat(fmin),
                    <$vec>::splat(fmax),
                    <$vec>::splat(<$float>::NEG_INFINITY),
                    <$vec>::splat(<$float>::INFINITY),
                );
                let mut base = 0;
                while base < total {
                    let chunk_len = if use_bloom { CHUNK } else { WORD }.min(total - base);
                    let n_words = chunk_len.div_ceil(WORD);
                    let (mut in_range, mut null_mask) = ([0u64; 4], [0u64; 4]);
                    for w in 0..n_words {
                        let (w_off, w_len) = (w * WORD, WORD.min(chunk_len - w * WORD));
                        let sl = &values[base + w_off..base + w_off + w_len];
                        let (mut ir, mut nm) = (0u64, 0u64);
                        if w_len == WORD {
                            for (i, ch) in sl.as_chunks::<$lanes>().0.iter().enumerate() {
                                let vf = <$vec>::from_array(*ch);
                                if pass_null {
                                    nm |= vf.is_nan().to_bitmask() << (i * $lanes);
                                }
                                let mut ok = <$mask_ty>::splat(false);
                                if has_fin {
                                    ok |= vf.simd_ge(vmin) & vf.simd_le(vmax);
                                }
                                if has_ni {
                                    ok |= vf.simd_eq(vni);
                                }
                                if has_pi {
                                    ok |= vf.simd_eq(vpi);
                                }
                                ir |= ok.to_bitmask() << (i * $lanes);
                            }
                        } else {
                            for (i, &f) in sl.iter().enumerate() {
                                if f.is_nan() {
                                    if pass_null {
                                        nm |= 1u64 << i;
                                    }
                                } else if has_nn && ctx.data.minmax.contains_float64(f as f64) {
                                    ir |= 1u64 << i;
                                }
                            }
                        }
                        (in_range[w], null_mask[w]) = (ir, nm);
                    }
                    if use_bloom {
                        ctx.eval_bloom_raw(
                            simd,
                            &values[base..base + chunk_len],
                            &in_range,
                            &null_mask,
                            base,
                        );
                    } else {
                        ctx.sink
                            .emit(simd, in_range[0] | null_mask[0], base, chunk_len);
                    }
                    base += chunk_len;
                }
            }
        }
    };
}

impl_int_probe!(
    signed,
    SliceTaskI64,
    i64,
    u64,
    u64x8,
    8,
    probe_i64_word_simd
);
impl_int_probe!(
    signed,
    SliceTaskI32,
    i32,
    u32,
    u32x16,
    16,
    probe_i32_word_simd
);
impl_int_probe!(
    signed,
    SliceTaskI16,
    i16,
    u16,
    u16x32,
    32,
    probe_i16_word_simd
);
impl_int_probe!(signed, SliceTaskI8, i8, u8, u8x64, 64, probe_i8_word_simd);
impl_int_probe!(unsigned, SliceTaskU32, u32, u32x16, 16, probe_u32_word_simd);
impl_int_probe!(unsigned, SliceTaskU16, u16, u16x32, 32, probe_u16_word_simd);
impl_float_probe!(SliceTaskF32, f32, f32x16, mask32x16, 16);
impl_float_probe!(SliceTaskF64, f64, f64x8, mask64x8, 8);

struct SliceTaskCrossTs<'a, M: MaskSink>(ProbeCtx<'a, M>, &'a [i64], bool);
impl<M: MaskSink> SimdTask for SliceTaskCrossTs<'_, M> {
    type Output = ();
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self(mut ctx, values, probe_is_nano) = self;
        let (has_nn, pass_null) = (ctx.data.has_non_null, ctx.pass_null);
        let use_bs = has_nn && ctx.data.exact_bitset.is_active();
        let use_bl = !use_bs && has_nn && ctx.data.bloom.is_active();
        let reg = if use_bs {
            ctx.data.exact_bitset.reg_bitset::<S>()
        } else {
            None
        };
        let (mm_lo, mm_hi) = match ctx.data.minmax {
            MinMax::Signed64 { min, max } if has_nn => (min, max),
            _ => (i64::MIN + 1, i64::MAX),
        };
        let (u_min, u_span) = (mm_lo as u64, (mm_hi as u64).wrapping_sub(mm_lo as u64));
        let (vnull, vinv, v7, vzero) = (
            i64x8::splat(nulls::LONG),
            i64x8::splat(INV_125),
            i64x8::splat(7),
            i64x8::splat(0),
        );
        let (vmin_m, vmax_m, vk, vneg_max) = (
            i64x8::splat(MIN_MICRO_FOR_NANO),
            i64x8::splat(MAX_MICRO_FOR_NANO),
            i64x8::splat(1_000),
            i64x8::splat(-MAX_MICRO_FOR_NANO),
        );
        let (vumin, vuspan, mut conv_buf, mut base) =
            (u64x8::splat(u_min), u64x8::splat(u_span), [0i64; CHUNK], 0);
        while base < values.len() {
            let chunk_len = if use_bl { CHUNK } else { WORD }.min(values.len() - base);
            let n_words = chunk_len.div_ceil(WORD);
            let (mut in_range, mut null_mask) = ([0u64; 4], [0u64; 4]);
            for w in 0..n_words {
                let (w_off, w_len) = (w * WORD, WORD.min(chunk_len - w * WORD));
                let (src, dst) = (
                    &values[base + w_off..base + w_off + w_len],
                    &mut conv_buf[w_off..w_off + w_len],
                );
                let (mut ir, mut nm) = (0u64, 0u64);
                if w_len == WORD {
                    for (i, (sc, dc)) in src
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .zip(dst.as_chunks_mut::<8>().0)
                        .enumerate()
                    {
                        let v = i64x8::from_array(*sc);
                        let is_n = v.simd_eq(vnull);
                        if pass_null {
                            nm |= is_n.to_bitmask() << (i * 8);
                        }
                        let (conv, valid) = if probe_is_nano {
                            let m = (v >> 3) * vinv;
                            (
                                m,
                                (v & v7).simd_eq(vzero)
                                    & m.simd_ge(vneg_max)
                                    & m.simd_le(vmax_m)
                                    & !is_n,
                            )
                        } else {
                            (v * vk, v.simd_ge(vmin_m) & v.simd_le(vmax_m) & !is_n)
                        };
                        *dc = valid.select(conv, vnull).to_array();
                        if has_nn {
                            ir |= (valid & (conv.cast::<u64>() - vumin).simd_le(vuspan))
                                .to_bitmask()
                                << (i * 8);
                        }
                    }
                } else {
                    for (i, (&v, d)) in src.iter().zip(dst.iter_mut()).enumerate() {
                        if v == nulls::LONG {
                            *d = nulls::LONG;
                            if pass_null {
                                nm |= 1u64 << i;
                            }
                        } else if let Some(c) = if probe_is_nano {
                            nano_to_exact_micro(v)
                        } else {
                            micro_to_exact_nano(v)
                        } {
                            *d = c;
                            if has_nn && (c as u64).wrapping_sub(u_min) <= u_span {
                                ir |= 1u64 << i;
                            }
                        } else {
                            *d = nulls::LONG;
                        }
                    }
                }
                (in_range[w], null_mask[w]) = (ir, nm);
            }
            if use_bs {
                let m = if in_range[0] == 0 {
                    null_mask[0]
                } else {
                    (ctx.data.exact_bitset.probe_i64_word_simd(
                        simd,
                        reg.as_ref(),
                        &conv_buf[..chunk_len],
                        Some(nulls::LONG),
                        false,
                    ) & in_range[0])
                        | null_mask[0]
                };
                ctx.sink.emit(simd, m, base, chunk_len);
            } else if use_bl {
                ctx.eval_bloom_raw(simd, &conv_buf[..chunk_len], &in_range, &null_mask, base);
            } else {
                ctx.sink
                    .emit(simd, in_range[0] | null_mask[0], base, chunk_len);
            }
            base += chunk_len;
        }
    }
}

/// Vectorized 8-wide 128-bit probe (`UUID`, `DECIMAL128`, `LONG128`, `INTERVAL`).
struct ProbePair128Task<'a, M: MaskSink>(ProbeCtx<'a, M>, SqlType, &'a [u8], usize);
impl<M: MaskSink> SimdTask for ProbePair128Task<'_, M> {
    type Output = ();
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self(mut ctx, probe_ty, bytes, total) = self;
        let (has_nn, pass_null, tag) = (ctx.data.has_non_null, ctx.pass_null, probe_ty.tag());
        let use_bl = has_nn && ctx.data.bloom.is_active();
        let (vseed, vnull_min, vzero) = (
            u64x8::splat(COLUMNS_SEED),
            u64x8::splat(i64::MIN as u64),
            u64x8::splat(0),
        );
        let dec_mm = match ctx.data.minmax {
            MinMax::Signed128 { min, max } if tag == tag::DECIMAL128 && has_nn => {
                Some((i128_to_decimal128(min), i128_to_decimal128(max)))
            }
            _ => None,
        };
        let uuid_mm = match ctx.data.minmax {
            MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo }
                if matches!(tag, tag::UUID | tag::LONG128) && has_nn =>
            {
                Some((min_hi, min_lo, max_hi, max_lo))
            }
            _ => None,
        };
        let (ptr, mut base) = (bytes.as_ptr(), 0);
        while base < total {
            let chunk_len = if use_bl { CHUNK } else { WORD }.min(total - base);
            let (mut cand, mut nulls) = ([0u64; 4], [0u64; 4]);
            let full_words = chunk_len / WORD;
            macro_rules! scan_words {
                ($is_dec:expr, |$w0:ident, $w1:ident, $is_n:ident| $ok_expr:expr) => {
                    for w in 0..full_words {
                        let (mut cw, mut nw) = (0u64, 0u64);
                        for sub in 0..8 {
                            let idx = w * 8 + sub;
                            // SAFETY: `base + (idx + 1) * 8 <= total` (`bytes` holds `total * 16` bytes).
                            let [low, high] = unsafe {
                                (ptr.add((base + idx * 8) * 16) as *const [u64x8; 2])
                                    .read_unaligned()
                            };
                            let ($w0, $w1) = low.deinterleave(high);
                            let $is_n = if $is_dec {
                                $w0.simd_eq(vnull_min) & $w1.simd_eq(vzero)
                            } else {
                                $w0.simd_eq(vnull_min) & $w1.simd_eq(vnull_min)
                            };
                            let ok = $ok_expr;
                            cw |= ok.to_bitmask() << (sub * 8);
                            if pass_null {
                                nw |= $is_n.to_bitmask() << (sub * 8);
                            }
                            if use_bl {
                                let h = finish_hashes::<8>(fold_words::<8>(
                                    fold_words::<8>(vseed, $w0),
                                    $w1,
                                ));
                                ctx.hashes[idx * 8..idx * 8 + 8].copy_from_slice(&h.to_array());
                            }
                        }
                        (cand[w], nulls[w]) = (cw, nw);
                    }
                };
            }
            if !has_nn {
                scan_words!(tag == tag::DECIMAL128, |_w0, _w1, _is_n| mask64x8::splat(
                    false
                ));
            } else if let Some((mn, mx)) = dec_mm {
                let (mnh, mnl, mxh, mxl) = (
                    i64x8::splat(mn[0] as i64),
                    u64x8::splat(mn[1]),
                    i64x8::splat(mx[0] as i64),
                    u64x8::splat(mx[1]),
                );
                scan_words!(true, |w0, w1, is_n| {
                    let hs = w0.cast::<i64>();
                    !is_n
                        & (hs.simd_gt(mnh) | (hs.simd_eq(mnh) & w1.simd_ge(mnl)))
                        & (hs.simd_lt(mxh) | (hs.simd_eq(mxh) & w1.simd_le(mxl)))
                });
            } else if let Some((mnh, mnl, mxh, mxl)) = uuid_mm {
                let (vmnh, vmnl, vmxh, vmxl) = (
                    u64x8::splat(mnh),
                    u64x8::splat(mnl),
                    u64x8::splat(mxh),
                    u64x8::splat(mxl),
                );
                scan_words!(false, |w0, w1, is_n| {
                    !is_n
                        & (w1.simd_gt(vmnh) | (w1.simd_eq(vmnh) & w0.simd_ge(vmnl)))
                        & (w1.simd_lt(vmxh) | (w1.simd_eq(vmxh) & w0.simd_le(vmxl)))
                });
            } else {
                scan_words!(tag == tag::DECIMAL128, |_w0, _w1, is_n| !is_n);
            }
            for row in full_words * WORD..chunk_len {
                // SAFETY: `base + row < total`.
                let w = unsafe { (ptr.add((base + row) * 16) as *const [u64; 2]).read_unaligned() };
                let bit = 1u64 << (row & 63);
                if if tag == tag::DECIMAL128 {
                    decimal128_to_i128(w) == i128::MIN
                } else {
                    is_uuid_null(w)
                } {
                    if pass_null {
                        nulls[row >> 6] |= bit;
                    }
                } else if has_nn {
                    let in_r = match ctx.data.minmax {
                        MinMax::Signed128 { min, max } if tag == tag::DECIMAL128 => {
                            (min..=max).contains(&decimal128_to_i128(w))
                        }
                        MinMax::Unsigned128 { min_hi, min_lo, max_hi, max_lo }
                            if matches!(tag, tag::UUID | tag::LONG128) =>
                        {
                            (w[1], w[0]) >= (min_hi, min_lo) && (w[1], w[0]) <= (max_hi, max_lo)
                        }
                        _ => true,
                    };
                    if in_r {
                        cand[row >> 6] |= bit;
                        if use_bl {
                            ctx.hashes[row] = hash_pair_words(w);
                        }
                    }
                }
            }
            if use_bl {
                ctx.eval_bloom_prehashed(simd, &cand, &nulls, chunk_len, base);
            } else {
                ctx.sink.emit(simd, cand[0] | nulls[0], base, chunk_len);
            }
            base += chunk_len;
        }
    }
}

/// Vectorized `VARCHAR`/`VARCHAR_SLICE` probe routed through `key_columns::hash_utf8_chunk`.
struct ProbeVarcharTask<'a, M: MaskSink>(ProbeCtx<'a, M>, &'a [View]);
impl<M: MaskSink> SimdTask for ProbeVarcharTask<'_, M> {
    type Output = ();
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self(mut ctx, views) = self;
        let (has_nn, pass_null) = (ctx.data.has_non_null, ctx.pass_null);
        if has_nn && ctx.data.bloom.is_active() {
            let mut base = 0;
            while base < views.len() {
                let chunk_len = CHUNK.min(views.len() - base);
                let n_words = chunk_len.div_ceil(WORD);
                // SAFETY: `views` came from `ColumnReader::load`.
                let nm = unsafe { hash_utf8_chunk(&views[base..base + chunk_len], ctx.hashes) };
                let (mut cand, mut nulls) = ([0u64; 4], [0u64; 4]);
                for w in 0..n_words {
                    let valid = first_rows(WORD.min(chunk_len - w * WORD));
                    cand[w] = !nm[w] & valid;
                    if pass_null {
                        nulls[w] = nm[w] & valid;
                    }
                }
                ctx.eval_bloom_prehashed(simd, &cand, &nulls, chunk_len, base);
                base += chunk_len;
            }
            return;
        }
        let use_ex = ctx.data.exact_values.is_valid() && ctx.data.exact_values.count() > 0;
        let mut base = 0;
        while base < views.len() {
            let (len, mut m) = (WORD.min(views.len() - base), 0u64);
            for (i, &v) in views[base..base + len].iter().enumerate() {
                let hit = if v.is_null() {
                    pass_null
                } else if !has_nn {
                    false
                } else {
                    let b = unsafe { v.bytes(SqlType::VARCHAR) };
                    if use_ex {
                        ctx.data.exact_values.contains_utf8(b)
                    } else {
                        ctx.data.minmax.contains_utf8(b)
                    }
                };
                m |= (hit as u64) << i;
            }
            ctx.sink.emit(simd, m, base, len);
            base += len;
        }
    }
}

/// Unified prober for cold/wide types: `BOOLEAN`, `DECIMAL256`, `LONG256`, `STRING`, `BINARY`, `ARRAY`, `NULL`.
struct ProbeOtherTask<'a, M: MaskSink>(
    ProbeCtx<'a, M>,
    SqlType,
    &'a [u8],
    usize,
    Option<&'a mut AcVec<u8>>,
);
impl<M: MaskSink> SimdTask for ProbeOtherTask<'_, M> {
    type Output = KernelResult<()>;
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self(mut ctx, ty, bytes, total, mut utf8_buf) = self;
        let (has_nn, pass_null) = (ctx.data.has_non_null, ctx.pass_null);
        if matches!(ty.tag(), tag::BOOLEAN | tag::NULL) {
            let (pf, pt) = if ty.tag() == tag::NULL {
                (pass_null, pass_null)
            } else {
                (
                    probe_single_i64_scalar(ctx.data, 0),
                    probe_single_i64_scalar(ctx.data, 1),
                )
            };
            for base in (0..total).step_by(WORD) {
                let len = WORD.min(total - base);
                let m = match (pf, pt) {
                    (true, true) => first_rows(len),
                    (false, false) => 0,
                    _ => {
                        let nz = bytes[base..base + len]
                            .iter()
                            .enumerate()
                            .fold(0u64, |acc, (i, &b)| acc | (((b != 0) as u64) << i));
                        if pt {
                            nz
                        } else {
                            !nz & first_rows(len)
                        }
                    }
                };
                ctx.sink.emit(simd, m, base, len);
            }
            return Ok(());
        }
        let use_bl = has_nn && ctx.data.bloom.is_active();
        let use_ex =
            !use_bl && ctx.data.exact_values.is_valid() && ctx.data.exact_values.count() > 0;
        let (ptr, mut base) = (bytes.as_ptr(), 0);
        while base < total {
            let chunk_len = if use_bl { CHUNK } else { WORD }.min(total - base);
            let (mut cand, mut nulls) = ([0u64; 4], [0u64; 4]);
            match ty.tag() {
                tag::DECIMAL256 | tag::LONG256 => {
                    let is_dec = ty.tag() == tag::DECIMAL256;
                    for idx in 0..chunk_len {
                        let w = unsafe {
                            (ptr.add((base + idx) * 32) as *const [u64; 4]).read_unaligned()
                        };
                        let bit = 1u64 << (idx & 63);
                        if if is_dec {
                            is_decimal256_null(w)
                        } else {
                            is_long256_null(w)
                        } {
                            if pass_null {
                                nulls[idx >> 6] |= bit;
                            }
                        } else if has_nn
                            && !matches!(ctx.data.minmax, MinMax::Signed256 { min, max } if is_dec && (cmp_decimal256(w, min) == Ordering::Less || cmp_decimal256(w, max) == Ordering::Greater))
                        {
                            cand[idx >> 6] |= bit;
                            if use_bl {
                                ctx.hashes[idx] = hash_quad_words(w);
                            }
                        }
                    }
                }
                tag::STRING => {
                    let Some(buf) = utf8_buf.as_deref_mut() else {
                        return Ok(());
                    };
                    for idx in 0..chunk_len {
                        let view = unsafe {
                            (ptr.add((base + idx) * size_of::<View>()) as *const View)
                                .read_unaligned()
                        };
                        let bit = 1u64 << (idx & 63);
                        if view.is_null() {
                            if pass_null {
                                nulls[idx >> 6] |= bit;
                            }
                        } else if has_nn {
                            utf16_bytes_to_canonical_utf8(
                                Utf16::bytes(unsafe { view.units::<Utf16>() }),
                                buf,
                            )?;
                            if use_bl {
                                ctx.hashes[idx] = hash_utf8(buf);
                                cand[idx >> 6] |= bit;
                            } else if if use_ex {
                                ctx.data.exact_values.contains_utf8(buf)
                            } else {
                                ctx.data.minmax.contains_utf8(buf)
                            } {
                                cand[idx >> 6] |= bit;
                            }
                        }
                    }
                }
                tag::BINARY | tag::ARRAY => {
                    let is_arr = ty.tag() == tag::ARRAY;
                    for idx in 0..chunk_len {
                        let v = unsafe {
                            (ptr.add((base + idx) * size_of::<View>()) as *const View)
                                .read_unaligned()
                        };
                        let bit = 1u64 << (idx & 63);
                        if v.is_null() {
                            if pass_null {
                                nulls[idx >> 6] |= bit;
                            }
                        } else if has_nn {
                            cand[idx >> 6] |= bit;
                            if use_bl {
                                ctx.hashes[idx] = if is_arr {
                                    unsafe { hash_array(v, ty) }
                                } else {
                                    hash_var(unsafe { v.bytes(SqlType::BINARY) })
                                };
                            }
                        }
                    }
                }
                _ => {}
            }
            if use_bl {
                ctx.eval_bloom_prehashed(simd, &cand, &nulls, chunk_len, base);
            } else {
                ctx.sink.emit(simd, cand[0] | nulls[0], base, chunk_len);
            }
            base += chunk_len;
        }
        Ok(())
    }
}

unsafe fn probe_typed_raw_slice<M: MaskSink>(
    tier: Tier,
    ctx: ProbeCtx<'_, M>,
    filter_ty: SqlType,
    probe_ty: SqlType,
    ptr: *const u8,
    len: usize,
) -> bool {
    macro_rules! sl {
        ($t:ty) => {
            unsafe { slice::from_raw_parts(ptr as *const $t, len) }
        };
    }
    match probe_ty.tag() {
        tag::BYTE => dispatch(
            tier,
            SliceTaskI8(ProbeCtx { pass_null: false, ..ctx }, sl!(i8), None),
        ),
        tag::SHORT => dispatch(
            tier,
            SliceTaskI16(ProbeCtx { pass_null: false, ..ctx }, sl!(i16), None),
        ),
        tag::DECIMAL8 => dispatch(tier, SliceTaskI8(ctx, sl!(i8), Some(i8::MIN))),
        tag::DECIMAL16 => dispatch(tier, SliceTaskI16(ctx, sl!(i16), Some(i16::MIN))),
        tag::INT | tag::DECIMAL32 => dispatch(tier, SliceTaskI32(ctx, sl!(i32), Some(nulls::INT))),
        tag::LONG | tag::DATE | tag::DECIMAL64 => {
            dispatch(tier, SliceTaskI64(ctx, sl!(i64), Some(nulls::LONG)))
        }
        tag::TIMESTAMP if probe_ty == filter_ty => {
            dispatch(tier, SliceTaskI64(ctx, sl!(i64), Some(nulls::LONG)))
        }
        tag::TIMESTAMP => dispatch(
            tier,
            SliceTaskCrossTs(ctx, sl!(i64), probe_ty == SqlType::TIMESTAMP_NANO),
        ),
        tag::CHAR => dispatch(tier, SliceTaskU16(ctx, sl!(u16))),
        tag::IPV4 => dispatch(tier, SliceTaskU32(ctx, sl!(u32))),
        tag::FLOAT => dispatch(tier, SliceTaskF32(ctx, sl!(f32))),
        tag::DOUBLE => dispatch(tier, SliceTaskF64(ctx, sl!(f64))),
        tag::GEOBYTE => dispatch(tier, SliceTaskI8(ctx, sl!(i8), Some(-1))),
        tag::GEOSHORT => dispatch(tier, SliceTaskI16(ctx, sl!(i16), Some(-1))),
        tag::GEOINT => dispatch(tier, SliceTaskI32(ctx, sl!(i32), Some(-1))),
        tag::GEOLONG => dispatch(tier, SliceTaskI64(ctx, sl!(i64), Some(-1))),
        tag::DECIMAL128 | tag::UUID | tag::LONG128 | tag::INTERVAL => dispatch(
            tier,
            ProbePair128Task(
                ctx,
                probe_ty,
                unsafe { slice::from_raw_parts(ptr, len * 16) },
                len,
            ),
        ),
        tag::BOOLEAN => {
            let _ = dispatch(
                tier,
                ProbeOtherTask(
                    ctx,
                    probe_ty,
                    unsafe { slice::from_raw_parts(ptr, len) },
                    len,
                    None,
                ),
            );
        }
        tag::DECIMAL256 | tag::LONG256 => {
            let _ = dispatch(
                tier,
                ProbeOtherTask(
                    ctx,
                    probe_ty,
                    unsafe { slice::from_raw_parts(ptr, len * 32) },
                    len,
                    None,
                ),
            );
        }
        _ => return false,
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn probe_typed_vector<M: MaskSink>(
    tier: Tier,
    ctx: ProbeCtx<'_, M>,
    filter_ty: SqlType,
    probe_ty: SqlType,
    vec: &Vector,
    probe_symbols: Option<Symbols>,
    rows: usize,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    match probe_ty.tag() {
        tag::SYMBOL => dispatch(
            tier,
            ProbeSymbolSliceTask(
                ctx.data,
                &vec.values::<i32>()?[..rows],
                probe_symbols,
                ctx.pass_null,
                ctx.sink,
                utf8_buf,
            ),
        ),
        tag::VARCHAR | tag::VARCHAR_SLICE => {
            dispatch(tier, ProbeVarcharTask(ctx, &vec.values::<View>()?[..rows]));
            Ok(())
        }
        tag::STRING | tag::BINARY | tag::ARRAY | tag::NULL => dispatch(
            tier,
            ProbeOtherTask(ctx, probe_ty, vec.bytes(), rows, Some(utf8_buf)),
        ),
        _ => {
            if !unsafe {
                probe_typed_raw_slice(tier, ctx, filter_ty, probe_ty, vec.bytes().as_ptr(), rows)
            } {
                return Err(KernelError::invalid(format!(
                    "unsupported probe key type {probe_ty}"
                )));
            }
            Ok(())
        }
    }
}

#[inline(always)]
fn probe_single_i64_scalar(data: &FilterData, v: i64) -> bool {
    if !data.has_non_null {
        return false;
    }
    if data.exact_bitset.is_active() {
        return data.exact_bitset.contains_raw(v as u64);
    }
    if let MinMax::Signed64 { min, max } = data.minmax {
        if v < min || v > max {
            return false;
        }
    }
    !data.bloom.is_active() || data.bloom.probe_hash(hash_word(v as u64))
}

// =============================================================================
// Cached `layout::DICT` single-key fast path & `SYMBOL` slice prober
// =============================================================================

#[allow(clippy::too_many_arguments)]
fn build_dict_cache(
    tier: Tier,
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    col_idx: u32,
    dict: &DictInput<'_>,
    pass_null: bool,
    out_bits: &mut [u64],
    words: &mut Words,
    hashes: &mut [u64; CHUNK],
) -> Option<usize> {
    let dict_len = dict.dict_len as usize;
    if dict_len == 0 {
        return Some(0);
    }
    let mut sink = BitSink { out_bits, passed: 0 };
    if probe_ty.tag() == tag::VARCHAR {
        let bloom_opt = data.bloom.is_active().then_some(&data.bloom);
        for base in (0..dict_len).step_by(WORD) {
            let (len, mut m) = (WORD.min(dict_len - base), 0u64);
            for i in 0..len {
                let Ok(view) = (unsafe { dict.view_of_entry((base + i) as u32, col_idx) }) else {
                    return None;
                };
                let hit = if view.is_null() {
                    pass_null
                } else if data.has_non_null {
                    match_utf8_bytes(
                        unsafe { view.bytes(SqlType::VARCHAR) },
                        &data.minmax,
                        &data.exact_values,
                        bloom_opt,
                    )
                } else {
                    false
                };
                m |= (hit as u64) << i;
            }
            sink.out_bits[base >> 6] = m;
            sink.passed += m.count_ones() as usize;
        }
        return Some(sink.passed);
    }
    let ctx = ProbeCtx { data, pass_null, sink: &mut sink, words, hashes };
    unsafe {
        probe_typed_raw_slice(
            tier,
            ctx,
            filter_ty,
            probe_ty,
            dict.aux as *const u8,
            dict_len,
        )
    }
    .then_some(sink.passed)
}

#[inline(always)]
fn eval_dict_codes_word(
    codes: &[i32],
    dict_len: u32,
    words: &[u64],
    all_miss: bool,
    all_hit: bool,
    pass_neg1: bool,
) -> Result<u64, (usize, i32)> {
    if codes.len() == WORD {
        let (vneg1, vlen, vzero, mut hits) = (
            i32x16::splat(-1),
            u32x16::splat(dict_len),
            u32x16::splat(0),
            0u64,
        );
        for (c_idx, ch) in codes.as_chunks::<16>().0.iter().enumerate() {
            let vi = i32x16::from_array(*ch);
            let vu = vi.cast::<u32>();
            let (is_neg1, in_b) = (vi.simd_eq(vneg1), vu.simd_lt(vlen));
            let bad = !(in_b | is_neg1);
            if bad.any() {
                let j = bad.to_bitmask().trailing_zeros() as usize;
                return Err((c_idx * 16 + j, ch[j]));
            }
            let mut h = if all_miss {
                0
            } else if all_hit {
                in_b.to_bitmask()
            } else {
                let ok_mask = in_b.to_bitmask();
                if ok_mask == 0 {
                    0
                } else {
                    unsafe {
                        lookup_chunk(
                            words.as_ptr(),
                            0,
                            in_b.select(vu, vzero).to_array(),
                            ok_mask,
                        )
                    }
                }
            };
            if pass_neg1 {
                h |= is_neg1.to_bitmask();
            }
            hits |= h << (c_idx * 16);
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
            let hit =
                !all_miss && (all_hit || ((words[code as usize >> 6] >> (code & 63)) & 1) != 0);
            hits |= (hit as u64) << i;
        } else {
            return Err((i, code));
        }
    }
    Ok(hits)
}

struct ProbeDictCodesTask<'a, 'o>(
    &'a DictInput<'a>,
    u32,
    usize,
    &'a DictCacheEntry,
    bool,
    Option<&'a [u32]>,
    &'a mut RowList<'o>,
);
impl SimdTask for ProbeDictCodesTask<'_, '_> {
    type Output = KernelResult<()>;
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self(dict, col_idx, active_count, slot, pass_neg1, input_selection, out) = self;
        if matches!(dict.mapping, Mapping::Empty | Mapping::Shared(_)) {
            return Ok(());
        }
        let (run_slice, mut buf, mut base) = (
            match dict.mapping {
                Mapping::Run { start, step: 1 } => Some((
                    start as usize,
                    dict.codes_slice(start as usize, active_count),
                )),
                _ => None,
            },
            [0i32; WORD],
            0,
        );
        while base < active_count {
            let len = WORD.min(active_count - base);
            let slice = if let Some((_, codes)) = run_slice {
                &codes[base..base + len]
            } else {
                for (i, s) in buf[..len].iter_mut().enumerate() {
                    *s = dict.code_at_physical(dict.mapping.physical(base + i));
                }
                &buf[..len]
            };
            let m = eval_dict_codes_word(
                slice,
                dict.dict_len,
                &slot.words,
                slot.all_miss,
                slot.all_hit,
                pass_neg1,
            )
            .map_err(|(l, b)| {
                DictInput::invalid_code(col_idx, dict.mapping.physical(base + l), b, dict.dict_len)
            })?;
            emit_word(simd, out, m, base, len, input_selection);
            base += len;
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn try_probe_single_dict_cached(
    filter: &RuntimeFilter,
    data: &FilterData,
    filter_ty: SqlType,
    probe_ty: SqlType,
    desc: &ColumnDesc,
    col_idx: u32,
    pass_null: bool,
    active_count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<Option<usize>> {
    let eff = match input_selection {
        Some(s) => unsafe { compose_desc_for_selection(desc, s, &mut scratch.composed) }?,
        None => *desc,
    };
    let dict = unsafe {
        DictInput::parse(
            &eff,
            col_idx,
            probe_ty,
            active_count,
            Sel::All(active_count),
        )
    }?;
    let pass_neg1 = if is_nullable_type(probe_ty) {
        pass_null
    } else {
        filter.passes_zero_value()
    };
    let key = DictCacheKey {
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
        let ProbeScratch { dict_cache, words, hashes, .. } = scratch;
        let slot = &mut dict_cache[idx];
        (slot.key, slot.all_miss, slot.all_hit) = (DictCacheKey::EMPTY, false, false);
        slot.words.clear();
        let dict_len = dict.dict_len as usize;
        if dict_len == 0 {
            (slot.all_miss, slot.key) = (true, key);
        } else {
            if slot.words.resize(dict_len.div_ceil(WORD), 0).is_err() {
                let _ = take_last_alloc_error();
                return Ok(None);
            }
            let Some(passed) = build_dict_cache(
                filter.tier,
                data,
                filter_ty,
                probe_ty,
                col_idx,
                &dict,
                pass_null,
                &mut slot.words,
                words,
                hashes,
            ) else {
                return Ok(None);
            };
            (slot.all_miss, slot.all_hit, slot.key) = (passed == 0, passed == dict_len, key);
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
        } else {
            !slot.all_miss
                && (slot.all_hit || ((slot.words[code as usize >> 6] >> (code & 63)) & 1) != 0)
        };
        return Ok(Some(if passes {
            emit_all(active_count, input_selection, out_selection)?
        } else {
            0
        }));
    }
    let mut out = RowList::new(out_selection);
    dispatch(
        filter.tier,
        ProbeDictCodesTask(
            &dict,
            col_idx,
            active_count,
            slot,
            pass_neg1,
            input_selection,
            &mut out,
        ),
    )?;
    Ok(Some(out.count()))
}

struct ProbeSymbolSliceTask<'a, M: MaskSink>(
    &'a FilterData,
    &'a [i32],
    Option<Symbols>,
    bool,
    &'a mut M,
    &'a mut AcVec<u8>,
);
impl<M: MaskSink> SimdTask for ProbeSymbolSliceTask<'_, M> {
    type Output = KernelResult<()>;
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self(data, keys, probe_symbols, pass_null, sink, utf8_buf) = self;
        let total = keys.len();
        macro_rules! emit_dense {
            ($words:expr, $bitset_count:expr, $probe_count:expr) => {{
                for base in (0..total).step_by(WORD) {
                    let len = WORD.min(total - base);
                    sink.emit(
                        simd,
                        ProbeSymbolCache::probe_dense_word(
                            $words,
                            $bitset_count,
                            $probe_count,
                            &keys[base..base + len],
                            pass_null,
                        ),
                        base,
                        len,
                    );
                }
                return Ok(());
            }};
        }
        let Some(symbols) = probe_symbols else {
            if pass_null || sink.has_errors() {
                for base in (0..total).step_by(WORD) {
                    let len = WORD.min(total - base);
                    sink.emit(simd, if pass_null { first_rows(len) } else { 0 }, base, len);
                }
            }
            return Ok(());
        };
        let bloom_opt = data.bloom.is_active().then_some(&data.bloom);
        if data.has_non_null {
            if let Some((seen_words, build_count)) =
                data.symbol_cache.same_dict_bitset(&symbols, pass_null)
            {
                emit_dense!(seen_words, build_count, symbols.count());
            }
            if let Some(cache) = unsafe {
                data.symbol_cache.get_or_build(
                    &symbols,
                    pass_null,
                    &data.minmax,
                    &data.exact_values,
                    bloom_opt,
                    utf8_buf,
                )?
            } {
                match &*cache {
                    ProbeSymbolCache::Dense { symbol_count, all_miss, words, .. } => {
                        if *all_miss && !pass_null && !sink.has_errors() {
                            return Ok(());
                        }
                        emit_dense!(
                            if *all_miss { &[] } else { words.as_slice() },
                            *symbol_count,
                            symbols.count()
                        );
                    }
                    ProbeSymbolCache::Lazy { symbol_count, entries, .. } => {
                        for base in (0..total).step_by(WORD) {
                            let len = WORD.min(total - base);
                            let m = unsafe {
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
                            };
                            sink.emit(simd, m, base, len);
                        }
                        return Ok(());
                    }
                }
            }
        } else if !pass_null && !sink.has_errors() {
            return Ok(());
        }
        let (sym_count, is_shared) = (symbols.count(), symbols.is_shared());
        for base in (0..total).step_by(WORD) {
            let (len, mut m) = (WORD.min(total - base), 0u64);
            for (i, &k) in keys[base..base + len].iter().enumerate() {
                let hit = if k < 0
                    || (k as u32) >= sym_count
                    || (is_shared && !unsafe { symbols.has_text(k) })
                {
                    pass_null
                } else {
                    let view = unsafe { symbols.text(k) }?;
                    if view.is_null() {
                        pass_null
                    } else if !data.has_non_null {
                        false
                    } else {
                        utf16_bytes_to_canonical_utf8(
                            Utf16::bytes(unsafe { view.units::<Utf16>() }),
                            utf8_buf,
                        )?;
                        match_utf8_bytes(utf8_buf, &data.minmax, &data.exact_values, bloom_opt)
                    }
                };
                m |= (hit as u64) << i;
            }
            sink.emit(simd, m, base, len);
        }
        Ok(())
    }
}

// =============================================================================
// Composite-key probing: cached `KeyReader` fast path + unified `fold_row_field` fallback
// =============================================================================

#[allow(clippy::too_many_arguments)]
unsafe fn probe_composite_key(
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
    for &c in key_columns {
        if columns[c as usize].layout == layout::DICT
            && SqlType::of(columns[c as usize].ty) == SqlType::SYMBOL
        {
            return Err(KernelError::invalid(format!(
                "column {c} has unsupported layout DICT for type SYMBOL"
            )));
        }
    }
    let can_use_kr = input_selection.is_none()
        && !keys.iter().any(|k| {
            matches!(
                k.ty.tag(),
                tag::SYMBOL | tag::STRING | tag::BOOLEAN | tag::NULL
            ) || (k.is_null_equal && matches!(k.ty.tag(), tag::FLOAT | tag::DOUBLE))
        })
        && key_columns.iter().zip(keys).all(|(&c, ks)| {
            let d = &columns[c as usize];
            let pty = SqlType::of(d.ty);
            d.layout != layout::ABSENT
                && d.error_count == 0
                && (pty == ks.ty
                    || (ks.ty == SqlType::TIMESTAMP_MICRO && pty == SqlType::TIMESTAMP_NANO))
        });
    if can_use_kr {
        if let Some(n) = unsafe {
            try_probe_composite_key_reader(
                filter,
                data,
                columns,
                key_columns,
                active_count,
                out_selection,
                scratch,
            )?
        } {
            return Ok(n);
        }
    }
    unsafe {
        probe_composite_fallback(
            filter,
            data,
            columns,
            key_columns,
            active_count,
            input_selection,
            out_selection,
            scratch,
        )
    }
}

enum CompositeSource<'a> {
    Prehashed {
        hashes: &'a [u64],
        unequal: Option<&'a [bool]>,
        offset: usize,
    },
    Fallback {
        form: KeyForm,
        acc: &'a [u64],
        cand: &'a [u64],
        err: &'a [u64],
        words: &'a mut Words,
        hashes: &'a mut [u64; CHUNK],
    },
}

struct EmitCompositeTask<'a, 'o>(
    &'a WordBloom,
    usize,
    Option<&'a [u32]>,
    &'a mut RowList<'o>,
    CompositeSource<'a>,
);
impl SimdTask for EmitCompositeTask<'_, '_> {
    type Output = ();
    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self(bloom, active_count, input_selection, out, mut source) = self;
        let mut sink = RowSink { errors: &[], err_cur: 0, input_selection, out };
        for base in (0..active_count).step_by(CHUNK) {
            let (chunk_len, n_words) = (
                CHUNK.min(active_count - base),
                CHUNK.min(active_count - base).div_ceil(WORD),
            );
            match &mut source {
                CompositeSource::Prehashed { hashes, unequal, offset } => {
                    let mut cand = [0u64; 4];
                    for (w, dst) in cand[..n_words].iter_mut().enumerate() {
                        let (w_off, w_len) = (w * WORD, WORD.min(chunk_len - w * WORD));
                        let mut m = first_rows(w_len);
                        if let Some(un) = *unequal {
                            for (i, &bad) in
                                un[base + w_off..base + w_off + w_len].iter().enumerate()
                            {
                                if bad {
                                    m &= !(1u64 << i);
                                }
                            }
                        }
                        *dst = m;
                    }
                    eval_prehashed_bloom(
                        simd,
                        bloom,
                        &hashes[base..base + chunk_len],
                        &cand,
                        &[0u64; 4],
                        chunk_len,
                        *offset + base,
                        &mut sink,
                    );
                }
                CompositeSource::Fallback { form, acc, cand, err, words, hashes } => {
                    let (mut ir, mut er, mut any) = ([0u64; 4], [0u64; 4], false);
                    for w in 0..n_words {
                        (ir[w], er[w]) = (cand[(base >> 6) + w], err[(base >> 6) + w]);
                        any |= ir[w] != 0;
                    }
                    if !any {
                        for (w, &ew) in er[..n_words].iter().enumerate() {
                            sink.emit(simd, ew, base + w * WORD, WORD.min(chunk_len - w * WORD));
                        }
                    } else {
                        let src = &acc[base..base + chunk_len];
                        match *form {
                            KeyForm::Hash => {
                                let (s_ch, s_rest) = src.as_chunks::<8>();
                                for (dst, ch) in hashes[..chunk_len]
                                    .as_chunks_mut::<8>()
                                    .0
                                    .iter_mut()
                                    .zip(s_ch)
                                {
                                    *dst = finish_hashes::<8>(u64x8::from_array(*ch)).to_array();
                                }
                                let tb = s_ch.len() * 8;
                                for (i, &a) in s_rest.iter().enumerate() {
                                    hashes[tb + i] = finish_columns(a);
                                }
                            }
                            KeyForm::Word32 => {
                                for (dst, &a) in words.0[..chunk_len].iter_mut().zip(src) {
                                    *dst = a as i32 as i64 as u64;
                                }
                                words.pad(chunk_len);
                                simd.hash_words(words, hashes, chunk_len);
                            }
                            KeyForm::Word64 => hash_u64_slice_direct(src, hashes),
                        }
                        eval_prehashed_bloom(
                            simd,
                            bloom,
                            &hashes[..chunk_len],
                            &ir,
                            &er,
                            chunk_len,
                            base,
                            &mut sink,
                        );
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn try_probe_composite_key_reader(
    filter: &RuntimeFilter,
    data: &FilterData,
    columns: &[ColumnDesc],
    key_columns: &[u32],
    active_count: usize,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<Option<usize>> {
    let k = key_columns.len();
    scratch.comp_indices.clear();
    for i in 0..k {
        scratch.comp_indices.push(i as u32)?;
    }
    scratch.comp_descs.clear();
    scratch.comp_descs.resize(k, ColumnDesc::default())?;
    scratch.ensure_key_reader(filter)?;
    let (tier, mut out_list, mut offset) = (filter.tier, RowList::new(out_selection), 0usize);
    while offset < active_count {
        let slice_len = BATCH_ROWS.min(active_count - offset);
        for (i, &col_idx) in key_columns.iter().enumerate() {
            let mut d = columns[col_idx as usize];
            if offset > 0 {
                if d.index != 0 {
                    let Some(next) = (offset as u64)
                        .checked_mul(size_of::<u32>() as u64)
                        .and_then(|dt| d.index.checked_add(dt))
                    else {
                        return Ok(None);
                    };
                    d.index = next;
                } else if d.identity_step != 0 {
                    let Some(next) = i32::try_from(offset)
                        .ok()
                        .and_then(|o| o.checked_mul(d.identity_step))
                        .and_then(|dt| d.identity_start.checked_add(dt))
                    else {
                        return Ok(None);
                    };
                    d.identity_start = next;
                }
            }
            scratch.comp_descs[i] = d;
        }
        let ProbeScratch { comp_descs, comp_indices, comp_key_reader, .. } = scratch;
        let Some(cached) = comp_key_reader.as_mut() else {
            return Ok(None);
        };
        unsafe {
            cached.reader.read(
                &cached.shape,
                comp_descs,
                comp_indices,
                slice_len,
                SymbolKeys::Own,
                tier,
            )
        }?;
        cached.reader.hash(tier)?;
        let src = CompositeSource::Prehashed {
            hashes: cached.reader.hashes(),
            unequal: cached.reader.unequal(),
            offset,
        };
        dispatch(
            tier,
            EmitCompositeTask(&data.bloom, slice_len, None, &mut out_list, src),
        );
        offset += slice_len;
    }
    Ok(Some(out_list.count()))
}

fn fold_const_bytes(
    acc: &mut [u64],
    packed_shift: Option<u32>,
    ty: SqlType,
    bytes: &[u8],
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<()> {
    for a in acc {
        // SAFETY: `bytes` holds a valid fixed/null representation of `ty`.
        *a = unsafe { fold_row_field(*a, packed_shift, bytes.as_ptr(), ty, None, utf8_buf)? }.0;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
unsafe fn probe_composite_fallback(
    filter: &RuntimeFilter,
    data: &FilterData,
    columns: &[ColumnDesc],
    key_columns: &[u32],
    active_count: usize,
    input_selection: Option<&[u32]>,
    out_selection: &mut [u32],
    scratch: &mut ProbeScratch,
) -> KernelResult<usize> {
    let (form, n_words) = (filter.spec.composite_form(), active_count.div_ceil(WORD));
    scratch.comp_acc.clear();
    scratch.comp_acc.resize(
        active_count,
        if form == KeyForm::Hash {
            COLUMNS_SEED
        } else {
            0
        },
    )?;
    scratch.comp_cand.clear();
    scratch.comp_cand.resize(n_words, u64::MAX)?;
    if !active_count.is_multiple_of(WORD) {
        scratch.comp_cand[n_words - 1] = first_rows(active_count % WORD);
    }
    scratch.comp_err.clear();
    scratch.comp_err.resize(n_words, 0)?;

    let (mut has_cand, mut shift) = (true, 0u32);
    for (&col_idx, &ks) in key_columns.iter().zip(filter.spec.keys()) {
        let (desc, col_shift) = (&columns[col_idx as usize], shift);
        shift += 8 * ks.ty.fixed_width().unwrap_or(0) as u32;
        if !has_cand && desc.error_count == 0 {
            continue;
        }
        let packed_shift = (form != KeyForm::Hash).then_some(col_shift);
        let is_absent = desc.layout == layout::ABSENT;
        let pty = if is_absent && desc.ty == 0 {
            ks.ty
        } else {
            SqlType::of(desc.ty)
        };
        let need_load = !is_absent || desc.error_count > 0;
        let mut syms = None;
        if need_load {
            let eff = match input_selection {
                Some(s) => unsafe { compose_desc_for_selection(desc, s, &mut scratch.composed) }?,
                None => *desc,
            };
            {
                let r = scratch.reader_for(0, pty)?;
                unsafe { r.load(&eff, col_idx, active_count, filter.tier) }?;
            }
            if pty == SqlType::SYMBOL && eff.symbols != 0 {
                syms = unsafe { Symbols::at(eff.symbols) }?;
            }
            for e in scratch.readers[0].errors() {
                let r = e.row as usize;
                if r < active_count {
                    scratch.comp_err[r >> 6] |= 1u64 << (r & 63);
                }
            }
        }
        if !has_cand {
            continue;
        }
        if is_absent {
            if is_nullable_type(pty) {
                if !ks.is_null_equal || !is_nullable_type(ks.ty) {
                    scratch.comp_cand.fill(0);
                    has_cand = false;
                } else if let Some(nb) = null_bytes(ks.ty) {
                    fold_const_bytes(
                        &mut scratch.comp_acc,
                        packed_shift,
                        ks.ty,
                        &nb,
                        &mut scratch.utf8_buf,
                    )?;
                }
            } else {
                fold_const_bytes(
                    &mut scratch.comp_acc,
                    packed_shift,
                    ks.ty,
                    &[0u8; 32],
                    &mut scratch.utf8_buf,
                )?;
            }
        } else {
            let ProbeScratch { readers, utf8_buf, comp_acc, comp_cand, .. } = scratch;
            has_cand = unsafe {
                fold_composite_col(
                    comp_acc,
                    comp_cand,
                    packed_shift,
                    ks,
                    pty,
                    readers[0].vector(),
                    syms,
                    active_count,
                    utf8_buf,
                )?
            };
        }
    }
    let mut out_list = RowList::new(out_selection);
    let ProbeScratch { comp_acc, comp_cand, comp_err, words, hashes, .. } = scratch;
    let src = CompositeSource::Fallback {
        form,
        acc: comp_acc,
        cand: comp_cand,
        err: comp_err,
        words,
        hashes,
    };
    dispatch(
        filter.tier,
        EmitCompositeTask(
            &data.bloom,
            active_count,
            input_selection,
            &mut out_list,
            src,
        ),
    );
    Ok(out_list.count())
}

#[inline(always)]
fn convert_cross_numeric(probe_ty: SqlType, filter_ty: SqlType, v: i64) -> Option<u64> {
    if probe_ty.tag() == tag::TIMESTAMP {
        let conv = if probe_ty == SqlType::TIMESTAMP_NANO {
            nano_to_exact_micro(v)
        } else {
            micro_to_exact_nano(v)
        };
        return conv.map(|c| c as u64);
    }
    match filter_ty.tag() {
        tag::BYTE => (i8::MIN as i64..=i8::MAX as i64)
            .contains(&v)
            .then_some(v as i8 as u8 as u64),
        tag::SHORT => (i16::MIN as i64..=i16::MAX as i64)
            .contains(&v)
            .then_some(v as i16 as u16 as u64),
        tag::INT => (i32::MIN as i64 + 1..=i32::MAX as i64)
            .contains(&v)
            .then_some(v as i32 as u32 as u64),
        _ => Some(v as u64),
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn fold_composite_col(
    acc: &mut [u64],
    cand: &mut [u64],
    packed_shift: Option<u32>,
    ks: RuntimeFilterKeySpec,
    probe_ty: SqlType,
    vec: &Vector,
    probe_symbols: Option<Symbols>,
    rows: usize,
    utf8_buf: &mut AcVec<u8>,
) -> KernelResult<bool> {
    let (is_scalar, filter_ty, null_eq) = (vec.is_scalar(), ks.ty, ks.is_null_equal);
    if probe_ty.tag() == tag::NULL {
        if !null_eq || !is_nullable_type(filter_ty) {
            cand.fill(0);
            return Ok(false);
        }
        if let Some(nb) = null_bytes(filter_ty) {
            fold_const_bytes(acc, packed_shift, filter_ty, &nb, utf8_buf)?;
        }
        return Ok(true);
    }
    let Some(width) = probe_ty.vector_width() else {
        return Ok(true);
    };
    let (ptr, same_or_text, nb, mut any_cand) = (
        vec.bytes().as_ptr(),
        probe_ty == filter_ty || probe_ty.is_text(),
        null_bytes(filter_ty).unwrap_or([0u8; 32]),
        false,
    );
    for (w_idx, cw) in cand.iter_mut().enumerate() {
        let (mut mask, mut rem, base) = (*cw, *cw, w_idx * WORD);
        while rem != 0 {
            let bit = rem.trailing_zeros() as usize;
            rem &= rem - 1;
            let r = base + bit;
            if r >= rows {
                break;
            }
            let addr = unsafe { ptr.add((if is_scalar { 0 } else { r }) * width) };
            let keep = if same_or_text {
                let (next, is_n) = unsafe {
                    fold_row_field(
                        acc[r],
                        packed_shift,
                        addr,
                        probe_ty,
                        probe_symbols,
                        utf8_buf,
                    )?
                };
                if !is_n || null_eq {
                    acc[r] = next;
                    true
                } else {
                    false
                }
            } else {
                let val: Option<i64> = unsafe {
                    match probe_ty.tag() {
                        tag::BYTE => Some(*(addr as *const i8) as i64),
                        tag::SHORT => Some((addr as *const i16).read_unaligned() as i64),
                        tag::INT => {
                            let v = (addr as *const i32).read_unaligned();
                            (v != nulls::INT).then_some(v as i64)
                        }
                        _ => {
                            let v = (addr as *const i64).read_unaligned();
                            (v != nulls::LONG).then_some(v)
                        }
                    }
                };
                match val {
                    None if null_eq && is_nullable_type(filter_ty) => {
                        acc[r] = unsafe {
                            fold_row_field(
                                acc[r],
                                packed_shift,
                                nb.as_ptr(),
                                filter_ty,
                                None,
                                utf8_buf,
                            )?
                        }
                        .0;
                        true
                    }
                    Some(v) => match convert_cross_numeric(probe_ty, filter_ty, v) {
                        Some(w) => {
                            acc[r] = match packed_shift {
                                Some(s) => acc[r] | (w << s),
                                None => fold_word(acc[r], w),
                            };
                            true
                        }
                        None => false,
                    },
                    None => false,
                }
            };
            if !keep {
                mask &= !(1u64 << bit);
            }
        }
        *cw = mask;
        any_cand |= mask != 0;
    }
    Ok(any_cand)
}
