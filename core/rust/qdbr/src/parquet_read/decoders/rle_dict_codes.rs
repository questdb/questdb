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

//! Direct dictionary-code decoder for Parquet `RLE_DICTIONARY` / `PLAIN_DICTIONARY`
//! `VARCHAR_SLICE` columns (`LAYOUT_DICT = 9`).
//!
//! Decodes Parquet RLE/bit-packed dictionary indices straight into `i32` local codes
//! (`-1` = SQL NULL, `0..dict_len` = dictionary entry index) inside `ColumnChunkBuffers::data_vec`,
//! reusing [`SimdRleStream`] and hoisted bounds checks with zero per-row 16-byte aux gather and
//! zero string-byte access at decode time.

/// Hard cap on cached dictionary entries per row group (1 MiB for `DictGroupCache`'s `u32`
/// table, 32 KiB for `DictSeenBits`). Larger dictionaries fall back to materialized reads.
pub const MAX_DICT_CACHE_ENTRIES: u32 = 262_144;

#[cfg(test)]
use crate::kernel::simd::Isa;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::simd_unpack::{
    report_oob_u16, report_oob_u32, report_oob_u8, PackConsumer, RleBatchConsumer, SimdRleStream,
    NARROW_STEP, WIDE_STEP,
};
use crate::parquet_read::decoders::spread::spread;
#[cfg(test)]
use crate::parquet_read::page::DictPage;
use crate::parquet_read::page::ValuePosition;
use crate::parquet_read::ColumnChunkBuffers;
use std::ptr;
use std::simd::cmp::SimdOrd;
use std::simd::prelude::SimdUint;
use std::simd::{i32x16, u16x16, u32x16, u8x16};
use std::sync::atomic::{AtomicU64, Ordering};

const CODE_SIZE: usize = std::mem::size_of::<i32>();
const NULL_CODE: i32 = -1;

const _: () = assert!(CODE_SIZE == 4);
const _: () = assert!(MAX_DICT_CACHE_ENTRIES <= i32::MAX as u32);

/// Global monotonic generator for non-zero `LAYOUT_DICT` dictionary IDs.
static NEXT_DICT_ID: AtomicU64 = AtomicU64::new(1);

/// Allocates a globally unique non-zero dictionary ID.
#[inline]
pub(crate) fn next_dict_id() -> u64 {
    loop {
        let id = NEXT_DICT_ID.fetch_add(1, Ordering::Relaxed);
        if id != 0 {
            return id;
        }
    }
}

/// Returns whether a dictionary entry count fits the `LAYOUT_DICT` cache contract.
#[inline]
pub(crate) const fn is_eligible_dict_len(num_values: usize) -> bool {
    num_values > 0 && num_values <= MAX_DICT_CACHE_ENTRIES as usize
}

/// Parses `dict_page` into `VarcharSlice` `[header, ptr]` aux entries matching the
/// `kernel::expr::input::layout::DICT` contract. When `ascii` is false, inspects each
/// dictionary entry once with SIMD to set the per-entry ASCII flag bit.
#[cfg(test)]
pub(crate) fn build_dict_aux_entries(
    dict_page: &DictPage<'_>,
    ascii: bool,
    out: &mut Vec<[u64; 2]>,
) -> ParquetResult<u32> {
    if !is_eligible_dict_len(dict_page.num_values) {
        return Err(fmt_err!(
            Layout,
            "dictionary length {} is outside LAYOUT_DICT bounds [1, {}]",
            dict_page.num_values,
            MAX_DICT_CACHE_ENTRIES
        ));
    }
    let dict_len = crate::parquet_read::decoders::build_varchar_slice_dict_aux(
        dict_page,
        ascii,
        false,
        crate::kernel::simd::Tier::detect(),
        out,
    )?;
    if !is_eligible_dict_len(dict_len as usize) {
        return Err(fmt_err!(
            Layout,
            "parsed dictionary length {} is outside LAYOUT_DICT bounds [1, {}]",
            dict_len,
            MAX_DICT_CACHE_ENTRIES
        ));
    }
    Ok(dict_len)
}

/// Direct `i32` code decoder for RLE/bit-packed Parquet dictionary data pages.
pub(crate) struct RleDictCodesDecoder<'a> {
    buffers: &'a mut ColumnChunkBuffers,
    dict_len: u32,
    stream: SimdRleStream<'a>,
}

struct DictCodesWriter {
    dict_len: u32,
    dst_base: *mut u8,
    written: usize,
    tier: Tier,
}

struct FillRleCodesTask {
    code: i32,
    dst: *mut u8,
    count: usize,
}

impl SimdTask for FillRleCodesTask {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let splat = i32x16::splat(self.code);
        let mut dst = self.dst;
        let mut rem = self.count;
        while rem >= 16 {
            // SAFETY: caller reserved `self.count` `i32` slots starting at `self.dst`.
            unsafe {
                ptr::copy_nonoverlapping(splat.as_array().as_ptr().cast::<u8>(), dst, 64);
                dst = dst.add(64);
            }
            rem -= 16;
        }
        let bytes = self.code.to_le_bytes();
        while rem > 0 {
            // SAFETY: `rem > 0` and `dst` has room for 4 bytes.
            unsafe {
                ptr::copy_nonoverlapping(bytes.as_ptr(), dst, CODE_SIZE);
                dst = dst.add(CODE_SIZE);
            }
            rem -= 1;
        }
    }
}

struct ConsumeU8SliceTask<'a> {
    indices: &'a [u8],
    dst: *mut u8,
    dict_len: u32,
    check_bounds: bool,
}

impl SimdTask for ConsumeU8SliceTask<'_> {
    type Output = ParquetResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> ParquetResult<()> {
        let len = self.indices.len();
        let src = self.indices.as_ptr();
        if self.check_bounds {
            let mut max_v = u8x16::splat(0);
            let mut i = 0usize;
            while i + 16 <= len {
                // SAFETY: `i + 16 <= len`.
                let lane = unsafe { src.add(i).cast::<[u8; 16]>().read_unaligned() };
                max_v = max_v.simd_max(u8x16::from_array(lane));
                i += 16;
            }
            let mut max_idx = max_v.reduce_max();
            while i < len {
                // SAFETY: `i < len`.
                max_idx = max_idx.max(unsafe { *src.add(i) });
                i += 1;
            }
            if (max_idx as u32) >= self.dict_len {
                return Err(report_oob_u8(self.indices, self.dict_len));
            }
        }
        let mut dst = self.dst;
        let mut i = 0usize;
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len` and `dst` has room for 16 * 4 = 64 bytes.
            unsafe {
                let lane = src.add(i).cast::<[u8; 16]>().read_unaligned();
                let widened: i32x16 = u8x16::from_array(lane).cast();
                ptr::copy_nonoverlapping(widened.as_array().as_ptr().cast::<u8>(), dst, 64);
                dst = dst.add(64);
            }
            i += 16;
        }
        while i < len {
            // SAFETY: `i < len` and `dst` has room for 4 bytes.
            unsafe {
                let code = *src.add(i) as i32;
                ptr::copy_nonoverlapping(code.to_le_bytes().as_ptr(), dst, CODE_SIZE);
                dst = dst.add(CODE_SIZE);
            }
            i += 1;
        }
        Ok(())
    }
}

struct MaxU32SliceTask<'a> {
    indices: &'a [u32],
}

impl SimdTask for MaxU32SliceTask<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> u32 {
        let mut max_v = u32x16::splat(0);
        let (chunks, rem) = self.indices.as_chunks::<16>();
        for chunk in chunks {
            max_v = max_v.simd_max(u32x16::from_array(*chunk));
        }
        let mut max_idx = max_v.reduce_max();
        for &v in rem {
            max_idx = max_idx.max(v);
        }
        max_idx
    }
}

impl DictCodesWriter {
    #[inline(always)]
    fn write_u8_unchecked(&mut self, indices: &[u8]) {
        // SAFETY: caller reserved `self.written + indices.len()` `i32` slots in `dst_base`.
        let mut dst = unsafe { self.dst_base.add(self.written * CODE_SIZE) };
        let len = indices.len();
        let src = indices.as_ptr();
        let mut i = 0usize;
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len` and `dst` has room for 16 * 4 = 64 bytes.
            unsafe {
                let mut lane = [0u8; 16];
                ptr::copy_nonoverlapping(src.add(i), lane.as_mut_ptr(), 16);
                let widened: i32x16 = u8x16::from_array(lane).cast();
                ptr::copy_nonoverlapping(widened.as_array().as_ptr().cast::<u8>(), dst, 64);
                dst = dst.add(64);
            }
            i += 16;
        }
        while i < len {
            // SAFETY: `i < len` and `dst` has room for 4 bytes.
            unsafe {
                let code = *src.add(i) as i32;
                ptr::copy_nonoverlapping(code.to_le_bytes().as_ptr(), dst, CODE_SIZE);
                dst = dst.add(CODE_SIZE);
            }
            i += 1;
        }
        self.written += len;
    }

    #[inline(always)]
    fn write_u16_unchecked(&mut self, indices: &[u16]) {
        // SAFETY: caller reserved `self.written + indices.len()` `i32` slots in `dst_base`.
        let mut dst = unsafe { self.dst_base.add(self.written * CODE_SIZE) };
        let len = indices.len();
        let src = indices.as_ptr();
        let mut i = 0usize;
        while i + 16 <= len {
            // SAFETY: `i + 16 <= len` and `dst` has room for 16 * 4 = 64 bytes.
            unsafe {
                let mut lane = [0u16; 16];
                ptr::copy_nonoverlapping(src.add(i), lane.as_mut_ptr(), 16);
                let widened: i32x16 = u16x16::from_array(lane).cast();
                ptr::copy_nonoverlapping(widened.as_array().as_ptr().cast::<u8>(), dst, 64);
                dst = dst.add(64);
            }
            i += 16;
        }
        while i < len {
            // SAFETY: `i < len` and `dst` has room for 4 bytes.
            unsafe {
                let code = *src.add(i) as i32;
                ptr::copy_nonoverlapping(code.to_le_bytes().as_ptr(), dst, CODE_SIZE);
                dst = dst.add(CODE_SIZE);
            }
            i += 1;
        }
        self.written += len;
    }

    #[inline(always)]
    fn write_u32_unchecked(&mut self, indices: &[u32]) {
        let len = indices.len();
        if len == 0 {
            return;
        }
        // SAFETY: every validated index `< dict_len <= MAX_DICT_CACHE_ENTRIES <= i32::MAX`,
        // so its `u32` little-endian representation is bit-identical to its non-negative `i32`.
        // Caller reserved `self.written + len` `i32` slots in `dst_base`.
        unsafe {
            let dst = self.dst_base.add(self.written * CODE_SIZE);
            ptr::copy_nonoverlapping(indices.as_ptr().cast::<u8>(), dst, len * CODE_SIZE);
        }
        self.written += len;
    }
}

impl PackConsumer for DictCodesWriter {
    #[inline(always)]
    fn consume_u8_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u8(indices, self.dict_len));
        }
        self.write_u8_unchecked(indices);
        Ok(())
    }

    #[inline(always)]
    fn consume_u8_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u8(&indices[..len], self.dict_len));
        }
        self.write_u8_unchecked(&indices[..len]);
        Ok(())
    }

    #[inline(always)]
    fn consume_bytes_unchecked(&mut self, bytes: &[u8]) {
        self.write_u8_unchecked(bytes);
    }

    #[inline(always)]
    fn consume_u16_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u16(indices, self.dict_len));
        }
        self.write_u16_unchecked(indices);
        Ok(())
    }

    #[inline(always)]
    fn consume_u16_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u16; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u16(&indices[..len], self.dict_len));
        }
        self.write_u16_unchecked(&indices[..len]);
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u32(indices, self.dict_len));
        }
        self.write_u32_unchecked(indices);
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_tail<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u32; WIDE_STEP],
        len: usize,
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u32(&indices[..len], self.dict_len));
        }
        self.write_u32_unchecked(&indices[..len]);
        Ok(())
    }
}

impl RleBatchConsumer for DictCodesWriter {
    #[inline(always)]
    fn consume_rle(&mut self, value: u32, count: usize) -> ParquetResult<()> {
        if value >= self.dict_len {
            return Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {}",
                value,
                self.dict_len
            ));
        }
        let code = value as i32;
        // SAFETY: caller reserved `self.written + count` `i32` slots in `dst_base`.
        let mut dst = unsafe { self.dst_base.add(self.written * CODE_SIZE) };
        if count >= 16 {
            dispatch(self.tier, FillRleCodesTask { code, dst, count });
        } else {
            let bytes = code.to_le_bytes();
            let mut rem = count;
            while rem > 0 {
                // SAFETY: `rem > 0` and `dst` has room for 4 bytes.
                unsafe {
                    ptr::copy_nonoverlapping(bytes.as_ptr(), dst, CODE_SIZE);
                    dst = dst.add(CODE_SIZE);
                }
                rem -= 1;
            }
        }
        self.written += count;
        Ok(())
    }

    #[inline(always)]
    fn consume_u8_slice(&mut self, indices: &[u8], check_bounds: bool) -> ParquetResult<()> {
        let len = indices.len();
        if len == 0 {
            return Ok(());
        }
        // SAFETY: caller reserved `self.written + len` `i32` slots in `dst_base`.
        let mut dst = unsafe { self.dst_base.add(self.written * CODE_SIZE) };
        if len >= 16 {
            dispatch(
                self.tier,
                ConsumeU8SliceTask {
                    indices,
                    dst,
                    dict_len: self.dict_len,
                    check_bounds,
                },
            )?;
        } else {
            if check_bounds {
                if let Some(max_idx) = indices.iter().copied().max() {
                    if (max_idx as u32) >= self.dict_len {
                        return Err(report_oob_u8(indices, self.dict_len));
                    }
                }
            }
            for &idx in indices {
                // SAFETY: `dst` has room for `len` `i32` values.
                unsafe {
                    ptr::copy_nonoverlapping((idx as i32).to_le_bytes().as_ptr(), dst, CODE_SIZE);
                    dst = dst.add(CODE_SIZE);
                }
            }
        }
        self.written += len;
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_slice(&mut self, indices: &[u32], check_bounds: bool) -> ParquetResult<()> {
        if check_bounds && !indices.is_empty() {
            let max_idx = if indices.len() >= 16 {
                dispatch(self.tier, MaxU32SliceTask { indices })
            } else {
                indices.iter().copied().max().unwrap_or(0)
            };
            if max_idx >= self.dict_len {
                return Err(report_oob_u32(indices, self.dict_len));
            }
        }
        self.write_u32_unchecked(indices);
        Ok(())
    }
}

impl<'a> RleDictCodesDecoder<'a> {
    pub(crate) fn try_new(
        buffer: &'a [u8],
        dict_len: u32,
        buffers: &'a mut ColumnChunkBuffers,
    ) -> ParquetResult<Self> {
        Self::build(buffer, dict_len, buffers, None)
    }

    #[cfg(test)]
    fn try_new_with_tier(
        buffer: &'a [u8],
        dict_len: u32,
        buffers: &'a mut ColumnChunkBuffers,
        tier: Tier,
    ) -> ParquetResult<Self> {
        Self::build(buffer, dict_len, buffers, Some(tier))
    }

    fn build(
        buffer: &'a [u8],
        dict_len: u32,
        buffers: &'a mut ColumnChunkBuffers,
        tier_override: Option<crate::kernel::simd::Tier>,
    ) -> ParquetResult<Self> {
        if !is_eligible_dict_len(dict_len as usize) {
            return Err(fmt_err!(
                Layout,
                "dictionary length {} is outside LAYOUT_DICT bounds [1, {}]",
                dict_len,
                MAX_DICT_CACHE_ENTRIES
            ));
        }
        let (&num_bits, payload) = buffer
            .split_first()
            .ok_or_else(|| fmt_err!(Layout, "empty RLE dictionary buffer"))?;
        let stream = match tier_override {
            Some(tier) => {
                SimdRleStream::new_with_tier(payload, num_bits as usize, usize::MAX, dict_len, tier)
            }
            None => SimdRleStream::new(payload, num_bits as usize, usize::MAX, dict_len),
        };
        Ok(Self { buffers, dict_len, stream })
    }
}

impl Pushable for RleDictCodesDecoder<'_> {
    const SPREADS: bool = true;

    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        make_room(&mut self.buffers.data_vec, count, CODE_SIZE)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let idx = self.stream.next_index()?;
        if idx < self.dict_len {
            self.reserve(1)?;
            let base_len = self.buffers.data_vec.len();
            // SAFETY: `reserve(1)` ensured 4 bytes of spare capacity.
            unsafe {
                let dst = self.buffers.data_vec.as_mut_ptr().add(base_len);
                ptr::copy_nonoverlapping((idx as i32).to_le_bytes().as_ptr(), dst, CODE_SIZE);
                self.buffers.data_vec.set_len(base_len + CODE_SIZE);
            }
            Ok(())
        } else {
            Err(fmt_err!(
                Layout,
                "index {} is out of dict bounds {}",
                idx,
                self.dict_len
            ))
        }
    }

    #[inline]
    fn push_null(&mut self) -> ParquetResult<()> {
        self.reserve(1)?;
        let base_len = self.buffers.data_vec.len();
        // SAFETY: `reserve(1)` ensured 4 bytes of spare capacity.
        unsafe {
            let dst = self.buffers.data_vec.as_mut_ptr().add(base_len);
            ptr::copy_nonoverlapping(NULL_CODE.to_le_bytes().as_ptr(), dst, CODE_SIZE);
            self.buffers.data_vec.set_len(base_len + CODE_SIZE);
        }
        Ok(())
    }

    #[inline]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        self.reserve(count)?;
        let base_len = self.buffers.data_vec.len();
        let byte_len = count * CODE_SIZE;
        // SAFETY: `NULL_CODE == -1i32` is `[0xFF; 4]` in two's complement, and `reserve(count)`
        // ensured `byte_len` bytes of spare capacity.
        unsafe {
            let dst = self.buffers.data_vec.as_mut_ptr().add(base_len);
            ptr::write_bytes(dst, 0xFF, byte_len);
            self.buffers.data_vec.set_len(base_len + byte_len);
        }
        Ok(())
    }

    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        self.push_values(Values::Next(count))
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        self.reserve(values.count())?;
        let base_len = self.buffers.data_vec.len();
        // SAFETY: `reserve()` ensured `CODE_SIZE` bytes of spare capacity for each value.
        let dst_base = unsafe { self.buffers.data_vec.as_mut_ptr().add(base_len) };
        let mut writer = DictCodesWriter {
            dict_len: self.dict_len,
            dst_base,
            written: 0,
            tier: self.stream.tier(),
        };
        let res = self.stream.consume(values, &mut writer);
        // SAFETY: `writer.written` codes (`writer.written * CODE_SIZE` bytes), no more than there are
        // values, were initialized inside the reserved spare capacity.
        unsafe {
            self.buffers
                .data_vec
                .set_len(base_len + writer.written * CODE_SIZE);
        }
        res
    }

    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        self.reserve(rows.len)?;
        let base_len = self.buffers.data_vec.len();
        // SAFETY: `reserve()` ensured the memory of the rows, the last of which take the codes. Those
        // of data_vec are aligned as the codes are, since it holds nothing else.
        unsafe {
            let out = self.buffers.data_vec.as_mut_ptr().add(base_len);
            let dst_base = out.add((rows.len - rows.values) * CODE_SIZE);
            let mut writer = DictCodesWriter {
                dict_len: self.dict_len,
                dst_base,
                written: 0,
                tier: self.stream.tier(),
            };
            self.stream.consume(values, &mut writer)?;
            spread(out.cast(), &rows, NULL_CODE);
            self.buffers
                .data_vec
                .set_len(base_len + rows.len * CODE_SIZE);
        }
        Ok(())
    }

    fn skip(&mut self, count: usize) -> ParquetResult<()> {
        self.stream.skip(count)
    }

    fn position(&self, _read: usize) -> ValuePosition {
        self.stream.position()
    }

    fn resume(&mut self, at: ValuePosition) -> ParquetResult<()> {
        self.stream.resume(at)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetErrorReason;
    use crate::parquet_read::decoders::RleDictVarcharSliceDecoder;
    use crate::parquet_write::varchar::SLICE_NULL_HEADER;
    use parquet2::encoding::hybrid_rle;
    use std::io::Cursor;

    fn build_dict_buffer(strings: &[&str]) -> Vec<u8> {
        let mut buf = Vec::new();
        for s in strings {
            buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
            buf.extend_from_slice(s.as_bytes());
        }
        buf
    }

    fn encode_rle_indices(indices: &[u32], num_bits: u8) -> Vec<u8> {
        let mut out = vec![num_bits];
        if num_bits > 0 {
            hybrid_rle::encode_u32(
                &mut out,
                indices.iter().copied(),
                indices.len(),
                num_bits as u32,
            )
            .unwrap();
        }
        out
    }

    fn read_codes(bufs: &ColumnChunkBuffers) -> Vec<i32> {
        let (chunks, rem) = bufs.data_vec.as_chunks::<4>();
        assert!(rem.is_empty());
        chunks.iter().map(|c| i32::from_le_bytes(*c)).collect()
    }

    fn read_slice_entries(aux_bytes: &[u8]) -> Vec<[u64; 2]> {
        let (chunks, rem) = aux_bytes.as_chunks::<16>();
        assert!(rem.is_empty());
        chunks
            .iter()
            .map(|c| {
                [
                    u64::from_le_bytes(c[0..8].try_into().unwrap()),
                    u64::from_le_bytes(c[8..16].try_into().unwrap()),
                ]
            })
            .collect()
    }

    fn materialize_from_codes(codes: &[i32], dict_aux: &[[u64; 2]]) -> Vec<[u64; 2]> {
        codes
            .iter()
            .map(|&code| {
                if code == NULL_CODE {
                    [SLICE_NULL_HEADER as u64, 0u64]
                } else {
                    dict_aux[code as usize]
                }
            })
            .collect()
    }

    #[test]
    fn parity_across_bit_widths_0_to_18_all_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tiers = [Tier::new(Isa::Scalar).unwrap(), Tier::detect()];

        for num_bits in 0u8..=18 {
            let dict_len = if num_bits == 0 {
                1usize
            } else if num_bits <= 16 {
                (1usize << num_bits).clamp(2, 65_536)
            } else {
                // 17 -> 131_072, 18 -> 262_144 (exact MAX_DICT_CACHE_ENTRIES boundary)
                1usize << num_bits
            };
            let strings: Vec<String> = (0..dict_len).map(|i| format!("k{i}")).collect();
            let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
            let dict_buf = build_dict_buffer(&refs);
            let dict_page = DictPage {
                buffer: &dict_buf,
                num_values: dict_len,
                is_sorted: false,
            };
            let mut dict_aux = Vec::new();
            let parsed_len = build_dict_aux_entries(&dict_page, true, &mut dict_aux).unwrap();
            assert_eq!(parsed_len as usize, dict_len);

            // Mix bitpacked full packs, tails, and RLE runs (length 300 > 2*64)
            let mut indices = Vec::new();
            for i in 0..173usize {
                indices.push(if num_bits == 0 {
                    0
                } else {
                    ((i * 997 + 13) % dict_len) as u32
                });
            }
            let repeat_val = if num_bits == 0 {
                0
            } else {
                (dict_len - 1) as u32
            };
            indices.extend(std::iter::repeat_n(repeat_val, 37));
            for i in 0..69usize {
                indices.push(if num_bits == 0 {
                    0
                } else {
                    ((i * 31) % dict_len) as u32
                });
            }
            let rle_buf = encode_rle_indices(&indices, num_bits);

            // Reference decode via RleDictVarcharSliceDecoder
            let mut ref_bufs = ColumnChunkBuffers::new(alloc.clone());
            {
                let mut ref_dec =
                    RleDictVarcharSliceDecoder::try_new(&rle_buf, &dict_page, &mut ref_bufs, true)
                        .unwrap();
                ref_dec.reserve(indices.len() + 20).unwrap();
                ref_dec.skip(5).unwrap();
                ref_dec.push_null().unwrap();
                ref_dec.push_slice(100).unwrap();
                ref_dec.push_nulls(19).unwrap();
                ref_dec.push().unwrap();
                ref_dec.push_slice(indices.len() - 106).unwrap();
            }
            let expected = read_slice_entries(&ref_bufs.aux_vec);

            for &tier in &tiers {
                let mut code_bufs = ColumnChunkBuffers::new(alloc.clone());
                {
                    let mut dec = RleDictCodesDecoder::try_new_with_tier(
                        &rle_buf,
                        parsed_len,
                        &mut code_bufs,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(indices.len() + 20).unwrap();
                    dec.skip(5).unwrap();
                    dec.push_null().unwrap();
                    dec.push_slice(100).unwrap();
                    dec.push_nulls(19).unwrap();
                    dec.push().unwrap();
                    dec.push_slice(indices.len() - 106).unwrap();
                }
                let codes = read_codes(&code_bufs);
                let actual = materialize_from_codes(&codes, &dict_aux);
                assert_eq!(
                    actual, expected,
                    "bit_width={num_bits}, tier={tier:?} mismatch"
                );
            }
        }
    }

    #[test]
    fn non_power_of_two_dict_len_bounds_and_oob_errors() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let dict_len = 13u32;

        // Valid indices 0..13 under bit_width = 4 (max representable = 15 >= 13 -> CHECK_BOUNDS=true)
        let valid: Vec<u32> = (0..130).map(|i| (i % 13) as u32).collect();
        let rle_valid = encode_rle_indices(&valid, 4);
        let mut bufs = ColumnChunkBuffers::new(alloc.clone());
        {
            let mut dec = RleDictCodesDecoder::try_new(&rle_valid, dict_len, &mut bufs).unwrap();
            dec.push_slice(valid.len()).unwrap();
        }
        let codes = read_codes(&bufs);
        let expected: Vec<i32> = valid.iter().map(|&v| v as i32).collect();
        assert_eq!(codes, expected);

        // OOB in bit-packed run (index 14 >= 13)
        let mut bad_bp = valid.clone();
        bad_bp[77] = 14;
        let rle_bad_bp = encode_rle_indices(&bad_bp, 4);
        let mut bufs2 = ColumnChunkBuffers::new(alloc.clone());
        {
            let mut dec = RleDictCodesDecoder::try_new(&rle_bad_bp, dict_len, &mut bufs2).unwrap();
            let err = dec.push_slice(bad_bp.len()).unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::Layout));
        }

        // OOB in RLE repeated run (index 15 >= 13)
        let bad_rle = vec![15u32; 40];
        let rle_bad_rep = encode_rle_indices(&bad_rle, 4);
        let mut bufs3 = ColumnChunkBuffers::new(alloc.clone());
        {
            let mut dec = RleDictCodesDecoder::try_new(&rle_bad_rep, dict_len, &mut bufs3).unwrap();
            let err = dec.push_slice(bad_rle.len()).unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::Layout));
        }

        // OOB in single push()
        let single_bad = encode_rle_indices(&[13u32], 4);
        let mut bufs4 = ColumnChunkBuffers::new(alloc.clone());
        {
            let mut dec = RleDictCodesDecoder::try_new(&single_bad, dict_len, &mut bufs4).unwrap();
            let err = dec.push().unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::Layout));
        }
    }

    #[test]
    fn rejects_empty_buffer_and_ineligible_dict_len() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut bufs = ColumnChunkBuffers::new(alloc.clone());

        assert!(RleDictCodesDecoder::try_new(&[], 5, &mut bufs).is_err());
        assert!(RleDictCodesDecoder::try_new(&[0], 0, &mut bufs).is_err());
        assert!(
            RleDictCodesDecoder::try_new(&[19], MAX_DICT_CACHE_ENTRIES + 1, &mut bufs).is_err()
        );

        let empty_dict = DictPage { buffer: &[], num_values: 0, is_sorted: false };
        let mut aux = Vec::new();
        assert!(build_dict_aux_entries(&empty_dict, true, &mut aux).is_err());

        let too_big_dict = DictPage {
            buffer: &[],
            num_values: MAX_DICT_CACHE_ENTRIES as usize + 1,
            is_sorted: false,
        };
        assert!(build_dict_aux_entries(&too_big_dict, true, &mut aux).is_err());
    }

    #[test]
    fn dict_ids_are_unique_monotonic_nonzero() {
        let a = next_dict_id();
        let b = next_dict_id();
        let c = next_dict_id();
        assert_ne!(a, 0);
        assert!(b > a);
        assert!(c > b);
    }

    #[test]
    fn oom_on_reserve_leaves_zero_leak() {
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(64);
        let alloc = tas.allocator();
        let indices: Vec<u32> = (0..100).map(|i| (i % 4) as u32).collect();
        let rle = encode_rle_indices(&indices, 2);
        {
            let mut bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut dec = RleDictCodesDecoder::try_new(&rle, 4, &mut bufs).unwrap();
            let err = dec.push_slice(indices.len()).unwrap_err();
            assert!(matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)));
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn dispatched_byte8_rle_and_filtered_slices_match_across_tiers() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let tiers = [Tier::new(Isa::Scalar).unwrap(), Tier::detect()];

        // Mix unchecked 8-bit bitpacked run (dict_len == 256), long RLE (>= 16), and short RLE (< 16).
        let mut indices: Vec<u32> = (0..137u32).map(|i| (i * 19 + 5) & 0xFF).collect();
        indices.extend(std::iter::repeat_n(42u32, 53));
        indices.extend(std::iter::repeat_n(7u32, 11));
        indices.extend((0..41u32).map(|i| (i * 3) & 0xFF));
        let rle = encode_rle_indices(&indices, 8);

        let picked: Vec<i64> = (0..indices.len() as i64).step_by(3).collect();
        let expected_picked: Vec<i32> =
            picked.iter().map(|&i| indices[i as usize] as i32).collect();

        for tier in tiers {
            let mut full_bufs = ColumnChunkBuffers::new(alloc.clone());
            {
                let mut dec =
                    RleDictCodesDecoder::try_new_with_tier(&rle, 256, &mut full_bufs, tier)
                        .unwrap();
                dec.push_slice(indices.len()).unwrap();
            }
            let expected_full: Vec<i32> = indices.iter().map(|&v| v as i32).collect();
            assert_eq!(read_codes(&full_bufs), expected_full, "tier={tier:?}");

            // Filtered Values::Numbers exercises consume_u8_slice & consume_rle paths.
            let mut filt_bufs = ColumnChunkBuffers::new(alloc.clone());
            {
                let mut dec =
                    RleDictCodesDecoder::try_new_with_tier(&rle, 256, &mut filt_bufs, tier)
                        .unwrap();
                dec.push_values(Values::Numbers { numbers: &picked, next: 0 })
                    .unwrap();
            }
            assert_eq!(read_codes(&filt_bufs), expected_picked, "tier={tier:?}");

            // Filtered Values::Numbers on 10-bit stream exercises consume_u32_slice with bounds check.
            let wide: Vec<u32> = (0..120u32).map(|i| (i * 13) % 700).collect();
            let wide_rle = encode_rle_indices(&wide, 10);
            let wide_picked: Vec<i64> = (0..120i64).filter(|i| i % 2 == 0).collect();
            let expected_wide: Vec<i32> = wide_picked
                .iter()
                .map(|&i| wide[i as usize] as i32)
                .collect();
            let mut wide_bufs = ColumnChunkBuffers::new(alloc.clone());
            {
                let mut dec =
                    RleDictCodesDecoder::try_new_with_tier(&wide_rle, 700, &mut wide_bufs, tier)
                        .unwrap();
                dec.push_values(Values::Numbers { numbers: &wide_picked, next: 0 })
                    .unwrap();
            }
            assert_eq!(read_codes(&wide_bufs), expected_wide, "tier={tier:?}");
        }
    }

    mod parquet_e2e {
        use super::*;
        use crate::parquet::qdb_metadata::QdbMetaCol;
        use crate::parquet_read::column_chunk::ColumnChunk;
        use crate::parquet_read::decode_column::{
            decode_column_chunk_filtered_with_options, decode_column_chunk_with_options,
            DecodeColumnOptions,
        };
        use crate::parquet_read::decode_progress::{
            DecodeProgress, SharedPage, WindowDecode, WindowPages,
        };
        use crate::parquet_read::page_index::FilePageIndex;
        use crate::parquet_read::{DecodeContext, ParquetDecoder, RowGroupBuffers};
        use parquet::basic::{Compression as PCompression, Encoding as PEncoding};
        use parquet::data_type::{ByteArray, ByteArrayType};
        use parquet::file::properties::{WriterProperties, WriterVersion};
        use parquet::file::writer::SerializedFileWriter;
        use parquet::schema::types::Type;
        use parquet2::read::SlicedPage;
        use qdb_core::col_type::{ColumnType, ColumnTypeTag};
        use std::sync::Arc;

        fn write_varchar_parquet(
            values: &[Option<&str>],
            version: WriterVersion,
            compression: PCompression,
            required: bool,
            dict_enabled: bool,
            dict_page_size_limit: Option<usize>,
            data_page_size_limit: Option<usize>,
        ) -> Vec<u8> {
            let rep = if required {
                parquet::basic::Repetition::REQUIRED
            } else {
                parquet::basic::Repetition::OPTIONAL
            };
            let col = Type::primitive_type_builder("v", parquet::basic::Type::BYTE_ARRAY)
                .with_repetition(rep)
                .with_converted_type(parquet::basic::ConvertedType::UTF8)
                .build()
                .unwrap();
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![Arc::new(col)])
                    .build()
                    .unwrap(),
            );
            let mut builder = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_dictionary_enabled(dict_enabled);
            if !dict_enabled {
                builder = builder.set_encoding(PEncoding::PLAIN);
            }
            if let Some(lim) = dict_page_size_limit {
                builder = builder.set_dictionary_page_size_limit(lim);
            }
            if let Some(lim) = data_page_size_limit {
                builder = builder.set_data_page_size_limit(lim);
                builder = builder.set_write_batch_size(16);
            }
            let props = Arc::new(builder.build());

            let mut out = Vec::new();
            let mut writer = SerializedFileWriter::new(&mut out, schema, props).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            {
                let mut col_writer = rg.next_column().unwrap().unwrap();
                let typed = col_writer.typed::<ByteArrayType>();
                let chunk_size = if data_page_size_limit.is_some() || dict_page_size_limit.is_some()
                {
                    16
                } else {
                    values.len().max(1)
                };
                if required {
                    let vals: Vec<ByteArray> = values
                        .iter()
                        .map(|v| ByteArray::from(v.unwrap().as_bytes()))
                        .collect();
                    for chunk in vals.chunks(chunk_size) {
                        typed.write_batch(chunk, None, None).unwrap();
                    }
                } else {
                    for slice in values.chunks(chunk_size) {
                        let mut vals = Vec::new();
                        let mut defs = Vec::with_capacity(slice.len());
                        for v in slice {
                            match v {
                                Some(s) => {
                                    defs.push(1i16);
                                    vals.push(ByteArray::from(s.as_bytes()));
                                }
                                None => defs.push(0i16),
                            }
                        }
                        typed.write_batch(&vals, Some(&defs), None).unwrap();
                    }
                }
                col_writer.close().unwrap();
            }
            rg.close().unwrap();
            writer.close().unwrap();
            out
        }

        fn decode_strings_from_dict_buf(bufs: &ColumnChunkBuffers) -> Vec<Option<String>> {
            assert_ne!(bufs.dict_id, 0);
            assert_eq!(bufs.data_size % 4, 0);
            assert_eq!(bufs.aux_size % 16, 0);
            let rows = bufs.data_size / 4;
            let dict_len = bufs.aux_size / 16;
            let codes = unsafe { std::slice::from_raw_parts(bufs.data_ptr as *const i32, rows) };
            let aux =
                unsafe { std::slice::from_raw_parts(bufs.aux_ptr as *const [u64; 2], dict_len) };
            codes
                .iter()
                .map(|&code| {
                    if code == -1 {
                        None
                    } else {
                        let [hdr, ptr] = aux[code as usize];
                        let len = (hdr as u32 >> 4) as usize;
                        let bytes = if len == 0 {
                            &[][..]
                        } else {
                            unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
                        };
                        Some(std::str::from_utf8(bytes).unwrap().to_string())
                    }
                })
                .collect()
        }

        fn decode_strings_from_slice_buf(bufs: &ColumnChunkBuffers) -> Vec<Option<String>> {
            assert_eq!(bufs.dict_id, 0);
            assert_eq!(bufs.aux_size % 16, 0);
            let rows = bufs.aux_size / 16;
            let aux = unsafe { std::slice::from_raw_parts(bufs.aux_ptr as *const [u64; 2], rows) };
            aux.iter()
                .map(|&[hdr, ptr]| {
                    if hdr & 4 != 0 {
                        None
                    } else {
                        let len = (hdr as u32 >> 4) as usize;
                        let bytes = if len == 0 {
                            &[][..]
                        } else {
                            unsafe { std::slice::from_raw_parts(ptr as *const u8, len) }
                        };
                        Some(std::str::from_utf8(bytes).unwrap().to_string())
                    }
                })
                .collect()
        }

        #[test]
        fn v1_v2_nullable_required_compressed_uncompressed_and_window_dict_id_stability() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();

            let vals_owned: Vec<Option<String>> = (0..500)
                .map(|i| {
                    if i % 7 == 0 {
                        None
                    } else if i % 11 == 0 {
                        Some(String::new())
                    } else if i % 13 == 0 {
                        Some("caf\u{00e9}_\u{1f680}".to_string())
                    } else {
                        Some(format!("val_{}", i % 19))
                    }
                })
                .collect();
            let vals_opt: Vec<Option<&str>> = vals_owned.iter().map(|s| s.as_deref()).collect();
            let vals_req: Vec<Option<&str>> = vals_owned
                .iter()
                .map(|s| Some(s.as_deref().unwrap_or("non_null")))
                .collect();

            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for compression in [PCompression::UNCOMPRESSED, PCompression::SNAPPY] {
                    for required in [false, true] {
                        let input = if required { &vals_req } else { &vals_opt };
                        let expected_all: Vec<Option<String>> =
                            input.iter().map(|v| v.map(str::to_string)).collect();
                        let file_bytes = write_varchar_parquet(
                            input,
                            version,
                            compression,
                            required,
                            true,
                            None,
                            Some(512),
                        );

                        let mut cursor = Cursor::new(file_bytes.as_slice());
                        let decoder = ParquetDecoder::read(
                            alloc.clone(),
                            &mut cursor,
                            file_bytes.len() as u64,
                        )
                        .unwrap();
                        let col_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
                        let columns = [(0i32, col_type)];
                        let mask_word: u64 = 1;

                        // 1. Multi-window decode through DecodeProgress: ALL windows share SAME dict_id!
                        // Test both allow_borrowed_data=true (zero-copy mmap borrow on UNCOMPRESSED)
                        // and allow_borrowed_data=false (owned copy on UNCOMPRESSED, is_mmap_referenced=false).
                        for allow_borrow in [true, false] {
                            let mut progress = DecodeProgress::default();
                            progress.begin(false);
                            let mut ctx =
                                DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
                            ctx.progress = &mut progress;
                            ctx.dict_columns_ptr = &mask_word;
                            ctx.dict_columns_words = 1;
                            ctx.allow_borrowed_data = allow_borrow;

                            let mut rg_bufs = RowGroupBuffers::new(alloc.clone());
                            let mut seen_dict_id = 0u64;
                            let mut reconstructed = Vec::new();
                            for start in (0..500).step_by(128) {
                                let end = (start + 128).min(500);
                                decoder
                                    .decode_row_group(
                                        &mut ctx,
                                        &mut rg_bufs,
                                        &columns,
                                        0,
                                        start as u32,
                                        end as u32,
                                    )
                                    .unwrap();
                                let cbuf = &rg_bufs.column_buffers()[0];
                                assert_ne!(cbuf.dict_id, 0);
                                if seen_dict_id == 0 {
                                    seen_dict_id = cbuf.dict_id;
                                } else {
                                    assert_eq!(
                                        cbuf.dict_id, seen_dict_id,
                                        "all windows of same RG must share exact dict_id"
                                    );
                                }
                                if compression == PCompression::UNCOMPRESSED {
                                    assert_eq!(
                                        rg_bufs.is_mmap_referenced(),
                                        allow_borrow,
                                        "uncompressed dict mmap_referenced must match allow_borrowed_data"
                                    );
                                } else {
                                    assert!(
                                        !rg_bufs.is_mmap_referenced(),
                                        "compressed dict must never set mmap_referenced"
                                    );
                                }
                                reconstructed.extend(decode_strings_from_dict_buf(cbuf));
                            }
                            assert_eq!(reconstructed, expected_all);
                        }

                        // 2. Filtered decode (packed FILL_NULLS=false and FILL_NULLS=true)
                        let filter: Vec<i64> = (0..500i64).filter(|&i| i % 3 == 0).collect();
                        let expected_filtered: Vec<Option<String>> = filter
                            .iter()
                            .map(|&i| expected_all[i as usize].clone())
                            .collect();
                        let mut ctx =
                            DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
                        ctx.dict_columns_ptr = &mask_word;
                        ctx.dict_columns_words = 1;
                        let mut rg_bufs = RowGroupBuffers::new(alloc.clone());
                        decoder
                            .decode_row_group_filtered::<false>(
                                &mut ctx,
                                &mut rg_bufs,
                                0,
                                &columns,
                                0,
                                0,
                                500,
                                &filter,
                            )
                            .unwrap();
                        assert!(
                            !rg_bufs.is_mmap_referenced(),
                            "filtered decode with !allow_borrowed_data must own dict copy"
                        );
                        assert_eq!(
                            decode_strings_from_dict_buf(&rg_bufs.column_buffers()[0]),
                            expected_filtered
                        );

                        let expected_fill: Vec<Option<String>> = (0..500)
                            .map(|i| {
                                if i % 3 == 0 {
                                    expected_all[i].clone()
                                } else {
                                    None
                                }
                            })
                            .collect();
                        decoder
                            .decode_row_group_filtered::<true>(
                                &mut ctx,
                                &mut rg_bufs,
                                0,
                                &columns,
                                0,
                                0,
                                500,
                                &filter,
                            )
                            .unwrap();
                        assert_eq!(
                            decode_strings_from_dict_buf(&rg_bufs.column_buffers()[0]),
                            expected_fill
                        );
                    }
                }
            }
            drop(tas);
        }

        #[test]
        fn mixed_dict_plain_and_col_top_and_oversized_dict_fallback_seamlessly() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();

            // 1. Mixed dict + PLAIN fallback inside one row group (tiny dictionary_page_size_limit)
            let mixed_strings: Vec<String> = (0..400)
                .map(|i| format!("unique_long_str_{i:06}"))
                .collect();
            let mixed_refs: Vec<Option<&str>> =
                mixed_strings.iter().map(|s| Some(s.as_str())).collect();
            let mixed_bytes = write_varchar_parquet(
                &mixed_refs,
                WriterVersion::PARQUET_1_0,
                PCompression::SNAPPY,
                false,
                true,
                Some(256),
                Some(256),
            );
            let mut cursor = Cursor::new(mixed_bytes.as_slice());
            let decoder =
                ParquetDecoder::read(alloc.clone(), &mut cursor, mixed_bytes.len() as u64).unwrap();
            let col_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
            let columns = [(0i32, col_type)];
            let mask_word: u64 = 1;
            let mut ctx = DecodeContext::new(mixed_bytes.as_ptr(), mixed_bytes.len() as u64);
            ctx.dict_columns_ptr = &mask_word;
            ctx.dict_columns_words = 1;
            let mut rg_bufs = RowGroupBuffers::new(alloc.clone());
            decoder
                .decode_row_group(&mut ctx, &mut rg_bufs, &columns, 0, 0, 400)
                .unwrap();
            let cbuf = &rg_bufs.column_buffers()[0];
            assert_eq!(
                cbuf.dict_id, 0,
                "mixed dict+PLAIN RG must fall back to VARCHAR_SLICE"
            );
            let actual = decode_strings_from_slice_buf(cbuf);
            let expected: Vec<Option<String>> = mixed_strings.into_iter().map(Some).collect();
            assert_eq!(actual, expected);

            // 2. col_top > 0 must fall back seamlessly to VARCHAR_SLICE
            let small_refs: Vec<Option<&str>> = (0..100)
                .map(|i| Some(if i % 2 == 0 { "a" } else { "b" }))
                .collect();
            let small_bytes = write_varchar_parquet(
                &small_refs,
                WriterVersion::PARQUET_1_0,
                PCompression::UNCOMPRESSED,
                false,
                true,
                None,
                None,
            );
            let mut cursor = Cursor::new(small_bytes.as_slice());
            let decoder2 =
                ParquetDecoder::read(alloc.clone(), &mut cursor, small_bytes.len() as u64).unwrap();
            let col_meta = &decoder2.metadata.row_groups[0].columns()[0];
            let (start, len) = col_meta.byte_range();
            let make_chunk = || ColumnChunk {
                bytes: (&small_bytes[start as usize..(start + len) as usize]).into(),
                compression: col_meta.compression(),
                descriptor: col_meta.descriptor().descriptor.clone(),
                num_values: col_meta.num_values(),
            };
            let mut ctx2 = DecodeContext::new(small_bytes.as_ptr(), small_bytes.len() as u64);
            let mut cbuf2 = ColumnChunkBuffers::new(alloc.clone());
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut wpages = WindowPages::default();
            let col_info_top = QdbMetaCol {
                column_type: col_type,
                column_top: 10,
                format: None,
                ascii: Some(true),
                id: None,
            };
            decode_column_chunk_with_options(
                &mut ctx2,
                &mut cbuf2,
                make_chunk(),
                col_info_top,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 100,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut wpages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_eq!(
                cbuf2.dict_id, 0,
                "col_top > 0 must fall back to VARCHAR_SLICE"
            );
            assert_eq!(decode_strings_from_slice_buf(&cbuf2).len(), 100);

            // 3. Filtered windowed decode with copies_varchar_slices = false emits LAYOUT_DICT
            let mut wpages2 = WindowPages::default();
            let col_info_clean = QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: Some(true),
                id: None,
            };
            decode_column_chunk_filtered_with_options::<false>(
                &mut ctx2,
                &mut cbuf2,
                make_chunk(),
                col_info_clean,
                &[0, 5, 10, 99],
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 100,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 0, &mut wpages2)),
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_ne!(cbuf2.dict_id, 0);
            assert_eq!(
                decode_strings_from_dict_buf(&cbuf2),
                vec![
                    Some("a".to_string()),
                    Some("b".to_string()),
                    Some("a".to_string()),
                    Some("b".to_string()),
                ]
            );
        }

        /// A window that copies its strings takes codes once it keeps a row for each of the 8 entries,
        /// and each window after it does, whatever it keeps. Neither holds the mapped file.
        #[test]
        fn windows_that_copy_take_codes_for_a_row_an_entry() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let strings: Vec<String> = (0..100)
                .map(|i| format!("entry number {}", i % 8))
                .collect();
            let refs: Vec<Option<&str>> = strings.iter().map(|s| Some(s.as_str())).collect();
            for compression in [PCompression::UNCOMPRESSED, PCompression::SNAPPY] {
                let file = write_varchar_parquet(
                    &refs,
                    WriterVersion::PARQUET_2_0,
                    compression,
                    false,
                    true,
                    None,
                    None,
                );
                let decoder =
                    ParquetDecoder::read(alloc.clone(), &mut Cursor::new(&file), file.len() as u64)
                        .unwrap();
                let columns = [(0i32, ColumnType::new(ColumnTypeTag::VarcharSlice, 0))];
                let mask_word: u64 = 1;
                let mut progress = DecodeProgress::default();
                progress.begin(false);
                let mut ctx = DecodeContext::new(file.as_ptr(), file.len() as u64);
                ctx.progress = &mut progress;
                ctx.dict_columns_ptr = &mask_word;
                ctx.dict_columns_words = 1;
                ctx.copies_varchar_slices = true;
                let mut bufs = RowGroupBuffers::new(alloc.clone());
                for (rows, has_codes) in [(0..7, false), (20..28, true), (90..91, true)] {
                    let filter: Vec<i64> = rows.clone().collect();
                    decoder
                        .decode_row_group_filtered::<false>(
                            &mut ctx, &mut bufs, 0, &columns, 0, 0, 100, &filter,
                        )
                        .unwrap();
                    assert!(!bufs.is_mmap_referenced(), "{compression:?}, {rows:?}");
                    let column = &bufs.column_buffers()[0];
                    assert_eq!(column.dict_id != 0, has_codes, "{compression:?}, {rows:?}");
                    let actual = if has_codes {
                        decode_strings_from_dict_buf(column)
                    } else {
                        decode_strings_from_slice_buf(column)
                    };
                    let expected: Vec<Option<String>> = filter
                        .iter()
                        .map(|&row| Some(strings[row as usize].clone()))
                        .collect();
                    assert_eq!(actual, expected, "{compression:?}, {rows:?}");
                }
            }
        }

        #[test]
        fn oversized_dict_over_262144_falls_back_seamlessly() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let count = MAX_DICT_CACHE_ENTRIES as usize + 5;
            let strings: Vec<String> = (0..count).map(|i| format!("s{i}")).collect();
            let refs: Vec<Option<&str>> = strings.iter().map(|s| Some(s.as_str())).collect();
            let file_bytes = write_varchar_parquet(
                &refs,
                WriterVersion::PARQUET_1_0,
                PCompression::UNCOMPRESSED,
                true,
                true,
                Some(64 * 1024 * 1024),
                None,
            );
            let mut cursor = Cursor::new(file_bytes.as_slice());
            let decoder =
                ParquetDecoder::read(alloc.clone(), &mut cursor, file_bytes.len() as u64).unwrap();
            let col_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
            let columns = [(0i32, col_type)];
            let mask_word: u64 = 1;
            let mut ctx = DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
            ctx.dict_columns_ptr = &mask_word;
            ctx.dict_columns_words = 1;
            let mut rg_bufs = RowGroupBuffers::new(alloc.clone());
            decoder
                .decode_row_group(&mut ctx, &mut rg_bufs, &columns, 0, 0, 100)
                .unwrap();
            let cbuf = &rg_bufs.column_buffers()[0];
            assert_eq!(
                cbuf.dict_id, 0,
                "dict_len > MAX_DICT_CACHE_ENTRIES must fall back to VARCHAR_SLICE"
            );
            let decoded = decode_strings_from_slice_buf(cbuf);
            assert_eq!(decoded.len(), 100);
            assert_eq!(decoded[0].as_deref(), Some("s0"));
            assert_eq!(decoded[99].as_deref(), Some("s99"));
        }

        #[test]
        fn bit_widths_19_to_32_valid_and_oob_and_shared_page_dict_aux_guards() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();
            let tiers = [Tier::new(Isa::Scalar).unwrap(), Tier::detect()];

            let dict_len = 97usize;
            let strings: Vec<String> = (0..dict_len).map(|i| format!("w_{i}")).collect();
            let refs: Vec<&str> = strings.iter().map(String::as_str).collect();
            let dict_buf = build_dict_buffer(&refs);
            let dict_page = DictPage {
                buffer: &dict_buf,
                num_values: dict_len,
                is_sorted: false,
            };
            let mut dict_aux = Vec::new();
            assert_eq!(
                build_dict_aux_entries(&dict_page, true, &mut dict_aux).unwrap(),
                dict_len as u32
            );

            // Valid codes at every bit width 19..=32 (both RLE runs and bit-packed groups).
            let mut valid_indices = Vec::new();
            for i in 0..83usize {
                valid_indices.push(((i * 37 + 5) % dict_len) as u32);
            }
            valid_indices.extend(std::iter::repeat_n((dict_len - 1) as u32, 29));
            for i in 0..19usize {
                valid_indices.push((i % dict_len) as u32);
            }
            let total = valid_indices.len();

            for num_bits in 19u8..=32 {
                let encoded = encode_rle_indices(&valid_indices, num_bits);
                for &tier in &tiers {
                    let mut code_bufs = ColumnChunkBuffers::new(alloc.clone());
                    let mut dec = RleDictCodesDecoder::try_new_with_tier(
                        &encoded,
                        dict_len as u32,
                        &mut code_bufs,
                        tier,
                    )
                    .unwrap();
                    dec.skip(11).unwrap();
                    dec.push_slice(47).unwrap();
                    dec.push_nulls(3).unwrap();
                    dec.push_slice(total - 11 - 47).unwrap();
                    let codes = read_codes(&code_bufs);
                    assert_eq!(codes.len(), total - 11 + 3);
                    for (i, &expected) in valid_indices[11..58].iter().enumerate() {
                        assert_eq!(codes[i], expected as i32, "num_bits={num_bits}");
                    }
                    assert_eq!(&codes[47..50], &[NULL_CODE, NULL_CODE, NULL_CODE]);
                    for (i, &expected) in valid_indices[58..].iter().enumerate() {
                        assert_eq!(codes[50 + i], expected as i32, "num_bits={num_bits}");
                    }
                }
            }

            // OOB codes at bit widths 19, 24, 31, 32 including >= 2^31 and u32::MAX (bitpacked & RLE).
            let oob_cases: &[(u8, u32)] = &[
                (19, dict_len as u32),
                (19, (1u32 << 19) - 1),
                (24, (1u32 << 24) - 1),
                (31, (1u32 << 31) - 1),
                (32, 1u32 << 31),
                (32, u32::MAX),
            ];
            for &(num_bits, bad_code) in oob_cases {
                // Bit-packed group containing OOB code
                let mut bp = vec![0u32; 16];
                bp[11] = bad_code;
                let bp_encoded = encode_rle_indices(&bp, num_bits);
                // RLE run of OOB code
                let rle = vec![bad_code; 12];
                let rle_encoded = encode_rle_indices(&rle, num_bits);
                for encoded in [&bp_encoded, &rle_encoded] {
                    for &tier in &tiers {
                        let mut bufs = ColumnChunkBuffers::new(alloc.clone());
                        let mut dec = RleDictCodesDecoder::try_new_with_tier(
                            encoded,
                            dict_len as u32,
                            &mut bufs,
                            tier,
                        )
                        .unwrap();
                        let res = dec.push_slice(encoded.len().min(12));
                        assert!(
                            res.is_err(),
                            "expected OOB error for num_bits={num_bits}, bad_code={bad_code:#x}"
                        );
                    }
                }
            }

            // SharedPage::new_dict_aux rejects entry length >= (1 << 28) with zero leak.
            let oversized_hdr = (1u32 << 28).to_le_bytes();
            let bad_len_dict = DictPage {
                buffer: &oversized_hdr,
                num_values: 1,
                is_sorted: false,
            };
            assert!(SharedPage::new_dict_aux(&bad_len_dict, true, &alloc).is_err());

            // SharedPage::new_dict_aux OOM rollback leaves zero leaked bytes.
            drop(tas);
            let oom_tas = TestAllocatorState::new();
            let oom_alloc = oom_tas.allocator();
            oom_tas.set_mem_rss_limit(64); // dict_len (97) * 16 = 1552 > 64 -> charge_tracked fails
            assert!(SharedPage::new_dict_aux(&dict_page, true, &oom_alloc).is_err());
            assert_eq!(oom_tas.rss_mem_used(), 0);
        }

        #[test]
        fn offset_index_direct_seek_and_descending_window_dict_id_stability() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();

            let total_rows = 2_400usize;
            let vals_owned: Vec<Option<String>> = (0..total_rows)
                .map(|i| {
                    if i % 9 == 0 {
                        None
                    } else if i % 17 == 0 {
                        Some(String::new())
                    } else {
                        Some(format!("oi_val_{}", i % 23))
                    }
                })
                .collect();
            let vals_ref: Vec<Option<&str>> = vals_owned.iter().map(|s| s.as_deref()).collect();

            for compression in [PCompression::UNCOMPRESSED, PCompression::SNAPPY] {
                let file_bytes = write_varchar_parquet(
                    &vals_ref,
                    WriterVersion::PARQUET_1_0,
                    compression,
                    false,
                    true,
                    None,
                    Some(64),
                );
                let mut cursor = Cursor::new(file_bytes.as_slice());
                let decoder =
                    ParquetDecoder::read(alloc.clone(), &mut cursor, file_bytes.len() as u64)
                        .unwrap();
                let page_index =
                    FilePageIndex::from_file_metadata(&decoder.metadata, alloc.clone())
                        .expect("parquet-rs must write OffsetIndex");
                let col_meta = &decoder.metadata.row_groups[0].columns()[0];
                let (chunk_start, chunk_len) = col_meta.byte_range();
                let oi = page_index
                    .get_or_load_offset_index_from_file(
                        0,
                        0,
                        &file_bytes,
                        chunk_start,
                        chunk_len,
                        total_rows,
                    )
                    .expect("validated OffsetIndex must load");
                assert!(
                    oi.pages.len() >= 3,
                    "need >= 3 pages to exercise direct seek, got {}",
                    oi.pages.len()
                );

                let col_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
                let col_info = QdbMetaCol {
                    column_type: col_type,
                    column_top: 0,
                    format: None,
                    ascii: Some(true),
                    id: None,
                };
                let make_chunk = || ColumnChunk {
                    bytes: (&file_bytes[chunk_start as usize..(chunk_start + chunk_len) as usize])
                        .into(),
                    compression: col_meta.compression(),
                    descriptor: col_meta.descriptor().descriptor.clone(),
                    num_values: col_meta.num_values(),
                };

                // 1. try_direct_seek_range (window = None, sub-range covering middle pages)
                for allow_borrow in [true, false] {
                    let mut ctx = DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
                    ctx.allow_borrowed_data = allow_borrow;
                    let mut bufs = ColumnChunkBuffers::new(alloc.clone());
                    let rc = decode_column_chunk_with_options(
                        &mut ctx,
                        &mut bufs,
                        make_chunk(),
                        col_info,
                        DecodeColumnOptions {
                            row_lo: 600,
                            row_hi: 1_700,
                            column_name: "v",
                            row_group_index: 0,
                            reset_bufs: true,
                            records_top_rows: false,
                            window: None,
                            offset_index: Some(&oi),
                            page_index: Some(&page_index),
                            col_index: 0,
                            allow_borrowed_data: allow_borrow,
                            allow_borrowed_varchar: allow_borrow,
                            want_dict_codes: true,
                            want_aux_only: false,
                            defer_varchar_slice_fixup: false,
                            is_returning_chunk_rows: true,
                        },
                    )
                    .unwrap();
                    assert_eq!(rc, total_rows);
                    assert_ne!(bufs.dict_id, 0);
                    if compression == PCompression::UNCOMPRESSED {
                        assert_eq!(bufs.borrowed_dict_bytes, allow_borrow);
                    } else {
                        assert!(!bufs.borrowed_dict_bytes);
                    }
                    assert_eq!(decode_strings_from_dict_buf(&bufs), vals_owned[600..1_700]);
                }

                // 2. decode_window with OffsetIndex in DESCENDING order (DecodeProgress::begin(true))
                let mut progress = DecodeProgress::default();
                progress.begin(true);
                let mut ctx = DecodeContext::new(file_bytes.as_ptr(), file_bytes.len() as u64);
                ctx.allow_borrowed_data = true;
                let mut bufs = ColumnChunkBuffers::new(alloc.clone());
                let mut wpages = WindowPages::default();
                let mut seen_dict_id = 0u64;
                for &(lo, hi) in &[
                    (1_800usize, 2_400usize),
                    (1_200, 1_800),
                    (600, 1_200),
                    (0, 600),
                ] {
                    wpages.release();
                    let rc = decode_column_chunk_with_options(
                        &mut ctx,
                        &mut bufs,
                        make_chunk(),
                        col_info,
                        DecodeColumnOptions {
                            row_lo: lo,
                            row_hi: hi,
                            column_name: "v",
                            row_group_index: 0,
                            reset_bufs: true,
                            records_top_rows: false,
                            window: Some(WindowDecode::of(&mut progress, 0, &mut wpages)),
                            offset_index: Some(&oi),
                            page_index: Some(&page_index),
                            col_index: 0,
                            allow_borrowed_data: true,
                            allow_borrowed_varchar: true,
                            want_dict_codes: true,
                            want_aux_only: false,
                            defer_varchar_slice_fixup: false,
                            is_returning_chunk_rows: true,
                        },
                    )
                    .unwrap();
                    assert_eq!(rc, total_rows);
                    assert_ne!(bufs.dict_id, 0);
                    if seen_dict_id == 0 {
                        seen_dict_id = bufs.dict_id;
                    } else {
                        assert_eq!(
                            bufs.dict_id, seen_dict_id,
                            "descending OffsetIndex windows of same RG must share dict_id"
                        );
                    }
                    assert_eq!(decode_strings_from_dict_buf(&bufs), vals_owned[lo..hi]);
                }
            }
        }

        #[test]
        fn trailing_corrupt_dict_page_after_row_hi_and_last_filter_match_does_not_corrupt() {
            let tas = TestAllocatorState::new();
            let alloc = tas.allocator();

            let total_rows = 1_200usize;
            let vals_owned: Vec<Option<String>> = (0..total_rows)
                .map(|i| Some(format!("good_{}", i % 11)))
                .collect();
            let vals_ref: Vec<Option<&str>> = vals_owned.iter().map(|s| s.as_deref()).collect();
            let file_bytes = write_varchar_parquet(
                &vals_ref,
                WriterVersion::PARQUET_1_0,
                PCompression::UNCOMPRESSED,
                false,
                true,
                None,
                Some(64),
            );
            let mut cursor = Cursor::new(file_bytes.as_slice());
            let decoder =
                ParquetDecoder::read(alloc.clone(), &mut cursor, file_bytes.len() as u64).unwrap();
            let col_meta = &decoder.metadata.row_groups[0].columns()[0];
            let (chunk_start, chunk_len) = col_meta.byte_range();
            let raw_chunk = &file_bytes[chunk_start as usize..(chunk_start + chunk_len) as usize];

            // Build a second dictionary page with completely different strings.
            let poison_refs: Vec<Option<&str>> = (0..16)
                .map(|i| Some(if i % 2 == 0 { "POISON_A" } else { "POISON_B" }))
                .collect();
            let poison_file = write_varchar_parquet(
                &poison_refs,
                WriterVersion::PARQUET_1_0,
                PCompression::UNCOMPRESSED,
                false,
                true,
                None,
                None,
            );
            let mut pcursor = Cursor::new(poison_file.as_slice());
            let pdec = ParquetDecoder::read(alloc.clone(), &mut pcursor, poison_file.len() as u64)
                .unwrap();
            let pmeta = &pdec.metadata.row_groups[0].columns()[0];
            let (pstart, plen) = pmeta.byte_range();
            let poison_raw = &poison_file[pstart as usize..(pstart + plen) as usize];
            let poison_chunk = ColumnChunk {
                bytes: poison_raw.into(),
                compression: pmeta.compression(),
                descriptor: pmeta.descriptor().descriptor.clone(),
                num_values: pmeta.num_values(),
            };
            let (_, poison_dict) = poison_chunk.read_header_at(0).unwrap().unwrap();
            let poison_dict_bytes = &poison_raw[..poison_dict.end];

            // Split raw_chunk into [Dict0, Data0, rest...].
            let orig_chunk = ColumnChunk {
                bytes: raw_chunk.into(),
                compression: col_meta.compression(),
                descriptor: col_meta.descriptor().descriptor.clone(),
                num_values: col_meta.num_values(),
            };
            let (first_page, dict0) = orig_chunk.read_header_at(0).unwrap().unwrap();
            assert!(matches!(first_page, SlicedPage::Dict(_)));
            let (second_page, data0) = orig_chunk.read_header_at(dict0.end).unwrap().unwrap();
            let data0_rows = match second_page {
                SlicedPage::Data(p) => p.num_values(),
                _ => panic!("expected first data page after dict"),
            };
            assert!(data0_rows > 4 && data0_rows < total_rows);

            // Corrupt chunk: [Dict0, Data0, POISON_Dict1, Data1...]
            let mut corrupt_bytes = Vec::new();
            corrupt_bytes.extend_from_slice(&raw_chunk[..data0.end]);
            corrupt_bytes.extend_from_slice(poison_dict_bytes);
            corrupt_bytes.extend_from_slice(&raw_chunk[data0.end..]);

            let make_corrupt_chunk = || ColumnChunk {
                bytes: corrupt_bytes.as_slice().into(),
                compression: col_meta.compression(),
                descriptor: col_meta.descriptor().descriptor.clone(),
                num_values: col_meta.num_values(),
            };
            let col_type = ColumnType::new(ColumnTypeTag::VarcharSlice, 0);
            let col_info = QdbMetaCol {
                column_type: col_type,
                column_top: 0,
                format: None,
                ascii: Some(true),
                id: None,
            };

            // 1. Range decode [0, data0_rows) breaks after Data0 before reaching POISON_Dict1.
            let mut ctx = DecodeContext::new(corrupt_bytes.as_ptr(), corrupt_bytes.len() as u64);
            let mut bufs = ColumnChunkBuffers::new(alloc.clone());
            decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_corrupt_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: data0_rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_ne!(bufs.dict_id, 0);
            assert_eq!(
                decode_strings_from_dict_buf(&bufs),
                vals_owned[..data0_rows]
            );

            // 2. Filtered decode matching rows only inside Data0 breaks before POISON_Dict1.
            let filter: Vec<i64> = vec![0, 2, (data0_rows - 1) as i64];
            decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                make_corrupt_chunk(),
                col_info,
                &filter,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: total_rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )
            .unwrap();
            assert_ne!(bufs.dict_id, 0);
            let expected_filtered: Vec<Option<String>> = filter
                .iter()
                .map(|&r| vals_owned[r as usize].clone())
                .collect();
            assert_eq!(decode_strings_from_dict_buf(&bufs), expected_filtered);

            // 3. Full range [0, total_rows) sees duplicate DictPage before row_hi -> pre-check
            // disables dict codes (`bufs.dict_id == 0`) and standard decode rejects the OOB codes
            // against the 2-entry poison dict cleanly without panic.
            let full_res = decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_corrupt_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: total_rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 0,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            );
            assert!(full_res.is_err());
            assert_eq!(bufs.dict_id, 0);
        }
    }

    #[test]
    fn build_dict_aux_entries_sets_per_entry_ascii_flags() {
        let entries: &[&[u8]] = &[
            b"",
            b"short",
            b"https://example.com/longer-ascii-url-crossing-32-and-64-byte-boundaries/item/12345",
            "caf\u{00e9}".as_bytes(),
            "\u{2603}snow".as_bytes(),
            "emoji\u{1f600}".as_bytes(),
            "trailing_high_bit_after_64_bytes_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\u{00ff}".as_bytes(),
        ];
        let mut dict_buf = Vec::new();
        for &s in entries {
            dict_buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
            dict_buf.extend_from_slice(s);
        }
        let dict_page = DictPage {
            buffer: &dict_buf,
            num_values: entries.len(),
            is_sorted: false,
        };
        let mut out = Vec::new();
        let len = build_dict_aux_entries(&dict_page, false, &mut out).unwrap();
        assert_eq!(len as usize, entries.len());
        for (i, &s) in entries.iter().enumerate() {
            let expected_flags = if s.is_ascii() { 3u64 } else { 1u64 };
            let expected_header = ((s.len() as u64) << 4) | expected_flags;
            assert_eq!(out[i][0], expected_header, "entry {i} ({s:?})");
        }
        // Metadata ascii=true marks all entries ASCII without scanning payload bytes.
        let mut out_ascii = Vec::new();
        build_dict_aux_entries(&dict_page, true, &mut out_ascii).unwrap();
        for (i, &s) in entries.iter().enumerate() {
            assert_eq!(out_ascii[i][0], ((s.len() as u64) << 4) | 3u64);
        }
    }
}
