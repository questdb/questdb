//! Specialized decoder for RLE-dictionary-encoded VarcharSlice columns.
//!
//! Combines SIMD RLE index decoding ([`SimdRleStream`]) with hoisted dictionary
//! bounds checking and 4x-unrolled 16-byte `copy_nonoverlapping` aux gathers,
//! eliminating both per-element bounds checks and alignment UB.

#[cfg(test)]
use crate::kernel::simd::Tier;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_sink::{Pushable, SparseRows, Values};
use crate::parquet_read::decode::make_room;
use crate::parquet_read::decoders::dictionary::BaseVarDictDecoder;
use crate::parquet_read::decoders::simd_unpack::{
    report_oob_u16, report_oob_u32, report_oob_u8, PackConsumer, RleBatchConsumer, SimdRleStream,
    NARROW_STEP, WIDE_STEP,
};
use crate::parquet_read::decoders::spread::spread;
use crate::parquet_read::decoders::try_reserve_dict_values;
use crate::parquet_read::page::{DictPage, ValuePosition};
use crate::parquet_read::ColumnChunkBuffers;
use crate::parquet_write::varchar::SLICE_NULL_HEADER;
use std::ptr;

const AUX_ENTRY_SIZE: usize = 16;

const _: () = assert!(std::mem::size_of::<[u64; 2]>() == AUX_ENTRY_SIZE);

pub struct RleDictVarcharSliceDecoder<'a> {
    buffers: &'a mut ColumnChunkBuffers,
    /// Pre-computed aux entries for each dict value: `[len_and_flags, ptr]`.
    dict_aux: Vec<[u64; 2]>,
    null_entry: [u64; 2],
    dict_len: u32,
    stream: SimdRleStream<'a>,
}

struct VarcharSliceGather {
    dict_aux_ptr: *const u8,
    dict_len: u32,
    aux_dst: *mut u8,
    written: usize,
}

impl VarcharSliceGather {
    #[inline(always)]
    fn gather_u8_unchecked(&mut self, indices: &[u8]) {
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `self.written + indices.len()` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let len = indices.len();
        let ptr = indices.as_ptr();
        let mut i = 0usize;
        while i + 4 <= len {
            // SAFETY: caller verified every index `< dict_len`; `dict_aux` holds `dict_len`
            // 16-byte entries; `aux_dst` and `dict_aux` do not overlap.
            unsafe {
                let i0 = *ptr.add(i) as usize;
                let i1 = *ptr.add(i + 1) as usize;
                let i2 = *ptr.add(i + 2) as usize;
                let i3 = *ptr.add(i + 3) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(i0 * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i1 * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i2 * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i3 * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
            i += 4;
        }
        while i < len {
            // SAFETY: as above.
            unsafe {
                let idx = *ptr.add(i) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(idx * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                dst = dst.add(AUX_ENTRY_SIZE);
            }
            i += 1;
        }
        self.written += len;
    }

    #[inline(always)]
    fn gather_u16_unchecked(&mut self, indices: &[u16]) {
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `self.written + indices.len()` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let len = indices.len();
        let ptr = indices.as_ptr();
        let mut i = 0usize;
        while i + 4 <= len {
            // SAFETY: caller verified every index `< dict_len`; `dict_aux` and `aux_dst` are disjoint.
            unsafe {
                let i0 = *ptr.add(i) as usize;
                let i1 = *ptr.add(i + 1) as usize;
                let i2 = *ptr.add(i + 2) as usize;
                let i3 = *ptr.add(i + 3) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(i0 * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i1 * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i2 * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i3 * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
            i += 4;
        }
        while i < len {
            // SAFETY: as above.
            unsafe {
                let idx = *ptr.add(i) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(idx * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                dst = dst.add(AUX_ENTRY_SIZE);
            }
            i += 1;
        }
        self.written += len;
    }

    #[inline(always)]
    fn gather_u32_unchecked(&mut self, indices: &[u32]) {
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `self.written + indices.len()` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let len = indices.len();
        let ptr = indices.as_ptr();
        let mut i = 0usize;
        while i + 4 <= len {
            // SAFETY: caller verified every index `< dict_len`; `dict_aux` and `aux_dst` are disjoint.
            unsafe {
                let i0 = *ptr.add(i) as usize;
                let i1 = *ptr.add(i + 1) as usize;
                let i2 = *ptr.add(i + 2) as usize;
                let i3 = *ptr.add(i + 3) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(i0 * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i1 * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i2 * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(i3 * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
            i += 4;
        }
        while i < len {
            // SAFETY: as above.
            unsafe {
                let idx = *ptr.add(i) as usize;
                ptr::copy_nonoverlapping(dict_ptr.add(idx * AUX_ENTRY_SIZE), dst, AUX_ENTRY_SIZE);
                dst = dst.add(AUX_ENTRY_SIZE);
            }
            i += 1;
        }
        self.written += len;
    }
}

impl PackConsumer for VarcharSliceGather {
    #[inline(always)]
    fn consume_u8_full<const CHECK_BOUNDS: bool>(
        &mut self,
        indices: &[u8; NARROW_STEP],
        max_idx: u32,
    ) -> ParquetResult<()> {
        if CHECK_BOUNDS && max_idx >= self.dict_len {
            return Err(report_oob_u8(indices, self.dict_len));
        }
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `NARROW_STEP` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let (chunks, _) = indices.as_chunks::<4>();
        for chunk in chunks {
            // SAFETY: every index `< dict_len`; `dict_aux` and `aux_dst` do not overlap.
            unsafe {
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[0] as usize * AUX_ENTRY_SIZE),
                    dst,
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[1] as usize * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[2] as usize * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[3] as usize * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
        }
        self.written += NARROW_STEP;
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
        self.gather_u8_unchecked(&indices[..len]);
        Ok(())
    }

    #[inline(always)]
    fn consume_bytes_unchecked(&mut self, bytes: &[u8]) {
        self.gather_u8_unchecked(bytes);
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
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `WIDE_STEP` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let (chunks, _) = indices.as_chunks::<4>();
        for chunk in chunks {
            // SAFETY: every index `< dict_len`; `dict_aux` and `aux_dst` do not overlap.
            unsafe {
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[0] as usize * AUX_ENTRY_SIZE),
                    dst,
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[1] as usize * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[2] as usize * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[3] as usize * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
        }
        self.written += WIDE_STEP;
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
        self.gather_u16_unchecked(&indices[..len]);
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
        let dict_ptr = self.dict_aux_ptr;
        // SAFETY: `aux_dst` has reserved room for `WIDE_STEP` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let (chunks, _) = indices.as_chunks::<4>();
        for chunk in chunks {
            // SAFETY: every index `< dict_len`; `dict_aux` and `aux_dst` do not overlap.
            unsafe {
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[0] as usize * AUX_ENTRY_SIZE),
                    dst,
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[1] as usize * AUX_ENTRY_SIZE),
                    dst.add(AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[2] as usize * AUX_ENTRY_SIZE),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    dict_ptr.add(chunk[3] as usize * AUX_ENTRY_SIZE),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
        }
        self.written += WIDE_STEP;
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
        self.gather_u32_unchecked(&indices[..len]);
        Ok(())
    }
}

impl RleBatchConsumer for VarcharSliceGather {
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
        let mut entry = [0u8; AUX_ENTRY_SIZE];
        // SAFETY: `value < dict_len`, `dict_aux` holds `dict_len` 16-byte entries.
        unsafe {
            ptr::copy_nonoverlapping(
                self.dict_aux_ptr.add(value as usize * AUX_ENTRY_SIZE),
                entry.as_mut_ptr(),
                AUX_ENTRY_SIZE,
            );
        }
        // SAFETY: `aux_dst` has reserved room for `self.written + count` entries.
        let mut dst = unsafe { self.aux_dst.add(self.written * AUX_ENTRY_SIZE) };
        let mut i = 0usize;
        while i + 4 <= count {
            // SAFETY: `dst` stays within reserved `aux_vec` capacity.
            unsafe {
                ptr::copy_nonoverlapping(entry.as_ptr(), dst, AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(entry.as_ptr(), dst.add(AUX_ENTRY_SIZE), AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(
                    entry.as_ptr(),
                    dst.add(2 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                ptr::copy_nonoverlapping(
                    entry.as_ptr(),
                    dst.add(3 * AUX_ENTRY_SIZE),
                    AUX_ENTRY_SIZE,
                );
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
            i += 4;
        }
        while i < count {
            // SAFETY: as above.
            unsafe {
                ptr::copy_nonoverlapping(entry.as_ptr(), dst, AUX_ENTRY_SIZE);
                dst = dst.add(AUX_ENTRY_SIZE);
            }
            i += 1;
        }
        self.written += count;
        Ok(())
    }

    #[inline(always)]
    fn consume_u8_slice(&mut self, indices: &[u8], check_bounds: bool) -> ParquetResult<()> {
        if check_bounds {
            if let Some(max_idx) = indices.iter().copied().max() {
                if (max_idx as u32) >= self.dict_len {
                    return Err(report_oob_u8(indices, self.dict_len));
                }
            }
        }
        self.gather_u8_unchecked(indices);
        Ok(())
    }

    #[inline(always)]
    fn consume_u32_slice(&mut self, indices: &[u32], check_bounds: bool) -> ParquetResult<()> {
        if check_bounds {
            if let Some(max_idx) = indices.iter().copied().max() {
                if max_idx >= self.dict_len {
                    return Err(report_oob_u32(indices, self.dict_len));
                }
            }
        }
        self.gather_u32_unchecked(indices);
        Ok(())
    }
}

impl<'a> RleDictVarcharSliceDecoder<'a> {
    pub fn try_new(
        buffer: &'a [u8],
        dict_page: &'a DictPage<'a>,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
    ) -> ParquetResult<Self> {
        Self::build(buffer, dict_page, buffers, ascii, false, None)
    }

    /// Builds an aux-only dictionary decoder that writes `[header_with_len_and_flags, 0]`
    /// without scanning UTF-8 bytes or retaining pointers into `dict_page`.
    pub fn try_new_aux_only(
        buffer: &'a [u8],
        dict_page: &'a DictPage<'a>,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
    ) -> ParquetResult<Self> {
        Self::build(buffer, dict_page, buffers, ascii, true, None)
    }

    #[cfg(test)]
    fn try_new_with_tier(
        buffer: &'a [u8],
        dict_page: &'a DictPage<'a>,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
        tier: Tier,
    ) -> ParquetResult<Self> {
        Self::build(buffer, dict_page, buffers, ascii, false, Some(tier))
    }

    fn build(
        buffer: &'a [u8],
        dict_page: &'a DictPage<'a>,
        buffers: &'a mut ColumnChunkBuffers,
        ascii: bool,
        is_aux_only: bool,
        tier_override: Option<crate::kernel::simd::Tier>,
    ) -> ParquetResult<Self> {
        let dict_decoder = BaseVarDictDecoder::try_new(dict_page)?;

        // dict_values.len() is bounded by BaseVarDictDecoder's num_values guard
        // (<= dict buffer.len()/4), but for a multi-GiB decompressed dict page
        // that is still ~4x the buffer (16 bytes per aux entry); reserve fallibly
        // so an oversized dict surfaces a recoverable OutOfMemory error instead of
        // aborting the JVM via an infallible Vec::with_capacity.
        let mut dict_aux: Vec<[u64; 2]> =
            try_reserve_dict_values(dict_decoder.dict_values.len(), "dictionary aux entries")?;
        let tier = tier_override.unwrap_or_else(crate::kernel::simd::Tier::detect);
        for &value in &dict_decoder.dict_values {
            if value.len() >= (1usize << 28) {
                return Err(fmt_err!(
                    Layout,
                    "dictionary value length {} exceeds 28-bit header capacity",
                    value.len()
                ));
            }
            let len = value.len() as u32;
            let is_ascii = if is_aux_only {
                ascii || len == 0
            } else {
                ascii || crate::parquet_read::decoders::ascii::is_ascii_bytes_with_tier(value, tier)
            };
            let header: u32 = (len << 4) | if is_ascii { 3 } else { 1 };
            let ptr = if is_aux_only {
                0u64
            } else {
                value.as_ptr() as u64
            };
            dict_aux.push([header as u64, ptr]);
        }

        let null_entry = [SLICE_NULL_HEADER as u64, 0u64];
        let dict_len = dict_decoder.dict_values.len() as u32;

        let (&num_bits, payload) = buffer
            .split_first()
            .ok_or_else(|| fmt_err!(Layout, "empty RLE dictionary buffer"))?;
        // For num_bits == 0, the caller controls how many values are consumed
        // via push/push_slice, so usize::MAX models an unbounded constant-0 run.
        let stream = match tier_override {
            Some(tier) => {
                SimdRleStream::new_with_tier(payload, num_bits as usize, usize::MAX, dict_len, tier)
            }
            None => SimdRleStream::new(payload, num_bits as usize, usize::MAX, dict_len),
        };
        Ok(Self { buffers, dict_aux, null_entry, dict_len, stream })
    }

    #[inline(always)]
    fn write_aux_entry(aux_ptr: *mut u8, entry: &[u64; 2]) {
        // SAFETY: `entry` is 16 bytes, `aux_ptr` has room for 16 bytes, and
        // `copy_nonoverlapping` on byte pointers has no alignment requirement.
        unsafe {
            ptr::copy_nonoverlapping(entry.as_ptr().cast::<u8>(), aux_ptr, AUX_ENTRY_SIZE);
        }
    }
}

impl Pushable for RleDictVarcharSliceDecoder<'_> {
    const SPREADS: bool = true;

    fn reserve(&mut self, count: usize) -> ParquetResult<()> {
        let reserve_bytes = count
            .checked_mul(AUX_ENTRY_SIZE)
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        make_room(&mut self.buffers.aux_vec, reserve_bytes, 1)
    }

    #[inline]
    fn push(&mut self) -> ParquetResult<()> {
        let idx = self.stream.next_index()?;
        if idx < self.dict_len {
            let base_len = self.buffers.aux_vec.len();
            // SAFETY: `idx < dict_len == dict_aux.len()` and `reserve()` ensured capacity.
            unsafe {
                let src = self
                    .dict_aux
                    .as_ptr()
                    .cast::<u8>()
                    .add(idx as usize * AUX_ENTRY_SIZE);
                let dst = self.buffers.aux_vec.as_mut_ptr().add(base_len);
                ptr::copy_nonoverlapping(src, dst, AUX_ENTRY_SIZE);
                self.buffers.aux_vec.set_len(base_len + AUX_ENTRY_SIZE);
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
        let base_len = self.buffers.aux_vec.len();
        // SAFETY: `reserve()` ensured room for at least 16 bytes.
        unsafe {
            let aux_ptr = self.buffers.aux_vec.as_mut_ptr().add(base_len);
            Self::write_aux_entry(aux_ptr, &self.null_entry);
            self.buffers.aux_vec.set_len(base_len + AUX_ENTRY_SIZE);
        }
        Ok(())
    }

    #[inline(always)]
    fn push_nulls(&mut self, count: usize) -> ParquetResult<()> {
        if count == 0 {
            return Ok(());
        }
        let reserve_bytes = count
            .checked_mul(AUX_ENTRY_SIZE)
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        let base_len = self.buffers.aux_vec.len();
        if self.buffers.aux_vec.capacity() - base_len < reserve_bytes {
            self.buffers.aux_vec.reserve(reserve_bytes)?;
        }
        let null_bytes = self.null_entry.as_ptr().cast::<u8>();
        // SAFETY: `aux_vec` has at least `reserve_bytes` spare capacity after `base_len`.
        let mut dst = unsafe { self.buffers.aux_vec.as_mut_ptr().add(base_len) };
        let mut i = 0usize;
        while i + 4 <= count {
            unsafe {
                ptr::copy_nonoverlapping(null_bytes, dst, AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(null_bytes, dst.add(AUX_ENTRY_SIZE), AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(null_bytes, dst.add(2 * AUX_ENTRY_SIZE), AUX_ENTRY_SIZE);
                ptr::copy_nonoverlapping(null_bytes, dst.add(3 * AUX_ENTRY_SIZE), AUX_ENTRY_SIZE);
                dst = dst.add(4 * AUX_ENTRY_SIZE);
            }
            i += 4;
        }
        while i < count {
            unsafe {
                ptr::copy_nonoverlapping(null_bytes, dst, AUX_ENTRY_SIZE);
                dst = dst.add(AUX_ENTRY_SIZE);
            }
            i += 1;
        }
        // SAFETY: `count * AUX_ENTRY_SIZE` bytes were written right after `base_len`.
        unsafe {
            self.buffers.aux_vec.set_len(base_len + reserve_bytes);
        }
        Ok(())
    }

    #[inline(always)]
    fn push_slice(&mut self, count: usize) -> ParquetResult<()> {
        self.push_values(Values::Next(count))
    }

    fn push_values(&mut self, values: Values<'_>) -> ParquetResult<()> {
        let reserve_bytes = values
            .count()
            .checked_mul(AUX_ENTRY_SIZE)
            .ok_or_else(|| fmt_err!(Layout, "requested reserve size exceeds usize limits"))?;
        let base_len = self.buffers.aux_vec.len();
        if self.buffers.aux_vec.capacity() - base_len < reserve_bytes {
            self.buffers.aux_vec.reserve(reserve_bytes)?;
        }
        // SAFETY: `aux_vec` has at least `reserve_bytes` spare bytes after `base_len`.
        let aux_dst = unsafe { self.buffers.aux_vec.as_mut_ptr().add(base_len) };
        let mut gather = VarcharSliceGather {
            dict_aux_ptr: self.dict_aux.as_ptr().cast::<u8>(),
            dict_len: self.dict_len,
            aux_dst,
            written: 0,
        };
        let res = self.stream.consume(values, &mut gather);
        // SAFETY: `gather.written` entries (16 bytes each), no more than there are values, were
        // initialized.
        unsafe {
            self.buffers
                .aux_vec
                .set_len(base_len + gather.written * AUX_ENTRY_SIZE);
        }
        res
    }

    fn push_sparse(&mut self, rows: SparseRows<'_>, values: Values<'_>) -> ParquetResult<()> {
        self.reserve(rows.len)?;
        let base_len = self.buffers.aux_vec.len();
        // SAFETY: `reserve()` ensured the memory of the rows, the last of which take the entries. Those
        // of aux_vec are aligned as entries are, since it holds nothing else.
        unsafe {
            let out = self.buffers.aux_vec.as_mut_ptr().add(base_len);
            let mut gather = VarcharSliceGather {
                dict_aux_ptr: self.dict_aux.as_ptr().cast::<u8>(),
                dict_len: self.dict_len,
                aux_dst: out.add((rows.len - rows.values) * AUX_ENTRY_SIZE),
                written: 0,
            };
            self.stream.consume(values, &mut gather)?;
            spread(out.cast(), &rows, self.null_entry);
            self.buffers
                .aux_vec
                .set_len(base_len + rows.len * AUX_ENTRY_SIZE);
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
    use crate::allocator::TestAllocatorState;
    use crate::parquet_read::column_sink::Pushable;
    use crate::parquet_read::decoders::rle_dict_varchar_slice::RleDictVarcharSliceDecoder;
    use crate::parquet_read::page::DictPage;
    use crate::parquet_read::ColumnChunkBuffers;

    fn build_dict_page_buffer(values: &[&[u8]]) -> Vec<u8> {
        let mut buf = Vec::new();
        for v in values {
            buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
            buf.extend_from_slice(v);
        }
        buf
    }

    fn make_dict_page(buffer: &[u8], num_values: usize) -> DictPage<'_> {
        DictPage { buffer, num_values, is_sorted: false }
    }

    fn create_test_buffers(allocator: &crate::allocator::QdbAllocator) -> ColumnChunkBuffers {
        ColumnChunkBuffers::new(allocator.clone())
    }

    fn encode_rle_data(values: &[u32], num_bits: u8) -> Vec<u8> {
        let mut buffer = vec![num_bits];
        parquet2::encoding::hybrid_rle::encode_u32(
            &mut buffer,
            values.iter().copied(),
            values.len(),
            num_bits as u32,
        )
        .unwrap();
        buffer
    }

    /// Manually craft an RLE-encoded buffer containing a single RLE run.
    /// The parquet2 encoder only produces bitpacked runs, so this is the
    /// only way to exercise the `HybridEncoded::Rle` decode path.
    ///
    /// Wire format: [num_bits, indicator_uleb128, value_bytes...]
    /// where indicator = run_length << 1 (even = RLE), and value is
    /// ceil8(num_bits) bytes in little-endian.
    fn encode_rle_run(value: u32, run_length: usize, num_bits: u8) -> Vec<u8> {
        let mut buf = vec![num_bits];
        // Indicator = run_length << 1 (bit 0 = 0 means RLE), single-byte ULEB128
        let indicator = (run_length << 1) as u8;
        buf.push(indicator);
        // Write the value in ceil8(num_bits) bytes, little-endian
        let rle_bytes = (num_bits as usize).div_ceil(8);
        buf.extend_from_slice(&value.to_le_bytes()[..rle_bytes]);
        buf
    }

    /// Craft an RLE buffer with two consecutive RLE runs.
    fn encode_two_rle_runs(
        value1: u32,
        run_length1: usize,
        value2: u32,
        run_length2: usize,
        num_bits: u8,
    ) -> Vec<u8> {
        let mut buf = vec![num_bits];
        let rle_bytes = (num_bits as usize).div_ceil(8);

        for &(value, run_length) in &[(value1, run_length1), (value2, run_length2)] {
            let indicator = (run_length << 1) as u8;
            buf.push(indicator);
            buf.extend_from_slice(&value.to_le_bytes()[..rle_bytes]);
        }
        buf
    }

    fn read_aux_entries(buffers: &ColumnChunkBuffers) -> Vec<[u64; 2]> {
        buffers
            .aux_vec
            .chunks(16)
            .map(|c| {
                let lo = u64::from_le_bytes(c[0..8].try_into().unwrap());
                let hi = u64::from_le_bytes(c[8..16].try_into().unwrap());
                [lo, hi]
            })
            .collect()
    }

    fn expected_header(value: &[u8], ascii: bool) -> u64 {
        let len = value.len() as u32;
        let flags: u32 = if ascii || len == 0 { 3 } else { 1 };
        ((len << 4) | flags) as u64
    }

    fn extract_headers(entries: &[[u64; 2]]) -> Vec<u64> {
        entries.iter().map(|e| e[0]).collect()
    }

    const NULL_HEADER: u64 = 4;

    // --- Basic push ---

    #[test]
    fn test_push_single_values() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aaa", b"bbb", b"ccc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 1, 2, 1, 0], 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        for _ in 0..5 {
            decoder.push().unwrap();
        }

        let entries = read_aux_entries(&buffers);
        let expected = vec![
            expected_header(b"aaa", true),
            expected_header(b"bbb", true),
            expected_header(b"ccc", true),
            expected_header(b"bbb", true),
            expected_header(b"aaa", true),
        ];
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_push_single_entry_dict() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"only"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0]; // zero bit width

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();

        for _ in 0..10 {
            decoder.push().unwrap();
        }

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 10);
        let exp = expected_header(b"only", true);
        for entry in &entries {
            assert_eq!(entry[0], exp);
        }
    }

    // --- push_slice ---

    #[test]
    fn test_push_slice_basic() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc", b"dddd", b"eeeee"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0, 1, 2, 3, 4, 4, 3, 2, 1, 0];
        let encoded = encode_rle_data(&indices, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();
        decoder.push_slice(10).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = [
            b"a" as &[u8],
            b"bb",
            b"ccc",
            b"dddd",
            b"eeeee",
            b"eeeee",
            b"dddd",
            b"ccc",
            b"bb",
            b"a",
        ]
        .iter()
        .map(|v| expected_header(v, true))
        .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_push_slice_repeated() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"val1", b"val2"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0; 50];
        let encoded = encode_rle_data(&indices, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(50).unwrap();
        decoder.push_slice(50).unwrap();

        let entries = read_aux_entries(&buffers);
        let exp = expected_header(b"val1", true);
        assert_eq!(extract_headers(&entries), vec![exp; 50]);
    }

    #[test]
    fn test_push_slice_8bit_indices() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: Vec<Vec<u8>> =
            (0..200).map(|i| format!("v_{i:03}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);
        let dict_page = make_dict_page(&dict_buf, dict_refs.len());

        let indices: Vec<u32> = (0..200).map(|i| i as u32).collect();
        let encoded = encode_rle_data(&indices, 8);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(200).unwrap();
        decoder.push_slice(200).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = dict_refs.iter().map(|v| expected_header(v, true)).collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_push_slice_zero_count() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 1, 2], 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(0).unwrap();
        decoder.push_slice(0).unwrap();
        assert_eq!(read_aux_entries(&buffers).len(), 0);
    }

    #[test]
    fn test_push_slice_multiple_calls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc", b"dddd", b"eeeee"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0, 1, 2, 3, 4, 0, 1, 2, 3, 4];
        let encoded = encode_rle_data(&indices, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();
        decoder.push_slice(3).unwrap();
        decoder.push_slice(4).unwrap();
        decoder.push_slice(3).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = [
            b"a" as &[u8],
            b"bb",
            b"ccc",
            b"dddd",
            b"eeeee",
            b"a",
            b"bb",
            b"ccc",
            b"dddd",
            b"eeeee",
        ]
        .iter()
        .map(|v| expected_header(v, true))
        .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- push_null / push_nulls ---

    #[test]
    fn test_push_null() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"x"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();
        decoder.push_null().unwrap();
        decoder.push_null().unwrap();
        decoder.push_null().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 3);
        for entry in &entries {
            assert_eq!(entry[0], NULL_HEADER);
            assert_eq!(entry[1], 0);
        }
    }

    #[test]
    fn test_push_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"x"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(7).unwrap();
        decoder.push_nulls(7).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 7);
        for entry in &entries {
            assert_eq!(entry[0], NULL_HEADER);
            assert_eq!(entry[1], 0);
        }
    }

    #[test]
    fn test_push_nulls_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"x"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(0).unwrap();
        decoder.push_nulls(0).unwrap();
        assert_eq!(read_aux_entries(&buffers).len(), 0);
    }

    // --- skip ---

    #[test]
    fn test_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc", b"dddd", b"eeeee"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0, 1, 2, 3, 4];
        let encoded = encode_rle_data(&indices, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();
        decoder.skip(2).unwrap();
        decoder.push_slice(3).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = [b"ccc" as &[u8], b"dddd", b"eeeee"]
            .iter()
            .map(|v| expected_header(v, true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_skip_zero() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 1, 2], 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.skip(0).unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries[0][0], expected_header(b"a", true));
    }

    #[test]
    fn test_skip_all() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 1, 2, 0, 1], 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.skip(5).unwrap();
        assert_eq!(read_aux_entries(&buffers).len(), 0);
    }

    #[test]
    fn test_skip_large_across_runs() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_strings: Vec<Vec<u8>> = (0..16).map(|i| format!("v{i:02}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);

        let values: Vec<u32> = (0..200).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&values, 4);

        for skip in [0, 1, 31, 32, 33, 63, 64, 65, 99, 100, 150, 199] {
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut buffers = create_test_buffers(&allocator);
            let remaining = 200 - skip;
            let to_read = remaining.min(5);

            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true)
                    .unwrap();
            decoder.reserve(to_read).unwrap();
            decoder.skip(skip).unwrap();
            decoder.push_slice(to_read).unwrap();

            let entries = read_aux_entries(&buffers);
            let expected: Vec<u64> = (skip..skip + to_read)
                .map(|i| expected_header(dict_refs[i % 16], true))
                .collect();
            assert_eq!(extract_headers(&entries), expected, "skip={skip}");
        }
    }

    // --- Mixed operations ---

    #[test]
    fn test_mixed_push_null_skip() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc", b"dddd", b"eeeee", b"f", b"gg", b"hhh"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2, 3, 4, 5, 6, 7];
        let encoded = encode_rle_data(&indices, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();

        // push_slice(2): indices 0,1 -> "a", "bb"
        decoder.push_slice(2).unwrap();
        // push_nulls(2): [NULL, NULL]
        decoder.push_nulls(2).unwrap();
        // skip(3): indices 2,3,4 -> skipped
        decoder.skip(3).unwrap();
        // push(): index 5 -> "f"
        decoder.push().unwrap();
        // push_null(): [NULL]
        decoder.push_null().unwrap();
        // push_slice(3): indices 6,7,8(=0) -> "gg", "hhh", "a"
        decoder.push_slice(3).unwrap();
        // skip(2): indices 9,10(=1,2) -> skipped
        decoder.skip(2).unwrap();
        // push(): index 11(=3) -> "dddd"
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        let expected_headers = vec![
            expected_header(b"a", true),
            expected_header(b"bb", true),
            NULL_HEADER,
            NULL_HEADER,
            expected_header(b"f", true),
            NULL_HEADER,
            expected_header(b"gg", true),
            expected_header(b"hhh", true),
            expected_header(b"a", true),
            expected_header(b"dddd", true),
        ];
        assert_eq!(extract_headers(&entries), expected_headers);

        // Verify null pointers are zero
        assert_eq!(entries[2][1], 0);
        assert_eq!(entries[3][1], 0);
        assert_eq!(entries[5][1], 0);
    }

    #[test]
    fn test_interleaved_push_and_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb", b"cc", b"dd"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = vec![0, 1, 2, 3, 0, 1, 2, 3];
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push().unwrap(); // aa
        decoder.push_slice(2).unwrap(); // bb, cc
        decoder.push().unwrap(); // dd
        decoder.push().unwrap(); // aa
        decoder.push_slice(3).unwrap(); // bb, cc, dd

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = [
            b"aa" as &[u8],
            b"bb",
            b"cc",
            b"dd",
            b"aa",
            b"bb",
            b"cc",
            b"dd",
        ]
        .iter()
        .map(|v| expected_header(v, true))
        .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Zero bit width ---

    #[test]
    fn test_zero_bit_width_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"constant"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(100).unwrap();
        decoder.push_slice(100).unwrap();

        let entries = read_aux_entries(&buffers);
        let exp = expected_header(b"constant", true);
        assert_eq!(extract_headers(&entries), vec![exp; 100]);
    }

    #[test]
    fn test_zero_bit_width_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"val"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();
        decoder.skip(15).unwrap();
        decoder.push_slice(5).unwrap();

        let entries = read_aux_entries(&buffers);
        let exp = expected_header(b"val", true);
        assert_eq!(extract_headers(&entries), vec![exp; 5]);
    }

    #[test]
    fn test_zero_bit_width_mixed() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"v"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded: Vec<u8> = vec![0];

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push().unwrap(); // v
        decoder.skip(3).unwrap();
        decoder.push_null().unwrap(); // NULL
        decoder.push_slice(3).unwrap(); // v, v, v
        decoder.skip(5).unwrap();
        decoder.push_nulls(2).unwrap(); // NULL, NULL
        decoder.push().unwrap(); // v

        let entries = read_aux_entries(&buffers);
        let v = expected_header(b"v", true);
        let expected = vec![v, NULL_HEADER, v, v, v, NULL_HEADER, NULL_HEADER, v];
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Large data ---

    #[test]
    fn test_large_bitpacked() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: Vec<Vec<u8>> = (0..16)
            .map(|i| format!("val_{i:02}").into_bytes())
            .collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);
        let dict_page = make_dict_page(&dict_buf, dict_refs.len());

        let indices: Vec<u32> = (0..1000).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&indices, 4);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(1000).unwrap();
        decoder.push_slice(1000).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..1000)
            .map(|i| expected_header(dict_refs[i % 16], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_large_incremental_reads() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: Vec<Vec<u8>> = (0..8).map(|i| format!("s{i}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);
        let dict_page = make_dict_page(&dict_buf, dict_refs.len());

        let indices: Vec<u32> = (0..500).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&indices, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(500).unwrap();

        for _ in 0..50 {
            decoder.push_slice(10).unwrap();
        }

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..500)
            .map(|i| expected_header(dict_refs[i % 8], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_large_push_one_by_one() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"w", b"x", b"y", b"z"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = (0..200).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(200).unwrap();

        for _ in 0..200 {
            decoder.push().unwrap();
        }

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..200)
            .map(|i| expected_header(dict_strings[i % 4], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Run boundaries ---

    #[test]
    fn test_push_slice_crossing_run_boundaries() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb", b"cc", b"dd"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = (0..80).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(80).unwrap();

        decoder.push_slice(3).unwrap();
        decoder.push_slice(7).unwrap();
        decoder.push_slice(13).unwrap();
        decoder.push_slice(25).unwrap();
        decoder.push_slice(32).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..80)
            .map(|i| expected_header(dict_strings[i % 4], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_alternating_rle_runs() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"alpha", b"beta", b"gamma"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let mut indices: Vec<u32> = Vec::new();
        indices.extend(std::iter::repeat_n(0u32, 30));
        indices.extend(std::iter::repeat_n(1u32, 30));
        indices.extend(std::iter::repeat_n(2u32, 30));
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(90).unwrap();

        // Read across RLE run boundaries
        decoder.push_slice(25).unwrap();
        decoder.push_slice(20).unwrap();
        decoder.push_slice(20).unwrap();
        decoder.push_slice(25).unwrap();

        let entries = read_aux_entries(&buffers);
        let mut expected = Vec::new();
        expected.extend(std::iter::repeat_n(expected_header(b"alpha", true), 30));
        expected.extend(std::iter::repeat_n(expected_header(b"beta", true), 30));
        expected.extend(std::iter::repeat_n(expected_header(b"gamma", true), 30));
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Edge cases ---

    #[test]
    fn test_single_value() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"xx", b"yy"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[1], 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push().unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries[0][0], expected_header(b"yy", true));
    }

    #[test]
    fn test_single_value_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"xx", b"yy"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[1], 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(1).unwrap();
        decoder.push_slice(1).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries[0][0], expected_header(b"yy", true));
    }

    #[test]
    fn test_ascii_vs_non_ascii_flags() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        // Mixed dictionary: pure ASCII, 2-byte UTF-8, 3-byte UTF-8, 4-byte UTF-8, and an unused
        // non-ASCII entry.
        let dict_strings: &[&[u8]] = &[
            b"hello",
            "caf\u{00e9}".as_bytes(),
            "\u{2603}snow".as_bytes(),
            "hi\u{1f600}".as_bytes(),
            "unused\u{00ff}".as_bytes(),
        ];
        let dict_buf = build_dict_page_buffer(dict_strings);

        // Metadata ascii=true marks all entries ASCII without scanning payload bytes.
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());
        let mut buffers_ascii = create_test_buffers(&allocator);
        let encoded = encode_rle_data(&[0, 1, 2, 3], 3);
        let mut dec_ascii =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers_ascii, true)
                .unwrap();
        dec_ascii.reserve(4).unwrap();
        dec_ascii.push_slice(4).unwrap();

        // Metadata ascii=false detects per-entry ASCII accurately.
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());
        let mut buffers_detected = create_test_buffers(&allocator);
        let mut dec_detected =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers_detected, false)
                .unwrap();
        dec_detected.reserve(4).unwrap();
        dec_detected.push_slice(4).unwrap();

        let ascii_entries = read_aux_entries(&buffers_ascii);
        let detected_entries = read_aux_entries(&buffers_detected);

        for (i, &s) in dict_strings[..4].iter().enumerate() {
            assert_eq!(ascii_entries[i][0], expected_header(s, true));
            assert_eq!(detected_entries[i][0], expected_header(s, s.is_ascii()));
        }
        // "hello" has len=5 and ASCII bytes: (5<<4)|3 = 83 even when metadata ascii=false.
        assert_eq!(detected_entries[0][0], 83);
        // "caf\xc3\xa9" has len=5 and non-ASCII bytes: (5<<4)|1 = 81.
        assert_eq!(detected_entries[1][0], 81);
    }

    #[test]
    fn test_empty_string_in_dict() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"", b"abc", "a\u{00e9}".as_bytes()];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 1, 2], 2);

        // ascii=false: empty and ASCII entries get flags=3, non-ASCII gets flags=1.
        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, false).unwrap();
        decoder.reserve(3).unwrap();
        decoder.push_slice(3).unwrap();

        let entries = read_aux_entries(&buffers);
        // Empty string: (0 << 4) | 3 = 3
        assert_eq!(entries[0][0], 3);
        // ASCII entry: (3 << 4) | 3 = 51
        assert_eq!(entries[1][0], expected_header(b"abc", true));
        // Non-ASCII entry: (3 << 4) | 1 = 49
        assert_eq!(
            entries[2][0],
            expected_header("a\u{00e9}".as_bytes(), false)
        );
    }

    #[test]
    fn test_reserve_grows_buffer() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"bb", b"ccc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = (0..100).map(|i| (i % 3) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();

        decoder.reserve(10).unwrap();
        decoder.push_slice(10).unwrap();

        decoder.reserve(40).unwrap();
        decoder.push_slice(40).unwrap();

        decoder.reserve(50).unwrap();
        decoder.push_slice(50).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..100)
            .map(|i| expected_header(dict_strings[i % 3], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Consistency ---

    #[test]
    fn test_push_vs_push_slice_consistency() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_strings: Vec<Vec<u8>> = (0..8).map(|i| format!("v{i}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);

        let indices: Vec<u32> = (0..100).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&indices, 3);

        // Method 1: push one-by-one
        let mut buffers1 = create_test_buffers(&allocator);
        {
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers1, true)
                    .unwrap();
            decoder.reserve(100).unwrap();
            for _ in 0..100 {
                decoder.push().unwrap();
            }
        }

        // Method 2: push_slice all at once
        let mut buffers2 = create_test_buffers(&allocator);
        {
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers2, true)
                    .unwrap();
            decoder.reserve(100).unwrap();
            decoder.push_slice(100).unwrap();
        }

        // Method 3: push_slice in small chunks
        let mut buffers3 = create_test_buffers(&allocator);
        {
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers3, true)
                    .unwrap();
            decoder.reserve(100).unwrap();
            for _ in 0..20 {
                decoder.push_slice(5).unwrap();
            }
        }

        let h1 = extract_headers(&read_aux_entries(&buffers1));
        let h2 = extract_headers(&read_aux_entries(&buffers2));
        let h3 = extract_headers(&read_aux_entries(&buffers3));
        assert_eq!(h1, h2, "push vs push_slice(all)");
        assert_eq!(h1, h3, "push vs push_slice(chunks)");
    }

    #[test]
    fn test_skip_push_consistency() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();

        let dict_strings: Vec<Vec<u8>> = (0..8).map(|i| format!("v{i}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);

        let indices: Vec<u32> = (0..100).map(|i| (i % 8) as u32).collect();
        let encoded = encode_rle_data(&indices, 3);

        // Reference: push all
        let mut ref_buffers = create_test_buffers(&allocator);
        {
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut ref_buffers, true)
                    .unwrap();
            decoder.reserve(100).unwrap();
            decoder.push_slice(100).unwrap();
        }
        let reference = extract_headers(&read_aux_entries(&ref_buffers));

        for skip in [0, 1, 7, 8, 9, 31, 32, 33, 50, 63, 64, 65, 99] {
            let mut buffers = create_test_buffers(&allocator);
            let remaining = 100 - skip;
            let dict_page = make_dict_page(&dict_buf, dict_refs.len());
            let mut decoder =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true)
                    .unwrap();
            decoder.reserve(remaining).unwrap();
            decoder.skip(skip).unwrap();
            decoder.push_slice(remaining).unwrap();
            assert_eq!(
                extract_headers(&read_aux_entries(&buffers)),
                reference[skip..].to_vec()
            );
        }
    }

    // --- Bit width variations ---

    #[test]
    fn test_1bit_indices() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"zero", b"one"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = (0..64).map(|i| (i % 2) as u32).collect();
        let encoded = encode_rle_data(&indices, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(64).unwrap();
        decoder.push_slice(64).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..64)
            .map(|i| expected_header(dict_strings[i % 2], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_2bit_indices() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb", b"cc", b"dd"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let indices: Vec<u32> = (0..64).map(|i| (i % 4) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(64).unwrap();
        decoder.push_slice(64).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..64)
            .map(|i| expected_header(dict_strings[i % 4], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    #[test]
    fn test_4bit_indices() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: Vec<Vec<u8>> = (0..16).map(|i| format!("v{i:02}").into_bytes()).collect();
        let dict_refs: Vec<&[u8]> = dict_strings.iter().map(|v| v.as_slice()).collect();
        let dict_buf = build_dict_page_buffer(&dict_refs);
        let dict_page = make_dict_page(&dict_buf, dict_refs.len());

        let indices: Vec<u32> = (0..128).map(|i| (i % 16) as u32).collect();
        let encoded = encode_rle_data(&indices, 4);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(128).unwrap();
        decoder.push_slice(128).unwrap();

        let entries = read_aux_entries(&buffers);
        let expected: Vec<u64> = (0..128)
            .map(|i| expected_header(dict_refs[i % 16], true))
            .collect();
        assert_eq!(extract_headers(&entries), expected);
    }

    // --- Unhappy paths ---

    #[test]
    fn test_empty_rle_buffer() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"x"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let result = RleDictVarcharSliceDecoder::try_new(&[], &dict_page, &mut buffers, true);
        assert!(result.is_err());
    }

    #[test]
    fn test_oob_index_in_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b"]; // len=2
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Index 5 is out of bounds
        let encoded = encode_rle_data(&[0, 1, 5], 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap(); // ok: a
        decoder.push().unwrap(); // ok: b
        assert!(decoder.push().is_err()); // oob: immediate error
    }

    #[test]
    fn test_oob_index_in_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b"]; // len=2
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Index 3 is out of bounds
        let encoded = encode_rle_data(&[0, 1, 0, 3, 0], 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();
        assert!(decoder.push_slice(5).is_err());
    }

    #[test]
    fn test_error_propagation() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a"]; // len=1
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Index 5 is oob
        let encoded = encode_rle_data(&[0, 5, 0], 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap(); // ok
        assert!(decoder.push().is_err()); // immediate error on oob
    }

    #[test]
    fn test_error_sticky_after_skip() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a"]; // len=1
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 5, 0], 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(3).unwrap();

        decoder.push().unwrap();
        assert!(decoder.push().is_err()); // immediate error on oob
    }

    #[test]
    fn test_error_sticky_after_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a"]; // len=1
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let encoded = encode_rle_data(&[0, 5, 0], 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        decoder.push().unwrap();
        assert!(decoder.push().is_err()); // immediate error on oob
    }

    // Dict value length >= 2^28 exceeds header capacity
    #[test]
    fn test_dict_value_exceeds_28bit_header() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        // Craft a dict buffer with a length field of 1 << 28.
        let mut dict_buf = Vec::new();
        const HUGE_LEN: u32 = 1u32 << 28;
        dict_buf.extend_from_slice(&HUGE_LEN.to_le_bytes());
        // Fill the rest of the buffer to match the declared length
        dict_buf.extend_from_slice(&vec![b'x'; HUGE_LEN as usize]); // actual content doesn't matter

        let dict_page = make_dict_page(&dict_buf, 1);
        let encoded: Vec<u8> = vec![0];

        let result = RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true);
        // The buffer is sized to match the declared length (2^28), so
        // BaseVarDictDecoder accepts it; the 28-bit header-capacity check in
        // RleDictVarcharSliceDecoder::try_new is what rejects the oversized value.
        // Assert that exact error so the test can't pass for the wrong reason.
        let err = result
            .err()
            .expect("a dict value length >= 2^28 must error");
        assert!(
            err.to_string().contains("exceeds 28-bit header capacity"),
            "expected the 28-bit header-capacity error, got: {err}"
        );
    }

    // push_slice detects OOB value via the RleIterator::Rle path.
    // encode_rle_data only produces bitpacked runs, so we use encode_rle_run
    // to craft a genuine RLE run.
    #[test]
    fn test_oob_index_in_push_slice_rle_run() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b"]; // dict_len = 2
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Craft an RLE run of 10 repeats of OOB index 5, using 3 bits
        let encoded = encode_rle_run(5, 10, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        // push_slice hits the OOB repeated value
        assert!(decoder.push_slice(5).is_err());
    }

    // push_slice OOB in ByteIndices (8-bit) path
    #[test]
    fn test_oob_index_in_push_slice_8bit() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"]; // dict_len = 3
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // 8-bit encoding with an OOB index (200 >= dict_len 3)
        let indices: Vec<u32> = vec![0, 1, 2, 0, 200];
        let encoded = encode_rle_data(&indices, 8);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();
        assert!(decoder.push_slice(5).is_err());
    }

    // push() exhausts encoded data, decode_next_run fails
    //
    // Bitpacked encoding pads to groups of 8, so we need enough values to
    // fill complete groups. With 64 values at 2-bit encoding, we get exactly
    // 2 bitpacked groups of 32. Reading 65 should exhaust the decoder.
    #[test]
    fn test_exhaustion_in_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Encode 64 values (fills bitpacked groups exactly)
        let indices: Vec<u32> = (0..64).map(|i| (i % 3) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(100).unwrap();

        // Push all 64 valid values
        for _ in 0..64 {
            decoder.push().unwrap();
        }

        // 65th push exhausts the decoder
        assert!(decoder.push().is_err());
    }

    // push_slice() exhausts encoded data
    #[test]
    fn test_exhaustion_in_push_slice() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Encode 64 values
        let indices: Vec<u32> = (0..64).map(|i| (i % 3) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(100).unwrap();

        // Push all 64, then try to push more
        decoder.push_slice(64).unwrap();
        assert!(decoder.push_slice(1).is_err());
    }

    // skip() exhausts encoded data
    #[test]
    fn test_exhaustion_in_skip() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Encode 64 values
        let indices: Vec<u32> = (0..64).map(|i| (i % 3) as u32).collect();
        let encoded = encode_rle_data(&indices, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();

        // Skip all 64, then try to skip more
        decoder.skip(64).unwrap();
        assert!(decoder.skip(1).is_err());
    }

    // First RLE run exhausted (remaining=0), triggers decode_next_run
    // which decodes a second RLE run.
    // Uses encode_two_rle_runs to craft genuine HybridEncoded::Rle runs.
    #[test]
    fn test_push_slice_rle_run_exhausted_then_next_run() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b", b"c"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Two consecutive RLE runs: 20 repeats of index 0, then 10 repeats of index 2
        let encoded = encode_two_rle_runs(0, 20, 2, 10, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(30).unwrap();

        // Push exactly the first RLE run to exhaust it
        decoder.push_slice(20).unwrap();

        // Push more — forces decode_next_run, loads second RLE run
        decoder.push_slice(10).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 30);

        // First 20 should be "a"
        let a_header = expected_header(b"a", true);
        for entry in &entries[..20] {
            assert_eq!(entry[0], a_header);
        }

        // Last 10 should be "c"
        let c_header = expected_header(b"c", true);
        for entry in &entries[20..] {
            assert_eq!(entry[0], c_header);
        }
    }

    // RLE run decoded with OOB value, detected by push().
    // Uses encode_two_rle_runs: first run is valid, second has OOB value.
    #[test]
    fn test_oob_rle_run_via_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a", b"b"]; // dict_len = 2
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // First RLE run: 5 repeats of valid index 0
        // Second RLE run: 5 repeats of OOB index 5
        let encoded = encode_two_rle_runs(0, 5, 5, 5, 3);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();

        // Push 5 valid values from first RLE run
        for _ in 0..5 {
            decoder.push().unwrap();
        }

        // Next push loads second RLE run, then hits OOB
        assert!(decoder.push().is_err());
    }

    // Happy path — decode a genuine RLE run with valid values.
    #[test]
    fn test_rle_run_happy_path() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb", b"cc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Single RLE run: 20 repeats of index 1 ("bb")
        let encoded = encode_rle_run(1, 20, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(20).unwrap();
        decoder.push_slice(20).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 20);
        let bb_header = expected_header(b"bb", true);
        for entry in &entries {
            assert_eq!(entry[0], bb_header);
        }
    }

    // Consume an RLE run one value at a time via push()
    #[test]
    fn test_rle_run_push_one_by_one() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"x", b"y"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // RLE run: 10 repeats of index 0
        let encoded = encode_rle_run(0, 10, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();

        for _ in 0..10 {
            decoder.push().unwrap();
        }

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 10);
        let x_header = expected_header(b"x", true);
        for entry in &entries {
            assert_eq!(entry[0], x_header);
        }
    }

    // RLE run exhausted, then decoder has no more runs.
    #[test]
    fn test_rle_run_exhaustion() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Single RLE run: 5 repeats of index 0
        let encoded = encode_rle_run(0, 5, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(10).unwrap();

        // Consume all 5
        decoder.push_slice(5).unwrap();

        // 6th value: RLE run exhausted, decode_next_run finds no more runs
        assert!(decoder.push().is_err());
    }

    // push_slice crossing from one RLE run to another
    #[test]
    fn test_rle_run_push_slice_across_boundary() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb", b"cc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Two RLE runs: 10 repeats of index 0, then 15 repeats of index 2
        let encoded = encode_two_rle_runs(0, 10, 2, 15, 2);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(25).unwrap();

        // push_slice that crosses the boundary between the two runs
        decoder.push_slice(25).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 25);

        let aa_header = expected_header(b"aa", true);
        let cc_header = expected_header(b"cc", true);
        for entry in &entries[..10] {
            assert_eq!(entry[0], aa_header);
        }
        for entry in &entries[10..] {
            assert_eq!(entry[0], cc_header);
        }
    }

    // skip across RLE runs
    #[test]
    fn test_rle_run_skip_then_push() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aa", b"bb"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Two RLE runs: 10 repeats of index 0, then 10 repeats of index 1
        let encoded = encode_two_rle_runs(0, 10, 1, 10, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(5).unwrap();

        // Skip past the first run into the second
        decoder.skip(12).unwrap();

        // Push remaining from second run
        decoder.push_slice(5).unwrap();

        let entries = read_aux_entries(&buffers);
        assert_eq!(entries.len(), 5);
        let bb_header = expected_header(b"bb", true);
        for entry in &entries {
            assert_eq!(entry[0], bb_header);
        }
    }

    // skip exhausts all RLE runs
    #[test]
    fn test_rle_run_skip_exhaustion() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"a"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // Single RLE run: 5 repeats of index 0
        let encoded = encode_rle_run(0, 5, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();

        // Skip more than the run contains
        assert!(decoder.skip(10).is_err());
    }

    // RLE run with nulls interleaved
    #[test]
    fn test_rle_run_with_nulls() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"val"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        // RLE run: 10 repeats of index 0
        let encoded = encode_rle_run(0, 10, 1);

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(8).unwrap();

        decoder.push_slice(3).unwrap(); // val, val, val
        decoder.push_null().unwrap(); // NULL
        decoder.push_slice(2).unwrap(); // val, val
        decoder.push_nulls(2).unwrap(); // NULL, NULL

        let entries = read_aux_entries(&buffers);
        let val_header = expected_header(b"val", true);
        let expected = vec![
            val_header,
            val_header,
            val_header,
            NULL_HEADER,
            val_header,
            val_header,
            NULL_HEADER,
            NULL_HEADER,
        ];
        assert_eq!(extract_headers(&entries), expected);
        // Verify null pointers
        assert_eq!(entries[3][1], 0);
        assert_eq!(entries[6][1], 0);
        assert_eq!(entries[7][1], 0);
    }

    #[test]
    fn test_bitwidth_over_32_errors() {
        // A foreign RLE_DICTIONARY page whose index bit width (40) exceeds the
        // 32-bit u32 the indices unpack into. bitpacked::Decoder::<u32> only
        // generates unpack arms for 0..=32; a wider width would reach
        // unreachable!("invalid num_bits 40") and abort the JVM across JNI.
        // The decode must surface a clean error instead. Wire format:
        // [40 = bit width, 0x03 = bitpacked indicator (1 group of 8 indices),
        // then 40 data bytes = 8 * 40 bits].
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let mut buffers = create_test_buffers(&allocator);

        let dict_strings: &[&[u8]] = &[b"aaa", b"bbb", b"ccc"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());

        let mut encoded = vec![40u8, 0x03];
        encoded.extend(std::iter::repeat_n(0u8, 40));

        let mut decoder =
            RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true).unwrap();
        decoder.reserve(8).unwrap();
        let err = decoder.push().unwrap_err();
        assert!(
            format!("{err}").contains("exceeds"),
            "expected a clean bit-width error, got: {err}"
        );
        // The rejected decode must free everything it allocated on the way to the
        // error: no leak across JNI on the abort-class path it replaces.
        drop(decoder);
        drop(buffers);
        assert_eq!(tas.rss_mem_used(), 0, "decode error path leaked memory");
    }

    fn all_supported_tiers() -> Vec<crate::kernel::simd::Tier> {
        crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| crate::kernel::simd::Tier::new(isa).ok())
            .collect()
    }

    fn encode_bitpacked_with_poison_tail(values: &[u32], num_bits: usize) -> Vec<u8> {
        let mut out = vec![num_bits as u8];
        if num_bits == 0 {
            return out;
        }
        let groups = values.len().div_ceil(8).max(1);
        let mut hdr = ((groups as u64) << 1) | 1;
        while hdr >= 0x80 {
            out.push((hdr as u8) | 0x80);
            hdr >>= 7;
        }
        out.push(hdr as u8);
        let start = out.len();
        out.resize(start + groups * num_bits, 0);
        let mask: u32 = if num_bits == 32 {
            u32::MAX
        } else {
            (1u32 << num_bits) - 1
        };
        for i in 0..groups * 8 {
            let v = values.get(i).copied().unwrap_or(mask);
            for b in 0..num_bits {
                if (v >> b) & 1 != 0 {
                    let bit = i * num_bits + b;
                    out[start + bit / 8] |= 1u8 << (bit % 8);
                }
            }
        }
        out
    }

    #[test]
    fn test_varchar_slice_all_widths_counts_and_tiers() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let counts = [0usize, 1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 504, 1024];

        // Reuse one dictionary buffer for wide widths to keep test fast.
        let wide_strings: Vec<Vec<u8>> = (0..300)
            .map(|i| format!("row_{i:04}_🦀").into_bytes())
            .collect();
        let wide_refs: Vec<&[u8]> = wide_strings.iter().map(|v| v.as_slice()).collect();
        let wide_dict_buf = build_dict_page_buffer(&wide_refs);

        for width in 0..=32usize {
            let owned_strings: Vec<Vec<u8>>;
            let dict_buf_owned: Vec<u8>;
            let (dict_refs, dict_buf): (Vec<&[u8]>, &[u8]) = if width == 0 {
                owned_strings = vec![b"only".to_vec()];
                let refs: Vec<&[u8]> = owned_strings.iter().map(|v| v.as_slice()).collect();
                dict_buf_owned = build_dict_page_buffer(&refs);
                (refs, &dict_buf_owned)
            } else if width <= 8 {
                let dlen = if width % 2 == 0 {
                    1usize << width
                } else {
                    (1usize << width) - 1
                };
                owned_strings = (0..dlen).map(|i| format!("s{i}").into_bytes()).collect();
                let refs: Vec<&[u8]> = owned_strings.iter().map(|v| v.as_slice()).collect();
                dict_buf_owned = build_dict_page_buffer(&refs);
                (refs, &dict_buf_owned)
            } else {
                (wide_refs.clone(), &wide_dict_buf)
            };
            let dict_len = dict_refs.len();
            let dict_page = make_dict_page(dict_buf, dict_len);

            for &count in &counts {
                let mut state = 0xD1B5_4A32_D192_ED03u64 ^ ((width as u64) << 12) ^ count as u64;
                let indices: Vec<u32> = (0..count)
                    .map(|_| {
                        state = state
                            .wrapping_mul(6_364_136_223_846_793_005)
                            .wrapping_add(1_442_695_040_888_963_407);
                        ((state >> 32) as usize % dict_len) as u32
                    })
                    .collect();
                let encoded = encode_bitpacked_with_poison_tail(&indices, width);
                let expected_headers: Vec<u64> = indices
                    .iter()
                    .map(|&idx| {
                        let s = dict_refs[idx as usize];
                        expected_header(s, s.is_ascii())
                    })
                    .collect();

                for &tier in &tiers {
                    let mut buffers = create_test_buffers(&allocator);
                    let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                        &encoded,
                        &dict_page,
                        &mut buffers,
                        false,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    dec.push_slice(count).unwrap();
                    let entries = read_aux_entries(&buffers);
                    assert_eq!(
                        extract_headers(&entries),
                        expected_headers,
                        "tier={tier:?} width={width} count={count}"
                    );
                    // Verify pointers actually point to exact UTF-8 bytes in dict_buf.
                    for (entry, &idx) in entries.iter().zip(&indices) {
                        let expected_bytes = dict_refs[idx as usize];
                        let len = (entry[0] >> 4) as usize;
                        assert_eq!(len, expected_bytes.len());
                        let actual =
                            unsafe { std::slice::from_raw_parts(entry[1] as *const u8, len) };
                        assert_eq!(actual, expected_bytes);
                    }
                }
            }
        }
    }

    #[test]
    fn test_varchar_slice_4byte_utf8_empty_null_and_power_of_two_bounds() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();

        // 4-byte UTF-8 (emoji, Gothic, CJK), empty string, ASCII, mixed in 255/256/257 dicts.
        for dict_len in [255usize, 256, 257] {
            let mut strings: Vec<Vec<u8>> = Vec::with_capacity(dict_len);
            strings.push(b"".to_vec());
            strings.push("🦀🚀𐍈".as_bytes().to_vec());
            strings.push("日本語テスト".as_bytes().to_vec());
            strings.push(b"plain_ascii".to_vec());
            while strings.len() < dict_len {
                let i = strings.len();
                strings.push(format!("v{i}_🔥").into_bytes());
            }
            let refs: Vec<&[u8]> = strings.iter().map(|v| v.as_slice()).collect();
            let dict_buf = build_dict_page_buffer(&refs);
            let dict_page = make_dict_page(&dict_buf, dict_len);

            let width = if dict_len <= 256 { 8 } else { 9 };
            let indices: Vec<u32> = (0..130).map(|i| (i % dict_len) as u32).collect();
            let encoded = encode_bitpacked_with_poison_tail(&indices, width);

            for &tier in &tiers {
                let mut buffers = create_test_buffers(&allocator);
                let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                    &encoded,
                    &dict_page,
                    &mut buffers,
                    false,
                    tier,
                )
                .unwrap();
                dec.reserve(140).unwrap();
                dec.push_slice(65).unwrap();
                dec.push_nulls(5).unwrap();
                dec.push_slice(65).unwrap();
                dec.push_null().unwrap();

                let entries = read_aux_entries(&buffers);
                assert_eq!(entries.len(), 136);
                // Entry 0 is empty string -> flags = 3
                assert_eq!(entries[0][0], 3);
                // Entry 1 is 4-byte UTF-8 "🦀🚀𐍈" (12 bytes) -> flags = 1
                assert_eq!(entries[1][0], ((12u64) << 4) | 1);
                let s1 = unsafe { std::slice::from_raw_parts(entries[1][1] as *const u8, 12) };
                assert_eq!(s1, "🦀🚀𐍈".as_bytes());
                // Nulls at 65..70 and 135
                for &null_idx in &[65usize, 66, 67, 68, 69, 135] {
                    assert_eq!(entries[null_idx], [NULL_HEADER, 0]);
                }
            }
        }
    }

    #[test]
    fn test_varchar_slice_oob_positions_and_hostile_rle_when_guaranteed() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();

        // Power-of-2 bitpacked guaranteed (num_bits=4, dict_len=16), hostile RLE run value 200.
        let dict_16: Vec<Vec<u8>> = (0..16).map(|i| format!("k{i}").into_bytes()).collect();
        let refs_16: Vec<&[u8]> = dict_16.iter().map(|v| v.as_slice()).collect();
        let buf_16 = build_dict_page_buffer(&refs_16);
        let page_16 = make_dict_page(&buf_16, 16);
        let hostile_rle = encode_rle_run(200, 10, 4);
        for &tier in &tiers {
            let mut buffers = create_test_buffers(&allocator);
            let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                &hostile_rle,
                &page_16,
                &mut buffers,
                true,
                tier,
            )
            .unwrap();
            dec.reserve(10).unwrap();
            let err = dec.push_slice(10).unwrap_err();
            assert_eq!(err.to_string(), "index 200 is out of dict bounds 16");
        }

        // Exact first OOB reporting across positions 0, 31, 32, 63, 64, rem-1.
        let dict_3: &[&[u8]] = &[b"a", b"b", b"c"];
        let buf_3 = build_dict_page_buffer(dict_3);
        let page_3 = make_dict_page(&buf_3, 3);
        let count = 70usize;
        for width in [2usize, 7, 8, 10, 16, 25, 32] {
            for &bad_pos in &[0usize, 31, 32, 63, 64, count - 1] {
                let mut indices = vec![1u32; count];
                indices[bad_pos] = 3;
                let encoded = encode_bitpacked_with_poison_tail(&indices, width);
                for &tier in &tiers {
                    let mut buffers = create_test_buffers(&allocator);
                    let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                        &encoded,
                        &page_3,
                        &mut buffers,
                        true,
                        tier,
                    )
                    .unwrap();
                    dec.reserve(count).unwrap();
                    let err = dec.push_slice(count).unwrap_err();
                    assert_eq!(
                        err.to_string(),
                        "index 3 is out of dict bounds 3",
                        "tier={tier:?} width={width} bad_pos={bad_pos}"
                    );
                }
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn test_varchar_slice_reserve_overflow_and_oom_fault_injection() {
        use crate::parquet::error::ParquetErrorReason;

        let dict_strings: &[&[u8]] = &[b"alpha", b"beta"];
        let dict_buf = build_dict_page_buffer(dict_strings);
        let dict_page = make_dict_page(&dict_buf, dict_strings.len());
        let encoded = encode_bitpacked_with_poison_tail(&[0, 1, 0, 1], 1);

        // Checked arithmetic overflow in reserve() and push_slice() must error cleanly.
        {
            let tas = TestAllocatorState::new();
            let allocator = tas.allocator();
            let mut buffers = create_test_buffers(&allocator);
            let mut dec =
                RleDictVarcharSliceDecoder::try_new(&encoded, &dict_page, &mut buffers, true)
                    .unwrap();
            let err = dec.reserve(usize::MAX).unwrap_err();
            assert!(err.to_string().contains("exceeds usize limits"));
            let err2 = dec.push_slice(usize::MAX).unwrap_err();
            assert!(err2.to_string().contains("exceeds usize limits"));
        }

        // OOM fault injection via tight QdbAllocator limit: push_slice must surface OutOfMemory
        // and leak zero bytes when dropped.
        let tas = TestAllocatorState::new();
        tas.set_mem_rss_limit(64);
        let allocator = tas.allocator();
        {
            let mut buffers = create_test_buffers(&allocator);
            let indices = vec![0u32; 128];
            let enc = encode_bitpacked_with_poison_tail(&indices, 1);
            let mut dec =
                RleDictVarcharSliceDecoder::try_new(&enc, &dict_page, &mut buffers, true).unwrap();
            let err = dec.push_slice(128).unwrap_err();
            assert!(
                matches!(err.reason(), ParquetErrorReason::OutOfMemory(_)),
                "expected OutOfMemory, got: {err:?}"
            );
        }
        assert_eq!(tas.rss_mem_used(), 0, "OOM error path leaked memory");
    }

    #[test]
    fn test_varchar_slice_empty_dict_and_all_null_over_32_bitwidth() {
        let tas = TestAllocatorState::new();
        let allocator = tas.allocator();
        let tiers = all_supported_tiers();
        let empty_buf: Vec<u8> = Vec::new();
        let empty_dict = make_dict_page(&empty_buf, 0);

        for &tier in &tiers {
            // Empty dictionary: push_nulls and push_slice(0) succeed, while any value read errors cleanly.
            {
                let mut buffers = create_test_buffers(&allocator);
                let enc_zero = vec![0u8];
                let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                    &enc_zero,
                    &empty_dict,
                    &mut buffers,
                    true,
                    tier,
                )
                .unwrap();
                dec.reserve(5).unwrap();
                dec.push_slice(0).unwrap();
                dec.push_nulls(5).unwrap();
                let err = dec.push().unwrap_err();
                assert_eq!(err.to_string(), "index 0 is out of dict bounds 0");
                assert_eq!(read_aux_entries(&buffers), vec![[NULL_HEADER, 0]; 5]);
            }

            {
                let mut buffers = create_test_buffers(&allocator);
                let enc_bp = encode_bitpacked_with_poison_tail(&[0, 0, 0, 0], 1);
                let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                    &enc_bp,
                    &empty_dict,
                    &mut buffers,
                    true,
                    tier,
                )
                .unwrap();
                dec.reserve(4).unwrap();
                let err = dec.push_slice(4).unwrap_err();
                assert_eq!(err.to_string(), "index 0 is out of dict bounds 0");
            }

            {
                let mut buffers = create_test_buffers(&allocator);
                let enc_rle = encode_rle_run(0, 4, 1);
                let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                    &enc_rle,
                    &empty_dict,
                    &mut buffers,
                    true,
                    tier,
                )
                .unwrap();
                dec.reserve(4).unwrap();
                let err = dec.push_slice(4).unwrap_err();
                assert_eq!(err.to_string(), "index 0 is out of dict bounds 0");
            }

            // All-null page with num_bits > 32: construction and push_nulls succeed; value read errors.
            {
                let mut buffers = create_test_buffers(&allocator);
                let bad_width_page = vec![40u8, 0, 0, 0];
                let mut dec = RleDictVarcharSliceDecoder::try_new_with_tier(
                    &bad_width_page,
                    &empty_dict,
                    &mut buffers,
                    true,
                    tier,
                )
                .unwrap();
                dec.reserve(8).unwrap();
                dec.push_nulls(8).unwrap();
                let err = dec.push_slice(1).unwrap_err();
                assert!(
                    err.to_string().contains("exceeds"),
                    "unexpected error: {err}"
                );
                assert_eq!(read_aux_entries(&buffers), vec![[NULL_HEADER, 0]; 8]);
            }
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
