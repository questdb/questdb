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

//! SIMD-accelerated encoder for Parquet `BYTE_STREAM_SPLIT` floating-point columns (`FLOAT`, `DOUBLE`).
//!
//! `BYTE_STREAM_SPLIT` transposes `N` little-endian `K`-byte values into `K` contiguous byte
//! streams of length `N` (stream `b` holds byte `b` of every value). When combined with page
//! compression (`LZ4_RAW`, `ZSTD`, `SNAPPY`, `GZIP`, `BROTLI`), grouping sign/exponent and
//! high-order mantissa bytes dramatically improves compression ratios on smooth numerical data.
//!
//! Dispatches through [`crate::kernel::simd`] for full-width AVX-512 (64 values/step), AVX2
//! (32 values/step), NEON/SSE2 (16 values/step), and scalar tail handling.

use std::simd::{u16x16, u16x32, u16x8, u32x16, u32x4, u32x8, u8x16, u8x32, u8x64, ToBytes};
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_native, BloomFilterBuilder};
use parquet2::encoding::Encoding;
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use parquet2::schema::Repetition;

use crate::kernel::simd::{dispatch, Simd as Isa, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::encoders::helpers::{
    column_chunk_row_count, lock_bloom_set, page_chunk_views, page_row_windows,
    rows_per_primitive_page, FlatValidity, PageRowWindow, PartitionChunkView,
};
use crate::parquet_write::encoders::numeric::{self, build_statistics, SimdEncodable};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::simd::{pack_non_null_f32, pack_non_null_f64};
use crate::parquet_write::util::{build_plain_page, MaxMin};

/// Total vector register file size of AVX-512 (`32 * 64` bytes), matching `kernel::simd::avx512`.
const AVX512_REGISTER_BYTES: usize = 32 * 64;
/// Total vector register file size of AVX2 (`16 * 32` bytes), matching `kernel::simd::avx2`.
const AVX2_REGISTER_BYTES: usize = 16 * 32;

/// Full-width SIMD 4-stream byte deinterleaver (`f32`):
/// - AVX-512: 64 values (256 bytes) per step in 512-bit ZMM registers
/// - AVX2: 32 values (128 bytes) per step in 256-bit YMM registers
/// - NEON / SSE2 / tail: 16 values (64 bytes) per step in 128-bit registers
macro_rules! deinterleave4_step {
    ($src:expr, $total:expr, $offset:expr, $dst:expr, $u8v:ty, $u16v:ty, $n:literal) => {
        while $offset + $n <= $total {
            // SAFETY: `$offset + $n <= $total`, `$src` holds `$total * 4` readable bytes, and
            // `$dst` holds `$total * 4` writable bytes partitioned into 4 streams of `$total`.
            unsafe {
                let in_ptr = $src.add($offset * 4);
                let v0 = <$u8v>::from_array(in_ptr.cast::<[u8; $n]>().read_unaligned());
                let v1 = <$u8v>::from_array(in_ptr.add($n).cast::<[u8; $n]>().read_unaligned());
                let v2 = <$u8v>::from_array(in_ptr.add(2 * $n).cast::<[u8; $n]>().read_unaligned());
                let v3 = <$u8v>::from_array(in_ptr.add(3 * $n).cast::<[u8; $n]>().read_unaligned());

                let (p01_lo, p23_lo) =
                    <$u16v>::from_le_bytes(v0).deinterleave(<$u16v>::from_le_bytes(v1));
                let (p01_hi, p23_hi) =
                    <$u16v>::from_le_bytes(v2).deinterleave(<$u16v>::from_le_bytes(v3));

                let (s0, s1) = p01_lo.to_le_bytes().deinterleave(p01_hi.to_le_bytes());
                let (s2, s3) = p23_lo.to_le_bytes().deinterleave(p23_hi.to_le_bytes());

                $dst.add($offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s0.to_array());
                $dst.add($total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s1.to_array());
                $dst.add(2 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s2.to_array());
                $dst.add(3 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s3.to_array());
            }
            $offset += $n;
        }
    };
}

/// Full-width SIMD 8-stream byte deinterleaver (`f64`):
/// - AVX-512: 64 values (512 bytes) per step in 512-bit ZMM registers
/// - AVX2: 32 values (256 bytes) per step in 256-bit YMM registers
/// - NEON / SSE2 / tail: 16 values (128 bytes) per step in 128-bit registers
macro_rules! deinterleave8_step {
    ($src:expr, $total:expr, $offset:expr, $dst:expr, $u8v:ty, $u16v:ty, $u32v:ty, $n:literal) => {
        while $offset + $n <= $total {
            // SAFETY: `$offset + $n <= $total`, `$src` holds `$total * 8` readable bytes, and
            // `$dst` holds `$total * 8` writable bytes partitioned into 8 streams of `$total`.
            unsafe {
                let in_ptr = $src.add($offset * 8);
                let d0 = <$u8v>::from_array(in_ptr.cast::<[u8; $n]>().read_unaligned());
                let d1 = <$u8v>::from_array(in_ptr.add($n).cast::<[u8; $n]>().read_unaligned());
                let d2 = <$u8v>::from_array(in_ptr.add(2 * $n).cast::<[u8; $n]>().read_unaligned());
                let d3 = <$u8v>::from_array(in_ptr.add(3 * $n).cast::<[u8; $n]>().read_unaligned());
                let d4 = <$u8v>::from_array(in_ptr.add(4 * $n).cast::<[u8; $n]>().read_unaligned());
                let d5 = <$u8v>::from_array(in_ptr.add(5 * $n).cast::<[u8; $n]>().read_unaligned());
                let d6 = <$u8v>::from_array(in_ptr.add(6 * $n).cast::<[u8; $n]>().read_unaligned());
                let d7 = <$u8v>::from_array(in_ptr.add(7 * $n).cast::<[u8; $n]>().read_unaligned());

                let (q03_0, q47_0) =
                    <$u32v>::from_le_bytes(d0).deinterleave(<$u32v>::from_le_bytes(d1));
                let (q03_1, q47_1) =
                    <$u32v>::from_le_bytes(d2).deinterleave(<$u32v>::from_le_bytes(d3));
                let (q03_2, q47_2) =
                    <$u32v>::from_le_bytes(d4).deinterleave(<$u32v>::from_le_bytes(d5));
                let (q03_3, q47_3) =
                    <$u32v>::from_le_bytes(d6).deinterleave(<$u32v>::from_le_bytes(d7));

                let (p01_l, p23_l) = <$u16v>::from_le_bytes(q03_0.to_le_bytes())
                    .deinterleave(<$u16v>::from_le_bytes(q03_1.to_le_bytes()));
                let (p01_h, p23_h) = <$u16v>::from_le_bytes(q03_2.to_le_bytes())
                    .deinterleave(<$u16v>::from_le_bytes(q03_3.to_le_bytes()));
                let (p45_l, p67_l) = <$u16v>::from_le_bytes(q47_0.to_le_bytes())
                    .deinterleave(<$u16v>::from_le_bytes(q47_1.to_le_bytes()));
                let (p45_h, p67_h) = <$u16v>::from_le_bytes(q47_2.to_le_bytes())
                    .deinterleave(<$u16v>::from_le_bytes(q47_3.to_le_bytes()));

                let (s0, s1) = p01_l.to_le_bytes().deinterleave(p01_h.to_le_bytes());
                let (s2, s3) = p23_l.to_le_bytes().deinterleave(p23_h.to_le_bytes());
                let (s4, s5) = p45_l.to_le_bytes().deinterleave(p45_h.to_le_bytes());
                let (s6, s7) = p67_l.to_le_bytes().deinterleave(p67_h.to_le_bytes());

                $dst.add($offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s0.to_array());
                $dst.add($total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s1.to_array());
                $dst.add(2 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s2.to_array());
                $dst.add(3 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s3.to_array());
                $dst.add(4 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s4.to_array());
                $dst.add(5 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s5.to_array());
                $dst.add(6 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s6.to_array());
                $dst.add(7 * $total + $offset)
                    .cast::<[u8; $n]>()
                    .write_unaligned(s7.to_array());
            }
            $offset += $n;
        }
    };
}

struct Deinterleave4 {
    src: *const u8,
    total: usize,
    dst: *mut u8,
}

impl SimdTask for Deinterleave4 {
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { src, total, dst } = self;
        let mut offset = 0usize;
        if S::REGISTER_BYTES >= AVX512_REGISTER_BYTES {
            deinterleave4_step!(src, total, offset, dst, u8x64, u16x32, 64);
        } else if cfg!(target_arch = "x86_64") && S::REGISTER_BYTES >= AVX2_REGISTER_BYTES {
            deinterleave4_step!(src, total, offset, dst, u8x32, u16x16, 32);
        }
        deinterleave4_step!(src, total, offset, dst, u8x16, u16x8, 16);
        while offset < total {
            // SAFETY: `offset < total`, `src` holds `total * 4` bytes, `dst` holds `total * 4`.
            unsafe {
                let b = src.add(offset * 4).cast::<[u8; 4]>().read_unaligned();
                *dst.add(offset) = b[0];
                *dst.add(total + offset) = b[1];
                *dst.add(2 * total + offset) = b[2];
                *dst.add(3 * total + offset) = b[3];
            }
            offset += 1;
        }
    }
}

struct Deinterleave8 {
    src: *const u8,
    total: usize,
    dst: *mut u8,
}

impl SimdTask for Deinterleave8 {
    type Output = ();

    #[inline(always)]
    fn run<S: Isa>(self, _: S) {
        let Self { src, total, dst } = self;
        let mut offset = 0usize;
        if S::REGISTER_BYTES >= AVX512_REGISTER_BYTES {
            deinterleave8_step!(src, total, offset, dst, u8x64, u16x32, u32x16, 64);
        } else if cfg!(target_arch = "x86_64") && S::REGISTER_BYTES >= AVX2_REGISTER_BYTES {
            deinterleave8_step!(src, total, offset, dst, u8x32, u16x16, u32x8, 32);
        }
        deinterleave8_step!(src, total, offset, dst, u8x16, u16x8, u32x4, 16);
        while offset < total {
            // SAFETY: `offset < total`, `src` holds `total * 8` bytes, `dst` holds `total * 8`.
            unsafe {
                let b = src.add(offset * 8).cast::<[u8; 8]>().read_unaligned();
                *dst.add(offset) = b[0];
                *dst.add(total + offset) = b[1];
                *dst.add(2 * total + offset) = b[2];
                *dst.add(3 * total + offset) = b[3];
                *dst.add(4 * total + offset) = b[4];
                *dst.add(5 * total + offset) = b[5];
                *dst.add(6 * total + offset) = b[6];
                *dst.add(7 * total + offset) = b[7];
            }
            offset += 1;
        }
    }
}

/// Appends 4-byte `BYTE_STREAM_SPLIT` streams for packed little-endian `f32` bytes into `out`.
#[inline]
pub fn encode_bytes_f32(src: &[u8], out: &mut Vec<u8>) {
    encode_bytes_f32_with_tier(Tier::detect(), src, out);
}

/// Like [`encode_bytes_f32`], dispatching on an explicit SIMD `tier`.
pub(crate) fn encode_bytes_f32_with_tier(tier: Tier, src: &[u8], out: &mut Vec<u8>) {
    debug_assert_eq!(src.len() % 4, 0);
    let total = src.len() / 4;
    if total == 0 {
        return;
    }
    let byte_len = total * 4;
    let start = out.len();
    out.reserve(byte_len);
    // SAFETY: `out.reserve(byte_len)` guarantees `start + byte_len <= out.capacity()`, and
    // `Deinterleave4` initializes every byte in `start..start + byte_len`.
    unsafe {
        let dst = out.as_mut_ptr().add(start);
        dispatch(tier, Deinterleave4 { src: src.as_ptr(), total, dst });
        out.set_len(start + byte_len);
    }
}

/// Appends 8-byte `BYTE_STREAM_SPLIT` streams for packed little-endian `f64` bytes into `out`.
#[inline]
pub fn encode_bytes_f64(src: &[u8], out: &mut Vec<u8>) {
    encode_bytes_f64_with_tier(Tier::detect(), src, out);
}

/// Like [`encode_bytes_f64`], dispatching on an explicit SIMD `tier`.
pub(crate) fn encode_bytes_f64_with_tier(tier: Tier, src: &[u8], out: &mut Vec<u8>) {
    debug_assert_eq!(src.len() % 8, 0);
    let total = src.len() / 8;
    if total == 0 {
        return;
    }
    let byte_len = total * 8;
    let start = out.len();
    out.reserve(byte_len);
    // SAFETY: `out.reserve(byte_len)` guarantees `start + byte_len <= out.capacity()`, and
    // `Deinterleave8` initializes every byte in `start..start + byte_len`.
    unsafe {
        let dst = out.as_mut_ptr().add(start);
        dispatch(tier, Deinterleave8 { src: src.as_ptr(), total, dst });
        out.set_len(start + byte_len);
    }
}

/// Appends 4-byte `BYTE_STREAM_SPLIT` streams for a slice of non-null `f32` values into `out`.
#[inline]
pub fn encode_slice_f32(values: &[f32], out: &mut Vec<u8>) {
    // SAFETY: Contiguous `&[f32]` viewed as initialized little-endian bytes (`u8` has align 1).
    let bytes = unsafe {
        std::slice::from_raw_parts(values.as_ptr() as *const u8, std::mem::size_of_val(values))
    };
    encode_bytes_f32(bytes, out);
}

/// Appends 8-byte `BYTE_STREAM_SPLIT` streams for a slice of non-null `f64` values into `out`.
#[inline]
pub fn encode_slice_f64(values: &[f64], out: &mut Vec<u8>) {
    // SAFETY: Contiguous `&[f64]` viewed as initialized little-endian bytes (`u8` has align 1).
    let bytes = unsafe {
        std::slice::from_raw_parts(values.as_ptr() as *const u8, std::mem::size_of_val(values))
    };
    encode_bytes_f64(bytes, out);
}

/// Appends `BYTE_STREAM_SPLIT` bytes for a nullable `f32` slice (`NaN` = NULL) into `out`.
pub(crate) fn encode_nullable_f32(slice: &[f32], null_count: usize, out: &mut Vec<u8>) {
    let non_null_count = slice.len() - null_count;
    if non_null_count == 0 {
        return;
    }
    if null_count == 0 {
        encode_slice_f32(slice, out);
        return;
    }
    let mut compacted = Vec::with_capacity(non_null_count * 4);
    pack_non_null_f32(slice, non_null_count, &mut compacted);
    encode_bytes_f32(&compacted, out);
}

/// Appends `BYTE_STREAM_SPLIT` bytes for a nullable `f64` slice (`NaN` = NULL) into `out`.
pub(crate) fn encode_nullable_f64(slice: &[f64], null_count: usize, out: &mut Vec<u8>) {
    let non_null_count = slice.len() - null_count;
    if non_null_count == 0 {
        return;
    }
    if null_count == 0 {
        encode_slice_f64(slice, out);
        return;
    }
    let mut compacted = Vec::with_capacity(non_null_count * 8);
    pack_non_null_f64(slice, non_null_count, &mut compacted);
    encode_bytes_f64(&compacted, out);
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
}

/// Marker trait for floating-point primitive types supporting `BYTE_STREAM_SPLIT` encoding.
pub trait ByteStreamSplitEncodable: sealed::Sealed + SimdEncodable {
    fn encode_packed_bytes(src: &[u8], out: &mut Vec<u8>);
    fn bloom_hash(self) -> u64;
}

impl ByteStreamSplitEncodable for f32 {
    #[inline]
    fn encode_packed_bytes(src: &[u8], out: &mut Vec<u8>) {
        encode_bytes_f32(src, out);
    }

    #[inline(always)]
    fn bloom_hash(self) -> u64 {
        let normalized = if self == 0.0 { 0.0f32 } else { self };
        hash_native(normalized)
    }
}

impl ByteStreamSplitEncodable for f64 {
    #[inline]
    fn encode_packed_bytes(src: &[u8], out: &mut Vec<u8>) {
        encode_bytes_f64(src, out);
    }

    #[inline(always)]
    fn bloom_hash(self) -> u64 {
        let normalized = if self == 0.0 { 0.0f64 } else { self };
        hash_native(normalized)
    }
}

/// Encode a floating-point column chunk (`FLOAT` or `DOUBLE`) as `BYTE_STREAM_SPLIT` pages.
pub fn encode_simd<T: ByteStreamSplitEncodable>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>> {
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(vec![]);
    }

    let rows_per_page = rows_per_primitive_page(&options, primitive_type.physical_type);
    let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
    let mut bloom = bloom_guard.as_deref_mut();
    let mut pages = Vec::with_capacity(total_rows.div_ceil(rows_per_page));
    for window in page_row_windows(total_rows, rows_per_page) {
        pages.push(segments_to_page::<T>(
            columns,
            first_partition_start,
            last_partition_end,
            window,
            options,
            primitive_type.clone(),
            bloom.as_deref_mut(),
        )?);
    }
    Ok(pages)
}

fn segments_to_page<T: ByteStreamSplitEncodable>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    if primitive_type.field_info.repetition != Repetition::Optional {
        return Err(fmt_err!(
            InvalidLayout,
            "byte_stream_split encoder requires Optional repetition, got {:?} for column {}",
            primitive_type.field_info.repetition,
            primitive_type.field_info.name
        ));
    }

    // SAFETY: Column data originates from JNI/Java memory-mapped buffers.
    let mut views = unsafe {
        page_chunk_views::<T>(columns, first_partition_start, last_partition_end, window)
    };
    let first = views.next().unwrap();

    match views.next() {
        None => numeric::slice_to_page_simd::<T>(
            first.slice,
            first.adjusted_column_top,
            options,
            primitive_type,
            Encoding::ByteStreamSplit,
            bloom_hashes,
        ),
        Some(second) => multi_view_page(
            first,
            std::iter::once(second).chain(views),
            window,
            options,
            primitive_type,
            bloom_hashes,
        ),
    }
}

fn multi_view_page<'a, T: ByteStreamSplitEncodable>(
    first: PartitionChunkView<'a, T>,
    remaining: impl Iterator<Item = PartitionChunkView<'a, T>>,
    window: PageRowWindow,
    options: WriteOptions,
    primitive_type: PrimitiveType,
    mut bloom_hashes: Option<&mut BloomFilterBuilder>,
) -> ParquetResult<Page> {
    let num_rows = window.row_count;
    let mut validity = FlatValidity::new();
    validity.reset(num_rows);
    let mut statistics = MaxMin::<T>::new();
    let views: Vec<PartitionChunkView<'a, T>> = std::iter::once(first).chain(remaining).collect();

    for view in &views {
        for _ in 0..view.adjusted_column_top {
            validity.push_null();
        }
        for &value in view.slice {
            if value.is_null() {
                validity.push_null();
            } else {
                validity.push_present();
            }
        }
    }

    let null_count = validity.null_count();
    let non_null_count = num_rows - null_count;
    let def_cap = if null_count == 0 || null_count == num_rows {
        16
    } else {
        num_rows.div_ceil(8) + 16
    };
    let mut buffer = Vec::with_capacity(def_cap + size_of::<T>() * non_null_count);
    let def_levels = validity.encode_def_levels(&mut buffer, options.version)?;
    let definition_levels_byte_length = def_levels.definition_levels_byte_length;

    if non_null_count > 0 {
        if let Some(ref mut h) = bloom_hashes {
            h.reserve(non_null_count);
        }
        let mut packed = Vec::with_capacity(size_of::<T>() * non_null_count);
        for view in &views {
            for &value in view.slice {
                if !value.is_null() {
                    if options.write_statistics {
                        statistics.update(value);
                    }
                    if let Some(ref mut h) = bloom_hashes {
                        h.insert(value.bloom_hash());
                    }
                    packed.extend_from_slice(value.to_bytes().as_ref());
                }
            }
        }
        T::encode_packed_bytes(&packed, &mut buffer);
    }

    let stats = if options.write_statistics {
        Some(build_statistics(
            Some(null_count as i64),
            statistics,
            primitive_type.clone(),
        ))
    } else {
        None
    };

    build_plain_page(
        buffer,
        num_rows,
        null_count,
        definition_levels_byte_length,
        stats,
        primitive_type,
        options,
        Encoding::ByteStreamSplit,
        false,
    )
    .map(Page::Data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::column_type_to_parquet_type;
    use crate::parquet_write::tests::make_column_with_top;
    use parquet2::compression::CompressionOptions;
    use parquet2::page::DataPageHeader;
    use parquet2::schema::types::ParquetType;
    use parquet2::write::Version;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

    fn scalar_bss_f32(vals: &[f32]) -> Vec<u8> {
        let n = vals.len();
        let mut out = vec![0u8; n * 4];
        for (i, &v) in vals.iter().enumerate() {
            let b = v.to_le_bytes();
            for byte in 0..4 {
                out[byte * n + i] = b[byte];
            }
        }
        out
    }

    fn scalar_bss_f64(vals: &[f64]) -> Vec<u8> {
        let n = vals.len();
        let mut out = vec![0u8; n * 8];
        for (i, &v) in vals.iter().enumerate() {
            let b = v.to_le_bytes();
            for byte in 0..8 {
                out[byte * n + i] = b[byte];
            }
        }
        out
    }

    fn primitive_type_for(tag: ColumnTypeTag) -> PrimitiveType {
        let column_type = ColumnType::new(tag, 0);
        match column_type_to_parquet_type(0, "col", column_type, false, false).expect("type") {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive type"),
        }
    }

    fn write_options(version: Version) -> WriteOptions {
        WriteOptions {
            write_statistics: true,
            version,
            compression: CompressionOptions::Uncompressed,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        }
    }

    #[test]
    fn encode_bytes_f32_matches_scalar_all_tiers_and_lengths() {
        let specials = [
            0.0f32,
            -0.0,
            1.0,
            -1.0,
            f32::MIN_POSITIVE,
            f32::MAX,
            f32::MIN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::from_bits(0x0000_0001),
            f32::from_bits(0x7FC0_1234),
            std::f32::consts::PI,
            -std::f32::consts::E,
        ];
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            for count in [
                0usize, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 127, 128, 129, 257,
            ] {
                let vals: Vec<f32> = (0..count)
                    .map(|i| {
                        if i < specials.len() {
                            specials[i]
                        } else {
                            (i as f32) * 0.375 - 42.5
                        }
                    })
                    .collect();
                let expected = scalar_bss_f32(&vals);
                let src = unsafe {
                    std::slice::from_raw_parts(
                        vals.as_ptr() as *const u8,
                        std::mem::size_of_val(vals.as_slice()),
                    )
                };
                let mut got = vec![0xAAu8; 3]; // verify non-empty prefix preservation
                encode_bytes_f32_with_tier(tier, src, &mut got);
                assert_eq!(&got[..3], &[0xAA; 3]);
                assert_eq!(
                    &got[3..],
                    expected.as_slice(),
                    "f32 mismatch tier={tier:?} count={count}"
                );
            }
        }
    }

    #[test]
    fn encode_bytes_f64_matches_scalar_all_tiers_and_lengths() {
        let specials = [
            0.0f64,
            -0.0,
            1.0,
            -1.0,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::from_bits(0x0000_0000_0000_0001),
            f64::from_bits(0x7FF8_0000_DEAD_BEEF),
            std::f64::consts::PI,
            -std::f64::consts::E,
        ];
        for tier in crate::kernel::simd::Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
        {
            for count in [
                0usize, 1, 2, 3, 7, 15, 16, 17, 31, 32, 33, 63, 64, 65, 100, 127, 128, 129, 257,
            ] {
                let vals: Vec<f64> = (0..count)
                    .map(|i| {
                        if i < specials.len() {
                            specials[i]
                        } else {
                            (i as f64) * 1.125 - 100.25
                        }
                    })
                    .collect();
                let expected = scalar_bss_f64(&vals);
                let src = unsafe {
                    std::slice::from_raw_parts(
                        vals.as_ptr() as *const u8,
                        std::mem::size_of_val(vals.as_slice()),
                    )
                };
                let mut got = vec![0x55u8; 5];
                encode_bytes_f64_with_tier(tier, src, &mut got);
                assert_eq!(&got[..5], &[0x55; 5]);
                assert_eq!(
                    &got[5..],
                    expected.as_slice(),
                    "f64 mismatch tier={tier:?} count={count}"
                );
            }
        }
    }

    #[test]
    fn encode_simd_f32_f64_v1_v2_nulls_tops_and_multi_partition() {
        for version in [Version::V1, Version::V2] {
            let f32_p0 = vec![-0.0f32, 1.5, f32::NAN, f32::INFINITY, 2.25];
            let f32_p1 = vec![f32::NEG_INFINITY, f32::NAN, 0.0, 9.75];
            let c0 = Column::from_raw_data(
                0,
                "f",
                ColumnType::new(ColumnTypeTag::Float, 0).code(),
                3,
                f32_p0.len() + 3,
                f32_p0.as_ptr() as *const u8,
                std::mem::size_of_val(f32_p0.as_slice()),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                false,
                false,
                0,
            )
            .unwrap();
            let c1 = Column::from_raw_data(
                0,
                "f",
                ColumnType::new(ColumnTypeTag::Float, 0).code(),
                2,
                f32_p1.len() + 2,
                f32_p1.as_ptr() as *const u8,
                std::mem::size_of_val(f32_p1.as_slice()),
                std::ptr::null(),
                0,
                std::ptr::null(),
                0,
                false,
                false,
                0,
            )
            .unwrap();
            let pt = primitive_type_for(ColumnTypeTag::Float);
            let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
            let pages = encode_simd::<f32>(
                &[c0, c1],
                0,
                f32_p1.len() + 2,
                &pt,
                write_options(version),
                Some(bloom.clone()),
            )
            .expect("encode f32 multi-partition");
            assert_eq!(pages.len(), 1);
            match &pages[0] {
                Page::Data(d) => match &d.header {
                    DataPageHeader::V1(h) => {
                        assert_eq!(h.num_values, 14);
                        assert_eq!(h.encoding.0, 9); // BYTE_STREAM_SPLIT = 9
                    }
                    DataPageHeader::V2(h) => {
                        assert_eq!(h.num_values, 14);
                        assert_eq!(h.num_nulls, 7); // 3 top + 1 NaN + 2 top + 1 NaN
                        assert_eq!(h.encoding.0, 9);
                    }
                },
                _ => panic!("expected data page"),
            }
            // -0.0 and +0.0 canonicalize to the same bloom hash.
            assert_eq!(bloom.lock().unwrap().len(), 6);

            // All-null f64 single-partition page
            let all_null = vec![f64::NAN; 17];
            let cn = make_column_with_top("d", ColumnTypeTag::Double, &all_null, 0, 0);
            let pt64 = primitive_type_for(ColumnTypeTag::Double);
            let pages_null = encode_simd::<f64>(&[cn], 0, 17, &pt64, write_options(version), None)
                .expect("encode all-null f64");
            assert_eq!(pages_null.len(), 1);
        }
    }

    #[test]
    fn encode_simd_zero_rows_required_rejection_no_stats_and_inf_only_multi_view() {
        use parquet2::statistics::PrimitiveStatistics;

        let pt32 = primitive_type_for(ColumnTypeTag::Float);
        let pt64 = primitive_type_for(ColumnTypeTag::Double);

        // 1. total_rows == 0 returns empty Vec<Page>
        let empty: Vec<f32> = vec![];
        let empty_col = make_column_with_top("f", ColumnTypeTag::Float, &empty, 0, 0);
        let pages = encode_simd::<f32>(&[empty_col], 0, 0, &pt32, write_options(Version::V2), None)
            .expect("empty encode");
        assert!(pages.is_empty());

        // 2. Repetition::Required is rejected with an error
        let required_pt = match column_type_to_parquet_type(
            0,
            "f",
            ColumnType::new(ColumnTypeTag::Float, 0),
            true,
            false,
        )
        .unwrap()
        {
            ParquetType::PrimitiveType(pt) => pt,
            _ => panic!("expected primitive"),
        };
        let vals = vec![1.0f32, 2.0, 3.0];
        let req_col = make_column_with_top("f", ColumnTypeTag::Float, &vals, 0, 0);
        assert!(
            encode_simd::<f32>(
                &[req_col],
                0,
                3,
                &required_pt,
                write_options(Version::V2),
                None
            )
            .is_err(),
            "Required repetition must be rejected"
        );

        // 3. write_statistics: false suppresses statistics on both single-view and multi-view
        for version in [Version::V1, Version::V2] {
            let mut opts_no_stats = write_options(version);
            opts_no_stats.write_statistics = false;

            let d0 = vec![1.25f64, f64::NAN, -2.5];
            let d1 = vec![3.75f64, 0.0, f64::NAN];
            let c0 = make_column_with_top("d", ColumnTypeTag::Double, &d0, 0, 0);
            let c1 = make_column_with_top("d", ColumnTypeTag::Double, &d1, 0, 0);

            let single =
                encode_simd::<f64>(&[c0], 0, d0.len(), &pt64, opts_no_stats, None).unwrap();
            assert_eq!(single.len(), 1);
            let Page::Data(sp) = &single[0] else {
                panic!("expected data page");
            };
            assert!(sp.statistics().is_none());

            let multi =
                encode_simd::<f64>(&[c0, c1], 0, d1.len(), &pt64, opts_no_stats, None).unwrap();
            assert_eq!(multi.len(), 1);
            let Page::Data(mp) = &multi[0] else {
                panic!("expected data page");
            };
            assert!(mp.statistics().is_none());
        }

        // 4. multi_view_page for f64 (with stats + bloom) and all-NULL multi-view (f32 & f64)
        for version in [Version::V1, Version::V2] {
            let p0 = vec![-0.0f64, f64::NAN, 4.5];
            let p1 = vec![0.0f64, -1.25, f64::NAN];
            let c0 = make_column_with_top("d", ColumnTypeTag::Double, &p0, 0, 0);
            let c1 = make_column_with_top("d", ColumnTypeTag::Double, &p1, 0, 0);
            let bloom = Arc::new(Mutex::new(BloomFilterBuilder::new()));
            let pages = encode_simd::<f64>(
                &[c0, c1],
                0,
                p1.len(),
                &pt64,
                write_options(version),
                Some(bloom.clone()),
            )
            .unwrap();
            assert_eq!(pages.len(), 1);
            // -0.0 and +0.0 canonicalize to the same bloom hash -> 3 distinct hashes (-1.25, 0.0, 4.5).
            assert_eq!(bloom.lock().unwrap().len(), 3);
            let Page::Data(dp) = &pages[0] else {
                panic!("expected data page");
            };
            let st = dp.statistics().expect("stats present").expect("stats ok");
            let ps = st
                .as_any()
                .downcast_ref::<PrimitiveStatistics<f64>>()
                .unwrap();
            assert_eq!(ps.null_count, Some(2));
            assert_eq!(ps.min_value, Some(-1.25));
            assert_eq!(ps.max_value, Some(4.5));

            // All-NULL multi-view (f32 and f64)
            let nf0 = vec![f32::NAN; 4];
            let nf1 = vec![f32::NAN; 5];
            let cf0 = make_column_with_top("f", ColumnTypeTag::Float, &nf0, 0, 0);
            let cf1 = make_column_with_top("f", ColumnTypeTag::Float, &nf1, 0, 0);
            let pages_nf = encode_simd::<f32>(
                &[cf0, cf1],
                0,
                nf1.len(),
                &pt32,
                write_options(version),
                None,
            )
            .unwrap();
            let Page::Data(dp_nf) = &pages_nf[0] else {
                panic!("expected data page");
            };
            let ps_nf = dp_nf
                .statistics()
                .unwrap()
                .unwrap()
                .as_any()
                .downcast_ref::<PrimitiveStatistics<f32>>()
                .unwrap()
                .clone();
            assert_eq!(ps_nf.null_count, Some(9));
            assert_eq!(ps_nf.min_value, None);
            assert_eq!(ps_nf.max_value, None);

            let nd0 = vec![f64::NAN; 3];
            let nd1 = vec![f64::NAN; 4];
            let cd0 = make_column_with_top("d", ColumnTypeTag::Double, &nd0, 0, 0);
            let cd1 = make_column_with_top("d", ColumnTypeTag::Double, &nd1, 0, 0);
            let pages_nd = encode_simd::<f64>(
                &[cd0, cd1],
                0,
                nd1.len(),
                &pt64,
                write_options(version),
                None,
            )
            .unwrap();
            let Page::Data(dp_nd) = &pages_nd[0] else {
                panic!("expected data page");
            };
            let ps_nd = dp_nd
                .statistics()
                .unwrap()
                .unwrap()
                .as_any()
                .downcast_ref::<PrimitiveStatistics<f64>>()
                .unwrap()
                .clone();
            assert_eq!(ps_nd.null_count, Some(7));
            assert_eq!(ps_nd.min_value, None);
            assert_eq!(ps_nd.max_value, None);
        }

        // 5. +INFINITY-only and -INFINITY-only multi-partition pages must record exact +/-INFINITY
        //    bounds (not finite f32::MAX/MIN sentinels from SimdMaxMin).
        for (inf32, inf64) in [
            (f32::INFINITY, f64::INFINITY),
            (f32::NEG_INFINITY, f64::NEG_INFINITY),
        ] {
            for version in [Version::V1, Version::V2] {
                let f0 = vec![inf32, f32::NAN];
                let f1 = vec![f32::NAN, inf32];
                let cf0 = make_column_with_top("f", ColumnTypeTag::Float, &f0, 0, 0);
                let cf1 = make_column_with_top("f", ColumnTypeTag::Float, &f1, 0, 0);
                let pages32 = encode_simd::<f32>(
                    &[cf0, cf1],
                    0,
                    f1.len(),
                    &pt32,
                    write_options(version),
                    None,
                )
                .unwrap();
                let Page::Data(dp32) = &pages32[0] else {
                    panic!("expected data page");
                };
                let ps32 = dp32
                    .statistics()
                    .unwrap()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<PrimitiveStatistics<f32>>()
                    .unwrap()
                    .clone();
                assert_eq!(ps32.null_count, Some(2));
                assert_eq!(ps32.min_value.unwrap().to_bits(), inf32.to_bits());
                assert_eq!(ps32.max_value.unwrap().to_bits(), inf32.to_bits());

                let d0 = vec![inf64, f64::NAN];
                let d1 = vec![f64::NAN, inf64];
                let cd0 = make_column_with_top("d", ColumnTypeTag::Double, &d0, 0, 0);
                let cd1 = make_column_with_top("d", ColumnTypeTag::Double, &d1, 0, 0);
                let pages64 = encode_simd::<f64>(
                    &[cd0, cd1],
                    0,
                    d1.len(),
                    &pt64,
                    write_options(version),
                    None,
                )
                .unwrap();
                let Page::Data(dp64) = &pages64[0] else {
                    panic!("expected data page");
                };
                let ps64 = dp64
                    .statistics()
                    .unwrap()
                    .unwrap()
                    .as_any()
                    .downcast_ref::<PrimitiveStatistics<f64>>()
                    .unwrap()
                    .clone();
                assert_eq!(ps64.null_count, Some(2));
                assert_eq!(ps64.min_value.unwrap().to_bits(), inf64.to_bits());
                assert_eq!(ps64.max_value.unwrap().to_bits(), inf64.to_bits());
            }
        }
    }
}
