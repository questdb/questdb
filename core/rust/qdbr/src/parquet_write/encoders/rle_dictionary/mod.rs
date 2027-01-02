use std::fmt::Debug;
use std::hash::Hash;
use std::simd::cmp::SimdPartialEq;
use std::simd::{u16x32, u32x16, u32x8, u64x8, u8x64};
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_byte, hash_native, BloomFilterBuilder};
use parquet2::encoding::hybrid_rle::encode_u32_slice;
use parquet2::encoding::Encoding;
use parquet2::page::{DictPage, Page};
use parquet2::schema::types::PrimitiveType;
use parquet2::statistics::{
    serialize_statistics, ParquetStatistics, PrimitiveStatistics, Statistics,
};
use parquet2::types::NativeType;
use rapidhash::RapidHashMap;

use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::encoders::helpers::{
    column_chunk_row_count, hash_native_bloom, lock_bloom_set, partition_chunk_slice,
    write_utf8_from_utf16_le_bytes, FlatValidity, DEFAULT_DICT_PAGE_ROWS, DEFAULT_PAGE_SIZE,
};
use crate::parquet_write::encoders::numeric::StatsUpdater;
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::{Column, TimestampValues};
use crate::parquet_write::util::{
    bit_width, build_plain_page, encode_all_ones_def_levels, encode_all_zeros_def_levels,
    BinaryMaxMinStats, MaxMin,
};

pub mod adaptive;
mod fixed;
mod primitive;
#[cfg(test)]
mod tests;
mod varlen;

pub use adaptive::{is_adaptive_dict_type, AdaptiveDictLimits, ADAPTIVE_MIN_ROWS};
pub use fixed::{
    encode_decimal, encode_decimal_adaptive, encode_fixed_len_bytes,
    encode_fixed_len_bytes_adaptive,
};
pub use primitive::{
    encode_int_notnull, encode_int_notnull_adaptive, encode_int_nullable,
    encode_int_nullable_adaptive, encode_simd, encode_simd_adaptive,
};
pub use varlen::{
    encode_binary, encode_binary_adaptive, encode_string, encode_string_adaptive, encode_varchar,
    encode_varchar_adaptive,
};

use adaptive::{stage1_strided_probe, RleRunTracker};

/// Sentinel value stored in `row_keys` to mark a NULL row in Optional columns.
/// Parquet Thrift `DictionaryPageHeader.num_values` is `i32`, so valid dictionary
/// keys are always strictly `< u32::MAX`.
pub(super) const NULL_KEY: u32 = u32::MAX;

/// Maximum dictionary size for which multi-page statistics deduplicate key lookups
/// through a reusable L1-resident `seen` bitmap (8 KiB at 65,536 entries).
pub(super) const MAX_DICT_STATS_BITMAP_KEYS: usize = 1 << 16;

const BITS_PER_WORD: usize = u64::BITS as usize;

/// Minimum identical consecutive elements before invoking SIMD run-length scanning
/// (avoids `dispatch` overhead on high-entropy / random columns).
const MIN_SIMD_RUN_TRIGGER: usize = 4;

// ---------------------------------------------------------------------------
// SIMD helpers (zero-allocation SimdTask kernels; zero sse_helpers / stubs)
// ---------------------------------------------------------------------------

struct ExtractValidityFromKeys<'a> {
    row_keys: &'a [u32],
    out_bits: &'a mut [u8],
}

impl SimdTask for ExtractValidityFromKeys<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let Self { row_keys, out_bits } = self;
        let null_vec = u32x16::splat(NULL_KEY);
        let (chunks16, tail16) = row_keys.as_chunks::<16>();
        let mut null_count = 0usize;
        let mut byte_idx = 0usize;

        for chunk in chunks16 {
            let v = u32x16::from_array(*chunk);
            let mask = v.simd_ne(null_vec).to_bitmask() as u16;
            let [lo, hi] = mask.to_le_bytes();
            out_bits[byte_idx] = lo;
            out_bits[byte_idx + 1] = hi;
            byte_idx += 2;
            null_count += (16 - mask.count_ones()) as usize;
        }

        let (chunks8, tail8) = tail16.as_chunks::<8>();
        for chunk in chunks8 {
            let v = u32x8::from_array(*chunk);
            let mask = v.simd_ne(u32x8::splat(NULL_KEY)).to_bitmask() as u8;
            out_bits[byte_idx] = mask;
            byte_idx += 1;
            null_count += (8 - mask.count_ones()) as usize;
        }

        if !tail8.is_empty() {
            let mut byte = 0u8;
            for (bit, &key) in tail8.iter().enumerate() {
                if key != NULL_KEY {
                    byte |= 1u8 << bit;
                } else {
                    null_count += 1;
                }
            }
            out_bits[byte_idx] = byte;
        }
        null_count
    }
}

struct CompactNonNullKeys<'a> {
    row_keys: &'a [u32],
    out_keys: &'a mut [u32],
}

impl SimdTask for CompactNonNullKeys<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> usize {
        let Self { row_keys, out_keys } = self;
        let null_vec = u32x16::splat(NULL_KEY);
        let (chunks64, tail) = row_keys.as_chunks::<64>();
        let mut out_pos = 0usize;
        let out_len = out_keys.len();

        for chunk in chunks64 {
            let m0 = u32x16::from_slice(&chunk[0..16])
                .simd_ne(null_vec)
                .to_bitmask();
            let m1 = u32x16::from_slice(&chunk[16..32])
                .simd_ne(null_vec)
                .to_bitmask();
            let m2 = u32x16::from_slice(&chunk[32..48])
                .simd_ne(null_vec)
                .to_bitmask();
            let m3 = u32x16::from_slice(&chunk[48..64])
                .simd_ne(null_vec)
                .to_bitmask();
            let mask = m0 | (m1 << 16) | (m2 << 32) | (m3 << 48);
            if mask == 0 {
                continue;
            }
            if mask == u64::MAX {
                out_keys[out_pos..out_pos + 64].copy_from_slice(chunk);
                out_pos += 64;
            } else if out_pos + 64 <= out_len {
                // SAFETY: `chunk` holds 64 readable `u32` elements, `out_keys[out_pos..]` has at
                // least 64 writable `u32` slots, and `chunk` and `out_keys` do not overlap.
                out_pos += unsafe {
                    simd.compress_u32_64(chunk.as_ptr(), mask, out_keys.as_mut_ptr().add(out_pos))
                };
            } else {
                let mut scratch = [0u32; 64];
                // SAFETY: `chunk` has 64 readable elements and `scratch` has 64 writable slots.
                let written =
                    unsafe { simd.compress_u32_64(chunk.as_ptr(), mask, scratch.as_mut_ptr()) };
                out_keys[out_pos..out_pos + written].copy_from_slice(&scratch[..written]);
                out_pos += written;
            }
        }

        for &key in tail {
            if key != NULL_KEY {
                out_keys[out_pos] = key;
                out_pos += 1;
            }
        }
        out_pos
    }
}

#[inline]
fn simd_extract_validity(row_keys: &[u32], out_bits: &mut [u8]) -> usize {
    dispatch(
        Tier::detect(),
        ExtractValidityFromKeys { row_keys, out_bits },
    )
}

#[inline]
fn simd_compact_non_null_keys(row_keys: &[u32], out_keys: &mut [u32]) {
    let written = dispatch(Tier::detect(), CompactNonNullKeys { row_keys, out_keys });
    debug_assert_eq!(written, out_keys.len());
}

struct UniformRunU8<'a> {
    slice: &'a [u8],
    needle: u8,
}

impl SimdTask for UniformRunU8<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let needle = u8x64::splat(self.needle);
        let (chunks, tail) = self.slice.as_chunks::<64>();
        let mut count = 0usize;
        for chunk in chunks {
            let eq = u8x64::from_array(*chunk).simd_eq(needle);
            if !eq.all() {
                return count + (!eq.to_bitmask()).trailing_zeros() as usize;
            }
            count += 64;
        }
        for &v in tail {
            if v != self.needle {
                break;
            }
            count += 1;
        }
        count
    }
}

struct UniformRunU16<'a> {
    slice: &'a [u16],
    needle: u16,
}

impl SimdTask for UniformRunU16<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let needle = u16x32::splat(self.needle);
        let (chunks, tail) = self.slice.as_chunks::<32>();
        let mut count = 0usize;
        for chunk in chunks {
            let eq = u16x32::from_array(*chunk).simd_eq(needle);
            if !eq.all() {
                return count + (!(eq.to_bitmask() as u32)).trailing_zeros() as usize;
            }
            count += 32;
        }
        for &v in tail {
            if v != self.needle {
                break;
            }
            count += 1;
        }
        count
    }
}

struct UniformRunU32<'a> {
    slice: &'a [u32],
    needle: u32,
}

impl SimdTask for UniformRunU32<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let needle = u32x16::splat(self.needle);
        let (chunks, tail) = self.slice.as_chunks::<16>();
        let mut count = 0usize;
        for chunk in chunks {
            let eq = u32x16::from_array(*chunk).simd_eq(needle);
            if !eq.all() {
                return count + (!(eq.to_bitmask() as u16)).trailing_zeros() as usize;
            }
            count += 16;
        }
        for &v in tail {
            if v != self.needle {
                break;
            }
            count += 1;
        }
        count
    }
}

struct UniformRunU64<'a> {
    slice: &'a [u64],
    needle: u64,
}

impl SimdTask for UniformRunU64<'_> {
    type Output = usize;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> usize {
        let needle = u64x8::splat(self.needle);
        let (chunks, tail) = self.slice.as_chunks::<8>();
        let mut count = 0usize;
        for chunk in chunks {
            let eq = u64x8::from_array(*chunk).simd_eq(needle);
            if !eq.all() {
                return count + (!(eq.to_bitmask() as u8)).trailing_zeros() as usize;
            }
            count += 8;
        }
        for &v in tail {
            if v != self.needle {
                break;
            }
            count += 1;
        }
        count
    }
}

/// Scans how many leading elements of `slice` are bit-identical to `slice[0]`,
/// dispatching a SIMD vector scan once at least `MIN_SIMD_RUN_TRIGGER` identical
/// elements are detected. Works for any 1-, 2-, 4-, or 8-byte `Copy` type
/// (including `f32`/`f64`, where raw bit equality preserves `-0.0` vs `+0.0`).
#[inline]
fn uniform_bit_run_len<T: Copy>(slice: &[T]) -> usize {
    let len = slice.len();
    if len <= 1 {
        return len;
    }
    match (std::mem::size_of::<T>(), std::mem::align_of::<T>()) {
        (1, _) => {
            // SAFETY: `T` is `Copy` with size 1; reading initialized bytes as `u8` is sound.
            let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr() as *const u8, len) };
            let first = raw[0];
            if len >= MIN_SIMD_RUN_TRIGGER && raw[1] == first && raw[2] == first && raw[3] == first
            {
                dispatch(Tier::detect(), UniformRunU8 { slice: raw, needle: first })
            } else {
                1
            }
        }
        (2, a) if a >= std::mem::align_of::<u16>() => {
            // SAFETY: `T` is `Copy` with size 2 and alignment >= align_of::<u16>().
            let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr() as *const u16, len) };
            let first = raw[0];
            if len >= MIN_SIMD_RUN_TRIGGER && raw[1] == first && raw[2] == first && raw[3] == first
            {
                dispatch(Tier::detect(), UniformRunU16 { slice: raw, needle: first })
            } else {
                1
            }
        }
        (4, a) if a >= std::mem::align_of::<u32>() => {
            // SAFETY: `T` is `Copy` with size 4 and alignment >= align_of::<u32>().
            let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr() as *const u32, len) };
            let first = raw[0];
            if len >= MIN_SIMD_RUN_TRIGGER && raw[1] == first && raw[2] == first && raw[3] == first
            {
                dispatch(Tier::detect(), UniformRunU32 { slice: raw, needle: first })
            } else {
                1
            }
        }
        (8, a) if a >= std::mem::align_of::<u64>() => {
            // SAFETY: `T` is `Copy` with size 8 and alignment >= align_of::<u64>().
            let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr() as *const u64, len) };
            let first = raw[0];
            if len >= MIN_SIMD_RUN_TRIGGER && raw[1] == first && raw[2] == first && raw[3] == first
            {
                dispatch(Tier::detect(), UniformRunU64 { slice: raw, needle: first })
            } else {
                1
            }
        }
        _ => 1,
    }
}

/// Read raw 1/2/4/8-byte value as `u64` for Stage 1 stack probing.
#[inline(always)]
fn primitive_to_probe_u64<P: NativeType>(value: P) -> u64 {
    let bytes = value.to_bytes();
    let slice = bytes.as_ref();
    let mut buf = [0u8; 8];
    let n = slice.len().min(8);
    buf[..n].copy_from_slice(&slice[..n]);
    u64::from_le_bytes(buf)
}

// ---------------------------------------------------------------------------
// Designated timestamp strided RleDictionary encoder
// ---------------------------------------------------------------------------

/// RleDictionary-encode a designated-timestamp column whose primary data is a
/// 16-byte-strided merge index, emitting 1 DictPage + >= 1 DataPages.
pub fn encode_designated_timestamp_strided(
    columns: &[Column],
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
) -> ParquetResult<Vec<Page>> {
    debug_assert_eq!(columns.len(), 1);
    let column = &columns[0];
    debug_assert!(column.strided_timestamp_16);
    debug_assert_eq!(column.column_top, 0);

    let slice: &[[i64; 2]] = match column.timestamp_values() {
        TimestampValues::Strided16(s) => s,
        TimestampValues::Contiguous(_) => {
            return Err(fmt_err!(
                InvalidLayout,
                "encode_designated_timestamp_strided called on contiguous column"
            ));
        }
    };

    if slice.is_empty() {
        return Ok(vec![]);
    }

    let mut dict_map: RapidHashMap<<i64 as NativeType>::Bytes, u32> = RapidHashMap::default();
    let mut dict_entries: Vec<i64> = Vec::new();
    let mut row_keys: Vec<u32> = Vec::with_capacity(slice.len());
    let mut prev: Option<(i64, u32)> = None;

    for pair in slice {
        let ts = pair[0];
        let key = match prev {
            Some((prev_ts, prev_key)) if ts == prev_ts => prev_key,
            _ => {
                let k = upsert_dict_entry_no_stats::<i64>(&mut dict_map, &mut dict_entries, ts)?;
                prev = Some((ts, k));
                k
            }
        };
        row_keys.push(key);
    }

    let dict_entry_count = dict_entries.len();
    let mut dict_buffer = Vec::with_capacity(dict_entry_count * std::mem::size_of::<i64>());
    for &entry in &dict_entries {
        dict_buffer.extend_from_slice(&entry.to_le_bytes());
    }
    if let Some(mut bloom_guard) = lock_bloom_set(bloom_set.as_ref())? {
        bloom_guard.build_from_unique(
            dict_entry_count,
            options.bloom_filter_fpp,
            dict_entries.iter().map(|&entry| hash_native(entry)),
        );
    }

    let dict_page = build_dict_page(dict_buffer, dict_entry_count);
    emit_dict_data_pages(
        &row_keys,
        0,
        dict_entry_count,
        primitive_type,
        options,
        Repetition::Required,
        dict_page,
        |page_keys, page_nulls, is_single_page, seen| {
            build_primitive_page_stats::<i64, false>(
                page_keys,
                &dict_entries,
                page_nulls,
                is_single_page,
                seen,
                primitive_type,
            )
        },
    )
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum Repetition {
    Required,
    Optional,
}

impl Repetition {
    #[inline]
    pub(super) fn is_required(self) -> bool {
        matches!(self, Repetition::Required)
    }
}

// ---------------------------------------------------------------------------
// Generic primitive RleDictionary encoder (explicit & adaptive)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub(super) fn encode_primitive<T, P, F, G, const UNSIGNED_STATS: bool>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<BloomFilterBuilder>>>,
    repetition: Repetition,
    column_top_default: Option<P>,
    transmuter: impl Fn(&Column) -> ParquetResult<&[T]>,
    is_null: F,
    project: G,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>>
where
    T: Copy + Debug,
    P: NativeType,
    P::Bytes: Eq + Hash + Copy,
    F: Fn(T) -> bool,
    G: Fn(T) -> P,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    let num_partitions = columns.len();
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(Some(vec![]));
    }

    // Stage 0 & Stage 1 (stack-only L1D windowed pre-probe) when adaptive.
    let mut adaptive = adaptive;
    if let Some(ref mut limits) = adaptive {
        let should_try = stage1_strided_probe(
            columns,
            first_partition_start,
            last_partition_end,
            total_rows,
            limits,
            false,
            |column, data_idx| {
                let typed = transmuter(column)?;
                let value = typed[data_idx];
                if is_null(value) {
                    Ok(None)
                } else {
                    Ok(Some((primitive_to_probe_u64(project(value)), 0)))
                }
            },
        )?;
        if !should_try {
            return Ok(None);
        }
    }

    let max_entries = adaptive.map_or(usize::MAX, |l| l.max_entries);
    let max_dict_bytes = adaptive.map_or(usize::MAX, |l| l.max_dict_bytes);
    let value_width = std::mem::size_of::<P>();

    let mut dict_map: RapidHashMap<P::Bytes, u32> = RapidHashMap::default();
    let mut dict_entries: Vec<P> = Vec::new();
    let mut row_keys: Vec<u32> = Vec::with_capacity(total_rows);
    let mut total_null_count = 0usize;
    let mut rle_tracker = RleRunTracker::new();
    let mut prev: Option<(P::Bytes, u32)> = None;

    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        let typed = transmuter(column)?;
        let slice = &typed[chunk.lower_bound..chunk.upper_bound];

        if repetition.is_required() && chunk.adjusted_column_top > 0 {
            let default_p = column_top_default.ok_or_else(|| {
                fmt_err!(
                    Layout,
                    "encode_primitive: Required column has column top but no default supplied"
                )
            })?;
            let Some(default_key) = upsert_bounded::<P>(
                &mut dict_map,
                &mut dict_entries,
                default_p,
                max_entries,
                max_dict_bytes,
                value_width,
            )?
            else {
                return Ok(None);
            };
            prev = Some((default_p.to_bytes(), default_key));
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, default_key);
            if adaptive.is_some() {
                rle_tracker.push_key_repeat(default_key, chunk.adjusted_column_top);
            }
        } else if chunk.adjusted_column_top > 0 {
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, NULL_KEY);
            total_null_count += chunk.adjusted_column_top;
        }

        let mut idx = 0usize;
        let len = slice.len();
        while idx < len {
            let value = slice[idx];
            let run_len = uniform_bit_run_len(&slice[idx..]);
            if is_null(value) {
                if repetition.is_required() {
                    return Err(fmt_err!(
                        Layout,
                        "encountered null value in Required column"
                    ));
                }
                row_keys.resize(row_keys.len() + run_len, NULL_KEY);
                total_null_count += run_len;
            } else {
                let p = project(value);
                let bytes = p.to_bytes();
                let key = match prev {
                    Some((prev_bytes, prev_key)) if bytes == prev_bytes => prev_key,
                    _ => {
                        let Some(k) = upsert_bounded_bytes::<P>(
                            &mut dict_map,
                            &mut dict_entries,
                            p,
                            bytes,
                            max_entries,
                            max_dict_bytes,
                            value_width,
                        )?
                        else {
                            return Ok(None);
                        };
                        prev = Some((bytes, k));
                        k
                    }
                };
                if run_len == 1 {
                    row_keys.push(key);
                } else {
                    row_keys.resize(row_keys.len() + run_len, key);
                }
                if adaptive.is_some() {
                    rle_tracker.push_key_repeat(key, run_len);
                }
            }
            idx += run_len;
        }
    }

    let dict_entry_count = dict_entries.len();
    let dict_bytes = dict_entry_count * value_width;
    let non_null_rows = total_rows - total_null_count;

    // Stage 2 Circuit Breaker 3: check uncompressed footprint win before serializing pages.
    if let Some(limits) = adaptive {
        let (rle_saved_rows, rle_run_count) = rle_tracker.finish();
        let raw_bytes = non_null_rows * value_width;
        if !limits.passes_ratio_check(
            dict_bytes,
            dict_entry_count,
            non_null_rows,
            rle_saved_rows,
            rle_run_count,
            raw_bytes,
        ) {
            return Ok(None);
        }
    }

    let mut dict_buffer = Vec::with_capacity(dict_bytes);
    for entry in &dict_entries {
        dict_buffer.extend_from_slice(entry.to_bytes().as_ref());
    }
    if let Some(mut bloom_guard) = lock_bloom_set(bloom_set.as_ref())? {
        bloom_guard.build_from_unique(
            dict_entry_count,
            options.bloom_filter_fpp,
            dict_entries.iter().map(|&entry| hash_native_bloom(entry)),
        );
    }

    let dict_page = build_dict_page(dict_buffer, dict_entry_count);
    let pages = emit_dict_data_pages(
        &row_keys,
        total_null_count,
        dict_entry_count,
        primitive_type,
        options,
        repetition,
        dict_page,
        |page_keys, page_nulls, is_single_page, seen| {
            build_primitive_page_stats::<P, UNSIGNED_STATS>(
                page_keys,
                &dict_entries,
                page_nulls,
                is_single_page,
                seen,
                primitive_type,
            )
        },
    )?;
    Ok(Some(pages))
}

#[inline]
pub(super) fn upsert_dict_entry_no_stats<P>(
    dict_map: &mut RapidHashMap<P::Bytes, u32>,
    dict_entries: &mut Vec<P>,
    value: P,
) -> ParquetResult<u32>
where
    P: NativeType,
    P::Bytes: Eq + Hash,
{
    let bytes = value.to_bytes();
    if let Some(&id) = dict_map.get(&bytes) {
        return Ok(id);
    }
    if dict_entries.len() >= NULL_KEY as usize {
        return Err(fmt_err!(Layout, "dictionary exceeds u32::MAX entries"));
    }
    let id = dict_entries.len() as u32;
    dict_map.insert(bytes, id);
    dict_entries.push(value);
    Ok(id)
}

#[inline]
pub(super) fn upsert_bounded<P>(
    dict_map: &mut RapidHashMap<P::Bytes, u32>,
    dict_entries: &mut Vec<P>,
    value: P,
    max_entries: usize,
    max_dict_bytes: usize,
    value_width: usize,
) -> ParquetResult<Option<u32>>
where
    P: NativeType,
    P::Bytes: Eq + Hash,
{
    let bytes = value.to_bytes();
    upsert_bounded_bytes(
        dict_map,
        dict_entries,
        value,
        bytes,
        max_entries,
        max_dict_bytes,
        value_width,
    )
}

#[inline]
pub(super) fn upsert_bounded_bytes<P>(
    dict_map: &mut RapidHashMap<P::Bytes, u32>,
    dict_entries: &mut Vec<P>,
    value: P,
    bytes: P::Bytes,
    max_entries: usize,
    max_dict_bytes: usize,
    value_width: usize,
) -> ParquetResult<Option<u32>>
where
    P: NativeType,
    P::Bytes: Eq + Hash,
{
    if let Some(&id) = dict_map.get(&bytes) {
        return Ok(Some(id));
    }
    let next_len = dict_entries.len();
    if next_len >= max_entries || (next_len + 1).saturating_mul(value_width) > max_dict_bytes {
        return Ok(None);
    }
    if next_len >= NULL_KEY as usize {
        return Err(fmt_err!(Layout, "dictionary exceeds u32::MAX entries"));
    }
    let id = next_len as u32;
    dict_map.insert(bytes, id);
    dict_entries.push(value);
    Ok(Some(id))
}

pub(super) fn build_dict_page(dict_buffer: Vec<u8>, dict_entry_count: usize) -> DictPage {
    let unique_count = if dict_buffer.is_empty() {
        0
    } else {
        dict_entry_count
    };
    DictPage::new(dict_buffer, unique_count, false)
}

/// Computes `(start_row, row_count)` windows for `RleDictionary` data pages so every page
/// stays within both `max_page_size` bytes of estimated hybrid-RLE encoded keys + definition
/// levels AND [`DEFAULT_DICT_PAGE_ROWS`] (20,000) rows (guaranteeing >= 1 row per page).
fn compute_dict_page_windows(
    row_keys: &[u32],
    bits_per_key: usize,
    is_optional: bool,
    options: WriteOptions,
) -> Vec<(usize, usize)> {
    let total_rows = row_keys.len();
    if total_rows == 0 {
        return Vec::new();
    }
    let max_page_size = options.data_page_size.unwrap_or(DEFAULT_PAGE_SIZE).max(1);
    if max_page_size == 1 {
        return (0..total_rows).map(|i| (i, 1)).collect();
    }

    // O(1) fast path: when worst-case bitpacked keys + def levels for DEFAULT_DICT_PAGE_ROWS
    // fit inside max_page_size (true for default 1 MiB page size and all <= 65_536-entry dicts),
    // split cleanly every DEFAULT_DICT_PAGE_ROWS without scanning row_keys.
    let worst_bits_per_row = bits_per_key + usize::from(is_optional);
    let max_bytes_for_row_cap = (DEFAULT_DICT_PAGE_ROWS * worst_bits_per_row).div_ceil(8) + 16;
    if max_bytes_for_row_cap <= max_page_size {
        let mut windows = Vec::with_capacity(total_rows.div_ceil(DEFAULT_DICT_PAGE_ROWS));
        let mut offset = 0usize;
        while offset < total_rows {
            let count = DEFAULT_DICT_PAGE_ROWS.min(total_rows - offset);
            windows.push((offset, count));
            offset += count;
        }
        return windows;
    }

    // Small explicit data_page_size: track actual hybrid-RLE encoded bytes + def-level bytes
    // so long RLE runs are never shredded into tiny header-dominated micro-pages while
    // bitpacked non-run pages strictly obey max_page_size.
    let max_bits = max_page_size.saturating_mul(8);
    let mut windows = Vec::new();
    let mut page_start = 0usize;
    let mut page_rows = 0usize;
    let mut est_bits = 8usize; // 1-byte bit_width prefix
    let mut prev_key = NULL_KEY;
    let mut key_run_len = 0usize;
    let mut prev_is_null = false;
    let mut def_run_len = 0usize;

    for (idx, &key) in row_keys.iter().enumerate() {
        if page_rows > 0 && (page_rows >= DEFAULT_DICT_PAGE_ROWS || est_bits >= max_bits) {
            windows.push((page_start, page_rows));
            page_start = idx;
            page_rows = 0;
            est_bits = 8;
            prev_key = NULL_KEY;
            key_run_len = 0;
            def_run_len = 0;
        }

        let is_null = key == NULL_KEY;
        if is_optional {
            if def_run_len > 0 && is_null == prev_is_null {
                def_run_len += 1;
                if def_run_len < 8 {
                    est_bits += 1;
                } else if def_run_len == 8 {
                    est_bits = est_bits.saturating_sub(7) + 24;
                }
            } else {
                prev_is_null = is_null;
                def_run_len = 1;
                est_bits += 1;
            }
        }

        if !is_null {
            if key_run_len > 0 && key == prev_key {
                key_run_len += 1;
                if key_run_len < 8 {
                    est_bits += bits_per_key;
                } else if key_run_len == 8 {
                    est_bits = est_bits.saturating_sub(7 * bits_per_key) + 32;
                }
            } else {
                prev_key = key;
                key_run_len = 1;
                est_bits += bits_per_key;
            }
        }

        page_rows += 1;
    }

    if page_rows > 0 {
        windows.push((page_start, page_rows));
    }
    windows
}

/// Emit `1 DictPage + N DataPages` for any `RleDictionary` column chunk.
///
/// Splits `row_keys` using [`compute_dict_page_windows`] and computes exact per-page
/// statistics, validity bitmaps (SIMD-accelerated for mixed-null pages), and
/// null counts so Parquet `ColumnIndex` / `OffsetIndex` prune pages accurately.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_dict_data_pages<S>(
    row_keys: &[u32],
    total_null_count: usize,
    dict_entry_count: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    repetition: Repetition,
    dict_page: DictPage,
    mut build_page_stats: S,
) -> ParquetResult<Vec<Page>>
where
    S: FnMut(&[u32], usize, bool, Option<&mut [u64]>) -> ParquetStatistics,
{
    let total_rows = row_keys.len();
    let required = repetition.is_required();

    let max_key = if dict_entry_count == 0 {
        0u32
    } else {
        (dict_entry_count - 1) as u32
    };
    let bits_per_key = bit_width(max_key as u64);

    let windows = compute_dict_page_windows(row_keys, bits_per_key as usize, !required, options);
    let num_data_pages = windows.len();
    let is_single_page = num_data_pages == 1;

    // Reusable L1-resident seen-key bitmap for exact multi-page statistics.
    let use_seen_bitmap = options.write_statistics
        && !is_single_page
        && dict_entry_count <= MAX_DICT_STATS_BITMAP_KEYS;
    let mut seen_in_page = if use_seen_bitmap {
        vec![0u64; dict_entry_count.div_ceil(BITS_PER_WORD)]
    } else {
        Vec::new()
    };

    let has_mixed_nulls = !required && total_null_count > 0 && total_null_count < total_rows;
    let mut validity = FlatValidity::new();
    let mut non_null_keys: Vec<u32> = Vec::new();

    let mut pages = Vec::with_capacity(1 + num_data_pages);
    pages.push(Page::Dict(dict_page));

    for (row_offset, page_rows) in windows {
        let page_slice = &row_keys[row_offset..row_offset + page_rows];
        let mut buffer = Vec::new();

        let (page_null_count, page_non_null_keys): (usize, &[u32]) = if required {
            (0, page_slice)
        } else if total_null_count == 0 {
            encode_all_ones_def_levels(&mut buffer, page_rows, options.version);
            (0, page_slice)
        } else if total_null_count == total_rows {
            encode_all_zeros_def_levels(&mut buffer, page_rows, options.version);
            (page_rows, &[])
        } else {
            debug_assert!(has_mixed_nulls);
            validity.reset(page_rows);
            let page_nulls = simd_extract_validity(page_slice, validity.bits_mut());
            validity.set_filled_counts(page_rows, page_nulls);
            validity.encode_def_levels(&mut buffer, options.version)?;
            if page_nulls == 0 {
                (0, page_slice)
            } else if page_nulls == page_rows {
                (page_rows, &[])
            } else {
                let non_null_len = page_rows - page_nulls;
                non_null_keys.resize(non_null_len, 0);
                simd_compact_non_null_keys(page_slice, &mut non_null_keys);
                (page_nulls, non_null_keys.as_slice())
            }
        };

        let definition_levels_byte_length = buffer.len();

        buffer.push(bits_per_key);
        encode_u32_slice(&mut buffer, page_non_null_keys, bits_per_key as u32)?;

        let statistics = options.write_statistics.then(|| {
            let seen = use_seen_bitmap.then_some(seen_in_page.as_mut_slice());
            build_page_stats(page_non_null_keys, page_null_count, is_single_page, seen)
        });

        let data_page = build_plain_page(
            buffer,
            page_rows,
            page_null_count,
            definition_levels_byte_length,
            statistics,
            primitive_type.clone(),
            options,
            Encoding::RleDictionary,
            required,
        )?;
        pages.push(Page::Data(data_page));
    }

    Ok(pages)
}

/// Serialize variable-length dict entries into the dict buffer, compute bloom hashes,
/// build the dict + multi-page data pages with exact per-page stats, and return the
/// final page vector.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_varlen_dict_pages(
    dict_entries: &[&[u8]],
    total_dict_bytes: usize,
    row_keys: &[u32],
    total_null_count: usize,
    bloom_set: Option<&Arc<Mutex<BloomFilterBuilder>>>,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
) -> ParquetResult<Vec<Page>> {
    let dict_entry_count = dict_entries.len();
    let mut dict_buffer = Vec::with_capacity(total_dict_bytes);
    for &entry in dict_entries {
        dict_buffer.extend_from_slice(&(entry.len() as u32).to_le_bytes());
        dict_buffer.extend_from_slice(entry);
    }
    if let Some(mut bloom_guard) = lock_bloom_set(bloom_set)? {
        bloom_guard.build_from_unique(
            dict_entry_count,
            options.bloom_filter_fpp,
            dict_entries.iter().map(|&entry| hash_byte(entry)),
        );
    }
    let dict_page = build_dict_page(dict_buffer, dict_entry_count);
    emit_dict_data_pages(
        row_keys,
        total_null_count,
        dict_entry_count,
        primitive_type,
        options,
        Repetition::Optional,
        dict_page,
        |page_keys, page_nulls, is_single_page, seen| {
            build_binary_page_stats(
                page_keys,
                dict_entries.len(),
                |k| dict_entries[k],
                page_nulls,
                is_single_page,
                seen,
                primitive_type,
            )
        },
    )
}

/// Compute exact per-page `PrimitiveStatistics<P>` from non-null dictionary keys.
/// Single-page chunks inspect `dict_entries` directly in O(K); multi-page chunks
/// deduplicate keys via the L1-resident `seen` bitmap when `K <= 65_536`.
pub(super) fn build_primitive_page_stats<P, const UNSIGNED_STATS: bool>(
    page_non_null_keys: &[u32],
    dict_entries: &[P],
    page_null_count: usize,
    is_single_page: bool,
    seen: Option<&mut [u64]>,
    primitive_type: &PrimitiveType,
) -> ParquetStatistics
where
    P: NativeType,
    MaxMin<P>: StatsUpdater<P, UNSIGNED_STATS>,
{
    let mut stats = MaxMin::<P>::new();
    if !page_non_null_keys.is_empty() {
        if is_single_page {
            for &entry in dict_entries {
                stats.update_stats(entry);
            }
        } else if let Some(seen) = seen {
            seen.fill(0);
            for &key in page_non_null_keys {
                let k = key as usize;
                let word = k / BITS_PER_WORD;
                let bit = 1u64 << (k % BITS_PER_WORD);
                if (seen[word] & bit) == 0 {
                    seen[word] |= bit;
                    stats.update_stats(dict_entries[k]);
                }
            }
        } else {
            for &key in page_non_null_keys {
                stats.update_stats(dict_entries[key as usize]);
            }
        }
    }
    build_primitive_stats(Some(page_null_count as i64), stats, primitive_type.clone())
}

/// Compute exact per-page `BinaryStatistics` from non-null dictionary keys.
pub(super) fn build_binary_page_stats<'a, F>(
    page_non_null_keys: &[u32],
    dict_len: usize,
    entry_at: F,
    page_null_count: usize,
    is_single_page: bool,
    seen: Option<&mut [u64]>,
    primitive_type: &PrimitiveType,
) -> ParquetStatistics
where
    F: Fn(usize) -> &'a [u8],
{
    let mut stats = BinaryMaxMinStats::new(primitive_type);
    if !page_non_null_keys.is_empty() {
        if is_single_page {
            for k in 0..dict_len {
                stats.update(entry_at(k));
            }
        } else if let Some(seen) = seen {
            seen.fill(0);
            for &key in page_non_null_keys {
                let k = key as usize;
                let word = k / BITS_PER_WORD;
                let bit = 1u64 << (k % BITS_PER_WORD);
                if (seen[word] & bit) == 0 {
                    seen[word] |= bit;
                    stats.update(entry_at(k));
                }
            }
        } else {
            for &key in page_non_null_keys {
                stats.update(entry_at(key as usize));
            }
        }
    }
    stats.into_parquet_stats(page_null_count)
}

fn build_primitive_stats<P: NativeType>(
    null_count: Option<i64>,
    statistics: MaxMin<P>,
    primitive_type: PrimitiveType,
) -> ParquetStatistics {
    let stats = &PrimitiveStatistics::<P> {
        primitive_type,
        null_count,
        distinct_count: None,
        max_value: statistics.max,
        min_value: statistics.min,
    } as &dyn Statistics;
    serialize_statistics(stats)
}
