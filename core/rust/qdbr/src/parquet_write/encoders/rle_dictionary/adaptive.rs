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

//! Whole-row-group 3-stage adaptive `RleDictionary` selector for columns using
//! `DEFAULT` encoding.
//!
//! Synthesizes BtrBlocks strided pre-probing (Stage 1, stack-allocated 16 KiB
//! hash set, zero heap allocations, ~4 us bailout on high-cardinality columns)
//! with DuckDB/Arrow/ClickHouse/QuestDB `LAYOUT_DICT` Stage 2 circuit breakers:
//! - Circuit Breaker 1: dictionary entry cap (`<= 65_536` for `LAYOUT_DICT`
//!   activation, scaled per type & row count).
//! - Circuit Breaker 2: dictionary payload byte ceiling (`<= 1 MiB`).
//! - Circuit Breaker 3: uncompressed footprint ratio check (with RLE run
//!   credit) before serializing pages.
//!
//! On any bailout or circuit-breaker trip, the caller falls back cleanly to
//! 100% baseline encoding (`PLAIN` or `DELTA_LENGTH_BYTE_ARRAY`) for the whole
//! column chunk — never emitting mixed-encoding chunks that disable
//! `LAYOUT_DICT` or `DictionaryFilter`.

use qdb_core::col_type::ColumnTypeTag;

use crate::parquet::error::ParquetResult;
use crate::parquet_write::encoders::helpers::partition_chunk_slice;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::bit_width;

/// Stage 0 instant gate: row groups smaller than this skip dictionary encoding
/// because dictionary page header overhead outweighs compression savings.
pub const ADAPTIVE_MIN_ROWS: usize = 64;

/// Number of contiguous neighbor windows sampled in Stage 1.
const PROBE_WINDOWS: usize = 8;

/// Number of contiguous rows per Stage 1 window (`8 * 128 = 1,024` total samples).
/// Sampling contiguous windows of neighbors detects local runs (e.g. 60 equal rows in a row)
/// while streaming sequential cache lines instead of taking 1,024 strided cache misses.
const PROBE_WINDOW_LEN: usize = 128;

/// Total samples taken in Stage 1 (`PROBE_WINDOWS * PROBE_WINDOW_LEN`).
const PROBE_SAMPLES: usize = PROBE_WINDOWS * PROBE_WINDOW_LEN;

/// Stack-allocated open-addressing hash table size (power of two, >= 2 * PROBE_SAMPLES).
/// 2048 * 8 bytes = 16 KiB -- fits comfortably inside L1D cache with zero heap allocations.
const PROBE_TABLE_SLOTS: usize = 2_048;
const PROBE_TABLE_MASK: usize = PROBE_TABLE_SLOTS - 1;

/// Minimum non-null samples before applying proportional distinctness bailout
/// on small row groups (avoids false bailout on heavily-NULL columns).
const MIN_PROPORTIONAL_NON_NULL_SAMPLES: usize = 32;

/// Maximum dictionary entries for adaptive encoding (`<= 16`-bit codes).
/// Keeps adaptive dictionaries within `MAX_DICT_STATS_BITMAP_KEYS` (65,536),
/// runtime-filter dictionary probe caches (65,536), fast `u16` SIMD unpacking,
/// bounded `DictGroupCache` memory (<= 256 KiB/driver), and strictly within
/// `kernel::group::dict_cache::MAX_DICT_CACHE_ENTRIES` (262,144) so every
/// adaptively dictionary-encoded column activates zero-materialization
/// `LAYOUT_DICT` and `DictionaryFilter`.
pub const MAX_ADAPTIVE_DICT_ENTRIES: usize = 65_536;

/// Default minimum uncompressed dictionary payload cap in bytes (1 MiB, matching
/// ClickHouse / Velox / Arrow `dictionary_page_size_limit`).
pub const MAX_ADAPTIVE_DICT_BYTES: usize = 1024 * 1024;

/// Maximum dynamic uncompressed dictionary payload cap for large variable-length
/// column chunks (16 MiB). Stage 1 scales `max_dict_bytes` as `clamp(est_raw / 4, 1 MiB, 16 MiB)`
/// so large text chunks (e.g. 100 MB of 100-600 byte URLs with <= 65,536 distinct values)
/// keep dictionary encoding instead of spilling to `DELTA_LENGTH_BYTE_ARRAY`.
pub const MAX_ADAPTIVE_VARLEN_DICT_BYTES: usize = 16 * 1024 * 1024;

/// Minimum identical-key run length that Parquet hybrid-RLE encodes as an RLE run.
pub(super) const MIN_RLE_RUN_LEN: usize = 8;

/// Per-column-chunk adaptive dictionary thresholds derived from column type and
/// row-group row count.
#[derive(Clone, Copy, Debug)]
pub struct AdaptiveDictLimits {
    /// Stage 1 windowed probe bailout cap on distinct non-null values (out of `PROBE_SAMPLES`).
    pub probe_max_distinct: usize,
    /// Stage 2 Circuit Breaker 1: hard cap on distinct dictionary entries.
    pub max_entries: usize,
    /// Stage 2 Circuit Breaker 2: hard cap on uncompressed dictionary bytes.
    pub max_dict_bytes: usize,
    /// Stage 2 Circuit Breaker 3: required max percentage (`dict_est * 100 <= raw * max_ratio_pct`).
    pub max_ratio_pct: usize,
}

impl AdaptiveDictLimits {
    /// Compute adaptive limits for `tag` over a row group of `total_rows` logical rows.
    #[inline]
    pub fn for_column(tag: ColumnTypeTag, total_rows: usize) -> Self {
        use ColumnTypeTag::*;
        match tag {
            // 1-byte native types are stored as 4-byte INT32 in Parquet: allow all <= 256
            // distinct values (<= 8-bit keys = 1/4 of raw INT32 storage), bounded by ratio check.
            Byte | GeoByte | Decimal8 => Self {
                probe_max_distinct: 256,
                max_entries: 256.min((total_rows / 4).max(16)),
                max_dict_bytes: MAX_ADAPTIVE_DICT_BYTES,
                max_ratio_pct: 85,
            },
            // 2-byte native types are stored as 4-byte INT32 in Parquet: allow up to 4,096
            // distinct values (<= 12-bit keys < 32-bit INT32), staying below the M1 unpack cliff.
            Short | Char | GeoShort | Decimal16 => Self {
                probe_max_distinct: 1_008,
                max_entries: 4_096.min((total_rows / 4).max(64)),
                max_dict_bytes: MAX_ADAPTIVE_DICT_BYTES,
                max_ratio_pct: 85,
            },
            // 4-byte fixed types: allow up to 1008/1024 distinct in strided probe so periodic
            // `x % 1000` and uniform K <= 25_000 (e.g. ClickBench CounterID/RegionID) pass
            // while unique / very high-cardinality columns bail out in ~4 us.
            Int | Float | IPv4 | GeoInt | Decimal32 => Self {
                probe_max_distinct: 1_008,
                max_entries: MAX_ADAPTIVE_DICT_ENTRIES.min((total_rows / 4).max(64)),
                max_dict_bytes: MAX_ADAPTIVE_DICT_BYTES,
                max_ratio_pct: 85,
            },
            // >= 8-byte fixed types: allow up to 1012/1024 distinct in strided probe; bails
            // immediately on WatchID / UUID / monotonic timestamps while admitting K <= 33_000.
            Long | Double | Date | Timestamp | GeoLong | Uuid | Long128 | Long256 | Decimal64
            | Decimal128 | Decimal256 => Self {
                probe_max_distinct: 1_012,
                max_entries: MAX_ADAPTIVE_DICT_ENTRIES.min((total_rows / 3).max(64)),
                max_dict_bytes: MAX_ADAPTIVE_DICT_BYTES,
                max_ratio_pct: 85,
            },
            // Variable-length ByteArray types: allow up to 1016/1024 distinct in windowed probe,
            // <= min(65_536, max(128, N/2)), dynamic dict byte cap up to 16 MiB (scaled in Stage 1
            // to clamp(est_raw_bytes / 4, 1 MiB, 16 MiB)), >= 8% win (unlocks LAYOUT_DICT + DictionaryFilter).
            Varchar | String | Binary => Self {
                probe_max_distinct: 1_016,
                max_entries: MAX_ADAPTIVE_DICT_ENTRIES.min((total_rows / 2).max(128)),
                max_dict_bytes: MAX_ADAPTIVE_DICT_BYTES,
                max_ratio_pct: 92,
            },
            _ => Self {
                probe_max_distinct: 0,
                max_entries: 0,
                max_dict_bytes: 0,
                max_ratio_pct: 0,
            },
        }
    }

    /// Stage 2 Circuit Breaker 3: check whether the uncompressed dictionary + encoded keys
    /// footprint (crediting hybrid-RLE runs of length >= 8) beats the raw baseline footprint
    /// by the required margin. Returns `false` for all-NULL chunks (`dict_entries_len == 0`)
    /// so baseline avoids emitting an empty `DictPage`.
    #[inline]
    pub fn passes_ratio_check(
        &self,
        dict_bytes: usize,
        dict_entries_len: usize,
        non_null_rows: usize,
        rle_saved_rows: usize,
        rle_run_count: usize,
        raw_bytes: usize,
    ) -> bool {
        if dict_entries_len == 0 || raw_bytes == 0 {
            return false;
        }
        let bits_per_key = bit_width((dict_entries_len - 1) as u64) as usize;
        let bitpacked_rows = non_null_rows.saturating_sub(rle_saved_rows);
        let key_bytes = (bitpacked_rows.saturating_mul(bits_per_key)).div_ceil(8)
            + rle_run_count.saturating_mul(4);
        let dict_est_bytes = dict_bytes.saturating_add(key_bytes);
        (dict_est_bytes as u128) * 100 <= (raw_bytes as u128) * (self.max_ratio_pct as u128)
    }
}

/// Whether `tag` participates in adaptive `RleDictionary` selection when using
/// `DEFAULT` encoding. `Boolean`, `Array`, and `Symbol` stay on their dedicated
/// encoders (`Plain` / group / `symbol::encode`).
#[inline]
pub fn is_adaptive_dict_type(tag: ColumnTypeTag) -> bool {
    !matches!(
        tag,
        ColumnTypeTag::Boolean
            | ColumnTypeTag::Array
            | ColumnTypeTag::Symbol
            | ColumnTypeTag::VarcharSlice
    )
}

/// Tracks hybrid-RLE run savings during Pass 1 dictionary key construction with
/// zero heap allocation and branch-light updates.
#[derive(Default)]
pub(super) struct RleRunTracker {
    prev_key: u32,
    run_len: usize,
    rle_saved_rows: usize,
    rle_run_count: usize,
}

impl RleRunTracker {
    #[inline]
    pub(super) fn new() -> Self {
        Self {
            prev_key: u32::MAX,
            run_len: 0,
            rle_saved_rows: 0,
            rle_run_count: 0,
        }
    }

    #[inline(always)]
    pub(super) fn push_key(&mut self, key: u32) {
        if key == self.prev_key {
            self.run_len += 1;
        } else {
            self.flush_run();
            self.prev_key = key;
            self.run_len = 1;
        }
    }

    #[inline(always)]
    pub(super) fn push_key_repeat(&mut self, key: u32, count: usize) {
        if count == 0 {
            return;
        }
        if key == self.prev_key {
            self.run_len += count;
        } else {
            self.flush_run();
            self.prev_key = key;
            self.run_len = count;
        }
    }

    #[inline(always)]
    pub(super) fn flush_run(&mut self) {
        if self.run_len >= MIN_RLE_RUN_LEN {
            self.rle_saved_rows += self.run_len;
            self.rle_run_count += 1;
        }
        self.run_len = 0;
        self.prev_key = u32::MAX;
    }

    #[inline]
    pub(super) fn finish(mut self) -> (usize, usize) {
        self.flush_run();
        (self.rle_saved_rows, self.rle_run_count)
    }
}

/// Stack-allocated open-addressing hash set (16 KiB = `2048 * u64`) for Stage 1
/// L1D-resident cardinality pre-probing with zero heap allocations.
pub(super) struct ProbeSet {
    slots: [u64; PROBE_TABLE_SLOTS],
    distinct: usize,
}

impl ProbeSet {
    #[inline]
    pub(super) fn new() -> Self {
        Self { slots: [0u64; PROBE_TABLE_SLOTS], distinct: 0 }
    }

    #[inline(always)]
    pub(super) fn distinct(&self) -> usize {
        self.distinct
    }

    /// Inserts a 64-bit value/hash into the stack set, avalanche-mixing it first so
    /// sequential integers and structured bytes distribute uniformly. Returns `true`
    /// if the fingerprint was newly inserted.
    #[inline(always)]
    pub(super) fn insert_u64(&mut self, raw: u64) -> bool {
        // SplitMix64 finalizer: 2 multiplies + 3 shifts.
        let mut x = raw ^ (raw >> 30);
        x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
        let fp = if x == 0 { 1 } else { x };

        let mut idx = (fp as usize) & PROBE_TABLE_MASK;
        // Distinct count never exceeds PROBE_SAMPLES (1024) < PROBE_TABLE_SLOTS (2048),
        // so an empty slot is guaranteed.
        loop {
            let slot = self.slots[idx];
            if slot == fp {
                return false;
            }
            if slot == 0 {
                self.slots[idx] = fp;
                self.distinct += 1;
                return true;
            }
            idx = (idx + 1) & PROBE_TABLE_MASK;
        }
    }
}

/// Fast zero-allocation hash for fixed-length byte arrays (`N` in 1..=32).
#[inline(always)]
pub(super) fn hash_fixed_bytes<const N: usize>(bytes: &[u8; N]) -> u64 {
    let mut h = (N as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut offset = 0usize;
    while offset + 8 <= N {
        let mut chunk = [0u8; 8];
        chunk.copy_from_slice(&bytes[offset..offset + 8]);
        h = (h ^ u64::from_le_bytes(chunk)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        offset += 8;
    }
    if offset < N {
        let mut tail = [0u8; 8];
        tail[..N - offset].copy_from_slice(&bytes[offset..]);
        h = (h ^ u64::from_le_bytes(tail)).wrapping_mul(0x94d0_49bb_1331_11eb);
    }
    h
}

/// Fast zero-allocation bounded-time hash for variable-length byte slices during Stage 1.
/// Hashes all bytes up to 256 B; for longer blobs hashes length + head/middle/tail windows
/// so Stage 1 remains strictly O(1) (~2 us) even on multi-megabyte values.
#[inline]
pub(super) fn hash_varlen_bytes(bytes: &[u8]) -> u64 {
    let len = bytes.len();
    let mut h = (len as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    if len <= 256 {
        mix_bytes(&mut h, bytes);
    } else {
        let mid = len / 2 - 32;
        mix_bytes(&mut h, &bytes[..64]);
        mix_bytes(&mut h, &bytes[mid..mid + 64]);
        mix_bytes(&mut h, &bytes[len - 64..]);
    }
    h
}

/// Fast zero-allocation bounded-time hash for UTF-16 slices during Stage 1 (avoids UTF-8
/// conversion for columns that bail out in Stage 1).
#[inline]
pub(super) fn hash_utf16_slice(units: &[u16]) -> u64 {
    // SAFETY: `[u16]` has valid initialized bytes; reinterpreting as `&[u8]` is always safe.
    let bytes = unsafe {
        std::slice::from_raw_parts(units.as_ptr() as *const u8, std::mem::size_of_val(units))
    };
    hash_varlen_bytes(bytes)
}

#[inline(always)]
fn mix_bytes(h: &mut u64, bytes: &[u8]) {
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        *h = (*h ^ u64::from_le_bytes(*chunk)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    }
    if !tail.is_empty() {
        let mut buf = [0u8; 8];
        buf[..tail.len()].copy_from_slice(tail);
        *h = (*h ^ u64::from_le_bytes(buf)).wrapping_mul(0x94d0_49bb_1331_11eb);
    }
}

/// Stage 1 evenly strided pre-probe across 1..N partitions.
///
/// Steps across the row group at `step = max(1, total_rows / PROBE_SAMPLES)`, invoking `sample`
/// on each sampled data row (column-top rows are skipped in O(1) as NULL).
/// `sample` returns `Ok(Some((hash, dict_entry_bytes)))` for a non-null row (where
/// `dict_entry_bytes` is `4 + len` for varlen or `0` for fixed-width) or `Ok(None)`
/// for a NULL row.
///
/// Stage 1 windowed neighbor pre-probe (`8 x 128 = 1,024` samples) using a stack-only L1D hash set.
///
/// Returns `Ok(true)` if the column should proceed to Stage 2 dictionary build (updating
/// `limits.max_dict_bytes` for variable-length columns to a share of estimated raw bytes), or
/// `Ok(false)` to bail out immediately to baseline encoding with zero heap allocations.
pub(super) fn stage1_strided_probe<F>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    total_rows: usize,
    limits: &mut AdaptiveDictLimits,
    is_varlen: bool,
    mut sample: F,
) -> ParquetResult<bool>
where
    F: FnMut(&Column, usize) -> ParquetResult<Option<(u64, usize)>>,
{
    if total_rows < ADAPTIVE_MIN_ROWS || limits.max_entries == 0 {
        return Ok(false);
    }

    let (num_windows, window_len) = if total_rows <= PROBE_SAMPLES {
        (1usize, total_rows)
    } else {
        (PROBE_WINDOWS, PROBE_WINDOW_LEN)
    };
    let window_start = |w: usize| -> usize {
        if num_windows <= 1 {
            0
        } else {
            (w * (total_rows - window_len)) / (num_windows - 1)
        }
    };

    let num_partitions = columns.len();
    let mut probe = ProbeSet::new();
    let mut sampled_rows = 0usize;
    let mut sampled_non_null = 0usize;
    let mut sample_dict_bytes = 0usize;
    let mut sample_raw_bytes = 0usize;

    let mut win_idx = 0usize;
    let mut next_target = window_start(0);
    let mut win_end = next_target + window_len;
    let mut part_logical_start = 0usize;

    'outer: for (part_idx, column) in columns.iter().enumerate() {
        if win_idx >= num_windows || next_target >= total_rows {
            break;
        }
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        let data_len = chunk.upper_bound - chunk.lower_bound;
        let part_rows = chunk.adjusted_column_top + data_len;
        let part_logical_end = part_logical_start + part_rows;

        while next_target < part_logical_end {
            let local = next_target - part_logical_start;
            sampled_rows += 1;
            if local >= chunk.adjusted_column_top {
                let data_idx = chunk.lower_bound + (local - chunk.adjusted_column_top);
                if let Some((hash, entry_bytes)) = sample(column, data_idx)? {
                    sampled_non_null += 1;
                    if is_varlen {
                        sample_raw_bytes = sample_raw_bytes.saturating_add(entry_bytes);
                    }
                    if probe.insert_u64(hash) {
                        if probe.distinct() > limits.probe_max_distinct {
                            return Ok(false);
                        }
                        if is_varlen {
                            sample_dict_bytes = sample_dict_bytes.saturating_add(entry_bytes);
                            if sample_dict_bytes > MAX_ADAPTIVE_VARLEN_DICT_BYTES {
                                return Ok(false);
                            }
                        }
                    }
                }
            }
            next_target += 1;
            if next_target >= win_end {
                win_idx += 1;
                if win_idx >= num_windows {
                    break 'outer;
                }
                next_target = window_start(win_idx);
                win_end = next_target + window_len;
            }
        }

        part_logical_start = part_logical_end;
    }

    // Scale varlen dictionary byte cap to a share of estimated raw chunk bytes (25%),
    // bounded between 1 MiB and 16 MiB, while keeping the 65,536 entry cap fixed for LAYOUT_DICT.
    if is_varlen && sampled_rows > 0 {
        let est_raw_bytes =
            ((sample_raw_bytes as u128) * (total_rows as u128)) / (sampled_rows as u128);
        let dynamic_cap = (est_raw_bytes / 4).clamp(
            MAX_ADAPTIVE_DICT_BYTES as u128,
            MAX_ADAPTIVE_VARLEN_DICT_BYTES as u128,
        ) as usize;
        limits.max_dict_bytes = dynamic_cap;
        if sample_dict_bytes > dynamic_cap {
            return Ok(false);
        }
    }

    // Proportional distinctness check for small row groups (< PROBE_SAMPLES non-null samples)
    // on ratio-capped types (2B/4B/8B/varlen), so a 100-row all-unique column still bails out in
    // Stage 1 without falsely rejecting low-cardinality 1B columns whose cap (256) is absolute.
    if limits.probe_max_distinct * 2 > PROBE_SAMPLES
        && sampled_non_null >= MIN_PROPORTIONAL_NON_NULL_SAMPLES
        && probe.distinct() * PROBE_SAMPLES > limits.probe_max_distinct * sampled_non_null
    {
        return Ok(false);
    }

    // Only project dictionary byte growth linearly when the sample showed zero repeats at all;
    // whenever repeats exist, dictionary size grows sublinearly and Stage 2's online entry/byte
    // circuit breakers decide without falsely rejecting medium-cardinality long strings.
    if is_varlen
        && sampled_non_null >= MIN_PROPORTIONAL_NON_NULL_SAMPLES
        && probe.distinct() == sampled_non_null
        && (sample_dict_bytes as u128) * (total_rows as u128)
            > (limits.max_dict_bytes as u128) * (sampled_rows.max(1) as u128)
    {
        return Ok(false);
    }

    Ok(true)
}
