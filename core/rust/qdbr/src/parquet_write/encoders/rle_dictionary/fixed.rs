use std::collections::HashSet;
use std::fmt::Debug;
use std::hash::Hash;
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::{hash_byte, hash_native};
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use parquet2::statistics::{
    serialize_statistics, FixedLenStatistics, ParquetStatistics, Statistics,
};
use parquet2::types::NativeType;
use rapidhash::RapidHashMap;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::{transmute_slice, MaxMin};
use crate::parquet_write::Nullable;

use super::adaptive::{hash_fixed_bytes, stage1_strided_probe, RleRunTracker};
use super::{
    build_binary_page_stats, build_dict_page, column_chunk_row_count, emit_dict_data_pages,
    lock_bloom_set, partition_chunk_slice, upsert_bounded_bytes, AdaptiveDictLimits, Repetition,
    NULL_KEY,
};

const BITS_PER_WORD: usize = u64::BITS as usize;

/// Encode a Decimal{8,16,32,64,128,256} column as RleDictionary pages.
pub fn encode_decimal<T>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>>
where
    T: Nullable + NativeType + Debug,
    T::Bytes: Eq + Hash + Copy,
{
    encode_decimal_inner::<T>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        None,
    )
    .map(|opt| opt.expect("unbounded RleDictionary encode never aborts"))
}

/// Adaptive variant of [`encode_decimal`].
#[allow(clippy::too_many_arguments)]
pub fn encode_decimal_adaptive<T>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>>
where
    T: Nullable + NativeType + Debug,
    T::Bytes: Eq + Hash + Copy,
{
    encode_decimal_inner::<T>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Some(limits),
    )
}

/// Encode a FixedLenByteArray column (Long128, Long256, UUID) as RleDictionary pages.
/// `reverse` swaps endianness for UUID columns.
pub fn encode_fixed_len_bytes<const N: usize>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    reverse: bool,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    encode_fixed_len_bytes_inner::<N>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        reverse,
        bloom_set,
        None,
    )
    .map(|opt| opt.expect("unbounded RleDictionary encode never aborts"))
}

/// Adaptive variant of [`encode_fixed_len_bytes`].
#[allow(clippy::too_many_arguments)]
pub fn encode_fixed_len_bytes_adaptive<const N: usize>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    reverse: bool,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>> {
    encode_fixed_len_bytes_inner::<N>(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        reverse,
        bloom_set,
        Some(limits),
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_fixed_len_bytes_inner<const N: usize>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    reverse: bool,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>> {
    let num_partitions = columns.len();
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(Some(vec![]));
    }
    let null_value = fixed_len_null_value::<N>();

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
                // SAFETY: Data originates from JNI/Java memory-mapped column data.
                let data: &[[u8; N]] = unsafe { transmute_slice(column.primary_data) };
                let value = data[data_idx];
                if value == null_value {
                    Ok(None)
                } else {
                    Ok(Some((hash_fixed_bytes(&value), 0)))
                }
            },
        )?;
        if !should_try {
            return Ok(None);
        }
    }

    let max_entries = adaptive.map_or(usize::MAX, |l| l.max_entries);
    let max_dict_bytes = adaptive.map_or(usize::MAX, |l| l.max_dict_bytes);

    let mut dict_map: RapidHashMap<[u8; N], u32> = RapidHashMap::default();
    let mut dict_entries: Vec<[u8; N]> = Vec::new();
    let mut row_keys: Vec<u32> = Vec::with_capacity(total_rows);
    let mut total_null_count = 0usize;
    let mut rle_tracker = RleRunTracker::new();
    let mut prev: Option<([u8; N], u32)> = None;

    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        // SAFETY: Data originates from JNI/Java memory-mapped column data.
        let data: &[[u8; N]] = unsafe { transmute_slice(column.primary_data) };
        let slice = &data[chunk.lower_bound..chunk.upper_bound];

        if chunk.adjusted_column_top > 0 {
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, NULL_KEY);
            total_null_count += chunk.adjusted_column_top;
        }

        for &value in slice {
            if value == null_value {
                row_keys.push(NULL_KEY);
                total_null_count += 1;
            } else {
                let key = if let Some((prev_raw, prev_key)) = prev {
                    if value == prev_raw {
                        prev_key
                    } else {
                        let stored = if reverse {
                            let mut r = value;
                            r.reverse();
                            r
                        } else {
                            value
                        };
                        let k = if let Some(&id) = dict_map.get(&stored) {
                            id
                        } else {
                            let next_len = dict_entries.len();
                            if next_len >= max_entries
                                || (next_len + 1).saturating_mul(N) > max_dict_bytes
                            {
                                return Ok(None);
                            }
                            if next_len >= NULL_KEY as usize {
                                return Err(fmt_err!(
                                    Layout,
                                    "dictionary exceeds u32::MAX entries"
                                ));
                            }
                            let id = next_len as u32;
                            dict_map.insert(stored, id);
                            dict_entries.push(stored);
                            id
                        };
                        prev = Some((value, k));
                        k
                    }
                } else {
                    let stored = if reverse {
                        let mut r = value;
                        r.reverse();
                        r
                    } else {
                        value
                    };
                    let k = if let Some(&id) = dict_map.get(&stored) {
                        id
                    } else {
                        let next_len = dict_entries.len();
                        if next_len >= max_entries
                            || (next_len + 1).saturating_mul(N) > max_dict_bytes
                        {
                            return Ok(None);
                        }
                        if next_len >= NULL_KEY as usize {
                            return Err(fmt_err!(Layout, "dictionary exceeds u32::MAX entries"));
                        }
                        let id = next_len as u32;
                        dict_map.insert(stored, id);
                        dict_entries.push(stored);
                        id
                    };
                    prev = Some((value, k));
                    k
                };
                row_keys.push(key);
                if adaptive.is_some() {
                    rle_tracker.push_key(key);
                }
            }
        }
    }

    let dict_entry_count = dict_entries.len();
    let dict_bytes = dict_entry_count * N;
    let non_null_rows = total_rows - total_null_count;

    if let Some(limits) = adaptive {
        let (rle_saved_rows, rle_run_count) = rle_tracker.finish();
        let raw_bytes = non_null_rows * N;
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
    {
        let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
        let mut bloom = bloom_guard.as_deref_mut();
        for entry in &dict_entries {
            dict_buffer.extend_from_slice(entry);
            if let Some(ref mut h) = bloom {
                h.insert(hash_byte(entry));
            }
        }
    }

    let dict_page = build_dict_page(dict_buffer, dict_entry_count);
    let pages = emit_dict_data_pages(
        &row_keys,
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
                |k| &dict_entries[k],
                page_nulls,
                is_single_page,
                seen,
                primitive_type,
            )
        },
    )?;
    Ok(Some(pages))
}

#[allow(clippy::too_many_arguments)]
fn encode_decimal_inner<T>(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>>
where
    T: Nullable + NativeType + Debug,
    T::Bytes: Eq + Hash + Copy,
{
    let num_partitions = columns.len();
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        return Ok(Some(vec![]));
    }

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
                // SAFETY: Data originates from JNI/Java memory-mapped column data.
                let data: &[T] = unsafe { transmute_slice(column.primary_data) };
                let value = data[data_idx];
                if value.is_null() {
                    Ok(None)
                } else {
                    let b = value.to_bytes();
                    Ok(Some((hash_decimal_bytes(b.as_ref()), 0)))
                }
            },
        )?;
        if !should_try {
            return Ok(None);
        }
    }

    let max_entries = adaptive.map_or(usize::MAX, |l| l.max_entries);
    let max_dict_bytes = adaptive.map_or(usize::MAX, |l| l.max_dict_bytes);
    let value_width = std::mem::size_of::<T>();

    let mut dict_map: RapidHashMap<T::Bytes, u32> = RapidHashMap::default();
    let mut dict_entries: Vec<T> = Vec::new();
    let mut row_keys: Vec<u32> = Vec::with_capacity(total_rows);
    let mut total_null_count = 0usize;
    let mut rle_tracker = RleRunTracker::new();
    let mut prev: Option<(T::Bytes, u32)> = None;

    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        // SAFETY: Data originates from JNI/Java memory-mapped column data.
        let data: &[T] = unsafe { transmute_slice(column.primary_data) };
        let slice = &data[chunk.lower_bound..chunk.upper_bound];

        if chunk.adjusted_column_top > 0 {
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, NULL_KEY);
            total_null_count += chunk.adjusted_column_top;
        }

        for &value in slice {
            if value.is_null() {
                row_keys.push(NULL_KEY);
                total_null_count += 1;
            } else {
                let bytes = value.to_bytes();
                let key = if let Some((prev_bytes, prev_key)) = prev {
                    if bytes == prev_bytes {
                        prev_key
                    } else {
                        let Some(k) = upsert_bounded_bytes::<T>(
                            &mut dict_map,
                            &mut dict_entries,
                            value,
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
                } else {
                    let Some(k) = upsert_bounded_bytes::<T>(
                        &mut dict_map,
                        &mut dict_entries,
                        value,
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
                };
                row_keys.push(key);
                if adaptive.is_some() {
                    rle_tracker.push_key(key);
                }
            }
        }
    }

    let dict_entry_count = dict_entries.len();
    let dict_bytes = dict_entry_count * value_width;
    let non_null_rows = total_rows - total_null_count;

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
    {
        let mut bloom_guard = lock_bloom_set(bloom_set.as_ref())?;
        let mut bloom = bloom_guard.as_deref_mut();
        for entry in &dict_entries {
            dict_buffer.extend_from_slice(entry.to_bytes().as_ref());
            if let Some(ref mut h) = bloom {
                h.insert(hash_native(*entry));
            }
        }
    }

    let dict_page = build_dict_page(dict_buffer, dict_entry_count);
    let pages = emit_dict_data_pages(
        &row_keys,
        total_null_count,
        dict_entry_count,
        primitive_type,
        options,
        Repetition::Optional,
        dict_page,
        |page_keys, page_nulls, is_single_page, seen| {
            build_decimal_page_stats::<T>(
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

#[inline(always)]
fn hash_decimal_bytes(bytes: &[u8]) -> u64 {
    let mut h = (bytes.len() as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let (chunks, tail) = bytes.as_chunks::<8>();
    for chunk in chunks {
        h = (h ^ u64::from_le_bytes(*chunk)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    }
    if !tail.is_empty() {
        let mut buf = [0u8; 8];
        buf[..tail.len()].copy_from_slice(tail);
        h = (h ^ u64::from_le_bytes(buf)).wrapping_mul(0x94d0_49bb_1331_11eb);
    }
    h
}

fn build_decimal_page_stats<T: NativeType>(
    page_non_null_keys: &[u32],
    dict_entries: &[T],
    page_null_count: usize,
    is_single_page: bool,
    seen: Option<&mut [u64]>,
    primitive_type: &PrimitiveType,
) -> ParquetStatistics {
    let mut stats = MaxMin::<T>::new();
    if !page_non_null_keys.is_empty() {
        if is_single_page {
            for &entry in dict_entries {
                stats.update(entry);
            }
        } else if let Some(seen) = seen {
            seen.fill(0);
            for &key in page_non_null_keys {
                let k = key as usize;
                let word = k / BITS_PER_WORD;
                let bit = 1u64 << (k % BITS_PER_WORD);
                if (seen[word] & bit) == 0 {
                    seen[word] |= bit;
                    stats.update(dict_entries[k]);
                }
            }
        } else {
            for &key in page_non_null_keys {
                stats.update(dict_entries[key as usize]);
            }
        }
    }
    build_decimal_stats::<T>(Some(page_null_count as i64), stats, primitive_type.clone())
}

fn build_decimal_stats<T: NativeType>(
    null_count: Option<i64>,
    statistics: MaxMin<T>,
    primitive_type: PrimitiveType,
) -> ParquetStatistics {
    let stats = &FixedLenStatistics {
        primitive_type,
        null_count,
        distinct_count: None,
        max_value: statistics.max.map(|x| x.to_bytes().as_ref().to_vec()),
        min_value: statistics.min.map(|x| x.to_bytes().as_ref().to_vec()),
    } as &dyn Statistics;
    serialize_statistics(stats)
}

fn fixed_len_null_value<const N: usize>() -> [u8; N] {
    let mut null_value = [0u8; N];
    let long_as_bytes = i64::MIN.to_le_bytes();
    for i in 0..N {
        null_value[i] = long_as_bytes[i % long_as_bytes.len()];
    }
    null_value
}
