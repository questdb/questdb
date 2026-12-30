use std::collections::HashSet;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use parquet2::bloom_filter::hash_byte;
use parquet2::page::Page;
use parquet2::schema::types::PrimitiveType;
use rapidhash::RapidHashMap;

use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_write::encoders::plain::{
    binary_get_slice, string_get_utf16_at_offset, varchar_get_slice,
};
use crate::parquet_write::file::WriteOptions;
use crate::parquet_write::schema::Column;
use crate::parquet_write::util::transmute_slice;
use crate::parquet_write::varchar::are_slices_ascii;

use super::adaptive::{hash_utf16_slice, hash_varlen_bytes, stage1_strided_probe, RleRunTracker};
use super::{
    build_binary_page_stats, build_dict_page, build_varlen_dict_pages, column_chunk_row_count,
    emit_dict_data_pages, lock_bloom_set, partition_chunk_slice, write_utf8_from_utf16_iter,
    AdaptiveDictLimits, Repetition, NULL_KEY,
};

/// Encode a String column (UTF-16 source) as RleDictionary pages using a single
/// flat UTF-8 dictionary arena (zero per-string heap allocations).
pub fn encode_string(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    encode_string_inner(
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

/// Adaptive variant of [`encode_string`].
#[allow(clippy::too_many_arguments)]
pub fn encode_string_adaptive(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>> {
    encode_string_inner(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Some(limits),
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_string_inner(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>> {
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
            true,
            |column, data_idx| {
                // SAFETY: Data originates from JNI/Java memory-mapped column data.
                let aux: &[i64] = unsafe { transmute_slice(column.secondary_data) };
                match string_get_utf16_at_offset(column.primary_data, aux[data_idx])? {
                    Some(utf16) => Ok(Some((hash_utf16_slice(utf16), 4 + utf16.len()))),
                    None => Ok(None),
                }
            },
        )?;
        if !should_try {
            return Ok(None);
        }
    }

    let max_entries = adaptive.map_or(usize::MAX, |l| l.max_entries);
    let max_dict_bytes = adaptive.map_or(usize::MAX, |l| l.max_dict_bytes);

    let mut dict_map: RapidHashMap<&[u16], u32> = RapidHashMap::default();
    // Single flat Parquet dictionary buffer: `[u32 len][utf8 bytes]...` — zero per-entry Vecs!
    let mut dict_buffer: Vec<u8> = Vec::new();
    let mut value_ranges: Vec<Range<usize>> = Vec::new();
    let mut row_keys: Vec<u32> = Vec::with_capacity(total_rows);
    let mut total_null_count = 0usize;
    let mut raw_payload_bytes = 0usize;
    let mut rle_tracker = RleRunTracker::new();
    let mut prev: Option<(&[u16], u32, usize)> = None;

    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        // SAFETY: Data originates from JNI/Java memory-mapped column data.
        let aux: &[i64] = unsafe { transmute_slice(column.secondary_data) };
        let aux_slice = &aux[chunk.lower_bound..chunk.upper_bound];
        let data = column.primary_data;

        if chunk.adjusted_column_top > 0 {
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, NULL_KEY);
            total_null_count += chunk.adjusted_column_top;
        }

        for &offset in aux_slice {
            match string_get_utf16_at_offset(data, offset)? {
                Some(utf16) => {
                    let (key, utf8_len) = if let Some((prev_u16, prev_key, prev_utf8_len)) = prev {
                        if utf16 == prev_u16 {
                            (prev_key, prev_utf8_len)
                        } else {
                            let Some((k, len)) = lookup_or_insert_utf16(
                                utf16,
                                &mut dict_map,
                                &mut dict_buffer,
                                &mut value_ranges,
                                max_entries,
                                max_dict_bytes,
                            )?
                            else {
                                return Ok(None);
                            };
                            prev = Some((utf16, k, len));
                            (k, len)
                        }
                    } else {
                        let Some((k, len)) = lookup_or_insert_utf16(
                            utf16,
                            &mut dict_map,
                            &mut dict_buffer,
                            &mut value_ranges,
                            max_entries,
                            max_dict_bytes,
                        )?
                        else {
                            return Ok(None);
                        };
                        prev = Some((utf16, k, len));
                        (k, len)
                    };
                    row_keys.push(key);
                    raw_payload_bytes += utf8_len;
                    if adaptive.is_some() {
                        rle_tracker.push_key(key);
                    }
                }
                None => {
                    row_keys.push(NULL_KEY);
                    total_null_count += 1;
                }
            }
        }
    }

    let dict_entry_count = value_ranges.len();
    let non_null_rows = total_rows - total_null_count;

    if let Some(limits) = adaptive {
        let (rle_saved_rows, rle_run_count) = rle_tracker.finish();
        // Raw baseline footprint: DELTA_LENGTH_BYTE_ARRAY payload + ~2 B/row length/def overhead.
        let raw_bytes = raw_payload_bytes.saturating_add(non_null_rows.saturating_mul(2));
        if !limits.passes_ratio_check(
            dict_buffer.len(),
            dict_entry_count,
            non_null_rows,
            rle_saved_rows,
            rle_run_count,
            raw_bytes,
        ) {
            return Ok(None);
        }
    }

    if let Some(bloom_set) = bloom_set.as_ref() {
        let mut bloom_guard = lock_bloom_set(Some(bloom_set))?;
        if let Some(ref mut h) = bloom_guard.as_deref_mut() {
            for range in &value_ranges {
                h.insert(hash_byte(&dict_buffer[range.clone()]));
            }
        }
    }

    // Emit data pages while `dict_buffer` is borrowed for exact per-page stats, then move
    // `dict_buffer` directly into slot 0 (`Page::Dict`) with zero memcpy and zero extra Vec.
    let mut pages = emit_dict_data_pages(
        &row_keys,
        total_null_count,
        dict_entry_count,
        primitive_type,
        options,
        Repetition::Optional,
        build_dict_page(Vec::new(), 0),
        |page_keys, page_nulls, is_single_page, seen| {
            build_binary_page_stats(
                page_keys,
                value_ranges.len(),
                |k| &dict_buffer[value_ranges[k].clone()],
                page_nulls,
                is_single_page,
                seen,
                primitive_type,
            )
        },
    )?;
    pages[0] = Page::Dict(build_dict_page(dict_buffer, dict_entry_count));
    Ok(Some(pages))
}

#[inline]
fn lookup_or_insert_utf16<'a>(
    utf16: &'a [u16],
    dict_map: &mut RapidHashMap<&'a [u16], u32>,
    dict_buffer: &mut Vec<u8>,
    value_ranges: &mut Vec<Range<usize>>,
    max_entries: usize,
    max_dict_bytes: usize,
) -> ParquetResult<Option<(u32, usize)>> {
    if let Some(&id) = dict_map.get(&utf16) {
        let range = &value_ranges[id as usize];
        return Ok(Some((id, range.end - range.start)));
    }
    let next_len = value_ranges.len();
    if next_len >= max_entries || dict_buffer.len().saturating_add(4) > max_dict_bytes {
        return Ok(None);
    }
    if next_len >= NULL_KEY as usize {
        return Err(fmt_err!(Layout, "dictionary exceeds u32::MAX entries"));
    }
    let len_pos = dict_buffer.len();
    dict_buffer.extend_from_slice(&0u32.to_le_bytes());
    let utf8_start = dict_buffer.len();
    let utf8_len = write_utf8_from_utf16_iter(dict_buffer, utf16.iter().copied())
        .map_err(|e| fmt_err!(Layout, "invalid UTF-16 data in string column: {e}"))?;
    if dict_buffer.len() > max_dict_bytes {
        return Ok(None);
    }
    dict_buffer[len_pos..utf8_start].copy_from_slice(&(utf8_len as u32).to_le_bytes());
    let id = next_len as u32;
    dict_map.insert(utf16, id);
    value_ranges.push(utf8_start..utf8_start + utf8_len);
    Ok(Some((id, utf8_len)))
}

/// Encode a Binary column as RleDictionary pages.
pub fn encode_binary(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
) -> ParquetResult<Vec<Page>> {
    encode_binary_inner(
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

/// Adaptive variant of [`encode_binary`].
#[allow(clippy::too_many_arguments)]
pub fn encode_binary_adaptive(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<Vec<Page>>> {
    encode_binary_inner(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        Some(limits),
    )
}

#[allow(clippy::too_many_arguments)]
fn encode_binary_inner(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>> {
    encode_byte_slices(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        None,
        adaptive,
        |column, data_idx| {
            // SAFETY: Data originates from JNI/Java memory-mapped column data.
            let aux: &[i64] = unsafe { transmute_slice(column.secondary_data) };
            binary_get_slice(column.primary_data, aux[data_idx])
        },
        |column, chunk, on_row| {
            // SAFETY: Data originates from JNI/Java memory-mapped column data.
            let aux: &[i64] = unsafe { transmute_slice(column.secondary_data) };
            let aux_slice = &aux[chunk.lower_bound..chunk.upper_bound];
            let data = column.primary_data;
            for &offset in aux_slice {
                if !on_row(binary_get_slice(data, offset)?)? {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
}

/// Encode a Varchar column as RleDictionary pages. With `check_ascii`, also returns whether the
/// bytes of every value are ASCII (using SIMD `are_slices_ascii`); without it, returns `false`
/// and checks no value.
pub fn encode_varchar(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
) -> ParquetResult<(Vec<Page>, bool)> {
    let mut is_ascii = false;
    let pages = encode_varchar_inner(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        check_ascii.then_some(&mut is_ascii),
        None,
    )?
    .expect("unbounded RleDictionary encode never aborts");
    Ok((pages, is_ascii))
}

/// Adaptive variant of [`encode_varchar`].
#[allow(clippy::too_many_arguments)]
pub fn encode_varchar_adaptive(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    check_ascii: bool,
    limits: AdaptiveDictLimits,
) -> ParquetResult<Option<(Vec<Page>, bool)>> {
    let mut is_ascii = false;
    let Some(pages) = encode_varchar_inner(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        check_ascii.then_some(&mut is_ascii),
        Some(limits),
    )?
    else {
        return Ok(None);
    };
    Ok(Some((pages, is_ascii)))
}

#[allow(clippy::too_many_arguments)]
fn encode_varchar_inner(
    columns: &[Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    is_ascii: Option<&mut bool>,
    adaptive: Option<AdaptiveDictLimits>,
) -> ParquetResult<Option<Vec<Page>>> {
    encode_byte_slices(
        columns,
        first_partition_start,
        last_partition_end,
        primitive_type,
        options,
        bloom_set,
        is_ascii,
        adaptive,
        |column, data_idx| {
            // SAFETY: Data originates from JNI/Java memory-mapped column data.
            let aux: &[[u8; 16]] = unsafe { transmute_slice(column.secondary_data) };
            varchar_get_slice(&aux[data_idx], column.primary_data)
        },
        |column, chunk, on_row| {
            // SAFETY: Data originates from JNI/Java memory-mapped column data.
            let aux: &[[u8; 16]] = unsafe { transmute_slice(column.secondary_data) };
            let aux_slice = &aux[chunk.lower_bound..chunk.upper_bound];
            let data = column.primary_data;
            for entry in aux_slice {
                if !on_row(varchar_get_slice(entry, data)?)? {
                    return Ok(false);
                }
            }
            Ok(true)
        },
    )
}

/// Shared zero-allocation dictionary builder for `&[u8]` varlen columns (`Binary` and `Varchar`).
#[allow(clippy::too_many_arguments)]
fn encode_byte_slices<'a, S, V>(
    columns: &'a [Column],
    first_partition_start: usize,
    last_partition_end: usize,
    primitive_type: &PrimitiveType,
    options: WriteOptions,
    bloom_set: Option<Arc<Mutex<HashSet<u64>>>>,
    is_ascii: Option<&mut bool>,
    adaptive: Option<AdaptiveDictLimits>,
    mut get_at: S,
    mut visit_chunk: V,
) -> ParquetResult<Option<Vec<Page>>>
where
    S: FnMut(&Column, usize) -> ParquetResult<Option<&[u8]>>,
    V: FnMut(
        &'a Column,
        crate::parquet_write::encoders::helpers::ChunkSlice,
        &mut dyn FnMut(Option<&'a [u8]>) -> ParquetResult<bool>,
    ) -> ParquetResult<bool>,
{
    let num_partitions = columns.len();
    let total_rows = column_chunk_row_count(columns, first_partition_start, last_partition_end);
    if total_rows == 0 {
        if let Some(is_ascii) = is_ascii {
            *is_ascii = true;
        }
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
            true,
            |column, data_idx| match get_at(column, data_idx)? {
                Some(bytes) => Ok(Some((hash_varlen_bytes(bytes), 4 + bytes.len()))),
                None => Ok(None),
            },
        )?;
        if !should_try {
            return Ok(None);
        }
    }

    let max_entries = adaptive.map_or(usize::MAX, |l| l.max_entries);
    let max_dict_bytes = adaptive.map_or(usize::MAX, |l| l.max_dict_bytes);

    let mut dict_map: RapidHashMap<&'a [u8], u32> = RapidHashMap::default();
    let mut dict_entries: Vec<&'a [u8]> = Vec::new();
    let mut total_dict_bytes = 0usize;
    let mut row_keys: Vec<u32> = Vec::with_capacity(total_rows);
    let mut total_null_count = 0usize;
    let mut raw_payload_bytes = 0usize;
    let mut rle_tracker = RleRunTracker::new();
    let mut prev_key: Option<u32> = None;
    let is_adaptive = adaptive.is_some();

    for (part_idx, column) in columns.iter().enumerate() {
        let chunk = partition_chunk_slice(
            part_idx,
            num_partitions,
            column,
            first_partition_start,
            last_partition_end,
        );
        if chunk.adjusted_column_top > 0 {
            row_keys.resize(row_keys.len() + chunk.adjusted_column_top, NULL_KEY);
            total_null_count += chunk.adjusted_column_top;
        }
        let mut on_row = |slice_opt: Option<&'a [u8]>| -> ParquetResult<bool> {
            match slice_opt {
                Some(s) => {
                    let key = if let Some(pk) = prev_key {
                        if s == dict_entries[pk as usize] {
                            pk
                        } else {
                            let k = if let Some(&id) = dict_map.get(&s) {
                                id
                            } else {
                                let next_len = dict_entries.len();
                                let entry_bytes = 4 + s.len();
                                if next_len >= max_entries
                                    || total_dict_bytes.saturating_add(entry_bytes) > max_dict_bytes
                                {
                                    return Ok(false);
                                }
                                if next_len >= NULL_KEY as usize {
                                    return Err(fmt_err!(
                                        Layout,
                                        "dictionary exceeds u32::MAX entries"
                                    ));
                                }
                                let id = next_len as u32;
                                dict_map.insert(s, id);
                                dict_entries.push(s);
                                total_dict_bytes += entry_bytes;
                                id
                            };
                            prev_key = Some(k);
                            k
                        }
                    } else {
                        let k = if let Some(&id) = dict_map.get(&s) {
                            id
                        } else {
                            let next_len = dict_entries.len();
                            let entry_bytes = 4 + s.len();
                            if next_len >= max_entries
                                || total_dict_bytes.saturating_add(entry_bytes) > max_dict_bytes
                            {
                                return Ok(false);
                            }
                            if next_len >= NULL_KEY as usize {
                                return Err(fmt_err!(
                                    Layout,
                                    "dictionary exceeds u32::MAX entries"
                                ));
                            }
                            let id = next_len as u32;
                            dict_map.insert(s, id);
                            dict_entries.push(s);
                            total_dict_bytes += entry_bytes;
                            id
                        };
                        prev_key = Some(k);
                        k
                    };
                    row_keys.push(key);
                    raw_payload_bytes += s.len();
                    if is_adaptive {
                        rle_tracker.push_key(key);
                    }
                }
                None => {
                    row_keys.push(NULL_KEY);
                    total_null_count += 1;
                }
            }
            Ok(true)
        };
        if !visit_chunk(column, chunk, &mut on_row)? {
            return Ok(None);
        }
    }

    let dict_entry_count = dict_entries.len();
    let non_null_rows = total_rows - total_null_count;

    if let Some(limits) = adaptive {
        let (rle_saved_rows, rle_run_count) = rle_tracker.finish();
        let raw_bytes = raw_payload_bytes.saturating_add(non_null_rows.saturating_mul(2));
        if !limits.passes_ratio_check(
            total_dict_bytes,
            dict_entry_count,
            non_null_rows,
            rle_saved_rows,
            rle_run_count,
            raw_bytes,
        ) {
            return Ok(None);
        }
    }

    if let Some(is_ascii) = is_ascii {
        // The dictionary holds every distinct value of the chunk; verify ASCII in one SIMD pass.
        *is_ascii = are_slices_ascii(&dict_entries);
    }

    let pages = build_varlen_dict_pages(
        &dict_entries,
        total_dict_bytes,
        &row_keys,
        total_null_count,
        bloom_set.as_ref(),
        primitive_type,
        options,
    )?;
    Ok(Some(pages))
}
