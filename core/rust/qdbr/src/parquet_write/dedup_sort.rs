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
//! The dedup sort claim of a written row group: its dedup version, with the dedup keys of its
//! first and last rows, see [`RowGroupDedupSort`].

use crate::parquet::error::ParquetResult;
use crate::parquet_metadata::convert::RowGroupDedupSort;
use crate::parquet_metadata::types::{DEDUP_SORT_VERSION_UNSET, MAX_DEDUP_SORT_KEY_BYTES};
use crate::parquet_write::schema::{Column, Partition};
use qdb_core::dedup_key::{append_key_from_bounded, append_null_key_bounded, DedupKeyColumn};
use std::cmp::Ordering;

#[cfg(test)]
mod counters {
    use std::cell::Cell;

    thread_local! {
        static COLUMN_PROBES: Cell<usize> = const { Cell::new(0) };
        static KEY_COMPARISONS: Cell<usize> = const { Cell::new(0) };
        static NON_FIRST_KEY_COMPARISONS: Cell<usize> = const { Cell::new(0) };
    }

    pub fn reset() {
        COLUMN_PROBES.with(|c| c.set(0));
        KEY_COMPARISONS.with(|c| c.set(0));
        NON_FIRST_KEY_COMPARISONS.with(|c| c.set(0));
    }

    pub fn record_probe() {
        COLUMN_PROBES.with(|c| c.set(c.get() + 1));
    }

    pub fn record_key_comparison(key_index: usize) {
        KEY_COMPARISONS.with(|c| c.set(c.get() + 1));
        if key_index > 0 {
            NON_FIRST_KEY_COMPARISONS.with(|c| c.set(c.get() + 1));
        }
    }

    pub fn snapshot() -> (usize, usize, usize) {
        (
            COLUMN_PROBES.with(Cell::get),
            KEY_COMPARISONS.with(Cell::get),
            NON_FIRST_KEY_COMPARISONS.with(Cell::get),
        )
    }
}

/// The claim of the row group that holds rows `[row_lo, row_hi)` of `partition`, in the key order
/// of dedup `version`. `key_ids` are the ids of the partition's columns that are the version's
/// non-timestamp keys, in column id order. The claim has no keys when there are none, or when a
/// key column is not in the partition. The caller vouches for the order; see
/// [`checked_row_group_dedup_sort`] for rows nothing vouches for.
pub fn row_group_dedup_sort(
    version: i64,
    partition: &Partition,
    key_ids: &[i32],
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<RowGroupDedupSort> {
    if version == DEDUP_SORT_VERSION_UNSET || key_ids.is_empty() || row_lo >= row_hi {
        return Ok(RowGroupDedupSort { version, keys: None });
    }
    let first = partition_row_key(partition, key_ids, row_lo)?;
    let last = partition_row_key(partition, key_ids, row_hi - 1)?;
    Ok(RowGroupDedupSort { version, keys: first.zip(last) })
}

/// As [`row_group_dedup_sort`], for rows that nothing vouches for: the claim of `version` when the
/// rows are in its key order, see [`is_dedup_key_ordered`], and no claim otherwise.
pub fn checked_row_group_dedup_sort(
    version: i64,
    partition: &Partition,
    key_ids: &[i32],
    row_lo: usize,
    row_hi: usize,
) -> ParquetResult<RowGroupDedupSort> {
    if version == DEDUP_SORT_VERSION_UNSET
        || !is_dedup_key_ordered(&[(partition, row_lo, row_hi)], key_ids)?
    {
        return Ok(RowGroupDedupSort::UNSET);
    }
    row_group_dedup_sort(version, partition, key_ids, row_lo, row_hi)
}

/// Whether the rows of `segments`, each rows `[lo, hi)` of a partition, read one after another,
/// are in dedup key order within each designated timestamp: the timestamps ascend, and the rows
/// of one timestamp ascend by their dedup keys, the columns with ids `key_ids` in that order, see
/// [`partition_row_key`]. Equal keys may follow each other. Reads the keys only of rows that share
/// a timestamp with the row before them. False when a partition has no designated timestamp, or
/// no column of a key that it needs.
pub fn is_dedup_key_ordered(
    segments: &[(&Partition, usize, usize)],
    key_ids: &[i32],
) -> ParquetResult<bool> {
    // The last row of the previous non-empty segment, with whether `prev_keys` holds its keys.
    let mut previous: Option<(&Partition, usize, i64, bool)> = None;
    let mut prev_keys: Vec<DedupKeyColumn<'static>> = Vec::new();
    let mut cur_keys: Vec<DedupKeyColumn<'static>> = Vec::new();
    for &(partition, lo, hi) in segments {
        if lo >= hi {
            continue;
        }
        let Some(timestamps) = partition.columns.iter().find(|c| c.designated_timestamp) else {
            return Ok(false);
        };
        let Some(start_index) = lo.checked_sub(timestamps.column_top) else {
            return Ok(false);
        };
        let stride = if timestamps.strided_timestamp_16 {
            16
        } else {
            8
        };
        let Some(start_byte) = start_index.checked_mul(stride) else {
            return Ok(false);
        };
        let Some(tail) = timestamps.primary_data.get(start_byte..) else {
            return Ok(false);
        };
        if tail.len() < 8 {
            return Ok(false);
        }
        let row_count = hi - lo;
        let available = 1 + (tail.len() - 8) / stride;
        let valid_count = row_count.min(available);
        let ts_0 = i64::from_le_bytes(*tail.first_chunk::<8>().expect("tail has at least 8 bytes"));
        let mut has_cur_keys = false;

        if let Some((prev_partition, prev_row, prev_ts, prev_has_keys)) = previous {
            if ts_0 < prev_ts {
                return Ok(false);
            }
            if ts_0 == prev_ts && !key_ids.is_empty() {
                if !prev_has_keys && !resolve_keys(&mut prev_keys, prev_partition, key_ids)? {
                    return Ok(false);
                }
                if !resolve_keys(&mut cur_keys, partition, key_ids)? {
                    return Ok(false);
                }
                has_cur_keys = true;
                for (idx, (prev_col, cur_col)) in prev_keys.iter().zip(cur_keys.iter()).enumerate()
                {
                    #[cfg(test)]
                    counters::record_key_comparison(idx);
                    let _ = idx;
                    match prev_col.compare_rows(prev_row, cur_col, lo)? {
                        Ordering::Less => break,
                        Ordering::Equal => {}
                        Ordering::Greater => return Ok(false),
                    }
                }
            }
        }

        let mut prev_ts = ts_0;
        if !timestamps.strided_timestamp_16 {
            let (chunks, _) = tail[8..valid_count * 8].as_chunks::<8>();
            for (offset, &chunk) in chunks.iter().enumerate() {
                let ts = i64::from_le_bytes(chunk);
                if ts < prev_ts {
                    return Ok(false);
                }
                if ts == prev_ts
                    && !key_ids.is_empty()
                    && !check_adjacent_keys(
                        partition,
                        key_ids,
                        &mut cur_keys,
                        &mut has_cur_keys,
                        lo + 1 + offset,
                    )?
                {
                    return Ok(false);
                }
                prev_ts = ts;
            }
        } else {
            for i in 1..valid_count {
                let ts = i64::from_le_bytes(
                    *tail[i * 16..]
                        .first_chunk::<8>()
                        .expect("valid_count bounds strided timestamps"),
                );
                if ts < prev_ts {
                    return Ok(false);
                }
                if ts == prev_ts
                    && !key_ids.is_empty()
                    && !check_adjacent_keys(
                        partition,
                        key_ids,
                        &mut cur_keys,
                        &mut has_cur_keys,
                        lo + i,
                    )?
                {
                    return Ok(false);
                }
                prev_ts = ts;
            }
        }

        if valid_count < row_count {
            return Ok(false);
        }

        std::mem::swap(&mut prev_keys, &mut cur_keys);
        previous = Some((partition, lo + valid_count - 1, prev_ts, has_cur_keys));
    }
    Ok(true)
}

#[inline]
fn check_adjacent_keys(
    partition: &Partition,
    key_ids: &[i32],
    cur_keys: &mut Vec<DedupKeyColumn<'static>>,
    has_cur_keys: &mut bool,
    row: usize,
) -> ParquetResult<bool> {
    if !*has_cur_keys {
        if !resolve_keys(cur_keys, partition, key_ids)? {
            return Ok(false);
        }
        *has_cur_keys = true;
    }
    for (idx, col) in cur_keys.iter().enumerate() {
        #[cfg(test)]
        counters::record_key_comparison(idx);
        let _ = idx;
        match col.compare_in_column(row - 1, row)? {
            Ordering::Less => return Ok(true),
            Ordering::Equal => {}
            Ordering::Greater => return Ok(false),
        }
    }
    Ok(true)
}

fn resolve_keys(
    out: &mut Vec<DedupKeyColumn<'static>>,
    partition: &Partition,
    key_ids: &[i32],
) -> ParquetResult<bool> {
    out.clear();
    for &id in key_ids {
        let Some(column) = partition.columns.iter().find(|column| {
            #[cfg(test)]
            counters::record_probe();
            column.id == id
        }) else {
            return Ok(false);
        };
        let aux = column
            .data_type
            .tag()
            .fixed_size()
            .is_none()
            .then_some(column.secondary_data);
        out.push(DedupKeyColumn::new(
            column.data_type,
            column.column_top,
            column.primary_data,
            aux,
        )?);
    }
    Ok(true)
}

/// The dedup key of row `row` of `partition`, from its columns with ids `key_ids`, in that order.
/// `None` when a key column is not in the partition or the encoded key exceeds
/// [`MAX_DEDUP_SORT_KEY_BYTES`].
pub fn partition_row_key(
    partition: &Partition,
    key_ids: &[i32],
    row: usize,
) -> ParquetResult<Option<Vec<u8>>> {
    let mut key = Vec::new();
    Ok(append_partition_row_key(&mut key, partition, key_ids, row)?.then_some(key))
}

/// Appends the dedup key of row `row` of `partition` to `key`, see [`partition_row_key`]. False
/// when a key column is not in the partition or the encoded key would exceed
/// [`MAX_DEDUP_SORT_KEY_BYTES`].
fn append_partition_row_key(
    key: &mut Vec<u8>,
    partition: &Partition,
    key_ids: &[i32],
    row: usize,
) -> ParquetResult<bool> {
    for &id in key_ids {
        let Some(column) = partition.columns.iter().find(|column| column.id == id) else {
            return Ok(false);
        };
        if !append_column_key(key, column, row)? {
            return Ok(false);
        }
    }
    Ok(true)
}

fn append_column_key(key: &mut Vec<u8>, column: &Column, row: usize) -> ParquetResult<bool> {
    if row < column.column_top {
        Ok(append_null_key_bounded(
            key,
            column.data_type,
            MAX_DEDUP_SORT_KEY_BYTES,
        )?)
    } else {
        let aux = column
            .data_type
            .tag()
            .fixed_size()
            .is_none()
            .then_some(column.secondary_data);
        Ok(append_key_from_bounded(
            key,
            column.data_type,
            column.primary_data,
            aux,
            row - column.column_top,
            MAX_DEDUP_SORT_KEY_BYTES,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::ParquetEncodingConfig;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use qdb_core::dedup_key::{append_key_from, append_null_key};

    fn column(id: i32, tag: ColumnTypeTag, top: usize, data: &'static [u8]) -> Column {
        Column {
            id,
            name: "c",
            data_type: ColumnType::new(tag, 0),
            row_count: 3,
            column_top: top,
            primary_data: data,
            secondary_data: &[],
            symbol_offsets: &[],
            designated_timestamp: false,
            not_null_hint: false,
            strided_timestamp_16: false,
            designated_timestamp_ascending: false,
            dense_symbol_dictionary: false,
            parquet_encoding_config: ParquetEncodingConfig::default(),
        }
    }

    fn key(values: &[(ColumnTypeTag, Option<i32>)]) -> Vec<u8> {
        let mut key = Vec::new();
        for &(tag, value) in values {
            match value {
                Some(value) => append_key_from(
                    &mut key,
                    ColumnType::new(tag, 0),
                    &value.to_le_bytes(),
                    None,
                    0,
                )
                .unwrap(),
                None => append_null_key(&mut key, ColumnType::new(tag, 0)).unwrap(),
            }
        }
        key
    }

    fn timestamps(data: &'static [u8]) -> Column {
        let mut column = column(0, ColumnTypeTag::Timestamp, 0, data);
        column.row_count = data.len() / 8;
        column.designated_timestamp = true;
        column
    }

    fn le_bytes<const N: usize>(values: [i64; N]) -> &'static [u8] {
        let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        Box::leak(bytes.into_boxed_slice())
    }

    fn int_bytes<const N: usize>(values: [i32; N]) -> &'static [u8] {
        let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        Box::leak(bytes.into_boxed_slice())
    }

    // A partition of a designated timestamp and an INT key with id 4 and `top` rows of column top.
    fn partition(ts: &'static [u8], top: usize, keys: &'static [u8]) -> Partition {
        let mut key = column(4, ColumnTypeTag::Int, top, keys);
        key.row_count = ts.len() / 8;
        Partition {
            table: "t".to_owned(),
            columns: vec![timestamps(ts), key],
        }
    }

    #[test]
    fn key_order_within_each_timestamp() {
        // 1/7 1/9 1/9 2/3 3/1: the key falls from 1 to 2, where the timestamp rises.
        let ordered = partition(le_bytes([1, 1, 1, 2, 3]), 0, int_bytes([7, 9, 9, 3, 1]));
        assert!(is_dedup_key_ordered(&[(&ordered, 0, 5)], &[4]).unwrap());
        // 1/9 1/7: out of key order, but each row alone is in order.
        let disordered = partition(le_bytes([1, 1, 2]), 0, int_bytes([9, 7, 1]));
        assert!(!is_dedup_key_ordered(&[(&disordered, 0, 3)], &[4]).unwrap());
        assert!(is_dedup_key_ordered(&[(&disordered, 1, 3)], &[4]).unwrap());
        assert!(is_dedup_key_ordered(&[(&disordered, 0, 1), (&disordered, 1, 1)], &[4]).unwrap());
        // With the timestamp the only key, any order of the rows of a timestamp is the key order.
        assert!(is_dedup_key_ordered(&[(&disordered, 0, 3)], &[]).unwrap());
        // Timestamps that fall are out of order too.
        let falling = partition(le_bytes([2, 1]), 0, int_bytes([1, 1]));
        assert!(!is_dedup_key_ordered(&[(&falling, 0, 2)], &[]).unwrap());
    }

    #[test]
    fn key_order_across_segments() {
        // The timestamp 1 continues from the first segment into the second.
        let first = partition(le_bytes([0, 1, 1]), 0, int_bytes([5, 2, 4]));
        let higher = partition(le_bytes([1, 2]), 0, int_bytes([4, 0]));
        let lower = partition(le_bytes([1, 2]), 0, int_bytes([3, 0]));
        assert!(is_dedup_key_ordered(&[(&first, 0, 3), (&higher, 0, 2)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&first, 0, 3), (&lower, 0, 2)], &[4]).unwrap());
        // The second segment starts after the row of the first it would follow.
        assert!(is_dedup_key_ordered(&[(&first, 0, 2), (&lower, 0, 2)], &[4]).unwrap());
        // A segment's last row only: the previous row's key is read from that segment.
        assert!(!is_dedup_key_ordered(&[(&first, 2, 3), (&lower, 0, 1)], &[4]).unwrap());
    }

    #[test]
    fn key_order_reads_column_tops_as_null() {
        // Two rows of column top: NULL sorts below every value.
        let topped = partition(le_bytes([1, 1, 1]), 2, int_bytes([0]));
        assert!(is_dedup_key_ordered(&[(&topped, 0, 3)], &[4]).unwrap());
        let reversed = partition(le_bytes([1, 1]), 0, int_bytes([0, i32::MIN]));
        assert!(!is_dedup_key_ordered(&[(&reversed, 0, 2)], &[4]).unwrap());
    }

    #[test]
    fn key_order_needs_the_timestamp_and_the_keys() {
        let rows = partition(le_bytes([1, 1]), 0, int_bytes([1, 2]));
        // A key column the partition does not have, at a repeated timestamp.
        assert!(!is_dedup_key_ordered(&[(&rows, 0, 2)], &[4, 8]).unwrap());
        // No repeated timestamp reads no key.
        let unique = partition(le_bytes([1, 2]), 0, int_bytes([1, 2]));
        assert!(is_dedup_key_ordered(&[(&unique, 0, 2)], &[8]).unwrap());
        // No designated timestamp.
        let mut untimed = partition(le_bytes([1, 1]), 0, int_bytes([1, 2]));
        untimed.columns[0].designated_timestamp = false;
        assert!(!is_dedup_key_ordered(&[(&untimed, 0, 2)], &[4]).unwrap());
        // Rows past the timestamp data.
        assert!(!is_dedup_key_ordered(&[(&rows, 0, 3)], &[4]).unwrap());
        // Empty segments hold nothing out of order.
        assert!(is_dedup_key_ordered(&[(&untimed, 1, 1)], &[4]).unwrap());
    }

    #[test]
    fn key_order_reads_strided_timestamps() {
        // (timestamp, row id) pairs, as an O3 merge index hands them over.
        let mut rows = partition(le_bytes([1, 9, 1, 8]), 0, int_bytes([2, 1]));
        rows.columns[0].strided_timestamp_16 = true;
        assert!(!is_dedup_key_ordered(&[(&rows, 0, 2)], &[4]).unwrap());
        rows.columns[1].primary_data = int_bytes([1, 2]);
        assert!(is_dedup_key_ordered(&[(&rows, 0, 2)], &[4]).unwrap());
    }

    #[test]
    fn checked_claim_only_for_rows_in_key_order() {
        let rows = partition(le_bytes([1, 1, 2]), 0, int_bytes([9, 7, 1]));
        assert_eq!(
            checked_row_group_dedup_sort(5, &rows, &[4], 0, 3).unwrap(),
            RowGroupDedupSort::UNSET
        );
        let sort = checked_row_group_dedup_sort(5, &rows, &[4], 1, 3).unwrap();
        assert_eq!(sort.version, 5);
        assert_eq!(
            sort.keys,
            Some((
                key(&[(ColumnTypeTag::Int, Some(7))]),
                key(&[(ColumnTypeTag::Int, Some(1))])
            ))
        );
        assert_eq!(
            checked_row_group_dedup_sort(DEDUP_SORT_VERSION_UNSET, &rows, &[4], 1, 3).unwrap(),
            RowGroupDedupSort::UNSET
        );
    }

    #[test]
    fn keys_of_first_and_last_rows_in_key_id_order() {
        static SYMBOLS: [u8; 12] = [1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0];
        // One row of column top.
        static INTS: [u8; 8] = [7, 0, 0, 0, 9, 0, 0, 0];
        let partition = Partition {
            table: "t".to_owned(),
            columns: vec![
                column(4, ColumnTypeTag::Int, 1, &INTS),
                column(2, ColumnTypeTag::Symbol, 0, &SYMBOLS),
            ],
        };
        let sort = row_group_dedup_sort(5, &partition, &[2, 4], 0, 3).unwrap();
        assert_eq!(sort.version, 5);
        assert_eq!(
            sort.keys,
            Some((
                key(&[(ColumnTypeTag::Symbol, Some(1)), (ColumnTypeTag::Int, None)]),
                key(&[
                    (ColumnTypeTag::Symbol, Some(3)),
                    (ColumnTypeTag::Int, Some(9))
                ]),
            ))
        );
        // A key column the partition does not have: the version without keys.
        assert_eq!(
            row_group_dedup_sort(5, &partition, &[2, 8], 0, 3).unwrap(),
            RowGroupDedupSort { version: 5, keys: None }
        );
        // No claim, no keys.
        assert_eq!(
            row_group_dedup_sort(DEDUP_SORT_VERSION_UNSET, &partition, &[2, 4], 0, 3).unwrap(),
            RowGroupDedupSort::UNSET
        );
    }

    fn leak_bytes(bytes: Vec<u8>) -> &'static [u8] {
        Box::leak(bytes.into_boxed_slice())
    }

    fn strided_ts_bytes(values: &[i64]) -> &'static [u8] {
        let mut out = Vec::with_capacity(values.len() * 16);
        for (i, &ts) in values.iter().enumerate() {
            out.extend_from_slice(&ts.to_le_bytes());
            out.extend_from_slice(&(i as i64).to_le_bytes());
        }
        leak_bytes(out)
    }

    fn ts_column(values: &[i64], top: usize, strided: bool) -> Column {
        let data = if strided {
            strided_ts_bytes(values)
        } else {
            leak_bytes(values.iter().flat_map(|v| v.to_le_bytes()).collect())
        };
        let mut col = column(0, ColumnTypeTag::Timestamp, top, data);
        col.row_count = top + values.len();
        col.designated_timestamp = true;
        col.strided_timestamp_16 = strided;
        col
    }

    fn int_col(id: i32, top: usize, values: &[i32]) -> Column {
        let data = leak_bytes(values.iter().flat_map(|v| v.to_le_bytes()).collect());
        let mut col = column(id, ColumnTypeTag::Int, top, data);
        col.row_count = top + values.len();
        col
    }

    fn long_col(id: i32, top: usize, values: &[i64]) -> Column {
        let data = leak_bytes(values.iter().flat_map(|v| v.to_le_bytes()).collect());
        let mut col = column(id, ColumnTypeTag::Long, top, data);
        col.row_count = top + values.len();
        col
    }

    fn varchar_col(id: i32, top: usize, values: &[Option<&[u8]>]) -> Column {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            let mut entry = [0u8; 16];
            match value {
                None => entry[0] = 4,
                Some(bytes) if bytes.len() <= 9 => {
                    entry[0] = ((bytes.len() as u8) << 4) | 1;
                    entry[1..1 + bytes.len()].copy_from_slice(bytes);
                }
                Some(bytes) => {
                    let offset = data.len() as u64;
                    data.extend_from_slice(bytes);
                    entry[0..4].copy_from_slice(&((bytes.len() as u32) << 4).to_le_bytes());
                    entry[8..16].copy_from_slice(&(offset << 16).to_le_bytes());
                }
            }
            aux.extend_from_slice(&entry);
        }
        let mut col = column(id, ColumnTypeTag::Varchar, top, leak_bytes(data));
        col.secondary_data = leak_bytes(aux);
        col.row_count = top + values.len();
        col
    }

    fn string_col(id: i32, top: usize, values: &[Option<&str>]) -> Column {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            aux.extend_from_slice(&(data.len() as u64).to_le_bytes());
            match value {
                None => data.extend_from_slice(&(-1i32).to_le_bytes()),
                Some(s) => {
                    let units: Vec<u16> = s.encode_utf16().collect();
                    data.extend_from_slice(&(units.len() as i32).to_le_bytes());
                    for u in units {
                        data.extend_from_slice(&u.to_le_bytes());
                    }
                }
            }
        }
        let mut col = column(id, ColumnTypeTag::String, top, leak_bytes(data));
        col.secondary_data = leak_bytes(aux);
        col.row_count = top + values.len();
        col
    }

    fn binary_col(id: i32, top: usize, values: &[Option<&[u8]>]) -> Column {
        let mut data = Vec::new();
        let mut aux = Vec::new();
        for value in values {
            aux.extend_from_slice(&(data.len() as u64).to_le_bytes());
            match value {
                None => data.extend_from_slice(&(-1i64).to_le_bytes()),
                Some(bytes) => {
                    data.extend_from_slice(&(bytes.len() as i64).to_le_bytes());
                    data.extend_from_slice(bytes);
                }
            }
        }
        let mut col = column(id, ColumnTypeTag::Binary, top, leak_bytes(data));
        col.secondary_data = leak_bytes(aux);
        col.row_count = top + values.len();
        col
    }

    fn build_wide_partition(rows: usize, unique_ts: bool) -> (Partition, [i32; 2]) {
        let ts: Vec<i64> = if unique_ts {
            (0..rows as i64).collect()
        } else {
            vec![42i64; rows]
        };
        let k1: Vec<i64> = (0..rows as i64).collect();
        let k2: Vec<i32> = (0..rows as i32).collect();
        let dummy: Vec<i64> = vec![0i64; rows];
        let dummy_data = leak_bytes(dummy.iter().flat_map(|v| v.to_le_bytes()).collect());

        let mut columns = Vec::with_capacity(200);
        columns.push(ts_column(&ts, 0, false));
        for id in 1..198 {
            let mut c = column(id, ColumnTypeTag::Long, 0, dummy_data);
            c.row_count = rows;
            columns.push(c);
        }
        columns.push(long_col(198, 0, &k1));
        columns.push(int_col(199, 0, &k2));
        (Partition { table: "wide".to_owned(), columns }, [198, 199])
    }

    #[test]
    fn wide_table_resolves_key_columns_once_per_segment() {
        let (part, key_ids) = build_wide_partition(1_000, false);
        counters::reset();
        assert!(is_dedup_key_ordered(&[(&part, 0, 1_000)], &key_ids).unwrap());
        let (probes, comparisons, non_first) = counters::snapshot();
        // Key 198 is at index 198 (199 probes) and key 199 is at index 199 (200 probes): 399 total.
        assert_eq!(probes, 399);
        assert_eq!(comparisons, 999);
        assert_eq!(non_first, 0);
    }

    #[test]
    fn cross_segment_boundary_tie_reuses_prev_and_cur_keys() {
        let (seg0, key_ids) = build_wide_partition(10, false);
        let (seg1, _) = build_wide_partition(10, false);
        counters::reset();
        assert!(is_dedup_key_ordered(&[(&seg0, 0, 5), (&seg1, 5, 10)], &key_ids).unwrap());
        let (probes, comparisons, non_first) = counters::snapshot();
        // 399 probes once for seg0 + 399 probes once for seg1 (not 1596 from re-resolving on the boundary tie).
        assert_eq!(probes, 798);
        assert_eq!(comparisons, 9);
        assert_eq!(non_first, 0);
    }

    #[test]
    fn unique_timestamps_skip_key_lookups_and_comparisons() {
        let (part, key_ids) = build_wide_partition(1_000, true);
        counters::reset();
        assert!(is_dedup_key_ordered(&[(&part, 0, 1_000)], &key_ids).unwrap());
        let (probes, comparisons, non_first) = counters::snapshot();
        assert_eq!(probes, 0);
        assert_eq!(comparisons, 0);
        assert_eq!(non_first, 0);
    }

    #[test]
    fn multi_key_tie_short_circuits_after_first_differing_key() {
        let rows = 1_000;
        let ts = vec![7i64; rows];
        let k1: Vec<i64> = (0..rows as i64).collect();
        let k2: Vec<i32> = (0..rows as i32).rev().collect();
        let part = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&ts, 0, false),
                long_col(1, 0, &k1),
                int_col(2, 0, &k2),
            ],
        };
        counters::reset();
        assert!(is_dedup_key_ordered(&[(&part, 0, rows)], &[1, 2]).unwrap());
        let (_, comparisons, non_first) = counters::snapshot();
        assert_eq!(comparisons, 999);
        assert_eq!(non_first, 0);
    }

    #[test]
    fn negative_and_boundary_designated_timestamps() {
        let ts = [
            i64::MIN,
            i64::MIN,
            i64::MIN + 1,
            -1,
            -1,
            0,
            i64::MAX,
            i64::MAX,
        ];
        let keys = [1, 2, 0, -5, 5, 9, -1, 0];
        for strided in [false, true] {
            let ordered = Partition {
                table: "t".to_owned(),
                columns: vec![ts_column(&ts, 0, strided), int_col(4, 0, &keys)],
            };
            assert!(
                is_dedup_key_ordered(&[(&ordered, 0, ts.len())], &[4]).unwrap(),
                "strided={strided}"
            );

            let falling_neg = Partition {
                table: "t".to_owned(),
                columns: vec![ts_column(&[0, -1], 0, strided), int_col(4, 0, &[1, 2])],
            };
            assert!(
                !is_dedup_key_ordered(&[(&falling_neg, 0, 2)], &[4]).unwrap(),
                "strided={strided}"
            );

            let falling_max_min = Partition {
                table: "t".to_owned(),
                columns: vec![
                    ts_column(&[i64::MAX, i64::MIN], 0, strided),
                    int_col(4, 0, &[1, 2]),
                ],
            };
            assert!(
                !is_dedup_key_ordered(&[(&falling_max_min, 0, 2)], &[4]).unwrap(),
                "strided={strided}"
            );
        }
    }

    #[test]
    fn three_segment_resets_prev_keys_across_untied_middle_segment() {
        let seg0 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1, 1], 0, false), int_col(4, 0, &[1, 2])],
        };
        let seg1 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[2, 3], 0, false), int_col(4, 0, &[9, 5])],
        };
        let seg2_desc = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[3], 0, false), int_col(4, 0, &[4])],
        };
        let seg2_eq = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[3], 0, false), int_col(4, 0, &[5])],
        };
        let seg2_asc = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[3], 0, false), int_col(4, 0, &[6])],
        };
        assert!(
            !is_dedup_key_ordered(&[(&seg0, 0, 2), (&seg1, 0, 2), (&seg2_desc, 0, 1)], &[4])
                .unwrap()
        );
        assert!(
            is_dedup_key_ordered(&[(&seg0, 0, 2), (&seg1, 0, 2), (&seg2_eq, 0, 1)], &[4]).unwrap()
        );
        assert!(
            is_dedup_key_ordered(&[(&seg0, 0, 2), (&seg1, 0, 2), (&seg2_asc, 0, 1)], &[4]).unwrap()
        );
    }

    #[test]
    fn nonzero_timestamp_column_top_with_lo_at_or_above_top() {
        for strided in [false, true] {
            let ordered = Partition {
                table: "t".to_owned(),
                columns: vec![ts_column(&[10, 10, 10], 2, strided), int_col(4, 4, &[0])],
            };
            assert!(
                is_dedup_key_ordered(&[(&ordered, 3, 5)], &[4]).unwrap(),
                "strided={strided}"
            );

            let disordered = Partition {
                table: "t".to_owned(),
                columns: vec![ts_column(&[10, 10, 10], 2, strided), int_col(4, 3, &[5, 2])],
            };
            assert!(
                !is_dedup_key_ordered(&[(&disordered, 3, 5)], &[4]).unwrap(),
                "strided={strided}"
            );

            // lo < timestamps.column_top returns Ok(false)
            assert!(
                !is_dedup_key_ordered(&[(&ordered, 1, 5)], &[4]).unwrap(),
                "strided={strided}"
            );
        }
    }

    #[test]
    fn all_supported_key_types_in_dedup_sort() {
        use crate::parquet::error::ParquetErrorReason;

        let ts = ts_column(&[5, 5], 0, false);

        // Fixed-width types: row 0 = small value, row 1 = larger value
        let fixed_cases: Vec<(ColumnTypeTag, Vec<u8>, Vec<u8>)> = vec![
            (ColumnTypeTag::Boolean, vec![0], vec![1]),
            (ColumnTypeTag::Byte, vec![0xFF], vec![0x01]),
            (ColumnTypeTag::GeoByte, vec![0xFE], vec![0x01]),
            (ColumnTypeTag::Decimal8, vec![0x80], vec![0x01]),
            (
                ColumnTypeTag::Short,
                (-1i16).to_le_bytes().to_vec(),
                1i16.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Char,
                0x8000u16.to_le_bytes().to_vec(),
                0x7FFFu16.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::GeoShort,
                (-2i16).to_le_bytes().to_vec(),
                2i16.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Decimal16,
                (-2i16).to_le_bytes().to_vec(),
                2i16.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Int,
                (-1i32).to_le_bytes().to_vec(),
                1i32.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Symbol,
                0i32.to_le_bytes().to_vec(),
                1i32.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::IPv4,
                0x8000_0000u32.to_le_bytes().to_vec(),
                0x7FFF_FFFFu32.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::GeoInt,
                (-2i32).to_le_bytes().to_vec(),
                2i32.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Decimal32,
                (-2i32).to_le_bytes().to_vec(),
                2i32.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Float,
                1.0f32.to_bits().to_le_bytes().to_vec(),
                2.0f32.to_bits().to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Long,
                (-1i64).to_le_bytes().to_vec(),
                1i64.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Date,
                (-1i64).to_le_bytes().to_vec(),
                1i64.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Timestamp,
                (-1i64).to_le_bytes().to_vec(),
                1i64.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::GeoLong,
                (-2i64).to_le_bytes().to_vec(),
                2i64.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Decimal64,
                (-2i64).to_le_bytes().to_vec(),
                2i64.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Double,
                1.0f64.to_bits().to_le_bytes().to_vec(),
                2.0f64.to_bits().to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Uuid,
                (-1i128).to_le_bytes().to_vec(),
                1i128.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Long128,
                (-1i128).to_le_bytes().to_vec(),
                1i128.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Decimal128,
                (-1i128).to_le_bytes().to_vec(),
                1i128.to_le_bytes().to_vec(),
            ),
            (
                ColumnTypeTag::Long256,
                [0i128.to_le_bytes(), (-1i128).to_le_bytes()].concat(),
                [0i128.to_le_bytes(), 1i128.to_le_bytes()].concat(),
            ),
            (
                ColumnTypeTag::Decimal256,
                [0i128.to_le_bytes(), (-1i128).to_le_bytes()].concat(),
                [0i128.to_le_bytes(), 1i128.to_le_bytes()].concat(),
            ),
        ];

        for (tag, lo_val, hi_val) in fixed_cases {
            let asc = leak_bytes([lo_val.clone(), hi_val.clone()].concat());
            let desc = leak_bytes([hi_val, lo_val].concat());
            let mut c_asc = column(4, tag, 0, asc);
            c_asc.row_count = 2;
            let mut c_desc = column(4, tag, 0, desc);
            c_desc.row_count = 2;
            let p_asc = Partition { table: "t".to_owned(), columns: vec![ts, c_asc] };
            let p_desc = Partition { table: "t".to_owned(), columns: vec![ts, c_desc] };
            assert!(
                is_dedup_key_ordered(&[(&p_asc, 0, 2)], &[4]).unwrap(),
                "{tag:?}"
            );
            assert!(
                !is_dedup_key_ordered(&[(&p_desc, 0, 2)], &[4]).unwrap(),
                "{tag:?}"
            );
        }

        // Variable-width types
        let vc_asc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, varchar_col(4, 0, &[Some(b"a"), Some(b"0123456789")])],
        };
        let vc_desc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, varchar_col(4, 0, &[Some(b"0123456789"), Some(b"a")])],
        };
        assert!(is_dedup_key_ordered(&[(&vc_asc, 0, 2)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&vc_desc, 0, 2)], &[4]).unwrap());

        let str_asc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, string_col(4, 0, &[Some("b"), Some("aa")])],
        };
        let str_desc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, string_col(4, 0, &[Some("aa"), Some("b")])],
        };
        assert!(is_dedup_key_ordered(&[(&str_asc, 0, 2)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&str_desc, 0, 2)], &[4]).unwrap());

        let bin_asc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, binary_col(4, 0, &[Some(&[0xFF]), Some(&[0, 0])])],
        };
        let bin_desc = Partition {
            table: "t".to_owned(),
            columns: vec![ts, binary_col(4, 0, &[Some(&[0, 0]), Some(&[0xFF])])],
        };
        assert!(is_dedup_key_ordered(&[(&bin_asc, 0, 2)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&bin_desc, 0, 2)], &[4]).unwrap());

        // Unsupported types return Err(InvalidType)
        for tag in [ColumnTypeTag::Array, ColumnTypeTag::VarcharSlice] {
            let mut bad = column(4, tag, 0, &[]);
            bad.row_count = 2;
            let p = Partition { table: "t".to_owned(), columns: vec![ts, bad] };
            let err = is_dedup_key_ordered(&[(&p, 0, 2)], &[4]).unwrap_err();
            assert!(
                matches!(err.reason(), ParquetErrorReason::InvalidType),
                "{tag:?}: {err:?}"
            );
        }
    }

    #[test]
    fn failure_paths_and_edge_errors() {
        use crate::parquet::error::ParquetErrorReason;

        let ts_tied = ts_column(&[1, 1], 0, false);

        // Unsupported type in key 1 when key 0 ascends -> Err(InvalidType)
        let mut arr_col = column(5, ColumnTypeTag::Array, 0, &[]);
        arr_col.row_count = 2;
        let p_unsup = Partition {
            table: "t".to_owned(),
            columns: vec![ts_tied, int_col(4, 0, &[1, 2]), arr_col],
        };
        let err = is_dedup_key_ordered(&[(&p_unsup, 0, 2)], &[4, 5]).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidType));

        // Missing key before unsupported key -> Ok(false)
        assert!(!is_dedup_key_ordered(&[(&p_unsup, 0, 2)], &[99, 5]).unwrap());
        // Unsupported key before missing key -> Err(InvalidType)
        let err = is_dedup_key_ordered(&[(&p_unsup, 0, 2)], &[5, 99]).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidType));

        // Truncated timestamps after an earlier corrupt key -> Err(InvalidLayout), not Ok(false)
        let mut corrupt_key = column(4, ColumnTypeTag::Int, 0, &[1, 2, 3]);
        corrupt_key.row_count = 3;
        let p_corrupt_then_trunc = Partition {
            table: "t".to_owned(),
            columns: vec![ts_tied, corrupt_key],
        };
        let err = is_dedup_key_ordered(&[(&p_corrupt_then_trunc, 0, 3)], &[4]).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidLayout));

        // Strided timestamp 7-byte vs 8-byte tail (single row and 2 rows)
        let raw_24 = strided_ts_bytes(&[1, 2]);
        let mut ts_7 = column(0, ColumnTypeTag::Timestamp, 0, &raw_24[..7]);
        ts_7.designated_timestamp = true;
        ts_7.strided_timestamp_16 = true;
        let p_7 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_7, int_col(4, 0, &[1])],
        };
        assert!(!is_dedup_key_ordered(&[(&p_7, 0, 1)], &[4]).unwrap());

        let mut ts_8 = column(0, ColumnTypeTag::Timestamp, 0, &raw_24[..8]);
        ts_8.designated_timestamp = true;
        ts_8.strided_timestamp_16 = true;
        let p_8 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_8, int_col(4, 0, &[1])],
        };
        assert!(is_dedup_key_ordered(&[(&p_8, 0, 1)], &[4]).unwrap());

        let mut ts_23 = column(0, ColumnTypeTag::Timestamp, 0, &raw_24[..23]);
        ts_23.designated_timestamp = true;
        ts_23.strided_timestamp_16 = true;
        let p_23 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_23, int_col(4, 0, &[1, 2])],
        };
        assert!(!is_dedup_key_ordered(&[(&p_23, 0, 2)], &[4]).unwrap());

        let mut ts_24 = column(0, ColumnTypeTag::Timestamp, 0, &raw_24[..24]);
        ts_24.designated_timestamp = true;
        ts_24.strided_timestamp_16 = true;
        let p_24 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_24, int_col(4, 0, &[1, 2])],
        };
        assert!(is_dedup_key_ordered(&[(&p_24, 0, 2)], &[4]).unwrap());

        // usize::MAX row index overflow -> Ok(false), no panic
        let p_normal = Partition {
            table: "t".to_owned(),
            columns: vec![ts_tied, int_col(4, 0, &[1, 2])],
        };
        assert!(!is_dedup_key_ordered(&[(&p_normal, usize::MAX - 1, usize::MAX)], &[4]).unwrap());
        // start_byte > primary_data.len() without multiplication overflow -> Ok(false)
        assert!(!is_dedup_key_ordered(&[(&p_normal, 10, 11)], &[4]).unwrap());

        // Cross-segment boundary tie errors: missing key in seg0 / seg1, unsupported in seg0 / seg1
        let seg_ok = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 0, &[5])],
        };
        let seg_missing = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false)],
        };
        let seg_unsup = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                column(4, ColumnTypeTag::Array, 0, &[]),
            ],
        };
        assert!(!is_dedup_key_ordered(&[(&seg_missing, 0, 1), (&seg_ok, 0, 1)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&seg_ok, 0, 1), (&seg_missing, 0, 1)], &[4]).unwrap());
        let err = is_dedup_key_ordered(&[(&seg_unsup, 0, 1), (&seg_ok, 0, 1)], &[4]).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidType));
        let err = is_dedup_key_ordered(&[(&seg_ok, 0, 1), (&seg_unsup, 0, 1)], &[4]).unwrap_err();
        assert!(matches!(err.reason(), ParquetErrorReason::InvalidType));

        // Cross-segment boundary timestamp falling -> Ok(false)
        let seg_ts2 = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[2], 0, false), int_col(4, 0, &[1])],
        };
        assert!(!is_dedup_key_ordered(&[(&seg_ts2, 0, 1), (&seg_ok, 0, 1)], &[4]).unwrap());

        // Cross-segment mismatched key types (Int in seg0, Long in seg1) match partition_row_key
        let seg_long = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), long_col(4, 0, &[5])],
        };
        let k_int = partition_row_key(&seg_ok, &[4], 0).unwrap().unwrap();
        let k_long = partition_row_key(&seg_long, &[4], 0).unwrap().unwrap();
        assert_eq!(
            is_dedup_key_ordered(&[(&seg_ok, 0, 1), (&seg_long, 0, 1)], &[4]).unwrap(),
            k_int <= k_long
        );
        assert_eq!(
            is_dedup_key_ordered(&[(&seg_long, 0, 1), (&seg_ok, 0, 1)], &[4]).unwrap(),
            k_long <= k_int
        );
    }

    #[test]
    fn data_shapes_and_multi_key_ties() {
        // Empty segments
        assert!(is_dedup_key_ordered(&[], &[4]).unwrap());

        // Single row
        let single = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[10], 0, false), int_col(4, 0, &[1])],
        };
        assert!(is_dedup_key_ordered(&[(&single, 0, 1)], &[4]).unwrap());

        // Empty segment at start, middle (between two tied segments), and end
        let seg_a = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 0, &[5])],
        };
        let seg_b = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 0, &[4])],
        };
        let seg_c = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 0, &[6])],
        };
        let untimed_empty = Partition { table: "t".to_owned(), columns: vec![] };
        assert!(!is_dedup_key_ordered(
            &[
                (&untimed_empty, 0, 0),
                (&seg_a, 0, 1),
                (&untimed_empty, 5, 5),
                (&seg_b, 0, 1),
                (&untimed_empty, 0, 0),
            ],
            &[4],
        )
        .unwrap());
        assert!(is_dedup_key_ordered(
            &[
                (&untimed_empty, 0, 0),
                (&seg_a, 0, 1),
                (&untimed_empty, 5, 5),
                (&seg_c, 0, 1),
                (&untimed_empty, 0, 0),
            ],
            &[4],
        )
        .unwrap());

        // Multi-key intra-segment: key 0 decides vs key 0 equal and key 1 decides (asc/eq/desc)
        let mk_asc = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1, 1, 1, 1, 2, 2], 0, false),
                int_col(1, 0, &[1, 1, 1, 2, 0, 0]),
                int_col(2, 0, &[1, 1, 2, 0, 5, 5]),
            ],
        };
        assert!(is_dedup_key_ordered(&[(&mk_asc, 0, 6)], &[1, 2]).unwrap());

        let mk_desc = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1, 1, 1], 0, false),
                int_col(1, 0, &[1, 1, 1]),
                int_col(2, 0, &[1, 2, 1]),
            ],
        };
        assert!(!is_dedup_key_ordered(&[(&mk_desc, 0, 3)], &[1, 2]).unwrap());

        // Multi-key cross-segment boundary: key 0 equal, key 1 ascends / equals / descends
        let mk_seg0 = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                int_col(1, 0, &[5]),
                int_col(2, 0, &[10]),
            ],
        };
        let mk_seg1_asc = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                int_col(1, 0, &[5]),
                int_col(2, 0, &[11]),
            ],
        };
        let mk_seg1_eq = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                int_col(1, 0, &[5]),
                int_col(2, 0, &[10]),
            ],
        };
        let mk_seg1_desc = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                int_col(1, 0, &[5]),
                int_col(2, 0, &[9]),
            ],
        };
        let mk_seg1_k0_asc = Partition {
            table: "t".to_owned(),
            columns: vec![
                ts_column(&[1], 0, false),
                int_col(1, 0, &[6]),
                int_col(2, 0, &[0]),
            ],
        };
        assert!(is_dedup_key_ordered(&[(&mk_seg0, 0, 1), (&mk_seg1_asc, 0, 1)], &[1, 2]).unwrap());
        assert!(is_dedup_key_ordered(&[(&mk_seg0, 0, 1), (&mk_seg1_eq, 0, 1)], &[1, 2]).unwrap());
        assert!(
            !is_dedup_key_ordered(&[(&mk_seg0, 0, 1), (&mk_seg1_desc, 0, 1)], &[1, 2]).unwrap()
        );
        assert!(
            is_dedup_key_ordered(&[(&mk_seg0, 0, 1), (&mk_seg1_k0_asc, 0, 1)], &[1, 2]).unwrap()
        );

        // Cross-segment boundary tie: column-top NULL vs stored value
        let top_seg = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 1, &[])],
        };
        let val_seg = Partition {
            table: "t".to_owned(),
            columns: vec![ts_column(&[1], 0, false), int_col(4, 0, &[0])],
        };
        assert!(is_dedup_key_ordered(&[(&top_seg, 0, 1), (&val_seg, 0, 1)], &[4]).unwrap());
        assert!(!is_dedup_key_ordered(&[(&val_seg, 0, 1), (&top_seg, 0, 1)], &[4]).unwrap());
    }

    fn oracle_is_dedup_key_ordered(
        segments: &[(&Partition, usize, usize)],
        key_ids: &[i32],
    ) -> bool {
        let mut prev: Option<(i64, Option<Vec<u8>>)> = None;
        for &(partition, lo, hi) in segments {
            if lo >= hi {
                continue;
            }
            let ts_col = partition
                .columns
                .iter()
                .find(|c| c.designated_timestamp)
                .expect("generated segment has designated timestamp");
            let stride = if ts_col.strided_timestamp_16 { 16 } else { 8 };
            for row in lo..hi {
                let at = (row - ts_col.column_top) * stride;
                let bytes = &ts_col.primary_data[at..at + 8];
                let ts = i64::from_le_bytes(bytes.try_into().unwrap());
                let cur_key = if key_ids.is_empty() {
                    None
                } else {
                    partition_row_key(partition, key_ids, row).unwrap()
                };
                if let Some((prev_ts, ref prev_key)) = prev {
                    if ts < prev_ts {
                        return false;
                    }
                    if ts == prev_ts && !key_ids.is_empty() {
                        match (prev_key, &cur_key) {
                            (Some(pk), Some(ck)) if ck >= pk => {}
                            _ => return false,
                        }
                    }
                }
                prev = Some((ts, cur_key));
            }
        }
        true
    }

    #[test]
    fn seeded_oracle_matches_partition_row_key() {
        use rand::rngs::StdRng;
        use rand::{RngExt, SeedableRng};

        let seed = 0xD3D0_9507_2026_0001u64;
        let mut rng = StdRng::seed_from_u64(seed);
        let key_types = [
            ColumnTypeTag::Boolean,
            ColumnTypeTag::Byte,
            ColumnTypeTag::Short,
            ColumnTypeTag::Char,
            ColumnTypeTag::Int,
            ColumnTypeTag::Long,
            ColumnTypeTag::Float,
            ColumnTypeTag::Double,
            ColumnTypeTag::Uuid,
            ColumnTypeTag::Long256,
            ColumnTypeTag::Varchar,
            ColumnTypeTag::String,
            ColumnTypeTag::Binary,
        ];

        for case in 0..200 {
            let num_keys: usize = rng.random_range(0..=3);
            let chosen_types: Vec<ColumnTypeTag> = (0..num_keys)
                .map(|_| key_types[rng.random_range(0..key_types.len())])
                .collect();
            let key_ids: Vec<i32> = (0..num_keys).map(|k| 100 + k as i32).collect();
            let num_segs: usize = rng.random_range(1..=5);

            let mut partitions = Vec::with_capacity(num_segs);
            let mut ranges = Vec::with_capacity(num_segs);
            let mut base_ts: i64 = rng.random_range(-5..=5);

            for _ in 0..num_segs {
                let empty = rng.random_bool(0.15);
                if empty {
                    partitions.push(Partition { table: "t".to_owned(), columns: vec![] });
                    ranges.push((0, 0));
                    continue;
                }
                let ts_top: usize = rng.random_range(0..=2);
                let len: usize = rng.random_range(1..=8);
                let total = ts_top + len;
                let strided = rng.random_bool(0.35);

                let mut ts_vals = Vec::with_capacity(len);
                let mut cur_ts = base_ts;
                for _ in 0..len {
                    if rng.random_bool(0.35) {
                        cur_ts += rng.random_range(1..=2);
                    } else if rng.random_bool(0.03) {
                        cur_ts -= 1;
                    }
                    ts_vals.push(cur_ts);
                }
                base_ts = cur_ts + if rng.random_bool(0.5) { 0 } else { 1 };

                let mut cols = Vec::new();
                cols.push(ts_column(&ts_vals, ts_top, strided));

                let extra_cols: usize = rng.random_range(0..=10);
                for e in 0..extra_cols {
                    cols.push(int_col(1 + e as i32, 0, &vec![0; total]));
                }

                for (k_idx, &tag) in chosen_types.iter().enumerate() {
                    let id = key_ids[k_idx];
                    let top: usize = rng.random_range(0..=total);
                    let stored = total - top;
                    let col = match tag {
                        ColumnTypeTag::Varchar => {
                            let choices: [Option<&[u8]>; 6] = [
                                None,
                                Some(b""),
                                Some(b"a"),
                                Some(b"b"),
                                Some(b"123456789"),
                                Some(b"0123456789"),
                            ];
                            let mut vals: Vec<Option<&[u8]>> = (0..stored)
                                .map(|_| choices[rng.random_range(0..choices.len())])
                                .collect();
                            if rng.random_bool(0.7) {
                                vals.sort_by_key(|v| v.map(|b| (b.len(), b)));
                            }
                            varchar_col(id, top, &vals)
                        }
                        ColumnTypeTag::String => {
                            let choices: [Option<&str>; 5] =
                                [None, Some(""), Some("a"), Some("b"), Some("aa")];
                            let mut vals: Vec<Option<&str>> = (0..stored)
                                .map(|_| choices[rng.random_range(0..choices.len())])
                                .collect();
                            if rng.random_bool(0.7) {
                                vals.sort_by_key(|v| v.map(|s| (s.len(), s)));
                            }
                            string_col(id, top, &vals)
                        }
                        ColumnTypeTag::Binary => {
                            let choices: [Option<&[u8]>; 5] =
                                [None, Some(&[]), Some(&[0]), Some(&[1]), Some(&[0, 0])];
                            let mut vals: Vec<Option<&[u8]>> = (0..stored)
                                .map(|_| choices[rng.random_range(0..choices.len())])
                                .collect();
                            if rng.random_bool(0.7) {
                                vals.sort_by_key(|v| v.map(|b| (b.len(), b)));
                            }
                            binary_col(id, top, &vals)
                        }
                        _ => {
                            let width = tag.fixed_size().unwrap();
                            let mut buf = Vec::with_capacity(stored * width);
                            let mut items: Vec<i64> =
                                (0..stored).map(|_| rng.random_range(-3..=3)).collect();
                            if rng.random_bool(0.7) {
                                items.sort();
                            }
                            for v in items {
                                match width {
                                    1 => buf.push(v as i8 as u8),
                                    2 => buf.extend_from_slice(&(v as i16).to_le_bytes()),
                                    4 if tag == ColumnTypeTag::Float => {
                                        let f = if v == -3 { f32::NAN } else { v as f32 };
                                        buf.extend_from_slice(&f.to_bits().to_le_bytes());
                                    }
                                    4 => buf.extend_from_slice(&(v as i32).to_le_bytes()),
                                    8 if tag == ColumnTypeTag::Double => {
                                        let d = if v == -3 { f64::NAN } else { v as f64 };
                                        buf.extend_from_slice(&d.to_bits().to_le_bytes());
                                    }
                                    8 => buf.extend_from_slice(&v.to_le_bytes()),
                                    16 => buf.extend_from_slice(&(v as i128).to_le_bytes()),
                                    _ => {
                                        debug_assert_eq!(width, 32);
                                        buf.extend_from_slice(&(v as i128).to_le_bytes());
                                        buf.extend_from_slice(&((v / 2) as i128).to_le_bytes());
                                    }
                                }
                            }
                            let mut c = column(id, tag, top, leak_bytes(buf));
                            c.row_count = total;
                            c
                        }
                    };
                    cols.push(col);
                }

                let lo = rng.random_range(ts_top..total);
                let hi = rng.random_range(lo..=total);
                partitions.push(Partition { table: "t".to_owned(), columns: cols });
                ranges.push((lo, hi));
            }

            let segments: Vec<(&Partition, usize, usize)> = partitions
                .iter()
                .zip(ranges.iter())
                .map(|(p, &(lo, hi))| (p, lo, hi))
                .collect();

            let expected = oracle_is_dedup_key_ordered(&segments, &key_ids);
            let actual = is_dedup_key_ordered(&segments, &key_ids).unwrap();
            assert_eq!(actual, expected, "seed={seed:#x}, case={case}");
        }
    }

    #[test]
    fn row_group_dedup_sort_caps_oversized_varchar_key() {
        // Variable key encoding adds an 8-byte length prefix.
        let at_limit = vec![b'a'; MAX_DEDUP_SORT_KEY_BYTES - 8];
        let over_limit = vec![b'b'; MAX_DEDUP_SORT_KEY_BYTES - 7];

        let p_ok = Partition {
            table: "t".to_owned(),
            columns: vec![
                timestamps(le_bytes([1, 2])),
                varchar_col(1, 0, &[Some(&at_limit), Some(&at_limit)]),
            ],
        };
        let ok = row_group_dedup_sort(5, &p_ok, &[1], 0, 2).unwrap();
        assert_eq!(ok.version, 5);
        assert!(ok.keys.is_some());
        let (first, last) = ok.keys.unwrap();
        assert_eq!(first.len(), MAX_DEDUP_SORT_KEY_BYTES);
        assert_eq!(last.len(), MAX_DEDUP_SORT_KEY_BYTES);

        let p_over = Partition {
            table: "t".to_owned(),
            columns: vec![
                timestamps(le_bytes([1, 2])),
                varchar_col(1, 0, &[Some(b"small"), Some(&over_limit)]),
            ],
        };
        let omitted = row_group_dedup_sort(5, &p_over, &[1], 0, 2).unwrap();
        assert_eq!(omitted.version, 5);
        assert_eq!(omitted.keys, None);
    }
}
