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
use crate::parquet_metadata::types::DEDUP_SORT_VERSION_UNSET;
use crate::parquet_write::schema::{Column, Partition};
use qdb_core::dedup_key::{append_key_from, append_null_key};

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
    // The row before the current one, with its timestamp, and its key when it was read.
    let mut previous: Option<(&Partition, usize, i64)> = None;
    let mut previous_key = Vec::new();
    let mut has_previous_key = false;
    let mut key = Vec::new();
    for &(partition, lo, hi) in segments {
        if lo >= hi {
            continue;
        }
        let Some(timestamps) = partition.columns.iter().find(|c| c.designated_timestamp) else {
            return Ok(false);
        };
        for row in lo..hi {
            let Some(timestamp) = designated_timestamp(timestamps, row) else {
                return Ok(false);
            };
            if let Some((previous_partition, previous_row, previous_timestamp)) = previous {
                if timestamp < previous_timestamp {
                    return Ok(false);
                }
                if timestamp == previous_timestamp && !key_ids.is_empty() {
                    if !has_previous_key {
                        previous_key.clear();
                        if !append_partition_row_key(
                            &mut previous_key,
                            previous_partition,
                            key_ids,
                            previous_row,
                        )? {
                            return Ok(false);
                        }
                    }
                    key.clear();
                    if !append_partition_row_key(&mut key, partition, key_ids, row)? {
                        return Ok(false);
                    }
                    if key < previous_key {
                        return Ok(false);
                    }
                    std::mem::swap(&mut key, &mut previous_key);
                    has_previous_key = true;
                } else {
                    has_previous_key = false;
                }
            }
            previous = Some((partition, row, timestamp));
        }
    }
    Ok(true)
}

/// The dedup key of row `row` of `partition`, from its columns with ids `key_ids`, in that order.
/// `None` when a key column is not in the partition.
pub fn partition_row_key(
    partition: &Partition,
    key_ids: &[i32],
    row: usize,
) -> ParquetResult<Option<Vec<u8>>> {
    let mut key = Vec::new();
    Ok(append_partition_row_key(&mut key, partition, key_ids, row)?.then_some(key))
}

/// Appends the dedup key of row `row` of `partition` to `key`, see [`partition_row_key`]. False
/// when a key column is not in the partition.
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
        append_column_key(key, column, row)?;
    }
    Ok(true)
}

/// The designated timestamp of row `row`, `None` outside the column's data.
fn designated_timestamp(column: &Column, row: usize) -> Option<i64> {
    let index = row.checked_sub(column.column_top)?;
    let stride = if column.strided_timestamp_16 { 16 } else { 8 };
    let at = index.checked_mul(stride)?;
    let bytes = column.primary_data.get(at..at.checked_add(8)?)?;
    Some(i64::from_le_bytes(bytes.try_into().ok()?))
}

fn append_column_key(key: &mut Vec<u8>, column: &Column, row: usize) -> ParquetResult<()> {
    if row < column.column_top {
        append_null_key(key, column.data_type)?;
    } else {
        let aux = column
            .data_type
            .tag()
            .fixed_size()
            .is_none()
            .then_some(column.secondary_data);
        append_key_from(
            key,
            column.data_type,
            column.primary_data,
            aux,
            row - column.column_top,
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::schema::ParquetEncodingConfig;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};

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
}
