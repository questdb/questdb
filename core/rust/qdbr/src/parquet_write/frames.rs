/*******************************************************************************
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

//! Frame-at-a-time parquet writing: [`FrameAccumulator`] cuts row groups of exactly
//! `row_group_size` rows across frames, each a run of rows in contiguous column buffers.

use std::fs::File;
use std::io::{BufWriter, Write};

use parquet2::metadata::{KeyValue, SortingColumn};

use crate::parquet::error::{fmt_err, ParquetErrorExt, ParquetResult};
use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
use crate::parquet_metadata::convert::RowGroupDedupSort;
use crate::parquet_metadata::types::{SeqTxn, DEDUP_SORT_VERSION_UNSET};
use crate::parquet_write::dedup_sort::{is_dedup_key_ordered, partition_row_key};
use crate::parquet_write::file::ChunkedWriter;
use crate::parquet_write::schema::Partition;
use crate::parquet_write::sizing::{
    align_byte_capped_rows, estimate_partition_slice_bytes, find_max_rows_fitting_bytes,
    normalize_max_bytes,
};

/// Frames not yet fully written, each with a payload that must live as long as the frame
/// and its remaining estimated uncompressed byte size.
pub(crate) struct FrameAccumulator<P> {
    row_group_size: usize,
    row_group_max_bytes: Option<usize>,
    frames: Vec<(Partition, P, u64)>,
    // Rows of the first frame already written to an earlier row group.
    first_frame_start: usize,
    accumulated_rows: usize,
    accumulated_bytes: u64,
    rows_written_to_row_groups: usize,
    // The dedup version every row is in the key order of, the ids of its non-timestamp keys, and
    // whether each row group checks the order, see `set_dedup_sort`.
    dedup_sort_version: i64,
    dedup_key_ids: Vec<i32>,
    is_dedup_sort_checked: bool,
    // The claim of each written row group, when there is a version.
    dedup_sorts: Vec<RowGroupDedupSort>,
}

impl<P> FrameAccumulator<P> {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn new(row_group_size: usize) -> Self {
        Self::new_with_max_bytes(row_group_size, None)
    }

    pub(crate) fn new_with_max_bytes(
        row_group_size: usize,
        row_group_max_bytes: Option<usize>,
    ) -> Self {
        Self {
            row_group_size: row_group_size.max(1),
            row_group_max_bytes: normalize_max_bytes(row_group_max_bytes),
            frames: Vec::new(),
            first_frame_start: 0,
            accumulated_rows: 0,
            accumulated_bytes: 0,
            rows_written_to_row_groups: 0,
            dedup_sort_version: DEDUP_SORT_VERSION_UNSET,
            dedup_key_ids: Vec::new(),
            is_dedup_sort_checked: false,
            dedup_sorts: Vec::new(),
        }
    }

    /// Claims the key order of dedup `version`, whose non-timestamp keys are the frame columns
    /// with ids `key_ids`: each row group records the version, with the keys of its first and last
    /// rows, see [`Self::dedup_sorts`]. With `is_checked`, only a row group whose rows are in that
    /// order records it, see [`is_dedup_key_ordered`]; otherwise the caller vouches for every row.
    pub(crate) fn set_dedup_sort(&mut self, version: i64, key_ids: Vec<i32>, is_checked: bool) {
        self.dedup_sort_version = version;
        self.dedup_key_ids = key_ids;
        self.is_dedup_sort_checked = is_checked;
    }

    /// The claim of each row group written so far; empty without a version.
    pub(crate) fn dedup_sorts(&self) -> &[RowGroupDedupSort] {
        &self.dedup_sorts
    }

    pub(crate) fn has_full_row_group(&self) -> bool {
        self.accumulated_rows >= self.row_group_size
            || self.row_group_max_bytes.is_some_and(|max_b| {
                self.accumulated_rows > 0 && self.accumulated_bytes >= max_b as u64
            })
    }

    pub(crate) fn push(&mut self, frame: Partition, payload: P) {
        let row_count = frame.columns.first().map_or(0, |c| c.row_count);
        if row_count > 0 {
            let frame_bytes = if self.row_group_max_bytes.is_some() {
                estimate_partition_slice_bytes(&frame, 0, row_count)
            } else {
                0
            };
            self.accumulated_bytes = self.accumulated_bytes.saturating_add(frame_bytes);
            self.frames.push((frame, payload, frame_bytes));
            self.accumulated_rows += row_count;
        }
    }

    /// Rows written to row groups so far; frames ending at or below it can be released.
    pub(crate) fn rows_written_to_row_groups(&self) -> usize {
        self.rows_written_to_row_groups
    }

    pub(crate) fn write_row_group<W: Write>(
        &mut self,
        writer: &mut ChunkedWriter<W>,
    ) -> ParquetResult<()> {
        debug_assert!(self.has_full_row_group());
        let (last_frame_idx, last_frame_end, rows_taken) = self.plan_next_row_group();
        self.write_frames(writer, last_frame_idx, last_frame_end)?;
        self.rows_written_to_row_groups += rows_taken;
        self.accumulated_rows -= rows_taken;

        let last_frame_rows = self.frames[last_frame_idx].0.columns[0].row_count;
        if last_frame_end >= last_frame_rows {
            for (_, _, b) in self.frames.drain(..=last_frame_idx) {
                self.accumulated_bytes = self.accumulated_bytes.saturating_sub(b);
            }
            self.first_frame_start = 0;
        } else {
            for (_, _, b) in self.frames.drain(..last_frame_idx) {
                self.accumulated_bytes = self.accumulated_bytes.saturating_sub(b);
            }
            self.first_frame_start = last_frame_end;
            if self.row_group_max_bytes.is_some() {
                let old_bytes = self.frames[0].2;
                let new_bytes = estimate_partition_slice_bytes(
                    &self.frames[0].0,
                    last_frame_end,
                    last_frame_rows,
                );
                self.accumulated_bytes = self
                    .accumulated_bytes
                    .saturating_sub(old_bytes)
                    .saturating_add(new_bytes);
                self.frames[0].2 = new_bytes;
            }
        }
        Ok(())
    }

    /// Selects `(last_frame_idx, last_frame_end, rows_taken)` for the next row group,
    /// stopping at whichever of `row_group_size` or `row_group_max_bytes` is hit first.
    fn plan_next_row_group(&self) -> (usize, usize, usize) {
        let Some(max_bytes) = self.row_group_max_bytes else {
            let mut rows_needed = self.row_group_size;
            let mut last_frame_idx = 0;
            let mut last_frame_end = 0;
            for (idx, (frame, _, _)) in self.frames.iter().enumerate() {
                let frame_rows = frame.columns[0].row_count;
                let start = if idx == 0 { self.first_frame_start } else { 0 };
                let available = frame_rows - start;
                last_frame_idx = idx;
                if available >= rows_needed {
                    last_frame_end = start + rows_needed;
                    break;
                }
                rows_needed -= available;
                last_frame_end = frame_rows;
            }
            return (last_frame_idx, last_frame_end, self.row_group_size);
        };

        let max_bytes_u64 = max_bytes as u64;
        let mut rows_so_far = 0usize;
        let mut bytes_so_far = 0u64;
        let mut rows_remaining = self.row_group_size;
        let mut last_frame_idx = 0usize;
        let mut last_frame_end = 0usize;

        for (idx, (frame, _, frame_rem_bytes)) in self.frames.iter().enumerate() {
            let frame_rows = frame.columns[0].row_count;
            let start = if idx == 0 { self.first_frame_start } else { 0 };
            let available = frame_rows - start;
            let cand_rows = available.min(rows_remaining);
            let slice_bytes = if cand_rows == available {
                *frame_rem_bytes
            } else {
                estimate_partition_slice_bytes(frame, start, start + cand_rows)
            };

            if bytes_so_far.saturating_add(slice_bytes) <= max_bytes_u64 {
                rows_so_far += cand_rows;
                bytes_so_far = bytes_so_far.saturating_add(slice_bytes);
                rows_remaining -= cand_rows;
                last_frame_idx = idx;
                last_frame_end = start + cand_rows;
                if rows_remaining == 0 {
                    break;
                }
                continue;
            }

            // This frame crosses `row_group_max_bytes`.
            let rem_budget = max_bytes_u64.saturating_sub(bytes_so_far);
            let take =
                find_max_rows_fitting_bytes(frame, start, cand_rows, rem_budget, rows_so_far == 0);
            if take == 0 {
                // Previous frame(s) already contain rows and even 1 row of this frame
                // would exceed the byte budget — end cleanly at the previous frame.
                debug_assert!(rows_so_far > 0);
                break;
            }

            let raw_total = rows_so_far + take;
            let aligned_total = align_byte_capped_rows(raw_total);
            let final_take = if aligned_total > rows_so_far {
                aligned_total - rows_so_far
            } else {
                take
            };
            rows_so_far += final_take;
            last_frame_idx = idx;
            last_frame_end = start + final_take;
            break;
        }

        (last_frame_idx, last_frame_end, rows_so_far)
    }

    pub(crate) fn write_remaining<W: Write>(
        &mut self,
        writer: &mut ChunkedWriter<W>,
    ) -> ParquetResult<()> {
        while self.has_full_row_group() {
            self.write_row_group(writer)?;
        }
        if self.frames.is_empty() || self.accumulated_rows == 0 {
            return Ok(());
        }
        let last_frame_idx = self.frames.len() - 1;
        let last_frame_end = self.frames[last_frame_idx].0.columns[0].row_count;
        self.write_frames(writer, last_frame_idx, last_frame_end)?;
        self.rows_written_to_row_groups += self.accumulated_rows;
        self.accumulated_rows = 0;
        self.accumulated_bytes = 0;
        self.frames.clear();
        self.first_frame_start = 0;
        Ok(())
    }

    fn write_frames<W: Write>(
        &mut self,
        writer: &mut ChunkedWriter<W>,
        last_frame_idx: usize,
        last_frame_end: usize,
    ) -> ParquetResult<()> {
        if self.dedup_sort_version != DEDUP_SORT_VERSION_UNSET
            && !self.is_row_group_ordered(last_frame_idx, last_frame_end)?
        {
            self.dedup_sorts.push(RowGroupDedupSort::UNSET);
        } else if self.dedup_sort_version != DEDUP_SORT_VERSION_UNSET {
            let first = if self.dedup_key_ids.is_empty() {
                None
            } else {
                partition_row_key(
                    &self.frames[0].0,
                    &self.dedup_key_ids,
                    self.first_frame_start,
                )?
            };
            let last = if self.dedup_key_ids.is_empty() {
                None
            } else {
                partition_row_key(
                    &self.frames[last_frame_idx].0,
                    &self.dedup_key_ids,
                    last_frame_end - 1,
                )?
            };
            self.dedup_sorts.push(RowGroupDedupSort {
                version: self.dedup_sort_version,
                keys: first.zip(last),
            });
        }
        let frames: Vec<&Partition> = self.frames[..=last_frame_idx]
            .iter()
            .map(|(frame, _, _)| frame)
            .collect();
        writer.write_row_group_from_partitions(&frames, self.first_frame_start, last_frame_end)
    }

    // Whether the rows of the next row group, up to row `last_frame_end` of frame
    // `last_frame_idx`, are in the claimed key order: always when the caller vouches for it.
    fn is_row_group_ordered(
        &self,
        last_frame_idx: usize,
        last_frame_end: usize,
    ) -> ParquetResult<bool> {
        if !self.is_dedup_sort_checked {
            return Ok(true);
        }
        let segments: Vec<(&Partition, usize, usize)> = self.frames[..=last_frame_idx]
            .iter()
            .enumerate()
            .map(|(idx, (frame, _, _))| {
                let lo = if idx == 0 { self.first_frame_start } else { 0 };
                let hi = if idx == last_frame_idx {
                    last_frame_end
                } else {
                    frame.columns[0].row_count
                };
                (frame, lo, hi)
            })
            .collect();
        is_dedup_key_ordered(&segments, &self.dedup_key_ids)
    }
}

/// Writes a parquet file and its `_pm` sidecar a frame at a time. A frame's column top
/// rows are written as nulls. The QuestDB metadata records as each column's top the rows
/// from the first that hold no value, the column top a native encode of the partition
/// records: the footer decoder skips the row groups inside it, and CONVERT TO NATIVE of a
/// column converted to a type without a NULL sentinel keeps it as the native column top.
pub(crate) struct PartitionFrameWriter {
    template: Partition,
    chunked_writer: ChunkedWriter<BufWriter<File>>,
    file: File,
    additional_meta: Vec<KeyValue>,
    // Per template column: the rows from the first that hold no value so far, and whether
    // a frame held a value.
    column_tops: Vec<(usize, bool)>,
    frames: FrameAccumulator<()>,
    sorting_columns: Option<Vec<SortingColumn>>,
    // Owned by Java, which keeps it open across the writer's lifetime.
    parquet_meta_fd: i32,
    squash_tracker: i64,
    seq_txn: SeqTxn,
    is_finished: bool,
}

impl PartitionFrameWriter {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        template: Partition,
        file: File,
        mut chunked_writer: ChunkedWriter<BufWriter<File>>,
        additional_meta: Vec<KeyValue>,
        row_group_size: usize,
        row_group_max_bytes: Option<usize>,
        sorting_columns: Option<Vec<SortingColumn>>,
        parquet_meta_fd: i32,
        squash_tracker: i64,
        seq_txn: SeqTxn,
    ) -> Self {
        let column_tops = vec![(0, false); template.columns.len()];
        chunked_writer.track_chunk_ascii();
        Self {
            template,
            chunked_writer,
            file,
            additional_meta,
            column_tops,
            frames: FrameAccumulator::new_with_max_bytes(row_group_size, row_group_max_bytes),
            sorting_columns,
            parquet_meta_fd,
            squash_tracker,
            seq_txn,
            is_finished: false,
        }
    }

    pub(crate) fn rows_written_to_row_groups(&self) -> usize {
        self.frames.rows_written_to_row_groups()
    }

    /// See [`FrameAccumulator::set_dedup_sort`].
    pub(crate) fn set_dedup_sort(&mut self, version: i64, key_ids: Vec<i32>, is_checked: bool) {
        self.frames.set_dedup_sort(version, key_ids, is_checked);
    }

    pub(crate) fn template(&self) -> &Partition {
        &self.template
    }

    pub(crate) fn write_frame(&mut self, frame: Partition) -> ParquetResult<usize> {
        if self.is_finished {
            return Err(fmt_err!(InvalidLayout, "parquet frame writer is finished"));
        }
        for ((top, has_value), column) in self.column_tops.iter_mut().zip(&frame.columns) {
            if !*has_value {
                *has_value = column.column_top < column.row_count;
                *top += column.column_top.min(column.row_count);
            }
        }
        self.frames.push(frame, ());
        while self.frames.has_full_row_group() {
            self.frames.write_row_group(&mut self.chunked_writer)?;
        }
        Ok(self.frames.rows_written_to_row_groups())
    }

    pub(crate) fn finish(&mut self, sync: bool) -> ParquetResult<u64> {
        if self.is_finished {
            return Err(fmt_err!(InvalidLayout, "parquet frame writer is finished"));
        }
        self.is_finished = true;
        self.frames.write_remaining(&mut self.chunked_writer)?;
        let mut additional_meta = std::mem::take(&mut self.additional_meta);
        record_column_tops(&mut additional_meta, &self.column_tops)?;
        let parquet_file_size = self
            .chunked_writer
            .finish(additional_meta)
            .context("ParquetWriter::finish failed")?;
        if sync {
            self.file
                .sync_data()
                .map_err(crate::parquet::error::ParquetError::from)
                .context("could not sync parquet file")?;
        }

        let footer_offset = self.chunked_writer.parquet_footer_offset();
        let footer_length = parquet_file_size
            .checked_sub(footer_offset)
            .and_then(|v| v.checked_sub(8))
            .ok_or_else(|| {
                fmt_err!(
                    InvalidLayout,
                    "parquet footer offset {} exceeds file size {}",
                    footer_offset,
                    parquet_file_size
                )
            })? as u32;
        let col_infos = crate::parquet_write::schema::build_column_infos_from_partition(
            &self.template,
            self.chunked_writer.schema().columns(),
            self.sorting_columns.as_deref(),
        );
        let sorting_col_indices: Vec<u32> = self
            .sorting_columns
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .map(|sc| sc.column_idx as u32)
            .collect();
        let designated_ts = self
            .template
            .columns
            .iter()
            .position(|c| c.designated_timestamp)
            .map(|i| i as i32)
            .unwrap_or(-1);
        let (parquet_meta_bytes, _) =
            crate::parquet_metadata::convert::generate_parquet_metadata_with_dedup_sorts(
                &col_infos,
                self.chunked_writer.row_groups(),
                designated_ts,
                &sorting_col_indices,
                footer_offset,
                footer_length,
                self.chunked_writer.bloom_bitsets(),
                None, // a new file: write order is final order
                0,    // unused_bytes: new file, no dead space
                self.squash_tracker,
                self.seq_txn,
                true,
                self.frames.dedup_sorts(),
                self.chunked_writer.chunk_ascii(),
            )
            .context("generate_parquet_metadata failed")?;

        if self.parquet_meta_fd >= 0 {
            // ManuallyDrop: Java owns the fd and closes it.
            let mut parquet_meta_file: std::mem::ManuallyDrop<File> =
                std::mem::ManuallyDrop::new(unsafe {
                    crate::parquet::io::FromRawFdI32Ext::from_raw_fd_i32(self.parquet_meta_fd)
                });
            parquet_meta_file
                .write_all(&parquet_meta_bytes)
                .map_err(crate::parquet::error::ParquetError::from)
                .context("could not write _pm file")?;
            if sync {
                parquet_meta_file
                    .sync_data()
                    .map_err(crate::parquet::error::ParquetError::from)
                    .context("could not sync _pm file")?;
            }
        }
        Ok(parquet_file_size)
    }
}

/// Sets the column top of each column in the QuestDB metadata of `additional_meta` to the rows
/// `column_tops` counts.
fn record_column_tops(
    additional_meta: &mut [KeyValue],
    column_tops: &[(usize, bool)],
) -> ParquetResult<()> {
    if column_tops.iter().all(|&(top, _)| top == 0) {
        return Ok(());
    }
    let Some(value) = additional_meta
        .iter_mut()
        .find(|kv| kv.key == QDB_META_KEY)
        .and_then(|kv| kv.value.as_mut())
    else {
        return Err(fmt_err!(
            InvalidLayout,
            "parquet frame writer has no QuestDB metadata"
        ));
    };
    let mut qdb_meta = QdbMeta::deserialize(value)?;
    if qdb_meta.schema.len() != column_tops.len() {
        return Err(fmt_err!(
            InvalidLayout,
            "QuestDB metadata has {} columns, the frames {}",
            qdb_meta.schema.len(),
            column_tops.len()
        ));
    }
    for (column, &(top, _)) in qdb_meta.schema.iter_mut().zip(column_tops) {
        column.column_top = top;
    }
    *value = qdb_meta.serialize()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parquet_write::file::ParquetWriter;
    use crate::parquet_write::schema::{to_compressions, to_encodings, to_parquet_schema, Column};
    use parquet2::read::read_metadata;
    use std::io::Cursor;

    const LONG_TYPE: i32 = 6;

    fn long_column(name: &'static str, values: &'static [i64], column_top: usize) -> Column {
        let bytes: &'static [u8] = unsafe {
            std::slice::from_raw_parts(values.as_ptr() as *const u8, std::mem::size_of_val(values))
        };
        Column::from_raw_data(
            0,
            name,
            LONG_TYPE,
            column_top as i64,
            values.len() + column_top,
            bytes.as_ptr(),
            bytes.len(),
            std::ptr::null(),
            0,
            std::ptr::null(),
            0,
            false,
            true,
            0,
        )
        .unwrap()
    }

    fn frame(values: &'static [i64], column_top: usize) -> Partition {
        Partition {
            table: "t".to_string(),
            columns: vec![long_column("x", values, column_top)],
        }
    }

    fn write_frames(row_group_size: usize, frames: Vec<Partition>) -> (Vec<u8>, Vec<usize>) {
        let template = frame(&[], 0);
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let encodings = to_encodings(&template);
        let compressions = to_compressions(&template);
        let mut buf = Vec::new();
        let mut written = Vec::new();
        {
            let mut chunked = ParquetWriter::new(&mut buf)
                .with_row_group_size(Some(row_group_size))
                .chunked_with_compressions(schema, encodings, compressions)
                .unwrap();
            let mut acc = FrameAccumulator::new(row_group_size);
            for f in frames {
                acc.push(f, ());
                while acc.has_full_row_group() {
                    acc.write_row_group(&mut chunked).unwrap();
                }
                written.push(acc.rows_written_to_row_groups());
            }
            acc.write_remaining(&mut chunked).unwrap();
            chunked.finish(meta).unwrap();
        }
        (buf, written)
    }

    /// A VARCHAR column of inlined values (9 bytes at most) after `column_top` rows without a
    /// value, each flagged ASCII as its bytes are; `None` is NULL.
    fn varchar_column(name: &'static str, column_top: usize, values: &[Option<&str>]) -> Column {
        use crate::parquet::tests::ColumnTypeTagExt;
        use qdb_core::col_type::ColumnTypeTag;

        let aux: Vec<[u8; 16]> = values
            .iter()
            .map(|value| {
                let mut entry = [0u8; 16];
                match value {
                    // the null flag alone
                    None => entry[0] = 0b100,
                    Some(value) => {
                        let bytes = value.as_bytes();
                        assert!(bytes.len() <= 9);
                        // inlined, plus the ASCII bit
                        entry[0] =
                            ((bytes.len() as u8) << 4) | 0b01 | ((value.is_ascii() as u8) << 1);
                        entry[1..1 + bytes.len()].copy_from_slice(bytes);
                    }
                }
                entry
            })
            .collect();
        let aux: &'static [[u8; 16]] = Box::leak(aux.into_boxed_slice());
        Column::from_raw_data(
            1,
            name,
            ColumnTypeTag::Varchar.into_type().code(),
            column_top as i64,
            column_top + aux.len(),
            aux.as_ptr() as *const u8,
            0,
            aux.as_ptr() as *const u8,
            aux.len() * 16,
            std::ptr::null(),
            0,
            false,
            false,
            0,
        )
        .unwrap()
    }

    /// The chunk ASCII flags a tracking writer records for `partition`, written whole in row
    /// groups of `row_group_size` rows.
    fn chunk_ascii_of_whole_partition(
        row_group_size: usize,
        partition: &Partition,
    ) -> Vec<Vec<bool>> {
        let (schema, _) = to_parquet_schema(partition, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        let mut chunked = ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(row_group_size))
            .chunked_with_compressions(schema, to_encodings(partition), to_compressions(partition))
            .unwrap();
        chunked.track_chunk_ascii();
        chunked.write_chunk(partition).unwrap();
        chunked.chunk_ascii().to_vec()
    }

    /// The chunk ASCII flags a tracking writer records for `frames`, a frame at a time in row
    /// groups of `row_group_size` rows.
    fn chunk_ascii_of_frames(row_group_size: usize, frames: Vec<Partition>) -> Vec<Vec<bool>> {
        let (schema, _) = to_parquet_schema(&frames[0], false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        let mut chunked = ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(row_group_size))
            .chunked_with_compressions(
                schema,
                to_encodings(&frames[0]),
                to_compressions(&frames[0]),
            )
            .unwrap();
        chunked.track_chunk_ascii();
        let mut acc = FrameAccumulator::new(row_group_size);
        for f in frames {
            acc.push(f, ());
            while acc.has_full_row_group() {
                acc.write_row_group(&mut chunked).unwrap();
            }
        }
        acc.write_remaining(&mut chunked).unwrap();
        chunked.chunk_ascii().to_vec()
    }

    #[test]
    fn writer_flags_varchar_chunks_by_their_own_values() {
        // rows 0-1, 2-3 and 4 make the row groups. v: a non-ASCII value in the second, NULL in
        // the third. w: a column top over the first row group and a row of the second, then a
        // non-ASCII value. x and y are not VARCHAR; the first two row groups of y lie under its
        // column top, which leaves a VARCHAR chunk ASCII.
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                long_column("x", &[1, 2, 3, 4, 5], 0),
                varchar_column(
                    "v",
                    0,
                    &[Some("a"), Some("b"), Some("\u{e9}"), Some("c"), None],
                ),
                varchar_column("w", 3, &[Some("\u{fc}"), Some("d")]),
                long_column("y", &[6], 4),
            ],
        };
        assert_eq!(
            chunk_ascii_of_whole_partition(2, &partition),
            [
                [false, true, true, false],
                [false, false, false, false],
                [false, true, true, false]
            ]
        );
    }

    #[test]
    fn writer_records_no_chunk_ascii_flags_unless_asked() {
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![varchar_column("v", 0, &[Some("a"), Some("b")])],
        };
        let (schema, _) = to_parquet_schema(&partition, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        let mut chunked = ParquetWriter::new(&mut buf)
            .chunked_with_compressions(
                schema,
                to_encodings(&partition),
                to_compressions(&partition),
            )
            .unwrap();
        chunked.write_chunk(&partition).unwrap();
        assert!(chunked.chunk_ascii().is_empty());
    }

    #[test]
    fn writer_checks_varchar_bytes_only_when_it_tracks_chunk_flags() {
        use crate::parquet_write::varchar::ARE_BYTES_ASCII_CALLS;
        // VARCHAR defaults to DeltaLengthByteArray, whose pages the check reads with
        // are_bytes_ascii
        let frame = || Partition {
            table: "t".to_string(),
            columns: vec![varchar_column("v", 0, &[Some("a"), Some("b")])],
        };
        let calls = || ARE_BYTES_ASCII_CALLS.with(|calls| calls.get());
        for is_tracking in [false, true] {
            let partition = frame();
            let (schema, _) = to_parquet_schema(&partition, false, -1, SeqTxn::UNSET).unwrap();
            let mut buf = Vec::new();
            let mut chunked = ParquetWriter::new(&mut buf)
                .chunked_with_compressions(
                    schema,
                    to_encodings(&partition),
                    to_compressions(&partition),
                )
                .unwrap();
            if is_tracking {
                chunked.track_chunk_ascii();
            }
            let before = calls();
            chunked.write_chunk(&partition).unwrap();
            assert_eq!(calls() > before, is_tracking, "write_chunk");
            let before = calls();
            let mut acc = FrameAccumulator::new(2);
            acc.push(frame(), ());
            acc.write_remaining(&mut chunked).unwrap();
            assert_eq!(calls() > before, is_tracking, "frames");
        }
    }

    #[test]
    fn row_group_flags_varchar_chunks_only_when_asked() {
        let partition = Partition {
            table: "t".to_string(),
            columns: vec![
                varchar_column("v", 0, &[Some("a"), Some("b")]),
                long_column("x", &[1, 2], 0),
            ],
        };
        let (schema, _) = to_parquet_schema(&partition, false, -1, SeqTxn::UNSET).unwrap();
        let options = crate::parquet_write::file::WriteOptions {
            write_statistics: true,
            version: parquet2::write::Version::V2,
            compression: parquet2::compression::CompressionOptions::Uncompressed,
            row_group_size: None,
            data_page_size: None,
            raw_array_encoding: false,
            bloom_filter_fpp: 0.01,
            min_compression_ratio: 0.0,
        };
        for check_ascii in [false, true] {
            let (_, _, is_chunk_ascii) = crate::parquet_write::file::create_row_group(
                &partition,
                0,
                2,
                schema.fields(),
                &to_encodings(&partition),
                options,
                &to_compressions(&partition),
                &std::collections::HashSet::new(),
                false,
                check_ascii,
            )
            .unwrap();
            assert_eq!(is_chunk_ascii, [check_ascii, false]);
        }
    }

    #[test]
    fn frames_flag_varchar_chunks_by_the_rows_of_each_row_group() {
        // Row groups of four rows: a, b, c from the first frame and d from the second; then the
        // second frame's non-ASCII value and the third frame, whose first row lies under its
        // column top. Only the part of a frame inside a row group counts.
        let frames = vec![
            Partition {
                table: "t".to_string(),
                columns: vec![varchar_column("v", 0, &[Some("a"), Some("b"), Some("c")])],
            },
            Partition {
                table: "t".to_string(),
                columns: vec![varchar_column("v", 0, &[Some("d"), Some("\u{e9}")])],
            },
            Partition {
                table: "t".to_string(),
                columns: vec![varchar_column("v", 1, &[Some("f"), Some("g")])],
            },
            Partition {
                table: "t".to_string(),
                columns: vec![varchar_column("v", 0, &[Some("h"), None, Some("i")])],
            },
        ];
        assert_eq!(chunk_ascii_of_frames(4, frames), [[true], [false], [true]]);
    }

    #[test]
    fn frames_flag_varchar_chunks_by_every_slice_of_a_row_group() {
        let frame = |column_top, values: &[Option<&str>]| Partition {
            table: "t".to_string(),
            columns: vec![varchar_column("v", column_top, values)],
        };
        // the non-ASCII value in the second frame of a row group of two whole frames
        let frames = vec![
            frame(0, &[Some("a"), Some("b")]),
            frame(0, &[Some("c"), Some("\u{e9}")]),
            frame(0, &[Some("d"), Some("e")]),
        ];
        assert_eq!(chunk_ascii_of_frames(4, frames), [[false], [true]]);
        // the non-ASCII value as the last row of the part of a frame the row group takes, and
        // in the frame after the first of the next row group
        let frames = vec![
            frame(0, &[Some("a"), Some("b"), Some("c")]),
            frame(0, &[Some("d"), Some("\u{e9}"), Some("f")]),
            frame(1, &[Some("g"), Some("\u{fc}")]),
        ];
        assert_eq!(chunk_ascii_of_frames(5, frames), [[false], [false]]);
        let frames = vec![
            frame(0, &[Some("a"), Some("b"), Some("c")]),
            frame(0, &[Some("d"), Some("e"), Some("\u{e9}")]),
        ];
        assert_eq!(chunk_ascii_of_frames(5, frames), [[true], [false]]);
    }

    fn long_column_with_id(
        id: i32,
        name: &'static str,
        values: &'static [i64],
        column_top: usize,
    ) -> Column {
        let mut column = long_column(name, values, column_top);
        column.id = id;
        column
    }

    /// Writes `frames` of the columns `a`, `b`, `c` and `d` through a [`PartitionFrameWriter`]
    /// and returns the column tops its QuestDB metadata records.
    fn frame_writer_column_tops(frames: Vec<Partition>) -> Vec<usize> {
        let template = Partition {
            table: "t".to_string(),
            columns: frames[0].columns.clone(),
        };
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let chunked =
            ParquetWriter::new(BufWriter::with_capacity(64 * 1024, tmp.reopen().unwrap()))
                .with_row_group_size(Some(4))
                .chunked_with_compressions(
                    schema,
                    to_encodings(&template),
                    to_compressions(&template),
                )
                .unwrap();
        let mut writer = PartitionFrameWriter::new(
            template,
            tmp.reopen().unwrap(),
            chunked,
            meta,
            4,
            None,
            None,
            -1,
            -1,
            SeqTxn::UNSET,
        );
        for frame in frames {
            writer.write_frame(frame).unwrap();
        }
        writer.finish(false).unwrap();
        let metadata = read_metadata(&mut tmp.reopen().unwrap()).unwrap();
        let qdb_meta = metadata
            .key_value_metadata
            .as_ref()
            .and_then(|kvs| kvs.iter().find(|kv| kv.key == QDB_META_KEY))
            .and_then(|kv| kv.value.as_deref())
            .map(|json| QdbMeta::deserialize(json).unwrap())
            .unwrap();
        qdb_meta.schema.iter().map(|c| c.column_top).collect()
    }

    #[test]
    fn frame_writer_records_leading_column_tops() {
        // a: no top; b: a top inside the first frame; c: absent from the first frame, a top
        // inside the second; d: absent from every frame. A top after the first value - b in the
        // second frame - is no leading top.
        static A1: [i64; 3] = [1, 2, 3];
        static A2: [i64; 4] = [4, 5, 6, 7];
        static B1: [i64; 1] = [8];
        static B2: [i64; 2] = [9, 10];
        static C2: [i64; 3] = [11, 12, 13];
        let frames = vec![
            Partition {
                table: "t".to_string(),
                columns: vec![
                    long_column_with_id(0, "a", &A1, 0),
                    long_column_with_id(1, "b", &B1, 2),
                    long_column_with_id(2, "c", &[], 3),
                    long_column_with_id(3, "d", &[], 3),
                ],
            },
            Partition {
                table: "t".to_string(),
                columns: vec![
                    long_column_with_id(0, "a", &A2, 0),
                    long_column_with_id(1, "b", &B2, 2),
                    long_column_with_id(2, "c", &C2, 1),
                    long_column_with_id(3, "d", &[], 4),
                ],
            },
        ];
        assert_eq!(frame_writer_column_tops(frames), vec![0, 2, 4, 7]);
    }

    #[test]
    fn frame_writer_without_column_tops_records_none() {
        static A: [i64; 2] = [1, 2];
        let frames = vec![Partition {
            table: "t".to_string(),
            columns: vec![
                long_column_with_id(0, "a", &A, 0),
                long_column_with_id(1, "b", &A, 0),
            ],
        }];
        assert_eq!(frame_writer_column_tops(frames), vec![0, 0]);
    }

    #[test]
    fn record_column_tops_rejects_metadata_it_did_not_write() {
        let template = Partition {
            table: "t".to_string(),
            columns: vec![long_column_with_id(0, "a", &[], 0)],
        };
        let (_, mut meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let err = record_column_tops(&mut meta, &[(1, true), (2, true)]).unwrap_err();
        assert!(
            err.to_string()
                .contains("QuestDB metadata has 1 columns, the frames 2"),
            "{err}"
        );
        let err = record_column_tops(&mut [], &[(1, true)]).unwrap_err();
        assert!(
            err.to_string()
                .contains("parquet frame writer has no QuestDB metadata"),
            "{err}"
        );
    }

    #[test]
    fn row_groups_span_frames_and_frames_span_row_groups() {
        static A: [i64; 3] = [1, 2, 3];
        static B: [i64; 1] = [4];
        static C: [i64; 6] = [5, 6, 7, 8, 9, 10];
        let (buf, written) = write_frames(4, vec![frame(&A, 0), frame(&B, 0), frame(&C, 0)]);
        assert_eq!(written, vec![0, 4, 8]);
        let metadata = read_metadata(&mut Cursor::new(buf)).unwrap();
        let sizes: Vec<usize> = metadata.row_groups.iter().map(|rg| rg.num_rows()).collect();
        assert_eq!(sizes, vec![4, 4, 2]);
    }

    #[test]
    fn row_groups_record_the_keys_of_their_first_and_last_rows_across_frames() {
        static A: [i64; 3] = [1, 2, 3];
        static B: [i64; 1] = [4];
        static C: [i64; 4] = [7, 8, 9, 10];
        let template = frame(&[], 0);
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        let mut chunked = ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(4))
            .chunked_with_compressions(schema, to_encodings(&template), to_compressions(&template))
            .unwrap();
        let mut acc = FrameAccumulator::new(4);
        acc.set_dedup_sort(3, vec![0], false);
        // The last frame starts with two rows of column top.
        for f in [frame(&A, 0), frame(&B, 0), frame(&C, 2)] {
            acc.push(f, ());
            while acc.has_full_row_group() {
                acc.write_row_group(&mut chunked).unwrap();
            }
        }
        acc.write_remaining(&mut chunked).unwrap();
        chunked.finish(meta).unwrap();
        let key = |value: Option<i64>| {
            let mut key = Vec::new();
            let ty = qdb_core::col_type::ColumnType::try_from(LONG_TYPE).unwrap();
            match value {
                Some(value) => qdb_core::dedup_key::append_key_from(
                    &mut key,
                    ty,
                    &value.to_le_bytes(),
                    None,
                    0,
                )
                .unwrap(),
                None => qdb_core::dedup_key::append_null_key(&mut key, ty).unwrap(),
            }
            key
        };
        assert_eq!(
            acc.dedup_sorts(),
            [
                RowGroupDedupSort {
                    version: 3,
                    keys: Some((key(Some(1)), key(Some(4)))),
                },
                RowGroupDedupSort { version: 3, keys: Some((key(None), key(Some(8)))) },
                RowGroupDedupSort {
                    version: 3,
                    keys: Some((key(Some(9)), key(Some(10)))),
                },
            ]
        );
    }

    // A frame of a designated timestamp, id 0, and a LONG key, id 1: rows of `timestamps` and
    // `keys`, which must be as long.
    fn timestamp_key_frame(timestamps: &'static [i64], keys: &'static [i64]) -> Partition {
        let mut timestamp = long_column("ts", timestamps, 0);
        timestamp.data_type =
            qdb_core::col_type::ColumnType::new(qdb_core::col_type::ColumnTypeTag::Timestamp, 0);
        timestamp.designated_timestamp = true;
        let mut key = long_column("k", keys, 0);
        key.id = 1;
        Partition {
            table: "t".to_string(),
            columns: vec![timestamp, key],
        }
    }

    #[test]
    fn checked_row_groups_claim_only_rows_in_key_order_across_frames() {
        // Row groups of 3 rows: [1/5 1/6 | 1/7], [2/9 2/8 3/1], [3/2 | 4/0 4/0], [5/3].
        // The first spans two frames and is in key order, the second has 2/8 after 2/9, the third
        // spans two frames, its key repeats, and the last holds one row.
        static T1: [i64; 2] = [1, 1];
        static K1: [i64; 2] = [5, 6];
        static T2: [i64; 4] = [1, 2, 2, 3];
        static K2: [i64; 4] = [7, 9, 8, 1];
        static T3: [i64; 4] = [3, 4, 4, 5];
        static K3: [i64; 4] = [2, 0, 0, 3];
        let template = timestamp_key_frame(&[], &[]);
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        let mut chunked = ParquetWriter::new(&mut buf)
            .with_row_group_size(Some(3))
            .chunked_with_compressions(schema, to_encodings(&template), to_compressions(&template))
            .unwrap();
        let mut acc = FrameAccumulator::new(3);
        acc.set_dedup_sort(3, vec![1], true);
        for f in [
            timestamp_key_frame(&T1, &K1),
            timestamp_key_frame(&T2, &K2),
            timestamp_key_frame(&T3, &K3),
        ] {
            acc.push(f, ());
            while acc.has_full_row_group() {
                acc.write_row_group(&mut chunked).unwrap();
            }
        }
        acc.write_remaining(&mut chunked).unwrap();
        chunked.finish(meta).unwrap();
        let versions: Vec<i64> = acc.dedup_sorts().iter().map(|sort| sort.version).collect();
        assert_eq!(versions, [3, DEDUP_SORT_VERSION_UNSET, 3, 3]);
        assert_eq!(acc.dedup_sorts()[1], RowGroupDedupSort::UNSET);
        assert!(acc.dedup_sorts()[0].keys.is_some());
    }

    #[test]
    fn frame_column_tops_count_as_rows() {
        static A: [i64; 2] = [1, 2];
        static B: [i64; 1] = [3];
        // The second frame's column top contributes two null rows.
        let (buf, _) = write_frames(3, vec![frame(&A, 0), frame(&B, 2)]);
        let metadata = read_metadata(&mut Cursor::new(buf)).unwrap();
        let sizes: Vec<usize> = metadata.row_groups.iter().map(|rg| rg.num_rows()).collect();
        assert_eq!(sizes, vec![3, 2]);
    }

    #[test]
    fn frame_accumulator_dual_threshold_byte_cap_and_write_remaining() {
        // Each row is 8 bytes (single LONG column). Set row_group_size = 100 rows,
        // row_group_max_bytes = 24 bytes (3 rows max per RG).
        static F1: [i64; 2] = [10, 20]; // 16 bytes
        static F2: [i64; 5] = [30, 40, 50, 60, 70]; // 40 bytes -> crosses byte cap multiple times
        static F3: [i64; 1] = [80]; // 8 bytes -> tail
        let template = frame(&[], 0);
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        {
            let mut chunked = ParquetWriter::new(&mut buf)
                .with_row_group_size(Some(100))
                .with_row_group_max_bytes(Some(24))
                .chunked_with_compressions(
                    schema,
                    to_encodings(&template),
                    to_compressions(&template),
                )
                .unwrap();
            let mut acc = FrameAccumulator::new_with_max_bytes(100, Some(24));
            acc.push(frame(&F1, 0), ());
            assert!(!acc.has_full_row_group()); // 16 < 24
            acc.push(frame(&F2, 0), ());
            assert!(acc.has_full_row_group()); // 56 >= 24
                                               // Deliberately only drain 1 RG here, then let write_remaining drain the rest!
            acc.write_row_group(&mut chunked).unwrap();
            acc.push(frame(&F3, 0), ());
            acc.write_remaining(&mut chunked).unwrap();
            chunked.finish(meta).unwrap();
        }
        let metadata = read_metadata(&mut Cursor::new(buf)).unwrap();
        let sizes: Vec<usize> = metadata.row_groups.iter().map(|rg| rg.num_rows()).collect();
        // 8 rows split at 3 rows (24 B) each: [3, 3, 2]
        assert_eq!(sizes, vec![3, 3, 2]);
    }

    #[test]
    fn frame_accumulator_single_giant_row_exceeds_byte_cap_makes_progress() {
        static F: [i64; 3] = [1, 2, 3];
        let template = frame(&[], 0);
        let (schema, meta) = to_parquet_schema(&template, false, -1, SeqTxn::UNSET).unwrap();
        let mut buf = Vec::new();
        {
            let mut chunked = ParquetWriter::new(&mut buf)
                .with_row_group_size(Some(100))
                .with_row_group_max_bytes(Some(4)) // < 8 bytes per row!
                .chunked_with_compressions(
                    schema,
                    to_encodings(&template),
                    to_compressions(&template),
                )
                .unwrap();
            let mut acc = FrameAccumulator::new_with_max_bytes(100, Some(4));
            acc.push(frame(&F, 0), ());
            while acc.has_full_row_group() {
                acc.write_row_group(&mut chunked).unwrap();
            }
            acc.write_remaining(&mut chunked).unwrap();
            chunked.finish(meta).unwrap();
        }
        let metadata = read_metadata(&mut Cursor::new(buf)).unwrap();
        let sizes: Vec<usize> = metadata.row_groups.iter().map(|rg| rg.num_rows()).collect();
        assert_eq!(sizes, vec![1, 1, 1]);
    }
}
