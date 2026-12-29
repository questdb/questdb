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

//! Writer for `_pm` metadata files (create and update modes).

use crate::error::ParquetMetaErrorKind;
use crate::error::ParquetMetaResult;
use crate::footer::FooterBuilder;
use crate::header::FileHeaderBuilder;
use crate::parquet_meta_err;
use crate::reader::ParquetMetaReader;
use crate::row_group::RowGroupBlockBuilder;
use crate::types::{
    ColumnFlags, FooterFeatureFlags, SeqTxn, BLOCK_ALIGNMENT_SHIFT, COLUMN_CHUNK_SIZE,
    DEDUP_SORT_VERSION_UNSET, FOOTER_CHECKSUM_SIZE, FOOTER_TRAILER_SIZE, HEADER_CRC_AREA_OFF,
    HEADER_PARQUET_META_FILE_SIZE_OFF,
};

// ── ParquetMetaWriter (create mode) ───────────────────────────────────────────

/// Builds a complete `_pm` metadata file from scratch.
///
/// Usage:
/// ```ignore
/// let bytes = ParquetMetaWriter::new()
///     .designated_timestamp(0)
///     .add_column(0, "ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0)
///     .add_row_group(rg_builder)
///     .parquet_footer(offset, length)
///     .finish()?;
/// ```
pub struct ParquetMetaWriter {
    header_builder: FileHeaderBuilder,
    row_groups: Vec<RowGroupBlockBuilder>,
    parquet_footer_offset: u64,
    parquet_footer_length: u32,
    unused_bytes: u64,
    squash_tracker: i64,
    seq_txn: SeqTxn,
    scratchpad: Vec<(u32, Vec<u8>)>,
    is_written_by_questdb: bool,
}

impl Default for ParquetMetaWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl ParquetMetaWriter {
    pub fn new() -> Self {
        Self {
            header_builder: FileHeaderBuilder::new(-1),
            row_groups: Vec::new(),
            parquet_footer_offset: 0,
            parquet_footer_length: 0,
            unused_bytes: 0,
            squash_tracker: -1,
            seq_txn: SeqTxn::UNSET,
            scratchpad: Vec::new(),
            is_written_by_questdb: false,
        }
    }

    pub fn designated_timestamp(&mut self, index: i32) -> &mut Self {
        self.header_builder = FileHeaderBuilder::new(index);
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn add_column(
        &mut self,
        name: &str,
        id: i32,
        col_type: i32,
        flags: ColumnFlags,
        fixed_byte_len: i32,
        physical_type: u8,
        max_rep_level: u8,
        max_def_level: u8,
    ) -> &mut Self {
        self.header_builder.add_column(
            name,
            id,
            col_type,
            flags,
            fixed_byte_len,
            physical_type,
            max_rep_level,
            max_def_level,
        );
        self
    }

    pub fn add_sorting_column(&mut self, index: u32) -> &mut Self {
        self.header_builder.add_sorting_column(index);
        self
    }

    pub fn add_row_group(&mut self, builder: RowGroupBlockBuilder) -> &mut Self {
        self.row_groups.push(builder);
        self
    }

    pub fn parquet_footer(&mut self, offset: u64, length: u32) -> &mut Self {
        self.parquet_footer_offset = offset;
        self.parquet_footer_length = length;
        self
    }

    pub fn unused_bytes(&mut self, unused_bytes: u64) -> &mut Self {
        self.unused_bytes = unused_bytes;
        self
    }

    /// Sets the partition squash tracker. The value is applied at `finish()`
    /// time to survive any subsequent `designated_timestamp()` call (which
    /// recreates the header builder). Passing `-1` omits the section.
    pub fn squash_tracker(&mut self, value: i64) -> &mut Self {
        self.squash_tracker = value;
        self
    }

    /// Records in the footer that QuestDB's parquet writer wrote every row group of the file.
    pub fn written_by_questdb(&mut self, value: bool) -> &mut Self {
        self.is_written_by_questdb = value;
        self
    }

    /// Sets the per-footer `seqTxn`. `SeqTxn::UNSET` omits the section.
    pub fn seq_txn(&mut self, value: SeqTxn) -> &mut Self {
        self.seq_txn = value;
        self
    }

    /// Replaces the opaque scratchpad entries written into the footer.
    /// An empty `Vec` omits the section.
    pub fn set_scratchpad_entries(&mut self, entries: Vec<(u32, Vec<u8>)>) -> &mut Self {
        self.scratchpad = entries;
        self
    }

    /// Adds a bloom filter bitset to the last row group for the given column.
    pub fn add_bloom_filter_to_last_row_group(
        &mut self,
        col_index: usize,
        bitset: &[u8],
    ) -> ParquetMetaResult<&mut Self> {
        let rg = self.row_groups.last_mut().ok_or_else(|| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "no row group to add bloom filter to"
            )
        })?;
        rg.add_bloom_filter(col_index, bitset)?;
        Ok(self)
    }

    /// Sets bloom filter column indices (delegates to header builder).
    pub fn set_bloom_filter_columns(&mut self, indices: &[u32]) -> &mut Self {
        self.header_builder.set_bloom_filter_columns(indices);
        self
    }

    /// Sets whether bloom filters are stored externally in the parquet file.
    pub fn set_bloom_filters_external(&mut self, value: bool) -> &mut Self {
        self.header_builder.set_bloom_filters_external(value);
        self
    }

    /// Finishes writing and returns the complete `_pm` file bytes.
    ///
    /// Returns `(bytes, parquet_meta_file_size)` where `parquet_meta_file_size` is the total
    /// committed file size — the same value that is patched into the header
    /// at `HEADER_PARQUET_META_FILE_SIZE_OFF` and matches `bytes.len() as u64`.
    #[must_use = "returns the file bytes and parquet_meta_file_size"]
    pub fn finish(&mut self) -> ParquetMetaResult<(Vec<u8>, u64)> {
        // Auto-derive bloom filter columns from row group contents if not set.
        let is_external = self.header_builder.bloom_filters_external;
        if self.header_builder.bloom_filter_columns.is_empty() {
            let mut col_set = std::collections::BTreeSet::new();
            for rg in &self.row_groups {
                if is_external {
                    for &(col_idx, _, _) in rg.bloom_filter_external_entries() {
                        col_set.insert(col_idx as u32);
                    }
                } else {
                    for &(col_idx, _) in rg.bloom_filter_inlined_entries() {
                        col_set.insert(col_idx as u32);
                    }
                }
            }
            if !col_set.is_empty() {
                let indices: Vec<u32> = col_set.into_iter().collect();
                self.header_builder.set_bloom_filter_columns(&indices);
            }
        }

        let bloom_filter_columns = self.header_builder.bloom_filter_columns.clone();
        let bloom_col_count = bloom_filter_columns.len();

        // Apply the squash tracker (stored on the writer) just before we serialize
        // the header — the header_builder can be recreated by designated_timestamp(),
        // so we thread the value through at finish time.
        self.header_builder.set_squash_tracker(self.squash_tracker);

        let mut buf = Vec::new();

        // Write header (includes descriptors, sorting columns, name strings,
        // and bloom filter header section if applicable).
        self.header_builder.write_to(&mut buf);

        // Write row group blocks (8-byte aligned), appending each block's out-of-line
        // dedup boundary keys once when present.
        let mut block_offsets: Vec<u64> = Vec::with_capacity(self.row_groups.len());
        let mut dedup_sort_key_offsets: Vec<u32> = Vec::with_capacity(self.row_groups.len());
        for rg in &self.row_groups {
            let (offset, key_offset) = rg.write_block_at(&mut buf, 0)?;
            block_offsets.push(offset);
            dedup_sort_key_offsets.push(key_offset);
        }

        // Build the bloom filter footer section if applicable.
        let bloom_section = if bloom_col_count > 0 {
            build_bloom_filter_footer_section(
                &self.row_groups,
                &block_offsets,
                &bloom_filter_columns,
                is_external,
            )
        } else {
            Vec::new()
        };

        // Write footer.
        let mut fb = FooterBuilder::new(self.parquet_footer_offset, self.parquet_footer_length);
        fb.feature_flags(footer_flags(self.is_written_by_questdb));
        fb.unused_bytes(self.unused_bytes);
        for &offset in &block_offsets {
            fb.add_row_group_offset(offset)?;
        }
        fb.set_bloom_filter_section(bloom_section);
        fb.set_seq_txn(self.seq_txn);
        fb.set_scratchpad_entries(self.scratchpad.clone());
        fb.validate_scratchpad()?;
        fb.set_dedup_sort_versions(
            self.row_groups
                .iter()
                .map(RowGroupBlockBuilder::dedup_sort_version)
                .collect(),
        );
        fb.set_dedup_sort_key_offsets(dedup_sort_key_offsets);
        fb.validate_dedup_sort_versions()?;
        fb.write_to(&mut buf);

        // Compute and write CRC32 over [HEADER_CRC_AREA_OFF, checksum_field_offset).
        // The CRC covers everything after the mutable parquet_meta_file_size field at
        // offset 0: feature flags, column descriptors, row group blocks, and
        // footer.
        let checksum_field_offset = buf.len() - FOOTER_TRAILER_SIZE - FOOTER_CHECKSUM_SIZE;
        let crc = crc32fast::hash(&buf[HEADER_CRC_AREA_OFF..checksum_field_offset]);
        buf[checksum_field_offset..checksum_field_offset + FOOTER_CHECKSUM_SIZE]
            .copy_from_slice(&crc.to_le_bytes());

        // Patch the total committed file size into the header last. Readers
        // treat this as the MVCC commit signal — the file is only consistent
        // once this field agrees with the on-disk length through the trailer.
        let parquet_meta_file_size = buf.len() as u64;
        buf[HEADER_PARQUET_META_FILE_SIZE_OFF..HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&parquet_meta_file_size.to_le_bytes());

        Ok((buf, parquet_meta_file_size))
    }
}

/// Builds the dense bloom filter footer section from row group builders.
fn build_bloom_filter_footer_section(
    row_groups: &[RowGroupBlockBuilder],
    block_offsets: &[u64],
    bloom_filter_columns: &[u32],
    is_external: bool,
) -> Vec<u8> {
    let bloom_col_count = bloom_filter_columns.len();
    let rg_count = row_groups.len();
    let entry_size = if is_external { 16 } else { 4 };
    let mut section = vec![0u8; rg_count * bloom_col_count * entry_size];

    for (rg_idx, rg) in row_groups.iter().enumerate() {
        if is_external {
            for &(col_idx, pq_offset, pq_length) in rg.bloom_filter_external_entries() {
                if let Ok(pos) = bloom_filter_columns.binary_search(&(col_idx as u32)) {
                    let idx = rg_idx * bloom_col_count + pos;
                    let off = idx * 16;
                    section[off..off + 8].copy_from_slice(&pq_offset.to_le_bytes());
                    section[off + 8..off + 16].copy_from_slice(&pq_length.to_le_bytes());
                }
            }
        } else {
            let block_offset = block_offsets[rg_idx] as usize;
            let col_count = rg.chunks.len();
            let ool_start = block_offset + 8 + col_count * COLUMN_CHUNK_SIZE;
            for &(col_idx, ool_offset) in rg.bloom_filter_inlined_entries() {
                if let Ok(pos) = bloom_filter_columns.binary_search(&(col_idx as u32)) {
                    let abs_offset = ool_start + ool_offset;
                    let shifted = (abs_offset >> BLOCK_ALIGNMENT_SHIFT) as u32;
                    let idx = rg_idx * bloom_col_count + pos;
                    let off = idx * 4;
                    section[off..off + 4].copy_from_slice(&shifted.to_le_bytes());
                }
            }
        }
    }

    section
}

fn footer_flags(is_written_by_questdb: bool) -> FooterFeatureFlags {
    if is_written_by_questdb {
        FooterFeatureFlags::new().with_written_by_questdb()
    } else {
        FooterFeatureFlags::new()
    }
}

// ── ParquetMetaUpdateWriter (update mode) ─────────────────────────────────────

/// Produces bytes to append to an existing `_pm` file for an incremental
/// update (new/changed row group blocks + new footer).
///
/// Unchanged row groups keep their original offsets in the new footer.
pub struct ParquetMetaUpdateWriter<'a> {
    /// The committed `_pm` plus any bytes up to the append base. Spans at least
    /// `existing_parquet_meta_file_size` (the parse anchor) and, when an orphaned
    /// dead footer precedes the append base, the dead tail too -- the cumulative
    /// CRC in `finish_appending_at` folds those bytes in.
    existing: &'a [u8],
    existing_parquet_meta_file_size: u64,
    existing_footer_offset: u64,
    existing_footer_length: u32,
    /// Final row-group list: reused committed blocks and new blocks.
    entries: Vec<RowGroupEntry>,
    parquet_footer_offset: u64,
    parquet_footer_length: u32,
    unused_bytes: u64,
    /// Bloom filter column indices from the existing header (empty if no bloom filters).
    bloom_filter_columns: Vec<u32>,
    /// Whether bloom filters are external in the existing file.
    is_bloom_external: bool,
    /// Existing bloom filter footer section bytes (per existing row group).
    /// For inlined: each entry is a Vec<u32> of shifted offsets, one per bloom column.
    /// For external: each entry is a Vec<(u64, u64)> of (offset, length) pairs.
    existing_bloom_inlined: Vec<Vec<u32>>,
    existing_bloom_external: Vec<Vec<(u64, u64)>>,
    /// Caller-set `seqTxn` for the new footer; `None` means "inherit from
    /// `prior_seq_txn`" (fires `debug_assert!` — see `finish()`).
    seq_txn: Option<SeqTxn>,
    prior_seq_txn: Option<SeqTxn>,
    /// Caller-set scratchpad for the new footer; `None` silently inherits
    /// `prior_scratchpad`. Unlike seq_txn, missing the setter is not a
    /// silent-state-divergence bug: a stale etag surfaces loudly as 412
    /// on the next chunk GET.
    scratchpad: Option<Vec<(u32, Vec<u8>)>>,
    prior_scratchpad: Vec<(u32, Vec<u8>)>,
    /// Caller-set writer identity for the new footer; `None` inherits the prior footer's, which
    /// describes the same file.
    is_written_by_questdb: Option<bool>,
    prior_is_written_by_questdb: bool,
    prior_block_offsets: Vec<u64>,
    prior_num_rows: Vec<u64>,
    /// Dedup sort version of each committed row group, unset resolved.
    prior_dedup_sort_versions: Vec<i64>,
    /// Shifted (`>> BLOCK_ALIGNMENT_SHIFT`) out-of-line boundary key offset of each
    /// committed row group, `0` when it stores none.
    prior_dedup_sort_key_offsets: Vec<u32>,
    /// First index row of each committed row group, identity map resolved.
    prior_index_row_lo: Vec<u64>,
    /// Index rows the committed footer covers, identity map resolved.
    prior_index_row_count: u64,
    /// Set by [`Self::drop_index_row_map`]: the new footer carries the identity map.
    is_index_row_map_dropped: bool,
    /// Caller's answer for the new footer, see [`Self::header_ascii_valid`].
    is_header_ascii_valid: Option<bool>,
    /// Whether the header's `IS_ASCII` column flags hold for the committed snapshot.
    is_prior_header_ascii_valid: bool,
    /// Whether the header flags any column ASCII: without one the new footer needs no bit.
    has_header_ascii: bool,
}

enum RowGroupEntry {
    /// Reuse committed row group `src`: its block, bloom filters and index rows.
    /// Its bloom-section entries are copied through from `src`, independent of
    /// the entry's position in the new footer.
    Existing { src: usize },
    /// Write a new block. Its rows get fresh index rows.
    New(RowGroupBlockBuilder),
}

/// One row group of the new footer, for [`ParquetMetaUpdateWriter::set_row_groups`].
pub enum RowGroupSlot {
    /// Reuse the committed block (bloom entries and index rows) of original row group `i`.
    Existing(usize),
    /// Write a new block.
    New(RowGroupBlockBuilder),
}

impl<'a> ParquetMetaUpdateWriter<'a> {
    /// Creates an update writer from the existing file slice and the committed
    /// `_pm` file size (the parse anchor). The slice must cover at least
    /// `existing_parquet_meta_file_size` bytes; it may extend further to an
    /// append base (see [`Self::finish_appending_at`]), which folds the bytes in
    /// between into the cumulative CRC. Bytes beyond the append base are unused.
    pub fn new(
        existing: &'a [u8],
        existing_parquet_meta_file_size: u64,
    ) -> ParquetMetaResult<Self> {
        // `existing` may span past the parse anchor (a dead-footer tail; see the
        // `existing` field). Parse against the committed parse anchor -- which
        // bounds from_file_size's own view -- and keep the full slice so
        // finish_appending_at can fold the tail into the cumulative CRC.
        let reader = ParquetMetaReader::from_file_size(existing, existing_parquet_meta_file_size)?;
        let existing_footer_offset = reader.footer_offset();
        let existing_footer_length =
            Self::read_trailer_footer_length(existing, existing_parquet_meta_file_size)?;
        let footer = reader.footer();
        let rg_count = footer.row_group_count() as usize;

        // Initialize entries with existing row group offsets.
        let mut entries = Vec::with_capacity(rg_count);
        let mut prior_block_offsets = Vec::with_capacity(rg_count);
        let mut prior_num_rows = Vec::with_capacity(rg_count);
        let mut prior_dedup_sort_versions = Vec::with_capacity(rg_count);
        let mut prior_dedup_sort_key_offsets = Vec::with_capacity(rg_count);
        let mut prior_index_row_lo = Vec::with_capacity(rg_count);
        let mut cumulative_rows = 0u64;
        for i in 0..rg_count {
            entries.push(RowGroupEntry::Existing { src: i });
            prior_block_offsets.push(footer.row_group_block_offset(i)?);
            let num_rows = reader.row_group(i)?.num_rows();
            prior_num_rows.push(num_rows);
            prior_dedup_sort_versions.push(footer.row_group_dedup_sort_version(i)?);
            let key_abs_off = footer.row_group_dedup_sort_key_offset_in_pm(i)?;
            prior_dedup_sort_key_offsets.push((key_abs_off >> BLOCK_ALIGNMENT_SHIFT) as u32);
            prior_index_row_lo.push(footer.row_group_index_row_lo(i)?.unwrap_or(cumulative_rows));
            cumulative_rows = cumulative_rows.saturating_add(num_rows);
        }
        let prior_index_row_count = footer.index_row_count().unwrap_or(cumulative_rows);

        // Parse existing bloom filter data.
        let bloom_filter_columns = reader.bloom_filter_columns();
        let is_bloom_external = reader.has_bloom_filters_external();
        let bloom_col_count = bloom_filter_columns.len();
        let mut existing_bloom_inlined = Vec::new();
        let mut existing_bloom_external = Vec::new();

        if reader.has_bloom_filters() {
            for rg_idx in 0..rg_count {
                if is_bloom_external {
                    let mut ext_entries = Vec::with_capacity(bloom_col_count);
                    for pos in 0..bloom_col_count {
                        let (off, len) = reader.bloom_filter_parquet_ref(rg_idx, pos)?;
                        ext_entries.push((off, len));
                    }
                    existing_bloom_external.push(ext_entries);
                } else {
                    let mut inl_entries = Vec::with_capacity(bloom_col_count);
                    for pos in 0..bloom_col_count {
                        let abs_off = reader.bloom_filter_offset_in_pm(rg_idx, pos)?;
                        // Store as shifted value (>>3).
                        let shifted = (abs_off >> BLOCK_ALIGNMENT_SHIFT) as u32;
                        inl_entries.push(shifted);
                    }
                    existing_bloom_inlined.push(inl_entries);
                }
            }
        }

        let prior_seq_txn = footer.seq_txn();
        let prior_is_written_by_questdb = footer.feature_flags().is_written_by_questdb();
        let prior_scratchpad: Vec<(u32, Vec<u8>)> = footer
            .scratchpad_entries()
            .map(|(code, content)| (code, content.to_vec()))
            .collect();
        let mut has_header_ascii = false;
        for i in 0..reader.column_count() as usize {
            has_header_ascii |= reader.column_descriptor(i)?.flags().is_ascii();
        }

        Ok(Self {
            existing,
            existing_parquet_meta_file_size,
            existing_footer_offset,
            existing_footer_length,
            entries,
            parquet_footer_offset: footer.parquet_footer_offset(),
            parquet_footer_length: footer.parquet_footer_length(),
            unused_bytes: footer.unused_bytes(),
            bloom_filter_columns,
            is_bloom_external,
            existing_bloom_inlined,
            existing_bloom_external,
            seq_txn: None,
            prior_seq_txn,
            scratchpad: None,
            prior_scratchpad,
            is_written_by_questdb: None,
            prior_is_written_by_questdb,
            prior_block_offsets,
            prior_num_rows,
            prior_dedup_sort_versions,
            prior_dedup_sort_key_offsets,
            prior_index_row_lo,
            prior_index_row_count,
            is_index_row_map_dropped: false,
            is_header_ascii_valid: None,
            is_prior_header_ascii_valid: reader.is_header_ascii_valid(),
            has_header_ascii,
        })
    }

    /// Reused row groups keep their committed dedup sort version; new blocks carry their
    /// builder's value.
    fn resolve_dedup_sort_versions(&self) -> Vec<i64> {
        self.entries
            .iter()
            .map(|entry| match entry {
                RowGroupEntry::Existing { src } => self.prior_dedup_sort_versions[*src],
                RowGroupEntry::New(builder) => builder.dedup_sort_version(),
            })
            .collect()
    }

    /// Says whether the header's `IS_ASCII` column flags hold for every row group of the new
    /// snapshot, see [`FooterFeatureFlags::HEADER_ASCII_VALID_BIT`]. A caller that adds or replaces
    /// row groups must call it: without the call such a footer leaves the flags unproven and
    /// readers ignore them. A footer that only keeps committed row groups inherits the answer of
    /// the footer before it.
    pub fn header_ascii_valid(&mut self, is_valid: bool) -> &mut Self {
        self.is_header_ascii_valid = Some(is_valid);
        self
    }

    /// Writes the identity index row map whatever the row groups do: index rows start over as partition rows.
    /// Only valid when no index file refers to the committed index rows, i.e. the table has no symbol index.
    /// Older binaries reject a footer that carries a map, so a table without an index never writes one.
    pub fn drop_index_row_map(&mut self) -> &mut Self {
        self.is_index_row_map_dropped = true;
        self
    }

    /// Places committed row group `src` at `index` (may append), keeping its block and index rows.
    pub fn reuse_row_group(&mut self, index: usize, src: usize) -> ParquetMetaResult<&mut Self> {
        if src >= self.prior_block_offsets.len() {
            return Err(parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "source row group index {} out of range [0, {})",
                src,
                self.prior_block_offsets.len()
            ));
        }
        let len = self.entries.len();
        if index == len {
            self.entries.push(RowGroupEntry::Existing { src });
            return Ok(self);
        }
        let slot = self.entries.get_mut(index).ok_or_else(|| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "row group index {} out of range [0, {}]",
                index,
                len
            )
        })?;
        *slot = RowGroupEntry::Existing { src };
        Ok(self)
    }

    /// Reused row groups keep their index rows, new ones take fresh rows past the
    /// committed count. Returns `None` for the identity map, which the footer omits.
    fn resolve_index_row_map(&self) -> Option<(u64, Vec<u64>)> {
        let mut index_row_count = self.prior_index_row_count;
        let mut lows = Vec::with_capacity(self.entries.len());
        let mut cumulative_rows = 0u64;
        let mut is_identity = true;
        for entry in &self.entries {
            let (lo, num_rows) = match entry {
                RowGroupEntry::Existing { src } => {
                    (self.prior_index_row_lo[*src], self.prior_num_rows[*src])
                }
                RowGroupEntry::New(builder) => {
                    let lo = index_row_count;
                    index_row_count = index_row_count.saturating_add(builder.num_rows);
                    (lo, builder.num_rows)
                }
            };
            is_identity &= lo == cumulative_rows;
            cumulative_rows = cumulative_rows.saturating_add(num_rows);
            lows.push(lo);
        }
        if is_identity && index_row_count == cumulative_rows {
            None
        } else {
            Some((index_row_count, lows))
        }
    }

    pub fn unused_bytes(&mut self, unused_bytes: u64) -> &mut Self {
        self.unused_bytes = unused_bytes;
        self
    }

    /// Records in the new footer whether QuestDB's parquet writer wrote every row group of the
    /// file. Without it the new footer keeps the prior footer's answer.
    pub fn written_by_questdb(&mut self, value: bool) -> &mut Self {
        self.is_written_by_questdb = Some(value);
        self
    }

    /// Sets the per-footer `seqTxn` for the new footer. Production paths
    /// must call this on every append: a forgotten setter silently
    /// desynchronizes downstream HEAD-and-skip checks. Missing it triggers
    /// `debug_assert!` in `finish()` and falls back to the prior footer's
    /// value.
    pub fn seq_txn(&mut self, value: SeqTxn) -> &mut Self {
        self.seq_txn = Some(value);
        self
    }

    /// Explicit opt-in to keep `prior_seq_txn` unchanged on `finish()`.
    pub fn inherit_seq_txn(&mut self) -> &mut Self {
        self.seq_txn = self.prior_seq_txn;
        self
    }

    /// Replaces the scratchpad on the new footer. Empty `Vec` clears it.
    /// Skipping the setter silently inherits the prior footer's scratchpad.
    pub fn set_scratchpad_entries(&mut self, entries: Vec<(u32, Vec<u8>)>) -> &mut Self {
        self.scratchpad = Some(entries);
        self
    }

    /// Drops every inherited dedup sort version and boundary-key offset from the updated footer.
    /// Row groups added via `add_row_group` or `replace_row_group` are unaffected.
    /// (`prior_scratchpad` already excludes `DEDUP_SORT_SCRATCHPAD_CODE` via
    /// `ScratchpadIter::next()`.)
    pub fn clear_prior_dedup_sort_versions(&mut self) -> &mut Self {
        self.prior_dedup_sort_versions
            .fill(DEDUP_SORT_VERSION_UNSET);
        self.prior_dedup_sort_key_offsets.fill(0);
        self
    }

    /// Replaces a row group at `index` with a new block.
    pub fn replace_row_group(
        &mut self,
        index: usize,
        builder: RowGroupBlockBuilder,
    ) -> ParquetMetaResult<&mut Self> {
        let len = self.entries.len();
        let slot = self.entries.get_mut(index).ok_or_else(|| {
            parquet_meta_err!(
                ParquetMetaErrorKind::InvalidValue,
                "row group index {} out of range [0, {})",
                index,
                len
            )
        })?;
        *slot = RowGroupEntry::New(builder);
        Ok(self)
    }

    /// Replaces the entry list wholesale, in final row-group order.
    /// `Existing(i)` reuses committed block `i` (its offset, bloom entries and
    /// index rows); each `i` may appear at most once. Errors on an out-of-range or
    /// duplicate index, leaving the entry list unchanged.
    pub fn set_row_groups(&mut self, slots: Vec<RowGroupSlot>) -> ParquetMetaResult<&mut Self> {
        let committed_count = self.prior_block_offsets.len();
        let mut used = vec![false; committed_count];
        let mut entries = Vec::with_capacity(slots.len());
        for slot in slots {
            match slot {
                RowGroupSlot::Existing(orig_idx) => {
                    if orig_idx >= committed_count {
                        return Err(parquet_meta_err!(
                            ParquetMetaErrorKind::InvalidValue,
                            "existing row group index {} out of range [0, {})",
                            orig_idx,
                            committed_count
                        ));
                    }
                    if used[orig_idx] {
                        return Err(parquet_meta_err!(
                            ParquetMetaErrorKind::InvalidValue,
                            "existing row group index {} referenced more than once",
                            orig_idx
                        ));
                    }
                    used[orig_idx] = true;
                    entries.push(RowGroupEntry::Existing { src: orig_idx });
                }
                RowGroupSlot::New(builder) => entries.push(RowGroupEntry::New(builder)),
            }
        }
        self.entries = entries;
        Ok(self)
    }

    /// Appends a new row group.
    pub fn add_row_group(&mut self, builder: RowGroupBlockBuilder) -> &mut Self {
        self.entries.push(RowGroupEntry::New(builder));
        self
    }

    pub fn parquet_footer(&mut self, offset: u64, length: u32) -> &mut Self {
        self.parquet_footer_offset = offset;
        self.parquet_footer_length = length;
        self
    }

    /// Reads the footer_length_through_crc value from the trailer at
    /// `parquet_meta_file_size - FOOTER_TRAILER_SIZE`. The trailer's position is
    /// governed by the committed `parquet_meta_file_size`, not the slice length —
    /// callers may pass a slice longer than the committed view (e.g. an
    /// mmap that includes trailing bytes from an in-progress append).
    fn read_trailer_footer_length(
        data: &[u8],
        parquet_meta_file_size: u64,
    ) -> ParquetMetaResult<u32> {
        let parquet_meta_file_size_usize =
            usize::try_from(parquet_meta_file_size).map_err(|_| {
                parquet_meta_err!(
                    ParquetMetaErrorKind::Truncated,
                    "_pm file size {} exceeds addressable range",
                    parquet_meta_file_size
                )
            })?;
        if parquet_meta_file_size_usize < FOOTER_TRAILER_SIZE
            || data.len() < parquet_meta_file_size_usize
        {
            return Err(parquet_meta_err!(
                ParquetMetaErrorKind::Truncated,
                "data too small for footer trailer at _pm file size {}",
                parquet_meta_file_size
            ));
        }
        let trailer_start = parquet_meta_file_size_usize - FOOTER_TRAILER_SIZE;
        Ok(u32::from_le_bytes(
            data[trailer_start..trailer_start + FOOTER_TRAILER_SIZE]
                .try_into()
                .expect("slice is 4 bytes"),
        ))
    }

    /// Finishes the update with `append_base == parse anchor` -- the common case,
    /// no dead-footer tail before the new snapshot. See
    /// [`Self::finish_appending_at`].
    #[must_use = "returns the append bytes and new parquet_meta_file_size"]
    pub fn finish(&self) -> ParquetMetaResult<(Vec<u8>, u64)> {
        self.finish_appending_at(self.existing_parquet_meta_file_size)
    }

    /// Finishes the update, writing the new snapshot starting at `append_base`.
    ///
    /// `append_base` is where the appended bytes land. It equals the parse anchor
    /// (`existing_parquet_meta_file_size`) except in the crash window: a prior
    /// update published a footer at `[parse anchor, append_base)` by patching the
    /// header to `append_base`, then crashed before its `_txn` commit. New blocks
    /// and the new footer land at/after `append_base`, so the writer never
    /// overwrites that dead footer or any byte a stale reader mapped; the new
    /// footer's `prev` still points at the parse anchor, orphaning the dead footer
    /// out of the MVCC chain.
    ///
    /// Returns `(append_bytes, new_parquet_meta_file_size)`. The cumulative CRC
    /// inside `append_bytes` covers the whole file through the new CRC field --
    /// including any dead tail in `[parse anchor, append_base)`, since a reader
    /// resolving the new footer re-hashes every physical byte up to it. The
    /// caller publishes the snapshot by patching `new_parquet_meta_file_size` into
    /// the header (offset 0) as the last write.
    ///
    /// The caller guarantees `parse anchor <= append_base <= existing.len()`;
    /// `update_parquet_metadata` validates the header-derived `append_base`.
    #[must_use = "returns the append bytes and new parquet_meta_file_size"]
    pub fn finish_appending_at(&self, append_base: u64) -> ParquetMetaResult<(Vec<u8>, u64)> {
        let append_start = append_base as usize;
        debug_assert!(
            append_base >= self.existing_parquet_meta_file_size,
            "append base precedes parse anchor"
        );
        debug_assert!(
            append_start <= self.existing.len(),
            "retained slice shorter than append base"
        );

        let mut append_buf = Vec::new();

        // Write new/replaced row group blocks and collect final offsets.
        let mut final_offsets: Vec<u64> = Vec::with_capacity(self.entries.len());
        let mut final_dedup_sort_key_offsets: Vec<u32> = Vec::with_capacity(self.entries.len());
        for entry in &self.entries {
            match entry {
                RowGroupEntry::Existing { src } => {
                    final_offsets.push(self.prior_block_offsets[*src]);
                    final_dedup_sort_key_offsets.push(self.prior_dedup_sort_key_offsets[*src]);
                }
                RowGroupEntry::New(builder) => {
                    let (abs_offset, key_offset) =
                        builder.write_block_at(&mut append_buf, append_start)?;
                    final_offsets.push(abs_offset);
                    final_dedup_sort_key_offsets.push(key_offset);
                }
            }
        }

        // Build bloom filter footer section for all row groups (existing + new).
        let bloom_col_count = self.bloom_filter_columns.len();
        let bloom_section = if bloom_col_count > 0 {
            let entry_size = if self.is_bloom_external { 16 } else { 4 };
            let total_rg = self.entries.len();
            let mut section = vec![0u8; total_rg * bloom_col_count * entry_size];

            for (rg_idx, entry) in self.entries.iter().enumerate() {
                match entry {
                    RowGroupEntry::Existing { src } => {
                        // Copy through the committed bloom entries. Read them at
                        // src (existing_bloom_* is indexed by committed row
                        // group) and write them at rg_idx (the final position):
                        // the two differ once a split or an insert shifts groups.
                        if self.is_bloom_external {
                            if let Some(ext) = self.existing_bloom_external.get(*src) {
                                for (pos, &(off, len)) in ext.iter().enumerate() {
                                    let idx = rg_idx * bloom_col_count + pos;
                                    let o = idx * 16;
                                    section[o..o + 8].copy_from_slice(&off.to_le_bytes());
                                    section[o + 8..o + 16].copy_from_slice(&len.to_le_bytes());
                                }
                            }
                        } else if let Some(inl) = self.existing_bloom_inlined.get(*src) {
                            for (pos, &shifted) in inl.iter().enumerate() {
                                let idx = rg_idx * bloom_col_count + pos;
                                let o = idx * 4;
                                section[o..o + 4].copy_from_slice(&shifted.to_le_bytes());
                            }
                        }
                    }
                    RowGroupEntry::New(builder) => {
                        let block_offset = final_offsets[rg_idx] as usize;
                        let col_count = builder.chunks.len();
                        if self.is_bloom_external {
                            for &(col_idx, pq_offset, pq_length) in
                                builder.bloom_filter_external_entries()
                            {
                                if let Ok(pos) =
                                    self.bloom_filter_columns.binary_search(&(col_idx as u32))
                                {
                                    let idx = rg_idx * bloom_col_count + pos;
                                    let o = idx * 16;
                                    section[o..o + 8].copy_from_slice(&pq_offset.to_le_bytes());
                                    section[o + 8..o + 16]
                                        .copy_from_slice(&pq_length.to_le_bytes());
                                }
                            }
                        } else {
                            let ool_start = block_offset + 8 + col_count * COLUMN_CHUNK_SIZE;
                            for &(col_idx, ool_offset) in builder.bloom_filter_inlined_entries() {
                                if let Ok(pos) =
                                    self.bloom_filter_columns.binary_search(&(col_idx as u32))
                                {
                                    let abs_offset = ool_start + ool_offset;
                                    let shifted = (abs_offset >> BLOCK_ALIGNMENT_SHIFT) as u32;
                                    let idx = rg_idx * bloom_col_count + pos;
                                    let o = idx * 4;
                                    section[o..o + 4].copy_from_slice(&shifted.to_le_bytes());
                                }
                            }
                        }
                    }
                }
            }
            section
        } else {
            Vec::new()
        };

        // Write the new footer. The MVCC chain walks back via the committed
        // parquet_meta_file_size at each step — not via a direct footer
        // offset — so store the existing committed size here. A reader
        // walking back derives the old footer location from the trailer
        // at `existing_parquet_meta_file_size - 4`.
        let mut fb = FooterBuilder::new(self.parquet_footer_offset, self.parquet_footer_length);
        fb.unused_bytes(self.unused_bytes);
        fb.prev_parquet_meta_file_size(self.existing_parquet_meta_file_size);
        let has_new_row_groups = self
            .entries
            .iter()
            .any(|entry| matches!(entry, RowGroupEntry::New(_)));
        let is_header_ascii_valid = self
            .is_header_ascii_valid
            .unwrap_or(!has_new_row_groups && self.is_prior_header_ascii_valid);
        let feature_flags = footer_flags(
            self.is_written_by_questdb
                .unwrap_or(self.prior_is_written_by_questdb),
        );
        fb.feature_flags(if self.has_header_ascii && is_header_ascii_valid {
            feature_flags.with_header_ascii_valid()
        } else {
            feature_flags
        });
        for &offset in &final_offsets {
            fb.add_row_group_offset(offset)?;
        }
        fb.set_bloom_filter_section(bloom_section);
        let effective_seq_txn = match self.seq_txn {
            Some(value) => value,
            None => {
                debug_assert!(
                    self.prior_seq_txn.is_none(),
                    "ParquetMetaUpdateWriter.finish: seq_txn not set but prior footer had SEQ_TXN_BIT={:?}; production paths must call .seq_txn(new) to refresh it or .inherit_seq_txn() to keep the prior value",
                    self.prior_seq_txn
                );
                self.prior_seq_txn.unwrap_or(SeqTxn::UNSET)
            }
        };
        fb.set_seq_txn(effective_seq_txn);
        let effective_scratchpad = match &self.scratchpad {
            Some(entries) => entries.clone(),
            None => self.prior_scratchpad.clone(),
        };
        fb.set_scratchpad_entries(effective_scratchpad);
        fb.validate_scratchpad()?;
        fb.set_dedup_sort_versions(self.resolve_dedup_sort_versions());
        fb.set_dedup_sort_key_offsets(final_dedup_sort_key_offsets);
        fb.validate_dedup_sort_versions()?;
        fb.set_index_row_map(if self.is_index_row_map_dropped {
            None
        } else {
            self.resolve_index_row_map()
        });
        fb.validate_index_row_map()?;
        fb.write_to(&mut append_buf);

        // Resume CRC32 from the committed footer's checksum. The old CRC covers
        // [HEADER_CRC_AREA_OFF, old_crc_field) of the committed bytes; continue
        // over the committed CRC field + trailer, then any dead-footer tail in
        // [parse anchor, append_base), then the new append bytes up to the new
        // CRC field -- the full physical range a reader re-hashes when resolving
        // the new footer. from_file_size validated the committed footer, so its
        // offset/length are in bounds.
        let footer_usize = self.existing_footer_offset as usize;
        let old_crc_field_offset =
            footer_usize + self.existing_footer_length as usize - FOOTER_CHECKSUM_SIZE;
        let old_crc = u32::from_le_bytes(
            self.existing[old_crc_field_offset..old_crc_field_offset + FOOTER_CHECKSUM_SIZE]
                .try_into()
                .expect("slice is 4 bytes"),
        );
        let checksum_field_abs =
            append_start + append_buf.len() - FOOTER_TRAILER_SIZE - FOOTER_CHECKSUM_SIZE;
        let mut hasher = crc32fast::Hasher::new_with_initial(old_crc);
        // Committed CRC field + trailer + any dead-footer tail: [old_crc_field, append_base).
        hasher.update(&self.existing[old_crc_field_offset..append_start]);
        // New bytes up to (but not including) the new checksum field.
        let new_bytes_before_crc = checksum_field_abs - append_start;
        hasher.update(&append_buf[..new_bytes_before_crc]);
        let crc = hasher.finalize();

        // Write CRC into the append buffer.
        let crc_offset_in_buf = append_buf.len() - FOOTER_TRAILER_SIZE - FOOTER_CHECKSUM_SIZE;
        append_buf[crc_offset_in_buf..crc_offset_in_buf + FOOTER_CHECKSUM_SIZE]
            .copy_from_slice(&crc.to_le_bytes());

        let new_parquet_meta_file_size = (append_start + append_buf.len()) as u64;
        Ok((append_buf, new_parquet_meta_file_size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_chunk::ColumnChunkRaw;
    use crate::reader::ParquetMetaReader;
    use crate::types::{Codec, FieldRepetition};

    fn make_simple_file() -> (Vec<u8>, u64) {
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column(
            "ts",
            0,
            8,
            ColumnFlags::new().with_repetition(FieldRepetition::Required),
            0,
            0,
            0,
            0,
        );
        w.add_column("val", 1, 10, ColumnFlags::new(), 0, 0, 0, 0);
        w.add_sorting_column(0);

        let mut rg = RowGroupBlockBuilder::new(2);
        rg.set_num_rows(1000);
        let mut c0 = ColumnChunkRaw::zeroed();
        c0.codec = Codec::Snappy as u8;
        c0.num_values = 1000;
        rg.set_column_chunk(0, c0).unwrap();
        w.add_row_group(rg);

        w.parquet_footer(4096, 256);
        w.finish().unwrap()
    }

    #[test]
    fn create_and_read_back() {
        let (bytes, parquet_meta_file_size) = make_simple_file();
        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();

        assert_eq!(reader.column_count(), 2);
        assert_eq!(reader.row_group_count(), 1);
        assert_eq!(reader.designated_timestamp(), Some(0));
        assert_eq!(reader.parquet_footer_offset(), 4096);
        assert_eq!(reader.parquet_footer_length(), 256);

        let rg = reader.row_group(0).unwrap();
        assert_eq!(rg.num_rows(), 1000);
        let c = rg.column_chunk(0).unwrap();
        assert_eq!(c.codec().unwrap(), Codec::Snappy);
    }

    #[test]
    fn create_empty() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert_eq!(reader.column_count(), 1);
        assert_eq!(reader.row_group_count(), 0);
    }

    #[test]
    fn writer_round_trips_squash_tracker() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.squash_tracker(99);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(reader.feature_flags().has_squash_tracker());
        assert_eq!(reader.squash_tracker(), Some(99));
    }

    #[test]
    fn writer_squash_tracker_default_omitted() {
        // Never calling squash_tracker() must produce a file with the bit clear.
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(!reader.feature_flags().has_squash_tracker());
        assert_eq!(reader.squash_tracker(), None);
    }

    #[test]
    fn writer_squash_tracker_survives_designated_timestamp_reset() {
        // designated_timestamp() rebuilds the header_builder; squash_tracker
        // is stored on the writer and re-applied at finish() time.
        let mut w = ParquetMetaWriter::new();
        w.squash_tracker(7);
        w.designated_timestamp(-1);
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert_eq!(reader.squash_tracker(), Some(7));
    }

    fn index_row_map_rg(num_rows: u64) -> RowGroupBlockBuilder {
        let mut rg = RowGroupBlockBuilder::new(2);
        rg.set_num_rows(num_rows);
        let mut c = ColumnChunkRaw::zeroed();
        c.num_values = num_rows;
        rg.set_column_chunk(0, c).unwrap();
        rg
    }

    fn index_row_map_apply(
        file: &[u8],
        file_size: u64,
        update: impl FnOnce(&mut ParquetMetaUpdateWriter),
    ) -> (Vec<u8>, u64) {
        let mut updater = ParquetMetaUpdateWriter::new(file, file_size).unwrap();
        update(&mut updater);
        updater.parquet_footer(8192, 512);
        let (append_bytes, new_size) = updater.finish().unwrap();
        let mut full = file[..file_size as usize].to_vec();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());
        (full, new_size)
    }

    fn index_row_map_of(file: &[u8], file_size: u64) -> Option<(u64, Vec<u64>)> {
        let reader = ParquetMetaReader::from_file_size(file, file_size).unwrap();
        reader.verify_checksum().unwrap();
        let footer = reader.footer();
        let count = footer.index_row_count()?;
        let lows = (0..reader.row_group_count() as usize)
            .map(|i| footer.row_group_index_row_lo(i).unwrap().unwrap())
            .collect();
        Some((count, lows))
    }

    #[test]
    fn index_row_map_omitted_for_append() {
        let (original, size) = make_simple_file();
        let (full, new_size) = index_row_map_apply(&original, size, |u| {
            u.add_row_group(index_row_map_rg(500));
        });
        assert_eq!(index_row_map_of(&full, new_size), None);
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert!(!reader.footer_feature_flags().has_index_row_map());
    }

    #[test]
    fn index_row_map_replace_takes_fresh_rows() {
        let (original, size) = make_simple_file();
        let (full, new_size) = index_row_map_apply(&original, size, |u| {
            u.replace_row_group(0, index_row_map_rg(1001)).unwrap();
        });
        assert_eq!(index_row_map_of(&full, new_size), Some((2001, vec![1000])));
    }

    #[test]
    fn index_row_map_reused_row_group_keeps_its_rows() {
        // Insert in front: the committed group keeps [0, 1000), the new one takes [1000, 1200).
        let (original, size) = make_simple_file();
        let (full, new_size) = index_row_map_apply(&original, size, |u| {
            u.replace_row_group(0, index_row_map_rg(200)).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        assert_eq!(
            index_row_map_of(&full, new_size),
            Some((1200, vec![1000, 0]))
        );
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 200);
        assert_eq!(reader.row_group(1).unwrap().num_rows(), 1000);
        let original_reader = ParquetMetaReader::from_file_size(&original, size).unwrap();
        assert_eq!(
            reader.footer().row_group_block_offset(1).unwrap(),
            original_reader.footer().row_group_block_offset(0).unwrap()
        );
    }

    #[test]
    fn index_row_map_carries_across_updates() {
        let (original, size) = make_simple_file();
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            u.replace_row_group(0, index_row_map_rg(200)).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        let (second, second_size) = index_row_map_apply(&first, first_size, |u| {
            u.replace_row_group(1, index_row_map_rg(1003)).unwrap();
            u.add_row_group(index_row_map_rg(10));
        });
        assert_eq!(
            index_row_map_of(&second, second_size),
            Some((2213, vec![1000, 1200, 2203]))
        );
        // the first snapshot still resolves its own map
        assert_eq!(
            index_row_map_of(&second, first_size),
            Some((1200, vec![1000, 0]))
        );
    }

    #[test]
    fn index_row_map_dropped_keeps_identity_for_shifted_row_groups() {
        // Insert in front, as index_row_map_reused_row_group_keeps_its_rows, with the map dropped.
        let (original, size) = make_simple_file();
        let (full, new_size) = index_row_map_apply(&original, size, |u| {
            u.replace_row_group(0, index_row_map_rg(200)).unwrap();
            u.reuse_row_group(1, 0).unwrap();
            u.drop_index_row_map();
        });
        assert_eq!(index_row_map_of(&full, new_size), None);
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert!(!reader.footer_feature_flags().has_index_row_map());
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 200);
        assert_eq!(reader.row_group(1).unwrap().num_rows(), 1000);
    }

    #[test]
    fn index_row_map_dropped_over_a_committed_map() {
        // A committed map, then an update with the map dropped: the new footer is identity, the old one keeps its map.
        let (original, size) = make_simple_file();
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            u.replace_row_group(0, index_row_map_rg(200)).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        let (second, second_size) = index_row_map_apply(&first, first_size, |u| {
            u.add_row_group(index_row_map_rg(10));
            u.drop_index_row_map();
        });
        assert_eq!(index_row_map_of(&second, second_size), None);
        assert_eq!(
            index_row_map_of(&second, first_size),
            Some((1200, vec![1000, 0]))
        );
        // A later update without the drop starts from the identity map.
        let (third, third_size) = index_row_map_apply(&second, second_size, |u| {
            u.replace_row_group(1, index_row_map_rg(1001)).unwrap();
        });
        assert_eq!(
            index_row_map_of(&third, third_size),
            Some((2211, vec![0, 1210, 1200]))
        );
    }

    #[test]
    fn index_row_map_returns_to_identity() {
        let (original, size) = make_simple_file();
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            u.reuse_row_group(0, 0).unwrap();
            u.add_row_group(index_row_map_rg(10));
        });
        assert_eq!(index_row_map_of(&first, first_size), None);
    }

    fn dedup_sort_versions_of(file: &[u8], file_size: u64) -> (bool, Vec<i64>) {
        let reader = ParquetMetaReader::from_file_size(file, file_size).unwrap();
        reader.verify_checksum().unwrap();
        let footer = reader.footer();
        let versions = (0..reader.row_group_count() as usize)
            .map(|i| footer.row_group_dedup_sort_version(i).unwrap())
            .collect();
        (footer.has_dedup_sort_version(), versions)
    }

    #[test]
    fn dedup_sort_version_omitted_when_unset() {
        let (bytes, size) = make_simple_file();
        assert_eq!(dedup_sort_versions_of(&bytes, size), (false, vec![-1]));
        let (full, new_size) = index_row_map_apply(&bytes, size, |u| {
            u.add_row_group(index_row_map_rg(10));
        });
        assert_eq!(
            dedup_sort_versions_of(&full, new_size),
            (false, vec![-1, -1])
        );
    }

    #[test]
    fn dedup_sort_version_round_trips_on_create() {
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);
        w.add_column("val", 1, 10, ColumnFlags::new(), 0, 0, 0, 0);
        let mut sorted = index_row_map_rg(100);
        sorted.set_dedup_sort_version(7);
        w.add_row_group(sorted);
        w.add_row_group(index_row_map_rg(200));
        let mut zero = index_row_map_rg(300);
        zero.set_dedup_sort_version(0);
        w.add_row_group(zero);
        w.parquet_footer(4096, 256);
        let (bytes, size) = w.finish().unwrap();
        assert_eq!(dedup_sort_versions_of(&bytes, size), (true, vec![7, -1, 0]));
    }

    #[test]
    fn dedup_sort_version_follows_row_groups_across_updates() {
        let (original, size) = make_simple_file();
        // Replace the only group with a sorted one, keep the old block in front of it.
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            let mut rg = index_row_map_rg(200);
            rg.set_dedup_sort_version(3);
            u.replace_row_group(0, rg).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        assert_eq!(
            dedup_sort_versions_of(&first, first_size),
            (true, vec![3, -1])
        );
        // A later update keeps the committed version on the reused block and makes no claim
        // for a new block that did not set one.
        let (second, second_size) = index_row_map_apply(&first, first_size, |u| {
            u.reuse_row_group(0, 1).unwrap();
            u.reuse_row_group(1, 0).unwrap();
            u.add_row_group(index_row_map_rg(10));
        });
        assert_eq!(
            dedup_sort_versions_of(&second, second_size),
            (true, vec![-1, 3, -1])
        );
        // The earlier snapshot still resolves its own versions.
        assert_eq!(
            dedup_sort_versions_of(&second, first_size),
            (true, vec![3, -1])
        );
        // Replacing the last sorted block drops the section again.
        let (third, third_size) = index_row_map_apply(&second, second_size, |u| {
            u.replace_row_group(1, index_row_map_rg(5)).unwrap();
        });
        assert_eq!(
            dedup_sort_versions_of(&third, third_size),
            (false, vec![-1, -1, -1])
        );
    }

    fn dedup_sort_keys_of(file: &[u8], file_size: u64) -> Vec<Option<(Vec<u8>, Vec<u8>)>> {
        let reader = ParquetMetaReader::from_file_size(file, file_size).unwrap();
        reader.verify_checksum().unwrap();
        (0..reader.row_group_count() as usize)
            .map(|i| {
                reader
                    .row_group_dedup_sort_keys(i)
                    .unwrap()
                    .map(|(first, last)| (first.to_vec(), last.to_vec()))
            })
            .collect()
    }

    #[test]
    fn dedup_sort_keys_follow_row_groups_across_updates() {
        let (original, size) = make_simple_file();
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            let mut rg = index_row_map_rg(200);
            rg.set_dedup_sort_version(3);
            rg.set_dedup_sort_keys(vec![1, 2], vec![3, 4, 5]);
            u.replace_row_group(0, rg).unwrap();
            u.reuse_row_group(1, 0).unwrap();
            let mut tail = index_row_map_rg(10);
            tail.set_dedup_sort_version(3);
            tail.set_dedup_sort_keys(vec![6], vec![7]);
            u.add_row_group(tail);
        });
        assert_eq!(
            dedup_sort_versions_of(&first, first_size),
            (true, vec![3, -1, 3])
        );
        assert_eq!(
            dedup_sort_keys_of(&first, first_size),
            vec![
                Some((vec![1, 2], vec![3, 4, 5])),
                None,
                Some((vec![6], vec![7]))
            ]
        );
        // A reused block keeps its committed keys at its new position.
        let (second, second_size) = index_row_map_apply(&first, first_size, |u| {
            u.reuse_row_group(0, 2).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        assert_eq!(
            dedup_sort_versions_of(&second, second_size),
            (true, vec![3, 3, 3])
        );
        assert_eq!(
            dedup_sort_keys_of(&second, second_size),
            vec![
                Some((vec![6], vec![7])),
                Some((vec![1, 2], vec![3, 4, 5])),
                Some((vec![6], vec![7]))
            ]
        );
        // The index row map after the section still resolves.
        assert!(index_row_map_of(&second, second_size).is_some());
    }

    #[test]
    fn clear_prior_dedup_sort_versions_drops_inherited_claims_and_keys() {
        let (original, size) = make_simple_file();
        let (first, first_size) = index_row_map_apply(&original, size, |u| {
            let mut rg0 = index_row_map_rg(200);
            rg0.set_dedup_sort_version(7);
            rg0.set_dedup_sort_keys(vec![1, 2], vec![3, 4]);
            u.replace_row_group(0, rg0).unwrap();
            let mut rg1 = index_row_map_rg(100);
            rg1.set_dedup_sort_version(7);
            rg1.set_dedup_sort_keys(vec![5, 6], vec![7, 8]);
            u.add_row_group(rg1);
        });
        assert_eq!(
            dedup_sort_versions_of(&first, first_size),
            (true, vec![7, 7])
        );
        assert_eq!(
            dedup_sort_keys_of(&first, first_size),
            vec![
                Some((vec![1, 2], vec![3, 4])),
                Some((vec![5, 6], vec![7, 8])),
            ]
        );

        // Footer-only update keeping claims vs clearing them: clearing omits the dedup section
        // and the scratchpad bit when no user scratchpad entries exist, shrinking the footer.
        let mut kept_updater = ParquetMetaUpdateWriter::new(&first, first_size).unwrap();
        kept_updater.parquet_footer(2048, 128);
        let (kept_append, _) = kept_updater.finish().unwrap();

        let mut cleared_updater = ParquetMetaUpdateWriter::new(&first, first_size).unwrap();
        cleared_updater.parquet_footer(2048, 128);
        cleared_updater.clear_prior_dedup_sort_versions();
        let (cleared_append, cleared_size) = cleared_updater.finish().unwrap();
        assert!(
            cleared_append.len() < kept_append.len(),
            "clearing dedup sort claims should shrink the appended footer ({} vs {})",
            cleared_append.len(),
            kept_append.len()
        );
        let mut cleared_full = first.clone();
        cleared_full.extend_from_slice(&cleared_append);
        assert_eq!(
            dedup_sort_versions_of(&cleared_full, cleared_size),
            (false, vec![-1, -1])
        );
        assert_eq!(
            dedup_sort_keys_of(&cleared_full, cleared_size),
            vec![None, None]
        );
        let cleared_reader =
            ParquetMetaReader::from_file_size(&cleared_full, cleared_size).unwrap();
        assert!(!cleared_reader.footer().feature_flags().has_scratchpad());
        // Earlier snapshot still resolves its original claims.
        assert_eq!(
            dedup_sort_versions_of(&cleared_full, first_size),
            (true, vec![7, 7])
        );

        // Clearing prior claims while appending a new sorted row group preserves only the new RG.
        let (mixed, mixed_size) = index_row_map_apply(&first, first_size, |u| {
            u.clear_prior_dedup_sort_versions();
            let mut rg2 = index_row_map_rg(50);
            rg2.set_dedup_sort_version(42);
            rg2.set_dedup_sort_keys(vec![9], vec![10]);
            u.add_row_group(rg2);
        });
        assert_eq!(
            dedup_sort_versions_of(&mixed, mixed_size),
            (true, vec![-1, -1, 42])
        );
        assert_eq!(
            dedup_sort_keys_of(&mixed, mixed_size),
            vec![None, None, Some((vec![9], vec![10]))]
        );
    }

    #[test]
    fn dedup_sort_keys_not_repeated_on_in_place_update() {
        use crate::types::{DEDUP_SORT_SCRATCHPAD_HEADER_SIZE, MAX_DEDUP_SORT_KEY_BYTES};

        let rg_count = 50usize;
        let key_len = MAX_DEDUP_SORT_KEY_BYTES;
        let mut w = ParquetMetaWriter::new();
        w.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);
        w.add_column("k", 1, 26, ColumnFlags::new(), 0, 0, 0, 0);
        w.designated_timestamp(0);
        w.parquet_footer(1024, 128);
        for i in 0..rg_count {
            let mut rg = RowGroupBlockBuilder::new(2);
            rg.set_num_rows(4096);
            rg.set_dedup_sort_version(5);
            rg.set_dedup_sort_keys(
                vec![i as u8; key_len],
                vec![(i as u8).wrapping_add(1); key_len],
            );
            w.add_row_group(rg);
        }
        let (first, first_size) = w.finish().unwrap();

        // Append a new snapshot that reuses all 50 row groups (footer-only update).
        let mut updater = ParquetMetaUpdateWriter::new(&first, first_size).unwrap();
        updater.parquet_footer(2048, 128);
        let (append_bytes, second_size) = updater.finish().unwrap();

        // Fixed footer size: 40 (fixed) + 4*50 (rg offsets) + 24 (scratchpad header + dedup binding)
        // + 12*50 (dedup offsets+versions) + 8 (crc+trailer) = 872 B.
        // Keys (50 * 2 * 4096 = 409,600 B) must NOT be repeated.
        assert_eq!(
            append_bytes.len(),
            40 + 4 * rg_count + 4 + 8 + DEDUP_SORT_SCRATCHPAD_HEADER_SIZE + 12 * rg_count + 8
        );

        let mut second = first.clone();
        second.extend_from_slice(&append_bytes);
        second[HEADER_PARQUET_META_FILE_SIZE_OFF..HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&second_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&second, second_size).unwrap();
        reader.verify_checksum().unwrap();
        for i in 0..rg_count {
            assert_eq!(reader.footer().row_group_dedup_sort_version(i).unwrap(), 5);
            let (f, l) = reader.row_group_dedup_sort_keys(i).unwrap().unwrap();
            assert_eq!(f.len(), key_len);
            assert_eq!(l.len(), key_len);
            assert!(f.iter().all(|&b| b == i as u8));
            assert!(l.iter().all(|&b| b == (i as u8).wrapping_add(1)));
        }
        // Prior MVCC snapshot still resolves cleanly.
        let prev = ParquetMetaReader::from_file_size(&second, first_size).unwrap();
        prev.verify_checksum().unwrap();
        assert_eq!(
            prev.row_group_dedup_sort_keys(0).unwrap(),
            reader.row_group_dedup_sort_keys(0).unwrap()
        );
    }

    #[test]
    fn dedup_sort_keys_capped_at_max_bytes() {
        use crate::types::MAX_DEDUP_SORT_KEY_BYTES;

        let mut w = ParquetMetaWriter::new();
        w.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);

        let mut at_limit = RowGroupBlockBuilder::new(1);
        at_limit.set_num_rows(10);
        at_limit.set_dedup_sort_version(7);
        at_limit.set_dedup_sort_keys(
            vec![0x11; MAX_DEDUP_SORT_KEY_BYTES],
            vec![0x22; MAX_DEDUP_SORT_KEY_BYTES],
        );
        w.add_row_group(at_limit);

        let mut over_limit = RowGroupBlockBuilder::new(1);
        over_limit.set_num_rows(10);
        over_limit.set_dedup_sort_version(7);
        over_limit.set_dedup_sort_keys(vec![0x33; MAX_DEDUP_SORT_KEY_BYTES + 1], vec![0x44; 4]);
        w.add_row_group(over_limit);

        let (bytes, size) = w.finish().unwrap();
        let reader = ParquetMetaReader::from_file_size(&bytes, size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.footer().row_group_dedup_sort_version(0).unwrap(), 7);
        assert_eq!(reader.footer().row_group_dedup_sort_version(1).unwrap(), 7);
        assert_eq!(
            reader.row_group_dedup_sort_keys(0).unwrap(),
            Some((
                &vec![0x11; MAX_DEDUP_SORT_KEY_BYTES][..],
                &vec![0x22; MAX_DEDUP_SORT_KEY_BYTES][..]
            ))
        );
        assert_eq!(reader.row_group_dedup_sort_keys(1).unwrap(), None);
    }

    #[test]
    fn dedup_sort_keys_coexist_with_out_of_line_stats_and_bloom() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("a", 0, 26, ColumnFlags::new(), 0, 0, 0, 0);

        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(50);
        rg.add_out_of_line_stat(0, true, b"min_varchar_value_12345")
            .unwrap();
        rg.add_out_of_line_stat(0, false, b"max_varchar_value_99999")
            .unwrap();
        rg.add_bloom_filter(0, &[0xAB_u8; 32]).unwrap();
        rg.set_dedup_sort_version(11);
        rg.set_dedup_sort_keys(b"first_key".to_vec(), b"last_key".to_vec());
        w.add_row_group(rg);

        let (bytes, size) = w.finish().unwrap();
        let reader = ParquetMetaReader::from_file_size(&bytes, size).unwrap();
        reader.verify_checksum().unwrap();

        let block = reader.row_group(0).unwrap();
        let chunk = block.column_chunk(0).unwrap();
        let ool = block.out_of_line_region();
        let min_off = (chunk.min_stat >> 16) as usize;
        let min_len = (chunk.min_stat & 0xFFFF) as usize;
        assert_eq!(&ool[min_off..min_off + min_len], b"min_varchar_value_12345");

        let bf_off = reader.bloom_filter_offset_in_pm(0, 0).unwrap() as usize;
        let bf_len = i32::from_le_bytes(bytes[bf_off..bf_off + 4].try_into().unwrap()) as usize;
        assert_eq!(&bytes[bf_off + 4..bf_off + 4 + bf_len], &[0xAB_u8; 32]);

        assert_eq!(reader.footer().row_group_dedup_sort_version(0).unwrap(), 11);
        assert_eq!(
            reader.row_group_dedup_sort_keys(0).unwrap(),
            Some((&b"first_key"[..], &b"last_key"[..]))
        );
    }

    #[test]
    fn dedup_sort_version_and_index_row_map_share_a_footer() {
        let (original, size) = make_simple_file();
        let (full, new_size) = index_row_map_apply(&original, size, |u| {
            let mut rg = index_row_map_rg(200);
            rg.set_dedup_sort_version(9);
            u.replace_row_group(0, rg).unwrap();
            u.reuse_row_group(1, 0).unwrap();
        });
        assert_eq!(
            index_row_map_of(&full, new_size),
            Some((1200, vec![1000, 0]))
        );
        assert_eq!(dedup_sort_versions_of(&full, new_size), (true, vec![9, -1]));
    }

    #[test]
    fn index_row_map_reuse_rejects_out_of_range() {
        let (original, size) = make_simple_file();
        let mut updater = ParquetMetaUpdateWriter::new(&original, size).unwrap();
        assert!(updater.reuse_row_group(0, 1).is_err());
        assert!(updater.reuse_row_group(2, 0).is_err());
    }

    #[test]
    fn update_append_row_group() {
        let (original, existing_parquet_meta_file_size) = make_simple_file();

        let mut updater =
            ParquetMetaUpdateWriter::new(&original, existing_parquet_meta_file_size).unwrap();

        let mut rg = RowGroupBlockBuilder::new(2);
        rg.set_num_rows(500);
        let mut c = ColumnChunkRaw::zeroed();
        c.codec = Codec::Zstd as u8;
        c.num_values = 500;
        rg.set_column_chunk(0, c).unwrap();
        updater.add_row_group(rg);
        updater.parquet_footer(8192, 512);

        let (append_bytes, new_parquet_meta_file_size) = updater.finish().unwrap();

        // Construct the full updated file and patch the header's parquet_meta_file_size
        // to publish the new snapshot — mirrors what the Java writer does.
        let mut full = original.to_vec();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_parquet_meta_file_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_parquet_meta_file_size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.row_group_count(), 2);
        assert_eq!(reader.parquet_footer_offset(), 8192);

        // Original row group still accessible.
        let rg0 = reader.row_group(0).unwrap();
        assert_eq!(rg0.num_rows(), 1000);

        // New row group.
        let rg1 = reader.row_group(1).unwrap();
        assert_eq!(rg1.num_rows(), 500);
        assert_eq!(rg1.column_chunk(0).unwrap().codec().unwrap(), Codec::Zstd);
    }

    #[test]
    fn update_appends_past_dead_footer() {
        // Committed snapshot: 1 row group, size s0 (the parse anchor).
        let (committed, s0) = make_simple_file();

        // Crash window: a prior update appended a footer at [s0, s1) and
        // published the header at s1, then crashed before its `_txn` commit. The
        // committed head stays s0 (the dead footer never matched `_txn`); the
        // header (the append base) is the dirty-ahead s1.
        let dead = {
            let mut u = ParquetMetaUpdateWriter::new(&committed, s0).unwrap();
            let mut rg = RowGroupBlockBuilder::new(2);
            rg.set_num_rows(111);
            let mut c = ColumnChunkRaw::zeroed();
            c.codec = Codec::Zstd as u8;
            c.num_values = 111;
            rg.set_column_chunk(0, c).unwrap();
            u.add_row_group(rg);
            u.parquet_footer(8192, 512);
            u.finish().unwrap().0
        };
        let mut physical_after_fail = committed.clone();
        physical_after_fail.extend_from_slice(&dead);
        let s1 = physical_after_fail.len() as u64;
        assert!(s1 > s0, "dead footer must extend the physical file");

        // Next successful in-place update: parse the committed head (s0), append
        // PAST the dead footer at the append base (the dirty-ahead header, s1).
        let mut updater = ParquetMetaUpdateWriter::new(&physical_after_fail, s0).unwrap();
        let mut rg = RowGroupBlockBuilder::new(2);
        rg.set_num_rows(222);
        let mut c = ColumnChunkRaw::zeroed();
        c.codec = Codec::Snappy as u8;
        c.num_values = 222;
        rg.set_column_chunk(0, c).unwrap();
        updater.add_row_group(rg);
        updater.parquet_footer(9000, 256);
        let (append_bytes, s2) = updater.finish_appending_at(s1).unwrap();

        // The new bytes land at the append base (s1), not the committed head.
        assert_eq!(s2, s1 + append_bytes.len() as u64);

        let mut full = physical_after_fail.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&s2.to_le_bytes());

        // The writer appended only past s1: every committed and dead byte
        // (besides the header's patched size field at offset 0) is untouched.
        assert_eq!(
            &full[8..s1 as usize],
            &physical_after_fail[8..s1 as usize],
            "committed + dead region must be byte-identical (writer only appends)"
        );
        assert_eq!(
            &full[s0 as usize..s1 as usize],
            &dead[..],
            "the orphaned dead footer must be left untouched"
        );

        // A reader resolving the new committed size validates the cumulative
        // CRC -- which now spans the dead region -- and sees the committed row
        // group plus the new one.
        let reader = ParquetMetaReader::from_file_size(&full, s2).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.row_group_count(), 2);
        // The new footer chains onto the committed head, orphaning the dead
        // footer out of the MVCC chain.
        assert_eq!(reader.prev_parquet_meta_file_size(), s0);
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 1000); // reused committed RG
        assert_eq!(reader.row_group(1).unwrap().num_rows(), 222); // new RG past the dead footer

        // The committed snapshot still resolves independently at s0.
        let old = ParquetMetaReader::from_file_size(&committed, s0).unwrap();
        assert_eq!(old.row_group_count(), 1);
        old.verify_checksum().unwrap();
    }

    #[test]
    fn update_replace_row_group() {
        // Build a file with 2 row groups.
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);

        let mut rg0 = RowGroupBlockBuilder::new(1);
        rg0.set_num_rows(100);
        w.add_row_group(rg0);

        let mut rg1 = RowGroupBlockBuilder::new(1);
        rg1.set_num_rows(200);
        w.add_row_group(rg1);

        let (original, existing_parquet_meta_file_size) = w.finish().unwrap();

        // Replace row group 1.
        let mut updater =
            ParquetMetaUpdateWriter::new(&original, existing_parquet_meta_file_size).unwrap();
        let mut new_rg1 = RowGroupBlockBuilder::new(1);
        new_rg1.set_num_rows(999);
        updater.replace_row_group(1, new_rg1).unwrap();

        let (append_bytes, new_parquet_meta_file_size) = updater.finish().unwrap();

        let mut full = original.to_vec();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_parquet_meta_file_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_parquet_meta_file_size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.row_group_count(), 2);

        // Row group 0 unchanged.
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 100);
        // Row group 1 replaced.
        assert_eq!(reader.row_group(1).unwrap().num_rows(), 999);
    }

    #[test]
    fn replace_row_group_out_of_range() {
        let (original, existing_parquet_meta_file_size) = make_simple_file();
        let mut updater =
            ParquetMetaUpdateWriter::new(&original, existing_parquet_meta_file_size).unwrap();
        let rg = RowGroupBlockBuilder::new(2);
        // Only 1 row group exists (index 0), so index 5 is out of range.
        assert!(updater.replace_row_group(5, rg).is_err());
    }

    #[test]
    fn update_replace_row_group_with_bloom_filters() {
        // Build a file with 3 row groups, each with a distinct bloom filter on column 0.
        let mut w = ParquetMetaWriter::new();
        w.add_column("a", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);

        let bf0 = vec![0xAA_u8; 64];
        let bf1 = vec![0xBB_u8; 64];
        let bf2 = vec![0xCC_u8; 64];

        let mut rg0 = RowGroupBlockBuilder::new(1);
        rg0.set_num_rows(100);
        rg0.add_bloom_filter(0, &bf0).unwrap();
        w.add_row_group(rg0);

        let mut rg1 = RowGroupBlockBuilder::new(1);
        rg1.set_num_rows(200);
        rg1.add_bloom_filter(0, &bf1).unwrap();
        w.add_row_group(rg1);

        let mut rg2 = RowGroupBlockBuilder::new(1);
        rg2.set_num_rows(300);
        rg2.add_bloom_filter(0, &bf2).unwrap();
        w.add_row_group(rg2);

        let (original, existing_parquet_meta_file_size) = w.finish().unwrap();

        // Replace row group 1 with a new bloom filter.
        let bf_new = vec![0xDD_u8; 64];
        let mut updater =
            ParquetMetaUpdateWriter::new(&original, existing_parquet_meta_file_size).unwrap();
        let mut new_rg1 = RowGroupBlockBuilder::new(1);
        new_rg1.set_num_rows(999);
        new_rg1.add_bloom_filter(0, &bf_new).unwrap();
        updater.replace_row_group(1, new_rg1).unwrap();

        let (append_bytes, new_parquet_meta_file_size) = updater.finish().unwrap();

        let mut full = original.to_vec();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_parquet_meta_file_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_parquet_meta_file_size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.row_group_count(), 3);

        // Verify bloom filter data for each row group.
        for rg_idx in 0..3 {
            let off = reader.bloom_filter_offset_in_pm(rg_idx, 0).unwrap();
            assert_ne!(off, 0, "RG{rg_idx} bloom offset should not be absent");
            let bf_data = &full[off as usize..];
            let bf_len = i32::from_le_bytes(bf_data[..4].try_into().unwrap()) as usize;
            assert_eq!(bf_len, 64);

            let expected = match rg_idx {
                0 => &bf0,
                1 => &bf_new,
                2 => &bf2,
                _ => unreachable!(),
            };
            assert_eq!(
                &bf_data[4..4 + bf_len],
                expected.as_slice(),
                "RG{rg_idx} bloom filter data mismatch"
            );
        }
    }

    /// Commits `append_bytes` onto `original` by patching the header size.
    fn commit_update(original: &[u8], append_bytes: &[u8], new_size: u64) -> Vec<u8> {
        let mut full = original.to_vec();
        full.extend_from_slice(append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());
        full
    }

    #[test]
    fn set_row_groups_moves_inlined_bloom_with_existing_group() {
        // Three committed groups, each with a distinct inlined bloom filter.
        let blooms = [vec![0xAA_u8; 64], vec![0xBB_u8; 64], vec![0xCC_u8; 64]];
        let mut w = ParquetMetaWriter::new();
        w.add_column("a", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        for (i, bf) in blooms.iter().enumerate() {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(100 * (i as u64 + 1));
            rg.add_bloom_filter(0, bf).unwrap();
            w.add_row_group(rg);
        }
        let (original, original_size) = w.finish().unwrap();

        // Final: [new, rg0, rg2, rg1]. rg1 and rg2 swap positions; rg0 shifts.
        let bf_new = vec![0xDD_u8; 64];
        let mut new_rg = RowGroupBlockBuilder::new(1);
        new_rg.set_num_rows(7);
        new_rg.add_bloom_filter(0, &bf_new).unwrap();
        let mut updater = ParquetMetaUpdateWriter::new(&original, original_size).unwrap();
        updater
            .set_row_groups(vec![
                RowGroupSlot::New(new_rg),
                RowGroupSlot::Existing(0),
                RowGroupSlot::Existing(2),
                RowGroupSlot::Existing(1),
            ])
            .unwrap();
        let (append_bytes, new_size) = updater.finish().unwrap();
        let full = commit_update(&original, &append_bytes, new_size);

        let old_reader = ParquetMetaReader::from_file_size(&original, original_size).unwrap();
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.row_group_count(), 4);
        let expected: [(u64, &Vec<u8>); 4] = [
            (7, &bf_new),
            (100, &blooms[0]),
            (300, &blooms[2]),
            (200, &blooms[1]),
        ];
        for (rg_idx, (rows, bf)) in expected.iter().enumerate() {
            assert_eq!(reader.row_group(rg_idx).unwrap().num_rows(), *rows);
            let off = reader.bloom_filter_offset_in_pm(rg_idx, 0).unwrap() as usize;
            assert_ne!(off, 0, "rg {rg_idx} lost its bloom filter");
            let len = i32::from_le_bytes(full[off..off + 4].try_into().unwrap()) as usize;
            assert_eq!(&full[off + 4..off + 4 + len], bf.as_slice(), "rg {rg_idx}");
        }
        // Existing groups reuse their committed block and bloom bytes: nothing
        // is rewritten for them, so their offsets equal the committed ones.
        for (rg_idx, orig_idx) in [(1, 0), (2, 2), (3, 1)] {
            assert_eq!(
                reader.bloom_filter_offset_in_pm(rg_idx, 0).unwrap(),
                old_reader.bloom_filter_offset_in_pm(orig_idx, 0).unwrap()
            );
        }
        // MVCC: the old footer still resolves to the old layout.
        let old_view = ParquetMetaReader::from_file_size(&full, original_size).unwrap();
        assert_eq!(old_view.row_group_count(), 3);
        assert_eq!(old_view.row_group(1).unwrap().num_rows(), 200);
    }

    #[test]
    fn set_row_groups_moves_external_bloom_with_existing_group() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("a", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.set_bloom_filters_external(true);
        for i in 0..2u64 {
            let mut rg = RowGroupBlockBuilder::new(1);
            rg.set_num_rows(10 + i);
            rg.add_external_bloom_filter(0, 1000 * (i + 1), 32 + i)
                .unwrap();
            w.add_row_group(rg);
        }
        let (original, original_size) = w.finish().unwrap();

        let mut new_rg = RowGroupBlockBuilder::new(1);
        new_rg.set_num_rows(5);
        new_rg.add_external_bloom_filter(0, 9000, 64).unwrap();
        let mut updater = ParquetMetaUpdateWriter::new(&original, original_size).unwrap();
        updater
            .set_row_groups(vec![
                RowGroupSlot::Existing(1),
                RowGroupSlot::New(new_rg),
                RowGroupSlot::Existing(0),
            ])
            .unwrap();
        let (append_bytes, new_size) = updater.finish().unwrap();
        let full = commit_update(&original, &append_bytes, new_size);

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        reader.verify_checksum().unwrap();
        assert_eq!(reader.bloom_filter_parquet_ref(0, 0).unwrap(), (2000, 33));
        assert_eq!(reader.bloom_filter_parquet_ref(1, 0).unwrap(), (9000, 64));
        assert_eq!(reader.bloom_filter_parquet_ref(2, 0).unwrap(), (1000, 32));
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 11);
        assert_eq!(reader.row_group(2).unwrap().num_rows(), 10);
    }

    #[test]
    fn set_row_groups_rejects_bad_existing_index() {
        let (original, original_size) = make_simple_file();
        let mut updater = ParquetMetaUpdateWriter::new(&original, original_size).unwrap();

        let err = updater
            .set_row_groups(vec![RowGroupSlot::Existing(1)])
            .err()
            .unwrap();
        assert!(err.to_string().contains("out of range"), "{err}");

        let err = updater
            .set_row_groups(vec![RowGroupSlot::Existing(0), RowGroupSlot::Existing(0)])
            .err()
            .unwrap();
        assert!(err.to_string().contains("more than once"), "{err}");

        // A rejected call leaves the entry list unchanged.
        let (append_bytes, new_size) = updater.finish().unwrap();
        let full = commit_update(&original, &append_bytes, new_size);
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.row_group_count(), 1);
        assert_eq!(reader.row_group(0).unwrap().num_rows(), 1000);
    }

    #[test]
    fn default_creates_same_as_new() {
        let mut w = ParquetMetaWriter::default();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();
        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert_eq!(reader.column_count(), 1);
        assert_eq!(reader.designated_timestamp(), None);
    }

    fn make_file_with_seq_txn(seq_txn: SeqTxn) -> (Vec<u8>, u64) {
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column(
            "ts",
            0,
            8,
            ColumnFlags::new().with_repetition(FieldRepetition::Required),
            0,
            0,
            0,
            0,
        );
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(1);
        w.add_row_group(rg);
        w.parquet_footer(4096, 256);
        w.seq_txn(seq_txn);
        w.finish().unwrap()
    }

    #[test]
    fn writer_round_trips_seq_txn() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.seq_txn(SeqTxn::new(123));
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(reader.footer_feature_flags().has_seq_txn());
        assert_eq!(reader.seq_txn(), Some(SeqTxn::new(123)));
    }

    #[test]
    fn writer_seq_txn_default_omitted() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(!reader.footer_feature_flags().has_seq_txn());
        assert_eq!(reader.seq_txn(), None);
    }

    #[test]
    fn update_writer_records_or_inherits_written_by_questdb() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.written_by_questdb(true);
        let (original, existing_size) = w.finish().unwrap();
        let reader = ParquetMetaReader::from_file_size(&original, existing_size).unwrap();
        assert!(reader.footer_feature_flags().is_written_by_questdb());

        for (value, expected) in [(None, true), (Some(false), false), (Some(true), true)] {
            let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
            updater.inherit_seq_txn();
            if let Some(value) = value {
                updater.written_by_questdb(value);
            }
            let (append_bytes, new_size) = updater.finish().unwrap();
            let mut full = original.clone();
            full.extend_from_slice(&append_bytes);
            full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
                ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
                .copy_from_slice(&new_size.to_le_bytes());
            let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
            assert_eq!(
                expected,
                reader.footer_feature_flags().is_written_by_questdb()
            );
        }
    }

    #[test]
    fn update_writer_carries_seq_txn() {
        let (original, existing_size) = make_file_with_seq_txn(SeqTxn::new(1));

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.seq_txn(SeqTxn::new(2));
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.seq_txn(), Some(SeqTxn::new(2)));
    }

    #[test]
    fn update_writer_inherits_seq_txn_when_unset() {
        // Release-only: the inherit-from-prior fallback. Debug builds hit
        // the debug_assert! covered by the test below.
        if cfg!(debug_assertions) {
            return;
        }
        let (original, existing_size) = make_file_with_seq_txn(SeqTxn::new(5));

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.seq_txn(), Some(SeqTxn::new(5)));
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "seq_txn not set")]
    fn update_writer_debug_asserts_when_unset_and_prior_present() {
        let (original, existing_size) = make_file_with_seq_txn(SeqTxn::new(5));
        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let _ = updater.finish();
    }

    #[test]
    fn update_writer_inherits_seq_txn_when_opt_in_set() {
        // Callers that legitimately keep the prior seq_txn (e.g. a
        // scratchpad-only patch) call .inherit_seq_txn() to silence
        // the debug_assert while still landing the prior value on the
        // new footer.
        let (original, existing_size) = make_file_with_seq_txn(SeqTxn::new(11));

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.inherit_seq_txn();
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.seq_txn(), Some(SeqTxn::new(11)));
    }

    #[test]
    fn update_writer_inherit_seq_txn_on_empty_prior_lands_unset() {
        // No prior seq_txn -> inherit opt-in is a no-op; the new
        // footer omits the seq_txn section just as it would without
        // the opt-in.
        let (original, existing_size) = make_simple_file();
        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.inherit_seq_txn();
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.seq_txn(), None);
    }

    fn make_file_with_scratchpad(entries: Vec<(u32, Vec<u8>)>) -> (Vec<u8>, u64) {
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column(
            "ts",
            0,
            8,
            ColumnFlags::new().with_repetition(FieldRepetition::Required),
            0,
            0,
            0,
            0,
        );
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(1);
        w.add_row_group(rg);
        w.parquet_footer(4096, 256);
        w.seq_txn(SeqTxn::new(1));
        w.set_scratchpad_entries(entries);
        w.finish().unwrap()
    }

    #[test]
    fn writer_round_trips_scratchpad() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.set_scratchpad_entries(vec![(0xDEAD_BEEF, b"hello".to_vec())]);
        let (bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert_eq!(reader.scratchpad_entry(0xDEAD_BEEF), Some(&b"hello"[..]));
    }

    #[test]
    fn finish_rejects_oversized_scratchpad_instead_of_writing_unreadable_footer() {
        // A scratchpad past MAX_SCRATCHPAD_SIZE would serialize a footer this crate's
        // reader then refuses to open. finish() must reject it up front (release builds
        // have no debug_assert), returning the same error the reader would raise --
        // never emitting the unreadable footer. Payload = 4 + 8 + MAX = MAX + 12 > MAX.
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.set_scratchpad_entries(vec![(0, vec![0u8; crate::types::MAX_SCRATCHPAD_SIZE])]);
        let err = w
            .finish()
            .expect_err("finish must reject an oversized scratchpad");
        assert_eq!(err.kind, ParquetMetaErrorKind::InvalidValue);
    }

    #[test]
    fn update_writer_carries_explicit_scratchpad() {
        let (original, existing_size) = make_file_with_scratchpad(vec![(1, b"first".to_vec())]);

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.seq_txn(SeqTxn::new(2));
        updater.set_scratchpad_entries(vec![(1, b"second".to_vec())]);
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.scratchpad_entry(1), Some(&b"second"[..]));
    }

    #[test]
    fn update_writer_inherits_scratchpad_silently_when_unset() {
        let (original, existing_size) =
            make_file_with_scratchpad(vec![(9, b"inherit-me".to_vec())]);

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        // Set only seq_txn to avoid its own debug_assert; leave scratchpad
        // untouched — silent inherit is the intended behavior.
        updater.seq_txn(SeqTxn::new(2));
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(reader.scratchpad_entry(9), Some(&b"inherit-me"[..]));
    }

    #[test]
    fn update_writer_clears_scratchpad_when_set_to_empty() {
        let (original, existing_size) =
            make_file_with_scratchpad(vec![(5, b"will-vanish".to_vec())]);
        let original_parquet_size = 4096u64 + 256 + 8;

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.seq_txn(SeqTxn::new(2));
        updater.set_scratchpad_entries(vec![]);
        updater.parquet_footer(8192, 256);
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(7);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let latest = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(latest.scratchpad_entry(5), None);
        assert!(!latest.footer_feature_flags().has_scratchpad());

        // Old footer still has the entry via MVCC chain walk.
        let (_offset, prior_footer) =
            ParquetMetaReader::find_footer_for_parquet_size(&full, new_size, original_parquet_size)
                .unwrap();
        assert_eq!(prior_footer.scratchpad_entry(5), Some(&b"will-vanish"[..]));
    }

    #[test]
    fn update_writer_scratchpad_independent_per_footer() {
        let (original, existing_size) = make_file_with_scratchpad(vec![(1, b"A".to_vec())]);
        let original_parquet_size = 4096u64 + 256 + 8;

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.seq_txn(SeqTxn::new(2));
        updater.set_scratchpad_entries(vec![(1, b"B".to_vec())]);
        updater.parquet_footer(8192, 256);
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(3);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let latest = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(latest.scratchpad_entry(1), Some(&b"B"[..]));

        let (_offset, prior_footer) =
            ParquetMetaReader::find_footer_for_parquet_size(&full, new_size, original_parquet_size)
                .unwrap();
        assert_eq!(prior_footer.scratchpad_entry(1), Some(&b"A"[..]));
    }

    #[test]
    fn scratchpad_crc_covers_payload() {
        let mut w = ParquetMetaWriter::new();
        w.add_column("x", 0, 5, ColumnFlags::new(), 0, 0, 0, 0);
        w.set_scratchpad_entries(vec![(0xCAFE, vec![0x11, 0x22, 0x33, 0x44])]);
        let (mut bytes, parquet_meta_file_size) = w.finish().unwrap();

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        reader.verify_checksum().unwrap();

        // The scratchpad's first byte sits at: footer + FOOTER_FIXED_SIZE +
        // 0 row group entries + 0 bloom bytes + 0 seq_txn bytes (unset). The
        // very next 4 bytes are entry_count; flip a content byte.
        let end = parquet_meta_file_size as usize;
        let trailer = &bytes[end - FOOTER_TRAILER_SIZE..end];
        let footer_length = u32::from_le_bytes(trailer.try_into().unwrap()) as u64;
        let footer_off =
            (parquet_meta_file_size - FOOTER_TRAILER_SIZE as u64 - footer_length) as usize;
        let scratchpad_off = footer_off + crate::types::FOOTER_FIXED_SIZE;
        // Skip count(4) + code(4) + length(4) = 12 bytes; corrupt the first content byte.
        bytes[scratchpad_off + 12] ^= 0xFF;

        let reader2 = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(reader2.verify_checksum().is_err());
    }

    #[test]
    fn seq_txn_crc_covers_payload() {
        let (mut bytes, parquet_meta_file_size) = make_file_with_seq_txn(SeqTxn::new(0x1122_3344));

        let reader = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        reader.verify_checksum().unwrap();

        // seq_txn is the first footer-flag section (bit 0), so it sits right
        // after FOOTER_FIXED_SIZE + the row group entries + 0 bloom bytes.
        // make_file_with_seq_txn adds one row group, so account for it.
        let end = parquet_meta_file_size as usize;
        let trailer = &bytes[end - FOOTER_TRAILER_SIZE..end];
        let footer_length = u32::from_le_bytes(trailer.try_into().unwrap()) as u64;
        let footer_off =
            (parquet_meta_file_size - FOOTER_TRAILER_SIZE as u64 - footer_length) as usize;
        let seq_txn_off =
            footer_off + crate::types::FOOTER_FIXED_SIZE + crate::types::ROW_GROUP_ENTRY_SIZE;
        // The seq_txn payload is an i64 (8 bytes); corrupt one of them.
        bytes[seq_txn_off] ^= 0xFF;

        let reader2 = ParquetMetaReader::from_file_size(&bytes, parquet_meta_file_size).unwrap();
        assert!(reader2.verify_checksum().is_err());
    }

    #[test]
    fn update_writer_seq_txn_independent_per_footer() {
        // Old footers must keep their own seq_txn after a new append.
        let (original, existing_size) = make_file_with_seq_txn(SeqTxn::new(10));
        let original_parquet_size = 4096u64 + 256 + 8;

        let mut updater = ParquetMetaUpdateWriter::new(&original, existing_size).unwrap();
        updater.seq_txn(SeqTxn::new(20));
        updater.parquet_footer(8192, 256);
        let mut rg = RowGroupBlockBuilder::new(1);
        rg.set_num_rows(3);
        updater.add_row_group(rg);
        let (append_bytes, new_size) = updater.finish().unwrap();

        let mut full = original.clone();
        full.extend_from_slice(&append_bytes);
        full[super::HEADER_PARQUET_META_FILE_SIZE_OFF
            ..super::HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());

        let latest = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        assert_eq!(latest.seq_txn(), Some(SeqTxn::new(20)));

        let (_offset, prior_footer) =
            ParquetMetaReader::find_footer_for_parquet_size(&full, new_size, original_parquet_size)
                .unwrap();
        assert_eq!(prior_footer.seq_txn(), Some(SeqTxn::new(10)));
    }

    /// Columns: `ts`, `a` flagged ASCII, `b` not flagged; `row_groups` row groups.
    fn make_ascii_file(row_groups: usize, is_a_ascii: bool) -> (Vec<u8>, u64) {
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);
        let a_flags = if is_a_ascii {
            ColumnFlags::new().with_ascii()
        } else {
            ColumnFlags::new()
        };
        w.add_column("a", 1, 26, a_flags, 0, 0, 0, 0);
        w.add_column("b", 2, 26, ColumnFlags::new(), 0, 0, 0, 0);
        for _ in 0..row_groups {
            w.add_row_group(make_ascii_row_group(false));
        }
        w.parquet_footer(4096, 256);
        w.finish().unwrap()
    }

    fn make_ascii_row_group(is_a_ascii: bool) -> RowGroupBlockBuilder {
        let mut rg = RowGroupBlockBuilder::new(3);
        rg.set_num_rows(10);
        for col in 0..3 {
            let mut chunk = ColumnChunkRaw::zeroed();
            chunk.num_values = 10;
            rg.set_column_chunk(col, chunk).unwrap();
        }
        if is_a_ascii {
            rg.set_column_chunk_ascii(1).unwrap();
        }
        rg
    }

    /// Appends the footer `update` prepares and publishes it, as the Java writer does.
    fn append_footer(
        original: &[u8],
        size: u64,
        update: impl FnOnce(&mut ParquetMetaUpdateWriter),
    ) -> (Vec<u8>, u64) {
        let mut updater = ParquetMetaUpdateWriter::new(original, size).unwrap();
        update(&mut updater);
        let (append_bytes, new_size) = updater.finish().unwrap();
        let mut full = original[..size as usize].to_vec();
        full.extend_from_slice(&append_bytes);
        full[HEADER_PARQUET_META_FILE_SIZE_OFF..HEADER_PARQUET_META_FILE_SIZE_OFF + 8]
            .copy_from_slice(&new_size.to_le_bytes());
        let reader = ParquetMetaReader::from_file_size(&full, new_size).unwrap();
        reader.verify_checksum().unwrap();
        (full, new_size)
    }

    fn is_chunk_ascii(reader: &ParquetMetaReader, row_group: usize, column: usize) -> bool {
        let chunk = reader
            .row_group(row_group)
            .unwrap()
            .column_chunk(column)
            .unwrap();
        chunk.flags().is_ascii()
    }

    #[test]
    fn create_flags_only_the_chunks_the_caller_flags() {
        // `a` is flagged in the header, but a header flag describes the whole column and flags
        // no chunk: row group 0 is flagged by its writer, row group 1 is not
        let mut w = ParquetMetaWriter::new();
        w.designated_timestamp(0);
        w.add_column("ts", 0, 8, ColumnFlags::new(), 0, 0, 0, 0);
        w.add_column("a", 1, 26, ColumnFlags::new().with_ascii(), 0, 0, 0, 0);
        w.add_column("b", 2, 26, ColumnFlags::new(), 0, 0, 0, 0);
        w.add_row_group(make_ascii_row_group(true));
        w.add_row_group(make_ascii_row_group(false));
        w.parquet_footer(4096, 256);
        let (bytes, size) = w.finish().unwrap();
        let reader = ParquetMetaReader::from_file_size(&bytes, size).unwrap();
        assert!(reader.is_header_ascii_valid());
        assert!(!reader.footer_feature_flags().has_header_ascii_valid());
        assert!(is_chunk_ascii(&reader, 0, 1));
        assert!(!is_chunk_ascii(&reader, 1, 1));
        for row_group in 0..2 {
            assert!(!is_chunk_ascii(&reader, row_group, 0));
            assert!(!is_chunk_ascii(&reader, row_group, 2));
        }
    }

    #[test]
    fn update_that_keeps_row_groups_inherits_header_ascii_validity() {
        let (original, size) = make_ascii_file(2, true);

        // first footer -> valid, by the bit from now on
        let (second, second_size) = append_footer(&original, size, |updater| {
            updater.parquet_footer(8192, 256);
        });
        let reader = ParquetMetaReader::from_file_size(&second, second_size).unwrap();
        assert!(reader.footer_feature_flags().has_header_ascii_valid());
        assert!(reader.is_header_ascii_valid());

        // a footer with the bit -> valid
        let (third, third_size) = append_footer(&second, second_size, |updater| {
            updater.reuse_row_group(0, 1).unwrap();
            updater.reuse_row_group(1, 0).unwrap();
        });
        let reader = ParquetMetaReader::from_file_size(&third, third_size).unwrap();
        assert!(reader.is_header_ascii_valid());

        // a footer without the bit -> stays unproven
        let (unproven, unproven_size) = append_footer(&third, third_size, |updater| {
            updater.header_ascii_valid(false);
        });
        let reader = ParquetMetaReader::from_file_size(&unproven, unproven_size).unwrap();
        assert!(!reader.footer_feature_flags().has_header_ascii_valid());
        assert!(!reader.is_header_ascii_valid());
        let (last, last_size) = append_footer(&unproven, unproven_size, |updater| {
            updater.parquet_footer(16384, 256);
        });
        let reader = ParquetMetaReader::from_file_size(&last, last_size).unwrap();
        assert!(!reader.is_header_ascii_valid());
    }

    #[test]
    fn update_that_adds_row_group_leaves_header_ascii_unproven_unless_told() {
        let (original, size) = make_ascii_file(1, true);

        let (appended, appended_size) = append_footer(&original, size, |updater| {
            updater.add_row_group(make_ascii_row_group(false));
        });
        let reader = ParquetMetaReader::from_file_size(&appended, appended_size).unwrap();
        assert!(!reader.is_header_ascii_valid());
        // neither block is flagged: the header flag flags no chunk, the added block is not ASCII
        assert!(!is_chunk_ascii(&reader, 0, 1));
        assert!(!is_chunk_ascii(&reader, 1, 1));
        // the snapshot before the update still reads its flags
        let before = ParquetMetaReader::from_file_size(&appended, size).unwrap();
        assert!(before.is_header_ascii_valid());

        let (told, told_size) = append_footer(&original, size, |updater| {
            updater.add_row_group(make_ascii_row_group(true));
            updater.header_ascii_valid(true);
        });
        let reader = ParquetMetaReader::from_file_size(&told, told_size).unwrap();
        assert!(reader.is_header_ascii_valid());
        assert!(is_chunk_ascii(&reader, 1, 1));
    }

    #[test]
    fn update_that_replaces_row_group_leaves_header_ascii_unproven_unless_told() {
        let (original, size) = make_ascii_file(2, true);

        let (replaced, replaced_size) = append_footer(&original, size, |updater| {
            updater
                .replace_row_group(0, make_ascii_row_group(false))
                .unwrap();
        });
        let reader = ParquetMetaReader::from_file_size(&replaced, replaced_size).unwrap();
        assert!(!reader.is_header_ascii_valid());
        // the replacement is not ASCII, and the kept block has no flag of its own
        assert!(!is_chunk_ascii(&reader, 0, 1));
        assert!(!is_chunk_ascii(&reader, 1, 1));

        // an update of the unproven snapshot can prove the flags again
        let (proven, proven_size) = append_footer(&replaced, replaced_size, |updater| {
            updater
                .replace_row_group(0, make_ascii_row_group(true))
                .unwrap();
            updater.header_ascii_valid(true);
        });
        let reader = ParquetMetaReader::from_file_size(&proven, proven_size).unwrap();
        assert!(reader.is_header_ascii_valid());
    }

    #[test]
    fn update_sets_no_bit_when_header_flags_no_column_ascii() {
        let (original, size) = make_ascii_file(1, false);
        let (appended, appended_size) = append_footer(&original, size, |updater| {
            updater.add_row_group(make_ascii_row_group(false));
            updater.header_ascii_valid(true);
        });
        let reader = ParquetMetaReader::from_file_size(&appended, appended_size).unwrap();
        assert_eq!(reader.footer_feature_flags(), FooterFeatureFlags::new());
    }
}
