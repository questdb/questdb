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

//! Where the decode of the column chunks of a row group stands between row windows, which
//! ascend or descend and decode the rows of a range or those a filter keeps. Each window finds
//! its pages in a directory of the chunk's pages, read once from their headers. The dictionary
//! stays decompressed, and so does a page whose rows continue past the window, in the direction
//! of the windows, or which a test on the dictionary read before them. So the header of every page
//! of the row group is parsed once, and the page decompressed once, whatever the number of windows.
//! A kept page is a [`SharedPage`],
//! which the windows whose VarcharSlice values point into it share with the progress.
//!
//! The bytes of a chunk that is read rather than mapped come in rounds: the directory goes as far
//! as the headers that are there, and [`ChunkState::list_missing`] tells what the next round has
//! to read for the rows that a decode wants.

use std::cell::{Cell, RefCell};
use std::ops::Range;
use std::sync::Arc;

use parquet2::compression::Compression;
use parquet2::encoding::Encoding;
use parquet2::page::{DataPageHeader, DataPageHeaderExt};
use parquet2::read::{SlicedDataPage, SlicedPage};

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::simd::word_at;
use crate::parquet::error::{fmt_err, ParquetResult};
use crate::parquet_read::column_chunk::{ByteRange, ColumnChunk};
use crate::parquet_read::decode::{
    copy_page, decompress_page, decompress_sliced_data, decompress_stored,
    decompress_stored_aux_only, decompress_stored_into, page_row_count,
    sliced_data_requires_decompression, sliced_page_row_count,
};
use crate::parquet_read::decode_column::{page_value_bytes, scaled_page_bytes};
use crate::parquet_read::page::{DataPage, DeltaBytesResume, DictPage, PagePosition, StoredPage};
use crate::parquet_read::page_index::ValidatedOffsetIndex;
use crate::parquet_read::row_groups::{varchar_slices_point_into, ParquetColumnIndex};
use qdb_core::col_type::{ColumnType, ColumnTypeTag};

/// The bytes to read where the header of a page starts: they hold all but the header of a page
/// with long statistics, and a disk reads no less.
const HEADER_BYTES: usize = 4096;

/// The progress of each column of one row group, by the index of the column in the file.
#[derive(Default)]
pub struct DecodeProgress {
    chunks: Vec<ChunkProgress>,
    /// Bounded pool of warm `Vec<u8>` page buffers recycled from dropped unique [`SharedPage`]s
    /// across windows and row groups of this driver.
    pub(crate) spare_pages: SharedPagePool,
    generation: u64,
    /// Generation bumped only on explicit full [`Self::forget`] resets, not across per-morsel
    /// [`Self::forget_morsel`] / [`Self::begin`] transitions within the same row group.
    reset_generation: u64,
    is_descending: bool,
    /// Whether a window keeps no page for the next one, see [`Self::keep_no_pages`].
    is_frugal: bool,
    /// Whether the next decode is the last one of its columns, see [`Self::set_last`].
    is_last: bool,
}

impl DecodeProgress {
    pub fn chunk(&mut self, column: ParquetColumnIndex) -> &mut ChunkProgress {
        self.chunk_and_pool(column).0
    }

    /// Returns the per-column progress alongside the driver's shared-page buffer pool as disjoint
    /// borrows.
    pub(crate) fn chunk_and_pool(
        &mut self,
        column: ParquetColumnIndex,
    ) -> (&mut ChunkProgress, &mut SharedPagePool) {
        let column = column.max(0) as usize;
        if self.chunks.len() <= column {
            self.chunks.resize_with(column + 1, ChunkProgress::default);
        }
        let chunk = &mut self.chunks[column];
        chunk.generation = self.generation;
        chunk.is_descending = self.is_descending;
        chunk.is_frugal = self.is_frugal || self.is_last;
        (chunk, &mut self.spare_pages)
    }

    /// Releases `pages`, recycling unique decompressed page buffers into `self.spare_pages` unless
    /// frugal mode is active.
    pub(crate) fn recycle_window_pages(
        &mut self,
        pages: &mut WindowPages,
        allocator: &QdbAllocator,
    ) {
        if self.is_frugal {
            pages.release();
        } else {
            pages.release_into(&mut self.spare_pages, allocator);
        }
    }

    /// Drops all warm spare page buffers and credits their tracked capacity immediately.
    pub fn release_spare_pages(&mut self) {
        self.spare_pages.release();
    }

    #[cfg(test)]
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    pub(crate) fn reset_generation(&self) -> u64 {
        self.reset_generation
    }

    #[cfg(test)]
    pub(crate) fn dict_aux_builds(&self) -> u64 {
        self.chunks.iter().map(|c| c.dict_aux_builds).sum()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn is_descending(&self) -> bool {
        self.is_descending
    }

    /// Forgets where the decodes stand, for windows that ascend, or descend when `is_descending`.
    /// Recycles unique decompressed page buffers from the prior row group into `spare_pages` so
    /// the next row group reuses faulted physical pages without re-allocating.
    pub fn begin(&mut self, is_descending: bool) {
        self.generation = self.generation.wrapping_add(1);
        if self.is_frugal {
            for chunk in self.chunks.iter_mut() {
                chunk.discard();
            }
            self.spare_pages.release();
        } else {
            for chunk in self.chunks.iter_mut() {
                chunk.discard_into(&mut self.spare_pages);
            }
        }
        self.is_descending = is_descending;
        self.is_frugal = false;
    }

    /// Lets go of the kept pages, as [`Self::forget`] does, and keeps none until the windows begin
    /// again: for a query whose memory holds a window but not a page of each column beside it.
    /// Each window then decompresses its pages, one at a time.
    pub fn keep_no_pages(&mut self) {
        self.forget();
        self.is_frugal = true;
    }

    /// Tells whether the decodes that follow are the last ones of their columns in the row group.
    /// Such a decode keeps no page, whichever rows behind its own the page has. So one page after
    /// the other takes the same memory, where a page that stays takes some of its own.
    pub fn set_last(&mut self, is_last: bool) {
        self.is_last = is_last;
    }

    /// The data and dictionary pages the decodes through this progress have decompressed.
    pub fn decompressed_pages(&self) -> u64 {
        self.chunks.iter().map(|c| c.decompressed_pages).sum()
    }

    /// Forgets where the decodes stand and lets go of the pages kept for them (and any pooled
    /// spare buffers), keeping the counter: the next decode of each chunk starts at its first page.
    pub fn forget(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.reset_generation = self.reset_generation.wrapping_add(1);
        for chunk in self.chunks.iter_mut() {
            chunk.discard();
        }
        self.spare_pages.release();
    }

    /// Forgets the per-morsel page directories and kept boundary pages at the end of a morsel,
    /// recycling any unique decompressed page buffers into `spare_pages` so the driver's next
    /// morsel reuses warm faulted pages instead of releasing them to the OS. Under frugal mode,
    /// drops `spare_pages` as [`Self::forget`] does.
    pub fn forget_morsel(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        if self.is_frugal {
            for chunk in self.chunks.iter_mut() {
                chunk.discard();
            }
            self.spare_pages.release();
        } else {
            for chunk in self.chunks.iter_mut() {
                chunk.discard_into(&mut self.spare_pages);
            }
        }
    }

    /// Lets go of the decompressed dictionary and data pages kept for `column`, keeping its
    /// page directory and decompressed-page counter.
    pub fn discard_pages(&mut self, column: ParquetColumnIndex) {
        if let Some(chunk) = usize::try_from(column)
            .ok()
            .and_then(|idx| self.chunks.get_mut(idx))
        {
            if let Some(state) = chunk.state.as_mut() {
                for dict in state.dicts.iter_mut() {
                    dict.shared = None;
                    dict.dict_aux = None;
                    dict.var_dict = None;
                }
                state.release_pages(|_| false);
            }
        }
    }
}

#[derive(Default)]
pub struct ChunkProgress {
    state: Option<ChunkState>,
    decompressed_pages: u64,
    #[cfg(test)]
    dict_aux_builds: u64,
    generation: u64,
    is_descending: bool,
    is_frugal: bool,
}

impl ChunkProgress {
    /// Forgets where the decode of the chunk stands and lets go of its kept pages.
    pub(crate) fn discard(&mut self) {
        self.state = None;
    }

    /// Like [`Self::discard`], recycling any unique kept decompressed page buffers into `pool`.
    pub(crate) fn discard_into(&mut self, pool: &mut SharedPagePool) {
        if let Some(mut state) = self.state.take() {
            for dict in state.dicts.iter_mut() {
                if let Some(page) = dict.shared.take() {
                    pool.park_page_same_allocator(page);
                }
                dict.dict_aux = None;
                dict.var_dict = None;
            }
            for at in std::mem::take(&mut state.kept) {
                if let Some(page) = state.pages[at].shared.take() {
                    pool.park_page_same_allocator(page);
                }
            }
        }
    }

    /// Begins the decode of a window of `chunk`: it resumes with the directory of the chunk's
    /// pages and the pages kept, unless the previous decode through the progress read another
    /// chunk, row group or type. The directory, in memory of `allocator`, then goes as far as
    /// the bytes of the chunk that are there; a page whose header does not count its rows
    /// decompresses into `buffer` to count them.
    #[cfg(test)]
    pub(crate) fn begin(
        &mut self,
        chunk: &ColumnChunk,
        row_group: usize,
        column_type: ColumnType,
        allocator: &QdbAllocator,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) -> ParquetResult<ProgressParts<'_>> {
        self.begin_with_offset_index(
            chunk,
            row_group,
            column_type,
            allocator,
            buffer,
            zstd_dctx,
            None,
        )
    }

    /// Like [`Self::begin`], seeding the page directory in O(P) from a strictly validated
    /// `OffsetIndex` when present, without reading any data page headers up front.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn begin_with_offset_index(
        &mut self,
        chunk: &ColumnChunk,
        row_group: usize,
        column_type: ColumnType,
        allocator: &QdbAllocator,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        offset_index: Option<&ValidatedOffsetIndex>,
    ) -> ParquetResult<ProgressParts<'_>> {
        let identity = ChunkIdentity::of(chunk, row_group, column_type, self.generation);
        let mut state = match self.state.take() {
            Some(mut state) if state.identity == identity => {
                if !state.pages.allocator().shares_accounts(allocator) {
                    move_to(&mut state.pages, allocator)?;
                    move_to(&mut state.dicts.later, allocator)?;
                }
                state
            }
            other => {
                let mut dicts = Dictionaries::new(allocator);
                // Only reuse the previous directory allocation when it shares allocator accounting.
                let mut pages = match other {
                    Some(state) if state.pages.allocator().shares_accounts(allocator) => {
                        let mut pages = state.pages;
                        pages.clear();
                        pages
                    }
                    _ => AcVec::new_in(allocator.clone()),
                };
                if let Some(oi) = offset_index.filter(|oi| {
                    (chunk.descriptor.max_rep_level > 0
                        || oi.rg_row_count as i64 == chunk.num_values)
                        && oi
                            .pages
                            .last()
                            .is_some_and(|p| p.byte_range().end <= chunk.bytes.len())
                }) {
                    let is_varchar_slice = column_type.tag() == ColumnTypeTag::VarcharSlice;
                    let has_dict = oi.dict_range.is_some();
                    pages.reserve(oi.pages.len())?;
                    for loc in oi.pages.iter() {
                        pages.push(PageEntry {
                            range: loc.byte_range(),
                            row: loc.first_row_index,
                            rows: loc.row_count,
                            header: None,
                            is_referenced: is_varchar_slice,
                            is_dictionary: has_dict,
                            dicts: usize::from(has_dict),
                            shared: None,
                            is_partial: false,
                            position: Cell::default(),
                            delta_resume: RefCell::new(None),
                        })?;
                    }
                    dicts.first = oi.dict_range.clone().map(|range| Dictionary {
                        body: range.end,
                        range,
                        num_values: 0,
                        is_sorted: false,
                        bytes: 0,
                        shared: None,
                        dict_aux: None,
                        var_dict: None,
                        is_header_parsed: false,
                    });
                    ChunkState {
                        identity,
                        dicts,
                        pages,
                        kept: 0..0,
                        next: Position {
                            offset: chunk.bytes.len(),
                            seen_values: chunk.num_values,
                            row: oi.rg_row_count,
                        },
                        has_offset_index: true,
                    }
                } else {
                    ChunkState {
                        identity,
                        dicts,
                        pages,
                        kept: 0..0,
                        next: Position::default(),
                        has_offset_index: false,
                    }
                }
            }
        };
        if !state.has_offset_index {
            state.read_directory(
                chunk,
                column_type,
                buffer,
                zstd_dctx,
                &mut self.decompressed_pages,
            )?;
        }
        Ok(ProgressParts {
            state: self.state.insert(state),
            is_descending: self.is_descending,
            is_frugal: self.is_frugal,
            decompressed_pages: &mut self.decompressed_pages,
            #[cfg(test)]
            dict_aux_builds: &mut self.dict_aux_builds,
        })
    }
}

/// The parts of a [`ChunkProgress`] a decode reads and writes, borrowed apart.
pub(crate) struct ProgressParts<'a> {
    pub(crate) state: &'a mut ChunkState,
    pub(crate) is_descending: bool,
    pub(crate) is_frugal: bool,
    pub(crate) decompressed_pages: &'a mut u64,
    #[cfg(test)]
    pub(crate) dict_aux_builds: &'a mut u64,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) struct ChunkIdentity {
    addr: usize,
    extents_addr: usize,
    file_offset: u64,
    source_id: u64,
    len: usize,
    num_values: i64,
    row_group: usize,
    column_type: ColumnType,
    generation: u64,
}

impl ChunkIdentity {
    pub(crate) fn of(
        chunk: &ColumnChunk,
        row_group: usize,
        column_type: ColumnType,
        generation: u64,
    ) -> Self {
        ChunkIdentity {
            addr: chunk.bytes.address(),
            extents_addr: chunk.bytes.extents_addr(),
            file_offset: chunk.bytes.file_offset(),
            source_id: 0,
            len: chunk.bytes.len(),
            num_values: chunk.num_values,
            row_group,
            column_type,
            generation,
        }
    }

    /// Identity for dictionary-filter verdicts across morsel slices of the same row group:
    /// keys by [`DecodeProgress::reset_generation`] instead of per-morsel `generation`, and
    /// distinguishes distinct open files/partitions via `source_id` so explicit-IO morsels of the
    /// same file reuse verdicts even when `FileExtents` staging addresses change while different
    /// files or reopens can never collide.
    pub(crate) fn for_dictionary_filter(
        chunk: &ColumnChunk,
        row_group: usize,
        column_type: ColumnType,
        reset_generation: u64,
        source_id: u64,
    ) -> Self {
        if chunk.bytes.is_extents() {
            ChunkIdentity {
                addr: 0,
                extents_addr: if source_id != 0 {
                    0
                } else {
                    chunk.bytes.extents_addr()
                },
                file_offset: chunk.bytes.file_offset(),
                source_id,
                len: chunk.bytes.len(),
                num_values: chunk.num_values,
                row_group,
                column_type,
                generation: reset_generation,
            }
        } else {
            ChunkIdentity {
                addr: chunk.bytes.address(),
                extents_addr: 0,
                file_offset: 0,
                source_id,
                len: chunk.bytes.len(),
                num_values: chunk.num_values,
                row_group,
                column_type,
                generation: reset_generation,
            }
        }
    }
}

/// Moves the entries of `list` to memory of `allocator`.
fn move_to<T>(list: &mut AcVec<T>, allocator: &QdbAllocator) -> ParquetResult<()> {
    let mut moved = AcVec::new_in(allocator.clone());
    moved.reserve(list.len())?;
    while let Some(entry) = crate::kernel::lists::pop(list) {
        moved.push(entry)?;
    }
    moved.reverse();
    *list = moved;
    Ok(())
}

/// The dictionary pages of a chunk in its order. The format allows one, the first page, but
/// QuestDB 9.3.1 wrote one for each partition whose rows a row group holds.
pub(crate) struct Dictionaries {
    pub(crate) first: Option<Dictionary>,
    later: AcVec<Dictionary>,
}

impl Dictionaries {
    fn new(allocator: &QdbAllocator) -> Self {
        Self {
            first: None,
            later: AcVec::new_in(allocator.clone()),
        }
    }

    fn len(&self) -> usize {
        usize::from(self.first.is_some()) + self.later.len()
    }

    fn push(&mut self, dict: Dictionary) -> ParquetResult<()> {
        match self.first {
            None => self.first = Some(dict),
            Some(_) => self.later.push(dict)?,
        }
        Ok(())
    }

    fn clear(&mut self) {
        self.first = None;
        self.later.clear();
    }

    fn iter(&self) -> impl Iterator<Item = &Dictionary> {
        self.first.iter().chain(self.later.iter())
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = &mut Dictionary> {
        self.first.iter_mut().chain(self.later.iter_mut())
    }

    /// The dictionary of the pages that `dicts` dictionaries precede, see `PageEntry::dicts`.
    pub(crate) fn before(&mut self, dicts: usize) -> Option<&mut Dictionary> {
        match dicts {
            0 => None,
            1 => self.first.as_mut(),
            _ => self.later.get_mut(dicts - 2),
        }
    }
}

pub(crate) struct ChunkState {
    identity: ChunkIdentity,
    pub(crate) dicts: Dictionaries,
    /// The data pages of the chunk in row order, as far as their headers were there (or all
    /// pages when seeded from a validated `OffsetIndex`).
    pub(crate) pages: AcVec<PageEntry>,
    /// The part of `pages` that holds all those that stay decompressed, see `keep_page`.
    pub(crate) kept: Range<usize>,
    next: Position,
    /// Whether `pages` and `dicts` were seeded from a validated `OffsetIndex` (so individual
    /// page headers are hydrated lazily only for touched pages).
    pub(crate) has_offset_index: bool,
}

/// Where the first page of a chunk is that its directory lacks.
#[derive(Clone, Copy, Default)]
struct Position {
    /// The byte offset in the chunk of the page header.
    offset: usize,
    /// The values and the rows of the data pages before the page.
    seen_values: i64,
    row: usize,
}

/// Widens `kept`, a part of the pages of a chunk, to take in the page `at`, which stays decompressed.
pub(crate) fn keep_page(kept: &mut Range<usize>, at: usize) {
    *kept = if kept.start == kept.end {
        at..at + 1
    } else {
        kept.start.min(at)..kept.end.max(at + 1)
    };
}

impl ChunkState {
    /// Lets go of the pages that stay decompressed, but for those whose rows are `ahead`.
    pub(crate) fn release_pages(&mut self, is_ahead: impl Fn(Range<usize>) -> bool) {
        self.release_pages_into(is_ahead, None);
    }

    /// Like [`Self::release_pages`], recycling any unique decompressed page buffers into `pool`.
    pub(crate) fn release_pages_into(
        &mut self,
        is_ahead: impl Fn(Range<usize>) -> bool,
        mut pool: Option<&mut SharedPagePool>,
    ) {
        for at in std::mem::take(&mut self.kept) {
            let page = &mut self.pages[at];
            if page.shared.is_some() {
                if is_ahead(page.rows()) {
                    keep_page(&mut self.kept, at);
                } else {
                    if let Some(shared) = page.shared.take() {
                        if let Some(pool) = pool.as_deref_mut() {
                            pool.park_page_same_allocator(shared);
                        }
                    }
                    page.is_partial = false;
                }
            }
        }
    }

    /// Whether the directory has all pages of the chunk.
    pub(super) fn is_complete(&self, chunk: &ColumnChunk) -> bool {
        self.next.seen_values >= chunk.num_values
    }

    /// Whether the directory tells if the chunk has a dictionary, which is its first page.
    pub(crate) fn has_first_page(&self, chunk: &ColumnChunk) -> bool {
        if self
            .dicts
            .first
            .as_ref()
            .is_some_and(|d| !d.is_header_parsed)
        {
            return false;
        }
        self.next.offset > 0 || self.is_complete(chunk)
    }

    /// Resets a chunk seeded from a corrupt `OffsetIndex` and falls back silently to
    /// sequential `read_directory()`.
    fn fallback_to_read_directory(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<()> {
        self.dicts.clear();
        self.pages.clear();
        self.kept = 0..0;
        self.next = Position::default();
        self.has_offset_index = false;
        self.read_directory(chunk, column_type, buffer, zstd_dctx, decompressed_pages)
    }

    /// Lazily parses the dictionary page header when seeded from `OffsetIndex` and its bytes
    /// are ready. Returns `Ok(true)` if the dictionary metadata is ready (or no dictionary
    /// exists), `Ok(false)` if bytes are not yet read or fallback occurred (callers check
    /// `self.has_offset_index` to detect fallback). The index tells where the first data page is and
    /// not what precedes it: a dictionary page that ends short of it leaves room for a page that only
    /// the headers read in order show, such as another dictionary.
    pub(crate) fn ensure_dict_header(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<bool> {
        let Some(dict) = self.dicts.first.as_mut() else {
            return Ok(true);
        };
        if dict.is_header_parsed {
            return Ok(true);
        }
        let ready = chunk.bytes.ready(dict.range.start);
        if ready == 0 {
            return Ok(false);
        }
        match chunk.read_header_at(dict.range.start) {
            Ok(Some((SlicedPage::Dict(page), body))) if body.end == dict.range.end => {
                dict.body = body.start;
                dict.num_values = page.num_values;
                dict.is_sorted = page.is_sorted;
                dict.bytes = if page.compression == Compression::Uncompressed {
                    0
                } else {
                    page.uncompressed_size
                };
                dict.is_header_parsed = true;
                Ok(true)
            }
            Ok(None) if ready < dict.range.len() => Ok(false),
            _ => {
                // Hostile/corrupt OffsetIndex pointed past a non-dict page, truncated header,
                // or bad header bytes, or more than the dictionary precedes the data pages.
                self.fallback_to_read_directory(
                    chunk,
                    column_type,
                    buffer,
                    zstd_dctx,
                    decompressed_pages,
                )?;
                Ok(false)
            }
        }
    }

    /// Validates and hydrates the header of `self.pages[idx]` when seeded from `OffsetIndex`.
    /// Returns `Ok(true)` if valid (or waiting for more bytes), or `Ok(false)` if a corrupt
    /// `OffsetIndex` forced a silent fallback to sequential `read_directory()`.
    #[allow(clippy::too_many_arguments)]
    fn ensure_page_header_at(
        &mut self,
        idx: usize,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        is_varchar_slice: bool,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<bool> {
        let (range, expected_rows) = {
            let entry = &self.pages[idx];
            if entry.header.is_some() {
                return Ok(true);
            }
            (entry.range.clone(), entry.rows)
        };
        let ready = chunk.bytes.ready(range.start);
        if ready == 0 {
            return Ok(true);
        }
        match chunk.read_header_at(range.start) {
            Ok(Some((SlicedPage::Data(page), body))) if body.end == range.end => {
                match sliced_page_row_count(&page, column_type) {
                    Some(hdr_rows) if hdr_rows != expected_rows => {
                        self.fallback_to_read_directory(
                            chunk,
                            column_type,
                            buffer,
                            zstd_dctx,
                            decompressed_pages,
                        )?;
                        return Ok(false);
                    }
                    Some(_) => {}
                    None => {
                        // ARRAY V1 page header does not carry row count; verify once page bytes are ready.
                        if !chunk.bytes.is_ready(range.clone()) {
                            return Ok(true);
                        }
                        let ok = decompress_sliced_data(&page, buffer, zstd_dctx)
                            .and_then(|data_page| page_row_count(&data_page, column_type))
                            .is_ok_and(|actual_rows| actual_rows == expected_rows);
                        if !ok {
                            self.fallback_to_read_directory(
                                chunk,
                                column_type,
                                buffer,
                                zstd_dctx,
                                decompressed_pages,
                            )?;
                            return Ok(false);
                        }
                    }
                }
                self.pages[idx].keep_header(page, body.start, is_varchar_slice);
                Ok(true)
            }
            Ok(None) if ready < range.len() => {
                // Partial header read (explicit IO will fetch more bytes if needed).
                Ok(true)
            }
            _ => {
                self.fallback_to_read_directory(
                    chunk,
                    column_type,
                    buffer,
                    zstd_dctx,
                    decompressed_pages,
                )?;
                Ok(false)
            }
        }
    }

    /// Lazily parses headers only for `self.pages[range]` whose headers have not yet been
    /// hydrated from an `OffsetIndex`-seeded directory. Returns `Ok(true)` when the directory
    /// stayed intact, or `Ok(false)` if a corrupt `OffsetIndex` forced a silent fallback to
    /// sequential `read_directory()` (callers must recompute page indices in that case).
    pub(crate) fn ensure_page_headers(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        range: Range<usize>,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<bool> {
        if !self.has_offset_index {
            return Ok(true);
        }
        let is_varchar_slice = column_type.tag() == ColumnTypeTag::VarcharSlice;
        let end = range.end.min(self.pages.len());
        let start = range.start.min(end);
        for idx in start..end {
            if !self.ensure_page_header_at(
                idx,
                chunk,
                column_type,
                is_varchar_slice,
                buffer,
                zstd_dctx,
                decompressed_pages,
            )? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Hydrates and validates already-ready dictionary and data page headers for every page
    /// overlapping `wanted` when seeded from `OffsetIndex`. Returns `Ok(true)` if the directory
    /// remained valid, or `Ok(false)` if a corrupt `OffsetIndex` triggered fallback to
    /// sequential `read_directory()`.
    pub(crate) fn validate_ready_wanted_headers(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        wanted: &WantedRows,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<bool> {
        if !self.has_offset_index {
            return Ok(true);
        }
        if self.dicts.first.is_some() {
            let _ =
                self.ensure_dict_header(chunk, column_type, buffer, zstd_dctx, decompressed_pages)?;
            if !self.has_offset_index {
                return Ok(false);
            }
        }
        self.ensure_wanted_page_headers(
            chunk,
            column_type,
            wanted,
            buffer,
            zstd_dctx,
            decompressed_pages,
        )
    }

    /// Hydrates and validates already-ready data page headers strictly for pages overlapping
    /// `wanted` when seeded from `OffsetIndex`, without touching skipped intermediate pages or
    /// the dictionary page. Returns `Ok(true)` if the directory remained valid, or `Ok(false)`
    /// if a corrupt `OffsetIndex` triggered fallback to sequential `read_directory()`.
    pub(crate) fn ensure_wanted_page_headers(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        wanted: &WantedRows,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<bool> {
        if !self.has_offset_index {
            return Ok(true);
        }
        let is_varchar_slice = column_type.tag() == ColumnTypeTag::VarcharSlice;
        match wanted {
            WantedRows::Range(range) => {
                if range.start >= range.end || self.pages.is_empty() {
                    return Ok(true);
                }
                let from = self.pages.partition_point(|p| p.rows().end <= range.start);
                let to = self.pages[from..].partition_point(|p| p.row < range.end) + from;
                self.ensure_page_headers(
                    chunk,
                    column_type,
                    from..to,
                    buffer,
                    zstd_dctx,
                    decompressed_pages,
                )
            }
            WantedRows::List { first, offsets } => {
                if offsets.is_empty() || self.pages.is_empty() {
                    return Ok(true);
                }
                let mut p = 0usize;
                let mut i = 0usize;
                while i < offsets.len() && p < self.pages.len() {
                    let target = first.saturating_add(offsets[i] as usize);
                    if self.pages[p].rows().end <= target {
                        let mut step = 1usize;
                        let mut lo = p;
                        while lo + step < self.pages.len()
                            && self.pages[lo + step].rows().end <= target
                        {
                            lo += step;
                            step <<= 1;
                        }
                        let hi = (lo + step).min(self.pages.len());
                        p = lo + self.pages[lo..hi].partition_point(|pg| pg.rows().end <= target);
                        if p >= self.pages.len() {
                            break;
                        }
                    }
                    let page_row = self.pages[p].row;
                    let page_end = self.pages[p].rows().end;
                    if target >= page_row {
                        if !self.ensure_page_header_at(
                            p,
                            chunk,
                            column_type,
                            is_varchar_slice,
                            buffer,
                            zstd_dctx,
                            decompressed_pages,
                        )? {
                            return Ok(false);
                        }
                        let mut step = 1usize;
                        let mut lo = i;
                        while lo + step < offsets.len()
                            && first.saturating_add(offsets[lo + step] as usize) < page_end
                        {
                            lo += step;
                            step <<= 1;
                        }
                        let hi = (lo + step).min(offsets.len());
                        i = lo
                            + offsets[lo..hi]
                                .partition_point(|&r| first.saturating_add(r as usize) < page_end);
                        p += 1;
                    } else {
                        i += 1;
                    }
                }
                Ok(true)
            }
            WantedRows::Bits { first, words } => {
                if words.is_empty() || self.pages.is_empty() {
                    return Ok(true);
                }
                let Some(first_word) = words.iter().position(|&w| w != 0) else {
                    return Ok(true);
                };
                let start_row = first
                    .saturating_add(64usize.saturating_mul(first_word))
                    .saturating_add(words[first_word].trailing_zeros() as usize);
                let end_row = wanted.end();
                if start_row >= end_row {
                    return Ok(true);
                }
                let from = self.pages.partition_point(|p| p.rows().end <= start_row);
                let to = self.pages[from..].partition_point(|p| p.row < end_row) + from;
                for idx in from..to {
                    if wanted.has_any(self.pages[idx].rows())
                        && !self.ensure_page_header_at(
                            idx,
                            chunk,
                            column_type,
                            is_varchar_slice,
                            buffer,
                            zstd_dctx,
                            decompressed_pages,
                        )?
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }

    /// Adds to `missing` what the directory needs to get to the page of row `end_row - 1`: the
    /// next header, and `bytes` past it. Bytes at the end of the chunk that cost no more than
    /// another read, `gap_bytes`, come along. Returns whether anything is missing.
    pub(crate) fn list_missing_pages(
        &self,
        chunk: &ColumnChunk,
        end_row: usize,
        bytes: usize,
        gap_bytes: usize,
        missing: &mut Vec<ByteRange>,
    ) -> bool {
        if let Some(dict) = self.dicts.first.as_ref().filter(|d| !d.is_header_parsed) {
            return dict.list_missing(chunk, missing);
        }
        if self.is_complete(chunk) || self.next.row >= end_row {
            return false;
        }
        let offset = self.next.offset;
        let rest = chunk.bytes.len().saturating_sub(offset);
        // a header that the bytes there do not end needs more of them
        let header = HEADER_BYTES.max(chunk.bytes.ready(offset).saturating_mul(2));
        let mut wanted = bytes.saturating_add(header).min(rest);
        if rest - wanted <= gap_bytes {
            wanted = rest;
        }
        chunk.bytes.list_unread(offset..offset + wanted, missing);
        true
    }

    /// Adds to `missing` only the header bytes of pages overlapping `wanted` whose headers
    /// have not yet been parsed (used by dictionary filtering when every dictionary entry has
    /// the same outcome and only page encodings must be checked).
    pub(crate) fn list_missing_headers_for(
        &self,
        chunk: &ColumnChunk,
        wanted: &WantedRows,
        gap_bytes: usize,
        missing: &mut Vec<ByteRange>,
    ) {
        if !self.has_offset_index {
            self.list_missing_pages(chunk, wanted.end(), 0, gap_bytes, missing);
            return;
        }
        self.visit_wanted_pages(wanted, |page| {
            if page.header.is_none() {
                let offset = page.range.start;
                let ready = chunk.bytes.ready(offset);
                let needs_header = if ready == 0 {
                    true
                } else {
                    matches!(chunk.read_header_at(offset), Ok(None))
                };
                if needs_header {
                    let header = HEADER_BYTES.max(ready.saturating_mul(2));
                    let end = (offset.saturating_add(header)).min(page.range.end);
                    chunk.bytes.list_unread(offset..end, missing);
                }
            }
        });
    }

    /// Visits every page in `self.pages` overlapping `wanted` in O(log P + K) for ranges
    /// and O(K log P) via binary search / galloping for sparse row lists and bitsets.
    pub(crate) fn visit_wanted_pages(
        &self,
        wanted: &WantedRows,
        mut visit: impl FnMut(&PageEntry),
    ) {
        match wanted {
            WantedRows::Range(range) => {
                if range.start >= range.end || self.pages.is_empty() {
                    return;
                }
                let from = self.pages.partition_point(|p| p.rows().end <= range.start);
                let to = self.pages[from..].partition_point(|p| p.row < range.end) + from;
                for page in &self.pages[from..to] {
                    visit(page);
                }
            }
            WantedRows::List { first, offsets } => {
                if offsets.is_empty() || self.pages.is_empty() {
                    return;
                }
                let pages = self.pages.as_slice();
                let mut p = 0usize;
                let mut i = 0usize;
                while i < offsets.len() && p < pages.len() {
                    let target = first.saturating_add(offsets[i] as usize);
                    if pages[p].rows().end <= target {
                        // Gallop forward from `p`, then binary search the bracket.
                        let mut step = 1usize;
                        let mut lo = p;
                        while lo + step < pages.len() && pages[lo + step].rows().end <= target {
                            lo += step;
                            step <<= 1;
                        }
                        let hi = (lo + step).min(pages.len());
                        p = lo + pages[lo..hi].partition_point(|pg| pg.rows().end <= target);
                        if p >= pages.len() {
                            break;
                        }
                    }
                    let page = &pages[p];
                    let page_end = page.rows().end;
                    if target >= page.row {
                        visit(page);
                        // Gallop `i` past all offsets covered by this page.
                        let mut step = 1usize;
                        let mut lo = i;
                        while lo + step < offsets.len()
                            && first.saturating_add(offsets[lo + step] as usize) < page_end
                        {
                            lo += step;
                            step <<= 1;
                        }
                        let hi = (lo + step).min(offsets.len());
                        i = lo
                            + offsets[lo..hi]
                                .partition_point(|&r| first.saturating_add(r as usize) < page_end);
                        p += 1;
                    } else {
                        // `target < page.row` (defensive guard against gaps).
                        i += 1;
                    }
                }
            }
            WantedRows::Bits { first, words } => {
                if words.is_empty() || self.pages.is_empty() {
                    return;
                }
                let Some(first_word) = words.iter().position(|&w| w != 0) else {
                    return;
                };
                let start_row = first
                    .saturating_add(64usize.saturating_mul(first_word))
                    .saturating_add(words[first_word].trailing_zeros() as usize);
                let end_row = wanted.end();
                if start_row >= end_row {
                    return;
                }
                let from = self.pages.partition_point(|p| p.rows().end <= start_row);
                let to = self.pages[from..].partition_point(|p| p.row < end_row) + from;
                for page in &self.pages[from..to] {
                    if wanted.has_any(page.rows()) {
                        visit(page);
                    }
                }
            }
        }
    }

    /// The bytes that the values of the pages with rows `wanted` take in `data_vec`, scaled
    /// proportionally to the rows kept from each page so sparse filters do not reserve full pages.
    pub(crate) fn value_bytes(&self, wanted: &WantedRows, tag: ColumnTypeTag) -> usize {
        let mut bytes = 0usize;
        if tag.fixed_size().is_none() {
            self.visit_wanted_pages(wanted, |page| {
                let kept = wanted.count_in(page.rows());
                bytes =
                    bytes.saturating_add(scaled_page_bytes(page.value_bytes(tag), kept, page.rows));
            });
        }
        bytes
    }

    /// Adds to `missing` the bytes of the chunk that a decode of the rows `wanted` needs next and
    /// that are not there: those of the pages that hold such rows, of the dictionary, and of the
    /// headers that tell where the pages are. The decode has all it needs once nothing is missing.
    /// Pages that hold no such row are left out, unless they take no more than `gap_bytes`.
    pub(crate) fn list_missing(
        &self,
        chunk: &ColumnChunk,
        wanted: &WantedRows,
        gap_bytes: usize,
        missing: &mut Vec<ByteRange>,
    ) {
        self.list_missing_inner(chunk, wanted, gap_bytes, false, true, missing);
    }

    /// Like [`Self::list_missing`], skipping dictionary pages once the caller already holds
    /// a cached dictionary verdict for this row group.
    pub(crate) fn list_missing_without_dict(
        &self,
        chunk: &ColumnChunk,
        wanted: &WantedRows,
        gap_bytes: usize,
        missing: &mut Vec<ByteRange>,
    ) {
        self.list_missing_inner(chunk, wanted, gap_bytes, false, false, missing);
    }

    pub(crate) fn list_missing_with_mode(
        &self,
        chunk: &ColumnChunk,
        wanted: &WantedRows,
        gap_bytes: usize,
        want_aux_only: bool,
        missing: &mut Vec<ByteRange>,
    ) {
        self.list_missing_inner(chunk, wanted, gap_bytes, want_aux_only, true, missing);
    }

    fn list_missing_inner(
        &self,
        chunk: &ColumnChunk,
        wanted: &WantedRows,
        gap_bytes: usize,
        want_aux_only: bool,
        include_dicts: bool,
        missing: &mut Vec<ByteRange>,
    ) {
        let end_row = wanted.end();
        let next_row = self.next.row;
        // the pages past the directory most likely index the last dictionary too
        let mut needs_last_dictionary = false;
        if !self.is_complete(chunk) && next_row < end_row {
            let rest = chunk.bytes.len().saturating_sub(self.next.offset);
            let bytes = if chunk.descriptor.max_rep_level > 0 {
                // a header may not tell how many rows the values of its page make
                rest
            } else {
                let rows = (chunk.num_values - self.next.seen_values) as u128;
                let bytes_of = |count: usize| (rest as u128 * count as u128 / rows) as usize;
                if bytes_of(wanted.longest_gap(next_row)) <= gap_bytes {
                    bytes_of(end_row - next_row)
                } else {
                    0
                }
            };
            self.list_missing_pages(chunk, end_row, bytes, gap_bytes, missing);
            needs_last_dictionary = true;
        }
        let mut dicts = self.dicts.iter();
        let mut dicts_passed = 0;
        self.visit_wanted_pages(wanted, |page| {
            if include_dicts && page.is_dictionary && page.dicts > dicts_passed {
                if let Some(dict) = dicts.nth(page.dicts - dicts_passed - 1) {
                    dict.list_missing(chunk, missing);
                }
                dicts_passed = page.dicts;
            }
            if page.shared.is_none() || (page.is_partial && !want_aux_only) {
                chunk.bytes.list_unread(page.range.clone(), missing);
            }
        });
        if include_dicts {
            if let Some(dict) = dicts.last().filter(|_| needs_last_dictionary) {
                dict.list_missing(chunk, missing);
            }
        }
    }

    /// Reads the directory on, as far as the headers of the pages are there. A page whose header
    /// does not count its rows has to be there itself and decompresses into `buffer`.
    fn read_directory(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<()> {
        while !self.is_complete(chunk) {
            let offset = self.next.offset;
            let Some((page, body)) = chunk.read_header_at(offset)? else {
                break;
            };
            let range = offset..body.end;
            match page {
                SlicedPage::Dict(page) => self.dicts.push(Dictionary {
                    range: range.clone(),
                    body: body.start,
                    num_values: page.num_values,
                    is_sorted: page.is_sorted,
                    bytes: if page.compression == Compression::Uncompressed {
                        0
                    } else {
                        page.uncompressed_size
                    },
                    shared: None,
                    dict_aux: None,
                    var_dict: None,
                    is_header_parsed: true,
                })?,
                SlicedPage::Data(page) => {
                    let rows = match sliced_page_row_count(&page, column_type) {
                        Some(rows) => rows,
                        None if !chunk.bytes.is_ready(range.clone()) => break,
                        None => {
                            *decompressed_pages +=
                                u64::from(sliced_data_requires_decompression(&page));
                            page_row_count(
                                &decompress_sliced_data(&page, buffer, zstd_dctx)?,
                                column_type,
                            )?
                        }
                    };
                    let row = self.next.row;
                    self.next.row = row.checked_add(rows).ok_or_else(|| {
                        fmt_err!(
                            InvalidLayout,
                            "row count overflow: {row} + page rows {rows}"
                        )
                    })?;
                    self.next.seen_values += page.num_values() as i64;
                    let mut entry = PageEntry {
                        range: range.clone(),
                        row,
                        rows,
                        header: None,
                        is_referenced: false,
                        is_dictionary: false,
                        dicts: self.dicts.len(),
                        shared: None,
                        is_partial: false,
                        position: Cell::default(),
                        delta_resume: RefCell::new(None),
                    };
                    let is_varchar_slice = column_type.tag() == ColumnTypeTag::VarcharSlice;
                    entry.keep_header(page, body.start, is_varchar_slice);
                    self.pages.push(entry)?;
                }
            }
            self.next.offset = range.end;
        }
        Ok(())
    }

    /// An error unless the directory has the pages of the rows before `end_row`.
    pub(crate) fn require_rows(&self, chunk: &ColumnChunk, end_row: usize) -> ParquetResult<()> {
        if self.is_complete(chunk) || self.next.row >= end_row {
            return Ok(());
        }
        Err(fmt_err!(
            InvalidLayout,
            "the headers of the pages of rows {}..{end_row} were not read",
            self.next.row
        ))
    }

    /// The rows of the chunk.
    pub(crate) fn rows(&self, chunk: &ColumnChunk) -> usize {
        if self.is_complete(chunk) {
            self.next.row
        } else {
            // a directory with pages to come is that of a flat chunk, whose values are its rows
            chunk.num_values as usize
        }
    }

    /// The bytes of the decompressed pages that a decode of rows `[first_row, end_row)` through
    /// the progress holds: the dictionaries, the pages of those rows that the decoded values point
    /// into, and the largest of their other pages, which the decode keeps while its rows continue
    /// past the window.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn window_bytes(
        &mut self,
        chunk: &ColumnChunk,
        column_type: ColumnType,
        first_row: usize,
        end_row: usize,
        buffer: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        decompressed_pages: &mut u64,
    ) -> ParquetResult<usize> {
        if self.has_offset_index {
            let from = self.pages.partition_point(|p| p.rows().end <= first_row);
            let to = self.pages[from..].partition_point(|p| p.row < end_row) + from;
            let _ = self.ensure_page_headers(
                chunk,
                column_type,
                from..to,
                buffer,
                zstd_dctx,
                decompressed_pages,
            )?;
            let needs_dict = self.pages[from.min(self.pages.len())..to.min(self.pages.len())]
                .iter()
                .any(|p| p.is_dictionary);
            if needs_dict {
                let _ = self.ensure_dict_header(
                    chunk,
                    column_type,
                    buffer,
                    zstd_dctx,
                    decompressed_pages,
                )?;
            }
        }
        let from = self.pages.partition_point(|p| p.rows().end <= first_row);
        let pages = &self.pages[from..];
        let (referenced, other) = pages[..pages.partition_point(|p| p.row < end_row)]
            .iter()
            .fold((0usize, 0usize), |(referenced, other), page| {
                let sz = page.decompressed_bytes();
                if page.is_referenced {
                    (referenced.saturating_add(sz), other)
                } else {
                    (referenced, other.max(sz))
                }
            });
        let dict = self.dicts.iter().fold(0usize, |bytes, dict| {
            bytes.saturating_add(if dict.is_header_parsed {
                dict.bytes
            } else {
                dict.range.len()
            })
        });
        Ok(dict.saturating_add(referenced).saturating_add(other))
    }
}

/// The rows of a row group that a decode wants.
pub(crate) enum WantedRows<'a> {
    Range(Range<usize>),
    /// The rows at these ascending offsets from `first`.
    List {
        first: usize,
        offsets: &'a [i64],
    },
    /// The rows whose bits are set, the first of which is that of row `first`.
    Bits {
        first: usize,
        words: &'a [u64],
    },
}

impl WantedRows<'_> {
    /// The row past the last one.
    pub(crate) fn end(&self) -> usize {
        match self {
            WantedRows::Range(rows) => rows.end,
            WantedRows::List { first, offsets } => offsets.last().map_or(0, |&last| {
                first.saturating_add(last as usize).saturating_add(1)
            }),
            WantedRows::Bits { first, words } => {
                let last = words.iter().rposition(|&word| word != 0);
                last.map_or(0, |at| {
                    first
                        .saturating_add(64usize.saturating_mul(at))
                        .saturating_add(64 - words[at].leading_zeros() as usize)
                })
            }
        }
    }

    /// Whether any of `rows` is wanted.
    pub(crate) fn has_any(&self, rows: Range<usize>) -> bool {
        match self {
            WantedRows::Range(wanted) => wanted.start < rows.end && rows.start < wanted.end,
            WantedRows::List { first, offsets } => {
                let at =
                    offsets.partition_point(|&row| first.saturating_add(row as usize) < rows.start);
                offsets
                    .get(at)
                    .is_some_and(|&row| first.saturating_add(row as usize) < rows.end)
            }
            WantedRows::Bits { first, words } => {
                let end = rows
                    .end
                    .min(first.saturating_add(64usize.saturating_mul(words.len())));
                (rows.start.max(*first)..end).step_by(64).any(|row| {
                    let taken = u64::MAX >> (64 - (end - row).min(64));
                    word_at(words, row - first) & taken != 0
                })
            }
        }
    }

    /// How many rows in `rows` are wanted.
    pub(crate) fn count_in(&self, rows: Range<usize>) -> usize {
        match self {
            WantedRows::Range(wanted) => wanted
                .end
                .min(rows.end)
                .saturating_sub(wanted.start.max(rows.start)),
            WantedRows::List { first, offsets } => {
                let lo =
                    offsets.partition_point(|&row| first.saturating_add(row as usize) < rows.start);
                offsets[lo..].partition_point(|&row| first.saturating_add(row as usize) < rows.end)
            }
            WantedRows::Bits { first, words } => {
                let end = rows
                    .end
                    .min(first.saturating_add(64usize.saturating_mul(words.len())));
                let mut count = 0usize;
                for row in (rows.start.max(*first)..end).step_by(64) {
                    let taken = u64::MAX >> (64 - (end - row).min(64));
                    count += (word_at(words, row - first) & taken).count_ones() as usize;
                }
                count
            }
        }
    }

    /// The most neighbouring rows from `from` on, and before the last wanted row, of which none is
    /// wanted. Those between two bits of one word do not count.
    fn longest_gap(&self, from: usize) -> usize {
        match self {
            WantedRows::Range(rows) => rows.start.saturating_sub(from),
            WantedRows::List { first, offsets } => {
                let rest = &offsets
                    [offsets.partition_point(|&row| first.saturating_add(row as usize) < from)..];
                let lead = rest
                    .first()
                    .map_or(0, |&row| first.saturating_add(row as usize) - from);
                let pairs = rest.iter().zip(rest.iter().skip(1));
                let gap = pairs
                    .map(|(&row, &next)| next.saturating_sub(row).saturating_sub(1).max(0) as usize)
                    .max()
                    .unwrap_or(0);
                lead.max(gap)
            }
            WantedRows::Bits { first, words } => {
                let mut end = from;
                let mut gap = 0;
                for (at, &word) in words.iter().enumerate().filter(|(_, &word)| word != 0) {
                    let row = first.saturating_add(64usize.saturating_mul(at));
                    gap = gap.max(
                        row.saturating_add(word.trailing_zeros() as usize)
                            .saturating_sub(end),
                    );
                    end = end.max(row.saturating_add(64 - word.leading_zeros() as usize));
                }
                gap
            }
        }
    }
}

/// Cached `VarcharSlice` / `LAYOUT_DICT` aux table for a row group's dictionary page,
/// shared across all pages and windows of that row group so ASCII checks and pointer tables
/// run once per row group and every `LAYOUT_DICT` window keeps the same `dict_id`.
pub(crate) struct CachedDictAux {
    pub(crate) page: Arc<SharedPage>,
    pub(crate) dict_id: u64,
    pub(crate) dict_len: u32,
    pub(crate) ascii: bool,
    pub(crate) is_aux_only: bool,
    source_ptr: usize,
    source_len: usize,
}

/// Cached variable-width dictionary `(offset, len)` spans for `VARCHAR`/`STRING`/`BINARY`
/// dictionary pages so dictionary parsing runs once per row group across all pages and windows.
pub(crate) struct CachedVarDict {
    pub(crate) page: Arc<SharedPage>,
    pub(crate) avg_key_len: f32,
    source_ptr: usize,
    source_len: usize,
}

/// A dictionary page of a chunk, whose entries the pages up to the next one index.
pub(crate) struct Dictionary {
    /// The bytes of the page in the chunk, with its header.
    range: Range<usize>,
    /// Where the bytes past its header begin in the chunk.
    body: usize,
    pub(crate) num_values: usize,
    is_sorted: bool,
    /// The bytes that it takes decompressed; 0 when a decode reads it where it lies in the chunk.
    bytes: usize,
    /// The page once a decode decompressed it.
    pub(crate) shared: Option<Arc<SharedPage>>,
    /// Cached `VarcharSlice` / `LAYOUT_DICT` aux table + stable `dict_id` across windows of this RG.
    pub(crate) dict_aux: Option<CachedDictAux>,
    /// Cached variable-width dictionary value spans across pages and windows of this RG.
    pub(crate) var_dict: Option<CachedVarDict>,
    /// Whether `body`, `num_values`, `is_sorted`, `bytes`, and exact `range` were parsed from its
    /// header.
    pub(crate) is_header_parsed: bool,
}

impl Dictionary {
    /// Adds the bytes of the page to `missing` that are not there, unless a decode has done with
    /// them. Returns whether there are any.
    pub(crate) fn list_missing(&self, chunk: &ColumnChunk, missing: &mut Vec<ByteRange>) -> bool {
        let is_missing = self.shared.is_none() && !chunk.bytes.is_ready(self.range.clone());
        if is_missing {
            chunk.bytes.list_unread(self.range.clone(), missing);
        }
        is_missing
    }

    /// Decompresses the page, which has to be there, unless it lies in the chunk as it is or a
    /// decode has decompressed it.
    pub(crate) fn decompress(
        &mut self,
        chunk: &ColumnChunk,
        allocator: &QdbAllocator,
        decompressed_pages: &mut u64,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        pool: Option<&mut SharedPagePool>,
    ) -> ParquetResult<()> {
        self.decompress_for_dict_codes(chunk, allocator, decompressed_pages, true, zstd_dctx, pool)
    }

    /// Ensures the dictionary page bytes live in an owned [`SharedPage`] whenever compressed, or
    /// when uncompressed and borrowing directly from `chunk.bytes` is disallowed.
    pub(crate) fn decompress_for_dict_codes(
        &mut self,
        chunk: &ColumnChunk,
        allocator: &QdbAllocator,
        decompressed_pages: &mut u64,
        allow_borrowed_dict: bool,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        pool: Option<&mut SharedPagePool>,
    ) -> ParquetResult<()> {
        if self.shared.is_some() {
            return Ok(());
        }
        let stored = self.stored(chunk)?;
        if chunk.compression != Compression::Uncompressed {
            *decompressed_pages += 1;
            let size = self.bytes;
            self.shared = Some(SharedPage::fill_reusing(size, allocator, pool, |buf| {
                decompress_page(chunk.compression, &[], stored, size, buf, zstd_dctx)
            })?);
        } else if !allow_borrowed_dict {
            self.shared = Some(SharedPage::fill_reusing(
                stored.len(),
                allocator,
                pool,
                |buf| copy_page(stored, buf),
            )?);
        }
        Ok(())
    }

    /// The page of the entries, once decompressed.
    pub(crate) fn page<'a>(&'a self, chunk: &ColumnChunk<'a>) -> ParquetResult<DictPage<'a>> {
        Ok(DictPage {
            buffer: match self.shared.as_ref() {
                Some(shared) => shared.bytes(),
                None => self.stored(chunk)?,
            },
            num_values: self.num_values,
            is_sorted: self.is_sorted,
        })
    }

    /// Returns the cached `LAYOUT_DICT` aux table and monotonic `dict_id` for this row group's
    /// dictionary, building and caching it once per row group so all decode windows share the
    /// exact same `dict_id` and aux allocation.
    pub(crate) fn get_or_build_dict_aux(
        &mut self,
        chunk: &ColumnChunk<'_>,
        ascii: bool,
        allocator: &QdbAllocator,
        #[cfg(test)] builds: &mut u64,
    ) -> ParquetResult<(Arc<SharedPage>, u64, u32)> {
        let (source_ptr, source_len) = {
            let dict_page = self.page(chunk)?;
            (dict_page.buffer.as_ptr() as usize, dict_page.buffer.len())
        };
        if let Some(cached) = self.dict_aux.as_mut() {
            if !cached.is_aux_only
                && cached.ascii == ascii
                && cached.source_ptr == source_ptr
                && cached.source_len == source_len
                && crate::parquet_read::decoders::is_eligible_dict_len(cached.dict_len as usize)
            {
                if cached.dict_id == 0 {
                    cached.dict_id = crate::parquet_read::decoders::next_dict_id();
                }
                return Ok((cached.page.clone(), cached.dict_id, cached.dict_len));
            }
        }
        let dict_page = self.page(chunk)?;
        let (page, dict_len) = SharedPage::new_dict_aux(&dict_page, ascii, allocator)?;
        #[cfg(test)]
        {
            *builds += 1;
        }
        let dict_id = crate::parquet_read::decoders::next_dict_id();
        self.dict_aux = Some(CachedDictAux {
            page: page.clone(),
            dict_id,
            dict_len,
            ascii,
            is_aux_only: false,
            source_ptr,
            source_len,
        });
        Ok((page, dict_id, dict_len))
    }

    /// Returns an already-cached `VarcharSlice` aux table without building or pinning a new one.
    pub(crate) fn get_cached_slice_aux(
        &self,
        chunk: &ColumnChunk<'_>,
        ascii: bool,
        is_aux_only: bool,
    ) -> ParquetResult<Option<Arc<SharedPage>>> {
        let dict_page = self.page(chunk)?;
        let source_ptr = dict_page.buffer.as_ptr() as usize;
        let source_len = dict_page.buffer.len();
        if let Some(cached) = self.dict_aux.as_ref() {
            if cached.is_aux_only == is_aux_only
                && cached.ascii == ascii
                && cached.source_ptr == source_ptr
                && cached.source_len == source_len
            {
                return Ok(Some(cached.page.clone()));
            }
        }
        Ok(None)
    }

    /// Returns an already-cached variable-width dictionary span table without building or pinning a new one.
    pub(crate) fn get_cached_var_dict(
        &self,
        chunk: &ColumnChunk<'_>,
    ) -> ParquetResult<Option<(Arc<SharedPage>, f32)>> {
        let dict_page = self.page(chunk)?;
        let source_ptr = dict_page.buffer.as_ptr() as usize;
        let source_len = dict_page.buffer.len();
        if let Some(cached) = self.var_dict.as_ref() {
            if cached.source_ptr == source_ptr && cached.source_len == source_len {
                return Ok(Some((cached.page.clone(), cached.avg_key_len)));
            }
        }
        Ok(None)
    }

    /// Returns the cached `VarcharSlice` aux table for `RleDictVarcharSliceDecoder` (any valid
    /// dictionary length, full or aux-only), building and caching it once per row group so
    /// every data page and window reuses the pre-computed ASCII flags and pointers.
    pub(crate) fn get_or_build_slice_aux(
        &mut self,
        chunk: &ColumnChunk<'_>,
        ascii: bool,
        is_aux_only: bool,
        allocator: &QdbAllocator,
        #[cfg(test)] builds: &mut u64,
    ) -> ParquetResult<Arc<SharedPage>> {
        let dict_page = self.page(chunk)?;
        let source_ptr = dict_page.buffer.as_ptr() as usize;
        let source_len = dict_page.buffer.len();
        if let Some(cached) = self.dict_aux.as_ref() {
            if cached.is_aux_only == is_aux_only
                && cached.ascii == ascii
                && cached.source_ptr == source_ptr
                && cached.source_len == source_len
            {
                return Ok(cached.page.clone());
            }
        }
        let (page, dict_len) =
            SharedPage::new_slice_dict_aux(&dict_page, ascii, is_aux_only, allocator)?;
        #[cfg(test)]
        {
            *builds += 1;
        }
        self.dict_aux = Some(CachedDictAux {
            page: page.clone(),
            dict_id: 0,
            dict_len,
            ascii,
            is_aux_only,
            source_ptr,
            source_len,
        });
        Ok(page)
    }

    /// Returns the cached `(offset, len)` span table for variable-width (`VARCHAR`/`STRING`/
    /// `BINARY`) dictionary pages so dictionary scanning runs once per row group.
    pub(crate) fn get_or_build_var_dict(
        &mut self,
        chunk: &ColumnChunk<'_>,
        allocator: &QdbAllocator,
    ) -> ParquetResult<(Arc<SharedPage>, f32)> {
        let dict_page = self.page(chunk)?;
        let source_ptr = dict_page.buffer.as_ptr() as usize;
        let source_len = dict_page.buffer.len();
        if let Some(cached) = self.var_dict.as_ref() {
            if cached.source_ptr == source_ptr && cached.source_len == source_len {
                return Ok((cached.page.clone(), cached.avg_key_len));
            }
        }
        let (page, avg_key_len) = SharedPage::new_var_dict_spans(&dict_page, allocator)?;
        self.var_dict = Some(CachedVarDict {
            page: page.clone(),
            avg_key_len,
            source_ptr,
            source_len,
        });
        Ok((page, avg_key_len))
    }

    /// The entries as the chunk stores them, which have to be there.
    fn stored<'a>(&self, chunk: &ColumnChunk<'a>) -> ParquetResult<&'a [u8]> {
        if !self.is_header_parsed {
            return Err(fmt_err!(
                InvalidLayout,
                "the header of a dictionary page was not read"
            ));
        }
        chunk.bytes.slice(self.body..self.range.end)
    }
}

/// What the header of a data page tells a decode, but for its least and greatest values.
pub(crate) struct ParsedHeader {
    header: DataPageHeader,
    /// Where the bytes of the page past its header begin in the chunk.
    body: usize,
    uncompressed_size: usize,
    /// Whether a decode has to decompress the page, or reads it where it lies in the chunk.
    is_compressed: bool,
}

/// Where a data page of a chunk is and the rows it holds.
pub(crate) struct PageEntry {
    /// The bytes of the page in the chunk, with its header.
    pub(crate) range: Range<usize>,
    pub(crate) row: usize,
    pub(crate) rows: usize,
    /// What its header tells, once it was parsed, and `is_referenced` and `is_dictionary` with it.
    pub(crate) header: Option<ParsedHeader>,
    /// Whether the decoded values point into the page: VarcharSlice values of a plain or
    /// delta-length page.
    pub(crate) is_referenced: bool,
    /// Whether the page holds indexes into a dictionary: the last one before it in the chunk.
    pub(crate) is_dictionary: bool,
    /// How many dictionary pages of the chunk precede the page.
    pub(crate) dicts: usize,
    /// The page while it stays decompressed for a decode to come.
    pub(crate) shared: Option<Arc<SharedPage>>,
    /// Whether `shared` holds only a partially decompressed prefix (aux-only `DELTA_LENGTH_BYTE_ARRAY`).
    pub(crate) is_partial: bool,
    /// Where the last window that decoded rows of the page stopped in it.
    position: Cell<PagePosition>,
    /// Lazily populated resume state for `DELTA_BYTE_ARRAY` pages decoded across windows.
    delta_resume: RefCell<Option<Box<DeltaBytesResume>>>,
}

impl PageEntry {
    /// Keeps what the header of the page tells for all windows to come. `page` is that of this
    /// entry, whose bytes past the header begin at `body` in the chunk.
    fn keep_header(&mut self, page: SlicedDataPage, body: usize, is_varchar_slice: bool) {
        self.is_referenced = is_varchar_slice && varchar_slices_point_into(&page);
        self.is_dictionary = matches!(
            page.encoding(),
            Encoding::RleDictionary | Encoding::PlainDictionary
        );
        let is_compressed = sliced_data_requires_decompression(&page);
        let mut header = page.header;
        let statistics = match &mut header {
            DataPageHeader::V1(header) => &mut header.statistics,
            DataPageHeader::V2(header) => &mut header.statistics,
        };
        if let Some(statistics) = statistics {
            (statistics.min, statistics.max) = (None, None);
            (statistics.min_value, statistics.max_value) = (None, None);
        }
        self.header = Some(ParsedHeader {
            header,
            body,
            uncompressed_size: page.uncompressed_size,
            is_compressed,
        });
    }

    fn header(&self) -> ParquetResult<&ParsedHeader> {
        self.header.as_ref().ok_or_else(|| {
            fmt_err!(
                InvalidLayout,
                "the header of the page of rows {}..{} was not read",
                self.row,
                self.row + self.rows
            )
        })
    }

    /// Whether the chunk stores the page compressed.
    pub(crate) fn is_compressed(&self) -> bool {
        self.header.as_ref().is_some_and(|h| h.is_compressed)
    }

    /// The value encoding declared by the page header, once parsed (without touching page body
    /// bytes).
    pub(crate) fn encoding(&self) -> Option<Encoding> {
        self.header.as_ref().map(|h| match &h.header {
            DataPageHeader::V1(d) => d.encoding(),
            DataPageHeader::V2(d) => d.encoding(),
        })
    }

    /// The bytes that the page takes decompressed, 0 when a decode reads it where it lies in the
    /// chunk; as many as it takes in the chunk as long as its header is not parsed.
    fn decompressed_bytes(&self) -> usize {
        match &self.header {
            Some(header) if header.is_compressed => header.uncompressed_size,
            Some(_) => 0,
            None => self.range.len(),
        }
    }

    /// The page as the chunk stores it, which has to be there.
    pub(crate) fn stored<'a>(
        &'a self,
        chunk: &'a ColumnChunk<'_>,
    ) -> ParquetResult<StoredPage<'a>> {
        let header = self.header()?;
        Ok(StoredPage {
            page: DataPage {
                header: &header.header,
                descriptor: &chunk.descriptor,
                buffer: chunk.bytes.slice(header.body..self.range.end)?,
                position: Some(&self.position),
                delta_resume: Some(&self.delta_resume),
            },
            compression: chunk.compression,
            uncompressed_size: header.uncompressed_size,
        })
    }

    /// The page whose bytes are `buffer`.
    pub(crate) fn with_bytes<'a>(
        &'a self,
        chunk: &'a ColumnChunk<'_>,
        buffer: &'a [u8],
    ) -> ParquetResult<DataPage<'a>> {
        Ok(DataPage {
            header: &self.header()?.header,
            descriptor: &chunk.descriptor,
            buffer,
            position: Some(&self.position),
            delta_resume: Some(&self.delta_resume),
        })
    }

    pub(crate) fn rows(&self) -> Range<usize> {
        self.row..self.row + self.rows
    }

    /// The bytes that the values of the page take in the `data_vec` of a decode to `tag`, see
    /// `page_value_bytes`.
    pub(crate) fn value_bytes(&self, tag: ColumnTypeTag) -> usize {
        let stored = self.range.len();
        page_value_bytes(
            tag,
            self.is_dictionary,
            self.is_referenced,
            self.decompressed_bytes().max(stored),
            stored,
        )
    }

    /// Whether the page holds indexes into the first dictionary of the chunk.
    pub(crate) fn indexes_first_dictionary(&self) -> bool {
        self.is_dictionary && self.dicts == 1
    }

    /// The page decompressed: as it stays so, or else into `buffer`.
    pub(crate) fn data<'a>(
        &'a self,
        chunk: &'a ColumnChunk<'_>,
        buffer: &'a mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) -> ParquetResult<DataPage<'a>> {
        match self.shared.as_ref() {
            Some(shared) => {
                debug_assert!(!self.is_partial);
                self.with_bytes(chunk, shared.bytes())
            }
            None => decompress_stored(&self.stored(chunk)?, buffer, zstd_dctx),
        }
    }

    /// The page decompressed for aux-only decoding together with its full uncompressed size.
    pub(crate) fn data_aux_only<'a>(
        &'a self,
        chunk: &'a ColumnChunk<'_>,
        buffer: &'a mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
    ) -> ParquetResult<(DataPage<'a>, usize)> {
        match self.shared.as_ref() {
            Some(shared) => {
                let full_uncompressed_size = if self.is_partial {
                    self.header()?.uncompressed_size
                } else {
                    shared.bytes().len()
                };
                Ok((
                    self.with_bytes(chunk, shared.bytes())?,
                    full_uncompressed_size,
                ))
            }
            None => decompress_stored_aux_only(&self.stored(chunk)?, buffer, zstd_dctx),
        }
    }

    /// Decompresses the page, to stay so until a decode lets go of it.
    pub(crate) fn share(
        &mut self,
        chunk: &ColumnChunk<'_>,
        allocator: &QdbAllocator,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        pool: Option<&mut SharedPagePool>,
    ) -> ParquetResult<()> {
        let page = self.stored(chunk)?;
        let shared = SharedPage::fill_reusing(page.uncompressed_size, allocator, pool, |buf| {
            decompress_stored_into(&page, buf, zstd_dctx)
        })?;
        self.shared = Some(shared);
        self.is_partial = false;
        Ok(())
    }

    /// Partially decompresses the page for aux-only decoding and caches only the decompressed
    /// prefix bytes in `self.shared` so subsequent windows of the same page avoid re-decompressing.
    pub(crate) fn share_aux_only(
        &mut self,
        chunk: &ColumnChunk<'_>,
        allocator: &QdbAllocator,
        scratch: &mut Vec<u8>,
        zstd_dctx: &mut Option<zstd::zstd_safe::DCtx<'static>>,
        pool: Option<&mut SharedPagePool>,
    ) -> ParquetResult<()> {
        let stored = self.stored(chunk)?;
        let (data, full_uncompressed_size) =
            decompress_stored_aux_only(&stored, scratch, zstd_dctx)?;
        let bytes = data.buffer;
        let is_partial = bytes.len() < full_uncompressed_size;
        let shared =
            SharedPage::fill_reusing(bytes.len(), allocator, pool, |buf| copy_page(bytes, buf))?;
        self.shared = Some(shared);
        self.is_partial = is_partial;
        Ok(())
    }
}

/// Bounded pool of warm `Vec<u8>` page buffers recycled from dropped unique [`SharedPage`]s
/// across windows and row groups of a single driver's [`DecodeProgress`].
///
/// Every parked buffer retains its `QdbAllocator` tracked charge while pooled, so reuse never
/// bypasses `MemoryTracker` limits and [`Self::release`] / `Drop` credits every byte back.
#[derive(Default)]
pub(crate) struct SharedPagePool {
    allocator: Option<QdbAllocator>,
    bufs: Vec<Vec<u8>>,
    charged: usize,
}

impl SharedPagePool {
    /// Default upper bound on pooled warm page capacity per driver (32 MiB accommodates multi-column
    /// large >1 MiB text pages without OS page-fault and zero-fill churn).
    const DEFAULT_BUDGET_BYTES: usize = 32 * 1024 * 1024;

    #[inline]
    fn budget(allocator: &QdbAllocator) -> usize {
        if allocator.query_limit().is_some() {
            0
        } else {
            Self::DEFAULT_BUDGET_BYTES
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.bufs.len()
    }

    #[cfg(test)]
    pub(crate) fn charged_bytes(&self) -> usize {
        self.charged
    }

    /// Recycles `page`'s backing byte vector into this pool if `page` is uniquely owned and its
    /// allocator matches `target_allocator`, staying within the per-driver budget.
    pub(crate) fn park_page(&mut self, page: Arc<SharedPage>, target_allocator: &QdbAllocator) {
        let Ok(mut shared) = Arc::try_unwrap(page) else {
            return;
        };
        if !shared.allocator.shares_accounts(target_allocator) {
            return;
        }
        self.park_unique_shared(&mut shared);
    }

    /// Recycles `page`'s backing byte vector under `page`'s own allocator if `page` is uniquely
    /// owned and fits the pool budget.
    pub(crate) fn park_page_same_allocator(&mut self, page: Arc<SharedPage>) {
        let Ok(mut shared) = Arc::try_unwrap(page) else {
            return;
        };
        self.park_unique_shared(&mut shared);
    }

    fn park_unique_shared(&mut self, shared: &mut SharedPage) {
        let cap = match &shared.payload {
            SharedPayload::Bytes(buf) => buf.capacity(),
            SharedPayload::DictAux(_) | SharedPayload::VarDictSpans(_) => 0,
        };
        if cap == 0 {
            return;
        }
        if self
            .allocator
            .as_ref()
            .is_some_and(|a| !a.shares_accounts(&shared.allocator))
        {
            self.release();
        }
        let budget = Self::budget(&shared.allocator);
        if self.charged.saturating_add(cap) > budget {
            return;
        }
        let SharedPayload::Bytes(buf) =
            std::mem::replace(&mut shared.payload, SharedPayload::Bytes(Vec::new()))
        else {
            unreachable!();
        };
        // Keep `buf.len()` intact so warm initialized bytes avoid re-zeroing on Snappy/GZIP/Brotli
        // reuse; `fill_reusing` overwrites or clears only when growing.
        if self.allocator.is_none() {
            self.allocator = Some(shared.allocator.clone());
        }
        self.charged += cap;
        self.bufs.push(buf);
    }

    /// Pops a warm buffer suited for `min_size` bytes whose tracked charge transfers to the
    /// caller, preferring the tightest fit with `capacity >= min_size` and falling back to the
    /// largest buffer with `capacity >= min_size / 2` for in-place `realloc`.
    pub(crate) fn take(&mut self, allocator: &QdbAllocator, min_size: usize) -> Option<Vec<u8>> {
        if min_size == 0 || self.bufs.is_empty() {
            return None;
        }
        if self
            .allocator
            .as_ref()
            .is_some_and(|a| !a.shares_accounts(allocator))
        {
            self.release();
            return None;
        }
        let max_cap = if allocator.query_limit().is_some() {
            min_size.saturating_add(min_size >> 2).saturating_add(4096)
        } else {
            min_size
                .saturating_mul(2)
                .max(min_size.saturating_add(64 * 1024))
        };
        let mut best_fit: Option<(usize, usize)> = None;
        let mut best_grow: Option<(usize, usize)> = None;
        let min_grow_cap = min_size / 2;
        for (idx, buf) in self.bufs.iter().enumerate() {
            let cap = buf.capacity();
            if cap >= min_size && cap <= max_cap {
                if best_fit.is_none_or(|(_, best_cap)| cap < best_cap) {
                    best_fit = Some((idx, cap));
                }
            } else if cap < min_size
                && cap >= min_grow_cap
                && best_grow.is_none_or(|(_, best_cap)| cap > best_cap)
            {
                best_grow = Some((idx, cap));
            }
        }
        let (idx, cap) = best_fit.or(best_grow)?;
        let buf = self.bufs.swap_remove(idx);
        debug_assert!(self.charged >= cap);
        self.charged -= cap;
        if self.bufs.is_empty() {
            self.allocator = None;
        }
        Some(buf)
    }

    pub(crate) fn release(&mut self) {
        self.bufs.clear();
        if let Some(allocator) = self.allocator.take() {
            allocator.credit_tracked(self.charged);
        }
        self.charged = 0;
    }
}

impl Drop for SharedPagePool {
    fn drop(&mut self) {
        self.release();
    }
}

enum SharedPayload {
    Bytes(Vec<u8>),
    DictAux(Vec<[u64; 2]>),
    VarDictSpans(Vec<(u32, u32)>),
}

/// Decompressed page bytes or cached `LAYOUT_DICT` aux entries that a decode progress and the
/// buffers of the windows whose values point into them share; the query is charged their capacity
/// until the last of them lets go.
pub struct SharedPage {
    allocator: QdbAllocator,
    payload: SharedPayload,
}

impl SharedPage {
    /// Reserves `size` bytes against the query of `allocator` and fills a page of them with
    /// `fill`, reusing a warm faulted buffer from `pool` when available so repeated page
    /// decompressions across windows and row groups avoid OS page-fault and `madvise` churn.
    /// A failed fill cancels the reservation.
    pub(crate) fn fill_reusing(
        size: usize,
        allocator: &QdbAllocator,
        mut pool: Option<&mut SharedPagePool>,
        fill: impl FnOnce(&mut Vec<u8>) -> ParquetResult<()>,
    ) -> ParquetResult<Arc<SharedPage>> {
        let mut bytes = pool
            .as_deref_mut()
            .and_then(|p| p.take(allocator, size))
            .unwrap_or_default();
        let mut charged = bytes.capacity();
        if size > charged {
            let extra = size - charged;
            if let Err(err) = allocator.charge_tracked(extra) {
                let retry_err = if let Some(p) = pool.as_deref_mut().filter(|p| p.charged > 0) {
                    p.release();
                    allocator.charge_tracked(extra).err()
                } else {
                    Some(err)
                };
                if let Some(err) = retry_err {
                    drop(bytes);
                    allocator.credit_tracked(charged);
                    return Err(err.into());
                }
            }
            charged += extra;
        }
        let reserve_res = if bytes.capacity() < size {
            // Clear before reallocating so `realloc` never copies stale bytes from an earlier page.
            bytes.clear();
            bytes.try_reserve_exact(size).map_err(|_| {
                fmt_err!(
                    OutOfMemory(None),
                    "cannot allocate {} bytes for a decompressed page",
                    size
                )
            })
        } else {
            Ok(())
        };
        let filled = reserve_res.and_then(|_| fill(&mut bytes));
        // the reservation covers the capacity the fill ends with
        let capacity = bytes.capacity();
        if let Err(error) = filled {
            drop(bytes);
            allocator.credit_tracked(charged);
            return Err(error);
        }
        if capacity > charged {
            let extra = capacity - charged;
            if let Err(error) = allocator.charge_tracked(extra) {
                let retry_err = if let Some(p) = pool.filter(|p| p.charged > 0) {
                    p.release();
                    allocator.charge_tracked(extra).err()
                } else {
                    Some(error)
                };
                if let Some(err) = retry_err {
                    drop(bytes);
                    allocator.credit_tracked(charged);
                    return Err(err.into());
                }
            }
        } else if charged > capacity {
            allocator.credit_tracked(charged - capacity);
        }
        Ok(Arc::new(SharedPage {
            allocator: allocator.clone(),
            payload: SharedPayload::Bytes(bytes),
        }))
    }

    /// Reserves space for `dict_page.num_values` 16-byte `VarcharSlice` dictionary aux entries
    /// against `allocator` and builds them in an 8-byte-aligned [`SharedPage`], bounded to
    /// `LAYOUT_DICT` eligibility.
    pub(crate) fn new_dict_aux(
        dict_page: &DictPage<'_>,
        ascii: bool,
        allocator: &QdbAllocator,
    ) -> ParquetResult<(Arc<SharedPage>, u32)> {
        let count = dict_page.num_values;
        if !crate::parquet_read::decoders::is_eligible_dict_len(count) {
            return Err(fmt_err!(
                Layout,
                "dictionary length {} is outside LAYOUT_DICT bounds",
                count
            ));
        }
        Self::new_slice_dict_aux(dict_page, ascii, false, allocator)
    }

    /// Reserves space for `dict_page.num_values` 16-byte `VarcharSlice` dictionary aux entries
    /// (for any valid dictionary length, full or aux-only) against `allocator`.
    pub(crate) fn new_slice_dict_aux(
        dict_page: &DictPage<'_>,
        ascii: bool,
        is_aux_only: bool,
        allocator: &QdbAllocator,
    ) -> ParquetResult<(Arc<SharedPage>, u32)> {
        let count = dict_page.num_values;
        if count > dict_page.buffer.len() / std::mem::size_of::<u32>() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page is too short to hold {count} values"
            ));
        }
        let est_bytes = count
            .checked_mul(std::mem::size_of::<[u64; 2]>())
            .ok_or_else(|| {
                fmt_err!(Layout, "dictionary aux size overflow for {} entries", count)
            })?;
        allocator.charge_tracked(est_bytes)?;
        let mut entries: Vec<[u64; 2]> = Vec::new();
        let built = crate::parquet_read::decoders::build_varchar_slice_dict_aux(
            dict_page,
            ascii,
            is_aux_only,
            crate::kernel::simd::Tier::detect(),
            &mut entries,
        );
        let cap_bytes = entries.capacity() * std::mem::size_of::<[u64; 2]>();
        match built {
            Err(error) => {
                drop(entries);
                allocator.credit_tracked(est_bytes);
                Err(error)
            }
            Ok(dict_len) => {
                if cap_bytes > est_bytes {
                    if let Err(error) = allocator.charge_tracked(cap_bytes - est_bytes) {
                        drop(entries);
                        allocator.credit_tracked(est_bytes);
                        return Err(error.into());
                    }
                } else {
                    allocator.credit_tracked(est_bytes - cap_bytes);
                }
                Ok((
                    Arc::new(SharedPage {
                        allocator: allocator.clone(),
                        payload: SharedPayload::DictAux(entries),
                    }),
                    dict_len,
                ))
            }
        }
    }

    /// Reserves space for `dict_page.num_values` `(offset, len)` dictionary value spans against
    /// `allocator` and parses `dict_page` once for reuse across data pages and windows.
    pub(crate) fn new_var_dict_spans(
        dict_page: &DictPage<'_>,
        allocator: &QdbAllocator,
    ) -> ParquetResult<(Arc<SharedPage>, f32)> {
        let count = dict_page.num_values;
        if count > dict_page.buffer.len() / std::mem::size_of::<u32>() {
            return Err(fmt_err!(
                Layout,
                "dictionary data page is too short to hold {count} values"
            ));
        }
        let est_bytes = count
            .checked_mul(std::mem::size_of::<(u32, u32)>())
            .ok_or_else(|| {
                fmt_err!(
                    Layout,
                    "dictionary span size overflow for {} entries",
                    count
                )
            })?;
        allocator.charge_tracked(est_bytes)?;
        let mut spans: Vec<(u32, u32)> = Vec::new();
        let built = crate::parquet_read::decoders::parse_var_dict_spans(dict_page, &mut spans);
        let cap_bytes = spans.capacity() * std::mem::size_of::<(u32, u32)>();
        match built {
            Err(error) => {
                drop(spans);
                allocator.credit_tracked(est_bytes);
                Err(error)
            }
            Ok(avg_key_len) => {
                if cap_bytes > est_bytes {
                    if let Err(error) = allocator.charge_tracked(cap_bytes - est_bytes) {
                        drop(spans);
                        allocator.credit_tracked(est_bytes);
                        return Err(error.into());
                    }
                } else {
                    allocator.credit_tracked(est_bytes - cap_bytes);
                }
                Ok((
                    Arc::new(SharedPage {
                        allocator: allocator.clone(),
                        payload: SharedPayload::VarDictSpans(spans),
                    }),
                    avg_key_len,
                ))
            }
        }
    }

    pub(crate) fn dict_aux_entries(&self) -> Option<&[[u64; 2]]> {
        match &self.payload {
            SharedPayload::DictAux(entries) => Some(entries),
            _ => None,
        }
    }

    pub(crate) fn var_dict_spans(&self) -> Option<&[(u32, u32)]> {
        match &self.payload {
            SharedPayload::VarDictSpans(spans) => Some(spans),
            _ => None,
        }
    }

    pub(crate) fn bytes(&self) -> &[u8] {
        match &self.payload {
            SharedPayload::Bytes(bytes) => bytes,
            SharedPayload::DictAux(entries) => {
                let len = entries.len() * std::mem::size_of::<[u64; 2]>();
                // SAFETY: `[u64; 2]` has no padding and is valid for byte reads of `len` bytes.
                unsafe { std::slice::from_raw_parts(entries.as_ptr().cast::<u8>(), len) }
            }
            SharedPayload::VarDictSpans(spans) => {
                let len = spans.len() * std::mem::size_of::<(u32, u32)>();
                // SAFETY: `(u32, u32)` has no padding and is valid for byte reads of `len` bytes.
                unsafe { std::slice::from_raw_parts(spans.as_ptr().cast::<u8>(), len) }
            }
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        match &self.payload {
            SharedPayload::Bytes(bytes) => bytes.capacity(),
            SharedPayload::DictAux(entries) => entries.capacity() * std::mem::size_of::<[u64; 2]>(),
            SharedPayload::VarDictSpans(spans) => {
                spans.capacity() * std::mem::size_of::<(u32, u32)>()
            }
        }
    }
}

// SAFETY: the bytes do not change once the page exists, and the allocator only credits the query's
// counters, which the decodes of a query already update from many threads, atomically. The last
// of the progress and the windows' buffers to let go of a page may run on any thread.
unsafe impl Send for SharedPage {}
unsafe impl Sync for SharedPage {}

impl Drop for SharedPage {
    fn drop(&mut self) {
        self.allocator.credit_tracked(self.capacity());
    }
}

/// The shared pages that the VarcharSlice values of a chunk decoded through a progress point into.
/// The row group buffers keep them beside the chunk's buffers, see
/// `RowGroupBuffers::decode_slot`, so a chunk that no decode through a progress filled carries
/// none of this state.
#[derive(Default)]
pub struct WindowPages {
    pages: Vec<Arc<SharedPage>>,
    /// The bytes of the pages in proportion to the rows of each page the decode holds: what the
    /// values take for each decoded row, whatever the sizes of the pages and however many windows
    /// share them.
    row_bytes: usize,
}

impl WindowPages {
    /// Holds `page`.
    pub(crate) fn share(&mut self, page: &Arc<SharedPage>) {
        self.pages.push(page.clone());
    }

    /// Counts `rows` of the `page_rows` rows of a page of `page_bytes` bytes that the values point
    /// into, see `row_bytes`.
    pub(crate) fn count_rows(&mut self, page_bytes: usize, rows: usize, page_rows: usize) {
        let share = (page_bytes as u128 * rows as u128 / page_rows.max(1) as u128) as usize;
        self.row_bytes = self.row_bytes.saturating_add(share);
    }

    /// Lets go of the pages, which no value of the chunk points into once the chunk is reset or its
    /// values are copied out of them.
    pub(crate) fn release(&mut self) {
        self.pages.clear();
        self.row_bytes = 0;
    }

    /// Like [`Self::release`], recycling unique page byte buffers into `pool` under `allocator`.
    pub(crate) fn release_into(&mut self, pool: &mut SharedPagePool, allocator: &QdbAllocator) {
        for page in self.pages.drain(..) {
            pool.park_page(page, allocator);
        }
        self.row_bytes = 0;
    }

    pub(crate) fn row_bytes(&self) -> usize {
        self.row_bytes
    }

    pub(crate) fn pages(&self) -> &[Arc<SharedPage>] {
        &self.pages
    }
}

/// The progress through which a decode reads a window of a chunk, the pages the chunk keeps for
/// the window, and the driver's warm shared-page buffer pool.
pub struct WindowDecode<'a> {
    pub progress: &'a mut ChunkProgress,
    pub pages: &'a mut WindowPages,
    pub(crate) pool: &'a mut SharedPagePool,
}

#[cfg(test)]
impl<'a> WindowDecode<'a> {
    pub(crate) fn of(
        progress: &'a mut DecodeProgress,
        column: ParquetColumnIndex,
        pages: &'a mut WindowPages,
    ) -> Self {
        let (chunk, pool) = progress.chunk_and_pool(column);
        Self { progress: chunk, pages, pool }
    }
}

#[cfg(test)]
mod tests {
    use super::{DecodeProgress, SharedPage, WantedRows, WindowDecode, WindowPages, HEADER_BYTES};
    use crate::allocator::TestAllocatorState;
    use crate::parquet::error::ParquetResult;
    use crate::parquet::qdb_metadata::{QdbMeta, QdbMetaCol, QDB_META_KEY};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
    use crate::parquet_metadata::ParquetMetaReader;
    use crate::parquet_read::column_chunk::tests::ReadFile;
    use crate::parquet_read::column_chunk::{ChunkBytes, ColumnChunk};
    use crate::parquet_read::decode_column::{
        decode_column_chunk_filtered_with_options, decode_column_chunk_with_options,
        reconstruct_descriptor, DecodeColumnOptions,
    };
    use crate::parquet_read::page_index::parse_and_validate_offset_index;
    use crate::parquet_read::page_index::tests::serialize_offset_index;
    use crate::parquet_read::parquet_meta_decode::{
        decode_row_group, decode_row_group_filtered, list_missing, window_page_bytes,
        ColumnChunkSource,
    };
    use crate::parquet_read::row_groups::ParquetColumnIndex;
    use crate::parquet_read::{ColumnChunkBuffers, DecodeContext, ParquetDecoder, RowGroupBuffers};
    use parquet::basic::{Compression, Encoding, Repetition, Type as PhysicalType};
    use parquet::column::page::Page;
    use parquet::data_type::{ByteArray, ByteArrayType, Int64Type};
    use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder, WriterVersion};
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::file::serialized_reader::ReadOptionsBuilder;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::Type;
    use parquet2::compression::Compression::Uncompressed;
    use parquet2::page::DataPageHeader;
    use parquet2::read::read_metadata_with_size;
    use parquet2::schema::Repetition::Required;
    use parquet_format_safe::PageLocation;
    use qdb_core::col_type::{ColumnType, ColumnTypeTag};
    use std::io::Cursor;
    use std::sync::Arc;

    const ROWS: usize = 1_000;
    const PAGE_ROWS: usize = 100;

    /// A file of one row group of `ROWS` rows in pages of at most `PAGE_ROWS` rows: LONG `l` with
    /// a NULL every 7th row, and VARCHAR `v` with a NULL every 5th row, whose values repeat
    /// every 13 rows when `is_repeated`, so a dictionary holds them.
    struct File {
        parquet: Vec<u8>,
        parquet_meta: Vec<u8>,
        parquet_meta_size: u64,
        is_repeated: bool,
        rows: usize,
    }

    /// The columns of a file as the decodes read them.
    fn columns() -> [(ParquetColumnIndex, ColumnType); 2] {
        [
            (0, ColumnTypeTag::Long.into_type()),
            (1, ColumnTypeTag::VarcharSlice.into_type()),
        ]
    }

    /// The memory that the buffers of some windows hold: a page that several share counts once.
    fn held_by(decoded: &[RowGroupBuffers]) -> usize {
        let mut pages: Vec<*const SharedPage> = vec![];
        let mut bytes = 0;
        for buffers in decoded {
            bytes += buffers.retained_capacity(true);
            for page in buffers.pages() {
                if pages.contains(&(page as *const _)) {
                    bytes -= page.capacity();
                } else {
                    pages.push(page);
                }
            }
        }
        bytes
    }

    impl File {
        fn write(
            version: WriterVersion,
            compression: Compression,
            varchar_encoding: Option<Encoding>,
            is_repeated: bool,
        ) -> File {
            File::write_pages(
                version,
                compression,
                varchar_encoding,
                is_repeated,
                PAGE_ROWS,
            )
        }

        /// A file like [`File::write`] whose pages hold at most `page_rows` rows.
        fn write_pages(
            version: WriterVersion,
            compression: Compression,
            varchar_encoding: Option<Encoding>,
            is_repeated: bool,
            page_rows: usize,
        ) -> File {
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_data_page_row_count_limit(page_rows)
                .set_write_batch_size(page_rows);
            File::write_rows(ROWS, props, varchar_encoding, is_repeated)
        }

        /// A file like [`File::write`] of `rows` rows with the properties `props`.
        fn write_rows(
            rows: usize,
            props: WriterPropertiesBuilder,
            varchar_encoding: Option<Encoding>,
            is_repeated: bool,
        ) -> File {
            let mut qdb_meta = QdbMeta::new(2);
            for tag in [ColumnTypeTag::Long, ColumnTypeTag::Varchar] {
                qdb_meta.schema.push(QdbMetaCol {
                    column_type: tag.into_type(),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                });
            }
            let schema = Arc::new(
                Type::group_type_builder("schema")
                    .with_fields(vec![
                        Arc::new(
                            Type::primitive_type_builder("l", PhysicalType::INT64)
                                .with_id(Some(0))
                                .with_repetition(Repetition::OPTIONAL)
                                .build()
                                .unwrap(),
                        ),
                        Arc::new(
                            Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                                .with_id(Some(1))
                                .with_repetition(Repetition::OPTIONAL)
                                .build()
                                .unwrap(),
                        ),
                    ])
                    .build()
                    .unwrap(),
            );
            let mut props = props
                .set_dictionary_enabled(varchar_encoding.is_none())
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    QDB_META_KEY.to_string(),
                    qdb_meta.serialize().unwrap(),
                )]));
            if let Some(encoding) = varchar_encoding {
                props = props.set_column_encoding("v".into(), encoding);
            }
            let mut cursor = Cursor::new(Vec::new());
            let mut writer =
                SerializedFileWriter::new(&mut cursor, schema, Arc::new(props.build())).unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let longs: Vec<i64> = (0..rows).filter(|r| r % 7 != 0).map(|r| r as i64).collect();
            let long_defs: Vec<i16> = (0..rows).map(|r| i16::from(r % 7 != 0)).collect();
            let mut column = rg.next_column().unwrap().unwrap();
            column
                .typed::<Int64Type>()
                .write_batch(&longs, Some(&long_defs), None)
                .unwrap();
            column.close().unwrap();
            let varchars: Vec<ByteArray> = (0..rows)
                .filter(|r| r % 5 != 0)
                .map(|r| ByteArray::from(varchar(r, is_repeated).as_str()))
                .collect();
            let varchar_defs: Vec<i16> = (0..rows).map(|r| i16::from(r % 5 != 0)).collect();
            let mut column = rg.next_column().unwrap().unwrap();
            column
                .typed::<ByteArrayType>()
                .write_batch(&varchars, Some(&varchar_defs), None)
                .unwrap();
            column.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            let parquet = cursor.into_inner();
            let metadata =
                read_metadata_with_size(&mut Cursor::new(&parquet), parquet.len() as u64).unwrap();
            let (parquet_meta, parquet_meta_size) =
                convert_from_parquet(&metadata, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None)
                    .unwrap();
            File {
                parquet,
                parquet_meta,
                parquet_meta_size,
                is_repeated,
                rows,
            }
        }

        /// Decodes `windows` of the row group, each into buffers of its own and through a decode
        /// context of its own, with `progress` set on each context, and checks every window against
        /// the rows the file holds once all of them are decoded.
        fn decode(
            &self,
            windows: &[(usize, usize)],
            progress: Option<&mut DecodeProgress>,
        ) -> ParquetResult<()> {
            let tas = TestAllocatorState::new();
            let decoded = self.decode_into(&tas, windows, progress)?;
            self.check(windows, &decoded);
            Ok(())
        }

        fn decode_into(
            &self,
            tas: &TestAllocatorState,
            windows: &[(usize, usize)],
            progress: Option<&mut DecodeProgress>,
        ) -> ParquetResult<Vec<RowGroupBuffers>> {
            let reader =
                ParquetMetaReader::from_file_size(&self.parquet_meta, self.parquet_meta_size)?;
            let columns = columns();
            let progress_ptr = progress.map_or(std::ptr::null_mut(), |p| p as *mut DecodeProgress);
            let mut decoded = Vec::new();
            for &(lo, hi) in windows {
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
                ctx.progress = progress_ptr;
                decode_row_group(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&self.parquet),
                    &reader,
                    &columns,
                    0,
                    lo,
                    hi,
                )?;
                decoded.push(bufs);
            }
            Ok(decoded)
        }

        /// The bytes of the pages that the decode of rows `[lo, hi)` through `progress` would hold,
        /// as the `_pm` decoder measures them, and as the footer decoder measures them through a
        /// progress of its own that begins anew.
        fn measure(
            &self,
            tas: &TestAllocatorState,
            lo: usize,
            hi: usize,
            progress: &mut DecodeProgress,
        ) -> ParquetResult<(usize, usize)> {
            let columns = columns();
            let allocator = tas.allocator();
            let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
            ctx.progress = progress as *mut DecodeProgress;
            let reader =
                ParquetMetaReader::from_file_size(&self.parquet_meta, self.parquet_meta_size)?;
            let pm = window_page_bytes(
                &mut ctx,
                &allocator,
                ColumnChunkSource::File(&self.parquet),
                &reader,
                &columns,
                0,
                lo,
                hi,
            )?;
            let mut footer_progress = DecodeProgress::default();
            let mut ctx = DecodeContext::new(self.parquet.as_ptr(), self.parquet.len() as u64);
            ctx.progress = &mut footer_progress as *mut DecodeProgress;
            let decoder = ParquetDecoder::read(
                tas.allocator(),
                &mut Cursor::new(&self.parquet),
                self.parquet.len() as u64,
            )?;
            let footer = decoder
                .window_page_bytes(&mut ctx, &allocator, &columns, 0, lo as u32, hi as u32)?;
            Ok((pm, footer))
        }

        fn check(&self, windows: &[(usize, usize)], decoded: &[RowGroupBuffers]) {
            for (&(lo, hi), bufs) in windows.iter().zip(decoded.iter()) {
                let longs: Vec<Option<i64>> = bufs.column_bufs[0]
                    .data_vec
                    .as_chunks::<8>()
                    .0
                    .iter()
                    .map(|c| i64::from_le_bytes(*c))
                    .map(|v| (v != i64::MIN).then_some(v))
                    .collect();
                let expected: Vec<Option<i64>> =
                    (lo..hi).map(|r| (r % 7 != 0).then_some(r as i64)).collect();
                assert_eq!(expected, longs, "l of window [{lo}, {hi})");
                let varchars: Vec<Option<String>> = bufs.column_bufs[1]
                    .aux_vec
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .map(|entry| read_varchar_slice(entry))
                    .collect();
                let expected: Vec<Option<String>> = (lo..hi)
                    .map(|r| (r % 5 != 0).then(|| varchar(r, self.is_repeated)))
                    .collect();
                assert_eq!(expected, varchars, "v of window [{lo}, {hi})");
            }
        }
    }

    fn varchar(row: usize, is_repeated: bool) -> String {
        if is_repeated {
            format!("key-{}", row % 13)
        } else {
            format!("value-{row:05}-{}", "x".repeat(row % 11))
        }
    }

    fn read_varchar_slice(entry: &[u8]) -> Option<String> {
        let header = u32::from_le_bytes(entry[0..4].try_into().unwrap());
        if header == 4 {
            return None;
        }
        let len = (header >> 4) as usize;
        let ptr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as *const u8;
        // SAFETY: a VarcharSlice entry points at `len` bytes its buffers or the file keep.
        let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
        Some(String::from_utf8(bytes.to_vec()).unwrap())
    }

    fn windows(size: usize) -> Vec<(usize, usize)> {
        (0..ROWS)
            .step_by(size)
            .map(|lo| (lo, (lo + size).min(ROWS)))
            .collect()
    }

    /// The files of each page layout the decode reads differently: compressed and uncompressed,
    /// V1 and V2 pages, VARCHAR values a dictionary, plain or delta-length pages hold.
    fn files() -> Vec<(String, File)> {
        let mut files = Vec::new();
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
                for (encoding, is_repeated) in [
                    (None, true),
                    (Some(Encoding::PLAIN), false),
                    (Some(Encoding::DELTA_LENGTH_BYTE_ARRAY), false),
                ] {
                    files.push((
                        format!("{version:?} {compression:?} {encoding:?}"),
                        File::write(version, compression, encoding, is_repeated),
                    ));
                }
            }
        }
        files
    }

    #[test]
    fn windows_decompress_each_page_once() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut whole = DecodeProgress::default();
            file.decode(&[(0, ROWS)], Some(&mut whole))?;
            let pages = whole.decompressed_pages();
            let is_compressed = !name.contains("UNCOMPRESSED");
            // ten data pages of each column, and the dictionary of a repeated VARCHAR
            assert_eq!(pages >= 20, is_compressed, "{name}: {pages} pages");
            // windows inside a page, across page boundaries and on them
            for size in [1, 37, 99, 100, 101, 250, ROWS] {
                let mut progress = DecodeProgress::default();
                file.decode(&windows(size), Some(&mut progress))?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, windows of {size}"
                );
            }
            // the same windows without a progress read the same rows
            file.decode(&windows(37), None)?;
        }
        Ok(())
    }

    /// The windows of `size` rows of the row group from its last rows down to its first.
    fn descending_windows(size: usize) -> Vec<(usize, usize)> {
        let mut windows = windows(size);
        windows.reverse();
        windows
    }

    #[test]
    fn descending_windows_decompress_each_page_once() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut whole = DecodeProgress::default();
            file.decode(&[(0, ROWS)], Some(&mut whole))?;
            let pages = whole.decompressed_pages();
            // windows inside a page, across page boundaries and on them, from the last rows down
            for size in [1, 37, 99, 100, 101, 250, ROWS] {
                let mut progress = DecodeProgress::default();
                progress.begin(true);
                file.decode(&descending_windows(size), Some(&mut progress))?;
                assert_eq!(
                    pages,
                    progress.decompressed_pages(),
                    "{name}, descending windows of {size}"
                );
            }
            // a progress that begins ascending again resumes forward
            let mut progress = DecodeProgress::default();
            progress.begin(true);
            file.decode(&descending_windows(250), Some(&mut progress))?;
            progress.begin(false);
            file.decode(&windows(250), Some(&mut progress))?;
            assert_eq!(2 * pages, progress.decompressed_pages(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn a_progress_short_of_memory_keeps_only_the_pages_that_values_point_into() -> ParquetResult<()>
    {
        for (name, file) in files() {
            for is_descending in [false, true] {
                let windows = match is_descending {
                    true => descending_windows(250),
                    false => windows(250),
                };
                let mut progress = DecodeProgress::default();
                progress.begin(is_descending);
                file.decode(&windows, Some(&mut progress))?;
                let pages = progress.decompressed_pages();
                progress.keep_no_pages();
                for window in &windows {
                    file.decode(std::slice::from_ref(window), Some(&mut progress))?;
                    let states = progress.chunks.iter().filter_map(|c| c.state.as_ref());
                    let mut kept = states.flat_map(|state| state.pages.iter());
                    assert!(
                        kept.all(|page| page.shared.is_none() || page.is_referenced),
                        "{name}"
                    );
                }
                let is_compressed = !name.contains("UNCOMPRESSED");
                let again = progress.decompressed_pages() - pages;
                assert_eq!(is_compressed, again > pages, "{name}");
                // the windows of the next row group keep pages
                progress.begin(is_descending);
                file.decode(&windows, Some(&mut progress))?;
                assert_eq!(2 * pages + again, progress.decompressed_pages(), "{name}");
            }
        }
        Ok(())
    }

    #[test]
    fn the_last_decode_of_a_column_takes_no_memory_for_a_page_of_its_own() -> ParquetResult<()> {
        for (name, file) in files() {
            let is_compressed = !name.contains("UNCOMPRESSED");
            let reader =
                ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
            // the page of rows [100, 200) has rows on either side of those that the filter keeps
            let rows = [110, 120];
            for (is_descending, is_last) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                let tas = TestAllocatorState::new();
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut progress = DecodeProgress::default();
                progress.begin(is_descending);
                progress.set_last(is_last);
                let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
                ctx.progress = &mut progress as *mut DecodeProgress;
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&file.parquet),
                    &reader,
                    0,
                    &columns()[..1],
                    0,
                    0,
                    ROWS,
                    &rows,
                )?;
                let longs = bufs.column_bufs[0].data_vec.as_chunks::<8>().0;
                let longs = longs.iter().map(|bytes| i64::from_le_bytes(*bytes));
                assert_eq!(rows.to_vec(), longs.collect::<Vec<_>>(), "{name}");
                let state = progress.chunks[0].state.as_ref().unwrap();
                let is_kept = state.pages.iter().any(|page| page.shared.is_some());
                assert_eq!(is_compressed && !is_last, is_kept, "{name}");
                let has_buffer = ctx.decompress_buffer.capacity() > 0;
                assert_eq!(is_compressed && is_last, has_buffer, "{name}");
            }
        }
        Ok(())
    }

    #[test]
    fn descending_windows_keep_one_page_below_the_window() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut progress = DecodeProgress::default();
            progress.begin(true);
            // the window ends inside the page of rows [400, 500), which stays for the window below
            file.decode(&[(450, ROWS)], Some(&mut progress))?;
            let kept = |progress: &DecodeProgress| {
                let mut rows = Vec::new();
                for chunk in progress.chunks.iter() {
                    let state = chunk.state.as_ref().unwrap();
                    assert_eq!(ROWS / PAGE_ROWS, state.pages.len(), "{name}");
                    let shared = state.pages.iter().filter(|page| page.shared.is_some());
                    rows.extend(shared.map(|page| page.row));
                }
                rows
            };
            // Compressed pages stay for both columns; when `allow_borrowed_data == false`,
            // an uncompressed non-dict VarcharSlice page copies once into `entry.shared` so the
            // next window reuses the copy instead of re-copying on every window.
            let is_compressed = !name.contains("UNCOMPRESSED");
            let expected_kept = if is_compressed {
                2
            } else if !name.contains("None") {
                1
            } else {
                0
            };
            assert_eq!(vec![400; expected_kept], kept(&progress), "{name}");
            // a window on a page boundary keeps no page
            file.decode(&[(300, 450)], Some(&mut progress))?;
            assert!(kept(&progress).is_empty(), "{name}");
            // a window that skips rows reads its pages from the directory
            file.decode(&[(0, 120)], Some(&mut progress))?;
        }
        Ok(())
    }

    #[test]
    fn a_window_lets_go_of_the_kept_page_that_it_skips() -> ParquetResult<()> {
        for (name, file) in files() {
            // rows [400, 500) and those of the page where the second window ends
            for (is_descending, first, second, second_page) in [
                (false, (0, 450), (720, 750), 700),
                (true, (450, ROWS), (150, 180), 100),
            ] {
                let mut progress = DecodeProgress::default();
                progress.begin(is_descending);
                for (window, page) in [(first, 400), (second, second_page)] {
                    file.decode(&[window], Some(&mut progress))?;
                    for chunk in progress.chunks.iter() {
                        let state = chunk.state.as_ref().unwrap();
                        let shared = state.pages.iter().filter(|page| page.shared.is_some());
                        let kept: Vec<_> = shared.map(|page| page.row).collect();
                        assert!(kept.is_empty() || kept == [page], "{name}: {kept:?}");
                        let is_compressed = !name.contains("UNCOMPRESSED");
                        assert!(!is_compressed || !kept.is_empty(), "{name}, {window:?}");
                    }
                }
            }
        }
        Ok(())
    }

    /// Decodes the rows of each window, packed, each window into buffers of its own and through
    /// `progress`, copying the VarcharSlice values out of their pages when `copies`, by the footer
    /// of the file when `is_footer` and by its `_pm` metadata otherwise, and checks the rows each
    /// window holds.
    fn decode_filtered_windows(
        file: &File,
        windows: &[Vec<i64>],
        progress: &mut DecodeProgress,
        copies: bool,
        is_footer: bool,
    ) -> ParquetResult<()> {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let footer_tas = TestAllocatorState::new();
        let decoder = ParquetDecoder::read(
            footer_tas.allocator(),
            &mut Cursor::new(&file.parquet),
            file.parquet.len() as u64,
        )?;
        let columns = columns();
        let mut decoded = Vec::new();
        for rows in windows {
            let mut bufs = RowGroupBuffers::new(tas.allocator());
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            ctx.progress = progress as *mut DecodeProgress;
            ctx.copies_varchar_slices = copies;
            let decoded_rows = if is_footer {
                decoder.decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    0,
                    &columns,
                    0,
                    0,
                    ROWS as u32,
                    rows,
                )?
            } else {
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&file.parquet),
                    &reader,
                    0,
                    &columns,
                    0,
                    0,
                    ROWS,
                    rows,
                )?
            };
            assert_eq!(rows.len(), decoded_rows);
            decoded.push(bufs);
        }
        progress.forget();
        for (rows, bufs) in windows.iter().zip(decoded.iter()) {
            let longs: Vec<Option<i64>> = bufs.column_bufs[0]
                .data_vec
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .map(|v| (v != i64::MIN).then_some(v))
                .collect();
            let expected: Vec<Option<i64>> =
                rows.iter().map(|&r| (r % 7 != 0).then_some(r)).collect();
            assert_eq!(expected, longs);
            let varchars: Vec<Option<String>> = bufs.column_bufs[1]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|entry| read_varchar_slice(entry))
                .collect();
            let expected: Vec<Option<String>> = rows
                .iter()
                .map(|&r| (r % 5 != 0).then(|| varchar(r as usize, file.is_repeated)))
                .collect();
            assert_eq!(expected, varchars);
            if copies {
                assert!(bufs.window_pages[1].pages().is_empty());
            }
        }
        // each window pays for what it keeps, the pages its values point into included
        assert_eq!(held_by(&decoded), tas.tracker_used());
        drop(decoded);
        assert_eq!(0, tas.tracker_used());
        Ok(())
    }

    #[test]
    fn filtered_windows_decompress_each_page_once() -> ParquetResult<()> {
        // every third row of [0, 640) and every 41st row after it: the windows of 25 rows split pages
        // between them, and the sparse rows leave pages with no row
        let rows: Vec<i64> = (0..640)
            .step_by(3)
            .chain((640..ROWS as i64).step_by(41))
            .collect();
        for (name, file) in files() {
            let is_compressed = !name.contains("UNCOMPRESSED");
            for (copies, is_footer) in [(false, false), (true, false), (false, true), (true, true)]
            {
                let case = format!("{name}, copies {copies}, footer {is_footer}");
                let decode = |windows: &[Vec<i64>], is_descending: bool| {
                    let mut progress = DecodeProgress::default();
                    progress.begin(is_descending);
                    decode_filtered_windows(&file, windows, &mut progress, copies, is_footer)
                        .map(|()| progress.decompressed_pages())
                };
                let pages = decode(std::slice::from_ref(&rows), false)?;
                // ten data pages of each column, and the dictionary of a repeated VARCHAR
                assert_eq!(pages >= 20, is_compressed, "{case}: {pages} pages");
                let mut windows: Vec<Vec<i64>> = rows.chunks(25).map(<[i64]>::to_vec).collect();
                assert_eq!(pages, decode(&windows, false)?, "{case}");
                windows.reverse();
                assert_eq!(pages, decode(&windows, true)?, "{case}, descending");
                // the page of rows [900, 1000) holds no selected row and none decompresses
                assert_eq!(
                    decode(&[vec![5, 850], vec![851]], false)?,
                    decode(&[vec![5], vec![850, 851]], false)?,
                    "{case}, sparse"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn decode_before_the_kept_rows_decompresses_its_pages_again() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut progress = DecodeProgress::default();
            file.decode(&[(0, 150), (150, 420)], Some(&mut progress))?;
            let pages = progress.decompressed_pages();
            // a window that starts before the kept page decompresses its pages again: those of rows
            // [100, 200), then [200, 400) and the kept [400, 500), which the window lets go of
            file.decode(&[(120, 130), (130, 600)], Some(&mut progress))?;
            let is_compressed = !name.contains("UNCOMPRESSED");
            assert_eq!(
                is_compressed,
                progress.decompressed_pages() > pages,
                "{name}"
            );
            // a forgotten progress starts over at the same window
            progress.forget();
            file.decode(&[(130, 600), (600, ROWS)], Some(&mut progress))?;
        }
        Ok(())
    }

    #[test]
    fn a_filtered_window_that_fails_starts_the_chunk_over() -> ParquetResult<()> {
        let file = File::write(WriterVersion::PARQUET_2_0, Compression::LZ4_RAW, None, true);
        for is_footer in [false, true] {
            let mut progress = DecodeProgress::default();
            // row 150 twice: the page of the first rows is decoded before the error
            let rows = [vec![5, 150, 150]];
            let error = decode_filtered_windows(&file, &rows, &mut progress, false, is_footer)
                .unwrap_err()
                .to_string();
            assert!(error.contains("ascending"), "footer {is_footer}: {error}");
            assert!(progress.chunk(0).state.is_none(), "footer {is_footer}");
            decode_filtered_windows(&file, &[vec![5, 150]], &mut progress, false, is_footer)?;
        }
        Ok(())
    }

    #[test]
    fn a_page_keeps_where_its_last_window_stopped() -> ParquetResult<()> {
        for (name, file) in files() {
            let mut progress = DecodeProgress::default();
            // each window ends inside a page: the one that holds the row before its end
            for (lo, hi) in [(0, 40), (40, 70), (70, 230), (230, 299), (420, 505)] {
                file.decode(&[(lo, hi)], Some(&mut progress))?;
                for column in 0..2 {
                    let state = progress.chunk(column).state.as_ref().unwrap();
                    let page = &state.pages[(hi - 1) / PAGE_ROWS];
                    let row = page.row + page.position.get().row;
                    assert_eq!(hi, row, "{name}, column {column}, rows {lo}..{hi}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn progress_of_another_chunk_starts_over() -> ParquetResult<()> {
        let first = File::write(WriterVersion::PARQUET_2_0, Compression::LZ4_RAW, None, true);
        let second = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        let mut progress = DecodeProgress::default();
        first.decode(&[(0, 450)], Some(&mut progress))?;
        // the windows past those of the first file read the second file's chunks from their start
        second.decode(&[(450, 700), (700, ROWS)], Some(&mut progress))?;
        Ok(())
    }

    #[test]
    fn windows_share_the_pages_their_values_point_into() -> ParquetResult<()> {
        for (name, file) in files() {
            for is_descending in [false, true] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let mut progress = DecodeProgress::default();
                progress.begin(is_descending);
                // every page spans about three windows, which point into one copy of it
                let windows = if is_descending {
                    descending_windows(37)
                } else {
                    windows(37)
                };
                let decoded = file.decode_into(&tas, &windows, Some(&mut progress))?;
                // the windows keep their pages after the progress let go of them, and the query pays
                // for each page once, whichever of its windows are left
                progress.forget();
                file.check(&windows, &decoded);
                assert_eq!(
                    held_by(&decoded),
                    tas.tracker_used(),
                    "{name}, descending {is_descending}"
                );
                let mut decoded = decoded;
                for parts in [2, 3] {
                    let mut at = 0;
                    decoded.retain(|_| {
                        at += 1;
                        at % parts == 0
                    });
                    assert_eq!(
                        held_by(&decoded),
                        tas.tracker_used(),
                        "{name}, descending {is_descending}, {} windows left",
                        decoded.len()
                    );
                }
                drop(decoded);
                assert_eq!(0, tas.tracker_used(), "{name}, descending {is_descending}");
            }
        }
        Ok(())
    }

    #[test]
    fn reset_keeps_the_capacity_and_lets_go_of_the_pages() -> ParquetResult<()> {
        for (name, file) in files() {
            let tas = TestAllocatorState::new().with_memory_tracker();
            let mut progress = DecodeProgress::default();
            let windows = windows(37);
            let mut decoded = file.decode_into(&tas, &windows, Some(&mut progress))?;
            progress.forget();
            let mut capacities = Vec::new();
            for bufs in decoded.iter_mut() {
                assert!(bufs.row_bytes() > 0, "{name}");
                for col in bufs.column_bufs.iter() {
                    capacities.push((col.data_vec.capacity(), col.aux_vec.capacity()));
                }
                bufs.reset();
            }
            // the buffers keep the capacity of their values and offsets and nothing else: the pages
            // the windows shared are gone, and the query pays for what the buffers retain
            let mut kept = capacities.iter();
            for bufs in decoded.iter() {
                assert_eq!(0, bufs.row_bytes(), "{name}");
                for col in bufs.column_bufs.iter() {
                    assert_eq!(
                        Some(&(col.data_vec.capacity(), col.aux_vec.capacity())),
                        kept.next(),
                        "{name}"
                    );
                    assert!(col.page_buffers.is_empty(), "{name}");
                    assert_eq!(0, col.page_buffers_charged, "{name}");
                }
                assert!(
                    bufs.window_pages
                        .iter()
                        .all(|pages| pages.pages().is_empty()),
                    "{name}"
                );
            }
            let retained = held_by(&decoded);
            let values: usize = capacities.iter().map(|(data, aux)| data + aux).sum();
            assert_eq!(retained, tas.tracker_used(), "{name}");
            assert!(retained >= values, "{name}");
            // a buffer decodes its window again into the capacity it kept
            let used = tas.tracker_used();
            let reader =
                ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
            let columns = columns();
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            let (lo, hi) = windows[0];
            decode_row_group(
                &mut ctx,
                &mut decoded[0],
                ColumnChunkSource::File(&file.parquet),
                &reader,
                &columns,
                0,
                lo,
                hi,
            )?;
            file.check(&windows[..1], &decoded[..1]);
            let pages = decoded[0]
                .column_bufs
                .iter()
                .map(|c| c.page_buffers_charged)
                .chain(decoded[0].pages().map(SharedPage::capacity))
                .sum::<usize>();
            assert_eq!(used + pages, tas.tracker_used(), "{name}");
            drop(decoded);
            assert_eq!(0, tas.tracker_used(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn decode_over_the_limit_fails_and_frees_its_pages() -> ParquetResult<()> {
        let file = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        for is_descending in [false, true] {
            let windows = if is_descending {
                descending_windows(37)
            } else {
                windows(37)
            };
            let tas = TestAllocatorState::new().with_memory_tracker();
            tas.set_tracker_limit(1_024);
            let mut progress = DecodeProgress::default();
            progress.begin(is_descending);
            let result = file.decode_into(&tas, &windows, Some(&mut progress));
            assert!(result.is_err());
            assert!(progress.chunks.iter().all(|c| c.state.is_none()));
            assert_eq!(0, tas.tracker_used());
            // the same progress decodes the windows once the limit allows them
            tas.set_tracker_limit(usize::MAX);
            file.decode(&windows, Some(&mut progress))?;
        }
        Ok(())
    }

    /// A decode without a progress keeps no pages beside the buffers of its slots, and a decode
    /// without one into the slots a window filled lets go of the pages the window kept there, in
    /// the `_pm` decoder and in the footer decoder alike.
    #[test]
    fn decode_without_progress_keeps_no_window_pages() -> ParquetResult<()> {
        let columns = columns();
        let (lo, hi) = (150, 650);
        let mut released = 0;
        for (name, file) in files() {
            let reader =
                ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
            let tas = TestAllocatorState::new();
            let footer = ParquetDecoder::read(
                tas.allocator(),
                &mut Cursor::new(&file.parquet),
                file.parquet.len() as u64,
            )?;
            for is_footer in [false, true] {
                let decode = |bufs: &mut RowGroupBuffers, progress: Option<&mut DecodeProgress>| {
                    let mut ctx =
                        DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
                    ctx.progress = progress.map_or(std::ptr::null_mut(), |p| p as *mut _);
                    if is_footer {
                        footer.decode_row_group(&mut ctx, bufs, &columns, 0, lo as u32, hi as u32)
                    } else {
                        decode_row_group(
                            &mut ctx,
                            bufs,
                            ColumnChunkSource::File(&file.parquet),
                            &reader,
                            &columns,
                            0,
                            lo,
                            hi,
                        )
                    }
                };
                let mut plain = RowGroupBuffers::new(tas.allocator());
                decode(&mut plain, None)?;
                assert_eq!(0, plain.window_pages.capacity(), "{name} {is_footer}");
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut progress = DecodeProgress::default();
                decode(&mut bufs, Some(&mut progress))?;
                file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
                progress.forget();
                let kept: Vec<Arc<SharedPage>> = bufs
                    .window_pages
                    .iter()
                    .flat_map(|pages| pages.pages().iter().cloned())
                    .collect();
                decode(&mut bufs, None)?;
                file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
                for page in kept.iter() {
                    assert_eq!(1, Arc::strong_count(page), "{name} {is_footer}");
                }
                released += kept.len();
                for pages in bufs.window_pages.iter() {
                    assert!(pages.pages().is_empty(), "{name} {is_footer}");
                    assert_eq!(0, pages.row_bytes(), "{name} {is_footer}");
                }
                assert_eq!(plain.row_bytes(), bufs.row_bytes(), "{name} {is_footer}");
            }
        }
        assert!(released > 0, "windows kept pages");
        Ok(())
    }

    #[test]
    fn windows_count_each_shared_page_once() -> ParquetResult<()> {
        let file = File::write(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::PLAIN),
            false,
        );
        let tas = TestAllocatorState::new();
        let mut progress = DecodeProgress::default();
        let decoded = file.decode_into(&tas, &windows(37), Some(&mut progress))?;
        let mut pages: Vec<(*const SharedPage, usize)> = Vec::new();
        let mut references = 0;
        for bufs in decoded.iter() {
            for page in bufs.window_pages[1].pages().iter() {
                references += 1;
                let key = (Arc::as_ptr(page), page.capacity());
                if !pages.contains(&key) {
                    pages.push(key);
                }
            }
        }
        assert!(references > pages.len(), "windows share pages");
        // the windows split the bytes of each page in proportion to the rows they decode from it
        let shares: usize = decoded.iter().map(|b| b.window_pages[1].row_bytes()).sum();
        let page_bytes: usize = decoded
            .iter()
            .flat_map(|b| b.window_pages[1].pages().iter())
            .fold(Vec::new(), |mut distinct: Vec<*const SharedPage>, page| {
                if !distinct.contains(&Arc::as_ptr(page)) {
                    distinct.push(Arc::as_ptr(page));
                }
                distinct
            })
            .iter()
            .map(|&page| unsafe { &*page }.bytes().len())
            .sum();
        assert!(
            shares <= page_bytes && shares + decoded.len() * 2 >= page_bytes,
            "{shares} of {page_bytes}"
        );
        // each window tells the pages that it holds, and counts them in full
        let own: usize = decoded
            .iter()
            .map(|b| b.retained_capacity(true) - b.pages().map(SharedPage::capacity).sum::<usize>())
            .sum();
        let counted: usize = pages.iter().map(|(_, capacity)| capacity).sum();
        assert_eq!(own + counted, held_by(&decoded));
        Ok(())
    }

    #[test]
    fn compact_decode_copies_kept_varchar_values() -> ParquetResult<()> {
        let rows: Vec<i64> = vec![0, 3, 5, 77, 500, 998, 999];
        for (name, file) in files() {
            for copies in [false, true] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let reader =
                    ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
                let mut bufs = RowGroupBuffers::new(tas.allocator());
                let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
                ctx.copies_varchar_slices = copies;
                decode_row_group_filtered::<false>(
                    &mut ctx,
                    &mut bufs,
                    ColumnChunkSource::File(&file.parquet),
                    &reader,
                    0,
                    &[(1, ColumnTypeTag::VarcharSlice.into_type())],
                    0,
                    0,
                    ROWS,
                    &rows,
                )?;
                let chunk = &bufs.column_bufs[0];
                let values: Vec<Option<String>> = chunk
                    .aux_vec
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .map(|entry| read_varchar_slice(entry))
                    .collect();
                let expected: Vec<Option<String>> = rows
                    .iter()
                    .map(|&r| r as usize)
                    .map(|r| (r % 5 != 0).then(|| varchar(r, file.is_repeated)))
                    .collect();
                assert_eq!(expected, values, "{name}, copies {copies}");
                let kept_bytes: usize = expected.iter().flatten().map(|v| v.len()).sum();
                if copies {
                    // the chunk holds the bytes of its rows alone, and every value points into them
                    assert!(chunk.page_buffers.is_empty(), "{name}");
                    assert_eq!(kept_bytes, chunk.data_vec.len(), "{name}");
                    let data = chunk.data_vec.as_ptr() as usize
                        ..chunk.data_vec.as_ptr() as usize + kept_bytes;
                    for entry in chunk.aux_vec.as_chunks::<16>().0 {
                        let addr = u64::from_le_bytes(entry[8..16].try_into().unwrap()) as usize;
                        let len =
                            (u32::from_le_bytes(entry[0..4].try_into().unwrap()) >> 4) as usize;
                        assert!(
                            len == 0 || (data.contains(&addr) && addr + len <= data.end),
                            "{name}"
                        );
                    }
                    // the query pays for no page of the chunk any more
                    assert_eq!(0, chunk.page_buffers_charged, "{name}");
                } else {
                    assert!(
                        chunk.data_vec.len() < kept_bytes || kept_bytes == 0,
                        "{name}"
                    );
                }
            }
        }
        Ok(())
    }

    /// A data page of a column as the `parquet` crate reads it: its first row, rows, decompressed
    /// bytes, encoding and whether it is compressed.
    struct PageInfo {
        row: usize,
        rows: usize,
        size: usize,
        encoding: Encoding,
        is_compressed: bool,
    }

    /// The data pages of a column and the decompressed bytes of its compressed dictionary.
    struct ColumnPages {
        pages: Vec<PageInfo>,
        dict: usize,
    }

    /// The pages of the columns of the row group of `parquet` as the `parquet` crate reads them.
    struct Pages {
        columns: Vec<ColumnPages>,
    }

    impl Pages {
        fn read(parquet: &[u8]) -> Pages {
            let reader = SerializedFileReader::new(bytes::Bytes::from(parquet.to_vec())).unwrap();
            let row_group = reader.get_row_group(0).unwrap();
            let mut columns = Vec::new();
            for column in 0..2 {
                let is_compressed = reader.metadata().row_group(0).column(column).compression()
                    != Compression::UNCOMPRESSED;
                let mut pages = Vec::new();
                let mut dict = 0;
                let mut row = 0;
                for page in row_group.get_column_page_reader(column).unwrap() {
                    match page.unwrap() {
                        Page::DictionaryPage { buf, .. } => {
                            if is_compressed {
                                dict = buf.len();
                            }
                        }
                        Page::DataPage { buf, num_values, encoding, .. } => {
                            let rows = num_values as usize;
                            pages.push(PageInfo {
                                row,
                                rows,
                                size: buf.len(),
                                encoding,
                                is_compressed,
                            });
                            row += rows;
                        }
                        Page::DataPageV2 { buf, num_rows, encoding, is_compressed: c, .. } => {
                            let rows = num_rows as usize;
                            pages.push(PageInfo {
                                row,
                                rows,
                                size: buf.len(),
                                encoding,
                                is_compressed: is_compressed && c,
                            });
                            row += rows;
                        }
                    }
                }
                columns.push(ColumnPages { pages, dict });
            }
            Pages { columns }
        }

        /// The pages a decode of rows `[lo, hi)` through a progress holds: the dictionaries, the
        /// pages of `v` its VarcharSlice values point into and the largest other compressed page
        /// of each column.
        fn window_bytes(&self, lo: usize, hi: usize) -> usize {
            let mut bytes = 0;
            for (column, ColumnPages { pages, dict }) in self.columns.iter().enumerate() {
                let is_varchar = column == 1;
                bytes += dict;
                let mut other = 0;
                for page in pages.iter().filter(|p| p.row < hi && p.row + p.rows > lo) {
                    let is_referenced = is_varchar
                        && page.is_compressed
                        && !matches!(
                            page.encoding,
                            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                        );
                    if is_referenced {
                        bytes += page.size;
                    } else if page.is_compressed {
                        other = other.max(page.size);
                    }
                }
                bytes += other;
            }
            bytes
        }
    }

    #[test]
    fn window_page_bytes_are_the_pages_the_window_holds() -> ParquetResult<()> {
        for page_rows in [PAGE_ROWS, ROWS] {
            for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
                for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
                    for (encoding, is_repeated) in [
                        (None, true),
                        (Some(Encoding::PLAIN), false),
                        (Some(Encoding::DELTA_LENGTH_BYTE_ARRAY), false),
                    ] {
                        let name = format!("{version:?} {compression:?} {encoding:?} {page_rows}");
                        let file = File::write_pages(
                            version,
                            compression,
                            encoding,
                            is_repeated,
                            page_rows,
                        );
                        let pages = Pages::read(&file.parquet);
                        let mut whole = DecodeProgress::default();
                        file.decode(&[(0, ROWS)], Some(&mut whole))?;
                        for size in [1, 37, 100, 101, 250, ROWS] {
                            let tas = TestAllocatorState::new();
                            let mut progress = DecodeProgress::default();
                            for (lo, hi) in windows(size) {
                                let expected = pages.window_bytes(lo, hi);
                                assert_eq!(
                                    (expected, expected),
                                    file.measure(&tas, lo, hi, &mut progress)?,
                                    "{name}, window [{lo}, {hi})"
                                );
                                let decoded =
                                    file.decode_into(&tas, &[(lo, hi)], Some(&mut progress))?;
                                file.check(&[(lo, hi)], &decoded);
                            }
                            // the decodes resume the directories the measures read
                            assert_eq!(
                                whole.decompressed_pages(),
                                progress.decompressed_pages(),
                                "{name}, windows of {size}"
                            );
                        }
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn window_page_bytes_bound_the_pages_the_decode_charges() -> ParquetResult<()> {
        for page_rows in [PAGE_ROWS, ROWS] {
            let file = File::write_pages(
                WriterVersion::PARQUET_2_0,
                Compression::LZ4_RAW,
                Some(Encoding::PLAIN),
                false,
                page_rows,
            );
            for size in [37, 250] {
                let tas = TestAllocatorState::new().with_memory_tracker();
                let mut progress = DecodeProgress::default();
                for (lo, hi) in windows(size) {
                    let (measured, _) = file.measure(&tas, lo, hi, &mut progress)?;
                    let before = tas.tracker_used();
                    let decoded = file.decode_into(&tas, &[(lo, hi)], Some(&mut progress))?;
                    // what the decode charged beyond the buffers of the window's values, offsets and
                    // descriptors: the pages it decompressed into the buffers and into the progress
                    let pages: usize = decoded[0].pages().map(SharedPage::capacity).sum();
                    let buffers = decoded[0].retained_capacity(true) - pages;
                    let used = tas.tracker_used();
                    assert!(
                        used <= before + buffers + measured,
                        "pages of {page_rows}, window [{lo}, {hi}): {used} > {before} + {buffers} + {measured}"
                    );
                }
            }
        }
        Ok(())
    }

    /// Reads what a decode of `wanted` rows of `file` asks for.
    fn read_wanted(
        file: &File,
        read: &mut ReadFile,
        progress: &mut DecodeProgress,
        wanted: &WantedRows,
    ) -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        ctx.progress = progress as *mut DecodeProgress;
        loop {
            list_missing(
                &mut ctx,
                &tas.allocator(),
                read.extents(),
                &reader,
                &columns(),
                0,
                wanted,
            )?;
            if !read.read_missing() {
                return Ok(());
            }
        }
    }

    /// Decodes rows `[lo, hi)` from the ranges of the file that were read, and checks them.
    fn decode_read(
        file: &File,
        read: &ReadFile,
        progress: &mut DecodeProgress,
        (lo, hi): (usize, usize),
    ) -> ParquetResult<()> {
        let tas = TestAllocatorState::new();
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let mut bufs = RowGroupBuffers::new(tas.allocator());
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        ctx.progress = progress as *mut DecodeProgress;
        let source = ColumnChunkSource::Extents(read.extents());
        assert_eq!(
            hi.min(file.rows).saturating_sub(lo),
            decode_row_group(&mut ctx, &mut bufs, source, &reader, &columns(), 0, lo, hi)?
        );
        file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
        Ok(())
    }

    /// The bytes of the column chunks of `file`.
    fn chunk_range(file: &File) -> (u64, u64) {
        let reader = SerializedFileReader::new(bytes::Bytes::from(file.parquet.clone())).unwrap();
        let group = reader.metadata().row_group(0);
        let ((start, _), (last, length)) =
            (group.column(0).byte_range(), group.column(1).byte_range());
        (start, last + length)
    }

    /// The windows of a file that is read ask for each byte of its chunks once, and decode the
    /// rows and decompress the pages of the mapped file.
    #[test]
    fn windows_read_each_byte_once() -> ParquetResult<()> {
        for (name, file) in files() {
            let (start, end) = chunk_range(&file);
            let mut whole = DecodeProgress::default();
            file.decode(&[(0, ROWS)], Some(&mut whole))?;
            for (size, is_claimed) in [(37, false), (100, false), (250, true), (ROWS, false)] {
                for is_descending in [false, true] {
                    for gap_bytes in [0, 300, 1 << 20] {
                        let mut read = ReadFile::new(&file.parquet, gap_bytes);
                        let mut progress = DecodeProgress::default();
                        progress.begin(is_descending);
                        if is_claimed {
                            let claim = WantedRows::Range(0..ROWS);
                            read_wanted(&file, &mut read, &mut progress, &claim)?;
                            assert_eq!(1, read.rounds(), "{name}");
                        }
                        let windows = if is_descending {
                            descending_windows(size)
                        } else {
                            windows(size)
                        };
                        for (lo, hi) in windows {
                            read_wanted(
                                &file,
                                &mut read,
                                &mut progress,
                                &WantedRows::Range(lo..hi),
                            )?;
                            decode_read(&file, &read, &mut progress, (lo, hi))?;
                        }
                        assert_eq!(vec![(start, end)], read.reads(), "{name}");
                        // the windows of a claim read nothing, and those of none read on their own
                        // unless the rest of a chunk is no more than a gap
                        if is_claimed || size == ROWS {
                            assert_eq!(1, read.rounds(), "{name}");
                        } else if gap_bytes == 0 {
                            assert!(read.rounds() > 1, "{name}");
                        }
                        assert_eq!(
                            whole.decompressed_pages(),
                            progress.decompressed_pages(),
                            "{name}, windows of {size}, descending {is_descending}"
                        );
                        // the values of pages that are not compressed point into what was read
                        assert_eq!(
                            name.contains("UNCOMPRESSED"),
                            read.is_referenced(),
                            "{name}"
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// A decode that some pages of a file suffice for reads those, the dictionary, and the headers
    /// that lead to them.
    #[test]
    fn sparse_rows_read_their_pages_alone() -> ParquetResult<()> {
        const LARGE: usize = 60_000;
        const LARGE_PAGE: usize = 6_000;
        for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
            for (encoding, is_repeated) in [(None, true), (Some(Encoding::PLAIN), false)] {
                let props = WriterProperties::builder()
                    .set_compression(compression)
                    .set_dictionary_page_size_limit(1 << 20)
                    .set_data_page_row_count_limit(LARGE_PAGE)
                    .set_write_batch_size(LARGE_PAGE);
                let file = File::write_rows(LARGE, props, encoding, is_repeated);
                let options = ReadOptionsBuilder::new().with_page_index().build();
                let bytes = bytes::Bytes::from(file.parquet.clone());
                let reader = SerializedFileReader::new_with_options(bytes, options).unwrap();
                let index = &reader.metadata().offset_index().unwrap()[0];
                let kept = |rows: &[i64]| {
                    let mut words = vec![0u64; LARGE.div_ceil(64)];
                    for &row in rows {
                        words[row as usize / 64] |= 1 << (row % 64);
                    }
                    words
                };
                let sparse = [18_010, 18_300, 44_000];
                let first = [17, 5_000];
                let (sparse_bits, first_bits) = (kept(&sparse), kept(&first));
                for (wanted, pages) in [
                    (WantedRows::List { first: 0, offsets: &sparse }, &[3, 7][..]),
                    (WantedRows::Bits { first: 0, words: &sparse_bits }, &[3, 7]),
                    (WantedRows::List { first: 0, offsets: &first }, &[0]),
                    (WantedRows::Bits { first: 0, words: &first_bits }, &[0]),
                    (WantedRows::Range(12_345..13_000), &[2]),
                    (WantedRows::Range(12_345..18_001), &[2, 3]),
                    (WantedRows::List { first: 0, offsets: &[] }, &[]),
                ] {
                    let mut expected = vec![false; file.parquet.len()];
                    // the bytes read for the headers of the pages that are left out
                    let mut header_bytes = 0;
                    let mut mark = |from: i64, length: usize| {
                        let from = from as usize;
                        expected[from..from + length].fill(true);
                    };
                    for (column, index) in index.iter().enumerate() {
                        let locations = index.page_locations();
                        assert_eq!(LARGE / LARGE_PAGE, locations.len());
                        let chunk = reader.metadata().row_group(0).column(column);
                        if pages.is_empty() {
                            continue;
                        }
                        if let Some(offset) = chunk.dictionary_page_offset() {
                            mark(offset, (locations[0].offset - offset) as usize);
                        }
                        for (at, page) in locations.iter().enumerate() {
                            let size = page.compressed_page_size as usize;
                            if pages.contains(&at) {
                                mark(page.offset, size);
                            } else if Some(&at) < pages.last() {
                                mark(page.offset, 1);
                                header_bytes += HEADER_BYTES;
                            }
                        }
                    }
                    let mut read = ReadFile::new(&file.parquet, 0);
                    let mut progress = DecodeProgress::default();
                    read_wanted(&file, &mut read, &mut progress, &wanted)?;
                    let mut actual = vec![false; file.parquet.len()];
                    for (lo, hi) in read.reads() {
                        actual[lo as usize..hi as usize].fill(true);
                    }
                    let (missing, unused) = expected.iter().zip(actual.iter()).fold(
                        (0, 0),
                        |(missing, unused), (&expected, &actual)| {
                            (
                                missing + usize::from(expected && !actual),
                                unused + usize::from(actual && !expected),
                            )
                        },
                    );
                    let context = format!("{compression:?} {encoding:?} {pages:?}");
                    assert_eq!(0, missing, "{context}");
                    // the length of a range of rows is an estimate, and a small page with the next
                    // header is what a read of a header takes
                    let is_range = matches!(wanted, WantedRows::Range(_));
                    let slack = if is_range { 20_000 } else { 2 * HEADER_BYTES };
                    assert!(unused <= header_bytes + slack, "{context}: {unused}");
                    if let WantedRows::Range(rows) = &wanted {
                        let rows = (rows.start, rows.end);
                        decode_read(&file, &read, &mut progress, rows)?;
                    }
                    // a decode of other rows is an error, not garbage
                    let other =
                        decode_read(&file, &read, &mut DecodeProgress::default(), (0, LARGE));
                    assert!(other.is_err(), "{context}");
                }
            }
        }
        Ok(())
    }

    /// A header that goes on past the bytes that were read is read in more rounds.
    #[test]
    fn long_headers_are_read_in_rounds() -> ParquetResult<()> {
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(
                Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::REQUIRED)
                    .build()
                    .unwrap(),
            )])
            .build()
            .unwrap();
        // the header of a page has the least and the greatest of its values
        let props = WriterProperties::builder()
            .set_write_page_header_statistics(true)
            .set_statistics_truncate_length(None)
            .set_data_page_row_count_limit(1)
            .set_write_batch_size(1)
            .set_dictionary_enabled(false)
            .build();
        let mut cursor = Cursor::new(Vec::new());
        let mut writer =
            SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let values = ["a", "b"].map(|v| ByteArray::from(v.repeat(3 * HEADER_BYTES).as_str()));
        column
            .typed::<ByteArrayType>()
            .write_batch(&values, None, None)
            .unwrap();
        column.close().unwrap();
        let group = group.close().unwrap();
        writer.close().unwrap();
        let (start, length) = group.column(0).byte_range();
        let mut read = ReadFile::new(&cursor.into_inner(), 0);
        let tas = TestAllocatorState::new();
        let mut progress = DecodeProgress::default();
        let mut pages = 0;
        for (wanted, rounds) in [(0..1, 4), (1..2, 8)] {
            loop {
                let chunk = ColumnChunk {
                    bytes: ChunkBytes::read(read.extents(), start as usize, length as usize)?,
                    compression: Uncompressed,
                    descriptor: reconstruct_descriptor(6, 0, 0, 0, Required),
                    num_values: 2,
                };
                let column_type = ColumnTypeTag::VarcharSlice.into_type();
                let parts = progress.chunk(0).begin(
                    &chunk,
                    0,
                    column_type,
                    &tas.allocator(),
                    &mut Vec::new(),
                    &mut None,
                )?;
                pages = parts.state.pages.len();
                let mut missing = Vec::new();
                let wanted = WantedRows::Range(wanted.clone());
                parts.state.list_missing(&chunk, &wanted, 0, &mut missing);
                read.extents().set_missing(&mut missing);
                if !read.read_missing() {
                    break;
                }
            }
            assert!(read.rounds() <= rounds, "{} rounds", read.rounds());
        }
        assert_eq!(2, pages);
        assert_eq!(vec![(start, start + length)], read.reads());
        // the pages keep the count of their NULLs, which spares a decode their levels, and not the
        // long values
        for page in progress.chunk(0).state.as_ref().unwrap().pages.iter() {
            let DataPageHeader::V1(header) = &page.header()?.header else {
                panic!("not a V1 page");
            };
            let statistics = header.statistics.as_ref().unwrap();
            assert_eq!(Some(0), statistics.null_count);
            assert_eq!(
                (None, None),
                (statistics.min.as_ref(), statistics.max.as_ref())
            );
            assert_eq!(None, statistics.min_value);
            assert_eq!(None, statistics.max_value);
        }
        Ok(())
    }

    #[test]
    fn wanted_rows_tell_their_gaps() {
        let mut words = [0u64; 5];
        for row in [3usize, 70, 71, 200] {
            words[row / 64] |= 1 << (row % 64);
        }
        for wanted in [
            WantedRows::List { first: 10, offsets: &[3, 70, 71, 200] },
            WantedRows::Bits { first: 10, words: &words },
        ] {
            assert_eq!(211, wanted.end());
            for (rows, expected) in [
                (0..13, false),
                (0..14, true),
                (13..14, true),
                (14..80, false),
                (81..82, true),
                (82..210, false),
                (82..1_000, true),
                (211..1_000, false),
            ] {
                assert_eq!(expected, wanted.has_any(rows.clone()), "{rows:?}");
            }
            assert_eq!(128, wanted.longest_gap(0));
            assert_eq!(110, wanted.longest_gap(100));
            assert_eq!(0, wanted.longest_gap(210));
        }
        let none: [WantedRows; 2] = [
            WantedRows::List { first: 10, offsets: &[] },
            WantedRows::Bits { first: 10, words: &[0; 2] },
        ];
        for wanted in none {
            assert_eq!(0, wanted.end());
            assert!(!wanted.has_any(0..100));
        }
        assert_eq!(5, WantedRows::Range(15..20).longest_gap(10));
        // Duplicate or non-ascending offsets must not underflow.
        assert_eq!(
            14,
            WantedRows::List { first: 0, offsets: &[10, 10, 5, 20] }.longest_gap(0)
        );
    }

    #[test]
    fn chunk_progress_switches_allocator_and_generation_cleanly() -> ParquetResult<()> {
        let file = File::write(WriterVersion::PARQUET_1_0, Compression::SNAPPY, None, true);
        let reader = SerializedFileReader::new(bytes::Bytes::from(file.parquet.clone())).unwrap();
        let (start, len) = reader.metadata().row_group(0).column(0).byte_range();
        let chunk = ColumnChunk {
            bytes: ChunkBytes::from(&file.parquet[start as usize..(start + len) as usize]),
            compression: parquet2::compression::Compression::Snappy,
            descriptor: reconstruct_descriptor(2, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };
        let col_type = ColumnTypeTag::Long.into_type();
        let tas1 = TestAllocatorState::new().with_memory_tracker();
        let tas2 = TestAllocatorState::new().with_memory_tracker();
        let mut progress = DecodeProgress::default();
        let gen0 = progress.generation();
        {
            let parts = progress.chunk(0).begin(
                &chunk,
                0,
                col_type,
                &tas1.allocator(),
                &mut Vec::new(),
                &mut None,
            )?;
            assert!(!parts.state.pages.is_empty());
        }
        assert!(tas1.tracker_used() > 0);
        // Switching to a different allocator must drop the old AcVec (crediting tas1 to 0)
        // and allocate fresh directory memory on tas2.
        {
            let parts = progress.chunk(0).begin(
                &chunk,
                0,
                col_type,
                &tas2.allocator(),
                &mut Vec::new(),
                &mut None,
            )?;
            assert!(!parts.state.pages.is_empty());
        }
        assert_eq!(tas1.tracker_used(), 0);
        assert!(tas2.tracker_used() > 0);
        // forget() bumps generation so ChunkIdentity changes even for identical addresses.
        progress.forget();
        assert_ne!(progress.generation(), gen0);
        assert_eq!(tas2.tracker_used(), 0);
        Ok(())
    }

    fn build_page_index_for_file(
        file: &File,
    ) -> Arc<crate::parquet_read::page_index::FilePageIndex> {
        let tas = TestAllocatorState::new();
        let meta =
            read_metadata_with_size(&mut Cursor::new(&file.parquet), file.parquet.len() as u64)
                .unwrap();
        let pi = crate::parquet_read::page_index::FilePageIndex::from_file_metadata(
            &meta,
            tas.allocator(),
        )
        .unwrap();
        let reader =
            ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size).unwrap();
        let rg = reader.row_group(0).unwrap();
        let rg_rows = rg.num_rows() as usize;
        for col in 0..2 {
            let c = rg.column_chunk(col).unwrap();
            let idx = pi.get_or_load_offset_index_from_file(
                0,
                col,
                &file.parquet,
                c.byte_range_start,
                c.total_compressed,
                rg_rows,
            );
            assert!(idx.is_some(), "expected OffsetIndex for col {col}");
        }
        pi
    }

    /// With OffsetIndex cached, both sub-range and sparse late-materialized packed rows
    /// fetch ONLY dict + touched pages in 1 single IO round with 0 wasted skipped-page bytes.
    #[test]
    fn offset_index_single_round_io_for_range_and_sparse_rows() -> ParquetResult<()> {
        const LARGE: usize = 60_000;
        const LARGE_PAGE: usize = 6_000;
        for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
            for (encoding, is_repeated) in [(None, true), (Some(Encoding::PLAIN), false)] {
                let props = WriterProperties::builder()
                    .set_compression(compression)
                    .set_dictionary_page_size_limit(1 << 20)
                    .set_data_page_row_count_limit(LARGE_PAGE)
                    .set_write_batch_size(LARGE_PAGE);
                let file = File::write_rows(LARGE, props, encoding, is_repeated);
                let pi = build_page_index_for_file(&file);
                let options = ReadOptionsBuilder::new().with_page_index().build();
                let reader = SerializedFileReader::new_with_options(
                    bytes::Bytes::from(file.parquet.clone()),
                    options,
                )
                .unwrap();
                let index = &reader.metadata().offset_index().unwrap()[0];
                let sparse = [18_010i64, 18_300, 44_000];
                let mut sparse_bits = vec![0u64; LARGE.div_ceil(64)];
                for &r in &sparse {
                    sparse_bits[r as usize / 64] |= 1 << (r % 64);
                }
                for (wanted, pages) in [
                    (WantedRows::Range(12_345..13_000), &[2usize][..]),
                    (WantedRows::Range(12_345..18_001), &[2, 3]),
                    (WantedRows::List { first: 0, offsets: &sparse }, &[3, 7]),
                    (WantedRows::Bits { first: 0, words: &sparse_bits }, &[3, 7]),
                ] {
                    let mut expected = vec![false; file.parquet.len()];
                    for (col, col_idx) in index.iter().enumerate() {
                        let locs = col_idx.page_locations();
                        let chunk = reader.metadata().row_group(0).column(col);
                        if let Some(dict_off) = chunk.dictionary_page_offset() {
                            let from = dict_off as usize;
                            let to = locs[0].offset as usize;
                            expected[from..to].fill(true);
                        }
                        for &p in pages {
                            let from = locs[p].offset as usize;
                            let to = from + locs[p].compressed_page_size as usize;
                            expected[from..to].fill(true);
                        }
                    }

                    let tas = TestAllocatorState::new();
                    let pm_reader = ParquetMetaReader::from_file_size(
                        &file.parquet_meta,
                        file.parquet_meta_size,
                    )?;
                    let mut read = ReadFile::new(&file.parquet, 0);
                    let mut progress = DecodeProgress::default();
                    let mut ctx = DecodeContext::new(std::ptr::null(), 0);
                    ctx.progress = &mut progress as *mut DecodeProgress;
                    ctx.page_index = Arc::as_ptr(&pi);
                    loop {
                        list_missing(
                            &mut ctx,
                            &tas.allocator(),
                            read.extents(),
                            &pm_reader,
                            &columns(),
                            0,
                            &wanted,
                        )?;
                        if !read.read_missing() {
                            break;
                        }
                    }
                    let label = format!("{compression:?} {encoding:?} {pages:?}");
                    assert_eq!(1, read.rounds(), "expected single IO round for {label}");
                    let mut actual = vec![false; file.parquet.len()];
                    for (lo, hi) in read.reads() {
                        actual[lo as usize..hi as usize].fill(true);
                    }
                    assert_eq!(
                        expected, actual,
                        "exact byte-for-byte minimal read expected for {label}"
                    );
                    if let WantedRows::Range(range) = &wanted {
                        let mut bufs = RowGroupBuffers::new(tas.allocator());
                        let mut dctx = DecodeContext::new(std::ptr::null(), 0);
                        dctx.progress = &mut progress as *mut DecodeProgress;
                        dctx.page_index = Arc::as_ptr(&pi);
                        decode_row_group(
                            &mut dctx,
                            &mut bufs,
                            ColumnChunkSource::Extents(read.extents()),
                            &pm_reader,
                            &columns(),
                            0,
                            range.start,
                            range.end,
                        )?;
                        file.check(&[(range.start, range.end)], std::slice::from_ref(&bufs));
                    }
                }
            }
        }
        Ok(())
    }

    /// Poisoning skipped prior pages proves O(1) seek jumps straight to target page offsets
    /// in BOTH non-windowed (no DecodeProgress) and windowed (DecodeProgress) decode paths.
    #[test]
    fn offset_index_direct_seek_skips_poisoned_prior_pages() -> ParquetResult<()> {
        for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
            for (encoding, is_repeated) in [(None, true), (Some(Encoding::PLAIN), false)] {
                let file = File::write(
                    WriterVersion::PARQUET_1_0,
                    compression,
                    encoding,
                    is_repeated,
                );
                let pi = build_page_index_for_file(&file);
                let mut poisoned = file.parquet.clone();
                // Poison pages 0..5 of both columns (leaving dict pages and pages 5..10 intact).
                let pm_reader =
                    ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
                let rg = pm_reader.row_group(0)?;
                for col in 0..2 {
                    let c = rg.column_chunk(col)?;
                    let oi = pi.get_cached_offset_index(0, col).unwrap();
                    assert!(oi.pages.len() >= 10);
                    for p in 0..5 {
                        let start = c.byte_range_start as usize + oi.pages[p].rel_offset;
                        let end = start + oi.pages[p].compressed_size;
                        poisoned[start..end].fill(0xEE);
                    }
                }
                let tas = TestAllocatorState::new();

                // 1. Non-windowed path (ctx.progress == null)
                {
                    let mut bufs = RowGroupBuffers::new(tas.allocator());
                    let mut ctx = DecodeContext::new(poisoned.as_ptr(), poisoned.len() as u64);
                    ctx.page_index = Arc::as_ptr(&pi);
                    decode_row_group(
                        &mut ctx,
                        &mut bufs,
                        ColumnChunkSource::File(&poisoned),
                        &pm_reader,
                        &columns(),
                        0,
                        550,
                        750,
                    )?;
                    file.check(&[(550, 750)], std::slice::from_ref(&bufs));
                }

                // 2. Windowed path (with DecodeProgress)
                {
                    let mut progress = DecodeProgress::default();
                    let mut bufs = RowGroupBuffers::new(tas.allocator());
                    let mut ctx = DecodeContext::new(poisoned.as_ptr(), poisoned.len() as u64);
                    ctx.progress = &mut progress as *mut DecodeProgress;
                    ctx.page_index = Arc::as_ptr(&pi);
                    decode_row_group(
                        &mut ctx,
                        &mut bufs,
                        ColumnChunkSource::File(&poisoned),
                        &pm_reader,
                        &columns(),
                        0,
                        550,
                        750,
                    )?;
                    file.check(&[(550, 750)], std::slice::from_ref(&bufs));
                    assert!(
                        progress.decompressed_pages() <= 8,
                        "only pages overlapping [550, 750) (+ dicts) should decompress, got {}",
                        progress.decompressed_pages()
                    );
                }
            }
        }
        Ok(())
    }

    /// A crafted OffsetIndex whose byte ranges sit inside chunk bounds but point at invalid
    /// Thrift page headers must fall back silently to read_directory() and decode exact values.
    #[test]
    fn corrupt_offset_index_falls_back_silently_to_read_directory() -> ParquetResult<()> {
        let file = File::write(WriterVersion::PARQUET_1_0, Compression::LZ4_RAW, None, true);
        let tas = TestAllocatorState::new();
        let reader = SerializedFileReader::new(bytes::Bytes::from(file.parquet.clone())).unwrap();
        let (start, len) = reader.metadata().row_group(0).column(0).byte_range();
        let chunk = ColumnChunk {
            bytes: ChunkBytes::from(&file.parquet[start as usize..(start + len) as usize]),
            compression: parquet2::compression::Compression::Lz4Raw,
            descriptor: reconstruct_descriptor(2, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };
        let col_type = ColumnTypeTag::Long.into_type();
        // Shift offset by +5 bytes so header parsing fails at page 0.
        let mut pages = crate::allocator::AcVec::new_in(tas.allocator());
        pages.push(crate::parquet_read::page_index::ValidatedPageLocation {
            rel_offset: 5,
            compressed_size: (len as usize).saturating_sub(5),
            first_row_index: 0,
            row_count: ROWS,
        })?;
        let bad_oi = crate::parquet_read::page_index::ValidatedOffsetIndex {
            pages,
            dict_range: None,
            rg_row_count: ROWS,
        };
        let mut progress = DecodeProgress::default();
        let parts = progress.chunk(0).begin_with_offset_index(
            &chunk,
            0,
            col_type,
            &tas.allocator(),
            &mut Vec::new(),
            &mut None,
            Some(&bad_oi),
        )?;
        assert!(parts.state.has_offset_index);
        let mut decompressed = 0u64;
        let ok = parts.state.ensure_page_headers(
            &chunk,
            col_type,
            0..1,
            &mut Vec::new(),
            &mut None,
            &mut decompressed,
        )?;
        assert!(!ok, "corrupt offset index must trigger fallback");
        assert!(
            !parts.state.has_offset_index,
            "fallback must clear has_offset_index"
        );
        assert!(
            parts.state.pages.len() >= 10,
            "fallback read_directory must populate all real pages"
        );
        Ok(())
    }

    /// Finding #2 & #4: A syntactically valid OffsetIndex with shifted `first_row_index` or
    /// mismatched page header in explicit-IO (`FileExtents`) mode must trigger fallback inside
    /// `list_missing`, mark the column's OffsetIndex absent, fetch sequential bytes cleanly,
    /// and decode exact rows without failing with InvalidLayout.
    #[test]
    fn corrupt_offset_index_in_explicit_io_falls_back_and_decodes_exact_rows() -> ParquetResult<()>
    {
        use crate::parquet_read::decode_progress::{sliced_page_row_count, SlicedPage};
        use crate::parquet_read::page_index::{
            FilePageIndex, ValidatedOffsetIndex, ValidatedPageLocation,
        };
        use parquet_format_safe::thrift::protocol::TCompactOutputProtocol;
        use parquet_format_safe::{
            ColumnChunk as TColumnChunk, FileMetaData as TFileMetaData,
            OffsetIndex as TOffsetIndex, PageLocation, RowGroup as TRowGroup,
        };

        let file = File::write(WriterVersion::PARQUET_1_0, Compression::LZ4_RAW, None, true);
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let pm_reader =
            ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let rg = pm_reader.row_group(0)?;
        let c0 = rg.column_chunk(0)?;
        let chunk_start = c0.byte_range_start;
        let chunk_len = c0.total_compressed;

        let chunk_slice = &file.parquet[chunk_start as usize..(chunk_start + chunk_len) as usize];
        let real_chunk = ColumnChunk {
            bytes: ChunkBytes::from(chunk_slice),
            compression: parquet2::compression::Compression::Lz4Raw,
            descriptor: reconstruct_descriptor(2, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };
        let mut real_locs: Vec<(usize, usize, usize)> = Vec::new();
        let mut off = 0usize;
        let mut row_cursor = 0usize;
        while off < chunk_slice.len() {
            let Some((page, body)) = real_chunk.read_header_at(off)? else {
                break;
            };
            if let SlicedPage::Data(dp) = page {
                let rc = sliced_page_row_count(&dp, ColumnTypeTag::Long.into_type()).unwrap();
                real_locs.push((off, body.end - off, row_cursor));
                row_cursor += rc;
            }
            off = body.end;
        }
        assert!(real_locs.len() >= 4, "need multi-page column");

        // Case A: shifted offset (+3 bytes) so header parsing fails when page bytes arrive.
        let shifted_offset_locs = vec![PageLocation::new(
            (chunk_start + 3) as i64,
            (chunk_len - 3) as i32,
            0,
        )];

        // Case B: valid page offsets & compressed sizes, but shifted first_row_index (+1 row
        // on a page overlapping the requested 400..700 range) so hdr_rows != loc.row_count
        // (Finding #4).
        let overlap_idx = real_locs
            .iter()
            .position(|&(_, _, first_row)| first_row >= 400)
            .unwrap_or(1)
            .max(1);
        let mut shifted_row_locs = Vec::new();
        for (idx, &(rel_off, plen, first_row)) in real_locs.iter().enumerate() {
            let bad_first_row = if idx == overlap_idx {
                first_row + 1
            } else {
                first_row
            };
            shifted_row_locs.push(PageLocation::new(
                (chunk_start + rel_off as u64) as i64,
                plen as i32,
                bad_first_row as i64,
            ));
        }

        // Case C: valid page offsets & first_row_index, but wrong compressed_page_size (-4 bytes
        // on a page overlapping 400..700), which leaves a gap before the next page: the index is
        // rejected as a whole.
        let mut bad_size_locs = Vec::new();
        for (idx, &(rel_off, plen, first_row)) in real_locs.iter().enumerate() {
            let bad_len = if idx == overlap_idx && plen > 4 {
                plen - 4
            } else {
                plen
            };
            bad_size_locs.push(PageLocation::new(
                (chunk_start + rel_off as u64) as i64,
                bad_len as i32,
                first_row as i64,
            ));
        }

        // Case D: as case C, but the next page starts 4 bytes early and closes the gap, so only
        // page_len != range.len() triggers fallback.
        let mut early_locs = bad_size_locs.clone();
        early_locs[overlap_idx + 1].offset -= 4;
        early_locs[overlap_idx + 1].compressed_page_size += 4;

        for (case_name, locs, is_contiguous) in [
            ("bad_offset", shifted_offset_locs, true),
            ("shifted_first_row_index", shifted_row_locs, true),
            ("bad_compressed_size", bad_size_locs, false),
            ("early_page", early_locs, true),
        ] {
            let mut oi_bytes = Vec::new();
            {
                let mut proto = TCompactOutputProtocol::new(&mut oi_bytes);
                TOffsetIndex::new(locs)
                    .write_to_out_protocol(&mut proto)
                    .unwrap();
            }
            let oi_off = file.parquet.len() as u64;
            let fake_meta = TFileMetaData {
                version: 1,
                schema: vec![],
                num_rows: ROWS as i64,
                row_groups: vec![TRowGroup {
                    columns: vec![
                        TColumnChunk {
                            file_path: None,
                            file_offset: 0,
                            meta_data: None,
                            offset_index_offset: Some(oi_off as i64),
                            offset_index_length: Some(oi_bytes.len() as i32),
                            column_index_offset: None,
                            column_index_length: None,
                            crypto_metadata: None,
                            encrypted_column_metadata: None,
                        },
                        TColumnChunk {
                            file_path: None,
                            file_offset: 0,
                            meta_data: None,
                            offset_index_offset: None,
                            offset_index_length: None,
                            column_index_offset: None,
                            column_index_length: None,
                            crypto_metadata: None,
                            encrypted_column_metadata: None,
                        },
                    ],
                    total_byte_size: file.parquet.len() as i64,
                    num_rows: ROWS as i64,
                    sorting_columns: None,
                    file_offset: None,
                    total_compressed_size: None,
                    ordinal: None,
                }],
                key_value_metadata: None,
                created_by: None,
                column_orders: None,
                encryption_algorithm: None,
                footer_signing_key_metadata: None,
            };
            let mut footer_bytes = Vec::new();
            {
                let mut proto = TCompactOutputProtocol::new(&mut footer_bytes);
                fake_meta.write_to_out_protocol(&mut proto).unwrap();
            }
            let pi = FilePageIndex::from_thrift_footer(&footer_bytes, 1, 2, alloc.clone()).unwrap();
            pi.load_offset_indexes_from_buffers(
                0,
                &[0],
                oi_off + oi_bytes.len() as u64,
                ROWS,
                &[(oi_off, oi_bytes.as_slice())],
                |_| Some((chunk_start, chunk_len)),
            );
            assert_eq!(
                pi.get_cached_offset_index(0, 0).is_some(),
                is_contiguous,
                "{case_name}: a corrupt OffsetIndex whose pages follow each other should pass \
                 the initial structural check"
            );

            let mut read = ReadFile::new(&file.parquet, 0);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut ctx = DecodeContext::new(std::ptr::null(), 0);
            ctx.progress = &mut progress as *mut DecodeProgress;
            ctx.page_index = Arc::as_ptr(&pi);
            let wanted = WantedRows::Range(400..700);
            let mut rounds = 0usize;
            loop {
                rounds += 1;
                assert!(rounds < 64, "{case_name}: list_missing failed to converge");
                list_missing(
                    &mut ctx,
                    &alloc,
                    read.extents(),
                    &pm_reader,
                    &columns(),
                    0,
                    &wanted,
                )?;
                if !read.read_missing() {
                    break;
                }
            }
            assert!(
                pi.get_cached_offset_index(0, 0).is_none(),
                "{case_name}: corrupt OffsetIndex must be marked permanently absent"
            );

            let mut bufs = RowGroupBuffers::new(alloc.clone());
            let decoded = decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::Extents(read.extents()),
                &pm_reader,
                &columns(),
                0,
                400,
                700,
            )?;
            assert_eq!(decoded, 700 - 400);
            file.check(&[(400, 700)], std::slice::from_ref(&bufs));
        }

        // Also verify direct-seek path rejects shifted_first_row_index and falls back cleanly.
        let mut bad_pages = crate::allocator::AcVec::new_in(alloc.clone());
        for (idx, &(rel_off, plen, first_row)) in real_locs.iter().enumerate() {
            let bad_first_row = if idx == 1 { first_row + 1 } else { first_row };
            let next_first_row = if idx + 1 < real_locs.len() {
                if idx + 1 == 1 {
                    real_locs[idx + 1].2 + 1
                } else {
                    real_locs[idx + 1].2
                }
            } else {
                ROWS
            };
            bad_pages.push(ValidatedPageLocation {
                rel_offset: rel_off,
                compressed_size: plen,
                first_row_index: bad_first_row,
                row_count: next_first_row - bad_first_row,
            })?;
        }
        let bad_oi = ValidatedOffsetIndex {
            pages: bad_pages,
            dict_range: None,
            rg_row_count: ROWS,
        };
        let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
        let mut bufs = crate::parquet_read::ColumnChunkBuffers::new(alloc.clone());
        let col_info = crate::parquet::qdb_metadata::QdbMetaCol {
            id: Some(0),
            column_type: ColumnTypeTag::Long.into_type(),
            column_top: 0,
            format: None,
            ascii: None,
        };
        let decoded = crate::parquet_read::decode_column::decode_column_chunk_with_options(
            &mut ctx,
            &mut bufs,
            real_chunk,
            col_info,
            crate::parquet_read::decode_column::DecodeColumnOptions {
                row_lo: 0,
                row_hi: 250,
                column_name: "l",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: None,
                offset_index: Some(&bad_oi),
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: false,
                want_dict_codes: false,
                want_aux_only: false,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: true,
            },
        )?;
        assert_eq!(decoded, ROWS);
        let vals = unsafe { std::slice::from_raw_parts(bufs.data_ptr as *const i64, 250) };
        for (idx, &v) in vals.iter().enumerate() {
            let expected = if idx % 7 == 0 { i64::MIN } else { idx as i64 };
            assert_eq!(v, expected, "direct-seek fallback row {idx} mismatch");
        }
        Ok(())
    }

    /// A column chunk with mixed dictionary-encoded pages and PLAIN fallback pages
    /// decoded in explicit-IO (`FileExtents`) mode with a sparse filtered window skipping
    /// intermediate pages must:
    /// 1) hydrate headers ONLY for pages overlapping `wanted` (no `InvalidLayout` on unread pages),
    /// 2) preserve the cached `OffsetIndex` (do NOT mark it permanently absent when `ready == 0`),
    /// 3) check `is_dictionary` / `can_dict_codes` strictly against pages overlapping `wanted`.
    #[test]
    fn mixed_dict_and_plain_pages_in_extents_preserve_offset_index() -> ParquetResult<()> {
        use crate::parquet_read::decode_progress::{sliced_page_row_count, SlicedPage};
        use std::ops::Range;
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_compression(Compression::LZ4_RAW)
            .set_data_page_row_count_limit(50)
            .set_write_batch_size(50)
            .set_dictionary_page_size_limit(256);
        let file = File::write_rows(ROWS, props, None, false);
        let pi = build_page_index_for_file(&file);
        let pm_reader =
            ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let rg = pm_reader.row_group(0)?;
        let v_chunk_raw = rg.column_chunk(1)?;
        let v_start = v_chunk_raw.byte_range_start as usize;
        let v_len = v_chunk_raw.total_compressed as usize;
        let v_slice = &file.parquet[v_start..v_start + v_len];

        // Confirm the generated varchar chunk genuinely has a dictionary page, >=1 dict data page,
        // and >=2 PLAIN fallback data pages.
        let v_full_chunk = ColumnChunk {
            bytes: ChunkBytes::from(v_slice),
            compression: parquet2::compression::Compression::Lz4Raw,
            descriptor: reconstruct_descriptor(6, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };
        let mut dict_pages = 0usize;
        let mut rle_dict_data_pages: Vec<Range<usize>> = Vec::new();
        let mut plain_data_pages: Vec<Range<usize>> = Vec::new();
        let mut off = 0usize;
        let mut row_cursor = 0usize;
        while off < v_slice.len() {
            let Some((page, body)) = v_full_chunk.read_header_at(off)? else {
                break;
            };
            match page {
                SlicedPage::Dict(_) => dict_pages += 1,
                SlicedPage::Data(dp) => {
                    let rc = sliced_page_row_count(&dp, ColumnTypeTag::VarcharSlice.into_type())
                        .unwrap();
                    let range = row_cursor..row_cursor + rc;
                    if matches!(
                        dp.encoding(),
                        parquet2::encoding::Encoding::RleDictionary
                            | parquet2::encoding::Encoding::PlainDictionary
                    ) {
                        rle_dict_data_pages.push(range);
                    } else {
                        plain_data_pages.push(range);
                    }
                    row_cursor += rc;
                }
            }
            off = body.end;
        }
        assert_eq!(dict_pages, 1, "expected 1 dictionary page");
        assert!(
            !rle_dict_data_pages.is_empty(),
            "expected >= 1 dict-encoded data page"
        );
        assert!(
            plain_data_pages.len() >= 3,
            "expected >= 3 PLAIN fallback data pages, got {}",
            plain_data_pages.len()
        );
        assert!(
            pi.get_cached_offset_index(0, 1).is_some(),
            "expected valid cached OffsetIndex for column 1"
        );

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let v_cols = [(1i32, ColumnTypeTag::VarcharSlice.into_type())];

        // Subtest A: sparse filter hitting first dict page AND last PLAIN page, skipping
        // middle unread pages completely.
        let hit_dict_row = rle_dict_data_pages[0].start as i64 + 1;
        let hit_last_plain_row = plain_data_pages.last().unwrap().start as i64 + 1;
        let sparse_rows = [hit_dict_row, hit_last_plain_row];
        {
            let mut read = ReadFile::new(&file.parquet, 0);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut ctx = DecodeContext::new(std::ptr::null(), 0);
            ctx.progress = &mut progress as *mut DecodeProgress;
            ctx.page_index = Arc::as_ptr(&pi);
            ctx.allow_borrowed_data = true;
            let wanted = WantedRows::List { first: 0, offsets: &sparse_rows };
            loop {
                list_missing(
                    &mut ctx,
                    &alloc,
                    read.extents(),
                    &pm_reader,
                    &v_cols,
                    0,
                    &wanted,
                )?;
                if !read.read_missing() {
                    break;
                }
            }
            let mut bufs = RowGroupBuffers::new(alloc.clone());
            let decoded = decode_row_group_filtered::<false>(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::Extents(read.extents()),
                &pm_reader,
                0,
                &v_cols,
                0,
                0,
                ROWS,
                &sparse_rows,
            )?;
            assert_eq!(decoded, sparse_rows.len());
            assert!(
                pi.get_cached_offset_index(0, 1).is_some(),
                "OffsetIndex must remain cached when skipping unread pages"
            );
            let actual: Vec<Option<String>> = bufs.column_bufs[0]
                .aux_vec
                .as_chunks::<16>()
                .0
                .iter()
                .map(|entry| read_varchar_slice(entry))
                .collect();
            let expected: Vec<Option<String>> = sparse_rows
                .iter()
                .map(|&r| (r % 5 != 0).then(|| varchar(r as usize, false)))
                .collect();
            assert_eq!(actual, expected);
        }

        // Subtest B: filter hitting ONLY a PLAIN fallback page with `dict_columns` requested.
        // Neither the dictionary page nor the earlier dict/PLAIN pages are fetched or needed;
        // decode must succeed without InvalidLayout and keep OffsetIndex intact.
        let plain_only_row = plain_data_pages.last().unwrap().start as i64 + 2;
        let plain_rows = [plain_only_row];
        {
            let mut read = ReadFile::new(&file.parquet, 0);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut ctx = DecodeContext::new(std::ptr::null(), 0);
            ctx.progress = &mut progress as *mut DecodeProgress;
            ctx.page_index = Arc::as_ptr(&pi);
            ctx.allow_borrowed_data = true;
            let dict_word = [1u64];
            ctx.dict_columns_ptr = dict_word.as_ptr();
            ctx.dict_columns_words = 1;
            let wanted = WantedRows::List { first: 0, offsets: &plain_rows };
            loop {
                list_missing(
                    &mut ctx,
                    &alloc,
                    read.extents(),
                    &pm_reader,
                    &v_cols,
                    0,
                    &wanted,
                )?;
                if !read.read_missing() {
                    break;
                }
            }
            let mut bufs = RowGroupBuffers::new(alloc.clone());
            let decoded = decode_row_group_filtered::<false>(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::Extents(read.extents()),
                &pm_reader,
                0,
                &v_cols,
                0,
                0,
                ROWS,
                &plain_rows,
            )?;
            assert_eq!(decoded, 1);
            assert!(
                pi.get_cached_offset_index(0, 1).is_some(),
                "OffsetIndex must remain cached on PLAIN-only window"
            );
            assert_eq!(
                bufs.column_bufs[0].dict_id, 0,
                "PLAIN-only window must not emit dict codes"
            );
            let actual = read_varchar_slice(&bufs.column_bufs[0].aux_vec[0..16]);
            let expected =
                (plain_only_row % 5 != 0).then(|| varchar(plain_only_row as usize, false));
            assert_eq!(actual, expected);
        }
        Ok(())
    }

    /// `ensure_dict_header` must compare `page_len <= dict.range.len()`, NOT
    /// `dict.range.end`, so a dict page starting at a non-zero offset whose header reports a
    /// page length exceeding `dict.range.len()` (yet `<= dict.range.end`) is rejected.
    #[test]
    fn ensure_dict_header_checks_dict_range_len_not_end() -> ParquetResult<()> {
        use crate::parquet_read::decode_progress::SlicedPage;
        use crate::parquet_read::page_index::{ValidatedOffsetIndex, ValidatedPageLocation};

        let file = File::write(WriterVersion::PARQUET_1_0, Compression::LZ4_RAW, None, true);
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let pm_reader =
            ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let c1 = pm_reader.row_group(0)?.column_chunk(1)?;
        let v_start = c1.byte_range_start as usize;
        let v_len = c1.total_compressed as usize;
        let v_slice = &file.parquet[v_start..v_start + v_len];

        // Find exact dictionary page length at offset 0 of v_slice.
        let v_chunk_orig = ColumnChunk {
            bytes: ChunkBytes::from(v_slice),
            compression: parquet2::compression::Compression::Lz4Raw,
            descriptor: reconstruct_descriptor(6, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };
        let (SlicedPage::Dict(_), dict_body) = v_chunk_orig.read_header_at(0)?.unwrap() else {
            panic!("expected dict page at offset 0");
        };
        let real_dict_len = dict_body.end;
        assert!(real_dict_len > 16);
        let (SlicedPage::Data(_), data_body) = v_chunk_orig.read_header_at(real_dict_len)?.unwrap()
        else {
            panic!("expected data page after dict page");
        };
        let first_data_len = data_body.end - real_dict_len;
        assert!(first_data_len >= 4);

        // Prepend a valid data page (`first_data_len` bytes) before `v_slice` so offset 0
        // holds valid Thrift pages with a single dictionary page when `fallback_to_read_directory`
        // runs, then claim `dict_range = prefix .. prefix + (real_dict_len - 4)`.
        // Here `real_dict_len > dict.range.len()` (real_dict_len - 4),
        // yet `real_dict_len <= dict.range.end` (first_data_len + real_dict_len - 4)!
        let prefix = first_data_len;
        let mut padded = Vec::with_capacity(prefix + v_slice.len());
        padded.extend_from_slice(&v_slice[real_dict_len..real_dict_len + first_data_len]);
        padded.extend_from_slice(v_slice);
        let padded_chunk = ColumnChunk {
            bytes: ChunkBytes::from(padded.as_slice()),
            compression: parquet2::compression::Compression::Lz4Raw,
            descriptor: reconstruct_descriptor(6, 0, 0, 1, parquet2::schema::Repetition::Optional),
            num_values: ROWS as i64,
        };

        let bad_dict_end = prefix + real_dict_len - 4;
        assert!(real_dict_len > bad_dict_end - prefix);
        assert!(real_dict_len <= bad_dict_end);

        let mut pages = crate::allocator::AcVec::new_in(alloc.clone());
        pages.push(ValidatedPageLocation {
            rel_offset: bad_dict_end,
            compressed_size: padded.len() - bad_dict_end,
            first_row_index: 0,
            row_count: ROWS,
        })?;
        let bad_oi = ValidatedOffsetIndex {
            pages,
            dict_range: Some(prefix..bad_dict_end),
            rg_row_count: ROWS,
        };

        let mut progress = DecodeProgress::default();
        let col_type = ColumnTypeTag::VarcharSlice.into_type();
        let parts = progress.chunk(1).begin_with_offset_index(
            &padded_chunk,
            0,
            col_type,
            &alloc,
            &mut Vec::new(),
            &mut None,
            Some(&bad_oi),
        )?;
        assert!(parts.state.has_offset_index);
        let mut decompressed = 0u64;
        let ok = parts.state.ensure_dict_header(
            &padded_chunk,
            col_type,
            &mut Vec::new(),
            &mut None,
            &mut decompressed,
        )?;
        assert!(
            !ok,
            "ensure_dict_header must reject page_len ({real_dict_len}) > dict.range.len() ({})",
            bad_dict_end - prefix
        );
        assert!(
            !parts.state.has_offset_index,
            "rejection must trigger fallback clearing has_offset_index"
        );
        Ok(())
    }

    /// The pages of a chunk that holds `parts` one after the other, each a dictionary page and data
    /// pages of `PAGE_ROWS` rows, or that dictionary page alone when the part has no rows: what
    /// QuestDB 9.3.1 wrote for a row group with the rows of several partitions. Returns the bytes
    /// and the index of the data pages that such a file has.
    fn chunk_of_parts(
        parts: &[(&str, usize)],
        compression: Compression,
    ) -> (Vec<u8>, Vec<PageLocation>) {
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![Arc::new(
                    Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                        .with_repetition(Repetition::OPTIONAL)
                        .build()
                        .unwrap(),
                )])
                .build()
                .unwrap(),
        );
        let (mut chunk, mut pages, mut rows) = (Vec::new(), Vec::new(), 0);
        for &(name, part_rows) in parts {
            let props = WriterProperties::builder()
                .set_writer_version(WriterVersion::PARQUET_1_0)
                .set_compression(compression)
                .set_data_page_row_count_limit(PAGE_ROWS)
                .set_write_batch_size(PAGE_ROWS);
            let mut cursor = Cursor::new(Vec::new());
            let mut writer =
                SerializedFileWriter::new(&mut cursor, schema.clone(), Arc::new(props.build()))
                    .unwrap();
            let mut rg = writer.next_row_group().unwrap();
            let mut column = rg.next_column().unwrap().unwrap();
            let values: Vec<ByteArray> = (0..part_rows.max(1))
                .filter_map(|row| part_value(name, row))
                .map(|value| ByteArray::from(value.as_str()))
                .collect();
            let defs: Vec<i16> = (0..part_rows.max(1))
                .map(|row| i16::from(part_value(name, row).is_some()))
                .collect();
            column
                .typed::<ByteArrayType>()
                .write_batch(&values, Some(&defs), None)
                .unwrap();
            column.close().unwrap();
            rg.close().unwrap();
            writer.close().unwrap();
            let file = cursor.into_inner();
            let options = ReadOptionsBuilder::new().with_page_index().build();
            let reader =
                SerializedFileReader::new_with_options(bytes::Bytes::from(file.clone()), options)
                    .unwrap();
            let index = &reader.metadata().offset_index().unwrap()[0][0].page_locations;
            let (start, len) = reader.metadata().row_group(0).column(0).byte_range();
            let first_page = index[0].offset as usize;
            let end = match part_rows {
                0 => first_page,
                _ => (start + len) as usize,
            };
            if part_rows > 0 {
                pages.extend(index.iter().map(|page| PageLocation {
                    offset: page.offset - start as i64 + chunk.len() as i64,
                    compressed_page_size: page.compressed_page_size,
                    first_row_index: page.first_row_index + rows as i64,
                }));
            }
            chunk.extend_from_slice(&file[start as usize..end]);
            rows += part_rows;
        }
        (chunk, pages)
    }

    /// The value of row `row` of the part `name`: NULL in every 5th row, and one of 13.
    fn part_value(name: &str, row: usize) -> Option<String> {
        (!row.is_multiple_of(5)).then(|| format!("{name}-{:03}", row % 13))
    }

    /// A page indexes the dictionary before it, whatever the path that reads the chunk and whatever
    /// the index of the file tells of its pages: a decode in windows or not, of a range or of the
    /// rows of a filter, of values or of dictionary codes.
    #[test]
    fn a_page_reads_the_dictionary_before_it() -> ParquetResult<()> {
        let column_type = ColumnTypeTag::VarcharSlice.into_type();
        for (name, parts) in [
            (
                "a dictionary for each partition",
                &[("alpha", 300), ("beta", 250), ("gamma", 200)][..],
            ),
            ("two dictionaries first", &[("alpha", 0), ("beta", 400)][..]),
            (
                "two dictionaries between pages",
                &[("alpha", 200), ("beta", 0), ("gamma", 200)][..],
            ),
        ] {
            let values: Vec<Option<String>> = parts
                .iter()
                .flat_map(|&(name, rows)| (0..rows).map(move |row| part_value(name, row)))
                .collect();
            let rows = values.len();
            for compression in [Compression::UNCOMPRESSED, Compression::LZ4_RAW] {
                let (bytes, pages) = chunk_of_parts(parts, compression);
                let index = serialize_offset_index(pages);
                let tas = TestAllocatorState::new();
                // what a reader takes from the index of such a file
                let offset_index = parse_and_validate_offset_index(
                    &index,
                    0,
                    bytes.len() as u64,
                    rows,
                    &tas.allocator(),
                );
                let chunk = || ColumnChunk {
                    bytes: ChunkBytes::from(bytes.as_slice()),
                    compression: match compression {
                        Compression::UNCOMPRESSED => Uncompressed,
                        _ => parquet2::compression::Compression::Lz4Raw,
                    },
                    descriptor: reconstruct_descriptor(
                        6,
                        0,
                        0,
                        1,
                        parquet2::schema::Repetition::Optional,
                    ),
                    num_values: rows as i64,
                };
                let col_info = QdbMetaCol {
                    column_type,
                    column_top: 0,
                    format: None,
                    ascii: Some(true),
                    id: None,
                };
                // the rows a window reads: all, those of one page, those of two dictionaries
                for (lo, hi) in [(0, rows), (220, 280), (150, 350), (rows - 20, rows)] {
                    let every_third: Vec<i64> = (0..(hi - lo) as i64).step_by(3).collect();
                    for (has_index, is_windowed, is_filtered, want_dict_codes) in
                        (0..16).map(|at| (at & 1 != 0, at & 2 != 0, at & 4 != 0, at & 8 != 0))
                    {
                        let case = format!(
                            "{name}, {compression:?}, rows {lo}..{hi}, index {has_index}, \
                             window {is_windowed}, filter {is_filtered}, codes {want_dict_codes}"
                        );
                        let mut ctx = DecodeContext::new(bytes.as_ptr(), bytes.len() as u64);
                        let mut bufs = ColumnChunkBuffers::new(tas.allocator());
                        let mut progress = DecodeProgress::default();
                        let mut window_pages = WindowPages::default();
                        let opts = DecodeColumnOptions {
                            row_lo: lo,
                            row_hi: hi,
                            column_name: "v",
                            row_group_index: 0,
                            reset_bufs: true,
                            records_top_rows: false,
                            window: is_windowed.then(|| {
                                let (chunk_progress, pool) = progress.chunk_and_pool(0);
                                WindowDecode {
                                    progress: chunk_progress,
                                    pages: &mut window_pages,
                                    pool,
                                }
                            }),
                            offset_index: offset_index.as_ref().filter(|_| has_index),
                            page_index: None,
                            col_index: 0,
                            allow_borrowed_data: false,
                            allow_borrowed_varchar: true,
                            want_dict_codes,
                            want_aux_only: false,
                            defer_varchar_slice_fixup: false,
                            is_returning_chunk_rows: false,
                        };
                        let expected: Vec<Option<String>> = if is_filtered {
                            decode_column_chunk_filtered_with_options::<false>(
                                &mut ctx,
                                &mut bufs,
                                chunk(),
                                col_info,
                                &every_third,
                                opts,
                            )
                            .unwrap_or_else(|error| panic!("{case}: {error}"));
                            values[lo..hi].iter().step_by(3).cloned().collect()
                        } else {
                            decode_column_chunk_with_options(
                                &mut ctx,
                                &mut bufs,
                                chunk(),
                                col_info,
                                opts,
                            )
                            .unwrap_or_else(|error| panic!("{case}: {error}"));
                            values[lo..hi].to_vec()
                        };
                        assert_eq!(expected, read_varchars(&bufs), "{case}");
                    }
                }
            }
        }
        Ok(())
    }

    /// The values of the rows of `bufs`, decoded to VarcharSlice entries or to dictionary codes.
    fn read_varchars(bufs: &ColumnChunkBuffers) -> Vec<Option<String>> {
        // SAFETY: a decode leaves the address and the size of the entries, which the buffers keep.
        let aux = unsafe { std::slice::from_raw_parts(bufs.aux_ptr, bufs.aux_size) };
        let entries = aux.as_chunks::<16>().0;
        if bufs.dict_id == 0 {
            return entries.iter().map(|e| read_varchar_slice(e)).collect();
        }
        let codes = bufs.data_vec.as_chunks::<4>().0.iter();
        codes
            .map(|code| usize::try_from(i32::from_le_bytes(*code)).ok())
            .map(|code| code.and_then(|code| read_varchar_slice(&entries[code])))
            .collect()
    }

    #[test]
    fn partial_aux_only_then_full_decode_lists_missing_and_succeeds() -> ParquetResult<()> {
        use parquet::basic::{Compression as P1Compression, Encoding as P1Encoding};

        const ROWS: usize = 2_000;
        let values: Vec<Option<String>> = (0..ROWS)
            .map(|i| match i % 17 {
                0 => None,
                1 => Some(String::new()),
                2 => Some(format!("utf8_é_{i}")),
                _ => Some(format!("row_{i:05}_{}", "p".repeat(512))),
            })
            .collect();

        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(
                Type::primitive_type_builder("v", PhysicalType::BYTE_ARRAY)
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            )])
            .build()
            .unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(parquet::file::properties::WriterVersion::PARQUET_2_0)
            .set_compression(P1Compression::LZ4_RAW)
            .set_dictionary_enabled(false)
            .set_encoding(P1Encoding::DELTA_LENGTH_BYTE_ARRAY)
            .set_data_page_size_limit(4 * 1024 * 1024)
            .set_write_batch_size(512)
            .build();
        let mut cursor = Cursor::new(Vec::new());
        let mut writer =
            SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
        let mut group = writer.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        let mut def_levels = Vec::with_capacity(ROWS);
        let mut batch_vals = Vec::with_capacity(ROWS);
        for v in &values {
            match v {
                Some(s) => {
                    def_levels.push(1i16);
                    batch_vals.push(ByteArray::from(s.as_str()));
                }
                None => def_levels.push(0i16),
            }
        }
        column
            .typed::<ByteArrayType>()
            .write_batch(&batch_vals, Some(&def_levels), None)
            .unwrap();
        column.close().unwrap();
        let group = group.close().unwrap();
        writer.close().unwrap();
        let bytes = cursor.into_inner();
        let (start, length) = group.column(0).byte_range();
        let col_type = ColumnTypeTag::VarcharSlice.into_type();
        let col_info = QdbMetaCol {
            column_type: col_type,
            column_top: 0,
            format: None,
            ascii: Some(false),
            id: None,
        };
        fn make_chunk<'a>(
            read: &'a ReadFile,
            start: usize,
            length: usize,
        ) -> ParquetResult<ColumnChunk<'a>> {
            Ok(ColumnChunk {
                bytes: ChunkBytes::read(read.extents(), start, length)?,
                compression: parquet2::compression::Compression::Lz4Raw,
                descriptor: reconstruct_descriptor(
                    6,
                    0,
                    0,
                    1,
                    parquet2::schema::Repetition::Optional,
                ),
                num_values: ROWS as i64,
            })
        }

        let tas = TestAllocatorState::new();
        let mut progress = DecodeProgress::default();
        progress.begin(false);
        let mut window_pages = WindowPages::default();
        let mut ctx = DecodeContext::new(std::ptr::null(), 0);
        let mut bufs = ColumnChunkBuffers::new(tas.allocator());

        // Phase 1: list missing + decode window 0..800 in aux-only mode (caches partial SharedPage).
        let mut read1 = ReadFile::new(&bytes, 0);
        loop {
            let chunk = make_chunk(&read1, start as usize, length as usize)?;
            let parts = progress.chunk(0).begin(
                &chunk,
                0,
                col_type,
                &tas.allocator(),
                &mut ctx.decompress_buffer,
                &mut ctx.zstd_dctx,
            )?;
            let mut missing = Vec::new();
            parts.state.list_missing_with_mode(
                &chunk,
                &WantedRows::Range(0..800),
                0,
                true,
                &mut missing,
            );
            read1.extents().set_missing(&mut missing);
            if !read1.read_missing() {
                break;
            }
        }
        decode_column_chunk_with_options(
            &mut ctx,
            &mut bufs,
            make_chunk(&read1, start as usize, length as usize)?,
            col_info,
            DecodeColumnOptions {
                row_lo: 0,
                row_hi: 800,
                column_name: "v",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: {
                    let (chunk_progress, pool) = progress.chunk_and_pool(0);
                    Some(WindowDecode {
                        progress: chunk_progress,
                        pages: &mut window_pages,
                        pool,
                    })
                },
                offset_index: None,
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: true,
                want_dict_codes: false,
                want_aux_only: true,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: false,
            },
        )?;
        assert_eq!(bufs.is_aux_only, 1);
        {
            let chunk = make_chunk(&read1, start as usize, length as usize)?;
            let parts = progress.chunk(0).begin(
                &chunk,
                0,
                col_type,
                &tas.allocator(),
                &mut ctx.decompress_buffer,
                &mut ctx.zstd_dctx,
            )?;
            assert_eq!(parts.state.pages.len(), 1);
            assert!(parts.state.pages[0].shared.is_some());
            assert!(
                parts.state.pages[0].is_partial,
                "expected partial SharedPage cached after aux-only window 0..800"
            );
        }

        // Phase 2: evict raw extents on the SAME ReadFile / DecodeProgress.
        // Aux-only list_missing skips the cached partial page, whereas full list_missing MUST list it!
        read1.evict_reads();
        let wanted2 = WantedRows::Range(800..1_600);
        {
            let chunk = make_chunk(&read1, start as usize, length as usize)?;
            let parts = progress.chunk(0).begin(
                &chunk,
                0,
                col_type,
                &tas.allocator(),
                &mut ctx.decompress_buffer,
                &mut ctx.zstd_dctx,
            )?;
            let mut missing_aux = Vec::new();
            parts
                .state
                .list_missing_with_mode(&chunk, &wanted2, 0, true, &mut missing_aux);
            assert!(
                missing_aux.is_empty(),
                "aux-only list_missing should reuse cached partial SharedPage"
            );

            let mut missing_full = Vec::new();
            parts
                .state
                .list_missing(&chunk, &wanted2, 0, &mut missing_full);
            assert!(
                !missing_full.is_empty(),
                "full list_missing must list raw bytes for a partially cached page"
            );
            read1.extents().set_missing(&mut missing_full);
            assert!(read1.read_missing());
        }

        // Now full decode of window 800..1_600 succeeds cleanly and yields exact full strings!
        decode_column_chunk_with_options(
            &mut ctx,
            &mut bufs,
            make_chunk(&read1, start as usize, length as usize)?,
            col_info,
            DecodeColumnOptions {
                row_lo: 800,
                row_hi: 1_600,
                column_name: "v",
                row_group_index: 0,
                reset_bufs: true,
                records_top_rows: false,
                window: {
                    let (chunk_progress, pool) = progress.chunk_and_pool(0);
                    Some(WindowDecode {
                        progress: chunk_progress,
                        pages: &mut window_pages,
                        pool,
                    })
                },
                offset_index: None,
                page_index: None,
                col_index: 0,
                allow_borrowed_data: false,
                allow_borrowed_varchar: true,
                want_dict_codes: false,
                want_aux_only: false,
                defer_varchar_slice_fixup: false,
                is_returning_chunk_rows: false,
            },
        )?;
        assert_eq!(bufs.is_aux_only, 0);
        assert_eq!(values[800..1_600].to_vec(), read_varchars(&bufs));
        Ok(())
    }

    #[test]
    fn shared_page_pool_recycles_across_windows_and_morsels_with_exact_tracking(
    ) -> ParquetResult<()> {
        let file = File::write_pages(
            WriterVersion::PARQUET_2_0,
            Compression::LZ4_RAW,
            Some(Encoding::DELTA_LENGTH_BYTE_ARRAY),
            false,
            PAGE_ROWS,
        );
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let cols = columns();
        let tas = TestAllocatorState::new().with_memory_tracker();
        let mut progress = DecodeProgress::default();
        let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
        let mut bufs = RowGroupBuffers::new(tas.allocator());

        // Decode morsel 1 in windows, then recycle via reset_with_progress + forget_morsel.
        progress.begin(false);
        ctx.progress = &mut progress as *mut DecodeProgress;
        for (lo, hi) in windows(250) {
            decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&file.parquet),
                &reader,
                &cols,
                0,
                lo,
                hi,
            )?;
            file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
        }
        bufs.reset_with_progress(Some(&mut progress));
        progress.forget_morsel();
        assert!(
            progress.spare_pages.len() > 0 && progress.spare_pages.charged_bytes() > 0,
            "unique decompressed pages should be pooled across morsels"
        );
        let pooled_before = progress.spare_pages.charged_bytes();
        let used_with_pool = tas.tracker_used();
        assert!(used_with_pool >= pooled_before);

        // Next morsel begins and reuses the pooled buffers cleanly.
        progress.begin(false);
        assert_eq!(progress.spare_pages.charged_bytes(), pooled_before);
        for (lo, hi) in windows(250) {
            decode_row_group(
                &mut ctx,
                &mut bufs,
                ColumnChunkSource::File(&file.parquet),
                &reader,
                &cols,
                0,
                lo,
                hi,
            )?;
            file.check(&[(lo, hi)], std::slice::from_ref(&bufs));
        }

        // Frugal mode drops all spares and keeps none on subsequent recycle/forget_morsel/begin.
        bufs.reset_with_progress(Some(&mut progress));
        progress.keep_no_pages();
        assert_eq!(progress.spare_pages.len(), 0);
        assert_eq!(progress.spare_pages.charged_bytes(), 0);
        progress.forget_morsel();
        assert_eq!(progress.spare_pages.len(), 0);

        // Full cleanup returns tracked usage to exact 0.
        drop(bufs);
        progress.forget();
        assert_eq!(tas.tracker_used(), 0);
        Ok(())
    }

    #[test]
    fn shared_page_pool_handles_sizing_oom_drain_and_allocator_isolation() -> ParquetResult<()> {
        use super::SharedPagePool;

        let tas1 = TestAllocatorState::new().with_memory_tracker();
        let a1 = tas1.allocator();
        let tas2 = TestAllocatorState::new().with_memory_tracker();
        let a2 = tas2.allocator();
        let mut pool = SharedPagePool::default();

        // Park 16 KiB and 64 KiB unique pages into pool.
        let p16 = SharedPage::fill_reusing(16_384, &a1, None, |b| {
            b.resize(16_384, 0x11);
            Ok(())
        })?;
        let p64 = SharedPage::fill_reusing(65_536, &a1, None, |b| {
            b.resize(65_536, 0x22);
            Ok(())
        })?;
        let p16_ptr = p16.bytes().as_ptr() as usize;
        let p64_ptr = p64.bytes().as_ptr() as usize;
        pool.park_page(p16, &a1);
        pool.park_page(p64, &a1);
        assert_eq!(pool.len(), 2);
        assert_eq!(tas1.tracker_used(), pool.charged_bytes());

        // Zero-byte request does not take a buffer.
        assert!(pool.take(&a1, 0).is_none());
        // Tiny 256-byte request does not take a 64 KiB buffer, nor 16 KiB if > max_cap?
        // With no limit, max_cap = max(512, 256 + 64 KiB) so 16 KiB fits, while a 200 KiB buffer
        // would not; request 16_000 gets tightest fit (16 KiB, not 64 KiB!).
        let reused_16 = SharedPage::fill_reusing(16_000, &a1, Some(&mut pool), |b| {
            b.resize(16_000, 0x33);
            Ok(())
        })?;
        assert_eq!(reused_16.bytes().as_ptr() as usize, p16_ptr);
        assert_eq!(pool.len(), 1);
        drop(reused_16);

        // Request slightly larger than 64 KiB (65_600) grows the 64 KiB buffer and tracks exact cap.
        let grown = SharedPage::fill_reusing(65_600, &a1, Some(&mut pool), |b| {
            b.resize(65_600, 0x44);
            Ok(())
        })?;
        assert!(grown.capacity() >= 65_600);
        assert_eq!(pool.len(), 0);
        assert_eq!(tas1.tracker_used(), grown.capacity());
        let _ = p64_ptr;
        pool.park_page(grown, &a1);
        assert_eq!(pool.len(), 1);

        // Allocator isolation: taking with a2 releases a1's pooled buffer and credits tas1 to 0.
        assert!(pool.take(&a2, 65_600).is_none());
        assert_eq!(tas1.tracker_used(), 0);
        assert_eq!(tas2.tracker_used(), 0);

        // Bounded-query policy: when query_limit().is_some(), budget() is 0 so park_page refuses
        // to hoard spares across drivers and immediately releases and credits the page.
        tas1.set_tracker_limit(100_000);
        let p4_bounded = SharedPage::fill_reusing(4_096, &a1, None, |b| {
            b.resize(4_096, 0x55);
            Ok(())
        })?;
        pool.park_page(p4_bounded, &a1);
        assert_eq!(pool.len(), 0);
        assert_eq!(pool.charged_bytes(), 0);
        assert_eq!(tas1.tracker_used(), 0);

        // OOM drain on first charge_tracked (size > charged): park a spare while unbounded, then
        // enforce a tight limit; fill_reusing drains the spare to succeed.
        tas1.set_tracker_limit(0);
        let p4_pre = SharedPage::fill_reusing(4_096, &a1, None, |b| {
            b.resize(4_096, 0x56);
            Ok(())
        })?;
        pool.park_page(p4_pre, &a1);
        assert_eq!(pool.len(), 1);
        tas1.set_tracker_limit(100_000);
        let p98 = SharedPage::fill_reusing(98_000, &a1, Some(&mut pool), |b| {
            b.resize(98_000, 0x66);
            Ok(())
        })?;
        assert_eq!(pool.len(), 0);
        assert_eq!(tas1.tracker_used(), p98.capacity());
        drop(p98);
        assert_eq!(tas1.tracker_used(), 0);

        // OOM drain on second charge_tracked (capacity > charged after fill grows the buffer):
        // park a 32 KiB spare while unbounded, set limit to 40 KiB, request 8 KiB, and grow to
        // 36 KiB inside fill -> second charge_tracked must drain the 32 KiB spare to succeed!
        tas1.set_tracker_limit(0);
        let p32_pre = SharedPage::fill_reusing(32_768, &a1, None, |b| {
            b.resize(32_768, 0x57);
            Ok(())
        })?;
        pool.park_page(p32_pre, &a1);
        assert_eq!(pool.len(), 1);
        tas1.set_tracker_limit(40_960);
        let p_grown_in_fill = SharedPage::fill_reusing(8_192, &a1, Some(&mut pool), |b| {
            b.clear();
            b.try_reserve_exact(36_864).unwrap();
            b.resize(36_864, 0x67);
            Ok(())
        })?;
        assert_eq!(pool.len(), 0);
        assert_eq!(tas1.tracker_used(), p_grown_in_fill.capacity());
        drop(p_grown_in_fill);
        assert_eq!(tas1.tracker_used(), 0);

        // True OOM on second charge_tracked rolls back cleanly to exact 0.
        let err_second = SharedPage::fill_reusing(8_192, &a1, Some(&mut pool), |b| {
            b.clear();
            b.try_reserve_exact(65_536).unwrap();
            b.resize(65_536, 0x68);
            Ok(())
        });
        assert!(err_second.is_err());
        assert_eq!(tas1.tracker_used(), 0);

        // True OOM on first charge_tracked (> limit) fails cleanly with 0 leaked bytes.
        let err = SharedPage::fill_reusing(200_000, &a1, Some(&mut pool), |b| {
            b.resize(200_000, 0x77);
            Ok(())
        });
        assert!(err.is_err());
        assert_eq!(tas1.tracker_used(), 0);
        Ok(())
    }

    #[test]
    fn shared_page_pool_preserves_initialized_bytes_for_large_snappy_reuse() -> ParquetResult<()> {
        use super::{decompress_page, SharedPagePool};
        use parquet2::compression::{compress, Compression as P2Compression, CompressionOptions};

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut pool = SharedPagePool::default();

        // 2 MiB Snappy page (> 1 MiB threshold in scan.md M1).
        let raw1: Vec<u8> = (0usize..(2 * 1024 * 1024))
            .map(|i| ((i.wrapping_mul(31) ^ (i >> 5)) & 0x7F) as u8)
            .collect();
        let raw2: Vec<u8> = (0usize..(2 * 1024 * 1024))
            .map(|i| ((i.wrapping_mul(17).wrapping_add(7)) & 0x7F) as u8)
            .collect();
        let mut comp1 = Vec::new();
        let mut comp2 = Vec::new();
        compress(CompressionOptions::Snappy, &raw1, &mut comp1)?;
        compress(CompressionOptions::Snappy, &raw2, &mut comp2)?;

        let p1 = SharedPage::fill_reusing(raw1.len(), &alloc, Some(&mut pool), |b| {
            decompress_page(P2Compression::Snappy, &[], &comp1, raw1.len(), b, &mut None)
        })?;
        assert_eq!(p1.bytes(), raw1.as_slice());
        let ptr1 = p1.bytes().as_ptr() as usize;
        pool.park_page(p1, &alloc);
        assert_eq!(pool.len(), 1);

        // Reuse the warm buffer: `b.len()` must still be initialized (no clear / zero-fill).
        let mut observed_len_before_fill = 0usize;
        let p2 = SharedPage::fill_reusing(raw2.len(), &alloc, Some(&mut pool), |b| {
            observed_len_before_fill = b.len();
            decompress_page(P2Compression::Snappy, &[], &comp2, raw2.len(), b, &mut None)
        })?;
        assert_eq!(observed_len_before_fill, raw1.len());
        assert_eq!(p2.bytes().as_ptr() as usize, ptr1);
        assert_eq!(p2.bytes(), raw2.as_slice());
        drop(p2);
        pool.release();
        assert_eq!(tas.tracker_used(), 0);
        Ok(())
    }

    #[test]
    fn dict_aux_cached_across_pages_and_windows_and_released_on_discard() -> ParquetResult<()> {
        let file = File::write(WriterVersion::PARQUET_2_0, Compression::SNAPPY, None, true);
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let rg = reader.row_group(0)?;
        let col_chunk = rg.column_chunk(1)?;
        let descriptor = reconstruct_descriptor(
            6, // PhysicalType::ByteArray
            0,
            0,
            1,
            parquet2::schema::Repetition::Optional,
        );
        let chunk_bytes = &file.parquet[col_chunk.byte_range_start as usize
            ..(col_chunk.byte_range_start + col_chunk.total_compressed) as usize];
        let make_chunk = || ColumnChunk {
            bytes: ChunkBytes::from(chunk_bytes),
            compression: parquet2::compression::Compression::Snappy,
            descriptor: descriptor.clone(),
            num_values: col_chunk.num_values as i64,
        };

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);

        // 1. VarcharSlice (materialized, want_dict_codes = false) across 5 windows / 10 pages.
        {
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::VarcharSlice.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let mut full_bufs = ColumnChunkBuffers::new(alloc.clone());
            decode_column_chunk_with_options(
                &mut ctx,
                &mut full_bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: file.rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            let expected_strings = read_varchar_slices(&full_bufs, file.rows);

            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut win_bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut win_pages = WindowPages::default();
            let mut actual_strings = Vec::with_capacity(file.rows);
            for start in (0..file.rows).step_by(200) {
                let end = (start + 200).min(file.rows);
                win_pages.release();
                decode_column_chunk_with_options(
                    &mut ctx,
                    &mut win_bufs,
                    make_chunk(),
                    col_info,
                    DecodeColumnOptions {
                        row_lo: start,
                        row_hi: end,
                        column_name: "v",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 1, &mut win_pages)),
                        offset_index: None,
                        page_index: None,
                        col_index: 1,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: true,
                        want_dict_codes: false,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )?;
                actual_strings.extend(read_varchar_slices(&win_bufs, end - start));
            }
            assert_eq!(actual_strings, expected_strings);
            assert_eq!(
                progress.dict_aux_builds(),
                1,
                "VarcharSlice dict_aux must build once across all 10 pages and 5 windows"
            );

            // Releasing column pages clears the cached dict_aux and frees its tracked bytes.
            win_pages.release();
            let before_discard = tas.tracker_used();
            progress.discard_pages(1);
            assert!(
                tas.tracker_used() < before_discard,
                "discard_pages must drop cached dict_aux and decompressed dictionary"
            );
            progress.forget();
        }
        assert_eq!(tas.tracker_used(), 0);

        // 2. VarcharSlice aux-only across 5 windows / 10 pages.
        {
            let col_info = QdbMetaCol {
                column_type: ColumnTypeTag::VarcharSlice.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let mut full_bufs = ColumnChunkBuffers::new(alloc.clone());
            decode_column_chunk_with_options(
                &mut ctx,
                &mut full_bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: file.rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: true,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut win_bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut win_pages = WindowPages::default();
            let mut combined_aux = Vec::new();
            for start in (0..file.rows).step_by(200) {
                let end = (start + 200).min(file.rows);
                win_pages.release();
                decode_column_chunk_with_options(
                    &mut ctx,
                    &mut win_bufs,
                    make_chunk(),
                    col_info,
                    DecodeColumnOptions {
                        row_lo: start,
                        row_hi: end,
                        column_name: "v",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 1, &mut win_pages)),
                        offset_index: None,
                        page_index: None,
                        col_index: 1,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: true,
                        want_dict_codes: false,
                        want_aux_only: true,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )?;
                combined_aux.extend_from_slice(&win_bufs.aux_vec);
            }
            assert_eq!(combined_aux.as_slice(), full_bufs.aux_vec.as_slice());
            assert_eq!(
                progress.dict_aux_builds(),
                1,
                "aux-only dict_aux must build once across all 10 pages and 5 windows"
            );
            win_pages.release();
            progress.forget();
        }
        assert_eq!(tas.tracker_used(), 0);

        // 3. VARCHAR, STRING, and BINARY reuse cached var-dict spans across windows with identical output.
        for tag in [
            ColumnTypeTag::Varchar,
            ColumnTypeTag::String,
            ColumnTypeTag::Binary,
        ] {
            let col_info = QdbMetaCol {
                column_type: tag.into_type(),
                column_top: 0,
                format: None,
                ascii: None,
                id: None,
            };
            let mut full_bufs = ColumnChunkBuffers::new(alloc.clone());
            decode_column_chunk_with_options(
                &mut ctx,
                &mut full_bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: file.rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: None,
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut win_bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut win_pages = WindowPages::default();
            let mut total_rows = 0usize;
            for start in (0..file.rows).step_by(200) {
                let end = (start + 200).min(file.rows);
                win_pages.release();
                let decoded = decode_column_chunk_with_options(
                    &mut ctx,
                    &mut win_bufs,
                    make_chunk(),
                    col_info,
                    DecodeColumnOptions {
                        row_lo: start,
                        row_hi: end,
                        column_name: "v",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 1, &mut win_pages)),
                        offset_index: None,
                        page_index: None,
                        col_index: 1,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: false,
                        want_dict_codes: false,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )?;
                total_rows += decoded;
            }
            assert_eq!(total_rows, file.rows);
            // Also verify single full-range windowed decode matches unwindowed decode byte-for-byte.
            decode_column_chunk_with_options(
                &mut ctx,
                &mut win_bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: file.rows,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut win_pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            assert_eq!(win_bufs.data_vec.as_slice(), full_bufs.data_vec.as_slice());
            assert_eq!(win_bufs.aux_vec.as_slice(), full_bufs.aux_vec.as_slice());
            win_pages.release();
            progress.forget();
        }
        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
        Ok(())
    }

    #[test]
    fn frugal_and_copies_varchars_do_not_pin_dict_aux_or_flip_layout_dict() -> ParquetResult<()> {
        let file = File::write(WriterVersion::PARQUET_2_0, Compression::SNAPPY, None, true);
        let reader = ParquetMetaReader::from_file_size(&file.parquet_meta, file.parquet_meta_size)?;
        let rg = reader.row_group(0)?;
        let col_chunk = rg.column_chunk(1)?;
        let descriptor = reconstruct_descriptor(
            6, // PhysicalType::ByteArray
            0,
            0,
            1,
            parquet2::schema::Repetition::Optional,
        );
        let chunk_bytes = &file.parquet[col_chunk.byte_range_start as usize
            ..(col_chunk.byte_range_start + col_chunk.total_compressed) as usize];
        let make_chunk = || ColumnChunk {
            bytes: ChunkBytes::from(chunk_bytes),
            compression: parquet2::compression::Compression::Snappy,
            descriptor: descriptor.clone(),
            num_values: col_chunk.num_values as i64,
        };
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let col_info = QdbMetaCol {
            column_type: ColumnType::new(ColumnTypeTag::VarcharSlice, 0),
            column_top: 0,
            format: None,
            ascii: None,
            id: None,
        };

        // 1. `is_frugal = true` (via `keep_no_pages()` or `set_last(true)`) must NOT build or pin
        //    `dict.dict_aux` on `VarcharSlice` decode.
        for use_set_last in [false, true] {
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            if use_set_last {
                progress.set_last(true);
            } else {
                progress.keep_no_pages();
            }
            let mut bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut pages = WindowPages::default();
            decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 80,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            assert_eq!(
                progress.dict_aux_builds(),
                0,
                "frugal mode (use_set_last={use_set_last}) must not cache dict_aux on the dictionary"
            );
            pages.release();
            progress.forget();
        }

        // 2. `copies_varchar_slices = true` + `want_dict_codes = true` with filtered `decoded < dict.num_values`
        //    builds `dict.dict_aux` (`dict_id == 0`) once in Window 0 and reuses it across subsequent
        //    windows (including a frugal `set_last(true)` window) without ever flipping into LAYOUT_DICT.
        {
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            ctx.copies_varchar_slices = true;
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut pages = WindowPages::default();
            let filter_rows = [0i64, 1, 2, 3];
            for (win_idx, range) in [(0, 0..16), (1, 16..32)] {
                pages.release();
                let decoded = decode_column_chunk_filtered_with_options::<false>(
                    &mut ctx,
                    &mut bufs,
                    make_chunk(),
                    col_info,
                    &filter_rows,
                    DecodeColumnOptions {
                        row_lo: range.start,
                        row_hi: range.end,
                        column_name: "v",
                        row_group_index: 0,
                        reset_bufs: true,
                        records_top_rows: false,
                        window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                        offset_index: None,
                        page_index: None,
                        col_index: 1,
                        allow_borrowed_data: false,
                        allow_borrowed_varchar: false,
                        want_dict_codes: true,
                        want_aux_only: false,
                        defer_varchar_slice_fixup: false,
                        is_returning_chunk_rows: false,
                    },
                )?;
                assert_eq!(decoded, filter_rows.len());
                assert_eq!(
                    bufs.dict_id, 0,
                    "window {win_idx}: copies_varchars with decoded < num_values must stay non-dict"
                );
                assert_eq!(
                    progress.dict_aux_builds(),
                    1,
                    "window {win_idx}: copies_varchars should build dict_aux once and reuse it"
                );
            }
            progress.set_last(true);
            pages.release();
            let decoded = decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                col_info,
                &filter_rows,
                DecodeColumnOptions {
                    row_lo: 32,
                    row_hi: 48,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            assert_eq!(decoded, filter_rows.len());
            assert_eq!(bufs.dict_id, 0);
            assert_eq!(progress.dict_aux_builds(), 1);
            pages.release();
            progress.forget();
        }

        // 3. Window 0 with `want_aux_only = true` populates an `is_aux_only` cache (`dict_id == 0`);
        //    Window 1 with `copies_varchar_slices = true` + `want_dict_codes = true` + filtered `decoded < num_values`
        //    must NOT mistake that `is_aux_only` cache for a LAYOUT_DICT cache.
        {
            let mut ctx = DecodeContext::new(file.parquet.as_ptr(), file.parquet.len() as u64);
            let mut progress = DecodeProgress::default();
            progress.begin(false);
            let mut bufs = ColumnChunkBuffers::new(alloc.clone());
            let mut pages = WindowPages::default();
            decode_column_chunk_with_options(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                col_info,
                DecodeColumnOptions {
                    row_lo: 0,
                    row_hi: 16,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: false,
                    want_aux_only: true,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            assert_eq!(progress.dict_aux_builds(), 1);
            pages.release();

            ctx.copies_varchar_slices = true;
            let filter_rows = [0i64, 1, 2, 3];
            decode_column_chunk_filtered_with_options::<false>(
                &mut ctx,
                &mut bufs,
                make_chunk(),
                col_info,
                &filter_rows,
                DecodeColumnOptions {
                    row_lo: 16,
                    row_hi: 32,
                    column_name: "v",
                    row_group_index: 0,
                    reset_bufs: true,
                    records_top_rows: false,
                    window: Some(WindowDecode::of(&mut progress, 1, &mut pages)),
                    offset_index: None,
                    page_index: None,
                    col_index: 1,
                    allow_borrowed_data: false,
                    allow_borrowed_varchar: false,
                    want_dict_codes: true,
                    want_aux_only: false,
                    defer_varchar_slice_fixup: false,
                    is_returning_chunk_rows: false,
                },
            )?;
            assert_eq!(
                bufs.dict_id, 0,
                "aux-only dict_aux must not trigger LAYOUT_DICT under copies_varchars"
            );
            pages.release();
            progress.forget();
        }

        assert_eq!(tas.tracker_used(), 0);
        assert_eq!(tas.rss_mem_used(), 0);
        Ok(())
    }

    fn read_varchar_slices(bufs: &ColumnChunkBuffers, rows: usize) -> Vec<Option<Vec<u8>>> {
        let mut out = Vec::with_capacity(rows);
        for row in 0..rows {
            let off = row * 16;
            let header = u64::from_le_bytes(bufs.aux_vec[off..off + 8].try_into().unwrap());
            let ptr = u64::from_le_bytes(bufs.aux_vec[off + 8..off + 16].try_into().unwrap());
            if header & 0x04 != 0 {
                out.push(None);
            } else {
                let len = (header >> 4) as usize;
                let bytes = if len == 0 {
                    Vec::new()
                } else {
                    // SAFETY: `bufs` and its retained page buffers are alive for this call.
                    unsafe { std::slice::from_raw_parts(ptr as *const u8, len).to_vec() }
                };
                out.push(Some(bytes));
            }
        }
        out
    }
}
