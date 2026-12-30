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

//! The conjuncts of a filter that read one column, tested on the dictionary of the
//! column in a row group.
//!
//! Most columns of a Parquet file have few distinct values, which a row group stores
//! once, in a dictionary, and its rows as indexes into it. A conjunct that reads such
//! a column alone evaluates once for each entry. The encoded indexes then tell which
//! rows it keeps, see [`crate::parquet_read::decoders::index_set`], and no value of the
//! column is read: a decode later reads the columns of the rows that are left. A page
//! whose rows no entry can keep does not even decompress.
//!
//! What the dictionary does not tell stays for the evaluation by row:
//!
//! - A chunk may give up its dictionary and go on with pages that hold their values.
//!   The rows of those stay undecided, and the conjunct evaluates for them.
//! - NULL is no entry. It evaluates on its own, once for an execution.
//! - An entry may fail, which is an error only if a row reads it that every conjunct
//!   before lets through. Such a row stays, whatever a later conjunct makes of it, and
//!   fails when its conjuncts evaluate by row. So does a row that a conjunct that can
//!   fail has not decided.
//!
//! The conjuncts are tested in the order of the query. The first that can fail and has
//! no dictionary ends the test, since a later one must not drop the rows it fails for.
//!
//! A dictionary with more entries than there are rows to read is no use until the
//! driver has read as many. And a conjunct that is light and drops few rows costs more
//! to look up than to evaluate: it rests for more and more claims.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelErrorKind};
use crate::kernel::expr::filter::{testable, word_at, Conjunct, Outcome, Testable};
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::output::Execution;
use crate::kernel::expr::state::State;
use crate::kernel::expr::types::{tag, SqlType};
use crate::kernel::held::Shared;
use crate::kernel::runtime_filter::probe::ProbeScratch;
use crate::kernel::runtime_filter::{FilterState, RuntimeFilter};
use crate::kernel::simd::{dispatch, first_rows, RowList, Simd, SimdTask, Tier, WORD};
use crate::parquet::error::{
    fmt_err, ParquetError, ParquetErrorExt, ParquetErrorReason, ParquetResult,
};
use crate::parquet::qdb_metadata::QdbMetaCol;
use crate::parquet_read::column_chunk::{ByteRange, ColumnChunk};
use crate::parquet_read::decode::decode_page;
use crate::parquet_read::decode_progress::{
    keep_page, ChunkIdentity, DecodeProgress, ProgressParts, WantedRows,
};
use crate::parquet_read::decoders::index_set::{test_rows, IndexSet, RowBits, Scratch};
use crate::parquet_read::page::{DataPage, DictPage};
use crate::parquet_read::page_index::{FilePageIndex, ValidatedOffsetIndex};
use crate::parquet_read::row_groups::{post_convert, ParquetColumnIndex};
use crate::parquet_read::ColumnChunkBuffers;
use parquet2::encoding::Encoding;
use parquet2::metadata::Descriptor;
use parquet2::page::{DataPageHeader, DataPageHeaderV1};
use parquet2::schema::types::PhysicalType;
use qdb_core::col_type::{ColumnType, ColumnTypeTag};
use std::ops::Range;
use std::simd::u64x4;
use std::sync::Arc;

/// The entries that evaluate at once: the rows of a batch.
const BATCH: usize = 2_048;
/// Raw dictionary bytes decoded per batch for variable-width (`ByteArray`) columns,
/// bounding temporary decoded entry storage (e.g. UTF-16 `STRING` buffers) to ~128 KiB.
const DICT_VAR_BATCH_BYTES: usize = 64 * 1024;
/// A light conjunct that drops fewer than one row in so many rests.
const WORTHWHILE: usize = 4;
/// The most claims that a conjunct rests.
const LONGEST_REST: u32 = 63;

/// The chunk of a column in a row group, as the decode of the column reads it.
#[allow(clippy::large_enum_variant)]
pub enum FilterChunk<'a> {
    /// Every row is NULL.
    Null,
    Pages(ChunkPages<'a>),
    /// The pages alone do not tell the values that the decode gives.
    Unusable,
}

enum PageIndexHandle<'a> {
    Borrowed(&'a FilePageIndex),
    Owned(Arc<FilePageIndex>),
}

impl PageIndexHandle<'_> {
    fn mark_offset_index_absent(&self, row_group: usize, col: usize) {
        match self {
            PageIndexHandle::Borrowed(pi) => pi.mark_offset_index_absent(row_group, col),
            PageIndexHandle::Owned(pi) => pi.mark_offset_index_absent(row_group, col),
        }
    }
}

pub struct ChunkPages<'a> {
    chunk: ColumnChunk<'a>,
    /// The index of the column in the file.
    column: ParquetColumnIndex,
    col_info: QdbMetaCol,
    source_type: ColumnType,
    to_type: ColumnType,
    /// Whether downstream stages after the filter read this column. When false and the
    /// filter decides all rows, its decompressed dictionary and data pages are discarded
    /// immediately rather than staying pinned for the rest of the row group.
    is_consumed: bool,
    /// Optional strictly validated `OffsetIndex` for O(1) page directory population.
    offset_index: Option<Arc<ValidatedOffsetIndex>>,
    /// Optional owning/borrowed `FilePageIndex` to mark corrupt `OffsetIndex` absent on fallback.
    page_index: Option<PageIndexHandle<'a>>,
    /// Whether Parquet column-chunk statistics prove every row in this chunk decodes to a
    /// non-null SQL value (never SQL NULL).
    has_no_nulls: bool,
    /// Whether column-chunk metadata indicates a dictionary page may exist (`false` skips all
    /// dictionary header/page reads immediately for PLAIN/DELTA-only chunks).
    has_dictionary: bool,
}

impl ChunkPages<'_> {
    fn mark_offset_index_absent(&self, row_group: usize) {
        if let Some(pi) = self.page_index.as_ref() {
            pi.mark_offset_index_absent(row_group, self.column as usize);
        }
    }
}

impl<'a> FilterChunk<'a> {
    /// The chunk of the column at index `column` of the file, whose pages decode as `col_info`
    /// tells from the type `source_type` and then convert to `to_type`. `has_top` tells whether
    /// the metadata counts rows of the chunk in the top of the column.
    pub fn new(
        chunk: ColumnChunk<'a>,
        column: ParquetColumnIndex,
        col_info: QdbMetaCol,
        source_type: ColumnType,
        to_type: ColumnType,
        has_top: bool,
    ) -> Self {
        let Descriptor { max_rep_level, max_def_level, .. } = chunk.descriptor;
        let is_flat = max_rep_level == 0 && max_def_level <= 1;
        // without definition levels, the rows of a column top look like others
        let is_told = max_def_level == 1 || !has_top;
        let is_valued = !matches!(to_type.tag(), ColumnTypeTag::Symbol | ColumnTypeTag::Array);
        if is_flat && is_told && is_valued {
            FilterChunk::Pages(ChunkPages {
                chunk,
                column,
                col_info,
                source_type,
                to_type,
                is_consumed: true,
                offset_index: None,
                page_index: None,
                has_no_nulls: false,
                has_dictionary: true,
            })
        } else {
            FilterChunk::Unusable
        }
    }

    /// Like [`FilterChunk::new`], but also permits `SYMBOL` columns backed by Parquet UTF-8
    /// `ByteArray` pages so single-key [`RuntimeFilter`]s can probe dictionary entries directly as
    /// canonical UTF-8 without a table symbol-map lookup.
    pub fn new_for_rf(
        chunk: ColumnChunk<'a>,
        column: ParquetColumnIndex,
        col_info: QdbMetaCol,
        source_type: ColumnType,
        to_type: ColumnType,
        has_top: bool,
    ) -> Self {
        let Descriptor { max_rep_level, max_def_level, .. } = chunk.descriptor;
        let is_flat = max_rep_level == 0 && max_def_level <= 1;
        let is_told = max_def_level == 1 || !has_top;
        let is_symbol_utf8 = to_type.tag() == ColumnTypeTag::Symbol
            && chunk.descriptor.primitive_type.physical_type == PhysicalType::ByteArray;
        let is_valued = to_type.tag() != ColumnTypeTag::Array
            && (to_type.tag() != ColumnTypeTag::Symbol || is_symbol_utf8);
        if is_flat && is_told && is_valued {
            FilterChunk::Pages(ChunkPages {
                chunk,
                column,
                col_info,
                source_type,
                to_type,
                is_consumed: true,
                offset_index: None,
                page_index: None,
                has_no_nulls: false,
                has_dictionary: true,
            })
        } else {
            FilterChunk::Unusable
        }
    }

    /// Sets whether downstream operators read this column after the filter.
    pub fn with_consumed(mut self, is_consumed: bool) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.is_consumed = is_consumed;
        }
        self
    }

    /// Attaches a strictly validated `OffsetIndex` to seed the page directory without
    /// header-probe IO rounds.
    pub fn with_offset_index(mut self, offset_index: Option<Arc<ValidatedOffsetIndex>>) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.offset_index = offset_index;
        }
        self
    }

    /// Attaches a borrowed `FilePageIndex` so runtime corrupt-index fallback marks the column absent.
    pub fn with_borrowed_page_index(mut self, page_index: Option<&'a FilePageIndex>) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.page_index = page_index.map(PageIndexHandle::Borrowed);
        }
        self
    }

    /// Attaches an owned `Arc<FilePageIndex>` so runtime corrupt-index fallback marks the column absent.
    pub fn with_owned_page_index(mut self, page_index: Option<Arc<FilePageIndex>>) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.page_index = page_index.map(PageIndexHandle::Owned);
        }
        self
    }

    /// Marks whether Parquet chunk statistics prove this chunk contains no SQL NULL values.
    pub fn with_no_nulls(mut self, has_no_nulls: bool) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.has_no_nulls = has_no_nulls;
        }
        self
    }

    /// Marks whether column-chunk metadata indicates a dictionary page may exist.
    pub fn with_has_dictionary(mut self, has_dictionary: bool) -> Self {
        if let FilterChunk::Pages(ref mut pages) = self {
            pages.has_dictionary = has_dictionary;
        }
        self
    }
}

/// One single-key dynamic runtime filter descriptor passed to [`DictionaryFilter::apply_runtime_filters`].
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct RfDictFilterDesc {
    /// Scan column index (in the same index space as `columns`).
    pub column: u32,
    /// Target probe `SqlType` code (for `SYMBOL`, pass `SqlType::VARCHAR.code()`).
    pub ty: i32,
    /// Published `*const Shared<RuntimeFilter>` handle.
    pub rf: *const Shared<RuntimeFilter>,
}

const _: () = {
    assert!(std::mem::size_of::<RfDictFilterDesc>() == 16);
    assert!(std::mem::offset_of!(RfDictFilterDesc, column) == 0);
    assert!(std::mem::offset_of!(RfDictFilterDesc, ty) == 4);
    assert!(std::mem::offset_of!(RfDictFilterDesc, rf) == 8);
};

/// What the last [`DictionaryFilter::apply`] left of a claim, as Java reads it.
#[repr(C)]
#[derive(Copy, Clone, Debug)]
pub struct Applied {
    /// The address of a bit for each row of the claim, from the lowest bit of the first
    /// word on: whether the row is left. 0 when no dictionary told anything: all are.
    pub kept: *const u64,
    /// The rows that are left.
    pub count: u64,
    /// The runs of neighbouring rows that they form.
    pub runs: u64,
    /// The conjuncts that hold for each of them, as `Filter::select` takes them.
    pub proven: u64,
    /// 1 when those are all the conjuncts of the filter, 0 otherwise.
    pub is_decided: u64,
    /// Bitmask of scan columns `< 64` that were proven, are not consumed by downstream stages,
    /// and are not read by any unproven conjunct (safe to skip decoding even when `is_decided == 0`).
    pub discarded_columns: u64,
}

/// The rows of a row group that a driver filters.
pub struct Claim<'a> {
    /// The state of the filter, open, whose conjuncts the claim tests.
    pub state: &'a mut State,
    pub row_group: usize,
    pub rows: Range<usize>,
    /// The bytes that the values of an evaluation may take, see `Options::share`.
    pub share: usize,
}

/// Where the tests read the chunks of a claim.
pub struct Chunks<'a> {
    /// The progress that decodes the rows of the claim later: pages with rows that are left stay
    /// decompressed in it.
    pub progress: &'a mut DecodeProgress,
    /// The bytes that a read takes along rather than leave out, see `FileExtents`.
    pub gap_bytes: usize,
    /// The ranges of the file that a test misses.
    pub missing: &'a mut Vec<ByteRange>,
}

/// Conjuncts on one column that a dictionary tells about at once: one that can fail,
/// or others with none that can fail between them.
struct Test {
    column: u32,
    /// The type in which the conjuncts read the column.
    ty: SqlType,
    /// Their places in the filter.
    members: u64,
    /// Their bits in a set of proven ones.
    bits: u64,
    can_fail: bool,
    is_light: bool,
    /// Non-null when this test evaluates a published single-key [`RuntimeFilter`] instead of a
    /// static expression [`State`].
    rf: Option<*const Shared<RuntimeFilter>>,
    /// Outcome guaranteed for every non-null SQL value when all conjuncts of this test are pure
    /// nullability checks (`IS NOT NULL` -> `Holds`, any `IS NULL` -> `Drops`), or `None`.
    non_null: Option<Outcome>,
    /// What they are for a NULL, once known.
    null: Option<Outcome>,
    /// The chunk that the rest is about.
    chunk: Option<ChunkIdentity>,
    /// File column index whose decompressed pages can be discarded once the filter decides
    /// all rows (set only when no downstream stage consumes this column).
    discard_column: Option<ParquetColumnIndex>,
    /// Whether the sets are those of its dictionary.
    is_judged: bool,
    passes: IndexSet,
    fails: IndexSet,
    /// The rows of the chunk that evaluated by row, as the dictionary is larger.
    seen: usize,
    /// The claims the conjuncts rest the next time, and those they still do.
    pause: u32,
    rest: u32,
    /// Whether this test ran and produced a decision in the current claim.
    was_tested: bool,
    /// Whether this test met the low-drop idle criterion in the current claim.
    was_idle_candidate: bool,
}

/// What a test told of the rows of a claim.
enum Told {
    /// Nothing: the conjuncts evaluate by row.
    Nothing,
    /// The same of every row.
    All(Outcome),
    /// The bits of the rows in [`Rows`]. `is_costly` tells whether it took any page.
    Rows { is_costly: bool },
    /// Single-test fast path wrote passing rows directly into [`Rows::kept`].
    KeptDirect { is_costly: bool },
    /// Not yet: the bytes in [`Chunks::missing`] are not there.
    Missing,
}

/// Where the test of a claim goes on once the bytes are there that it missed.
struct Pause {
    row_group: usize,
    rows: Range<usize>,
    /// The test that missed them.
    at: usize,
    /// The rows that the tests before left, and the conjuncts that hold for them.
    left: usize,
    proven: u64,
    /// Whether any test before the pause produced a decision.
    had_effect: bool,
}

/// The rows of a claim, a bit for each. They take memory from the first test on that
/// tells something of them: that of a claim without dictionaries is left to its decode.
struct Rows {
    /// The rows of the claim.
    count: usize,
    /// Whether `kept` holds the bits of the current claim.
    is_begun: bool,
    /// Whether `stuck` has been zeroed/initialized for the current claim.
    has_stuck_init: bool,
    /// Those that are left.
    kept: AcVec<u64>,
    /// Those of them that no conjunct may drop any more.
    stuck: AcVec<u64>,
    /// Those that hold in the current test.
    passing: AcVec<u64>,
    /// Those that the current test leaves to the evaluation by row.
    open: AcVec<u64>,
}

/// Tests the conjuncts of one driver's filter on dictionaries.
#[repr(C)]
pub struct DictionaryFilter {
    /// Java reads it at the address of the filter.
    applied: Applied,
    /// That of the state whose conjuncts `tests` holds.
    execution: Option<Execution>,
    /// Signature of `(column, ty, rf_ptr)` when `tests` holds runtime filters instead of exprs.
    rf_signature: AcVec<(u32, i32, usize)>,
    /// Whether the tests ran out of memory: the filter evaluates by row from then on.
    is_off: bool,
    pause: Option<Pause>,
    tests: AcVec<Test>,
    rows: Rows,
    entries: Entries,
    allocator: QdbAllocator,
}

/// What the evaluation of the entries of a dictionary writes.
struct Entries {
    values: ColumnChunkBuffers,
    /// The columns of the program, all absent but one.
    columns: AcVec<ColumnDesc>,
    scratch: Scratch,
    probe_scratch: Option<ProbeScratch>,
    /// Reusable page decompression / header scratch passed to `DecodeProgress`.
    page_buf: Vec<u8>,
    zstd_dctx: Option<zstd::zstd_safe::DCtx<'static>>,
    tier: Tier,
}

impl DictionaryFilter {
    pub fn new(allocator: &QdbAllocator) -> Self {
        let bits = || AcVec::new_in(allocator.clone());
        Self {
            applied: Applied {
                kept: std::ptr::null(),
                count: 0,
                runs: 0,
                proven: 0,
                is_decided: 0,
                discarded_columns: 0,
            },
            execution: None,
            rf_signature: AcVec::new_in(allocator.clone()),
            is_off: false,
            pause: None,
            tests: AcVec::new_in(allocator.clone()),
            rows: Rows {
                count: 0,
                is_begun: false,
                has_stuck_init: false,
                kept: bits(),
                stuck: bits(),
                passing: bits(),
                open: bits(),
            },
            entries: Entries {
                values: ColumnChunkBuffers::new(allocator.clone()),
                columns: AcVec::new_in(allocator.clone()),
                scratch: Scratch::new(allocator),
                probe_scratch: None,
                page_buf: Vec::new(),
                zstd_dctx: None,
                tier: Tier::detect(),
            },
            allocator: allocator.clone(),
        }
    }

    pub fn applied(&self) -> &Applied {
        &self.applied
    }

    /// Forgets the chunks of the claims so far: the bytes of the next claim may be those of
    /// another file at the same address.
    pub fn forget_chunks(&mut self) {
        self.pause = None;
        for test in self.tests.iter_mut() {
            test.forget();
        }
    }

    /// Writes the rows that the last claim left to `target`, whose length is their count,
    /// as rows from `first` on, in ascending order, or the last first.
    pub fn list_rows(&self, first: usize, is_descending: bool, target: &mut [u32]) {
        if self.applied.kept.is_null() {
            for (i, slot) in target.iter_mut().enumerate() {
                *slot = (first + i) as u32;
            }
        } else {
            let (words, rows) = (&self.rows.kept, RowList::new(target));
            dispatch(self.entries.tier, ListRows { words, first, rows });
        }
        if is_descending {
            target.reverse();
        }
    }

    /// Tests the conjuncts of the state of `claim`, and leaves what they tell in
    /// [`DictionaryFilter::applied`], unless bytes are missing in `chunks`: once they are
    /// there, the same call goes on. The columns of the program before `columns` are
    /// those of a scan, whose chunks `chunk` finds; a batch computes the others. A test
    /// for which the memory of the query does not suffice frees what the filter and the
    /// progress hold, and leaves the rows of this claim and of those that follow to the
    /// evaluation.
    pub fn apply<'c>(
        &mut self,
        claim: &mut Claim,
        chunks: &mut Chunks,
        columns: u32,
        chunk: impl FnMut(u32) -> ParquetResult<FilterChunk<'c>>,
    ) -> ParquetResult<()> {
        self.apply_with_initial_kept(claim, chunks, columns, None, chunk)
    }

    /// Like [`DictionaryFilter::apply`], but intersects onto an optional `initial_kept` row
    /// bitmap `(words, kept_count)` produced by an earlier dictionary-filtered stage on the same
    /// claim. Skips data pages with zero surviving bits and sizes dictionary cutoffs by the
    /// remaining candidate count.
    pub fn apply_with_initial_kept<'c>(
        &mut self,
        claim: &mut Claim,
        chunks: &mut Chunks,
        columns: u32,
        initial_kept: Option<(&[u64], usize)>,
        chunk: impl FnMut(u32) -> ParquetResult<FilterChunk<'c>>,
    ) -> ParquetResult<()> {
        if !self.is_off {
            match self.test(claim, chunks, columns, initial_kept, chunk) {
                Err(error) if matches!(error.reason(), ParquetErrorReason::OutOfMemory(_)) => {
                    let _ = crate::allocator::take_last_alloc_error();
                    *self = Self::new(&self.allocator.clone());
                    self.is_off = true;
                    chunks.progress.forget();
                }
                result => return result,
            }
        }
        let fallback_count =
            initial_kept.map_or(claim.rows.len(), |(_, c)| c.min(claim.rows.len()));
        self.applied = Applied {
            kept: std::ptr::null(),
            count: fallback_count as u64,
            runs: 1,
            proven: 0,
            is_decided: 0,
            discarded_columns: 0,
        };
        Ok(())
    }

    /// Tests one or more published single-key [`RuntimeFilter`]s against the RLE dictionaries of
    /// a Parquet row group claim, reusing the same zero-decompression / pause-resume / OOM-safe
    /// machinery as [`DictionaryFilter::apply`].
    pub fn apply_runtime_filters<'c>(
        &mut self,
        rf_filters: &[RfDictFilterDesc],
        row_group: usize,
        rows: Range<usize>,
        chunks: &mut Chunks,
        columns: u32,
        chunk: impl FnMut(u32) -> ParquetResult<FilterChunk<'c>>,
    ) -> ParquetResult<()> {
        if !self.is_off && !rf_filters.is_empty() {
            match self.test_rf(rf_filters, row_group, rows.clone(), chunks, columns, chunk) {
                Err(error) if matches!(error.reason(), ParquetErrorReason::OutOfMemory(_)) => {
                    let _ = crate::allocator::take_last_alloc_error();
                    *self = Self::new(&self.allocator.clone());
                    self.is_off = true;
                    chunks.progress.forget();
                }
                result => return result,
            }
        }
        self.applied = Applied {
            kept: std::ptr::null(),
            count: rows.len() as u64,
            runs: 1,
            proven: 0,
            is_decided: 0,
            discarded_columns: 0,
        };
        Ok(())
    }

    fn test<'c>(
        &mut self,
        claim: &mut Claim,
        chunks: &mut Chunks,
        columns: u32,
        initial_kept: Option<(&[u64], usize)>,
        mut chunk: impl FnMut(u32) -> ParquetResult<FilterChunk<'c>>,
    ) -> ParquetResult<()> {
        let execution = claim.state.execution();
        if self.execution != Some(execution) || !self.rf_signature.is_empty() {
            self.execution = None;
            self.rf_signature.clear();
            tests_of(claim.state, columns, &self.allocator, &mut self.tests)?;
            self.execution = Some(execution);
        }
        let Self { rows: bits, tests, entries, pause, .. } = self;
        let paused = pause
            .take()
            .filter(|pause| pause.row_group == claim.row_group && pause.rows == claim.rows);
        let (first, mut left, mut proven, mut had_effect) = match &paused {
            Some(pause) => (pause.at, pause.left, pause.proven, pause.had_effect),
            None => {
                bits.count = claim.rows.len();
                for test in tests.iter_mut() {
                    test.was_tested = false;
                    test.was_idle_candidate = false;
                }
                if let Some((init_words, init_count)) = initial_kept {
                    bits.begin_from_kept(init_words)?;
                    (0, init_count.min(bits.count), 0, false)
                } else {
                    bits.is_begun = false;
                    bits.has_stuck_init = false;
                    (0, bits.count, 0, false)
                }
            }
        };
        let is_only_test = tests.len() == 1
            && claim.state.program().conjuncts().len() == tests[0].members.count_ones() as usize;
        let mut cached_runs: Option<usize> = None;
        for (at, test) in tests.iter_mut().enumerate().skip(first) {
            if left == 0 {
                break;
            }
            let is_resumed = paused.is_some() && at == first;
            let told = if !is_resumed && test.rests() {
                Told::Nothing
            } else {
                let (row_group, rows) = (claim.row_group, claim.rows.clone());
                let told = chunk(test.column).and_then(|chunk| {
                    test.tell(
                        Some(claim),
                        row_group,
                        &rows,
                        chunks,
                        left,
                        &chunk,
                        bits,
                        entries,
                        is_only_test,
                    )
                });
                match told {
                    Ok(told) => told,
                    Err(error) => {
                        // the next claim starts over
                        test.forget();
                        return Err(error);
                    }
                }
            };
            let before = left;
            let (count, is_proven, is_costly) = match told {
                Told::Nothing if test.can_fail => break,
                Told::Nothing => continue,
                Told::All(outcome) => {
                    had_effect = true;
                    let (count, is_proven, runs_hint) =
                        bits.apply_all(outcome, left, test.can_fail, entries.tier)?;
                    if !matches!(outcome, Outcome::Holds) || runs_hint.is_some() {
                        cached_runs = runs_hint;
                    }
                    (count, is_proven, false)
                }
                Told::Rows { is_costly } => {
                    had_effect = true;
                    cached_runs = None;
                    let (count, is_proven) = bits.keep(test.can_fail, entries.tier);
                    (count, is_proven, is_costly)
                }
                Told::KeptDirect { is_costly } => {
                    had_effect = true;
                    let (count, runs) =
                        dispatch(entries.tier, CountBitsAndRuns { words: &bits.kept });
                    cached_runs = Some(runs);
                    (count, true, is_costly)
                }
                Told::Missing => {
                    let (row_group, rows) = (claim.row_group, claim.rows.clone());
                    *pause = Some(Pause { row_group, rows, at, left, proven, had_effect });
                    return Ok(());
                }
            };
            left = count;
            if is_proven {
                proven |= test.bits;
            }
            test.was_tested = true;
            test.was_idle_candidate =
                is_costly && test.is_light && (before - left) * WORTHWHILE < before;
        }
        let program_conjuncts = claim.state.program().conjuncts();
        let is_proven = |conjunct: &Conjunct| conjunct.bit().is_some_and(|bit| proven & bit != 0);
        let is_decided = program_conjuncts.iter().all(is_proven);
        let mut unproven_mask = 0u64;
        let mut unproven_reads_high = false;
        if !is_decided {
            for conjunct in program_conjuncts {
                if !is_proven(conjunct) {
                    unproven_mask |= conjunct.columns_mask;
                    unproven_reads_high |= conjunct.reads_high_column;
                }
            }
        }
        let mut discarded_columns = 0u64;
        for test in tests.iter_mut() {
            let is_test_proven = test.bits != 0 && (proven & test.bits) == test.bits;
            let is_unneeded_by_unproven = if is_decided {
                true
            } else if test.column < 64 {
                (unproven_mask & (1u64 << test.column)) == 0
            } else {
                !unproven_reads_high
                    || !program_conjuncts
                        .iter()
                        .any(|c| !is_proven(c) && c.may_read_column(test.column))
            };
            let column_skipped = test.discard_column.is_some()
                && (is_decided || (is_test_proven && is_unneeded_by_unproven));
            if test.was_tested {
                // When dictionary evaluation eliminates decoding this column (either full filter
                // decision or partial proof of an unprojected column not read by any unproven
                // conjunct), never put it to sleep even when selectivity is high.
                test.pace(test.was_idle_candidate && !column_skipped);
                test.was_tested = false;
                test.was_idle_candidate = false;
            }
            if column_skipped {
                // Filter-only columns will not be decoded for this morsel; drop their
                // decompressed dictionary and data pages immediately so they do not stay
                // pinned alongside the decoded payload columns.
                if let Some(column) = test.discard_column {
                    chunks.progress.discard_pages(column);
                }
                if test.column < 64 {
                    discarded_columns |= 1u64 << test.column;
                }
            }
        }
        let is_effective = if initial_kept.is_some() {
            had_effect
        } else {
            bits.is_begun
        };
        if !is_effective
            && proven == 0
            && tests
                .iter()
                .all(|t| !t.is_judged && t.seen == 0 && t.pause == 0 && t.rest == 0)
        {
            self.execution = None;
            self.tests = AcVec::new_in(self.allocator.clone());
        }
        let runs = if !is_effective {
            1
        } else if let Some(runs) = cached_runs {
            runs
        } else {
            bits.runs(entries.tier)
        };
        self.applied = Applied {
            kept: if is_effective && bits.is_begun {
                bits.kept.as_ptr()
            } else {
                std::ptr::null()
            },
            count: left as u64,
            runs: runs as u64,
            proven,
            is_decided: (is_effective && is_decided) as u64,
            discarded_columns: if is_effective { discarded_columns } else { 0 },
        };
        Ok(())
    }

    fn test_rf<'c>(
        &mut self,
        rf_filters: &[RfDictFilterDesc],
        row_group: usize,
        rows: Range<usize>,
        chunks: &mut Chunks,
        columns: u32,
        mut chunk: impl FnMut(u32) -> ParquetResult<FilterChunk<'c>>,
    ) -> ParquetResult<()> {
        let is_same_sig = self.execution.is_none()
            && self.rf_signature.len() == rf_filters.len()
            && self
                .rf_signature
                .iter()
                .zip(rf_filters.iter())
                .all(|(&(c, t, p), d)| c == d.column && t == d.ty && p == d.rf as usize);
        if !is_same_sig {
            self.execution = None;
            self.pause = None;
            self.rf_signature.clear();
            self.tests.clear();
            for (idx, desc) in rf_filters.iter().enumerate() {
                self.rf_signature
                    .push((desc.column, desc.ty, desc.rf as usize))?;
                if desc.column >= columns || desc.rf.is_null() {
                    continue;
                }
                let bit = if idx < 64 { 1u64 << idx } else { 0 };
                self.tests.push(Test {
                    column: desc.column,
                    ty: SqlType::of(desc.ty),
                    members: 0,
                    bits: bit,
                    can_fail: false,
                    is_light: false,
                    rf: Some(desc.rf),
                    non_null: None,
                    null: None,
                    chunk: None,
                    discard_column: None,
                    is_judged: false,
                    passes: IndexSet::new(&self.allocator),
                    fails: IndexSet::new(&self.allocator),
                    seen: 0,
                    pause: 0,
                    rest: 0,
                    was_tested: false,
                    was_idle_candidate: false,
                })?;
            }
        }
        let Self { rows: bits, tests, entries, pause, .. } = self;
        let paused = pause
            .take()
            .filter(|pause| pause.row_group == row_group && pause.rows == rows);
        let (first, mut left, mut proven) = match &paused {
            Some(pause) => (pause.at, pause.left, pause.proven),
            None => {
                bits.count = rows.len();
                bits.is_begun = false;
                bits.has_stuck_init = false;
                (0, bits.count, 0)
            }
        };
        let is_only_test = tests.len() == 1 && rf_filters.len() == 1;
        let mut cached_runs: Option<usize> = None;
        for (at, test) in tests.iter_mut().enumerate().skip(first) {
            if left == 0 {
                break;
            }
            let told = chunk(test.column).and_then(|chunk| {
                test.tell(
                    None,
                    row_group,
                    &rows,
                    chunks,
                    left,
                    &chunk,
                    bits,
                    entries,
                    is_only_test,
                )
            });
            let told = match told {
                Ok(told) => told,
                Err(error) => {
                    test.forget();
                    return Err(error);
                }
            };
            let (count, is_proven) = match told {
                Told::Nothing => continue,
                Told::All(outcome) => {
                    let (count, is_proven, runs_hint) =
                        bits.apply_all(outcome, left, false, entries.tier)?;
                    if !matches!(outcome, Outcome::Holds) || runs_hint.is_some() {
                        cached_runs = runs_hint;
                    }
                    (count, is_proven)
                }
                Told::Rows { .. } => {
                    cached_runs = None;
                    bits.keep(false, entries.tier)
                }
                Told::KeptDirect { .. } => {
                    let (count, runs) =
                        dispatch(entries.tier, CountBitsAndRuns { words: &bits.kept });
                    cached_runs = Some(runs);
                    (count, true)
                }
                Told::Missing => {
                    *pause = Some(Pause {
                        row_group,
                        rows,
                        at,
                        left,
                        proven,
                        had_effect: bits.is_begun,
                    });
                    return Ok(());
                }
            };
            left = count;
            if is_proven {
                proven |= test.bits;
            }
        }
        let all_bits = if rf_filters.len() <= 64 {
            if rf_filters.len() == 64 {
                u64::MAX
            } else {
                (1u64 << rf_filters.len()) - 1
            }
        } else {
            0
        };
        let is_decided = all_bits != 0 && (proven & all_bits) == all_bits;
        let mut discarded_columns = 0u64;
        for test in tests.iter() {
            if let Some(column) = test.discard_column {
                let col_fully_proven = is_decided
                    || (test.bits != 0
                        && (proven & test.bits) == test.bits
                        && tests.iter().all(|other| {
                            other.column != test.column || (proven & other.bits) == other.bits
                        }));
                if col_fully_proven {
                    chunks.progress.discard_pages(column);
                    if test.column < 64 {
                        discarded_columns |= 1u64 << test.column;
                    }
                }
            }
        }
        if !bits.is_begun
            && proven == 0
            && tests
                .iter()
                .all(|t| !t.is_judged && t.seen == 0 && t.pause == 0 && t.rest == 0)
        {
            self.rf_signature = AcVec::new_in(self.allocator.clone());
            self.tests = AcVec::new_in(self.allocator.clone());
        }
        let runs = if !bits.is_begun {
            1
        } else if let Some(runs) = cached_runs {
            runs
        } else {
            bits.runs(entries.tier)
        };
        self.applied = Applied {
            kept: if bits.is_begun {
                bits.kept.as_ptr()
            } else {
                std::ptr::null()
            },
            count: left as u64,
            runs: runs as u64,
            proven,
            is_decided: is_decided as u64,
            discarded_columns,
        };
        Ok(())
    }
}

/// Replaces `tests` by those of the conjuncts of `state`.
fn tests_of(
    state: &State,
    columns: u32,
    allocator: &QdbAllocator,
    tests: &mut AcVec<Test>,
) -> ParquetResult<()> {
    tests.clear();
    // those that a conjunct which can fail precedes stay behind it
    let mut first = 0;
    for testable in testable(state.program(), state.program().conjuncts(), columns) {
        let Testable { conjunct, at, bit, column, ty } = testable;
        let is_light = !conjunct.traits.is_narrowing;
        let instr_flags = state
            .program()
            .instrs()
            .get(conjunct.instr as usize)
            .map_or(0, |instr| instr.flags);
        let non_null = if conjunct.can_fail {
            None
        } else if instr_flags & crate::kernel::expr::program::flags::IS_NULL_CHECK != 0 {
            Some(Outcome::Drops)
        } else if instr_flags & crate::kernel::expr::program::flags::IS_NOT_NULL_CHECK != 0 {
            Some(Outcome::Holds)
        } else {
            None
        };
        if conjunct.can_fail {
            first = tests.len() + 1;
        } else if let Some(test) = tests
            .get_mut(first..)
            .and_then(|tests| tests.iter_mut().find(|test| test.column == column))
        {
            test.members |= 1 << at;
            test.bits |= bit;
            test.is_light &= is_light;
            test.non_null = match (test.non_null, non_null) {
                (Some(Outcome::Drops), _) | (_, Some(Outcome::Drops)) => Some(Outcome::Drops),
                (Some(Outcome::Holds), Some(Outcome::Holds)) => Some(Outcome::Holds),
                _ => None,
            };
            continue;
        }
        tests.push(Test {
            column,
            ty,
            members: 1 << at,
            bits: bit,
            can_fail: conjunct.can_fail,
            is_light,
            rf: None,
            non_null,
            null: None,
            chunk: None,
            discard_column: None,
            is_judged: false,
            passes: IndexSet::new(allocator),
            fails: IndexSet::new(allocator),
            seen: 0,
            pause: 0,
            rest: 0,
            was_tested: false,
            was_idle_candidate: false,
        })?;
    }
    Ok(())
}

impl Test {
    /// Forgets the chunk.
    fn forget(&mut self) {
        self.chunk = None;
        self.discard_column = None;
        self.is_judged = false;
        self.seen = 0;
    }

    /// Lets the conjuncts rest after a claim in which they were of little use, longer
    /// each time.
    fn pace(&mut self, is_idle: bool) {
        self.pause = if is_idle {
            (2 * self.pause + 1).min(LONGEST_REST)
        } else {
            0
        };
        self.rest = self.pause;
    }

    /// Whether the conjuncts rest in a claim, which counts as one they rested.
    fn rests(&mut self) -> bool {
        let rests = self.rest > 0;
        self.rest = self.rest.saturating_sub(1);
        rests
    }

    /// Tells what the conjuncts are for the rows of `claim`, of which `left` are left.
    #[allow(clippy::too_many_arguments)]
    fn tell(
        &mut self,
        mut claim: Option<&mut Claim>,
        row_group: usize,
        rows: &Range<usize>,
        chunks: &mut Chunks,
        left: usize,
        chunk: &FilterChunk,
        bits: &mut Rows,
        entries: &mut Entries,
        is_only_test: bool,
    ) -> ParquetResult<Told> {
        if let Some(rf_ptr) = self.rf {
            // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for this call.
            let rf = &unsafe { &*rf_ptr }.value;
            match rf.state() {
                FilterState::Empty => {
                    self.discard_column = None;
                    return Ok(Told::All(Outcome::Drops));
                }
                FilterState::Bypassed => {
                    self.discard_column = None;
                    return Ok(Told::All(Outcome::Holds));
                }
                FilterState::Unbuilt => {
                    self.discard_column = None;
                    return Ok(Told::Nothing);
                }
                FilterState::Ready | FilterState::MinMaxOnly => {
                    if !rf.spec().is_single_key() {
                        self.discard_column = None;
                        return Ok(Told::Nothing);
                    }
                }
            }
        }
        let pages = match chunk {
            FilterChunk::Pages(pages) => pages,
            FilterChunk::Null => {
                self.discard_column = None;
                return Ok(Told::All(self.null(claim.as_deref_mut(), entries)?));
            }
            FilterChunk::Unusable => {
                self.discard_column = None;
                return Ok(Told::Nothing);
            }
        };
        self.discard_column = (!pages.is_consumed).then_some(pages.column);
        if pages.has_no_nulls {
            if let Some(outcome) = self.non_null {
                return Ok(Told::All(outcome));
            }
        }
        if !pages.has_dictionary {
            self.discard_column = None;
            return Ok(Told::Nothing);
        }
        let chunk = &pages.chunk;
        let column_type = pages.col_info.column_type;
        let identity =
            ChunkIdentity::of(chunk, row_group, column_type, chunks.progress.generation());
        if self.chunk != Some(identity) {
            self.forget();
            self.chunk = Some(identity);
        }
        self.discard_column = (!pages.is_consumed).then_some(pages.column);
        let Chunks { progress, gap_bytes, missing } = chunks;
        let gap_bytes = *gap_bytes;
        let allocator = entries.columns.allocator().clone();
        entries.page_buf.clear();
        let (chunk_progress, pool) = progress.chunk_and_pool(pages.column);
        let ProgressParts { state, decompressed_pages, .. } = chunk_progress
            .begin_with_offset_index(
                chunk,
                row_group,
                column_type,
                &allocator,
                // the header of a page tells its rows
                &mut entries.page_buf,
                &mut entries.zstd_dctx,
                pages.offset_index.as_deref(),
            )?;
        if !self.is_judged {
            if state.has_offset_index {
                entries.page_buf.clear();
                let _ = state.ensure_dict_header(
                    chunk,
                    column_type,
                    &mut entries.page_buf,
                    &mut entries.zstd_dctx,
                    decompressed_pages,
                )?;
                if !state.has_offset_index {
                    pages.mark_offset_index_absent(row_group);
                }
            }
            if !state.has_first_page(chunk) {
                state.list_missing_pages(chunk, rows.end, 0, gap_bytes, missing);
                return Ok(Told::Missing);
            }
            match state.dicts.first.as_mut() {
                None => return Ok(Told::Nothing),
                Some(dict) if dict.num_values > self.seen.saturating_add(left) => {
                    self.seen += left;
                    return Ok(Told::Nothing);
                }
                Some(dict) => {
                    if dict.list_missing(chunk, missing) {
                        state.list_missing_pages(chunk, rows.end, 0, gap_bytes, missing);
                        return Ok(Told::Missing);
                    }
                    dict.decompress(
                        chunk,
                        &allocator,
                        decompressed_pages,
                        &mut entries.zstd_dctx,
                        Some(&mut *pool),
                    )?;
                    self.judge(claim.as_deref_mut(), pages, &dict.page(chunk)?, entries)?;
                }
            }
        }
        let null = if chunk.descriptor.max_def_level == 0 {
            None
        } else {
            Some(self.null(claim, entries)?)
        };
        let drops_null = null.is_none_or(|null| null == Outcome::Drops);
        let holds_null = null.is_none_or(|null| null == Outcome::Holds);
        let fails_null = null == Some(Outcome::Fails);
        // what every row of a dictionary page is, if one thing
        let every = if self.passes.is_full() && holds_null {
            Some(Outcome::Holds)
        } else if self.passes.is_empty() && self.fails.is_empty() && drops_null {
            Some(Outcome::Drops)
        } else {
            None
        };
        let rows = rows.clone();
        let wanted = if bits.is_begun {
            WantedRows::Bits { first: rows.start, words: &bits.kept }
        } else {
            WantedRows::Range(rows.clone())
        };
        if state.has_offset_index {
            entries.page_buf.clear();
            let intact = state.validate_ready_wanted_headers(
                chunk,
                column_type,
                &wanted,
                &mut entries.page_buf,
                &mut entries.zstd_dctx,
                decompressed_pages,
            )?;
            if !intact {
                pages.mark_offset_index_absent(row_group);
            }
        }
        if every.is_some() {
            // the headers tell which pages have the dictionary
            state.list_missing_headers_for(chunk, &wanted, gap_bytes, missing);
        } else {
            state.list_missing(chunk, &wanted, gap_bytes, missing);
        }
        if !missing.is_empty() {
            return Ok(Told::Missing);
        }
        if state.has_offset_index {
            let h_from = state
                .pages
                .partition_point(|page| page.rows().end <= rows.start);
            let h_to = state
                .pages
                .partition_point(|page| page.row < rows.end)
                .max(h_from);
            entries.page_buf.clear();
            if !state.ensure_page_headers(
                chunk,
                column_type,
                h_from..h_to,
                &mut entries.page_buf,
                &mut entries.zstd_dctx,
                decompressed_pages,
            )? {
                pages.mark_offset_index_absent(row_group);
                // Corrupt OffsetIndex fell back to sequential read_directory(); request missing bytes.
                if every.is_some() {
                    state.list_missing_pages(chunk, wanted.end(), 0, gap_bytes, missing);
                } else {
                    state.list_missing(chunk, &wanted, gap_bytes, missing);
                }
                if !missing.is_empty() {
                    return Ok(Told::Missing);
                }
            }
        }
        let from = state
            .pages
            .partition_point(|page| page.rows().end <= rows.start);
        // True iff dictionary pages referencing the first dictionary cover `[rows.start, rows.end)`
        // contiguously without gaps or plain fallback pages.
        let is_all_dict_covered = {
            let mut covered = rows.start;
            let mut all_dict = true;
            for entry in &state.pages[from..] {
                if entry.row >= rows.end {
                    break;
                }
                if entry.row > covered || !entry.indexes_first_dictionary() {
                    all_dict = false;
                    break;
                }
                covered = entry.rows().end.min(rows.end);
            }
            all_dict && covered >= rows.end
        };
        if is_all_dict_covered {
            if let Some(outcome) = every {
                return Ok(Told::All(outcome));
            }
        }
        let is_page_discardable = !pages.is_consumed
            && is_only_test
            && self.fails.is_empty()
            && !fails_null
            && is_all_dict_covered;

        // Single-test fast path: write passing row bits directly into `bits.kept` without
        // allocating/clearing `passing`, `open`, or `stuck` or running a second `keep` pass.
        if is_only_test
            && !bits.is_begun
            && is_all_dict_covered
            && !self.can_fail
            && self.fails.is_empty()
            && !fails_null
            && every.is_none()
        {
            bits.begin_direct_kept()?;
            let mut is_costly = false;
            for (entry, at) in state.pages[from..].iter_mut().zip(from..) {
                let first = entry.row.max(rows.start);
                if first >= rows.end {
                    break;
                }
                let end = entry.rows().end.min(rows.end);
                let place = first - rows.start;
                let count = end - first;
                is_costly = true;
                if entry.shared.is_none() && entry.is_compressed() {
                    *decompressed_pages += 1;
                    entry.share(chunk, &allocator, &mut entries.zstd_dctx, Some(&mut *pool))?;
                    keep_page(&mut state.kept, at);
                }
                let Entries { scratch, tier, page_buf, zstd_dctx, .. } = entries;
                page_buf.clear();
                let data = entry.data(chunk, page_buf, zstd_dctx)?;
                test_rows(
                    *tier,
                    &data,
                    first - entry.row,
                    count,
                    &self.passes,
                    holds_null,
                    scratch,
                    &mut RowBits::new(&mut bits.kept, place),
                )?;
                if is_page_discardable || !bits.has_any_kept(place, count) {
                    if let Some(shared) = entry.shared.take() {
                        pool.park_page_same_allocator(shared);
                    }
                }
            }
            return Ok(Told::KeptDirect { is_costly });
        }

        bits.begin_test()?;
        let kept = WantedRows::Bits { first: rows.start, words: &bits.kept };
        let mut is_costly = false;
        let mut end = rows.start;
        for (entry, at) in state.pages[from..].iter_mut().zip(from..) {
            // the rows of the claim that the page holds
            let first = entry.row.max(rows.start);
            if first >= rows.end {
                break;
            }
            end = entry.rows().end.min(rows.end);
            let place = first - rows.start;
            let count = end - first;
            if !kept.has_any(first..end) {
                continue;
            }
            // the conjuncts were judged by the entries of the first dictionary
            if !entry.indexes_first_dictionary() {
                RowBits::new(&mut bits.open, place).push_all(true, count);
                continue;
            }
            match every {
                Some(Outcome::Holds) => {
                    RowBits::new(&mut bits.passing, place).push_all(true, count);
                    continue;
                }
                Some(_) => continue,
                None => is_costly = true,
            }
            if entry.shared.is_none() && entry.is_compressed() {
                *decompressed_pages += 1;
                entry.share(chunk, &allocator, &mut entries.zstd_dctx, Some(&mut *pool))?;
                keep_page(&mut state.kept, at);
            }
            let Entries { scratch, tier, page_buf, zstd_dctx, .. } = entries;
            page_buf.clear();
            let data = entry.data(chunk, page_buf, zstd_dctx)?;
            let mut test = |set, has_null, out: &mut AcVec<u64>| {
                test_rows(
                    *tier,
                    &data,
                    first - entry.row,
                    count,
                    set,
                    has_null,
                    scratch,
                    &mut RowBits::new(out, place),
                )
            };
            test(&self.passes, holds_null, &mut bits.passing)?;
            if !self.fails.is_empty() || fails_null {
                test(&self.fails, fails_null, &mut bits.open)?;
            }
            if is_page_discardable || !bits.leaves(place, count) {
                entry.shared = None;
            }
        }
        // a decode of rows that no page holds tells what is wrong with them
        let unknown = rows.end.saturating_sub(end);
        RowBits::new(&mut bits.open, end - rows.start).push_all(true, unknown);
        Ok(Told::Rows { is_costly })
    }

    /// What the conjuncts are for a NULL (or for the implicit `0` / `false` default of non-nullable
    /// `BOOLEAN`, `BYTE`, `SHORT` column tops, absent partitions, and Parquet def-level-0 nulls).
    fn null(&mut self, claim: Option<&mut Claim>, entries: &mut Entries) -> ParquetResult<Outcome> {
        if let Some(rf_ptr) = self.rf {
            // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for this call.
            let rf = &unsafe { &*rf_ptr }.value;
            let holds = if matches!(self.ty.tag(), tag::BOOLEAN | tag::BYTE | tag::SHORT) {
                rf.passes_zero_value()
            } else {
                rf.passes_null()
            };
            return Ok(if holds {
                Outcome::Holds
            } else {
                Outcome::Drops
            });
        }
        if let Some(outcome) = self.null {
            return Ok(outcome);
        }
        let claim = claim.ok_or_else(|| fmt_err!(InvalidLayout, "expr test requires Claim"))?;
        let mut outcome = [Outcome::Holds];
        entries.evaluate(claim, self, ColumnDesc::default(), &mut outcome)?;
        self.null = Some(outcome[0]);
        Ok(outcome[0])
    }

    /// Evaluates the conjuncts for the entries of `dict`, the dictionary of `chunk`.
    fn judge(
        &mut self,
        mut claim: Option<&mut Claim>,
        chunk: &ChunkPages,
        dict: &DictPage,
        entries: &mut Entries,
    ) -> ParquetResult<()> {
        self.is_judged = false;
        self.passes.reset(dict.num_values);
        self.fails.reset(dict.num_values);
        let physical_type = chunk.chunk.descriptor.primitive_type.physical_type;
        let mut outcomes = [Outcome::Holds; BATCH];
        let mut rf_selected = [0u32; BATCH];
        let mut is_quick = true;
        let mut first = 0usize;
        let mut byte_offset = 0usize;
        while first < dict.num_values {
            let remaining = dict.num_values - first;
            if !is_quick {
                // the rows of the other entries take their time in the filter, which a caller
                // can end
                for at in first..dict.num_values {
                    self.fails.insert(at)?;
                }
                break;
            }
            if let Some((count, next_offset)) =
                dict_batch_slice(dict.buffer, physical_type, byte_offset, remaining)
            {
                let column = entries.decode_slice(
                    chunk,
                    &dict.buffer[byte_offset..next_offset],
                    count,
                    self.ty,
                )?;
                if let Some(rf_ptr) = self.rf {
                    // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for this call.
                    let rf = &unsafe { &*rf_ptr }.value;
                    let kept = entries.probe_rf(rf, column, count, &mut rf_selected[..count])?;
                    for &at in &rf_selected[..kept] {
                        self.passes.insert(first + at as usize)?;
                    }
                } else {
                    let outcomes = &mut outcomes[..count];
                    outcomes.fill(Outcome::Holds);
                    let claim_ref = claim
                        .as_deref_mut()
                        .ok_or_else(|| fmt_err!(InvalidLayout, "expr test requires Claim"))?;
                    is_quick = entries.evaluate(claim_ref, self, column, outcomes)?;
                    for (at, outcome) in outcomes.iter().enumerate() {
                        match outcome {
                            Outcome::Holds => self.passes.insert(first + at)?,
                            Outcome::Fails => self.fails.insert(first + at)?,
                            Outcome::Drops => {}
                        }
                    }
                }
                first += count;
                byte_offset = next_offset;
            } else {
                // Fallback for types that cannot be sliced cleanly (e.g. Boolean or a
                // malformed ByteArray whose length prefix runs past the dictionary page).
                let column =
                    entries.decode_slice(chunk, &dict.buffer[byte_offset..], remaining, self.ty)?;
                for rel in (0..remaining).step_by(BATCH) {
                    let count = BATCH.min(remaining - rel);
                    if let Some(rf_ptr) = self.rf {
                        // SAFETY: caller keeps every `Shared<RuntimeFilter>` alive for this call.
                        let rf = &unsafe { &*rf_ptr }.value;
                        let sliced = ColumnDesc { identity_start: rel as i32, ..column };
                        let kept =
                            entries.probe_rf(rf, sliced, count, &mut rf_selected[..count])?;
                        for &at in &rf_selected[..kept] {
                            self.passes.insert(first + rel + at as usize)?;
                        }
                    } else {
                        let outcomes = &mut outcomes[..count];
                        if is_quick {
                            outcomes.fill(Outcome::Holds);
                            let column = ColumnDesc { identity_start: rel as i32, ..column };
                            let claim_ref = claim.as_deref_mut().ok_or_else(|| {
                                fmt_err!(InvalidLayout, "expr test requires Claim")
                            })?;
                            is_quick = entries.evaluate(claim_ref, self, column, outcomes)?;
                        } else {
                            outcomes.fill(Outcome::Fails);
                        }
                        for (at, outcome) in outcomes.iter().enumerate() {
                            match outcome {
                                Outcome::Holds => self.passes.insert(first + rel + at)?,
                                Outcome::Fails => self.fails.insert(first + rel + at)?,
                                Outcome::Drops => {}
                            }
                        }
                    }
                }
                break;
            }
        }
        self.is_judged = true;
        // nothing reads the entries again, and those of a text may take more than the rows
        entries.values = ColumnChunkBuffers::new(entries.columns.allocator().clone());
        Ok(())
    }
}

/// Finds the `(entry_count, next_byte_offset)` of the next batch of Plain-encoded
/// dictionary entries starting at `offset` in `buffer`.
fn dict_batch_slice(
    buffer: &[u8],
    physical_type: PhysicalType,
    offset: usize,
    remaining: usize,
) -> Option<(usize, usize)> {
    if remaining == 0 {
        return None;
    }
    let width = match physical_type {
        PhysicalType::Int32 | PhysicalType::Float => Some(4),
        PhysicalType::Int64 | PhysicalType::Double => Some(8),
        PhysicalType::Int96 => Some(12),
        PhysicalType::FixedLenByteArray(n) if n > 0 => Some(n),
        PhysicalType::ByteArray => None,
        PhysicalType::Boolean | PhysicalType::FixedLenByteArray(_) => return None,
    };
    if let Some(width) = width {
        let count = remaining.min(BATCH);
        let next = offset.checked_add(count.checked_mul(width)?)?;
        return (next <= buffer.len()).then_some((count, next));
    }
    let limit = remaining.min(BATCH);
    let mut pos = offset;
    let mut count = 0usize;
    while count < limit {
        let len_end = pos.checked_add(4)?;
        let len_bytes: [u8; 4] = buffer.get(pos..len_end)?.try_into().ok()?;
        let next = len_end.checked_add(u32::from_le_bytes(len_bytes) as usize)?;
        if next > buffer.len() {
            return None;
        }
        pos = next;
        count += 1;
        if pos - offset >= DICT_VAR_BATCH_BYTES {
            break;
        }
    }
    (count > 0).then_some((count, pos))
}

impl Entries {
    /// Decodes `num_values` Plain-encoded dictionary entries from `buffer` as rows of
    /// `chunk`, and describes them as a column of the type `ty`.
    fn decode_slice(
        &mut self,
        chunk: &ChunkPages,
        buffer: &[u8],
        num_values: usize,
        ty: SqlType,
    ) -> ParquetResult<ColumnDesc> {
        let num_values_i32 = i32::try_from(num_values)
            .map_err(|_| fmt_err!(InvalidLayout, "a dictionary of {} entries", num_values))?;
        // a dictionary is a page of values without levels
        let header = DataPageHeader::V1(DataPageHeaderV1 {
            num_values: num_values_i32,
            encoding: Encoding::Plain.into(),
            definition_level_encoding: Encoding::Rle.into(),
            repetition_level_encoding: Encoding::Rle.into(),
            statistics: None,
        });
        let descriptor = Descriptor { max_def_level: 0, ..chunk.chunk.descriptor.clone() };
        let page = DataPage {
            buffer,
            header: &header,
            descriptor: &descriptor,
            position: None,
            delta_resume: None,
        };
        let values = &mut self.values;
        values.reset();
        let is_symbol_as_varchar = chunk.to_type.tag() == ColumnTypeTag::Symbol
            && chunk.chunk.descriptor.primitive_type.physical_type == PhysicalType::ByteArray;
        let effective_col_info = if is_symbol_as_varchar {
            QdbMetaCol {
                column_type: ColumnType::new(ColumnTypeTag::Varchar, 0),
                ..chunk.col_info
            }
        } else {
            chunk.col_info
        };
        let effective_to_type = if is_symbol_as_varchar {
            ColumnType::new(ColumnTypeTag::Varchar, 0)
        } else {
            chunk.to_type
        };
        decode_page(&page, None, values, effective_col_info, 0, num_values, None)
            .with_context(|_| "could not decode a dictionary".to_string())?;
        values.refresh_ptrs()?;
        if !is_symbol_as_varchar {
            post_convert(chunk.source_type, chunk.to_type, values)?;
        }
        Ok(ColumnDesc {
            layout: match effective_to_type.tag() {
                ColumnTypeTag::Binary => layout::BINARY,
                ColumnTypeTag::String => layout::STRING,
                ColumnTypeTag::Varchar => layout::VARCHAR,
                ColumnTypeTag::VarcharSlice => layout::VARCHAR_SLICE,
                _ => layout::FIXED,
            },
            ty: if is_symbol_as_varchar {
                SqlType::VARCHAR.code()
            } else {
                ty.code()
            },
            data: values.data_vec.as_ptr() as u64,
            data_size: values.data_vec.len() as u64,
            aux: values.aux_vec.as_ptr() as u64,
            aux_size: values.aux_vec.len() as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        })
    }

    /// Probes `rows` decoded dictionary entries in `column` against `rf`, writing surviving
    /// entry indices into `out` and returning their count.
    fn probe_rf(
        &mut self,
        rf: &RuntimeFilter,
        column: ColumnDesc,
        rows: usize,
        out: &mut [u32],
    ) -> ParquetResult<usize> {
        let scratch = self
            .probe_scratch
            .get_or_insert_with(|| ProbeScratch::new(self.columns.allocator()));
        let cols = [column];
        // SAFETY: `column` points to `self.values`, live and immutable for this call.
        unsafe { rf.probe_batch(&cols, &[0], rows, None, out, scratch) }.map_err(of_kernel)
    }

    /// Evaluates the conjuncts of `test` for each row of `column`, and lets `outcomes`
    /// hold where all do. Returns whether it had the time for all rows, see
    /// [`State::test_conjunct`].
    fn evaluate(
        &mut self,
        claim: &mut Claim,
        test: &Test,
        column: ColumnDesc,
        outcomes: &mut [Outcome],
    ) -> ParquetResult<bool> {
        let Claim { state, share, .. } = claim;
        self.columns.clear();
        self.columns.resize(
            state.program().column_count() as usize,
            ColumnDesc::default(),
        )?;
        if let Some(target) = self.columns.get_mut(test.column as usize) {
            *target = column;
        }
        let rows = outcomes.len();
        let mut own = [Outcome::Drops; BATCH];
        let own = &mut own[..rows];
        let mut members = test.members;
        let mut is_complete = true;
        while members != 0 {
            let at = members.trailing_zeros() as usize;
            members &= members - 1;
            // SAFETY: the column describes the entries, which nothing changes, or no
            // values at all.
            is_complete &= unsafe { state.test_conjunct(at, &self.columns, rows, *share, own) }
                .map_err(of_kernel)?;
            for (outcome, own) in outcomes.iter_mut().zip(own.iter()) {
                if *outcome == Outcome::Holds {
                    *outcome = *own;
                }
            }
        }
        Ok(is_complete)
    }
}

impl Rows {
    /// Initializes `kept` from an earlier stage's kept-row bitmap so subsequent tests intersect
    /// onto its surviving rows and skip pages with zero surviving bits.
    fn begin_from_kept(&mut self, initial: &[u64]) -> ParquetResult<()> {
        let words = self.count.div_ceil(64);
        if initial.len() < words {
            return Err(fmt_err!(
                InvalidLayout,
                "initial kept bitmap has {} words, need {}",
                initial.len(),
                words
            ));
        }
        self.kept.clear();
        self.kept.extend_from_slice(&initial[..words])?;
        let rem = self.count % 64;
        if rem != 0 {
            if let Some(last) = self.kept.last_mut() {
                *last &= first_rows(rem);
            }
        }
        self.is_begun = true;
        self.has_stuck_init = false;
        Ok(())
    }

    /// Initializes only `kept` (zeroed) for the single-test direct write fast path.
    fn begin_direct_kept(&mut self) -> ParquetResult<()> {
        let words = self.count.div_ceil(64);
        self.kept.clear();
        self.kept.resize(words, 0)?;
        self.is_begun = true;
        self.has_stuck_init = false;
        Ok(())
    }

    /// Clears the bits of a test. The first one of a claim starts with all of its rows.
    fn begin_test(&mut self) -> ParquetResult<()> {
        let words = self.count.div_ceil(64);
        for bits in [&mut self.passing, &mut self.open] {
            bits.clear();
            bits.resize(words, 0)?;
        }
        if !self.is_begun {
            for bits in [&mut self.stuck, &mut self.kept] {
                bits.clear();
                bits.resize(words, 0)?;
            }
            RowBits::new(&mut self.kept, 0).push_all(true, self.count);
            self.is_begun = true;
            self.has_stuck_init = true;
        } else if !self.has_stuck_init {
            self.stuck.clear();
            self.stuck.resize(words, 0)?;
            self.has_stuck_init = true;
        }
        Ok(())
    }

    /// Applies a uniform `Outcome` across all rows without touching `passing`/`open`/`stuck`
    /// on the common `Holds`/`Drops` paths. Returns `(left_count, is_proven, optional_runs_hint)`.
    fn apply_all(
        &mut self,
        outcome: Outcome,
        current_left: usize,
        can_fail: bool,
        tier: Tier,
    ) -> ParquetResult<(usize, bool, Option<usize>)> {
        match outcome {
            Outcome::Holds => {
                if !self.is_begun {
                    let words = self.count.div_ceil(64);
                    self.kept.clear();
                    self.kept.resize(words, 0)?;
                    RowBits::new(&mut self.kept, 0).push_all(true, self.count);
                    self.is_begun = true;
                    self.has_stuck_init = false;
                    return Ok((self.count, true, Some(usize::from(self.count > 0))));
                }
                // Existing `kept` and `stuck` are unchanged; every kept row passes.
                Ok((current_left, true, None))
            }
            Outcome::Drops => {
                if !self.is_begun {
                    let words = self.count.div_ceil(64);
                    self.kept.clear();
                    self.kept.resize(words, 0)?;
                    self.is_begun = true;
                    self.has_stuck_init = false;
                    return Ok((0, true, Some(0)));
                }
                if !self.has_stuck_init {
                    self.kept.fill(0);
                    return Ok((0, true, Some(0)));
                }
                self.tell_all(Outcome::Drops)?;
                let (count, is_proven) = self.keep(can_fail, tier);
                Ok((count, is_proven, None))
            }
            Outcome::Fails => {
                self.tell_all(Outcome::Fails)?;
                let (count, is_proven) = self.keep(can_fail, tier);
                Ok((count, is_proven, None))
            }
        }
    }

    /// Tells the same of all rows.
    fn tell_all(&mut self, outcome: Outcome) -> ParquetResult<()> {
        let rows = self.count;
        self.begin_test()?;
        match outcome {
            Outcome::Drops => {}
            Outcome::Holds => RowBits::new(&mut self.passing, 0).push_all(true, rows),
            Outcome::Fails => RowBits::new(&mut self.open, 0).push_all(true, rows),
        }
        Ok(())
    }

    /// Drops the rows that the current test tells to. Returns how many are left, and
    /// whether its conjuncts hold for all of them. Dispatched through [`SimdTask`] so
    /// x86-64 AVX2/AVX-512 uses SIMD bitwise ops and hardware `popcnt`.
    fn keep(&mut self, can_fail: bool, tier: Tier) -> (usize, bool) {
        let Self { kept, stuck, passing, open, .. } = self;
        dispatch(tier, KeepRows { kept, stuck, passing, open, can_fail })
    }

    /// Whether `kept` has any bit set in `[first, first + count)`.
    fn has_any_kept(&self, first: usize, count: usize) -> bool {
        (0..count).step_by(64).any(|at| {
            let taken = u64::MAX >> (64 - (count - at).min(64));
            word_at(&self.kept, first + at) & taken != 0
        })
    }

    /// Whether the current test leaves any of the `count` rows from `first` on.
    fn leaves(&self, first: usize, count: usize) -> bool {
        (0..count).step_by(64).any(|at| {
            let word = |bits| word_at(bits, first + at);
            let taken = u64::MAX >> (64 - (count - at).min(64));
            let left = word(&self.passing) | word(&self.open) | word(&self.stuck);
            word(&self.kept) & left & taken != 0
        })
    }

    /// The runs of neighbouring rows that are left.
    fn runs(&self, tier: Tier) -> usize {
        dispatch(tier, CountBitsAndRuns { words: &self.kept }).1
    }
}

/// Intersects `kept` with `passing | open | stuck`, updates `stuck` if `can_fail`,
/// and returns `(kept_row_count, is_proven)` using SIMD bitwise lanes + hardware `popcnt`.
struct KeepRows<'a> {
    kept: &'a mut [u64],
    stuck: &'a mut [u64],
    passing: &'a [u64],
    open: &'a [u64],
    can_fail: bool,
}

impl SimdTask for KeepRows<'_> {
    type Output = (usize, bool);

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> (usize, bool) {
        let Self { kept, stuck, passing, open, can_fail } = self;
        let n = kept
            .len()
            .min(stuck.len())
            .min(passing.len())
            .min(open.len());
        let mut count = 0usize;
        let mut unproven_v = u64x4::splat(0);
        let mut i = 0usize;

        while i + 4 <= n {
            let k_v = u64x4::from_array([kept[i], kept[i + 1], kept[i + 2], kept[i + 3]]);
            let s_v = u64x4::from_array([stuck[i], stuck[i + 1], stuck[i + 2], stuck[i + 3]]);
            let p_v =
                u64x4::from_array([passing[i], passing[i + 1], passing[i + 2], passing[i + 3]]);
            let o_v = u64x4::from_array([open[i], open[i + 1], open[i + 2], open[i + 3]]);
            let new_k = k_v & (p_v | o_v | s_v);
            unproven_v |= new_k & (o_v | !p_v);
            let k_arr = new_k.to_array();
            kept[i] = k_arr[0];
            kept[i + 1] = k_arr[1];
            kept[i + 2] = k_arr[2];
            kept[i + 3] = k_arr[3];
            if can_fail {
                let new_s = (s_v | (new_k & o_v)).to_array();
                stuck[i] = new_s[0];
                stuck[i + 1] = new_s[1];
                stuck[i + 2] = new_s[2];
                stuck[i + 3] = new_s[3];
            }
            count += k_arr[0].count_ones() as usize
                + k_arr[1].count_ones() as usize
                + k_arr[2].count_ones() as usize
                + k_arr[3].count_ones() as usize;
            i += 4;
        }

        let u_arr = unproven_v.to_array();
        let mut unproven = u_arr[0] | u_arr[1] | u_arr[2] | u_arr[3];
        while i < n {
            let p = passing[i];
            let o = open[i];
            let s = stuck[i];
            let k = kept[i] & (p | o | s);
            kept[i] = k;
            unproven |= k & (o | !p);
            if can_fail {
                stuck[i] = s | (k & o);
            }
            count += k.count_ones() as usize;
            i += 1;
        }
        (count, unproven == 0)
    }
}

/// Fused single-pass bit-count and run-count over a `u64` row bitmap, compiled inside
/// [`SimdTask`] so x86-64 AVX2/AVX-512 tiers emit hardware `popcnt`.
struct CountBitsAndRuns<'a> {
    words: &'a [u64],
}

impl SimdTask for CountBitsAndRuns<'_> {
    type Output = (usize, usize);

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> (usize, usize) {
        let mut count = 0usize;
        let mut runs = 0usize;
        let mut before = 0u64;
        for &kept in self.words {
            count += kept.count_ones() as usize;
            let starts = kept & !(kept << 1 | before);
            before = kept >> 63;
            runs += starts.count_ones() as usize;
        }
        (count, runs)
    }
}

/// Appends the places of the bits that `words` sets, plus `first`, to `rows`.
struct ListRows<'a> {
    words: &'a [u64],
    first: usize,
    rows: RowList<'a>,
}

impl SimdTask for ListRows<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) {
        let Self { words, first, mut rows } = self;
        for (at, &word) in words.iter().enumerate() {
            rows.put(simd, word, first + at * WORD);
        }
    }
}

fn of_kernel(error: KernelError) -> ParquetError {
    match error.kind() {
        KernelErrorKind::OutOfMemory(failure) => {
            fmt_err!(OutOfMemory(*failure), "{}", error.message())
        }
        KernelErrorKind::InvalidArgument | KernelErrorKind::Query | KernelErrorKind::Cut => {
            fmt_err!(InvalidLayout, "{}", error.message())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::errors::ErrorKind;
    use crate::kernel::expr::filter::{testable_columns, Candidates};
    use crate::kernel::expr::program::flags;
    use crate::kernel::expr::tests::layouts::{utf16, Column};
    use crate::kernel::expr::tests::{fixed, state, Writer};
    use crate::parquet::qdb_metadata::{QdbMeta, QDB_META_KEY};
    use crate::parquet::tests::ColumnTypeTagExt;
    use crate::parquet_metadata::convert::{convert_from_parquet, NoBloomFilterSource};
    use crate::parquet_metadata::ParquetMetaReader;
    use crate::parquet_read::column_chunk::tests::ReadFile;
    use crate::parquet_read::decode_column::reconstruct_descriptor;
    use crate::parquet_read::parquet_meta_decode::{filter_chunk, ColumnChunkSource};
    use crate::parquet_read::ParquetDecoder;
    use parquet::basic::{Compression, Repetition, Type as PhysicalType};
    use parquet::data_type::{ByteArray, ByteArrayType, Int32Type, Int64Type};
    use parquet::file::properties::{WriterProperties, WriterVersion};
    use parquet::file::writer::SerializedFileWriter;
    use parquet::format::KeyValue;
    use parquet::schema::types::{ColumnPath, Type};
    use parquet2::read::read_metadata_with_size;
    use std::io::Cursor;
    use std::sync::Arc;

    const ROWS: usize = 1_000;
    const PAGE_ROWS: usize = 100;
    /// The first pages of a dictionary of `MIXED` hold indexes, the others values.
    const DICTIONARY_BYTES: usize = 1_600;

    const LONG: u32 = 0;
    const TEXT: u32 = 1;
    const CHAR: u32 = 2;
    const NULL: u32 = 3;
    const PLAIN: u32 = 4;
    const MIXED: u32 = 5;
    const COLUMNS: u32 = 6;

    /// The rows of a file in one row group, whose columns are in the order of their
    /// indexes.
    struct File {
        longs: [Vec<i64>; COLUMNS as usize],
        texts: Vec<Option<String>>,
        varchars: Column,
        chars: Vec<u16>,
        parquet: Vec<u8>,
        meta: Vec<u8>,
        meta_size: u64,
    }

    impl File {
        /// `failing` are the rows whose CHAR is no BOOLEAN.
        fn new(version: WriterVersion, compression: Compression, failing: &[usize]) -> Self {
            let nullable = |row: usize, value: usize| {
                if row.is_multiple_of(7) {
                    i64::MIN
                } else {
                    value as i64
                }
            };
            let longs = |f: &dyn Fn(usize) -> i64| (0..ROWS).map(f).collect::<Vec<_>>();
            let longs = [
                longs(&|row| nullable(row, row * 37 % 40)),
                Vec::new(),
                Vec::new(),
                longs(&|_| i64::MIN),
                longs(&|row| nullable(row, row * 11 % 50)),
                longs(&|row| (row * 7 % 900) as i64),
            ];
            let texts: Vec<Option<String>> = (0..ROWS)
                .map(|row| (row % 5 != 0).then(|| format!("key-{}", row / 20 % 13)))
                .collect();
            let chars: Vec<u16> = (0..ROWS)
                .map(|row| match row {
                    _ if failing.contains(&row) => b'?' as u16,
                    _ if row % 3 == 0 => b'F' as u16,
                    _ => b'T' as u16,
                })
                .collect();
            let bytes: Vec<_> = texts
                .iter()
                .map(|t| t.as_deref().map(|t| t.as_bytes().to_vec()))
                .collect();
            let mut file = Self {
                longs,
                varchars: Column::varchar(&bytes),
                texts,
                chars,
                parquet: Vec::new(),
                meta: Vec::new(),
                meta_size: 0,
            };
            file.write(version, compression);
            file
        }

        fn write(&mut self, version: WriterVersion, compression: Compression) {
            let mut qdb_meta = QdbMeta::new(COLUMNS as usize);
            let mut fields = Vec::new();
            for (at, tag) in [
                ColumnTypeTag::Long,
                ColumnTypeTag::Varchar,
                ColumnTypeTag::Char,
                ColumnTypeTag::Long,
                ColumnTypeTag::Long,
                ColumnTypeTag::Long,
            ]
            .into_iter()
            .enumerate()
            {
                qdb_meta.schema.push(QdbMetaCol {
                    column_type: tag.into_type(),
                    column_top: 0,
                    format: None,
                    ascii: None,
                    id: None,
                });
                let physical = match tag {
                    ColumnTypeTag::Varchar => PhysicalType::BYTE_ARRAY,
                    ColumnTypeTag::Char => PhysicalType::INT32,
                    _ => PhysicalType::INT64,
                };
                let repetition = if [CHAR, MIXED].contains(&(at as u32)) {
                    Repetition::REQUIRED
                } else {
                    Repetition::OPTIONAL
                };
                let field = Type::primitive_type_builder(&format!("c{at}"), physical)
                    .with_id(Some(at as i32))
                    .with_repetition(repetition)
                    .build();
                fields.push(Arc::new(field.unwrap()));
            }
            let schema = Type::group_type_builder("schema")
                .with_fields(fields)
                .build();
            let props = WriterProperties::builder()
                .set_writer_version(version)
                .set_compression(compression)
                .set_data_page_row_count_limit(PAGE_ROWS)
                .set_write_batch_size(PAGE_ROWS)
                .set_dictionary_page_size_limit(DICTIONARY_BYTES)
                .set_column_dictionary_enabled(ColumnPath::from(format!("c{PLAIN}")), false)
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    QDB_META_KEY.to_string(),
                    qdb_meta.serialize().unwrap(),
                )]))
                .build();
            let mut cursor = Cursor::new(Vec::new());
            let mut writer =
                SerializedFileWriter::new(&mut cursor, Arc::new(schema.unwrap()), Arc::new(props))
                    .unwrap();
            let mut group = writer.next_row_group().unwrap();
            for column in 0..COLUMNS {
                let mut target = group.next_column().unwrap().unwrap();
                match column {
                    TEXT => {
                        let texts = self.texts.iter().flatten();
                        let values: Vec<_> = texts.map(|t| ByteArray::from(t.as_str())).collect();
                        let levels: Vec<_> =
                            self.texts.iter().map(|t| t.is_some() as i16).collect();
                        target
                            .typed::<ByteArrayType>()
                            .write_batch(&values, Some(&levels), None)
                            .unwrap();
                    }
                    CHAR => {
                        let values: Vec<i32> = self.chars.iter().map(|&c| c as i32).collect();
                        target
                            .typed::<Int32Type>()
                            .write_batch(&values, None, None)
                            .unwrap();
                    }
                    _ => {
                        let longs = &self.longs[column as usize];
                        let is_value = |v: &i64| *v != i64::MIN;
                        let values: Vec<i64> = longs.iter().copied().filter(is_value).collect();
                        let levels: Vec<_> = longs.iter().map(|v| is_value(v) as i16).collect();
                        let levels = (column != MIXED).then_some(&levels[..]);
                        target
                            .typed::<Int64Type>()
                            .write_batch(&values, levels, None)
                            .unwrap();
                    }
                }
                target.close().unwrap();
            }
            group.close().unwrap();
            writer.close().unwrap();
            self.parquet = cursor.into_inner();
            let size = self.parquet.len() as u64;
            let metadata = read_metadata_with_size(&mut Cursor::new(&self.parquet), size).unwrap();
            (self.meta, self.meta_size) =
                convert_from_parquet(&metadata, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None)
                    .unwrap();
        }

        /// The rows as the columns of a batch that starts with row `first`.
        fn columns(&self, first: usize) -> Vec<ColumnDesc> {
            (0..COLUMNS)
                .map(|column| ColumnDesc {
                    identity_start: first as i32,
                    ..match column {
                        TEXT => self.varchars.desc(),
                        CHAR => fixed(SqlType::CHAR, &self.chars),
                        _ => fixed(SqlType::LONG, &self.longs[column as usize]),
                    }
                })
                .collect()
        }
    }

    /// Where a driver takes the chunks of a file from.
    enum Source {
        /// A mapping, with the metadata of the footer.
        Footer,
        /// A mapping, with the metadata of the `_pm` file.
        Mapped,
        /// The ranges that the filter asks for.
        Read(Box<ReadFile>),
    }

    /// A driver with its filter.
    struct Driver {
        filter: DictionaryFilter,
        progress: DecodeProgress,
        source: Source,
    }

    impl Driver {
        fn new(tas: &TestAllocatorState, source: Source) -> Self {
            Self {
                filter: DictionaryFilter::new(&tas.allocator()),
                progress: DecodeProgress::default(),
                source,
            }
        }

        fn apply(
            &mut self,
            file: &File,
            state: &mut State,
            rows: Range<usize>,
        ) -> ParquetResult<()> {
            let Self { filter, progress, source } = self;
            let tas = TestAllocatorState::new();
            let size = file.parquet.len() as u64;
            let decoder =
                ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size)?;
            let reader = ParquetMetaReader::from_file_size(&file.meta, file.meta_size)?;
            loop {
                let bytes = &*source;
                let mut missing = Vec::new();
                let gap_bytes = match bytes {
                    Source::Read(read) => read.extents().gap_bytes(),
                    _ => 0,
                };
                let mut claim = Claim {
                    state: &mut *state,
                    row_group: 0,
                    rows: rows.clone(),
                    share: 0,
                };
                let mut chunks = Chunks { progress, gap_bytes, missing: &mut missing };
                filter.apply(&mut claim, &mut chunks, COLUMNS, |column| {
                    let ty = match column {
                        TEXT => ColumnTypeTag::VarcharSlice,
                        CHAR => ColumnTypeTag::Char,
                        _ => ColumnTypeTag::Long,
                    };
                    let (column, ty) = (column as i32, ty.into_type());
                    let source = match bytes {
                        Source::Footer => {
                            let end = rows.end as u32;
                            return decoder.filter_chunk(&file.parquet, column, ty, 0, end);
                        }
                        Source::Mapped => ColumnChunkSource::File(&file.parquet),
                        Source::Read(read) => ColumnChunkSource::Extents(read.extents()),
                    };
                    filter_chunk(source, &reader, column, ty, 0)
                })?;
                match source {
                    Source::Read(read) => {
                        read.extents().set_missing(&mut missing);
                        if !read.read_missing() {
                            return Ok(());
                        }
                    }
                    _ => {
                        assert!(missing.is_empty());
                        return Ok(());
                    }
                }
            }
        }
    }

    /// A conjunct, whose value for a row is `None` when it fails.
    #[derive(Copy, Clone, Debug, PartialEq)]
    enum Term {
        Below(u32, i64),
        /// `column = NULL`
        IsNull(u32),
        Like(&'static str),
        IsTrue,
        /// Reads two columns.
        Less(u32, u32),
        Random,
    }

    impl Term {
        fn write(self, w: &mut Writer) -> u16 {
            use SqlType as T;
            match self {
                Term::Below(column, limit) => {
                    let (a, b) = (w.column(column, T::LONG), w.long(limit));
                    w.call("LT_LONG", T::BOOLEAN, &[a, b])
                }
                Term::IsNull(column) => {
                    let (a, b) = (w.column(column, T::LONG), w.long(i64::MIN));
                    w.call("EQ_LONG", T::BOOLEAN, &[a, b])
                }
                Term::Like(pattern) => {
                    let a = w.column(TEXT, T::VARCHAR);
                    let b = w.constant(T::STRING, &utf16(pattern));
                    w.call("LIKE", T::BOOLEAN, &[a, b])
                }
                Term::IsTrue => {
                    let a = w.column(CHAR, T::CHAR);
                    w.call("CAST", T::BOOLEAN, &[a])
                }
                Term::Less(left, right) => {
                    let (a, b) = (w.column(left, T::LONG), w.column(right, T::LONG));
                    w.call("LT_LONG", T::BOOLEAN, &[a, b])
                }
                Term::Random => {
                    let (a, b) = (w.call("RND_NUMBER", T::INT, &[]), w.column(LONG, T::LONG));
                    w.call_flags("LT_LONG", flags::NEGATED, T::BOOLEAN, &[a, b])
                }
            }
        }

        fn holds(self, file: &File, row: usize) -> Option<bool> {
            let long = |column: u32| file.longs[column as usize][row];
            let less = |a: i64, b: i64| a != i64::MIN && b != i64::MIN && a < b;
            match self {
                Term::Below(column, limit) => Some(less(long(column), limit)),
                Term::IsNull(column) => Some(long(column) == i64::MIN),
                Term::Like(pattern) => {
                    let pattern = pattern.trim_matches('%');
                    Some(
                        file.texts[row]
                            .as_ref()
                            .is_some_and(|t| t.contains(pattern)),
                    )
                }
                Term::IsTrue => match file.chars[row] as u8 {
                    b'T' => Some(true),
                    b'F' => Some(false),
                    _ => None,
                },
                Term::Less(left, right) => Some(less(long(left), long(right))),
                Term::Random => panic!("a random number"),
            }
        }
    }

    fn conjunction(terms: &[Term]) -> Writer {
        let mut w = Writer::default();
        let args: Vec<u16> = terms.iter().map(|term| term.write(&mut w)).collect();
        let root = args
            .into_iter()
            .reduce(|a, b| w.call("AND", SqlType::BOOLEAN, &[a, b]));
        w.root(root.unwrap());
        w
    }

    /// The rows of `rows` that pass before the first that fails, and that one.
    fn expected(terms: &[Term], file: &File, rows: Range<usize>) -> (Vec<usize>, Option<usize>) {
        let mut passed = Vec::new();
        for row in rows {
            match terms
                .iter()
                .map(|t| t.holds(file, row))
                .find(|h| *h != Some(true))
            {
                None => passed.push(row),
                Some(None) => return (passed, Some(row)),
                Some(_) => {}
            }
        }
        (passed, None)
    }

    /// The bits of the rows that are left, if a dictionary told anything.
    fn words(applied: &Applied, rows: usize) -> Option<&[u64]> {
        // SAFETY: the filter leaves a bit for each row, or none at all.
        (!applied.kept.is_null())
            .then(|| unsafe { std::slice::from_raw_parts(applied.kept, rows.div_ceil(64)) })
    }

    fn kept(filter: &DictionaryFilter, rows: usize) -> Vec<usize> {
        let applied = filter.applied();
        let Some(words) = words(applied, rows) else {
            assert_eq!(
                (applied.count as usize, applied.runs, applied.proven),
                (rows, 1, 0)
            );
            return (0..rows).collect();
        };
        let kept: Vec<usize> = (0..rows)
            .filter(|row| words[row / 64] >> (row % 64) & 1 != 0)
            .collect();
        let ones: u32 = words.iter().map(|word| word.count_ones()).sum();
        assert_eq!(ones as usize, kept.len());
        assert_eq!(applied.count as usize, kept.len());
        let is_start = |&at: &usize| at == 0 || kept[at - 1] + 1 != kept[at];
        let runs = (0..kept.len()).filter(is_start).count();
        assert_eq!(applied.runs as usize, runs);
        for is_descending in [false, true] {
            let mut listed = vec![0; kept.len()];
            filter.list_rows(7, is_descending, &mut listed);
            if is_descending {
                listed.reverse();
            }
            assert!(listed
                .iter()
                .map(|&row| row as usize)
                .eq(kept.iter().map(|row| row + 7)));
        }
        kept
    }

    fn read(file: &File, gap_bytes: u64) -> Source {
        Source::Read(Box::new(ReadFile::new(&file.parquet, gap_bytes)))
    }

    fn files(failing: &[usize]) -> Vec<(String, File)> {
        let mut files = Vec::new();
        for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
            for compression in [Compression::UNCOMPRESSED, Compression::SNAPPY] {
                files.push((
                    format!("{version:?} {compression:?}"),
                    File::new(version, compression, failing),
                ));
            }
        }
        files
    }

    /// Whatever the encodings and the claims, the filter selects the rows and raises the
    /// error it does without dictionaries, from the rows and conjuncts that these leave.
    #[test]
    fn leaves_what_the_filter_needs() {
        let tas = TestAllocatorState::new();
        let filters: [&[Term]; 14] = [
            &[Term::Below(LONG, 17)],
            &[Term::IsNull(LONG)],
            &[Term::Like("%-1%")],
            &[Term::Below(LONG, 1_000), Term::Like("%key%")],
            &[Term::Below(MIXED, 300)],
            &[
                Term::Below(MIXED, 300),
                Term::Below(LONG, 20),
                Term::Below(MIXED, 90),
            ],
            &[Term::Below(PLAIN, 30), Term::Below(LONG, 20)],
            &[Term::IsNull(NULL), Term::Like("%2%")],
            &[Term::Below(NULL, 9), Term::Like("%2%")],
            &[Term::IsTrue],
            &[Term::Like("%-1%"), Term::IsTrue, Term::Below(LONG, 30)],
            &[
                Term::Below(LONG, 30),
                Term::Less(LONG, PLAIN),
                Term::IsTrue,
                Term::IsNull(PLAIN),
            ],
            &[
                Term::IsTrue,
                Term::Below(MIXED, 700),
                Term::Like("%-1%"),
                Term::IsTrue,
            ],
            &[
                Term::Below(PLAIN, 45),
                Term::IsTrue,
                Term::Below(LONG, 11),
                Term::Below(LONG, 9),
            ],
        ];
        let mut errors = 0;
        let mut dropped = 0;
        let mut decided = 0;
        for failing in [&[][..], &[333], &[2, 640, 641]] {
            for (name, file) in files(failing) {
                for terms in filters {
                    for (size, source) in [
                        (ROWS, Source::Mapped),
                        (ROWS, Source::Footer),
                        (ROWS, read(&file, 0)),
                        (250, Source::Mapped),
                        (250, read(&file, 700)),
                        (97, Source::Footer),
                    ] {
                        let mut s = state(&conjunction(terms), &tas);
                        let mut driver = Driver::new(&tas, source);
                        for first in (0..ROWS).step_by(size) {
                            let rows = first..(first + size).min(ROWS);
                            let context = format!("{name} {terms:?} {failing:?} {rows:?}");
                            driver.apply(&file, &mut s, rows.clone()).unwrap();
                            let filter = &driver.filter;
                            let applied = *filter.applied();
                            if applied.is_decided != 0 {
                                decided += 1;
                                let kept = kept(filter, rows.len());
                                let kept = kept.iter().map(|row| first + row).collect();
                                assert_eq!((kept, None), expected(terms, &file, rows.clone()));
                            }
                            dropped += rows.len() - kept(filter, rows.len()).len();
                            let mut target = vec![0; rows.len()];
                            let candidates = words(&applied, rows.len())
                                .map(|words| Candidates::new(words, 0, false));
                            // SAFETY: the columns outlive the evaluation.
                            let count = unsafe {
                                s.filter(
                                    &file.columns(first),
                                    rows.len(),
                                    0,
                                    applied.proven,
                                    candidates,
                                    &mut target,
                                )
                            }
                            .unwrap();
                            let actual = target[..count].iter().map(|&r| first + r as usize);
                            let failed = s.errors().first().map(|error| {
                                assert_eq!(error.kind, ErrorKind::InconvertibleChar as u16);
                                first + error.row as usize
                            });
                            errors += failed.is_some() as usize;
                            let expected = expected(terms, &file, rows);
                            assert_eq!((actual.collect(), failed), expected, "{context}");
                        }
                    }
                }
            }
        }
        assert!(errors > 100, "{errors}");
        assert!(dropped > 100_000, "{dropped}");
        assert!(decided > 100, "{decided}");
    }

    /// The rows and the conjuncts that a claim of the whole row group leaves, and the
    /// pages it decompresses.
    fn applied(terms: &[Term], file: &File) -> (Vec<usize>, u64, u64) {
        let tas = TestAllocatorState::new();
        let mut s = state(&conjunction(terms), &tas);
        let mut driver = Driver::new(&tas, Source::Mapped);
        driver.apply(file, &mut s, 0..ROWS).unwrap();
        let proven = driver.filter.applied().proven;
        (
            kept(&driver.filter, ROWS),
            proven,
            driver.progress.decompressed_pages(),
        )
    }

    #[test]
    fn a_dictionary_decides_its_conjuncts() {
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let all: Vec<usize> = (0..ROWS).collect();
        // the dictionary and ten pages
        for (terms, pages) in [
            (&[Term::Below(LONG, 17)][..], 11),
            (&[Term::IsNull(LONG)], 11),
            // the texts pass in seven pages, so the second conjunct reads no others
            (&[Term::Like("%-1%"), Term::Below(LONG, 17)], 11 + 8),
            // the conjuncts on a column take its pages once
            (&[Term::Below(LONG, 17), Term::Below(LONG, 9)], 11),
            (&[Term::IsTrue], 11),
            // no entry holds
            (&[Term::Below(LONG, 0)], 1),
            // nor does the row that every other conjunct could keep
            (&[Term::Below(LONG, 0), Term::Like("%-1%")], 1),
            // every entry holds, but NULL does not
            (&[Term::Below(LONG, 1_000)], 11),
            // the column is NULL
            (&[Term::IsNull(NULL)], 0),
            (&[Term::Below(NULL, 9)], 0),
        ] {
            let (rows, proven, decompressed) = applied(terms, &file);
            assert_eq!((rows, None), expected(terms, &file, 0..ROWS), "{terms:?}");
            let is_empty = expected(terms, &file, 0..ROWS).0.is_empty();
            if !is_empty {
                assert_eq!(proven, (1 << terms.len()) - 1, "{terms:?}");
            }
            assert_eq!(decompressed, pages, "{terms:?}");
        }
        // pages of values, no column of its own and random numbers decide nothing
        for terms in [
            &[Term::Below(PLAIN, 17)][..],
            &[Term::Less(LONG, PLAIN)],
            &[Term::Below(LONG, 17), Term::Random],
        ] {
            assert_eq!(applied(terms, &file), (all.clone(), 0, 0), "{terms:?}");
        }
    }

    /// The pages of values that follow those of indexes keep their rows, and their
    /// conjunct stays.
    #[test]
    fn pages_of_values_stay_undecided() {
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let terms = [Term::Below(MIXED, 90)];
        let (rows, proven, pages) = applied(&terms, &file);
        assert_eq!(proven, 0);
        let first = rows
            .iter()
            .find(|&&row| !terms[0].holds(&file, row).unwrap());
        let first = *first.unwrap();
        assert!(first % PAGE_ROWS == 0 && first > 0, "{first}");
        assert_eq!(pages as usize, 1 + first / PAGE_ROWS);
        let mut expected = expected(&terms, &file, 0..first).0;
        expected.extend(first..ROWS);
        assert_eq!(rows, expected);
    }

    /// The conjuncts are judged by the entries of the first dictionary, so the pages after another
    /// one stay undecided: QuestDB 9.3.1 wrote a dictionary for each partition of a row group.
    #[test]
    fn pages_of_a_later_dictionary_stay_undecided() {
        for compression in [Compression::UNCOMPRESSED, Compression::SNAPPY] {
            let second = File::new(WriterVersion::PARQUET_1_0, compression, &[]);
            let mut first = File::new(WriterVersion::PARQUET_1_0, compression, &[]);
            for value in first.longs[LONG as usize].iter_mut() {
                if *value != i64::MIN {
                    *value += 100;
                }
            }
            first.write(WriterVersion::PARQUET_1_0, compression);
            let long = ColumnTypeTag::Long.into_type();
            let mut pages = Vec::new();
            for file in [&first, &second] {
                let meta = ParquetMetaReader::from_file_size(&file.meta, file.meta_size).unwrap();
                let chunk = meta
                    .row_group(0)
                    .unwrap()
                    .column_chunk(LONG as usize)
                    .unwrap();
                let start = chunk.byte_range_start as usize;
                pages.extend_from_slice(
                    &file.parquet[start..start + chunk.total_compressed as usize],
                );
            }
            // no entry of the first dictionary holds, and many of the second do
            let terms = [Term::Below(LONG, 17)];
            let tas = TestAllocatorState::new();
            let mut s = state(&conjunction(&terms), &tas);
            let mut filter = DictionaryFilter::new(&tas.allocator());
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            let mut claim = Claim {
                state: &mut s,
                row_group: 0,
                rows: 0..2 * ROWS,
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                    Ok(FilterChunk::new(
                        ColumnChunk {
                            bytes: pages.as_slice().into(),
                            compression: match compression {
                                Compression::SNAPPY => parquet2::compression::Compression::Snappy,
                                _ => parquet2::compression::Compression::Uncompressed,
                            },
                            descriptor: reconstruct_descriptor(
                                2,
                                0,
                                0,
                                1,
                                parquet2::schema::Repetition::Optional,
                            ),
                            num_values: 2 * ROWS as i64,
                        },
                        column as i32,
                        QdbMetaCol {
                            column_type: long,
                            column_top: 0,
                            format: None,
                            ascii: None,
                            id: None,
                        },
                        long,
                        long,
                        false,
                    ))
                })
                .unwrap();
            assert_eq!(
                kept(&filter, 2 * ROWS),
                (ROWS..2 * ROWS).collect::<Vec<_>>(),
                "{compression:?}"
            );
            assert_eq!(filter.applied().proven, 0, "{compression:?}");
        }
    }

    /// A row that a conjunct fails for stays, whatever the later ones are for it, and so
    /// do the rows that a conjunct which can fail has not decided; one that an earlier
    /// conjunct drops does not.
    #[test]
    fn rows_that_fail_stay() {
        // LONG is 37 * row % 40, or NULL for every seventh row
        let failing = [2, 7, 100, 641];
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &failing);
        let terms = [Term::Below(LONG, 30), Term::IsTrue, Term::Below(LONG, 5)];
        let (rows, proven, _) = applied(&terms, &file);
        let expected: Vec<usize> = (0..ROWS)
            .filter(|&row| {
                terms[0].holds(&file, row).unwrap()
                    && match terms[1].holds(&file, row) {
                        Some(holds) => holds && terms[2].holds(&file, row).unwrap(),
                        None => true,
                    }
            })
            .collect();
        assert_eq!(rows, expected);
        assert!(failing.iter().any(|row| rows.contains(row)));
        assert!(!failing.iter().all(|row| rows.contains(row)));
        assert_eq!(proven, 0b001);
    }

    /// A dictionary serves once the driver has read as many rows as it has entries, and
    /// from then on for the whole row group.
    #[test]
    fn a_large_dictionary_waits_for_as_many_rows() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Below(LONG, 9)]), &tas);
        let mut driver = Driver::new(&tas, Source::Footer);
        let mut proven = Vec::new();
        // the dictionary has 40 entries
        for first in (0..195).step_by(15) {
            driver.apply(&file, &mut s, first..first + 15).unwrap();
            proven.push(driver.filter.applied().proven);
        }
        assert_eq!(proven[..5], [0, 0, 1, 1, 1]);
        assert!(proven[5..].iter().all(|&proven| proven == 1));
        // the dictionary and the two pages of the rows, which the claims share
        assert_eq!(driver.progress.decompressed_pages(), 1 + 2);
        // another execution starts over
        s.open().unwrap();
        driver.apply(&file, &mut s, 0..15).unwrap();
        assert_eq!(driver.filter.applied().proven, 0);
    }

    /// A light conjunct that drops few rows rests twice as long each time, and one that
    /// is not light never does.
    #[test]
    fn a_light_conjunct_of_little_use_rests() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        for (term, uses) in [
            (Term::Below(LONG, 38), vec![0, 2, 6]),
            (Term::Below(LONG, 9), (0..10).collect()),
            (Term::Like("%key%"), (0..10).collect()),
        ] {
            let mut s = state(&conjunction(&[term]), &tas);
            let mut driver = Driver::new(&tas, Source::Footer);
            let mut used = Vec::new();
            for claim in 0..10 {
                let first = claim * PAGE_ROWS;
                driver
                    .apply(&file, &mut s, first..first + PAGE_ROWS)
                    .unwrap();
                if driver.filter.applied().proven != 0 {
                    used.push(claim);
                }
            }
            assert_eq!(used, uses, "{term:?}");
        }
    }

    #[test]
    fn a_malformed_chunk_is_an_error() {
        let tas = TestAllocatorState::new();
        let mut file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Below(LONG, 9)]), &tas);
        let mut driver = Driver::new(&tas, Source::Footer);
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        // the first column is the first of the file: its data fail to decompress
        for at in 60..file.parquet.len().min(900) {
            file.parquet[at] ^= 0x5A;
        }
        for source in [Source::Footer, read(&file, 0), read(&file, 1 << 20)] {
            let mut driver = Driver::new(&tas, source);
            for _ in 0..2 {
                assert!(driver.apply(&file, &mut s, 0..ROWS).is_err());
            }
        }
    }

    /// A driver may read a file that lies where another one lay.
    #[test]
    fn forgets_the_chunks_of_another_file() {
        let tas = TestAllocatorState::new();
        let mut file = File::new(WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED, &[]);
        let mut other = File::new(WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED, &[]);
        let values = &mut other.longs[LONG as usize];
        for value in values.iter_mut().filter(|value| **value != i64::MIN) {
            *value += 20;
        }
        other.write(WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED);
        let terms = [Term::Below(LONG, 30)];
        let passed = |file: &File| expected(&terms, file, 0..ROWS).0;
        assert_ne!(passed(&file), passed(&other));
        let mut s = state(&conjunction(&terms), &tas);
        let mut driver = Driver::new(&tas, Source::Footer);
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        assert_eq!(kept(&driver.filter, ROWS), passed(&file));
        file.parquet.copy_from_slice(&other.parquet);
        driver.filter.forget_chunks();
        driver.progress.forget();
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        assert_eq!(kept(&driver.filter, ROWS), passed(&other));
    }

    #[test]
    fn a_claim_without_a_dictionary_takes_no_memory() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Below(PLAIN, 9)]), &tas);
        let own = TestAllocatorState::new();
        let mut driver = Driver::new(&own, Source::Footer);
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        let applied = driver.filter.applied();
        assert!(applied.kept.is_null());
        assert_eq!((applied.count, applied.proven), (ROWS as u64, 0));
        // the progress keeps the directory of the chunk for the decode
        driver.progress.forget();
        assert_eq!(own.rss_mem_used(), 0);
    }

    /// The filter of a query whose memory does not suffice leaves every row, and holds
    /// nothing from then on.
    #[test]
    fn gives_up_without_memory() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Below(LONG, 9)]), &tas);
        let limited = TestAllocatorState::new();
        let mut driver = Driver::new(&limited, Source::Footer);
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        assert_eq!(driver.filter.applied().proven, 1);
        let needed = limited.rss_mem_used();
        assert!(needed > 0);
        for limit in (1..needed).step_by(97) {
            let limited = TestAllocatorState::new();
            limited.set_mem_rss_limit(limit);
            let mut driver = Driver::new(&limited, Source::Footer);
            for _ in 0..2 {
                driver.apply(&file, &mut s, 0..ROWS).unwrap();
                let applied = driver.filter.applied();
                assert_eq!((applied.count, applied.proven), (ROWS as u64, 0), "{limit}");
                assert_eq!(limited.rss_mem_used(), 0);
            }
        }
    }

    /// A page that no writer writes ends the test with an error, or tells wrong rows,
    /// but never a panic, and the filter goes on with the next file.
    #[test]
    fn survives_damaged_pages() {
        const DAMAGES: usize = 1_500;
        let tas = TestAllocatorState::new();
        let terms = [
            Term::Below(LONG, 9),
            Term::Like("%1%"),
            Term::Below(MIXED, 700),
            Term::IsNull(NULL),
        ];
        let mut s = state(&conjunction(&terms), &tas);
        let (mut errors, mut seed) = (0, 17u64);
        for (version, compression) in [
            (WriterVersion::PARQUET_1_0, Compression::UNCOMPRESSED),
            (WriterVersion::PARQUET_2_0, Compression::UNCOMPRESSED),
            (WriterVersion::PARQUET_2_0, Compression::SNAPPY),
        ] {
            let mut file = File::new(version, compression, &[]);
            let length = file.parquet.len();
            let footer: [u8; 4] = file.parquet[length - 8..length - 4].try_into().unwrap();
            let pages = length - 8 - u32::from_le_bytes(footer) as usize;
            let mut driver = Driver::new(&tas, Source::Mapped);
            let mut is_read = false;
            let mut kept_rows = |file: &File| {
                is_read = !is_read;
                driver.source = if is_read {
                    read(file, 0)
                } else {
                    Source::Mapped
                };
                driver.filter.forget_chunks();
                driver.progress.forget();
                driver
                    .apply(file, &mut s, 0..ROWS)
                    .map(|_| kept(&driver.filter, ROWS))
            };
            let expected = kept_rows(&file).unwrap();
            for _ in 0..DAMAGES {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let (at, value) = ((seed >> 20) as usize % pages, (seed >> 8) as u8);
                let intact = std::mem::replace(&mut file.parquet[at], value);
                errors += kept_rows(&file).is_err() as usize;
                file.parquet[at] = intact;
                assert_eq!(kept_rows(&file).unwrap(), expected, "{at} {value}");
            }
        }
        assert!(errors > 0);
    }

    #[test]
    fn tells_the_testable_columns() {
        let tas = TestAllocatorState::new();
        let columns = |terms: &[Term], columns: u32| {
            let s = state(&conjunction(terms), &tas);
            let mut target = vec![9; terms.len() + 1];
            testable_columns(s.program(), columns, &mut target).unwrap();
            target
        };
        let terms = [
            Term::Below(MIXED, 1),
            Term::Less(LONG, PLAIN),
            Term::Like("%a%"),
            Term::IsTrue,
        ];
        assert_eq!(columns(&terms, COLUMNS), [5, -1, 1, 2, -1]);
        // the batch computes the column of the first, which ends the test
        assert_eq!(columns(&terms, MIXED), [-1; 5]);
        // multi-column conjunct Less(LONG, PLAIN) reads batch-computed PLAIN (4 >= CHAR=2), stopping testable()
        assert_eq!(columns(&terms[1..], CHAR), [-1; 4]);
        // when PLAIN is a scan column (< MIXED), multi-column Less(LONG, PLAIN) continues to Like & IsTrue
        assert_eq!(columns(&terms[1..], MIXED), [-1, 1, 2, -1]);
        // single-column Like (TEXT=1 < CHAR=2) runs, then IsTrue (CHAR=2 >= CHAR) stops
        assert_eq!(columns(&terms[2..], CHAR), [1, -1, -1]);
        assert_eq!(
            columns(&[Term::Like("%a%"), Term::Random], COLUMNS),
            [-1; 3]
        );
    }

    /// A filter-only column whose conjuncts decide the whole filter drops its decompressed
    /// dictionary and data pages from `DecodeProgress` immediately so they do not stay pinned
    /// alongside decoded payload columns.
    #[test]
    fn unconsumed_column_discards_pages_when_decided() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Like("%1%")]), &tas);
        let own = TestAllocatorState::new().with_memory_tracker();
        let allocator = own.allocator();
        let mut filter = DictionaryFilter::new(&allocator);
        let mut progress = DecodeProgress::default();
        let meta = ParquetMetaReader::from_file_size(&file.meta, file.meta_size).unwrap();
        let mut missing = Vec::new();
        let mut claim = Claim {
            state: &mut s,
            row_group: 0,
            rows: 0..ROWS,
            share: 1 << 20,
        };
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        // First run with is_consumed = true: dict and surviving pages remain in progress.
        filter
            .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                let ty = match column {
                    TEXT => ColumnTypeTag::VarcharSlice,
                    CHAR => ColumnTypeTag::Char,
                    _ => ColumnTypeTag::Long,
                }
                .into_type();
                filter_chunk(
                    ColumnChunkSource::File(&file.parquet),
                    &meta,
                    column as i32,
                    ty,
                    0,
                )
            })
            .unwrap();
        assert_eq!(filter.applied().is_decided, 1);
        assert!(filter.applied().count > 0);
        let used_when_consumed = own.tracker_used();

        // Now run with is_consumed = false: dict and data pages are discarded on return.
        let own2 = TestAllocatorState::new().with_memory_tracker();
        let allocator2 = own2.allocator();
        let mut filter2 = DictionaryFilter::new(&allocator2);
        let mut progress2 = DecodeProgress::default();
        let mut chunks2 = Chunks {
            progress: &mut progress2,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter2
            .apply(&mut claim, &mut chunks2, COLUMNS, |column| {
                let ty = match column {
                    TEXT => ColumnTypeTag::VarcharSlice,
                    CHAR => ColumnTypeTag::Char,
                    _ => ColumnTypeTag::Long,
                }
                .into_type();
                Ok(filter_chunk(
                    ColumnChunkSource::File(&file.parquet),
                    &meta,
                    column as i32,
                    ty,
                    0,
                )?
                .with_consumed(false))
            })
            .unwrap();
        assert_eq!(filter2.applied().is_decided, 1);
        assert_eq!(filter2.applied().count, filter.applied().count);
        assert_eq!(kept(&filter2, ROWS), kept(&filter, ROWS));
        assert!(
            own2.tracker_used() < used_when_consumed,
            "unconsumed column should discard decompressed pages: {} vs {}",
            own2.tracker_used(),
            used_when_consumed
        );
    }

    /// Batched dictionary decoding slices a Plain ByteArray dictionary into bounded batches
    /// rather than materializing all entries at once.
    #[test]
    fn batched_byte_array_dict_slice_covers_all_entries() {
        let mut buf = Vec::new();
        let total = 2_500usize;
        for i in 0..total {
            let s = format!("entry_{i:05}_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx");
            buf.extend_from_slice(&(s.len() as u32).to_le_bytes());
            buf.extend_from_slice(s.as_bytes());
        }
        let mut offset = 0usize;
        let mut seen = 0usize;
        let mut batches = 0usize;
        while seen < total {
            let (count, next) = super::dict_batch_slice(
                &buf,
                parquet2::schema::types::PhysicalType::ByteArray,
                offset,
                total - seen,
            )
            .expect("valid Plain ByteArray dictionary must slice cleanly");
            assert!(count > 0 && count <= super::BATCH);
            assert!(next > offset && next <= buf.len());
            offset = next;
            seen += count;
            batches += 1;
        }
        assert_eq!(offset, buf.len());
        assert_eq!(seen, total);
        assert!(
            batches > 1,
            "expected >1 batch for >64 KiB ByteArray dictionary"
        );
    }

    #[test]
    fn dict_batch_slice_handles_edge_cases_and_corrupt_lengths() {
        use parquet2::schema::types::PhysicalType as P2;
        // 0 remaining -> None.
        assert_eq!(super::dict_batch_slice(&[0u8; 8], P2::Int32, 0, 0), None);
        // Unsupported physical types -> None.
        assert_eq!(super::dict_batch_slice(&[0u8; 8], P2::Boolean, 0, 1), None);
        assert_eq!(
            super::dict_batch_slice(&[0u8; 8], P2::FixedLenByteArray(0), 0, 1),
            None
        );
        // Truncated ByteArray length prefix (< 4 bytes).
        assert_eq!(super::dict_batch_slice(&[1, 2], P2::ByteArray, 0, 1), None);
        // Truncated ByteArray payload (claims 10 bytes, only 3 follow).
        let mut trunc = Vec::new();
        trunc.extend_from_slice(&10u32.to_le_bytes());
        trunc.extend_from_slice(b"abc");
        assert_eq!(super::dict_batch_slice(&trunc, P2::ByteArray, 0, 1), None);
        // Overflow length (u32::MAX) -> None.
        assert_eq!(
            super::dict_batch_slice(&u32::MAX.to_le_bytes(), P2::ByteArray, 0, 1),
            None
        );
        // Single >64 KiB ByteArray entry fits in one batch of 1 entry.
        let mut big = Vec::new();
        let payload_len = super::DICT_VAR_BATCH_BYTES + 4_096;
        big.extend_from_slice(&(payload_len as u32).to_le_bytes());
        big.resize(4 + payload_len, b'a');
        assert_eq!(
            super::dict_batch_slice(&big, P2::ByteArray, 0, 1),
            Some((1, 4 + payload_len))
        );
    }

    #[test]
    fn apply_oom_clears_tls_and_list_rows_handles_null_kept() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Like("%1%")]), &tas);

        let limited = TestAllocatorState::new().with_memory_tracker();
        // Tiny limit guarantees OOM inside DictionaryFilter::apply.
        limited.set_tracker_limit(64);
        let mut driver = Driver::new(&limited, Source::Footer);
        driver.apply(&file, &mut s, 0..ROWS).unwrap();
        let applied = driver.filter.applied();
        assert!(applied.kept.is_null());
        assert_eq!((applied.count, applied.proven), (ROWS as u64, 0));
        assert!(
            crate::allocator::take_last_alloc_error().is_none(),
            "swallowed OOM in DictionaryFilter::apply must clear TLS alloc error"
        );

        // list_rows must handle null kept cleanly in both ascending and descending orders.
        let mut asc = vec![u32::MAX; 10];
        driver.filter.list_rows(5, false, &mut asc);
        assert_eq!(asc, (5..15).collect::<Vec<u32>>());

        let mut desc = vec![u32::MAX; 10];
        driver.filter.list_rows(5, true, &mut desc);
        assert_eq!(desc, (5..15).rev().collect::<Vec<u32>>());
    }

    #[test]
    fn mixed_dict_and_plain_chunk_preserves_shared_pages_when_not_decided() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let mut s = state(&conjunction(&[Term::Below(MIXED, 500)]), &tas);
        let own = TestAllocatorState::new().with_memory_tracker();
        let allocator = own.allocator();
        let mut filter = DictionaryFilter::new(&allocator);
        let mut progress = DecodeProgress::default();
        let meta = ParquetMetaReader::from_file_size(&file.meta, file.meta_size).unwrap();
        let mut missing = Vec::new();
        let mut claim = Claim {
            state: &mut s,
            row_group: 0,
            rows: 0..ROWS,
            share: 1 << 20,
        };
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter
            .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                let ty = match column {
                    TEXT => ColumnTypeTag::VarcharSlice,
                    CHAR => ColumnTypeTag::Char,
                    _ => ColumnTypeTag::Long,
                }
                .into_type();
                Ok(filter_chunk(
                    ColumnChunkSource::File(&file.parquet),
                    &meta,
                    column as i32,
                    ty,
                    0,
                )?
                .with_consumed(false))
            })
            .unwrap();
        // MIXED has both dictionary pages and plain fallback pages, so the claim is NOT decided.
        assert_eq!(filter.applied().is_decided, 0);
        let expected_kept = expected(&[Term::Below(MIXED, 500)], &file, 0..ROWS).0;
        let actual_kept = kept(&filter, ROWS);
        for row in &expected_kept {
            assert!(
                actual_kept.contains(row),
                "mixed chunk dropped passing row {row}"
            );
        }
        // Surviving decompressed dictionary pages remain retained in progress for fallback decode.
        assert!(
            own.tracker_used() > 0,
            "mixed dict+plain chunk must retain shared pages for subsequent fallback decode"
        );
    }

    #[test]
    fn runtime_filter_dictionary_prunes_long_text_nulls_and_zero_match_rg() {
        use crate::kernel::held::{shared, Held};
        use crate::kernel::runtime_filter::{RuntimeFilterKeySpec, RuntimeFilterSpec};
        use crate::parquet_read::parquet_meta_decode::filter_chunk_for_rf;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let meta = ParquetMetaReader::from_file_size(&file.meta, file.meta_size).unwrap();

        // 1. LONG dictionary filter: build keys = {3, 7} (non-null only).
        let spec = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let rf = Held::new_for_test(
            shared(RuntimeFilter::new(spec, &alloc), &alloc).unwrap(),
            alloc.clone(),
        );
        rf.value.build_from_i64_values(&[3, 7]).unwrap();

        let rf_desc = RfDictFilterDesc {
            column: LONG,
            ty: SqlType::LONG.code(),
            rf: &rf as *const Shared<RuntimeFilter>,
        };
        let mut filter = DictionaryFilter::new(&alloc);
        let mut progress = DecodeProgress::default();
        let mut missing = Vec::new();
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter
            .apply_runtime_filters(&[rf_desc], 0, 0..ROWS, &mut chunks, COLUMNS, |col| {
                let ty = match col {
                    TEXT => ColumnTypeTag::VarcharSlice,
                    CHAR => ColumnTypeTag::Char,
                    _ => ColumnTypeTag::Long,
                }
                .into_type();
                filter_chunk_for_rf(
                    ColumnChunkSource::File(&file.parquet),
                    &meta,
                    col as i32,
                    ty,
                    0,
                )
            })
            .unwrap();
        assert_eq!(filter.applied().is_decided, 1);
        let expected_rows: Vec<usize> = file.longs[LONG as usize]
            .iter()
            .enumerate()
            .filter_map(|(i, &v)| (v == 3 || v == 7).then_some(i))
            .collect();
        assert_eq!(kept(&filter, ROWS), expected_rows);

        // 2. 0-match RG skips every data page without decompressing any data page!
        let spec_miss = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let rf_miss = Held::new_for_test(
            shared(RuntimeFilter::new(spec_miss, &alloc), &alloc).unwrap(),
            alloc.clone(),
        );
        rf_miss.value.build_from_i64_values(&[999_999]).unwrap();
        let rf_miss_desc = RfDictFilterDesc {
            column: LONG,
            ty: SqlType::LONG.code(),
            rf: &rf_miss as *const Shared<RuntimeFilter>,
        };
        let mut filter_miss = DictionaryFilter::new(&alloc);
        let mut progress_miss = DecodeProgress::default();
        let mut missing_miss = Vec::new();
        let mut chunks_miss = Chunks {
            progress: &mut progress_miss,
            gap_bytes: 0,
            missing: &mut missing_miss,
        };
        filter_miss
            .apply_runtime_filters(
                &[rf_miss_desc],
                0,
                0..ROWS,
                &mut chunks_miss,
                COLUMNS,
                |col| {
                    let ty = match col {
                        TEXT => ColumnTypeTag::VarcharSlice,
                        CHAR => ColumnTypeTag::Char,
                        _ => ColumnTypeTag::Long,
                    }
                    .into_type();
                    filter_chunk_for_rf(
                        ColumnChunkSource::File(&file.parquet),
                        &meta,
                        col as i32,
                        ty,
                        0,
                    )
                },
            )
            .unwrap();
        assert_eq!(filter_miss.applied().is_decided, 1);
        assert_eq!(filter_miss.applied().count, 0);
        // Only the 1 dictionary page was decompressed (0 data pages!).
        assert_eq!(progress_miss.decompressed_pages(), 1);

        // 3. NULL = NULL matching: build keys = {3, LONG_NULL} must keep NULL rows too!
        let spec_null = RuntimeFilterSpec::new(
            &[RuntimeFilterKeySpec { ty: SqlType::LONG, is_null_equal: true }],
            &alloc,
        )
        .unwrap();
        let rf_null = Held::new_for_test(
            shared(RuntimeFilter::new(spec_null, &alloc), &alloc).unwrap(),
            alloc.clone(),
        );
        rf_null.value.build_from_i64_values(&[3, i64::MIN]).unwrap();
        let rf_null_desc = RfDictFilterDesc {
            column: LONG,
            ty: SqlType::LONG.code(),
            rf: &rf_null as *const Shared<RuntimeFilter>,
        };
        let mut filter_null = DictionaryFilter::new(&alloc);
        let mut progress_null = DecodeProgress::default();
        let mut missing_null = Vec::new();
        let mut chunks_null = Chunks {
            progress: &mut progress_null,
            gap_bytes: 0,
            missing: &mut missing_null,
        };
        filter_null
            .apply_runtime_filters(
                &[rf_null_desc],
                0,
                0..ROWS,
                &mut chunks_null,
                COLUMNS,
                |col| {
                    let ty = match col {
                        TEXT => ColumnTypeTag::VarcharSlice,
                        CHAR => ColumnTypeTag::Char,
                        _ => ColumnTypeTag::Long,
                    }
                    .into_type();
                    filter_chunk_for_rf(
                        ColumnChunkSource::File(&file.parquet),
                        &meta,
                        col as i32,
                        ty,
                        0,
                    )
                },
            )
            .unwrap();
        assert_eq!(filter_null.applied().is_decided, 1);
        let expected_with_nulls: Vec<usize> = file.longs[LONG as usize]
            .iter()
            .enumerate()
            .filter_map(|(i, &v)| (v == 3 || v == i64::MIN).then_some(i))
            .collect();
        assert_eq!(kept(&filter_null, ROWS), expected_with_nulls);

        // 4. OOM during RF dictionary filter degrades gracefully to pass-all without error.
        let oom_tas = TestAllocatorState::new().with_memory_tracker();
        let oom_alloc = oom_tas.allocator();
        let mut filter_oom = DictionaryFilter::new(&oom_alloc);
        let mut progress_oom = DecodeProgress::default();
        let mut missing_oom = Vec::new();
        oom_tas.set_mem_rss_limit(1);
        let mut chunks_oom = Chunks {
            progress: &mut progress_oom,
            gap_bytes: 0,
            missing: &mut missing_oom,
        };
        filter_oom
            .apply_runtime_filters(&[rf_desc], 0, 0..ROWS, &mut chunks_oom, COLUMNS, |col| {
                let ty = match col {
                    TEXT => ColumnTypeTag::VarcharSlice,
                    CHAR => ColumnTypeTag::Char,
                    _ => ColumnTypeTag::Long,
                }
                .into_type();
                filter_chunk_for_rf(
                    ColumnChunkSource::File(&file.parquet),
                    &meta,
                    col as i32,
                    ty,
                    0,
                )
            })
            .unwrap();
        assert_eq!(filter_oom.applied().is_decided, 0);
        assert_eq!(filter_oom.applied().count, ROWS as u64);
        assert!(crate::allocator::take_last_alloc_error().is_none());
        oom_tas.set_mem_rss_limit(usize::MAX);
    }

    #[test]
    fn runtime_filter_null_chunk_and_def_level_zero_respect_boolean_byte_short_zero_default() {
        use crate::kernel::held::{shared, Held};
        use crate::kernel::runtime_filter::{RuntimeFilterKeySpec, RuntimeFilterSpec};
        use crate::parquet_read::parquet_meta_decode::filter_chunk_for_rf;

        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();

        // Helper to build a single-key RuntimeFilter from typed fixed-width rows.
        let make_rf_fixed = |ty: SqlType,
                             is_null_equal: bool,
                             bytes: &[u8],
                             rows: usize,
                             width: usize,
                             oom_limit: Option<usize>| {
            use crate::kernel::row_store::{Field, RowRun};
            let spec =
                RuntimeFilterSpec::new(&[RuntimeFilterKeySpec { ty, is_null_equal }], &alloc)
                    .unwrap();
            let rf_tas = TestAllocatorState::new().with_memory_tracker();
            if let Some(lim) = oom_limit {
                rf_tas.set_tracker_limit(lim);
            }
            let rf_alloc = if oom_limit.is_some() {
                rf_tas.allocator()
            } else {
                alloc.clone()
            };
            let rf = Held::new_for_test(
                shared(RuntimeFilter::new(spec, &rf_alloc), &alloc).unwrap(),
                alloc.clone(),
            );
            let plan = rf.value.begin_join_build(rows.max(1), None);
            if plan == crate::kernel::runtime_filter::JoinBuildPlan::ScanRows && rows > 0 {
                let run = RowRun { start: bytes.as_ptr(), rows };
                // SAFETY: `bytes` holds `rows` elements of `width` bytes each.
                unsafe {
                    rf.value
                        .ingest_join_run(run, width, &[Field { offset: 0, width, ty }], &[None])
                        .unwrap();
                }
                rf.value.finish_join_build();
            }
            let _ = crate::allocator::take_last_alloc_error();
            (rf, rf_tas)
        };

        let eval_null_chunk = |ty: SqlType, rf: &Shared<RuntimeFilter>| -> usize {
            let desc = RfDictFilterDesc {
                column: 0,
                ty: ty.code(),
                rf: rf as *const Shared<RuntimeFilter>,
            };
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply_runtime_filters(&[desc], 0, 0..100, &mut chunks, 1, |_| {
                    Ok(FilterChunk::Null)
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 1);
            filter.applied().count as usize
        };

        // 1. FilterChunk::Null (absent column in older Parquet partition):
        //    BOOLEAN / BYTE / SHORT materialize as 0/false, so rows MUST be kept whenever
        //    the RuntimeFilter may contain 0, and dropped ONLY when 0 is proven absent!
        for (ty, width, with_zero, without_zero) in [
            (SqlType::BOOLEAN, 1usize, vec![0u8, 1u8], vec![1u8]),
            (SqlType::BYTE, 1usize, vec![0u8, 5u8], vec![1u8, 5u8]),
            (
                SqlType::SHORT,
                2usize,
                [0i16, 42i16]
                    .into_iter()
                    .flat_map(i16::to_le_bytes)
                    .collect(),
                [1i16, 42i16]
                    .into_iter()
                    .flat_map(i16::to_le_bytes)
                    .collect(),
            ),
        ] {
            // ExactValues containing 0 -> Holds (100 rows), even with is_null_equal = false!
            let (rf_has0, _t1) =
                make_rf_fixed(ty, false, &with_zero, with_zero.len() / width, width, None);
            assert_eq!(eval_null_chunk(ty, &rf_has0), 100, "{ty:?} with 0");

            // ExactValues excluding 0 -> Drops (0 rows).
            let (rf_no0, _t2) = make_rf_fixed(
                ty,
                true,
                &without_zero,
                without_zero.len() / width,
                width,
                None,
            );
            assert_eq!(eval_null_chunk(ty, &rf_no0), 0, "{ty:?} without 0");

            // Empty -> Drops (0 rows); Bypassed -> Holds (100 rows).
            let spec_e =
                RuntimeFilterSpec::new(&[RuntimeFilterKeySpec { ty, is_null_equal: true }], &alloc)
                    .unwrap();
            let rf_empty = Held::new_for_test(
                shared(RuntimeFilter::new(spec_e, &alloc), &alloc).unwrap(),
                alloc.clone(),
            );
            rf_empty.value.set_empty().unwrap();
            assert_eq!(eval_null_chunk(ty, &rf_empty), 0, "{ty:?} empty");

            let spec_b = RuntimeFilterSpec::new(
                &[RuntimeFilterKeySpec { ty, is_null_equal: false }],
                &alloc,
            )
            .unwrap();
            let rf_bypass = Held::new_for_test(
                shared(RuntimeFilter::new(spec_b, &alloc), &alloc).unwrap(),
                alloc.clone(),
            );
            rf_bypass.value.set_bypassed();
            assert_eq!(eval_null_chunk(ty, &rf_bypass), 100, "{ty:?} bypassed");
        }

        // 2. ExactBitset with a hole at 0 ([-100..-1, 1..=100]): MinMax contains 0,
        //    but ExactBitset proves 0 is absent -> MUST drop! Adding 0 -> MUST hold!
        let mut short_hole: Vec<u8> = Vec::new();
        for v in (-100i16..=-1).chain(1..=100) {
            short_hole.extend_from_slice(&v.to_le_bytes());
        }
        let (rf_hole, _th) = make_rf_fixed(SqlType::SHORT, true, &short_hole, 200, 2, None);
        assert_eq!(eval_null_chunk(SqlType::SHORT, &rf_hole), 0);

        let mut short_with0 = short_hole.clone();
        short_with0.extend_from_slice(&0i16.to_le_bytes());
        let (rf_with0, _tw) = make_rf_fixed(SqlType::SHORT, false, &short_with0, 201, 2, None);
        assert_eq!(eval_null_chunk(SqlType::SHORT, &rf_with0), 100);

        // 3. MinMaxOnly (forced via tiny OOM tracker limit so ExactBitset/Bloom cannot allocate):
        //    [-100..-1, 1..=100] has min=-100 <= 0 <= max=100 -> conservatively Holds!
        //    [1..=200] has min=1 > 0 -> Drops!
        let (rf_mm_hole, _tmm1) =
            make_rf_fixed(SqlType::SHORT, false, &short_hole, 200, 2, Some(16));
        assert_eq!(
            rf_mm_hole.value.state(),
            crate::kernel::runtime_filter::FilterState::MinMaxOnly
        );
        assert_eq!(eval_null_chunk(SqlType::SHORT, &rf_mm_hole), 100);

        let mut short_pos: Vec<u8> = Vec::new();
        for v in 1i16..=200 {
            short_pos.extend_from_slice(&v.to_le_bytes());
        }
        let (rf_mm_pos, _tmm2) = make_rf_fixed(SqlType::SHORT, true, &short_pos, 200, 2, Some(16));
        assert_eq!(
            rf_mm_pos.value.state(),
            crate::kernel::runtime_filter::FilterState::MinMaxOnly
        );
        assert_eq!(eval_null_chunk(SqlType::SHORT, &rf_mm_pos), 0);

        // 4. Control: nullable INT with build keys [0, 5] (no INT_NULL) MUST still drop FilterChunk::Null!
        let int_with0: Vec<u8> = [0i32, 5i32]
            .into_iter()
            .flat_map(i32::to_le_bytes)
            .collect();
        let (rf_int0, _ti) = make_rf_fixed(SqlType::INT, true, &int_with0, 2, 4, None);
        assert_eq!(eval_null_chunk(SqlType::INT, &rf_int0), 0);

        // 5. Real Parquet file with OPTIONAL RLE_DICTIONARY SHORT column having def-level-0 column top
        //    for the first 100 rows and values 1..=5 for rows 100..200:
        let mut qdb_meta = QdbMeta::new(1);
        qdb_meta.schema.push(QdbMetaCol {
            column_type: ColumnTypeTag::Short.into_type(),
            column_top: 100,
            format: None,
            ascii: None,
            id: None,
        });
        let field = Type::primitive_type_builder("sh", PhysicalType::INT32)
            .with_id(Some(0))
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap();
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(field)])
            .build()
            .unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(true)
            .set_key_value_metadata(Some(vec![KeyValue::new(
                QDB_META_KEY.to_string(),
                qdb_meta.serialize().unwrap(),
            )]))
            .build();
        let mut cursor = Cursor::new(Vec::new());
        let mut writer =
            SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
        let mut rg = writer.next_row_group().unwrap();
        {
            let mut col = rg.next_column().unwrap().unwrap();
            let levels: Vec<i16> = (0..200).map(|i| if i < 100 { 0 } else { 1 }).collect();
            let vals: Vec<i32> = (0..100).map(|i| (i % 5) + 1).collect();
            col.typed::<Int32Type>()
                .write_batch(&vals, Some(&levels), None)
                .unwrap();
            col.close().unwrap();
        }
        rg.close().unwrap();
        writer.close().unwrap();
        let pq_bytes = cursor.into_inner();
        let pq_meta =
            read_metadata_with_size(&mut Cursor::new(&pq_bytes), pq_bytes.len() as u64).unwrap();
        let (pm_bytes, pm_size) =
            convert_from_parquet(&pq_meta, Some(&qdb_meta), 0, 0, &NoBloomFilterSource, None)
                .unwrap();
        let reader = ParquetMetaReader::from_file_size(&pm_bytes, pm_size).unwrap();

        // Build SHORT RF with {0, 3}: must keep rows 0..100 (column top = 0!) AND rows >= 100 with value 3!
        let sh_0_3: Vec<u8> = [0i16, 3i16]
            .into_iter()
            .flat_map(i16::to_le_bytes)
            .collect();
        let (rf_sh_0_3, _ts1) = make_rf_fixed(SqlType::SHORT, false, &sh_0_3, 2, 2, None);
        let desc_0_3 = RfDictFilterDesc {
            column: 0,
            ty: SqlType::SHORT.code(),
            rf: &rf_sh_0_3 as *const Shared<RuntimeFilter>,
        };
        let mut filter = DictionaryFilter::new(&alloc);
        let mut progress = DecodeProgress::default();
        let mut missing = Vec::new();
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter
            .apply_runtime_filters(&[desc_0_3], 0, 0..200, &mut chunks, 1, |_| {
                filter_chunk_for_rf(
                    ColumnChunkSource::File(&pq_bytes),
                    &reader,
                    0,
                    ColumnTypeTag::Short.into_type(),
                    0,
                )
            })
            .unwrap();
        assert_eq!(filter.applied().is_decided, 1);
        let expected_0_3: Vec<usize> = (0..100)
            .chain((100..200).filter(|&i| ((i - 100) % 5) + 1 == 3))
            .collect();
        assert_eq!(kept(&filter, 200), expected_0_3);

        // Build SHORT RF with {3} only (no 0): must drop rows 0..100 and keep only value-3 rows!
        let sh_3: Vec<u8> = [3i16].into_iter().flat_map(i16::to_le_bytes).collect();
        let (rf_sh_3, _ts2) = make_rf_fixed(SqlType::SHORT, true, &sh_3, 1, 2, None);
        let desc_3 = RfDictFilterDesc {
            column: 0,
            ty: SqlType::SHORT.code(),
            rf: &rf_sh_3 as *const Shared<RuntimeFilter>,
        };
        let mut filter2 = DictionaryFilter::new(&alloc);
        let mut progress2 = DecodeProgress::default();
        let mut missing2 = Vec::new();
        let mut chunks2 = Chunks {
            progress: &mut progress2,
            gap_bytes: 0,
            missing: &mut missing2,
        };
        filter2
            .apply_runtime_filters(&[desc_3], 0, 0..200, &mut chunks2, 1, |_| {
                filter_chunk_for_rf(
                    ColumnChunkSource::File(&pq_bytes),
                    &reader,
                    0,
                    ColumnTypeTag::Short.into_type(),
                    0,
                )
            })
            .unwrap();
        assert_eq!(filter2.applied().is_decided, 1);
        let expected_3: Vec<usize> = (100..200).filter(|&i| ((i - 100) % 5) + 1 == 3).collect();
        assert_eq!(kept(&filter2, 200), expected_3);

        drop((
            filter, filter2, progress, progress2, rf_sh_0_3, rf_sh_3, rf_hole, rf_with0,
            rf_mm_hole, rf_mm_pos, rf_int0, alloc,
        ));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn metadata_only_is_not_null_and_is_null_proof() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let vs_type = ColumnTypeTag::VarcharSlice.into_type();
        let long_type = ColumnTypeTag::Long.into_type();

        // Build a Snappy-compressed PLAIN-encoded (no dictionary!) 3-row-group Parquet file:
        //   RG 0: 100 non-null rows (null_count = 0)
        //   RG 1: 100 rows with alternating non-null and NULL (null_count = 50)
        //   RG 2: 100 all-NULL rows (null_count = 100)
        let s_field = Type::primitive_type_builder("s", PhysicalType::BYTE_ARRAY)
            .with_id(Some(0))
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap();
        let n_field = Type::primitive_type_builder("n", PhysicalType::INT64)
            .with_id(Some(1))
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap();
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(s_field), Arc::new(n_field)])
            .build()
            .unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build();
        let mut cursor = Cursor::new(Vec::new());
        let mut writer =
            SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
        let rg_rows = 100usize;
        for rg_idx in 0..3 {
            let mut rg = writer.next_row_group().unwrap();
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let mut vals = Vec::new();
                let mut defs = Vec::with_capacity(rg_rows);
                for r in 0..rg_rows {
                    let is_def = match rg_idx {
                        0 => true,
                        1 => r % 2 == 0,
                        _ => false,
                    };
                    defs.push(is_def as i16);
                    if is_def {
                        vals.push(ByteArray::from(format!("phrase_{rg_idx}_{r}").as_str()));
                    }
                }
                col.typed::<ByteArrayType>()
                    .write_batch(&vals, Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let mut vals = Vec::new();
                let mut defs = Vec::with_capacity(rg_rows);
                for r in 0..rg_rows {
                    let is_def = match rg_idx {
                        0 => true,
                        1 => r % 2 == 0,
                        _ => false,
                    };
                    defs.push(is_def as i16);
                    if is_def {
                        vals.push((rg_idx * 1000 + r) as i64);
                    }
                }
                col.typed::<Int64Type>()
                    .write_batch(&vals, Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            rg.close().unwrap();
        }
        writer.close().unwrap();
        let pq_bytes = cursor.into_inner();
        let decoder = ParquetDecoder::read(
            alloc.clone(),
            &mut Cursor::new(&pq_bytes),
            pq_bytes.len() as u64,
        )
        .unwrap();

        let make_varchar_null_filter = |is_not_null: bool, is_bare_null: bool| {
            let mut w = Writer::default();
            let col = w.column(0, SqlType::VARCHAR);
            let nul = if is_bare_null {
                w.constant(SqlType::NULL, &[0])
            } else {
                w.null(SqlType::VARCHAR)
            };
            let cmp = if is_not_null {
                w.call_flags("EQ_VARCHAR", flags::NEGATED, SqlType::BOOLEAN, &[col, nul])
            } else {
                w.call("EQ_VARCHAR", SqlType::BOOLEAN, &[col, nul])
            };
            w.root(cmp);
            state(&w, &tas)
        };
        let make_long_not_null_filter = || {
            let mut w = Writer::default();
            let col = w.column(1, SqlType::LONG);
            let nul = w.long(i64::MIN);
            let cmp = w.call_flags("EQ_LONG", flags::NEGATED, SqlType::BOOLEAN, &[col, nul]);
            w.root(cmp);
            state(&w, &tas)
        };

        // 1. VARCHAR (VarcharSlice) IS NOT NULL on PLAIN Snappy chunks (both typed VARCHAR NULL and bare NULL):
        //    - RG 0 (0 nulls): proves ALL rows pass with ZERO decompressed pages!
        //    - RG 1 (50 nulls): plain-encoded chunk with nulls -> cannot decide via dict/metadata.
        //    - RG 2 (100 nulls): FilterChunk::Null proves ALL rows drop with ZERO decompressed pages!
        for is_bare_null in [false, true] {
            let mut eval_state = make_varchar_null_filter(true, is_bare_null);
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            for rg_idx in 0..3u32 {
                progress.begin(false);
                let mut claim = Claim {
                    state: &mut eval_state,
                    row_group: rg_idx as usize,
                    rows: 0..rg_rows,
                    share: 1 << 20,
                };
                let mut chunks = Chunks {
                    progress: &mut progress,
                    gap_bytes: 0,
                    missing: &mut missing,
                };
                filter
                    .apply(&mut claim, &mut chunks, 2, |_| {
                        decoder.filter_chunk(&pq_bytes, 0, vs_type, rg_idx, rg_rows as u32)
                    })
                    .unwrap();
                let applied = filter.applied();
                match rg_idx {
                    0 => {
                        assert_eq!(applied.is_decided, 1);
                        assert_eq!(applied.count, rg_rows as u64);
                        assert_eq!(progress.decompressed_pages(), 0);
                    }
                    1 => {
                        assert_eq!(applied.is_decided, 0);
                    }
                    _ => {
                        assert_eq!(applied.is_decided, 1);
                        assert_eq!(applied.count, 0);
                        assert_eq!(progress.decompressed_pages(), 0);
                    }
                }
            }
        }

        // 2. VARCHAR (VarcharSlice) IS NULL on PLAIN Snappy chunks:
        //    - RG 0 (0 nulls): drops ALL rows with ZERO decompressed pages!
        //    - RG 2 (100 nulls): keeps ALL rows with ZERO decompressed pages!
        {
            let mut eval_state = make_varchar_null_filter(false, true);
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            for (rg_idx, expected_count) in [(0u32, 0u64), (2u32, rg_rows as u64)] {
                progress.begin(false);
                let mut claim = Claim {
                    state: &mut eval_state,
                    row_group: rg_idx as usize,
                    rows: 0..rg_rows,
                    share: 1 << 20,
                };
                let mut chunks = Chunks {
                    progress: &mut progress,
                    gap_bytes: 0,
                    missing: &mut missing,
                };
                filter
                    .apply(&mut claim, &mut chunks, 2, |_| {
                        decoder.filter_chunk(&pq_bytes, 0, vs_type, rg_idx, rg_rows as u32)
                    })
                    .unwrap();
                assert_eq!(filter.applied().is_decided, 1);
                assert_eq!(filter.applied().count, expected_count);
                assert_eq!(progress.decompressed_pages(), 0);
            }
        }

        // 3. LONG IS NOT NULL on PLAIN Snappy RG 0 (0 nulls, min=0 != i64::MIN): 0 pages decompressed!
        {
            let mut eval_state = make_long_not_null_filter();
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            progress.begin(false);
            let mut claim = Claim {
                state: &mut eval_state,
                row_group: 0,
                rows: 0..rg_rows,
                share: 1 << 20,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, 2, |_| {
                    decoder.filter_chunk(&pq_bytes, 1, long_type, 0, rg_rows as u32)
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 1);
            assert_eq!(filter.applied().count, rg_rows as u64);
            assert_eq!(progress.decompressed_pages(), 0);
        }

        drop((decoder, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn metadata_null_proof_guards_sentinel_values_and_repeated_columns() {
        use parquet::data_type::DoubleType;
        use parquet2::metadata::{ColumnChunkMetaData, RowGroupMetaData};

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let long_type = ColumnTypeTag::Long.into_type();
        let double_type = ColumnTypeTag::Double.into_type();

        // Build an external (non-QuestDB) PLAIN-encoded Snappy Parquet file with 2 row groups:
        //   RG 0: null_count == 0 for both columns, but i64_col contains i64::MIN and f64_col contains f64::NAN.
        //   RG 1: all-null i64_col (null_count == rg_rows, num_values == rg_rows) to test FilterChunk::Null guards.
        let i64_field = Type::primitive_type_builder("i64_col", PhysicalType::INT64)
            .with_id(Some(0))
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap();
        let f64_field = Type::primitive_type_builder("f64_col", PhysicalType::DOUBLE)
            .with_id(Some(1))
            .with_repetition(Repetition::OPTIONAL)
            .build()
            .unwrap();
        let schema = Type::group_type_builder("schema")
            .with_fields(vec![Arc::new(i64_field), Arc::new(f64_field)])
            .build()
            .unwrap();
        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_1_0)
            .set_compression(Compression::SNAPPY)
            .set_dictionary_enabled(false)
            .build();
        let mut cursor = Cursor::new(Vec::new());
        let mut writer =
            SerializedFileWriter::new(&mut cursor, Arc::new(schema), Arc::new(props)).unwrap();
        let rg_rows = 64usize;

        // RG 0: all defined (null_count == 0), containing QuestDB NULL sentinels i64::MIN and f64::NAN.
        {
            let mut rg = writer.next_row_group().unwrap();
            let defs = vec![1i16; rg_rows];
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let mut vals: Vec<i64> = (0..rg_rows as i64).collect();
                vals[0] = i64::MIN;
                col.typed::<Int64Type>()
                    .write_batch(&vals, Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                let mut vals: Vec<f64> = (0..rg_rows).map(|i| i as f64).collect();
                vals[0] = f64::NAN;
                col.typed::<DoubleType>()
                    .write_batch(&vals, Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            rg.close().unwrap();
        }

        // RG 1: all-null rows (null_count == rg_rows, max_def_level == 1, max_rep_level == 0).
        {
            let mut rg = writer.next_row_group().unwrap();
            let defs = vec![0i16; rg_rows];
            {
                let mut col = rg.next_column().unwrap().unwrap();
                col.typed::<Int64Type>()
                    .write_batch(&[], Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            {
                let mut col = rg.next_column().unwrap().unwrap();
                col.typed::<DoubleType>()
                    .write_batch(&[], Some(&defs), None)
                    .unwrap();
                col.close().unwrap();
            }
            rg.close().unwrap();
        }
        writer.close().unwrap();

        let pq_bytes = cursor.into_inner();
        let mut decoder = ParquetDecoder::read(
            alloc.clone(),
            &mut Cursor::new(&pq_bytes),
            pq_bytes.len() as u64,
        )
        .unwrap();

        // 1. External PLAIN INT64 with i64::MIN (null_count == 0) must NOT decide IS NOT NULL via metadata.
        {
            let mut w = Writer::default();
            let col = w.column(0, SqlType::LONG);
            let nul = w.long(i64::MIN);
            let cmp = w.call_flags("EQ_LONG", flags::NEGATED, SqlType::BOOLEAN, &[col, nul]);
            w.root(cmp);
            let mut eval_state = state(&w, &tas);
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            progress.begin(false);
            let mut claim = Claim {
                state: &mut eval_state,
                row_group: 0,
                rows: 0..rg_rows,
                share: 1 << 20,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, 2, |_| {
                    decoder.filter_chunk(&pq_bytes, 0, long_type, 0, rg_rows as u32)
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 0);
        }

        // 2. External PLAIN DOUBLE with f64::NAN (null_count == 0) must NOT decide IS NOT NULL via metadata.
        {
            let mut w = Writer::default();
            let col = w.column(1, SqlType::DOUBLE);
            let nul = w.constant(SqlType::DOUBLE, &f64::NAN.to_le_bytes());
            let cmp = w.call_flags("EQ_DOUBLE", flags::NEGATED, SqlType::BOOLEAN, &[col, nul]);
            w.root(cmp);
            let mut eval_state = state(&w, &tas);
            let mut filter = DictionaryFilter::new(&alloc);
            let mut progress = DecodeProgress::default();
            let mut missing = Vec::new();
            progress.begin(false);
            let mut claim = Claim {
                state: &mut eval_state,
                row_group: 0,
                rows: 0..rg_rows,
                share: 1 << 20,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, 2, |_| {
                    decoder.filter_chunk(&pq_bytes, 1, double_type, 0, rg_rows as u32)
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 0);
        }

        // 3. Baseline all-null flat chunk (max_rep_level == 0, num_values == rg_rows) takes FilterChunk::Null.
        assert!(matches!(
            decoder
                .filter_chunk(&pq_bytes, 0, long_type, 1, rg_rows as u32)
                .unwrap(),
            FilterChunk::Null
        ));

        let rewrite_rg1_col0 = |dec: &mut ParquetDecoder, num_values: i64, max_rep_level: i16| {
            let rg = &mut dec.metadata.row_groups[1];
            let num_rows = rg.num_rows();
            let total_byte_size = rg.total_byte_size();
            let mut columns = rg.take_columns();
            let col = columns.remove(0);
            let mut descriptor = col.descriptor().clone();
            descriptor.descriptor.max_rep_level = max_rep_level;
            let mut chunk = col.into_thrift();
            chunk.meta_data.as_mut().unwrap().num_values = num_values;
            columns.insert(0, ColumnChunkMetaData::new(chunk, descriptor));
            *rg = RowGroupMetaData::_new(columns, num_rows, total_byte_size);
        };

        // 4. Mismatched num_values != rg_row_count must NOT take FilterChunk::Null.
        rewrite_rg1_col0(&mut decoder, (rg_rows + 16) as i64, 0);
        assert!(!matches!(
            decoder
                .filter_chunk(&pq_bytes, 0, long_type, 1, rg_rows as u32)
                .unwrap(),
            FilterChunk::Null
        ));

        // 5. Repeated column (max_rep_level > 0) must NOT take FilterChunk::Null even when null_count == rg_row_count.
        rewrite_rg1_col0(&mut decoder, rg_rows as i64, 1);
        assert!(!matches!(
            decoder
                .filter_chunk(&pq_bytes, 0, long_type, 1, rg_rows as u32)
                .unwrap(),
            FilterChunk::Null
        ));

        drop((decoder, alloc));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn unconsumed_high_selectivity_light_conjunct_never_rests_and_discards_pages() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        // LONG values are 0..40 (with 1/7 nulls): `LONG < 38` drops ~15% (< 25% WORTHWHILE),
        // mimicking ClickBench `IsRefresh = 0` / `AdvEngineID <> 0`.
        let terms = [Term::Below(LONG, 38)];
        let mut s = state(&conjunction(&terms), &tas);
        let size = file.parquet.len() as u64;
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size).unwrap();
        let mut filter = DictionaryFilter::new(&tas.allocator());
        let mut progress = DecodeProgress::default();

        // Run 12 consecutive claims of 80 rows with `is_consumed = false`:
        // because the filter decides all rows and no downstream stage consumes LONG,
        // it must NEVER rest across all 12 claims and must discard decompressed data pages.
        for claim_idx in 0..12 {
            let start = (claim_idx * 80) % (ROWS - 80);
            let rows = start..start + 80;
            let mut missing = Vec::new();
            let mut claim = Claim {
                state: &mut s,
                row_group: 0,
                rows: rows.clone(),
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                    Ok(decoder
                        .filter_chunk(
                            &file.parquet,
                            column as i32,
                            ColumnTypeTag::Long.into_type(),
                            0,
                            rows.end as u32,
                        )?
                        .with_consumed(false))
                })
                .unwrap();
            assert_eq!(
                filter.applied().is_decided,
                1,
                "unconsumed deciding filter rested on claim {claim_idx}"
            );
            let actual: Vec<usize> = kept(&filter, rows.len())
                .into_iter()
                .map(|r| start + r)
                .collect();
            assert_eq!((actual, None), expected(&terms, &file, rows));
        }

        drop((filter, progress, decoder, s));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn direct_kept_all_outcomes_and_stuck_reset_match_exact() {
        let tas = TestAllocatorState::new();
        let file = File::new(
            WriterVersion::PARQUET_1_0,
            Compression::SNAPPY,
            &[2, 10, 64],
        );

        // 1. Test direct-kept (selective), Told::All(Holds), and Told::All(Drops) across
        //    non-64-aligned claim sizes (LONG has 40 dict entries, so claims >= 40 judge immediately;
        //    NULL chunk has 0 entries so even len = 1 decides immediately).
        let cases: [(&[Term], usize); 10] = [
            (&[Term::IsNull(NULL)], 1),   // Told::All(Holds) len=1
            (&[Term::Below(NULL, 9)], 1), // Told::All(Drops) len=1
            (&[Term::Below(LONG, 17)], 63),
            (&[Term::Below(LONG, 17)], 64),
            (&[Term::Below(LONG, 17)], 65),
            (&[Term::Below(LONG, 17)], 127),
            (&[Term::Below(LONG, 17)], 257),
            (&[Term::Below(LONG, 1_000)], 129), // Holds for all non-null, Drops null
            (&[Term::Below(NULL, 9)], 129),     // Told::All(Drops)
            (&[Term::IsNull(NULL)], 129),       // Told::All(Holds)
        ];
        for (terms, len) in cases {
            let mut s = state(&conjunction(terms), &tas);
            let mut driver = Driver::new(&tas, Source::Mapped);
            driver.apply(&file, &mut s, 0..len).unwrap();
            assert_eq!(driver.filter.applied().is_decided, 1, "{terms:?} len={len}");
            let actual = kept(&driver.filter, len);
            assert_eq!(
                (actual, None),
                expected(terms, &file, 0..len),
                "{terms:?} len={len}"
            );
        }

        // 2. Regression test for `has_stuck_init`:
        //    Claim 1 sets `stuck` bits via `can_fail` (`IsTrue` with failing rows [2, 10, 64]).
        //    Claim 2 has the SAME length (100 rows), starts with `Told::All(Holds)` (`IsNull(NULL)`),
        //    then runs `Below(LONG, 10)` — must NOT inherit stale `stuck` bits from Claim 1!
        let mut driver = Driver::new(&tas, Source::Mapped);
        {
            let terms1 = [Term::IsTrue, Term::Below(LONG, 10)];
            let mut s1 = state(&conjunction(&terms1), &tas);
            driver.apply(&file, &mut s1, 0..100).unwrap();
            // Failing rows 2, 10, 64 must remain in `kept` via `stuck` during claim 1.
            let k1 = kept(&driver.filter, 100);
            assert!(k1.contains(&2) && k1.contains(&10) && k1.contains(&64));
        }
        {
            let terms2 = [Term::IsNull(NULL), Term::Below(LONG, 10)];
            let mut s2 = state(&conjunction(&terms2), &tas);
            driver.apply(&file, &mut s2, 0..100).unwrap();
            assert_eq!(driver.filter.applied().is_decided, 1);
            let k2 = kept(&driver.filter, 100);
            assert_eq!((k2, None), expected(&terms2, &file, 0..100));
        }
    }

    #[test]
    fn testable_continues_past_symbol_and_stops_at_computed_column() {
        let tas = TestAllocatorState::new();
        // 1. SYMBOL IS NULL (scan col 0, not dict-testable) followed by LONG < 10 (scan col 1):
        //    `testable()` MUST continue past the infallible scan-column SYMBOL conjunct!
        let mut w = Writer::default();
        let sym = w.column(0, SqlType::SYMBOL);
        let null_val = w.null(SqlType::STRING);
        let sym_is_null = w.call("EQ_SYMBOL_STR", SqlType::BOOLEAN, &[sym, null_val]);
        let lng = w.column(1, SqlType::LONG);
        let ten = w.long(10);
        let cmp = w.call("LT_LONG", SqlType::BOOLEAN, &[lng, ten]);
        let root = w.call("AND", SqlType::BOOLEAN, &[sym_is_null, cmp]);
        w.root(root);
        let s = state(&w, &tas);
        let mut cols = [-1i32; 2];
        testable_columns(s.program(), 2, &mut cols).unwrap();
        assert_eq!(
            cols,
            [-1, 1],
            "SYMBOL IS NULL must not block subsequent testable conjunct"
        );

        // 2. Single-column conjunct touching a batch-computed column (index >= columns = 2) before
        //    a scan-column conjunct MUST stop `testable()` so row errors cannot be skipped!
        let mut w2 = Writer::default();
        let computed = w2.column(2, SqlType::LONG);
        let zero = w2.long(0);
        let comp_cmp = w2.call("LT_LONG", SqlType::BOOLEAN, &[computed, zero]);
        let scan_b = w2.column(1, SqlType::LONG);
        let five = w2.long(5);
        let cmp2 = w2.call("LT_LONG", SqlType::BOOLEAN, &[scan_b, five]);
        let root2 = w2.call("AND", SqlType::BOOLEAN, &[comp_cmp, cmp2]);
        w2.root(root2);
        let s2 = state(&w2, &tas);
        let mut cols2 = [-1i32; 2];
        testable_columns(s2.program(), 2, &mut cols2).unwrap();
        assert_eq!(
            cols2,
            [-1, -1],
            "single-column conjunct on batch-computed column >= scan columns must stop testable()"
        );

        // 3. Multi-column conjunct touching a batch-computed column (index >= columns = 2) before
        //    a scan-column conjunct MUST also stop `testable()` (H1 regression).
        let mut w3 = Writer::default();
        let scan_a3 = w3.column(0, SqlType::LONG);
        let computed3 = w3.column(2, SqlType::LONG);
        let multi_cmp = w3.call("LT_LONG", SqlType::BOOLEAN, &[scan_a3, computed3]);
        let scan_b3 = w3.column(1, SqlType::LONG);
        let five3 = w3.long(5);
        let scan_cmp = w3.call("LT_LONG", SqlType::BOOLEAN, &[scan_b3, five3]);
        let root3 = w3.call("AND", SqlType::BOOLEAN, &[multi_cmp, scan_cmp]);
        w3.root(root3);
        let s3 = state(&w3, &tas);
        let mut cols3 = [-1i32; 2];
        testable_columns(s3.program(), 2, &mut cols3).unwrap();
        assert_eq!(
            cols3,
            [-1, -1],
            "multi-column conjunct touching batch-computed column >= scan columns must stop testable()"
        );
    }

    #[test]
    fn has_dictionary_false_skips_with_zero_missing_extents() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let terms = [Term::Below(LONG, 10)];
        let mut s = state(&conjunction(&terms), &tas);
        let size = file.parquet.len() as u64;
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size).unwrap();
        let mut filter = DictionaryFilter::new(&tas.allocator());
        let mut progress = DecodeProgress::default();
        let mut missing = Vec::new();
        let mut claim = Claim {
            state: &mut s,
            row_group: 0,
            rows: 0..200,
            share: 0,
        };
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter
            .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                Ok(decoder
                    .filter_chunk(
                        &file.parquet,
                        column as i32,
                        ColumnTypeTag::Long.into_type(),
                        0,
                        200,
                    )?
                    .with_has_dictionary(false))
            })
            .unwrap();
        assert!(
            missing.is_empty(),
            "non-dict chunk must request zero missing bytes"
        );
        assert!(filter.applied().kept.is_null());
        assert_eq!(filter.applied().proven, 0);
        assert_eq!(filter.applied().is_decided, 0);
        assert_eq!(progress.decompressed_pages(), 0);
        drop((filter, progress, decoder, s));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn apply_with_initial_kept_chains_stages_and_handles_no_effect() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let size = file.parquet.len() as u64;
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size).unwrap();

        // Stage 0 keeps rows where LONG < 25; Stage 1 keeps rows where TEXT LIKE '%3%'.
        let stage0_terms = [Term::Below(LONG, 25)];
        let stage1_terms = [Term::Like("%3%")];
        let mut s0 = state(&conjunction(&stage0_terms), &tas);
        let mut s1 = state(&conjunction(&stage1_terms), &tas);
        let mut f0 = DictionaryFilter::new(&tas.allocator());
        let mut f1 = DictionaryFilter::new(&tas.allocator());
        let mut progress = DecodeProgress::default();
        let mut missing = Vec::new();
        let rows = 0..400usize;
        let col_type_of = |column: u32| {
            if column == TEXT {
                ColumnTypeTag::Varchar.into_type()
            } else {
                ColumnTypeTag::Long.into_type()
            }
        };
        {
            let mut claim0 = Claim {
                state: &mut s0,
                row_group: 0,
                rows: rows.clone(),
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            f0.apply(&mut claim0, &mut chunks, COLUMNS, |column| {
                decoder.filter_chunk(
                    &file.parquet,
                    column as i32,
                    col_type_of(column),
                    0,
                    rows.end as u32,
                )
            })
            .unwrap();
        }
        assert_eq!(f0.applied().is_decided, 1);
        let init_words_len = rows.len().div_ceil(64);
        let init_words: Vec<u64> =
            unsafe { std::slice::from_raw_parts(f0.applied().kept, init_words_len).to_vec() };
        let init_count = f0.applied().count as usize;

        // 1. Secondary with non-dict chunk (`has_dictionary = false`): must report no effect.
        {
            let mut claim1 = Claim {
                state: &mut s1,
                row_group: 0,
                rows: rows.clone(),
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            f1.apply_with_initial_kept(
                &mut claim1,
                &mut chunks,
                COLUMNS,
                Some((&init_words, init_count)),
                |column| {
                    Ok(decoder
                        .filter_chunk(
                            &file.parquet,
                            column as i32,
                            col_type_of(column),
                            0,
                            rows.end as u32,
                        )?
                        .with_has_dictionary(false))
                },
            )
            .unwrap();
        }
        assert!(f1.applied().kept.is_null());
        assert_eq!(f1.applied().count as usize, init_count);
        assert_eq!(f1.applied().proven, 0);
        assert_eq!(f1.applied().is_decided, 0);

        // 2. Secondary with real dictionary: intersects cleanly with Stage 0.
        {
            let mut claim1 = Claim {
                state: &mut s1,
                row_group: 0,
                rows: rows.clone(),
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            f1.apply_with_initial_kept(
                &mut claim1,
                &mut chunks,
                COLUMNS,
                Some((&init_words, init_count)),
                |column| {
                    decoder.filter_chunk(
                        &file.parquet,
                        column as i32,
                        col_type_of(column),
                        0,
                        rows.end as u32,
                    )
                },
            )
            .unwrap();
        }
        assert_eq!(f1.applied().is_decided, 1);
        assert!(!f1.applied().kept.is_null());
        let combined = kept(&f1, rows.len());
        let combined_terms = [Term::Below(LONG, 25), Term::Like("%3%")];
        assert_eq!((combined, None), expected(&combined_terms, &file, rows));

        drop((f0, f1, progress, decoder, s0, s1));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn partial_proof_discards_unprojected_column_and_never_rests() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        let terms = [Term::Below(LONG, 38), Term::Less(NULL, PLAIN)];
        let mut s = state(&conjunction(&terms), &tas);
        let size = file.parquet.len() as u64;
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size).unwrap();
        let mut filter = DictionaryFilter::new(&tas.allocator());
        let mut progress = DecodeProgress::default();

        for claim_idx in 0..12 {
            let start = (claim_idx * 80) % (ROWS - 80);
            let rows = start..start + 80;
            let mut missing = Vec::new();
            let mut claim = Claim {
                state: &mut s,
                row_group: 0,
                rows: rows.clone(),
                share: 0,
            };
            let mut chunks = Chunks {
                progress: &mut progress,
                gap_bytes: 0,
                missing: &mut missing,
            };
            filter
                .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                    Ok(decoder
                        .filter_chunk(
                            &file.parquet,
                            column as i32,
                            ColumnTypeTag::Long.into_type(),
                            0,
                            rows.end as u32,
                        )?
                        .with_consumed(column != LONG))
                })
                .unwrap();
            assert_eq!(filter.applied().is_decided, 0);
            assert_eq!(
                filter.applied().proven,
                1,
                "unprojected LONG conjunct rested on claim {claim_idx}"
            );
            assert_eq!(
                filter.applied().discarded_columns,
                1u64 << LONG,
                "proven unprojected LONG column must be reported in discarded_columns"
            );
        }

        drop((filter, progress, decoder, s));
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn has_no_nulls_fast_path_marks_unprojected_column_discarded() {
        let tas = TestAllocatorState::new();
        let file = File::new(WriterVersion::PARQUET_1_0, Compression::SNAPPY, &[]);
        // Conjunct 0: LONG IS NOT NULL (proven by has_no_nulls fast path without decompressing pages).
        // Conjunct 1: multi-column NULL < PLAIN (unproven, does not read LONG).
        let mut w = Writer::default();
        let c_long = w.column(LONG, SqlType::LONG);
        let null_long = w.long(i64::MIN);
        let c_null = w.column(NULL, SqlType::LONG);
        let c_plain = w.column(PLAIN, SqlType::LONG);
        let not_null = w.call_flags(
            "EQ_LONG",
            crate::kernel::expr::program::flags::NEGATED,
            SqlType::BOOLEAN,
            &[c_long, null_long],
        );
        let cmp = w.call("LT_LONG", SqlType::BOOLEAN, &[c_null, c_plain]);
        let root = w.call("AND", SqlType::BOOLEAN, &[not_null, cmp]);
        w.root(root);
        let mut s = state(&w, &tas);
        let size = file.parquet.len() as u64;
        let decoder =
            ParquetDecoder::read(tas.allocator(), &mut Cursor::new(&file.parquet), size).unwrap();
        let mut filter = DictionaryFilter::new(&tas.allocator());
        let mut progress = DecodeProgress::default();
        let mut missing = Vec::new();
        let mut claim = Claim {
            state: &mut s,
            row_group: 0,
            rows: 0..100,
            share: 0,
        };
        let mut chunks = Chunks {
            progress: &mut progress,
            gap_bytes: 0,
            missing: &mut missing,
        };
        filter
            .apply(&mut claim, &mut chunks, COLUMNS, |column| {
                Ok(decoder
                    .filter_chunk(
                        &file.parquet,
                        column as i32,
                        ColumnTypeTag::Long.into_type(),
                        0,
                        100,
                    )?
                    .with_consumed(column != LONG)
                    .with_no_nulls(column == LONG))
            })
            .unwrap();
        assert_eq!(filter.applied().proven, 1);
        assert_eq!(filter.applied().is_decided, 0);
        assert_eq!(filter.applied().discarded_columns, 1u64 << LONG);
        assert_eq!(progress.decompressed_pages(), 0);

        drop((filter, progress, decoder, s));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
