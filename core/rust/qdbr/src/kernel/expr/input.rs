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

//! The columns of a batch, as Java's `ColumnView` describes them.
//!
//! [`load`] reads a column in two steps that know nothing of each other. The
//! [`Mapping`] of the descriptor names the physical row each row of the batch
//! reads: one row for all, a run in either direction, or an index. The layout
//! turns a physical row into a value: a fixed-width column holds the values,
//! which the vector borrows where it can, and a column of values that vary in
//! size holds [`Entries`], which the vector reads as [`View`]s that point into
//! the column.
//!
//! Every size and offset of a descriptor is checked before it is used, and an
//! entry that points outside its column is an error of the call. The one
//! exception is VARCHAR_SLICE, whose entries hold addresses of memory the
//! descriptor does not name.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::assert_layout;
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::ops::kernels::{boolean, gather as simd_gather, splat, Lane, LANES, V};
use crate::kernel::expr::ops::pattern::search::{
    bitmask_64, has_any_64, Needle as SearchNeedle, SearchEncoding,
};
use crate::kernel::expr::ops::regex::scan::ByteSet as RegexByteSet;
use crate::kernel::expr::ops::sets::{TextSet, MAX_FEW};
use crate::kernel::expr::ops::settle;
use crate::kernel::expr::ops::text::utf::count_chars;
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{null_of, tag, SqlType};
use crate::kernel::expr::vector::{OwnedVector, Sel, Vector};
use crate::kernel::expr::view::{padded, Encoding, Utf16, Utf8, View, ASCII_FLAG, NULL_HEAD};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier, WORD};
use alloc_checked::claim::Claim;
use regex_automata::util::prefilter::Prefilter as MultiPrefilter;
use regex_automata::Span as RegexSpan;
use std::array;
use std::cell::Cell;
use std::mem::{align_of, size_of};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::num::{SimdInt, SimdUint};
use std::simd::{simd_swizzle, Mask, Select};
use std::slice;

/// Cached selection-index bounds check entry within an evaluation scope (`expr.md` #1).
const INDEX_CACHE_SLOTS: usize = 4;

/// Column data size above which sparse gathers prefetch ahead (`join.md` sec. 7).
const GATHER_PREFETCH_MIN_BYTES: u64 = 32 * 1024;

#[derive(Copy, Clone)]
struct IndexCacheEntry {
    ptr: u64,
    len: usize,
    max_row: u32,
}

impl IndexCacheEntry {
    const EMPTY: Self = Self { ptr: 0, len: 0, max_row: 0 };
}

/// Active 64-row filter bitmask exposed to fixed-width column reads within a projection call.
#[derive(Copy, Clone)]
pub(crate) struct ActiveMask {
    pub index_ptr: u64,
    pub base_row: u32,
    pub total_rows: usize,
    pub kept_rows: usize,
    pub words: *const u64,
}

thread_local! {
    static INDEX_CACHE_DEPTH: Cell<u32> = const { Cell::new(0) };
    static INDEX_CACHE_NEXT: Cell<usize> = const { Cell::new(0) };
    static INDEX_CACHE_ENTRIES: [Cell<IndexCacheEntry>; INDEX_CACHE_SLOTS] =
        const { [const { Cell::new(IndexCacheEntry::EMPTY) }; INDEX_CACHE_SLOTS] };
    static ACTIVE_MASK: Cell<Option<ActiveMask>> = const { Cell::new(None) };
}

/// Scoped guard enabling per-batch selection index max caching across column reads.
pub(crate) struct IndexCacheGuard;

impl Drop for IndexCacheGuard {
    fn drop(&mut self) {
        INDEX_CACHE_DEPTH.with(|depth| {
            let next = depth.get().saturating_sub(1);
            depth.set(next);
            if next == 0 {
                clear_index_cache();
            }
        });
    }
}

/// Clears all thread-local index max cache entries.
#[inline(always)]
fn clear_index_cache() {
    INDEX_CACHE_NEXT.with(|next| next.set(0));
    INDEX_CACHE_ENTRIES.with(|slots| {
        for slot in slots {
            slot.set(IndexCacheEntry::EMPTY);
        }
    });
}

/// Enters a per-batch index-bounds cache scope so repeated columns sharing the same selection
/// index validate its SIMD max once per batch instead of once per column.
#[inline(always)]
pub(crate) fn enter_index_cache() -> IndexCacheGuard {
    INDEX_CACHE_DEPTH.with(|depth| {
        let cur = depth.get();
        if cur == 0 {
            clear_index_cache();
        }
        depth.set(cur + 1);
    });
    IndexCacheGuard
}

/// Restores the previous thread-local active filter bitmask on drop.
pub(crate) struct ActiveMaskGuard {
    prev: Option<ActiveMask>,
}

impl Drop for ActiveMaskGuard {
    fn drop(&mut self) {
        ACTIVE_MASK.with(|slot| slot.set(self.prev));
    }
}

/// Activates `mask` on the current thread so fixed-width column reads matching `mask.index_ptr`
/// use SIMD 64-bit mask compression instead of scalar gather.
///
/// # Safety
/// `mask.words` must remain valid and immutable for the lifetime of the returned guard.
#[inline(always)]
pub(crate) unsafe fn enter_active_mask(mask: ActiveMask) -> ActiveMaskGuard {
    let prev = ACTIVE_MASK.with(|slot| slot.replace(Some(mask)));
    ActiveMaskGuard { prev }
}

#[inline(always)]
fn active_mask() -> Option<ActiveMask> {
    ACTIVE_MASK.with(Cell::get)
}

/// Computes the maximum `u32` value in `data` on the active SIMD tier (`expr.md` #1).
struct MaxU32Task<'a> {
    data: &'a [i32],
}

impl SimdTask for MaxU32Task<'_> {
    type Output = u32;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> u32 {
        // SAFETY: `i32` and `u32` have identical size and alignment; negative `i32` values
        // reinterpret as `>= 0x8000_0000`, which exceeds `physical_rows.min(1 << 31)`.
        let words =
            unsafe { slice::from_raw_parts(self.data.as_ptr().cast::<u32>(), self.data.len()) };
        simd.max_u32(words)
    }
}

/// Returns the maximum element of `index` as `u32`, caching the result per `(ptr, len)` inside
/// an active [`enter_index_cache`] scope so multi-column batches scan the index only once.
#[inline(always)]
fn index_max_u32(index: &[i32], tier: Tier) -> u32 {
    if index.is_empty() {
        return 0;
    }
    let ptr = index.as_ptr() as u64;
    let len = index.len();
    let is_cached = INDEX_CACHE_DEPTH.with(|depth| depth.get() > 0);
    if is_cached {
        let hit = INDEX_CACHE_ENTRIES.with(|slots| {
            for slot in slots {
                let entry = slot.get();
                if entry.ptr == ptr && entry.len == len {
                    return Some(entry.max_row);
                }
            }
            None
        });
        if let Some(max_row) = hit {
            return max_row;
        }
    }
    let max_row = dispatch(tier, MaxU32Task { data: index });
    if is_cached {
        INDEX_CACHE_NEXT.with(|next_cell| {
            let idx = next_cell.get();
            next_cell.set((idx + 1) % INDEX_CACHE_SLOTS);
            INDEX_CACHE_ENTRIES.with(|slots| {
                slots[idx].set(IndexCacheEntry { ptr, len, max_row });
            });
        });
    }
    max_row
}

/// The layouts of `ColumnView`.
pub mod layout {
    pub const ABSENT: i32 = 0;
    pub const ARRAY: i32 = 1;
    pub const BINARY: i32 = 2;
    pub const FIXED: i32 = 3;
    pub const STRING: i32 = 4;
    pub const VARCHAR: i32 = 5;
    pub const VARCHAR_SLICE: i32 = 6;
    /// A LONG column of the numbers that a scan gives its rows. The physical row `r` holds the
    /// LONG `r` of `data`, or `r` itself when there is no data, and `aux` more.
    pub const ROW_ID: i32 = 7;
    /// A DECIMAL128 or DECIMAL256 column stored as 64-bit signed integers (`i64::MIN` for NULL),
    /// where every non-NULL value fits in 64 bits.
    pub const COMPACT: i32 = 8;
    /// A dictionary-encoded column (Parquet `RLE_DICTIONARY`): `data` holds contiguous `i32`
    /// local codes (`-1` for SQL NULL, `0..dict_len` indexing into `aux`), `aux` holds the
    /// row-group dictionary entries (`16 * dict_len` bytes of `VarcharSlice` entries for
    /// `VARCHAR`, or `width * dict_len` bytes for fixed-width types), and `symbols` carries a
    /// non-zero 64-bit `dict_id` identifying the dictionary instance.
    pub const DICT: i32 = 9;

    /// The layout in which the files of a table have the values of a type.
    pub fn of(ty: super::SqlType) -> i32 {
        match ty.tag() {
            super::tag::ARRAY => ARRAY,
            super::tag::BINARY => BINARY,
            super::tag::STRING => STRING,
            super::tag::VARCHAR => VARCHAR,
            _ => FIXED,
        }
    }
}

/// One column of a batch, as Java writes it from a `ColumnView`.
///
/// Row `r` of the batch reads the physical row `identity_start +
/// identity_step * r` of the column's storage when `index` is 0, and the
/// physical row the `index[r]` int holds otherwise. A step of 0 makes every
/// row read one physical row: a constant column.
#[repr(C)]
#[derive(Copy, Clone, Debug, Default)]
pub struct ColumnDesc {
    pub layout: i32,
    pub ty: i32,
    pub data: u64,
    pub data_size: u64,
    pub aux: u64,
    pub aux_size: u64,
    pub index: u64,
    pub identity_start: i32,
    pub identity_step: i32,
    /// The address of the [`CellError`]s of the column, by physical row.
    pub errors: u64,
    pub error_count: u64,
    /// The address of the [`SymbolsDesc`](crate::kernel::expr::symbols::SymbolsDesc)
    /// of a SYMBOL column's dictionary, or 0.
    pub symbols: u64,
    /// Optional address of a contiguous `[u64; 2]` array of `[page_start_addr, page_byte_len]`
    /// backing spans for `VARCHAR_SLICE` columns whose entries point across multiple pages, or 0.
    pub slice_pages: u64,
    /// Number of `[page_start_addr, page_byte_len]` entries at `slice_pages`, or 0.
    pub slice_pages_count: u64,
}

// NativeExpressions.java writes or reads it at these places.
assert_layout!(
    ColumnDesc,
    96,
    layout = 0,
    ty = 4,
    data = 8,
    data_size = 16,
    aux = 24,
    aux_size = 32,
    index = 40,
    identity_start = 48,
    identity_step = 52,
    errors = 56,
    error_count = 64,
    symbols = 72,
    slice_pages = 80,
    slice_pages_count = 88
);

impl Claim for ColumnDesc {}

/// The size Java writes for each [`ColumnDesc`].
pub const COLUMN_DESC_SIZE: usize = size_of::<ColumnDesc>();

/// Lends `out` the values of input column `column`, in the type of the instruction, fails each
/// selected row that reads a cell with an error, and tells whether the column can lend them:
/// those of a fixed width whose rows are a run of aligned ones, as those of most columns are,
/// or the one of a constant column. Any other is one to [`read`].
///
/// # Safety
/// As for [`load`].
#[inline(always)]
pub unsafe fn lend(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    out: &mut Vector,
) -> KernelResult<bool> {
    let (values, rows, is_compact) = if out.is_compactable() && desc.layout == layout::COMPACT {
        let Some((values, rows)) = run_of_compact(desc, cx.ty, cx.rows) else {
            return Ok(false);
        };
        (values, rows, true)
    } else {
        let Some((values, rows)) = run_of(desc, cx.ty, out.room_width(), cx.rows) else {
            return Ok(false);
        };
        (values, rows, false)
    };
    // SAFETY: forwarded to the caller. The rows lie in the column's data, at an address
    // that is aligned for the width.
    unsafe {
        if is_compact {
            out.borrow_compact(values, rows, desc.identity_step == 0);
        } else {
            out.borrow(values, rows, desc.identity_step == 0);
        }
        if cx.ty.tag() == tag::SYMBOL {
            out.set_symbols(Symbols::at(desc.symbols)?);
        }
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(true)
}

/// Whether `rows` rows of the column `desc` can [`lend`] their values, of type `ty`.
pub fn is_lent(desc: &ColumnDesc, ty: SqlType, width: usize, rows: usize) -> bool {
    is_lent_for(desc, ty, width, rows, false)
}

/// Whether `rows` rows of the column `desc` can [`lend`] their values, of type `ty`, to a vector
/// whose readers take compact decimals when `is_compactable`.
pub fn is_lent_for(
    desc: &ColumnDesc,
    ty: SqlType,
    width: usize,
    rows: usize,
    is_compactable: bool,
) -> bool {
    if is_compactable && desc.layout == layout::COMPACT {
        run_of_compact(desc, ty, rows).is_some()
    } else {
        run_of(desc, ty, width, rows).is_some()
    }
}

/// Reads input column `column` for the selected rows into the room of `out`, which has one
/// for each row of the batch, see [`load`].
///
/// # Safety
/// As for [`load`].
pub unsafe fn read(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::DICT && cx.ty.tag() == tag::SYMBOL {
        return Err(another_layout(desc, column, cx.ty));
    }
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        if cx.ty.tag() == tag::SYMBOL {
            out.set_symbols(Symbols::at(desc.symbols)?);
        }
        read_values(desc, column, cx, out)?;
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// Reads input column `column` for the selected rows into `out`, in the type
/// of the instruction, and fails each of them that reads a cell with an error.
///
/// # Safety
/// The addresses of `desc` point at memory that holds what its sizes say, its
/// index holds a row for every row of the batch, the entries of a
/// VARCHAR_SLICE column point at their texts, the dictionary of a SYMBOL column
/// holds what its descriptor says, and all of it stays valid and unchanged for
/// the evaluation.
pub unsafe fn load(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller, in both calls.
    unsafe {
        if !lend(desc, column, cx, out.vector_mut())? {
            read(desc, column, cx, out.with_room(cx.rows.max(1))?)?;
        }
    }
    Ok(())
}

/// Writes -1 to `out` for each selected row whose value of a column of values that vary in
/// size is NULL, else 0, and fails the rows as [`load`] does.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_nulls(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        return out.set_scalar(-1i8);
    }
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        match desc.layout {
            layout::VARCHAR => read_nulls::<VarcharEntries>(desc, column, cx, out),
            layout::VARCHAR_SLICE => read_nulls::<SliceEntries>(desc, column, cx, out),
            layout::STRING => read_nulls::<StringEntries>(desc, column, cx, out),
            layout::BINARY => read_nulls::<BinaryEntries>(desc, column, cx, out),
            layout::ARRAY => read_nulls::<ArrayEntries>(desc, column, cx, out),
            layout::DICT => read_dict_nulls(desc, column, cx, out),
            layout => Err(KernelError::invalid(format!(
                "column {column} of {} has layout {layout}",
                cx.ty
            ))),
        }?;
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// Writes to `out` for each selected row whether the value of a column of texts of the
/// encoding `E` is in `set`, or if `is_negated` whether it is not, and fails the rows as
/// [`load`] does. The first word of what stores a value tells most of them from the texts of a
/// small set.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_matches<E: Encoding>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    set: &TextSet<E>,
    is_negated: bool,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe { load_matches_cached(desc, column, cx, set, is_negated, None, out) }
}

/// As [`load_matches`], caching a per-`dict_id` passing-code bitmask in `cache` for
/// [`layout::DICT`] columns.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_matches_cached<E: Encoding>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    set: &TextSet<E>,
    is_negated: bool,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        return out.set_scalar((set.has_null() != is_negated) as u8);
    }
    let matching = Matching { desc, column, set, is_negated };
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        match (E::TYPE.tag(), desc.layout) {
            _ if desc.ty != E::TYPE.code() => Err(another_type(desc, column, E::TYPE)),
            (tag::VARCHAR, layout::VARCHAR) => matching.run::<VarcharEntries>(cx, out),
            (tag::VARCHAR, layout::VARCHAR_SLICE) => matching.run::<SliceEntries>(cx, out),
            (tag::VARCHAR, layout::DICT) => matching.run_dict(cx, cache, out),
            (tag::STRING, layout::STRING) => matching.run::<StringEntries>(cx, out),
            _ => Err(another_layout(desc, column, E::TYPE)),
        }?;
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// Propagates any cell errors of `desc` on the selected rows to `cx.failures`, for a
/// direct-column kernel that decides every row's value without reading the column's data.
///
/// # Safety
/// As for [`load`].
pub unsafe fn fail_column_errors(desc: &ColumnDesc, column: u32, cx: &mut Cx) -> KernelResult<()> {
    if desc.error_count > 0 {
        // SAFETY: forwarded to the caller.
        unsafe { fail_errors(desc, column, cx) }?;
    }
    Ok(())
}

/// Writes to `out` the length of each selected row of a `VARCHAR`, `STRING`, or `BINARY` column
/// in `cx.ty` (`INT` or `LONG`), without building `View` vectors. With `is_chars` on `VARCHAR`,
/// counts UTF-8 characters (`LENGTH_VARCHAR`); otherwise counts bytes (`LENGTH_BYTES`). Caches
/// pre-computed dictionary lengths per `dict_id` in `cache` for [`layout::DICT`] columns.
///
/// For `VARCHAR` and `VARCHAR_SLICE`, fast-path rows (NULL, empty, ASCII, or `LENGTH_BYTES`)
/// resolve solely from the 4-byte `aux` header without touching the out-of-line `data` buffer;
/// only non-ASCII rows in `LENGTH_VARCHAR` follow the `data` pointer and validate `data` bounds.
/// By contrast, [`read_views`] materializes pointers into `data` for every row and therefore
/// checks out-of-line `data` bounds unconditionally.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_lengths_cached(
    desc: &ColumnDesc,
    column: u32,
    expected: SqlType,
    is_chars: bool,
    cx: &mut Cx,
    cache: Option<&mut DictLengthCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        if cx.ty.tag() == tag::LONG {
            out.set_scalar(-1i64)?;
        } else {
            out.set_scalar(-1i32)?;
        }
        // SAFETY: forwarded to the caller.
        return unsafe { fail_column_errors(desc, column, cx) };
    }
    if desc.ty != expected.code() {
        return Err(another_type(desc, column, expected));
    }
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        let is_long = cx.ty.tag() == tag::LONG;
        match (expected.tag(), desc.layout, is_chars, is_long) {
            (tag::VARCHAR, layout::VARCHAR, true, true) => {
                read_varchar_lengths::<true, i64>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR, true, false) => {
                read_varchar_lengths::<true, i32>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR, false, true) => {
                read_varchar_lengths::<false, i64>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR, false, false) => {
                read_varchar_lengths::<false, i32>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR_SLICE, true, true) => {
                read_slice_lengths::<true, i64>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR_SLICE, true, false) => {
                read_slice_lengths::<true, i32>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR_SLICE, false, true) => {
                read_slice_lengths::<false, i64>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::VARCHAR_SLICE, false, false) => {
                read_slice_lengths::<false, i32>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::DICT, true, true) => {
                read_dict_slice_lengths::<true, i64>(desc, column, cx, cache, out)
            }
            (tag::VARCHAR, layout::DICT, true, false) => {
                read_dict_slice_lengths::<true, i32>(desc, column, cx, cache, out)
            }
            (tag::VARCHAR, layout::DICT, false, true) => {
                read_dict_slice_lengths::<false, i64>(desc, column, cx, cache, out)
            }
            (tag::VARCHAR, layout::DICT, false, false) => {
                read_dict_slice_lengths::<false, i32>(desc, column, cx, cache, out)
            }
            (tag::STRING, layout::STRING, _, true) => {
                read_string_lengths::<i64>(desc, column, cx, out)
            }
            (tag::STRING, layout::STRING, _, false) => {
                read_string_lengths::<i32>(desc, column, cx, out)
            }
            (tag::BINARY, layout::BINARY, _, true) => {
                read_binary_lengths::<i64>(desc, column, cx, out)
            }
            (tag::BINARY, layout::BINARY, _, false) => {
                read_binary_lengths::<i32>(desc, column, cx, out)
            }
            _ => Err(another_layout(desc, column, expected)),
        }?;
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// What the header and inline prefix bytes of a text column tell about a pattern match.
/// Lengths are measured in units of the encoding (`u8` for `VARCHAR`, UTF-16 units for `STRING`).
#[derive(Copy, Clone)]
pub struct PatternHead {
    pub min_len: u32,
    pub max_len: u32,
    /// Number of prefix bytes in `prefix`, `fold`, and `mask` (0..=6 for `VARCHAR`, 0..=4 for `STRING`).
    pub prefix_bytes: u8,
    /// Whether passing the length and inline prefix test decides the match on its own
    /// (subject to `CHECKED` UTF-8 validation on non-ASCII `VARCHAR` rows).
    pub is_decided: bool,
    /// Up to 6 prefix bytes in the low bits (little-endian), already folded.
    pub prefix: u64,
    /// Case-fold mask (`0x20` per ASCII letter byte, else `0`) in the low bits.
    pub fold: u64,
    /// Bitmask covering the low `prefix_bytes` bytes (`(1 << (8 * prefix_bytes)) - 1`).
    pub mask: u64,
}

impl PatternHead {
    /// Builds a `PatternHead` from length bounds, prefix bytes, fold mask, and decision flag.
    pub fn new(
        min_len: usize,
        max_len: usize,
        prefix_bytes: usize,
        is_decided: bool,
        prefix: u64,
        fold: u64,
    ) -> Self {
        let mask = first_bytes(prefix_bytes);
        Self {
            min_len: min_len.min(u32::MAX as usize) as u32,
            max_len: max_len.min(u32::MAX as usize) as u32,
            prefix_bytes: prefix_bytes as u8,
            is_decided,
            prefix: prefix & mask,
            fold: fold & mask,
            mask,
        }
    }
}

/// A per-text predicate evaluated inside a tier-dispatched pattern loop.
pub trait TextPred<U>: Copy {
    fn test<S: Simd>(self, simd: S, text: &[U], is_ascii: bool) -> bool;
}

impl<U, F: Fn(&[U], bool) -> bool + Copy> TextPred<U> for F {
    #[inline(always)]
    fn test<S: Simd>(self, _: S, text: &[U], is_ascii: bool) -> bool {
        self(text, is_ascii)
    }
}

struct PatternCheck<E, F, V, const CHECKED: bool> {
    is_decided: bool,
    f: F,
    is_valid: V,
    encoding: std::marker::PhantomData<E>,
}

impl<E, F: Copy, V: Copy, const CHECKED: bool> Copy for PatternCheck<E, F, V, CHECKED> {}

impl<E, F: Copy, V: Copy, const CHECKED: bool> Clone for PatternCheck<E, F, V, CHECKED> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: Encoding, F: TextPred<E::Unit>, V: Fn(&[E::Unit]) -> bool + Copy, const CHECKED: bool>
    TextPred<u8> for PatternCheck<E, F, V, CHECKED>
{
    #[inline(always)]
    fn test<S: Simd>(self, simd: S, bytes: &[u8], is_ascii: bool) -> bool {
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        (self.is_decided || self.f.test(simd, units, is_ascii))
            && (!CHECKED || is_ascii || (self.is_valid)(units))
    }
}

/// Encoding-specific layout dispatch for [`load_pattern_matches_cached`] and
/// [`load_substring_matches_counted`] so `Utf8` never monomorphizes `STRING` kernels and
/// `Utf16` never monomorphizes `VARCHAR` / `VARCHAR_SLICE` / `DICT` kernels.
pub trait PatternEncoding: Encoding + Sized {
    /// Evaluates a direct pattern match over layouts valid for `Self`.
    ///
    /// # Safety
    /// As for [`load_pattern_matches_cached`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn dispatch_pattern_matches<const CHECKED: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        f: impl TextPred<Self::Unit>,
        is_valid: impl Fn(&[Self::Unit]) -> bool + Copy,
        cache: Option<&mut DictBitCache>,
        out: &mut Vector,
    ) -> KernelResult<()>;

    /// Evaluates a contiguous buffer substring prefilter over layouts valid for `Self`.
    ///
    /// # Safety
    /// As for [`load_substring_matches_counted`].
    #[allow(clippy::too_many_arguments)]
    unsafe fn dispatch_substring_buffer<const CHECKED: bool, const EXACT_CONTAINS: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        needle: &SearchNeedle<Self>,
        f: impl TextPred<Self::Unit>,
        is_valid: impl Fn(&[Self::Unit]) -> bool + Copy,
        out: &mut Vector,
    ) -> KernelResult<BufferOutcome>
    where
        Self: SearchEncoding;
}

impl PatternEncoding for Utf8 {
    unsafe fn dispatch_pattern_matches<const CHECKED: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        f: impl TextPred<u8>,
        is_valid: impl Fn(&[u8]) -> bool + Copy,
        cache: Option<&mut DictBitCache>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller, in this block.
        unsafe {
            match desc.layout {
                layout::VARCHAR => {
                    let check = PatternCheck::<Utf8, _, _, CHECKED> {
                        is_decided: head.is_decided,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    };
                    match head.prefix_bytes {
                        0 => {
                            match_varchar_pattern::<0, CHECKED>(desc, column, cx, head, check, out)
                        }
                        1..=4 => {
                            match_varchar_pattern::<1, CHECKED>(desc, column, cx, head, check, out)
                        }
                        _ => {
                            match_varchar_pattern::<2, CHECKED>(desc, column, cx, head, check, out)
                        }
                    }
                }
                layout::VARCHAR_SLICE => {
                    let is_decided = head.is_decided && head.prefix_bytes == 0;
                    let check = PatternCheck::<Utf8, _, _, CHECKED> {
                        is_decided,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    };
                    match_slice_pattern::<CHECKED>(desc, column, cx, head, is_decided, check, out)
                }
                layout::DICT => {
                    let is_decided = head.is_decided && head.prefix_bytes == 0;
                    let check = PatternCheck::<Utf8, _, _, CHECKED> {
                        is_decided,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    };
                    match_dict_slice_pattern::<CHECKED>(
                        desc, column, cx, head, is_decided, check, cache, out,
                    )
                }
                _ => Err(another_layout(desc, column, Utf8::TYPE)),
            }
        }
    }

    unsafe fn dispatch_substring_buffer<const CHECKED: bool, const EXACT_CONTAINS: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        needle: &SearchNeedle<Utf8>,
        f: impl TextPred<u8>,
        is_valid: impl Fn(&[u8]) -> bool + Copy,
        out: &mut Vector,
    ) -> KernelResult<BufferOutcome> {
        // SAFETY: forwarded to the caller.
        unsafe {
            match desc.layout {
                layout::VARCHAR => match_varchar_buffer::<Utf8, CHECKED, EXACT_CONTAINS>(
                    desc, column, cx, head, needle, f, is_valid, out,
                ),
                layout::VARCHAR_SLICE if SliceBacking::from_desc(desc).is_some() => {
                    match_slice_buffer::<Utf8, CHECKED, EXACT_CONTAINS>(
                        desc, column, cx, head, needle, f, is_valid, out,
                    )
                }
                _ => Ok(BufferOutcome::Unhandled),
            }
        }
    }
}

impl PatternEncoding for Utf16 {
    unsafe fn dispatch_pattern_matches<const CHECKED: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        f: impl TextPred<[u8; 2]>,
        is_valid: impl Fn(&[[u8; 2]]) -> bool + Copy,
        _cache: Option<&mut DictBitCache>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe {
            match desc.layout {
                layout::STRING => {
                    let is_decided = head.is_decided && head.prefix_bytes <= 4;
                    let check = PatternCheck::<Utf16, _, _, CHECKED> {
                        is_decided,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    };
                    match_string_pattern::<CHECKED>(desc, column, cx, head, is_decided, check, out)
                }
                _ => Err(another_layout(desc, column, Utf16::TYPE)),
            }
        }
    }

    unsafe fn dispatch_substring_buffer<const CHECKED: bool, const EXACT_CONTAINS: bool>(
        desc: &ColumnDesc,
        column: u32,
        cx: &mut Cx,
        head: PatternHead,
        needle: &SearchNeedle<Utf16>,
        f: impl TextPred<[u8; 2]>,
        is_valid: impl Fn(&[[u8; 2]]) -> bool + Copy,
        out: &mut Vector,
    ) -> KernelResult<BufferOutcome> {
        // SAFETY: forwarded to the caller.
        unsafe {
            match desc.layout {
                layout::STRING => match_string_buffer::<Utf16, CHECKED, EXACT_CONTAINS>(
                    desc, column, cx, head, needle, f, is_valid, out,
                ),
                _ => Ok(BufferOutcome::Unhandled),
            }
        }
    }
}

/// Evaluates a text pattern directly over a column of encoding `E` without materializing a `View`
/// vector. `VarcharEntries` checks up to 6 inline prefix bytes in SIMD before touching data memory;
/// `StringEntries` checks length and up to 2 UTF-16 units in one 8-byte load.
///
/// For `VARCHAR` and `VARCHAR_SLICE`, rows decided from the `aux` header alone (NULL, outside
/// `[min_len, max_len]`, prefix mismatch, or `head.is_decided` with `!CHECKED` / ASCII) never
/// touch the out-of-line `data` buffer and therefore skip out-of-line `data` bounds validation;
/// only rows that reach the scalar fallback follow `data` and validate `data` bounds. By contrast,
/// [`read_views`] materializes pointers into `data` for every row and validates them eagerly.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_pattern_matches<E: PatternEncoding, const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        load_pattern_matches_cached::<E, CHECKED>(desc, column, cx, head, f, is_valid, None, out)
    }
}

/// As [`load_pattern_matches`], caching a per-`dict_id` passing-code bitmask in `cache` for
/// [`layout::DICT`] columns.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_pattern_matches_cached<E: PatternEncoding, const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        out.set_scalar(0u8)?;
        // SAFETY: forwarded to the caller.
        return unsafe { fail_column_errors(desc, column, cx) };
    }
    if desc.ty != E::TYPE.code() {
        return Err(another_type(desc, column, E::TYPE));
    }
    // SAFETY: forwarded to the caller, in this block.
    unsafe {
        E::dispatch_pattern_matches::<CHECKED>(desc, column, cx, head, f, is_valid, cache, out)?;
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// Evaluates a suffix pattern (`LIKE '%suffix'`) directly over a `VARCHAR` column with an
/// inline 8-byte tail compare per row, falling back to [`load_pattern_matches_cached`] for
/// other layouts.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_suffix_matches_cached<const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    needle: &SearchNeedle<Utf8>,
    f: impl TextPred<u8>,
    is_valid: impl Fn(&[u8]) -> bool + Copy,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        out.set_scalar(0u8)?;
        // SAFETY: forwarded to the caller.
        return unsafe { fail_column_errors(desc, column, cx) };
    }
    if desc.ty != Utf8::TYPE.code() {
        return Err(another_type(desc, column, Utf8::TYPE));
    }
    if desc.layout == layout::VARCHAR && !needle.is_empty() {
        // SAFETY: forwarded to the caller.
        unsafe {
            match_varchar_suffix::<CHECKED>(desc, column, cx, head, needle, is_valid, out)?;
            if desc.error_count > 0 {
                fail_errors(desc, column, cx)?;
            }
        }
        return Ok(());
    }
    // SAFETY: forwarded to the caller.
    unsafe {
        load_pattern_matches_cached::<Utf8, CHECKED>(
            desc, column, cx, head, f, is_valid, cache, out,
        )
    }
}

/// Evaluates a substring-prefiltered pattern directly against column `desc` using a single
/// contiguous SIMD scan per chunk over native `VARCHAR`, `STRING`, and contiguous `VARCHAR_SLICE`
/// data buffers.
///
/// When `EXACT_CONTAINS` is true, a confirmed `needle` hit inside a row already satisfies the
/// pattern (leaving only UTF-8 validation under `CHECKED && !is_ascii`). Falls back cleanly to
/// [`load_pattern_matches`] for non-monotonic offsets, large gaps, sparse selections, or constant /
/// indexed mappings.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_substring_matches<
    E: SearchEncoding,
    const CHECKED: bool,
    const EXACT_CONTAINS: bool,
>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    needle: &SearchNeedle<E>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        load_substring_matches_cached::<E, CHECKED, EXACT_CONTAINS>(
            desc, column, cx, head, needle, f, is_valid, None, out,
        )
    }
}

/// As [`load_substring_matches`], forwarding `cache` to [`load_pattern_matches_cached`] for
/// [`layout::DICT`] columns.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_substring_matches_cached<
    E: SearchEncoding,
    const CHECKED: bool,
    const EXACT_CONTAINS: bool,
>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    needle: &SearchNeedle<E>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        load_substring_matches_counted::<E, CHECKED, EXACT_CONTAINS>(
            desc, column, cx, head, needle, f, is_valid, cache, out,
        )
    }?;
    Ok(())
}

/// As [`load_substring_matches_cached`], returning the number of candidate rows that matched the
/// prefilter needle (or `None` when the buffer scan did not run). Used by adaptive literal
/// selection for multi-literal patterns such as `'%a%b%'`.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_substring_matches_counted<
    E: SearchEncoding,
    const CHECKED: bool,
    const EXACT_CONTAINS: bool,
>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    head: PatternHead,
    needle: &SearchNeedle<E>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<Option<usize>> {
    if desc.layout == layout::ABSENT {
        out.set_scalar(0u8)?;
        // SAFETY: forwarded to the caller.
        unsafe { fail_column_errors(desc, column, cx) }?;
        return Ok(None);
    }
    if desc.ty != E::TYPE.code() {
        return Err(another_type(desc, column, E::TYPE));
    }
    // Use the fast buffer scan on `Sel::All`, and also on `Sel::Rows` when at least half of the
    // batch survives an earlier conjunct (avoids slow per-row scanning at high selectivity).
    let is_dense_sel = match cx.sel {
        Sel::All(_) => true,
        Sel::Rows(sel_rows) => {
            matches!(
                (E::TYPE.tag(), desc.layout),
                (tag::VARCHAR, layout::VARCHAR | layout::VARCHAR_SLICE)
                    | (tag::STRING, layout::STRING)
            ) && cx.rows >= 64
                && sel_rows.len().saturating_mul(2) >= cx.rows
        }
    };
    if !is_dense_sel {
        // SAFETY: forwarded to the caller.
        unsafe {
            load_pattern_matches_cached::<E, CHECKED>(
                desc, column, cx, head, f, is_valid, cache, out,
            )?;
        }
        return Ok(None);
    }
    if cx.rows == 0 {
        out.dense::<u8>(0)?;
        return Ok(None);
    }
    // SAFETY: forwarded to the caller.
    let outcome = unsafe {
        E::dispatch_substring_buffer::<CHECKED, EXACT_CONTAINS>(
            desc, column, cx, head, needle, f, is_valid, out,
        )?
    };
    let BufferOutcome::Handled(candidate_count) = outcome else {
        // SAFETY: forwarded to the caller.
        unsafe {
            load_pattern_matches_cached::<E, CHECKED>(
                desc, column, cx, head, f, is_valid, cache, out,
            )?;
        }
        return Ok(None);
    };
    if desc.error_count > 0 {
        // SAFETY: forwarded to the caller.
        unsafe { fail_errors(desc, column, cx)? };
    }
    Ok(candidate_count)
}

/// Evaluates an OR-chain of `LIKE '%lit%'` predicates on one `VARCHAR` column using a single
/// Teddy multi-needle prefilter pass over contiguous buffers, verifying exact needle matches only
/// on candidate rows.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_multi_contains_matches_cached(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    prefilter: &MultiPrefilter,
    min_len: usize,
    needles: &[SearchNeedle<Utf8>],
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        out.set_scalar(0u8)?;
        // SAFETY: forwarded to the caller.
        return unsafe { fail_column_errors(desc, column, cx) };
    }
    if desc.ty != Utf8::TYPE.code() {
        return Err(another_type(desc, column, Utf8::TYPE));
    }
    let is_dense_sel = match cx.sel {
        Sel::All(_) => true,
        Sel::Rows(sel_rows) => cx.rows >= 64 && sel_rows.len().saturating_mul(2) >= cx.rows,
    };
    if is_dense_sel {
        if desc.layout == layout::VARCHAR {
            if cx.rows == 0 {
                out.dense::<u8>(0)?;
                return Ok(());
            }
            // SAFETY: forwarded to the caller.
            if unsafe {
                match_varchar_multi_buffer(desc, column, cx, prefilter, min_len, needles, out)?
            } {
                if desc.error_count > 0 {
                    // SAFETY: forwarded to the caller.
                    unsafe { fail_errors(desc, column, cx)? };
                }
                return Ok(());
            }
        } else if desc.layout == layout::VARCHAR_SLICE
            && unsafe { SliceBacking::from_desc(desc) }.is_some()
        {
            if cx.rows == 0 {
                out.dense::<u8>(0)?;
                return Ok(());
            }
            // SAFETY: forwarded to the caller.
            if unsafe {
                match_slice_multi_buffer(desc, column, cx, prefilter, min_len, needles, out)?
            } {
                if desc.error_count > 0 {
                    // SAFETY: forwarded to the caller.
                    unsafe { fail_errors(desc, column, cx)? };
                }
                return Ok(());
            }
        }
    }
    #[derive(Copy, Clone)]
    struct MultiPred<'a>(&'a MultiPrefilter, &'a [SearchNeedle<Utf8>]);
    impl TextPred<u8> for MultiPred<'_> {
        #[inline(always)]
        fn test<S: Simd>(self, simd: S, text: &[u8], _: bool) -> bool {
            if self
                .0
                .find(text, RegexSpan { start: 0, end: text.len() })
                .is_none()
            {
                return false;
            }
            self.1.iter().any(|n| n.find_with(simd, text, 0).is_some())
        }
    }
    let head = PatternHead::new(min_len, usize::MAX, 0, false, 0, 0);
    // SAFETY: forwarded to the caller.
    unsafe {
        load_pattern_matches_cached::<Utf8, false>(
            desc,
            column,
            cx,
            head,
            MultiPred(prefilter, needles),
            |_| true,
            cache,
            out,
        )
    }
}

/// One anchored ASCII literal prefix (with optional per-byte `0x20` ASCII case-fold mask).
#[derive(Copy, Clone, Default)]
pub struct AnchoredPrefix {
    pub bytes: [u8; 32],
    pub folds: [u8; 32],
    pub len: u8,
}

/// Small set of start-anchored ASCII prefixes (e.g. `^https`, `^https?://www`) checked directly
/// at offset 0 of every text without scanning the body.
#[derive(Copy, Clone)]
pub struct AnchoredPrefixes {
    pub items: [AnchoredPrefix; 8],
    pub count: u8,
    pub min_len: u8,
    /// True when matching any prefix decides the whole regex (on valid UTF-8 / UTF-16).
    pub is_exact: bool,
}

impl AnchoredPrefixes {
    #[inline(always)]
    pub fn matches_utf8(&self, bytes: &[u8]) -> bool {
        if bytes.len() < self.min_len as usize {
            return false;
        }
        for item in &self.items[..self.count as usize] {
            let len = item.len as usize;
            if bytes.len() >= len {
                let mut ok = true;
                for i in 0..len {
                    if (bytes[i] | item.folds[i]) != item.bytes[i] {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    return true;
                }
            }
        }
        false
    }

    #[inline(always)]
    pub fn matches_utf16(&self, units: &[[u8; 2]]) -> bool {
        if units.len() < self.min_len as usize {
            return false;
        }
        for item in &self.items[..self.count as usize] {
            let len = item.len as usize;
            if units.len() >= len {
                let mut ok = true;
                for i in 0..len {
                    let u = units[i];
                    if u[1] != 0 || (u[0] | item.folds[i]) != item.bytes[i] {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    return true;
                }
            }
        }
        false
    }
}

/// End-anchored exact ASCII literal suffix (e.g. `final$` or `final\z`).
#[derive(Copy, Clone)]
pub struct AnchoredSuffix {
    pub bytes: [u8; 32],
    pub folds: [u8; 32],
    pub len: u8,
    /// True for `\z` (`Assert::End`), false for non-multiline `$`/`\Z` where a trailing line
    /// terminator falls back to the automaton for exact Java semantics.
    pub is_strict_end: bool,
}

impl AnchoredSuffix {
    /// Returns `Some(true)` on a direct match, `Some(false)` on a direct mismatch, or `None` when
    /// a trailing line terminator / non-ASCII byte requires full automaton verification.
    #[inline(always)]
    pub fn test_utf8(&self, bytes: &[u8]) -> Option<bool> {
        if !self.is_strict_end {
            if let Some(&last) = bytes.last() {
                if last == b'\n' || last == b'\r' || last >= 0x80 {
                    return None;
                }
            }
        }
        let len = self.len as usize;
        if bytes.len() < len {
            return Some(false);
        }
        let start = bytes.len() - len;
        for i in 0..len {
            if (bytes[start + i] | self.folds[i]) != self.bytes[i] {
                return Some(false);
            }
        }
        Some(true)
    }

    /// Returns `Some(true)` on a direct match, `Some(false)` on a direct mismatch, or `None` when
    /// a trailing Java line terminator requires full automaton verification.
    #[inline(always)]
    pub fn test_utf16(&self, units: &[[u8; 2]]) -> Option<bool> {
        if !self.is_strict_end {
            if let Some(&last) = units.last() {
                let code = u16::from_le_bytes(last);
                if matches!(code, 0x0A | 0x0D | 0x85 | 0x2028 | 0x2029) {
                    return None;
                }
            }
        }
        let len = self.len as usize;
        if units.len() < len {
            return Some(false);
        }
        let start = units.len() - len;
        for i in 0..len {
            let u = units[start + i];
            if u[1] != 0 || (u[0] | self.folds[i]) != self.bytes[i] {
                return Some(false);
            }
        }
        Some(true)
    }
}

/// Batch-buffer prefilter strategy for regular expression predicates.
pub enum RegexPrefilter<'a, E: SearchEncoding> {
    /// Single required literal substring (`Needle<E>`).
    Single(&'a SearchNeedle<E>),
    /// Multi-needle Teddy prefilter for top-level alternations (`a|b|c`) over UTF-8.
    Multi {
        prefilter: &'a MultiPrefilter,
        min_len: usize,
        is_exact: bool,
    },
    /// Required consecutive ASCII character-class run (e.g. `[0-9]{6}`) over UTF-8 or UTF-16.
    ClassRun {
        set: &'a RegexByteSet,
        min_run: usize,
        is_exact: bool,
    },
    /// Start-anchored ASCII literal prefix set (e.g. `^https`, `^https?://www`).
    AnchoredPrefixes(&'a AnchoredPrefixes),
    /// End-anchored ASCII literal suffix (e.g. `final$`).
    AnchoredSuffix(&'a AnchoredSuffix),
}

impl<E: SearchEncoding> Clone for RegexPrefilter<'_, E> {
    #[inline(always)]
    fn clone(&self) -> Self {
        *self
    }
}

impl<E: SearchEncoding> Copy for RegexPrefilter<'_, E> {}

/// Evaluates a regex predicate directly against column `desc`, optionally pre-filtering batches
/// with a single contiguous SIMD scan for `required` over `VARCHAR`, `STRING`, and contiguous
/// `VARCHAR_SLICE` data buffers, and caching evaluated dictionary codes per `dict_id` in `cache`
/// for [`layout::DICT`] columns.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_regex_matches_cached<E: SearchEncoding, const NEGATED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    required: Option<&SearchNeedle<E>>,
    cache: Option<&mut DictRegexCache>,
    out: &mut Vector,
    verify: impl FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
    on_out_of_steps: impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        load_regex_matches_prefiltered::<E, NEGATED>(
            desc,
            column,
            cx,
            required.map(RegexPrefilter::Single),
            cache,
            out,
            verify,
            on_out_of_steps,
        )
    }
}

/// As [`load_regex_matches_cached`], accepting a generalized [`RegexPrefilter`] (single literal,
/// multi-needle Teddy alternation, or character-class run).
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
pub unsafe fn load_regex_matches_prefiltered<E: SearchEncoding, const NEGATED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &mut Cx,
    prefilter: Option<RegexPrefilter<'_, E>>,
    cache: Option<&mut DictRegexCache>,
    out: &mut Vector,
    mut verify: impl FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
    on_out_of_steps: impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let miss_val = NEGATED as u8;
    let hit_val = (!NEGATED) as u8;
    if desc.layout == layout::ABSENT {
        out.set_scalar(miss_val)?;
        // SAFETY: forwarded to the caller.
        return unsafe { fail_column_errors(desc, column, cx) };
    }
    if desc.ty != E::TYPE.code() {
        return Err(another_type(desc, column, E::TYPE));
    }
    // SAFETY: forwarded to the caller.
    unsafe {
        match (E::TYPE.tag(), desc.layout) {
            (tag::VARCHAR, layout::VARCHAR) => {
                let (entries, mapping) = entries_of::<VarcharEntries>(desc, column, cx)?;
                if desc.error_count > 0 {
                    fail_errors(desc, column, cx)?;
                }
                regex_over_varchar::<E, NEGATED, _>(
                    desc,
                    column,
                    entries,
                    &mapping,
                    cx,
                    prefilter,
                    out,
                    miss_val,
                    hit_val,
                    &mut verify,
                    &on_out_of_steps,
                )?;
            }
            (tag::VARCHAR, layout::VARCHAR_SLICE) => {
                let (entries, mapping) = entries_of::<SliceEntries>(desc, column, cx)?;
                if desc.error_count > 0 {
                    fail_errors(desc, column, cx)?;
                }
                regex_over_slice::<E, NEGATED, _>(
                    desc,
                    column,
                    entries,
                    &mapping,
                    cx,
                    prefilter,
                    out,
                    miss_val,
                    hit_val,
                    &mut verify,
                    &on_out_of_steps,
                )?;
            }
            (tag::VARCHAR, layout::DICT) => {
                let dict = DictInput::parse(desc, column, E::TYPE, cx.rows, cx.sel)?;
                if desc.error_count > 0 {
                    fail_errors(desc, column, cx)?;
                }
                regex_over_dict_slice::<E, NEGATED, _>(
                    desc,
                    column,
                    &dict,
                    cx,
                    prefilter,
                    cache,
                    out,
                    miss_val,
                    hit_val,
                    &mut verify,
                    &on_out_of_steps,
                )?;
            }
            (tag::STRING, layout::STRING) => {
                let (entries, mapping) = entries_of::<StringEntries>(desc, column, cx)?;
                if desc.error_count > 0 {
                    fail_errors(desc, column, cx)?;
                }
                regex_over_string::<E, NEGATED>(
                    desc,
                    column,
                    entries,
                    &mapping,
                    cx,
                    prefilter,
                    out,
                    miss_val,
                    hit_val,
                    &mut verify,
                    &on_out_of_steps,
                )?;
            }
            _ => return Err(another_layout(desc, column, E::TYPE)),
        }
    }
    Ok(())
}

/// The address of the values of the `rows` rows of a column that [`lend`] can lend, and how many
/// there are: 1 for a constant column.
#[inline(always)]
fn run_of(desc: &ColumnDesc, ty: SqlType, width: usize, rows: usize) -> Option<(*const u8, usize)> {
    if desc.layout != layout::FIXED
        || desc.ty != ty.code()
        || ty.is_variable()
        || desc.index != 0
        || !(0..=1).contains(&desc.identity_step)
        || desc.identity_start < 0
        || desc.data == 0
    {
        return None;
    }
    let rows = if desc.identity_step == 0 { 1 } else { rows };
    let width_u64 = width as u64;
    let from = (desc.identity_start as u64).checked_mul(width_u64)?;
    let bytes = u64::try_from(rows).ok()?.checked_mul(width_u64)?;
    if bytes > isize::MAX as u64 {
        return None;
    }
    let end = from.checked_add(bytes)?;
    let ptr = desc.data.checked_add(from)?;
    ptr.checked_add(bytes)?;
    let is_run = end <= desc.data_size && ptr.is_multiple_of(width.min(8) as u64);
    is_run.then_some((ptr as *const u8, rows))
}

/// The address of the compact 64-bit decimal values of the `rows` rows of a [`layout::COMPACT`]
/// column that [`lend`] can lend, and how many there are: 1 for a constant column.
#[inline(always)]
fn run_of_compact(desc: &ColumnDesc, ty: SqlType, rows: usize) -> Option<(*const u8, usize)> {
    if desc.layout != layout::COMPACT
        || desc.ty != ty.code()
        || !matches!(ty.tag(), tag::DECIMAL128 | tag::DECIMAL256)
        || desc.index != 0
        || !(0..=1).contains(&desc.identity_step)
        || desc.identity_start < 0
        || desc.data == 0
    {
        return None;
    }
    let width = size_of::<i64>();
    let width_u64 = width as u64;
    let rows = if desc.identity_step == 0 { 1 } else { rows };
    let from = (desc.identity_start as u64).checked_mul(width_u64)?;
    let bytes = u64::try_from(rows).ok()?.checked_mul(width_u64)?;
    if bytes > isize::MAX as u64 {
        return None;
    }
    let end = from.checked_add(bytes)?;
    let ptr = desc.data.checked_add(from)?;
    ptr.checked_add(bytes)?;
    let is_run = end <= desc.data_size && ptr.is_multiple_of(width_u64);
    is_run.then_some((ptr as *const u8, rows))
}

/// Reads a column of any layout and mapping into `out`, see [`load`], but for the
/// errors of its cells.
///
/// # Safety
/// As for [`load`].
#[inline(never)]
unsafe fn read_values(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    let ty = cx.ty;
    if desc.layout == layout::ABSENT {
        let null = null_of(ty)?;
        let width = out.width();
        return out.set_scalar_bytes(&null[..width]);
    }
    if desc.ty != ty.code() {
        return Err(another_type(desc, column, ty));
    }
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match (ty.tag(), desc.layout) {
            (_, layout::FIXED) if !ty.is_variable() => {
                out.clear_compact();
                read_fixed(desc, column, cx, out)
            }
            (tag::DECIMAL128 | tag::DECIMAL256, layout::COMPACT) => {
                if out.is_compactable() {
                    out.force_compact();
                    read_fixed(desc, column, cx, out)
                } else {
                    out.clear_compact();
                    read_compact_widened(desc, column, cx, out)
                }
            }
            (tag::LONG, layout::ROW_ID) => read_row_ids(desc, column, cx, out),
            (tag::VARCHAR, layout::VARCHAR) => read_views::<VarcharEntries>(desc, column, cx, out),
            (tag::VARCHAR, layout::VARCHAR_SLICE) => {
                read_views::<SliceEntries>(desc, column, cx, out)
            }
            (tag::VARCHAR, layout::DICT) => read_dict_views(desc, column, cx, out),
            (_, layout::DICT) if !ty.is_variable() && ty.tag() != tag::SYMBOL => {
                out.clear_compact();
                read_dict_fixed(desc, column, cx, out)
            }
            (tag::STRING, layout::STRING) => read_views::<StringEntries>(desc, column, cx, out),
            (tag::BINARY, layout::BINARY) => read_views::<BinaryEntries>(desc, column, cx, out),
            (tag::ARRAY, layout::ARRAY) => read_views::<ArrayEntries>(desc, column, cx, out),
            _ => Err(another_layout(desc, column, ty)),
        }
    }
}

#[cold]
fn another_type(desc: &ColumnDesc, column: u32, ty: SqlType) -> KernelError {
    KernelError::invalid(format!(
        "column {column} is a {}, the program reads a {ty}",
        SqlType::of(desc.ty)
    ))
}

#[cold]
fn another_layout(desc: &ColumnDesc, column: u32, ty: SqlType) -> KernelError {
    KernelError::invalid(format!(
        "column {column} of {ty} has layout {}, which holds no {ty}",
        desc.layout
    ))
}

/// Fails the selected rows that read a cell of `desc` with an error. A column
/// the batch does not have holds none.
///
/// # Safety
/// As for [`load`], which read the column.
#[cold]
unsafe fn fail_errors(desc: &ColumnDesc, column: u32, cx: &mut Cx) -> KernelResult<()> {
    if desc.layout == layout::ABSENT {
        return Ok(());
    }
    check_address::<CellError>(desc.errors, desc.error_count, column, "errors")?;
    // SAFETY: the column has `error_count` errors, which last as long as it does.
    let errors = unsafe {
        slice::from_raw_parts(desc.errors as *const CellError, desc.error_count as usize)
    };
    // SAFETY: forwarded to the caller; the read checked that the column holds the
    // rows.
    let mapping =
        unsafe { Mapping::of_with_tier(desc, column, u64::MAX, cx.rows, cx.sel, cx.tier) }?;
    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        let physical = mapping.physical(row);
        if let Ok(at) = errors.binary_search_by_key(&(physical as u32), |error| error.row) {
            failures.repeat(row, errors[at])?;
        }
        Ok(())
    })
}

/// The physical row each row of the batch reads. Every physical row a
/// selected row reads lies in the column.
pub(crate) enum Mapping<'a> {
    /// The batch has no rows.
    Empty,
    /// Every row reads one physical row: the column is constant.
    Shared(usize),
    /// Row `r` reads `start + step * r`.
    Run { start: i64, step: i64 },
    /// Row `r` reads the entry `r` of the index.
    Index(&'a [i32]),
}

impl<'a> Mapping<'a> {
    /// The mapping of `desc` for the rows `sel` of a batch of `rows` rows,
    /// checked against the `physical_rows` rows its column holds.
    ///
    /// # Safety
    /// As for [`load`].
    unsafe fn of(
        desc: &ColumnDesc,
        column: u32,
        physical_rows: u64,
        rows: usize,
        sel: Sel,
    ) -> KernelResult<Mapping<'a>> {
        // SAFETY: forwarded to the caller.
        unsafe { Self::of_with_tier(desc, column, physical_rows, rows, sel, Tier::detect()) }
    }

    /// As [`Mapping::of`], validating selection index bounds on `tier` and reusing the per-batch
    /// index-max cache when active.
    ///
    /// # Safety
    /// As for [`load`].
    unsafe fn of_with_tier(
        desc: &ColumnDesc,
        column: u32,
        physical_rows: u64,
        rows: usize,
        sel: Sel,
        tier: Tier,
    ) -> KernelResult<Mapping<'a>> {
        let check = |physical: i64| -> KernelResult<usize> {
            if physical >= 0 && (physical as u64) < physical_rows {
                Ok(physical as usize)
            } else {
                Err(KernelError::invalid(format!(
                    "column {column} has no physical row {physical} [rows={physical_rows}]"
                )))
            }
        };
        if rows == 0 {
            return Ok(Mapping::Empty);
        }
        if desc.index != 0 {
            check_address::<i32>(desc.index, rows as u64, column, "index")?;
            check_selection(column, sel, rows)?;
            // SAFETY: Java's index holds an int for every row of the batch.
            let index = unsafe { slice::from_raw_parts(desc.index as *const i32, rows) };
            // the rows of a batch are checked together via SIMD max (cached across columns of the batch),
            // and one by one only to find a wrong one
            let last = index_max_u32(index, tier);
            if last as u64 >= physical_rows.min(1 << 31) {
                sel.try_for_each(|row| {
                    let &physical = index.get(row).ok_or_else(|| {
                        KernelError::invalid(format!(
                            "column {column} selection row {row} exceeds batch rows {rows}"
                        ))
                    })?;
                    check(physical as i64).map(|_| ())
                })?;
            }
            return Ok(Mapping::Index(index));
        }
        let (start, step) = (desc.identity_start as i64, desc.identity_step as i64);
        let first = check(start)?;
        if step == 0 {
            return Ok(Mapping::Shared(first));
        }
        let last_row = i64::try_from(rows - 1).map_err(|_| {
            KernelError::invalid(format!(
                "column {column} batch rows {rows} exceeds i64 range"
            ))
        })?;
        let end = step
            .checked_mul(last_row)
            .and_then(|delta| start.checked_add(delta))
            .ok_or_else(|| {
                KernelError::invalid(format!(
                    "column {column} row mapping overflows [start={start}, step={step}, rows={rows}]"
                ))
            })?;
        check(end)?;
        Ok(Mapping::Run { start, step })
    }

    /// The mapping of `desc` for `rows` rows of a column with memory at `memory`.
    ///
    /// # Safety
    /// As for [`load_placed`].
    unsafe fn placed(
        desc: &ColumnDesc,
        column: u32,
        memory: u64,
        physical_rows: u64,
        rows: usize,
    ) -> KernelResult<Mapping<'a>> {
        if rows == 0 {
            return Ok(Mapping::Empty);
        }
        if memory == 0 {
            return Err(KernelError::invalid(format!("column {column} has no data")));
        }
        // SAFETY: forwarded to the caller.
        unsafe { Self::of(desc, column, physical_rows, rows, Sel::All(rows)) }
    }

    /// The physical row that `row`, a selected row, reads.
    #[inline(always)]
    pub(crate) fn physical(&self, row: usize) -> usize {
        match self {
            Mapping::Empty => 0,
            Mapping::Shared(physical) => *physical,
            Mapping::Run { start, step } => (start + step * row as i64) as usize,
            Mapping::Index(index) => index.get(row).map_or(0, |&physical| physical as usize),
        }
    }

    /// The physical rows that the [`LANES`] rows from `row` on read.
    #[inline(always)]
    fn lanes(&self, row: usize) -> [usize; LANES] {
        let mut out = [0; LANES];
        for (lane, out) in out.iter_mut().enumerate() {
            *out = self.physical(row + lane);
        }
        out
    }
}

/// Checks that the selected rows are among the `rows` rows of a batch.
fn check_selection(column: u32, sel: Sel, rows: usize) -> KernelResult<()> {
    let Sel::Rows(selected) = sel else {
        return Ok(());
    };
    // no row is larger than the bits of all rows together, which take one instruction for a vector
    // of rows on every CPU
    let bits = selected.iter().fold(0, |bits, &row| bits | row);
    if (bits as usize) < rows
        || (selected.iter().fold(0, |last, &row| row.max(last)) as usize) < rows
    {
        return Ok(());
    }
    match selected.iter().find(|&&row| row as usize >= rows) {
        Some(bad) => Err(KernelError::invalid(format!(
            "column {column} selection row {bad} exceeds batch rows {rows}"
        ))),
        None => Ok(()),
    }
}

/// Reads a fixed-width column that [`lend`] does not lend.
///
/// # Safety
/// As for [`load`].
unsafe fn read_fixed(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    let &Cx { rows, sel, tier, .. } = cx;
    let width = out.width();
    if desc.data_size > 0 {
        check_address::<u8>(desc.data, desc.data_size, column, "data")?;
    }
    let physical_rows = desc.data_size / width as u64;
    let data = desc.data as *const u8;
    // SAFETY: forwarded to the caller.
    let mapping = unsafe { Mapping::of_with_tier(desc, column, physical_rows, rows, sel, tier) }?;
    match mapping {
        Mapping::Empty => {
            // SAFETY: an empty vector reads nothing.
            unsafe {
                if out.is_compact() {
                    out.borrow_compact(data, 0, false);
                } else {
                    out.borrow(data, 0, false);
                }
            }
            Ok(())
        }
        Mapping::Shared(row) => {
            // SAFETY: the physical row is in the column's data.
            let value = unsafe { slice::from_raw_parts(data.add(row * width), width) };
            out.set_scalar_bytes(value)
        }
        Mapping::Run { start, step: 1 } if let Sel::All(count) = sel => {
            let bytes = out.dense_bytes(count)?;
            // SAFETY: `Mapping::of` proved `start >= 0` and `start + count <= physical_rows`,
            // and `bytes` is a newly-selected disjoint buffer of `count * width` bytes.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    data.add((start as usize) * width),
                    bytes.as_mut_ptr(),
                    count * width,
                );
            }
            Ok(())
        }
        // SAFETY: the physical row of every selected row is in the column's
        // data, here and below.
        Mapping::Index(index) if let Sel::All(count) = sel => unsafe {
            if count == rows && width <= 8 && width.is_power_of_two() {
                if let Some(mask) = active_mask() {
                    if mask.index_ptr == desc.index
                        && mask.kept_rows == count
                        && mask.total_rows > 0
                        && mask.total_rows <= crate::kernel::BATCH_ROWS
                        && mask.kept_rows * 10 >= mask.total_rows
                        && (mask.base_row as u64)
                            .checked_add(mask.total_rows as u64)
                            .is_some_and(|end| end <= physical_rows)
                    {
                        return compress_masked_fixed(out, width, data, mask, tier);
                    }
                }
            }
            gather_all(
                out,
                rows,
                index.get(..count).unwrap_or(index),
                width,
                data,
                desc.data_size,
                tier,
            )
        },
        Mapping::Index(index) if let Sel::Rows(selected) = sel => unsafe {
            gather_selected(out, selected, index, width, data, desc.data_size, tier)
        },
        _ => unsafe {
            gather(out, rows, sel, width, |row| {
                data.add(mapping.physical(row) * width)
            })
        },
    }
}

/// Widens a compact 64-bit decimal into the big-endian word layout of DECIMAL128.
#[inline(always)]
fn widen_decimal128(value: i64) -> [u64; 2] {
    if value == i64::MIN {
        [i64::MIN as u64, 0]
    } else {
        [(value >> 63) as u64, value as u64]
    }
}

/// Widens a compact 64-bit decimal into the big-endian word layout of DECIMAL256.
#[inline(always)]
fn widen_decimal256(value: i64) -> [u64; 4] {
    if value == i64::MIN {
        [i64::MIN as u64, 0, 0, 0]
    } else {
        let sign = (value >> 63) as u64;
        [sign, sign, sign, value as u64]
    }
}

/// Reads a [`layout::COMPACT`] DECIMAL128 or DECIMAL256 column into a wide vector using
/// branchless SIMD widening (`simd_eq(NULL)` + arithmetic sign-extend `val >> 63` + `select`).
///
/// # Safety
/// As for [`load`].
unsafe fn read_compact_widened(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    let &Cx { rows, sel, ty, tier, .. } = cx;
    if desc.data_size > 0 {
        check_address::<u8>(desc.data, desc.data_size, column, "data")?;
    }
    let physical_rows = desc.data_size / size_of::<i64>() as u64;
    let data = desc.data as *const i64;
    // SAFETY: forwarded to the caller.
    let mapping = unsafe { Mapping::of_with_tier(desc, column, physical_rows, rows, sel, tier) }?;
    // SAFETY: the mapping checked every selected physical row lies in `data`.
    let read_i64 = |physical: usize| unsafe { data.add(physical).read_unaligned() };
    match mapping {
        Mapping::Empty => {
            // SAFETY: an empty vector reads nothing.
            unsafe { out.borrow(desc.data as *const u8, 0, false) };
            Ok(())
        }
        Mapping::Shared(row) => {
            let value = read_i64(row);
            match ty.tag() {
                tag::DECIMAL128 => out.set_scalar(widen_decimal128(value)),
                _ => out.set_scalar(widen_decimal256(value)),
            }
        }
        _ => match ty.tag() {
            tag::DECIMAL128 => {
                let target = out.dense::<[u64; 2]>(rows)?;
                dispatch(
                    tier,
                    WidenCompact128 { data, mapping: &mapping, sel, target },
                );
                Ok(())
            }
            _ => {
                let target = out.dense::<[u64; 4]>(rows)?;
                dispatch(
                    tier,
                    WidenCompact256 { data, mapping: &mapping, sel, target },
                );
                Ok(())
            }
        },
    }
}

/// Branchless SIMD widening of `LANES` compact `i64` decimals into big-endian `DECIMAL128` words.
#[inline(always)]
fn widen_decimal128_simd(v: V<i64>) -> [[u64; 2]; LANES] {
    let is_null = v.simd_eq(splat(i64::MIN));
    let sign = (v >> splat(63)).cast::<u64>();
    let hi = is_null.select(splat(i64::MIN as u64), sign);
    let lo = is_null.select(splat(0u64), v.cast::<u64>());
    let (a, b) = hi.interleave(lo);
    let a = a.to_array();
    let b = b.to_array();
    let mut out = [[0u64; 2]; LANES];
    let half = LANES / 2;
    for i in 0..half {
        out[i] = [a[2 * i], a[2 * i + 1]];
        out[half + i] = [b[2 * i], b[2 * i + 1]];
    }
    out
}

/// Branchless SIMD widening of `LANES` compact `i64` decimals into big-endian `DECIMAL256` words.
#[inline(always)]
fn widen_decimal256_simd(v: V<i64>) -> [[u64; 4]; LANES] {
    let is_null = v.simd_eq(splat(i64::MIN));
    let sign = (v >> splat(63)).cast::<u64>();
    let w0 = is_null.select(splat(i64::MIN as u64), sign).to_array();
    let w12 = is_null.select(splat(0u64), sign).to_array();
    let w3 = is_null.select(splat(0u64), v.cast::<u64>()).to_array();
    array::from_fn(|i| [w0[i], w12[i], w12[i], w3[i]])
}

struct WidenCompact128<'a, 'b> {
    data: *const i64,
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    target: &'a mut [[u64; 2]],
}

impl SimdTask for WidenCompact128<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { data, mapping, sel, target } = self;
        match (sel, mapping) {
            (Sel::All(_), &Mapping::Run { start, step: 1 }) => {
                // SAFETY: `Mapping::of` validated `[start..start + target.len())` lies in `data`.
                let src = unsafe { data.add(start as usize) };
                let (chunks, tail) = target.as_chunks_mut::<LANES>();
                for (i, dst) in chunks.iter_mut().enumerate() {
                    // SAFETY: `i * LANES + LANES <= target.len()`.
                    let v = V::from_array(unsafe {
                        (src.add(i * LANES) as *const [i64; LANES]).read_unaligned()
                    });
                    *dst = widen_decimal128_simd(v);
                }
                let base = chunks.len() * LANES;
                for (i, dst) in tail.iter_mut().enumerate() {
                    // SAFETY: `base + i < target.len()`.
                    *dst = widen_decimal128(unsafe { src.add(base + i).read_unaligned() });
                }
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (chunks, tail) = target.as_chunks_mut::<LANES>();
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                for (dst, idx) in chunks.iter_mut().zip(idx_chunks) {
                    let mut vals = [0i64; LANES];
                    for lane in 0..LANES {
                        // SAFETY: `Mapping::of` validated every index lies in `data`.
                        vals[lane] = unsafe { data.add(idx[lane] as usize).read_unaligned() };
                    }
                    *dst = widen_decimal128_simd(V::from_array(vals));
                }
                for (dst, &idx) in tail.iter_mut().zip(idx_tail) {
                    // SAFETY: `Mapping::of` validated every index lies in `data`.
                    *dst = widen_decimal128(unsafe { data.add(idx as usize).read_unaligned() });
                }
            }
            _ => {
                sel.for_each(|row| {
                    // SAFETY: `Mapping::of` validated every selected physical row lies in `data`.
                    target[row] = widen_decimal128(unsafe {
                        data.add(mapping.physical(row)).read_unaligned()
                    });
                });
            }
        }
    }
}

struct WidenCompact256<'a, 'b> {
    data: *const i64,
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    target: &'a mut [[u64; 4]],
}

impl SimdTask for WidenCompact256<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { data, mapping, sel, target } = self;
        match (sel, mapping) {
            (Sel::All(_), &Mapping::Run { start, step: 1 }) => {
                // SAFETY: `Mapping::of` validated `[start..start + target.len())` lies in `data`.
                let src = unsafe { data.add(start as usize) };
                let (chunks, tail) = target.as_chunks_mut::<LANES>();
                for (i, dst) in chunks.iter_mut().enumerate() {
                    // SAFETY: `i * LANES + LANES <= target.len()`.
                    let v = V::from_array(unsafe {
                        (src.add(i * LANES) as *const [i64; LANES]).read_unaligned()
                    });
                    *dst = widen_decimal256_simd(v);
                }
                let base = chunks.len() * LANES;
                for (i, dst) in tail.iter_mut().enumerate() {
                    // SAFETY: `base + i < target.len()`.
                    *dst = widen_decimal256(unsafe { src.add(base + i).read_unaligned() });
                }
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (chunks, tail) = target.as_chunks_mut::<LANES>();
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                for (dst, idx) in chunks.iter_mut().zip(idx_chunks) {
                    let mut vals = [0i64; LANES];
                    for lane in 0..LANES {
                        // SAFETY: `Mapping::of` validated every index lies in `data`.
                        vals[lane] = unsafe { data.add(idx[lane] as usize).read_unaligned() };
                    }
                    *dst = widen_decimal256_simd(V::from_array(vals));
                }
                for (dst, &idx) in tail.iter_mut().zip(idx_tail) {
                    // SAFETY: `Mapping::of` validated every index lies in `data`.
                    *dst = widen_decimal256(unsafe { data.add(idx as usize).read_unaligned() });
                }
            }
            _ => {
                sel.for_each(|row| {
                    // SAFETY: `Mapping::of` validated every selected physical row lies in `data`.
                    target[row] = widen_decimal256(unsafe {
                        data.add(mapping.physical(row)).read_unaligned()
                    });
                });
            }
        }
    }
}

/// Reads the numbers of rows, see [`layout::ROW_ID`].
///
/// # Safety
/// As for [`load`].
unsafe fn read_row_ids(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe { write_row_ids(desc, column, cx.sel, cx.tier, out.dense(cx.rows)?) }
}

/// Writes the numbers that the first rows of a column of layout [`layout::ROW_ID`] have to `ids`.
///
/// # Safety
/// As for [`load`].
pub unsafe fn load_row_ids(
    desc: &ColumnDesc,
    column: u32,
    tier: Tier,
    ids: &mut [u64],
) -> KernelResult<()> {
    if desc.layout != layout::ROW_ID {
        return Err(KernelError::invalid(format!(
            "column {column} has layout {}, which holds no numbers of rows",
            desc.layout
        )));
    }
    // SAFETY: forwarded to the caller.
    unsafe { write_row_ids(desc, column, Sel::All(ids.len()), tier, ids) }
}

/// # Safety
/// As for [`load`].
unsafe fn write_row_ids(
    desc: &ColumnDesc,
    column: u32,
    sel: Sel,
    tier: Tier,
    ids: &mut [u64],
) -> KernelResult<()> {
    let physical_rows = match desc.data {
        // a mapping can name any row that an int can
        0 => 1 << 31,
        _ => desc.data_size / size_of::<u64>() as u64,
    };
    // SAFETY: forwarded to the caller.
    let mapping =
        unsafe { Mapping::of_with_tier(desc, column, physical_rows, ids.len(), sel, tier) }?;
    let first = desc.aux;
    match desc.data {
        0 => dispatch(tier, RowIds { mapping, first, ids }),
        data => {
            let held = data as *const u64;
            dispatch(tier, HeldRowIds { mapping, held, first, sel, ids });
        }
    }
    Ok(())
}

/// Writes the number at `held` of the physical row of each selected row, plus `first`. The rows
/// that `mapping` gives them lie there.
struct HeldRowIds<'a, 'b> {
    mapping: Mapping<'b>,
    held: *const u64,
    first: u64,
    sel: Sel<'b>,
    ids: &'a mut [u64],
}

impl SimdTask for HeldRowIds<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { mapping, held, first, sel, ids } = self;
        // SAFETY: the mapping's rows lie in the column; the read tolerates any alignment.
        let id = |row: usize| unsafe { held.add(row).read_unaligned() }.wrapping_add(first);
        match (mapping, sel) {
            (Mapping::Run { start, step: 1 }, _) => {
                for (row, to) in ids.iter_mut().enumerate() {
                    *to = id(start as usize + row);
                }
            }
            (Mapping::Index(index), Sel::All(_)) => {
                for (to, &row) in ids.iter_mut().zip(index) {
                    *to = id(row as usize);
                }
            }
            (mapping, sel) => sel.for_each(|row| ids[row] = id(mapping.physical(row))),
        }
    }
}

/// Adds `first` to the physical row of each row.
struct RowIds<'a, 'b> {
    mapping: Mapping<'b>,
    first: u64,
    ids: &'a mut [u64],
}

impl SimdTask for RowIds<'_, '_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _: S) {
        let Self { mapping, first, ids } = self;
        let (start, step) = match mapping {
            Mapping::Empty => return,
            Mapping::Shared(row) => (row as u64, 0),
            Mapping::Run { start, step } => (start as u64, step as u64),
            Mapping::Index(index) => {
                for (id, &row) in ids.iter_mut().zip(index) {
                    *id = first.wrapping_add(row as i64 as u64);
                }
                return;
            }
        };
        let first = first.wrapping_add(start);
        // left to itself, the compiler multiplies in each row
        let row_of = |lane| first.wrapping_add(step.wrapping_mul(lane as u64));
        let mut next = V::from_array(array::from_fn(row_of));
        let (chunks, rest) = ids.as_chunks_mut();
        for ids in chunks {
            *ids = next.to_array();
            next += splat(step.wrapping_mul(LANES as u64));
        }
        for (id, next) in rest.iter_mut().zip(next.to_array()) {
            *id = next;
        }
    }
}

/// How a layout of values that vary in size finds a value: the entries of its
/// auxiliary memory, one per physical row, and the data they point into.
trait Entries: Copy {
    /// The size of an entry.
    const SIZE: usize;

    /// The entries of a page, whose sizes the reads check.
    fn of(page: Page) -> Self;

    /// The value of the physical row `row`, or `None` when its entry points
    /// outside the column.
    ///
    /// # Safety
    /// The entries hold the row, and as for [`load`].
    unsafe fn view(self, row: usize) -> Option<View>;

    /// Whether the value of the physical row `row` is NULL, or `None` when its entry points
    /// outside the column.
    ///
    /// # Safety
    /// As for [`Entries::view`].
    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: forwarded to the caller.
        unsafe { self.view(row) }.map(|view| view.is_null())
    }

    /// The values of the physical rows `rows`, or `None` when an entry of
    /// theirs points outside the column.
    ///
    /// # Safety
    /// As for [`Entries::view`].
    #[inline(always)]
    unsafe fn views(self, rows: &[usize; LANES]) -> Option<[View; LANES]> {
        let mut out = [View::NULL; LANES];
        for (lane, out) in out.iter_mut().enumerate() {
            // SAFETY: forwarded to the caller.
            *out = unsafe { self.view(rows[lane]) }?;
        }
        Some(out)
    }
}

/// Reads a column of values that vary in size as views into it.
///
/// # Safety
/// As for [`load`].
unsafe fn read_views<E: Entries>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<E>(desc, column, cx) }?;
    let read = |physical: usize| {
        // SAFETY: the mapping's rows lie in the column; the rest is forwarded
        // to the caller.
        unsafe { entries.view(physical) }.ok_or_else(|| outside(desc, column, physical))
    };
    if let Mapping::Shared(physical) = mapping {
        return out.set_scalar(read(physical)?);
    }
    let views = out.dense::<View>(cx.rows)?;
    let task = ReadViews { entries, mapping: &mapping, sel: cx.sel, views };
    if !dispatch(cx.tier, task) {
        // an entry is malformed: find it
        cx.sel
            .try_for_each(|row| read(mapping.physical(row)).map(|_| ()))?;
    }
    Ok(())
}

/// [`load_nulls`] for a column that the batch has, but for the errors of its cells.
///
/// # Safety
/// As for [`load`].
unsafe fn read_nulls<E: Entries>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<E>(desc, column, cx) }?;
    let is_null = |physical: usize| {
        // SAFETY: the mapping's rows lie in the column; the rest is forwarded
        // to the caller.
        unsafe { entries.is_null(physical) }.ok_or_else(|| outside(desc, column, physical))
    };
    if let Mapping::Shared(physical) = mapping {
        return out.set_scalar(-(is_null(physical)? as i8));
    }
    let nulls = out.dense::<i8>(cx.rows)?;
    let task = ReadNulls { entries, mapping: &mapping, sel: cx.sel, nulls };
    if !dispatch(cx.tier, task) {
        // an entry is malformed: find it
        cx.sel
            .try_for_each(|row| is_null(mapping.physical(row)).map(|_| ()))?;
    }
    Ok(())
}

/// The entries of a column, and the ones of them that the rows of a batch read.
///
/// # Safety
/// As for [`load`].
unsafe fn entries_of<'a, E: Entries>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
) -> KernelResult<(E, Mapping<'a>)> {
    let physical_rows = desc.aux_size / E::SIZE as u64;
    if physical_rows > 0 && desc.aux == 0 {
        return Err(KernelError::invalid(format!(
            "column {column} has no entries"
        )));
    }
    // SAFETY: forwarded to the caller.
    let mapping =
        unsafe { Mapping::of_with_tier(desc, column, physical_rows, cx.rows, cx.sel, cx.tier) }?;
    let entries = E::of(Page {
        data: Data { address: desc.data, size: desc.data_size },
        aux: desc.aux,
        aux_size: desc.aux_size,
    });
    Ok((entries, mapping))
}

/// Writes whether the value of each selected row is NULL, and tells whether every entry
/// points into the column. Only [`read_nulls`] makes one, from a mapping whose rows lie in
/// the column.
struct ReadNulls<'a, 'b, E> {
    entries: E,
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    nulls: &'a mut [i8],
}

impl<E: Entries> SimdTask for ReadNulls<'_, '_, E> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { entries, mapping, sel, nulls } = self;
        let mut is_inside = true;
        let mut read = |null: &mut i8, physical: usize| {
            // SAFETY: the rows of the mapping lie in the column.
            let is_null = unsafe { entries.is_null(physical) };
            is_inside &= is_null.is_some();
            *null = -(is_null.unwrap_or(true) as i8);
        };
        match (sel, mapping) {
            (Sel::All(_), &Mapping::Run { start, step: 1 }) => {
                for (row, null) in (start as usize..).zip(nulls) {
                    read(null, row);
                }
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                for (&row, null) in index.iter().zip(nulls) {
                    read(null, row as usize);
                }
            }
            _ => sel.for_each(|row| {
                if let Some(null) = nulls.get_mut(row) {
                    read(null, mapping.physical(row));
                }
            }),
        }
        is_inside
    }
}

/// Writes the value of each selected row, and tells whether every entry
/// points into the column. Only [`read_views`] makes one, from a mapping whose
/// rows lie in the column.
struct ReadViews<'a, 'b, E> {
    entries: E,
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    views: &'a mut [View],
}

impl<E: Entries> SimdTask for ReadViews<'_, '_, E> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { entries, mapping, sel, views } = self;
        match sel {
            Sel::All(_) => {
                let (chunks, tail) = views.as_chunks_mut::<LANES>();
                let whole = chunks.len() * LANES;
                for (chunk, out) in chunks.iter_mut().enumerate() {
                    // SAFETY: the rows of the mapping lie in the column.
                    match unsafe { entries.views(&mapping.lanes(chunk * LANES)) } {
                        Some(views) => *out = views,
                        None => return false,
                    }
                }
                tail.iter_mut()
                    .enumerate()
                    .all(|(lane, out)| read_one(entries, mapping, whole + lane, out))
            }
            Sel::Rows(rows) => rows.iter().all(|&row| {
                views
                    .get_mut(row as usize)
                    .is_none_or(|out| read_one(entries, mapping, row as usize, out))
            }),
        }
    }
}

/// The step of [`ReadViews`] for one row.
#[inline(always)]
fn read_one<E: Entries>(entries: E, mapping: &Mapping, row: usize, out: &mut View) -> bool {
    // SAFETY: the rows of the mapping lie in the column.
    match unsafe { entries.view(mapping.physical(row)) } {
        Some(view) => {
            *out = view;
            true
        }
        None => false,
    }
}

/// What the first word that stores a value tells about one text.
#[derive(Copy, Clone)]
struct Needle {
    /// The bits of the word that the text decides.
    mask: u64,
    /// Those bits of the text.
    bits: u64,
    /// Whether a value of these bits may be another text.
    is_open: bool,
}

/// The needle of a VARCHAR that is not ASCII, in either layout.
const NOT_ASCII_VARCHAR: Needle = Needle {
    mask: VARCHAR_ASCII | VARCHAR_NULL,
    bits: 0,
    is_open: true,
};

impl Needle {
    /// The needle of a NULL, which has the bits `flag` and is the only value that does.
    fn null(flag: u64) -> Self {
        Self { mask: flag, bits: flag, is_open: false }
    }
}

/// The entries of texts, whose first word tells most texts apart.
trait TextEntries: Entries {
    /// The first word of what stores the value of the physical row `row`, or `None` when its
    /// entry points outside the column.
    ///
    /// # Safety
    /// As for [`Entries::view`].
    unsafe fn word(self, row: usize) -> Option<u64>;

    /// What this word tells about the text of `bytes`, or about NULL.
    fn needle(bytes: Option<&[u8]>) -> Needle;

    /// What it tells about a text that is not ASCII: such a VARCHAR may be one of the
    /// [spellings](TextSet::of_spellings) of a STRING, and a STRING has one spelling.
    const NOT_ASCII: Needle = Needle { mask: 0, bits: 1, is_open: false };
}

/// The bits of the first `count` bytes of a word.
fn first_bytes(count: usize) -> u64 {
    u64::MAX
        .checked_shl(8 * count as u32)
        .map_or(u64::MAX, |rest| !rest)
}

/// The first bytes of a text as a word, zero-padded.
fn first_word(bytes: &[u8]) -> u64 {
    let mut word = [0; 8];
    for (to, &from) in word.iter_mut().zip(bytes) {
        *to = from;
    }
    u64::from_le_bytes(word)
}

/// What [`load_matches`] looks for, and where.
struct Matching<'a, E> {
    desc: &'a ColumnDesc,
    column: u32,
    set: &'a TextSet<E>,
    is_negated: bool,
}

impl<E: Encoding> Matching<'_, E> {
    /// Tests the rows of the column, which has the layout of `L`.
    ///
    /// # Safety
    /// As for [`load`], and the texts of `L` have the encoding `E`.
    unsafe fn run<L: TextEntries>(&self, cx: &Cx, out: &mut Vector) -> KernelResult<()> {
        let &Self { desc, column, set, is_negated } = self;
        if set.is_empty() {
            return out.set_scalar(is_negated as u8);
        }
        // SAFETY: forwarded to the caller.
        let (entries, mapping) = unsafe { entries_of::<L>(desc, column, cx) }?;
        // SAFETY: forwarded to the caller.
        unsafe { self.run_entries(cx, entries, &mapping, out) }
    }

    /// Tests the rows of a `VARCHAR` [`layout::DICT`] column against `set`, evaluating `0..dict_len`
    /// once per `dict_id` when `cache` is provided.
    ///
    /// # Safety
    /// As for [`load`].
    unsafe fn run_dict(
        &self,
        cx: &Cx,
        cache: Option<&mut DictBitCache>,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let &Self { desc, column, set, is_negated } = self;
        // Validate dictionary descriptor before returning early on an empty set.
        // SAFETY: forwarded to the caller.
        let dict = unsafe { DictInput::parse(desc, column, E::TYPE, cx.rows, cx.sel) }?;
        if set.is_empty() {
            return out.set_scalar(is_negated as u8);
        }
        if let Some(cache) = cache {
            let slices = SliceEntries { aux: dict.aux };
            let null_bit = set.has_null() != is_negated;
            let built = cache.ensure_ready(&dict, cx.sel.len(), null_bit, |code| {
                // SAFETY: `code < dict.dict_len`; lifetime forwarded to caller.
                let view = unsafe { slices.view(code as usize) }?;
                let matched = if !set.few().is_empty() {
                    // SAFETY: `view` is a valid UTF-8 `VARCHAR` view from `slices`.
                    unsafe { set.is_one_of_few(&view) }
                } else {
                    // SAFETY: as above.
                    unsafe { set.contains(&[view; LANES]) }.test(0)
                };
                Some(matched != is_negated)
            })?;
            if built {
                return cache.lookup(&dict, column, cx, out);
            }
        }
        let entries = DictSliceEntries::of_dict(&dict);
        // SAFETY: forwarded to the caller.
        unsafe { self.run_entries(cx, entries, &dict.mapping, out) }
    }

    /// Shared matching driver over pre-validated `entries` and `mapping`.
    ///
    /// # Safety
    /// As for [`Matching::run`].
    unsafe fn run_entries<L: TextEntries>(
        &self,
        cx: &Cx,
        entries: L,
        mapping: &Mapping,
        out: &mut Vector,
    ) -> KernelResult<()> {
        let &Self { desc, column, set, .. } = self;
        let is_inside = match set.few() {
            [] => self.test(
                cx,
                mapping,
                out,
                #[inline(always)]
                |rows| {
                    // SAFETY: the rows lie in the column; the rest is forwarded to the caller.
                    unsafe { entries.views(rows).map(|views| set.contains(&views)) }
                },
            ),
            // SAFETY: forwarded to the caller, here and below.
            [_] if !set.has_spellings() => unsafe {
                self.test_few::<L, 1>(cx, entries, mapping, out)
            },
            [_] | [_, _] => unsafe { self.test_few::<L, 2>(cx, entries, mapping, out) },
            _ => unsafe { self.test_few::<L, MAX_FEW>(cx, entries, mapping, out) },
        }?;
        if !is_inside {
            // an entry is malformed: find it
            cx.sel.try_for_each(|row| {
                let physical = mapping.physical(row);
                // SAFETY: as above.
                let view = unsafe { entries.view(physical) };
                view.map(|_| ())
                    .ok_or_else(|| outside(desc, column, physical))
            })?;
        }
        Ok(())
    }

    /// [`Matching::run`] for a set of at most `N` texts.
    ///
    /// # Safety
    /// As there.
    unsafe fn test_few<L: TextEntries, const N: usize>(
        &self,
        cx: &Cx,
        entries: L,
        mapping: &Mapping,
        out: &mut Vector,
    ) -> KernelResult<bool> {
        let set = self.set;
        let needles: [Needle; N] = array::from_fn(|at| {
            if at > 0 && set.has_spellings() {
                return L::NOT_ASCII;
            }
            // the last text takes the places that are left
            let text = set.few().get(at).or(set.few().last());
            L::needle(text.filter(|text| !text.is_null()).map(|text| {
                // SAFETY: the set owns its texts.
                E::bytes(unsafe { text.units::<E>() })
            }))
        });
        let is_open = needles.iter().any(|needle| needle.is_open);
        self.test(
            cx,
            mapping,
            out,
            #[inline(always)]
            |rows| {
                let mut words = [0; LANES];
                for (word, &row) in words.iter_mut().zip(rows) {
                    // SAFETY: the rows lie in the column; the rest is forwarded to the caller,
                    // here and below.
                    *word = unsafe { entries.word(row) }?;
                }
                let words = V::from_array(words);
                let mut found = Mask::<i64, LANES>::splat(false);
                let mut open = Mask::splat(false);
                for needle in needles {
                    let is_equal = (words & splat(needle.mask)).simd_eq(splat(needle.bits));
                    found |= is_equal;
                    open |= is_equal & Mask::splat(needle.is_open);
                }
                if !is_open || !open.any() {
                    return Some(found.cast());
                }
                let is_inside = Cell::new(true);
                let found = settle(
                    found.to_bitmask(),
                    open.to_bitmask(),
                    #[inline(always)]
                    |lane| {
                        // SAFETY: as above.
                        let view = unsafe { entries.view(rows[lane]) };
                        is_inside.set(is_inside.get() & view.is_some());
                        // SAFETY: the view points at the text of the row.
                        view.is_some_and(|view| unsafe { set.is_one_of_few(&view) })
                    },
                );
                is_inside.get().then(|| Mask::from_bitmask(found))
            },
        )
    }

    /// Writes what `matches` tells about the physical rows of the selected rows, and tells
    /// whether it knew all: it does not where an entry points outside the column.
    fn test<F>(
        &self,
        cx: &Cx,
        mapping: &Mapping,
        out: &mut Vector,
        matches: F,
    ) -> KernelResult<bool>
    where
        F: Fn(&[usize; LANES]) -> Option<Mask<i8, LANES>>,
    {
        let is_negated = self.is_negated;
        if let &Mapping::Shared(row) = mapping {
            let found = matches(&[row; LANES]);
            let is_match = found.is_some_and(|found| found.test(0));
            out.set_scalar((is_match != is_negated) as u8)?;
            return Ok(found.is_some());
        }
        let values = out.dense::<u8>(cx.rows)?;
        let is_negated = Mask::splat(is_negated);
        let task = ChunkedMap::new(
            mapping,
            cx.sel,
            #[inline(always)]
            |rows: &[usize; LANES]| {
                matches(rows).map(|found| boolean(found ^ is_negated).to_array())
            },
            values,
        );
        Ok(dispatch(cx.tier, task))
    }
}

/// Per-chunk step run by [`ChunkedMap`] inside the active SIMD tier.
trait ChunkStep<T> {
    fn step<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<[T; LANES]>;
}

impl<T, F: Fn(&[usize; LANES]) -> Option<[T; LANES]>> ChunkStep<T> for F {
    #[inline(always)]
    fn step<S: Simd>(&self, _: S, rows: &[usize; LANES]) -> Option<[T; LANES]> {
        self(rows)
    }
}

enum ChunkOut<'a, T> {
    Shared { row: usize, slot: &'a mut T },
    Dense(&'a mut [T]),
}

/// Runs a [`LANES`]-wide chunked mapping loop over `mapping` and `sel`, writing `[T; LANES]` per
/// step and returning `false` as soon as `step` encounters a malformed entry.
struct ChunkedMap<'a, 'b, T, F> {
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    step: F,
    out: ChunkOut<'a, T>,
}

impl<'a, 'b, T, F> ChunkedMap<'a, 'b, T, F> {
    #[inline(always)]
    fn new(mapping: &'a Mapping<'b>, sel: Sel<'a>, step: F, values: &'a mut [T]) -> Self {
        Self { mapping, sel, step, out: ChunkOut::Dense(values) }
    }

    #[inline(always)]
    fn shared(
        mapping: &'a Mapping<'b>,
        sel: Sel<'a>,
        step: F,
        row: usize,
        slot: &'a mut T,
    ) -> Self {
        Self {
            mapping,
            sel,
            step,
            out: ChunkOut::Shared { row, slot },
        }
    }
}

impl<T: Copy, F: ChunkStep<T>> SimdTask for ChunkedMap<'_, '_, T, F> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> bool {
        let Self { mapping, sel, step, out } = self;
        let ChunkOut::Dense(values) = out else {
            return simd.call(ChunkedMapRest { mapping, sel, step, out, dense_pos: 0 });
        };
        let (Sel::All(rows), Mapping::Run { start, step: 1 }) = (sel, mapping) else {
            return simd.call(ChunkedMapRest {
                mapping,
                sel,
                step,
                out: ChunkOut::Dense(values),
                dense_pos: 0,
            });
        };
        let start = *start;
        let chunks = values.as_chunks_mut::<LANES>().0;
        for (chunk, dst) in chunks.iter_mut().enumerate() {
            let base = start as usize + chunk * LANES;
            let physical = array::from_fn(|lane| base + lane);
            let Some(chunk_values) = step.step(simd, &physical) else {
                return false;
            };
            *dst = chunk_values;
        }
        let done = chunks.len() * LANES;
        if done >= rows {
            return true;
        }
        simd.call(ChunkedMapRest {
            mapping,
            sel,
            step,
            out: ChunkOut::Dense(values),
            dense_pos: done,
        })
    }
}

/// Out-of-line SIMD task for [`ChunkedMap`]'s non-contiguous, selected, shared, and tail paths.
/// Keeps the hot unit-stride loop free of slow-path live ranges and compiles one fallback per step.
struct ChunkedMapRest<'a, 'b, T, F> {
    mapping: &'a Mapping<'b>,
    sel: Sel<'a>,
    step: F,
    out: ChunkOut<'a, T>,
    dense_pos: usize,
}

impl<T: Copy, F: ChunkStep<T>> SimdTask for ChunkedMapRest<'_, '_, T, F> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> bool {
        let Self { mapping, sel, step, mut out, mut dense_pos } = self;
        let mut sel_pos = 0usize;
        loop {
            let mut physical;
            match (&out, sel) {
                (ChunkOut::Shared { row, .. }, _) => {
                    physical = [*row; LANES];
                }
                (ChunkOut::Dense(_), Sel::All(rows)) => {
                    if dense_pos >= rows {
                        return true;
                    }
                    let count = (rows - dense_pos).min(LANES);
                    if count == LANES {
                        physical = match mapping {
                            Mapping::Index(index) => array::from_fn(|lane| {
                                index.get(dense_pos + lane).map_or(0, |&row| row as usize)
                            }),
                            _ => mapping.lanes(dense_pos),
                        };
                    } else {
                        physical = [mapping.physical(dense_pos); LANES];
                        for (slot, row) in physical.iter_mut().zip(dense_pos..rows) {
                            *slot = mapping.physical(row);
                        }
                    }
                }
                (ChunkOut::Dense(_), Sel::Rows(rows)) => {
                    if sel_pos >= rows.len() {
                        return true;
                    }
                    let chunk = &rows[sel_pos..(sel_pos + LANES).min(rows.len())];
                    physical = [mapping.physical(chunk[0] as usize); LANES];
                    for (slot, &row) in physical.iter_mut().zip(chunk) {
                        *slot = mapping.physical(row as usize);
                    }
                }
            }
            let Some(chunk_values) = step.step(simd, &physical) else {
                return false;
            };
            match (&mut out, sel) {
                (ChunkOut::Shared { slot, .. }, _) => {
                    **slot = chunk_values[0];
                    return true;
                }
                (ChunkOut::Dense(values), Sel::All(rows)) => {
                    let count = (rows - dense_pos).min(LANES);
                    if count == LANES {
                        if let Some(dst) = values
                            .get_mut(dense_pos..dense_pos + LANES)
                            .and_then(|s| <&mut [T; LANES]>::try_from(s).ok())
                        {
                            *dst = chunk_values;
                        }
                    } else {
                        for (slot, val) in values
                            .get_mut(dense_pos..dense_pos + count)
                            .unwrap_or_default()
                            .iter_mut()
                            .zip(chunk_values)
                        {
                            *slot = val;
                        }
                    }
                    dense_pos += count;
                }
                (ChunkOut::Dense(values), Sel::Rows(rows)) => {
                    let chunk = &rows[sel_pos..(sel_pos + LANES).min(rows.len())];
                    for (&row, val) in chunk.iter().zip(chunk_values) {
                        if let Some(slot) = values.get_mut(row as usize) {
                            *slot = val;
                        }
                    }
                    sel_pos += chunk.len();
                }
            }
        }
    }
}

/// Output integer width for direct-column length readers (`INT` or `LONG`).
trait LengthOut: Lane {
    fn from_i32(values: V<i32>) -> V<Self>;
    fn from_i64(values: V<i64>) -> V<Self>;
    fn scalar_i64(value: i64) -> Self;
}

impl LengthOut for i32 {
    #[inline(always)]
    fn from_i32(values: V<i32>) -> V<Self> {
        values
    }

    #[inline(always)]
    fn from_i64(values: V<i64>) -> V<Self> {
        values.cast::<i32>()
    }

    #[inline(always)]
    fn scalar_i64(value: i64) -> Self {
        value as i32
    }
}

impl LengthOut for i64 {
    #[inline(always)]
    fn from_i32(values: V<i32>) -> V<Self> {
        values.cast::<i64>()
    }

    #[inline(always)]
    fn from_i64(values: V<i64>) -> V<Self> {
        values
    }

    #[inline(always)]
    fn scalar_i64(value: i64) -> Self {
        value
    }
}

/// Runs `measure` over `mapping`, handling scalar shared rows and reporting the first malformed row.
fn run_lengths<T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    mapping: &Mapping,
    out: &mut Vector,
    measure: impl Fn(&[usize; LANES]) -> Option<V<T>>,
    check_one: impl Fn(usize) -> Option<i64>,
) -> KernelResult<()> {
    if let &Mapping::Shared(physical) = mapping {
        let len = check_one(physical).ok_or_else(|| outside(desc, column, physical))?;
        return out.set_scalar(T::scalar_i64(len));
    }
    let values = out.dense::<T>(cx.rows)?;
    let task = ChunkedMap::new(
        mapping,
        cx.sel,
        #[inline(always)]
        |rows: &[usize; LANES]| measure(rows).map(V::to_array),
        values,
    );
    if !dispatch(cx.tier, task) {
        cx.sel.try_for_each(|row| {
            let physical = mapping.physical(row);
            check_one(physical)
                .map(|_| ())
                .ok_or_else(|| outside(desc, column, physical))
        })?;
    }
    Ok(())
}

/// Finalizes a `VARCHAR` or `VARCHAR_SLICE` length chunk, falling back to `count_lane` only for
/// non-ASCII non-empty lanes when counting UTF-8 characters (`CHARS == true`).
#[inline(always)]
fn finalize_varchar_lengths<const CHARS: bool, T: LengthOut>(
    first: V<u32>,
    is_null: Mask<i32, LANES>,
    size: V<u32>,
    count_lane: impl Fn(usize) -> Option<i32>,
) -> Option<V<T>> {
    let mut lens = is_null.select(splat(-1i32), size.cast::<i32>());
    if CHARS {
        let is_ascii = (first & splat(VARCHAR_ASCII as u32)).simd_ne(splat(0));
        let is_known = is_null | is_ascii | size.simd_eq(splat(0));
        if !is_known.all() {
            let mut arr = lens.to_array();
            let mut open = (!is_known).to_bitmask();
            while open != 0 {
                let lane = open.trailing_zeros() as usize;
                open &= open - 1;
                arr[lane] = count_lane(lane)?;
            }
            lens = V::from_array(arr);
        }
    }
    Some(T::from_i32(lens))
}

/// Mask covering the sign bits of the 7 inline bytes stored in `low` (bytes 1..8) of a native
/// `VARCHAR` aux entry.
const INLINE_LOW_HIGH_BITS: u64 = 0x8080_8080_8080_8000;
/// Mask covering the sign bits of the 2 inline bytes stored in `high` (bytes 0..2) of a native
/// `VARCHAR` aux entry.
const INLINE_HIGH_HIGH_BITS: u64 = 0x8080;

/// Reads lengths directly from a native `VARCHAR` column's aux entries.
/// Fast-path rows (NULL, empty, ASCII flag, inlined ASCII without flag, or `CHARS == false`)
/// skip out-of-line `data` buffer touches and scalar UTF-8 counting; see [`load_lengths_cached`].
///
/// # Safety
/// As for [`load`].
unsafe fn read_varchar_lengths<const CHARS: bool, T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<VarcharEntries>(desc, column, cx) }?;
    let one = |physical: usize| -> Option<i64> {
        if CHARS {
            // SAFETY: `mapping` guarantees `physical` lies in `entries`.
            let [low, high] =
                unsafe { read_at::<[u64; 2]>(entries.aux, physical * VarcharEntries::SIZE) };
            if low & VARCHAR_NULL != 0 {
                return Some(-1);
            }
            let is_inlined = low & VARCHAR_INLINED != 0;
            let size = if is_inlined {
                ((low >> 4) & 0xF) as u32
            } else {
                (low as u32) >> 4
            };
            if size == 0 || low & VARCHAR_ASCII != 0 {
                return Some(size as i64);
            }
            if is_inlined
                && size <= 9
                && ((low & INLINE_LOW_HIGH_BITS) | (high & INLINE_HIGH_HIGH_BITS)) == 0
            {
                return Some(size as i64);
            }
            // SAFETY: as above.
            let (bytes, _) = unsafe { entries.text(physical) }?;
            Some(count_chars(bytes) as i64)
        } else {
            // SAFETY: `mapping` guarantees `physical` lies in `entries`.
            let first = unsafe { read_at::<u32>(entries.aux, physical * VarcharEntries::SIZE) };
            if first & VARCHAR_NULL as u32 != 0 {
                return Some(-1);
            }
            let is_inlined = first & VARCHAR_INLINED as u32 != 0;
            let size = if is_inlined {
                (first >> 4) & 0xF
            } else {
                first >> 4
            };
            Some(size as i64)
        }
    };
    run_lengths(
        desc,
        column,
        cx,
        &mapping,
        out,
        #[inline(always)]
        |rows| {
            if CHARS {
                let mut raw_entries = [[0u64; 2]; LANES];
                for (entry, &row) in raw_entries.iter_mut().zip(rows) {
                    // SAFETY: `mapping` guarantees `row` lies in `entries`.
                    *entry =
                        unsafe { read_at::<[u64; 2]>(entries.aux, row * VarcharEntries::SIZE) };
                }
                let (a, b) = raw_entries.as_flattened().split_at(LANES);
                let (low, high) = V::from_slice(a).deinterleave(V::from_slice(b));
                let first = low.cast::<u32>();
                let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
                let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
                let raw = first >> splat(4);
                let size = is_inlined.select(raw & splat(0xF), raw);
                let high_bits =
                    (low & splat(INLINE_LOW_HIGH_BITS)) | (high & splat(INLINE_HIGH_HIGH_BITS));
                let is_inlined_ascii =
                    is_inlined & size.simd_le(splat(9)) & high_bits.simd_eq(splat(0)).cast::<i32>();
                let flags = first | is_inlined_ascii.select(splat(VARCHAR_ASCII as u32), splat(0));
                finalize_varchar_lengths::<CHARS, T>(
                    flags,
                    is_null,
                    size,
                    #[inline(always)]
                    |lane| {
                        // SAFETY: `mapping` guarantees `rows[lane]` lies in `entries`.
                        let (bytes, _) = unsafe { entries.text(rows[lane]) }?;
                        Some(count_chars(bytes) as i32)
                    },
                )
            } else {
                let mut firsts = [0u32; LANES];
                for (word, &row) in firsts.iter_mut().zip(rows) {
                    // SAFETY: `mapping` guarantees `row` lies in `entries`.
                    *word = unsafe { read_at::<u32>(entries.aux, row * VarcharEntries::SIZE) };
                }
                let first = V::from_array(firsts);
                let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
                let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
                let raw = first >> splat(4);
                let size = is_inlined.select(raw & splat(0xF), raw);
                finalize_varchar_lengths::<CHARS, T>(first, is_null, size, |_| None)
            }
        },
        one,
    )
}

/// Reads lengths directly from a `VARCHAR_SLICE` column's 4-byte aux headers.
/// Fast-path rows (NULL, empty, ASCII, or `CHARS == false`) skip `data` pointer dereferences;
/// see [`load_lengths_cached`].
///
/// # Safety
/// As for [`load`].
unsafe fn read_slice_lengths<const CHARS: bool, T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<SliceEntries>(desc, column, cx) }?;
    let one = |physical: usize| -> Option<i64> {
        // SAFETY: `mapping` guarantees `physical` lies in `entries`.
        let first = unsafe { read_at::<u32>(entries.aux, physical * SliceEntries::SIZE) };
        if first & VARCHAR_NULL as u32 != 0 {
            return Some(-1);
        }
        let size = first >> 4;
        if !CHARS || size == 0 || first & VARCHAR_ASCII as u32 != 0 {
            return Some(size as i64);
        }
        // SAFETY: as above.
        let (bytes, _) = unsafe { entries.text(physical) }?;
        Some(count_chars(bytes) as i64)
    };
    run_lengths(
        desc,
        column,
        cx,
        &mapping,
        out,
        #[inline(always)]
        |rows| {
            let mut firsts = [0u32; LANES];
            for (word, &row) in firsts.iter_mut().zip(rows) {
                // SAFETY: `mapping` guarantees `row` lies in `entries`.
                *word = unsafe { read_at::<u32>(entries.aux, row * SliceEntries::SIZE) };
            }
            let first = V::from_array(firsts);
            let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
            let size = first >> splat(4);
            finalize_varchar_lengths::<CHARS, T>(
                first,
                is_null,
                size,
                #[inline(always)]
                |lane| {
                    // SAFETY: `mapping` guarantees `rows[lane]` lies in `entries`.
                    let (bytes, _) = unsafe { entries.text(rows[lane]) }?;
                    Some(count_chars(bytes) as i32)
                },
            )
        },
        one,
    )
}

/// Reads lengths directly from a `STRING` column's 4-byte length headers.
///
/// # Safety
/// As for [`load`].
unsafe fn read_string_lengths<T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<StringEntries>(desc, column, cx) }?;
    let one = |physical: usize| -> Option<i32> {
        // SAFETY: `mapping` guarantees `physical` lies in `entries`, and `at` checks `data`.
        let offset = unsafe { offset_at(entries.aux, physical) };
        let at = entries.data.at(offset, 4)?;
        let len = unsafe { read_at::<i32>(at, 0) };
        if len < 0 {
            return (len == -1).then_some(-1);
        }
        entries.data.at(offset + 4, len as u64 * 2)?;
        Some(len)
    };
    run_lengths(
        desc,
        column,
        cx,
        &mapping,
        out,
        #[inline(always)]
        |rows| {
            let mut lens = [0i32; LANES];
            for (len, &row) in lens.iter_mut().zip(rows) {
                *len = one(row)?;
            }
            Some(T::from_i32(V::from_array(lens)))
        },
        |physical| one(physical).map(i64::from),
    )
}

/// Reads lengths directly from a `BINARY` column's 8-byte length headers.
///
/// # Safety
/// As for [`load`].
unsafe fn read_binary_lengths<T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<BinaryEntries>(desc, column, cx) }?;
    let one = |physical: usize| -> Option<i64> {
        // SAFETY: `mapping` guarantees `physical` lies in `entries`, and `at` checks `data`.
        let offset = unsafe { offset_at(entries.aux, physical) };
        let at = entries.data.at(offset, 8)?;
        let len = unsafe { read_at::<i64>(at, 0) };
        if len < 0 {
            return (len == -1).then_some(-1);
        }
        entries.data.at(offset + 8, len as u64)?;
        Some(len)
    };
    run_lengths(
        desc,
        column,
        cx,
        &mapping,
        out,
        #[inline(always)]
        |rows| {
            let mut lens = [0i64; LANES];
            for (len, &row) in lens.iter_mut().zip(rows) {
                *len = one(row)?;
            }
            Some(T::from_i64(V::from_array(lens)))
        },
        one,
    )
}

trait PatternStep {
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>>;
}

struct PatternChunkStep<P>(P);

impl<P: PatternStep> ChunkStep<u8> for PatternChunkStep<P> {
    #[inline(always)]
    fn step<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<[u8; LANES]> {
        self.0
            .matches(simd, rows)
            .map(|found| boolean(found).to_array())
    }
}

/// Runs `matches` over `mapping`, writing BOOLEAN outputs and reporting the first malformed row.
fn run_pattern<E: Entries>(
    desc: &ColumnDesc,
    column: u32,
    entries: E,
    cx: &Cx,
    mapping: &Mapping,
    out: &mut Vector,
    matches: impl PatternStep,
) -> KernelResult<()> {
    if let &Mapping::Shared(row) = mapping {
        let mut value = 0u8;
        let task = ChunkedMap::shared(mapping, cx.sel, PatternChunkStep(matches), row, &mut value);
        if !dispatch(cx.tier, task) {
            return Err(outside(desc, column, row));
        }
        return out.set_scalar(value);
    }
    let values = out.dense::<u8>(cx.rows)?;
    let task = ChunkedMap::new(mapping, cx.sel, PatternChunkStep(matches), values);
    if !dispatch(cx.tier, task) {
        cx.sel.try_for_each(|row| {
            let physical = mapping.physical(row);
            // SAFETY: `mapping` guarantees `physical` lies in `entries`.
            unsafe { entries.view(physical) }
                .map(|_| ())
                .ok_or_else(|| outside(desc, column, physical))
        })?;
    }
    Ok(())
}

/// Settles undecided lanes of a `VARCHAR` or `VARCHAR_SLICE` pattern chunk against `load_text` and
/// `check`. Lanes already resolved by header/prefix checks skip `data` touches; see
/// [`load_pattern_matches`].
#[inline(always)]
fn settle_varchar_pattern<'a, const CHECKED: bool, S: Simd>(
    simd: S,
    first: V<u32>,
    found: Mask<i32, LANES>,
    is_decided: bool,
    load_text: impl Fn(usize) -> Option<(&'a [u8], bool)>,
    check: impl TextPred<u8>,
) -> Option<Mask<i8, LANES>> {
    if is_decided && !CHECKED {
        return Some(found.cast::<i8>());
    }
    let open = if is_decided {
        let is_ascii = (first & splat(VARCHAR_ASCII as u32)).simd_ne(splat(0));
        found & !is_ascii
    } else {
        found
    };
    if !open.any() {
        return Some(found.cast::<i8>());
    }
    let is_inside = Cell::new(true);
    let bits = settle(
        found.to_bitmask(),
        open.to_bitmask(),
        #[inline(always)]
        |lane| {
            let text = load_text(lane);
            is_inside.set(is_inside.get() & text.is_some());
            match text {
                Some((bytes, is_ascii)) => check.test(simd, bytes, is_ascii),
                None => false,
            }
        },
    );
    is_inside.get().then(|| Mask::from_bitmask(bits))
}

struct VarcharPatternStep<C, const PREFIX_MODE: u8, const CHECKED: bool> {
    entries: VarcharEntries,
    head: PatternHead,
    min_len: V<u32>,
    max_len: V<u32>,
    prefix6: V<u64>,
    fold6: V<u64>,
    mask6: V<u64>,
    prefix4: V<u32>,
    fold4: V<u32>,
    mask4: V<u32>,
    check: C,
}

impl<C: TextPred<u8>, const PREFIX_MODE: u8, const CHECKED: bool> PatternStep
    for VarcharPatternStep<C, PREFIX_MODE, CHECKED>
{
    #[inline(always)]
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>> {
        let entries = self.entries;
        let (first, prefix_ok): (V<u32>, Mask<i32, LANES>) = match PREFIX_MODE {
            0 => {
                let mut firsts = [0u32; LANES];
                for (word, &row) in firsts.iter_mut().zip(rows) {
                    // SAFETY: `mapping` guarantees `row` lies in `entries`.
                    *word = unsafe { read_at::<u32>(entries.aux, row * VarcharEntries::SIZE) };
                }
                (V::from_array(firsts), Mask::splat(true))
            }
            1 => {
                let mut lows = [0u64; LANES];
                for (word, &row) in lows.iter_mut().zip(rows) {
                    // SAFETY: `mapping` guarantees `row` lies in `entries`.
                    *word = unsafe { read_at::<u64>(entries.aux, row * VarcharEntries::SIZE) };
                }
                let low = V::from_array(lows);
                let first = low.cast::<u32>();
                let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
                let inlined = (low >> splat(8)).cast::<u32>();
                let split = (low >> splat(32)).cast::<u32>();
                let head4 = is_inlined.select(inlined, split);
                (
                    first,
                    ((head4 | self.fold4) & self.mask4).simd_eq(self.prefix4),
                )
            }
            _ => {
                let mut raw = [[0u64; 2]; LANES];
                for (entry, &row) in raw.iter_mut().zip(rows) {
                    // SAFETY: `mapping` guarantees `row` lies in `entries`.
                    *entry =
                        unsafe { read_at::<[u64; 2]>(entries.aux, row * VarcharEntries::SIZE) };
                }
                let (a, b) = raw.as_flattened().split_at(LANES);
                let (low, high) = V::from_slice(a).deinterleave(V::from_slice(b));
                let first = low.cast::<u32>();
                let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
                // For out-of-line rows, bytes 4..=9 sit in `low >> 32` and `high & 0xFFFF`;
                // `mask6` clears bits 48..64 so `high << 32` needs no extra mask.
                let inlined = low >> splat(8);
                let split = (low >> splat(32)) | (high << splat(32));
                let head6 = is_inlined.cast::<i64>().select(inlined, split);
                (
                    first,
                    ((head6 | self.fold6) & self.mask6)
                        .simd_eq(self.prefix6)
                        .cast::<i32>(),
                )
            }
        };
        let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
        let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
        let raw_len = first >> splat(4);
        let len = is_inlined.select(raw_len & splat(0xF), raw_len);
        let found = !is_null & len.simd_ge(self.min_len) & len.simd_le(self.max_len) & prefix_ok;
        settle_varchar_pattern::<CHECKED, _>(
            simd,
            first,
            found,
            self.head.is_decided,
            #[inline(always)]
            |lane| {
                // SAFETY: `mapping` guarantees `rows[lane]` lies in `entries`, and the slice
                // only lives for the duration of `check`.
                unsafe { entries.text(rows[lane]) }
            },
            self.check,
        )
    }
}

/// Evaluates a pattern directly over `VarcharEntries`.
/// `PREFIX_MODE == 0`: no prefix bytes (4-byte header load only).
/// `PREFIX_MODE == 1`: 1..=4 prefix bytes (8-byte `low` load only).
/// `PREFIX_MODE == 2`: 5..=6 prefix bytes (16-byte `low`+`high` load, full 6-byte prefix).
///
/// Header-resolved rows skip out-of-line `data` buffer bounds validation; see
/// [`load_pattern_matches`].
///
/// # Safety
/// As for [`load`].
unsafe fn match_varchar_pattern<const PREFIX_MODE: u8, const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    check: impl TextPred<u8>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<VarcharEntries>(desc, column, cx) }?;
    let step = VarcharPatternStep::<_, PREFIX_MODE, CHECKED> {
        entries,
        head,
        min_len: splat(head.min_len),
        max_len: splat(head.max_len),
        prefix6: splat(head.prefix),
        fold6: splat(head.fold),
        mask6: splat(head.mask),
        prefix4: splat(head.prefix as u32),
        fold4: splat(head.fold as u32),
        mask4: splat(head.mask as u32),
        check,
    };
    run_pattern(desc, column, entries, cx, &mapping, out, step)
}

struct VarcharSuffixStep<'a, Valid, const CHECKED: bool> {
    entries: VarcharEntries,
    min_len: V<u32>,
    max_len: V<u32>,
    tail_val: u64,
    tail_fold: u64,
    tail_mask: u64,
    tail_val_hi: V<u64>,
    tail_fold_hi: V<u64>,
    tail_mask_hi: V<u64>,
    tail_bytes: usize,
    is_short: bool,
    needle: &'a SearchNeedle<Utf8>,
    is_valid: Valid,
}

impl<Valid: Fn(&[u8]) -> bool + Copy, const CHECKED: bool> PatternStep
    for VarcharSuffixStep<'_, Valid, CHECKED>
{
    #[inline(always)]
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>> {
        let entries = self.entries;
        let readable = entries.data.readable();
        let mut raw = [[0u64; 2]; LANES];
        for (entry, &row) in raw.iter_mut().zip(rows) {
            // SAFETY: `mapping` guarantees `row` lies in `entries`.
            *entry = unsafe { read_at::<[u64; 2]>(entries.aux, row * VarcharEntries::SIZE) };
        }
        let (a, b) = raw.as_flattened().split_at(LANES);
        let (low_v, high_v) = V::from_slice(a).deinterleave(V::from_slice(b));
        let first = low_v.cast::<u32>();
        let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
        let is_inlined = (first & splat(VARCHAR_INLINED as u32)).simd_ne(splat(0));
        let raw_len = first >> splat(4);
        let len = is_inlined.select(raw_len & splat(0xF), raw_len);
        let found = !is_null & len.simd_ge(self.min_len) & len.simd_le(self.max_len);
        let mut bits = found.to_bitmask();
        if bits == 0 {
            return Some(Mask::splat(false));
        }
        // Branchless SIMD fast path when all lanes in this vector are valid OOL rows with end >= 8.
        if !is_inlined.any() && found.all() && entries.data.address != 0 {
            let offs = high_v >> splat(16u64);
            let sizes = len.cast::<u64>();
            let ends = offs + sizes;
            let all_safe =
                ends.simd_ge(offs) & ends.simd_le(splat(readable)) & ends.simd_ge(splat(8u64));
            if all_safe.all() {
                let end_arr = ends.to_array();
                let mut words = [0u64; LANES];
                for lane in 0..LANES {
                    // SAFETY: `all_safe.all()` guarantees `8 <= end <= readable` and `address != 0`.
                    words[lane] = unsafe {
                        read_at::<u64>(entries.data.address, (end_arr[lane] - 8) as usize)
                    };
                }
                let tail_ok = ((V::from_array(words) | self.tail_fold_hi) & self.tail_mask_hi)
                    .simd_eq(self.tail_val_hi);
                let is_all_ascii = !CHECKED
                    || (first & splat(VARCHAR_ASCII as u32))
                        .simd_ne(splat(0))
                        .all();
                if self.is_short && is_all_ascii {
                    return Some(tail_ok.cast::<i8>());
                }
                if !tail_ok.any() {
                    return Some(Mask::splat(false));
                }
                let needle_len = self.needle.len();
                let mut cand = tail_ok.to_bitmask();
                let mut result_bits = 0u64;
                while cand != 0 {
                    let lane = cand.trailing_zeros() as usize;
                    cand &= cand - 1;
                    let [low, high] = raw[lane];
                    let is_ascii = low & VARCHAR_ASCII != 0;
                    if self.is_short && (!CHECKED || is_ascii) {
                        result_bits |= 1u64 << lane;
                        continue;
                    }
                    let size = ((low >> 4) as usize) & VARCHAR_MAX_SIZE;
                    let off = high >> 16;
                    let addr = entries.data.address + off;
                    // SAFETY: `all_safe.all()` verified `off + size <= readable`.
                    let text = unsafe { slice::from_raw_parts(addr as *const u8, size) };
                    if (self.is_short || self.needle.is_at(simd, text, size - needle_len))
                        && (!CHECKED || is_ascii || (self.is_valid)(text))
                    {
                        result_bits |= 1u64 << lane;
                    }
                }
                return Some(Mask::from_bitmask(result_bits));
            }
        }
        let tail_bytes = self.tail_bytes;
        let needle_len = self.needle.len();
        let mut result_bits = 0u64;
        while bits != 0 {
            let lane = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            let [low, high] = raw[lane];
            let is_ascii = low & VARCHAR_ASCII != 0;
            if low & VARCHAR_INLINED != 0 {
                let size = ((low >> 4) & 0xF) as usize;
                let shift = (1 + size - tail_bytes) * 8;
                let word = (((low as u128) | ((high as u128) << 64)) >> shift) as u64;
                if ((word | self.tail_fold) & self.tail_mask) != self.tail_val {
                    continue;
                }
                let is_ok = if self.is_short && (!CHECKED || is_ascii) {
                    true
                } else {
                    let mut buf = [0u8; 16];
                    buf[..8].copy_from_slice(&low.to_le_bytes());
                    buf[8..].copy_from_slice(&high.to_le_bytes());
                    let text = &buf[1..1 + size];
                    (self.is_short || self.needle.is_at(simd, text, size - needle_len))
                        && (!CHECKED || is_ascii || (self.is_valid)(text))
                };
                if is_ok {
                    result_bits |= 1u64 << lane;
                }
            } else {
                let size = ((low >> 4) as usize) & VARCHAR_MAX_SIZE;
                let off = high >> 16;
                let end = off.checked_add(size as u64).filter(|&e| e <= readable)?;
                if entries.data.address == 0 {
                    return None;
                }
                let word = if end >= 8 {
                    // SAFETY: `end <= readable` and `end >= 8`, so `[end - 8..end]` lies in `data`.
                    let raw_word =
                        unsafe { read_at::<u64>(entries.data.address, (end - 8) as usize) };
                    raw_word >> ((8 - tail_bytes) * 8)
                } else {
                    let start_addr = entries.data.address + end - tail_bytes as u64;
                    // SAFETY: `end >= size >= tail_bytes` and `end <= readable`.
                    let tail_slice =
                        unsafe { slice::from_raw_parts(start_addr as *const u8, tail_bytes) };
                    first_word(tail_slice)
                };
                if ((word | self.tail_fold) & self.tail_mask) != self.tail_val {
                    continue;
                }
                let is_ok = if self.is_short && (!CHECKED || is_ascii) {
                    true
                } else {
                    let addr = entries.data.address + off;
                    // SAFETY: `off + size == end <= readable`.
                    let text = unsafe { slice::from_raw_parts(addr as *const u8, size) };
                    (self.is_short || self.needle.is_at(simd, text, size - needle_len))
                        && (!CHECKED || is_ascii || (self.is_valid)(text))
                };
                if is_ok {
                    result_bits |= 1u64 << lane;
                }
            }
        }
        Some(Mask::from_bitmask(result_bits))
    }
}

/// Evaluates a suffix pattern (`LIKE '%suffix'`) directly over `VarcharEntries` with inline 8-byte
/// tail checks.
///
/// # Safety
/// As for [`load`].
unsafe fn match_varchar_suffix<const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    needle: &SearchNeedle<Utf8>,
    is_valid: impl Fn(&[u8]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<VarcharEntries>(desc, column, cx) }?;
    let (tail_val, tail_fold, tail_mask, tail_bytes) = needle.suffix_tail();
    let shift = (8 - tail_bytes) * 8;
    let step = VarcharSuffixStep::<_, CHECKED> {
        entries,
        min_len: splat(head.min_len.max(needle.len() as u32)),
        max_len: splat(head.max_len),
        tail_val,
        tail_fold,
        tail_mask,
        tail_val_hi: splat(tail_val << shift),
        tail_fold_hi: splat(tail_fold << shift),
        tail_mask_hi: splat(tail_mask << shift),
        tail_bytes,
        is_short: needle.len() <= 8,
        needle,
        is_valid,
    };
    run_pattern(desc, column, entries, cx, &mapping, out, step)
}

struct SlicePatternStep<C, const CHECKED: bool> {
    entries: SliceEntries,
    min_len: V<u32>,
    max_len: V<u32>,
    is_decided: bool,
    check: C,
}

impl<C: TextPred<u8>, const CHECKED: bool> PatternStep for SlicePatternStep<C, CHECKED> {
    #[inline(always)]
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>> {
        let entries = self.entries;
        let mut firsts = [0u32; LANES];
        for (word, &row) in firsts.iter_mut().zip(rows) {
            // SAFETY: `mapping` guarantees `row` lies in `entries`.
            *word = unsafe { read_at::<u32>(entries.aux, row * SliceEntries::SIZE) };
        }
        let first = V::from_array(firsts);
        let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
        let len = first >> splat(4);
        let found = !is_null & len.simd_ge(self.min_len) & len.simd_le(self.max_len);
        settle_varchar_pattern::<CHECKED, _>(
            simd,
            first,
            found,
            self.is_decided,
            #[inline(always)]
            |lane| {
                // SAFETY: `mapping` guarantees `rows[lane]` lies in `entries`, and the slice
                // only lives for the duration of `check`.
                unsafe { entries.text(rows[lane]) }
            },
            self.check,
        )
    }
}

/// Evaluates a pattern directly over `SliceEntries`, filtering NULLs and length bounds in SIMD.
/// Header-resolved rows skip `data` pointer dereferences; see [`load_pattern_matches`].
///
/// # Safety
/// As for [`load`].
unsafe fn match_slice_pattern<const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    is_decided: bool,
    check: impl TextPred<u8>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<SliceEntries>(desc, column, cx) }?;
    let step = SlicePatternStep::<_, CHECKED> {
        entries,
        min_len: splat(head.min_len),
        max_len: splat(head.max_len),
        is_decided,
        check,
    };
    run_pattern(desc, column, entries, cx, &mapping, out, step)
}

struct StringPatternStep<C, const CHECKED: bool> {
    entries: StringEntries,
    head: PatternHead,
    min_len: V<u32>,
    max_len: V<u32>,
    prefix4: V<u32>,
    fold4: V<u32>,
    mask4: V<u32>,
    is_decided: bool,
    check: C,
}

impl<C: TextPred<u8>, const CHECKED: bool> PatternStep for StringPatternStep<C, CHECKED> {
    #[inline(always)]
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>> {
        let entries = self.entries;
        let mut lens = [0i32; LANES];
        let mut heads4 = [0u32; LANES];
        let mut offsets = [0u64; LANES];
        for lane in 0..LANES {
            // SAFETY: `mapping` guarantees `rows[lane]` lies in `entries`.
            let offset = unsafe { offset_at(entries.aux, rows[lane]) };
            offsets[lane] = offset;
            let word = match entries.data.at(offset, 8) {
                // SAFETY: `at` guarantees 8 readable bytes.
                Some(at) => unsafe { read_at::<u64>(at, 0) },
                None => {
                    let at = entries.data.at(offset, 4)?;
                    let rest = (entries.data.size - offset) as usize;
                    // SAFETY: `rest` bytes from `at` lie in `entries.data`.
                    first_word(unsafe { slice::from_raw_parts(at as *const u8, rest) })
                }
            };
            let len = word as i32;
            if len < 0 {
                if len != -1 {
                    return None;
                }
            } else {
                entries.data.at(offset + 4, len as u64 * 2)?;
            }
            lens[lane] = len;
            heads4[lane] = (word >> 32) as u32;
        }
        let v_lens = V::from_array(lens);
        let is_null = v_lens.simd_lt(splat(0));
        let u_lens = v_lens.cast::<u32>();
        let prefix_ok = if self.head.prefix_bytes > 0 {
            ((V::from_array(heads4) | self.fold4) & self.mask4).simd_eq(self.prefix4)
        } else {
            Mask::splat(true)
        };
        let found =
            !is_null & u_lens.simd_ge(self.min_len) & u_lens.simd_le(self.max_len) & prefix_ok;
        if self.is_decided && !CHECKED {
            return Some(found.cast::<i8>());
        }
        if !found.any() {
            return Some(Mask::splat(false));
        }
        let bits = settle(
            found.to_bitmask(),
            found.to_bitmask(),
            #[inline(always)]
            |lane| {
                let len = lens[lane] as usize;
                let bytes = if len == 0 {
                    &[]
                } else {
                    let addr = entries.data.address + offsets[lane] + 4;
                    // SAFETY: checked `entries.data.at(offset + 4, len * 2)` above.
                    unsafe { slice::from_raw_parts(addr as *const u8, len * 2) }
                };
                self.check.test(simd, bytes, false)
            },
        );
        Some(Mask::from_bitmask(bits))
    }
}

/// Evaluates a pattern directly over `StringEntries`, checking length and up to 2 UTF-16 units in
/// one 8-byte load per lane.
///
/// # Safety
/// As for [`load`].
unsafe fn match_string_pattern<const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    is_decided: bool,
    check: impl TextPred<u8>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<StringEntries>(desc, column, cx) }?;
    let step = StringPatternStep::<_, CHECKED> {
        entries,
        head,
        min_len: splat(head.min_len),
        max_len: splat(head.max_len),
        prefix4: splat(head.prefix as u32),
        fold4: splat(head.fold as u32),
        mask4: splat(head.mask as u32),
        is_decided,
        check,
    };
    run_pattern(desc, column, entries, cx, &mapping, out, step)
}

/// Chunk size (in rows) for contiguous batch-buffer substring scanning so stack arrays stay in L1.
const BUFFER_CHUNK: usize = 1024;
const CANDIDATE_WORDS: usize = BUFFER_CHUNK / 64;
const OFFS_LEN: usize = BUFFER_CHUNK + 16;

enum BufferChunkStatus {
    /// All rows in the chunk were handled (either resolved directly or recorded in `candidates`).
    Done,
    /// Offsets in this chunk were non-monotonic or had excessive gaps; run per-row fallback.
    Fallback,
    /// Physical row `usize` had a malformed out-of-bounds entry.
    Malformed(usize),
}

enum ContiguousVarchar {
    /// All out-of-line entries form one contiguous slice starting at `base` of length `total`
    /// bytes, with `offs[i]..offs[i+1]` giving row `i`'s byte range (empty for NULL/inlined rows).
    Contiguous {
        base: u64,
        total: usize,
        has_inlined: bool,
        is_all_ascii: bool,
    },
    /// Entries had gaps, out-of-order writes, or span > `u32::MAX`.
    NonContiguous,
    /// Physical row `usize` had a malformed out-of-bounds entry.
    Malformed(usize),
}

/// Extracts relative `u32` offsets for `0 < n <= BUFFER_CHUNK` native `VARCHAR` entries using
/// 8-entry SIMD deinterleave (`Simd<u64, 8>`) and single-vector contiguity verification
/// (`end[i-1] == off[i]`).
///
/// # Safety
/// `0 < n && n <= BUFFER_CHUNK`, and `start + n` lies within `entries.aux`.
#[inline(always)]
unsafe fn extract_contiguous_varchar_offsets(
    entries: VarcharEntries,
    start: usize,
    n: usize,
    min_len: usize,
    max_len: usize,
    offs: &mut [u32; OFFS_LEN],
) -> ContiguousVarchar {
    type V8 = std::simd::Simd<u64, 8>;
    type U32x8 = std::simd::Simd<u32, 8>;

    debug_assert!(n > 0 && n <= BUFFER_CHUNK);
    if n == 0 || n > BUFFER_CHUNK {
        return ContiguousVarchar::NonContiguous;
    }

    let readable = entries.data.readable();
    let aux_base = entries.aux + (start * VarcharEntries::SIZE) as u64;
    // SAFETY: `0 < n` and `start + n` lies within `entries.aux`.
    let first_entry = unsafe { read_at::<[u64; 2]>(aux_base, 0) };
    let mut has_ool = (first_entry[0] & 5) == 0 && ((first_entry[0] as u32) >> 4) > 0;
    let mut base = if has_ool { first_entry[1] >> 16 } else { 0 };
    let mut end_prev = 0u32;
    let mut has_inlined = false;
    let mut bad = Mask::<i32, 8>::splat(false);
    let mut non_ascii = Mask::<i32, 8>::splat(false);
    let min_v = U32x8::splat(min_len.min(u32::MAX as usize) as u32);
    let max_v = U32x8::splat(max_len.min(u32::MAX as usize) as u32);
    let ascii_bit = U32x8::splat(VARCHAR_ASCII as u32);

    let full_chunks = n / 8;
    let mut scanned_end = full_chunks * 8;
    for c in 0..full_chunks {
        // SAFETY: `(c + 1) * 8 <= n`, so 16 `u64` words lie within `entries.aux`.
        let raw = unsafe { read_at::<[u64; 16]>(aux_base, c * 8 * VarcharEntries::SIZE) };
        let (lo, hi) = V8::from_slice(&raw[..8]).deinterleave(V8::from_slice(&raw[8..]));
        let w = lo.cast::<u32>();
        let null_or_inl = (w & U32x8::splat(5)).simd_ne(U32x8::splat(0));
        if !null_or_inl.any() && has_ool {
            let raw_off = hi >> V8::splat(16);
            let diff = raw_off - V8::splat(base);
            let overflow = (diff >> V8::splat(32)).simd_ne(V8::splat(0)).cast::<i32>();
            let off = diff.cast::<u32>();
            let size = w >> U32x8::splat(4);
            let end = off + size;
            let wrap = end.simd_lt(off);
            let before = simd_swizzle!(end, U32x8::splat(end_prev), [8, 0, 1, 2, 3, 4, 5, 6]);
            bad |= before.simd_ne(off) | overflow | wrap;
            let is_oob = entries.data.address == 0
                || base.checked_add(end[7] as u64).is_none_or(|e| e > readable);
            if bad.any() || is_oob {
                bad = Mask::splat(true);
                scanned_end = (c + 1) * 8;
                break;
            }
            non_ascii |= (w & ascii_bit).simd_eq(U32x8::splat(0));
            off.copy_to_slice(&mut offs[c * 8..c * 8 + 8]);
            end_prev = end[7];
        } else if null_or_inl.all() {
            U32x8::splat(end_prev).copy_to_slice(&mut offs[c * 8..c * 8 + 8]);
            let is_inl = (w & U32x8::splat(5)).simd_eq(U32x8::splat(1));
            let sz = (w >> U32x8::splat(4)) & U32x8::splat(15);
            if (is_inl & sz.simd_ge(min_v) & sz.simd_le(max_v)).any() {
                has_inlined = true;
            }
            non_ascii |= is_inl & (w & ascii_bit).simd_eq(U32x8::splat(0));
        } else {
            // Mixed OOL + NULL/inlined in this 8-entry block.
            for j in 0..8 {
                let idx = c * 8 + j;
                // SAFETY: `idx < n`.
                let [low, high] =
                    unsafe { read_at::<[u64; 2]>(aux_base, idx * VarcharEntries::SIZE) };
                if low & 5 != 0 {
                    offs[idx] = end_prev;
                    if low & 5 == 1 {
                        if low & VARCHAR_ASCII == 0 {
                            non_ascii = Mask::splat(true);
                        }
                        let size = ((low >> 4) & 0xF) as usize;
                        if size >= min_len && size <= max_len {
                            has_inlined = true;
                        }
                    }
                } else {
                    if low & VARCHAR_ASCII == 0 {
                        non_ascii = Mask::splat(true);
                    }
                    let size = (low as u32) >> 4;
                    if size == 0 {
                        offs[idx] = end_prev;
                        continue;
                    }
                    let raw_off = high >> 16;
                    if entries.data.address == 0
                        || raw_off
                            .checked_add(size as u64)
                            .is_none_or(|e| e > readable)
                    {
                        return ContiguousVarchar::Malformed(start + idx);
                    }
                    if !has_ool {
                        base = raw_off;
                        has_ool = true;
                    } else if raw_off != base.wrapping_add(end_prev as u64) {
                        return ContiguousVarchar::NonContiguous;
                    }
                    let Some(next_end) = end_prev.checked_add(size) else {
                        return ContiguousVarchar::NonContiguous;
                    };
                    offs[idx] = end_prev;
                    end_prev = next_end;
                }
            }
        }
    }
    if bad.any() {
        // Report the earliest malformed row (if any) in `0..scanned_end`, matching
        // `VarcharEntries::text` (zero-size OOL rows are valid regardless of offset).
        for i in 0..scanned_end {
            // SAFETY: `i < scanned_end <= n`.
            let [low, high] = unsafe { read_at::<[u64; 2]>(aux_base, i * VarcharEntries::SIZE) };
            if low & 5 == 0 {
                let size = (low >> 4) & (VARCHAR_MAX_SIZE as u64);
                if size == 0 {
                    continue;
                }
                let off = high >> 16;
                if entries.data.address == 0 || off.checked_add(size).is_none_or(|e| e > readable) {
                    return ContiguousVarchar::Malformed(start + i);
                }
            }
        }
        return ContiguousVarchar::NonContiguous;
    }
    let mut is_all_ascii = !non_ascii.any();
    for (i, slot) in offs.iter_mut().enumerate().take(n).skip(full_chunks * 8) {
        // SAFETY: `i < n`.
        let [low, high] = unsafe { read_at::<[u64; 2]>(aux_base, i * VarcharEntries::SIZE) };
        if low & 5 != 0 {
            *slot = end_prev;
            if low & 5 == 1 {
                is_all_ascii &= low & VARCHAR_ASCII != 0;
                let size = ((low >> 4) & 0xF) as usize;
                if size >= min_len && size <= max_len {
                    has_inlined = true;
                }
            }
        } else {
            is_all_ascii &= low & VARCHAR_ASCII != 0;
            let size = (low as u32) >> 4;
            if size == 0 {
                *slot = end_prev;
                continue;
            }
            let raw_off = high >> 16;
            if entries.data.address == 0
                || raw_off
                    .checked_add(size as u64)
                    .is_none_or(|e| e > readable)
            {
                return ContiguousVarchar::Malformed(start + i);
            }
            if !has_ool {
                base = raw_off;
                has_ool = true;
            } else if raw_off != base.wrapping_add(end_prev as u64) {
                return ContiguousVarchar::NonContiguous;
            }
            let Some(next_end) = end_prev.checked_add(size) else {
                return ContiguousVarchar::NonContiguous;
            };
            *slot = end_prev;
            end_prev = next_end;
        }
    }
    let total = end_prev as usize;
    if total > 0
        && (entries.data.address == 0
            || base.checked_add(total as u64).is_none_or(|e| e > readable))
    {
        for i in 0..n {
            // SAFETY: `i < n`.
            let [low, high] = unsafe { read_at::<[u64; 2]>(aux_base, i * VarcharEntries::SIZE) };
            if low & 5 == 0 {
                let size = (low >> 4) & (VARCHAR_MAX_SIZE as u64);
                if size == 0 {
                    continue;
                }
                let off = high >> 16;
                if entries.data.address == 0 || off.checked_add(size).is_none_or(|e| e > readable) {
                    return ContiguousVarchar::Malformed(start + i);
                }
            }
        }
        return ContiguousVarchar::NonContiguous;
    }
    offs[n..n + 16].fill(end_prev);
    ContiguousVarchar::Contiguous { base, total, has_inlined, is_all_ascii }
}

/// Finds the last row `r < n` with `offs[r] <= h` (so `offs[r] <= h < offs[r + 1]`), using 8-wide
/// SIMD comparisons for nearby hits and binary search when a hit jumps far ahead.
#[inline(always)]
fn row_of_contiguous(offs: &[u32; OFFS_LEN], mut r: usize, n: usize, h: u32) -> usize {
    if r + 64 < n && offs[r + 64] <= h {
        r += offs[r + 1..=n].partition_point(|&o| o <= h);
        return r;
    }
    let hv = std::simd::Simd::<u32, 8>::splat(h);
    loop {
        let v = std::simd::Simd::<u32, 8>::from_slice(&offs[r + 1..r + 9]);
        let le = v.simd_le(hv);
        // `offs` is monotonically non-decreasing, so the leading run of `<= h` equals the count.
        #[cfg(target_arch = "aarch64")]
        let c = (-le.to_simd().reduce_sum()) as usize;
        #[cfg(not(target_arch = "aarch64"))]
        let c = le.to_bitmask().count_ones() as usize;
        r += c;
        if c < 8 || r >= n {
            return r;
        }
    }
}

/// Advances `row_idx` to the first entry with `ool_ends[row_idx] > hit`, using binary search
/// when the hit jumped far ahead.
#[inline(always)]
fn advance_ool_row(ool_ends: &[u32], mut row_idx: usize, hit: usize) -> usize {
    let count = ool_ends.len();
    if row_idx + 8 < count && (ool_ends[row_idx + 8] as usize) <= hit {
        row_idx += ool_ends[row_idx..count].partition_point(|&end| (end as usize) <= hit);
    } else {
        while row_idx < count && (ool_ends[row_idx] as usize) <= hit {
            row_idx += 1;
        }
    }
    row_idx
}

/// SIMD task that scans one chunk of native `VARCHAR` entries for `needle`.
///
/// Fast path uses 8-wide SIMD offset extraction (`extract_contiguous_varchar_offsets`), 4-entry
/// 64-byte SIMD inlined scanning, and 128-place 64-bit mask-walking with 3 probe bytes and inline
/// 16-byte masked SIMD verification. Falls back seamlessly to monotonic-with-gaps scanning when
/// offsets are not strictly contiguous.
struct VarcharBufferScan<'a, const DIRECT_WRITE: bool, const HAS_FOLD: bool> {
    entries: VarcharEntries,
    start: usize,
    n: usize,
    min_len: usize,
    max_len: usize,
    needle: &'a SearchNeedle<Utf8>,
    direct_out: &'a mut [u8],
    candidates: &'a mut [u64; CANDIDATE_WORDS],
}

impl<const DIRECT_WRITE: bool, const HAS_FOLD: bool> VarcharBufferScan<'_, DIRECT_WRITE, HAS_FOLD> {
    /// 128-place SIMD mask-walking scan with `PROBES` (1, 2, or 3) probe bytes and inline 16-byte
    /// verification over a contiguous buffer `[t .. t + total)`.
    ///
    /// # Safety
    /// `t` points to at least `readable_from_base >= total` readable bytes, and `offs[0..=n]`
    /// partitions `0..total` monotonically with sentinel `offs[n..n + 16] == total`.
    #[allow(clippy::too_many_arguments)]
    #[inline(always)]
    unsafe fn scan_contiguous_ool<const PROBES: usize>(
        needle: &SearchNeedle<Utf8>,
        t: *const u8,
        total: usize,
        readable_from_base: usize,
        offs: &[u32; OFFS_LEN],
        n: usize,
        min_len: usize,
        max_len: usize,
        direct_out: &mut [u8],
        candidates: &mut [u64; CANDIDATE_WORDS],
    ) {
        type B64 = std::simd::Simd<u8, 64>;
        let len = needle.len();
        if total < len {
            return;
        }
        let last = total - len;
        let units = needle.units();
        let folds = needle.folds();
        let [p0, p1, p2] = needle.probes3();
        let (u0, f0) = (B64::splat(units[p0]), B64::splat(folds[p0]));
        let (u1, f1) = (B64::splat(units[p1]), B64::splat(folds[p1]));
        let (u2, f2) = (B64::splat(units[p2]), B64::splat(folds[p2]));

        let eq = #[inline(always)]
        |pos: usize| -> Mask<i8, 64> {
            // SAFETY: caller ensures `pos + 64 + max_probe <= readable_from_base`.
            let ld = #[inline(always)]
            |off: usize| unsafe { t.add(pos + off).cast::<B64>().read_unaligned() };
            let m0 = if HAS_FOLD {
                (ld(p0) | f0).simd_eq(u0)
            } else {
                ld(p0).simd_eq(u0)
            };
            if PROBES == 1 {
                return m0;
            }
            let m1 = if HAS_FOLD {
                (ld(p1) | f1).simd_eq(u1)
            } else {
                ld(p1).simd_eq(u1)
            };
            let m01 = m0 & m1;
            if PROBES == 2 {
                return m01;
            }
            let m2 = if HAS_FOLD {
                (ld(p2) | f2).simd_eq(u2)
            } else {
                ld(p2).simd_eq(u2)
            };
            m01 & m2
        };

        let mut r = 0usize;
        let mut least = 0usize;
        let mut at = 0usize;
        let safe_pad = len.max(16);
        while at <= last {
            if at + 128 + safe_pad > readable_from_base {
                // SAFETY: `total <= readable_from_base`.
                let buf = unsafe { slice::from_raw_parts(t, total) };
                let mut q = at.max(least);
                while q <= last {
                    if needle.is_at_bytes::<HAS_FOLD>(buf, q) {
                        r = row_of_contiguous(offs, r, n, q as u32);
                        let row_start = offs[r] as usize;
                        let row_end = offs[r + 1] as usize;
                        if q + len <= row_end {
                            let row_len = row_end - row_start;
                            if row_len >= min_len && row_len <= max_len {
                                if DIRECT_WRITE {
                                    direct_out[r] = 1;
                                } else {
                                    candidates[r >> 6] |= 1u64 << (r & 63);
                                }
                            }
                        }
                        q = row_end;
                        continue;
                    }
                    q += 1;
                }
                return;
            }
            let m0 = eq(at);
            let m1 = eq(at + 64);
            if !has_any_64(m0 | m1) {
                at += 128;
                continue;
            }
            for (half, mask) in [(0usize, m0), (64usize, m1)] {
                let from = at + half;
                if least >= from + 64 || !has_any_64(mask) {
                    continue;
                }
                let mut bits = bitmask_64(mask);
                if least > from {
                    bits &= u64::MAX << (least - from);
                }
                while bits != 0 {
                    let q = from + bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    if q > last {
                        return;
                    }
                    // SAFETY: `q < at + 128` and `at + 128 + len.max(16) <= readable_from_base`,
                    // and `q <= last = total - len`, so `len.max(16)` bytes are readable at `t + q`.
                    let is_hit = PROBES == 1 && len == 1
                        || PROBES == 2 && len == 2
                        || PROBES == 3 && len == 3
                        || unsafe { needle.verify_fast_16::<HAS_FOLD>(t.add(q)) };
                    if is_hit {
                        r = row_of_contiguous(offs, r, n, q as u32);
                        let row_start = offs[r] as usize;
                        let row_end = offs[r + 1] as usize;
                        if q + len <= row_end {
                            let row_len = row_end - row_start;
                            if row_len >= min_len && row_len <= max_len {
                                if DIRECT_WRITE {
                                    direct_out[r] = 1;
                                } else {
                                    candidates[r >> 6] |= 1u64 << (r & 63);
                                }
                            }
                        }
                        least = row_end;
                        let skip = row_end - from;
                        bits = if skip >= 64 {
                            0
                        } else {
                            bits & (u64::MAX << skip)
                        };
                    }
                }
            }
            at = (at + 128).max(least);
        }
    }

    /// Fallback buffer scanner for monotonic non-contiguous chunks (e.g. small gaps / padding).
    #[inline(always)]
    fn scan_with_gaps<S: Simd>(self, simd: S) -> BufferChunkStatus {
        let Self {
            entries,
            start,
            n,
            min_len,
            max_len,
            needle,
            direct_out,
            candidates,
        } = self;
        let readable = entries.data.readable();
        let needle_len = needle.len();
        let mut ool_rows = [0u16; BUFFER_CHUNK];
        let mut ool_offs = [0u32; BUFFER_CHUNK];
        let mut ool_ends = [0u32; BUFFER_CHUNK];
        let mut ool_count = 0usize;
        let mut first_off = 0u64;
        let mut prev_end = 0u64;
        let mut total_bytes = 0u64;
        let mut has_ool = false;

        for i in 0..n {
            let physical = start + i;
            // SAFETY: caller verified `start + n` lies within `entries.aux`.
            let [low, high] =
                unsafe { read_at::<[u64; 2]>(entries.aux, physical * VarcharEntries::SIZE) };
            if low & VARCHAR_NULL != 0 {
                continue;
            }
            if low & VARCHAR_INLINED != 0 {
                let size = (low >> 4 & 0xF) as usize;
                if size < min_len || size > max_len {
                    continue;
                }
                if needle.find_inlined_varchar_impl::<HAS_FOLD>(low, high, size) {
                    if DIRECT_WRITE {
                        direct_out[i] = 1;
                    } else {
                        candidates[i >> 6] |= 1u64 << (i & 63);
                    }
                }
                continue;
            }
            let size = (low >> 4) as usize & VARCHAR_MAX_SIZE;
            if size < min_len || size > max_len || size == 0 {
                continue;
            }
            let off = high >> 16;
            let Some(end) = off.checked_add(size as u64).filter(|&end| end <= readable) else {
                return BufferChunkStatus::Malformed(physical);
            };
            if !has_ool {
                first_off = off;
                prev_end = end;
                has_ool = true;
            } else if off < prev_end || end - first_off > u32::MAX as u64 {
                return BufferChunkStatus::Fallback;
            } else {
                prev_end = end;
            }
            ool_rows[ool_count] = i as u16;
            ool_offs[ool_count] = (off - first_off) as u32;
            ool_ends[ool_count] = (end - first_off) as u32;
            ool_count += 1;
            total_bytes += size as u64;
        }

        if ool_count == 0 {
            return BufferChunkStatus::Done;
        }
        let span = prev_end - first_off;
        if entries.data.address == 0
            || span == 0
            || span > total_bytes.saturating_mul(2).saturating_add(4096)
        {
            return BufferChunkStatus::Fallback;
        }

        // SAFETY: `first_off <= prev_end <= readable <= entries.data.size` and `entries.data.address != 0`.
        let buf = unsafe {
            slice::from_raw_parts(
                (entries.data.address + first_off) as *const u8,
                span as usize,
            )
        };
        let ool_ends_slice = &ool_ends[..ool_count];
        let mut search_pos = 0usize;
        let mut row_idx = 0usize;
        while let Some(hit) = needle.find_in_buffer::<HAS_FOLD, _>(simd, buf, search_pos) {
            row_idx = advance_ool_row(ool_ends_slice, row_idx, hit);
            if row_idx >= ool_count {
                break;
            }
            let r_off = ool_offs[row_idx] as usize;
            let r_end = ool_ends[row_idx] as usize;
            if hit < r_off {
                search_pos = r_off;
                continue;
            }
            if hit + needle_len > r_end {
                row_idx += 1;
                if row_idx >= ool_count {
                    break;
                }
                search_pos = ool_offs[row_idx] as usize;
                continue;
            }
            let i = ool_rows[row_idx] as usize;
            if DIRECT_WRITE {
                direct_out[i] = 1;
            } else {
                candidates[i >> 6] |= 1u64 << (i & 63);
            }
            row_idx += 1;
            if row_idx >= ool_count {
                break;
            }
            search_pos = ool_offs[row_idx] as usize;
        }
        BufferChunkStatus::Done
    }
}

/// Out-of-line SIMD task wrapper for [`VarcharBufferScan::scan_with_gaps`] so the gap fallback
/// stays off the contiguous fast path's stack frame while keeping full AVX2 / AVX-512 codegen.
struct VarcharGapBufferScan<'a, const DIRECT_WRITE: bool, const HAS_FOLD: bool>(
    VarcharBufferScan<'a, DIRECT_WRITE, HAS_FOLD>,
);

impl<const DIRECT_WRITE: bool, const HAS_FOLD: bool> SimdTask
    for VarcharGapBufferScan<'_, DIRECT_WRITE, HAS_FOLD>
{
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        self.0.scan_with_gaps(simd)
    }
}

impl<const DIRECT_WRITE: bool, const HAS_FOLD: bool> SimdTask
    for VarcharBufferScan<'_, DIRECT_WRITE, HAS_FOLD>
{
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        let needle_len = self.needle.len();
        if needle_len == 0 || self.n == 0 {
            return if self.n == 0 {
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let mut offs = [0u32; OFFS_LEN];
        // SAFETY: caller verified `start + n` lies within `entries.aux`.
        let layout = unsafe {
            extract_contiguous_varchar_offsets(
                self.entries,
                self.start,
                self.n,
                self.min_len,
                self.max_len,
                &mut offs,
            )
        };
        let (base, total, has_inlined) = match layout {
            ContiguousVarchar::Contiguous { base, total, has_inlined, .. } => {
                (base, total, has_inlined)
            }
            ContiguousVarchar::Malformed(physical) => {
                return BufferChunkStatus::Malformed(physical);
            }
            ContiguousVarchar::NonContiguous => return simd.call(VarcharGapBufferScan(self)),
        };
        if has_inlined {
            let aux_ptr =
                (self.entries.aux + (self.start * VarcharEntries::SIZE) as u64) as *const u8;
            // SAFETY: caller verified `start + n` lies within `entries.aux`.
            unsafe {
                self.needle
                    .scan_inlined_varchar_chunk::<DIRECT_WRITE, HAS_FOLD>(
                        aux_ptr,
                        self.n,
                        self.min_len,
                        self.max_len,
                        self.direct_out,
                        self.candidates,
                    );
            }
        }
        if total >= needle_len {
            let readable_from_base = (self.entries.data.readable() - base) as usize;
            let t = (self.entries.data.address + base) as *const u8;
            // SAFETY: `extract_contiguous_varchar_offsets` confirmed `base + total <= readable`
            // and `entries.data.address != 0`.
            unsafe {
                match needle_len {
                    1 => Self::scan_contiguous_ool::<1>(
                        self.needle,
                        t,
                        total,
                        readable_from_base,
                        &offs,
                        self.n,
                        self.min_len,
                        self.max_len,
                        self.direct_out,
                        self.candidates,
                    ),
                    2 => Self::scan_contiguous_ool::<2>(
                        self.needle,
                        t,
                        total,
                        readable_from_base,
                        &offs,
                        self.n,
                        self.min_len,
                        self.max_len,
                        self.direct_out,
                        self.candidates,
                    ),
                    _ => Self::scan_contiguous_ool::<3>(
                        self.needle,
                        t,
                        total,
                        readable_from_base,
                        &offs,
                        self.n,
                        self.min_len,
                        self.max_len,
                        self.direct_out,
                        self.candidates,
                    ),
                }
            }
        }
        BufferChunkStatus::Done
    }
}

/// SIMD task that scans one contiguous native `VARCHAR` chunk with a Teddy multi-needle prefilter.
struct VarcharMultiBufferScan<'a> {
    entries: VarcharEntries,
    start: usize,
    n: usize,
    min_len: usize,
    prefilter: &'a MultiPrefilter,
    candidates: &'a mut [u64; CANDIDATE_WORDS],
    is_all_ascii: &'a mut bool,
}

impl SimdTask for VarcharMultiBufferScan<'_> {
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> BufferChunkStatus {
        let Self {
            entries,
            start,
            n,
            min_len,
            prefilter,
            candidates,
            is_all_ascii,
        } = self;
        *is_all_ascii = false;
        if n == 0 || min_len == 0 {
            return if n == 0 {
                *is_all_ascii = true;
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let mut offs = [0u32; OFFS_LEN];
        // SAFETY: caller verified `start + n` lies within `entries.aux`.
        let layout = unsafe {
            extract_contiguous_varchar_offsets(entries, start, n, min_len, usize::MAX, &mut offs)
        };
        let (base, total, has_inlined, ascii) = match layout {
            ContiguousVarchar::Contiguous { base, total, has_inlined, is_all_ascii: ascii } => {
                (base, total, has_inlined, ascii)
            }
            ContiguousVarchar::Malformed(physical) => {
                return BufferChunkStatus::Malformed(physical);
            }
            ContiguousVarchar::NonContiguous => return BufferChunkStatus::Fallback,
        };
        *is_all_ascii = ascii;
        if has_inlined {
            let aux_base = entries.aux + (start * VarcharEntries::SIZE) as u64;
            for i in 0..n {
                // SAFETY: `i < n`.
                let [low, high] =
                    unsafe { read_at::<[u64; 2]>(aux_base, i * VarcharEntries::SIZE) };
                if low & 5 == 1 {
                    let size = ((low >> 4) & 0xF) as usize;
                    if size >= min_len {
                        let mut buf = [0u8; 16];
                        buf[..8].copy_from_slice(&low.to_le_bytes());
                        buf[8..].copy_from_slice(&high.to_le_bytes());
                        let text = &buf[1..1 + size];
                        if prefilter
                            .find(text, RegexSpan { start: 0, end: size })
                            .is_some()
                        {
                            candidates[i >> 6] |= 1u64 << (i & 63);
                        }
                    }
                }
            }
        }
        if total >= min_len {
            // SAFETY: `extract_contiguous_varchar_offsets` confirmed `base + total <= readable`.
            let buf =
                unsafe { slice::from_raw_parts((entries.data.address + base) as *const u8, total) };
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos < total {
                let Some(span) = prefilter.find(buf, RegexSpan { start: pos, end: total }) else {
                    break;
                };
                r = row_of_contiguous(&offs, r, n, span.start as u32);
                let row_start = offs[r] as usize;
                let row_end = offs[r + 1] as usize;
                let row_len = row_end - row_start;
                if row_len >= min_len {
                    if span.end <= row_end {
                        candidates[r >> 6] |= 1u64 << (r & 63);
                    } else if prefilter
                        .find(
                            &buf[span.start..row_end],
                            RegexSpan { start: 0, end: row_end - span.start },
                        )
                        .is_some()
                    {
                        // A boundary-crossing match may shadow a shorter needle inside row `r`.
                        candidates[r >> 6] |= 1u64 << (r & 63);
                    }
                }
                pos = row_end;
                r += 1;
            }
        }
        BufferChunkStatus::Done
    }
}

/// SIMD task that scans one contiguous native `VARCHAR` chunk for runs of `>= min_run` consecutive
/// bytes in `set` (e.g. `[0-9]{6}`) using `ByteSet::members` bit-shift prefiltering.
struct VarcharClassRunBufferScan<'a> {
    entries: VarcharEntries,
    start: usize,
    n: usize,
    set: &'a RegexByteSet,
    min_run: usize,
    candidates: &'a mut [u64; CANDIDATE_WORDS],
    is_all_ascii: &'a mut bool,
}

impl SimdTask for VarcharClassRunBufferScan<'_> {
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        let Self {
            entries,
            start,
            n,
            set,
            min_run,
            candidates,
            is_all_ascii,
        } = self;
        *is_all_ascii = false;
        if n == 0 || min_run < 2 {
            return if n == 0 {
                *is_all_ascii = true;
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let mut offs = [0u32; OFFS_LEN];
        // SAFETY: caller verified `start + n` lies within `entries.aux`.
        let layout = unsafe {
            extract_contiguous_varchar_offsets(entries, start, n, min_run, usize::MAX, &mut offs)
        };
        let (base, total, has_inlined, ascii) = match layout {
            ContiguousVarchar::Contiguous { base, total, has_inlined, is_all_ascii: ascii } => {
                (base, total, has_inlined, ascii)
            }
            ContiguousVarchar::Malformed(physical) => {
                return BufferChunkStatus::Malformed(physical);
            }
            ContiguousVarchar::NonContiguous => return BufferChunkStatus::Fallback,
        };
        *is_all_ascii = ascii;
        if has_inlined {
            let aux_base = entries.aux + (start * VarcharEntries::SIZE) as u64;
            for i in 0..n {
                // SAFETY: `i < n`.
                let [low, high] =
                    unsafe { read_at::<[u64; 2]>(aux_base, i * VarcharEntries::SIZE) };
                if low & 5 == 1 {
                    let size = ((low >> 4) & 0xF) as usize;
                    if size >= min_run {
                        let mut buf = [0u8; 16];
                        buf[..8].copy_from_slice(&low.to_le_bytes());
                        buf[8..].copy_from_slice(&high.to_le_bytes());
                        if set
                            .find_run_bytes(simd, &buf[1..1 + size], 0, min_run)
                            .is_some()
                        {
                            candidates[i >> 6] |= 1u64 << (i & 63);
                        }
                    }
                }
            }
        }
        if total >= min_run {
            // SAFETY: `extract_contiguous_varchar_offsets` confirmed `base + total <= readable`.
            let buf =
                unsafe { slice::from_raw_parts((entries.data.address + base) as *const u8, total) };
            let mut pos = 0usize;
            let mut r = 0usize;
            while pos + min_run <= total {
                let Some(hit) = set.find_run_bytes(simd, buf, pos, min_run) else {
                    break;
                };
                r = row_of_contiguous(&offs, r, n, hit as u32);
                let row_end = offs[r + 1] as usize;
                if hit + min_run <= row_end {
                    candidates[r >> 6] |= 1u64 << (r & 63);
                }
                pos = row_end;
                r += 1;
            }
        }
        BufferChunkStatus::Done
    }
}

/// SIMD task that scans one chunk of native `STRING` entries (UTF-16) for `needle`.
struct StringBufferScan<'a, const DIRECT_WRITE: bool, const HAS_FOLD: bool> {
    entries: StringEntries,
    start: usize,
    n: usize,
    min_len: usize,
    max_len: usize,
    needle: &'a SearchNeedle<Utf16>,
    direct_out: &'a mut [u8],
    candidates: &'a mut [u64; CANDIDATE_WORDS],
}

impl<const DIRECT_WRITE: bool, const HAS_FOLD: bool> SimdTask
    for StringBufferScan<'_, DIRECT_WRITE, HAS_FOLD>
{
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        let Self {
            entries,
            start,
            n,
            min_len,
            max_len,
            needle,
            direct_out,
            candidates,
        } = self;
        let readable = entries.data.readable();
        let needle_len = needle.len();
        if needle_len == 0 {
            return BufferChunkStatus::Fallback;
        }
        let mut ool_rows = [0u16; BUFFER_CHUNK];
        let mut ool_offs = [0u32; BUFFER_CHUNK];
        let mut ool_ends = [0u32; BUFFER_CHUNK];
        let mut ool_count = 0usize;
        let mut first_off = 0u64;
        let mut prev_end = 0u64;
        let mut total_bytes = 0u64;
        let mut has_ool = false;

        for i in 0..n {
            let physical = start + i;
            // SAFETY: caller verified `start + n` lies within `entries.aux`.
            let offset = unsafe { offset_at(entries.aux, physical) };
            let Some(len_addr) = entries.data.at(offset, 4) else {
                return BufferChunkStatus::Malformed(physical);
            };
            // SAFETY: `entries.data.at` confirmed 4 readable bytes.
            let len = unsafe { read_at::<i32>(len_addr, 0) };
            if len < 0 {
                if len != -1 {
                    return BufferChunkStatus::Malformed(physical);
                }
                continue;
            }
            let len_usize = len as usize;
            let byte_len = (len as u64) * 2;
            let text_off = offset + 4;
            let Some(end) = text_off
                .checked_add(byte_len)
                .filter(|&end| end <= readable)
            else {
                return BufferChunkStatus::Malformed(physical);
            };
            if len_usize < min_len || len_usize > max_len || len_usize == 0 {
                continue;
            }
            if !has_ool {
                first_off = text_off;
                prev_end = end;
                has_ool = true;
            } else if text_off < prev_end
                || ((text_off - first_off) & 1) != 0
                || ((end - first_off) >> 1) > u32::MAX as u64
            {
                return BufferChunkStatus::Fallback;
            } else {
                prev_end = end;
            }
            ool_rows[ool_count] = i as u16;
            ool_offs[ool_count] = ((text_off - first_off) >> 1) as u32;
            ool_ends[ool_count] = ((end - first_off) >> 1) as u32;
            ool_count += 1;
            total_bytes += byte_len;
        }

        if ool_count == 0 {
            return BufferChunkStatus::Done;
        }
        let span = prev_end - first_off;
        if entries.data.address == 0
            || span == 0
            || span
                > total_bytes
                    .saturating_mul(2)
                    .saturating_add(4096 + (n as u64) * 4)
        {
            return BufferChunkStatus::Fallback;
        }

        // SAFETY: `first_off <= prev_end <= readable <= entries.data.size` and `entries.data.address != 0`.
        let buf_bytes = unsafe {
            slice::from_raw_parts(
                (entries.data.address + first_off) as *const u8,
                span as usize,
            )
        };
        let buf = crate::kernel::expr::view::units_of::<Utf16>(buf_bytes);
        let ool_ends_slice = &ool_ends[..ool_count];
        let mut search_pos = 0usize;
        let mut row_idx = 0usize;
        while let Some(hit) = needle.find_in_buffer::<HAS_FOLD, _>(simd, buf, search_pos) {
            row_idx = advance_ool_row(ool_ends_slice, row_idx, hit);
            if row_idx >= ool_count {
                break;
            }
            let r_off = ool_offs[row_idx] as usize;
            let r_end = ool_ends[row_idx] as usize;
            if hit < r_off {
                search_pos = r_off;
                continue;
            }
            if hit + needle_len > r_end {
                row_idx += 1;
                if row_idx >= ool_count {
                    break;
                }
                search_pos = ool_offs[row_idx] as usize;
                continue;
            }
            let i = ool_rows[row_idx] as usize;
            if DIRECT_WRITE {
                direct_out[i] = 1;
            } else {
                candidates[i >> 6] |= 1u64 << (i & 63);
            }
            row_idx += 1;
            if row_idx >= ool_count {
                break;
            }
            search_pos = ool_offs[row_idx] as usize;
        }
        BufferChunkStatus::Done
    }
}

/// SIMD task that scans one chunk of native `STRING` entries (UTF-16) for runs of `>= min_run`
/// consecutive ASCII units in `set` (e.g. `[0-9]{6}`).
struct StringClassRunBufferScan<'a> {
    entries: StringEntries,
    start: usize,
    n: usize,
    set: &'a RegexByteSet,
    min_run: usize,
    candidates: &'a mut [u64; CANDIDATE_WORDS],
}

impl SimdTask for StringClassRunBufferScan<'_> {
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        let Self { entries, start, n, set, min_run, candidates } = self;
        if n == 0 || min_run < 2 {
            return if n == 0 {
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let readable = entries.data.readable();
        let mut ool_rows = [0u16; BUFFER_CHUNK];
        let mut ool_offs = [0u32; BUFFER_CHUNK];
        let mut ool_ends = [0u32; BUFFER_CHUNK];
        let mut ool_count = 0usize;
        let mut first_off = 0u64;
        let mut prev_end = 0u64;
        let mut total_bytes = 0u64;
        let mut has_ool = false;

        for i in 0..n {
            let physical = start + i;
            // SAFETY: caller verified `start + n` lies within `entries.aux`.
            let offset = unsafe { offset_at(entries.aux, physical) };
            let Some(len_addr) = entries.data.at(offset, 4) else {
                return BufferChunkStatus::Malformed(physical);
            };
            // SAFETY: `entries.data.at` confirmed 4 readable bytes.
            let len = unsafe { read_at::<i32>(len_addr, 0) };
            if len < 0 {
                if len != -1 {
                    return BufferChunkStatus::Malformed(physical);
                }
                continue;
            }
            let len_usize = len as usize;
            let byte_len = (len as u64) * 2;
            let text_off = offset + 4;
            let Some(end) = text_off
                .checked_add(byte_len)
                .filter(|&end| end <= readable)
            else {
                return BufferChunkStatus::Malformed(physical);
            };
            if len_usize < min_run {
                continue;
            }
            if !has_ool {
                first_off = text_off;
                prev_end = end;
                has_ool = true;
            } else if text_off < prev_end
                || ((text_off - first_off) & 1) != 0
                || ((end - first_off) >> 1) > u32::MAX as u64
            {
                return BufferChunkStatus::Fallback;
            } else {
                prev_end = end;
            }
            ool_rows[ool_count] = i as u16;
            ool_offs[ool_count] = ((text_off - first_off) >> 1) as u32;
            ool_ends[ool_count] = ((end - first_off) >> 1) as u32;
            ool_count += 1;
            total_bytes += byte_len;
        }

        if ool_count == 0 {
            return BufferChunkStatus::Done;
        }
        let span = prev_end - first_off;
        if entries.data.address == 0
            || span == 0
            || span
                > total_bytes
                    .saturating_mul(2)
                    .saturating_add(4096 + (n as u64) * 4)
        {
            return BufferChunkStatus::Fallback;
        }

        // SAFETY: `first_off <= prev_end <= readable` and `entries.data.address != 0`.
        let buf_bytes = unsafe {
            slice::from_raw_parts(
                (entries.data.address + first_off) as *const u8,
                span as usize,
            )
        };
        let buf = crate::kernel::expr::view::units_of::<Utf16>(buf_bytes);
        let ool_ends_slice = &ool_ends[..ool_count];
        let mut search_pos = 0usize;
        let mut row_idx = 0usize;
        while let Some(hit) = set.find_run_utf16(simd, buf, search_pos, min_run) {
            row_idx = advance_ool_row(ool_ends_slice, row_idx, hit);
            if row_idx >= ool_count {
                break;
            }
            let r_off = ool_offs[row_idx] as usize;
            let r_end = ool_ends[row_idx] as usize;
            if hit < r_off {
                search_pos = r_off;
                continue;
            }
            if hit + min_run > r_end {
                row_idx += 1;
                if row_idx >= ool_count {
                    break;
                }
                search_pos = ool_offs[row_idx] as usize;
                continue;
            }
            let i = ool_rows[row_idx] as usize;
            candidates[i >> 6] |= 1u64 << (i & 63);
            row_idx += 1;
            if row_idx >= ool_count {
                break;
            }
            search_pos = ool_offs[row_idx] as usize;
        }
        BufferChunkStatus::Done
    }
}

/// Backing memory spans for a `VARCHAR_SLICE` column: either a single contiguous buffer
/// (`desc.data`/`desc.data_size`) or an ordered list of `[start_addr, byte_len]` pages
/// (`desc.slice_pages`/`desc.slice_pages_count`).
#[derive(Copy, Clone)]
enum SliceBacking<'a> {
    Single { start: u64, end: u64 },
    Pages(&'a [[u64; 2]]),
}

impl<'a> SliceBacking<'a> {
    /// Resolves `desc`'s backing page spans, or `None` when none are declared or invalid.
    ///
    /// # Safety
    /// When `desc.slice_pages != 0 && desc.slice_pages_count > 0`, `desc.slice_pages` must point
    /// to `desc.slice_pages_count` readable `[u64; 2]` entries valid for `'a`.
    #[inline]
    unsafe fn from_desc(desc: &ColumnDesc) -> Option<Self> {
        if desc.data != 0 && desc.data_size > 0 {
            let readable = Data { address: desc.data, size: desc.data_size }.readable();
            let end = desc.data.checked_add(readable)?;
            return Some(Self::Single { start: desc.data, end });
        }
        if desc.slice_pages != 0 && desc.slice_pages_count > 0 {
            let count = usize::try_from(desc.slice_pages_count).ok()?;
            let bytes = count.checked_mul(size_of::<[u64; 2]>())?;
            if bytes > isize::MAX as usize
                || !(desc.slice_pages as usize).is_multiple_of(align_of::<[u64; 2]>())
            {
                return None;
            }
            // SAFETY: caller guarantees `desc.slice_pages` points to `count` aligned `[u64; 2]`
            // descriptors valid for the kernel call.
            let pages =
                unsafe { slice::from_raw_parts(desc.slice_pages as *const [u64; 2], count) };
            return Some(Self::Pages(pages));
        }
        None
    }

    #[inline(always)]
    fn page_bounds(&self, idx: usize) -> Option<(u64, u64)> {
        match *self {
            Self::Single { start, end } => (idx == 0).then_some((start, end)),
            Self::Pages(pages) => {
                let &[start, len] = pages.get(idx)?;
                if start == 0 || len == 0 || len > isize::MAX as u64 {
                    return None;
                }
                let end = start.checked_add(len)?;
                Some((start, end))
            }
        }
    }

    /// Finds a page containing `[address, addr_end)`, checking `cur_idx + 1` first for O(1)
    /// sequential page transitions.
    #[inline]
    fn find_page(&self, cur_idx: usize, address: u64, addr_end: u64) -> Option<(usize, u64, u64)> {
        let Self::Pages(pages) = *self else {
            return None;
        };
        let next = cur_idx.wrapping_add(1);
        if let Some((start, end)) = self.page_bounds(next) {
            if address >= start && addr_end <= end {
                return Some((next, start, end));
            }
        }
        for idx in 0..pages.len() {
            if idx == cur_idx || idx == next {
                continue;
            }
            if let Some((start, end)) = self.page_bounds(idx) {
                if address >= start && addr_end <= end {
                    return Some((idx, start, end));
                }
            }
        }
        None
    }
}

/// Callback invoked by [`for_each_slice_run`] for each contiguous single-page run of slices.
///
/// Implementations must mark [`on_run`](Self::on_run) `#[inline(always)]` so callers inside
/// `#[target_feature]` [`SimdTask`]s never emit outlined baseline-SSE closure helpers on x86-64.
trait SliceRunHandler {
    fn on_run(&mut self, buf: &[u8], ool_rows: &[u16], ool_offs: &[u32], ool_ends: &[u32]);
}

/// Scans rows `[start, start + n)` of a `VARCHAR_SLICE` column and invokes `handler` on each
/// contiguous monotonic byte span within a single backing page. Crossing a page boundary flushes
/// the accumulated run on the old page and opens a new run on the next page.
///
/// # Safety
/// `start + n` lies within `entries.aux` and every page in `backing` stays valid for this call.
#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn for_each_slice_run(
    entries: SliceEntries,
    backing: SliceBacking<'_>,
    cur_page: &mut usize,
    start: usize,
    n: usize,
    min_len: usize,
    max_len: usize,
    handler: &mut impl SliceRunHandler,
) -> Result<bool, BufferChunkStatus> {
    let Some((mut page_start, mut page_end)) = backing.page_bounds(*cur_page) else {
        return Err(BufferChunkStatus::Fallback);
    };
    let mut ool_rows = [0u16; BUFFER_CHUNK];
    let mut ool_offs = [0u32; BUFFER_CHUNK];
    let mut ool_ends = [0u32; BUFFER_CHUNK];
    let mut ool_count = 0usize;
    let mut first_off = 0u64;
    let mut prev_end = 0u64;
    let mut total_bytes = 0u64;
    let mut has_ool = false;
    let mut is_all_ascii = true;

    for i in 0..=n {
        let next_entry = if i < n {
            let physical = start + i;
            // SAFETY: caller verified `start + n` lies within `entries.aux`.
            let [low, address] =
                unsafe { read_at::<[u64; 2]>(entries.aux, physical * SliceEntries::SIZE) };
            if low & VARCHAR_NULL != 0 {
                continue;
            }
            let size = (low as u32 >> 4) as usize;
            if size < min_len || size > max_len || size == 0 {
                continue;
            }
            if low & VARCHAR_ASCII == 0 {
                is_all_ascii = false;
            }
            if address == 0 {
                return Err(BufferChunkStatus::Malformed(physical));
            }
            let Some(addr_end) = address.checked_add(size as u64) else {
                return Err(BufferChunkStatus::Malformed(physical));
            };
            Some((address, addr_end, size))
        } else {
            None
        };

        let needs_flush = match next_entry {
            None => true,
            Some((address, addr_end, _)) => address < page_start || addr_end > page_end,
        };
        if needs_flush {
            if ool_count > 0 {
                let span = prev_end - first_off;
                if page_start == 0
                    || span == 0
                    || span > total_bytes.saturating_mul(2).saturating_add(4096)
                {
                    return Err(BufferChunkStatus::Fallback);
                }
                // SAFETY: `first_off <= prev_end <= page_end - page_start` inside one page.
                let buf = unsafe {
                    slice::from_raw_parts((page_start + first_off) as *const u8, span as usize)
                };
                handler.on_run(
                    buf,
                    &ool_rows[..ool_count],
                    &ool_offs[..ool_count],
                    &ool_ends[..ool_count],
                );
                ool_count = 0;
                has_ool = false;
                total_bytes = 0;
            }
            let Some((address, addr_end, _)) = next_entry else {
                break;
            };
            let Some((next_idx, next_start, next_end)) =
                backing.find_page(*cur_page, address, addr_end)
            else {
                return Err(BufferChunkStatus::Fallback);
            };
            *cur_page = next_idx;
            page_start = next_start;
            page_end = next_end;
        }
        let Some((address, addr_end, size)) = next_entry else {
            break;
        };
        let off = address - page_start;
        let end = addr_end - page_start;
        if !has_ool {
            first_off = off;
            prev_end = end;
            has_ool = true;
        } else if off < prev_end || end - first_off > u32::MAX as u64 {
            return Err(BufferChunkStatus::Fallback);
        } else {
            prev_end = end;
        }
        ool_rows[ool_count] = i as u16;
        ool_offs[ool_count] = (off - first_off) as u32;
        ool_ends[ool_count] = (end - first_off) as u32;
        ool_count += 1;
        total_bytes += size as u64;
    }

    Ok(is_all_ascii)
}

/// SIMD task that scans one chunk of contiguous `VARCHAR_SLICE` entries across one or more
/// backing pages described by `backing`.
struct SliceBufferScan<'a, const DIRECT_WRITE: bool, const HAS_FOLD: bool> {
    entries: SliceEntries,
    backing: SliceBacking<'a>,
    cur_page: &'a mut usize,
    start: usize,
    n: usize,
    min_len: usize,
    max_len: usize,
    needle: &'a SearchNeedle<Utf8>,
    direct_out: &'a mut [u8],
    candidates: &'a mut [u64; CANDIDATE_WORDS],
}

impl<const DIRECT_WRITE: bool, const HAS_FOLD: bool> SimdTask
    for SliceBufferScan<'_, DIRECT_WRITE, HAS_FOLD>
{
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        struct NeedleHandler<'a, S: Simd, const DIRECT_WRITE: bool, const HAS_FOLD: bool> {
            simd: S,
            needle: &'a SearchNeedle<Utf8>,
            needle_len: usize,
            direct_out: &'a mut [u8],
            candidates: &'a mut [u64; CANDIDATE_WORDS],
        }
        impl<S: Simd, const DIRECT_WRITE: bool, const HAS_FOLD: bool> SliceRunHandler
            for NeedleHandler<'_, S, DIRECT_WRITE, HAS_FOLD>
        {
            #[inline(always)]
            fn on_run(&mut self, buf: &[u8], ool_rows: &[u16], ool_offs: &[u32], ool_ends: &[u32]) {
                let ool_count = ool_rows.len();
                let mut search_pos = 0usize;
                let mut row_idx = 0usize;
                while let Some(hit) = self
                    .needle
                    .find_in_buffer::<HAS_FOLD, _>(self.simd, buf, search_pos)
                {
                    row_idx = advance_ool_row(ool_ends, row_idx, hit);
                    if row_idx >= ool_count {
                        break;
                    }
                    let r_off = ool_offs[row_idx] as usize;
                    let r_end = ool_ends[row_idx] as usize;
                    if hit < r_off {
                        search_pos = r_off;
                        continue;
                    }
                    if hit + self.needle_len > r_end {
                        row_idx += 1;
                        if row_idx >= ool_count {
                            break;
                        }
                        search_pos = ool_offs[row_idx] as usize;
                        continue;
                    }
                    let i = ool_rows[row_idx] as usize;
                    if DIRECT_WRITE {
                        self.direct_out[i] = 1;
                    } else {
                        self.candidates[i >> 6] |= 1u64 << (i & 63);
                    }
                    row_idx += 1;
                    if row_idx >= ool_count {
                        break;
                    }
                    search_pos = ool_offs[row_idx] as usize;
                }
            }
        }

        let Self {
            entries,
            backing,
            cur_page,
            start,
            n,
            min_len,
            max_len,
            needle,
            direct_out,
            candidates,
        } = self;
        let needle_len = needle.len();
        if needle_len == 0 {
            return BufferChunkStatus::Fallback;
        }
        let mut handler = NeedleHandler::<S, DIRECT_WRITE, HAS_FOLD> {
            simd,
            needle,
            needle_len,
            direct_out,
            candidates,
        };
        // SAFETY: caller verified `start + n` lies within `entries.aux` and `backing` is live.
        let res = unsafe {
            for_each_slice_run(
                entries,
                backing,
                cur_page,
                start,
                n,
                min_len,
                max_len,
                &mut handler,
            )
        };
        match res {
            Ok(_) => BufferChunkStatus::Done,
            Err(status) => status,
        }
    }
}

/// SIMD task that scans one contiguous `VARCHAR_SLICE` chunk across one or more backing pages
/// with a Teddy multi-needle prefilter.
struct SliceMultiBufferScan<'a> {
    entries: SliceEntries,
    backing: SliceBacking<'a>,
    cur_page: &'a mut usize,
    start: usize,
    n: usize,
    min_len: usize,
    prefilter: &'a MultiPrefilter,
    candidates: &'a mut [u64; CANDIDATE_WORDS],
    is_all_ascii: &'a mut bool,
}

impl SimdTask for SliceMultiBufferScan<'_> {
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) -> BufferChunkStatus {
        struct MultiHandler<'a> {
            prefilter: &'a MultiPrefilter,
            candidates: &'a mut [u64; CANDIDATE_WORDS],
        }
        impl SliceRunHandler for MultiHandler<'_> {
            #[inline(always)]
            fn on_run(&mut self, buf: &[u8], ool_rows: &[u16], ool_offs: &[u32], ool_ends: &[u32]) {
                let ool_count = ool_rows.len();
                let total = buf.len();
                let mut pos = 0usize;
                let mut row_idx = 0usize;
                while pos < total {
                    let Some(span) = self
                        .prefilter
                        .find(buf, RegexSpan { start: pos, end: total })
                    else {
                        break;
                    };
                    row_idx = advance_ool_row(ool_ends, row_idx, span.start);
                    if row_idx >= ool_count {
                        break;
                    }
                    let r_off = ool_offs[row_idx] as usize;
                    let r_end = ool_ends[row_idx] as usize;
                    if span.start < r_off {
                        pos = r_off;
                        continue;
                    }
                    let i = ool_rows[row_idx] as usize;
                    if span.end <= r_end
                        || self
                            .prefilter
                            .find(
                                &buf[span.start..r_end],
                                RegexSpan { start: 0, end: r_end - span.start },
                            )
                            .is_some()
                    {
                        self.candidates[i >> 6] |= 1u64 << (i & 63);
                    }
                    row_idx += 1;
                    if row_idx >= ool_count {
                        break;
                    }
                    pos = ool_offs[row_idx] as usize;
                }
            }
        }

        let Self {
            entries,
            backing,
            cur_page,
            start,
            n,
            min_len,
            prefilter,
            candidates,
            is_all_ascii,
        } = self;
        *is_all_ascii = false;
        if n == 0 || min_len == 0 {
            return if n == 0 {
                *is_all_ascii = true;
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let mut handler = MultiHandler { prefilter, candidates };
        // SAFETY: caller verified `start + n` lies within `entries.aux` and `backing` is live.
        let res = unsafe {
            for_each_slice_run(
                entries,
                backing,
                cur_page,
                start,
                n,
                min_len,
                usize::MAX,
                &mut handler,
            )
        };
        match res {
            Ok(ascii) => {
                *is_all_ascii = ascii;
                BufferChunkStatus::Done
            }
            Err(status) => status,
        }
    }
}

/// SIMD task that scans one contiguous `VARCHAR_SLICE` chunk across one or more backing pages
/// for runs of `>= min_run` consecutive bytes in `set` (e.g. `[0-9]{6}`).
struct SliceClassRunBufferScan<'a> {
    entries: SliceEntries,
    backing: SliceBacking<'a>,
    cur_page: &'a mut usize,
    start: usize,
    n: usize,
    set: &'a RegexByteSet,
    min_run: usize,
    candidates: &'a mut [u64; CANDIDATE_WORDS],
    is_all_ascii: &'a mut bool,
}

impl SimdTask for SliceClassRunBufferScan<'_> {
    type Output = BufferChunkStatus;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> BufferChunkStatus {
        struct ClassRunHandler<'a, S: Simd> {
            simd: S,
            set: &'a RegexByteSet,
            min_run: usize,
            candidates: &'a mut [u64; CANDIDATE_WORDS],
        }
        impl<S: Simd> SliceRunHandler for ClassRunHandler<'_, S> {
            #[inline(always)]
            fn on_run(&mut self, buf: &[u8], ool_rows: &[u16], ool_offs: &[u32], ool_ends: &[u32]) {
                let ool_count = ool_rows.len();
                let mut search_pos = 0usize;
                let mut row_idx = 0usize;
                while let Some(hit) =
                    self.set
                        .find_run_bytes(self.simd, buf, search_pos, self.min_run)
                {
                    row_idx = advance_ool_row(ool_ends, row_idx, hit);
                    if row_idx >= ool_count {
                        break;
                    }
                    let r_off = ool_offs[row_idx] as usize;
                    let r_end = ool_ends[row_idx] as usize;
                    if hit < r_off {
                        search_pos = r_off;
                        continue;
                    }
                    if hit + self.min_run > r_end {
                        row_idx += 1;
                        if row_idx >= ool_count {
                            break;
                        }
                        search_pos = ool_offs[row_idx] as usize;
                        continue;
                    }
                    let i = ool_rows[row_idx] as usize;
                    self.candidates[i >> 6] |= 1u64 << (i & 63);
                    row_idx += 1;
                    if row_idx >= ool_count {
                        break;
                    }
                    search_pos = ool_offs[row_idx] as usize;
                }
            }
        }

        let Self {
            entries,
            backing,
            cur_page,
            start,
            n,
            set,
            min_run,
            candidates,
            is_all_ascii,
        } = self;
        *is_all_ascii = false;
        if n == 0 || min_run < 2 {
            return if n == 0 {
                *is_all_ascii = true;
                BufferChunkStatus::Done
            } else {
                BufferChunkStatus::Fallback
            };
        }
        let mut handler = ClassRunHandler { simd, set, min_run, candidates };
        // SAFETY: caller verified `start + n` lies within `entries.aux` and `backing` is live.
        let res = unsafe {
            for_each_slice_run(
                entries,
                backing,
                cur_page,
                start,
                n,
                min_run,
                usize::MAX,
                &mut handler,
            )
        };
        match res {
            Ok(ascii) => {
                *is_all_ascii = ascii;
                BufferChunkStatus::Done
            }
            Err(status) => status,
        }
    }
}

/// Visits every set bit `i` in `candidates` in ascending order.
#[inline(always)]
fn for_each_candidate(
    candidates: &[u64; CANDIDATE_WORDS],
    mut f: impl FnMut(usize) -> KernelResult<()>,
) -> KernelResult<()> {
    for (word_idx, &word) in candidates.iter().enumerate() {
        let mut bits = word;
        let base = word_idx << 6;
        while bits != 0 {
            let bit = bits.trailing_zeros() as usize;
            bits &= bits - 1;
            f(base + bit)?;
        }
    }
    Ok(())
}

/// Slices the ascending `sel_rows` entries belonging to `[chunk_start, chunk_end)` and advances
/// `pos`.
#[inline(always)]
fn next_chunk_sel<'a>(sel_rows: &'a [u32], pos: &mut usize, chunk_end: usize) -> &'a [u32] {
    let start = *pos;
    let mut end = start;
    while end < sel_rows.len() && (sel_rows[end] as usize) < chunk_end {
        end += 1;
    }
    *pos = end;
    &sel_rows[start..end]
}

/// Builds a 1024-bit mask of rows in `chunk_sel` relative to `chunk_start`.
#[inline(always)]
fn build_chunk_sel_mask(chunk_sel: &[u32], chunk_start: usize) -> [u64; CANDIDATE_WORDS] {
    let mut mask = [0u64; CANDIDATE_WORDS];
    for &r in chunk_sel {
        let i = r as usize - chunk_start;
        mask[i >> 6] |= 1u64 << (i & 63);
    }
    mask
}

/// Outcome of attempting a buffer-oriented substring match fast path.
pub enum BufferOutcome {
    /// The layout or mapping is ineligible; fall back to row-by-row `load_pattern_matches_cached`.
    Unhandled,
    /// The buffer path populated `out`. Holds `Some(candidate_count)` when every chunk ran the
    /// candidate prefilter without fallback, or `None` when no exact candidate count was measured.
    Handled(Option<usize>),
}

/// Evaluates `load_substring_matches` over native `VarcharEntries`. Returns
/// `Ok(BufferOutcome::Unhandled)` when the mapping is not a unit-stride run so the caller falls
/// back to `load_pattern_matches`.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
unsafe fn match_varchar_buffer<
    E: SearchEncoding,
    const CHECKED: bool,
    const EXACT_CONTAINS: bool,
>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    needle: &SearchNeedle<Utf8>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<BufferOutcome> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<VarcharEntries>(desc, column, cx) }?;
    let Mapping::Run { start, step: 1 } = mapping else {
        return Ok(BufferOutcome::Unhandled);
    };
    let start = start as usize;
    let rows = cx.rows;
    let values = out.dense::<u8>(rows)?;
    values.fill(0);
    let min_len = head.min_len as usize;
    let max_len = head.max_len as usize;
    let sel_rows = match cx.sel {
        Sel::All(_) => None,
        Sel::Rows(list) => Some(list),
    };
    let mut sel_pos = 0usize;
    let mut candidate_total = 0usize;
    let mut has_fallback = false;
    let mut chunk_start = 0usize;
    while chunk_start < rows {
        let n = (rows - chunk_start).min(BUFFER_CHUNK);
        let chunk_sel = sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
        if chunk_sel.is_some_and(|list| list.is_empty()) {
            chunk_start += n;
            continue;
        }
        let mut candidates = [0u64; CANDIDATE_WORDS];
        let direct_out = &mut values[chunk_start..chunk_start + n];
        let status = match (EXACT_CONTAINS && !CHECKED, needle.has_fold()) {
            (true, false) => dispatch(
                cx.tier,
                VarcharBufferScan::<true, false> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (true, true) => dispatch(
                cx.tier,
                VarcharBufferScan::<true, true> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, false) => dispatch(
                cx.tier,
                VarcharBufferScan::<false, false> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, true) => dispatch(
                cx.tier,
                VarcharBufferScan::<false, true> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
        };
        match status {
            BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                return Err(outside(desc, column, physical));
            }
            BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                has_fallback = true;
                direct_out.fill(0);
                if let Err(physical) = dispatch(
                    cx.tier,
                    VarcharBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: true,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done if !(EXACT_CONTAINS && !CHECKED) => {
                if let Some(list) = chunk_sel {
                    let mask = build_chunk_sel_mask(list, chunk_start);
                    for w in 0..CANDIDATE_WORDS {
                        candidates[w] &= mask[w];
                    }
                }
                for &word in &candidates {
                    candidate_total += word.count_ones() as usize;
                }
                if let Err(physical) = dispatch(
                    cx.tier,
                    VarcharBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel: None,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: false,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done => {}
        }
        chunk_start += n;
    }
    let measured = if has_fallback || (EXACT_CONTAINS && !CHECKED) {
        None
    } else {
        Some(candidate_total)
    };
    Ok(BufferOutcome::Handled(measured))
}

/// Evaluates `load_multi_contains_matches_cached` over contiguous native `VarcharEntries`.
///
/// # Safety
/// As for [`load`].
unsafe fn match_varchar_multi_buffer(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    prefilter: &MultiPrefilter,
    min_len: usize,
    needles: &[SearchNeedle<Utf8>],
    out: &mut Vector,
) -> KernelResult<bool> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<VarcharEntries>(desc, column, cx) }?;
    let Mapping::Run { start, step: 1 } = mapping else {
        return Ok(false);
    };
    let start = start as usize;
    let rows = cx.rows;
    let values = out.dense::<u8>(rows)?;
    values.fill(0);
    let sel_rows = match cx.sel {
        Sel::All(_) => None,
        Sel::Rows(list) => Some(list),
    };
    #[derive(Copy, Clone)]
    struct MultiVerify<'a>(&'a [SearchNeedle<Utf8>]);
    impl TextPred<u8> for MultiVerify<'_> {
        #[inline(always)]
        fn test<S: Simd>(self, simd: S, text: &[u8], _: bool) -> bool {
            self.0.iter().any(|n| n.find_with(simd, text, 0).is_some())
        }
    }
    let mut sel_pos = 0usize;
    let mut chunk_start = 0usize;
    while chunk_start < rows {
        let n = (rows - chunk_start).min(BUFFER_CHUNK);
        let chunk_sel = sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
        if chunk_sel.is_some_and(|list| list.is_empty()) {
            chunk_start += n;
            continue;
        }
        let mut candidates = [0u64; CANDIDATE_WORDS];
        let direct_out = &mut values[chunk_start..chunk_start + n];
        let mut is_all_ascii = false;
        let status = dispatch(
            cx.tier,
            VarcharMultiBufferScan {
                entries,
                start: start + chunk_start,
                n,
                min_len,
                prefilter,
                candidates: &mut candidates,
                is_all_ascii: &mut is_all_ascii,
            },
        );
        match status {
            BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                return Err(outside(desc, column, physical));
            }
            BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                if let Err(physical) = dispatch(
                    cx.tier,
                    VarcharBufferVerify::<Utf8, _, _, false, false> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel,
                        min_len,
                        max_len: usize::MAX,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: true,
                        f: MultiVerify(needles),
                        is_valid: #[inline(always)]
                        |_: &[u8]| true,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done => {
                if let Some(list) = chunk_sel {
                    let mask = build_chunk_sel_mask(list, chunk_start);
                    for w in 0..CANDIDATE_WORDS {
                        candidates[w] &= mask[w];
                    }
                }
                // `MultiPrefilter::new` matches the exact literal needles without truncation,
                // so every candidate row is already confirmed.
                for (word_idx, &word) in candidates.iter().enumerate() {
                    let mut bits = word;
                    let base = word_idx << 6;
                    while bits != 0 {
                        let i = base + bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        direct_out[i] = 1;
                    }
                }
            }
        }
        chunk_start += n;
    }
    Ok(true)
}

struct VarcharBufferVerify<'a, E, F, V, const CHECKED: bool, const EXACT_CONTAINS: bool> {
    entries: VarcharEntries,
    start: usize,
    chunk_start: usize,
    chunk_sel: Option<&'a [u32]>,
    min_len: usize,
    max_len: usize,
    direct_out: &'a mut [u8],
    candidates: &'a [u64; CANDIDATE_WORDS],
    is_fallback: bool,
    f: F,
    is_valid: V,
    encoding: std::marker::PhantomData<E>,
}

impl<
        E: SearchEncoding,
        F: TextPred<E::Unit>,
        V: Fn(&[E::Unit]) -> bool + Copy,
        const CHECKED: bool,
        const EXACT_CONTAINS: bool,
    > SimdTask for VarcharBufferVerify<'_, E, F, V, CHECKED, EXACT_CONTAINS>
{
    type Output = Result<(), usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Result<(), usize> {
        if self.is_fallback {
            let out_len = self.direct_out.len();
            let mut eval_one = #[inline(always)]
            |i: usize| -> Result<(), usize> {
                let physical = self.start + i;
                // SAFETY: `mapping` guarantees `physical` lies in `entries`.
                let first =
                    unsafe { read_at::<u32>(self.entries.aux, physical * VarcharEntries::SIZE) };
                if first & (VARCHAR_NULL as u32) != 0 {
                    return Ok(());
                }
                let is_inlined = first & (VARCHAR_INLINED as u32) != 0;
                let len = if is_inlined {
                    (first >> 4) & 0xF
                } else {
                    first >> 4
                } as usize;
                if len < self.min_len || len > self.max_len {
                    return Ok(());
                }
                // SAFETY: `physical` lies in `entries`.
                let Some((bytes, is_ascii)) = (unsafe { self.entries.text(physical) }) else {
                    return Err(physical);
                };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched = self.f.test(simd, units, is_ascii)
                    && (!CHECKED || is_ascii || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
                Ok(())
            };
            if let Some(list) = self.chunk_sel {
                for &r in list {
                    eval_one(r as usize - self.chunk_start)?;
                }
            } else {
                for i in 0..out_len {
                    eval_one(i)?;
                }
            }
            return Ok(());
        }
        for (word_idx, &word) in self.candidates.iter().enumerate() {
            let mut bits = word;
            let base = word_idx << 6;
            while bits != 0 {
                let i = base + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let physical = self.start + i;
                // SAFETY: `physical` lies in `entries` and passed bounds check in Sub-pass 1.
                let Some((bytes, is_ascii)) = (unsafe { self.entries.text(physical) }) else {
                    return Err(physical);
                };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched = (EXACT_CONTAINS || self.f.test(simd, units, is_ascii))
                    && (!CHECKED || is_ascii || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
            }
        }
        Ok(())
    }
}

/// Evaluates `load_substring_matches` over native `StringEntries`.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
unsafe fn match_string_buffer<
    E: SearchEncoding,
    const CHECKED: bool,
    const EXACT_CONTAINS: bool,
>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    needle: &SearchNeedle<Utf16>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<BufferOutcome> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<StringEntries>(desc, column, cx) }?;
    let Mapping::Run { start, step: 1 } = mapping else {
        return Ok(BufferOutcome::Unhandled);
    };
    let start = start as usize;
    let rows = cx.rows;
    let values = out.dense::<u8>(rows)?;
    values.fill(0);
    let min_len = head.min_len as usize;
    let max_len = head.max_len as usize;
    let sel_rows = match cx.sel {
        Sel::All(_) => None,
        Sel::Rows(list) => Some(list),
    };
    let mut sel_pos = 0usize;
    let mut candidate_total = 0usize;
    let mut has_fallback = false;
    let mut chunk_start = 0usize;
    while chunk_start < rows {
        let n = (rows - chunk_start).min(BUFFER_CHUNK);
        let chunk_sel = sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
        if chunk_sel.is_some_and(|list| list.is_empty()) {
            chunk_start += n;
            continue;
        }
        let mut candidates = [0u64; CANDIDATE_WORDS];
        let direct_out = &mut values[chunk_start..chunk_start + n];
        let status = match (EXACT_CONTAINS && !CHECKED, needle.has_fold()) {
            (true, false) => dispatch(
                cx.tier,
                StringBufferScan::<true, false> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (true, true) => dispatch(
                cx.tier,
                StringBufferScan::<true, true> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, false) => dispatch(
                cx.tier,
                StringBufferScan::<false, false> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, true) => dispatch(
                cx.tier,
                StringBufferScan::<false, true> {
                    entries,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
        };
        match status {
            BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                return Err(outside(desc, column, physical));
            }
            BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                has_fallback = true;
                direct_out.fill(0);
                if let Err(physical) = dispatch(
                    cx.tier,
                    StringBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: true,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done if !(EXACT_CONTAINS && !CHECKED) => {
                if let Some(list) = chunk_sel {
                    let mask = build_chunk_sel_mask(list, chunk_start);
                    for w in 0..CANDIDATE_WORDS {
                        candidates[w] &= mask[w];
                    }
                }
                for &word in &candidates {
                    candidate_total += word.count_ones() as usize;
                }
                if let Err(physical) = dispatch(
                    cx.tier,
                    StringBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel: None,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: false,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done => {}
        }
        chunk_start += n;
    }
    let measured = if has_fallback || (EXACT_CONTAINS && !CHECKED) {
        None
    } else {
        Some(candidate_total)
    };
    Ok(BufferOutcome::Handled(measured))
}

struct StringBufferVerify<'a, E, F, V, const CHECKED: bool, const EXACT_CONTAINS: bool> {
    entries: StringEntries,
    start: usize,
    chunk_start: usize,
    chunk_sel: Option<&'a [u32]>,
    min_len: usize,
    max_len: usize,
    direct_out: &'a mut [u8],
    candidates: &'a [u64; CANDIDATE_WORDS],
    is_fallback: bool,
    f: F,
    is_valid: V,
    encoding: std::marker::PhantomData<E>,
}

impl<
        E: SearchEncoding,
        F: TextPred<E::Unit>,
        V: Fn(&[E::Unit]) -> bool + Copy,
        const CHECKED: bool,
        const EXACT_CONTAINS: bool,
    > SimdTask for StringBufferVerify<'_, E, F, V, CHECKED, EXACT_CONTAINS>
{
    type Output = Result<(), usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Result<(), usize> {
        if self.is_fallback {
            let out_len = self.direct_out.len();
            let mut eval_one = #[inline(always)]
            |i: usize| -> Result<(), usize> {
                let physical = self.start + i;
                // SAFETY: `physical` lies in `entries`.
                let offset = unsafe { offset_at(self.entries.aux, physical) };
                let Some(at) = self.entries.data.at(offset, 4) else {
                    return Err(physical);
                };
                // SAFETY: 4 readable bytes at `at`.
                let len = unsafe { read_at::<i32>(at, 0) };
                if len < 0 {
                    if len != -1 {
                        return Err(physical);
                    }
                    return Ok(());
                }
                let Some(units_addr) = self.entries.data.at(offset + 4, (len as u64) * 2) else {
                    return Err(physical);
                };
                let len_usize = len as usize;
                if len_usize < self.min_len || len_usize > self.max_len {
                    return Ok(());
                }
                // SAFETY: `entries.data.at` confirmed `len * 2` bytes.
                let bytes =
                    unsafe { slice::from_raw_parts(units_addr as *const u8, len_usize * 2) };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched =
                    self.f.test(simd, units, false) && (!CHECKED || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
                Ok(())
            };
            if let Some(list) = self.chunk_sel {
                for &r in list {
                    eval_one(r as usize - self.chunk_start)?;
                }
            } else {
                for i in 0..out_len {
                    eval_one(i)?;
                }
            }
            return Ok(());
        }
        for (word_idx, &word) in self.candidates.iter().enumerate() {
            let mut bits = word;
            let base = word_idx << 6;
            while bits != 0 {
                let i = base + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let physical = self.start + i;
                // SAFETY: validated in Sub-pass 1.
                let offset = unsafe { offset_at(self.entries.aux, physical) };
                let Some(at) = self.entries.data.at(offset, 4) else {
                    return Err(physical);
                };
                // SAFETY: 4 readable bytes at `at`.
                let len = unsafe { read_at::<i32>(at, 0) } as usize;
                let Some(units_addr) = self.entries.data.at(offset + 4, (len as u64) * 2) else {
                    return Err(physical);
                };
                // SAFETY: `entries.data.at` confirmed `len * 2` bytes.
                let bytes = unsafe { slice::from_raw_parts(units_addr as *const u8, len * 2) };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched = (EXACT_CONTAINS || self.f.test(simd, units, false))
                    && (!CHECKED || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
            }
        }
        Ok(())
    }
}

/// Evaluates `load_substring_matches` over contiguous `SliceEntries` pointing into `desc.data`.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
unsafe fn match_slice_buffer<E: SearchEncoding, const CHECKED: bool, const EXACT_CONTAINS: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    needle: &SearchNeedle<Utf8>,
    f: impl TextPred<E::Unit>,
    is_valid: impl Fn(&[E::Unit]) -> bool + Copy,
    out: &mut Vector,
) -> KernelResult<BufferOutcome> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<SliceEntries>(desc, column, cx) }?;
    let Mapping::Run { start, step: 1 } = mapping else {
        return Ok(BufferOutcome::Unhandled);
    };
    let Some(backing) = (unsafe { SliceBacking::from_desc(desc) }) else {
        return Ok(BufferOutcome::Unhandled);
    };
    let start = start as usize;
    let rows = cx.rows;
    let values = out.dense::<u8>(rows)?;
    values.fill(0);
    let min_len = head.min_len as usize;
    let max_len = head.max_len as usize;
    let sel_rows = match cx.sel {
        Sel::All(_) => None,
        Sel::Rows(list) => Some(list),
    };
    let mut sel_pos = 0usize;
    let mut candidate_total = 0usize;
    let mut has_fallback = false;
    let mut cur_page = 0usize;
    let mut chunk_start = 0usize;
    while chunk_start < rows {
        let n = (rows - chunk_start).min(BUFFER_CHUNK);
        let chunk_sel = sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
        if chunk_sel.is_some_and(|list| list.is_empty()) {
            chunk_start += n;
            continue;
        }
        let mut candidates = [0u64; CANDIDATE_WORDS];
        let direct_out = &mut values[chunk_start..chunk_start + n];
        let status = match (EXACT_CONTAINS && !CHECKED, needle.has_fold()) {
            (true, false) => dispatch(
                cx.tier,
                SliceBufferScan::<true, false> {
                    entries,
                    backing,
                    cur_page: &mut cur_page,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (true, true) => dispatch(
                cx.tier,
                SliceBufferScan::<true, true> {
                    entries,
                    backing,
                    cur_page: &mut cur_page,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, false) => dispatch(
                cx.tier,
                SliceBufferScan::<false, false> {
                    entries,
                    backing,
                    cur_page: &mut cur_page,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
            (false, true) => dispatch(
                cx.tier,
                SliceBufferScan::<false, true> {
                    entries,
                    backing,
                    cur_page: &mut cur_page,
                    start: start + chunk_start,
                    n,
                    min_len,
                    max_len,
                    needle,
                    direct_out,
                    candidates: &mut candidates,
                },
            ),
        };
        match status {
            BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                return Err(outside(desc, column, physical));
            }
            BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                has_fallback = true;
                direct_out.fill(0);
                if let Err(physical) = dispatch(
                    cx.tier,
                    SliceBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: true,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done if !(EXACT_CONTAINS && !CHECKED) => {
                if let Some(list) = chunk_sel {
                    let mask = build_chunk_sel_mask(list, chunk_start);
                    for w in 0..CANDIDATE_WORDS {
                        candidates[w] &= mask[w];
                    }
                }
                for &word in &candidates {
                    candidate_total += word.count_ones() as usize;
                }
                if let Err(physical) = dispatch(
                    cx.tier,
                    SliceBufferVerify::<E, _, _, CHECKED, EXACT_CONTAINS> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel: None,
                        min_len,
                        max_len,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: false,
                        f,
                        is_valid,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done => {}
        }
        chunk_start += n;
    }
    let measured = if has_fallback || (EXACT_CONTAINS && !CHECKED) {
        None
    } else {
        Some(candidate_total)
    };
    Ok(BufferOutcome::Handled(measured))
}

/// Evaluates `load_multi_contains_matches_cached` over `VARCHAR_SLICE` columns backed by one or
/// more contiguous pages using Teddy multi-needle SIMD scanning.
///
/// # Safety
/// As for [`load`].
unsafe fn match_slice_multi_buffer(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    prefilter: &MultiPrefilter,
    min_len: usize,
    needles: &[SearchNeedle<Utf8>],
    out: &mut Vector,
) -> KernelResult<bool> {
    // SAFETY: forwarded to the caller.
    let (entries, mapping) = unsafe { entries_of::<SliceEntries>(desc, column, cx) }?;
    let Mapping::Run { start, step: 1 } = mapping else {
        return Ok(false);
    };
    let Some(backing) = (unsafe { SliceBacking::from_desc(desc) }) else {
        return Ok(false);
    };
    let start = start as usize;
    let rows = cx.rows;
    let values = out.dense::<u8>(rows)?;
    values.fill(0);
    let sel_rows = match cx.sel {
        Sel::All(_) => None,
        Sel::Rows(list) => Some(list),
    };
    #[derive(Copy, Clone)]
    struct MultiVerify<'a>(&'a [SearchNeedle<Utf8>]);
    impl TextPred<u8> for MultiVerify<'_> {
        #[inline(always)]
        fn test<S: Simd>(self, simd: S, text: &[u8], _: bool) -> bool {
            self.0.iter().any(|n| n.find_with(simd, text, 0).is_some())
        }
    }
    let mut sel_pos = 0usize;
    let mut cur_page = 0usize;
    let mut chunk_start = 0usize;
    while chunk_start < rows {
        let n = (rows - chunk_start).min(BUFFER_CHUNK);
        let chunk_sel = sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
        if chunk_sel.is_some_and(|list| list.is_empty()) {
            chunk_start += n;
            continue;
        }
        let mut candidates = [0u64; CANDIDATE_WORDS];
        let direct_out = &mut values[chunk_start..chunk_start + n];
        let mut is_all_ascii = false;
        let status = dispatch(
            cx.tier,
            SliceMultiBufferScan {
                entries,
                backing,
                cur_page: &mut cur_page,
                start: start + chunk_start,
                n,
                min_len,
                prefilter,
                candidates: &mut candidates,
                is_all_ascii: &mut is_all_ascii,
            },
        );
        match status {
            BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                return Err(outside(desc, column, physical));
            }
            BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                direct_out.fill(0);
                if let Err(physical) = dispatch(
                    cx.tier,
                    SliceBufferVerify::<Utf8, _, _, false, false> {
                        entries,
                        start: start + chunk_start,
                        chunk_start,
                        chunk_sel,
                        min_len,
                        max_len: usize::MAX,
                        direct_out,
                        candidates: &candidates,
                        is_fallback: true,
                        f: MultiVerify(needles),
                        is_valid: #[inline(always)]
                        |_: &[u8]| true,
                        encoding: std::marker::PhantomData,
                    },
                ) {
                    return Err(outside(desc, column, physical));
                }
            }
            BufferChunkStatus::Done => {
                if let Some(list) = chunk_sel {
                    let mask = build_chunk_sel_mask(list, chunk_start);
                    for w in 0..CANDIDATE_WORDS {
                        candidates[w] &= mask[w];
                    }
                }
                for (word_idx, &word) in candidates.iter().enumerate() {
                    let mut bits = word;
                    let base = word_idx << 6;
                    while bits != 0 {
                        let i = base + bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        direct_out[i] = 1;
                    }
                }
            }
        }
        chunk_start += n;
    }
    Ok(true)
}

struct SliceBufferVerify<'a, E, F, V, const CHECKED: bool, const EXACT_CONTAINS: bool> {
    entries: SliceEntries,
    start: usize,
    chunk_start: usize,
    chunk_sel: Option<&'a [u32]>,
    min_len: usize,
    max_len: usize,
    direct_out: &'a mut [u8],
    candidates: &'a [u64; CANDIDATE_WORDS],
    is_fallback: bool,
    f: F,
    is_valid: V,
    encoding: std::marker::PhantomData<E>,
}

impl<
        E: SearchEncoding,
        F: TextPred<E::Unit>,
        V: Fn(&[E::Unit]) -> bool + Copy,
        const CHECKED: bool,
        const EXACT_CONTAINS: bool,
    > SimdTask for SliceBufferVerify<'_, E, F, V, CHECKED, EXACT_CONTAINS>
{
    type Output = Result<(), usize>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Result<(), usize> {
        if self.is_fallback {
            let out_len = self.direct_out.len();
            let mut eval_one = #[inline(always)]
            |i: usize| -> Result<(), usize> {
                let physical = self.start + i;
                // SAFETY: `physical` lies in `entries`.
                let first =
                    unsafe { read_at::<u32>(self.entries.aux, physical * SliceEntries::SIZE) };
                if first & (VARCHAR_NULL as u32) != 0 {
                    return Ok(());
                }
                let len = (first >> 4) as usize;
                if len < self.min_len || len > self.max_len {
                    return Ok(());
                }
                // SAFETY: `physical` lies in `entries`.
                let Some((bytes, is_ascii)) = (unsafe { self.entries.text(physical) }) else {
                    return Err(physical);
                };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched = self.f.test(simd, units, is_ascii)
                    && (!CHECKED || is_ascii || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
                Ok(())
            };
            if let Some(list) = self.chunk_sel {
                for &r in list {
                    eval_one(r as usize - self.chunk_start)?;
                }
            } else {
                for i in 0..out_len {
                    eval_one(i)?;
                }
            }
            return Ok(());
        }
        for (word_idx, &word) in self.candidates.iter().enumerate() {
            let mut bits = word;
            let base = word_idx << 6;
            while bits != 0 {
                let i = base + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let physical = self.start + i;
                // SAFETY: `physical` lies in `entries`.
                let Some((bytes, is_ascii)) = (unsafe { self.entries.text(physical) }) else {
                    return Err(physical);
                };
                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                let matched = (EXACT_CONTAINS || self.f.test(simd, units, is_ascii))
                    && (!CHECKED || is_ascii || (self.is_valid)(units));
                self.direct_out[i] = matched as u8;
            }
        }
        Ok(())
    }
}

/// Outcome of evaluating a [`RegexPrefilter`] on a single row.
#[derive(Copy, Clone, PartialEq, Eq)]
enum PrefilterDecision {
    Miss,
    ExactHit,
    Verify,
}

#[inline(always)]
fn test_regex_prefilter_utf8<E: SearchEncoding>(
    prefilter: Option<RegexPrefilter<'_, E>>,
    tier: Tier,
    bytes: &[u8],
    units: &[E::Unit],
    is_ascii: bool,
) -> PrefilterDecision {
    match prefilter {
        None => PrefilterDecision::Verify,
        Some(RegexPrefilter::Single(needle)) => {
            if needle.find(units, 0).is_some() {
                PrefilterDecision::Verify
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::Multi { prefilter, min_len, is_exact }) => {
            if bytes.len() >= min_len
                && prefilter
                    .find(bytes, RegexSpan { start: 0, end: bytes.len() })
                    .is_some()
            {
                if is_exact && is_ascii {
                    PrefilterDecision::ExactHit
                } else {
                    PrefilterDecision::Verify
                }
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::ClassRun { set, min_run, is_exact }) => {
            if set.has_run_bytes(tier, bytes, min_run) {
                if is_exact && is_ascii {
                    PrefilterDecision::ExactHit
                } else {
                    PrefilterDecision::Verify
                }
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::AnchoredPrefixes(ap)) => {
            if ap.matches_utf8(bytes) {
                if ap.is_exact && is_ascii {
                    PrefilterDecision::ExactHit
                } else {
                    PrefilterDecision::Verify
                }
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::AnchoredSuffix(suf)) => match suf.test_utf8(bytes) {
            Some(false) => PrefilterDecision::Miss,
            Some(true) if is_ascii => PrefilterDecision::ExactHit,
            Some(true) | None => PrefilterDecision::Verify,
        },
    }
}

#[inline(always)]
fn test_regex_prefilter_utf16<E: SearchEncoding>(
    prefilter: Option<RegexPrefilter<'_, E>>,
    tier: Tier,
    units: &[E::Unit],
) -> PrefilterDecision {
    match prefilter {
        None => PrefilterDecision::Verify,
        Some(RegexPrefilter::Single(needle)) => {
            if needle.find(units, 0).is_some() {
                PrefilterDecision::Verify
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::ClassRun { set, min_run, is_exact }) => {
            let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
            if set.has_run_utf16(tier, utf16, min_run) {
                if is_exact {
                    PrefilterDecision::ExactHit
                } else {
                    PrefilterDecision::Verify
                }
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::AnchoredPrefixes(ap)) => {
            let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
            if ap.matches_utf16(utf16) {
                if ap.is_exact {
                    PrefilterDecision::ExactHit
                } else {
                    PrefilterDecision::Verify
                }
            } else {
                PrefilterDecision::Miss
            }
        }
        Some(RegexPrefilter::AnchoredSuffix(suf)) => {
            let utf16 = crate::kernel::expr::view::units_of::<Utf16>(E::bytes(units));
            match suf.test_utf16(utf16) {
                Some(false) => PrefilterDecision::Miss,
                Some(true) => PrefilterDecision::ExactHit,
                None => PrefilterDecision::Verify,
            }
        }
        Some(RegexPrefilter::Multi { .. }) => PrefilterDecision::Verify,
    }
}

#[allow(clippy::too_many_arguments)]
unsafe fn regex_over_varchar<
    E: SearchEncoding,
    const NEGATED: bool,
    F: FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
>(
    desc: &ColumnDesc,
    column: u32,
    entries: VarcharEntries,
    mapping: &Mapping,
    cx: &mut Cx,
    prefilter: Option<RegexPrefilter<'_, E>>,
    out: &mut Vector,
    miss_val: u8,
    hit_val: u8,
    verify: &mut F,
    on_out_of_steps: &impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let tier = cx.tier;
    let eval_row = |row: usize,
                    physical: usize,
                    verify: &mut F,
                    failures: &mut crate::kernel::expr::errors::Failures|
     -> KernelResult<u8> {
        let entry_offset = physical * VarcharEntries::SIZE;
        // SAFETY: `mapping` guarantees `physical` lies in `entries`.
        let [low, high] = unsafe { read_at::<[u64; 2]>(entries.aux, entry_offset) };
        if low & VARCHAR_NULL != 0 {
            return Ok(miss_val);
        }
        let is_ascii = low & VARCHAR_ASCII != 0;
        let bytes = if low & VARCHAR_INLINED != 0 {
            let size = (low >> 4 & 0xF) as usize;
            let addr = (entries.aux + entry_offset as u64 + 1) as *const u8;
            // SAFETY: inlined text sits inside bytes 1..=15 of the 16-byte aux entry.
            unsafe { slice::from_raw_parts(addr, size) }
        } else {
            let size = (low >> 4) as usize & VARCHAR_MAX_SIZE;
            if size == 0 {
                &[]
            } else {
                let Some(addr) = entries.data.at(high >> 16, size as u64) else {
                    return Err(outside(desc, column, physical));
                };
                // SAFETY: `entries.data.at` confirmed `size` bytes lie in `data`.
                unsafe { slice::from_raw_parts(addr as *const u8, size) }
            }
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => return Ok(miss_val),
            PrefilterDecision::ExactHit => return Ok(hit_val),
            PrefilterDecision::Verify => {}
        }
        match verify(row, units, is_ascii)? {
            Some(is_match) => Ok(if is_match { hit_val } else { miss_val }),
            None => {
                failures.fail(row, on_out_of_steps())?;
                Ok(0)
            }
        }
    };

    if let &Mapping::Shared(physical) = mapping {
        if cx.sel.is_empty() {
            return out.set_scalar(miss_val);
        }
        let first = unsafe { read_at::<u32>(entries.aux, physical * VarcharEntries::SIZE) };
        if first & (VARCHAR_NULL as u32) != 0 {
            return out.set_scalar(miss_val);
        }
        let Some((bytes, is_ascii)) = (unsafe { entries.text(physical) }) else {
            return Err(outside(desc, column, physical));
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => return out.set_scalar(miss_val),
            PrefilterDecision::ExactHit => return out.set_scalar(hit_val),
            PrefilterDecision::Verify => {}
        }
        return match verify(0, units, is_ascii)? {
            Some(is_match) => out.set_scalar(if is_match { hit_val } else { miss_val }),
            None => {
                out.set_scalar(0u8)?;
                let failures = &mut *cx.failures;
                cx.sel
                    .try_for_each(|row| failures.fail(row, on_out_of_steps()))
            }
        };
    }

    let values = out.dense::<u8>(cx.rows)?;
    let is_dense_sel = match cx.sel {
        Sel::All(_) => true,
        Sel::Rows(sel_rows) => cx.rows >= 64 && sel_rows.len().saturating_mul(2) >= cx.rows,
    };
    if let (Some(pf), true, &Mapping::Run { start, step: 1 }) = (prefilter, is_dense_sel, mapping) {
        let is_bufferable = match pf {
            RegexPrefilter::Single(needle) => E::as_utf8(needle).is_some(),
            RegexPrefilter::Multi { .. } | RegexPrefilter::ClassRun { .. } => {
                E::TYPE.tag() == tag::VARCHAR
            }
            RegexPrefilter::AnchoredPrefixes(_) | RegexPrefilter::AnchoredSuffix(_) => false,
        };
        if is_bufferable {
            values.fill(miss_val);
            let start = start as usize;
            let rows = cx.rows;
            let sel_rows = match cx.sel {
                Sel::All(_) => None,
                Sel::Rows(list) => Some(list),
            };
            let mut sel_pos = 0usize;
            let mut chunk_start = 0usize;
            let failures = &mut *cx.failures;
            while chunk_start < rows {
                let n = (rows - chunk_start).min(BUFFER_CHUNK);
                let chunk_sel =
                    sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
                if chunk_sel.is_some_and(|list| list.is_empty()) {
                    chunk_start += n;
                    continue;
                }
                let mut candidates = [0u64; CANDIDATE_WORDS];
                let chunk_out = &mut values[chunk_start..chunk_start + n];
                let mut is_exact_chunk = false;
                let mut is_exact_per_ascii_row = false;
                let status = match pf {
                    RegexPrefilter::Single(needle) => {
                        let Some(utf8_needle) = E::as_utf8(needle) else {
                            return Err(another_layout(desc, column, E::TYPE));
                        };
                        let min_len = utf8_needle.len();
                        let max_len = usize::MAX;
                        if utf8_needle.has_fold() {
                            dispatch(
                                tier,
                                VarcharBufferScan::<false, true> {
                                    entries,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf8_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        } else {
                            dispatch(
                                tier,
                                VarcharBufferScan::<false, false> {
                                    entries,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf8_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        }
                    }
                    RegexPrefilter::Multi { prefilter, min_len, is_exact } => {
                        let mut is_all_ascii = false;
                        let st = dispatch(
                            tier,
                            VarcharMultiBufferScan {
                                entries,
                                start: start + chunk_start,
                                n,
                                min_len,
                                prefilter,
                                candidates: &mut candidates,
                                is_all_ascii: &mut is_all_ascii,
                            },
                        );
                        is_exact_chunk = is_exact && is_all_ascii;
                        is_exact_per_ascii_row = is_exact;
                        st
                    }
                    RegexPrefilter::ClassRun { set, min_run, is_exact } => {
                        let mut is_all_ascii = false;
                        let st = dispatch(
                            tier,
                            VarcharClassRunBufferScan {
                                entries,
                                start: start + chunk_start,
                                n,
                                set,
                                min_run,
                                candidates: &mut candidates,
                                is_all_ascii: &mut is_all_ascii,
                            },
                        );
                        is_exact_chunk = is_exact && is_all_ascii;
                        is_exact_per_ascii_row = is_exact;
                        st
                    }
                    RegexPrefilter::AnchoredPrefixes(_) | RegexPrefilter::AnchoredSuffix(_) => {
                        BufferChunkStatus::Fallback
                    }
                };
                match status {
                    BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                        return Err(outside(desc, column, physical));
                    }
                    BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                        if let Some(list) = chunk_sel {
                            for &r in list {
                                let row = r as usize;
                                chunk_out[row - chunk_start] =
                                    eval_row(row, start + row, verify, failures)?;
                            }
                        } else {
                            for (i, slot) in chunk_out.iter_mut().enumerate() {
                                let row = chunk_start + i;
                                *slot = eval_row(row, start + row, verify, failures)?;
                            }
                        }
                    }
                    BufferChunkStatus::Done => {
                        if let Some(list) = chunk_sel {
                            let mask = build_chunk_sel_mask(list, chunk_start);
                            for w in 0..CANDIDATE_WORDS {
                                candidates[w] &= mask[w];
                            }
                        }
                        if is_exact_chunk {
                            for (word_idx, &word) in candidates.iter().enumerate() {
                                let mut bits = word;
                                let base = word_idx << 6;
                                while bits != 0 {
                                    let i = base + bits.trailing_zeros() as usize;
                                    bits &= bits - 1;
                                    chunk_out[i] = hit_val;
                                }
                            }
                        } else {
                            for_each_candidate(&candidates, |i| {
                                let row = chunk_start + i;
                                let physical = start + row;
                                let Some((bytes, is_ascii)) = (unsafe { entries.text(physical) })
                                else {
                                    return Err(outside(desc, column, physical));
                                };
                                if is_exact_per_ascii_row && is_ascii {
                                    chunk_out[i] = hit_val;
                                    return Ok(());
                                }
                                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                                match verify(row, units, is_ascii)? {
                                    Some(is_match) => {
                                        chunk_out[i] = if is_match { hit_val } else { miss_val };
                                    }
                                    None => {
                                        chunk_out[i] = 0;
                                        failures.fail(row, on_out_of_steps())?;
                                    }
                                }
                                Ok(())
                            })?;
                        }
                    }
                }
                chunk_start += n;
            }
            return Ok(());
        }
    }

    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        values[row] = eval_row(row, mapping.physical(row), verify, failures)?;
        Ok(())
    })
}

#[allow(clippy::too_many_arguments)]
unsafe fn regex_over_slice<
    E: SearchEncoding,
    const NEGATED: bool,
    F: FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
>(
    desc: &ColumnDesc,
    column: u32,
    entries: SliceEntries,
    mapping: &Mapping,
    cx: &mut Cx,
    prefilter: Option<RegexPrefilter<'_, E>>,
    out: &mut Vector,
    miss_val: u8,
    hit_val: u8,
    verify: &mut F,
    on_out_of_steps: &impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let tier = cx.tier;
    let eval_row = |row: usize,
                    physical: usize,
                    verify: &mut F,
                    failures: &mut crate::kernel::expr::errors::Failures|
     -> KernelResult<u8> {
        // SAFETY: `mapping` guarantees `physical` lies in `entries`.
        let [low, address] =
            unsafe { read_at::<[u64; 2]>(entries.aux, physical * SliceEntries::SIZE) };
        if low & VARCHAR_NULL != 0 {
            return Ok(miss_val);
        }
        let size = (low as u32 >> 4) as usize;
        let (bytes, is_ascii) = if size == 0 {
            (&[][..], true)
        } else {
            if address == 0 {
                return Err(outside(desc, column, physical));
            }
            // SAFETY: caller guarantees the slice entry points to `size` readable bytes.
            (
                unsafe { slice::from_raw_parts(address as *const u8, size) },
                low & VARCHAR_ASCII != 0,
            )
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => return Ok(miss_val),
            PrefilterDecision::ExactHit => return Ok(hit_val),
            PrefilterDecision::Verify => {}
        }
        match verify(row, units, is_ascii)? {
            Some(is_match) => Ok(if is_match { hit_val } else { miss_val }),
            None => {
                failures.fail(row, on_out_of_steps())?;
                Ok(0)
            }
        }
    };

    if let &Mapping::Shared(physical) = mapping {
        if cx.sel.is_empty() {
            return out.set_scalar(miss_val);
        }
        let first = unsafe { read_at::<u32>(entries.aux, physical * SliceEntries::SIZE) };
        if first & (VARCHAR_NULL as u32) != 0 {
            return out.set_scalar(miss_val);
        }
        let Some((bytes, is_ascii)) = (unsafe { entries.text(physical) }) else {
            return Err(outside(desc, column, physical));
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => return out.set_scalar(miss_val),
            PrefilterDecision::ExactHit => return out.set_scalar(hit_val),
            PrefilterDecision::Verify => {}
        }
        return match verify(0, units, is_ascii)? {
            Some(is_match) => out.set_scalar(if is_match { hit_val } else { miss_val }),
            None => {
                out.set_scalar(0u8)?;
                let failures = &mut *cx.failures;
                cx.sel
                    .try_for_each(|row| failures.fail(row, on_out_of_steps()))
            }
        };
    }

    let values = out.dense::<u8>(cx.rows)?;
    let is_dense_sel = match cx.sel {
        Sel::All(_) => true,
        Sel::Rows(sel_rows) => cx.rows >= 64 && sel_rows.len().saturating_mul(2) >= cx.rows,
    };
    if let (Some(pf), true, &Mapping::Run { start, step: 1 }) = (prefilter, is_dense_sel, mapping) {
        let backing = unsafe { SliceBacking::from_desc(desc) };
        let is_bufferable = backing.is_some()
            && match pf {
                RegexPrefilter::Single(needle) => E::as_utf8(needle).is_some(),
                RegexPrefilter::Multi { .. } | RegexPrefilter::ClassRun { .. } => {
                    E::TYPE.tag() == tag::VARCHAR
                }
                RegexPrefilter::AnchoredPrefixes(_) | RegexPrefilter::AnchoredSuffix(_) => false,
            };
        if let (true, Some(backing)) = (is_bufferable, backing) {
            values.fill(miss_val);
            let start = start as usize;
            let rows = cx.rows;
            let sel_rows = match cx.sel {
                Sel::All(_) => None,
                Sel::Rows(list) => Some(list),
            };
            let mut sel_pos = 0usize;
            let mut cur_page = 0usize;
            let mut chunk_start = 0usize;
            let failures = &mut *cx.failures;
            while chunk_start < rows {
                let n = (rows - chunk_start).min(BUFFER_CHUNK);
                let chunk_sel =
                    sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
                if chunk_sel.is_some_and(|list| list.is_empty()) {
                    chunk_start += n;
                    continue;
                }
                let mut candidates = [0u64; CANDIDATE_WORDS];
                let chunk_out = &mut values[chunk_start..chunk_start + n];
                let mut is_exact_chunk = false;
                let mut is_exact_per_ascii_row = false;
                let status = match pf {
                    RegexPrefilter::Single(needle) => {
                        let Some(utf8_needle) = E::as_utf8(needle) else {
                            return Err(another_layout(desc, column, E::TYPE));
                        };
                        let min_len = utf8_needle.len();
                        let max_len = usize::MAX;
                        if utf8_needle.has_fold() {
                            dispatch(
                                tier,
                                SliceBufferScan::<false, true> {
                                    entries,
                                    backing,
                                    cur_page: &mut cur_page,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf8_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        } else {
                            dispatch(
                                tier,
                                SliceBufferScan::<false, false> {
                                    entries,
                                    backing,
                                    cur_page: &mut cur_page,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf8_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        }
                    }
                    RegexPrefilter::Multi { prefilter, min_len, is_exact } => {
                        let mut is_all_ascii = false;
                        let st = dispatch(
                            tier,
                            SliceMultiBufferScan {
                                entries,
                                backing,
                                cur_page: &mut cur_page,
                                start: start + chunk_start,
                                n,
                                min_len,
                                prefilter,
                                candidates: &mut candidates,
                                is_all_ascii: &mut is_all_ascii,
                            },
                        );
                        is_exact_chunk = is_exact && is_all_ascii;
                        is_exact_per_ascii_row = is_exact;
                        st
                    }
                    RegexPrefilter::ClassRun { set, min_run, is_exact } => {
                        let mut is_all_ascii = false;
                        let st = dispatch(
                            tier,
                            SliceClassRunBufferScan {
                                entries,
                                backing,
                                cur_page: &mut cur_page,
                                start: start + chunk_start,
                                n,
                                set,
                                min_run,
                                candidates: &mut candidates,
                                is_all_ascii: &mut is_all_ascii,
                            },
                        );
                        is_exact_chunk = is_exact && is_all_ascii;
                        is_exact_per_ascii_row = is_exact;
                        st
                    }
                    RegexPrefilter::AnchoredPrefixes(_) | RegexPrefilter::AnchoredSuffix(_) => {
                        BufferChunkStatus::Fallback
                    }
                };
                match status {
                    BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                        return Err(outside(desc, column, physical));
                    }
                    BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                        if let Some(list) = chunk_sel {
                            for &r in list {
                                let row = r as usize;
                                chunk_out[row - chunk_start] =
                                    eval_row(row, start + row, verify, failures)?;
                            }
                        } else {
                            for (i, slot) in chunk_out.iter_mut().enumerate() {
                                let row = chunk_start + i;
                                *slot = eval_row(row, start + row, verify, failures)?;
                            }
                        }
                    }
                    BufferChunkStatus::Done => {
                        if let Some(list) = chunk_sel {
                            let mask = build_chunk_sel_mask(list, chunk_start);
                            for w in 0..CANDIDATE_WORDS {
                                candidates[w] &= mask[w];
                            }
                        }
                        if is_exact_chunk {
                            for (word_idx, &word) in candidates.iter().enumerate() {
                                let mut bits = word;
                                let base = word_idx << 6;
                                while bits != 0 {
                                    let i = base + bits.trailing_zeros() as usize;
                                    bits &= bits - 1;
                                    chunk_out[i] = hit_val;
                                }
                            }
                        } else {
                            for_each_candidate(&candidates, |i| {
                                let row = chunk_start + i;
                                let physical = start + row;
                                let Some((bytes, is_ascii)) = (unsafe { entries.text(physical) })
                                else {
                                    return Err(outside(desc, column, physical));
                                };
                                if is_exact_per_ascii_row && is_ascii {
                                    chunk_out[i] = hit_val;
                                    return Ok(());
                                }
                                let units = crate::kernel::expr::view::units_of::<E>(bytes);
                                match verify(row, units, is_ascii)? {
                                    Some(is_match) => {
                                        chunk_out[i] = if is_match { hit_val } else { miss_val };
                                    }
                                    None => {
                                        chunk_out[i] = 0;
                                        failures.fail(row, on_out_of_steps())?;
                                    }
                                }
                                Ok(())
                            })?;
                        }
                    }
                }
                chunk_start += n;
            }
            return Ok(());
        }
    }

    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        values[row] = eval_row(row, mapping.physical(row), verify, failures)?;
        Ok(())
    })
}

#[allow(clippy::too_many_arguments)]
unsafe fn regex_over_string<E: SearchEncoding, const NEGATED: bool>(
    desc: &ColumnDesc,
    column: u32,
    entries: StringEntries,
    mapping: &Mapping,
    cx: &mut Cx,
    prefilter: Option<RegexPrefilter<'_, E>>,
    out: &mut Vector,
    miss_val: u8,
    hit_val: u8,
    verify: &mut impl FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
    on_out_of_steps: &impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let tier = cx.tier;
    let read_str = |physical: usize| -> KernelResult<Option<&[E::Unit]>> {
        // SAFETY: `mapping` guarantees `physical` lies in `entries`.
        let offset = unsafe { offset_at(entries.aux, physical) };
        let Some(at) = entries.data.at(offset, 4) else {
            return Err(outside(desc, column, physical));
        };
        let len = unsafe { read_at::<i32>(at, 0) };
        if len < 0 {
            return if len == -1 {
                Ok(None)
            } else {
                Err(outside(desc, column, physical))
            };
        }
        let len_usize = len as usize;
        let Some(units_addr) = entries.data.at(offset + 4, (len as u64) * 2) else {
            return Err(outside(desc, column, physical));
        };
        let bytes = unsafe { slice::from_raw_parts(units_addr as *const u8, len_usize * 2) };
        Ok(Some(crate::kernel::expr::view::units_of::<E>(bytes)))
    };

    if let &Mapping::Shared(physical) = mapping {
        if cx.sel.is_empty() {
            return out.set_scalar(miss_val);
        }
        let Some(units) = read_str(physical)? else {
            return out.set_scalar(miss_val);
        };
        match test_regex_prefilter_utf16(prefilter, tier, units) {
            PrefilterDecision::Miss => return out.set_scalar(miss_val),
            PrefilterDecision::ExactHit => return out.set_scalar(hit_val),
            PrefilterDecision::Verify => {}
        }
        return match verify(0, units, false)? {
            Some(is_match) => out.set_scalar(if is_match { hit_val } else { miss_val }),
            None => {
                out.set_scalar(0u8)?;
                let failures = &mut *cx.failures;
                cx.sel
                    .try_for_each(|row| failures.fail(row, on_out_of_steps()))
            }
        };
    }

    let values = out.dense::<u8>(cx.rows)?;
    let is_dense_sel = match cx.sel {
        Sel::All(_) => true,
        Sel::Rows(sel_rows) => cx.rows >= 64 && sel_rows.len().saturating_mul(2) >= cx.rows,
    };
    if let (Some(pf), true, &Mapping::Run { start, step: 1 }) = (prefilter, is_dense_sel, mapping) {
        let is_bufferable = match pf {
            RegexPrefilter::Single(needle) => E::as_utf16(needle).is_some(),
            RegexPrefilter::ClassRun { .. } => E::TYPE.tag() == tag::STRING,
            RegexPrefilter::Multi { .. }
            | RegexPrefilter::AnchoredPrefixes(_)
            | RegexPrefilter::AnchoredSuffix(_) => false,
        };
        if is_bufferable {
            values.fill(miss_val);
            let start = start as usize;
            let rows = cx.rows;
            let sel_rows = match cx.sel {
                Sel::All(_) => None,
                Sel::Rows(list) => Some(list),
            };
            let mut sel_pos = 0usize;
            let mut chunk_start = 0usize;
            let failures = &mut *cx.failures;
            while chunk_start < rows {
                let n = (rows - chunk_start).min(BUFFER_CHUNK);
                let chunk_sel =
                    sel_rows.map(|list| next_chunk_sel(list, &mut sel_pos, chunk_start + n));
                if chunk_sel.is_some_and(|list| list.is_empty()) {
                    chunk_start += n;
                    continue;
                }
                let mut candidates = [0u64; CANDIDATE_WORDS];
                let chunk_out = &mut values[chunk_start..chunk_start + n];
                let mut is_exact_chunk = false;
                let status = match pf {
                    RegexPrefilter::Single(needle) => {
                        let Some(utf16_needle) = E::as_utf16(needle) else {
                            return Err(another_layout(desc, column, E::TYPE));
                        };
                        let min_len = utf16_needle.len();
                        let max_len = usize::MAX;
                        if utf16_needle.has_fold() {
                            dispatch(
                                tier,
                                StringBufferScan::<false, true> {
                                    entries,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf16_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        } else {
                            dispatch(
                                tier,
                                StringBufferScan::<false, false> {
                                    entries,
                                    start: start + chunk_start,
                                    n,
                                    min_len,
                                    max_len,
                                    needle: utf16_needle,
                                    direct_out: chunk_out,
                                    candidates: &mut candidates,
                                },
                            )
                        }
                    }
                    RegexPrefilter::ClassRun { set, min_run, is_exact } => {
                        is_exact_chunk = is_exact;
                        dispatch(
                            tier,
                            StringClassRunBufferScan {
                                entries,
                                start: start + chunk_start,
                                n,
                                set,
                                min_run,
                                candidates: &mut candidates,
                            },
                        )
                    }
                    _ => BufferChunkStatus::Fallback,
                };
                match status {
                    BufferChunkStatus::Malformed(physical) if chunk_sel.is_none() => {
                        return Err(outside(desc, column, physical));
                    }
                    BufferChunkStatus::Malformed(_) | BufferChunkStatus::Fallback => {
                        let mut eval_one = |i: usize| -> KernelResult<()> {
                            let row = chunk_start + i;
                            let Some(units) = read_str(start + row)? else {
                                chunk_out[i] = miss_val;
                                return Ok(());
                            };
                            match test_regex_prefilter_utf16(prefilter, tier, units) {
                                PrefilterDecision::Miss => {
                                    chunk_out[i] = miss_val;
                                    return Ok(());
                                }
                                PrefilterDecision::ExactHit => {
                                    chunk_out[i] = hit_val;
                                    return Ok(());
                                }
                                PrefilterDecision::Verify => {}
                            }
                            match verify(row, units, false)? {
                                Some(is_match) => {
                                    chunk_out[i] = if is_match { hit_val } else { miss_val };
                                }
                                None => {
                                    chunk_out[i] = 0;
                                    failures.fail(row, on_out_of_steps())?;
                                }
                            }
                            Ok(())
                        };
                        if let Some(list) = chunk_sel {
                            for &r in list {
                                eval_one(r as usize - chunk_start)?;
                            }
                        } else {
                            for i in 0..n {
                                eval_one(i)?;
                            }
                        }
                    }
                    BufferChunkStatus::Done => {
                        if let Some(list) = chunk_sel {
                            let mask = build_chunk_sel_mask(list, chunk_start);
                            for w in 0..CANDIDATE_WORDS {
                                candidates[w] &= mask[w];
                            }
                        }
                        if is_exact_chunk {
                            for (word_idx, &word) in candidates.iter().enumerate() {
                                let mut bits = word;
                                let base = word_idx << 6;
                                while bits != 0 {
                                    let i = base + bits.trailing_zeros() as usize;
                                    bits &= bits - 1;
                                    chunk_out[i] = hit_val;
                                }
                            }
                        } else {
                            for_each_candidate(&candidates, |i| {
                                let row = chunk_start + i;
                                let Some(units) = read_str(start + row)? else {
                                    return Ok(());
                                };
                                match verify(row, units, false)? {
                                    Some(is_match) => {
                                        chunk_out[i] = if is_match { hit_val } else { miss_val };
                                    }
                                    None => {
                                        chunk_out[i] = 0;
                                        failures.fail(row, on_out_of_steps())?;
                                    }
                                }
                                Ok(())
                            })?;
                        }
                    }
                }
                chunk_start += n;
            }
            return Ok(());
        }
    }

    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        let Some(units) = read_str(mapping.physical(row))? else {
            values[row] = miss_val;
            return Ok(());
        };
        match test_regex_prefilter_utf16(prefilter, tier, units) {
            PrefilterDecision::Miss => {
                values[row] = miss_val;
                return Ok(());
            }
            PrefilterDecision::ExactHit => {
                values[row] = hit_val;
                return Ok(());
            }
            PrefilterDecision::Verify => {}
        }
        match verify(row, units, false)? {
            Some(is_match) => values[row] = if is_match { hit_val } else { miss_val },
            None => {
                values[row] = 0;
                failures.fail(row, on_out_of_steps())?;
            }
        }
        Ok(())
    })
}

#[cold]
#[inline(never)]
fn outside(desc: &ColumnDesc, column: u32, row: usize) -> KernelError {
    KernelError::invalid(format!(
        "column {column} has a malformed value or one outside its data \
         [physicalRow={row}, dataSize={}]",
        desc.data_size
    ))
}

/// The unaligned value at `address + offset`.
///
/// # Safety
/// The bytes are readable.
#[inline(always)]
unsafe fn read_at<T: Copy>(address: u64, offset: usize) -> T {
    // SAFETY: forwarded to the caller.
    unsafe { ((address as *const u8).add(offset) as *const T).read_unaligned() }
}

/// The data memory of a column, at which its entries point.
#[derive(Copy, Clone)]
pub struct Data {
    pub address: u64,
    pub size: u64,
}

/// The memory of a column.
#[derive(Copy, Clone)]
pub struct Page {
    pub data: Data,
    /// The address of the entries of a column of values that vary in size.
    pub aux: u64,
    /// The size in bytes of the auxiliary entries memory.
    pub aux_size: u64,
}

impl Data {
    /// The bytes that are readable: none without an address.
    #[inline(always)]
    fn readable(self) -> u64 {
        if self.address == 0 {
            0
        } else {
            self.size
        }
    }

    /// The address of the `size` bytes at `offset`, when they lie in the
    /// data without overflowing `u64` or `isize::MAX`.
    #[inline(always)]
    fn at(self, offset: u64, size: u64) -> Option<u64> {
        if self.address == 0
            || offset > self.size
            || size > self.size - offset
            || size > isize::MAX as u64
        {
            return None;
        }
        let start = self.address.checked_add(offset)?;
        start.checked_add(size)?;
        Some(start)
    }
}

/// The entries of a native VARCHAR column, as `VarcharTypeDriver` writes them:
///
/// ```text
/// bytes 0..=3   : the size << 4, with the flags INLINED 1, ASCII 2, NULL 4
/// bytes 4..=9   : the first 6 bytes of a text that is not inlined
/// bytes 10..=15 : the offset of its bytes in the data
/// ```
///
/// An inlined text of up to 9 bytes has its size in bits 4..=7 of the entry,
/// and starts at byte 1 of it.
#[derive(Copy, Clone)]
struct VarcharEntries {
    aux: u64,
    data: Data,
}

pub const VARCHAR_INLINED: u64 = 1;
pub const VARCHAR_ASCII: u64 = 2;
pub const VARCHAR_NULL: u64 = 4;
/// Turns [`VARCHAR_ASCII`] into [`ASCII_FLAG`].
const ASCII_SHIFT: u64 = (ASCII_FLAG / VARCHAR_ASCII).trailing_zeros() as u64;
/// The largest size of a VARCHAR, whose sizes take 28 bits.
pub const VARCHAR_MAX_SIZE: usize = (1 << 28) - 1;

impl VarcharEntries {
    /// Returns the raw UTF-8 bytes and ASCII flag of non-NULL physical row `row`, or `None` when
    /// an out-of-line entry points past `data`.
    ///
    /// # Safety
    /// `row` lies within `aux` and `data` stays valid for the lifetime of the returned slice.
    #[inline(always)]
    unsafe fn text<'a>(self, row: usize) -> Option<(&'a [u8], bool)> {
        let entry_offset = row * Self::SIZE;
        // SAFETY: the entry is readable.
        let [low, high] = unsafe { read_at::<[u64; 2]>(self.aux, entry_offset) };
        let is_ascii = low & VARCHAR_ASCII != 0;
        if low & VARCHAR_INLINED != 0 {
            let size = (low >> 4 & 0xF) as usize;
            let addr = (self.aux + entry_offset as u64 + 1) as *const u8;
            // SAFETY: inlined text sits inside bytes 1..=15 of the 16-byte aux entry.
            return Some((unsafe { slice::from_raw_parts(addr, size) }, is_ascii));
        }
        let size = (low >> 4) as usize & VARCHAR_MAX_SIZE;
        if size == 0 {
            return Some((&[], is_ascii));
        }
        let addr = self.data.at(high >> 16, size as u64)? as *const u8;
        // SAFETY: `self.data.at` confirmed `size` bytes lie in `data`.
        Some((unsafe { slice::from_raw_parts(addr, size) }, is_ascii))
    }
}

impl Entries for VarcharEntries {
    const SIZE: usize = 16;

    #[inline(always)]
    fn of(page: Page) -> Self {
        Self { aux: page.aux, data: page.data }
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: the entry is readable.
        let [low, high] = unsafe { read_at::<[u64; 2]>(self.aux, row * Self::SIZE) };
        if low & VARCHAR_NULL != 0 {
            return Some(View::NULL);
        }
        let is_ascii = low & VARCHAR_ASCII != 0;
        if low & VARCHAR_INLINED != 0 {
            let size = (low >> 4 & 0xF) as usize;
            let is_ascii = is_ascii
                || (size <= 9
                    && ((low & INLINE_LOW_HIGH_BITS) | (high & INLINE_HIGH_HIGH_BITS)) == 0);
            let address = self.aux + (row * Self::SIZE) as u64 + 1;
            return Some(View::from_parts(
                size,
                is_ascii,
                padded((low >> 8) as u32, size),
                address,
            ));
        }
        let size = (low >> 4) as usize & VARCHAR_MAX_SIZE;
        // an empty text needs no data
        let address = if size == 0 {
            0
        } else {
            self.data.at(high >> 16, size as u64)?
        };
        Some(View::from_parts(
            size,
            is_ascii,
            padded((low >> 32) as u32, size),
            address,
        ))
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: the entry is readable.
        Some(unsafe { read_at::<u32>(self.aux, row * Self::SIZE) } & VARCHAR_NULL as u32 != 0)
    }

    /// What [`Self::view`] computes for each lane.
    #[inline(always)]
    unsafe fn views(self, rows: &[usize; LANES]) -> Option<[View; LANES]> {
        let (mut entries, mut addresses) = ([[0; 2]; LANES], [0; LANES]);
        for (lane, entry) in entries.iter_mut().enumerate() {
            let offset = rows[lane] * Self::SIZE;
            addresses[lane] = self.aux + offset as u64;
            // SAFETY: the entry is readable.
            *entry = unsafe { read_at::<[u64; 2]>(self.aux, offset) };
        }
        let (first, second) = entries.as_flattened().split_at(LANES);
        let (low, high) = V::from_slice(first).deinterleave(V::from_slice(second));
        // all but the offset is computed in words of 32 bits: twice the lanes
        let (first, second) = (low.cast::<u32>(), (low >> splat(32)).cast::<u32>());
        let has = |flag: u64| (first & splat(flag as u32)).simd_ne(splat(0));
        let (is_null, is_inlined) = (has(VARCHAR_NULL), has(VARCHAR_INLINED));
        let size = first >> splat(4);
        let inlined_size = size & splat(0xF);
        let inlined_text = first >> splat(8) | second << splat(24);
        let inlined_address = V::from_array(addresses) + splat(1);
        let high_bits = (low & splat(INLINE_LOW_HIGH_BITS)) | (high & splat(INLINE_HIGH_HIGH_BITS));
        let is_inlined_ascii =
            is_inlined & inlined_size.simd_le(splat(9)) & high_bits.simd_eq(splat(0)).cast::<i32>();
        let ascii_flag = (first & splat(VARCHAR_ASCII as u32))
            | is_inlined_ascii.select(splat(VARCHAR_ASCII as u32), splat(0));
        let views =
            |size: V<u32>, text: V<u32>, address: V<u64>, has_no_address: Mask<i32, LANES>| {
                // a shift by 32 bits or more wraps
                let start = (splat::<u32, LANES>(1) << (size << splat(3))) - splat(1);
                let prefix = text & size.simd_ge(splat(4)).select(splat(u32::MAX), start);
                let ascii = ascii_flag << splat(ASCII_SHIFT as u32);
                let start = is_null.select(splat(NULL_HEAD as u32), size | ascii);
                let end = is_null.select(splat(0), prefix);
                View::of_words(
                    start.cast::<u64>() | end.cast::<u64>() << splat(32),
                    has_no_address.cast::<i64>().select(splat(0), address),
                )
            };
        if (is_null | is_inlined).all() {
            return Some(views(inlined_size, inlined_text, inlined_address, is_null));
        }
        let size = is_inlined.select(inlined_size, size);
        let has_no_address = is_null | (!is_inlined & size.simd_eq(splat(0)));
        let offset = high >> splat(16);
        // the sum has 49 bits at most
        let is_outside = (offset + size.cast::<u64>()).simd_gt(splat(self.data.readable()));
        if (is_outside.cast::<i32>() & !(has_no_address | is_inlined)).any() {
            return None;
        }
        let address = splat::<u64, LANES>(self.data.address) + offset;
        Some(views(
            size,
            is_inlined.select(inlined_text, second),
            is_inlined.cast::<i64>().select(inlined_address, address),
            has_no_address,
        ))
    }
}

impl TextEntries for VarcharEntries {
    #[inline(always)]
    unsafe fn word(self, row: usize) -> Option<u64> {
        // SAFETY: the entry is readable.
        Some(unsafe { read_at(self.aux, row * Self::SIZE) })
    }

    const NOT_ASCII: Needle = NOT_ASCII_VARCHAR;

    fn needle(bytes: Option<&[u8]>) -> Needle {
        const FLAGS: u64 = VARCHAR_INLINED | VARCHAR_NULL;
        const MAX_INLINED: usize = 9;
        let Some(bytes) = bytes else {
            return Needle::null(VARCHAR_NULL);
        };
        let size = (bytes.len() as u64) << 4;
        if bytes.len() <= MAX_INLINED {
            let shown = bytes.len().min(7);
            return Needle {
                mask: FLAGS | 0xF0 | first_bytes(shown) << 8,
                bits: VARCHAR_INLINED | size | first_word(&bytes[..shown]) << 8,
                is_open: bytes.len() > shown,
            };
        }
        Needle {
            mask: FLAGS | (VARCHAR_MAX_SIZE as u64) << 4 | first_bytes(4) << 32,
            bits: size | first_word(&bytes[..4]) << 32,
            is_open: true,
        }
    }
}

/// The entries of a VARCHAR column that Rust decoded from Parquet:
/// `size << 4` with the flags ASCII 2 and NULL 4, 4 unused bytes, and the
/// address of the text.
#[derive(Copy, Clone)]
struct SliceEntries {
    aux: u64,
}

impl SliceEntries {
    /// Returns the raw UTF-8 bytes and ASCII flag of non-NULL physical row `row`, or `None` when a
    /// non-empty entry holds a null address.
    ///
    /// # Safety
    /// `row` lies within `aux` and the slice memory stays valid for the returned lifetime.
    #[inline(always)]
    unsafe fn text<'a>(self, row: usize) -> Option<(&'a [u8], bool)> {
        // SAFETY: the entry is readable.
        let [low, address] = unsafe { read_at::<[u64; 2]>(self.aux, row * Self::SIZE) };
        let size = (low as u32 >> 4) as usize;
        if size == 0 {
            return Some((&[], true));
        }
        if address == 0 {
            return None;
        }
        // SAFETY: caller guarantees the slice entry points to `size` readable bytes.
        Some((
            unsafe { slice::from_raw_parts(address as *const u8, size) },
            low & VARCHAR_ASCII != 0,
        ))
    }
}

impl Entries for SliceEntries {
    const SIZE: usize = 16;

    #[inline(always)]
    fn of(page: Page) -> Self {
        Self { aux: page.aux }
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: the entry is readable.
        Some(unsafe { read_at::<u32>(self.aux, row * Self::SIZE) } & VARCHAR_NULL as u32 != 0)
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: the entry is readable.
        let [low, address] = unsafe { read_at::<[u64; 2]>(self.aux, row * Self::SIZE) };
        if low & VARCHAR_NULL != 0 {
            return Some(View::NULL);
        }
        let size = (low as u32 >> 4) as usize;
        if size == 0 {
            return Some(View::from_parts(0, true, 0, 0));
        }
        if address == 0 {
            return None;
        }
        // SAFETY: the caller guarantees that the entry points at its text.
        let text = unsafe { slice::from_raw_parts(address as *const u8, size) };
        View::text::<Utf8>(text, low & VARCHAR_ASCII != 0).ok()
    }
}

impl TextEntries for SliceEntries {
    #[inline(always)]
    unsafe fn word(self, row: usize) -> Option<u64> {
        // SAFETY: the entry is readable.
        Some(unsafe { read_at(self.aux, row * Self::SIZE) })
    }

    const NOT_ASCII: Needle = NOT_ASCII_VARCHAR;

    fn needle(bytes: Option<&[u8]>) -> Needle {
        let Some(bytes) = bytes else {
            return Needle::null(VARCHAR_NULL);
        };
        Needle {
            mask: VARCHAR_NULL | (VARCHAR_MAX_SIZE as u64) << 4,
            bits: (bytes.len() as u64) << 4,
            is_open: !bytes.is_empty(),
        }
    }
}

/// The offset of a row's value in the data of a STRING or BINARY column: the
/// i64 its entry holds.
///
/// # Safety
/// The entry is readable.
#[inline(always)]
unsafe fn offset_at(aux: u64, row: usize) -> u64 {
    // SAFETY: forwarded to the caller. A negative offset is a huge one,
    // which no data holds.
    unsafe { read_at::<i64>(aux, row * 8) as u64 }
}

/// The entries of a STRING column: the offset of an i32 length, -1 for NULL,
/// which the UTF-16 units follow.
#[derive(Copy, Clone)]
struct StringEntries {
    aux: u64,
    data: Data,
}

impl Entries for StringEntries {
    const SIZE: usize = 8;

    #[inline(always)]
    fn of(page: Page) -> Self {
        Self { aux: page.aux, data: page.data }
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: the entry is readable, and the 4 bytes lie in the data.
        unsafe {
            let at = self.data.at(offset_at(self.aux, row), 4)?;
            Some(read_at::<i32>(at, 0) == -1)
        }
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: the entry is readable.
        let offset = unsafe { offset_at(self.aux, row) };
        let at = self.data.at(offset, 4)?;
        // SAFETY: the 4 bytes lie in the data.
        let len = unsafe { read_at::<i32>(at, 0) };
        if len < 0 {
            return (len == -1).then_some(View::NULL);
        }
        let units = self.data.at(offset + 4, len as u64 * 2)?;
        // SAFETY: the units lie in the data.
        let units = unsafe { slice::from_raw_parts(units as *const [u8; 2], len as usize) };
        View::text::<Utf16>(units, false).ok()
    }
}

impl TextEntries for StringEntries {
    /// The length and the first two units, or what follows a shorter text.
    #[inline(always)]
    unsafe fn word(self, row: usize) -> Option<u64> {
        // SAFETY: the entry is readable, and what `at` returns lies in the data.
        unsafe {
            let offset = offset_at(self.aux, row);
            let word = match self.data.at(offset, 8) {
                Some(at) => read_at::<u64>(at, 0),
                // the column ends before
                None => {
                    let at = self.data.at(offset, 4)?;
                    let rest = (self.data.size - offset) as usize;
                    first_word(slice::from_raw_parts(at as *const u8, rest))
                }
            };
            (word as i32 >= -1).then_some(word)
        }
    }

    fn needle(bytes: Option<&[u8]>) -> Needle {
        let Some(bytes) = bytes else {
            return Needle::null(first_bytes(4));
        };
        let shown = bytes.len().min(4);
        Needle {
            mask: first_bytes(4 + shown),
            bits: (bytes.len() / 2) as u64 | first_word(&bytes[..shown]) << 32,
            is_open: bytes.len() > shown,
        }
    }
}

/// The entries of a BINARY column: the offset of an i64 length, -1 for NULL,
/// which the bytes follow.
#[derive(Copy, Clone)]
struct BinaryEntries {
    aux: u64,
    data: Data,
}

impl Entries for BinaryEntries {
    const SIZE: usize = 8;

    #[inline(always)]
    fn of(page: Page) -> Self {
        Self { aux: page.aux, data: page.data }
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: the entry is readable, and the 8 bytes lie in the data.
        unsafe {
            let at = self.data.at(offset_at(self.aux, row), 8)?;
            Some(read_at::<i64>(at, 0) == -1)
        }
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: the entry is readable.
        let offset = unsafe { offset_at(self.aux, row) };
        let at = self.data.at(offset, 8)?;
        // SAFETY: the 8 bytes lie in the data.
        let len = unsafe { read_at::<i64>(at, 0) };
        if len < 0 {
            return (len == -1).then_some(View::NULL);
        }
        let bytes = self.data.at(offset + 8, len as u64)?;
        // SAFETY: the bytes lie in the data.
        let bytes = unsafe { slice::from_raw_parts(bytes as *const u8, len as usize) };
        Some(View::binary(bytes))
    }
}

/// The entries of an ARRAY column, as `ArrayTypeDriver` writes them:
///
/// ```text
/// bytes 0..=7   : the offset of the value's data entry, in the low 48 bits
/// bytes 8..=11  : the size of the data entry, 0 for NULL
/// bytes 12..=15 : the type code of the value, or 0 for the column's type
/// ```
///
/// The data entry pads its elements to a multiple of their size from the
/// start of the data, which must therefore be aligned for a reader of the
/// view to find them.
#[derive(Copy, Clone)]
struct ArrayEntries {
    aux: u64,
    data: Data,
}

impl Entries for ArrayEntries {
    const SIZE: usize = 16;

    #[inline(always)]
    fn of(page: Page) -> Self {
        Self { aux: page.aux, data: page.data }
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: the entry is readable.
        Some(unsafe { read_at::<i32>(self.aux, row * Self::SIZE + 8) } == 0)
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: the entry is readable.
        let [low, high] = unsafe { read_at::<[u64; 2]>(self.aux, row * Self::SIZE) };
        let size = high as i32;
        if size <= 0 {
            return (size == 0).then_some(View::NULL);
        }
        if !self.data.address.is_multiple_of(8) {
            return None;
        }
        let entry = self.data.at(low & ((1 << 48) - 1), size as u64)?;
        // SAFETY: the entry's data lies in the data.
        let entry = unsafe { slice::from_raw_parts(entry as *const u8, size as usize) };
        View::array(entry, (high >> 32) as i32).ok()
    }
}

/// Reads `count` constants of the type `ty`, one after another in `bytes`: the
/// values of a fixed-width type, or texts, each its length in units, an i32 of
/// -1 for NULL, and the units. `out` holds views into `bytes`.
pub fn load_constants(
    ty: SqlType,
    bytes: &[u8],
    count: usize,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    let unit = match ty.tag() {
        tag::VARCHAR => 1,
        tag::STRING => 2,
        _ if ty.is_variable() => {
            return Err(KernelError::invalid(format!(
                "no list holds constants of {ty}"
            )))
        }
        _ => {
            if out.width() * count != bytes.len() {
                return Err(short_list(ty, count, bytes));
            }
            out.dense_bytes(count)?.copy_from_slice(bytes);
            return Ok(());
        }
    };
    if bytes.len() / size_of::<i32>() < count {
        return Err(short_list(ty, count, bytes));
    }
    let views = out.dense::<View>(count)?;
    let mut rest = bytes;
    for view in views {
        let (&length, after) = rest
            .split_first_chunk()
            .ok_or_else(|| short_list(ty, count, bytes))?;
        *view = View::NULL;
        rest = after;
        // a negative length is that of NULL
        if let Ok(length) = usize::try_from(i32::from_le_bytes(length)) {
            let (text, after) = rest
                .split_at_checked(length * unit)
                .ok_or_else(|| short_list(ty, count, bytes))?;
            *view = View::of_bytes(ty, text)?;
            rest = after;
        }
    }
    Ok(())
}

#[cold]
#[inline(never)]
fn short_list(ty: SqlType, count: usize, bytes: &[u8]) -> KernelError {
    KernelError::invalid(format!(
        "{} bytes are no {count} constants of {ty}",
        bytes.len()
    ))
}

/// Checks that `address` can hold `count` values of `T` without overflowing `isize::MAX` or the
/// address space.
fn check_address<T>(address: u64, count: u64, column: u32, what: &str) -> KernelResult<()> {
    if address == 0 || !(address as usize).is_multiple_of(align_of::<T>()) {
        return Err(KernelError::invalid(format!(
            "column {column} has {what} at a null or misaligned address [address={address:#x}, \
             count={count}]"
        )));
    }
    let valid = usize::try_from(count)
        .ok()
        .and_then(|n| n.checked_mul(size_of::<T>()))
        .is_some_and(|bytes| {
            bytes <= isize::MAX as usize
                && (address as usize).checked_add(bytes).is_some()
                && address.checked_add(bytes as u64).is_some()
        });
    if !valid {
        return Err(KernelError::invalid(format!(
            "column {column} has {what} exceeding addressable memory [address={address:#x}, \
             count={count}]"
        )));
    }
    Ok(())
}

/// Runs `$body` with `$t` for the unsigned type of values that are `$width` bytes wide.
macro_rules! of_width {
    ($width:expr, $t:ident => $body:block) => {
        match $width {
            1 => {
                type $t = u8;
                $body
            }
            2 => {
                type $t = u16;
                $body
            }
            4 => {
                type $t = u32;
                $body
            }
            8 => {
                type $t = u64;
                $body
            }
            16 => {
                type $t = [u64; 2];
                $body
            }
            32 => {
                type $t = [u64; 4];
                $body
            }
            width => {
                return Err(KernelError::invalid(format!(
                    "no value is {width} bytes wide"
                )))
            }
        }
    };
}

/// Compresses `mask.total_rows` fixed-width elements starting at `mask.base_row` in `data` into
/// `out` using SIMD 64-bit mask compression (`expr.md` #1).
///
/// # Safety
/// `data` must hold at least `(mask.base_row as usize + mask.total_rows) * width` readable bytes,
/// `width` must be 1, 2, 4, or 8, and `mask.words` must hold `mask.total_rows.div_ceil(WORD)` words.
unsafe fn compress_masked_fixed(
    out: &mut Vector,
    width: usize,
    data: *const u8,
    mask: ActiveMask,
    tier: Tier,
) -> KernelResult<()> {
    struct CompressTask<'a, T> {
        src: *const T,
        dst: &'a mut [T],
        words: *const u64,
        total_rows: usize,
    }

    macro_rules! impl_compress_task {
        ($ty:ty, $method:ident) => {
            impl SimdTask for CompressTask<'_, $ty> {
                type Output = ();

                #[inline(always)]
                fn run<S: Simd>(self, simd: S) {
                    let Self { src, dst, words, total_rows } = self;
                    let kept_rows = dst.len();
                    let dst_ptr = dst.as_mut_ptr();
                    let full_blocks = total_rows / WORD;
                    let rem = total_rows % WORD;
                    let mut written = 0usize;
                    let mut dst_buf = [0 as $ty; WORD];
                    // SAFETY: caller verified `src` covers `total_rows` elements and `words` covers
                    // `total_rows.div_ceil(WORD)` words. Whenever `kept_rows - written < WORD`, we
                    // compress into the 64-element stack scratch and copy only `k` elements so wide
                    // SIMD vector stores never write past `dst`.
                    unsafe {
                        for b in 0..full_blocks {
                            let bits = *words.add(b);
                            if bits == 0 {
                                continue;
                            }
                            let block_src = src.add(b * WORD);
                            let k = bits.count_ones() as usize;
                            let avail = kept_rows.saturating_sub(written);
                            let take = k.min(avail);
                            if avail >= WORD {
                                written += simd.$method(block_src, bits, dst_ptr.add(written));
                            } else if take > 0 {
                                simd.$method(block_src, bits, dst_buf.as_mut_ptr());
                                std::ptr::copy_nonoverlapping(
                                    dst_buf.as_ptr(),
                                    dst_ptr.add(written),
                                    take,
                                );
                                written += take;
                            }
                        }
                        if rem > 0 {
                            let bits = *words.add(full_blocks) & ((1u64 << rem) - 1);
                            if bits != 0 {
                                let mut src_buf = [0 as $ty; WORD];
                                std::ptr::copy_nonoverlapping(
                                    src.add(full_blocks * WORD).cast::<u8>(),
                                    src_buf.as_mut_ptr().cast::<u8>(),
                                    rem * size_of::<$ty>(),
                                );
                                let k = bits.count_ones() as usize;
                                let avail = kept_rows.saturating_sub(written);
                                let take = k.min(avail);
                                if take > 0 {
                                    simd.$method(src_buf.as_ptr(), bits, dst_buf.as_mut_ptr());
                                    std::ptr::copy_nonoverlapping(
                                        dst_buf.as_ptr(),
                                        dst_ptr.add(written),
                                        take,
                                    );
                                    written += take;
                                }
                            }
                        }
                    }
                    debug_assert_eq!(written, kept_rows);
                }
            }
        };
    }

    impl_compress_task!(u8, compress_u8_64);
    impl_compress_task!(u16, compress_u16_64);
    impl_compress_task!(u32, compress_u32_64);
    impl_compress_task!(u64, compress_u64_64);

    let base = mask.base_row as usize;
    let kept = mask.kept_rows;
    match width {
        1 => {
            let dst = out.dense::<u8>(kept)?;
            // SAFETY: caller verified `base + mask.total_rows <= physical_rows`.
            let src = unsafe { data.add(base) };
            dispatch(
                tier,
                CompressTask {
                    src,
                    dst,
                    words: mask.words,
                    total_rows: mask.total_rows,
                },
            );
        }
        2 => {
            let dst = out.dense::<u16>(kept)?;
            // SAFETY: caller verified `base + mask.total_rows <= physical_rows`.
            let src = unsafe { (data as *const u16).add(base) };
            dispatch(
                tier,
                CompressTask {
                    src,
                    dst,
                    words: mask.words,
                    total_rows: mask.total_rows,
                },
            );
        }
        4 => {
            let dst = out.dense::<u32>(kept)?;
            // SAFETY: caller verified `base + mask.total_rows <= physical_rows`.
            let src = unsafe { (data as *const u32).add(base) };
            dispatch(
                tier,
                CompressTask {
                    src,
                    dst,
                    words: mask.words,
                    total_rows: mask.total_rows,
                },
            );
        }
        8 => {
            let dst = out.dense::<u64>(kept)?;
            // SAFETY: caller verified `base + mask.total_rows <= physical_rows`.
            let src = unsafe { (data as *const u64).add(base) };
            dispatch(
                tier,
                CompressTask {
                    src,
                    dst,
                    words: mask.words,
                    total_rows: mask.total_rows,
                },
            );
        }
        _ => {
            return Err(KernelError::invalid(format!(
                "unsupported fixed mask compression width {width}"
            )));
        }
    }
    Ok(())
}

/// Copies the values of the physical rows `index` of `data` into the dense storage of `out`, for
/// the first of a batch of `rows` rows: the loop that reads a column of filtered or joined rows.
/// Uses a 2-instruction SIMD contiguity fast path (vector copy on contiguous runs after weak
/// filters) and bounded software prefetch ahead on sparse gathers into columns larger than L1.
///
/// # Safety
/// `data` holds the rows, which are not negative, with values that are `width` bytes wide.
unsafe fn gather_all(
    out: &mut Vector,
    rows: usize,
    index: &[i32],
    width: usize,
    data: *const u8,
    data_size: u64,
    tier: Tier,
) -> KernelResult<()> {
    struct GatherAllTask<'a, T: Copy> {
        values: &'a mut [T],
        index: &'a [i32],
        data: *const T,
        is_prefetching: bool,
    }

    impl<T: Copy> SimdTask for GatherAllTask<'_, T> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _: S) {
            let Self { values, index, data, is_prefetching } = self;
            let len = values.len().min(index.len());
            let values = &mut values[..len];
            let index = &index[..len];
            let (val_chunks, val_rem) = values.as_chunks_mut::<8>();
            let (idx_chunks, idx_rem) = index.as_chunks::<8>();
            let iota = std::simd::i32x8::from_array([0, 1, 2, 3, 4, 5, 6, 7]);
            for (c, (dst_chunk, idx_chunk)) in val_chunks.iter_mut().zip(idx_chunks).enumerate() {
                let base = idx_chunk[0];
                let expected = std::simd::i32x8::splat(base) + iota;
                if std::simd::i32x8::from_array(*idx_chunk)
                    .simd_eq(expected)
                    .all()
                {
                    // SAFETY: all 8 indices are contiguous `[base..base+8]` and verified in-bounds;
                    // copy as raw bytes so unaligned columns (e.g. 4-byte-aligned i64) never violate
                    // typed alignment preconditions.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            data.add(base as usize).cast::<u8>(),
                            dst_chunk.as_mut_ptr().cast::<u8>(),
                            8 * size_of::<T>(),
                        );
                    }
                } else {
                    if is_prefetching {
                        let pf_chunk = c + 2;
                        if let Some(pf) = idx_chunks.get(pf_chunk) {
                            // SAFETY: `pf` indices are verified in-bounds and prefetch is non-faulting.
                            unsafe {
                                prefetch_read(data.add(pf[0] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[1] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[2] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[3] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[4] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[5] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[6] as usize).cast::<u8>());
                                prefetch_read(data.add(pf[7] as usize).cast::<u8>());
                            }
                        }
                    }
                    // SAFETY: forwarded to the caller; the reads tolerate any alignment.
                    unsafe {
                        dst_chunk[0] = data.add(idx_chunk[0] as usize).read_unaligned();
                        dst_chunk[1] = data.add(idx_chunk[1] as usize).read_unaligned();
                        dst_chunk[2] = data.add(idx_chunk[2] as usize).read_unaligned();
                        dst_chunk[3] = data.add(idx_chunk[3] as usize).read_unaligned();
                        dst_chunk[4] = data.add(idx_chunk[4] as usize).read_unaligned();
                        dst_chunk[5] = data.add(idx_chunk[5] as usize).read_unaligned();
                        dst_chunk[6] = data.add(idx_chunk[6] as usize).read_unaligned();
                        dst_chunk[7] = data.add(idx_chunk[7] as usize).read_unaligned();
                    }
                }
            }
            for (dst, &row) in val_rem.iter_mut().zip(idx_rem) {
                // SAFETY: forwarded to the caller; the read tolerates any alignment.
                *dst = unsafe { data.add(row as usize).read_unaligned() };
            }
        }
    }

    let is_prefetching = data_size > GATHER_PREFETCH_MIN_BYTES;
    of_width!(width, T => {
        let values = out.dense::<T>(rows)?;
        dispatch(
            tier,
            GatherAllTask {
                values,
                index,
                data: data as *const T,
                is_prefetching,
            },
        );
    });
    Ok(())
}

/// Copies the values of the physical rows `index` of `data` into the dense storage of `out`, for
/// the rows `selected` alone: the loop that reads a column of a batch that a filter or a join made
/// and a later filter thinned out. Dispatched to the active SIMD tier with bounded software
/// prefetch on columns larger than L1 (`join.md` sec. 7).
///
/// # Safety
/// As for [`gather_all`], and `selected` are rows of the index.
unsafe fn gather_selected(
    out: &mut Vector,
    selected: &[u32],
    index: &[i32],
    width: usize,
    data: *const u8,
    data_size: u64,
    tier: Tier,
) -> KernelResult<()> {
    struct GatherSelectedTask<'a, T: Copy> {
        values: &'a mut [T],
        selected: &'a [u32],
        index: &'a [i32],
        data: *const T,
        is_prefetching: bool,
    }

    impl<T: Copy> SimdTask for GatherSelectedTask<'_, T> {
        type Output = ();

        #[inline(always)]
        fn run<S: Simd>(self, _: S) {
            let Self { values, selected, index, data, is_prefetching } = self;
            let (chunks, rest) = selected.as_chunks::<8>();
            for (c, rows) in chunks.iter().enumerate() {
                if is_prefetching {
                    if let Some(pf_rows) = chunks.get(c + 2) {
                        // SAFETY: `pf_rows` are valid indices into `index` and physical rows into `data`.
                        unsafe {
                            for &r in pf_rows {
                                let phys = *index.get_unchecked(r as usize) as u32 as usize;
                                prefetch_read(data.add(phys).cast::<u8>());
                            }
                        }
                    }
                }
                for &row in rows {
                    let row = row as usize;
                    // SAFETY: forwarded to the caller; the read tolerates any alignment.
                    unsafe {
                        let physical = *index.get_unchecked(row) as u32 as usize;
                        let value = data.add(physical).read_unaligned();
                        *values.get_unchecked_mut(row) = value;
                    }
                }
            }
            for &row in rest {
                let row = row as usize;
                // SAFETY: forwarded to the caller; the read tolerates any alignment.
                unsafe {
                    let physical = *index.get_unchecked(row) as u32 as usize;
                    let value = data.add(physical).read_unaligned();
                    *values.get_unchecked_mut(row) = value;
                }
            }
        }
    }

    let is_prefetching = data_size > GATHER_PREFETCH_MIN_BYTES;
    of_width!(width, T => {
        let values = out.dense::<T>(index.len())?;
        let values = values.get_mut(..index.len()).ok_or_else(|| {
            KernelError::invalid("a vector without room for its rows")
        })?;
        dispatch(
            tier,
            GatherSelectedTask {
                values,
                selected,
                index,
                data: data as *const T,
                is_prefetching,
            },
        );
    });
    Ok(())
}

/// Reads a column of type `ty` whose rows lie on many pages, each as a file of a table has
/// it: row `row` of the batch is a row of a page, as `at` tells. A page without memory has
/// NULL in its rows.
///
/// # Safety
/// The pages hold the rows, and as for [`load`].
pub unsafe fn load_apart(
    ty: SqlType,
    rows: usize,
    at: impl Fn(usize) -> (Page, usize),
    out: &mut Vector,
) -> KernelResult<()> {
    /// # Safety
    /// As for [`load_apart`].
    unsafe fn views<E: Entries>(
        rows: usize,
        at: impl Fn(usize) -> (Page, usize),
        out: &mut Vector,
    ) -> KernelResult<()> {
        let views = out.dense::<View>(rows)?;
        for (row, view) in views.iter_mut().enumerate() {
            let (page, physical) = at(row);
            if page.aux == 0 {
                *view = View::NULL;
                continue;
            }
            let valid_aux = (physical as u64)
                .checked_add(1)
                .and_then(|n| n.checked_mul(E::SIZE as u64))
                .is_some_and(|end| {
                    end <= page.aux_size
                        && end <= isize::MAX as u64
                        && page.aux.checked_add(end).is_some()
                });
            if !valid_aux {
                return Err(KernelError::invalid(format!(
                    "a row outside its auxiliary page [physicalRow={physical}, auxSize={}]",
                    page.aux_size
                )));
            }
            // SAFETY: `physical` was validated against `page.aux_size` and address wrap above;
            // the rest is forwarded to the caller.
            *view = unsafe { E::of(page).view(physical) }.ok_or_else(|| {
                KernelError::invalid(format!(
                    "a malformed value or one outside its data [physicalRow={physical}, \
                     dataSize={}]",
                    page.data.size
                ))
            })?;
        }
        Ok(())
    }

    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match ty.tag() {
            tag::VARCHAR => views::<VarcharEntries>(rows, at, out),
            tag::STRING => views::<StringEntries>(rows, at, out),
            tag::BINARY => views::<BinaryEntries>(rows, at, out),
            tag::ARRAY => views::<ArrayEntries>(rows, at, out),
            _ => {
                let null = null_of(ty)?;
                let width = out.width();
                let width_u64 = width as u64;
                of_width!(width, T => {
                    // SAFETY: `null` has `MAX_WIDTH >= width` bytes.
                    let null_val = (null.as_ptr() as *const T).read_unaligned();
                    let values = out.dense::<T>(rows)?;
                    for (row, value) in values.iter_mut().enumerate() {
                        let (page, physical) = at(row);
                        if page.data.address == 0 {
                            *value = null_val;
                            continue;
                        }
                        let Some(addr) = (physical as u64)
                            .checked_mul(width_u64)
                            .and_then(|offset| page.data.at(offset, width_u64))
                        else {
                            return Err(KernelError::invalid(format!(
                                "a row outside its data page [physicalRow={physical}, \
                                 dataSize={}, width={width}]",
                                page.data.size
                            )));
                        };
                        // SAFETY: `page.data.at` confirmed `width` bytes lie in `page.data`
                        // without address wrap; `read_unaligned` tolerates any alignment.
                        *value = (addr as *const T).read_unaligned();
                    }
                });
                Ok(())
            }
        }
    }
}

/// Reads a fixed-width column of type `ty` whose rows lie on pre-validated pages: row `i` reads
/// element `places[i]` from page base `bases[frames[i]]` without per-row bounds or null-page
/// checks. Callers validate each referenced frame once before calling this loop and fall back to
/// [`load_apart`] whenever a referenced frame is absent or out of bounds.
///
/// # Safety
/// Every `frame` in `frames` is `< bases.len()`, every `bases[frame]` is a valid non-null address
/// holding at least `(places[i] + 1) * width` readable bytes without overflow or address wrap, and
/// as for [`load`].
pub unsafe fn load_apart_fixed(
    ty: SqlType,
    frames: &[u16],
    places: &[u32],
    bases: &[u64],
    out: &mut Vector,
) -> KernelResult<()> {
    if ty.is_variable() {
        return Err(KernelError::invalid(format!(
            "load_apart_fixed does not accept variable type {ty}"
        )));
    }
    null_of(ty)?;
    if frames.len() != places.len() {
        return Err(KernelError::invalid(format!(
            "mismatched frame ({}) and place ({}) counts",
            frames.len(),
            places.len()
        )));
    }
    let rows = frames.len();
    let width = out.width();
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        of_width!(width, T => {
            let values = out.dense::<T>(rows)?;
            for ((value, &frame), &place) in values.iter_mut().zip(frames).zip(places) {
                let base = *bases.get_unchecked(frame as usize);
                *value = (base as *const T).add(place as usize).read_unaligned();
            }
        });
    }
    Ok(())
}

/// Which rows of a batch read which rows of a column of `rows` rows: each of `moves` is a row of the
/// batch, and the one of the column that it reads. Those that read the same one follow each other.
/// The batch has all its values after the one that `is_last`.
pub struct Placed<I> {
    pub moves: I,
    pub rows: usize,
    pub is_last: bool,
}

/// Reads the column of type `ty` that `desc` describes into some rows of a batch of `rows` rows, as
/// `placed` tells. The others keep the values they have. With `copies_texts` the texts go to the
/// arena of `out`, each once; otherwise the views point into the column.
///
/// A value of 8 bytes takes 3 loads and a store: its move, the entry of the row in the index of the
/// column, the value, and where it goes.
///
/// # Safety
/// As for [`load`]. The moves of `placed` name rows of the batch and of the column.
pub unsafe fn load_placed<I: Iterator<Item = (usize, usize)> + Clone>(
    desc: &ColumnDesc,
    column: u32,
    placed: &Placed<I>,
    ty: SqlType,
    rows: usize,
    copies_texts: bool,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    let null = null_of(ty)?;
    let width = out.width();
    if desc.layout == layout::ABSENT {
        // SAFETY: a value is as wide as those of its type.
        return unsafe { place_fixed(out, rows, width, placed, |_| null.as_ptr()) };
    }
    if desc.ty != ty.code() {
        return Err(KernelError::invalid(format!(
            "column {column} is a {}, not a {ty}",
            SqlType::of(desc.ty)
        )));
    }
    let views = match (ty.tag(), desc.layout) {
        (_, layout::FIXED) if !ty.is_variable() => {
            let physical_rows = desc.data_size / width as u64;
            let data = desc.data as *const u8;
            // SAFETY: the mapping's rows lie in the column, and the rest is forwarded to the caller,
            // here and below.
            return unsafe {
                match Mapping::placed(desc, column, desc.data, physical_rows, placed.rows)? {
                    Mapping::Index(index) => place_fixed(out, rows, width, placed, |row| {
                        data.add(*index.get_unchecked(row) as usize * width)
                    }),
                    mapping => place_fixed(out, rows, width, placed, |row| {
                        data.add(mapping.physical(row) * width)
                    }),
                }
            };
        }
        (tag::DECIMAL128 | tag::DECIMAL256, layout::COMPACT) => {
            let physical_rows = desc.data_size / size_of::<i64>() as u64;
            let data = desc.data as *const i64;
            // SAFETY: the mapping's rows lie in the column, and the rest is forwarded to the caller.
            let mapping =
                unsafe { Mapping::placed(desc, column, desc.data, physical_rows, placed.rows) }?;
            let read_i64 = |row: usize| unsafe { data.add(mapping.physical(row)).read_unaligned() };
            return match ty.tag() {
                tag::DECIMAL128 => {
                    let values = out.dense::<[u64; 2]>(rows)?;
                    for (to, from) in placed.moves.clone() {
                        // SAFETY: forwarded to the caller.
                        unsafe { *values.get_unchecked_mut(to) = widen_decimal128(read_i64(from)) };
                    }
                    Ok(())
                }
                _ => {
                    let values = out.dense::<[u64; 4]>(rows)?;
                    for (to, from) in placed.moves.clone() {
                        // SAFETY: forwarded to the caller.
                        unsafe { *values.get_unchecked_mut(to) = widen_decimal256(read_i64(from)) };
                    }
                    Ok(())
                }
            };
        }
        (tag::VARCHAR, layout::VARCHAR) => place_views::<VarcharEntries, I>,
        (tag::VARCHAR, layout::VARCHAR_SLICE) => place_views::<SliceEntries, I>,
        (tag::VARCHAR, layout::DICT) => {
            // SAFETY: forwarded to the caller.
            return unsafe { place_dict_views(desc, column, placed, ty, rows, copies_texts, out) };
        }
        (_, layout::DICT) if !ty.is_variable() && ty.tag() != tag::SYMBOL => {
            // SAFETY: forwarded to the caller.
            return unsafe { place_dict_fixed(desc, column, placed, ty, rows, out) };
        }
        (tag::STRING, layout::STRING) => place_views::<StringEntries, I>,
        (tag::BINARY, layout::BINARY) => place_views::<BinaryEntries, I>,
        (tag::ARRAY, layout::ARRAY) => place_views::<ArrayEntries, I>,
        _ => {
            return Err(KernelError::invalid(format!(
                "column {column} of {ty} has layout {}, which holds no {ty}",
                desc.layout
            )))
        }
    };
    // SAFETY: forwarded to the caller.
    unsafe { views(desc, column, placed, ty, rows, copies_texts, out) }
}

/// Copies the value at `address(row)`, for each row of a column that `placed` names, to its place
/// among `rows` values.
///
/// # Safety
/// As for [`load_placed`], and `address(row)` points at `width` readable bytes.
unsafe fn place_fixed<I: Iterator<Item = (usize, usize)> + Clone>(
    out: &mut OwnedVector,
    rows: usize,
    width: usize,
    placed: &Placed<I>,
    address: impl Fn(usize) -> *const u8,
) -> KernelResult<()> {
    of_width!(width, T => {
        let values = out.dense::<T>(rows)?;
        for (to, from) in placed.moves.clone() {
            // SAFETY: forwarded to the caller; the read tolerates any alignment.
            unsafe {
                let value = (address(from) as *const T).read_unaligned();
                *values.get_unchecked_mut(to) = value;
            }
        }
    });
    Ok(())
}

/// Reads values that vary in size, see [`load_placed`].
///
/// # Safety
/// As for [`load_placed`].
unsafe fn place_views<E: Entries, I: Iterator<Item = (usize, usize)> + Clone>(
    desc: &ColumnDesc,
    column: u32,
    placed: &Placed<I>,
    ty: SqlType,
    rows: usize,
    copies_texts: bool,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    let physical_rows = desc.aux_size / E::SIZE as u64;
    // SAFETY: forwarded to the caller, here and below. The mapping's rows lie in the column.
    let mapping = unsafe { Mapping::placed(desc, column, desc.aux, physical_rows, placed.rows) }?;
    let entries = E::of(Page {
        data: Data { address: desc.data, size: desc.data_size },
        aux: desc.aux,
        aux_size: desc.aux_size,
    });
    let (views, arena) = out.views(rows)?;
    let mut last = (usize::MAX, View::NULL);
    let mut bytes = 0usize;
    for (to, from) in placed.moves.clone() {
        if from != last.0 {
            let physical = mapping.physical(from);
            let view =
                unsafe { entries.view(physical) }.ok_or_else(|| outside(desc, column, physical))?;
            bytes = bytes.saturating_add(view.size(ty));
            last = (from, view);
        }
        unsafe { *views.get_unchecked_mut(to) = last.1 };
    }
    if !copies_texts {
        return Ok(());
    }
    // the texts of these rows take one chunk, and while others follow, chunks grow by half
    let known = arena.taken().saturating_add(bytes);
    arena.expect(if placed.is_last {
        known
    } else {
        known.saturating_add(known / 2)
    });
    last = (usize::MAX, View::NULL);
    for (to, from) in placed.moves.clone() {
        let view = unsafe { views.get_unchecked_mut(to) };
        if from != last.0 {
            last = (from, unsafe { view.copy_to(ty, arena) }?);
        }
        *view = last.1;
    }
    Ok(())
}

/// Copies the value at `address(row)` of each row of `sel`, of a batch of
/// `rows` rows, into the dense storage of `out`.
///
/// # Safety
/// `address(row)` points at `width` readable bytes for every selected row.
unsafe fn gather(
    out: &mut Vector,
    rows: usize,
    sel: Sel,
    width: usize,
    address: impl Fn(usize) -> *const u8,
) -> KernelResult<()> {
    of_width!(width, T => {
        let values = out.dense::<T>(rows)?;
        sel.for_each(|row| {
            // SAFETY: forwarded to the caller; the read tolerates any
            // alignment.
            values[row] = unsafe { (address(row) as *const T).read_unaligned() };
        });
    });
    Ok(())
}

/// Validated metadata and row mapping of a [`layout::DICT`] column.
pub(crate) struct DictInput<'a> {
    codes_base: u64,
    codes_len: usize,
    pub aux: u64,
    pub dict_len: u32,
    pub dict_id: u64,
    pub aux_size: u64,
    pub entry_size: usize,
    pub mapping: Mapping<'a>,
}

impl<'a> DictInput<'a> {
    /// Entry size and required alignment for a supported [`layout::DICT`] type.
    fn entry_layout(ty: SqlType) -> Option<(usize, usize)> {
        match ty.tag() {
            tag::VARCHAR => Some((SliceEntries::SIZE, align_of::<u64>())),
            tag::SYMBOL | tag::RECORD | tag::NULL => None,
            _ if ty.is_variable() => None,
            _ => {
                let width = ty.fixed_width()?;
                Some((width, width.min(align_of::<u64>())))
            }
        }
    }

    /// Cheap eligibility pre-check for dictionary caches (`DictGroupCache`, `DictHashCache`)
    /// without running full `Mapping::of` validation.
    ///
    /// Returns `false` for oversized dictionaries (`dict_len > max_entries`) or any descriptor
    /// with obvious header issues (`dict_id == 0`, unsupported type, misaligned or overflowing
    /// `aux_size`), letting the standard `DictInput::parse` path report the exact error once.
    #[inline]
    pub(crate) fn is_cache_eligible(
        desc: &ColumnDesc,
        expected: SqlType,
        max_entries: u32,
    ) -> bool {
        if desc.layout != layout::DICT
            || desc.error_count != 0
            || desc.ty != expected.code()
            || desc.symbols == 0
            || desc.data_size > isize::MAX as u64
            || desc.aux_size > isize::MAX as u64
        {
            return false;
        }
        let Some((entry_size, _)) = Self::entry_layout(expected) else {
            return false;
        };
        let entry_size = entry_size as u64;
        desc.aux_size.is_multiple_of(entry_size)
            && (desc.aux_size / entry_size) <= max_entries as u64
    }

    /// Validates a [`layout::DICT`] descriptor and builds its row mapping.
    ///
    /// # Safety
    /// As for [`load`].
    pub(crate) unsafe fn parse(
        desc: &ColumnDesc,
        column: u32,
        expected: SqlType,
        rows: usize,
        sel: Sel,
    ) -> KernelResult<Self> {
        if desc.layout != layout::DICT {
            return Err(another_layout(desc, column, expected));
        }
        if desc.ty != expected.code() {
            return Err(another_type(desc, column, expected));
        }
        let Some((entry_size, entry_align)) = Self::entry_layout(expected) else {
            return Err(another_layout(desc, column, expected));
        };
        if desc.symbols == 0 {
            return Err(KernelError::invalid(format!(
                "column {column} has layout DICT with dict_id 0"
            )));
        }
        if desc.data_size > isize::MAX as u64 {
            return Err(KernelError::invalid(format!(
                "column {column} has dict codes size {} exceeding isize::MAX",
                desc.data_size
            )));
        }
        if desc.aux_size > isize::MAX as u64 {
            return Err(KernelError::invalid(format!(
                "column {column} has dict aux size {} exceeding isize::MAX",
                desc.aux_size
            )));
        }
        if !desc.data_size.is_multiple_of(size_of::<i32>() as u64) {
            return Err(KernelError::invalid(format!(
                "column {column} has unaligned dict codes size {}",
                desc.data_size
            )));
        }
        if !desc.aux_size.is_multiple_of(entry_size as u64) {
            return Err(KernelError::invalid(format!(
                "column {column} has unaligned dict aux size {} [entrySize={entry_size}]",
                desc.aux_size
            )));
        }
        let dict_len_u64 = desc.aux_size / entry_size as u64;
        // Local codes are signed `i32` with `-1` for NULL and `0..dict_len` for entries,
        // so at most 2^31 entries (`0..=i32::MAX`) are addressable.
        if dict_len_u64 > (1u64 << 31) {
            return Err(KernelError::invalid(format!(
                "column {column} has dict length {dict_len_u64} exceeding i32 code space"
            )));
        }
        let dict_len = dict_len_u64 as u32;
        if dict_len > 0 {
            if desc.aux == 0 || !(desc.aux as usize).is_multiple_of(entry_align) {
                return Err(KernelError::invalid(format!(
                    "column {column} has dict entries at a null or misaligned address \
                     [address={:#x}, dictLen={dict_len}, align={entry_align}]",
                    desc.aux
                )));
            }
            let aux_size_usize = usize::try_from(desc.aux_size).map_err(|_| {
                KernelError::invalid(format!(
                    "column {column} has dict aux size {} exceeding usize",
                    desc.aux_size
                ))
            })?;
            if desc.aux.checked_add(desc.aux_size).is_none()
                || (desc.aux as usize).checked_add(aux_size_usize).is_none()
            {
                return Err(KernelError::invalid(format!(
                    "column {column} has dict aux address overflow \
                     [address={:#x}, auxSize={}]",
                    desc.aux, desc.aux_size
                )));
            }
        }
        let physical_rows = desc.data_size / size_of::<i32>() as u64;
        if physical_rows > 0 {
            check_address::<i32>(desc.data, physical_rows, column, "dict codes")?;
            let data_size_usize = usize::try_from(desc.data_size).map_err(|_| {
                KernelError::invalid(format!(
                    "column {column} has dict codes size {} exceeding usize",
                    desc.data_size
                ))
            })?;
            if desc.data.checked_add(desc.data_size).is_none()
                || (desc.data as usize).checked_add(data_size_usize).is_none()
            {
                return Err(KernelError::invalid(format!(
                    "column {column} has dict codes address overflow \
                     [address={:#x}, dataSize={}]",
                    desc.data, desc.data_size
                )));
            }
        }
        // SAFETY: forwarded to the caller.
        let mapping = unsafe { Mapping::of(desc, column, physical_rows, rows, sel) }?;
        Ok(Self {
            codes_base: desc.data,
            codes_len: physical_rows as usize,
            aux: desc.aux,
            dict_len,
            dict_id: desc.symbols,
            aux_size: desc.aux_size,
            entry_size,
            mapping,
        })
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn invalid_code(
        column: u32,
        physical: usize,
        code: i32,
        dict_len: u32,
    ) -> KernelError {
        KernelError::invalid(format!(
            "column {column} has out-of-range dict code {code} \
             [physicalRow={physical}, dictLen={dict_len}]"
        ))
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn malformed_entry(column: u32, physical: usize, code: u32) -> KernelError {
        KernelError::invalid(format!(
            "column {column} has a malformed dict entry [physicalRow={physical}, code={code}]"
        ))
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn malformed_dict_entry(column: u32, code: u32) -> KernelError {
        KernelError::invalid(format!(
            "column {column} has a malformed dict entry [dictEntry={code}]"
        ))
    }

    /// Reads the `i32` code at `physical`, which `mapping` validated lies in `codes`.
    #[inline(always)]
    pub(crate) fn code_at_physical(&self, physical: usize) -> i32 {
        debug_assert!(physical < self.codes_len);
        // SAFETY: `Mapping::of` validated every physical row lies in `0..self.codes_len`,
        // and the caller guarantees every mapped physical row points to readable memory
        // (even when `codes_base` is frame-row-shifted before a Parquet decode window).
        unsafe { read_at::<i32>(self.codes_base, physical * size_of::<i32>()) }
    }

    /// Borrows the contiguous slice of `len` codes starting at `start`, which `mapping`
    /// validated lies within the readable rows of this batch.
    #[inline(always)]
    pub(crate) fn codes_slice(&self, start: usize, len: usize) -> &'a [i32] {
        debug_assert!(start
            .checked_add(len)
            .is_some_and(|end| end <= self.codes_len));
        if len == 0 {
            &[]
        } else {
            // SAFETY: `Mapping::of` validated `[start..start + len)` lies in `0..self.codes_len`
            // without address overflow, `codes_base` is 4-byte aligned, and the caller guarantees
            // mapped rows `[start..start + len)` point to readable `i32` codes for `'a`.
            unsafe {
                let ptr = (self.codes_base + (start * size_of::<i32>()) as u64) as *const i32;
                slice::from_raw_parts(ptr, len)
            }
        }
    }

    /// Decodes a `VARCHAR` dictionary entry at `code < self.dict_len` into a [`View`].
    ///
    /// # Safety
    /// `self` describes a `VARCHAR` dictionary column with `code < self.dict_len`, and its
    /// underlying memory stays valid for the lifetime of the returned [`View`].
    #[inline(always)]
    pub(crate) unsafe fn view_of_code(
        &self,
        code: u32,
        column: u32,
        physical: usize,
    ) -> KernelResult<View> {
        debug_assert!(code < self.dict_len);
        // SAFETY: forwarded to the caller.
        unsafe { SliceEntries { aux: self.aux }.view(code as usize) }
            .ok_or_else(|| Self::malformed_entry(column, physical, code))
    }

    /// Decodes a `VARCHAR` dictionary entry at `code < self.dict_len` into a [`View`] without
    /// tying errors to a specific batch row (used by deduplicated unseen-code consumers).
    ///
    /// # Safety
    /// As for [`DictInput::view_of_code`].
    #[inline(always)]
    pub(crate) unsafe fn view_of_entry(&self, code: u32, column: u32) -> KernelResult<View> {
        debug_assert!(code < self.dict_len);
        // SAFETY: forwarded to the caller.
        unsafe { SliceEntries { aux: self.aux }.view(code as usize) }
            .ok_or_else(|| Self::malformed_dict_entry(column, code))
    }

    /// Returns a pointer to the fixed-width dictionary entry at `code < self.dict_len`.
    ///
    /// # Safety
    /// `code < self.dict_len` and `self` describes a fixed-width dictionary column.
    #[inline(always)]
    pub(crate) unsafe fn fixed_ptr_of_code(&self, code: u32) -> *const u8 {
        debug_assert!(code < self.dict_len);
        // SAFETY: `code < self.dict_len`, so `code * entry_size < aux_size`.
        unsafe { (self.aux as *const u8).add(code as usize * self.entry_size) }
    }
}

/// [`Entries`] / [`TextEntries`] adapter over a validated `VARCHAR` [`layout::DICT`] column.
#[derive(Copy, Clone)]
struct DictSliceEntries {
    codes: u64,
    aux: u64,
    dict_len: u32,
}

impl DictSliceEntries {
    #[inline(always)]
    fn of_dict(dict: &DictInput) -> Self {
        Self {
            codes: dict.codes_base,
            aux: dict.aux,
            dict_len: dict.dict_len,
        }
    }

    /// Reads the physical row's dictionary code.
    ///
    /// # Safety
    /// `row` lies within `codes`.
    #[inline(always)]
    unsafe fn code(self, row: usize) -> i32 {
        // SAFETY: forwarded to the caller.
        unsafe { read_at::<i32>(self.codes, row * size_of::<i32>()) }
    }
}

impl Entries for DictSliceEntries {
    const SIZE: usize = size_of::<i32>();

    fn of(page: Page) -> Self {
        Self {
            codes: page.data.address,
            aux: page.aux,
            dict_len: 0,
        }
    }

    #[inline(always)]
    unsafe fn is_null(self, row: usize) -> Option<bool> {
        // SAFETY: forwarded to the caller.
        let code = unsafe { self.code(row) };
        if (code as u32) < self.dict_len {
            // SAFETY: `code < dict_len` lies in `aux`.
            unsafe { SliceEntries { aux: self.aux }.is_null(code as usize) }
        } else if code == -1 {
            Some(true)
        } else {
            None
        }
    }

    #[inline(always)]
    unsafe fn view(self, row: usize) -> Option<View> {
        // SAFETY: forwarded to the caller.
        let code = unsafe { self.code(row) };
        if (code as u32) < self.dict_len {
            // SAFETY: `code < dict_len` lies in `aux`.
            unsafe { SliceEntries { aux: self.aux }.view(code as usize) }
        } else if code == -1 {
            Some(View::NULL)
        } else {
            None
        }
    }
}

impl TextEntries for DictSliceEntries {
    #[inline(always)]
    unsafe fn word(self, row: usize) -> Option<u64> {
        // SAFETY: forwarded to the caller.
        let code = unsafe { self.code(row) };
        if (code as u32) < self.dict_len {
            // SAFETY: `code < dict_len` lies in `aux`.
            unsafe { SliceEntries { aux: self.aux }.word(code as usize) }
        } else if code == -1 {
            Some(VARCHAR_NULL)
        } else {
            None
        }
    }

    const NOT_ASCII: Needle = NOT_ASCII_VARCHAR;

    fn needle(bytes: Option<&[u8]>) -> Needle {
        SliceEntries::needle(bytes)
    }
}

/// Materializes a `VARCHAR` [`layout::DICT`] column into [`View`]s, validating every accessed code.
///
/// # Safety
/// As for [`load`].
unsafe fn read_dict_views(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, cx.ty, cx.rows, cx.sel) }?;
    let decode = |physical: usize| -> KernelResult<View> {
        let code = dict.code_at_physical(physical);
        if (code as u32) < dict.dict_len {
            // SAFETY: `code < dict_len`; lifetime forwarded to caller.
            unsafe { dict.view_of_code(code as u32, column, physical) }
        } else if code == -1 {
            Ok(View::NULL)
        } else {
            Err(DictInput::invalid_code(
                column,
                physical,
                code,
                dict.dict_len,
            ))
        }
    };
    if let Mapping::Shared(physical) = dict.mapping {
        return out.set_scalar(decode(physical)?);
    }
    let views = out.dense::<View>(cx.rows)?;
    match (cx.sel, &dict.mapping) {
        (Sel::All(rows), Mapping::Run { start, step: 1 }) => {
            let start = *start as usize;
            let codes = dict.codes_slice(start, rows);
            for (i, (slot, &code)) in views.iter_mut().zip(codes).enumerate() {
                if (code as u32) < dict.dict_len {
                    // SAFETY: `code < dict_len`; lifetime forwarded to caller.
                    *slot = unsafe { dict.view_of_code(code as u32, column, start + i) }?;
                } else if code == -1 {
                    *slot = View::NULL;
                } else {
                    return Err(DictInput::invalid_code(
                        column,
                        start + i,
                        code,
                        dict.dict_len,
                    ));
                }
            }
        }
        _ => {
            cx.sel.try_for_each(|row| {
                views[row] = decode(dict.mapping.physical(row))?;
                Ok(())
            })?;
        }
    }
    Ok(())
}

/// Parses a `VARCHAR` [`layout::DICT`] column once and materializes both dense [`View`]s into
/// `out` and dense `i32` codes into `codes_out` in a single pass.
///
/// Returns `(dict_id, dict_len)` on success. Callers must ensure `desc.error_count == 0`.
///
/// # Safety
/// As for [`load`].
pub(crate) unsafe fn read_dict_varchar_with_codes(
    desc: &ColumnDesc,
    column: u32,
    rows: usize,
    out: &mut Vector,
    codes_out: &mut crate::allocator::AcVec<i32>,
) -> KernelResult<(u64, u32)> {
    debug_assert_eq!(desc.error_count, 0);
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, SqlType::VARCHAR, rows, Sel::All(rows)) }?;
    codes_out.clear();
    codes_out.resize(rows, -1)?;
    let dst_codes = &mut codes_out[..];
    match &dict.mapping {
        Mapping::Empty => {
            // SAFETY: an empty vector reads nothing.
            unsafe { out.borrow(desc.data as *const u8, 0, false) };
        }
        &Mapping::Shared(physical) => {
            let code = dict.code_at_physical(physical);
            let view = if (code as u32) < dict.dict_len {
                // SAFETY: `code < dict_len`; lifetime forwarded to caller.
                unsafe { dict.view_of_code(code as u32, column, physical) }?
            } else if code == -1 {
                View::NULL
            } else {
                return Err(DictInput::invalid_code(
                    column,
                    physical,
                    code,
                    dict.dict_len,
                ));
            };
            let views = out.dense::<View>(rows)?;
            views.fill(view);
            dst_codes.fill(code);
        }
        &Mapping::Run { start, step: 1 } => {
            let start = start as usize;
            let src_codes = dict.codes_slice(start, rows);
            let views = out.dense::<View>(rows)?;
            for (i, ((slot, dst_code), &code)) in views
                .iter_mut()
                .zip(dst_codes.iter_mut())
                .zip(src_codes)
                .enumerate()
            {
                *dst_code = code;
                if (code as u32) < dict.dict_len {
                    // SAFETY: `code < dict_len`; lifetime forwarded to caller.
                    *slot = unsafe { dict.view_of_code(code as u32, column, start + i) }?;
                } else if code == -1 {
                    *slot = View::NULL;
                } else {
                    return Err(DictInput::invalid_code(
                        column,
                        start + i,
                        code,
                        dict.dict_len,
                    ));
                }
            }
        }
        _ => {
            let views = out.dense::<View>(rows)?;
            for row in 0..rows {
                let physical = dict.mapping.physical(row);
                let code = dict.code_at_physical(physical);
                dst_codes[row] = code;
                views[row] = if (code as u32) < dict.dict_len {
                    // SAFETY: `code < dict_len`; lifetime forwarded to caller.
                    unsafe { dict.view_of_code(code as u32, column, physical) }?
                } else if code == -1 {
                    View::NULL
                } else {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                };
            }
        }
    }
    Ok((dict.dict_id, dict.dict_len))
}

/// Maximum dictionary entry count cached per `dict_id` in direct-column caches (1M entries = 128 KB
/// bitset or 4 MB length table).
const MAX_DICT_CACHE_LEN: u32 = 1 << 20;
/// Small dictionaries at or below this size are cached eagerly on the first batch regardless of
/// batch row count.
const EAGER_DICT_CACHE_LEN: u32 = 64;

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum DictBitMode {
    Empty,
    All(u8),
    Single { slot: u32, hit: u8, miss: u8 },
    Bits,
}

/// Incremental summary while streaming bits into [`DictBitCache`] without a temporary byte buffer.
pub(crate) struct DictBitSummary {
    ones: usize,
    first_one: u32,
    first_zero: u32,
    saw_zero: bool,
}

/// Per-`dict_id` cached predicate bitmask over dictionary entries (`0..dict_len`) plus the NULL
/// slot (`slot = 0`, `code = -1`). Entry `code` sits at `slot = code + 1`.
pub struct DictBitCache {
    dict_id: u64,
    dict_len: u32,
    aux: u64,
    seen_rows: usize,
    given_up_id: u64,
    mode: DictBitMode,
    words: AcVec<u64>,
}

impl DictBitCache {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            aux: 0,
            seen_rows: 0,
            given_up_id: 0,
            mode: DictBitMode::Empty,
            words: AcVec::new_in(allocator),
        }
    }

    pub fn clear(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.aux = 0;
        self.seen_rows = 0;
        self.given_up_id = 0;
        self.mode = DictBitMode::Empty;
        self.words.clear();
    }

    pub fn renew(&mut self, excess: &mut crate::kernel::lists::Excess) -> bool {
        use crate::kernel::lists::Renew;
        self.clear();
        self.words.renew(excess);
        !excess.takes(size_of::<Self>())
    }

    #[inline(always)]
    fn is_ready(&self, dict: &DictInput) -> bool {
        self.mode != DictBitMode::Empty
            && self.dict_id == dict.dict_id
            && self.dict_len == dict.dict_len
            && self.aux == dict.aux
    }

    /// Checks readiness and cache thresholds for `dict`; returns `Some(true)` if already cached,
    /// `Some(false)` if caching is skipped, or `None` after resetting `self.words` for building.
    fn prepare_build(&mut self, dict: &DictInput, sel_rows: usize) -> KernelResult<Option<bool>> {
        if self.is_ready(dict) {
            return Ok(Some(true));
        }
        if dict.dict_len > MAX_DICT_CACHE_LEN || self.given_up_id == dict.dict_id {
            return Ok(Some(false));
        }
        if self.dict_id != dict.dict_id || self.dict_len != dict.dict_len || self.aux != dict.aux {
            self.dict_id = dict.dict_id;
            self.dict_len = dict.dict_len;
            self.aux = dict.aux;
            self.seen_rows = 0;
            self.mode = DictBitMode::Empty;
        }
        self.seen_rows = self.seen_rows.saturating_add(sel_rows);
        if dict.dict_len > EAGER_DICT_CACHE_LEN && self.seen_rows < dict.dict_len as usize {
            return Ok(Some(false));
        }
        let word_count = (dict.dict_len as usize + 1).div_ceil(64);
        self.mode = DictBitMode::Empty;
        self.words.clear();
        self.words.resize(word_count, 0)?;
        Ok(None)
    }

    /// Evaluates `0..dict.dict_len` once per `dict_id` when worth caching and stores the compact
    /// bitmask / single-slot / constant summary. Returns `Ok(true)` when ready to serve `lookup`.
    /// If `eval_entry` returns `None` (malformed unreferenced entry), marks `given_up_id` and
    /// returns `Ok(false)` so the caller falls back to per-row validation.
    fn ensure_ready(
        &mut self,
        dict: &DictInput,
        sel_rows: usize,
        null_bit: bool,
        mut eval_entry: impl FnMut(u32) -> Option<bool>,
    ) -> KernelResult<bool> {
        if let Some(ready) = self.prepare_build(dict, sel_rows)? {
            return Ok(ready);
        }
        let total = dict.dict_len as usize + 1;
        let mut ones = 0usize;
        let mut first_one = 0u32;
        let mut first_zero = 0u32;
        let mut saw_zero = false;
        if null_bit {
            self.words[0] = 1;
            ones = 1;
            first_one = 0;
        } else {
            first_zero = 0;
            saw_zero = true;
        }
        for code in 0..dict.dict_len {
            let Some(matched) = eval_entry(code) else {
                self.mode = DictBitMode::Empty;
                self.given_up_id = dict.dict_id;
                return Ok(false);
            };
            let slot = code + 1;
            if matched {
                self.words[(slot >> 6) as usize] |= 1u64 << (slot & 63);
                if ones == 0 {
                    first_one = slot;
                }
                ones += 1;
            } else if !saw_zero {
                first_zero = slot;
                saw_zero = true;
            }
        }
        self.finalize_mode(total, ones, first_one, first_zero);
        Ok(true)
    }

    /// Resets the bitset and reserves zeroed words for `dict_len + 1` slots (`slot 0` for NULL,
    /// `slot = code + 1` for entry `code`). On OOM, leaves the cache empty with `dict_id == 0`.
    pub(crate) fn begin_words(&mut self, dict_len: u32) -> KernelResult<DictBitSummary> {
        self.clear();
        let word_count = (dict_len as usize + 1).div_ceil(64);
        self.words.resize(word_count, 0)?;
        Ok(DictBitSummary {
            ones: 0,
            first_one: 0,
            first_zero: 0,
            saw_zero: false,
        })
    }

    /// Writes a single resolved slot bit directly into `self.words` during streaming construction.
    #[inline(always)]
    pub(crate) fn record_bit(&mut self, summary: &mut DictBitSummary, slot: u32, is_true: bool) {
        if is_true {
            self.words[(slot >> 6) as usize] |= 1u64 << (slot & 63);
            if summary.ones == 0 {
                summary.first_one = slot;
            }
            summary.ones += 1;
        } else if !summary.saw_zero {
            summary.first_zero = slot;
            summary.saw_zero = true;
        }
    }

    /// Commits a streamed bitset once every slot `0..=dict.dict_len` has been written.
    pub(crate) fn finish_words(&mut self, dict: &DictInput, summary: DictBitSummary) {
        self.dict_id = dict.dict_id;
        self.dict_len = dict.dict_len;
        self.aux = dict.aux;
        self.finalize_mode(
            dict.dict_len as usize + 1,
            summary.ones,
            summary.first_one,
            summary.first_zero,
        );
    }

    /// Populates the bitmask from a resolved per-entry slice (`0` or `1`, length `dict.dict_len`).
    pub(crate) fn populate_from_bytes(
        &mut self,
        dict: &DictInput,
        null_bit: bool,
        entries: &[u8],
    ) -> KernelResult<()> {
        let mut summary = self.begin_words(dict.dict_len)?;
        self.record_bit(&mut summary, 0, null_bit);
        for (code, &v) in entries.iter().enumerate() {
            self.record_bit(&mut summary, code as u32 + 1, v != 0);
        }
        self.finish_words(dict, summary);
        Ok(())
    }

    fn finalize_mode(&mut self, total: usize, ones: usize, first_one: u32, first_zero: u32) {
        self.mode = if ones == 0 {
            DictBitMode::All(0)
        } else if ones == total {
            DictBitMode::All(1)
        } else if ones == 1 {
            DictBitMode::Single { slot: first_one, hit: 1, miss: 0 }
        } else if ones + 1 == total {
            DictBitMode::Single { slot: first_zero, hit: 0, miss: 1 }
        } else {
            DictBitMode::Bits
        };
    }

    #[inline(always)]
    fn value_for_slot(&self, slot: u32) -> u8 {
        match self.mode {
            DictBitMode::All(v) => v,
            DictBitMode::Single { slot: target, hit, miss } => {
                if slot == target {
                    hit
                } else {
                    miss
                }
            }
            DictBitMode::Bits => ((self.words[(slot >> 6) as usize] >> (slot & 63)) & 1) as u8,
            DictBitMode::Empty => 0,
        }
    }

    /// Evaluates every selected row in `dict` against the cached predicate in SIMD, validating
    /// every accessed dictionary code.
    pub(crate) fn lookup(
        &self,
        dict: &DictInput,
        column: u32,
        cx: &Cx,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if dict.dict_len != self.dict_len {
            return Err(KernelError::invalid(format!(
                "column {column} dict bit cache length mismatch [expected={}, actual={}]",
                self.dict_len, dict.dict_len
            )));
        }
        if self.mode == DictBitMode::Bits
            && self.words.len() < (dict.dict_len as usize + 1).div_ceil(64)
        {
            return Err(KernelError::invalid(format!(
                "column {column} dict bit cache storage is truncated [words={}, dictLen={}]",
                self.words.len(),
                dict.dict_len
            )));
        }
        match &dict.mapping {
            Mapping::Empty => {
                out.dense::<u8>(0)?;
                Ok(())
            }
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let slot = code.wrapping_add(1) as u32;
                if slot > dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                out.set_scalar(self.value_for_slot(slot))
            }
            _ => match self.mode {
                DictBitMode::All(val) => {
                    validate_dict_codes(dict, column, cx)?;
                    out.set_scalar(val)
                }
                DictBitMode::Single { slot: target_slot, hit, miss } => {
                    let target = out.dense::<u8>(cx.rows)?;
                    if !dispatch(
                        cx.tier,
                        DictLookupSingle { dict, sel: cx.sel, target_slot, hit, miss, target },
                    ) {
                        return Err(find_invalid_dict_code(dict, column, cx.sel));
                    }
                    Ok(())
                }
                DictBitMode::Bits => {
                    let target = out.dense::<u8>(cx.rows)?;
                    if !dispatch(
                        cx.tier,
                        DictLookupBits {
                            dict,
                            sel: cx.sel,
                            words: self.words.as_slice(),
                            target,
                        },
                    ) {
                        return Err(find_invalid_dict_code(dict, column, cx.sel));
                    }
                    Ok(())
                }
                DictBitMode::Empty => Err(KernelError::invalid("dict bit cache is empty")),
            },
        }
    }
}

/// Validates every accessed dictionary code in `dict` via SIMD `(code + 1) as u32 <= dict_len`.
pub(crate) fn validate_dict_codes(dict: &DictInput, column: u32, cx: &Cx) -> KernelResult<()> {
    if !dispatch(cx.tier, ValidateDictCodes { dict, sel: cx.sel }) {
        return Err(find_invalid_dict_code(dict, column, cx.sel));
    }
    Ok(())
}

#[cold]
#[inline(never)]
pub(crate) fn find_invalid_dict_code(dict: &DictInput, column: u32, sel: Sel) -> KernelError {
    let mut found = None;
    sel.for_each(|row| {
        if found.is_none() {
            let physical = dict.mapping.physical(row);
            let code = dict.code_at_physical(physical);
            if code.wrapping_add(1) as u32 > dict.dict_len {
                found = Some(DictInput::invalid_code(
                    column,
                    physical,
                    code,
                    dict.dict_len,
                ));
            }
        }
    });
    found.unwrap_or_else(|| DictInput::invalid_code(column, 0, -2, dict.dict_len))
}

struct ValidateDictCodes<'a, 'b> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
}

impl SimdTask for ValidateDictCodes<'_, '_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { dict, sel } = self;
        let limit = splat(dict.dict_len);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (chunks, tail) = codes.as_chunks::<LANES>();
                for chunk in chunks {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                }
                tail.iter()
                    .all(|&c| c.wrapping_add(1) as u32 <= dict.dict_len)
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (chunks, tail) = index.as_chunks::<LANES>();
                for chunk in chunks {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                }
                tail.iter().all(|&idx| {
                    dict.code_at_physical(idx as usize).wrapping_add(1) as u32 <= dict.dict_len
                })
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let c = dict.code_at_physical(dict.mapping.physical(row));
                    ok &= c.wrapping_add(1) as u32 <= dict.dict_len;
                });
                ok
            }
        }
    }
}

struct DictLookupSingle<'a, 'b> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
    target_slot: u32,
    hit: u8,
    miss: u8,
    target: &'a mut [u8],
}

impl SimdTask for DictLookupSingle<'_, '_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { dict, sel, target_slot, hit, miss, target } = self;
        let limit = splat(dict.dict_len);
        let want = splat(target_slot);
        let hit_v = splat(hit);
        let miss_v = splat(miss);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = slots
                        .simd_eq(want)
                        .cast::<i8>()
                        .select(hit_v, miss_v)
                        .to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    let slot = code.wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = if slot == target_slot { hit } else { miss };
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = slots
                        .simd_eq(want)
                        .cast::<i8>()
                        .select(hit_v, miss_v)
                        .to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let slot = dict.code_at_physical(idx as usize).wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = if slot == target_slot { hit } else { miss };
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let slot = dict
                        .code_at_physical(dict.mapping.physical(row))
                        .wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        ok = false;
                    } else {
                        target[row] = if slot == target_slot { hit } else { miss };
                    }
                });
                ok
            }
        }
    }
}

struct DictLookupBits<'a, 'b> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
    words: &'a [u64],
    target: &'a mut [u8],
}

impl SimdTask for DictLookupBits<'_, '_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { dict, sel, words, target } = self;
        let limit = splat(dict.dict_len);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let word_idx = (slots >> splat(6)).cast::<usize>();
                    let bit_idx = (slots & splat(63)).cast::<u64>();
                    let w = simd_gather(words, word_idx, Mask::splat(true));
                    *out = ((w >> bit_idx) & splat(1u64)).cast::<u8>().to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    let slot = code.wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = ((words[(slot >> 6) as usize] >> (slot & 63)) & 1) as u8;
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let word_idx = (slots >> splat(6)).cast::<usize>();
                    let bit_idx = (slots & splat(63)).cast::<u64>();
                    let w = simd_gather(words, word_idx, Mask::splat(true));
                    *out = ((w >> bit_idx) & splat(1u64)).cast::<u8>().to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let slot = dict.code_at_physical(idx as usize).wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = ((words[(slot >> 6) as usize] >> (slot & 63)) & 1) as u8;
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let slot = dict
                        .code_at_physical(dict.mapping.physical(row))
                        .wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        ok = false;
                    } else {
                        target[row] = ((words[(slot >> 6) as usize] >> (slot & 63)) & 1) as u8;
                    }
                });
                ok
            }
        }
    }
}

/// Per-`dict_id` cached pre-computed lengths (`slot = 0` is `-1` for NULL, `slot = code + 1` is
/// length of entry `code`) for `VARCHAR` [`layout::DICT`] columns.
pub struct DictLengthCache {
    dict_id: u64,
    dict_len: u32,
    aux: u64,
    seen_rows: usize,
    given_up_id: u64,
    is_ready: bool,
    lengths: AcVec<i32>,
}

impl DictLengthCache {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            aux: 0,
            seen_rows: 0,
            given_up_id: 0,
            is_ready: false,
            lengths: AcVec::new_in(allocator),
        }
    }

    pub fn clear(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.aux = 0;
        self.seen_rows = 0;
        self.given_up_id = 0;
        self.is_ready = false;
        self.lengths.clear();
    }

    pub fn renew(&mut self, excess: &mut crate::kernel::lists::Excess) -> bool {
        use crate::kernel::lists::Renew;
        self.clear();
        self.lengths.renew(excess);
        !excess.takes(size_of::<Self>())
    }

    #[inline(always)]
    fn is_cached(&self, dict: &DictInput) -> bool {
        self.is_ready
            && self.dict_id == dict.dict_id
            && self.dict_len == dict.dict_len
            && self.aux == dict.aux
    }

    fn ensure_ready<const CHARS: bool>(
        &mut self,
        dict: &DictInput,
        sel_rows: usize,
    ) -> KernelResult<bool> {
        if self.is_cached(dict) {
            return Ok(true);
        }
        if dict.dict_len > MAX_DICT_CACHE_LEN || self.given_up_id == dict.dict_id {
            return Ok(false);
        }
        if self.dict_id != dict.dict_id || self.dict_len != dict.dict_len || self.aux != dict.aux {
            self.dict_id = dict.dict_id;
            self.dict_len = dict.dict_len;
            self.aux = dict.aux;
            self.seen_rows = 0;
            self.is_ready = false;
        }
        self.seen_rows = self.seen_rows.saturating_add(sel_rows);
        if dict.dict_len > EAGER_DICT_CACHE_LEN && self.seen_rows < dict.dict_len as usize {
            return Ok(false);
        }
        let slices = SliceEntries { aux: dict.aux };
        self.is_ready = false;
        self.lengths.clear();
        self.lengths.resize(dict.dict_len as usize + 1, -1)?;
        for code in 0..dict.dict_len as usize {
            // SAFETY: `code < dict_len` lies in `dict.aux`.
            let first = unsafe { read_at::<u32>(slices.aux, code * SliceEntries::SIZE) };
            let len = if first & VARCHAR_NULL as u32 != 0 {
                -1
            } else {
                let size = first >> 4;
                if !CHARS || size == 0 || first & VARCHAR_ASCII as u32 != 0 {
                    size as i32
                } else {
                    // SAFETY: as above.
                    let Some((bytes, _)) = (unsafe { slices.text(code) }) else {
                        self.is_ready = false;
                        self.given_up_id = dict.dict_id;
                        return Ok(false);
                    };
                    count_chars(bytes) as i32
                }
            };
            self.lengths[code + 1] = len;
        }
        self.is_ready = true;
        Ok(true)
    }

    fn lookup<T: LengthOut>(
        &self,
        dict: &DictInput,
        column: u32,
        cx: &Cx,
        out: &mut Vector,
    ) -> KernelResult<()> {
        if dict.dict_len != self.dict_len || self.lengths.len() <= dict.dict_len as usize {
            return Err(KernelError::invalid(format!(
                "column {column} dict length cache mismatch [expected={}, actual={}]",
                self.dict_len, dict.dict_len
            )));
        }
        match &dict.mapping {
            Mapping::Empty => {
                out.dense::<T>(0)?;
                Ok(())
            }
            &Mapping::Shared(physical) => {
                let code = dict.code_at_physical(physical);
                let slot = code.wrapping_add(1) as u32;
                if slot > dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                out.set_scalar(T::scalar_i64(self.lengths[slot as usize] as i64))
            }
            _ => {
                let target = out.dense::<T>(cx.rows)?;
                if !dispatch(
                    cx.tier,
                    DictLookupLengths::<T> {
                        dict,
                        sel: cx.sel,
                        lengths: self.lengths.as_slice(),
                        target,
                    },
                ) {
                    return Err(find_invalid_dict_code(dict, column, cx.sel));
                }
                Ok(())
            }
        }
    }
}

struct DictLookupLengths<'a, 'b, T> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
    lengths: &'a [i32],
    target: &'a mut [T],
}

impl<T: LengthOut> SimdTask for DictLookupLengths<'_, '_, T> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { dict, sel, lengths, target } = self;
        let limit = splat(dict.dict_len);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let lens = simd_gather(lengths, slots.cast::<usize>(), Mask::splat(true));
                    *out = T::from_i32(lens).to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    let slot = code.wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = T::scalar_i64(lengths[slot as usize] as i64);
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let lens = simd_gather(lengths, slots.cast::<usize>(), Mask::splat(true));
                    *out = T::from_i32(lens).to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let slot = dict.code_at_physical(idx as usize).wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = T::scalar_i64(lengths[slot as usize] as i64);
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let slot = dict
                        .code_at_physical(dict.mapping.physical(row))
                        .wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        ok = false;
                    } else {
                        target[row] = T::scalar_i64(lengths[slot as usize] as i64);
                    }
                });
                ok
            }
        }
    }
}

/// Per-`dict_id` lazy-promoting cache for regex evaluation over `VARCHAR` [`layout::DICT`] columns.
/// Evaluates only accessed dict codes at most once (preserving exact error/cut semantics), and
/// promotes to a SIMD [`DictBitCache`] once all entries resolve cleanly without step-limit failures.
pub struct DictRegexCache {
    dict_id: u64,
    dict_len: u32,
    aux: u64,
    resolved: u32,
    has_failure: bool,
    entries: AcVec<u8>,
    bits: DictBitCache,
}

const REGEX_UNSEEN: u8 = 0xFF;
const REGEX_OUT_OF_STEPS: u8 = 2;

impl DictRegexCache {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self {
            dict_id: 0,
            dict_len: 0,
            aux: 0,
            resolved: 0,
            has_failure: false,
            entries: AcVec::new_in(allocator.clone()),
            bits: DictBitCache::new(allocator),
        }
    }

    pub fn clear(&mut self) {
        self.dict_id = 0;
        self.dict_len = 0;
        self.aux = 0;
        self.resolved = 0;
        self.has_failure = false;
        self.entries.clear();
        self.bits.clear();
    }

    pub fn renew(&mut self, excess: &mut crate::kernel::lists::Excess) {
        use crate::kernel::lists::Renew;
        self.clear();
        self.entries.renew(excess);
        self.bits.renew(excess);
    }

    fn prepare(&mut self, dict: &DictInput) -> KernelResult<bool> {
        if dict.dict_len > MAX_DICT_CACHE_LEN {
            return Ok(false);
        }
        if self.dict_id != dict.dict_id
            || self.dict_len != dict.dict_len
            || self.aux != dict.aux
            || self.entries.len() != dict.dict_len as usize
        {
            self.clear();
            self.entries.resize(dict.dict_len as usize, REGEX_UNSEEN)?;
            self.dict_id = dict.dict_id;
            self.dict_len = dict.dict_len;
            self.aux = dict.aux;
        }
        Ok(true)
    }
}

struct ReadDictFixedLanes<'a, 'b, T> {
    dict: &'a DictInput<'b>,
    aux: &'a [T],
    null_val: T,
    sel: Sel<'a>,
    target: &'a mut [T],
}

impl<T: Lane> SimdTask for ReadDictFixedLanes<'_, '_, T> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> bool {
        let Self { dict, aux, null_val, sel, target } = self;
        let limit = splat(dict.dict_len);
        let null_v = splat(null_val);
        if dict.dict_len == 0 {
            if !(ValidateDictCodes { dict, sel }).run(simd) {
                return false;
            }
            match sel {
                Sel::All(_) => target.fill(null_val),
                Sel::Rows(rows) => {
                    for &row in rows {
                        target[row as usize] = null_val;
                    }
                }
            }
            return true;
        }
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let c = V::from_array(*chunk);
                    let slots = (c + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let is_null = slots.simd_eq(splat(0));
                    let safe_idx = is_null.select(splat(0u32), c.cast::<u32>()).cast::<usize>();
                    let gathered = simd_gather(aux, safe_idx, Mask::splat(true));
                    *out = is_null
                        .cast::<T::Mask>()
                        .select(null_v, gathered)
                        .to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    if (code as u32) < dict.dict_len {
                        *out = aux[code as usize];
                    } else if code == -1 {
                        *out = null_val;
                    } else {
                        return false;
                    }
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = target.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut raw = [0i32; LANES];
                    for lane in 0..LANES {
                        raw[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let c = V::from_array(raw);
                    let slots = (c + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    let is_null = slots.simd_eq(splat(0));
                    let safe_idx = is_null.select(splat(0u32), c.cast::<u32>()).cast::<usize>();
                    let gathered = simd_gather(aux, safe_idx, Mask::splat(true));
                    *out = is_null
                        .cast::<T::Mask>()
                        .select(null_v, gathered)
                        .to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let code = dict.code_at_physical(idx as usize);
                    if (code as u32) < dict.dict_len {
                        *out = aux[code as usize];
                    } else if code == -1 {
                        *out = null_val;
                    } else {
                        return false;
                    }
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let code = dict.code_at_physical(dict.mapping.physical(row));
                    if (code as u32) < dict.dict_len {
                        target[row] = aux[code as usize];
                    } else if code == -1 {
                        target[row] = null_val;
                    } else {
                        ok = false;
                    }
                });
                ok
            }
        }
    }
}

/// Materializes a fixed-width [`layout::DICT`] column into `out`, validating every accessed code
/// in SIMD and gathering values from `dict.aux`.
///
/// # Safety
/// As for [`load`].
unsafe fn read_dict_fixed(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, cx.ty, cx.rows, cx.sel) }?;
    let null = null_of(cx.ty)?;
    let width = out.width();
    if width != dict.entry_size {
        return Err(KernelError::invalid(format!(
            "column {column} dict entry width {} does not match vector width {width}",
            dict.entry_size
        )));
    }
    match dict.mapping {
        Mapping::Empty => {
            // SAFETY: an empty vector reads nothing.
            unsafe { out.borrow(desc.data as *const u8, 0, false) };
            Ok(())
        }
        Mapping::Shared(physical) => {
            let code = dict.code_at_physical(physical);
            if (code as u32) < dict.dict_len {
                // SAFETY: `code < dict_len` lies in `dict.aux`.
                let bytes =
                    unsafe { slice::from_raw_parts(dict.fixed_ptr_of_code(code as u32), width) };
                out.set_scalar_bytes(bytes)
            } else if code == -1 {
                out.set_scalar_bytes(&null[..width])
            } else {
                Err(DictInput::invalid_code(
                    column,
                    physical,
                    code,
                    dict.dict_len,
                ))
            }
        }
        _ => {
            macro_rules! read_lanes {
                ($t:ty) => {{
                    // SAFETY: `null` has `MAX_WIDTH >= size_of::<$t>()` bytes.
                    let null_val = unsafe { (null.as_ptr() as *const $t).read_unaligned() };
                    let target = out.dense::<$t>(cx.rows)?;
                    let aux = if dict.dict_len == 0 {
                        &[]
                    } else {
                        // SAFETY: `DictInput::parse` validated alignment, size <= isize::MAX, and
                        // non-wrapping bounds for `dict_len` entries of `size_of::<$t>()` bytes.
                        unsafe {
                            slice::from_raw_parts(dict.aux as *const $t, dict.dict_len as usize)
                        }
                    };
                    if !dispatch(
                        cx.tier,
                        ReadDictFixedLanes::<$t> {
                            dict: &dict,
                            aux,
                            null_val,
                            sel: cx.sel,
                            target,
                        },
                    ) {
                        return Err(find_invalid_dict_code(&dict, column, cx.sel));
                    }
                }};
            }
            macro_rules! read_wide {
                ($t:ty) => {{
                    validate_dict_codes(&dict, column, cx)?;
                    // SAFETY: `null` has `MAX_WIDTH >= size_of::<$t>()` bytes.
                    let null_val = unsafe { (null.as_ptr() as *const $t).read_unaligned() };
                    let target = out.dense::<$t>(cx.rows)?;
                    let aux = dict.aux as *const $t;
                    match (cx.sel, &dict.mapping) {
                        (Sel::All(rows), Mapping::Run { start, step: 1 }) => {
                            let codes = dict.codes_slice(*start as usize, rows);
                            for (slot, &code) in target.iter_mut().zip(codes) {
                                *slot = if code == -1 {
                                    null_val
                                } else {
                                    // SAFETY: `validate_dict_codes` proved `0 <= code < dict_len`.
                                    unsafe { aux.add(code as usize).read_unaligned() }
                                };
                            }
                        }
                        _ => {
                            cx.sel.for_each(|row| {
                                let code = dict.code_at_physical(dict.mapping.physical(row));
                                target[row] = if code == -1 {
                                    null_val
                                } else {
                                    // SAFETY: `validate_dict_codes` proved `0 <= code < dict_len`.
                                    unsafe { aux.add(code as usize).read_unaligned() }
                                };
                            });
                        }
                    }
                }};
            }
            match width {
                1 => read_lanes!(u8),
                2 => read_lanes!(u16),
                4 => read_lanes!(u32),
                8 => read_lanes!(u64),
                16 => read_wide!([u64; 2]),
                32 => read_wide!([u64; 4]),
                _ => {
                    return Err(KernelError::invalid(format!(
                        "no value is {width} bytes wide"
                    )));
                }
            }
            Ok(())
        }
    }
}

struct ReadDictNullsSimd<'a, 'b> {
    dict: &'a DictInput<'b>,
    sel: Sel<'a>,
    nulls: &'a mut [i8],
}

impl SimdTask for ReadDictNullsSimd<'_, '_> {
    type Output = bool;

    #[inline(always)]
    fn run<S: Simd>(self, _: S) -> bool {
        let Self { dict, sel, nulls } = self;
        let limit = splat(dict.dict_len);
        match (sel, &dict.mapping) {
            (Sel::All(rows), &Mapping::Run { start, step: 1 }) => {
                let codes = dict.codes_slice(start as usize, rows);
                let (code_chunks, code_tail) = codes.as_chunks::<LANES>();
                let (out_chunks, out_tail) = nulls.as_chunks_mut::<LANES>();
                for (chunk, out) in code_chunks.iter().zip(out_chunks) {
                    let slots = (V::from_array(*chunk) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = slots.simd_eq(splat(0)).cast::<i8>().to_simd().to_array();
                }
                for (&code, out) in code_tail.iter().zip(out_tail) {
                    let slot = code.wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = -((slot == 0) as i8);
                }
                true
            }
            (Sel::All(_), &Mapping::Index(index)) => {
                let (idx_chunks, idx_tail) = index.as_chunks::<LANES>();
                let (out_chunks, out_tail) = nulls.as_chunks_mut::<LANES>();
                for (chunk, out) in idx_chunks.iter().zip(out_chunks) {
                    let mut c = [0i32; LANES];
                    for lane in 0..LANES {
                        c[lane] = dict.code_at_physical(chunk[lane] as usize);
                    }
                    let slots = (V::from_array(c) + splat(1)).cast::<u32>();
                    if !slots.simd_le(limit).all() {
                        return false;
                    }
                    *out = slots.simd_eq(splat(0)).cast::<i8>().to_simd().to_array();
                }
                for (&idx, out) in idx_tail.iter().zip(out_tail) {
                    let slot = dict.code_at_physical(idx as usize).wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        return false;
                    }
                    *out = -((slot == 0) as i8);
                }
                true
            }
            _ => {
                let mut ok = true;
                sel.for_each(|row| {
                    let slot = dict
                        .code_at_physical(dict.mapping.physical(row))
                        .wrapping_add(1) as u32;
                    if slot > dict.dict_len {
                        ok = false;
                    } else {
                        nulls[row] = -((slot == 0) as i8);
                    }
                });
                ok
            }
        }
    }
}

/// Checks whether any `VARCHAR` dictionary entry in `0..dict.dict_len` carries the `VARCHAR_NULL`
/// flag in `dict.aux`.
#[inline]
unsafe fn dict_aux_has_null(dict: &DictInput) -> bool {
    let mut i = 0usize;
    let n = dict.dict_len as usize;
    while i + 4 <= n {
        // SAFETY: `i + 3 < dict_len` lies in `dict.aux`.
        let bits = unsafe {
            read_at::<u32>(dict.aux, i * SliceEntries::SIZE)
                | read_at::<u32>(dict.aux, (i + 1) * SliceEntries::SIZE)
                | read_at::<u32>(dict.aux, (i + 2) * SliceEntries::SIZE)
                | read_at::<u32>(dict.aux, (i + 3) * SliceEntries::SIZE)
        };
        if bits & VARCHAR_NULL as u32 != 0 {
            return true;
        }
        i += 4;
    }
    while i < n {
        // SAFETY: `i < dict_len` lies in `dict.aux`.
        if unsafe { read_at::<u32>(dict.aux, i * SliceEntries::SIZE) } & VARCHAR_NULL as u32 != 0 {
            return true;
        }
        i += 1;
    }
    false
}

/// Writes `-1i8` for NULL rows and `0i8` for non-NULL rows of a `VARCHAR` [`layout::DICT`] column.
/// When no dictionary entry itself holds `VARCHAR_NULL`, runs a pure SIMD `code == -1` check with
/// zero dictionary memory loads per row.
///
/// # Safety
/// As for [`load`].
unsafe fn read_dict_nulls(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    if cx.ty.tag() != tag::VARCHAR {
        return Err(another_layout(desc, column, cx.ty));
    }
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, cx.ty, cx.rows, cx.sel) }?;
    if let Mapping::Empty = dict.mapping {
        out.dense::<i8>(0)?;
        return Ok(());
    }
    if let Mapping::Shared(physical) = dict.mapping {
        let code = dict.code_at_physical(physical);
        return if (code as u32) < dict.dict_len {
            // SAFETY: `code < dict_len` lies in `dict.aux`.
            let is_null =
                unsafe { SliceEntries { aux: dict.aux }.is_null(code as usize) }.unwrap_or(true);
            out.set_scalar(-(is_null as i8))
        } else if code == -1 {
            out.set_scalar(-1i8)
        } else {
            Err(DictInput::invalid_code(
                column,
                physical,
                code,
                dict.dict_len,
            ))
        };
    }
    if dict.dict_len == 0 {
        validate_dict_codes(&dict, column, cx)?;
        return out.set_scalar(-1i8);
    }
    // Check once whether any dict entry carries VARCHAR_NULL; in Parquet RLE_DICTIONARY, NULLs are
    // represented by code == -1 so this unlocks a pure SIMD code == -1 pass with zero aux loads.
    // Gate strictly on touching at most half as many aux entries as selected rows.
    let can_scan_aux =
        cx.sel.len() >= 64 && (dict.dict_len as usize).saturating_mul(2) <= cx.sel.len();
    // SAFETY: `dict.aux` holds `dict.dict_len` entries.
    if can_scan_aux && !unsafe { dict_aux_has_null(&dict) } {
        let nulls = out.dense::<i8>(cx.rows)?;
        if !dispatch(
            cx.tier,
            ReadDictNullsSimd { dict: &dict, sel: cx.sel, nulls },
        ) {
            return Err(find_invalid_dict_code(&dict, column, cx.sel));
        }
        return Ok(());
    }
    let slices = SliceEntries { aux: dict.aux };
    let nulls = out.dense::<i8>(cx.rows)?;
    cx.sel.try_for_each(|row| {
        let physical = dict.mapping.physical(row);
        let code = dict.code_at_physical(physical);
        nulls[row] = if (code as u32) < dict.dict_len {
            // SAFETY: `code < dict_len` lies in `dict.aux`.
            let is_null = unsafe { slices.is_null(code as usize) }.unwrap_or(true);
            -(is_null as i8)
        } else if code == -1 {
            -1
        } else {
            return Err(DictInput::invalid_code(
                column,
                physical,
                code,
                dict.dict_len,
            ));
        };
        Ok(())
    })
}

/// Reads lengths directly from a `VARCHAR` [`layout::DICT`] column, caching pre-computed dictionary
/// lengths per `dict_id` when `cache` is provided.
///
/// # Safety
/// As for [`load`].
unsafe fn read_dict_slice_lengths<const CHARS: bool, T: LengthOut>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    cache: Option<&mut DictLengthCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, SqlType::VARCHAR, cx.rows, cx.sel) }?;
    if let Some(cache) = cache {
        if cache.ensure_ready::<CHARS>(&dict, cx.sel.len())? {
            return cache.lookup::<T>(&dict, column, cx, out);
        }
    }
    let slices = SliceEntries { aux: dict.aux };
    let one = |physical: usize| -> Option<i64> {
        let code = dict.code_at_physical(physical);
        if code == -1 {
            return Some(-1);
        }
        if (code as u32) >= dict.dict_len {
            return None;
        }
        // SAFETY: `code < dict_len` lies in `dict.aux`.
        let first = unsafe { read_at::<u32>(slices.aux, code as usize * SliceEntries::SIZE) };
        if first & VARCHAR_NULL as u32 != 0 {
            return Some(-1);
        }
        let size = first >> 4;
        if !CHARS || size == 0 || first & VARCHAR_ASCII as u32 != 0 {
            return Some(size as i64);
        }
        // SAFETY: as above.
        let (bytes, _) = unsafe { slices.text(code as usize) }?;
        Some(count_chars(bytes) as i64)
    };
    run_lengths(
        desc,
        column,
        cx,
        &dict.mapping,
        out,
        #[inline(always)]
        |rows| {
            let mut lens = [0i64; LANES];
            for (len, &row) in lens.iter_mut().zip(rows) {
                *len = one(row)?;
            }
            Some(T::from_i64(V::from_array(lens)))
        },
        one,
    )
}

struct DictSlicePatternStep<'a, 'b, C, const CHECKED: bool> {
    dict: &'a DictInput<'b>,
    slices: SliceEntries,
    min_len: V<u32>,
    max_len: V<u32>,
    is_decided: bool,
    check: C,
}

impl<C: TextPred<u8>, const CHECKED: bool> PatternStep
    for DictSlicePatternStep<'_, '_, C, CHECKED>
{
    #[inline(always)]
    fn matches<S: Simd>(&self, simd: S, rows: &[usize; LANES]) -> Option<Mask<i8, LANES>> {
        let dict = self.dict;
        let slices = self.slices;
        let mut firsts = [0u32; LANES];
        let mut codes = [0i32; LANES];
        for lane in 0..LANES {
            let code = dict.code_at_physical(rows[lane]);
            codes[lane] = code;
            if (code as u32) < dict.dict_len {
                // SAFETY: `code < dict_len` lies in `dict.aux`.
                firsts[lane] =
                    unsafe { read_at::<u32>(slices.aux, code as usize * SliceEntries::SIZE) };
            } else if code == -1 {
                firsts[lane] = VARCHAR_NULL as u32;
            } else {
                return None;
            }
        }
        let first = V::from_array(firsts);
        let is_null = (first & splat(VARCHAR_NULL as u32)).simd_ne(splat(0));
        let len = first >> splat(4);
        let found = !is_null & len.simd_ge(self.min_len) & len.simd_le(self.max_len);
        settle_varchar_pattern::<CHECKED, _>(
            simd,
            first,
            found,
            self.is_decided,
            #[inline(always)]
            |lane| {
                // SAFETY: non-null lane has `codes[lane] >= 0 && (codes[lane] as u32) < dict_len`.
                unsafe { slices.text(codes[lane] as usize) }
            },
            self.check,
        )
    }
}

/// Evaluates a text pattern directly over a `VARCHAR` [`layout::DICT`] column, caching a
/// per-`dict_id` passing-code bitmask in `cache` when provided.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
unsafe fn match_dict_slice_pattern<const CHECKED: bool>(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    head: PatternHead,
    is_decided: bool,
    check: impl TextPred<u8>,
    cache: Option<&mut DictBitCache>,
    out: &mut Vector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, SqlType::VARCHAR, cx.rows, cx.sel) }?;
    let slices = SliceEntries { aux: dict.aux };
    if let Some(cache) = cache {
        match cache.prepare_build(&dict, cx.sel.len())? {
            Some(true) => return cache.lookup(&dict, column, cx, out),
            Some(false) => {}
            None => {
                let task = BuildDictSlicePattern::<_, CHECKED> {
                    words: &mut cache.words,
                    dict_len: dict.dict_len,
                    slices,
                    head,
                    is_decided,
                    check,
                };
                if let Some(summary) = dispatch(cx.tier, task) {
                    cache.finalize_mode(
                        dict.dict_len as usize + 1,
                        summary.ones,
                        summary.first_one,
                        summary.first_zero,
                    );
                    return cache.lookup(&dict, column, cx, out);
                }
                cache.mode = DictBitMode::Empty;
                cache.given_up_id = dict.dict_id;
            }
        }
    }
    let entries = DictSliceEntries::of_dict(&dict);
    let step = DictSlicePatternStep::<_, CHECKED> {
        dict: &dict,
        slices,
        min_len: splat(head.min_len),
        max_len: splat(head.max_len),
        is_decided,
        check,
    };
    run_pattern(desc, column, entries, cx, &dict.mapping, out, step)
}

struct BuildDictSlicePattern<'a, C, const CHECKED: bool> {
    words: &'a mut [u64],
    dict_len: u32,
    slices: SliceEntries,
    head: PatternHead,
    is_decided: bool,
    check: C,
}

impl<C: TextPred<u8>, const CHECKED: bool> SimdTask for BuildDictSlicePattern<'_, C, CHECKED> {
    type Output = Option<DictBitSummary>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> Option<DictBitSummary> {
        let mut summary = DictBitSummary {
            ones: 0,
            first_one: 0,
            first_zero: 0,
            saw_zero: true,
        };
        for code in 0..self.dict_len {
            // SAFETY: `code < dict_len` lies in `dict.aux`.
            let first =
                unsafe { read_at::<u32>(self.slices.aux, code as usize * SliceEntries::SIZE) };
            let is_match = if first & VARCHAR_NULL as u32 != 0 {
                false
            } else {
                let len = first >> 4;
                if len < self.head.min_len || len > self.head.max_len {
                    false
                } else {
                    let is_ascii = first & VARCHAR_ASCII as u32 != 0;
                    if self.is_decided && (!CHECKED || is_ascii) {
                        true
                    } else {
                        // SAFETY: as above.
                        let (bytes, is_ascii) = unsafe { self.slices.text(code as usize) }?;
                        self.check.test(simd, bytes, is_ascii)
                    }
                }
            };
            let slot = code + 1;
            if is_match {
                self.words[(slot >> 6) as usize] |= 1u64 << (slot & 63);
                if summary.ones == 0 {
                    summary.first_one = slot;
                }
                summary.ones += 1;
            } else if !summary.saw_zero {
                summary.first_zero = slot;
                summary.saw_zero = true;
            }
        }
        Some(summary)
    }
}

/// Evaluates a regex predicate over a `VARCHAR` [`layout::DICT`] column, caching evaluated dict
/// codes per `dict_id` and promoting to SIMD bitmask lookup once all entries resolve cleanly.
///
/// # Safety
/// As for [`load`].
#[allow(clippy::too_many_arguments)]
unsafe fn regex_over_dict_slice<
    E: SearchEncoding,
    const NEGATED: bool,
    F: FnMut(usize, &[E::Unit], bool) -> KernelResult<Option<bool>>,
>(
    desc: &ColumnDesc,
    column: u32,
    dict: &DictInput,
    cx: &mut Cx,
    prefilter: Option<RegexPrefilter<'_, E>>,
    cache: Option<&mut DictRegexCache>,
    out: &mut Vector,
    miss_val: u8,
    hit_val: u8,
    verify: &mut F,
    on_out_of_steps: &impl Fn() -> crate::kernel::expr::errors::RowError,
) -> KernelResult<()> {
    let tier = cx.tier;
    let slices = SliceEntries { aux: dict.aux };
    let read_entry = |code: u32, physical: usize| -> KernelResult<Option<(&[u8], bool)>> {
        // SAFETY: `code < dict_len` lies in `dict.aux`.
        let first = unsafe { read_at::<u32>(slices.aux, code as usize * SliceEntries::SIZE) };
        if first & (VARCHAR_NULL as u32) != 0 {
            return Ok(None);
        }
        // SAFETY: as above.
        let Some(text) = (unsafe { slices.text(code as usize) }) else {
            return Err(outside(desc, column, physical));
        };
        Ok(Some(text))
    };

    if let Some(cache) = cache {
        if cache.bits.is_ready(dict) {
            return cache.bits.lookup(dict, column, cx, out);
        }
        if cache.prepare(dict)? {
            if let Mapping::Shared(physical) = dict.mapping {
                if cx.sel.is_empty() {
                    return out.set_scalar(miss_val);
                }
                let code = dict.code_at_physical(physical);
                if code == -1 {
                    return out.set_scalar(miss_val);
                }
                if (code as u32) >= dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                let entry_idx = code as usize;
                let state = if cache.entries[entry_idx] != REGEX_UNSEEN {
                    cache.entries[entry_idx]
                } else {
                    let s = match read_entry(code as u32, physical)? {
                        None => miss_val,
                        Some((bytes, is_ascii)) => {
                            let units = crate::kernel::expr::view::units_of::<E>(bytes);
                            match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii)
                            {
                                PrefilterDecision::Miss => miss_val,
                                PrefilterDecision::ExactHit => hit_val,
                                PrefilterDecision::Verify => match verify(0, units, is_ascii)? {
                                    Some(is_match) => {
                                        if is_match {
                                            hit_val
                                        } else {
                                            miss_val
                                        }
                                    }
                                    None => {
                                        cache.has_failure = true;
                                        REGEX_OUT_OF_STEPS
                                    }
                                },
                            }
                        }
                    };
                    cache.entries[entry_idx] = s;
                    cache.resolved += 1;
                    if cache.resolved == dict.dict_len && !cache.has_failure {
                        cache
                            .bits
                            .populate_from_bytes(dict, miss_val != 0, &cache.entries)?;
                    }
                    s
                };
                return if state == REGEX_OUT_OF_STEPS {
                    out.set_scalar(0u8)?;
                    let failures = &mut *cx.failures;
                    cx.sel
                        .try_for_each(|row| failures.fail(row, on_out_of_steps()))
                } else {
                    out.set_scalar(state)
                };
            }

            let values = out.dense::<u8>(cx.rows)?;
            let failures = &mut *cx.failures;
            cx.sel.try_for_each(|row| {
                let physical = dict.mapping.physical(row);
                let code = dict.code_at_physical(physical);
                if code == -1 {
                    values[row] = miss_val;
                    return Ok(());
                }
                if (code as u32) >= dict.dict_len {
                    return Err(DictInput::invalid_code(
                        column,
                        physical,
                        code,
                        dict.dict_len,
                    ));
                }
                let entry_idx = code as usize;
                let state = if cache.entries[entry_idx] != REGEX_UNSEEN {
                    cache.entries[entry_idx]
                } else {
                    let s = match read_entry(code as u32, physical)? {
                        None => miss_val,
                        Some((bytes, is_ascii)) => {
                            let units = crate::kernel::expr::view::units_of::<E>(bytes);
                            match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii)
                            {
                                PrefilterDecision::Miss => miss_val,
                                PrefilterDecision::ExactHit => hit_val,
                                PrefilterDecision::Verify => match verify(row, units, is_ascii)? {
                                    Some(is_match) => {
                                        if is_match {
                                            hit_val
                                        } else {
                                            miss_val
                                        }
                                    }
                                    None => {
                                        cache.has_failure = true;
                                        REGEX_OUT_OF_STEPS
                                    }
                                },
                            }
                        }
                    };
                    cache.entries[entry_idx] = s;
                    cache.resolved += 1;
                    s
                };
                if state == REGEX_OUT_OF_STEPS {
                    values[row] = 0;
                    failures.fail(row, on_out_of_steps())?;
                } else {
                    values[row] = state;
                }
                Ok(())
            })?;
            if cache.resolved == dict.dict_len && !cache.has_failure {
                cache
                    .bits
                    .populate_from_bytes(dict, miss_val != 0, &cache.entries)?;
            }
            return Ok(());
        }
    }

    let read_text = |physical: usize| -> KernelResult<Option<(&[u8], bool)>> {
        let code = dict.code_at_physical(physical);
        if code == -1 {
            return Ok(None);
        }
        if (code as u32) >= dict.dict_len {
            return Err(DictInput::invalid_code(
                column,
                physical,
                code,
                dict.dict_len,
            ));
        }
        read_entry(code as u32, physical)
    };

    if let Mapping::Shared(physical) = dict.mapping {
        if cx.sel.is_empty() {
            return out.set_scalar(miss_val);
        }
        let Some((bytes, is_ascii)) = read_text(physical)? else {
            return out.set_scalar(miss_val);
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => return out.set_scalar(miss_val),
            PrefilterDecision::ExactHit => return out.set_scalar(hit_val),
            PrefilterDecision::Verify => {}
        }
        return match verify(0, units, is_ascii)? {
            Some(is_match) => out.set_scalar(if is_match { hit_val } else { miss_val }),
            None => {
                out.set_scalar(0u8)?;
                let failures = &mut *cx.failures;
                cx.sel
                    .try_for_each(|row| failures.fail(row, on_out_of_steps()))
            }
        };
    }

    let values = out.dense::<u8>(cx.rows)?;
    let failures = &mut *cx.failures;
    cx.sel.try_for_each(|row| {
        let Some((bytes, is_ascii)) = read_text(dict.mapping.physical(row))? else {
            values[row] = miss_val;
            return Ok(());
        };
        let units = crate::kernel::expr::view::units_of::<E>(bytes);
        match test_regex_prefilter_utf8(prefilter, tier, bytes, units, is_ascii) {
            PrefilterDecision::Miss => {
                values[row] = miss_val;
                return Ok(());
            }
            PrefilterDecision::ExactHit => {
                values[row] = hit_val;
                return Ok(());
            }
            PrefilterDecision::Verify => {}
        }
        match verify(row, units, is_ascii)? {
            Some(is_match) => values[row] = if is_match { hit_val } else { miss_val },
            None => {
                values[row] = 0;
                failures.fail(row, on_out_of_steps())?;
            }
        }
        Ok(())
    })
}

/// Places rows of a `VARCHAR` [`layout::DICT`] column into `out`, see [`load_placed`].
///
/// # Safety
/// As for [`load_placed`].
unsafe fn place_dict_views<I: Iterator<Item = (usize, usize)> + Clone>(
    desc: &ColumnDesc,
    column: u32,
    placed: &Placed<I>,
    ty: SqlType,
    rows: usize,
    copies_texts: bool,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, ty, placed.rows, Sel::All(placed.rows)) }?;
    let (views, arena) = out.views(rows)?;
    let mut last = (usize::MAX, View::NULL);
    let mut bytes = 0usize;
    for (to, from) in placed.moves.clone() {
        if from != last.0 {
            let physical = dict.mapping.physical(from);
            let code = dict.code_at_physical(physical);
            let view = if (code as u32) < dict.dict_len {
                // SAFETY: `code < dict_len`; forwarded to caller.
                unsafe { dict.view_of_code(code as u32, column, physical) }?
            } else if code == -1 {
                View::NULL
            } else {
                return Err(DictInput::invalid_code(
                    column,
                    physical,
                    code,
                    dict.dict_len,
                ));
            };
            bytes = bytes.saturating_add(view.size(ty));
            last = (from, view);
        }
        // SAFETY: forwarded to the caller.
        unsafe { *views.get_unchecked_mut(to) = last.1 };
    }
    if !copies_texts {
        return Ok(());
    }
    let known = arena.taken().saturating_add(bytes);
    arena.expect(if placed.is_last {
        known
    } else {
        known.saturating_add(known / 2)
    });
    last = (usize::MAX, View::NULL);
    for (to, from) in placed.moves.clone() {
        // SAFETY: forwarded to the caller.
        let view = unsafe { views.get_unchecked_mut(to) };
        if from != last.0 {
            // SAFETY: the text stays live for the call.
            last = (from, unsafe { view.copy_to(ty, arena) }?);
        }
        *view = last.1;
    }
    Ok(())
}

/// Places rows of a fixed-width [`layout::DICT`] column into `out`, see [`load_placed`].
///
/// # Safety
/// As for [`load_placed`].
unsafe fn place_dict_fixed<I: Iterator<Item = (usize, usize)> + Clone>(
    desc: &ColumnDesc,
    column: u32,
    placed: &Placed<I>,
    ty: SqlType,
    rows: usize,
    out: &mut OwnedVector,
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    let dict = unsafe { DictInput::parse(desc, column, ty, placed.rows, Sel::All(placed.rows)) }?;
    let null = null_of(ty)?;
    let width = out.width();
    if width != dict.entry_size {
        return Err(KernelError::invalid(format!(
            "column {column} dict entry width {} does not match vector width {width}",
            dict.entry_size
        )));
    }
    of_width!(width, T => {
        // SAFETY: `null` has `MAX_WIDTH >= width` bytes.
        let null_val = unsafe { (null.as_ptr() as *const T).read_unaligned() };
        let values = out.dense::<T>(rows)?;
        let aux = dict.aux as *const T;
        for (to, from) in placed.moves.clone() {
            let physical = dict.mapping.physical(from);
            let code = dict.code_at_physical(physical);
            let val = if (code as u32) < dict.dict_len {
                // SAFETY: `code < dict_len` lies in `dict.aux`.
                unsafe { aux.add(code as usize).read_unaligned() }
            } else if code == -1 {
                null_val
            } else {
                return Err(DictInput::invalid_code(column, physical, code, dict.dict_len));
            };
            // SAFETY: forwarded to the caller.
            unsafe { *values.get_unchecked_mut(to) = val };
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::row_store::ColumnReader;
    use crate::kernel::simd::{Isa, Tier};
    use std::array;

    /// Entries of a VARCHAR column whose data holds `size` bytes: inlined
    /// texts, others, NULLs, empty texts, and with `is_malformed` offsets and
    /// sizes past the data.
    fn varchar_entries(size: u64, is_malformed: bool) -> Vec<[u64; 2]> {
        let mut entries = vec![];
        for flags in 0..8u64 {
            for text_size in [0, 1, 2, 3, 4, 5, 9, 15, size - 1, size, size + 1] {
                for offset in [0, 1, size - 1, size, size + 1, (1 << 48) - 1] {
                    let bytes = 0x8877_6655_4433_2211u64;
                    let low = if flags & VARCHAR_INLINED != 0 {
                        bytes << 8 | (text_size & 0xF) << 4 | flags
                    } else {
                        bytes << 32 | text_size << 4 | flags
                    };
                    let is_outside = flags & (VARCHAR_INLINED | VARCHAR_NULL) == 0
                        && text_size > 0
                        && offset + text_size > size;
                    if is_malformed || !is_outside {
                        entries.push([low, offset << 16 | 0xAAAA]);
                    }
                }
            }
        }
        entries
    }

    #[test]
    fn lanes_of_varchar_entries_read_as_each_of_them_does() {
        const SIZE: u64 = 100;
        for is_malformed in [false, true] {
            let entries = varchar_entries(SIZE, is_malformed);
            for address in [1 << 20, 0] {
                let column = VarcharEntries {
                    aux: entries.as_ptr() as u64,
                    data: Data { address, size: SIZE },
                };
                let mut malformed = 0;
                for from in 0..entries.len() - LANES {
                    let rows = array::from_fn(|lane| from + (lane * 5) % LANES);
                    // SAFETY: the entries hold the rows; nothing reads their
                    // texts.
                    let (lanes, each) =
                        unsafe { (column.views(&rows), rows.map(|row| column.view(row))) };
                    malformed += lanes.is_none() as usize;
                    match lanes {
                        Some(lanes) => assert_eq!(lanes.map(Some), each),
                        None => assert!(each.contains(&None)),
                    }
                }
                assert_eq!(malformed > 0, is_malformed || address == 0);
            }
        }
    }

    #[test]
    fn the_numbers_of_rows_read_through_every_mapping() {
        const FIRST: u64 = 0u64.wrapping_sub(1 << 44);
        let tas = TestAllocatorState::new();
        let ids: Vec<u64> = (0..40)
            .map(|row| ((row * row + 1) << 44) | (row * 3))
            .collect();
        let index: Vec<i32> = (0..35).map(|row| (row * 7 + 3) % 40).collect();
        for (data, aux) in [(0, 1 << 45), (ids.as_ptr() as u64, FIRST)] {
            let value = |row: i64| {
                let held = if data == 0 {
                    row as u64
                } else {
                    ids[row as usize]
                };
                held.wrapping_add(aux)
            };
            let column = ColumnDesc {
                layout: layout::ROW_ID,
                ty: SqlType::LONG.code(),
                data,
                data_size: if data == 0 { 0 } else { ids.len() as u64 * 8 },
                aux,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let mut reader = ColumnReader::new(SqlType::LONG, &tas.allocator()).unwrap();
            for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
                for (start, step) in [(0, 1), (5, 1), (39, -1), (7, 0)] {
                    let desc = ColumnDesc {
                        identity_start: start,
                        identity_step: step,
                        ..column
                    };
                    for rows in [0, 1, 7, 34] {
                        // SAFETY: the column holds the rows of the mapping.
                        unsafe { reader.read(&desc, 0, rows, tier) }.unwrap();
                        let expected = (0..rows as i64)
                            .map(|row| value(start as i64 + step as i64 * row))
                            .collect::<Vec<_>>();
                        assert_eq!(reader.vector().values::<u64>().unwrap(), expected);
                    }
                }
                let desc = ColumnDesc { index: index.as_ptr() as u64, ..column };
                // SAFETY: as above.
                unsafe { reader.read(&desc, 0, index.len(), tier) }.unwrap();
                let expected: Vec<_> = index.iter().map(|&row| value(row as i64)).collect();
                assert_eq!(reader.vector().values::<u64>().unwrap(), expected);
            }
            let desc = ColumnDesc { identity_start: -1, ..column };
            // SAFETY: the read checks the mapping first.
            assert!(unsafe { reader.read(&desc, 0, 3, Tier::detect()) }.is_err());
        }
    }

    fn varchar_dict_entries(values: &[Option<&str>]) -> Vec<[u64; 2]> {
        values
            .iter()
            .map(|opt| match opt {
                None => [VARCHAR_NULL, 0],
                Some(s) => {
                    let len = s.len() as u64;
                    let flags = if s.is_ascii() || len == 0 {
                        VARCHAR_ASCII | 1
                    } else {
                        1
                    };
                    [
                        (len << 4) | flags,
                        if len == 0 { 0 } else { s.as_ptr() as u64 },
                    ]
                }
            })
            .collect()
    }

    #[test]
    fn dict_layout_transparent_fallback_and_expressions() {
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::ops::sets::TextSet;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::tests::{state, Writer};

        let utf16 = |s: &str| -> Vec<u8> { s.encode_utf16().flat_map(u16::to_le_bytes).collect() };

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // Short (<=4B, 5..=9B), medium (10..=16B), long (>16B, >64B), empty, 4-byte UTF-8, NULL entry.
        let long_str = "x".repeat(80);
        let dict_vals: Vec<Option<&str>> = vec![
            Some(""),
            Some("a"),
            Some("abcd"),
            Some("hello_x"),
            Some("0123456789abcdef"),
            Some("🔥🚀🌍"),
            Some(long_str.as_str()),
            None,
        ];
        let aux = varchar_dict_entries(&dict_vals);
        let codes: Vec<i32> = vec![0, 1, 2, 3, 4, 5, 6, 7, -1, 3, 5, -1];
        let base_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes.as_ptr() as u64,
            data_size: (codes.len() * 4) as u64,
            aux: aux.as_ptr() as u64,
            aux_size: (aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 42,
            ..ColumnDesc::default()
        };

        let expected_at = |phys: usize| -> Option<&[u8]> {
            match codes[phys] {
                -1 => None,
                c => dict_vals[c as usize].map(|s| s.as_bytes()),
            }
        };

        // 1. ColumnReader::read + ColumnReader::of_nulls across Run, reverse Run, Shared, Index, Empty
        let mut reader = ColumnReader::new(SqlType::VARCHAR, &alloc).unwrap();
        let mut null_reader = ColumnReader::of_nulls(SqlType::VARCHAR, &alloc);
        let index: Vec<i32> = vec![5, 8, 0, 6, 3, 7, 11];
        for tier in Isa::ALL.iter().filter_map(|&isa| Tier::new(isa).ok()) {
            for (desc, rows, phys_of) in [
                (
                    base_desc,
                    codes.len(),
                    Box::new(|r: usize| r) as Box<dyn Fn(usize) -> usize>,
                ),
                (
                    ColumnDesc { identity_start: 2, identity_step: 1, ..base_desc },
                    codes.len() - 2,
                    Box::new(|r: usize| r + 2),
                ),
                (
                    ColumnDesc {
                        identity_start: (codes.len() - 1) as i32,
                        identity_step: -1,
                        ..base_desc
                    },
                    codes.len(),
                    Box::new(|r: usize| codes.len() - 1 - r),
                ),
                (
                    ColumnDesc { identity_start: 5, identity_step: 0, ..base_desc },
                    7,
                    Box::new(|_: usize| 5),
                ),
                (
                    ColumnDesc { identity_start: 8, identity_step: 0, ..base_desc },
                    4,
                    Box::new(|_: usize| 8),
                ),
                (
                    ColumnDesc { index: index.as_ptr() as u64, ..base_desc },
                    index.len(),
                    Box::new(|r: usize| index[r] as usize),
                ),
                (base_desc, 0, Box::new(|r: usize| r)),
            ] {
                unsafe { reader.read(&desc, 0, rows, tier) }.unwrap();
                let views = reader.vector().values::<View>().unwrap();
                assert_eq!(views.len(), rows);
                for (r, view) in views.iter().enumerate() {
                    let want = expected_at(phys_of(r));
                    let got = (!view.is_null()).then(|| unsafe { view.bytes(SqlType::VARCHAR) });
                    assert_eq!(got, want, "row {r}");
                }

                unsafe { null_reader.read(&desc, 0, rows, tier) }.unwrap();
                let nulls = null_reader.vector().values::<i8>().unwrap();
                for (r, &n) in nulls.iter().enumerate() {
                    let want = if expected_at(phys_of(r)).is_none() {
                        -1
                    } else {
                        0
                    };
                    assert_eq!(n, want, "null row {r}");
                }
            }
        }

        // 2. Empty dict (`dict_len == 0`) with all `-1` NULL codes + zero-row null pointers
        let all_null_codes = [-1i32; 5];
        let empty_dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: all_null_codes.as_ptr() as u64,
            data_size: (all_null_codes.len() * 4) as u64,
            aux: 0,
            aux_size: 0,
            identity_step: 1,
            symbols: 77,
            ..ColumnDesc::default()
        };
        unsafe { reader.read(&empty_dict_desc, 0, 5, Tier::detect()) }.unwrap();
        assert!(reader
            .vector()
            .values::<View>()
            .unwrap()
            .iter()
            .all(|v| v.is_null()));

        let zero_rows_desc = ColumnDesc { data: 0, data_size: 0, ..empty_dict_desc };
        unsafe { reader.read(&zero_rows_desc, 0, 0, Tier::detect()) }.unwrap();
        assert_eq!(reader.vector().rows(), 0);

        // 3. Direct-column expression operators: `length`, `length_bytes`, `LIKE`, `ILIKE`, `IN`, `~`
        {
            let mut w = Writer::default();
            let c0 = w.column(0, SqlType::VARCHAR);
            let len_chars = w.call("LENGTH_VARCHAR", SqlType::INT, &[c0]);
            let c1 = w.column(0, SqlType::VARCHAR);
            let len_bytes = w.call("LENGTH_BYTES", SqlType::INT, &[c1]);
            let c2 = w.column(0, SqlType::VARCHAR);
            let pat0 = w.constant(SqlType::STRING, &utf16("%x%"));
            let like_x = w.call("LIKE", SqlType::BOOLEAN, &[c2, pat0]);
            let c3 = w.column(0, SqlType::VARCHAR);
            let pat1 = w.constant(SqlType::STRING, &utf16("%x%"));
            let ilike_x = w.call("ILIKE", SqlType::BOOLEAN, &[c3, pat1]);
            let c4 = w.column(0, SqlType::VARCHAR);
            let rx = w.constant(SqlType::STRING, &utf16("^[a-z_]+$"));
            let regex_m = w.instr(
                "MATCH",
                0,
                SqlType::BOOLEAN,
                &[c4, rx],
                &[
                    SqlType::VARCHAR.code() as i64,
                    SqlType::STRING.code() as i64,
                    0,
                ],
            );
            w.root(len_chars);
            w.root(len_bytes);
            w.root(like_x);
            w.root(ilike_x);
            w.root(regex_m);

            let mut set_vec = OwnedVector::new(16, alloc.clone());
            let mut list_bytes = Vec::new();
            for s in ["a", "🔥🚀🌍"] {
                list_bytes.extend_from_slice(&(s.len() as i32).to_le_bytes());
                list_bytes.extend_from_slice(s.as_bytes());
            }
            load_constants(SqlType::VARCHAR, &list_bytes, 2, &mut set_vec).unwrap();
            let text_set =
                unsafe { TextSet::<Utf8>::new(set_vec.values::<View>().unwrap(), &alloc) }.unwrap();

            let mut st = state(&w, &tas);
            st.open().unwrap();
            for (desc, rows, phys_of) in [
                (
                    base_desc,
                    codes.len(),
                    Box::new(|r: usize| r) as Box<dyn Fn(usize) -> usize>,
                ),
                (
                    ColumnDesc { index: index.as_ptr() as u64, ..base_desc },
                    index.len(),
                    Box::new(|r: usize| index[r] as usize),
                ),
                (
                    ColumnDesc { identity_start: 5, identity_step: 0, ..base_desc },
                    4,
                    Box::new(|_: usize| 5),
                ),
                (
                    ColumnDesc { identity_start: 8, identity_step: 0, ..base_desc },
                    4,
                    Box::new(|_: usize| 8),
                ),
            ] {
                unsafe { st.evaluate(&[desc], rows) }.unwrap();
                let read_i32 = |out: &crate::kernel::expr::output::OutputDesc| -> Vec<i32> {
                    if out.rows == 1 {
                        let v = unsafe { *(out.data as *const i32) };
                        vec![v; rows]
                    } else {
                        unsafe { slice::from_raw_parts(out.data as *const i32, rows) }.to_vec()
                    }
                };
                let read_bool = |out: &crate::kernel::expr::output::OutputDesc| -> Vec<u8> {
                    if out.rows == 1 {
                        let v = unsafe { *(out.data as *const u8) };
                        vec![v; rows]
                    } else {
                        unsafe { slice::from_raw_parts(out.data as *const u8, rows) }.to_vec()
                    }
                };

                let got_chars = read_i32(&st.outputs()[0]);
                let got_bytes = read_i32(&st.outputs()[1]);
                let got_like = read_bool(&st.outputs()[2]);
                let got_ilike = read_bool(&st.outputs()[3]);
                let got_regex = read_bool(&st.outputs()[4]);

                // Also test `load_matches` (`IN`) directly on `layout::DICT`
                let mut in_out = OwnedVector::new(1, alloc.clone());
                let mut failures = Failures::new(alloc.clone());
                failures.begin_root(0).unwrap();
                let mut cx = Cx {
                    tier: Tier::detect(),
                    rows,
                    sel: Sel::All(rows),
                    failures: &mut failures,
                    ty: SqlType::BOOLEAN,
                    imms: &[],
                    services: Services::NONE,
                    texts: None,
                };
                unsafe {
                    load_matches::<Utf8>(
                        &desc,
                        0,
                        &mut cx,
                        &text_set,
                        false,
                        in_out.with_room(rows.max(1)).unwrap(),
                    )
                }
                .unwrap();
                if in_out.is_scalar() {
                    in_out.materialize(rows).unwrap();
                }
                let got_in = in_out.values::<u8>().unwrap();

                for r in 0..rows {
                    let text = expected_at(phys_of(r)).map(|b| std::str::from_utf8(b).unwrap());
                    assert_eq!(
                        got_chars[r],
                        text.map_or(-1, |s| s.chars().count() as i32),
                        "chars row {r}"
                    );
                    assert_eq!(
                        got_bytes[r],
                        text.map_or(-1, |s| s.len() as i32),
                        "bytes row {r}"
                    );
                    assert_eq!(
                        got_like[r],
                        u8::from(text.is_some_and(|s| s.contains('x'))),
                        "like row {r}"
                    );
                    assert_eq!(
                        got_ilike[r],
                        u8::from(text.is_some_and(|s| s.to_ascii_lowercase().contains('x'))),
                        "ilike row {r}"
                    );
                    assert_eq!(
                        got_regex[r],
                        u8::from(text.is_some_and(|s| !s.is_empty()
                            && s.bytes().all(|b| b.is_ascii_lowercase() || b == b'_'))),
                        "regex row {r}"
                    );
                    assert_eq!(
                        got_in[r],
                        u8::from(matches!(text, Some("a" | "🔥🚀🌍"))),
                        "in row {r}"
                    );
                }
            }
        }

        // 4. Fixed-width DICT (`INT`, `LONG`, `DOUBLE`, `UUID`) + `load_placed`
        {
            let longs = [10i64, -99, i64::MAX, i64::MIN + 1];
            let l_codes = [0i32, -1, 3, 2, 1, -1];
            let l_desc = ColumnDesc {
                layout: layout::DICT,
                ty: SqlType::LONG.code(),
                data: l_codes.as_ptr() as u64,
                data_size: (l_codes.len() * 4) as u64,
                aux: longs.as_ptr() as u64,
                aux_size: (longs.len() * 8) as u64,
                identity_step: 1,
                symbols: 99,
                ..ColumnDesc::default()
            };
            let mut lr = ColumnReader::new(SqlType::LONG, &alloc).unwrap();
            unsafe { lr.read(&l_desc, 0, l_codes.len(), Tier::detect()) }.unwrap();
            assert_eq!(
                lr.vector().values::<i64>().unwrap(),
                &[10, i64::MIN, i64::MIN + 1, i64::MAX, -99, i64::MIN]
            );

            // `load_placed` for fixed-width LONG and VARCHAR (copies_texts = true/false)
            let mut out_l = OwnedVector::new(8, alloc.clone());
            let moves = [(0usize, 2usize), (1, 1), (2, 4)];
            let placed = Placed {
                moves: moves.iter().copied(),
                rows: l_codes.len(),
                is_last: true,
            };
            unsafe { load_placed(&l_desc, 0, &placed, SqlType::LONG, 3, false, &mut out_l) }
                .unwrap();
            assert_eq!(
                out_l.values::<i64>().unwrap(),
                &[i64::MIN + 1, i64::MIN, -99]
            );

            let mut out_v = OwnedVector::new(16, alloc.clone());
            let v_moves = [(0usize, 5usize), (1, 8), (2, 3), (3, 3)];
            let v_placed = Placed {
                moves: v_moves.iter().copied(),
                rows: codes.len(),
                is_last: true,
            };
            unsafe {
                load_placed(
                    &base_desc,
                    0,
                    &v_placed,
                    SqlType::VARCHAR,
                    4,
                    true,
                    &mut out_v,
                )
            }
            .unwrap();
            let got: Vec<Option<Vec<u8>>> = out_v
                .values::<View>()
                .unwrap()
                .iter()
                .map(|v| (!v.is_null()).then(|| unsafe { v.bytes(SqlType::VARCHAR) }.to_vec()))
                .collect();
            assert_eq!(
                got,
                vec![
                    Some("🔥🚀🌍".as_bytes().to_vec()),
                    None,
                    Some(b"hello_x".to_vec()),
                    Some(b"hello_x".to_vec()),
                ]
            );

            let uuids = [[1u64, 2u64], [3, 4]];
            let u_codes = [1i32, -1, 0];
            let u_desc = ColumnDesc {
                layout: layout::DICT,
                ty: SqlType::UUID.code(),
                data: u_codes.as_ptr() as u64,
                data_size: 12,
                aux: uuids.as_ptr() as u64,
                aux_size: 32,
                identity_step: 1,
                symbols: 100,
                ..ColumnDesc::default()
            };
            let mut ur = ColumnReader::new(SqlType::UUID, &alloc).unwrap();
            unsafe { ur.read(&u_desc, 0, 3, Tier::detect()) }.unwrap();
            assert_eq!(
                ur.vector().values::<[u64; 2]>().unwrap(),
                &[[3, 4], [i64::MIN as u64, i64::MIN as u64], [1, 2]]
            );
        }
    }

    #[test]
    fn dict_layout_hostile_inputs_return_invalid_error() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let vals = [Some("ok"), Some("fine")];
        let aux = varchar_dict_entries(&vals);
        let good_codes = [0i32, 1, -1];
        let good = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: good_codes.as_ptr() as u64,
            data_size: 12,
            aux: aux.as_ptr() as u64,
            aux_size: 32,
            identity_step: 1,
            symbols: 7,
            ..ColumnDesc::default()
        };

        let mut reader = ColumnReader::new(SqlType::VARCHAR, &alloc).unwrap();

        // 1. `dict_id == 0` (even for 0 rows!)
        let zero_id = ColumnDesc { symbols: 0, ..good };
        assert!(unsafe { reader.read(&zero_id, 0, 3, Tier::detect()) }.is_err());
        assert!(unsafe { reader.read(&zero_id, 0, 0, Tier::detect()) }.is_err());

        // 2. Out-of-range and corrupt negative codes
        for bad_code in [2i32, 3, 999, i32::MAX, -2, i32::MIN] {
            let bad_codes = [0i32, bad_code, 1];
            let bad = ColumnDesc {
                data: bad_codes.as_ptr() as u64,
                data_size: 12,
                ..good
            };
            assert!(
                unsafe { reader.read(&bad, 0, 3, Tier::detect()) }.is_err(),
                "code {bad_code} must fail"
            );
        }

        // 3. Code 0 against empty dict (`dict_len == 0`)
        let zero_code = [0i32];
        let empty_bad = ColumnDesc {
            data: zero_code.as_ptr() as u64,
            data_size: 4,
            aux: 0,
            aux_size: 0,
            ..good
        };
        assert!(unsafe { reader.read(&empty_bad, 0, 1, Tier::detect()) }.is_err());

        // 4. Truncated / unaligned `data_size`, `aux_size`, null or misaligned pointers
        for bad in [
            ColumnDesc { data_size: 6, ..good },
            ColumnDesc { aux_size: 18, ..good },
            ColumnDesc { data: 0, data_size: 12, ..good },
            ColumnDesc { data: good.data + 1, ..good },
            ColumnDesc { aux: 0, aux_size: 32, ..good },
            ColumnDesc { aux: good.aux + 4, ..good },
        ] {
            assert!(unsafe { reader.read(&bad, 0, 1, Tier::detect()) }.is_err());
        }

        // 5. Malformed VarcharSlice entry inside `aux` (non-zero size with null address)
        let bad_aux: [[u64; 2]; 1] = [[(5u64 << 4) | VARCHAR_ASCII | 1, 0]];
        let bad_slice = ColumnDesc {
            aux: bad_aux.as_ptr() as u64,
            aux_size: 16,
            data: zero_code.as_ptr() as u64,
            data_size: 4,
            ..good
        };
        assert!(unsafe { reader.read(&bad_slice, 0, 1, Tier::detect()) }.is_err());

        // 6. Unsupported types for `layout::DICT`: SYMBOL must NOT dereference `symbols` as pointer!
        let mut sym_reader = ColumnReader::new(SqlType::SYMBOL, &alloc).unwrap();
        let sym_desc = ColumnDesc {
            ty: SqlType::SYMBOL.code(),
            symbols: 0xDEAD_BEEF,
            ..good
        };
        assert!(unsafe { sym_reader.read(&sym_desc, 0, 3, Tier::detect()) }.is_err());

        let mut str_reader = ColumnReader::new(SqlType::STRING, &alloc).unwrap();
        let str_desc = ColumnDesc { ty: SqlType::STRING.code(), ..good };
        assert!(unsafe { str_reader.read(&str_desc, 0, 3, Tier::detect()) }.is_err());

        // 7. Wrong type mismatch
        let mut long_reader = ColumnReader::new(SqlType::LONG, &alloc).unwrap();
        assert!(unsafe { long_reader.read(&good, 0, 3, Tier::detect()) }.is_err());

        // 8. `data_size > isize::MAX` (with `rows == 0` AND `rows > 0`), `aux_size > isize::MAX`,
        //    and address-wrapping `desc.data` / `desc.aux` must return `Err` with zero UB/panic.
        let over_isize = (isize::MAX as u64) + 1;
        for (bad, rows) in [
            (ColumnDesc { data_size: over_isize, ..good }, 0usize),
            (ColumnDesc { data_size: over_isize, ..good }, 1),
            (ColumnDesc { aux_size: over_isize, ..good }, 0),
            (ColumnDesc { aux_size: over_isize, ..good }, 1),
            (
                ColumnDesc {
                    data: u64::MAX - 3, // aligned to 4, wraps with data_size = 8
                    data_size: 8,
                    ..good
                },
                0,
            ),
            (ColumnDesc { data: u64::MAX - 3, data_size: 8, ..good }, 1),
            (
                ColumnDesc {
                    aux: u64::MAX - 15, // aligned to 16, wraps with aux_size = 32
                    aux_size: 32,
                    ..good
                },
                0,
            ),
            (ColumnDesc { aux: u64::MAX - 15, aux_size: 32, ..good }, 1),
        ] {
            assert!(
                unsafe { reader.read(&bad, 0, rows, Tier::detect()) }.is_err(),
                "hostile size/address wrap must fail [data={:#x}, data_size={:#x}, aux={:#x}, aux_size={:#x}, rows={rows}]",
                bad.data,
                bad.data_size,
                bad.aux,
                bad.aux_size
            );
        }

        drop(reader);
        drop(sym_reader);
        drop(str_reader);
        drop(long_reader);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn hostile_mapping_and_run_bounds_return_invalid_error() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut reader = ColumnReader::new(SqlType::LONG, &alloc).unwrap();
        let data = [10i64, 20, 30, 40];

        // 1. `check_address` rejects `len * size_of::<T>() > isize::MAX` and address wraparound.
        let dummy_addr = data.as_ptr() as u64;
        assert!(check_address::<u64>(dummy_addr, (isize::MAX as u64 / 8) + 1, 0, "data").is_err());
        assert!(check_address::<u64>(u64::MAX - 7, 2, 0, "data").is_err());

        // 2. `Mapping::of` rejects `identity_start + step * (rows - 1)` overflow and negative physical rows.
        let overflow_step = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: dummy_addr,
            data_size: 32,
            identity_start: i32::MAX,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        assert!(unsafe { reader.read(&overflow_step, 0, 4, Tier::detect()) }.is_err());

        let underflow_step = ColumnDesc {
            identity_start: 1,
            identity_step: -1,
            ..overflow_step
        };
        assert!(unsafe { reader.read(&underflow_step, 0, 4, Tier::detect()) }.is_err());

        // 3. `Mapping::of` rejects out-of-bounds `Sel::Rows` index into `index`.
        let idx = [0i32, 1];
        let indexed_desc = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: dummy_addr,
            data_size: 32,
            index: idx.as_ptr() as u64,
            ..ColumnDesc::default()
        };
        assert!(unsafe { Mapping::of(&indexed_desc, 0, 4, 2, Sel::Rows(&[0, 5])) }.is_err());

        // 4. `run_of` / `run_of_compact` + `read_fixed` / `read_compact_widened` reject wrapping data address.
        let wrap_fixed = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::LONG.code(),
            data: u64::MAX - 7,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        assert!(unsafe { reader.read(&wrap_fixed, 0, 2, Tier::detect()) }.is_err());

        let wrap_compact = ColumnDesc {
            layout: layout::COMPACT,
            ty: SqlType::decimal(20, 0).code(),
            data: u64::MAX - 7,
            data_size: 16,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        let mut d128_reader = ColumnReader::new(SqlType::decimal(20, 0), &alloc).unwrap();
        assert!(unsafe { d128_reader.read(&wrap_compact, 0, 2, Tier::detect()) }.is_err());

        drop(reader);
        drop(d128_reader);
        assert_eq!(tas.rss_mem_used(), 0);
    }

    /// Every selected row of an index gets its own value, whatever the width of the values, where
    /// they lie, and how many rows are selected.
    #[test]
    fn selected_rows_of_an_index_get_their_values() {
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::services::Services;
        const ROWS: usize = 67;
        const PHYSICAL: usize = 90;
        let types = [
            SqlType::BYTE,
            SqlType::SHORT,
            SqlType::INT,
            SqlType::LONG,
            SqlType::UUID,
            SqlType::LONG256,
        ];
        let tas = TestAllocatorState::new();
        // no two values of a width of more than a byte are the same
        let data: Vec<u8> = (0..PHYSICAL * 32 + 1)
            .map(|at| if at % 2 == 0 { at / 2 } else { at / 500 } as u8)
            .collect();
        let index: Vec<i32> = (0..ROWS).map(|row| (row * 37 % PHYSICAL) as i32).collect();
        let all: Vec<u32> = (0..ROWS as u32).collect();
        let mut selections: Vec<Vec<u32>> = (0..=20).map(|count| all[..count].to_vec()).collect();
        selections.push(all.iter().copied().step_by(3).collect());
        selections.push(vec![0, 66]);
        selections.push(all.clone());
        let load = |ty: SqlType, from: usize, sel: Sel, index: &[i32]| {
            let desc = ColumnDesc {
                layout: layout::FIXED,
                ty: ty.code(),
                data: data[from..].as_ptr() as u64,
                data_size: (PHYSICAL * ty.fixed_width().unwrap()) as u64,
                index: index.as_ptr() as u64,
                ..ColumnDesc::default()
            };
            let mut failures = Failures::new(tas.allocator());
            failures.begin_root(0)?;
            let mut cx = Cx {
                ty,
                rows: ROWS,
                sel,
                tier: Tier::detect(),
                failures: &mut failures,
                imms: &[],
                texts: None,
                services: Services::NONE,
            };
            let width = ty.fixed_width().unwrap();
            let mut out = OwnedVector::new(width, tas.allocator());
            // SAFETY: the column and its index are there.
            out.with_room(ROWS)?;
            unsafe { load(&desc, 7, &mut cx, &mut out) }?;
            KernelResult::Ok(out.bytes().to_vec())
        };
        for ty in types {
            let width = ty.fixed_width().unwrap();
            for from in [0, 1] {
                for selected in &selections {
                    let values = load(ty, from, Sel::Rows(selected), &index).unwrap();
                    for &row in selected {
                        let (row, at) = (row as usize, from + index[row as usize] as usize * width);
                        assert_eq!(
                            values[row * width..][..width],
                            data[at..][..width],
                            "row {row} of {} in {ty}",
                            selected.len()
                        );
                    }
                }
            }
        }
        // a row behind the batch, one whose bits a row of the batch has too, and a physical row
        // behind the column are errors; the last one is none where no row reads it
        let message = |sel: &[u32], index: &[i32]| {
            let error = load(SqlType::LONG, 0, Sel::Rows(sel), index).err();
            error.map(|error| error.to_string()).unwrap_or_default()
        };
        assert_eq!(message(&[64, 3], &index), "");
        for bad in [67, 68, 127, 128, u32::MAX] {
            assert_eq!(
                message(&[1, bad, 200], &index),
                format!("column 7 selection row {bad} exceeds batch rows 67")
            );
        }
        for bad in [PHYSICAL as i32, i32::MAX, -1, i32::MIN] {
            let mut index = index.clone();
            index[5] = bad;
            assert_eq!(message(&[1, 2, 66], &index), "");
            assert_eq!(
                message(&[1, 5, 66], &index),
                format!("column 7 has no physical row {bad} [rows=90]")
            );
        }
        assert_eq!(tas.rss_mem_used(), 0);
    }

    #[test]
    fn vectorized_compact_widened_and_dict_caches_match_oracle() {
        use crate::kernel::expr::tests::{state_on, tiers, values, Writer};
        use crate::kernel::expr::types::nulls;

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // 1. Vectorized `read_compact_widened` for DECIMAL128 and DECIMAL256 across edge values,
        //    all mappings (Run forward, Run backward, Shared, Index), and all SIMD tiers.
        let compact_vals: Vec<i64> = (0..73)
            .map(|i| match i % 7 {
                0 => nulls::LONG,
                1 => 0,
                2 => 1,
                3 => -1,
                4 => i64::MAX,
                5 => i64::MIN + 1,
                _ => -(i as i64 * 1_000_000_000_000),
            })
            .collect();
        let idx_map: Vec<i32> = (0..compact_vals.len()).rev().map(|i| i as i32).collect();
        for ty in [SqlType::decimal(38, 2), SqlType::decimal(76, 4)] {
            let base = ColumnDesc {
                layout: layout::COMPACT,
                ty: ty.code(),
                data: compact_vals.as_ptr() as u64,
                data_size: (compact_vals.len() * 8) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let backward = ColumnDesc {
                identity_start: (compact_vals.len() - 1) as i32,
                identity_step: -1,
                ..base
            };
            let shared = ColumnDesc { identity_start: 5, identity_step: 0, ..base };
            let indexed = ColumnDesc {
                index: idx_map.as_ptr() as u64,
                identity_step: 0,
                ..base
            };
            for tier in tiers() {
                let mut reader = ColumnReader::new(ty, &alloc).unwrap();
                let d128_null: [u64; 2] = [i64::MIN as u64, 0];
                let d256_null: [u64; 4] = [i64::MIN as u64, 0, 0, 0];
                for (name, desc, expected_phys) in [
                    ("run_fwd", base, (0..compact_vals.len()).collect::<Vec<_>>()),
                    ("run_bwd", backward, (0..compact_vals.len()).rev().collect()),
                    ("shared", shared, vec![5; compact_vals.len()]),
                    ("indexed", indexed, (0..compact_vals.len()).rev().collect()),
                ] {
                    unsafe { reader.read(&desc, 0, compact_vals.len(), tier) }.unwrap();
                    if ty.vector_width() == Some(16) {
                        let got = reader
                            .vector()
                            .per_row::<[u64; 2]>(compact_vals.len())
                            .unwrap();
                        for (row, &phys) in expected_phys.iter().enumerate() {
                            let v = compact_vals[phys];
                            let exp = if v == nulls::LONG {
                                d128_null
                            } else {
                                [if v < 0 { u64::MAX } else { 0 }, v as u64]
                            };
                            assert_eq!(got.at(row), exp, "d128 {name} row {row} tier {tier:?}");
                        }
                    } else {
                        let got = reader
                            .vector()
                            .per_row::<[u64; 4]>(compact_vals.len())
                            .unwrap();
                        for (row, &phys) in expected_phys.iter().enumerate() {
                            let v = compact_vals[phys];
                            let exp = if v == nulls::LONG {
                                d256_null
                            } else {
                                let s = if v < 0 { u64::MAX } else { 0 };
                                [s, s, s, v as u64]
                            };
                            assert_eq!(got.at(row), exp, "d256 {name} row {row} tier {tier:?}");
                        }
                    }
                }
            }
        }

        // 2. Vectorized `read_dict_fixed` across 1B/2B/4B/8B/16B/32B + NULL (-1) + invalid code!
        let codes: Vec<i32> = (0..75)
            .map(|i| if i % 6 == 0 { -1 } else { i % 5 })
            .collect();
        macro_rules! check_dict_fixed {
            ($ty:expr, $elem:ty, $dict:expr, $null:expr) => {{
                let dict_arr: [$elem; 5] = $dict;
                let desc = ColumnDesc {
                    layout: layout::DICT,
                    ty: $ty.code(),
                    data: codes.as_ptr() as u64,
                    data_size: (codes.len() * 4) as u64,
                    aux: dict_arr.as_ptr() as u64,
                    aux_size: (dict_arr.len() * size_of::<$elem>()) as u64,
                    identity_step: 1,
                    symbols: 101,
                    ..ColumnDesc::default()
                };
                for tier in tiers() {
                    let mut reader = ColumnReader::new($ty, &alloc).unwrap();
                    unsafe { reader.read(&desc, 0, codes.len(), tier) }.unwrap();
                    let got = reader.vector().values::<$elem>().unwrap();
                    for (r, &c) in codes.iter().enumerate() {
                        let exp: $elem = if c == -1 { $null } else { dict_arr[c as usize] };
                        assert_eq!(got[r], exp, "dict fixed {:?} row {r} tier {tier:?}", $ty);
                    }
                    // Invalid code must fail cleanly.
                    let bad_codes = [0i32, 5, 1];
                    let bad = ColumnDesc {
                        data: bad_codes.as_ptr() as u64,
                        data_size: 12,
                        ..desc
                    };
                    assert!(unsafe { reader.read(&bad, 0, 3, tier) }.is_err());
                }
            }};
        }
        check_dict_fixed!(SqlType::BYTE, i8, [1i8, -2, 3, 0, 127], 0i8);
        check_dict_fixed!(SqlType::SHORT, i16, [10i16, -20, 300, 0, i16::MAX], 0i16);
        check_dict_fixed!(
            SqlType::INT,
            i32,
            [100i32, -200, 0, i32::MAX, i32::MIN + 1],
            nulls::INT
        );
        check_dict_fixed!(
            SqlType::LONG,
            i64,
            [1000i64, -2000, 0, i64::MAX, i64::MIN + 1],
            nulls::LONG
        );
        check_dict_fixed!(
            SqlType::UUID,
            [u64; 2],
            [[1u64, 2], [3, 4], [5, 6], [7, 8], [9, 10]],
            [nulls::LONG as u64, nulls::LONG as u64]
        );
        check_dict_fixed!(
            SqlType::LONG256,
            [u64; 4],
            [
                [1u64, 2, 3, 4],
                [5, 6, 7, 8],
                [9, 10, 11, 12],
                [13, 14, 15, 16],
                [17, 18, 19, 20]
            ],
            [nulls::LONG as u64; 4]
        );

        // 3. Per-`dict_id` cached VARCHAR predicates (`IS NULL`, `IN`, `LIKE`, `ILIKE`, `GLOB`,
        //    `STARTS_WITH`, `LENGTH`, `OCTET_LENGTH`, `~`) + `DictKeyTable` (`col < 'gamma'`,
        //    `upper(col) = 'BETA'`) + fixed-width `DictKeyTable` (`col * 2 + 1 > 100`) across
        //    two batches with same `dict_id` (cache hit!) and a third batch with a new `dict_id`!
        let make_dict_entries = |words: &[Option<&[u8]>]| -> Vec<[u64; 2]> {
            words
                .iter()
                .map(|w| match w {
                    None => [VARCHAR_NULL, 0],
                    Some(b) => {
                        let ascii = if b.is_ascii() { VARCHAR_ASCII } else { 0 };
                        [((b.len() as u64) << 4) | ascii | 1, b.as_ptr() as u64]
                    }
                })
                .collect()
        };
        let words1: [Option<&[u8]>; 5] = [
            Some(b"alpha"),
            Some(b"beta"),
            Some(b"gamma_tail"),
            Some("café".as_bytes()),
            None, // aux NULL entry!
        ];
        let words2: [Option<&[u8]>; 3] = [Some(b"BETA"), Some(b"delta"), Some(b"alpha_2")];
        let aux1 = make_dict_entries(&words1);
        let aux2 = make_dict_entries(&words2);
        let codes1: Vec<i32> = (0..130)
            .map(|i| if i % 11 == 0 { -1 } else { i % 5 })
            .collect();
        let codes2: Vec<i32> = (0..90)
            .map(|i| if i % 7 == 0 { -1 } else { i % 3 })
            .collect();
        let desc1 = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes1.as_ptr() as u64,
            data_size: (codes1.len() * 4) as u64,
            aux: aux1.as_ptr() as u64,
            aux_size: (aux1.len() * 16) as u64,
            identity_step: 1,
            symbols: 501,
            ..ColumnDesc::default()
        };
        let desc2 = ColumnDesc {
            data: codes2.as_ptr() as u64,
            data_size: (codes2.len() * 4) as u64,
            aux: aux2.as_ptr() as u64,
            aux_size: (aux2.len() * 16) as u64,
            symbols: 502,
            ..desc1
        };

        // Build a multi-root program exercising every cached dict path + DictKeyTable!
        let mut w = Writer::default();
        let c = w.column(0, SqlType::VARCHAR);
        let null_c = w.constant(SqlType::NULL, &[0]);
        let r_null = w.call("EQ_STR", SqlType::BOOLEAN, &[c, null_c]);

        let c = w.column(0, SqlType::VARCHAR);
        let p_like = w.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%a%"),
        );
        let r_like = w.call("LIKE", SqlType::BOOLEAN, &[c, p_like]);

        let c = w.column(0, SqlType::VARCHAR);
        let p_ilike = w.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("beta"),
        );
        let r_ilike = w.call("ILIKE", SqlType::BOOLEAN, &[c, p_ilike]);

        let c = w.column(0, SqlType::VARCHAR);
        let p_sw = w.constant(SqlType::VARCHAR, b"alp");
        let r_sw = w.call("STARTS_WITH", SqlType::BOOLEAN, &[c, p_sw]);

        let c = w.column(0, SqlType::VARCHAR);
        let r_len = w.call("LENGTH_VARCHAR", SqlType::INT, &[c]);

        let c = w.column(0, SqlType::VARCHAR);
        let p_re = w.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("^gam.*tail$"),
        );
        let r_re = w.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[c, p_re],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );

        // DictKeyTable root: `col < 'gamma'` (direct comparison over layout::DICT VARCHAR!)
        let c = w.column(0, SqlType::VARCHAR);
        let rhs = w.constant(SqlType::VARCHAR, b"gamma");
        let r_lt = w.call("LT_VARCHAR", SqlType::BOOLEAN, &[c, rhs]);

        for r in [r_null, r_like, r_ilike, r_sw, r_len, r_re, r_lt] {
            w.root(r);
        }

        for tier in tiers() {
            let mut st = state_on(&w, tier, &tas);
            st.open().unwrap();
            // Evaluate batch 1 TWICE (second run exercises hot cache hit!), then batch 2 (dict switch!).
            for (batch_idx, (desc, codes_ref, words_ref)) in [
                (&desc1, &codes1, &words1[..]),
                (&desc1, &codes1, &words1[..]),
                (&desc2, &codes2, &words2[..]),
            ]
            .into_iter()
            .enumerate()
            {
                let n = codes_ref.len();
                unsafe { st.evaluate(&[*desc], n) }.unwrap();
                assert!(st.errors().is_empty(), "batch {batch_idx} tier {tier:?}");
                let o_null = values::<u8>(&st.outputs()[0], n);
                let o_like = values::<u8>(&st.outputs()[1], n);
                let o_ilike = values::<u8>(&st.outputs()[2], n);
                let o_sw = values::<u8>(&st.outputs()[3], n);
                let o_len = values::<i32>(&st.outputs()[4], n);
                let o_re = values::<u8>(&st.outputs()[5], n);
                let o_lt = values::<u8>(&st.outputs()[6], n);
                for (row, &code) in codes_ref.iter().enumerate() {
                    let s = if code == -1 {
                        None
                    } else {
                        words_ref[code as usize].map(|b| std::str::from_utf8(b).unwrap())
                    };
                    assert_eq!(o_null[row], s.is_none() as u8, "null b{batch_idx} r{row}");
                    assert_eq!(
                        o_like[row],
                        s.is_some_and(|v| v.contains('a')) as u8,
                        "like b{batch_idx} r{row}"
                    );
                    assert_eq!(
                        o_ilike[row],
                        s.is_some_and(|v| v.eq_ignore_ascii_case("beta")) as u8,
                        "ilike b{batch_idx} r{row}"
                    );
                    assert_eq!(
                        o_sw[row],
                        s.is_some_and(|v| v.starts_with("alp")) as u8,
                        "sw b{batch_idx} r{row}"
                    );
                    assert_eq!(
                        o_len[row],
                        s.map_or(-1, |v| v.chars().count() as i32),
                        "len b{batch_idx} r{row}"
                    );
                    assert_eq!(
                        o_re[row],
                        s.is_some_and(|v| v.starts_with("gam") && v.ends_with("tail")) as u8,
                        "re b{batch_idx} r{row}"
                    );
                    assert_eq!(
                        o_lt[row],
                        s.is_some_and(|v| v < "gamma") as u8,
                        "lt b{batch_idx} r{row}"
                    );
                }
            }
            // Mixed-layout transition: evaluating the same state on a plain `layout::VARCHAR_SLICE`
            // batch right after `layout::DICT` must deactivate `DictKeyTable` and match the oracle!
            let slice_desc = ColumnDesc {
                layout: layout::VARCHAR_SLICE,
                ty: SqlType::VARCHAR.code(),
                aux: aux1.as_ptr() as u64,
                aux_size: (aux1.len() * 16) as u64,
                identity_step: 1,
                symbols: 0,
                ..ColumnDesc::default()
            };
            unsafe { st.evaluate(&[slice_desc], words1.len()) }.unwrap();
            assert!(st.errors().is_empty());
            let o_lt = values::<u8>(&st.outputs()[6], words1.len());
            for (row, word) in words1.iter().enumerate() {
                let s = word.map(|b| std::str::from_utf8(b).unwrap());
                assert_eq!(
                    o_lt[row],
                    s.is_some_and(|v| v < "gamma") as u8,
                    "mixed slice fallback row {row}"
                );
            }
        }

        // 4. `DictKeyTable` on fixed-width `LONG` `layout::DICT`: `col * 2 + 1 > 100`.
        let long_dict = [10i64, 50, 100, -5, nulls::LONG];
        let long_codes: Vec<i32> = (0..130)
            .map(|i| if i % 9 == 0 { -1 } else { i % 5 })
            .collect();
        let long_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::LONG.code(),
            data: long_codes.as_ptr() as u64,
            data_size: (long_codes.len() * 4) as u64,
            aux: long_dict.as_ptr() as u64,
            aux_size: (long_dict.len() * 8) as u64,
            identity_step: 1,
            symbols: 601,
            ..ColumnDesc::default()
        };
        let mut w_long = Writer::default();
        let c = w_long.column(0, SqlType::LONG);
        let two = w_long.long(2);
        let mul = w_long.call("MUL_LONG", SqlType::LONG, &[c, two]);
        let one = w_long.long(1);
        let add = w_long.call("ADD_LONG", SqlType::LONG, &[mul, one]);
        let hundred = w_long.long(100);
        let gt = w_long.call("LT_LONG", SqlType::BOOLEAN, &[hundred, add]);
        w_long.root(gt);
        for tier in tiers() {
            let mut st = state_on(&w_long, tier, &tas);
            st.open().unwrap();
            for _ in 0..2 {
                unsafe { st.evaluate(&[long_desc], long_codes.len()) }.unwrap();
                let out = values::<u8>(&st.outputs()[0], long_codes.len());
                for (row, &code) in long_codes.iter().enumerate() {
                    let v = if code == -1 {
                        nulls::LONG
                    } else {
                        long_dict[code as usize]
                    };
                    let exp = (v != nulls::LONG && v * 2 + 1 > 100) as u8;
                    assert_eq!(out[row], exp, "dict long row {row} tier {tier:?}");
                }
            }
        }
    }

    #[test]
    fn dict_cache_oom_leaves_no_torn_state_and_recovers() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::vector::OwnedVector;
        use crate::kernel::lists::Excess;
        use crate::kernel::simd::Tier;

        let make_slices = |entries: &[Option<&[u8]>]| -> Vec<[u64; 2]> {
            entries
                .iter()
                .map(|item| match item {
                    None => [VARCHAR_NULL, 0],
                    Some(bytes) => {
                        let ascii = if bytes.is_ascii() { VARCHAR_ASCII } else { 0 };
                        let header = ((bytes.len() as u64) << 4) | ascii;
                        let addr = if bytes.is_empty() {
                            0
                        } else {
                            bytes.as_ptr() as u64
                        };
                        [header, addr]
                    }
                })
                .collect()
        };

        let small_aux = make_slices(&[Some(b"alpha"), Some(b"beta")]);
        let big_words: Vec<Option<&[u8]>> = vec![Some(b"word"); 2048];
        let big_aux = make_slices(&big_words);
        let codes_small = [0i32, 1, -1, 0];
        let codes_big = [0i32, 1, 2047, -1];

        let desc_small = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes_small.as_ptr() as u64,
            data_size: (codes_small.len() * 4) as u64,
            aux: small_aux.as_ptr() as u64,
            aux_size: (small_aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 101,
            ..ColumnDesc::default()
        };
        let desc_big = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes_big.as_ptr() as u64,
            data_size: (codes_big.len() * 4) as u64,
            aux: big_aux.as_ptr() as u64,
            aux_size: (big_aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 102,
            ..ColumnDesc::default()
        };

        let dict_small = unsafe {
            DictInput::parse(
                &desc_small,
                0,
                SqlType::VARCHAR,
                codes_small.len(),
                Sel::All(codes_small.len()),
            )
        }
        .unwrap();
        let dict_big = unsafe {
            DictInput::parse(
                &desc_big,
                0,
                SqlType::VARCHAR,
                codes_big.len(),
                Sel::All(codes_big.len()),
            )
        }
        .unwrap();

        // 1. DictRegexCache::prepare OOM leaves zero torn state and recovers cleanly.
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let mut regex_cache = DictRegexCache::new(alloc.clone());
        assert!(regex_cache.prepare(&dict_small).unwrap());
        assert_eq!(regex_cache.entries.len(), 2);
        // Tight cap causes resize(2048) to OOM; cache must clear cleanly rather than retain dict_id=102.
        tas.set_mem_rss_limit(tas.rss_mem_used() + 64);
        let err = regex_cache.prepare(&dict_big).unwrap_err();
        assert!(err.is_out_of_memory());
        assert_eq!(regex_cache.dict_id, 0);
        assert_eq!(regex_cache.dict_len, 0);
        assert!(regex_cache.entries.is_empty());
        // Lift limit: both retrying dict_big AND reusing previous dict_small must succeed with exact lengths.
        tas.set_mem_rss_limit(1 << 24);
        assert!(regex_cache.prepare(&dict_big).unwrap());
        assert_eq!(regex_cache.entries.len(), 2048);
        assert!(regex_cache.prepare(&dict_small).unwrap());
        assert_eq!(regex_cache.entries.len(), 2);
        let before_cap = regex_cache.entries.capacity();
        regex_cache.renew(&mut Excess::new(0));
        assert_eq!(regex_cache.dict_id, 0);
        assert_eq!(regex_cache.entries.capacity(), before_cap);
        regex_cache.renew(&mut Excess::new(usize::MAX));
        assert_eq!(regex_cache.entries.capacity(), 0);

        // 2. DictBitCache::populate_from_bytes OOM leaves cache empty (neither old nor new dict ready).
        let mut bit_cache = DictBitCache::new(alloc.clone());
        bit_cache
            .populate_from_bytes(&dict_small, false, &[1, 0])
            .unwrap();
        assert!(bit_cache.is_ready(&dict_small));
        let big_flags = vec![1u8; 2048];
        tas.set_mem_rss_limit(tas.rss_mem_used() + 32);
        let err = bit_cache
            .populate_from_bytes(&dict_big, false, &big_flags)
            .unwrap_err();
        assert!(err.is_out_of_memory());
        assert!(!bit_cache.is_ready(&dict_small));
        assert!(!bit_cache.is_ready(&dict_big));
        assert_eq!(bit_cache.dict_id, 0);
        tas.set_mem_rss_limit(1 << 24);
        bit_cache
            .populate_from_bytes(&dict_big, true, &big_flags)
            .unwrap();
        assert!(bit_cache.is_ready(&dict_big));

        // 3. Mismatched dict_len in DictBitCache::lookup and DictLengthCache::lookup returns Invalid (no panic).
        let mut failures = Failures::new(alloc.clone());
        let mut out = OwnedVector::new(4, alloc.clone());
        out.with_room(codes_small.len()).unwrap();
        let cx = Cx {
            ty: SqlType::BOOLEAN,
            rows: codes_small.len(),
            sel: Sel::All(codes_small.len()),
            tier: Tier::detect(),
            failures: &mut failures,
            imms: &[],
            texts: None,
            services: Services::NONE,
        };
        let err = bit_cache
            .lookup(&dict_small, 0, &cx, out.vector_mut())
            .unwrap_err();
        assert!(!err.is_out_of_memory());

        let mut len_cache = DictLengthCache::new(alloc.clone());
        assert!(len_cache.ensure_ready::<false>(&dict_small, 128).unwrap());
        let err = len_cache
            .lookup::<i32>(&dict_big, 0, &cx, out.vector_mut())
            .unwrap_err();
        assert!(!err.is_out_of_memory());
        // Renew with Excess(0) keeps allocation; Excess(usize::MAX) drops it.
        let len_cap = len_cache.lengths.capacity();
        assert!(len_cache.renew(&mut Excess::new(0)));
        assert_eq!(len_cache.lengths.capacity(), len_cap);
        assert!(!len_cache.renew(&mut Excess::new(usize::MAX)));
        assert_eq!(len_cache.lengths.capacity(), 0);
        assert!(bit_cache.renew(&mut Excess::new(0)));
        assert!(!bit_cache.renew(&mut Excess::new(usize::MAX)));
    }

    #[test]
    fn dict_key_table_hostile_aux_size_oom_fallback_direct_sites_and_load_nulls() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::errors::Failures;
        use crate::kernel::expr::filter::Outcome;
        use crate::kernel::expr::program::flags;
        use crate::kernel::expr::services::Services;
        use crate::kernel::expr::tests::{state_on, tiers, values, Writer};
        use crate::kernel::expr::vector::OwnedVector;
        use crate::kernel::lists::{Excess, Renew};

        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        let make_slices = |entries: &[Option<&[u8]>]| -> Vec<[u64; 2]> {
            entries
                .iter()
                .map(|item| match item {
                    None => [VARCHAR_NULL, 0],
                    Some(bytes) => {
                        let ascii = if bytes.is_ascii() { VARCHAR_ASCII } else { 0 };
                        let header = ((bytes.len() as u64) << 4) | ascii;
                        let addr = if bytes.is_empty() {
                            0
                        } else {
                            bytes.as_ptr() as u64
                        };
                        [header, addr]
                    }
                })
                .collect()
        };

        // 1. Standalone `.on_column` VARCHAR kernels stay out of `dict_sites`, while composite
        // trees (`NOT (v LIKE '%a%')`, `upper(v)`) fuse into a `DictSite`.
        let standalone_checks = |w: &Writer| {
            let p =
                crate::kernel::expr::program::Program::parse(&w.bytes(), alloc.clone()).unwrap();
            assert!(
                p.dict_sites().unwrap().is_empty(),
                "standalone .on_column VARCHAR kernel should use its direct dict cache"
            );
        };
        {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let pat = w.constant(
                SqlType::STRING,
                &crate::kernel::expr::tests::layouts::utf16("%a%"),
            );
            let r = w.call("LIKE", SqlType::BOOLEAN, &[c, pat]);
            w.root(r);
            standalone_checks(&w);
        }
        {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let pat = w.constant(SqlType::VARCHAR, b"alp");
            let r = w.call("STARTS_WITH", SqlType::BOOLEAN, &[c, pat]);
            w.root(r);
            standalone_checks(&w);
        }
        {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let pat = w.constant(
                SqlType::STRING,
                &crate::kernel::expr::tests::layouts::utf16("^a.*$"),
            );
            let r = w.instr(
                "MATCH",
                0,
                SqlType::BOOLEAN,
                &[c, pat],
                &[
                    SqlType::VARCHAR.code() as i64,
                    SqlType::STRING.code() as i64,
                    0,
                ],
            );
            w.root(r);
            standalone_checks(&w);
        }
        {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let r = w.call("LENGTH_VARCHAR", SqlType::INT, &[c]);
            w.root(r);
            standalone_checks(&w);
        }
        {
            let mut w = Writer::default();
            let c = w.column(0, SqlType::VARCHAR);
            let pat = w.constant(
                SqlType::STRING,
                &crate::kernel::expr::tests::layouts::utf16("%a%"),
            );
            let like = w.call("LIKE", SqlType::BOOLEAN, &[c, pat]);
            let not_like = w.call("NOT", SqlType::BOOLEAN, &[like]);
            w.root(not_like);
            let p =
                crate::kernel::expr::program::Program::parse(&w.bytes(), alloc.clone()).unwrap();
            assert_eq!(p.dict_sites().unwrap().len(), 1);
        }

        // 2. Hostile `aux_size` growth with identical `(dict_id, aux)` must NOT panic, and
        // `State::test_conjunct` after `State::evaluate` must not observe stale `dict_tables`.
        let entries_4 = [
            Some(b"alpha".as_slice()),
            Some(b"beta"),
            Some(b"gamma"),
            Some(b"delta"),
        ];
        let aux_4 = make_slices(&entries_4);
        let codes_2 = [0i32, 1, -1, 0, 1];
        let codes_4 = [0i32, 1, 2, 3, -1];
        let desc_small_aux = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes_2.as_ptr() as u64,
            data_size: (codes_2.len() * 4) as u64,
            aux: aux_4.as_ptr() as u64,
            aux_size: (2 * 16) as u64,
            identity_step: 1,
            symbols: 777,
            ..ColumnDesc::default()
        };
        // Same `(dict_id=777, aux=aux_4.as_ptr())`, grown `aux_size = 4 * 16` referencing code 3.
        let desc_grown_aux = ColumnDesc {
            data: codes_4.as_ptr() as u64,
            data_size: (codes_4.len() * 4) as u64,
            aux_size: (4 * 16) as u64,
            ..desc_small_aux
        };

        let mut w_comp = Writer::default();
        let c = w_comp.column(0, SqlType::VARCHAR);
        let pat = w_comp.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%a%"),
        );
        let like = w_comp.call("LIKE", SqlType::BOOLEAN, &[c, pat]);
        let not_like = w_comp.call("NOT", SqlType::BOOLEAN, &[like]);
        w_comp.root(not_like);
        for tier in tiers() {
            let mut st = state_on(&w_comp, tier, &tas);
            st.open().unwrap();
            unsafe { st.evaluate(&[desc_small_aux], codes_2.len()) }.unwrap();
            let o1 = values::<u8>(&st.outputs()[0], codes_2.len());
            assert_eq!(o1, &[0, 0, 1, 0, 0]);
            // Grown aux_size with identical (dict_id, aux) must rebuild cleanly and never panic.
            unsafe { st.evaluate(&[desc_grown_aux], codes_4.len()) }.unwrap();
            let o2 = values::<u8>(&st.outputs()[0], codes_4.len());
            assert_eq!(o2, &[0, 0, 0, 0, 1]);
            // `test_conjunct` immediately afterwards must deactivate stale dict_tables cleanly.
            let plain_desc = ColumnDesc {
                layout: layout::VARCHAR_SLICE,
                ty: SqlType::VARCHAR.code(),
                aux: aux_4.as_ptr() as u64,
                aux_size: (aux_4.len() * 16) as u64,
                identity_step: 1,
                ..ColumnDesc::default()
            };
            let mut outcomes = [Outcome::Fails; 4];
            let done = unsafe { st.test_conjunct(0, &[plain_desc], 4, 0, &mut outcomes) }.unwrap();
            assert!(done);
            assert_eq!(outcomes, [Outcome::Drops; 4]);
        }

        // 3. Optional `DictKeyTable` OOM mid-build releases partial memory and falls back cleanly
        // to normal row evaluation without killing the query.
        let oom_tas = TestAllocatorState::new();
        let mut w_upper = Writer::default();
        let c = w_upper.column(0, SqlType::VARCHAR);
        let up = w_upper.call("UPPER", SqlType::STRING, &[c]);
        w_upper.root(up);
        let mut st_oom = state_on(&w_upper, crate::kernel::simd::Tier::detect(), &oom_tas);
        st_oom.open().unwrap();
        // Prime normal state buffers on a tiny 2-row plain slice batch first.
        let small_prime = make_slices(&[Some(b"ab"), Some(b"cd")]);
        let prime_desc = ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            aux: small_prime.as_ptr() as u64,
            aux_size: (small_prime.len() * 16) as u64,
            identity_step: 1,
            ..ColumnDesc::default()
        };
        unsafe { st_oom.evaluate(&[prime_desc], 2) }.unwrap();
        // Now present an eager 64-entry `layout::DICT` where each entry is 2 KiB UTF-8
        // (4 KiB UTF-16 -> 256 KiB total), while the batch itself only reads 2 rows (8 KiB).
        // Cap RSS headroom at 48 KiB so the optional `DictKeyTable` build OOMs mid-build,
        // calls `give_up` freeing its partial arena, and normal 2-row evaluation succeeds!
        let large_entries: Vec<Vec<u8>> =
            (0..64).map(|i| vec![b'a' + (i % 26) as u8; 2048]).collect();
        let large_refs: Vec<Option<&[u8]>> =
            large_entries.iter().map(|v| Some(v.as_slice())).collect();
        let large_aux = make_slices(&large_refs);
        let two_codes = [0i32, 1];
        let oom_dict_desc = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: two_codes.as_ptr() as u64,
            data_size: (two_codes.len() * 4) as u64,
            aux: large_aux.as_ptr() as u64,
            aux_size: (large_aux.len() * 16) as u64,
            identity_step: 1,
            symbols: 888,
            ..ColumnDesc::default()
        };
        let head_rss = oom_tas.rss_mem_used();
        oom_tas.set_mem_rss_limit(head_rss + 49_152);
        unsafe { st_oom.evaluate(&[oom_dict_desc], two_codes.len()) }.unwrap();
        assert!(st_oom.errors().is_empty());
        let out_desc = &st_oom.outputs()[0];
        assert_eq!(out_desc.rows, 2);
        let offsets = unsafe { std::slice::from_raw_parts(out_desc.aux as *const i64, 2) };
        for (row, &code) in two_codes.iter().enumerate() {
            let off = offsets[row] as usize;
            let len = unsafe { *((out_desc.data as *const u8).add(off) as *const i32) };
            assert_eq!(len, 2048);
            let units = unsafe {
                std::slice::from_raw_parts(
                    (out_desc.data as *const u8).add(off + 4) as *const u16,
                    len as usize,
                )
            };
            let expected_unit = (b'A' + (code % 26) as u8) as u16;
            assert!(units.iter().all(|&u| u == expected_unit));
        }

        // 4. Direct `load_nulls` / `read_dict_nulls` tests: SIMD non-null aux, null-in-aux fallback,
        // small selection fallback, and invalid dict code rejection.
        let aux_no_null = make_slices(&[Some(b"a"), Some(b"b"), Some(b"c")]);
        let aux_with_null = make_slices(&[Some(b"a"), None, Some(b"c")]);
        let codes_128: Vec<i32> = (0..128)
            .map(|i| if i % 5 == 0 { -1 } else { i % 3 })
            .collect();
        for tier in tiers() {
            let mut failures = Failures::new(alloc.clone());
            let mut out = OwnedVector::new(1, alloc.clone());
            out.with_room(codes_128.len()).unwrap();
            // 4a. SIMD path (`sel.len() == 128 >= 64`, `dict_len * 2 == 6 <= 128`, no aux NULLs).
            let desc_simd = ColumnDesc {
                layout: layout::DICT,
                ty: SqlType::VARCHAR.code(),
                data: codes_128.as_ptr() as u64,
                data_size: (codes_128.len() * 4) as u64,
                aux: aux_no_null.as_ptr() as u64,
                aux_size: (aux_no_null.len() * 16) as u64,
                identity_step: 1,
                symbols: 901,
                ..ColumnDesc::default()
            };
            let mut cx = Cx {
                ty: SqlType::VARCHAR,
                rows: codes_128.len(),
                sel: Sel::All(codes_128.len()),
                tier,
                failures: &mut failures,
                imms: &[],
                texts: None,
                services: Services::NONE,
            };
            unsafe { load_nulls(&desc_simd, 0, &mut cx, out.vector_mut()) }.unwrap();
            let got = out.values::<i8>().unwrap();
            for (row, &code) in codes_128.iter().enumerate() {
                assert_eq!(
                    got[row],
                    if code == -1 { -1 } else { 0 },
                    "simd null row {row}"
                );
            }
            // 4b. Fallback path (`aux_with_null` has VARCHAR_NULL at code 1).
            let desc_aux_null = ColumnDesc {
                aux: aux_with_null.as_ptr() as u64,
                aux_size: (aux_with_null.len() * 16) as u64,
                symbols: 902,
                ..desc_simd
            };
            unsafe { load_nulls(&desc_aux_null, 0, &mut cx, out.vector_mut()) }.unwrap();
            let got = out.values::<i8>().unwrap();
            for (row, &code) in codes_128.iter().enumerate() {
                let is_null = code == -1 || code == 1;
                assert_eq!(got[row], if is_null { -1 } else { 0 }, "aux null row {row}");
            }
            // 4c. Small selection (`sel.len() == 5 < 64` -> skips aux scan, uses fallback).
            let small_sel = [0u32, 1, 2, 5, 10];
            cx.sel = Sel::Rows(&small_sel);
            unsafe { load_nulls(&desc_aux_null, 0, &mut cx, out.vector_mut()) }.unwrap();
            let got = out.values::<i8>().unwrap();
            for &row in &small_sel {
                let code = codes_128[row as usize];
                let is_null = code == -1 || code == 1;
                assert_eq!(got[row as usize], if is_null { -1 } else { 0 });
            }
            // 4d. Invalid code rejected on both SIMD and fallback paths.
            let mut bad_codes = codes_128.clone();
            bad_codes[77] = 99;
            let desc_bad = ColumnDesc {
                data: bad_codes.as_ptr() as u64,
                data_size: (bad_codes.len() * 4) as u64,
                ..desc_simd
            };
            cx.sel = Sel::All(bad_codes.len());
            assert!(unsafe { load_nulls(&desc_bad, 0, &mut cx, out.vector_mut()) }.is_err());
        }

        // 5. `Match::renew` preserves NULL-pattern semantics (`None` stays `None`) and reuses
        // scratch cleanly across `State::renew` with `Excess(0)` and `Excess(usize::MAX)`.
        let mut w_re = Writer::default();
        let c1 = w_re.column(0, SqlType::VARCHAR);
        let null_pat = w_re.instr("CONSTANT", flags::CONSTANT, SqlType::STRING, &[], &[0, -1]);
        let r_null = w_re.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[c1, null_pat],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );
        let c2 = w_re.column(0, SqlType::VARCHAR);
        let pat = w_re.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("^a.*$"),
        );
        let r_real = w_re.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[c2, pat],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );
        w_re.root(r_null);
        w_re.root(r_real);
        let mut st_re = state_on(&w_re, crate::kernel::simd::Tier::detect(), &tas);
        st_re.open().unwrap();
        let desc_re = ColumnDesc {
            layout: layout::DICT,
            ty: SqlType::VARCHAR.code(),
            data: codes_4.as_ptr() as u64,
            data_size: (codes_4.len() * 4) as u64,
            aux: aux_4.as_ptr() as u64,
            aux_size: (aux_4.len() * 16) as u64,
            identity_step: 1,
            symbols: 950,
            ..ColumnDesc::default()
        };
        unsafe { st_re.evaluate(&[desc_re], codes_4.len()) }.unwrap();
        assert_eq!(
            values::<u8>(&st_re.outputs()[0], codes_4.len()),
            &[0, 0, 0, 0, 0]
        );
        assert_eq!(
            values::<u8>(&st_re.outputs()[1], codes_4.len()),
            &[1, 0, 0, 0, 0]
        );
        st_re.renew(&mut Excess::new(0));
        st_re.open().unwrap();
        unsafe { st_re.evaluate(&[desc_re], codes_4.len()) }.unwrap();
        assert_eq!(
            values::<u8>(&st_re.outputs()[0], codes_4.len()),
            &[0, 0, 0, 0, 0]
        );
        assert_eq!(
            values::<u8>(&st_re.outputs()[1], codes_4.len()),
            &[1, 0, 0, 0, 0]
        );
        st_re.renew(&mut Excess::new(usize::MAX));
        st_re.open().unwrap();
        unsafe { st_re.evaluate(&[desc_re], codes_4.len()) }.unwrap();
        assert_eq!(
            values::<u8>(&st_re.outputs()[0], codes_4.len()),
            &[0, 0, 0, 0, 0]
        );
        assert_eq!(
            values::<u8>(&st_re.outputs()[1], codes_4.len()),
            &[1, 0, 0, 0, 0]
        );
    }

    #[test]
    fn varchar_slice_multi_page_simd_like_ilike_multi_and_regex() {
        use crate::allocator::TestAllocatorState;
        use crate::kernel::expr::tests::{state_on, tiers, values, Writer};

        // Build 4 distinct heap-allocated backing pages (simulating multi-page Parquet SharedPages)
        // with DLBA-style 0-byte spacing and PLAIN-style 4-byte length-prefix gaps, crossing page
        // boundaries well inside a 256-row BUFFER_CHUNK, plus NULLs, empty strings, and UTF-8.
        let mut page0 = Vec::<u8>::new();
        let mut page1 = Vec::<u8>::new();
        let mut page2 = Vec::<u8>::new();
        let mut page3 = Vec::<u8>::new();

        let total_rows = 600usize;
        let mut expected_like = vec![0u8; total_rows];
        let mut expected_ilike = vec![0u8; total_rows];
        let mut expected_multi = vec![0u8; total_rows];
        let mut expected_class = vec![0u8; total_rows];
        let mut row_texts: Vec<Option<(usize, usize, usize, bool)>> =
            Vec::with_capacity(total_rows);

        for i in 0..total_rows {
            if i % 19 == 0 {
                row_texts.push(None);
                continue;
            }
            if i % 23 == 0 {
                row_texts.push(Some((i / 150, 0, 0, true)));
                continue;
            }
            let text: Vec<u8> = match i % 11 {
                0 => format!("https://search.google.com/item/{i:04}").into_bytes(),
                1 => format!("https://SEARCH.GOOGLE.COM/item/{i:04}").into_bytes(),
                2 => format!("https://yandex.ru/path/{i:04}").into_bytes(),
                3 => format!("order_id=987654_{i}").into_bytes(),
                4 => format!("café_google_🚀_{i}").into_bytes(),
                _ => format!("https://example.org/p/{i:04}/plain_payload").into_bytes(),
            };
            let is_ascii = text.is_ascii();
            let s = std::str::from_utf8(&text).unwrap();
            expected_like[i] = u8::from(s.contains("google"));
            expected_ilike[i] = u8::from(s.to_ascii_lowercase().contains("google"));
            expected_multi[i] = u8::from(s.contains("google") || s.contains("yandex"));
            expected_class[i] = u8::from(
                s.as_bytes()
                    .windows(6)
                    .any(|w| w.iter().all(|b| b.is_ascii_digit())),
            );
            let page_idx = (i / 150).min(3);
            let page = match page_idx {
                0 => &mut page0,
                1 => &mut page1,
                2 => &mut page2,
                _ => &mut page3,
            };
            // Alternate 0-byte (DLBA) and 4-byte (PLAIN length header) spacing across pages.
            if page_idx % 2 == 1 {
                page.extend_from_slice(&(text.len() as u32).to_le_bytes());
            }
            let off = page.len();
            page.extend_from_slice(&text);
            row_texts.push(Some((page_idx, off, text.len(), is_ascii)));
        }

        let pages: [[u64; 2]; 4] = [
            [page0.as_ptr() as u64, page0.len() as u64],
            [page1.as_ptr() as u64, page1.len() as u64],
            [page2.as_ptr() as u64, page2.len() as u64],
            [page3.as_ptr() as u64, page3.len() as u64],
        ];
        let mut aux = Vec::<[u64; 2]>::with_capacity(total_rows);
        for spec in &row_texts {
            match *spec {
                None => aux.push([VARCHAR_NULL, 0]),
                Some((_, _, 0, _)) => aux.push([VARCHAR_ASCII, 0]),
                Some((page_idx, off, len, is_ascii)) => {
                    let header = ((len as u64) << 4) | if is_ascii { 3 } else { 1 };
                    let addr = pages[page_idx][0] + off as u64;
                    aux.push([header, addr]);
                }
            }
        }

        let multi_page_desc = ColumnDesc {
            layout: layout::VARCHAR_SLICE,
            ty: SqlType::VARCHAR.code(),
            data: 0,
            data_size: 0,
            aux: aux.as_ptr() as u64,
            aux_size: (aux.len() * 16) as u64,
            identity_step: 1,
            slice_pages: pages.as_ptr() as u64,
            slice_pages_count: pages.len() as u64,
            ..ColumnDesc::default()
        };

        let tas = TestAllocatorState::new();
        // 1. LIKE '%google%'
        let mut w_like = Writer::default();
        let col = w_like.column(0, SqlType::VARCHAR);
        let pat = w_like.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%google%"),
        );
        let root = w_like.call("LIKE", SqlType::BOOLEAN, &[col, pat]);
        w_like.root(root);

        // 2. ILIKE '%GOOGLE%'
        let mut w_ilike = Writer::default();
        let col = w_ilike.column(0, SqlType::VARCHAR);
        let pat = w_ilike.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%GOOGLE%"),
        );
        let root = w_ilike.call("ILIKE", SqlType::BOOLEAN, &[col, pat]);
        w_ilike.root(root);

        // 3. Multi-contains OR: LIKE '%google%' OR LIKE '%yandex%'
        let mut w_multi = Writer::default();
        let col1 = w_multi.column(0, SqlType::VARCHAR);
        let p1 = w_multi.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%google%"),
        );
        let col2 = w_multi.column(0, SqlType::VARCHAR);
        let p2 = w_multi.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("%yandex%"),
        );
        let l1 = w_multi.call("LIKE", SqlType::BOOLEAN, &[col1, p1]);
        let l2 = w_multi.call("LIKE", SqlType::BOOLEAN, &[col2, p2]);
        let root = w_multi.call("OR", SqlType::BOOLEAN, &[l1, l2]);
        w_multi.root(root);

        // 4. Regex class-run prefilter: ~ '[0-9]{6}'
        let mut w_re = Writer::default();
        let col = w_re.column(0, SqlType::VARCHAR);
        let pre = w_re.constant(
            SqlType::STRING,
            &crate::kernel::expr::tests::layouts::utf16("[0-9]{6}"),
        );
        let root = w_re.instr(
            "MATCH",
            0,
            SqlType::BOOLEAN,
            &[col, pre],
            &[
                SqlType::VARCHAR.code() as i64,
                SqlType::STRING.code() as i64,
                0,
            ],
        );
        w_re.root(root);

        for tier in tiers() {
            for (writer, expected, label) in [
                (&w_like, &expected_like, "LIKE"),
                (&w_ilike, &expected_ilike, "ILIKE"),
                (&w_multi, &expected_multi, "MULTI_OR"),
                (&w_re, &expected_class, "REGEX_CLASS_RUN"),
            ] {
                let mut st = state_on(writer, tier, &tas);
                st.open().unwrap();
                unsafe { st.evaluate(&[multi_page_desc], total_rows) }.unwrap();
                assert_eq!(
                    values::<u8>(&st.outputs()[0], total_rows),
                    expected.as_slice(),
                    "{label} multi-page mismatch on {tier:?}"
                );
                // Also test starting mid-batch (identity_start = 160, starting on page 1!).
                let offset_desc = ColumnDesc { identity_start: 160, ..multi_page_desc };
                unsafe { st.evaluate(&[offset_desc], total_rows - 160) }.unwrap();
                assert_eq!(
                    values::<u8>(&st.outputs()[0], total_rows - 160),
                    &expected[160..],
                    "{label} offset multi-page mismatch on {tier:?}"
                );
            }
        }

        // 5. Fallback / defensive handling: unaligned slice_pages, invalid/zero page entry,
        // non-monotonic row pointers (RLE dict order) must all fall back cleanly to exact results.
        let mut st_like = state_on(&w_like, crate::kernel::simd::Tier::detect(), &tas);
        st_like.open().unwrap();
        let unaligned_desc = ColumnDesc {
            slice_pages: pages.as_ptr() as u64 + 1,
            slice_pages_count: 1,
            ..multi_page_desc
        };
        unsafe { st_like.evaluate(&[unaligned_desc], total_rows) }.unwrap();
        assert_eq!(
            values::<u8>(&st_like.outputs()[0], total_rows),
            expected_like.as_slice()
        );

        let zero_page: [[u64; 2]; 1] = [[0, 0]];
        let bad_entry_desc = ColumnDesc {
            slice_pages: zero_page.as_ptr() as u64,
            slice_pages_count: 1,
            ..multi_page_desc
        };
        unsafe { st_like.evaluate(&[bad_entry_desc], total_rows) }.unwrap();
        assert_eq!(
            values::<u8>(&st_like.outputs()[0], total_rows),
            expected_like.as_slice()
        );

        // Non-monotonic pointers (reversed aux) must fall back cleanly and match reversed expectation.
        let mut rev_aux = aux.clone();
        rev_aux.reverse();
        let mut rev_expected = expected_like.clone();
        rev_expected.reverse();
        let rev_desc = ColumnDesc { aux: rev_aux.as_ptr() as u64, ..multi_page_desc };
        unsafe { st_like.evaluate(&[rev_desc], total_rows) }.unwrap();
        assert_eq!(
            values::<u8>(&st_like.outputs()[0], total_rows),
            rev_expected.as_slice()
        );
    }
}
