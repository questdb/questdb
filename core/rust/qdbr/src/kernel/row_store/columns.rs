/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\__,_|\___||___/\__|____/|____/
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

//! Columns to rows and rows to columns.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::errors::{CellError, CellErrors, Failures};
use crate::kernel::expr::input::{self, ColumnDesc};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::services::Services;
use crate::kernel::expr::types::SqlType;
use crate::kernel::expr::vector::{OwnedVector, Sel, Value, Vector};
use crate::kernel::expr::view::View;
use crate::kernel::lists::{renew_all, Excess, Renew};
use crate::kernel::row_store::layout::Field;
#[cfg(doc)]
use crate::kernel::row_store::layout::RowLayout;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use alloc_checked::claim::Claim;
use std::ops::Range;
use std::simd::u64x4;

/// Maximum rows processed per L1-resident chunk when rows are `<= 48` bytes wide (`512 * 40 = 20 KiB`,
/// comfortably inside x86 32-48 KiB L1D).
pub(crate) const L1_CHUNK_ROWS_NARROW: usize = 512;
/// Maximum rows processed per L1-resident chunk when rows are wide (`> 48` bytes) or scattered
/// across memory larger than L2 (`256 * 64 = 16 KiB`).
pub(crate) const L1_CHUNK_ROWS_WIDE: usize = 256;
/// Row-width threshold switching from [`L1_CHUNK_ROWS_NARROW`] to [`L1_CHUNK_ROWS_WIDE`].
const NARROW_ROW_BYTES: usize = 48;
/// Target L1D working-set budget for unchunked single-pass `!is_far` batches (`96 KiB` on AArch64
/// 128 KiB L1D cores; `24 KiB` on x86-64 32-48 KiB L1D cores so 80 KiB 40B-row batches chunk to
/// 512 rows / 20 KiB on x86 while avoiding unnecessary chunking overhead on Apple Silicon).
const L1D_BUDGET_BYTES: usize = if cfg!(target_arch = "aarch64") {
    96 * 1024
} else {
    24 * 1024
};
/// Maximum columns handled in the zero-allocation stack path for multi-column transpose.
pub(crate) const MAX_STACK_COLUMNS: usize = 64;

/// Picks an L1-resident chunk row count so multi-column scatter/gather keeps row cache lines hot
/// in L1D across every column.
#[inline(always)]
pub(crate) fn l1_chunk_rows(stride: usize, is_far: bool) -> usize {
    if is_far || stride > NARROW_ROW_BYTES {
        L1_CHUNK_ROWS_WIDE
    } else {
        L1_CHUNK_ROWS_NARROW
    }
}

/// Picks the chunk row count for `total` rows of estimated byte width `stride`, skipping chunking
/// when `!is_far` and the entire batch fits within [`L1D_BUDGET_BYTES`].
#[inline(always)]
pub(crate) fn l1_chunk_rows_for(total: usize, stride: usize, is_far: bool) -> usize {
    if !is_far && total.saturating_mul(stride.max(8)) <= L1D_BUDGET_BYTES {
        total
    } else {
        l1_chunk_rows(stride, is_far)
    }
}

/// Returns `Some((base, stride))` if `rows` (with `len >= 4`) consists of contiguous addresses
/// `base + i * stride` for a positive fixed `stride <= 1 MiB`. Rejects random/scattered rows in
/// O(1) before running a vectorized `u64x4` check over the slice.
#[inline(always)]
pub(crate) fn contiguous_stride(rows: &[u64]) -> Option<(u64, usize)> {
    let len = rows.len();
    if len < 4 {
        return None;
    }
    let base = rows[0];
    let stride_u64 = rows[1].wrapping_sub(base);
    if stride_u64 == 0 || stride_u64 > (1 << 20) {
        return None;
    }
    let last_expected = base.wrapping_add(((len - 1) as u64).wrapping_mul(stride_u64));
    if rows[len - 1] != last_expected {
        return None;
    }
    let mid = len / 2;
    if rows[mid] != base.wrapping_add((mid as u64).wrapping_mul(stride_u64)) {
        return None;
    }
    let step = u64x4::splat(stride_u64.wrapping_mul(4));
    let mut expected = u64x4::from_array([
        base,
        base.wrapping_add(stride_u64),
        base.wrapping_add(stride_u64.wrapping_mul(2)),
        base.wrapping_add(stride_u64.wrapping_mul(3)),
    ]);
    let (chunks, rest) = rows.as_chunks::<4>();
    let mut diff = u64x4::splat(0);
    for ch in chunks {
        diff |= u64x4::from_array(*ch) ^ expected;
        expected += step;
    }
    if diff != u64x4::splat(0) {
        return None;
    }
    let mut scalar_exp = base.wrapping_add(((chunks.len() * 4) as u64).wrapping_mul(stride_u64));
    for &r in rest {
        if r != scalar_exp {
            return None;
        }
        scalar_exp = scalar_exp.wrapping_add(stride_u64);
    }
    Some((base, stride_u64 as usize))
}

/// One column of the current batch, dense: a value for each row, and the errors of
/// the cells that failed.
pub struct ColumnReader {
    ty: SqlType,
    is_null_only: bool,
    vector: OwnedVector,
    failures: Failures,
}

/// The type of the values of [`ColumnReader::of_nulls`]: a GEOHASH, 0 or NULL.
pub const NULL_FLAG: SqlType = SqlType::geohash(1);

impl Renew for ColumnReader {
    fn renew(&mut self, excess: &mut Excess) {
        self.vector.renew(excess);
        self.failures.renew(excess);
    }
}

impl ColumnReader {
    pub fn new(ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        Ok(Self {
            ty,
            is_null_only: false,
            vector: OwnedVector::new(width, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Reads values of `ty`, keeping compact 64-bit decimals when the column stores them compact.
    pub fn compactable(ty: SqlType, allocator: &QdbAllocator) -> KernelResult<Self> {
        let width = ty
            .vector_width()
            .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
        Ok(Self {
            ty,
            is_null_only: false,
            vector: OwnedVector::compactable(width, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        })
    }

    /// Reads which values are NULL, a [`NULL_FLAG`] for each, of columns of the type `ty`,
    /// whose values vary in size.
    pub fn of_nulls(ty: SqlType, allocator: &QdbAllocator) -> Self {
        Self {
            ty,
            is_null_only: true,
            vector: OwnedVector::new(1, allocator.clone()),
            failures: Failures::new(allocator.clone()),
        }
    }

    /// Reads `rows` rows of the column `column` of a batch, which `desc` describes, a value
    /// for each.
    ///
    /// # Safety
    /// As for [`input::load`], until the next read.
    pub unsafe fn read(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.load(desc, column, rows, tier) }?;
        if self.vector.is_scalar() {
            self.vector.materialize(rows)?;
        }
        Ok(())
    }

    /// Reads a column as [`ColumnReader::read`] does, but one value for all rows of a
    /// constant.
    ///
    /// # Safety
    /// As for [`input::load`], until the next read.
    pub unsafe fn load(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        tier: Tier,
    ) -> KernelResult<()> {
        self.vector.begin();
        self.failures.clear();
        self.failures.begin_root(0)?;
        let mut cx = Cx {
            tier,
            rows,
            sel: Sel::All(rows),
            failures: &mut self.failures,
            ty: self.ty,
            imms: &[],
            services: Services::NONE,
            texts: None,
        };
        // SAFETY: forwarded to the caller, in both arms.
        unsafe {
            match self.is_null_only {
                true => {
                    let out = self.vector.with_room(rows.max(1))?;
                    input::load_nulls(desc, column, &mut cx, out)
                }
                false => input::load(desc, column, &mut cx, &mut self.vector),
            }
        }
    }

    /// Reads a `VARCHAR` [`layout::DICT`](crate::kernel::expr::input::layout::DICT) column with
    /// zero errors in a single pass, populating both dense [`View`]s in `self.vector` and dense
    /// `i32` codes in `codes_out`.
    ///
    /// # Safety
    /// As for [`ColumnReader::read`].
    pub(crate) unsafe fn read_dict_varchar_with_codes(
        &mut self,
        desc: &ColumnDesc,
        column: u32,
        rows: usize,
        codes_out: &mut crate::allocator::AcVec<i32>,
    ) -> KernelResult<(u64, u32)> {
        debug_assert_eq!(self.ty, SqlType::VARCHAR);
        debug_assert!(!self.is_null_only);
        self.vector.begin();
        self.failures.clear();
        self.failures.begin_root(0)?;
        let out = self.vector.with_room(rows.max(1))?;
        // SAFETY: forwarded to the caller.
        unsafe { input::read_dict_varchar_with_codes(desc, column, rows, out, codes_out) }
    }

    pub fn ty(&self) -> SqlType {
        self.ty
    }

    /// Re-targets this reader for a column of type `ty`, reusing its vector and failure buffers.
    pub fn set_type(&mut self, ty: SqlType) -> KernelResult<()> {
        if self.ty != ty || self.is_null_only {
            let width = ty
                .vector_width()
                .ok_or_else(|| KernelError::invalid(format!("no column holds a {ty}")))?;
            self.ty = ty;
            self.is_null_only = false;
            self.vector.reuse(width);
        }
        Ok(())
    }

    /// The values of the last read, one per row.
    pub fn vector(&self) -> &Vector {
        &self.vector
    }

    /// The same, to change in place.
    pub fn values_mut<T: Value>(&mut self) -> KernelResult<&mut [T]> {
        self.vector.own()?;
        // the values of a vector stay when its length does
        self.vector.dense(self.vector.rows())
    }

    /// The bytes of the texts of the last read.
    pub fn text_bytes(&self) -> KernelResult<usize> {
        if !self.ty.is_variable() {
            return Ok(0);
        }
        let texts: &[View] = self.vector.values()?;
        Ok(texts.iter().map(|text| text.size(self.ty)).sum())
    }

    /// The bytes of the reader's memory.
    pub fn size(&self) -> usize {
        self.vector.capacity() + self.vector.allocated()
    }

    /// Whether the values point at texts of the reader, which last until the next read, and not
    /// only at those of the batch.
    pub fn has_own_texts(&self) -> bool {
        self.vector.arena_bytes() > 0
    }

    /// The cells that failed, by row.
    pub fn errors(&self) -> &[CellError] {
        self.failures.records()
    }
}

/// Runs `$body` with `$T` as the plain type of a value of `$width` bytes.
macro_rules! with_value {
    ($width:expr, $T:ident => $body:expr) => {
        match $width {
            1 => {
                type $T = u8;
                $body
            }
            2 => {
                type $T = u16;
                $body
            }
            4 => {
                type $T = u32;
                $body
            }
            8 => {
                type $T = u64;
                $body
            }
            16 => {
                type $T = [u64; 2];
                $body
            }
            32 => {
                type $T = [u64; 4];
                $body
            }
            width => Err($crate::kernel::error::KernelError::invalid(format!(
                "no value is {width} bytes wide"
            ))),
        }
    };
}
pub(crate) use with_value;

/// Prepares a dense output buffer for `rows` values of byte width `width` and returns its base
/// pointer.
pub(crate) fn prepare_dense_ptr(
    vector: &mut OwnedVector,
    width: usize,
    rows: usize,
) -> KernelResult<*mut u8> {
    with_value!(width, T => {
        let slice = vector.dense::<T>(rows)?;
        Ok(slice.as_mut_ptr().cast::<u8>())
    })
}

/// Writes a contiguous slice `values` into rows spaced `stride` bytes apart starting at `dst_base`.
///
/// # Safety
/// `dst_base` has `values.len()` writable `T` slots spaced `stride` bytes apart, disjoint from `values`.
#[inline(always)]
unsafe fn scatter_stride_slice<T: Value>(values: &[T], mut dst_base: *mut u8, stride: usize) {
    if stride == size_of::<T>() {
        // SAFETY: caller guarantees `values.len() * stride` writable non-overlapping bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(
                values.as_ptr().cast::<u8>(),
                dst_base,
                std::mem::size_of_val(values),
            );
        }
        return;
    }
    for &v in values {
        // SAFETY: forwarded to the caller.
        unsafe {
            (dst_base as *mut T).write_unaligned(v);
            dst_base = dst_base.add(stride);
        }
    }
}

/// Reads rows spaced `stride` bytes apart starting at `src_base` into contiguous slice `out`.
///
/// # Safety
/// `src_base` has `out.len()` readable `T` slots spaced `stride` bytes apart, disjoint from `out`.
#[inline(always)]
unsafe fn gather_stride_slice<T: Value>(mut src_base: *const u8, stride: usize, out: &mut [T]) {
    if stride == size_of::<T>() {
        // SAFETY: caller guarantees `out.len() * stride` readable non-overlapping bytes.
        unsafe {
            std::ptr::copy_nonoverlapping(
                src_base,
                out.as_mut_ptr().cast::<u8>(),
                std::mem::size_of_val(out),
            );
        }
        return;
    }
    for dst in out.iter_mut() {
        // SAFETY: forwarded to the caller.
        unsafe {
            *dst = (src_base as *const T).read_unaligned();
            src_base = src_base.add(stride);
        }
    }
}

/// Compact description of one 4x8-byte adjacent column group (`offset`, four column indices).
type Group4x8 = (u32, [u8; 4]);

/// Finds non-overlapping groups of 4 adjacent 8-byte fields (`off, off+8, off+16, off+24`) among
/// `fields` (up to [`MAX_STACK_COLUMNS`]) without heap allocation or stack zero-initialization,
/// returning how many groups were initialized in `groups` and a bitmask of handled column indexes.
#[inline(always)]
fn find_4x8_groups(
    fields: &[Field],
    eligible_mask: u64,
    groups: &mut [std::mem::MaybeUninit<Group4x8>; MAX_STACK_COLUMNS / 4],
) -> (usize, u64) {
    if fields.len() < 4 || eligible_mask.count_ones() < 4 {
        return (0, 0);
    }
    let mut eight_byte = [std::mem::MaybeUninit::<(u32, u8)>::uninit(); MAX_STACK_COLUMNS];
    let mut n = 0usize;
    for (col_idx, field) in fields.iter().enumerate().take(MAX_STACK_COLUMNS) {
        if field.width == 8 && ((eligible_mask >> col_idx) & 1) != 0 {
            let Ok(off) = u32::try_from(field.offset) else {
                continue;
            };
            eight_byte[n].write((off, col_idx as u8));
            n += 1;
        }
    }
    if n < 4 {
        return (0, 0);
    }
    // SAFETY: indices `0..n` were initialized above.
    let eight_byte =
        unsafe { std::slice::from_raw_parts_mut(eight_byte.as_mut_ptr().cast::<(u32, u8)>(), n) };
    // Insertion sort by byte offset: O(n) for already-ordered layouts, zero allocation.
    for i in 1..n {
        let key = eight_byte[i];
        let mut j = i;
        while j > 0 && eight_byte[j - 1].0 > key.0 {
            eight_byte[j] = eight_byte[j - 1];
            j -= 1;
        }
        eight_byte[j] = key;
    }
    // Deduplicate equal offsets in place so duplicate field projections never block adjacent
    // grouping and fall through cleanly to single-column gather.
    let mut u = 0usize;
    for i in 0..n {
        let entry = eight_byte[i];
        if u == 0 || eight_byte[u - 1].0 != entry.0 {
            eight_byte[u] = entry;
            u += 1;
        }
    }
    let uniq = &eight_byte[..u];
    let mut group_count = 0usize;
    let mut handled_mask = 0u64;
    let mut k = 0usize;
    while k + 3 < u {
        let off = uniq[k].0;
        if off.checked_add(24).is_some()
            && uniq[k + 1].0 == off + 8
            && uniq[k + 2].0 == off + 16
            && uniq[k + 3].0 == off + 24
        {
            let cols = [uniq[k].1, uniq[k + 1].1, uniq[k + 2].1, uniq[k + 3].1];
            groups[group_count].write((off, cols));
            group_count += 1;
            for c in cols {
                handled_mask |= 1u64 << c;
            }
            k += 4;
        } else {
            k += 1;
        }
    }
    (group_count, handled_mask)
}

/// Writes value `i` of `vector` as the value `field` of the row `rows[i]`.
///
/// # Safety
/// Each address is that of a row with the layout of `field` that no one else reads
/// or writes.
pub(crate) unsafe fn scatter(vector: &Vector, field: &Field, rows: &[u64]) -> KernelResult<()> {
    /// # Safety
    /// As for [`scatter`].
    unsafe fn each<T: Value>(values: &[T], offset: usize, rows: &[u64]) {
        let n = values.len().min(rows.len());
        // SAFETY: forwarded to the caller.
        unsafe { scatter_scattered_slice(&values[..n], offset, &rows[..n]) };
    }
    with_value!(field.width, T => {
        // SAFETY: forwarded to the caller.
        unsafe { each::<T>(vector.values()?, field.offset, rows) };
        Ok(())
    })
}

/// Reads the value `field` of the rows `chunk` of `rows` into their places in `vector`,
/// which is dense over all of `rows`.
///
/// # Safety
/// Each address is that of a row with the layout of `field` that no one writes.
pub(crate) unsafe fn gather(
    field: &Field,
    rows: &[u64],
    chunk: Range<usize>,
    vector: &mut OwnedVector,
) -> KernelResult<()> {
    with_value!(field.width, T => {
        let values = vector.dense(rows.len())?.get_mut(chunk.clone()).unwrap_or_default();
        let rows = rows.get(chunk).unwrap_or_default();
        let n = values.len().min(rows.len());
        // SAFETY: forwarded to the caller.
        unsafe { gather_scattered_slice::<T>(field.offset, &rows[..n], &mut values[..n]) };
        Ok(())
    })
}

/// Fast single-column gather for non-inline fields (no group search or stride scan overhead).
///
/// # Safety
/// Every address in `rows` has a readable value for `field`.
pub(crate) unsafe fn gather_single_plain(
    field: &Field,
    rows: &[u64],
    stride: usize,
    is_far: bool,
    vector: &mut OwnedVector,
) -> KernelResult<()> {
    with_value!(field.width, T => {
        let values = vector.dense::<T>(rows.len())?;
        if !is_far {
            // SAFETY: forwarded to the caller.
            unsafe { gather_scattered_slice::<T>(field.offset, rows, values) };
        } else {
            let mut first = 0usize;
            while first < rows.len() {
                let end = (first + L1_CHUNK_ROWS_WIDE).min(rows.len());
                let row_chunk = &rows[first..end];
                if stride > 64 {
                    for &row in row_chunk {
                        crate::kernel::prefetch::prefetch_read(row as *const u8);
                        crate::kernel::prefetch::prefetch_read(
                            (row as usize + stride - 8) as *const u8,
                        );
                    }
                } else {
                    for &row in row_chunk {
                        crate::kernel::prefetch::prefetch_read(row as *const u8);
                    }
                }
                // SAFETY: forwarded to the caller.
                unsafe { gather_scattered_slice::<T>(field.offset, row_chunk, &mut values[first..end]) };
                first = end;
            }
        }
        Ok(())
    })
}

/// Four-way unrolled scattered gather loading 4 addresses and 4 values before storing via
/// `[T; 4]` so LLVM always pairs loads (`ldp`) and stores (`stp`) even when `out` originates from
/// a raw pointer slice.
///
/// # Safety
/// Every address in `rows` has a readable `T` at `offset`, and `out.len() == rows.len()`.
#[inline(always)]
unsafe fn gather_scattered_slice<T: Value>(offset: usize, rows: &[u64], out: &mut [T]) {
    let (out_chunks, out_rem) = out.as_chunks_mut::<4>();
    let (row_chunks, row_rem) = rows.as_chunks::<4>();
    for (dst, &[r0, r1, r2, r3]) in out_chunks.iter_mut().zip(row_chunks) {
        // SAFETY: forwarded to the caller.
        unsafe {
            let v0 = ((r0 as usize + offset) as *const T).read_unaligned();
            let v1 = ((r1 as usize + offset) as *const T).read_unaligned();
            let v2 = ((r2 as usize + offset) as *const T).read_unaligned();
            let v3 = ((r3 as usize + offset) as *const T).read_unaligned();
            *dst = [v0, v1, v2, v3];
        }
    }
    for (dst, &row) in out_rem.iter_mut().zip(row_rem) {
        // SAFETY: forwarded to the caller.
        *dst = unsafe { ((row as usize + offset) as *const T).read_unaligned() };
    }
}

/// Four-way unrolled scattered scatter loading 4 values and 4 destination addresses before writing
/// so LLVM always pairs source and address loads cleanly.
///
/// # Safety
/// Every address in `rows` has a writable `T` at `offset`, disjoint from `values` and `rows`, and
/// `values.len() == rows.len()`.
#[inline(always)]
unsafe fn scatter_scattered_slice<T: Value>(values: &[T], offset: usize, rows: &[u64]) {
    let (val_chunks, val_rem) = values.as_chunks::<4>();
    let (row_chunks, row_rem) = rows.as_chunks::<4>();
    for (&[v0, v1, v2, v3], &[r0, r1, r2, r3]) in val_chunks.iter().zip(row_chunks) {
        // SAFETY: forwarded to the caller.
        unsafe {
            ((r0 as usize + offset) as *mut T).write_unaligned(v0);
            ((r1 as usize + offset) as *mut T).write_unaligned(v1);
            ((r2 as usize + offset) as *mut T).write_unaligned(v2);
            ((r3 as usize + offset) as *mut T).write_unaligned(v3);
        }
    }
    for (&val, &row) in val_rem.iter().zip(row_rem) {
        // SAFETY: forwarded to the caller.
        unsafe { ((row as usize + offset) as *mut T).write_unaligned(val) };
    }
}

struct GatherMultiTask<'a> {
    fields: &'a [Field],
    rows: &'a [u64],
    out_ptrs: &'a [*mut u8],
    groups: &'a [Group4x8],
    group_mask: u64,
    whole_contig: Option<(u64, usize)>,
    chunk_rows: usize,
    row_stride_hint: usize,
    is_far: bool,
}

impl SimdTask for GatherMultiTask<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            fields,
            rows,
            out_ptrs,
            groups,
            group_mask,
            whole_contig,
            chunk_rows,
            row_stride_hint,
            is_far,
        } = self;
        let total = rows.len();
        let mut first = 0usize;
        while first < total {
            let end = (first + chunk_rows).min(total);
            let row_chunk = &rows[first..end];
            let count = row_chunk.len();
            if let Some((base0, stride)) = whole_contig {
                let base = base0.wrapping_add((first as u64).wrapping_mul(stride as u64));
                let mut handled = 0u64;
                if S::HAS_WIDE_GATHER_4X8 && count >= 4 && !groups.is_empty() {
                    handled = group_mask;
                    for &(off, [c0, c1, c2, c3]) in groups {
                        // SAFETY: `first + count <= total`, all columns disjoint from `rows`.
                        unsafe {
                            simd.gather_4x8_stride(
                                (base as usize + off as usize) as *const u8,
                                stride,
                                [
                                    (out_ptrs[c0 as usize] as *mut u64).add(first),
                                    (out_ptrs[c1 as usize] as *mut u64).add(first),
                                    (out_ptrs[c2 as usize] as *mut u64).add(first),
                                    (out_ptrs[c3 as usize] as *mut u64).add(first),
                                ],
                                count,
                            );
                        }
                    }
                }
                for (col_idx, (&field, &out_ptr)) in fields.iter().zip(out_ptrs).enumerate() {
                    if col_idx < 64 && ((handled >> col_idx) & 1) != 0 {
                        continue;
                    }
                    with_value!(field.width, T => {
                        // SAFETY: `first + count <= total` and rows are readable.
                        unsafe {
                            let out = std::slice::from_raw_parts_mut(
                                (out_ptr as *mut T).add(first),
                                count,
                            );
                            gather_stride_slice::<T>(
                                (base as usize + field.offset) as *const u8,
                                stride,
                                out,
                            );
                        }
                        Ok::<(), KernelError>(())
                    })?;
                }
            } else {
                if is_far {
                    if row_stride_hint > 64 {
                        for &row in row_chunk {
                            crate::kernel::prefetch::prefetch_read(row as *const u8);
                            crate::kernel::prefetch::prefetch_read(
                                (row as usize + row_stride_hint - 8) as *const u8,
                            );
                        }
                    } else {
                        for &row in row_chunk {
                            crate::kernel::prefetch::prefetch_read(row as *const u8);
                        }
                    }
                }
                let mut handled = 0u64;
                if S::HAS_WIDE_GATHER_4X8 && count >= 4 && !groups.is_empty() {
                    handled = group_mask;
                    for &(off, [c0, c1, c2, c3]) in groups {
                        // SAFETY: `first + count <= total`, all columns disjoint from `rows`.
                        unsafe {
                            simd.gather_4x8_rows(
                                row_chunk,
                                off as usize,
                                [
                                    (out_ptrs[c0 as usize] as *mut u64).add(first),
                                    (out_ptrs[c1 as usize] as *mut u64).add(first),
                                    (out_ptrs[c2 as usize] as *mut u64).add(first),
                                    (out_ptrs[c3 as usize] as *mut u64).add(first),
                                ],
                            );
                        }
                    }
                }
                for (col_idx, (&field, &out_ptr)) in fields.iter().zip(out_ptrs).enumerate() {
                    if col_idx < 64 && ((handled >> col_idx) & 1) != 0 {
                        continue;
                    }
                    with_value!(field.width, T => {
                        // SAFETY: `first + count <= total` and rows are readable.
                        unsafe {
                            let out = std::slice::from_raw_parts_mut(
                                (out_ptr as *mut T).add(first),
                                count,
                            );
                            gather_scattered_slice::<T>(field.offset, row_chunk, out);
                        }
                        Ok::<(), KernelError>(())
                    })?;
                }
            }
            first = end;
        }
        Ok(())
    }
}

/// Gathers `rows` across multiple `fields` into pre-allocated dense output column base pointers
/// `out_ptrs`. Uses wide SIMD 4x4 8-byte matrix transposition on AVX2/AVX-512 and L1-sized
/// chunking whenever `is_far` or the row working set exceeds [`L1D_BUDGET_BYTES`].
///
/// # Safety
/// `fields.len() == out_ptrs.len() <= MAX_STACK_COLUMNS`. Every row address in `rows` has readable
/// storage for every field in `fields`, and each `out_ptrs[c]` has `rows.len() * fields[c].width`
/// writable bytes non-overlapping with `rows`.
pub(crate) unsafe fn gather_columns_multi(
    tier: Tier,
    fields: &[Field],
    rows: &[u64],
    out_ptrs: &[*mut u8],
    row_stride_hint: usize,
    is_far: bool,
) -> KernelResult<()> {
    debug_assert_eq!(fields.len(), out_ptrs.len());
    let total = rows.len();
    if total == 0 || fields.is_empty() {
        return Ok(());
    }
    if !tier.has_wide_gather_4x8() {
        // On 128-bit NEON / SSE2 / Scalar, writing one dense output column stream at a time
        // avoids 4-stream store contention and beats 128-bit 4x8 transposed gather.
        let chunk_rows = if fields.len() > 1 {
            l1_chunk_rows_for(total, row_stride_hint, is_far)
        } else if is_far {
            L1_CHUNK_ROWS_WIDE
        } else {
            total
        };
        if chunk_rows >= total && !is_far {
            for (&field, &out_ptr) in fields.iter().zip(out_ptrs) {
                with_value!(field.width, T => {
                    // SAFETY: `out_ptr` holds `total` writable `T`s disjoint from `rows`.
                    unsafe {
                        let out = std::slice::from_raw_parts_mut(out_ptr as *mut T, total);
                        gather_scattered_slice::<T>(field.offset, rows, out);
                    }
                    Ok::<(), KernelError>(())
                })?;
            }
            return Ok(());
        }
        let mut first = 0usize;
        while first < total {
            let end = (first + chunk_rows).min(total);
            let row_chunk = &rows[first..end];
            let count = row_chunk.len();
            if is_far {
                if row_stride_hint > 64 {
                    for &row in row_chunk {
                        crate::kernel::prefetch::prefetch_read(row as *const u8);
                        crate::kernel::prefetch::prefetch_read(
                            (row as usize + row_stride_hint - 8) as *const u8,
                        );
                    }
                } else {
                    for &row in row_chunk {
                        crate::kernel::prefetch::prefetch_read(row as *const u8);
                    }
                }
            }
            for (&field, &out_ptr) in fields.iter().zip(out_ptrs) {
                with_value!(field.width, T => {
                    // SAFETY: `first + count <= total` and rows are readable.
                    unsafe {
                        let out =
                            std::slice::from_raw_parts_mut((out_ptr as *mut T).add(first), count);
                        gather_scattered_slice::<T>(field.offset, row_chunk, out);
                    }
                    Ok::<(), KernelError>(())
                })?;
            }
            first = end;
        }
        return Ok(());
    }
    let eligible = if fields.len() == 64 {
        u64::MAX
    } else {
        (1u64 << fields.len()) - 1
    };
    let mut groups = [std::mem::MaybeUninit::<Group4x8>::uninit(); MAX_STACK_COLUMNS / 4];
    let (group_count, group_mask) = find_4x8_groups(fields, eligible, &mut groups);
    // SAFETY: `find_4x8_groups` initialized `0..group_count`.
    let groups_init =
        unsafe { std::slice::from_raw_parts(groups.as_ptr().cast::<Group4x8>(), group_count) };
    let remaining_cols = fields.len() - group_count * 4;
    // Only scan `rows` for contiguous stride when >= 4 non-4x8B columns will amortize the check;
    // 4x8B groups already run at full SIMD speed directly via `gather_4x8_rows`.
    let whole_contig = if remaining_cols >= 4 {
        contiguous_stride(rows)
    } else {
        None
    };
    let chunk_rows = if fields.len() > 1 {
        l1_chunk_rows_for(
            total,
            whole_contig.map_or(row_stride_hint, |(_, s)| s),
            is_far && whole_contig.is_none(),
        )
    } else if is_far {
        L1_CHUNK_ROWS_WIDE
    } else {
        total
    };
    dispatch(
        tier,
        GatherMultiTask {
            fields,
            rows,
            out_ptrs,
            groups: groups_init,
            group_mask,
            whole_contig,
            chunk_rows,
            row_stride_hint,
            is_far,
        },
    )
}

/// Gathers one chunk of `rows` across multiple `fields` into pre-allocated dense output column
/// pointers `out_ptrs`.
///
/// # Safety
/// As for [`gather_columns_multi`].
#[cfg(test)]
pub(crate) unsafe fn gather_columns_chunk(
    tier: Tier,
    fields: &[Field],
    rows: &[u64],
    out_ptrs: &[*mut u8],
) -> KernelResult<()> {
    let max_end = fields.iter().map(|f| f.offset + f.width).max().unwrap_or(8);
    // SAFETY: forwarded to the caller.
    unsafe { gather_columns_multi(tier, fields, rows, out_ptrs, max_end, false) }
}

/// Scatters multiple columns (`fields` / `vectors`) into `rows` in L1-resident chunks (256-512
/// rows), using SIMD 4x4 8-byte matrix transposition for adjacent 8-byte columns on both
/// contiguous and scattered rows.
///
/// # Safety
/// `fields.len() == vectors.len()`. Every row address in `rows` has writable storage for every
/// field in `fields`, non-overlapping with `vectors`.
pub unsafe fn scatter_columns(
    tier: Tier,
    fields: &[Field],
    vectors: &[&Vector],
    rows: &[u64],
) -> KernelResult<()> {
    if fields.len() != vectors.len() {
        return Err(KernelError::invalid(
            "scatter_columns field and vector counts differ",
        ));
    }
    let total = rows.len();
    if total == 0 || fields.is_empty() {
        return Ok(());
    }
    if fields.len() > MAX_STACK_COLUMNS {
        for (&field, &vector) in fields.iter().zip(vectors) {
            // SAFETY: forwarded to the caller.
            unsafe { scatter(vector, &field, rows) }?;
        }
        return Ok(());
    }
    // Extract dense source pointers and verify widths up front; scalar/short vectors fall back to
    // single-column scatter safely.
    let mut src_ptrs = [std::mem::MaybeUninit::<*const u8>::uninit(); MAX_STACK_COLUMNS];
    let mut dense_mask = 0u64;
    let mut max_end = 0usize;
    for (col_idx, (&field, &vector)) in fields.iter().zip(vectors).enumerate() {
        max_end = max_end.max(field.offset + field.width);
        let len = with_value!(field.width, T => {
            let vals: &[T] = vector.values()?;
            src_ptrs[col_idx].write(vals.as_ptr().cast::<u8>());
            Ok::<usize, KernelError>(vals.len())
        })?;
        if len >= total {
            dense_mask |= 1u64 << col_idx;
        } else {
            // SAFETY: forwarded to the caller.
            unsafe { scatter(vector, &field, rows) }?;
        }
    }
    if dense_mask == 0 {
        return Ok(());
    }
    // SAFETY: indices `0..fields.len()` were initialized above and every active bit in `dense_mask`
    // has a readable aligned `src_ptrs[i]` covering `total * fields[i].width` bytes.
    unsafe {
        let ptrs_init =
            std::slice::from_raw_parts(src_ptrs.as_ptr().cast::<*const u8>(), fields.len());
        scatter_raw_columns(tier, fields, ptrs_init, dense_mask, max_end, rows)
    }
}

struct ScatterMultiTask<'a> {
    fields: &'a [Field],
    src_ptrs: &'a [*const u8],
    dense_mask: u64,
    rows: &'a [u64],
    groups: &'a [Group4x8],
    group_mask: u64,
    whole_contig: Option<(u64, usize)>,
    chunk_rows: usize,
}

impl SimdTask for ScatterMultiTask<'_> {
    type Output = KernelResult<()>;

    #[inline(always)]
    fn run<S: Simd>(self, simd: S) -> KernelResult<()> {
        let Self {
            fields,
            src_ptrs,
            dense_mask,
            rows,
            groups,
            group_mask,
            whole_contig,
            chunk_rows,
        } = self;
        let total = rows.len();
        let mut first = 0usize;
        while first < total {
            let end = (first + chunk_rows).min(total);
            let row_chunk = &rows[first..end];
            let count = row_chunk.len();
            if let Some((base0, stride)) = whole_contig {
                let base = base0.wrapping_add((first as u64).wrapping_mul(stride as u64));
                let mut handled = 0u64;
                if count >= 4 && !groups.is_empty() {
                    handled = group_mask;
                    for &(off, [c0, c1, c2, c3]) in groups {
                        // SAFETY: `first + count <= total <= dense len`.
                        unsafe {
                            simd.scatter_4x8_stride(
                                [
                                    (src_ptrs[c0 as usize] as *const u64).add(first),
                                    (src_ptrs[c1 as usize] as *const u64).add(first),
                                    (src_ptrs[c2 as usize] as *const u64).add(first),
                                    (src_ptrs[c3 as usize] as *const u64).add(first),
                                ],
                                (base as usize + off as usize) as *mut u8,
                                stride,
                                count,
                            );
                        }
                    }
                }
                for (col_idx, &field) in fields.iter().enumerate() {
                    let bit = 1u64 << col_idx;
                    if (dense_mask & bit) == 0 || (handled & bit) != 0 {
                        continue;
                    }
                    with_value!(field.width, T => {
                        // SAFETY: `first + count <= total <= dense len`.
                        unsafe {
                            let vals = std::slice::from_raw_parts(
                                (src_ptrs[col_idx] as *const T).add(first),
                                count,
                            );
                            scatter_stride_slice::<T>(
                                vals,
                                (base as usize + field.offset) as *mut u8,
                                stride,
                            );
                        }
                        Ok::<(), KernelError>(())
                    })?;
                }
            } else {
                let mut handled = 0u64;
                if count >= 4 && !groups.is_empty() {
                    handled = group_mask;
                    for &(off, [c0, c1, c2, c3]) in groups {
                        // SAFETY: `first + count <= total <= dense len`.
                        unsafe {
                            simd.scatter_4x8_rows(
                                [
                                    (src_ptrs[c0 as usize] as *const u64).add(first),
                                    (src_ptrs[c1 as usize] as *const u64).add(first),
                                    (src_ptrs[c2 as usize] as *const u64).add(first),
                                    (src_ptrs[c3 as usize] as *const u64).add(first),
                                ],
                                row_chunk,
                                off as usize,
                            );
                        }
                    }
                }
                for (col_idx, &field) in fields.iter().enumerate() {
                    let bit = 1u64 << col_idx;
                    if (dense_mask & bit) == 0 || (handled & bit) != 0 {
                        continue;
                    }
                    with_value!(field.width, T => {
                        // SAFETY: `first + count <= total <= dense len`.
                        unsafe {
                            let vals = std::slice::from_raw_parts(
                                (src_ptrs[col_idx] as *const T).add(first),
                                count,
                            );
                            scatter_scattered_slice::<T>(vals, field.offset, row_chunk);
                        }
                        Ok::<(), KernelError>(())
                    })?;
                }
            }
            first = end;
        }
        Ok(())
    }
}

/// Scatters dense fixed-width column buffers (`src_ptrs`, active bits marked in `dense_mask`) into
/// `rows` in L1-resident chunks (256-512 rows) inside a single SIMD dispatch, using 4x4 8-byte
/// matrix transposition on both contiguous and scattered rows.
///
/// # Safety
/// `fields.len() == src_ptrs.len() <= MAX_STACK_COLUMNS`. For every column `i` with
/// `(dense_mask >> i) & 1 != 0`, `src_ptrs[i]` is aligned to `fields[i].width.min(8)` and holds
/// at least `rows.len() * fields[i].width` readable bytes, disjoint from every writable row slot
/// in `rows`.
pub(crate) unsafe fn scatter_raw_columns(
    tier: Tier,
    fields: &[Field],
    src_ptrs: &[*const u8],
    dense_mask: u64,
    max_end: usize,
    rows: &[u64],
) -> KernelResult<()> {
    let total = rows.len();
    if total == 0 || dense_mask == 0 || fields.is_empty() {
        return Ok(());
    }
    let mut groups = [std::mem::MaybeUninit::<Group4x8>::uninit(); MAX_STACK_COLUMNS / 4];
    let (group_count, group_mask) = find_4x8_groups(fields, dense_mask, &mut groups);
    // SAFETY: `find_4x8_groups` initialized `0..group_count`.
    let groups_init =
        unsafe { std::slice::from_raw_parts(groups.as_ptr().cast::<Group4x8>(), group_count) };
    let remaining_cols = dense_mask.count_ones() as usize - group_count * 4;
    let whole_contig = if remaining_cols >= 4 {
        contiguous_stride(rows)
    } else {
        None
    };
    let chunk_rows = l1_chunk_rows_for(total, whole_contig.map_or(max_end, |(_, s)| s), false);
    dispatch(
        tier,
        ScatterMultiTask {
            fields,
            src_ptrs,
            dense_mask,
            rows,
            groups: groups_init,
            group_mask,
            whole_contig,
            chunk_rows,
        },
    )
}

/// The error of a value of a row.
#[derive(Copy, Clone, Debug)]
pub struct Failed {
    /// The address of the row.
    pub row: u64,
    /// The index of the value in the [`RowLayout`].
    pub field: u32,
    /// The error, whose data lasts as long as the rows.
    pub error: CellError,
}

impl Claim for Failed {}

/// The values of a table's rows that failed. Most tables have none. Where all of a column do, they
/// do for one reason, so neighbours with the same error share it.
pub struct FailedCells {
    cells: AcVec<FailedCell>,
    errors: AcVec<CellError>,
}

/// A [`Failed`] with the place of its error.
#[derive(Copy, Clone)]
struct FailedCell {
    row: u64,
    field: u32,
    error: u32,
}

impl Claim for FailedCell {}

impl Renew for FailedCells {
    fn renew(&mut self, excess: &mut Excess) {
        let Self { cells, errors } = self;
        renew_all(&mut [cells, errors], excess);
    }
}

impl FailedCells {
    pub fn new(allocator: &QdbAllocator) -> Self {
        Self {
            cells: AcVec::new_in(allocator.clone()),
            errors: AcVec::new_in(allocator.clone()),
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.cells.allocator()
    }

    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    pub fn clear(&mut self) {
        self.cells.clear();
        self.errors.clear();
    }

    pub fn push(&mut self, cell: Failed) -> KernelResult<()> {
        let Failed { row, field, error } = cell;
        if self.errors.last() != Some(&error) {
            self.errors.push(error)?;
        }
        let error = self.errors.len() as u32 - 1;
        Ok(self.cells.push(FailedCell { row, field, error })?)
    }

    /// Copies `error` into `errors` and records `(row, field)` in `self`.
    ///
    /// # Safety
    /// The data of `error` is readable.
    #[cold]
    pub unsafe fn keep(
        &mut self,
        errors: &mut CellErrors,
        row: u64,
        field: u32,
        error: CellError,
    ) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        let error = unsafe { keep_error(errors, error) }?;
        self.push(Failed { row, field, error })
    }

    pub fn append(&mut self, other: &Self) -> KernelResult<()> {
        let first = self.errors.len() as u32;
        self.errors.extend(other.errors.iter().copied())?;
        let cells = other.cells.iter();
        Ok(self
            .cells
            .extend(cells.map(|cell| FailedCell { error: first + cell.error, ..*cell }))?)
    }

    pub fn errors_mut(&mut self) -> impl Iterator<Item = &mut CellError> {
        self.errors.iter_mut()
    }

    /// Orders the cells, after the last of them and before [`FailedCells::find`].
    pub fn sort(&mut self) {
        self.cells
            .sort_unstable_by_key(|cell| (cell.row, cell.field));
    }

    /// Gives each row between `from` and `to` the address `place` tells, which lies between
    /// them too, or behind them and before the next row with a cell. The cells are sorted,
    /// and stay so.
    pub fn move_rows(&mut self, from: u64, to: u64, place: impl Fn(u64) -> u64) {
        let first = self.cells.partition_point(|cell| cell.row < from);
        let end = self.cells.partition_point(|cell| cell.row < to);
        let moved = self.cells.get_mut(first..end).unwrap_or_default();
        moved.iter_mut().for_each(|cell| cell.row = place(cell.row));
        moved.sort_unstable_by_key(|cell| (cell.row, cell.field));
    }

    /// Gives each row the number or the address that `place` tells, in any order, and drops
    /// the cells of a row without one.
    pub fn renumber(&mut self, place: impl Fn(u64) -> Option<u64>) -> KernelResult<()> {
        // the errors of the cells that go take their memory along
        let mut kept = Self::new(self.allocator());
        for cell in self.iter() {
            if let Some(row) = place(cell.row) {
                kept.push(Failed { row, ..cell })?;
            }
        }
        *self = kept;
        Ok(())
    }

    /// The cells of `rows`, each of which has an address, which they then go by, and the name
    /// that they go by here. The cells are sorted.
    pub fn renamed(&self, rows: impl Iterator<Item = (u64, u64)>) -> KernelResult<Self> {
        let mut cells = Self::new(self.allocator());
        for (row, name) in rows {
            for cell in self.of_row(name) {
                cells.push(Failed { row, ..cell })?;
            }
        }
        Ok(cells)
    }

    /// The error of the value `field` of the row at `row`.
    pub fn find(&self, row: u64, field: u32) -> Option<&CellError> {
        let at = self
            .cells
            .binary_search_by_key(&(row, field), |cell| (cell.row, cell.field));
        self.errors.get(self.cells.get(at.ok()?)?.error as usize)
    }

    /// The failed values of the row at `row`.
    pub fn of_row(&self, row: u64) -> impl Iterator<Item = Failed> + '_ {
        let from = self.cells.partition_point(|cell| cell.row < row);
        let cells = self.cells.get(from..).unwrap_or_default().iter();
        self.failed(cells.take_while(move |cell| cell.row == row))
    }

    /// The failed values of the rows `rows`, in their order.
    pub fn of_rows(&self, rows: Range<u64>) -> impl Iterator<Item = Failed> + '_ {
        let from = self.cells.partition_point(|cell| cell.row < rows.start);
        let to = self.cells.partition_point(|cell| cell.row < rows.end);
        self.failed(self.cells.get(from..to).unwrap_or_default().iter())
    }

    /// All failed values, in the order in which they came.
    pub fn iter(&self) -> impl Iterator<Item = Failed> + '_ {
        self.failed(self.cells.iter())
    }

    fn failed<'a>(
        &'a self,
        cells: impl Iterator<Item = &'a FailedCell> + 'a,
    ) -> impl Iterator<Item = Failed> + 'a {
        cells.map(|&FailedCell { row, field, error }| Failed {
            row,
            field,
            error: self.errors[error as usize],
        })
    }
}

/// Copies `error` into `errors` and returns the copy whose data lasts as long as `errors` lives.
///
/// # Safety
/// The data of `error` is readable.
#[cold]
pub unsafe fn keep_error(errors: &mut CellErrors, error: CellError) -> KernelResult<CellError> {
    // SAFETY: forwarded to the caller.
    unsafe { errors.push(error) }?;
    Ok(errors.records().last().copied().unwrap_or(error))
}

impl ColumnReader {
    /// Copies the texts of the column into `arena`, where they outlast the batch.
    ///
    /// # Safety
    /// The batch of the last read is still there.
    pub unsafe fn keep_texts(&mut self, arena: &mut Arena) -> KernelResult<()> {
        // SAFETY: forwarded to the caller.
        unsafe { self.replace_texts(|_| View::NULL, arena) }.map(|_| ())
    }

    /// Copies the texts of the column over those that `old` tells for its rows, and into
    /// `arena` where they do not fit. Returns the bytes of the old ones that this leaves unused.
    ///
    /// # Safety
    /// The batch of the last read is still there. The old texts lie in `arena`, and nothing
    /// else points at them.
    pub unsafe fn replace_texts(
        &mut self,
        old: impl Fn(usize) -> View,
        arena: &mut Arena,
    ) -> KernelResult<usize> {
        let rows = self.vector.rows();
        self.vector.own()?;
        let (views, _) = self.vector.views(rows)?;
        let mut garbage = 0;
        for (row, view) in views.iter_mut().enumerate() {
            let old = old(row);
            // SAFETY: forwarded to the caller.
            *view = unsafe { view.copy_over(self.ty, old, arena) }?;
            garbage += view.garbage_over(self.ty, old);
        }
        Ok(garbage)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::errors::CellError;
    use crate::kernel::row_store::layout::RowLayout;
    use crate::kernel::row_store::RowBatch;
    use crate::kernel::simd::Isa;
    use rand::rngs::StdRng;
    use rand::{RngExt, SeedableRng};

    #[test]
    fn contiguous_stride_detects_uniform_and_rejects_breaks() {
        assert_eq!(contiguous_stride(&[]), None);
        assert_eq!(contiguous_stride(&[100]), None);
        assert_eq!(contiguous_stride(&[100, 140, 180]), None);
        let ok: Vec<u64> = (0..17).map(|i| 0x1000 + i * 40).collect();
        assert_eq!(contiguous_stride(&ok), Some((0x1000, 40)));
        // Break at every single position must return None.
        for bad in 0..ok.len() {
            let mut broken = ok.clone();
            broken[bad] += 8;
            assert_eq!(contiguous_stride(&broken), None, "break at {bad}");
        }
        // Zero stride rejected.
        assert_eq!(contiguous_stride(&[0x1000; 8]), None);
    }

    #[test]
    fn scatter_and_gather_all_widths_and_4x8_transpose_across_tiers() {
        let tas = TestAllocatorState::new().with_memory_tracker();
        let alloc = tas.allocator();
        let mut rng = StdRng::seed_from_u64(0x5B_F5);

        // Layout with 4 adjacent 8-byte columns (to exercise 4x4 transpose), plus 1, 2, 4, 16, 32B
        // columns and a VARCHAR variable column.
        let types = [
            SqlType::LONG,
            SqlType::DOUBLE,
            SqlType::TIMESTAMP_MICRO,
            SqlType::LONG,
            SqlType::BYTE,
            SqlType::SHORT,
            SqlType::INT,
            SqlType::UUID,
            SqlType::LONG256,
            SqlType::VARCHAR,
        ];
        let layout = RowLayout::new(0, types.iter().map(|&t| (t, None)), &alloc).unwrap();
        let stride = layout.stride();

        for count in [0usize, 1, 3, 4, 7, 8, 255, 256, 257, 2048] {
            let mut src_vecs: Vec<OwnedVector> = types
                .iter()
                .map(|&ty| OwnedVector::new(ty.vector_width().unwrap(), alloc.clone()))
                .collect();
            for (c, &ty) in types.iter().enumerate() {
                match ty.vector_width().unwrap() {
                    1 => {
                        let s = src_vecs[c].dense::<u8>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    }
                    2 => {
                        let s = src_vecs[c].dense::<u16>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    }
                    4 => {
                        let s = src_vecs[c].dense::<u32>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    }
                    8 => {
                        let s = src_vecs[c].dense::<u64>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    }
                    16 => {
                        let s = src_vecs[c].dense::<[u64; 2]>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = [rng.random(), rng.random()];
                        }
                    }
                    32 => {
                        let s = src_vecs[c].dense::<[u64; 4]>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = [rng.random(), rng.random(), rng.random(), rng.random()];
                        }
                    }
                    _ => unreachable!(),
                }
            }

            let mut row_mem = vec![0u8; count.max(1) * stride + 128];
            let base = row_mem.as_mut_ptr() as u64;
            let contig_rows: Vec<u64> = (0..count).map(|i| base + (i * stride) as u64).collect();
            // Scattered permutation with a block jump halfway to test mixed-stride chunks.
            let mut scattered_rows = contig_rows.clone();
            if count > 5 {
                scattered_rows.swap(0, count - 1);
                scattered_rows.swap(2, count / 2);
            }

            let fields: Vec<Field> = layout.fields().to_vec();
            let vec_refs: Vec<&Vector> = src_vecs.iter().map(|v| &**v).collect();

            for &isa in Isa::ALL {
                if !isa.is_supported() {
                    continue;
                }
                let tier = Tier::new(isa).unwrap();
                for rows in [&contig_rows, &scattered_rows] {
                    row_mem.fill(0xCD);
                    // SAFETY: `rows` point into `row_mem`, disjoint from `src_vecs`.
                    unsafe { scatter_columns(tier, &fields, &vec_refs, rows) }.unwrap();

                    // Gather in reversed + duplicate column order to test offset sorting and dupes.
                    let mut perm_fields = fields.clone();
                    perm_fields.reverse();
                    perm_fields.push(fields[0]);
                    let mut out_vecs: Vec<OwnedVector> = perm_fields
                        .iter()
                        .map(|f| OwnedVector::new(f.width, alloc.clone()))
                        .collect();
                    let mut out_ptrs: Vec<*mut u8> = perm_fields
                        .iter()
                        .zip(out_vecs.iter_mut())
                        .map(|(f, v)| prepare_dense_ptr(v, f.width, count).unwrap())
                        .collect();
                    // SAFETY: `rows` are readable and `out_ptrs` are freshly allocated dense buffers.
                    unsafe { gather_columns_chunk(tier, &perm_fields, rows, &out_ptrs) }.unwrap();

                    for (out_idx, out_vec) in out_vecs.iter().enumerate() {
                        let orig_idx = if out_idx == fields.len() {
                            0
                        } else {
                            fields.len() - 1 - out_idx
                        };
                        assert_eq!(
                            out_vec.bytes(),
                            src_vecs[orig_idx].bytes(),
                            "mismatch isa={} count={count} col={orig_idx}",
                            isa.name()
                        );
                    }
                    let _ = &mut out_ptrs;
                }
            }
        }

        // Exercise `4x8_rows` path (remaining_cols < 4) at both offset == 0 (5xLONG) and
        // non-zero offset (BYTE + 4xLONG, where 8-byte alignment shifts the 4x8B group to offset 8)
        // across all supported SIMD tiers on both contiguous and scattered row pointers.
        for layout_types in [
            [
                SqlType::LONG,
                SqlType::LONG,
                SqlType::LONG,
                SqlType::LONG,
                SqlType::LONG,
            ]
            .as_slice(),
            [
                SqlType::BYTE,
                SqlType::LONG,
                SqlType::LONG,
                SqlType::LONG,
                SqlType::LONG,
            ]
            .as_slice(),
        ] {
            let layout5 =
                RowLayout::new(0, layout_types.iter().map(|&t| (t, None)), &alloc).unwrap();
            let stride5 = layout5.stride();
            let fields5: Vec<Field> = layout5.fields().to_vec();
            for count in [0usize, 1, 3, 4, 7, 8, 9, 513] {
                let mut src5: Vec<OwnedVector> = layout_types
                    .iter()
                    .map(|&ty| OwnedVector::new(ty.vector_width().unwrap(), alloc.clone()))
                    .collect();
                for (c, &ty) in layout_types.iter().enumerate() {
                    if ty.vector_width().unwrap() == 1 {
                        let s = src5[c].dense::<u8>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    } else {
                        let s = src5[c].dense::<u64>(count).unwrap();
                        for x in s.iter_mut() {
                            *x = rng.random();
                        }
                    }
                }
                let mut row_mem5 = vec![0u8; count.max(1) * stride5 + 64];
                let base5 = row_mem5.as_mut_ptr() as u64;
                let contig5: Vec<u64> = (0..count).map(|i| base5 + (i * stride5) as u64).collect();
                let mut scatt5 = contig5.clone();
                if count > 4 {
                    scatt5.swap(0, count - 1);
                    scatt5.swap(1, count / 2);
                }
                let refs5: Vec<&Vector> = src5.iter().map(|v| &**v).collect();
                for &isa in Isa::ALL {
                    if !isa.is_supported() {
                        continue;
                    }
                    let tier = Tier::new(isa).unwrap();
                    for rows in [&contig5, &scatt5] {
                        row_mem5.fill(0xAB);
                        // SAFETY: `rows` point into `row_mem5`, disjoint from `src5`.
                        unsafe { scatter_columns(tier, &fields5, &refs5, rows) }.unwrap();
                        let mut outs5: Vec<OwnedVector> = fields5
                            .iter()
                            .map(|f| OwnedVector::new(f.width, alloc.clone()))
                            .collect();
                        let out_ptrs5: Vec<*mut u8> = fields5
                            .iter()
                            .zip(outs5.iter_mut())
                            .map(|(f, v)| prepare_dense_ptr(v, f.width, count).unwrap())
                            .collect();
                        // SAFETY: `rows` are readable and `out_ptrs5` are freshly allocated.
                        unsafe { gather_columns_chunk(tier, &fields5, rows, &out_ptrs5) }.unwrap();
                        for c in 0..fields5.len() {
                            assert_eq!(
                                outs5[c].bytes(),
                                src5[c].bytes(),
                                "4x8_rows mismatch isa={} count={count} col={c}",
                                isa.name()
                            );
                        }
                    }
                }
            }
        }

        // Verify direct 4x8 SIMD transpose primitives (`gather_4x8_stride`, `scatter_4x8_stride`,
        // `gather_4x8_rows`, `scatter_4x8_rows`) on 1-byte-unaligned row addresses across all
        // supported tiers (including NEON).
        {
            struct Direct4x8TestTask {
                src: [*const u64; 4],
                dst_stride: [*mut u64; 4],
                dst_rows: [*mut u64; 4],
                row_base: *mut u8,
                rows: *const u64,
                stride: usize,
                offset: usize,
                count: usize,
            }
            impl SimdTask for Direct4x8TestTask {
                type Output = ();

                #[inline(always)]
                fn run<S: Simd>(self, simd: S) {
                    // SAFETY: test allocates disjoint buffers with sufficient room.
                    unsafe {
                        let rows = std::slice::from_raw_parts(self.rows, self.count);
                        simd.scatter_4x8_stride(
                            self.src,
                            self.row_base.add(self.offset),
                            self.stride,
                            self.count,
                        );
                        simd.gather_4x8_stride(
                            self.row_base.add(self.offset),
                            self.stride,
                            self.dst_stride,
                            self.count,
                        );
                        simd.scatter_4x8_rows(self.src, rows, self.offset);
                        simd.gather_4x8_rows(rows, self.offset, self.dst_rows);
                    }
                }
            }

            let stride = 41usize; // intentionally odd stride for 1-byte misalignment
            for offset in [0usize, 5] {
                for count in [0usize, 1, 3, 4, 7, 8, 9, 19] {
                    let src_cols: [Vec<u64>; 4] = std::array::from_fn(|c| {
                        (0..count)
                            .map(|r| {
                                ((c as u64 + 1) << 40)
                                    ^ (r as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
                            })
                            .collect()
                    });
                    let mut raw_mem = vec![0u8; count.max(1) * stride + offset + 64];
                    // Intentionally shift base by +1 byte to prove 1-byte alignment safety.
                    let unaligned_base = raw_mem.as_mut_ptr().wrapping_add(1);
                    let mut row_addrs: Vec<u64> = (0..count)
                        .map(|i| unaligned_base as u64 + (i * stride) as u64)
                        .collect();
                    if count > 4 {
                        row_addrs.swap(0, count - 1);
                    }
                    for &isa in Isa::ALL {
                        if !isa.is_supported() {
                            continue;
                        }
                        let tier = Tier::new(isa).unwrap();
                        let mut out_stride: [Vec<u64>; 4] = std::array::from_fn(|_| vec![0; count]);
                        let mut out_rows: [Vec<u64>; 4] = std::array::from_fn(|_| vec![0; count]);
                        raw_mem.fill(0x55);
                        dispatch(
                            tier,
                            Direct4x8TestTask {
                                src: [
                                    src_cols[0].as_ptr(),
                                    src_cols[1].as_ptr(),
                                    src_cols[2].as_ptr(),
                                    src_cols[3].as_ptr(),
                                ],
                                dst_stride: [
                                    out_stride[0].as_mut_ptr(),
                                    out_stride[1].as_mut_ptr(),
                                    out_stride[2].as_mut_ptr(),
                                    out_stride[3].as_mut_ptr(),
                                ],
                                dst_rows: [
                                    out_rows[0].as_mut_ptr(),
                                    out_rows[1].as_mut_ptr(),
                                    out_rows[2].as_mut_ptr(),
                                    out_rows[3].as_mut_ptr(),
                                ],
                                row_base: unaligned_base,
                                rows: row_addrs.as_ptr(),
                                stride,
                                offset,
                                count,
                            },
                        );
                        for c in 0..4 {
                            assert_eq!(
                                out_stride[c], src_cols[c],
                                "unaligned 4x8_stride mismatch isa={} off={offset} count={count} col={c}",
                                isa.name()
                            );
                            assert_eq!(
                                out_rows[c], src_cols[c],
                                "unaligned 4x8_rows mismatch isa={} off={offset} count={count} col={c}",
                                isa.name()
                            );
                        }
                    }
                }
            }
        }

        // Verify RowBatch::gather preserves failed cells and fails cleanly under tight OOM.
        let mut row_mem = vec![0u8; 64 * stride];
        let rows: Vec<u64> = (0..64)
            .map(|i| row_mem.as_mut_ptr() as u64 + (i * stride) as u64)
            .collect();
        let mut failed = FailedCells::new(&alloc);
        failed
            .push(Failed {
                row: rows[5],
                field: 0,
                error: CellError { row: 5, kind: 1, ..CellError::default() },
            })
            .unwrap();
        failed.sort();
        let mut batch = RowBatch::new(&alloc);
        let field_idxs: Vec<u32> = (0..types.len() as u32).collect();
        // SAFETY: `rows` point into initialized `row_mem`.
        unsafe { batch.gather(&layout, &field_idxs, &rows, &[], &failed, false) }.unwrap();
        batch.end(rows.len(), None).unwrap();
        assert_eq!(batch.columns()[0].error_count, 1);
        drop((batch, failed, layout));

        // OOM safety on prepare_dense_ptr under tight tracker limit.
        tas.set_tracker_limit(tas.tracker_used() + 64);
        let mut oom_vec = OwnedVector::new(8, alloc.clone());
        assert!(prepare_dense_ptr(&mut oom_vec, 8, 1024).is_err());
        drop(oom_vec);
        drop(alloc);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
