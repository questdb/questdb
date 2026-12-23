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

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::ops::kernels::{splat, LANES, V};
use crate::kernel::expr::registry::Cx;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::{null_bytes, tag, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use crate::kernel::expr::view::{padded, Utf16, Utf8, View, ASCII_FLAG, NULL_HEAD};
use crate::kernel::simd::{dispatch, Simd, SimdTask};
use std::mem::size_of;
use std::simd::cmp::{SimdOrd, SimdPartialEq, SimdPartialOrd};
use std::simd::{Mask, Select};
use std::slice;

/// The layouts of `ColumnView`.
pub mod layout {
    pub const ABSENT: i32 = 0;
    pub const ARRAY: i32 = 1;
    pub const BINARY: i32 = 2;
    pub const FIXED: i32 = 3;
    pub const STRING: i32 = 4;
    pub const VARCHAR: i32 = 5;
    pub const VARCHAR_SLICE: i32 = 6;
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
}

/// The size Java writes for each [`ColumnDesc`].
pub const COLUMN_DESC_SIZE: usize = size_of::<ColumnDesc>();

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
    out: &mut Vector,
) -> KernelResult<()> {
    let ty = cx.ty;
    if ty.tag() == tag::SYMBOL {
        // SAFETY: forwarded to the caller.
        out.set_symbols(unsafe { Symbols::at(desc.symbols) }?);
    }
    // SAFETY: forwarded to the caller, in both calls.
    unsafe {
        if !borrow_run(desc, ty, cx.rows, out) {
            read(desc, column, cx, out)?;
        }
        if desc.error_count > 0 {
            fail_errors(desc, column, cx)?;
        }
    }
    Ok(())
}

/// Lends `out` the values of a fixed-width column whose rows are a run of
/// aligned ones, as those of most columns are, and tells whether it did.
///
/// # Safety
/// As for [`load`].
#[inline(always)]
unsafe fn borrow_run(desc: &ColumnDesc, ty: SqlType, rows: usize, out: &mut Vector) -> bool {
    if desc.layout != layout::FIXED
        || desc.ty != ty.code()
        || ty.is_variable()
        || desc.index != 0
        || desc.identity_step != 1
        || desc.identity_start < 0
        || desc.data == 0
    {
        return false;
    }
    let width = out.width();
    let from = desc.identity_start as u64 * width as u64;
    let is_run = from + rows as u64 * width as u64 <= desc.data_size
        && (desc.data + from).is_multiple_of(width.min(8) as u64);
    if is_run {
        // SAFETY: the rows lie in the column's data, and their address is aligned
        // for the width.
        unsafe { out.borrow((desc.data + from) as *const u8, rows, false) };
    }
    is_run
}

/// Reads a column of any layout and mapping into `out`, see [`load`], but for the
/// errors of its cells.
///
/// # Safety
/// As for [`load`].
#[inline(never)]
unsafe fn read(desc: &ColumnDesc, column: u32, cx: &Cx, out: &mut Vector) -> KernelResult<()> {
    let ty = cx.ty;
    if desc.layout == layout::ABSENT {
        let null = null_bytes(ty)
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
        let width = out.width();
        return out.set_scalar_bytes(&null[..width]);
    }
    if desc.ty != ty.code() {
        return Err(KernelError::invalid(format!(
            "column {column} is a {}, the program reads a {ty}",
            SqlType::of(desc.ty)
        )));
    }
    // SAFETY: forwarded to the caller, in every arm.
    unsafe {
        match (ty.tag(), desc.layout) {
            (_, layout::FIXED) if !ty.is_variable() => read_fixed(desc, column, cx, out),
            (tag::VARCHAR, layout::VARCHAR) => read_views::<VarcharEntries>(desc, column, cx, out),
            (tag::VARCHAR, layout::VARCHAR_SLICE) => {
                read_views::<SliceEntries>(desc, column, cx, out)
            }
            (tag::STRING, layout::STRING) => read_views::<StringEntries>(desc, column, cx, out),
            (tag::BINARY, layout::BINARY) => read_views::<BinaryEntries>(desc, column, cx, out),
            (tag::ARRAY, layout::ARRAY) => read_views::<ArrayEntries>(desc, column, cx, out),
            _ => Err(KernelError::invalid(format!(
                "column {column} of {ty} has layout {}, which holds no {ty}",
                desc.layout
            ))),
        }
    }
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
    let mapping = unsafe { Mapping::of(desc, column, u64::MAX, cx.rows, cx.sel) }?;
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
enum Mapping<'a> {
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
            // SAFETY: Java's index holds an int for every row of the batch.
            let index = unsafe { slice::from_raw_parts(desc.index as *const i32, rows) };
            sel.try_for_each(|row| check(index[row] as i64).map(|_| ()))?;
            return Ok(Mapping::Index(index));
        }
        let (start, step) = (desc.identity_start as i64, desc.identity_step as i64);
        let first = check(start)?;
        if step == 0 {
            return Ok(Mapping::Shared(first));
        }
        check(start + step * (rows as i64 - 1))?;
        Ok(Mapping::Run { start, step })
    }

    /// The physical row that `row`, a selected row, reads.
    #[inline(always)]
    fn physical(&self, row: usize) -> usize {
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

/// Reads a fixed-width column whose rows [`borrow_run`] does not lend.
///
/// # Safety
/// As for [`load`].
unsafe fn read_fixed(
    desc: &ColumnDesc,
    column: u32,
    cx: &Cx,
    out: &mut Vector,
) -> KernelResult<()> {
    let &Cx { rows, sel, .. } = cx;
    let width = out.width();
    let physical_rows = desc.data_size / width as u64;
    let data = desc.data as *const u8;
    if physical_rows > 0 && data.is_null() {
        return Err(KernelError::invalid(format!("column {column} has no data")));
    }
    // SAFETY: forwarded to the caller.
    let mapping = unsafe { Mapping::of(desc, column, physical_rows, rows, sel) }?;
    match mapping {
        Mapping::Empty => {
            // SAFETY: an empty vector reads nothing.
            unsafe { out.borrow(data, 0, false) };
            Ok(())
        }
        Mapping::Shared(row) => {
            // SAFETY: the physical row is in the column's data.
            let value = unsafe { slice::from_raw_parts(data.add(row * width), width) };
            out.set_scalar_bytes(value)
        }
        // SAFETY: the physical row of every selected row is in the column's
        // data.
        _ => unsafe {
            gather(out, rows, sel, width, |row| {
                data.add(mapping.physical(row) * width)
            })
        },
    }
}

/// How a layout of values that vary in size finds a value: the entries of its
/// auxiliary memory, one per physical row, and the data they point into.
trait Entries: Copy {
    /// The size of an entry.
    const SIZE: usize;

    /// The entries of the column `desc`, whose sizes the reads check.
    fn of(desc: &ColumnDesc) -> Self;

    /// The value of the physical row `row`, or `None` when its entry points
    /// outside the column.
    ///
    /// # Safety
    /// The entries hold the row, and as for [`load`].
    unsafe fn view(self, row: usize) -> Option<View>;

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
    let physical_rows = desc.aux_size / E::SIZE as u64;
    if physical_rows > 0 && desc.aux == 0 {
        return Err(KernelError::invalid(format!(
            "column {column} has no entries"
        )));
    }
    // SAFETY: forwarded to the caller.
    let mapping = unsafe { Mapping::of(desc, column, physical_rows, cx.rows, cx.sel) }?;
    let entries = E::of(desc);
    let read = |physical: usize| {
        // SAFETY: the mapping's rows lie in the column; the rest is forwarded
        // to the caller.
        unsafe { entries.view(physical) }.ok_or_else(|| outside(desc, column, physical))
    };
    if let Mapping::Shared(physical) = mapping {
        return out.set_scalar(read(physical)?);
    }
    let (views, _) = out.views(cx.rows)?;
    let task = ReadViews { entries, mapping: &mapping, sel: cx.sel, views };
    if !dispatch(cx.tier, task) {
        // an entry is malformed: find it
        cx.sel
            .try_for_each(|row| read(mapping.physical(row)).map(|_| ()))?;
    }
    Ok(())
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

/// The value of a column's data memory that an entry points at.
#[derive(Copy, Clone)]
struct Data {
    address: u64,
    size: u64,
}

impl Data {
    /// The address of the `size` bytes at `offset`, when they lie in the
    /// data.
    #[inline(always)]
    fn at(self, offset: u64, size: u64) -> Option<u64> {
        (offset <= self.size && size <= self.size - offset && self.address != 0)
            .then(|| self.address + offset)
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

const VARCHAR_INLINED: u64 = 1;
pub const VARCHAR_ASCII: u64 = 2;
pub const VARCHAR_NULL: u64 = 4;
/// Turns [`VARCHAR_ASCII`] into [`ASCII_FLAG`].
const ASCII_SHIFT: u64 = (ASCII_FLAG / VARCHAR_ASCII).trailing_zeros() as u64;
/// The largest size of a VARCHAR, whose sizes take 28 bits.
pub const VARCHAR_MAX_SIZE: usize = (1 << 28) - 1;

impl Entries for VarcharEntries {
    const SIZE: usize = 16;

    fn of(desc: &ColumnDesc) -> Self {
        Self {
            aux: desc.aux,
            data: Data { address: desc.data, size: desc.data_size },
        }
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
        let is_null = (low & splat(VARCHAR_NULL)).simd_ne(splat(0));
        let is_inlined = (low & splat(VARCHAR_INLINED)).simd_ne(splat(0));
        let size =
            low >> splat(4) & is_inlined.select(splat(0xF), splat::<u64>(VARCHAR_MAX_SIZE as u64));
        let is_empty = size.simd_eq(splat(0));
        let offset = high >> splat(16);
        let is_inside = offset.simd_le(splat(self.data.size))
            & size.simd_le(splat::<u64>(self.data.size) - offset)
            & Mask::splat(self.data.address != 0);
        if !(is_null | is_inlined | is_empty | is_inside).all() {
            return None;
        }
        let bytes = is_inlined.select(low >> splat(8), low >> splat(32));
        let padding = splat::<u64>(32) - (size.simd_min(splat(4)) << splat(3));
        let prefix = bytes & splat::<u64>(u32::MAX as u64) >> padding;
        let ascii = (low & splat(VARCHAR_ASCII)) << splat(ASCII_SHIFT);
        let address = is_inlined.select(
            V::from_array(addresses) + splat(1),
            is_empty.select(splat(0), splat::<u64>(self.data.address) + offset),
        );
        Some(View::of_words(
            is_null.select(splat(NULL_HEAD), size | ascii | prefix << splat(32)),
            is_null.select(splat(0), address),
        ))
    }
}

/// The entries of a VARCHAR column that Rust decoded from Parquet:
/// `size << 4` with the flags ASCII 2 and NULL 4, 4 unused bytes, and the
/// address of the text.
#[derive(Copy, Clone)]
struct SliceEntries {
    aux: u64,
}

impl Entries for SliceEntries {
    const SIZE: usize = 16;

    fn of(desc: &ColumnDesc) -> Self {
        Self { aux: desc.aux }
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

    fn of(desc: &ColumnDesc) -> Self {
        Self {
            aux: desc.aux,
            data: Data { address: desc.data, size: desc.data_size },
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

/// The entries of a BINARY column: the offset of an i64 length, -1 for NULL,
/// which the bytes follow.
#[derive(Copy, Clone)]
struct BinaryEntries {
    aux: u64,
    data: Data,
}

impl Entries for BinaryEntries {
    const SIZE: usize = 8;

    fn of(desc: &ColumnDesc) -> Self {
        Self {
            aux: desc.aux,
            data: Data { address: desc.data, size: desc.data_size },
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

    fn of(desc: &ColumnDesc) -> Self {
        Self {
            aux: desc.aux,
            data: Data { address: desc.data, size: desc.data_size },
        }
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
    out: &mut Vector,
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
    let (views, _) = out.views(count)?;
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

/// Checks that `address` can hold `count` values of `T`.
fn check_address<T>(address: u64, count: u64, column: u32, what: &str) -> KernelResult<()> {
    if address == 0 || !(address as usize).is_multiple_of(size_of::<T>()) {
        return Err(KernelError::invalid(format!(
            "column {column} has {what} at a null or misaligned address [address={address:#x}, \
             count={count}]"
        )));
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
    macro_rules! typed {
        ($t:ty) => {{
            let values = out.dense::<$t>(rows)?;
            sel.for_each(|row| {
                // SAFETY: forwarded to the caller; the read tolerates any
                // alignment.
                values[row] = unsafe { (address(row) as *const $t).read_unaligned() };
            });
        }};
    }
    match width {
        1 => typed!(u8),
        2 => typed!(u16),
        4 => typed!(u32),
        8 => typed!(u64),
        16 => typed!([u64; 2]),
        32 => typed!([u64; 4]),
        _ => {
            return Err(KernelError::invalid(format!(
                "no value is {width} bytes wide"
            )))
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
