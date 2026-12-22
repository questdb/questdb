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

use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::{ErrorKind, Failures};
use crate::kernel::expr::types::{null_bytes, SqlType};
use crate::kernel::expr::vector::{Sel, Vector};
use std::mem::size_of;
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
    /// The physical rows that hold an error, ascending ints, or 0.
    pub errors: u64,
    pub error_count: u64,
    /// The dictionary of a SYMBOL column, or 0.
    pub symbols: u64,
}

/// The size Java writes for each [`ColumnDesc`].
pub const COLUMN_DESC_SIZE: usize = size_of::<ColumnDesc>();

/// Reads input column `column` for the rows `sel` of a batch of `rows` rows
/// into `out`, in type `ty`, and fails each of them that reads a cell with an
/// error.
///
/// # Safety
/// The addresses of `desc` point at memory that holds what its sizes say,
/// and that stays valid and unchanged for the evaluation.
pub unsafe fn load(
    desc: &ColumnDesc,
    column: u32,
    ty: SqlType,
    rows: usize,
    sel: Sel,
    out: &mut Vector,
    failures: &mut Failures,
) -> KernelResult<()> {
    let width = ty.fixed_width().ok_or_else(|| {
        KernelError::invalid(format!("column {column} of {ty} has no fixed width"))
    })?;
    if desc.layout == layout::ABSENT {
        let null = null_bytes(ty)
            .ok_or_else(|| KernelError::invalid(format!("{ty} has no NULL value")))?;
        return out.set_scalar_bytes(&null[..width]);
    }
    if desc.layout != layout::FIXED {
        return Err(KernelError::invalid(format!(
            "column {column} of {ty} has layout {}, not a fixed-width one",
            desc.layout
        )));
    }
    if desc.ty != ty.code() {
        return Err(KernelError::invalid(format!(
            "column {column} is a {}, the program reads a {ty}",
            SqlType::of(desc.ty)
        )));
    }
    let physical_rows = (desc.data_size / width as u64) as i64;
    let data = desc.data as *const u8;
    if physical_rows > 0 && data.is_null() {
        return Err(KernelError::invalid(format!("column {column} has no data")));
    }
    let in_range = |physical: i64| -> KernelResult<usize> {
        if physical >= 0 && physical < physical_rows {
            Ok(physical as usize)
        } else {
            Err(KernelError::invalid(format!(
                "column {column} has no physical row {physical} [rows={physical_rows}]"
            )))
        }
    };
    if desc.index == 0 {
        let start = desc.identity_start as i64;
        let step = desc.identity_step as i64;
        if rows == 0 {
            // SAFETY: an empty vector reads nothing.
            unsafe { out.borrow(data, 0, false) };
        } else if step == 0 {
            let row = in_range(start)?;
            // SAFETY: the physical row is in the column's data.
            let value = unsafe { slice::from_raw_parts(data.add(row * width), width) };
            out.set_scalar_bytes(value)?;
        } else {
            let first = in_range(start)?;
            in_range(start + step * (rows as i64 - 1))?;
            let base = unsafe { data.add(first * width) };
            if step == 1 && (base as usize).is_multiple_of(width.min(8)) {
                // SAFETY: rows `first .. first + rows` are in the column's data,
                // and the address is aligned for the width.
                unsafe { out.borrow(base, rows, false) };
            } else {
                // SAFETY: every row the step reaches is in the column's data.
                unsafe {
                    gather(out, rows, sel, width, |row| {
                        data.add(((start + step * row as i64) as usize) * width)
                    })
                }?;
            }
        }
    } else {
        let index = desc.index as *const i32;
        if !(index as usize).is_multiple_of(4) {
            return Err(KernelError::invalid(format!(
                "column {column} has a misaligned index"
            )));
        }
        // SAFETY: Java's index holds an int for every row of the batch.
        let index = unsafe { slice::from_raw_parts(index, rows) };
        sel.try_for_each(|row| in_range(index[row] as i64).map(|_| ()))?;
        // SAFETY: the physical row of every selected row is in the column's
        // data.
        unsafe {
            gather(out, rows, sel, width, |row| {
                data.add(index[row] as usize * width)
            })
        }?;
    }
    if desc.error_count > 0 {
        // SAFETY: Java's errors hold `error_count` ascending ints.
        let errors =
            unsafe { slice::from_raw_parts(desc.errors as *const i32, desc.error_count as usize) };
        let index = desc.index as *const i32;
        sel.try_for_each(|row| {
            if failures.is_failed(row) {
                return Ok(());
            }
            let physical = if index.is_null() {
                desc.identity_start as i64 + desc.identity_step as i64 * row as i64
            } else {
                // SAFETY: the index holds an int for every row of the batch.
                unsafe { *index.add(row) as i64 }
            };
            if errors.binary_search(&(physical as i32)).is_ok() {
                failures.fail(row, ErrorKind::Input, column as i64, physical, 0)?;
            }
            Ok(())
        })?;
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
