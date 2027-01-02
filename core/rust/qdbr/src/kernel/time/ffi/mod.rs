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

//! The entry points of the joins by time, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. The calls and what may run at once are those of
//! [`crate::kernel::time`]; what Rust relies on beyond it:
//!
//! - *Specifications.* One per plan. What is made from one may outlive it. The description
//!   that makes one is read during the call alone.
//! - *Sides, joins, tables and drivers.* One per execution, from its allocator. Java destroys
//!   a side, a join or a table after the last call of any driver that read it.
//! - *Batches.* The columns of a left batch, and what they point at, stay until the batch is
//!   done and Java has read its output. Those of a batch that a side keeps stay for the
//!   call, but for the texts of a column that Java says are lasting: these stay as long as
//!   the side.
//! - *Frames.* The columns of a frame of a table stay until the driver asks for another one,
//!   or Java closes it.
//! - *Output.* A call that returns rows writes them to a
//!   [`RowBatch`](crate::kernel::row_store::RowBatch), which no other thread uses during the
//!   call. It stays valid until a call writes it again, for as long as the batch of its left
//!   rows and the right sides are there. The output of a join that keeps the rows of both
//!   sides, or of a table, does not depend on them, but for lasting texts and dictionaries.
//!
//! - [`joins`]: ASOF, LT and HORIZON JOIN, over collected sides and tables.
//! - [`sweeps`]: the joins that read both sides in time order: ASOF and LT JOIN on one thread,
//!   SPLICE JOIN and MARKOUT JOIN.
//! - [`windows`]: WINDOW JOIN.
//! - [`slices`]: the rows of a table that a driver of the last two reads in place.

pub(crate) mod joins;
pub(crate) mod slices;
pub(crate) mod sweeps;
pub(crate) mod windows;

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{assert_layout, live_mut, non_negative};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{list_of, size, typed, values_at, Held, KeyDesc, TypedColumn};
use crate::kernel::join::KeyColumn;
use crate::kernel::key_columns::KeyPart;
use crate::kernel::row_store::RowBatch;
use crate::kernel::symbol_map::SymbolMapDesc;
use crate::kernel::time::asof::{AsofParts, Nearest};
use crate::kernel::time::reach::{Reach, Unit};
use crate::kernel::time::right::{RightParts, RightSpec};
use crate::kernel::time::table::frames::{FrameDesc, FrameRows};
use crate::kernel::BATCH_ROWS;
use std::ptr::null;

const CONTEXT: &str = "native join by time";

/// A right side that is collected, as Java writes it. Each `*_count` is that of the values at
/// the address before it.
#[repr(C)]
pub struct RightDesc {
    pub keys: *const KeyDesc,
    pub key_count: i64,
    /// The columns that the join returns, none for a WINDOW JOIN.
    pub output: *const TypedColumn,
    pub output_count: i64,
    /// The columns that a WINDOW JOIN reads.
    pub dense: *const TypedColumn,
    pub dense_count: i64,
    pub time: TypedColumn,
    /// The columns of a batch.
    pub columns: i32,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    RightDesc,
    64,
    keys = 0,
    key_count = 8,
    output = 16,
    output_count = 24,
    dense = 32,
    dense_count = 40,
    time = 48,
    columns = 56
);

/// The left side of an ASOF or LT JOIN, as Java writes it.
#[repr(C)]
pub struct AsofDesc {
    pub time: TypedColumn,
    /// Whether a match has to be before its left row: LT.
    pub is_before: i32,
    /// The BOOLEAN column without which a row has no match, or a negative number.
    pub check: i32,
    /// The oldest a match may be, in the finer unit of the two sides, or a negative number.
    pub tolerance: i64,
    /// How far before its left row a match is looked for, see [`AsofParts::before`].
    pub before: ReachDesc,
    /// The columns of [`PairColumns`](crate::kernel::time::table::pairs::PairColumns), for a join whose matches pass a filter over both sides.
    /// The first count is negative for one without.
    pub pair_left: *const u32,
    pub pair_left_count: i64,
    pub pair_right: *const TypedColumn,
    pub pair_right_count: i64,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    AsofDesc,
    72,
    time = 0,
    is_before = 8,
    check = 12,
    tolerance = 16,
    before = 24,
    pair_left = 40,
    pair_left_count = 48,
    pair_right = 56,
    pair_right_count = 64
);

/// The [`FrameRows`] of a frame that a driver asked for, as Java writes them.
#[repr(C)]
pub struct OpenFrameDesc {
    pub columns: *const ColumnDesc,
    pub lasting: *const u8,
    /// Null for `None`.
    pub passing: *const u64,
    /// 0 for a frame without rows, which needs no columns.
    pub rows: i32,
    pub column_count: i32,
    pub is_decided: i64,
}

// NativeTimeJoins.java writes or reads it at these places.
assert_layout!(
    OpenFrameDesc,
    40,
    columns = 0,
    lasting = 8,
    passing = 16,
    rows = 24,
    column_count = 28,
    is_decided = 32
);

type OwnPairs<'a> = (&'a [u32], AcVec<(u32, SqlType)>);

impl OpenFrameDesc {
    /// # Safety
    /// As for [`slice_at`](crate::kernel::boundary::slice_at).
    unsafe fn rows<'a>(&self) -> KernelResult<FrameRows<'a>> {
        let rows = size(self.rows as i64, "rows")?;
        // SAFETY: forwarded to the caller, here and below.
        let (columns, lasting) =
            unsafe { batch_at(self.columns, self.column_count, self.lasting) }?;
        let words = rows.div_ceil(64) as i64;
        let passing = (!self.passing.is_null())
            .then(|| unsafe { values_at(self.passing, words, "word of passing rows") });
        Ok(FrameRows {
            columns,
            rows,
            lasting,
            passing: passing.transpose()?,
            is_decided: self.is_decided != 0,
        })
    }
}

/// How far a join looks from the time of a left row, as Java writes it: `length`, or as many
/// times that as the LONG `column` says, over `per`, unless the column is negative. See
/// [`Reach`].
#[repr(C)]
#[derive(Copy, Clone)]
pub struct ReachDesc {
    pub length: i64,
    pub column: i32,
    pub per: i32,
}

// NativeWindowJoins.java writes or reads it at these places.
assert_layout!(ReachDesc, 16, length = 0, column = 8, per = 12);

impl ReachDesc {
    fn reach(self) -> Reach {
        let unit = Unit { length: self.length, per: self.per as i64 };
        let column = optional(self.column);
        column.map_or(Reach::Constant(self.length), |column| {
            Reach::Column(column, unit)
        })
    }
}

/// The column that Java names, `None` for a negative number.
fn optional(column: i32) -> Option<u32> {
    u32::try_from(column).ok()
}

fn column_of(typed: TypedColumn) -> KernelResult<(u32, SqlType)> {
    let column = non_negative(typed.column as i64, "column")? as u32;
    Ok((column, SqlType::of(typed.ty)))
}

/// The columns of a batch or a frame, and their flags, see
/// [`KeptRows::push`](crate::kernel::time::kept::KeptRows::push).
///
/// # Safety
/// As for [`slice_at`](crate::kernel::boundary::slice_at).
unsafe fn batch_at<'a>(
    columns: *const ColumnDesc,
    column_count: i32,
    lasting: *const u8,
) -> KernelResult<(&'a [ColumnDesc], &'a [u8])> {
    let count = column_count as i64;
    // SAFETY: forwarded to the caller.
    unsafe {
        Ok((
            values_at(columns, count, "column")?,
            values_at(lasting, count, "flag")?,
        ))
    }
}

/// The batch that a call writes its output to.
///
/// # Safety
/// As for [`live_mut`].
unsafe fn output_at<'a>(batch: *mut Held<RowBatch>) -> KernelResult<&'a mut RowBatch> {
    // SAFETY: forwarded to the caller.
    Ok(&mut unsafe { live_mut(batch, "batch") }?.value)
}

/// Validates a per-batch row count at FFI entry points (`0 <= rows <= BATCH_ROWS`).
fn batch_rows(rows: i32) -> KernelResult<usize> {
    let rows = size(rows as i64, "rows")?;
    if rows > BATCH_ROWS {
        return Err(KernelError::invalid(format!(
            "batch has {rows} rows, at most {BATCH_ROWS}"
        )));
    }
    Ok(rows)
}

/// The address of an error, or 0 for none, as Java reads it.
fn address_of(error: Option<&CellError>) -> *const CellError {
    error.map_or(null(), |error| error)
}

/// The key columns of both sides, and the types of the keys.
struct Keys {
    parts: AcVec<KeyPart>,
    left: AcVec<u32>,
    right: AcVec<u32>,
}

impl Keys {
    fn new(descs: &[KeyDesc], allocator: &QdbAllocator) -> KernelResult<Self> {
        let column = |column: i32| Ok(non_negative(column as i64, "column")? as u32);
        let parts = descs.iter().map(|key| {
            let (ty, is_null_equal) = (SqlType::of(key.ty), key.is_null_equal != 0);
            Ok(KeyPart { ty, is_null_equal })
        });
        Ok(Self {
            parts: list_of(parts, allocator)?,
            left: list_of(descs.iter().map(|key| column(key.probe)), allocator)?,
            right: list_of(descs.iter().map(|key| column(key.build)), allocator)?,
        })
    }
}

impl AsofDesc {
    fn parts(&self) -> KernelResult<AsofParts> {
        Ok(AsofParts {
            nearest: match self.is_before {
                0 => Nearest::NotAfter,
                _ => Nearest::Before,
            },
            time: column_of(self.time)?,
            before: self.before.reach(),
            tolerance: (self.tolerance >= 0).then_some(self.tolerance),
            check: optional(self.check),
        })
    }

    /// The columns that the filter of the matches reads, those of the left side first.
    ///
    /// # Safety
    /// The addresses hold what their counts say.
    unsafe fn pairs(&self, allocator: &QdbAllocator) -> KernelResult<Option<OwnPairs<'_>>> {
        if self.pair_left_count < 0 {
            return Ok(None);
        }
        // SAFETY: forwarded to the caller.
        let (left, right) = unsafe {
            (
                values_at(self.pair_left, self.pair_left_count, "left column")?,
                values_at(self.pair_right, self.pair_right_count, "right column")?,
            )
        };
        Ok(Some((left, typed(right, allocator)?)))
    }
}

/// # Safety
/// The addresses of `desc` hold what their counts say.
unsafe fn right_spec(desc: &RightDesc, allocator: &QdbAllocator) -> KernelResult<RightSpec> {
    // SAFETY: forwarded to the caller.
    let (keys, output, dense) = unsafe {
        (
            values_at(desc.keys, desc.key_count, "key")?,
            values_at(desc.output, desc.output_count, "output column")?,
            values_at(desc.dense, desc.dense_count, "argument")?,
        )
    };
    let own = Keys::new(keys, allocator)?;
    let columns = own.right.iter().zip(own.left.iter()).zip(own.parts.iter());
    let keys = columns.map(|((&build, &probe), part)| {
        let KeyPart { ty, is_null_equal } = *part;
        Ok(KeyColumn { ty, build, probe, is_null_equal })
    });
    let parts = RightParts {
        keys: &list_of(keys, allocator)?,
        columns: size(desc.columns as i64, "column count")? as u32,
        time: column_of(desc.time)?,
        output: &typed(output, allocator)?,
        dense: &typed(dense, allocator)?,
    };
    RightSpec::new(parts, allocator)
}

/// The sizes of the descriptions that Java writes, for its check that both sides lay them out
/// alike.
#[no_mangle]
pub extern "C" fn qdb_time_desc_size(kind: i32) -> i64 {
    let size = match kind {
        0 => size_of::<RightDesc>(),
        1 => size_of::<AsofDesc>(),
        2 => size_of::<joins::TableDesc>(),
        3 => size_of::<joins::HorizonDesc>(),
        4 => size_of::<joins::SideDesc>(),
        5 => size_of::<sweeps::SweepDesc>(),
        6 => size_of::<windows::WindowDesc>(),
        7 => size_of::<windows::CallDesc>(),
        8 => size_of::<FrameDesc>(),
        9 => size_of::<OpenFrameDesc>(),
        10 => size_of::<SymbolMapDesc>(),
        11 => size_of::<windows::SliceDesc>(),
        12 => size_of::<sweeps::RangesDesc>(),
        13 => size_of::<sweeps::StoreDesc>(),
        14 => size_of::<joins::HorizonAggStageDesc>(),
        _ => 0,
    };
    size as i64
}

/// Defines the calls that free an object that Java holds.
macro_rules! destroys {
    ($($name:ident: $object:ty,)+) => {
        $(
            #[no_mangle]
            pub extern "C" fn $name(object: *mut $object) {
                // SAFETY: Java destroys an object once, after its last call.
                unsafe { $crate::kernel::boundary::free_handle(object) }
            }
        )+
    };
}
use destroys;

/// Defines the calls that make a driver as it was when it was new, after an execution that ended.
/// It keeps the memory that is no `excess`, see [`Excess`](crate::kernel::lists::Excess).
macro_rules! renews {
    ($($name:ident: $driver:ty,)+) => {
        $(
            #[no_mangle]
            pub extern "C" fn $name(driver: *mut $crate::kernel::held::Held<$driver>, excess: i64) -> i64 {
                let run = || {
                    // SAFETY: no other call uses the driver.
                    let driver = unsafe { $crate::kernel::boundary::live_mut(driver, "driver") }?;
                    let excess = &mut $crate::kernel::held::excess_of(excess)?;
                    $crate::kernel::lists::Renew::renew(&mut driver.value, excess);
                    Ok(())
                };
                $crate::kernel::boundary::call($crate::kernel::time::ffi::CONTEXT, run)
            }
        )+
    };
}
use renews;
