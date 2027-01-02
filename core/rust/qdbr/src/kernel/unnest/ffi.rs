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

//! The entry points of UNNEST, bound through `java.lang.foreign` (see
//! [`crate::kernel::boundary`]).
//!
//! Every address is an `i64` in Java. An operator belongs to one driver. The columns of a batch
//! stay as they are until it is done, which [`Progress::NeedsInput`] or the next
//! [`qdb_unnest_begin`] tells. A [`RowBatch`] with output stays valid until a call writes it
//! again, for as long as the columns of the input do.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use super::{Field, ListSpec, Unnest};
use crate::allocator::QdbAllocator;
use crate::kernel::boundary::{assert_layout, call, free_handle, live_mut, slice_at};
use crate::kernel::expr::input::ColumnDesc;
use crate::kernel::expr::types::SqlType;
use crate::kernel::held::{list_of, make, size, values_at, Held};
use crate::kernel::lists::Excess;
use crate::kernel::progress::Progress;
use crate::kernel::row_store::RowBatch;

const CONTEXT: &str = "native UNNEST";

/// What the operator does, as Java writes it.
#[repr(C)]
pub struct SpecDesc {
    /// The columns of the input that the output has, the first ones.
    pub passed: i64,
    pub lists: *const ListDesc,
    pub list_count: i64,
    pub has_ordinality: i64,
}

// NativeUnnest.java writes or reads it at these places.
assert_layout!(
    SpecDesc,
    32,
    passed = 0,
    lists = 8,
    list_count = 16,
    has_ordinality = 24
);

/// See [`ListSpec`].
#[repr(C)]
pub struct ListDesc {
    pub column: i32,
    /// The type of an array, or 0 for a JSON array.
    pub ty: i32,
    pub fields: *const FieldDesc,
    pub field_count: i64,
    pub max_size: i64,
}

// NativeUnnest.java writes or reads it at these places.
assert_layout!(
    ListDesc,
    32,
    column = 0,
    ty = 4,
    fields = 8,
    field_count = 16,
    max_size = 24
);

/// See [`Field`].
#[repr(C)]
pub struct FieldDesc {
    pub name: *const u8,
    pub name_size: i64,
    pub ty: i64,
}

// NativeUnnest.java writes or reads it at these places.
assert_layout!(FieldDesc, 24, name = 0, name_size = 8, ty = 16);

/// See [`Unnest::new`].
#[no_mangle]
pub extern "C" fn qdb_unnest_create(desc: *const SpecDesc, allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the operator, and
    // describes the lists for the call.
    let run = || unsafe {
        make(desc, allocator, |desc, allocator| {
            let lists = values_at(desc.lists, desc.list_count, "list")?;
            let fields = lists.iter().map(|list| {
                let fields = values_at(list.fields, list.field_count, "field")?;
                let fields = fields.iter().map(|field| {
                    let size = size(field.name_size, "name size")?;
                    let name = slice_at(field.name, size, "name")?;
                    Ok(Field { name, ty: SqlType::of(field.ty as i32) })
                });
                list_of(fields, allocator)
            });
            let fields = list_of(fields, allocator)?;
            let lists = lists.iter().zip(fields.iter()).map(|(list, fields)| {
                let column = size(list.column as i64, "column")? as u32;
                Ok(match list.ty {
                    0 => ListSpec::Json {
                        column,
                        fields,
                        max_size: size(list.max_size, "largest value")?,
                    },
                    ty => ListSpec::Array { column, ty: SqlType::of(ty) },
                })
            });
            let lists = list_of(lists, allocator)?;
            let passed = size(desc.passed, "passed column count")?;
            Unnest::new(passed, &lists, desc.has_ordinality != 0, allocator)
        })
    };
    call(CONTEXT, run)
}

#[no_mangle]
pub extern "C" fn qdb_unnest_destroy(unnest: *mut Held<Unnest>) {
    // SAFETY: Java destroys an operator once, after its last call.
    unsafe { free_handle(unnest) }
}

/// See [`Unnest::begin`].
#[no_mangle]
pub extern "C" fn qdb_unnest_begin(
    unnest: *mut Held<Unnest>,
    columns: *const ColumnDesc,
    column_count: i64,
    rows: i64,
    is_from_tail: i64,
) -> i64 {
    // SAFETY: Java passes a live operator that no other call uses, and describes columns that
    // stay for as long as the batch is not done.
    let run = || unsafe {
        let unnest = &mut live_mut(unnest, "unnest")?.value;
        let columns = values_at(columns, column_count, "column")?;
        unnest.begin(columns, size(rows, "row count")?, is_from_tail != 0)
    };
    call(CONTEXT, run)
}

/// Writes at most `limit` rows, see [`Unnest::next`], and returns the [`Progress`].
#[no_mangle]
pub extern "C" fn qdb_unnest_next(
    unnest: *mut Held<Unnest>,
    batch: *mut Held<RowBatch>,
    limit: i64,
) -> i64 {
    // SAFETY: Java passes a live operator and a live batch that no other call uses.
    let run = || unsafe {
        let unnest = &mut live_mut(unnest, "unnest")?.value;
        let batch = &mut live_mut(batch, "batch")?.value;
        unnest
            .next(batch, size(limit, "limit")?)
            .map(Progress::code)
    };
    call(CONTEXT, run)
}

/// See [`Unnest::free_documents`]. Returns 1 when it freed the memory.
#[no_mangle]
pub extern "C" fn qdb_unnest_free_documents(unnest: *mut Held<Unnest>, is_forced: i64) -> i64 {
    let run = || {
        // SAFETY: Java passes a live operator that no other call uses.
        let unnest = unsafe { live_mut(unnest, "unnest") }?;
        Ok(unnest.value.free_documents(is_forced != 0) as i64)
    };
    call(CONTEXT, run)
}

/// See [`Unnest::renew`]. `excess`: the bytes to free.
#[no_mangle]
pub extern "C" fn qdb_unnest_renew(unnest: *mut Held<Unnest>, excess: i64) -> i64 {
    // SAFETY: Java passes a live operator that no other call uses.
    let run = || unsafe {
        let excess = &mut Excess::new(size(excess, "excess")?);
        live_mut(unnest, "unnest")?.value.renew(excess);
        Ok(())
    };
    call(CONTEXT, run)
}
