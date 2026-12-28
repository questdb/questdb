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

//! What the entry points of the operators share: the objects of a plan and of an execution
//! that Java holds, the lists it passes, and the batches that it reads.

#![allow(clippy::not_unsafe_ptr_arg_deref)]

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::boundary::{
    assert_layout, call, free_handle, into_handle, live, live_mut, non_negative, slice_at, Handle,
};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::types::SqlType;
use crate::kernel::lists::{Excess, Renew};
use crate::kernel::row_store::{RowBatch, RowBatchDesc, TablePages};
use std::mem::size_of;
use std::sync::Arc;

const CONTEXT: &str = "native batch";

/// An object that Java holds, and the allocator of its box. The address of the handle is
/// that of the object, so Java can read what the object starts with.
#[repr(C)]
pub struct Held<T> {
    pub value: T,
    allocator: QdbAllocator,
}

impl<T> Handle for Held<T> {
    fn allocator(&self) -> &QdbAllocator {
        &self.allocator
    }
}

#[cfg(test)]
impl<T> Held<T> {
    pub fn new_for_test(value: T, allocator: QdbAllocator) -> Self {
        Self { value, allocator }
    }
}

/// An object of a plan, which those of its executions share.
pub type Shared<T> = Held<Arc<T, QdbAllocator>>;

/// Shares `value` among the objects of all executions.
pub fn shared<T>(value: T, allocator: &QdbAllocator) -> KernelResult<Arc<T, QdbAllocator>> {
    Ok(Arc::try_new_in(value, allocator.clone())?)
}

/// Makes an object from `parent`, as `make` does with the allocator at `allocator`.
///
/// # Safety
/// `parent` is null or live, and `allocator` null or a live allocator that outlives the
/// object.
pub unsafe fn make<P, T>(
    parent: *const P,
    allocator: *const QdbAllocator,
    make: impl FnOnce(&P, &QdbAllocator) -> KernelResult<T>,
) -> KernelResult<*mut Held<T>> {
    // SAFETY: forwarded to the caller.
    let (parent, allocator) = unsafe { (live(parent, "parent")?, live(allocator, "allocator")?) };
    into_handle(Held {
        value: make(parent, allocator)?,
        allocator: allocator.clone(),
    })
}

/// The `count` values at `ptr`.
///
/// # Safety
/// As for [`slice_at`].
pub unsafe fn values_at<'a, T>(ptr: *const T, count: i64, what: &str) -> KernelResult<&'a [T]> {
    let count = usize::try_from(non_negative(count, format_args!("{what} count"))?)
        .map_err(|_| KernelError::invalid(format!("{what} count overflows usize")))?;
    // SAFETY: forwarded to the caller.
    unsafe { slice_at(ptr, count, what) }
}

pub fn size(value: i64, what: &str) -> KernelResult<usize> {
    usize::try_from(non_negative(value, what)?)
        .map_err(|_| KernelError::invalid(format!("{what} overflows usize")))
}

/// The bytes that an object is to free as its execution ends.
pub fn excess_of(bytes: i64) -> KernelResult<Excess> {
    Ok(Excess::new(size(bytes, "excess")?))
}

/// The values of `source`, or the first error among them.
pub fn list_of<T>(
    source: impl ExactSizeIterator<Item = KernelResult<T>>,
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<T>> {
    let mut list = AcVec::with_capacity_in(source.len(), allocator.clone())?;
    for value in source {
        list.push(value?)?;
    }
    Ok(list)
}

/// A column of a batch and its type, as Java writes them.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct TypedColumn {
    pub column: i32,
    pub ty: i32,
}

impl TypedColumn {
    /// Its number, which is not negative, and its type.
    pub fn parts(&self) -> (u32, SqlType) {
        (self.column as u32, SqlType::of(self.ty))
    }
}

// NativeGroups.java writes or reads it at these places.
assert_layout!(TypedColumn, 8, column = 0, ty = 4);

/// A column of the key of a join, as Java writes it: its type, and the column of either
/// side.
#[repr(C)]
#[derive(Copy, Clone)]
pub struct KeyDesc {
    pub ty: i32,
    pub build: i32,
    pub probe: i32,
    pub is_null_equal: i32,
}

// NativeJoins.java writes or reads it at these places.
assert_layout!(
    KeyDesc,
    16,
    ty = 0,
    build = 4,
    probe = 8,
    is_null_equal = 12
);

pub fn typed(
    columns: &[TypedColumn],
    allocator: &QdbAllocator,
) -> KernelResult<AcVec<(u32, SqlType)>> {
    let columns = columns.iter().map(|&TypedColumn { column, ty }| {
        let column = non_negative(column as i64, "column")? as u32;
        Ok((column, SqlType::of(ty)))
    });
    list_of(columns, allocator)
}

/// What Java writes of [`TablePages`], and the columns of theirs that a query reads. Each list
/// has `frames * stride` longs.
#[repr(C)]
pub struct TablePagesDesc {
    data: *const u64,
    data_sizes: *const u64,
    aux: *const u64,
    aux_sizes: *const u64,
    frames: i64,
    /// The columns of a frame.
    stride: i64,
    columns: *const TypedColumn,
    column_count: i64,
}

// NativeTablePages.java writes or reads it at these places.
assert_layout!(
    TablePagesDesc,
    64,
    data = 0,
    data_sizes = 8,
    aux = 16,
    aux_sizes = 24,
    frames = 32,
    stride = 40,
    columns = 48,
    column_count = 56
);

impl TablePagesDesc {
    /// The description of `lists`, in the order of the fields, of frames of `stride` columns.
    #[cfg(test)]
    pub fn of(lists: [&[u64]; 4], stride: usize, column: &TypedColumn) -> Self {
        let [data, data_sizes, aux, aux_sizes] = lists.map(<[u64]>::as_ptr);
        Self {
            data,
            data_sizes,
            aux,
            aux_sizes,
            frames: (lists[0].len() / stride) as i64,
            stride: stride as i64,
            columns: column,
            column_count: 1,
        }
    }

    /// # Safety
    /// The lists are as long as described.
    pub unsafe fn pages(&self) -> KernelResult<(TablePages<'_>, &[TypedColumn])> {
        let frames = size(self.frames, "frames")?;
        let stride = size(self.stride, "columns of a frame")?;
        let entries = frames
            .checked_mul(stride)
            .filter(|&entries| entries <= (isize::MAX as usize) / size_of::<u64>())
            .ok_or_else(|| KernelError::invalid("too many table page entries"))?;
        // SAFETY: forwarded to the caller.
        unsafe {
            let pages = TablePages {
                data: slice_at(self.data, entries, "pages")?,
                data_sizes: slice_at(self.data_sizes, entries, "sizes of pages")?,
                aux: slice_at(self.aux, entries, "pages of entries")?,
                aux_sizes: slice_at(self.aux_sizes, entries, "sizes of pages of entries")?,
                stride,
            };
            Ok((
                pages,
                values_at(self.columns, self.column_count, "columns")?,
            ))
        }
    }
}

/// The size Java writes for a [`TablePagesDesc`].
#[no_mangle]
pub extern "C" fn qdb_table_pages_desc_size() -> i64 {
    size_of::<TablePagesDesc>() as i64
}

/// Makes a batch that any operator of the execution writes, see [`RowBatch`]. Java reads the
/// [`RowBatchDesc`] at the handle.
#[no_mangle]
pub extern "C" fn qdb_batch_create(allocator: *const QdbAllocator) -> i64 {
    // SAFETY: Java passes the allocator of the execution, which outlives the batch.
    let run = || unsafe {
        make(allocator, allocator, |_, allocator| {
            Ok(RowBatch::new(allocator))
        })
    };
    call(CONTEXT, run)
}

/// Lets go of what a batch holds, which no thread reads any more, see [`RowBatch::clear`].
#[no_mangle]
pub extern "C" fn qdb_batch_clear(batch: *mut Held<RowBatch>) -> i64 {
    // SAFETY: Java passes a live batch, which no one else uses.
    let run = || unsafe {
        live_mut(batch, "batch")?.value.clear();
        Ok(())
    };
    call(CONTEXT, run)
}

/// The size of the [`RowBatchDesc`] that Java reads.
#[no_mangle]
pub extern "C" fn qdb_batch_desc_size() -> i64 {
    size_of::<RowBatchDesc>() as i64
}

/// Forgets the rows of a batch, which is to free `excess` bytes, see [`Renew`].
#[no_mangle]
pub extern "C" fn qdb_batch_renew(batch: *mut Held<RowBatch>, excess: i64) -> i64 {
    let run = || -> KernelResult<()> {
        // SAFETY: Java passes a live batch that no thread reads any more.
        let batch = &mut unsafe { live_mut(batch, "batch") }?.value;
        batch.renew(&mut excess_of(excess)?);
        Ok(())
    };
    call(CONTEXT, run)
}

/// Frees a batch that no thread reads any more.
#[no_mangle]
pub extern "C" fn qdb_batch_destroy(batch: *mut Held<RowBatch>) {
    // SAFETY: Java destroys a batch once.
    unsafe { free_handle(batch) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::expr::types::SqlType;
    use std::ptr::null;

    #[test]
    fn table_pages_desc_rejects_negative_counts_and_overflow() {
        let col = TypedColumn { column: 0, ty: SqlType::LONG.code() };
        let empty = [0u64; 1];
        let base = TablePagesDesc {
            data: empty.as_ptr(),
            data_sizes: empty.as_ptr(),
            aux: empty.as_ptr(),
            aux_sizes: empty.as_ptr(),
            frames: 0,
            stride: 0,
            columns: &raw const col,
            column_count: 1,
        };

        // Zero frames & zero stride succeeds cleanly even with null page pointers.
        let zero = TablePagesDesc {
            data: null(),
            data_sizes: null(),
            aux: null(),
            aux_sizes: null(),
            ..base
        };
        // SAFETY: 0 entries require no backing slice.
        let (pages, cols) = unsafe { zero.pages() }.unwrap();
        assert!(pages.data.is_empty());
        assert_eq!(cols.len(), 1);

        // Negative frames (even when stride == 0 or stride < 0) must be rejected.
        for (frames, stride) in [(-1, 0), (-1, 1), (-1, -1), (i64::MIN, 0), (0, -1), (2, -1)] {
            let desc = TablePagesDesc { frames, stride, ..base };
            // SAFETY: rejected before forming any slice.
            assert!(
                unsafe { desc.pages() }.is_err(),
                "frames={frames} stride={stride}"
            );
        }

        // Multiplication overflow and exceeding isize::MAX / size_of::<u64>() must be rejected.
        for (frames, stride) in [
            (i64::MAX, 2),
            (1 << 32, 1 << 32),
            ((isize::MAX as i64 / size_of::<u64>() as i64) + 1, 1),
        ] {
            let desc = TablePagesDesc { frames, stride, ..base };
            // SAFETY: rejected before forming any slice.
            let err = unsafe { desc.pages() }.err().unwrap();
            assert!(
                err.message().contains("too many table page entries"),
                "frames={frames} stride={stride}: {}",
                err.message()
            );
        }

        // Excessive `column_count` exceeding `isize::MAX / size_of::<TypedColumn>()` must be rejected.
        let too_many_cols = (isize::MAX as i64 / size_of::<TypedColumn>() as i64) + 1;
        for column_count in [too_many_cols, i64::MAX] {
            let desc = TablePagesDesc { column_count, ..base };
            // SAFETY: rejected before forming any slice.
            assert!(
                unsafe { desc.pages() }.is_err(),
                "column_count={column_count}"
            );
        }

        // Address-space wrap on `columns` or `data` must be rejected.
        let high_col =
            (usize::MAX & !(std::mem::align_of::<TypedColumn>() - 1)) as *const TypedColumn;
        let wrap_cols = TablePagesDesc { columns: high_col, column_count: 2, ..base };
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { wrap_cols.pages() }.is_err());

        let high_u64 = (usize::MAX & !(std::mem::align_of::<u64>() - 1)) as *const u64;
        let wrap_data = TablePagesDesc { data: high_u64, frames: 2, stride: 1, ..base };
        // SAFETY: rejected before forming any slice.
        assert!(unsafe { wrap_data.pages() }.is_err());
    }
}
