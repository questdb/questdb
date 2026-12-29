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

//! Where the values of a window lie: in the order in which the rows came, which the
//! window reads and writes through the order it gives them.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::vector::Value;
use crate::kernel::row_store::{Failed, FailedCells};
use alloc_checked::claim::Claim;
use std::cell::UnsafeCell;
use std::mem::MaybeUninit;
use std::ops::Range;
use std::ptr::NonNull;
use std::slice;

/// The references of the rows of a window by position, which [`Cells`] turn into
/// addresses: the row numbers of a column, or the addresses of the rows of a row store.
#[derive(Copy, Clone, Debug)]
pub enum Order<'a> {
    /// The rows are in the order of the window.
    Same(usize),
    Narrow(&'a [u32]),
    Wide(&'a [u64]),
}

impl Order<'_> {
    pub fn len(&self) -> usize {
        match self {
            Order::Same(rows) => *rows,
            Order::Narrow(rows) => rows.len(),
            Order::Wide(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The reference of the row at `position`. A loop over neighbours takes
    /// [`with_rows`].
    #[inline(always)]
    pub fn row(&self, position: usize) -> usize {
        match self {
            Order::Same(_) => position,
            Order::Narrow(rows) => rows[position] as usize,
            Order::Wide(rows) => rows[position] as usize,
        }
    }
}

/// Runs `$body` with `$rows` as the references of the rows at `$positions`, in a loop of
/// its own for each kind of order.
macro_rules! with_rows {
    ($order:expr, $positions:expr, $rows:ident => $body:expr) => {
        match $order {
            $crate::kernel::window::memory::Order::Same(_) => {
                let $rows = $positions;
                $body
            }
            $crate::kernel::window::memory::Order::Narrow(rows) => {
                let $rows = rows[$positions].iter().map(|&row| row as usize);
                $body
            }
            $crate::kernel::window::memory::Order::Wide(rows) => {
                let $rows = rows[$positions].iter().map(|&row| row as usize);
                $body
            }
        }
    };
}

pub(crate) use with_rows;

/// Runs `$body` with `$row` as the function from a position to the reference of its row, in a
/// loop of its own for each kind of order.
macro_rules! with_row_of {
    ($order:expr, $row:ident => $body:expr) => {
        match $order {
            $crate::kernel::window::memory::Order::Same(_) => {
                let $row = |position: usize| position;
                $body
            }
            $crate::kernel::window::memory::Order::Narrow(rows) => {
                let $row = |position: usize| rows[position] as usize;
                $body
            }
            $crate::kernel::window::memory::Order::Wide(rows) => {
                let $row = |position: usize| rows[position] as usize;
                $body
            }
        }
    };
}
pub(crate) use with_row_of;

/// Runs `$body` with `$cells`, those of values of type `$T`, as `$named` with a step that the
/// compiler knows, for which it needs no multiplication.
macro_rules! with_step {
    ($cells:expr, $T:ty, $named:ident => $body:expr) => {
        match $cells {
            Cells { base, step: 1 } => {
                let $named = Cells { base, step: 1 };
                $body
            }
            Cells { base, step } if step == size_of::<$T>() => {
                let $named = Cells { base, step: size_of::<$T>() };
                $body
            }
            $named => $body,
        }
    };
}

/// Runs `$body` with `$ty` as a value of `$width` bytes.
macro_rules! with_width {
    ($width:expr, $ty:ident => $body:expr) => {{
        macro_rules! run {
            ($as:ty) => {{
                type $ty = $as;
                $body
            }};
        }
        match $width {
            1 => run!(u8),
            2 => run!(u16),
            4 => run!(u32),
            8 => run!(u64),
            16 => run!([u64; 2]),
            _ => run!([u64; 4]),
        }
    }};
}
pub(crate) use with_width;

/// One value of every row: that of row `r` lies at `base + r * step`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Cells {
    base: usize,
    step: usize,
}

impl Claim for Cells {}

impl Cells {
    /// Cells that nobody reads.
    pub const NONE: Self = Self { base: 0, step: 0 };

    /// The cells of a column at `address` whose values are `width` bytes wide.
    pub fn column(address: u64, width: usize) -> Self {
        Self { base: address as usize, step: width }
    }

    /// The cells at `offset` of the rows of a row store, whose references are their
    /// addresses.
    pub fn field(offset: usize) -> Self {
        Self { base: offset, step: 1 }
    }

    /// The cells of the rows from `row` on.
    pub fn from(self, row: usize) -> Self {
        Self { base: self.address(row), ..self }
    }

    /// The bytes of a value of a [column](Cells::column).
    pub fn width(self) -> usize {
        self.step
    }

    #[inline(always)]
    fn address(self, row: usize) -> usize {
        self.base.wrapping_add(row.wrapping_mul(self.step))
    }

    /// The error of the cell of a row, among those that `failed` has by the address of the
    /// cell.
    pub fn error(self, row: usize, failed: &FailedCells) -> Option<&CellError> {
        failed.find(self.address(row) as u64, 0)
    }

    /// `error` as that of the cell of a row, for [`Cells::error`].
    pub fn failed(self, row: usize, error: CellError) -> Failed {
        Failed { row: self.address(row) as u64, field: 0, error }
    }

    /// # Safety
    /// The row has a readable `T` in its cell.
    #[inline(always)]
    pub unsafe fn read<T: Value>(self, row: usize) -> T {
        // SAFETY: forwarded to the caller.
        unsafe { (self.address(row) as *const T).read_unaligned() }
    }

    /// # Safety
    /// The row has room for a `T` in its cell, which nothing else uses.
    #[inline(always)]
    pub unsafe fn write<T: Value>(self, row: usize, value: T) {
        // SAFETY: forwarded to the caller.
        unsafe { (self.address(row) as *mut T).write_unaligned(value) }
    }

    /// The values of the rows at `positions` when they lie one after another.
    pub(crate) fn run<T: Value>(self, order: Order, positions: &Range<usize>) -> Option<*mut T> {
        let start = self.address(positions.start);
        let is_run = matches!(order, Order::Same(_))
            && self.step == size_of::<T>()
            && start != 0
            && start.is_multiple_of(align_of::<T>());
        is_run.then_some(start as *mut T)
    }

    /// The values of the rows at `positions` as a contiguous slice when they lie one after another.
    ///
    /// # Safety
    /// Every row of `order` at `positions` has a readable `T` in its cell for `'a`.
    #[inline(always)]
    pub(crate) unsafe fn slice<'a, T: Value>(
        self,
        order: Order,
        positions: Range<usize>,
    ) -> Option<&'a [T]> {
        assert!(positions.start <= positions.end && positions.end <= order.len());
        if positions.is_empty() {
            return Some(&[]);
        }
        self.run::<T>(order, &positions).map(|from| {
            // SAFETY: forwarded to the caller.
            unsafe { slice::from_raw_parts(from, positions.len()) }
        })
    }

    /// The values of the rows at `positions`, one after another: those of the cells when
    /// they lie so, else copies in `buffer`.
    ///
    /// # Safety
    /// Every row of `order` has a readable `T` in its cell, which does not change for `'a`.
    #[inline(always)]
    pub unsafe fn values<'a, T: Value>(
        self,
        order: Order,
        positions: Range<usize>,
        buffer: &'a mut Buffer,
    ) -> KernelResult<&'a [T]> {
        assert!(positions.start <= positions.end && positions.end <= order.len());
        if positions.is_empty() {
            return Ok(&[]);
        }
        if let Some(from) = self.run::<T>(order, &positions) {
            // SAFETY: the run is of rows of the order.
            return Ok(unsafe { slice::from_raw_parts(from, positions.len()) });
        }
        // SAFETY: forwarded to the caller.
        unsafe { self.values_gathered(order, positions, buffer) }
    }

    /// Gathers non-contiguous values into `buffer` out of line so callers keep only the
    /// contiguous-slice fast path inline.
    ///
    /// # Safety
    /// As for [`Cells::values`].
    #[inline(never)]
    unsafe fn values_gathered<'a, T: Value>(
        self,
        order: Order,
        positions: Range<usize>,
        buffer: &'a mut Buffer,
    ) -> KernelResult<&'a [T]> {
        let out = buffer.of::<T>(positions.len())?;
        // SAFETY: forwarded to the caller.
        unsafe { self.gather(order, positions, out) };
        Ok(out)
    }

    /// Copies the values of the rows at `positions` to `values`, as many.
    ///
    /// # Safety
    /// Every row of `order` has a readable `T` in its cell.
    #[inline(always)]
    pub unsafe fn gather<T: Value>(self, order: Order, positions: Range<usize>, values: &mut [T]) {
        assert!(positions.end <= order.len() && positions.len() == values.len());
        with_rows!(order, positions, rows => with_step!(self, T, cells => {
            for (row, value) in rows.zip(values) {
                // SAFETY: forwarded to the caller.
                *value = unsafe { cells.read(row) };
            }
        }));
    }

    /// Writes `value` in the cells of the rows at `positions`.
    ///
    /// # Safety
    /// Every row of `order` has room for a `T` in its cell, and nothing else uses those of
    /// the rows at `positions`.
    #[inline(always)]
    pub unsafe fn fill<T: Value>(self, order: Order, positions: Range<usize>, value: T) {
        assert!(positions.end <= order.len());
        with_rows!(order, positions, rows => with_step!(self, T, cells => {
            for row in rows {
                // SAFETY: forwarded to the caller.
                unsafe { cells.write(row, value) };
            }
        }));
    }

    /// Copies `values` to the cells of the rows at `positions`, as many.
    ///
    /// # Safety
    /// Every row of `order` has room for a `T` in its cell, and nothing else uses those of
    /// the rows at `positions`.
    #[inline(always)]
    pub unsafe fn scatter<T: Value>(self, order: Order, positions: Range<usize>, values: &[T]) {
        assert!(positions.end <= order.len() && positions.len() == values.len());
        with_rows!(order, positions, rows => with_step!(self, T, cells => {
            for (row, &value) in rows.zip(values) {
                // SAFETY: forwarded to the caller.
                unsafe { cells.write(row, value) };
            }
        }));
    }

    /// Has `fill` write the values of the rows at `positions`, into `buffer` unless their
    /// cells lie one after another.
    ///
    /// # Safety
    /// As for [`Cells::scatter`]. `fill` reads no value before it writes it.
    #[inline(always)]
    pub unsafe fn write_all<T: Value>(
        self,
        order: Order,
        positions: Range<usize>,
        buffer: &mut Buffer,
        mut fill: impl FnMut(&mut [T]) -> KernelResult<()>,
    ) -> KernelResult<()> {
        assert!(positions.end <= order.len() && positions.start <= positions.end);
        let (run, values) = if positions.is_empty() {
            (None, &mut [][..])
        } else {
            let run = self.run::<T>(order, &positions);
            let values = match run {
                // SAFETY: the run is of rows of the order, whose cells are the caller's alone.
                Some(to) => unsafe { slice::from_raw_parts_mut(to, positions.len()) },
                None => buffer.of::<T>(positions.len())?,
            };
            (run, values)
        };
        fill(values)?;
        if !positions.is_empty() && run.is_none() {
            // SAFETY: forwarded to the caller.
            unsafe { self.scatter(order, positions, values) };
        }
        Ok(())
    }
}

/// The values of a range of positions, one after another: those of the cells when they lie so,
/// else copies. A range that overlaps the last one copies the values that are new alone.
pub struct Stretch {
    cells: Cells,
    pub positions: Range<usize>,
    /// The address of the first value.
    first: usize,
    /// The copies, which start anywhere in it.
    memory: Shared<u64>,
    allocator: QdbAllocator,
}

impl Stretch {
    pub fn new(cells: Cells, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            cells,
            positions: 0..0,
            first: NonNull::<u64>::dangling().as_ptr() as usize,
            memory: Shared::new(0, allocator)?,
            allocator: allocator.clone(),
        })
    }

    pub fn cells(&self) -> Cells {
        self.cells
    }

    /// Has the stretch take the values of other cells from now on.
    pub fn set_cells(&mut self, cells: Cells) {
        self.cells = cells;
        self.positions = 0..0;
        self.first = NonNull::<u64>::dangling().as_ptr() as usize;
    }

    #[inline(always)]
    pub fn has(&self, positions: &Range<usize>) -> bool {
        positions.start >= self.positions.start && positions.end <= self.positions.end
    }

    /// Loads the values of the rows at `positions`, all for one type and one order.
    ///
    /// # Safety
    /// Every row of `order` has a readable `T` in its cell, which does not change as long as the
    /// values are in use.
    #[inline(never)]
    pub unsafe fn load<T: Value>(
        &mut self,
        order: Order,
        positions: Range<usize>,
    ) -> KernelResult<()> {
        assert!(positions.start <= positions.end && positions.end <= order.len());
        if positions.is_empty() {
            (self.first, self.positions) = (NonNull::<T>::dangling().as_ptr() as usize, positions);
            return Ok(());
        }
        if let Some(first) = self.cells.run::<T>(order, &positions) {
            (self.first, self.positions) = (first as usize, positions);
            return Ok(());
        }
        const { assert!(align_of::<T>() <= align_of::<u64>()) };
        let words = |values: usize| (values * size_of::<T>()).div_ceil(8);
        let room = self.memory.len() * 8 / size_of::<T>();
        // the values that stay, and where they are
        let kept = match self.positions.contains(&positions.start) {
            true => self.positions.end.min(positions.end) - positions.start,
            false => 0,
        };
        let from = match kept {
            0 => 0,
            _ => {
                let skipped = positions.start - self.positions.start;
                (self.first - self.memory.address() as usize) / size_of::<T>() + skipped
            }
        };
        let mut at = from;
        if from + positions.len() > room {
            let grown = if 2 * positions.len() <= room {
                None
            } else {
                // twice the room when ranges overlap: a value moves once in a few loads then
                let len = positions.len() * if kept == 0 { 1 } else { 2 };
                Some(Shared::new(words(len), &self.allocator)?)
            };
            let to = grown.as_ref().unwrap_or(&self.memory);
            let values = self.memory.address() as *const T;
            // SAFETY: the values that stay are written, and both memories have room for them.
            unsafe { values.add(from).copy_to(to.address() as *mut T, kept) };
            if let Some(grown) = grown {
                self.memory = grown;
            }
            at = 0;
        }
        let first = self.memory.address() as usize + at * size_of::<T>();
        // SAFETY: the memory has room for all positions and is aligned. `T` allows any bits, and
        // the values are written before anyone reads them.
        let new = unsafe {
            slice::from_raw_parts_mut((first as *mut T).add(kept), positions.len() - kept)
        };
        // SAFETY: forwarded to the caller.
        unsafe {
            self.cells
                .gather(order, positions.start + kept..positions.end, new)
        };
        (self.first, self.positions) = (first, positions);
        Ok(())
    }

    /// The address of the values.
    #[inline(always)]
    pub fn address(&self) -> *const u8 {
        self.first as *const u8
    }

    /// The values of all positions, of the type they were loaded for.
    #[inline(always)]
    pub fn values<T: Value>(&self) -> &[T] {
        if self.positions.is_empty() {
            return &[];
        }
        // SAFETY: `load` left a value for each position there, aligned.
        unsafe { slice::from_raw_parts(self.first as *const T, self.positions.len()) }
    }
}

/// Memory for a few thousand values of any type, which a thread reuses.
pub struct Buffer(AcVec<u64>);

impl Buffer {
    pub fn new(allocator: QdbAllocator) -> Self {
        Self(AcVec::new_in(allocator))
    }

    /// Room for `len` values, which hold what an earlier use left.
    pub fn of<T: Value>(&mut self, len: usize) -> KernelResult<&mut [T]> {
        const { assert!(align_of::<T>() <= align_of::<u64>()) };
        let words = (len * size_of::<T>()).div_ceil(8);
        if self.0.len() < words {
            self.0.clear();
            self.0.resize(words, 0)?;
        }
        // SAFETY: the memory holds `len` values, initialised and aligned.
        Ok(unsafe { slice::from_raw_parts_mut(self.0.as_mut_ptr().cast(), len) })
    }

    /// Room for `len` values, and behind them for `more` words of other ones.
    pub fn of_two<T: Value>(
        &mut self,
        len: usize,
        more: usize,
    ) -> KernelResult<(&mut [T], &mut [u64])> {
        let first = (len * size_of::<T>()).div_ceil(8);
        let (values, more) = self.of::<u64>(first + more)?.split_at_mut(first);
        Ok((values_in(values, len), more))
    }

    /// The first `len` values of the last use, which had as many.
    #[inline(always)]
    pub fn read<T: Value>(&self, len: usize) -> &[T] {
        const { assert!(align_of::<T>() <= align_of::<u64>()) };
        assert!(len * size_of::<T>() <= self.0.len() * 8);
        // SAFETY: as for `of`.
        unsafe { slice::from_raw_parts(self.0.as_ptr().cast(), len) }
    }
}

/// The first `len` values in `words`, which have room for as many.
pub fn values_in<T: Value>(words: &mut [u64], len: usize) -> &mut [T] {
    const { assert!(align_of::<T>() <= align_of::<u64>()) };
    assert!(len * size_of::<T>() <= 8 * words.len());
    // SAFETY: the words hold as many values, initialised and aligned.
    unsafe { slice::from_raw_parts_mut(words.as_mut_ptr().cast(), len) }
}

/// Writes each of `values` to the rows of `out` up to its end, which `ends` tells after `first`.
#[inline(always)]
pub fn repeat<T: Copy>(values: &[T], ends: &[usize], first: usize, out: &mut [T]) {
    let mut start = 0;
    for (&value, &end) in values.iter().zip(ends) {
        let end = end - first;
        out[start..end].fill(value);
        start = end;
    }
}

/// Memory that the tasks of one stage write, each a range of its own, and those of later
/// stages read.
pub struct Shared<T> {
    cells: Box<[UnsafeCell<MaybeUninit<T>>], QdbAllocator>,
}

// SAFETY: the memory hands out nothing but through unsafe methods, whose callers keep
// writers apart from everyone else.
unsafe impl<T: Send> Send for Shared<T> {}
// SAFETY: as above.
unsafe impl<T: Send + Sync> Sync for Shared<T> {}

impl<T: Copy> Shared<T> {
    pub fn new(len: usize, allocator: &QdbAllocator) -> KernelResult<Self> {
        let cells = Box::try_new_uninit_slice_in(len, allocator.clone())?;
        // SAFETY: a cell of memory that is not initialised is as good as the memory.
        let cells = unsafe { cells.assume_init() };
        Ok(Self { cells })
    }

    /// An empty shared buffer owning zero bytes.
    pub fn empty(allocator: &QdbAllocator) -> Self {
        let cells: Box<[UnsafeCell<MaybeUninit<T>>; 0], QdbAllocator> =
            Box::new_in([], allocator.clone());
        Self { cells }
    }

    /// Bytes currently allocated for this buffer.
    pub fn allocated_bytes(&self) -> usize {
        self.cells.len() * size_of::<T>()
    }

    pub fn len(&self) -> usize {
        self.cells.len()
    }

    pub fn is_empty(&self) -> bool {
        self.cells.is_empty()
    }

    /// Makes room for `len` values, which loses those it has if there is none.
    pub fn reserve(&mut self, len: usize, allocator: &QdbAllocator) -> KernelResult<()> {
        if self.len() < len {
            *self = Self::new(len.next_power_of_two(), allocator)?;
        }
        Ok(())
    }

    /// The address of the first value.
    pub fn address(&self) -> u64 {
        self.cells.as_ptr() as u64
    }

    /// The memory of `range` to write.
    ///
    /// # Safety
    /// Nothing else uses the range. What the caller does not write stays uninitialised,
    /// and `T` allows any bits.
    #[allow(clippy::mut_from_ref)]
    pub unsafe fn write(&self, range: Range<usize>) -> KernelResult<&mut [T]> {
        let cells = self.cells.get(range).ok_or_else(outside)?;
        let start = UnsafeCell::raw_get(cells.as_ptr()).cast::<T>();
        // SAFETY: the cells are live, and the range is the caller's alone.
        Ok(unsafe { slice::from_raw_parts_mut(start, cells.len()) })
    }

    /// Writes the value at `at`.
    ///
    /// # Safety
    /// `at` is smaller than the length, and nothing else uses the value.
    #[inline(always)]
    pub unsafe fn put(&self, at: usize, value: T) {
        // SAFETY: forwarded to the caller.
        unsafe {
            UnsafeCell::raw_get(self.cells.as_ptr().add(at))
                .cast::<T>()
                .write(value)
        };
    }

    /// Reads the value at `at`.
    ///
    /// # Safety
    /// `at` is smaller than the length, the value was written, and nothing writes it any more.
    #[inline(always)]
    pub unsafe fn get_ref(&self, at: usize) -> &T {
        // SAFETY: forwarded to the caller.
        unsafe { &*UnsafeCell::raw_get(self.cells.as_ptr().add(at)).cast::<T>() }
    }

    /// All values.
    ///
    /// # Safety
    /// They are written, and nothing writes them any more.
    pub unsafe fn read(&self) -> &[T] {
        // SAFETY: forwarded to the caller.
        unsafe { self.first(self.len()) }
    }

    /// The first `len` values, or all.
    ///
    /// # Safety
    /// As for [`Shared::read`], of these values.
    pub unsafe fn first(&self, len: usize) -> &[T] {
        let start = UnsafeCell::raw_get(self.cells.as_ptr()).cast::<T>();
        // SAFETY: forwarded to the caller.
        unsafe { slice::from_raw_parts(start, len.min(self.len())) }
    }
}

#[cold]
fn outside() -> KernelError {
    KernelError::invalid("a task writes outside of the memory of its stage")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn empty_ranges_with_null_base_never_form_null_slices() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();
        let null_cells = Cells::column(0, size_of::<i64>());
        let order = Order::Same(0);

        // Cells::run rejects start == 0 even when step == size_of::<T>() and Order::Same.
        assert!(null_cells.run::<i64>(order, &(0..0)).is_none());

        // Cells::slice on empty range returns Some(&[]) with a non-null pointer.
        let sliced = unsafe { null_cells.slice::<i64>(order, 0..0) }.unwrap();
        assert!(sliced.is_empty());
        assert_ne!(sliced.as_ptr().addr(), 0);

        // Cells::values on empty range returns Ok(&[]) with a non-null pointer.
        let mut buf = Buffer::new(alloc.clone());
        let vals = unsafe { null_cells.values::<i64>(order, 0..0, &mut buf) }.unwrap();
        assert!(vals.is_empty());
        assert_ne!(vals.as_ptr().addr(), 0);

        // Cells::write_all invokes `fill` with a non-null empty slice and does not scatter.
        let mut called = false;
        unsafe {
            null_cells
                .write_all::<i64>(order, 0..0, &mut buf, |out| {
                    called = true;
                    assert!(out.is_empty());
                    assert_ne!(out.as_mut_ptr().addr(), 0);
                    Ok(())
                })
                .unwrap();
        }
        assert!(called);

        // Stretch::load on empty range leaves a non-null aligned address and empty slice.
        let mut stretch = Stretch::new(null_cells, &alloc).unwrap();
        assert!(!stretch.address().is_null());
        unsafe { stretch.load::<i64>(order, 0..0) }.unwrap();
        assert!(!stretch.address().is_null());
        assert_eq!(stretch.address() as usize % align_of::<i64>(), 0);
        assert!(stretch.values::<i64>().is_empty());

        // Also test empty sub-range at non-zero start on non-empty Order::Same.
        let non_empty_order = Order::Same(4);
        let non_null_data = [10i64, 20, 30, 40];
        let live_cells = Cells::column(non_null_data.as_ptr() as u64, size_of::<i64>());
        assert!(live_cells.run::<i64>(non_empty_order, &(2..4)).is_some());
        let empty_mid =
            unsafe { live_cells.values::<i64>(non_empty_order, 2..2, &mut buf) }.unwrap();
        assert!(empty_mid.is_empty());
        unsafe { stretch.load::<i64>(non_empty_order, 2..2) }.unwrap();
        assert!(!stretch.address().is_null());
        assert!(stretch.values::<i64>().is_empty());
        stretch.set_cells(live_cells);
        assert!(!stretch.address().is_null());
        unsafe { stretch.load::<i64>(non_empty_order, 1..3) }.unwrap();
        assert_eq!(stretch.values::<i64>(), &[20, 30]);

        drop((stretch, buf));
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
