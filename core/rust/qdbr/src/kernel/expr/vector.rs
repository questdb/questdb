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

//! The values of one instruction for the rows of a batch, and the selections
//! of rows that instructions evaluate over.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::arena::Arena;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::view::View;
use std::mem::{align_of, size_of};
use std::slice;

/// The widest fixed-width value: LONG256 and DECIMAL256.
pub const MAX_WIDTH: usize = 32;

/// A plain value a vector holds: every bit pattern of the type is a valid
/// value, so a vector can hand out slices of memory it did not write.
///
/// # Safety
/// The type has no padding, no invalid bit patterns and no drop glue.
pub unsafe trait Value: Copy + Default + 'static {}

// SAFETY: integers and floats accept every bit pattern.
unsafe impl Value for u8 {}
unsafe impl Value for i8 {}
unsafe impl Value for u16 {}
unsafe impl Value for i16 {}
unsafe impl Value for u32 {}
unsafe impl Value for i32 {}
unsafe impl Value for u64 {}
unsafe impl Value for i64 {}
unsafe impl Value for f32 {}
unsafe impl Value for f64 {}
unsafe impl Value for [u64; 2] {}
unsafe impl Value for [u64; 4] {}

/// The values of one instruction: either one value for every row of the batch
/// (dense), or one value that every row shares (scalar). A value of a type
/// whose values vary in size is a [`View`], and the vector's arena holds what
/// its instruction computes for the views to point at.
///
/// A vector reads either its own storage or memory it borrows for the
/// duration of one evaluation, such as a column of the batch that needs no
/// conversion. Its own storage grows with the allocator of the state and is
/// reused from batch to batch, so a batch allocates nothing once the
/// storage reached the batch size. Fresh storage is zeroed, so a dense
/// vector never exposes uninitialised memory, even at rows its kernel did
/// not compute.
pub struct Vector {
    width: usize,
    is_scalar: bool,
    rows: usize,
    ptr: *const u8,
    owned: AcVec<u64>,
    /// What the vector's views point at, when its instruction computed it,
    /// see [`crate::kernel::expr::arena`].
    arena: Arena,
    /// The dictionary of SYMBOL keys, when the batch has one.
    symbols: Option<Symbols>,
}

impl Vector {
    pub fn new(width: usize, allocator: QdbAllocator) -> Self {
        Self {
            width,
            is_scalar: false,
            rows: 0,
            ptr: std::ptr::null(),
            owned: AcVec::new_in(allocator.clone()),
            arena: Arena::new(allocator),
            symbols: None,
        }
    }

    pub fn width(&self) -> usize {
        self.width
    }

    pub fn is_scalar(&self) -> bool {
        self.is_scalar
    }

    /// The dictionary of the keys, for a vector of SYMBOL values; none when
    /// the batch brought none, as for a column it does not have.
    pub fn symbols(&self) -> Option<&Symbols> {
        self.symbols.as_ref()
    }

    /// Sets the dictionary of the keys the vector holds.
    pub fn set_symbols(&mut self, symbols: Option<Symbols>) {
        self.symbols = symbols;
    }

    /// The number of values: the rows of the batch for a dense vector, one
    /// for a scalar.
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// Whether the values are this vector's own storage rather than memory
    /// it borrows.
    pub fn is_owned(&self) -> bool {
        self.ptr == self.owned.as_ptr() as *const u8
    }

    /// Whether the vector's own storage holds a scalar, which it does until its
    /// instruction evaluates again: nothing else writes the vector.
    pub fn holds_scalar(&self) -> bool {
        self.is_scalar && self.is_owned()
    }

    /// The values, as a slice of `T`.
    pub fn values<T: Value>(&self) -> KernelResult<&[T]> {
        self.check::<T>()?;
        if self.rows == 0 {
            return Ok(&[]);
        }
        // SAFETY: `check` proved width and alignment; the vector's storage,
        // or the memory it borrows, holds `rows` values of `width` bytes.
        Ok(unsafe { slice::from_raw_parts(self.ptr as *const T, self.rows) })
    }

    /// The value every row shares, for a scalar vector, or the first value
    /// of a dense one.
    pub fn first<T: Value>(&self) -> KernelResult<T> {
        self.values::<T>()?
            .first()
            .copied()
            .ok_or_else(|| KernelError::invalid("an empty vector has no value"))
    }

    /// The values as a kernel that computes row by row reads them, in a
    /// batch of `rows` rows.
    pub fn per_row<T: Value>(&self, rows: usize) -> KernelResult<PerRow<'_, T>> {
        if self.is_scalar {
            return Ok(PerRow::Shared(self.first::<T>()?));
        }
        let values = self.values::<T>()?;
        if values.len() != rows {
            return Err(KernelError::invalid(format!(
                "an operand of {} rows in a batch of {rows}",
                values.len()
            )));
        }
        Ok(PerRow::Each(values))
    }

    /// The raw bytes of the values.
    pub fn bytes(&self) -> &[u8] {
        if self.rows == 0 || self.ptr.is_null() {
            return &[];
        }
        // SAFETY: the vector holds `rows * width` readable bytes.
        unsafe { slice::from_raw_parts(self.ptr, self.rows * self.width) }
    }

    /// Makes the vector dense over `rows` rows of its own storage and returns
    /// that storage. Values of rows no kernel writes keep whatever an earlier
    /// batch left, never uninitialised memory.
    pub fn dense<T: Value>(&mut self, rows: usize) -> KernelResult<&mut [T]> {
        self.check_width::<T>()?;
        self.reserve(rows)?;
        self.ptr = self.owned.as_ptr() as *const u8;
        self.rows = rows;
        self.is_scalar = false;
        // SAFETY: `reserve` made the storage hold `rows` values of `width`
        // bytes, aligned to 8, and `T` is `width` bytes wide.
        Ok(unsafe { slice::from_raw_parts_mut(self.owned.as_mut_ptr() as *mut T, rows) })
    }

    /// Makes the vector dense over `rows` rows of its own storage and returns
    /// that storage as bytes, `width` per row.
    pub fn dense_bytes(&mut self, rows: usize) -> KernelResult<&mut [u8]> {
        self.reserve(rows)?;
        self.ptr = self.owned.as_ptr() as *const u8;
        self.rows = rows;
        self.is_scalar = false;
        Ok(self.storage_mut(rows))
    }

    /// Makes the vector dense over `rows` rows of views, and returns them with
    /// the arena for the values they point at.
    pub fn views(&mut self, rows: usize) -> KernelResult<(&mut [View], &mut Arena)> {
        self.dense::<View>(rows)?;
        // SAFETY: `dense` made the storage hold `rows` views; the arena is
        // another field.
        let views =
            unsafe { slice::from_raw_parts_mut(self.owned.as_mut_ptr() as *mut View, rows) };
        Ok((views, &mut self.arena))
    }

    /// Empties the arena, which ends the values that views point at, and forgets
    /// memory the vector borrowed or lent: only a state that starts an
    /// evaluation, or a piece of a batch, calls it.
    pub fn begin(&mut self) {
        self.arena.clear();
        if !self.is_owned() {
            self.ptr = std::ptr::null();
            self.rows = 0;
            self.is_scalar = false;
            self.symbols = None;
        }
    }

    /// The views the vector holds, with the arena it keeps texts in.
    pub fn texts(&mut self) -> KernelResult<(&[View], &mut Arena)> {
        self.check::<View>()?;
        let views = if self.rows == 0 {
            &[]
        } else {
            // SAFETY: as for `values`; the arena is another field.
            unsafe { slice::from_raw_parts(self.ptr as *const View, self.rows) }
        };
        Ok((views, &mut self.arena))
    }

    /// Exchanges the arena for `other`. The values of both stay where they are.
    pub fn exchange_arena(&mut self, other: &mut Arena) {
        std::mem::swap(&mut self.arena, other);
    }

    /// Exchanges the vector's own storage for `other`. The values of both stay
    /// where they are.
    pub fn exchange_storage(&mut self, other: &mut AcVec<u64>) {
        std::mem::swap(&mut self.owned, other);
    }

    /// Copies values the vector borrows into its own storage.
    pub fn own(&mut self) -> KernelResult<()> {
        if self.is_owned() {
            return Ok(());
        }
        let is_scalar = std::mem::replace(&mut self.is_scalar, false);
        self.materialize(self.rows)?;
        self.is_scalar = is_scalar;
        Ok(())
    }

    /// Makes a dense vector of one row the scalar of its value.
    pub fn share_first(&mut self) -> KernelResult<()> {
        if self.rows != 1 {
            return Err(KernelError::invalid(format!(
                "{} values cannot be one every row shares",
                self.rows
            )));
        }
        self.is_scalar = true;
        Ok(())
    }

    /// Makes the vector a scalar holding `value`.
    pub fn set_scalar<T: Value>(&mut self, value: T) -> KernelResult<()> {
        let values = self.dense::<T>(1)?;
        values[0] = value;
        self.is_scalar = true;
        Ok(())
    }

    /// Copies the raw bytes of a scalar into the vector, which becomes that
    /// scalar.
    pub fn set_scalar_bytes(&mut self, bytes: &[u8]) -> KernelResult<()> {
        if bytes.len() != self.width {
            return Err(KernelError::invalid(format!(
                "a scalar of {} bytes cannot fill a vector of width {}",
                bytes.len(),
                self.width
            )));
        }
        self.reserve(1)?;
        // SAFETY: the storage holds at least `width` bytes.
        let storage =
            unsafe { slice::from_raw_parts_mut(self.owned.as_mut_ptr() as *mut u8, self.width) };
        storage.copy_from_slice(bytes);
        self.ptr = self.owned.as_ptr() as *const u8;
        self.rows = 1;
        self.is_scalar = true;
        Ok(())
    }

    /// Makes the vector read `rows` values of memory it does not own, for one
    /// evaluation.
    ///
    /// # Safety
    /// `ptr` points at `rows * width` readable bytes, aligned to the width's
    /// natural alignment (up to 8), that stay valid and unchanged for the
    /// evaluation.
    pub unsafe fn borrow(&mut self, ptr: *const u8, rows: usize, is_scalar: bool) {
        self.ptr = ptr;
        self.rows = rows;
        self.is_scalar = is_scalar;
    }

    /// Makes a dense vector of `rows` rows from this one in its own storage:
    /// a scalar repeats its value, borrowed memory is copied. Does nothing to
    /// a dense vector that owns its values.
    pub fn materialize(&mut self, rows: usize) -> KernelResult<()> {
        if self.is_owned() && !self.is_scalar && self.rows == rows {
            return Ok(());
        }
        let width = self.width;
        if self.is_scalar {
            let mut value = [0u8; MAX_WIDTH];
            let value = value
                .get_mut(..width)
                .ok_or_else(|| KernelError::invalid(format!("no vector is {width} bytes wide")))?;
            value.copy_from_slice(self.bytes());
            self.reserve(rows)?;
            let storage = self.storage_mut(rows);
            for target in storage.chunks_exact_mut(width) {
                target.copy_from_slice(value);
            }
        } else if !self.is_owned() {
            let source = self.ptr;
            let count = self.rows.min(rows) * width;
            self.reserve(rows)?;
            let storage = self.storage_mut(rows);
            if count > 0 {
                // SAFETY: the borrowed memory holds `rows * width` readable
                // bytes and never overlaps the vector's own storage.
                unsafe { std::ptr::copy_nonoverlapping(source, storage.as_mut_ptr(), count) };
            }
        } else {
            self.reserve(rows)?;
        }
        self.ptr = self.owned.as_ptr() as *const u8;
        self.rows = rows;
        self.is_scalar = false;
        Ok(())
    }

    /// The first `rows` values of the vector's own storage, as bytes, after a
    /// [`Vector::reserve`] of at least `rows`.
    fn storage_mut(&mut self, rows: usize) -> &mut [u8] {
        let bytes = (rows * self.width).min(self.owned.len() * 8);
        // SAFETY: the storage holds `owned.len() * 8` initialised bytes.
        unsafe { slice::from_raw_parts_mut(self.owned.as_mut_ptr() as *mut u8, bytes) }
    }

    /// The bytes the arena allocated.
    pub fn allocated(&self) -> usize {
        self.arena.allocated()
    }

    /// The bytes the values of the last batch take in the arena.
    pub fn arena_bytes(&self) -> usize {
        self.arena.taken()
    }

    fn reserve(&mut self, rows: usize) -> KernelResult<()> {
        let bytes = rows
            .checked_mul(self.width)
            .ok_or_else(|| KernelError::invalid("vector size overflows"))?;
        let words = bytes.div_ceil(8).max(1);
        if self.owned.len() < words {
            let source = self.ptr;
            let was_owned = self.is_owned();
            self.owned.resize(words, 0)?;
            if was_owned && !source.is_null() {
                // The storage moved: the vector now reads its new address.
                self.ptr = self.owned.as_ptr() as *const u8;
            }
        }
        Ok(())
    }

    fn check_width<T: Value>(&self) -> KernelResult<()> {
        if size_of::<T>() != self.width {
            return Err(KernelError::invalid(format!(
                "a vector of width {} read as values of {} bytes",
                self.width,
                size_of::<T>()
            )));
        }
        Ok(())
    }

    fn check<T: Value>(&self) -> KernelResult<()> {
        self.check_width::<T>()?;
        if self.rows > 0
            && (self.ptr.is_null() || !(self.ptr as usize).is_multiple_of(align_of::<T>()))
        {
            return Err(KernelError::invalid(format!(
                "a vector of width {} at a null or misaligned address",
                self.width
            )));
        }
        Ok(())
    }
}

/// The values of an operand of a kernel that computes row by row.
#[derive(Copy, Clone)]
pub enum PerRow<'a, T> {
    /// One value every row shares.
    Shared(T),
    /// One value per row.
    Each(&'a [T]),
}

impl<T: Value> PerRow<'_, T> {
    /// The value of `row`; a row past the batch, which no selection holds,
    /// reads the default.
    #[inline(always)]
    pub fn at(&self, row: usize) -> T {
        match self {
            PerRow::Shared(value) => *value,
            PerRow::Each(values) => values.get(row).copied().unwrap_or_default(),
        }
    }
}

/// The rows of a batch an instruction evaluates: all of them, or a list of
/// ascending row indexes.
#[derive(Copy, Clone)]
pub enum Sel<'a> {
    All(usize),
    Rows(&'a [u32]),
}

impl Sel<'_> {
    pub fn len(&self) -> usize {
        match self {
            Sel::All(rows) => *rows,
            Sel::Rows(rows) => rows.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The selected row at `index`, which is less than [`Sel::len`].
    #[inline(always)]
    pub fn row(&self, index: usize) -> usize {
        match self {
            Sel::All(_) => index,
            Sel::Rows(rows) => rows[index] as usize,
        }
    }

    /// Calls `f` with each selected row, in ascending order.
    #[inline(always)]
    pub fn for_each(&self, mut f: impl FnMut(usize)) {
        match self {
            Sel::All(rows) => (0..*rows).for_each(f),
            Sel::Rows(rows) => rows.iter().for_each(|&row| f(row as usize)),
        }
    }

    /// Calls `f` with each selected row, in ascending order, until `f`
    /// fails.
    #[inline(always)]
    pub fn try_for_each(&self, mut f: impl FnMut(usize) -> KernelResult<()>) -> KernelResult<()> {
        match self {
            Sel::All(rows) => (0..*rows).try_for_each(f),
            Sel::Rows(rows) => rows.iter().try_for_each(|&row| f(row as usize)),
        }
    }
}
