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
use crate::kernel::lists::{renew_room, Excess, Renew};
use std::mem::{align_of, size_of};
use std::ops::Deref;
use std::slice;

/// The widest fixed-width value: LONG256 and DECIMAL256.
pub const MAX_WIDTH: usize = 32;
/// The byte that a debug build fills memory with whose values no one may read, see
/// [`Vector::poison`].
pub const POISON: u8 = 0xA5;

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
/// whose values vary in size is a [`View`], which points at memory of others.
///
/// A vector reads the memory it borrows for the duration of one evaluation, such as
/// a column of the batch that needs no conversion, or its room: memory that its owner
/// lends it to write to, such as a register of the state, see
/// [`crate::kernel::expr::registers`]. The room never grows: whoever has a kernel write
/// the vector lends it room for the rows of the batch before. All of it is
/// initialised, so a dense vector never exposes memory that is not, even at rows its
/// kernel did not compute. Those hold anything.
pub struct Vector {
    ptr: *const u8,
    rows: usize,
    room: *mut u8,
    /// The values the room holds.
    room_rows: usize,
    /// The bytes of a value of the type.
    width: usize,
    is_scalar: bool,
    /// Whether every reader of the values takes compact ones, see [`Vector::try_compact`].
    is_compactable: bool,
    /// Whether the values are compact.
    is_compact: bool,
    /// How many batches more have no compact values.
    wide_batches: u8,
    /// The dictionary of SYMBOL keys, when the batch has one.
    symbols: Option<Symbols>,
}

/// How many batches have wide values after one whose values were not compact.
const WIDE_BATCHES: u8 = 15;

#[cold]
#[inline(never)]
fn bad_per_row(got: usize, rows: usize) -> KernelError {
    KernelError::invalid(format!("an operand of {got} rows in a batch of {rows}"))
}

impl Vector {
    /// A vector of no values, which has no room.
    pub const fn new(width: usize) -> Self {
        Self {
            ptr: std::ptr::null(),
            rows: 0,
            room: std::ptr::null_mut(),
            room_rows: 0,
            width,
            is_scalar: false,
            is_compactable: false,
            is_compact: false,
            wide_batches: 0,
            symbols: None,
        }
    }

    /// The vector, for decimals all of whose readers take compact ones.
    pub const fn compactable(self) -> Self {
        Self { is_compactable: true, ..self }
    }

    /// The vector as it was before it had room.
    pub fn without_room(&self) -> Self {
        Self {
            is_compactable: self.is_compactable,
            wide_batches: self.wide_batches,
            ..Self::new(self.width)
        }
    }

    /// The bytes of a value.
    pub fn width(&self) -> usize {
        if self.is_compact {
            size_of::<i64>()
        } else {
            self.width
        }
    }

    /// The bytes that the room has for a value.
    pub fn room_width(&self) -> usize {
        self.width
    }

    /// Whether the values are those of a decimal of 128 or 256 bits in 64 bits each, as a
    /// DECIMAL64 stores them. Each is NULL or between -2^62 and 2^62.
    pub fn is_compact(&self) -> bool {
        self.is_compact
    }

    /// Whether every reader of the values takes compact ones.
    pub fn is_compactable(&self) -> bool {
        self.is_compactable && self.width > size_of::<i64>()
    }

    /// Sets whether every reader of the values takes compact ones.
    pub fn set_compactable(&mut self, is_compactable: bool) {
        self.is_compactable = is_compactable;
    }

    /// Makes the vector hold compact 64-bit decimals without consulting [`Vector::wide_batches`],
    /// for a column that already stores them compact.
    pub fn force_compact(&mut self) {
        if self.is_compactable() {
            self.is_compact = true;
        }
    }

    /// Clears the compact flag so the vector uses the width of its type.
    pub fn clear_compact(&mut self) {
        self.is_compact = false;
    }

    /// Whether the values of the next kernel that writes the vector can be compact, which they
    /// then are. The type of a decimal tells the digits that a value can have, which are often
    /// many more than those of any value there is: a kernel that computes in 64 bits, and finds
    /// out as it does whether each value has room, spares itself and every reader the wide
    /// numbers. Where one has none, it calls [`Vector::refuse_compact`] and starts again.
    pub fn try_compact(&mut self) -> bool {
        if self.wide_batches > 0 {
            self.wide_batches -= 1;
        } else {
            self.is_compact = self.is_compactable && self.width > size_of::<i64>();
        }
        self.is_compact
    }

    /// Makes the values take the bytes of their type after all, and those of some batches
    /// more, which likely have such a value too.
    pub fn refuse_compact(&mut self) {
        self.is_compact = false;
        self.wide_batches = WIDE_BATCHES;
    }

    /// Prepares for the next kernel that writes the vector.
    pub fn begin_write(&mut self) {
        self.is_compact = false;
        self.poison();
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

    /// Lends the vector room for `rows` values at `room`, and forgets the values in the
    /// room it had.
    ///
    /// # Safety
    /// Until the vector receives another room or is written and read for the last
    /// time, the memory holds `rows` values of its width, is initialised and aligned to
    /// 8 bytes, and nothing else writes it while the vector has values there, nor reads
    /// it while the vector writes them.
    pub unsafe fn lend(&mut self, room: *mut u8, rows: usize) {
        if self.is_in_room() {
            self.clear();
        }
        self.room = room;
        self.room_rows = rows;
    }

    /// Releases the vector's room, forgetting its values when they lie there while
    /// preserving any values borrowed from external memory.
    pub fn drop_room(&mut self) {
        if self.is_in_room() {
            self.clear();
        }
        self.room = std::ptr::null_mut();
        self.room_rows = 0;
    }

    /// Overwrites the room, in a build that tests run, so that they notice a reader of a row
    /// that no kernel computed.
    fn poison(&mut self) {
        if cfg!(debug_assertions) && self.width > 0 && !self.room.is_null() {
            // SAFETY: the room holds as many values.
            unsafe { std::ptr::write_bytes(self.room, POISON, self.room_rows * self.width) };
        }
    }

    /// Forgets the values.
    pub fn clear(&mut self) {
        self.ptr = std::ptr::null();
        self.rows = 0;
        self.is_scalar = false;
        self.is_compact = false;
        self.symbols = None;
    }

    /// Whether the vector has room for `rows` values.
    pub fn has_room(&self, rows: usize) -> bool {
        rows <= self.room_rows
    }

    /// Whether the values are in the vector's room rather than in memory it borrows.
    pub fn is_in_room(&self) -> bool {
        !self.room.is_null() && self.ptr == self.room
    }

    /// The values, as a slice of `T`.
    pub fn values<T: Value>(&self) -> KernelResult<&[T]> {
        self.check::<T>()?;
        if self.rows == 0 {
            return Ok(&[]);
        }
        // SAFETY: `check` proved width and alignment; the vector's room,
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
    #[inline(always)]
    pub fn per_row<T: Value>(&self, rows: usize) -> KernelResult<PerRow<'_, T>> {
        if self.is_scalar {
            return Ok(PerRow::Shared(self.first::<T>()?));
        }
        let values = self.values::<T>()?;
        if values.len() != rows {
            return Err(bad_per_row(values.len(), rows));
        }
        Ok(PerRow::Each(values))
    }

    /// The raw bytes of the values.
    pub fn bytes(&self) -> &[u8] {
        if self.rows == 0 || self.ptr.is_null() {
            return &[];
        }
        // SAFETY: the vector holds `rows * width` readable bytes.
        unsafe { slice::from_raw_parts(self.ptr, self.rows * self.width()) }
    }

    /// Makes the vector dense over `rows` rows of its room and returns them. Values of
    /// rows no kernel writes hold anything.
    pub fn dense<T: Value>(&mut self, rows: usize) -> KernelResult<&mut [T]> {
        self.check_width::<T>()?;
        self.fill_room(rows)?;
        if rows == 0 {
            return Ok(&mut []);
        }
        // SAFETY: the room holds `rows` values of `width` bytes, aligned to 8, and
        // `T` is `width` bytes wide.
        Ok(unsafe { slice::from_raw_parts_mut(self.room as *mut T, rows) })
    }

    /// Makes the vector dense over `rows` rows of its room and returns them as bytes,
    /// `width` per row.
    pub fn dense_bytes(&mut self, rows: usize) -> KernelResult<&mut [u8]> {
        self.fill_room(rows)?;
        if rows == 0 {
            return Ok(&mut []);
        }
        // SAFETY: the room holds `rows` values of `width` bytes.
        Ok(unsafe { slice::from_raw_parts_mut(self.room, rows * self.width()) })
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
        if bytes.len() != self.width() {
            return Err(KernelError::invalid(format!(
                "a scalar of {} bytes cannot fill a vector of width {}",
                bytes.len(),
                self.width()
            )));
        }
        self.dense_bytes(1)?.copy_from_slice(bytes);
        self.is_scalar = true;
        Ok(())
    }

    /// Makes the vector read `rows` values of memory that is not its room, for one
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
        self.is_compact = false;
    }

    /// Makes the vector read `rows` compact 64-bit decimal values of memory that is not its
    /// room, for one evaluation.
    ///
    /// # Safety
    /// `ptr` points at `rows * 8` readable bytes, aligned to 8, that stay valid and unchanged for
    /// the evaluation, and the vector holds decimals wider than 64 bits.
    pub unsafe fn borrow_compact(&mut self, ptr: *const u8, rows: usize, is_scalar: bool) {
        self.ptr = ptr;
        self.rows = rows;
        self.is_scalar = is_scalar;
        self.is_compact = true;
    }

    /// Makes the vector read the values of `other`.
    ///
    /// # Safety
    /// The memory of `other` stays valid and unchanged for as long as anything reads this
    /// vector.
    pub unsafe fn alias(&mut self, other: &Vector) {
        self.ptr = other.ptr;
        self.rows = other.rows;
        self.is_scalar = other.is_scalar;
        self.is_compact = other.is_compact;
        self.symbols = other.symbols;
    }

    /// Copies values the vector borrows into its room.
    pub fn own(&mut self) -> KernelResult<()> {
        if self.is_in_room() {
            return Ok(());
        }
        let is_scalar = std::mem::replace(&mut self.is_scalar, false);
        self.materialize(self.rows)?;
        self.is_scalar = is_scalar;
        Ok(())
    }

    /// Makes a dense vector of `rows` rows from this one in its room: a scalar
    /// repeats its value, borrowed memory is copied. Does nothing to a dense vector
    /// whose values are there.
    pub fn materialize(&mut self, rows: usize) -> KernelResult<()> {
        if self.is_in_room() && !self.is_scalar && self.rows == rows {
            return Ok(());
        }
        let width = self.width();
        if self.is_scalar {
            let mut value = [0u8; MAX_WIDTH];
            let value = value
                .get_mut(..width)
                .ok_or_else(|| KernelError::invalid(format!("no vector is {width} bytes wide")))?;
            value.copy_from_slice(self.bytes());
            for target in self.dense_bytes(rows)?.chunks_exact_mut(width) {
                target.copy_from_slice(value);
            }
        } else if self.is_in_room() {
            self.fill_room(rows)?;
        } else {
            let source = self.ptr;
            let count = self.rows.min(rows) * width;
            let room = self.dense_bytes(rows)?;
            if count > 0 {
                // SAFETY: the borrowed memory holds `rows * width` readable
                // bytes and never overlaps the vector's room.
                unsafe { std::ptr::copy_nonoverlapping(source, room.as_mut_ptr(), count) };
            }
        }
        Ok(())
    }

    /// Makes the values the first `rows` of the room.
    #[inline]
    fn fill_room(&mut self, rows: usize) -> KernelResult<()> {
        if !self.has_room(rows) {
            return Err(self.no_room(rows));
        }
        self.ptr = self.room;
        self.rows = rows;
        self.is_scalar = false;
        Ok(())
    }

    #[cold]
    fn no_room(&self, rows: usize) -> KernelError {
        KernelError::invalid(format!(
            "no room for {rows} values of {} bytes [room={}]",
            self.width, self.room_rows
        ))
    }

    fn check_width<T: Value>(&self) -> KernelResult<()> {
        if size_of::<T>() != self.width() {
            return Err(KernelError::invalid(format!(
                "a vector of width {} read as values of {} bytes",
                self.width(),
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
                self.width()
            )));
        }
        Ok(())
    }
}

/// A [`Vector`] with memory of its own, for values that belong to no evaluation of a
/// program. The memory grows with the values and stays for the next ones, so that once
/// it reached the size of a batch, a batch allocates nothing.
pub struct OwnedVector {
    /// Its room is `storage`.
    vector: Vector,
    storage: AcVec<u64>,
    /// What the views point at that a kernel computed, see
    /// [`crate::kernel::expr::arena`].
    arena: Arena,
}

impl Deref for OwnedVector {
    type Target = Vector;

    fn deref(&self) -> &Vector {
        &self.vector
    }
}

impl Renew for OwnedVector {
    fn renew(&mut self, excess: &mut Excess) {
        self.vector.clear();
        renew_room(&mut self.storage, excess);
        if self.storage.is_empty() {
            self.vector = self.vector.without_room();
        }
        self.arena.renew(excess);
    }
}

impl OwnedVector {
    /// As [`Renew::renew`], for a vector that an object with another allocator may have swapped for
    /// its own, see [`renew_swapped`](crate::kernel::lists::renew_swapped).
    pub fn renew_swapped(&mut self, allocator: &QdbAllocator, excess: &mut Excess) {
        if self.storage.allocator().shares_accounts(allocator) {
            self.renew(excess);
        } else {
            *self = Self::new(self.vector.width, allocator.clone());
        }
    }

    pub fn new(width: usize, allocator: QdbAllocator) -> Self {
        Self {
            vector: Vector::new(width),
            storage: AcVec::new_in(allocator.clone()),
            arena: Arena::new(allocator),
        }
    }

    /// An owned vector for decimals all of whose readers take compact ones.
    pub fn compactable(width: usize, allocator: QdbAllocator) -> Self {
        Self {
            vector: Vector::new(width).compactable(),
            storage: AcVec::new_in(allocator.clone()),
            arena: Arena::new(allocator),
        }
    }

    pub fn allocator(&self) -> &QdbAllocator {
        self.storage.allocator()
    }

    pub fn arena(&self) -> &Arena {
        &self.arena
    }

    /// The vector with room for `rows` values. The values it has stay.
    pub fn with_room(&mut self, rows: usize) -> KernelResult<&mut Vector> {
        let vector = &mut self.vector;
        let words = rows
            .checked_mul(vector.width)
            .ok_or_else(|| KernelError::invalid("vector size overflows"))?
            .div_ceil(8)
            .max(1);
        if self.storage.len() < words {
            let is_in_room = vector.is_in_room();
            self.storage.resize(words, 0)?;
            vector.room = self.storage.as_mut_ptr() as *mut u8;
            if is_in_room {
                // the storage moved
                vector.ptr = vector.room;
            }
        }
        vector.room_rows = (self.storage.len() * 8)
            .checked_div(vector.width)
            .unwrap_or(usize::MAX);
        Ok(vector)
    }

    /// The vector as it is, for one who lends it memory to read.
    pub fn vector_mut(&mut self) -> &mut Vector {
        &mut self.vector
    }

    /// As [`Vector::dense`], in memory that grows.
    pub fn dense<T: Value>(&mut self, rows: usize) -> KernelResult<&mut [T]> {
        self.with_room(rows)?.dense(rows)
    }

    /// As [`Vector::dense_bytes`], in memory that grows.
    pub fn dense_bytes(&mut self, rows: usize) -> KernelResult<&mut [u8]> {
        self.with_room(rows)?.dense_bytes(rows)
    }

    /// Makes the vector dense over `rows` rows of views, and returns them with
    /// the arena for the values they point at.
    pub fn views(&mut self, rows: usize) -> KernelResult<(&mut [View], &mut Arena)> {
        self.with_room(rows)?;
        Ok((self.vector.dense(rows)?, &mut self.arena))
    }

    /// As [`Vector::set_scalar`], in memory that grows.
    pub fn set_scalar<T: Value>(&mut self, value: T) -> KernelResult<()> {
        self.with_room(1)?.set_scalar(value)
    }

    /// As [`Vector::own`], in memory that grows.
    pub fn own(&mut self) -> KernelResult<()> {
        self.with_room(self.vector.rows)?.own()
    }

    /// As [`Vector::materialize`], in memory that grows.
    pub fn materialize(&mut self, rows: usize) -> KernelResult<()> {
        self.with_room(rows)?.materialize(rows)
    }

    /// Empties the arena, which ends the values that views point at, and forgets
    /// memory the vector borrowed.
    pub fn begin(&mut self) {
        self.arena.clear();
        if !self.vector.is_in_room() {
            self.vector.clear();
        } else {
            self.vector.clear_compact();
        }
    }

    /// Forgets the values and keeps the memory, for values of `width` bytes.
    pub fn reuse(&mut self, width: usize) {
        self.arena.clear();
        self.vector.clear();
        self.vector.width = width;
        self.vector.room_rows = if self.vector.room.is_null() {
            0
        } else {
            (self.storage.len() * 8)
                .checked_div(width)
                .unwrap_or(usize::MAX)
        };
    }

    /// The bytes of the vector's memory, but for the arena.
    pub fn capacity(&self) -> usize {
        self.storage.capacity() * size_of::<u64>()
    }

    /// The bytes the arena allocated.
    pub fn allocated(&self) -> usize {
        self.arena.allocated()
    }

    /// The bytes the values of the last batch take in the arena.
    pub fn arena_bytes(&self) -> usize {
        self.arena.taken()
    }

    /// Mutable access to the vector's text arena for zero-copy sharing with a downstream consumer.
    pub(crate) fn arena_mut(&mut self) -> &mut Arena {
        &mut self.arena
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;

    #[test]
    fn owned_vector_reuse_updates_room_rows_and_is_in_room_rejects_null() {
        let tas = TestAllocatorState::new();
        let alloc = tas.allocator();

        // A freshly constructed or cleared Vector has room == null and ptr == null:
        // is_in_room() must return false so callers do not treat null as owned storage.
        let mut v = Vector::new(8);
        assert!(!v.is_in_room());
        v.clear();
        assert!(!v.is_in_room());

        // Reserve storage for 16 four-byte rows (64 bytes), then reuse at 16-byte width:
        // room_rows must shrink from 16 to 4 so dense::<[u64; 2]>(16) fails cleanly instead of
        // overflowing the backing buffer.
        let mut owned = OwnedVector::new(4, alloc);
        owned.with_room(16).unwrap();
        assert_eq!(owned.vector.room_rows, 16);
        assert!(owned.vector.has_room(16));

        owned.reuse(16);
        assert_eq!(owned.vector.width(), 16);
        assert_eq!(owned.vector.room_rows, 4);
        assert!(owned.vector.has_room(4));
        assert!(!owned.vector.has_room(5));
        assert!(owned.vector_mut().dense::<[u64; 2]>(5).is_err());
        assert_eq!(owned.vector_mut().dense::<[u64; 2]>(4).unwrap().len(), 4);

        // Reusing back to a narrower width grows room_rows accurately.
        owned.reuse(4);
        assert_eq!(owned.vector.room_rows, 16);
        assert_eq!(owned.vector_mut().dense::<u32>(16).unwrap().len(), 16);

        drop(owned);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
