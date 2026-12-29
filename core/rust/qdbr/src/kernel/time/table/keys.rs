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

//! The keys that a driver looks for in one table or more, by number.
//!
//! The searches of a HORIZON JOIN in tables whose keys come from the same left columns share
//! the numbers: the driver reads the keys of a left batch once, and has the texts of a key in
//! memory once.

use crate::allocator::{AcVec, QdbAllocator};
use crate::kernel::error::{KernelError, KernelResult};
use crate::kernel::expr::errors::CellError;
use crate::kernel::expr::input::{layout, ColumnDesc};
use crate::kernel::expr::pieces::column_from;
use crate::kernel::expr::symbols::Symbols;
use crate::kernel::expr::types::SqlType;
use crate::kernel::key_columns::{KeyPart, KeyReader, KeyShape, SymbolKeys, Translation};
use crate::kernel::key_map::{KeyMap, NO_NUMBER};
use crate::kernel::lists::{copied, renew_all, Excess, Renew};
use crate::kernel::prefetch::prefetch_read;
use crate::kernel::row_store::ColumnReader;
use crate::kernel::simd::{dispatch, Simd, SimdTask, Tier};
use crate::kernel::time::kept::NO_ROW;
use crate::kernel::time::table::frames::{SegmentKeyKind, Table};
use std::hint::select_unpredictable;
use std::mem::{align_of, size_of};
use std::simd::cmp::{SimdPartialEq, SimdPartialOrd};
use std::simd::{u32x16, Select};
use std::slice;

/// Maximum symbol dictionary size eligible for the direct symbol-code fast path.
const MAX_DIRECT_SYMBOLS: usize = if cfg!(test) { 1 << 10 } else { 1 << 18 };

/// Raw `u32` bit pattern of a SQL NULL `SYMBOL` code (`i32::MIN as u32`).
pub(crate) const NULL_SYMBOL_CODE: u32 = i32::MIN as u32;

/// Metadata for an active single-`SYMBOL` direct-code key mapping.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct DirectSymbolInfo {
    /// Number of valid non-NULL symbols in the right table's symbol map (`0..sym_count`).
    pub sym_count: u32,
    /// Whether SQL NULL equals SQL NULL (mapped to key slot `sym_count`).
    pub is_null_equal: bool,
}

impl DirectSymbolInfo {
    /// Total number of distinct key slots (`sym_count + is_null_equal as usize`).
    #[inline(always)]
    pub fn key_count(self) -> usize {
        self.sym_count as usize + self.is_null_equal as usize
    }

    /// Converts a key slot produced by [`SearchKeys`] back to the raw `u32` symbol code stored
    /// in the right table's frame column.
    #[inline(always)]
    pub fn key_to_raw(self, key: u32) -> u32 {
        if self.is_null_equal && key == self.sym_count {
            NULL_SYMBOL_CODE
        } else {
            key
        }
    }
}

/// The rows whose keys a driver reads at once. With more of them it is no faster, and takes
/// memory for as many values, words and hashes.
pub(super) const READ_ROWS: usize = 512;

/// The keys that a driver has notes for before it thinks about starting over, which frees the
/// memory of keys that do not come again, as the ids of orders.
const MIN_FORGOTTEN: usize = if cfg!(test) { 1 << 10 } else { 1 << 20 };

/// The bytes that the query may take for each key that a driver has notes for. With more keys
/// the driver starts over, however far it reads for them.
const LIMIT_PER_KEY: usize = 1 << 10;

/// The rows per left row that a driver reads again, at most, because it started over.
const MAX_READ_AGAIN: u64 = 4;

/// The key of a table as the plan of its join knows it.
pub struct TableKeySpec {
    /// `None` without a key.
    shape: Option<KeyShape>,
    /// The columns of a left batch with the key.
    left: AcVec<u32>,
    /// The numbers of the key columns: 0, 1 and so on.
    order: AcVec<u32>,
}

impl TableKeySpec {
    pub fn new(parts: &[KeyPart], left: &[u32], allocator: &QdbAllocator) -> KernelResult<Self> {
        let shape = (!parts.is_empty()).then(|| KeyShape::new(parts, allocator));
        let mut order = AcVec::with_capacity_in(parts.len(), allocator.clone())?;
        order.extend(0..parts.len() as u32)?;
        Ok(Self {
            shape: shape.transpose()?,
            left: copied(left, allocator)?,
            order,
        })
    }

    pub fn parts(&self) -> &[KeyPart] {
        self.shape.as_ref().map_or(&[], KeyShape::columns)
    }

    pub fn left(&self) -> &[u32] {
        &self.left
    }

    /// Whether the key consists of a single `SYMBOL` column, returning its `is_null_equal` flag.
    pub fn single_symbol(&self) -> Option<bool> {
        match self.parts() {
            [part] if part.ty == SqlType::SYMBOL => Some(part.is_null_equal),
            _ => None,
        }
    }

    /// Whether the key consists of a single fixed-width 32/64-bit integer/time column
    /// (`INT`, `LONG`, `DATE`, `TIMESTAMP_NANO`), returning `(ty, is_64, is_null_equal)`.
    /// Excludes `TIMESTAMP_MICRO`, which may join against a finer `TIMESTAMP_NANO` column via
    /// [`KeyReader`]'s mixed-precision rounding path.
    pub fn single_fixed(&self) -> Option<(SqlType, bool, bool)> {
        match self.parts() {
            [part] => match part.ty.tag() {
                crate::kernel::expr::types::tag::INT => Some((part.ty, false, part.is_null_equal)),
                crate::kernel::expr::types::tag::LONG | crate::kernel::expr::types::tag::DATE => {
                    Some((part.ty, true, part.is_null_equal))
                }
                crate::kernel::expr::types::tag::TIMESTAMP
                    if part.ty == SqlType::TIMESTAMP_NANO =>
                {
                    Some((part.ty, true, part.is_null_equal))
                }
                _ => None,
            },
            _ => None,
        }
    }

    /// Whether searches with either key can share their [`SearchKeys`]: it has the same values
    /// for a left row. The key of a SYMBOL is that of the dictionary of its table.
    pub fn is_shared_with(&self, other: &Self) -> bool {
        let is_same = |(own, other): (&KeyPart, &KeyPart)| {
            own.ty == other.ty
                && own.is_null_equal == other.is_null_equal
                && own.ty != SqlType::SYMBOL
        };
        self.left[..] == other.left[..] && self.parts().iter().zip(other.parts()).all(is_same)
    }
}

/// The keys of both sides.
struct Keys {
    map: KeyMap,
    /// Reads the keys of either side, which get their numbers at once.
    reader: KeyReader,
}

impl Renew for Keys {
    fn renew(&mut self, excess: &mut Excess) {
        renew_all(&mut [&mut self.map, &mut self.reader], excess);
    }
}

/// Direct-code state for a single `SYMBOL` key column against a table's symbol map.
///
/// Valid non-NULL symbol codes `0..sym_count` map directly to key slots `0..sym_count`, avoiding
/// `KeyReader` and `KeyMap` hashing on both left batches and right frames. When `is_null_equal`
/// is true, SQL NULL maps to slot `sym_count`; otherwise it maps to [`NO_NUMBER`].
struct DirectSymbol {
    reader: ColumnReader,
    translation: Translation,
    is_null_equal: bool,
    is_active: bool,
    sym_count: u32,
}

impl Renew for DirectSymbol {
    fn renew(&mut self, excess: &mut Excess) {
        self.is_active = false;
        self.sym_count = 0;
        let Self { reader, translation, .. } = self;
        renew_all(&mut [reader, translation], excess);
    }
}

impl DirectSymbol {
    fn new(is_null_equal: bool, allocator: &QdbAllocator) -> KernelResult<Self> {
        Ok(Self {
            reader: ColumnReader::new(SqlType::SYMBOL, allocator)?,
            translation: Translation::new(allocator),
            is_null_equal,
            is_active: false,
            sym_count: 0,
        })
    }

    #[inline(always)]
    fn info(&self) -> DirectSymbolInfo {
        DirectSymbolInfo {
            sym_count: self.sym_count,
            is_null_equal: self.is_null_equal,
        }
    }

    #[inline(always)]
    fn null_key(&self) -> u32 {
        if self.is_null_equal {
            self.sym_count
        } else {
            NO_NUMBER
        }
    }

    /// Reads `rows` left symbol codes directly into `out`, returning the first cell error if any.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    unsafe fn read_left(
        &mut self,
        desc: &ColumnDesc,
        table: &Table,
        rows: usize,
        tier: Tier,
        out: &mut [u32],
    ) -> KernelResult<Option<CellError>> {
        if rows == 0 {
            return Ok(None);
        }
        let sym_count = self.sym_count;
        let null_key = self.null_key();
        // Fast path: dense aligned SYMBOL column with zero errors and an explicit dictionary.
        if let Some(raw) = dense_symbol_slice(desc, rows) {
            if desc.symbols != 0 {
                // SAFETY: `desc.symbols` is non-zero and valid for the current batch (caller).
                if let Some(own) = unsafe { Symbols::at(desc.symbols) }? {
                    self.translation.begin();
                    let mut symbols = SymbolKeys::Mapped(table.symbols());
                    // SAFETY: `own` is the dictionary of the current batch.
                    unsafe { self.translation.read(0, raw, &own, &mut symbols) }?;
                    let codes = self.translation.keys().unwrap_or(raw);
                    dispatch(tier, MapDirectSymbols { codes, sym_count, null_key, out });
                    return Ok(None);
                }
            }
        }
        // General path: handles ABSENT, constant, indexed, or error-bearing SYMBOL columns.
        for (chunk_idx, dst) in out.chunks_mut(READ_ROWS).enumerate() {
            let first = chunk_idx * READ_ROWS;
            let chunk_desc = if first == 0 {
                *desc
            } else {
                column_from(desc, first)?
            };
            // SAFETY: forwarded to the caller, here and below.
            unsafe { self.reader.read(&chunk_desc, 0, dst.len(), tier) }?;
            let failure = self.reader.errors().iter().min_by_key(|e| e.row).copied();
            let valid = failure.map_or(dst.len(), |e| e.row as usize);
            let raw: &[u32] = &self.reader.vector().values::<u32>()?[..valid];
            self.translation.begin();
            if let Some(own) = self.reader.vector().symbols() {
                let mut symbols = SymbolKeys::Mapped(table.symbols());
                unsafe { self.translation.read(0, raw, own, &mut symbols) }?;
            }
            let codes = self.translation.keys().unwrap_or(raw);
            dispatch(
                tier,
                MapDirectSymbols { codes, sym_count, null_key, out: &mut dst[..valid] },
            );
            if let Some(error) = failure {
                let row = first as u32 + error.row;
                return Ok(Some(CellError { row, ..error }));
            }
        }
        Ok(None)
    }

    /// Reads right-frame symbol codes from `desc` into `numbers`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    unsafe fn read_frame(
        &mut self,
        desc: &ColumnDesc,
        tier: Tier,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        if numbers.is_empty() {
            return Ok(());
        }
        let sym_count = self.sym_count;
        let null_key = self.null_key();
        if let Some(raw) = dense_symbol_slice(desc, numbers.len()) {
            dispatch(
                tier,
                MapDirectSymbols { codes: raw, sym_count, null_key, out: numbers },
            );
            return Ok(());
        }
        for (chunk_idx, dst) in numbers.chunks_mut(READ_ROWS).enumerate() {
            let first = chunk_idx * READ_ROWS;
            let chunk_desc = if first == 0 {
                *desc
            } else {
                column_from(desc, first)?
            };
            // SAFETY: forwarded to the caller.
            unsafe { self.reader.read(&chunk_desc, 0, dst.len(), tier) }?;
            if !self.reader.errors().is_empty() {
                return Err(KernelError::invalid("a key of a table that failed"));
            }
            let raw: &[u32] = &self.reader.vector().values::<u32>()?[..dst.len()];
            dispatch(
                tier,
                MapDirectSymbols { codes: raw, sym_count, null_key, out: dst },
            );
        }
        Ok(())
    }
}

/// Returns a zero-copy `&[u32]` slice over `rows` rows of a dense, aligned, error-free `SYMBOL`
/// column descriptor, or `None` if the column uses a non-dense layout or carries cell errors.
#[inline(always)]
pub(crate) fn dense_symbol_slice<'a>(desc: &ColumnDesc, rows: usize) -> Option<&'a [u32]> {
    if rows == 0 {
        return Some(&[]);
    }
    let is_dense = desc.layout == layout::FIXED
        && SqlType::of(desc.ty) == SqlType::SYMBOL
        && desc.error_count == 0
        && desc.data != 0
        && desc.data.is_multiple_of(align_of::<u32>() as u64)
        && desc.index == 0
        && desc.identity_step == 1
        && desc.identity_start >= 0;
    if !is_dense {
        return None;
    }
    let start = desc.identity_start as u64;
    let end = start.checked_add(rows as u64)?;
    let bytes = end.checked_mul(size_of::<u32>() as u64)?;
    if bytes > desc.data_size || bytes > isize::MAX as u64 {
        return None;
    }
    // SAFETY: validated layout, type, alignment, non-null, zero errors, and exact byte bounds.
    let ptr = unsafe { (desc.data as *const u32).add(start as usize) };
    // SAFETY: slice covers `rows` readable `u32` elements.
    Some(unsafe { slice::from_raw_parts(ptr, rows) })
}

/// Returns a zero-copy `&[i32]` slice over `rows` rows of a dense, aligned, error-free `INT`
/// column descriptor matching `ty`, or `None`.
#[inline(always)]
pub(crate) fn dense_i32_slice<'a>(
    desc: &ColumnDesc,
    ty: SqlType,
    rows: usize,
) -> Option<&'a [i32]> {
    if rows == 0 {
        return Some(&[]);
    }
    let is_dense = desc.layout == layout::FIXED
        && desc.ty == ty.code()
        && desc.error_count == 0
        && desc.data != 0
        && desc.data.is_multiple_of(align_of::<i32>() as u64)
        && desc.index == 0
        && desc.identity_step == 1
        && desc.identity_start >= 0;
    if !is_dense {
        return None;
    }
    let start = desc.identity_start as u64;
    let end = start.checked_add(rows as u64)?;
    let bytes = end.checked_mul(size_of::<i32>() as u64)?;
    if bytes > desc.data_size || bytes > isize::MAX as u64 {
        return None;
    }
    // SAFETY: validated layout, type, alignment, non-null, zero errors, and exact byte bounds.
    let ptr = unsafe { (desc.data as *const i32).add(start as usize) };
    // SAFETY: slice covers `rows` readable `i32` elements.
    Some(unsafe { slice::from_raw_parts(ptr, rows) })
}

/// Returns a zero-copy `&[i64]` slice over `rows` rows of a dense, aligned, error-free 64-bit
/// column descriptor matching `ty`, or `None`.
#[inline(always)]
pub(crate) fn dense_i64_slice<'a>(
    desc: &ColumnDesc,
    ty: SqlType,
    rows: usize,
) -> Option<&'a [i64]> {
    if rows == 0 {
        return Some(&[]);
    }
    let is_dense = desc.layout == layout::FIXED
        && desc.ty == ty.code()
        && desc.error_count == 0
        && desc.data != 0
        && desc.data.is_multiple_of(align_of::<i64>() as u64)
        && desc.index == 0
        && desc.identity_step == 1
        && desc.identity_start >= 0;
    if !is_dense {
        return None;
    }
    let start = desc.identity_start as u64;
    let end = start.checked_add(rows as u64)?;
    let bytes = end.checked_mul(size_of::<i64>() as u64)?;
    if bytes > desc.data_size || bytes > isize::MAX as u64 {
        return None;
    }
    // SAFETY: validated layout, type, alignment, non-null, zero errors, and exact byte bounds.
    let ptr = unsafe { (desc.data as *const i64).add(start as usize) };
    // SAFETY: slice covers `rows` readable `i64` elements.
    Some(unsafe { slice::from_raw_parts(ptr, rows) })
}

/// Raw key value corresponding to a [`SearchKeys`] key ID, used to query shared [`Table`] segments.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) enum RawSearchKey {
    U32(u32),
    I64(i64),
    Null,
}

/// Metadata for an active single fixed-width integer/time key fast path.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct DirectFixedInfo {
    pub ty: SqlType,
    pub is_64: bool,
    pub is_null_equal: bool,
}

#[derive(Copy, Clone)]
#[repr(C)]
struct FixedKeyEntry {
    key: i64,
    id: u32,
    row: u32,
}

impl Default for FixedKeyEntry {
    fn default() -> Self {
        Self { key: 0, id: NO_NUMBER, row: NO_ROW }
    }
}

impl alloc_checked::claim::Claim for FixedKeyEntry {}

#[inline(always)]
fn fixed_hash(key: i64, shift: u32) -> usize {
    ((key as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> shift) as usize
}

/// Flat open-addressed hash table for a single `INT`/`LONG`/`DATE`/`TIMESTAMP` key column.
///
/// Stores `(key, id, sweep_row)` in one 16-byte entry so forward right-table sweeps update the
/// latest row in the same cache line as the key lookup with software prefetching and zero `KeyMap`
/// line indirection.
pub(crate) struct DirectFixed {
    ty: SqlType,
    is_64: bool,
    is_null_equal: bool,
    null_sentinel: i64,
    entries: AcVec<FixedKeyEntry>,
    mask: usize,
    shift: u32,
    id_to_key: AcVec<i64>,
    dirty_slots: AcVec<u32>,
    dirty_overflow: bool,
    null_id: u32,
    null_row: u32,
    count: u32,
    /// Owning `TableSearch::driver_id` of the current per-frame forward sweep markers (`row` /
    /// `null_row`), preventing cross-table corruption when multiple right tables share `SearchKeys`
    /// in multi-table `HORIZON JOIN`.
    sweep_owner: Option<u64>,
    reader: ColumnReader,
}

impl Renew for DirectFixed {
    fn renew(&mut self, excess: &mut Excess) {
        self.clear();
        let Self { entries, id_to_key, dirty_slots, reader, .. } = self;
        renew_all(&mut [entries, id_to_key, dirty_slots, reader], excess);
        self.mask = 0;
        self.shift = 0;
    }
}

impl DirectFixed {
    fn new(
        ty: SqlType,
        is_64: bool,
        is_null_equal: bool,
        allocator: &QdbAllocator,
    ) -> KernelResult<Self> {
        Ok(Self {
            ty,
            is_64,
            is_null_equal,
            null_sentinel: if is_64 { i64::MIN } else { i32::MIN as i64 },
            entries: AcVec::new_in(allocator.clone()),
            mask: 0,
            shift: 0,
            id_to_key: AcVec::new_in(allocator.clone()),
            dirty_slots: AcVec::new_in(allocator.clone()),
            dirty_overflow: false,
            null_id: NO_NUMBER,
            null_row: NO_ROW,
            count: 0,
            sweep_owner: None,
            reader: ColumnReader::new(ty, allocator)?,
        })
    }

    #[inline(always)]
    pub(crate) fn info(&self) -> DirectFixedInfo {
        DirectFixedInfo {
            ty: self.ty,
            is_64: self.is_64,
            is_null_equal: self.is_null_equal,
        }
    }

    #[inline(always)]
    pub(crate) fn count(&self) -> usize {
        self.count as usize
    }

    #[inline(always)]
    pub(crate) fn sweep_owner(&self) -> Option<u64> {
        self.sweep_owner
    }

    fn clear(&mut self) {
        if self.count > 0 {
            self.entries.fill(FixedKeyEntry::default());
        }
        self.id_to_key.clear();
        self.dirty_slots.clear();
        self.dirty_overflow = false;
        self.null_id = NO_NUMBER;
        self.null_row = NO_ROW;
        self.count = 0;
        self.sweep_owner = None;
    }

    /// Resets per-frame forward-sweep row markers in `O(active_in_frame)` when sparse, claiming
    /// ownership for `owner`.
    pub(crate) fn reset_sweep(&mut self, owner: u64) {
        self.sweep_owner = Some(owner);
        self.null_row = NO_ROW;
        if self.dirty_overflow {
            for entry in self.entries.iter_mut() {
                entry.row = NO_ROW;
            }
            self.dirty_slots.clear();
            self.dirty_overflow = false;
        } else {
            for &slot in self.dirty_slots.iter() {
                if let Some(entry) = self.entries.get_mut(slot as usize) {
                    entry.row = NO_ROW;
                }
            }
            self.dirty_slots.clear();
        }
    }

    #[inline(always)]
    fn record_dirty(&mut self, slot: usize) {
        if !self.dirty_overflow {
            if self.dirty_slots.len() < (self.entries.len() >> 3).max(64) {
                match self.dirty_slots.push(slot as u32) {
                    Ok(()) => return,
                    Err(_) => {
                        let _ = crate::allocator::take_last_alloc_error();
                    }
                }
            }
            self.dirty_overflow = true;
            self.dirty_slots.clear();
        }
    }

    fn ensure_capacity(&mut self, extra: usize) -> KernelResult<()> {
        let non_null = (self.count as usize).saturating_sub(usize::from(self.null_id != NO_NUMBER));
        let needed = non_null.saturating_add(extra);
        let cur = self.entries.len();
        if cur > 0 && needed.saturating_mul(2) < cur {
            return Ok(());
        }
        let min_cap = if cfg!(test) { 64 } else { 4_096 };
        let new_cap = needed
            .saturating_mul(2)
            .saturating_add(1)
            .max(min_cap)
            .next_power_of_two();
        let new_mask = new_cap - 1;
        let new_shift = 64 - new_cap.trailing_zeros();
        let alloc = self.entries.allocator().clone();
        let mut new_entries = AcVec::new_in(alloc);
        new_entries.resize(new_cap, FixedKeyEntry::default())?;
        for &entry in self.entries.iter() {
            if entry.id != NO_NUMBER {
                let mut s = fixed_hash(entry.key, new_shift);
                while new_entries[s].id != NO_NUMBER {
                    s = (s + 1) & new_mask;
                }
                new_entries[s] = entry;
            }
        }
        self.entries = new_entries;
        self.mask = new_mask;
        self.shift = new_shift;
        self.dirty_overflow = true;
        self.dirty_slots.clear();
        Ok(())
    }

    #[inline(always)]
    fn get_or_insert_null(&mut self, is_learning: bool) -> KernelResult<u32> {
        if !self.is_null_equal {
            return Ok(NO_NUMBER);
        }
        if self.null_id != NO_NUMBER {
            return Ok(self.null_id);
        }
        if !is_learning {
            return Ok(NO_NUMBER);
        }
        let id = self.count;
        self.id_to_key.push(self.null_sentinel)?;
        self.null_id = id;
        self.count += 1;
        Ok(id)
    }

    #[inline(always)]
    fn lookup_or_insert(&mut self, key: i64, is_learning: bool) -> KernelResult<u32> {
        if key == self.null_sentinel {
            return self.get_or_insert_null(is_learning);
        }
        if self.entries.is_empty() {
            if !is_learning {
                return Ok(NO_NUMBER);
            }
            self.ensure_capacity(1)?;
        }
        let mut s = fixed_hash(key, self.shift);
        loop {
            // SAFETY: `s <= self.mask < self.entries.len()`.
            let entry = unsafe { self.entries.get_unchecked(s) };
            if entry.id == NO_NUMBER {
                if !is_learning {
                    return Ok(NO_NUMBER);
                }
                let id = self.count;
                self.id_to_key.push(key)?;
                self.count += 1;
                // SAFETY: `s < self.entries.len()`.
                unsafe {
                    *self.entries.get_unchecked_mut(s) = FixedKeyEntry { key, id, row: NO_ROW };
                }
                return Ok(id);
            }
            if entry.key == key {
                return Ok(entry.id);
            }
            s = (s + 1) & self.mask;
        }
    }

    /// Reads `rows` left fixed-width keys directly into `out`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    unsafe fn read_left(
        &mut self,
        desc: &ColumnDesc,
        rows: usize,
        is_learning: bool,
        tier: Tier,
        out: &mut [u32],
    ) -> KernelResult<Option<CellError>> {
        if rows == 0 {
            return Ok(None);
        }
        if is_learning {
            self.ensure_capacity(rows)?;
            self.id_to_key.reserve(rows)?;
        }
        if !self.is_64 {
            if let Some(raw) = dense_i32_slice(desc, self.ty, rows) {
                self.map_slice_i32(raw, is_learning, out)?;
                return Ok(None);
            }
        } else if let Some(raw) = dense_i64_slice(desc, self.ty, rows) {
            self.map_slice_i64(raw, is_learning, out)?;
            return Ok(None);
        }
        for (chunk_idx, dst) in out.chunks_mut(READ_ROWS).enumerate() {
            let first = chunk_idx * READ_ROWS;
            let chunk_desc = if first == 0 {
                *desc
            } else {
                column_from(desc, first)?
            };
            // SAFETY: forwarded to the caller.
            unsafe { self.reader.read(&chunk_desc, 0, dst.len(), tier) }?;
            let failure = self.reader.errors().iter().min_by_key(|e| e.row).copied();
            let valid = failure.map_or(dst.len(), |e| e.row as usize);
            if valid > 0 {
                if is_learning {
                    self.ensure_capacity(valid)?;
                    self.id_to_key.reserve(valid)?;
                }
                let mut buf = [0i64; READ_ROWS];
                if !self.is_64 {
                    let vals = self.reader.vector().per_row::<i32>(dst.len())?;
                    for (i, slot) in buf[..valid].iter_mut().enumerate() {
                        *slot = vals.at(i) as i64;
                    }
                } else {
                    let vals = self.reader.vector().per_row::<i64>(dst.len())?;
                    for (i, slot) in buf[..valid].iter_mut().enumerate() {
                        *slot = vals.at(i);
                    }
                }
                for i in 0..valid {
                    dst[i] = self.lookup_or_insert(buf[i], is_learning)?;
                }
            }
            if let Some(error) = failure {
                let row = first as u32 + error.row;
                return Ok(Some(CellError { row, ..error }));
            }
        }
        Ok(None)
    }

    /// Reads right-frame fixed-width keys from `desc` into `numbers`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    unsafe fn read_frame(
        &mut self,
        desc: &ColumnDesc,
        is_learning: bool,
        tier: Tier,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        let rows = numbers.len();
        if rows == 0 {
            return Ok(());
        }
        if is_learning {
            self.ensure_capacity(rows)?;
            self.id_to_key.reserve(rows)?;
        }
        if !self.is_64 {
            if let Some(raw) = dense_i32_slice(desc, self.ty, rows) {
                return self.map_slice_i32(raw, is_learning, numbers);
            }
        } else if let Some(raw) = dense_i64_slice(desc, self.ty, rows) {
            return self.map_slice_i64(raw, is_learning, numbers);
        }
        for (chunk_idx, dst) in numbers.chunks_mut(READ_ROWS).enumerate() {
            let first = chunk_idx * READ_ROWS;
            let chunk_desc = if first == 0 {
                *desc
            } else {
                column_from(desc, first)?
            };
            // SAFETY: forwarded to the caller.
            unsafe { self.reader.read(&chunk_desc, 0, dst.len(), tier) }?;
            if !self.reader.errors().is_empty() {
                return Err(KernelError::invalid("a key of a table that failed"));
            }
            if is_learning {
                self.ensure_capacity(dst.len())?;
                self.id_to_key.reserve(dst.len())?;
            }
            let mut buf = [0i64; READ_ROWS];
            let len = dst.len();
            if !self.is_64 {
                let vals = self.reader.vector().per_row::<i32>(len)?;
                for (i, slot) in buf[..len].iter_mut().enumerate() {
                    *slot = vals.at(i) as i64;
                }
            } else {
                let vals = self.reader.vector().per_row::<i64>(len)?;
                for (i, slot) in buf[..len].iter_mut().enumerate() {
                    *slot = vals.at(i);
                }
            }
            for (i, slot) in dst.iter_mut().enumerate() {
                *slot = self.lookup_or_insert(buf[i], is_learning)?;
            }
        }
        Ok(())
    }

    fn map_slice_i32(
        &mut self,
        raw: &[i32],
        is_learning: bool,
        out: &mut [u32],
    ) -> KernelResult<()> {
        const PF: usize = 16;
        let len = raw.len();
        if !self.entries.is_empty() {
            for i in 0..len {
                if i + PF < len {
                    let s = fixed_hash(raw[i + PF] as i64, self.shift);
                    // SAFETY: `s <= self.mask < self.entries.len()`.
                    prefetch_read(unsafe { self.entries.as_ptr().add(s) } as *const u8);
                }
                out[i] = self.lookup_or_insert(raw[i] as i64, is_learning)?;
            }
        } else {
            for i in 0..len {
                out[i] = self.lookup_or_insert(raw[i] as i64, is_learning)?;
            }
        }
        Ok(())
    }

    fn map_slice_i64(
        &mut self,
        raw: &[i64],
        is_learning: bool,
        out: &mut [u32],
    ) -> KernelResult<()> {
        const PF: usize = 16;
        let len = raw.len();
        if !self.entries.is_empty() {
            for i in 0..len {
                if i + PF < len {
                    let s = fixed_hash(raw[i + PF], self.shift);
                    // SAFETY: `s <= self.mask < self.entries.len()`.
                    prefetch_read(unsafe { self.entries.as_ptr().add(s) } as *const u8);
                }
                out[i] = self.lookup_or_insert(raw[i], is_learning)?;
            }
        } else {
            for i in 0..len {
                out[i] = self.lookup_or_insert(raw[i], is_learning)?;
            }
        }
        Ok(())
    }

    /// Sweeps right-frame `i32` keys `[start_row..start_row + raw.len())`, updating `entry.row`
    /// in-place with 128-ahead prefetching. Returns `false` if learning had to stop due to key/memory cap.
    pub(crate) fn sweep_right_i32(
        &mut self,
        raw: &[i32],
        start_row: usize,
        mut is_learning: bool,
        max_learn_keys: usize,
    ) -> bool {
        const CHUNK: usize = 256;
        const PF: usize = 128;
        let mut is_complete = is_learning;
        let mut offset = 0usize;
        while offset < raw.len() {
            let chunk = &raw[offset..(offset + CHUNK).min(raw.len())];
            if is_learning {
                let cant_learn = (self.count as usize) >= max_learn_keys
                    || self.ensure_capacity(chunk.len()).is_err()
                    || self.id_to_key.reserve(chunk.len()).is_err();
                if cant_learn {
                    let _ = crate::allocator::take_last_alloc_error();
                    is_learning = false;
                    is_complete = false;
                }
            }
            if self.entries.is_empty() {
                if self.is_null_equal {
                    for (r, &v) in chunk.iter().enumerate() {
                        if v == i32::MIN && self.null_id != NO_NUMBER {
                            self.null_row = (start_row + offset + r) as u32;
                        }
                    }
                }
                offset += chunk.len();
                continue;
            }
            let shift = self.shift;
            let mask = self.mask;
            let base = start_row + offset;
            let clen = chunk.len();
            for r in 0..clen {
                if r + PF < clen {
                    let s = fixed_hash(chunk[r + PF] as i64, shift);
                    // SAFETY: `s <= mask < self.entries.len()`.
                    prefetch_read(unsafe { self.entries.as_ptr().add(s) } as *const u8);
                }
                let k = chunk[r] as i64;
                let row = (base + r) as u32;
                if k == i32::MIN as i64 {
                    if self.is_null_equal {
                        if self.null_id == NO_NUMBER
                            && is_learning
                            && self.get_or_insert_null(true).is_err()
                        {
                            let _ = crate::allocator::take_last_alloc_error();
                            is_learning = false;
                            is_complete = false;
                        }
                        if self.null_id != NO_NUMBER {
                            self.null_row = row;
                        }
                    }
                    continue;
                }
                let mut s = fixed_hash(k, shift);
                loop {
                    // SAFETY: `s <= mask < self.entries.len()`.
                    let entry = unsafe { self.entries.get_unchecked_mut(s) };
                    if entry.id == NO_NUMBER {
                        if is_learning {
                            if (self.count as usize) < max_learn_keys {
                                let id = self.count;
                                if self.id_to_key.push(k).is_ok() {
                                    self.count += 1;
                                    *entry = FixedKeyEntry { key: k, id, row };
                                    self.record_dirty(s);
                                } else {
                                    let _ = crate::allocator::take_last_alloc_error();
                                    is_learning = false;
                                    is_complete = false;
                                }
                            } else {
                                is_learning = false;
                                is_complete = false;
                            }
                        }
                        break;
                    }
                    if entry.key == k {
                        let was_empty = entry.row == NO_ROW;
                        entry.row = row;
                        if was_empty {
                            self.record_dirty(s);
                        }
                        break;
                    }
                    s = (s + 1) & mask;
                }
            }
            offset += clen;
        }
        is_complete
    }

    /// Sweeps right-frame `i64` keys `[start_row..start_row + raw.len())`, updating `entry.row`
    /// in-place with 128-ahead prefetching. Returns `false` if learning had to stop due to key/memory cap.
    pub(crate) fn sweep_right_i64(
        &mut self,
        raw: &[i64],
        start_row: usize,
        mut is_learning: bool,
        max_learn_keys: usize,
    ) -> bool {
        const CHUNK: usize = 256;
        const PF: usize = 128;
        let mut is_complete = is_learning;
        let mut offset = 0usize;
        while offset < raw.len() {
            let chunk = &raw[offset..(offset + CHUNK).min(raw.len())];
            if is_learning {
                let cant_learn = (self.count as usize) >= max_learn_keys
                    || self.ensure_capacity(chunk.len()).is_err()
                    || self.id_to_key.reserve(chunk.len()).is_err();
                if cant_learn {
                    let _ = crate::allocator::take_last_alloc_error();
                    is_learning = false;
                    is_complete = false;
                }
            }
            if self.entries.is_empty() {
                if self.is_null_equal {
                    for (r, &v) in chunk.iter().enumerate() {
                        if v == i64::MIN && self.null_id != NO_NUMBER {
                            self.null_row = (start_row + offset + r) as u32;
                        }
                    }
                }
                offset += chunk.len();
                continue;
            }
            let shift = self.shift;
            let mask = self.mask;
            let base = start_row + offset;
            let clen = chunk.len();
            for r in 0..clen {
                if r + PF < clen {
                    let s = fixed_hash(chunk[r + PF], shift);
                    // SAFETY: `s <= mask < self.entries.len()`.
                    prefetch_read(unsafe { self.entries.as_ptr().add(s) } as *const u8);
                }
                let k = chunk[r];
                let row = (base + r) as u32;
                if k == i64::MIN {
                    if self.is_null_equal {
                        if self.null_id == NO_NUMBER
                            && is_learning
                            && self.get_or_insert_null(true).is_err()
                        {
                            let _ = crate::allocator::take_last_alloc_error();
                            is_learning = false;
                            is_complete = false;
                        }
                        if self.null_id != NO_NUMBER {
                            self.null_row = row;
                        }
                    }
                    continue;
                }
                let mut s = fixed_hash(k, shift);
                loop {
                    // SAFETY: `s <= mask < self.entries.len()`.
                    let entry = unsafe { self.entries.get_unchecked_mut(s) };
                    if entry.id == NO_NUMBER {
                        if is_learning {
                            if (self.count as usize) < max_learn_keys {
                                let id = self.count;
                                if self.id_to_key.push(k).is_ok() {
                                    self.count += 1;
                                    *entry = FixedKeyEntry { key: k, id, row };
                                    self.record_dirty(s);
                                } else {
                                    let _ = crate::allocator::take_last_alloc_error();
                                    is_learning = false;
                                    is_complete = false;
                                }
                            } else {
                                is_learning = false;
                                is_complete = false;
                            }
                        }
                        break;
                    }
                    if entry.key == k {
                        let was_empty = entry.row == NO_ROW;
                        entry.row = row;
                        if was_empty {
                            self.record_dirty(s);
                        }
                        break;
                    }
                    s = (s + 1) & mask;
                }
            }
            offset += clen;
        }
        is_complete
    }

    /// Returns the swept latest frame row for `key_id`, or [`NO_ROW`].
    #[inline(always)]
    pub(crate) fn sweep_row_of(&self, key_id: u32) -> u32 {
        if key_id == self.null_id {
            return self.null_row;
        }
        let Some(&k) = self.id_to_key.get(key_id as usize) else {
            return NO_ROW;
        };
        if self.entries.is_empty() {
            return NO_ROW;
        }
        let mut s = fixed_hash(k, self.shift);
        loop {
            // SAFETY: `s <= self.mask < self.entries.len()`.
            let entry = unsafe { self.entries.get_unchecked(s) };
            if entry.id == NO_NUMBER {
                return NO_ROW;
            }
            if entry.key == k {
                return entry.row;
            }
            s = (s + 1) & self.mask;
        }
    }

    /// Number of distinct keys with an active sweep row in the current frame.
    pub(crate) fn active_sweep_count(&self) -> usize {
        let mut n = usize::from(self.null_id != NO_NUMBER && self.null_row != NO_ROW);
        if !self.dirty_overflow {
            for &slot in self.dirty_slots.iter() {
                if let Some(e) = self.entries.get(slot as usize) {
                    if e.id != NO_NUMBER && e.row != NO_ROW {
                        n += 1;
                    }
                }
            }
        } else {
            for e in self.entries.iter() {
                if e.id != NO_NUMBER && e.row != NO_ROW {
                    n += 1;
                }
            }
        }
        n
    }

    /// Visits every `(key_id, row)` pair recorded in the current frame sweep.
    pub(crate) fn for_each_swept(
        &self,
        mut f: impl FnMut(u32, u32) -> KernelResult<()>,
    ) -> KernelResult<()> {
        if self.null_id != NO_NUMBER && self.null_row != NO_ROW {
            f(self.null_id, self.null_row)?;
        }
        if !self.dirty_overflow {
            for &slot in self.dirty_slots.iter() {
                if let Some(e) = self.entries.get(slot as usize) {
                    if e.id != NO_NUMBER && e.row != NO_ROW {
                        f(e.id, e.row)?;
                    }
                }
            }
        } else {
            for e in self.entries.iter() {
                if e.id != NO_NUMBER && e.row != NO_ROW {
                    f(e.id, e.row)?;
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    pub(crate) fn raw_key_of(&self, key_id: u32) -> Option<RawSearchKey> {
        if key_id == self.null_id {
            return Some(RawSearchKey::Null);
        }
        let &k = self.id_to_key.get(key_id as usize)?;
        if self.is_64 {
            Some(RawSearchKey::I64(k))
        } else {
            Some(RawSearchKey::U32(k as i32 as u32))
        }
    }
}

/// Maps raw or translated `SYMBOL` codes to direct key slots in one vectorizable pass.
struct MapDirectSymbols<'a> {
    codes: &'a [u32],
    sym_count: u32,
    null_key: u32,
    out: &'a mut [u32],
}

impl SimdTask for MapDirectSymbols<'_> {
    type Output = ();

    #[inline(always)]
    fn run<S: Simd>(self, _simd: S) {
        let Self { codes, sym_count, null_key, out } = self;
        let sym_v = u32x16::splat(sym_count);
        let null_code_v = u32x16::splat(NULL_SYMBOL_CODE);
        let null_key_v = u32x16::splat(null_key);
        let no_num_v = u32x16::splat(NO_NUMBER);
        let (src_chunks, src_tail) = codes.as_chunks::<16>();
        let (dst_chunks, dst_tail) = out.as_chunks_mut::<16>();
        for (src, dst) in src_chunks.iter().zip(dst_chunks) {
            let v = u32x16::from_array(*src);
            let fallback = v.simd_eq(null_code_v).select(null_key_v, no_num_v);
            *dst = v.simd_lt(sym_v).select(v, fallback).to_array();
        }
        for (&code, dst) in src_tail.iter().zip(dst_tail) {
            let fallback = select_unpredictable(code == NULL_SYMBOL_CODE, null_key, NO_NUMBER);
            *dst = select_unpredictable(code < sym_count, code, fallback);
        }
    }
}

/// What one driver knows of the keys of its searches.
pub struct SearchKeys {
    /// `None` without a key, or when [`SearchKeys::direct`] / [`SearchKeys::direct_fixed`] handles the key.
    keys: Option<Box<Keys, QdbAllocator>>,
    /// Direct-code fast path for a single `SYMBOL` key on a table search.
    direct: Option<Box<DirectSymbol, QdbAllocator>>,
    /// Direct flat hash-table fast path for a single `INT`/`LONG`/`DATE`/`TIMESTAMP` key.
    direct_fixed: Option<Box<DirectFixed, QdbAllocator>>,
    /// The number of the key of each row of the left batch.
    left: AcVec<u32>,
    /// The key columns of the rows that the driver reads.
    columns: AcVec<ColumnDesc>,
    /// The left rows since the driver last thought about starting over, and the keys with which it
    /// does so again.
    left_rows: u64,
    most: usize,
    tier: Tier,
}

impl Renew for SearchKeys {
    fn renew(&mut self, excess: &mut Excess) {
        let Self {
            keys,
            direct,
            direct_fixed,
            left,
            columns,
            left_rows,
            most,
            tier: _,
        } = self;
        (*left_rows, *most) = (0, MIN_FORGOTTEN);
        renew_all(&mut [keys, direct, direct_fixed, left, columns], excess);
    }
}

impl SearchKeys {
    pub fn new(spec: &TableKeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let tier = Tier::detect();
        let keys = Self::make_keys(spec, tier, allocator)?;
        Ok(Self {
            keys,
            direct: None,
            direct_fixed: None,
            left: AcVec::new_in(allocator.clone()),
            columns: AcVec::new_in(allocator.clone()),
            left_rows: 0,
            most: MIN_FORGOTTEN,
            tier,
        })
    }

    /// Creates [`SearchKeys`] for a table search (`ASOF`, `LT`, `HORIZON`), enabling direct fast
    /// paths for single `SYMBOL` or single fixed-width integer/time keys.
    pub fn new_for_table(spec: &TableKeySpec, allocator: &QdbAllocator) -> KernelResult<Self> {
        let tier = Tier::detect();
        if let Some(is_null_equal) = spec.single_symbol() {
            let direct = DirectSymbol::new(is_null_equal, allocator)?;
            return Ok(Self {
                keys: None,
                direct: Some(Box::try_new_in(direct, allocator.clone())?),
                direct_fixed: None,
                left: AcVec::new_in(allocator.clone()),
                columns: AcVec::new_in(allocator.clone()),
                left_rows: 0,
                most: MIN_FORGOTTEN,
                tier,
            });
        }
        if let Some((ty, is_64, is_null_equal)) = spec.single_fixed() {
            let direct_fixed = DirectFixed::new(ty, is_64, is_null_equal, allocator)?;
            return Ok(Self {
                keys: None,
                direct: None,
                direct_fixed: Some(Box::try_new_in(direct_fixed, allocator.clone())?),
                left: AcVec::new_in(allocator.clone()),
                columns: AcVec::new_in(allocator.clone()),
                left_rows: 0,
                most: MIN_FORGOTTEN,
                tier,
            });
        }
        Self::new(spec, allocator)
    }

    fn make_keys(
        spec: &TableKeySpec,
        tier: Tier,
        allocator: &QdbAllocator,
    ) -> KernelResult<Option<Box<Keys, QdbAllocator>>> {
        spec.shape
            .as_ref()
            .map(|shape| {
                let map = KeyMap::new(shape, tier, allocator)?;
                let own = Keys { map, reader: KeyReader::new(shape, allocator)? };
                Ok::<_, KernelError>(Box::try_new_in(own, allocator.clone())?)
            })
            .transpose()
    }

    /// Returns direct-symbol metadata when this [`SearchKeys`] uses the direct `SYMBOL` fast path.
    #[inline(always)]
    pub(crate) fn direct_symbol(&self) -> Option<DirectSymbolInfo> {
        self.direct
            .as_deref()
            .filter(|d| d.is_active)
            .map(DirectSymbol::info)
    }

    /// Returns direct-fixed metadata when this [`SearchKeys`] uses the direct integer/time fast path.
    #[inline(always)]
    pub(crate) fn direct_fixed_info(&self) -> Option<DirectFixedInfo> {
        self.direct_fixed.as_deref().map(DirectFixed::info)
    }

    #[inline(always)]
    pub(crate) fn direct_fixed(&self) -> Option<&DirectFixed> {
        self.direct_fixed.as_deref()
    }

    #[inline(always)]
    pub(crate) fn direct_fixed_mut(&mut self) -> Option<&mut DirectFixed> {
        self.direct_fixed.as_deref_mut()
    }

    /// Returns the shared-segment key kind when this [`SearchKeys`] supports [`Table`] segment summaries.
    #[inline(always)]
    pub(crate) fn shared_segment_kind(&self) -> Option<SegmentKeyKind> {
        if self.direct.as_deref().is_some_and(|d| d.is_active) {
            Some(SegmentKeyKind::U32)
        } else {
            self.direct_fixed.as_deref().map(|df| {
                if df.is_64 {
                    SegmentKeyKind::I64
                } else {
                    SegmentKeyKind::U32
                }
            })
        }
    }

    /// Converts a key ID back to its raw key value for shared [`Table`] segment lookups.
    #[inline(always)]
    pub(crate) fn raw_key_of(&self, key_id: u32) -> Option<RawSearchKey> {
        if let Some(direct) = self.direct.as_deref().filter(|d| d.is_active) {
            if direct.is_null_equal && key_id == direct.sym_count {
                return Some(RawSearchKey::Null);
            }
            if key_id < direct.sym_count {
                return Some(RawSearchKey::U32(key_id));
            }
            return None;
        }
        if let Some(df) = self.direct_fixed.as_deref() {
            return df.raw_key_of(key_id);
        }
        None
    }

    /// Reads the keys of a left batch that looks for rows of `table`, and returns the error of
    /// its first row whose key failed. The rows before that one have their numbers. A key that has
    /// none yet gets it when `is_learning`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read_left(
        &mut self,
        spec: &TableKeySpec,
        table: &Table,
        columns: &[ColumnDesc],
        rows: usize,
        is_learning: bool,
    ) -> KernelResult<Option<CellError>> {
        self.left_rows += rows as u64;
        self.left.clear();
        self.left.resize(rows, 0)?;
        let limit = self.limit();
        if let Some(direct) = self.direct.as_deref_mut() {
            if !direct.is_active && self.keys.is_none() {
                if let Some(Some(map)) = table.symbols().first() {
                    let count = map.symbols().count() as usize;
                    let slots = count.saturating_add(direct.is_null_equal as usize);
                    if count <= MAX_DIRECT_SYMBOLS && slots <= limit {
                        direct.is_active = true;
                        direct.sym_count = count as u32;
                    }
                }
            }
            if direct.is_active {
                let col_idx = *spec
                    .left
                    .first()
                    .ok_or_else(|| KernelError::invalid("a key without its column"))?;
                let desc = columns
                    .get(col_idx as usize)
                    .ok_or_else(|| KernelError::invalid("a key without its column"))?;
                // SAFETY: forwarded to the caller.
                return unsafe {
                    direct.read_left(desc, table, rows, self.tier, &mut self.left[..rows])
                };
            }
            if self.keys.is_none() {
                let allocator = self.left.allocator().clone();
                self.keys = Self::make_keys(spec, self.tier, &allocator)?;
            }
        }
        if let Some(df) = self.direct_fixed.as_deref_mut() {
            let col_idx = *spec
                .left
                .first()
                .ok_or_else(|| KernelError::invalid("a key without its column"))?;
            let desc = columns
                .get(col_idx as usize)
                .ok_or_else(|| KernelError::invalid("a key without its column"))?;
            // SAFETY: forwarded to the caller.
            return unsafe {
                df.read_left(desc, rows, is_learning, self.tier, &mut self.left[..rows])
            };
        }
        let Self { keys, left, columns: own, tier, .. } = self;
        let (Some(keys), Some(shape)) = (keys, &spec.shape) else {
            return Ok(None);
        };
        let Keys { map, reader } = &mut **keys;
        for (at, numbers) in left.chunks_mut(READ_ROWS).enumerate() {
            let first = at * READ_ROWS;
            own.clear();
            for &column in spec.left.iter() {
                let column = columns.get(column as usize);
                let column =
                    column.ok_or_else(|| KernelError::invalid("a key without its column"))?;
                own.push(column_from(column, first)?)?;
            }
            let mut read = |rows| {
                let symbols = SymbolKeys::Mapped(table.symbols());
                // SAFETY: forwarded to the caller, here and below.
                unsafe { reader.read(shape, own, &spec.order, rows, symbols, *tier) }
            };
            let failure = read(numbers.len())?;
            let rows = failure.map_or(numbers.len(), |error| error.row as usize);
            if failure.is_some() {
                read(rows)?;
            }
            unsafe { number(map, reader, is_learning, &mut numbers[..rows]) }?;
            if let Some(error) = failure {
                let row = first as u32 + error.row;
                return Ok(Some(CellError { row, ..error }));
            }
        }
        Ok(None)
    }

    /// The number of the key of each row of the left batch, or
    /// [`NO_NUMBER`](crate::kernel::key_map::NO_NUMBER) for a key that equals none.
    pub fn left(&self) -> &[u32] {
        &self.left
    }

    /// Writes the numbers of the keys in the first rows of `columns`, the key columns of a
    /// frame, to `numbers`. One that has none yet gets it when `is_learning`.
    ///
    /// # Safety
    /// As for [`KeyReader::read`].
    pub unsafe fn read_frame(
        &mut self,
        spec: &TableKeySpec,
        columns: &[ColumnDesc],
        is_learning: bool,
        numbers: &mut [u32],
    ) -> KernelResult<()> {
        if let Some(direct) = self.direct.as_deref_mut().filter(|d| d.is_active) {
            let desc = columns
                .first()
                .ok_or_else(|| KernelError::invalid("a key without its column"))?;
            // SAFETY: forwarded to the caller.
            return unsafe { direct.read_frame(desc, self.tier, numbers) };
        }
        if let Some(df) = self.direct_fixed.as_deref_mut() {
            let desc = columns
                .first()
                .ok_or_else(|| KernelError::invalid("a key without its column"))?;
            // SAFETY: forwarded to the caller.
            return unsafe { df.read_frame(desc, is_learning, self.tier, numbers) };
        }
        let (Some(keys), Some(shape)) = (&mut self.keys, &spec.shape) else {
            numbers.fill(0);
            return Ok(());
        };
        let Keys { map, reader } = &mut **keys;
        let (own, rows, symbols) = (&spec.order, numbers.len(), SymbolKeys::Own);
        // SAFETY: forwarded to the caller, here and below.
        let failure = unsafe { reader.read(shape, columns, own, rows, symbols, self.tier) }?;
        if failure.is_some() {
            return Err(KernelError::invalid("a key of a table that failed"));
        }
        unsafe { number(map, reader, is_learning, numbers) }
    }

    /// How many keys have a number.
    pub fn count(&self) -> usize {
        if let Some(direct) = self.direct.as_deref() {
            if direct.is_active {
                return direct.info().key_count();
            }
            return self.keys.as_ref().map_or(0, |keys| keys.map.len());
        }
        if let Some(df) = self.direct_fixed.as_deref() {
            return df.count();
        }
        self.keys.as_ref().map_or(1, |keys| keys.map.len())
    }

    /// The number of keys that the query has the memory for.
    fn limit(&self) -> usize {
        let limit = self.left.allocator().query_limit();
        limit.map_or(usize::MAX, |limit| limit / LIMIT_PER_KEY)
    }

    /// Whether the query has no memory for more keys.
    pub fn is_full(&self) -> bool {
        self.count() > self.limit()
    }

    /// Starts over when there are many keys, and returns whether it did: then all searches
    /// forget what they know, too. Unless the driver had to read far for the keys: then it would
    /// do so again, and keeps twice as many while the query has the memory for them.
    /// `rows_again` are the rows that a search would read again.
    pub fn forget(&mut self, rows_again: u64) -> bool {
        let (keys, limit) = (self.count(), self.limit());
        if keys <= self.most.min(limit) {
            return false;
        }
        if keys <= limit && rows_again > MAX_READ_AGAIN * self.left_rows {
            self.most = 2 * keys;
            return false;
        }
        self.clear();
        true
    }

    /// Takes the numbers from all keys, and keeps the memory.
    pub fn clear(&mut self) {
        self.keys.iter_mut().for_each(|keys| keys.map.clear());
        if let Some(direct) = self.direct.as_deref_mut() {
            direct.is_active = false;
            direct.sym_count = 0;
        }
        if let Some(df) = self.direct_fixed.as_deref_mut() {
            df.clear();
        }
        self.left_rows = 0;
    }
}

/// Writes the numbers of the keys that `reader` read to `numbers`. One that has none yet gets it
/// when `is_learning`.
///
/// # Safety
/// As for [`KeyMap::number`].
unsafe fn number(
    map: &mut KeyMap,
    reader: &mut KeyReader,
    is_learning: bool,
    numbers: &mut [u32],
) -> KernelResult<()> {
    // SAFETY: forwarded to the caller.
    unsafe {
        match is_learning {
            true => map.number(reader, numbers),
            false => map.find(reader, numbers),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::TestAllocatorState;
    use crate::kernel::expr::tests::layouts::utf16;
    use crate::kernel::fixtures::{null_of, Dictionary, Relation};
    use crate::kernel::simd::Isa;
    use crate::kernel::time::table::frames::{FrameDesc, Table};
    use rand::rngs::StdRng;
    use rand::SeedableRng;

    #[test]
    fn map_direct_symbols_matches_oracle_across_all_tiers() {
        let tiers: Vec<Tier> = Isa::ALL
            .iter()
            .filter_map(|&isa| Tier::new(isa).ok())
            .collect();
        assert!(!tiers.is_empty());

        let pattern = [
            0u32,
            1,
            2,
            9,
            10,
            11,
            NULL_SYMBOL_CODE,
            NO_NUMBER,
            u32::MAX - 1,
            100,
        ];
        for &tier in &tiers {
            for sym_count in [0u32, 1, 10, 1_000] {
                for null_key in [sym_count, NO_NUMBER] {
                    for len in [0usize, 1, 7, 15, 16, 17, 31, 32, 33, 65] {
                        let codes: Vec<u32> =
                            (0..len).map(|i| pattern[i % pattern.len()]).collect();
                        let mut out = vec![0xDEAD_BEEFu32; len];
                        dispatch(
                            tier,
                            MapDirectSymbols { codes: &codes, sym_count, null_key, out: &mut out },
                        );
                        let expected: Vec<u32> = codes
                            .iter()
                            .map(|&c| {
                                if c < sym_count {
                                    c
                                } else if c == NULL_SYMBOL_CODE {
                                    null_key
                                } else {
                                    NO_NUMBER
                                }
                            })
                            .collect();
                        assert_eq!(
                            out,
                            expected,
                            "tier={} sym_count={sym_count} null_key={null_key} len={len}",
                            tier.isa().name()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn direct_symbol_handles_zero_count_cross_dict_missing_null_constant_and_absent() {
        let tas = TestAllocatorState::new();
        let alloc = &tas.allocator();
        let mut rng = StdRng::seed_from_u64(0xD15E_C701);

        // 1. Empty right dictionary (`sym_count == 0`) with `is_null_equal = true` and `false`.
        let empty_dict = Dictionary::new(vec![], 1);
        let non_empty_left = Relation::new(
            vec![SqlType::SYMBOL],
            vec![
                vec![Some(utf16("a"))],
                vec![null_of(SqlType::SYMBOL)],
                vec![Some(utf16("b"))],
            ],
            2,
            &mut rng,
        );
        let empty_frame = [FrameDesc { first_time: 0, last_time: 10, rows: 1, is_exact: 1 }];
        let empty_table = unsafe { Table::new(&empty_frame, &[empty_dict.map()], alloc) }.unwrap();
        let left_batch = non_empty_left.batch(&non_empty_left.rows, &mut rng);

        for is_null_equal in [false, true] {
            let spec = TableKeySpec::new(
                &[KeyPart { ty: SqlType::SYMBOL, is_null_equal }],
                &[0],
                alloc,
            )
            .unwrap();
            let mut sk = SearchKeys::new_for_table(&spec, alloc).unwrap();
            let err =
                unsafe { sk.read_left(&spec, &empty_table, &left_batch.descs, 3, true) }.unwrap();
            assert!(err.is_none());
            assert_eq!(
                sk.direct_symbol(),
                Some(DirectSymbolInfo { sym_count: 0, is_null_equal })
            );
            let exp_null = if is_null_equal { 0 } else { NO_NUMBER };
            assert_eq!(sk.left(), &[NO_NUMBER, exp_null, NO_NUMBER]);

            // Right frame read with ABSENT column (all NULLs).
            let absent_desc = ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::SYMBOL.code(),
                ..ColumnDesc::default()
            };
            let mut right_nums = [0xBEEFu32; 3];
            unsafe { sk.read_frame(&spec, &[absent_desc], true, &mut right_nums) }.unwrap();
            assert_eq!(right_nums, [exp_null, exp_null, exp_null]);
        }
        left_batch.end();
        drop(empty_table);

        // 2. Cross-dictionary translation with mismatched codes, missing symbols, NULLs,
        //    constant (`identity_step == 0`), and `layout::ABSENT` left & right columns.
        let right_rel = Relation::new(
            vec![SqlType::SYMBOL],
            vec![
                vec![Some(utf16("alpha"))],
                vec![Some(utf16("beta"))],
                vec![Some(utf16("gamma"))],
            ],
            10,
            &mut rng,
        );
        let left_rel = Relation::new(
            vec![SqlType::SYMBOL],
            vec![
                vec![Some(utf16("gamma"))],
                vec![Some(utf16("missing"))],
                vec![null_of(SqlType::SYMBOL)],
                vec![Some(utf16("alpha"))],
                vec![Some(utf16("beta"))],
            ],
            20,
            &mut rng,
        );
        let table = unsafe {
            Table::new(
                &[FrameDesc {
                    first_time: 0,
                    last_time: 100,
                    rows: 3,
                    is_exact: 1,
                }],
                &[right_rel.symbol_map(0)],
                alloc,
            )
        }
        .unwrap();
        let right_map = table.symbols()[0].as_ref().unwrap().symbols();
        let code_of = |s: &str| {
            let needle = utf16(s);
            let mut found = None;
            for c in 0..right_map.count() {
                let text = unsafe { right_map.text(c as i32) }.unwrap();
                if unsafe { text.bytes(SqlType::STRING) } == needle.as_slice() {
                    found = Some(c);
                    break;
                }
            }
            found.unwrap()
        };
        let c_alpha = code_of("alpha");
        let c_beta = code_of("beta");
        let c_gamma = code_of("gamma");
        let sym_count = right_map.count();
        assert!(sym_count >= 3);

        let left_batch = left_rel.batch(&left_rel.rows, &mut rng);
        let left_gamma = left_rel.dictionaries[0]
            .as_ref()
            .unwrap()
            .key(&utf16("gamma"))
            .unwrap();
        let raw_const_left = [left_gamma];
        let const_left = ColumnDesc {
            layout: layout::FIXED,
            ty: SqlType::SYMBOL.code(),
            data: raw_const_left.as_ptr() as u64,
            data_size: size_of_val(&raw_const_left) as u64,
            identity_start: 0,
            identity_step: 0,
            symbols: left_rel.dictionaries[0].as_ref().unwrap().address(),
            ..ColumnDesc::default()
        };
        for is_null_equal in [false, true] {
            let spec = TableKeySpec::new(
                &[KeyPart { ty: SqlType::SYMBOL, is_null_equal }],
                &[0],
                alloc,
            )
            .unwrap();
            let mut sk = SearchKeys::new_for_table(&spec, alloc).unwrap();
            let exp_null = if is_null_equal { sym_count } else { NO_NUMBER };

            // 2a. Dense cross-dictionary left column.
            let err = unsafe { sk.read_left(&spec, &table, &left_batch.descs, 5, true) }.unwrap();
            assert!(err.is_none());
            assert_eq!(sk.left(), &[c_gamma, NO_NUMBER, exp_null, c_alpha, c_beta]);

            // 2b. Constant left column (`identity_step == 0`) holding `gamma`.
            let err = unsafe { sk.read_left(&spec, &table, &[const_left], 4, true) }.unwrap();
            assert!(err.is_none());
            assert_eq!(sk.left(), &[c_gamma, c_gamma, c_gamma, c_gamma]);

            // 2c. ABSENT left column (all NULLs).
            let absent_desc = ColumnDesc {
                layout: layout::ABSENT,
                ty: SqlType::SYMBOL.code(),
                ..ColumnDesc::default()
            };
            let err = unsafe { sk.read_left(&spec, &table, &[absent_desc], 3, true) }.unwrap();
            assert!(err.is_none());
            assert_eq!(sk.left(), &[exp_null, exp_null, exp_null]);

            // 2d. Constant right frame column (`identity_step == 0`) & ABSENT right frame column.
            let raw_const = [c_beta as i32];
            let const_right = ColumnDesc {
                layout: layout::FIXED,
                ty: SqlType::SYMBOL.code(),
                data: raw_const.as_ptr() as u64,
                data_size: size_of_val(&raw_const) as u64,
                identity_start: 0,
                identity_step: 0,
                ..ColumnDesc::default()
            };
            let mut right_nums = [0u32; 4];
            unsafe { sk.read_frame(&spec, &[const_right], true, &mut right_nums) }.unwrap();
            assert_eq!(right_nums, [c_beta, c_beta, c_beta, c_beta]);
            unsafe { sk.read_frame(&spec, &[absent_desc], true, &mut right_nums) }.unwrap();
            assert_eq!(right_nums, [exp_null, exp_null, exp_null, exp_null]);
        }
        left_batch.end();
        drop(table);
        assert_eq!(tas.rss_mem_used(), 0);
    }
}
